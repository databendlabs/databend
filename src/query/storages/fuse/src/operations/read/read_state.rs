// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Instant;

use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_catalog::plan::PrewhereInfo;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::runtime_filter_info::RuntimeFilterStats;
use databend_common_catalog::runtime_filter_info::*;
use databend_common_catalog::table_context::TableContext;
use databend_common_column::bitmap::compress;
use databend_common_column::bitmap::expand;
use databend_common_column::bitmap::utils::SlicesIterator;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::EvaluateOptions;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FieldIndex;
use databend_common_expression::FilterExecutor;
use databend_common_expression::FunctionContext;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::MutableBitmap;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_storages_common_pruner::RangeResult;
use opendal::Buffer;
use roaring::RoaringTreemap;

use super::condition_cache;
use super::condition_cache::CachedCondition;
use super::length_only;
use super::prewhere_stages::PrewhereStage;
use super::prewhere_stages::StageRangeCheck;
use super::prewhere_stages::build_prewhere_stages;
use super::prewhere_stages::plan_prewhere_stages;
use crate::fuse_part::FuseBlockPartInfo;
use crate::io::BlockReader;
use crate::io::DataItem;
use crate::io::FieldLevelsCache;
use crate::io::ParquetBatches;
use crate::io::RowSelection;
use crate::pruning::ExprBloomFilter;

type BatchChunks = HashMap<ColumnId, Buffer>;

/// Rows per block of [`ReadState::start_batches`], whatever `max_block_size` is: the batches in
/// flight on all threads should fit the CPU caches, or the threads wait for memory. A Parquet
/// data page holds about 1 MiB, so smaller batches would share their pages anyway, while each
/// batch costs a reader call and one more block downstream.
const BATCH_ROWS: usize = 8192;

#[derive(Clone)]
pub enum RuntimeFilterPredicateRef {
    Bloom {
        probe_expr: Expr<FieldIndex>,
        filter: RuntimeBloomFilter,
    },
    Exact {
        probe_exprs: Vec<Expr<FieldIndex>>,
        filter: Arc<dyn ExactKeyFilter>,
    },
}

#[derive(Clone)]
pub struct BloomRuntimeFilterRef {
    pub kind: RuntimeFilterPredicateRef,
    pub stats: Arc<RuntimeFilterStats>,
    pub sample_rows: u64,
}

pub(super) fn project_rf(
    e: &RuntimeFilterEntry,
    use_exact: bool,
    sc: &DataSchema,
) -> Option<BloomRuntimeFilterRef> {
    let pj = |p: &Expr<String>| p.clone().project_column_ref(|n| sc.index_of(n)).ok();
    let kind = if use_exact {
        let x = e.exact.as_ref()?;
        let probe_exprs = x.probe_exprs.iter().map(pj).collect::<Option<_>>()?;
        RuntimeFilterPredicateRef::Exact {
            probe_exprs,
            filter: x.filter.clone(),
        }
    } else {
        RuntimeFilterPredicateRef::Bloom {
            probe_expr: pj(&e.probe_expr)?,
            filter: e.bloom.as_ref()?.filter.clone(),
        }
    };
    let sample_rows = RuntimeFilterStats::bloom_sample_rows(e.build_rows);
    Some(BloomRuntimeFilterRef {
        kind,
        stats: e.stats.clone(),
        sample_rows,
    })
}

fn prewhere_executor(
    filter: &Expr,
    func_ctx: &FunctionContext,
    max_block_size: usize,
) -> FilterExecutor {
    FilterExecutor::new(
        filter.clone(),
        func_ctx.clone(),
        max_block_size,
        None,
        &BUILTIN_FUNCTIONS,
        false,
    )
}

/// Scan workload of one block, measured before prewhere and runtime filters
/// drop rows. This is what `scan_progress` and the `ScanBytes` profile report,
/// so filtering inside the scan must not shrink it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BlockScanStats {
    /// Number of rows in the block, regardless of how many survive the filters.
    pub rows: usize,
    /// Uncompressed size of all projected columns for the whole block. When
    /// row selection pushdown skips rows of the remaining columns, their
    /// contribution is estimated from the rows that were decoded.
    pub bytes: usize,
}

impl BlockScanStats {
    /// Account for columns that were materialized after `deserialize_and_filter`
    /// (e.g. virtual columns). `decoded_bytes` is the size of those columns as
    /// decoded for `decoded_rows` rows; when row selection pushdown left fewer
    /// rows than the block holds, the size is estimated for the whole block.
    pub fn add_decoded_bytes(&mut self, decoded_bytes: usize, decoded_rows: usize) {
        if decoded_bytes == 0 {
            return;
        }
        let chunk_bytes = ChunkBytes {
            stats: None,
            raw: decoded_bytes,
        };
        self.bytes += estimate_block_bytes(decoded_bytes, decoded_rows, self.rows, chunk_bytes);
    }
}

/// Result of [`ReadState::deserialize_and_filter`]: the block after prewhere
/// and runtime filters, the selection still to be applied by the caller, and
/// the scan statistics measured before any row was filtered out.
pub struct ReadStateOutput {
    pub block: DataBlock,
    /// Callers that need a Parquet [`RowSelection`] build it from the bitmap: it is
    /// costly for fragmented bitmaps and most blocks never use it.
    pub bitmap_selection: Option<Bitmap>,
    pub scan_stats: BlockScanStats,
}

/// One output batch of [`BlockBatches`].
pub(crate) struct ReadStateBatch {
    pub(crate) block: DataBlock,
    /// Original block row indices of the rows in `block`, populated when the caller
    /// requested row offsets for internal columns.
    pub(crate) offsets: Option<RoaringTreemap>,
}

pub struct ReadState {
    /// Column-by-column early prewhere stages executed before the final `pre_reader` stage.
    early_stages: Vec<PrewhereStage>,
    pub pre_reader: Arc<BlockReader>,
    pub remain_reader: Arc<BlockReader>,
    /// Field levels of the blocks read by `pre_reader` and `remain_reader`. Each processor
    /// owns its `ReadState`, so they are reused across its blocks without synchronization.
    pre_field_levels: FieldLevelsCache,
    remain_field_levels: FieldLevelsCache,
    /// The executor of the final prewhere stage filter (`late_filter`, or the full filter
    /// when `early_stages` is empty).
    prewhere_executor: Option<FilterExecutor>,
    /// Per-block min/max check for the final prewhere stage filter (`prewhere_executor`).
    pre_range_check: Option<StageRangeCheck>,
    /// Number of columns decoded directly by `pre_reader` (the prefix of `prewhere_schema`).
    pre_reader_cols: usize,
    /// Whether any column decoded directly by `pre_reader` is required for output or runtime
    /// filters. When false and `pre_range_check` proves the final stage filter is all-true
    /// (or the condition cache has an exact hit), `pre_reader` decode can be skipped entirely.
    pre_has_output_or_rf_columns: bool,
    /// Whether the prewhere filter is set and deterministic. Evaluating a non-deterministic filter (e.g.
    /// seeded `rand()`) in batches yields different results than evaluating it on the whole
    /// block, so such filters skip the batched scan.
    filters_deterministic: bool,
    pub runtime_filters: Vec<BloomRuntimeFilterRef>,
    pub pre_column_ids: HashSet<ColumnId>,
    pub remain_column_ids: HashSet<ColumnId>,
    /// The columns more than one stage reads: the leaves of a tuple that the prewhere filter
    /// reads a field of and the scan outputs whole. Each stage takes a copy of their chunks.
    shared_column_ids: HashSet<ColumnId>,
    pub func_ctx: FunctionContext,
    pub output_schema: DataSchema,
    pub prewhere_selectivity_threshold: u64,
    pub use_single_prewhere_reader: bool,
    /// Static stage and column-mapping plan computed once from the readers and `output_schema`.
    plan: ReadPlan,
    /// The key of the prewhere filter in the condition cache, if it is cached.
    condition_key: Option<u128>,
    /// The key of the leading conjunct of the prewhere filter in the condition cache, if it has
    /// several and its rows are recorded: with early stages, when stage 0 is that conjunct.
    leading_key: Option<u128>,
    /// Without early stages, how the leading conjunct is evaluated to record its rows.
    leading: Option<LeadingFilter>,
}

/// The first conjunct of a prewhere filter and the other conjuncts. To record its rows, it is
/// evaluated on the block, and the others on the rows it selects, as the filter would.
struct LeadingFilter {
    conjunct: FilterExecutor,
    rest: FilterExecutor,
}

impl ReadState {
    pub fn create(
        ctx: Arc<dyn TableContext>,
        scan_id: usize,
        prewhere_info: Option<&PrewhereInfo>,
        condition_cache: bool,
        block_reader: Arc<BlockReader>,
    ) -> Result<Self> {
        Self::new(
            ctx,
            scan_id,
            prewhere_info,
            condition_cache,
            block_reader,
            false,
        )
    }

    /// The read state of the blocks where the statistics show the prewhere filter true for every
    /// row (`BlockMetaIndex::prewhere_all_true`): without the filter, reading the columns of
    /// `block_reader`, the output columns. The blocks are read without the other columns, so it
    /// applies only the runtime filters on these: a runtime filter drops only rows the join
    /// drops anyway.
    pub fn create_all_true(
        ctx: Arc<dyn TableContext>,
        scan_id: usize,
        block_reader: Arc<BlockReader>,
    ) -> Result<Self> {
        Self::new(ctx, scan_id, None, false, block_reader, true)
    }

    fn new(
        ctx: Arc<dyn TableContext>,
        scan_id: usize,
        prewhere_info: Option<&PrewhereInfo>,
        condition_cache: bool,
        block_reader: Arc<BlockReader>,
        runtime_filters_on_read_columns: bool,
    ) -> Result<Self> {
        let prewhere_selectivity_threshold =
            ctx.get_settings().get_prewhere_selectivity_threshold()?;
        let use_single_prewhere_reader =
            prewhere_info.is_some() && prewhere_selectivity_threshold == 0;
        let original_schema = block_reader.original_schema.as_ref();

        let ok = |n: &str| {
            runtime_filter_column_is_projectable(original_schema, n)
                && (!runtime_filters_on_read_columns
                    || runtime_filter_column_is_read(&block_reader, n))
        };
        let all_rf = ctx.get_runtime_filters(scan_id);
        let exact_usable = |e: &RuntimeFilterEntry| {
            e.exact.as_ref().is_some_and(|x| {
                !x.probe_exprs.is_empty()
                    && x.probe_exprs
                        .iter()
                        .all(|p| p.column_refs().keys().all(|n| ok(n)))
            })
        };
        let mut active_exact_cov = std::collections::HashSet::new();
        for e in &all_rf {
            if exact_usable(e)
                && let Some(x) = &e.exact
            {
                active_exact_cov.extend(x.covered_filter_ids.iter().copied());
            }
        }
        let (mut runtime_filter_entries, mut runtime_filter_column_names) = (vec![], vec![]);
        for e in all_rf {
            let use_exact = exact_usable(&e);
            let ps = if use_exact {
                e.exact.as_ref().unwrap().probe_exprs.as_slice()
            } else if !active_exact_cov.contains(&e.id)
                && e.bloom.is_some()
                && e.probe_expr.column_refs().keys().all(|n| ok(n))
            {
                std::slice::from_ref(&e.probe_expr)
            } else {
                continue;
            };
            for n in ps.iter().flat_map(|p| p.column_refs().into_keys()) {
                if !runtime_filter_column_names.contains(&n) {
                    runtime_filter_column_names.push(n);
                }
            }
            runtime_filter_entries.push((e, use_exact));
        }
        let runtime_filter_column_names: Vec<_> = runtime_filter_column_names.iter().collect();
        // The columns read only for their lengths: those the plan above the scan reads so, and the
        // table columns the prewhere filter reads so and the scan does not output (see
        // `length_only`); not those of the runtime filters, which read their values. The readers
        // of the stages take them from `block_reader`.
        let mut length_only_ids = block_reader.length_only_columns().clone();
        if let Some(prewhere_info) = prewhere_info {
            let filter = prewhere_info.filter.as_expr(&BUILTIN_FUNCTIONS);
            let output = prewhere_info.output_columns.project_schema(original_schema);
            length_only_ids.extend(
                length_only::length_only_columns(&filter)
                    .filter(|name| output.field_with_name(name).is_err())
                    .filter_map(|name| {
                        Some(original_schema.field_with_name(&name).ok()?.column_id())
                    }),
            );
        }
        for name in &runtime_filter_column_names {
            if let Ok(field) = original_schema.field_with_name(name) {
                length_only_ids.remove(&field.column_id());
            }
        }
        let block_reader = if length_only_ids == *block_reader.length_only_columns() {
            block_reader
        } else {
            block_reader.with_length_only_columns(length_only_ids)
        };
        let original_schema = block_reader.original_schema.as_ref();

        let mut preread_projection =
            Projection::from_column_names(original_schema, &runtime_filter_column_names)?;
        if let Some(prewhere_info) = prewhere_info {
            Projection::merge(&mut preread_projection, &prewhere_info.prewhere_columns);
        }

        let remain_projection = if use_single_prewhere_reader {
            Projection::Columns(vec![])
        } else {
            block_reader.projection.difference(&preread_projection)
        };
        let staged = match prewhere_info {
            Some(prewhere_info)
                if !use_single_prewhere_reader
                    && matches!(block_reader.projection, Projection::Columns(_)) =>
            {
                plan_prewhere_stages(
                    prewhere_info,
                    original_schema,
                    &runtime_filter_column_names,
                    &preread_projection,
                )?
            }
            _ => None,
        };
        if let Some(plan) = staged.as_ref() {
            for stage in &plan.stages {
                preread_projection = preread_projection.difference(&stage.projection);
            }
        }
        let prewhere_reader = if use_single_prewhere_reader {
            block_reader.clone()
        } else {
            block_reader.change_projection(preread_projection)?
        };
        let remain_reader = block_reader.change_projection(remain_projection)?;
        let pre_column_ids = prewhere_reader.projected_schema.to_leaf_column_id_set();
        let remain_column_ids = remain_reader.projected_schema.to_leaf_column_id_set();

        let func_ctx = ctx.get_function_context()?;
        let max_block_size = (ctx.get_settings().get_max_block_size()? as usize).max(1);
        let mut output_schema = block_reader.data_schema();
        let pre_reader_fields = prewhere_reader.data_fields();
        let pre_reader_cols = pre_reader_fields.len();
        let mut prewhere_fields = pre_reader_fields.clone();
        let first_stage_conjuncts = staged
            .as_ref()
            .and_then(|plan| plan.stages.first().map(|stage| stage.conjuncts));
        let (early_stages, late_filter) = if let Some(plan) = staged {
            let built = build_prewhere_stages(
                plan,
                &block_reader,
                &func_ctx,
                max_block_size,
                prewhere_executor,
            )?;
            let final_retained_names: HashSet<&str> = built
                .final_retained_schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect();
            prewhere_fields.extend(built.final_retained_schema.fields().iter().cloned());
            output_schema = output_schema.project_by_fields(
                output_schema
                    .fields()
                    .iter()
                    .filter(|field| {
                        !built.all_early_names.contains(field.name())
                            || final_retained_names.contains(field.name().as_str())
                    })
                    .cloned()
                    .collect(),
            );
            (built.stages, Some(built.late_filter))
        } else {
            (Vec::new(), None)
        };
        // Also omit filter-only `pre_reader` columns from `output_schema` so neither
        // `ReadPlan::TwoStage` nor `pre_has_output_or_rf_columns` retains or decodes columns
        // that the scan does not output.
        if let Some(info) = prewhere_info
            && !use_single_prewhere_reader
            && matches!(info.output_columns, Projection::Columns(_))
            && matches!(info.remain_columns, Projection::Columns(_))
        {
            let mut needed: HashSet<String> = info
                .output_columns
                .project_schema(original_schema)
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect();
            needed.extend(
                info.remain_columns
                    .project_schema(original_schema)
                    .fields()
                    .iter()
                    .map(|f| f.name().clone()),
            );
            output_schema = output_schema.project_by_fields(
                output_schema
                    .fields()
                    .iter()
                    .filter(|field| {
                        pre_reader_fields.iter().all(|pf| pf.name() != field.name())
                            || needed.contains(field.name())
                    })
                    .cloned()
                    .collect(),
            );
        }
        // Order matches the block: newly decoded late columns, followed by retained early columns.
        let prewhere_schema = DataSchema::new(prewhere_fields);

        let runtime_filters: Vec<_> = runtime_filter_entries
            .iter()
            .filter_map(|(e, use_exact)| project_rf(e, *use_exact, &prewhere_schema))
            .collect();
        let pre_has_output_or_rf_columns = !runtime_filters.is_empty()
            || pre_reader_fields
                .iter()
                .any(|f| output_schema.index_of(f.name()).is_ok());

        let prewhere_filter_expr = match late_filter {
            Some(late_filter) => late_filter,
            None => prewhere_info.map(|info| info.filter.as_expr(&BUILTIN_FUNCTIONS)),
        };
        let pre_range_check = prewhere_filter_expr.as_ref().and_then(|filter| {
            StageRangeCheck::try_new(&func_ctx, &block_reader.original_schema, filter)
        });
        let prewhere_filter = prewhere_filter_expr
            .map(|filter| filter.project_column_ref(|name| prewhere_schema.index_of(name)))
            .transpose()?;
        let prewhere_executor = prewhere_filter
            .as_ref()
            .map(|filter| prewhere_executor(filter, &func_ctx, max_block_size));
        let filters_deterministic = prewhere_filter
            .as_ref()
            .is_some_and(|filter| filter.is_deterministic(&BUILTIN_FUNCTIONS));
        let condition_keys = match prewhere_info {
            Some(prewhere_info) if condition_cache => {
                condition_cache::condition_keys(prewhere_info, original_schema, &func_ctx)
            }
            _ => None,
        };
        let condition_key = condition_keys.as_ref().map(|keys| keys.whole);
        let leading_conjunct = condition_keys.and_then(|keys| keys.leading);
        // Stage 0 evaluates the first conjuncts on the block: their rows are those of
        // the leading conjunct when stage 0 has exactly one conjunct.
        let leading_key = leading_conjunct
            .as_ref()
            .filter(|_| first_stage_conjuncts.is_none_or(|conjuncts| conjuncts == 1))
            .map(|leading| leading.key);
        let leading = leading_conjunct
            .filter(|_| first_stage_conjuncts.is_none())
            .map(|leading| -> Result<LeadingFilter> {
                let project = |expr: Expr<String>| {
                    expr.project_column_ref(|name| prewhere_schema.index_of(name))
                };
                let conjunct = project(leading.conjunct)?;
                let rest = project(leading.rest)?;
                Ok(LeadingFilter {
                    conjunct: self::prewhere_executor(&conjunct, &func_ctx, max_block_size),
                    rest: self::prewhere_executor(&rest, &func_ctx, max_block_size),
                })
            })
            .transpose()?;

        let remain_schema = DataSchema::new(remain_reader.data_fields());
        let plan = ReadPlan::new(
            &prewhere_schema,
            &remain_schema,
            &output_schema,
            use_single_prewhere_reader,
        )?;

        let shared_column_ids = shared_column_ids(
            [&pre_column_ids, &remain_column_ids]
                .into_iter()
                .chain(early_stages.iter().map(|stage| &stage.column_ids)),
        );
        Ok(Self {
            early_stages,
            pre_field_levels: prewhere_reader.field_levels_cache(),
            remain_field_levels: remain_reader.field_levels_cache(),
            pre_reader: prewhere_reader,
            remain_reader,
            prewhere_executor,
            pre_range_check,
            pre_reader_cols,
            pre_has_output_or_rf_columns,
            filters_deterministic,
            runtime_filters,
            shared_column_ids,
            pre_column_ids,
            remain_column_ids,
            func_ctx,
            output_schema,
            prewhere_selectivity_threshold,
            use_single_prewhere_reader,
            plan,
            condition_key,
            leading_key,
            leading,
        })
    }

    /// The rows `filters` selects, and those its leading conjunct selects: the conjunct is
    /// evaluated on the block, and the others on the rows it selects.
    fn filter_with_leading(
        &mut self,
        block: &DataBlock,
        num_rows: usize,
    ) -> Result<(Bitmap, Bitmap)> {
        let leading = self.leading.as_mut().unwrap();
        let conjunct: Bitmap = leading.conjunct.select_to_bitmap(block)?.into();
        let selected = num_rows - conjunct.null_count();
        if selected == 0 {
            return Ok((Bitmap::new_zeroed(num_rows), conjunct));
        }
        let rows = if selected == num_rows {
            block.clone()
        } else {
            block.clone().filter_with_bitmap(&conjunct)?
        };
        let rest: Bitmap = leading.rest.select_to_bitmap(&rows)?.into();
        Ok((expand(&conjunct, &rest), conjunct))
    }

    pub fn filter(&mut self, block: &DataBlock) -> Result<Option<MutableBitmap>> {
        self.prewhere_executor
            .as_mut()
            .map(|filter| filter.select_to_bitmap(block))
            .transpose()
    }

    pub fn runtime_filter(
        &self,
        block: &DataBlock,
        num_rows: usize,
    ) -> Result<Option<MutableBitmap>> {
        eval_runtime_filters(&self.runtime_filters, &self.func_ctx, block, num_rows)
    }

    pub fn deserialize_and_filter(
        &mut self,
        mut columns_chunks: HashMap<ColumnId, DataItem>,
        part: &FuseBlockPartInfo,
        no_output_columns: bool,
        condition: Option<&CachedCondition>,
        io_skipped: bool,
    ) -> Result<ReadStateOutput> {
        // The condition cache entry of the block, looked up before it was read: the rows where
        // the filter can select rows, or exactly the rows it selects. Without an entry of the
        // filter, its result is recorded, and without an entry of its leading conjunct either,
        // that of the conjunct.
        let condition = condition.filter(|_| self.condition_key.is_some());
        let record = self
            .condition_key
            .filter(|_| !matches!(condition, Some(CachedCondition::Whole(_))));
        let record_leading = self.leading_key.filter(|_| condition.is_none());
        let exact = condition.is_some_and(CachedCondition::is_exact);
        let cached_rows = condition
            .and_then(|condition| condition_cache::rows_of(condition.condition(), part.nums_rows));
        if io_skipped {
            // Nothing is output: the block is read only for the rows it selects, those of an
            // exact entry, or every row without a filter (see `Self::create_all_true`).
            debug_assert!(no_output_columns && (exact || self.prewhere_executor.is_none()));
            let rows = and_selection(cached_rows, selected_rows(part));
            let num_rows = rows
                .as_ref()
                .map_or(part.nums_rows, |rows| rows.len() - rows.null_count());
            return Ok(ReadStateOutput {
                block: DataBlock::empty_with_rows(num_rows),
                bitmap_selection: rows,
                scan_stats: BlockScanStats {
                    rows: part.nums_rows,
                    bytes: 0,
                },
            });
        }
        let overrides = self.stage_overrides(part);
        let mut pre_columns_chunks = take_chunks(
            &mut columns_chunks,
            overrides.pre.as_ref().unwrap_or(&self.pre_column_ids),
            overrides.shared.as_ref().unwrap_or(&self.shared_column_ids),
        );
        if no_output_columns
            && self.early_stages.is_empty()
            && condition.is_none()
            && self.filters_deterministic
            && self.runtime_filters.is_empty()
            && self.remain_column_ids.is_empty()
            && part.nums_rows > BATCH_ROWS
            && self.pre_reader.can_parquet_batches()
            && !pre_columns_chunks.is_empty()
        {
            match into_raw_chunks(pre_columns_chunks) {
                Ok(pre_chunks) => {
                    let chunk_bytes = ChunkBytes::of_buffers(part, &pre_chunks);
                    let mut batches = self.pre_reader.parquet_batches(
                        part,
                        pre_chunks,
                        None,
                        BATCH_ROWS,
                        &mut self.pre_field_levels,
                    )?;
                    let mut bytes = 0;
                    let mut bits = MutableBitmap::with_capacity(part.nums_rows);
                    let mut leading_bits = MutableBitmap::with_capacity(part.nums_rows);
                    while let Some(batch) = batches.next_block() {
                        let batch = batch?;
                        bytes += block_logical_bytes(&batch);
                        let bitmap = if record_leading.is_some() {
                            let (bitmap, leading) =
                                self.filter_with_leading(&batch, batch.num_rows())?;
                            leading_bits.extend_from_bitmap(&leading);
                            bitmap
                        } else {
                            self.filter(&batch)?.unwrap().into()
                        };
                        bits.extend_from_bitmap(&bitmap);
                    }
                    let bitmap: Bitmap = bits.into();
                    if let Some(key) = record {
                        condition_cache::insert(key, part, &bitmap);
                    }
                    if let Some(key) = record_leading {
                        condition_cache::insert(key, part, &leading_bits.into());
                    }
                    // Apply the pruner's selection in original block coordinates.
                    let bitmap = and_selection(Some(bitmap), selected_rows(part)).unwrap();
                    return Ok(ReadStateOutput {
                        block: DataBlock::empty_with_rows(bitmap.len() - bitmap.null_count()),
                        bitmap_selection: Some(bitmap),
                        scan_stats: BlockScanStats {
                            rows: part.nums_rows,
                            bytes: chunk_bytes.decoded(bytes),
                        },
                    });
                }
                Err(chunks) => pre_columns_chunks = chunks,
            }
        }

        let mut scan_stats = BlockScanStats {
            rows: part.nums_rows,
            bytes: 0,
        };
        let unpruned = selected_rows(part).is_none();
        // The rows the final prewhere stage decodes and filters: those the early stages select
        // (with the pruner's selection when early stages are present), or the cached rows.
        let (candidates, retained_early) = if !self.early_stages.is_empty() {
            let shared_ids = overrides.shared.as_ref().unwrap_or(&self.shared_column_ids);
            let early_chunks: Vec<_> = self
                .early_stages
                .iter()
                .zip(overrides.early.iter())
                .map(|(stage, ov)| {
                    take_chunks(
                        &mut columns_chunks,
                        ov.as_ref().unwrap_or(&stage.column_ids),
                        shared_ids,
                    )
                })
                .collect();
            let EarlyStagesOutput {
                selection,
                retained,
                bytes,
            } = filter_early_stages(
                &mut self.early_stages,
                early_chunks,
                part,
                cached_rows.as_ref(),
                exact,
                self.prewhere_selectivity_threshold,
                record_leading,
                unpruned,
            )?;
            scan_stats.bytes += bytes;
            (selection, retained)
        } else {
            (cached_rows, None)
        };
        let num_rows = candidates.as_ref().map_or(part.nums_rows, |selection| {
            selection.len() - selection.null_count()
        });
        if let Some(selection) = &candidates
            && num_rows == 0
        {
            if let (Some(key), true) = (record, unpruned) {
                condition_cache::insert(key, part, selection);
            }
            // Nothing else is decoded: account for the chunks that were read, as when a pushed
            // down selection decodes no row.
            let remain_ids = overrides.remain.as_ref().unwrap_or(&self.remain_column_ids);
            let remain_chunks = columns_chunks
                .iter()
                .filter(|(id, _)| remain_ids.contains(id));
            let remain_bytes = ChunkBytes::new(
                part,
                remain_chunks.clone().map(|(id, _)| id),
                remain_chunks.map(|(_, item)| raw_bytes_of_item(item)).sum(),
            );
            scan_stats.bytes += ChunkBytes::of_chunks(part, &pre_columns_chunks).undecoded()
                + remain_bytes.undecoded();
            return Ok(ReadStateOutput {
                block: DataBlock::empty_with_schema(&self.output_schema),
                bitmap_selection: Some(selection.clone()),
                scan_stats,
            });
        }

        let pre_range = if exact {
            RangeResult::KeepAll
        } else {
            self.pre_range_check
                .as_ref()
                .map_or(RangeResult::KeepSome, |check| check.evaluate(part))
        };
        if pre_range == RangeResult::Drop {
            let empty_sel = Bitmap::new_zeroed(part.nums_rows);
            if let Some(key) = record
                && (self.early_stages.is_empty() || unpruned)
            {
                condition_cache::insert(key, part, &empty_sel);
            }
            let remain_ids = overrides.remain.as_ref().unwrap_or(&self.remain_column_ids);
            let remain_chunks = columns_chunks
                .iter()
                .filter(|(id, _)| remain_ids.contains(id));
            let remain_bytes = ChunkBytes::new(
                part,
                remain_chunks.clone().map(|(id, _)| id),
                remain_chunks.map(|(_, item)| raw_bytes_of_item(item)).sum(),
            );
            scan_stats.bytes += ChunkBytes::of_chunks(part, &pre_columns_chunks).undecoded()
                + remain_bytes.undecoded();
            return Ok(ReadStateOutput {
                block: DataBlock::empty_with_schema(&self.output_schema),
                bitmap_selection: Some(empty_sel),
                scan_stats,
            });
        }

        let late_all_true = exact || pre_range == RangeResult::KeepAll;
        let skip_pre_decode = late_all_true
            && !self.pre_has_output_or_rf_columns
            && !self.use_single_prewhere_reader;

        let (mut preread_block, mut retained_only, filter_bitmap, runtime_filter_bitmap) =
            if skip_pre_decode {
                scan_stats.bytes += ChunkBytes::of_chunks(part, &pre_columns_chunks).undecoded();
                if let (Some(key), true) = (record_leading, self.early_stages.is_empty()) {
                    let all_true: Bitmap = MutableBitmap::from_len_set(part.nums_rows).into();
                    condition_cache::insert(key, part, &all_true);
                }
                if let Some(key) = record
                    && (self.early_stages.is_empty() || unpruned)
                {
                    let bitmap = candidates
                        .clone()
                        .unwrap_or_else(|| MutableBitmap::from_len_set(part.nums_rows).into());
                    condition_cache::insert(key, part, &bitmap);
                }
                // Preserve the runtime-filter profile entry when no runtime filters are active.
                let empty = DataBlock::empty_with_rows(num_rows);
                let _ = self.runtime_filter(&empty, num_rows)?;
                (None, retained_early, None, None)
            } else {
                let mut preread_block = deserialize_selected(
                    &self.pre_reader,
                    part,
                    pre_columns_chunks,
                    candidates.as_ref(),
                    self.prewhere_selectivity_threshold,
                    &mut scan_stats.bytes,
                    &mut self.pre_field_levels,
                )?;

                if let Some(retained) = retained_early {
                    // Both sides are already in early-selection row order.
                    preread_block.merge_block(retained);
                }
                // The rows of an exact entry or range-proven all-true late filter all pass.
                let filter_bitmap = if late_all_true {
                    if let (Some(key), true) = (record_leading, self.early_stages.is_empty()) {
                        let all_true: Bitmap = MutableBitmap::from_len_set(part.nums_rows).into();
                        condition_cache::insert(key, part, &all_true);
                    }
                    None
                } else if let (Some(key), true) = (record_leading, self.early_stages.is_empty()) {
                    let (bitmap, leading) = self.filter_with_leading(&preread_block, num_rows)?;
                    condition_cache::insert(key, part, &leading);
                    Some(bitmap)
                } else {
                    self.filter(&preread_block)?.map(Bitmap::from)
                };
                if let Some(key) = record
                    && (self.early_stages.is_empty() || unpruned)
                {
                    // In the rows of the block.
                    let bitmap = filter_bitmap
                        .clone()
                        .unwrap_or_else(|| MutableBitmap::from_len_set(num_rows).into());
                    let bitmap = match &candidates {
                        Some(candidates) => expand(candidates, &bitmap),
                        None => bitmap,
                    };
                    condition_cache::insert(key, part, &bitmap);
                }
                let runtime_filter_bitmap = match &filter_bitmap {
                    // Expensive probe expressions are evaluated only for rows surviving the static
                    // prewhere predicate. Expand their bitmap back to the rows of `preread_block`.
                    Some(filter_bitmap) if !self.runtime_filters.is_empty() => {
                        let filtered_block =
                            preread_block.clone().filter_with_bitmap(filter_bitmap)?;
                        self.runtime_filter(&filtered_block, filtered_block.num_rows())?
                            .map(|bitmap| expand(filter_bitmap, &bitmap.into()))
                    }
                    // Also called without Bloom filters, to preserve the profile entry emitted before
                    // expression probes were supported.
                    _ => self
                        .runtime_filter(&preread_block, num_rows)?
                        .map(Bitmap::from),
                };
                (Some(preread_block), None, filter_bitmap, runtime_filter_bitmap)
            };

        let mut bitmap_selection = and_selection(filter_bitmap, runtime_filter_bitmap);
        // The early stages applied the pruner's selection.
        if self.early_stages.is_empty()
            && let Some(rows) = selected_rows(part)
        {
            let rows = match &candidates {
                Some(candidates) => compress(candidates, &rows),
                None => rows,
            };
            bitmap_selection = and_selection(bitmap_selection, Some(rows));
        }

        if let Some(ref bitmap) = bitmap_selection {
            if let Some(block) = preread_block {
                preread_block = Some(block.filter_with_bitmap(bitmap)?);
            }
            if let Some(retained) = retained_only {
                retained_only = Some(retained.filter_with_bitmap(bitmap)?);
            }
        }
        // Back to the rows of the block.
        let bitmap_selection = match (candidates, bitmap_selection) {
            (Some(candidates), Some(later)) => Some(expand(&candidates, &later)),
            (Some(candidates), None) => Some(candidates),
            (None, selection) => selection,
        };

        if self.use_single_prewhere_reader {
            return Ok(ReadStateOutput {
                block: preread_block.expect("single prewhere reader always decodes preread_block"),
                bitmap_selection,
                scan_stats,
            });
        }

        let final_num_rows = bitmap_selection
            .as_ref()
            .map_or(part.nums_rows, |s| s.len() - s.null_count());
        let remain_columns_chunks = take_chunks(
            &mut columns_chunks,
            overrides.remain.as_ref().unwrap_or(&self.remain_column_ids),
            overrides.shared.as_ref().unwrap_or(&self.shared_column_ids),
        );
        let remain_block = deserialize_selected(
            &self.remain_reader,
            part,
            remain_columns_chunks,
            bitmap_selection.as_ref(),
            self.prewhere_selectivity_threshold,
            &mut scan_stats.bytes,
            &mut self.remain_field_levels,
        )?;
        let data_block = match &self.plan {
            ReadPlan::Empty => DataBlock::empty_with_rows(remain_block.num_rows()),
            ReadPlan::RemainOnly { output_indices } => {
                project_block(remain_block, output_indices.as_deref())
            }
            ReadPlan::PreOnly { output_indices } => match preread_block {
                Some(block) => project_block(block, output_indices.as_deref()),
                None => project_skipped_pre_block(
                    retained_only,
                    final_num_rows,
                    output_indices.as_deref(),
                    self.pre_reader_cols,
                ),
            },
            ReadPlan::TwoStage {
                pre_output_indices,
                merge_sources,
            } => {
                let kept_pre = (!pre_output_indices.is_empty()).then(|| match preread_block {
                    Some(block) => project_block(block, Some(pre_output_indices)),
                    None => project_skipped_pre_block(
                        retained_only,
                        final_num_rows,
                        Some(pre_output_indices),
                        self.pre_reader_cols,
                    ),
                });
                merge_blocks(kept_pre.as_ref(), &remain_block, merge_sources)
            }
        };

        Ok(ReadStateOutput {
            block: data_block,
            bitmap_selection,
            scan_stats,
        })
    }

    /// Starts decoding a block larger than [`BATCH_ROWS`] in batches of at most that many rows,
    /// each holding its own Parquet page buffers. The batches are decoded one at a time by
    /// [`BlockBatches::next_batches`], as the caller pulls them.
    ///
    /// Supports unfiltered scans, deterministic prewhere predicates (including staged early
    /// conjuncts), Bloom runtime filters, and index row selections
    /// (`BlockMetaIndex::selected_rows`). Gives `columns_chunks` back when the block needs no
    /// splitting or must be decoded whole (non-deterministic filter, count-only scan without
    /// early stage or runtime filters, condition cache, or column array cache),
    /// checked for every reader before Pass 1 so runtime filter stats are never mutated for it.
    pub(crate) fn start_batches<'a>(
        &mut self,
        columns_chunks: HashMap<ColumnId, DataItem<'a>>,
        part: &FuseBlockPartInfo,
        no_output_columns: bool,
        need_row_offsets: bool,
    ) -> Result<std::result::Result<BlockBatches, HashMap<ColumnId, DataItem<'a>>>> {
        let overrides = self.stage_overrides(part);
        let pre_ids = overrides.pre.as_ref().unwrap_or(&self.pre_column_ids);
        let remain_ids = overrides.remain.as_ref().unwrap_or(&self.remain_column_ids);
        let shared_ids = overrides.shared.as_ref().unwrap_or(&self.shared_column_ids);
        let can_batch = |reader: &BlockReader, column_ids: &HashSet<ColumnId>| {
            reader.can_parquet_batches()
                && column_ids.iter().any(|id| columns_chunks.contains_key(id))
        };
        let can_pre = || {
            self.early_stages
                .iter()
                .zip(overrides.early.iter())
                .all(|(stage, ov)| can_batch(&stage.reader, ov.as_ref().unwrap_or(&stage.column_ids)))
                && can_batch(&self.pre_reader, pre_ids)
        };
        let can_remain = || can_batch(&self.remain_reader, remain_ids);
        // The condition cache is read and filled by `deserialize_and_filter` only.
        let can_start = self.condition_key.is_none()
            && part.nums_rows > BATCH_ROWS
            && (self.prewhere_executor.is_none() || self.filters_deterministic)
            && !(no_output_columns
                && self.early_stages.is_empty()
                && self.runtime_filters.is_empty())
            && !(pre_ids.is_empty()
                && (self.prewhere_executor.is_some() || !self.runtime_filters.is_empty()))
            && match self.plan {
                ReadPlan::Empty => false,
                ReadPlan::RemainOnly { .. } => can_remain(),
                ReadPlan::PreOnly { .. } => can_pre(),
                ReadPlan::TwoStage { .. } => can_pre() && can_remain(),
            };
        if !can_start {
            return Ok(Err(columns_chunks));
        }
        let mut chunks = match into_raw_chunks(columns_chunks) {
            Ok(chunks) => chunks,
            Err(columns_chunks) => return Ok(Err(columns_chunks)),
        };
        let index_selection = selected_rows(part);

        let take_pre = |chunks: &mut BatchChunks| {
            let early = self
                .early_stages
                .iter()
                .zip(overrides.early.iter())
                .map(|(stage, ov)| {
                    take_chunks(
                        chunks,
                        ov.as_ref().unwrap_or(&stage.column_ids),
                        shared_ids,
                    )
                })
                .collect::<Vec<_>>();
            let pre = take_chunks(chunks, pre_ids, shared_ids);
            (early, pre)
        };

        let (stage, bytes) = match &self.plan {
            ReadPlan::Empty => unreachable!("a plan of no column is decoded whole"),
            ReadPlan::RemainOnly { output_indices } => {
                let remain_chunks = take_chunks(&mut chunks, remain_ids, shared_ids);
                let assembler = RemainAssembler::RemainOnly(output_indices.clone());
                self.remain_stage(
                    part,
                    remain_chunks,
                    index_selection,
                    assembler,
                    need_row_offsets,
                )?
            }
            ReadPlan::PreOnly { output_indices } => {
                let (early_chunks, pre_chunks) = take_pre(&mut chunks);
                match start_pre_stage(
                    &mut self.early_stages,
                    &self.pre_reader,
                    self.pre_range_check.as_ref(),
                    self.pre_has_output_or_rf_columns,
                    self.prewhere_selectivity_threshold,
                    BATCH_ROWS,
                    part,
                    early_chunks,
                    pre_chunks,
                    index_selection,
                    &mut self.pre_field_levels,
                )? {
                    PreStageStart::Empty { bytes } => (BatchStage::Done, bytes),
                    PreStageStart::SkipPre {
                        selection,
                        retained,
                        bytes,
                    } => {
                        let remaining_rows = selection
                            .as_ref()
                            .map_or(part.nums_rows, |s| s.len() - s.null_count());
                        let shifted_indices = output_indices.as_ref().map(|indices| {
                            indices
                                .iter()
                                .map(|&i| i - self.pre_reader_cols)
                                .collect::<Vec<_>>()
                        });
                        let offset_cursor =
                            need_row_offsets.then(|| RowOffsetCursor::new(selection));
                        (
                            BatchStage::PreSkipped {
                                queue: retained,
                                output_indices: shifted_indices,
                                remaining_rows,
                                offset_cursor,
                            },
                            bytes,
                        )
                    }
                    PreStageStart::Ready { stage, early_bytes } => {
                        let offset_cursor = need_row_offsets
                            .then(|| RowOffsetCursor::new(stage.early_selection.clone()));
                        (
                            BatchStage::Pre {
                                stage,
                                offset_cursor,
                            },
                            early_bytes,
                        )
                    }
                }
            }
            ReadPlan::TwoStage {
                pre_output_indices,
                merge_sources,
            } => {
                let (early_chunks, pre_chunks) = take_pre(&mut chunks);
                let remain_chunks = take_chunks(&mut chunks, remain_ids, shared_ids);

                // Pass 1 runs over the whole block: reading the remaining columns with a pushed
                // down `RowSelection` needs the selection of every row up front. Only the
                // selection and the surviving rows of the output prewhere columns are kept.
                match start_pre_stage(
                    &mut self.early_stages,
                    &self.pre_reader,
                    self.pre_range_check.as_ref(),
                    self.pre_has_output_or_rf_columns,
                    self.prewhere_selectivity_threshold,
                    BATCH_ROWS,
                    part,
                    early_chunks,
                    pre_chunks,
                    index_selection,
                    &mut self.pre_field_levels,
                )? {
                    PreStageStart::Empty { bytes } => (
                        BatchStage::Done,
                        bytes + ChunkBytes::of_buffers(part, &remain_chunks).undecoded(),
                    ),
                    PreStageStart::SkipPre {
                        selection,
                        retained,
                        bytes: pre_and_early_bytes,
                    } => {
                        let kept_pre = if pre_output_indices.is_empty() {
                            None
                        } else {
                            let shifted: Vec<usize> = pre_output_indices
                                .iter()
                                .map(|&i| i - self.pre_reader_cols)
                                .collect();
                            retained.map(|q| q.project_ordered(&shifted))
                        };
                        let assembler = RemainAssembler::Merge {
                            kept_pre,
                            sources: merge_sources.clone(),
                        };
                        let (stage, remain_bytes) = self.remain_stage(
                            part,
                            remain_chunks,
                            selection,
                            assembler,
                            need_row_offsets,
                        )?;
                        (stage, pre_and_early_bytes + remain_bytes)
                    }
                    PreStageStart::Ready {
                        stage: mut pre_stage,
                        early_bytes,
                    } => {
                        let expected_rows = pre_stage
                            .early_selection
                            .as_ref()
                            .map_or(part.nums_rows, |s| s.len() - s.null_count());
                        let mut late_bits = MutableBitmap::with_capacity(expected_rows);
                        let mut any_late_filtered = false;
                        let mut kept_pre = (!pre_output_indices.is_empty())
                            .then(|| BlockCoalescer::new(Some(BATCH_ROWS)));
                        {
                            let mut filter_eval = FilterEvaluator {
                                filter: (!pre_stage.skip_filter)
                                    .then_some(self.prewhere_executor.as_mut())
                                    .flatten(),
                                runtime_filters: &self.runtime_filters,
                                func_ctx: &self.func_ctx,
                            };
                            while pre_stage.next_pieces(|piece, idx_slice| {
                                let piece_len = piece.num_rows();
                                let piece_sel =
                                    filter_eval.eval_selection(&piece, piece_len, idx_slice)?;
                                match &piece_sel {
                                    Some(b) => {
                                        any_late_filtered |= b.null_count() > 0;
                                        late_bits.extend_from_bitmap(b);
                                    }
                                    None => late_bits.extend_constant(piece_len, true),
                                }
                                if let Some(coalescer) = kept_pre.as_mut()
                                    && let Some(kept) = project_and_filter(
                                        piece,
                                        Some(pre_output_indices),
                                        piece_sel.as_ref(),
                                    )?
                                {
                                    coalescer.push(kept)?;
                                }
                                Ok(())
                            })? {}
                        }
                        let pre_bytes = pre_stage.scan_bytes(part.nums_rows);
                        let selection: Option<Bitmap> = match pre_stage.early_selection {
                            Some(early_sel) => Some(if any_late_filtered {
                                expand(&early_sel, &late_bits.into())
                            } else {
                                early_sel
                            }),
                            None => any_late_filtered.then(|| late_bits.into()),
                        };
                        let kept_pre = kept_pre.map(BlockCoalescer::finish).transpose()?;
                        let assembler = RemainAssembler::Merge {
                            kept_pre,
                            sources: merge_sources.clone(),
                        };
                        let (stage, remain_bytes) = self.remain_stage(
                            part,
                            remain_chunks,
                            selection,
                            assembler,
                            need_row_offsets,
                        )?;
                        (stage, early_bytes + pre_bytes + remain_bytes)
                    }
                }
            }
        };

        Ok(Ok(BlockBatches {
            stage,
            nums_rows: part.nums_rows,
            bytes,
        }))
    }

    /// The stage reading `remain_reader` in batches, pushing down `RowSelection` when
    /// selective or else filtering each batch in memory, with the scan bytes already known.
    fn remain_stage(
        &mut self,
        part: &FuseBlockPartInfo,
        remain_chunks: BatchChunks,
        selection: Option<Bitmap>,
        assembler: RemainAssembler,
        need_row_offsets: bool,
    ) -> Result<(BatchStage, usize)> {
        let chunk_bytes = ChunkBytes::of_buffers(part, &remain_chunks);
        if selection
            .as_ref()
            .is_some_and(|b| b.null_count() == b.len())
        {
            return Ok((BatchStage::Done, chunk_bytes.undecoded()));
        }

        let row_selection = selection
            .as_ref()
            .filter(|b| should_push_down_row_selection(b, self.prewhere_selectivity_threshold))
            .map(RowSelection::from);
        let batches = self.remain_reader.parquet_batches(
            part,
            remain_chunks,
            row_selection.as_ref(),
            BATCH_ROWS,
            &mut self.remain_field_levels,
        )?;
        let offset_cursor = need_row_offsets.then(|| RowOffsetCursor::new(selection.clone()));
        let stage = RemainStage {
            batches,
            selection,
            pushed_down: row_selection.is_some(),
            assembler,
            offset_cursor,
            row_offset: 0,
            decoded_bytes: 0,
            decoded_rows: 0,
            chunk_bytes,
        };
        Ok((BatchStage::Remain(stage), 0))
    }

    fn stage_overrides(&self, part: &FuseBlockPartInfo) -> StageOverrides {
        let ext = |r: &BlockReader, base: &HashSet<ColumnId>| {
            let ex = r.missing_stored_dep_column_ids(part);
            (!ex.is_empty()).then(|| base.union(&ex).copied().collect())
        };
        let early: Vec<Option<HashSet<ColumnId>>> = self
            .early_stages
            .iter()
            .map(|stage| ext(&stage.reader, &stage.column_ids))
            .collect();
        let pre = ext(&self.pre_reader, &self.pre_column_ids);
        let remain = ext(&self.remain_reader, &self.remain_column_ids);
        let any_override =
            early.iter().any(Option::is_some) || pre.is_some() || remain.is_some();
        let shared = any_override.then(|| {
            shared_column_ids(
                [
                    pre.as_ref().unwrap_or(&self.pre_column_ids),
                    remain.as_ref().unwrap_or(&self.remain_column_ids),
                ]
                .into_iter()
                .chain(
                    self.early_stages
                        .iter()
                        .zip(early.iter())
                        .map(|(stage, ov)| ov.as_ref().unwrap_or(&stage.column_ids)),
                ),
            )
        });
        StageOverrides {
            early,
            pre,
            remain,
            shared,
        }
    }
}

struct StageOverrides {
    early: Vec<Option<HashSet<ColumnId>>>,
    pre: Option<HashSet<ColumnId>>,
    remain: Option<HashSet<ColumnId>>,
    shared: Option<HashSet<ColumnId>>,
}

struct EarlyStagesOutput {
    selection: Option<Bitmap>,
    retained: Option<DataBlock>,
    bytes: usize,
}

enum EarlyBatchesResult {
    Empty {
        bytes: usize,
    },
    Ready {
        selection: Option<Bitmap>,
        retained: Option<BlockQueue>,
        bytes: usize,
    },
}

fn project_retained_block(
    prev: Option<DataBlock>,
    indices: &BTreeSet<FieldIndex>,
) -> Option<DataBlock> {
    if indices.is_empty() {
        return None;
    }
    prev.map(|block| {
        if indices.len() == block.num_columns() {
            block
        } else {
            block.project(indices)
        }
    })
}

fn project_retained_queue(
    prev: Option<BlockQueue>,
    indices: &BTreeSet<FieldIndex>,
) -> Option<BlockQueue> {
    if indices.is_empty() {
        return None;
    }
    prev.map(|queue| queue.project_indices(indices))
}

fn project_skipped_pre_block(
    retained: Option<DataBlock>,
    num_rows: usize,
    output_indices: Option<&[usize]>,
    pre_reader_cols: usize,
) -> DataBlock {
    let Some(indices) = output_indices else {
        return retained.unwrap_or_else(|| DataBlock::empty_with_rows(num_rows));
    };
    if indices.is_empty() {
        return DataBlock::empty_with_rows(num_rows);
    }
    let retained = retained.expect("retained early columns must exist for skipped pre output");
    let shifted: Vec<usize> = indices.iter().map(|&i| i - pre_reader_cols).collect();
    project_block(retained, Some(&shifted))
}

/// Evaluates a single unfiltered stage in `decode_batch_rows` batches (used when no prior
/// selection or retained columns exist yet, keeping peak decode footprint within L2/L3 cache).
fn run_unfiltered_stage_batches(
    stage: &mut PrewhereStage,
    part: &FuseBlockPartInfo,
    chunks: BatchChunks,
    decode_batch_rows: usize,
    coalesce_rows: Option<usize>,
) -> Result<(Bitmap, Option<BlockQueue>, usize)> {
    let chunk_bytes = ChunkBytes::of_buffers(part, &chunks);
    let mut batches = stage.reader.parquet_batches(
        part,
        chunks,
        None,
        decode_batch_rows,
        &mut stage.field_levels,
    )?;
    let mut bytes = 0;
    let mut bits = MutableBitmap::with_capacity(part.nums_rows);
    let mut retained = (!stage.retained_eval_indices.is_empty())
        .then(|| BlockCoalescer::new(coalesce_rows));
    while let Some(batch) = batches.next_block() {
        let batch = batch?;
        bytes += block_logical_bytes(&batch);
        let bitmap: Bitmap = stage.filter.select_to_bitmap(&batch)?.into();
        if let Some(coalescer) = retained.as_mut()
            && let Some(kept) =
                filter_surviving(batch.project(&stage.retained_eval_indices), Some(&bitmap))?
        {
            coalescer.push(kept)?;
        }
        bits.extend_from_bitmap(&bitmap);
    }
    Ok((
        bits.into(),
        retained.map(BlockCoalescer::finish).transpose()?,
        chunk_bytes.decoded(bytes),
    ))
}

/// Executes all early stages sequentially in `deserialize_and_filter`, stopping as soon as
/// any stage leaves zero surviving rows and skipping decode/filter for stages whose min/max
/// statistics prove them all-true (when none of their new columns are retained).
#[allow(clippy::too_many_arguments)]
fn filter_early_stages(
    stages: &mut [PrewhereStage],
    stage_chunks: Vec<HashMap<ColumnId, DataItem>>,
    part: &FuseBlockPartInfo,
    cached_rows: Option<&Bitmap>,
    exact: bool,
    selectivity_threshold: u64,
    record_leading: Option<u128>,
    unpruned: bool,
) -> Result<EarlyStagesOutput> {
    let mut selection = and_selection(cached_rows.cloned(), selected_rows(part));
    let mut prev_retained: Option<DataBlock> = None;
    let mut total_bytes = 0usize;

    let mut iter = stages.iter_mut().zip(stage_chunks).enumerate();
    while let Some((stage_idx, (stage, mut chunks))) = iter.next() {
        let range = if exact {
            RangeResult::KeepAll
        } else {
            stage.evaluate_range(part)
        };

        if range == RangeResult::Drop {
            total_bytes += ChunkBytes::of_chunks(part, &chunks).undecoded();
            for (_, (_, rem_chunks)) in iter {
                total_bytes += ChunkBytes::of_chunks(part, &rem_chunks).undecoded();
            }
            let empty_sel = Bitmap::new_zeroed(part.nums_rows);
            if stage_idx == 0
                && unpruned
                && let Some(key) = record_leading
            {
                condition_cache::insert(key, part, &empty_sel);
            }
            return Ok(EarlyStagesOutput {
                selection: Some(empty_sel),
                retained: None,
                bytes: total_bytes,
            });
        }

        if range == RangeResult::KeepAll {
            if stage_idx == 0
                && unpruned
                && let Some(key) = record_leading
            {
                let all_true: Bitmap = MutableBitmap::from_len_set(part.nums_rows).into();
                condition_cache::insert(key, part, &all_true);
            }
            if stage.retained_new_indices.is_empty() {
                total_bytes += ChunkBytes::of_chunks(part, &chunks).undecoded();
                prev_retained = project_retained_block(prev_retained, &stage.retained_prev_indices);
                continue;
            }
            let decoded = deserialize_selected(
                &stage.reader,
                part,
                chunks,
                selection.as_ref(),
                selectivity_threshold,
                &mut total_bytes,
                &mut stage.field_levels,
            )?;
            let mut next_ret = decoded.project(&stage.retained_new_indices);
            if let Some(prev) = project_retained_block(prev_retained, &stage.retained_prev_indices)
            {
                next_ret.merge_block(prev);
            }
            prev_retained = Some(next_ret);
            continue;
        }

        // Normal decode + filter evaluation for this stage.
        if selection.is_none()
            && prev_retained.is_none()
            && part.nums_rows > BATCH_ROWS
            && stage.reader.can_parquet_batches()
            && !chunks.is_empty()
        {
            match into_raw_chunks(chunks) {
                Ok(raw) => {
                    let (stage_sel, retained_q, bytes) =
                        run_unfiltered_stage_batches(stage, part, raw, BATCH_ROWS, None)?;
                    total_bytes += bytes;
                    if stage_idx == 0
                        && unpruned
                        && let Some(key) = record_leading
                    {
                        condition_cache::insert(key, part, &stage_sel);
                    }
                    if stage_sel.null_count() == stage_sel.len() {
                        for (_, (_, rem_chunks)) in iter {
                            total_bytes += ChunkBytes::of_chunks(part, &rem_chunks).undecoded();
                        }
                        return Ok(EarlyStagesOutput {
                            selection: Some(stage_sel),
                            retained: None,
                            bytes: total_bytes,
                        });
                    }
                    selection = Some(stage_sel);
                    prev_retained = retained_q
                        .map(BlockQueue::into_concat_block)
                        .transpose()?
                        .flatten();
                    continue;
                }
                Err(whole) => chunks = whole,
            }
        }

        let mut decoded = deserialize_selected(
            &stage.reader,
            part,
            chunks,
            selection.as_ref(),
            selectivity_threshold,
            &mut total_bytes,
            &mut stage.field_levels,
        )?;
        if let Some(prev) = prev_retained.take() {
            decoded.merge_block(prev);
        }
        let local_bitmap: Bitmap = stage.filter.select_to_bitmap(&decoded)?.into();
        let new_sel = match selection.take() {
            Some(prev_sel) => {
                if local_bitmap.null_count() == 0 {
                    prev_sel
                } else {
                    expand(&prev_sel, &local_bitmap)
                }
            }
            None => local_bitmap.clone(),
        };
        if stage_idx == 0
            && unpruned
            && let Some(key) = record_leading
        {
            condition_cache::insert(key, part, &new_sel);
        }
        if new_sel.null_count() == new_sel.len() {
            for (_, (_, rem_chunks)) in iter {
                total_bytes += ChunkBytes::of_chunks(part, &rem_chunks).undecoded();
            }
            return Ok(EarlyStagesOutput {
                selection: Some(new_sel),
                retained: None,
                bytes: total_bytes,
            });
        }
        prev_retained = if stage.retained_eval_indices.is_empty() {
            None
        } else {
            filter_surviving(
                decoded.project(&stage.retained_eval_indices),
                Some(&local_bitmap),
            )?
        };
        selection = Some(new_sel);
    }

    Ok(EarlyStagesOutput {
        selection,
        retained: prev_retained,
        bytes: total_bytes,
    })
}

/// Executes all early stages sequentially in `BATCH_ROWS` batches for `start_batches`.
fn run_early_stages_batched(
    stages: &mut [PrewhereStage],
    stage_chunks: Vec<BatchChunks>,
    part: &FuseBlockPartInfo,
    index_selection: Option<Bitmap>,
    selectivity_threshold: u64,
    batch_rows: usize,
) -> Result<EarlyBatchesResult> {
    let mut selection = index_selection;
    let mut prev_retained: Option<BlockQueue> = None;
    let mut total_bytes = 0usize;

    let mut iter = stages.iter_mut().zip(stage_chunks);
    while let Some((stage, chunks)) = iter.next() {
        let range = stage.evaluate_range(part);
        let chunk_bytes = ChunkBytes::of_buffers(part, &chunks);

        if range == RangeResult::Drop {
            total_bytes += chunk_bytes.undecoded();
            for (_, rem_chunks) in iter {
                total_bytes += ChunkBytes::of_buffers(part, &rem_chunks).undecoded();
            }
            return Ok(EarlyBatchesResult::Empty { bytes: total_bytes });
        }

        if range == RangeResult::KeepAll {
            if stage.retained_new_indices.is_empty() {
                total_bytes += chunk_bytes.undecoded();
                prev_retained =
                    project_retained_queue(prev_retained, &stage.retained_prev_indices);
                continue;
            }
            let row_selection = selection
                .as_ref()
                .filter(|b| should_push_down_row_selection(b, selectivity_threshold))
                .map(RowSelection::from);
            let pushed_down = row_selection.is_some();
            let mut batches = stage.reader.parquet_batches(
                part,
                chunks,
                row_selection.as_ref(),
                batch_rows,
                &mut stage.field_levels,
            )?;
            let mut prev_q = project_retained_queue(prev_retained, &stage.retained_prev_indices);
            let mut next_retained = BlockCoalescer::new(Some(batch_rows));
            let mut row_offset = 0usize;
            let mut decoded_bytes = 0usize;
            let mut decoded_rows = 0usize;
            while let Some(batch) = batches.next_block() {
                let batch = batch?;
                let batch_len = batch.num_rows();
                decoded_bytes += block_logical_bytes(&batch);
                decoded_rows += batch_len;
                let surviving = if pushed_down {
                    (batch_len > 0).then(|| batch.maybe_gc())
                } else {
                    let batch_start = row_offset;
                    row_offset += batch_len;
                    match selection.as_ref() {
                        Some(sel) => {
                            let slice = sel.clone().sliced(batch_start, batch_len);
                            filter_surviving(batch, Some(&slice))?
                        }
                        None => (batch_len > 0).then_some(batch),
                    }
                };
                if let Some(surviving) = surviving {
                    let projected = surviving.project(&stage.retained_new_indices);
                    if let Some(queue) = prev_q.as_mut() {
                        let rows = projected.num_rows();
                        let mut start = 0;
                        while start < rows {
                            let prev_piece = queue.pop_front(rows - start);
                            let len = prev_piece.num_rows();
                            let mut piece = if start == 0 && len == rows {
                                projected.clone()
                            } else {
                                projected.slice(start..start + len)
                            };
                            piece.merge_block(prev_piece);
                            next_retained.push(piece)?;
                            start += len;
                        }
                    } else {
                        next_retained.push(projected)?;
                    }
                }
            }
            if let Some(q) = &prev_q {
                assert!(
                    q.is_empty(),
                    "retained columns must be fully consumed by all-true prewhere stage"
                );
            }
            total_bytes += if pushed_down {
                estimate_block_bytes(decoded_bytes, decoded_rows, part.nums_rows, chunk_bytes)
            } else {
                chunk_bytes.decoded(decoded_bytes)
            };
            prev_retained = Some(next_retained.finish()?);
            continue;
        }

        // Normal batched decode + filter for this stage.
        let decode_batch_rows = if stage.retained_eval_indices.is_empty() && prev_retained.is_none()
        {
            BATCH_ROWS
        } else {
            batch_rows
        };
        if selection.is_none() && prev_retained.is_none() {
            let (stage_sel, retained, bytes) = run_unfiltered_stage_batches(
                stage,
                part,
                chunks,
                decode_batch_rows,
                Some(batch_rows),
            )?;
            total_bytes += bytes;
            if stage_sel.null_count() == stage_sel.len() {
                for (_, rem_chunks) in iter {
                    total_bytes += ChunkBytes::of_buffers(part, &rem_chunks).undecoded();
                }
                return Ok(EarlyBatchesResult::Empty { bytes: total_bytes });
            }
            selection = Some(stage_sel);
            prev_retained = retained;
            continue;
        }

        let row_selection = selection
            .as_ref()
            .filter(|b| should_push_down_row_selection(b, selectivity_threshold))
            .map(RowSelection::from);
        let pushed_down = row_selection.is_some();
        let mut batches = stage.reader.parquet_batches(
            part,
            chunks,
            row_selection.as_ref(),
            decode_batch_rows,
            &mut stage.field_levels,
        )?;
        let expected_rows = selection
            .as_ref()
            .map_or(part.nums_rows, |s| s.len() - s.null_count());
        let mut stage_bits = MutableBitmap::with_capacity(expected_rows);
        let mut next_retained = (!stage.retained_eval_indices.is_empty())
            .then(|| BlockCoalescer::new(Some(batch_rows)));
        let mut row_offset = 0usize;
        let mut decoded_bytes = 0usize;
        let mut decoded_rows = 0usize;

        while let Some(batch) = batches.next_block() {
            let batch = batch?;
            let batch_len = batch.num_rows();
            decoded_bytes += block_logical_bytes(&batch);
            decoded_rows += batch_len;
            let surviving = if pushed_down {
                (batch_len > 0).then(|| batch.maybe_gc())
            } else {
                let batch_start = row_offset;
                row_offset += batch_len;
                match selection.as_ref() {
                    Some(sel) => {
                        let slice = sel.clone().sliced(batch_start, batch_len);
                        filter_surviving(batch, Some(&slice))?
                    }
                    None => (batch_len > 0).then_some(batch),
                }
            };
            if let Some(stage_batch) = surviving {
                if let Some(queue) = prev_retained.as_mut() {
                    let rows = stage_batch.num_rows();
                    let mut start = 0;
                    while start < rows {
                        let prev_piece = queue.pop_front(rows - start);
                        let len = prev_piece.num_rows();
                        let mut piece = if start == 0 && len == rows {
                            stage_batch.clone()
                        } else {
                            stage_batch.slice(start..start + len)
                        };
                        piece.merge_block(prev_piece);
                        let piece_sel: Bitmap = stage.filter.select_to_bitmap(&piece)?.into();
                        stage_bits.extend_from_bitmap(&piece_sel);
                        if let Some(coalescer) = next_retained.as_mut()
                            && let Some(kept) = filter_surviving(
                                piece.project(&stage.retained_eval_indices),
                                Some(&piece_sel),
                            )?
                        {
                            coalescer.push(kept)?;
                        }
                        start += len;
                    }
                } else {
                    let piece_sel: Bitmap = stage.filter.select_to_bitmap(&stage_batch)?.into();
                    stage_bits.extend_from_bitmap(&piece_sel);
                    if let Some(coalescer) = next_retained.as_mut()
                        && let Some(kept) = filter_surviving(
                            stage_batch.project(&stage.retained_eval_indices),
                            Some(&piece_sel),
                        )?
                    {
                        coalescer.push(kept)?;
                    }
                }
            }
        }
        if let Some(q) = &prev_retained {
            assert!(
                q.is_empty(),
                "retained columns must be fully consumed by next prewhere stage"
            );
        }
        total_bytes += if pushed_down {
            estimate_block_bytes(decoded_bytes, decoded_rows, part.nums_rows, chunk_bytes)
        } else {
            chunk_bytes.decoded(decoded_bytes)
        };
        let stage_bitmap: Bitmap = stage_bits.into();
        let new_sel = match selection.take() {
            Some(prev_sel) => {
                if stage_bitmap.null_count() == 0 {
                    prev_sel
                } else {
                    expand(&prev_sel, &stage_bitmap)
                }
            }
            None => stage_bitmap,
        };
        if new_sel.null_count() == new_sel.len() {
            for (_, rem_chunks) in iter {
                total_bytes += ChunkBytes::of_buffers(part, &rem_chunks).undecoded();
            }
            return Ok(EarlyBatchesResult::Empty { bytes: total_bytes });
        }
        selection = Some(new_sel);
        prev_retained = next_retained.map(BlockCoalescer::finish).transpose()?;
    }

    Ok(EarlyBatchesResult::Ready {
        selection,
        retained: prev_retained,
        bytes: total_bytes,
    })
}

fn runtime_filter_column_is_projectable(
    schema: &databend_common_expression::TableSchema,
    name: &str,
) -> bool {
    Projection::from_column_names(schema, &[name]).is_ok()
}

/// Whether `reader` reads the column `name` of a runtime filter.
fn runtime_filter_column_is_read(reader: &BlockReader, name: &str) -> bool {
    let schema = reader.original_schema.as_ref();
    let Ok(projection) = Projection::from_column_names(schema, &[name]) else {
        return false;
    };
    projection
        .project_schema(schema)
        .to_leaf_column_id_set()
        .is_subset(&reader.schema().to_leaf_column_id_set())
}

/// The rows of the block that index pruning selected for output (see
/// `BlockMetaIndex::selected_rows`). `None` when every row is output.
fn selected_rows(part: &FuseBlockPartInfo) -> Option<Bitmap> {
    part.block_meta_index()?.selected_rows(part.nums_rows)
}

/// Decodes `chunks` for the rows `selection` sets and adds the bytes of the whole block to
/// `bytes`. A selective enough selection is pushed down to the decoder; otherwise the block is
/// decoded and then filtered.
fn deserialize_selected(
    reader: &BlockReader,
    part: &FuseBlockPartInfo,
    chunks: HashMap<ColumnId, DataItem>,
    selection: Option<&Bitmap>,
    threshold: u64,
    bytes: &mut usize,
    field_levels: &mut FieldLevelsCache,
) -> Result<DataBlock> {
    if let Some(selection) =
        selection.filter(|selection| should_push_down_row_selection(selection, threshold))
    {
        let chunk_bytes = ChunkBytes::of_chunks(part, &chunks);
        let block = reader.deserialize_part(
            part,
            chunks,
            Some(&RowSelection::from(selection)),
            Some(field_levels),
        )?;
        let block = block.maybe_gc();
        *bytes += estimate_block_bytes(
            block_logical_bytes(&block),
            block.num_rows(),
            part.nums_rows,
            chunk_bytes,
        );
        return Ok(block);
    }
    let chunk_bytes = ChunkBytes::of_chunks(part, &chunks);
    let block = reader.deserialize_part(part, chunks, None, Some(field_levels))?;
    *bytes += chunk_bytes.decoded(block.memory_size());
    match selection {
        Some(selection) => block.filter_with_bitmap(selection),
        None => Ok(block),
    }
}

/// The rows both selections set, where `None` sets every row.
fn and_selection(lhs: Option<Bitmap>, rhs: Option<Bitmap>) -> Option<Bitmap> {
    match (lhs, rhs) {
        (Some(lhs), Some(rhs)) => Some(&lhs & &rhs),
        (selection, None) | (None, selection) => selection,
    }
}

/// Takes the chunks of `column_ids` out of `chunks`, copying those of `shared`, which another
/// stage reads too.
fn take_chunks<V: Clone>(
    chunks: &mut HashMap<ColumnId, V>,
    column_ids: &HashSet<ColumnId>,
    shared: &HashSet<ColumnId>,
) -> HashMap<ColumnId, V> {
    let mut taken = chunks
        .extract_if(|column_id, _| column_ids.contains(column_id) && !shared.contains(column_id))
        .collect::<HashMap<_, _>>();
    taken.extend(
        column_ids
            .intersection(shared)
            .filter_map(|column_id| Some((*column_id, chunks.get(column_id)?.clone()))),
    );
    taken
}

/// The columns that more than one of the stages reading `stages` reads.
fn shared_column_ids<'a>(stages: impl Iterator<Item = &'a HashSet<ColumnId>>) -> HashSet<ColumnId> {
    let mut seen = HashSet::new();
    let mut shared = HashSet::new();
    for column_id in stages.flatten() {
        if !seen.insert(*column_id) {
            shared.insert(*column_id);
        }
    }
    shared
}

/// The raw chunks of `chunks` to decode in batches, or `chunks` back when one of them is a
/// deserialized column of the column array cache.
fn into_raw_chunks(
    chunks: HashMap<ColumnId, DataItem>,
) -> std::result::Result<BatchChunks, HashMap<ColumnId, DataItem>> {
    if chunks.values().any(DataItem::is_column_array) {
        return Err(chunks);
    }
    Ok(chunks
        .into_iter()
        .filter_map(|(column_id, item)| Some((column_id, item.into_raw_data().ok()?)))
        .collect())
}

/// Size of the column chunks as they were read, before decoding.
fn raw_bytes_of_chunks(columns_chunks: &HashMap<ColumnId, DataItem>) -> usize {
    columns_chunks.values().map(raw_bytes_of_item).sum()
}

fn raw_bytes_of_buffers(chunks: &BatchChunks) -> usize {
    chunks.values().map(Buffer::len).sum()
}

fn raw_bytes_of_item(item: &DataItem) -> usize {
    match item {
        DataItem::RawData(buffer) => buffer.len(),
        DataItem::ColumnArray(array) => array.1,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ChunkBytes {
    stats: Option<usize>,
    raw: usize,
}

impl ChunkBytes {
    fn new<'a>(
        part: &FuseBlockPartInfo,
        column_ids: impl Iterator<Item = &'a ColumnId>,
        raw: usize,
    ) -> Self {
        let stats = part.columns_stat.as_ref().and_then(|stats| {
            column_ids
                .map(|id| stats.get(id).map(|stat| stat.in_memory_size as usize))
                .sum::<Option<usize>>()
        });
        ChunkBytes { stats, raw }
    }

    fn of_chunks(part: &FuseBlockPartInfo, chunks: &HashMap<ColumnId, DataItem>) -> Self {
        Self::new(part, chunks.keys(), raw_bytes_of_chunks(chunks))
    }

    fn of_buffers(part: &FuseBlockPartInfo, chunks: &BatchChunks) -> Self {
        Self::new(part, chunks.keys(), raw_bytes_of_buffers(chunks))
    }

    fn undecoded(&self) -> usize {
        self.stats.unwrap_or(self.raw)
    }

    fn decoded(&self, decoded_bytes: usize) -> usize {
        self.stats.unwrap_or(decoded_bytes)
    }

    fn pending(&self, decoded_bytes: usize) -> usize {
        self.stats
            .map_or(decoded_bytes, |stats| decoded_bytes.min(stats))
    }
}

/// Estimate the uncompressed size of some columns for the whole block when
/// only `decoded_rows` of them were materialized, by scaling `decoded_bytes`
/// up to `total_rows`.
///
/// Falls back to `raw_bytes` (the size of the column chunks that were read)
/// when nothing was decoded, so blocks whose rows are all filtered out still
/// account for the data that was read for them.
fn estimate_block_bytes(
    decoded_bytes: usize,
    decoded_rows: usize,
    total_rows: usize,
    chunk_bytes: ChunkBytes,
) -> usize {
    if let Some(stats) = chunk_bytes.stats {
        return stats;
    }
    if decoded_rows >= total_rows && total_rows > 0 {
        return decoded_bytes;
    }
    if decoded_rows == 0 || total_rows == 0 {
        return chunk_bytes.raw;
    }
    ((decoded_bytes as u128 * total_rows as u128) / decoded_rows as u128) as usize
}

fn block_logical_bytes(block: &DataBlock) -> usize {
    // Adjacent batches can reference the same page; count logical decoded bytes.
    block
        .columns()
        .iter()
        .map(|entry| entry.memory_size_with_options(true))
        .sum()
}

/// The batches of one block from [`ReadState::start_batches`], decoded as they are pulled:
/// each pull decompresses and decodes the pages of one more batch, and the pages of the
/// batches already pulled are released as soon as downstream drops them. The compressed
/// column chunks stay alive until the last batch.
///
/// Passes whose selection may be pushed down as a `RowSelection` run over the whole block
/// up front: the early prewhere stage (for both [`ReadPlan::PreOnly`] and
/// [`ReadPlan::TwoStage`]) holds its selection and any surviving retained early columns until
/// the late prewhere batches consume them, and [`ReadPlan::TwoStage`] likewise holds the
/// combined selection and surviving output prewhere columns until the remaining columns catch
/// up with them.
pub(crate) struct BlockBatches {
    stage: BatchStage,
    nums_rows: usize,
    /// Scan bytes of the stages that are done.
    bytes: usize,
}

enum BatchStage {
    /// [`ReadPlan::PreOnly`]: filters each batch of the prewhere columns as it is decoded.
    Pre {
        stage: PreStage,
        offset_cursor: Option<RowOffsetCursor>,
    },
    /// [`ReadPlan::PreOnly`] when the final `pre_reader` stage was skipped via min/max all-true
    /// and none of `pre_reader`'s newly decoded columns are needed for output or runtime filters.
    PreSkipped {
        queue: Option<BlockQueue>,
        output_indices: Option<Vec<usize>>,
        remaining_rows: usize,
        offset_cursor: Option<RowOffsetCursor>,
    },
    /// [`ReadPlan::RemainOnly`] and the second pass of [`ReadPlan::TwoStage`].
    Remain(RemainStage),
    Done,
}

enum PreStageStart {
    Empty {
        bytes: usize,
    },
    SkipPre {
        selection: Option<Bitmap>,
        retained: Option<BlockQueue>,
        bytes: usize,
    },
    Ready {
        stage: PreStage,
        early_bytes: usize,
    },
}

#[allow(clippy::too_many_arguments)]
fn start_pre_stage(
    early_stages: &mut [PrewhereStage],
    pre_reader: &Arc<BlockReader>,
    pre_range_check: Option<&StageRangeCheck>,
    pre_has_output_or_rf_columns: bool,
    selectivity_threshold: u64,
    batch_rows: usize,
    part: &FuseBlockPartInfo,
    early_chunks: Vec<BatchChunks>,
    pre_chunks: BatchChunks,
    index_selection: Option<Bitmap>,
    field_levels: &mut FieldLevelsCache,
) -> Result<PreStageStart> {
    let chunk_bytes = ChunkBytes::of_buffers(part, &pre_chunks);
    let pre_range = pre_range_check.map_or(RangeResult::KeepSome, |check| check.evaluate(part));
    let skip_filter = pre_range == RangeResult::KeepAll;

    if !early_stages.is_empty() {
        let (selection, retained, early_bytes) = match run_early_stages_batched(
            early_stages,
            early_chunks,
            part,
            index_selection,
            selectivity_threshold,
            batch_rows,
        )? {
            EarlyBatchesResult::Empty { bytes } => {
                return Ok(PreStageStart::Empty {
                    bytes: bytes + chunk_bytes.undecoded(),
                });
            }
            EarlyBatchesResult::Ready {
                selection,
                retained,
                bytes,
            } => (selection, retained, bytes),
        };
        if pre_range == RangeResult::Drop {
            return Ok(PreStageStart::Empty {
                bytes: early_bytes + chunk_bytes.undecoded(),
            });
        }
        if skip_filter && !pre_has_output_or_rf_columns {
            return Ok(PreStageStart::SkipPre {
                selection,
                retained,
                bytes: early_bytes + chunk_bytes.undecoded(),
            });
        }
        let row_selection = selection
            .as_ref()
            .filter(|b| should_push_down_row_selection(b, selectivity_threshold))
            .map(RowSelection::from);
        let batches = pre_reader.parquet_batches(
            part,
            pre_chunks,
            row_selection.as_ref(),
            batch_rows,
            field_levels,
        )?;
        return Ok(PreStageStart::Ready {
            stage: PreStage {
                batches,
                early_selection: selection,
                pushed_down: row_selection.is_some(),
                retained_early: retained,
                index_selection: None,
                skip_filter,
                row_offset: 0,
                decoded_bytes: 0,
                decoded_rows: 0,
                chunk_bytes,
            },
            early_bytes,
        });
    }
    if pre_range == RangeResult::Drop {
        return Ok(PreStageStart::Empty {
            bytes: chunk_bytes.undecoded(),
        });
    }
    if skip_filter && !pre_has_output_or_rf_columns {
        return Ok(PreStageStart::SkipPre {
            selection: index_selection,
            retained: None,
            bytes: chunk_bytes.undecoded(),
        });
    }
    let batches = pre_reader.parquet_batches(part, pre_chunks, None, batch_rows, field_levels)?;
    Ok(PreStageStart::Ready {
        stage: PreStage {
            batches,
            early_selection: None,
            pushed_down: false,
            retained_early: None,
            index_selection,
            skip_filter,
            row_offset: 0,
            decoded_bytes: 0,
            decoded_rows: 0,
            chunk_bytes,
        },
        early_bytes: 0,
    })
}

struct PreStage {
    batches: ParquetBatches,
    /// Rows surviving the early stages (already intersected with index selection), `None` when
    /// no early stage narrowed the rows.
    early_selection: Option<Bitmap>,
    /// Whether `early_selection` was pushed down to `batches`.
    pushed_down: bool,
    /// Retained early columns in `early_selection` row order, merged onto each late batch.
    retained_early: Option<BlockQueue>,
    /// Index selection to apply per batch when there is no early stage.
    index_selection: Option<Bitmap>,
    /// Whether min/max statistics already proved the final prewhere filter true for every row.
    skip_filter: bool,
    /// First row of the next batch in the block, when `pushed_down` is false.
    row_offset: usize,
    decoded_bytes: usize,
    decoded_rows: usize,
    chunk_bytes: ChunkBytes,
}

impl PreStage {
    /// Decodes one batch from `pre_reader`, filters by `early_selection` if not pushed down,
    /// pairs with `retained_early` if present, and invokes `on_piece` for each resulting piece
    /// in `prewhere_schema` order. Returns `false` once all batches have been decoded.
    fn next_pieces(
        &mut self,
        mut on_piece: impl FnMut(DataBlock, Option<Bitmap>) -> Result<()>,
    ) -> Result<bool> {
        let Some(batch) = self.batches.next_block() else {
            if let Some(q) = &self.retained_early {
                assert!(
                    q.is_empty(),
                    "retained early columns must be fully consumed by late prewhere batches"
                );
            }
            return Ok(false);
        };
        let batch = batch?;
        let batch_len = batch.num_rows();
        self.decoded_bytes += block_logical_bytes(&batch);
        self.decoded_rows += batch_len;

        let (surviving, idx_slice) = if self.pushed_down {
            debug_assert!(self.index_selection.is_none());
            ((batch_len > 0).then(|| batch.maybe_gc()), None)
        } else {
            let batch_start = self.row_offset;
            self.row_offset += batch_len;
            if let Some(early_sel) = self.early_selection.as_ref() {
                debug_assert!(self.index_selection.is_none());
                let slice = early_sel.clone().sliced(batch_start, batch_len);
                (filter_surviving(batch, Some(&slice))?, None)
            } else {
                let idx_slice = self
                    .index_selection
                    .as_ref()
                    .map(|rows| rows.clone().sliced(batch_start, batch_len));
                ((batch_len > 0).then_some(batch), idx_slice)
            }
        };

        if let Some(late_batch) = surviving {
            if let Some(queue) = self.retained_early.as_mut() {
                debug_assert!(idx_slice.is_none());
                let rows = late_batch.num_rows();
                let mut start = 0;
                while start < rows {
                    let early = queue.pop_front(rows - start);
                    let len = early.num_rows();
                    let mut piece = if start == 0 && len == rows {
                        late_batch.clone()
                    } else {
                        late_batch.slice(start..start + len)
                    };
                    piece.merge_block(early);
                    on_piece(piece, None)?;
                    start += len;
                }
            } else {
                on_piece(late_batch, idx_slice)?;
            }
        }
        Ok(true)
    }

    fn scan_bytes(&self, nums_rows: usize) -> usize {
        if self.pushed_down {
            estimate_block_bytes(
                self.decoded_bytes,
                self.decoded_rows,
                nums_rows,
                self.chunk_bytes,
            )
        } else {
            self.chunk_bytes.decoded(self.decoded_bytes)
        }
    }
}

struct RemainStage {
    batches: ParquetBatches,
    /// The rows of the block surviving the filters, `None` when all do.
    selection: Option<Bitmap>,
    /// Whether `selection` was pushed down to the reader, which then decodes only the
    /// surviving rows.
    pushed_down: bool,
    assembler: RemainAssembler,
    offset_cursor: Option<RowOffsetCursor>,
    /// First row of the next batch in the block, when `selection` is not pushed down.
    row_offset: usize,
    decoded_bytes: usize,
    decoded_rows: usize,
    chunk_bytes: ChunkBytes,
}

impl RemainStage {
    fn scan_bytes(&self, nums_rows: usize) -> usize {
        if self.pushed_down {
            estimate_block_bytes(
                self.decoded_bytes,
                self.decoded_rows,
                nums_rows,
                self.chunk_bytes,
            )
        } else {
            self.chunk_bytes.decoded(self.decoded_bytes)
        }
    }
}

impl BlockBatches {
    /// Decodes the next batch of the block and returns its output blocks, none when the filters
    /// drop all its rows; `None` once the block is done.
    pub(crate) fn next_batches(
        &mut self,
        state: &mut ReadState,
    ) -> Result<Option<Vec<ReadStateBatch>>> {
        let mut out = Vec::new();
        match &mut self.stage {
            BatchStage::Done => return Ok(None),
            BatchStage::Pre {
                stage,
                offset_cursor,
            } => {
                let ReadPlan::PreOnly { output_indices } = &state.plan else {
                    unreachable!("prewhere-only batches come from ReadPlan::PreOnly");
                };
                let mut filter_eval = FilterEvaluator {
                    filter: (!stage.skip_filter)
                        .then_some(state.prewhere_executor.as_mut())
                        .flatten(),
                    runtime_filters: &state.runtime_filters,
                    func_ctx: &state.func_ctx,
                };
                let has_more = stage.next_pieces(|piece, idx_slice| {
                    let piece_len = piece.num_rows();
                    let piece_sel = filter_eval.eval_selection(&piece, piece_len, idx_slice)?;
                    let offsets = offset_cursor
                        .as_mut()
                        .map(|c| c.take_filtered(piece_len, piece_sel.as_ref()));
                    if let Some(block) =
                        project_and_filter(piece, output_indices.as_deref(), piece_sel.as_ref())?
                    {
                        out.push(ReadStateBatch { block, offsets });
                    }
                    Ok(())
                })?;
                if !has_more {
                    self.bytes += stage.scan_bytes(self.nums_rows);
                    self.stage = BatchStage::Done;
                    return Ok(None);
                }
            }
            BatchStage::PreSkipped {
                queue,
                output_indices,
                remaining_rows,
                offset_cursor,
            } => {
                if let Some(q) = queue.as_mut() {
                    if q.is_empty() {
                        self.stage = BatchStage::Done;
                        return Ok(None);
                    }
                    let piece = q.pop_front(BATCH_ROWS);
                    let rows = piece.num_rows();
                    let block = project_block(piece, output_indices.as_deref());
                    let offsets = offset_cursor.as_mut().map(|c| c.take(rows));
                    out.push(ReadStateBatch { block, offsets });
                } else {
                    if *remaining_rows == 0 {
                        self.stage = BatchStage::Done;
                        return Ok(None);
                    }
                    let rows = (*remaining_rows).min(BATCH_ROWS);
                    *remaining_rows -= rows;
                    let block = DataBlock::empty_with_rows(rows);
                    let offsets = offset_cursor.as_mut().map(|c| c.take(rows));
                    out.push(ReadStateBatch { block, offsets });
                }
            }
            BatchStage::Remain(stage) => {
                let Some(batch) = stage.batches.next_block() else {
                    stage.assembler.assert_drained();
                    self.bytes += stage.scan_bytes(self.nums_rows);
                    self.stage = BatchStage::Done;
                    return Ok(None);
                };
                let batch = batch?;
                let batch_len = batch.num_rows();
                stage.decoded_bytes += block_logical_bytes(&batch);
                stage.decoded_rows += batch_len;

                let surviving = if stage.pushed_down {
                    (batch_len > 0).then(|| batch.maybe_gc())
                } else {
                    let slice = stage
                        .selection
                        .as_ref()
                        .map(|b| b.clone().sliced(stage.row_offset, batch_len));
                    stage.row_offset += batch_len;
                    filter_surviving(batch, slice.as_ref())?
                };

                if let Some(remain_batch) = surviving {
                    let offset_cursor = &mut stage.offset_cursor;
                    stage.assembler.assemble(remain_batch, |block| {
                        let offsets = offset_cursor.as_mut().map(|c| c.take(block.num_rows()));
                        out.push(ReadStateBatch { block, offsets });
                    });
                }
            }
        }
        Ok(Some(out))
    }

    /// The scan workload of the block so far, see [`BlockScanStats`]: all its rows, and the
    /// bytes of the batches decoded so far. It never decreases, so callers can report the
    /// increase after each batch; once the block is done it matches whole-block decoding,
    /// which scales the bytes decoded with a pushed-down selection up to the block.
    pub(crate) fn scan_stats(&self) -> BlockScanStats {
        let pending = match &self.stage {
            BatchStage::Pre { stage, .. } => stage.chunk_bytes.pending(stage.decoded_bytes),
            BatchStage::Remain(stage) => stage.chunk_bytes.pending(stage.decoded_bytes),
            BatchStage::PreSkipped { .. } | BatchStage::Done => 0,
        };
        BlockScanStats {
            rows: self.nums_rows,
            bytes: self.bytes + pending,
        }
    }
}

#[derive(Clone, Copy)]
enum ColumnSource {
    Pre(usize),
    Remain(usize),
}

/// Static execution plan and column layout for a [`ReadState`], computed once from the
/// pre/remain/output schemas so per-block decoding never rebuilds schemas or re-derives
/// stage flags.
enum ReadPlan {
    Empty,
    RemainOnly {
        output_indices: Option<Vec<usize>>,
    },
    PreOnly {
        output_indices: Option<Vec<usize>>,
    },
    TwoStage {
        pre_output_indices: Vec<usize>,
        merge_sources: Vec<ColumnSource>,
    },
}

impl ReadPlan {
    fn new(
        pre_schema: &DataSchema,
        remain_schema: &DataSchema,
        output_schema: &DataSchema,
        use_single_prewhere_reader: bool,
    ) -> Result<Self> {
        let has_pre = !pre_schema.fields().is_empty();
        let has_remain = !use_single_prewhere_reader && !remain_schema.fields().is_empty();
        match (has_pre, has_remain) {
            (false, false) => Ok(Self::Empty),
            (false, true) => Ok(Self::RemainOnly {
                output_indices: identity_or_indices(remain_schema, output_schema)?,
            }),
            (true, false) => Ok(Self::PreOnly {
                output_indices: identity_or_indices(pre_schema, output_schema)?,
            }),
            (true, true) => {
                let mut pre_output_indices = Vec::new();
                let mut pre_pos_by_name = HashMap::new();
                for (i, field) in pre_schema.fields().iter().enumerate() {
                    if output_schema.index_of(field.name()).is_ok() {
                        pre_pos_by_name.insert(field.name().as_str(), pre_output_indices.len());
                        pre_output_indices.push(i);
                    }
                }
                let merge_sources = output_schema
                    .fields()
                    .iter()
                    .map(|field| {
                        if let Some(&pos) = pre_pos_by_name.get(field.name().as_str()) {
                            Ok(ColumnSource::Pre(pos))
                        } else {
                            Ok(ColumnSource::Remain(remain_schema.index_of(field.name())?))
                        }
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(Self::TwoStage {
                    pre_output_indices,
                    merge_sources,
                })
            }
        }
    }
}

fn identity_or_indices(src: &DataSchema, dst: &DataSchema) -> Result<Option<Vec<usize>>> {
    let indices: Vec<usize> = dst
        .fields()
        .iter()
        .map(|f| src.index_of(f.name()))
        .collect::<Result<_>>()?;
    let is_identity =
        src.fields().len() == indices.len() && indices.iter().enumerate().all(|(i, &j)| i == j);
    Ok((!is_identity).then_some(indices))
}

fn project_block(block: DataBlock, indices: Option<&[usize]>) -> DataBlock {
    match indices {
        None => block,
        Some(indices) => {
            let entries = indices
                .iter()
                .map(|&i| block.get_by_offset(i).clone())
                .collect();
            DataBlock::new(entries, block.num_rows())
        }
    }
}

fn merge_blocks(
    pre: Option<&DataBlock>,
    remain: &DataBlock,
    sources: &[ColumnSource],
) -> DataBlock {
    let entries = sources
        .iter()
        .map(|&src| match src {
            ColumnSource::Pre(i) => pre
                .expect("kept pre block must exist for Pre column source")
                .get_by_offset(i)
                .clone(),
            ColumnSource::Remain(i) => remain.get_by_offset(i).clone(),
        })
        .collect();
    DataBlock::new(entries, remain.num_rows())
}

enum RemainAssembler {
    RemainOnly(Option<Vec<usize>>),
    Merge {
        kept_pre: Option<BlockQueue>,
        sources: Vec<ColumnSource>,
    },
}

impl RemainAssembler {
    /// Emits the output blocks of one remain batch, in row order.
    ///
    /// With pushed-down `RowSelection`, remain batches hold `batch_rows` selected rows and
    /// do not line up with the kept prewhere blocks, which hold the rows surviving each
    /// prewhere batch. The remain batch is then sliced at the kept block boundaries instead
    /// of concatenating kept blocks, so neither side is copied: a batch yields at most one
    /// more block than the kept blocks it spans.
    fn assemble(&mut self, remain: DataBlock, mut emit: impl FnMut(DataBlock)) {
        match self {
            Self::RemainOnly(indices) => emit(project_block(remain, indices.as_deref())),
            Self::Merge {
                kept_pre: None,
                sources,
            } => emit(merge_blocks(None, &remain, sources)),
            Self::Merge {
                kept_pre: Some(queue),
                sources,
            } => {
                let rows = remain.num_rows();
                let mut start = 0;
                while start < rows {
                    let pre = queue.pop_front(rows - start);
                    let len = pre.num_rows();
                    let remain_rows = if len == rows {
                        remain.clone()
                    } else {
                        remain.slice(start..start + len)
                    };
                    emit(merge_blocks(Some(&pre), &remain_rows, sources));
                    start += len;
                }
            }
        }
    }

    fn assert_drained(&self) {
        if let Self::Merge {
            kept_pre: Some(q), ..
        } = self
        {
            assert!(
                q.is_empty(),
                "kept prewhere rows must be fully consumed by remain batches"
            );
        }
    }
}

/// Split-borrow view over [`ReadState`]'s filter state so prewhere/runtime filters can be
/// evaluated while borrowing `pre_reader`, `remain_reader`, and `plan` immutably.
struct FilterEvaluator<'a> {
    filter: Option<&'a mut FilterExecutor>,
    runtime_filters: &'a [BloomRuntimeFilterRef],
    func_ctx: &'a FunctionContext,
}

impl FilterEvaluator<'_> {
    fn eval_prewhere(&mut self, block: &DataBlock) -> Result<Option<MutableBitmap>> {
        self.filter
            .as_deref_mut()
            .map(|filter| filter.select_to_bitmap(block))
            .transpose()
    }

    /// Evaluates static prewhere, Bloom runtime filters, and optional index row selection
    /// on `block` (`num_rows` rows). Expensive runtime-filter probe expressions run only on
    /// rows surviving prewhere, then expand back to `block`'s row positions.
    fn eval_selection(
        &mut self,
        block: &DataBlock,
        num_rows: usize,
        index_selection: Option<Bitmap>,
    ) -> Result<Option<Bitmap>> {
        let filter_bitmap = self.eval_prewhere(block)?.map(Bitmap::from);
        let runtime_filter_bitmap = match &filter_bitmap {
            Some(filter_bitmap) if !self.runtime_filters.is_empty() => {
                let filtered_block = if filter_bitmap.null_count() == 0 {
                    block.clone()
                } else {
                    block.clone().filter_with_bitmap(filter_bitmap)?
                };
                eval_runtime_filters(
                    self.runtime_filters,
                    self.func_ctx,
                    &filtered_block,
                    filtered_block.num_rows(),
                )?
                .map(|runtime_bitmap| expand(filter_bitmap, &runtime_bitmap.into()))
            }
            // Preserve the profile entry even when there is no Bloom filter to evaluate.
            _ => eval_runtime_filters(self.runtime_filters, self.func_ctx, block, num_rows)?
                .map(Bitmap::from),
        };

        let selection = and_selection(filter_bitmap, runtime_filter_bitmap);
        Ok(and_selection(selection, index_selection))
    }
}

fn eval_runtime_filters(
    runtime_filters: &[BloomRuntimeFilterRef],
    func_ctx: &FunctionContext,
    block: &DataBlock,
    num_rows: usize,
) -> Result<Option<MutableBitmap>> {
    let bloom_start = Instant::now();

    let mut bitmaps = vec![];
    let evaluator = Evaluator::new(block, func_ctx, &BUILTIN_FUNCTIONS);
    let eval_c = |e: &Expr<FieldIndex>, enc| -> Result<_> {
        let v = evaluator
            .partial_run(e, None, &mut EvaluateOptions::default(), enc)
            .map_err(|err| Evaluator::map_err(err, e))?;
        Ok(v.convert_to_full_column(e.data_type(), num_rows))
    };
    for runtime_filter in runtime_filters {
        if runtime_filter.stats.bloom_disabled() {
            continue;
        }
        let filter_start = Instant::now();
        let bitmap = match &runtime_filter.kind {
            RuntimeFilterPredicateRef::Bloom { probe_expr, filter } => {
                ExprBloomFilter::new(filter).apply(eval_c(probe_expr, true)?)?
            }
            RuntimeFilterPredicateRef::Exact {
                probe_exprs,
                filter,
            } => {
                let cols = probe_exprs
                    .iter()
                    .map(|e| eval_c(e, false))
                    .collect::<Result<Vec<_>>>()?;
                filter
                    .filter_columns(&cols, num_rows)?
                    .into_mut()
                    .right_or_else(Bitmap::make_mut)
            }
        };
        runtime_filter.stats.record_bloom(
            filter_start.elapsed().as_nanos() as u64,
            bitmap.null_count() as u64,
            bitmap.len() as u64,
            runtime_filter.sample_rows,
        );
        bitmaps.push(bitmap);
    }

    let result_bitmap = bitmaps.into_iter().reduce(|acc, b| {
        let rhs: Bitmap = b.into();
        acc & &rhs
    });

    let bloom_duration = bloom_start.elapsed();
    Profile::record_usize_profile(
        ProfileStatisticsName::RuntimeFilterBloomTime,
        bloom_duration.as_nanos() as usize,
    );

    Ok(result_bitmap)
}

fn project_and_filter(
    block: DataBlock,
    indices: Option<&[usize]>,
    selection: Option<&Bitmap>,
) -> Result<Option<DataBlock>> {
    if block.num_rows() == 0 || selection.is_some_and(|b| b.null_count() == b.len()) {
        return Ok(None);
    }
    let projected = project_block(block, indices);
    filter_surviving(projected, selection)
}

fn filter_surviving(block: DataBlock, selection: Option<&Bitmap>) -> Result<Option<DataBlock>> {
    if block.num_rows() == 0 {
        return Ok(None);
    }
    match selection {
        None => Ok(Some(block)),
        Some(b) if b.null_count() == b.len() => Ok(None),
        Some(b) if b.null_count() == 0 => Ok(Some(block)),
        Some(b) => Ok(Some(block.filter_with_bitmap(b)?)),
    }
}

/// Yields original block row offsets in chunks of `count` surviving rows.
enum RowOffsetCursor {
    Contiguous(usize),
    /// The rows `selection` sets: the rest of a run already started, then the runs from
    /// row `scan` on. Each bit is scanned once over the whole block.
    Selected {
        selection: Bitmap,
        pending: Option<(usize, usize)>,
        scan: usize,
    },
}

impl RowOffsetCursor {
    fn new(selection: Option<Bitmap>) -> Self {
        match selection {
            None => Self::Contiguous(0),
            Some(selection) => Self::Selected {
                selection,
                pending: None,
                scan: 0,
            },
        }
    }

    fn take(&mut self, count: usize) -> RoaringTreemap {
        let mut offsets = RoaringTreemap::new();
        self.consume(count, Some(&mut offsets));
        offsets
    }

    /// Advances by `count` rows and returns the original block row offsets of the rows that
    /// `filter` selects (all `count` rows when `filter` is `None`).
    fn take_filtered(&mut self, count: usize, filter: Option<&Bitmap>) -> RoaringTreemap {
        match filter {
            None => self.take(count),
            Some(bitmap) => {
                debug_assert_eq!(bitmap.len(), count);
                if bitmap.null_count() == 0 {
                    return self.take(count);
                }
                if bitmap.null_count() == count {
                    self.consume(count, None);
                    return RoaringTreemap::new();
                }
                let mut offsets = RoaringTreemap::new();
                let mut pos = 0;
                for (start, len) in SlicesIterator::new(bitmap) {
                    if start > pos {
                        self.consume(start - pos, None);
                    }
                    self.consume(len, Some(&mut offsets));
                    pos = start + len;
                }
                if pos < count {
                    self.consume(count - pos, None);
                }
                offsets
            }
        }
    }

    fn consume(&mut self, count: usize, mut out: Option<&mut RoaringTreemap>) {
        if count == 0 {
            return;
        }
        match self {
            Self::Contiguous(next) => {
                if let Some(offsets) = out {
                    offsets.insert_range(*next as u64..(*next + count) as u64);
                }
                *next += count;
            }
            Self::Selected {
                selection,
                pending,
                scan,
            } => {
                let mut remaining = count;
                while remaining > 0 {
                    let (start, len) = match pending.take() {
                        Some(run) => run,
                        None => {
                            let start = find_bit(selection, *scan, true);
                            assert!(
                                start < selection.len(),
                                "bitmap selection must cover every decoded row"
                            );
                            let end = find_bit(selection, start, false);
                            *scan = end;
                            (start, end - start)
                        }
                    };
                    let take = remaining.min(len);
                    if let Some(offsets) = out.as_deref_mut() {
                        offsets.insert_range(start as u64..(start + take) as u64);
                    }
                    remaining -= take;
                    if take < len {
                        *pending = Some((start + take, len - take));
                    }
                }
            }
        }
    }
}

/// The first row from `from` on whose bit in `bitmap` is `value`, or the length of `bitmap`.
fn find_bit(bitmap: &Bitmap, from: usize, value: bool) -> usize {
    let (bytes, offset, len) = bitmap.as_slice();
    let mut row = from;
    while row < len {
        let bit = offset + row;
        let byte = if value {
            bytes[bit / 8]
        } else {
            !bytes[bit / 8]
        };
        let rest = byte >> (bit % 8);
        if rest != 0 {
            return (row + rest.trailing_zeros() as usize).min(len);
        }
        row += 8 - bit % 8;
    }
    len
}

/// FIFO queue of filtered prewhere batches, consumed in row order by the remain batches
/// without copying.
#[derive(Default)]
struct BlockQueue {
    blocks: VecDeque<DataBlock>,
    offset: usize,
}

impl BlockQueue {
    fn push(&mut self, block: DataBlock) {
        self.blocks.push_back(block);
    }

    fn is_empty(&self) -> bool {
        self.blocks.is_empty()
    }

    /// Removes the next at most `max_rows` rows, all from the front block: the whole
    /// block when it fits, else a zero-copy slice of it.
    fn pop_front(&mut self, max_rows: usize) -> DataBlock {
        let front = self
            .blocks
            .front()
            .expect("prewhere blocks must match remaining rows");
        let end = front.num_rows().min(self.offset + max_rows);
        if self.offset == 0 && end == front.num_rows() {
            return self.blocks.pop_front().unwrap();
        }
        let piece = front.slice(self.offset..end);
        if end == front.num_rows() {
            self.blocks.pop_front();
            self.offset = 0;
        } else {
            self.offset = end;
        }
        piece
    }

    fn into_concat_block(mut self) -> Result<Option<DataBlock>> {
        debug_assert_eq!(self.offset, 0);
        if self.blocks.len() > 1 {
            let blocks: Vec<DataBlock> = self.blocks.into_iter().collect();
            Ok(Some(DataBlock::concat(&blocks)?))
        } else {
            Ok(self.blocks.pop_front())
        }
    }

    fn project_indices(self, indices: &BTreeSet<FieldIndex>) -> Self {
        debug_assert_eq!(self.offset, 0);
        let blocks = self
            .blocks
            .into_iter()
            .map(|b| {
                if indices.len() == b.num_columns() {
                    b
                } else {
                    b.project(indices)
                }
            })
            .collect();
        Self { blocks, offset: 0 }
    }

    fn project_ordered(self, indices: &[usize]) -> Self {
        debug_assert_eq!(self.offset, 0);
        let blocks = self
            .blocks
            .into_iter()
            .map(|b| project_block(b, Some(indices)))
            .collect();
        Self { blocks, offset: 0 }
    }
}

/// Accumulates filtered blocks into a [`BlockQueue`], optionally coalescing consecutive
/// blocks whose combined row count stays within `max_rows`.
struct BlockCoalescer {
    queue: BlockQueue,
    pending: Vec<DataBlock>,
    pending_rows: usize,
    max_rows: Option<usize>,
}

impl BlockCoalescer {
    fn new(max_rows: Option<usize>) -> Self {
        Self {
            queue: BlockQueue::default(),
            pending: Vec::new(),
            pending_rows: 0,
            max_rows,
        }
    }

    fn push(&mut self, block: DataBlock) -> Result<()> {
        let Some(max_rows) = self.max_rows else {
            self.queue.push(block);
            return Ok(());
        };
        let rows = block.num_rows();
        if !self.pending.is_empty() && self.pending_rows + rows > max_rows {
            self.flush()?;
        }
        if self.pending.is_empty() && rows >= max_rows {
            self.queue.push(block);
        } else {
            self.pending_rows += rows;
            self.pending.push(block);
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if self.pending.len() == 1 {
            self.queue.push(self.pending.pop().unwrap());
        } else if !self.pending.is_empty() {
            self.queue.push(DataBlock::concat(&self.pending)?);
            self.pending.clear();
        }
        self.pending_rows = 0;
        Ok(())
    }

    fn finish(mut self) -> Result<BlockQueue> {
        self.flush()?;
        Ok(self.queue)
    }
}

fn should_push_down_row_selection(bitmap: &Bitmap, threshold: u64) -> bool {
    let total_rows = bitmap.len();
    if threshold == 0 || total_rows == 0 {
        return false;
    }
    let selected_rows = total_rows - bitmap.null_count();
    (selected_rows as u128) * 100 < (total_rows as u128) * (threshold as u128)
        && !RowSelection::decodes_all_rows(bitmap)
}

#[cfg(test)]
mod tests {
    use databend_common_expression::ColumnRef;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::type_check::check_function;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::MutableBitmap;
    use databend_common_expression::types::NumberDataType;

    use super::*;

    #[test]
    fn test_should_push_down_row_selection() {
        let sparse_bitmap: Bitmap = (0..1000).map(|i| (400..500).contains(&i)).collect();

        assert!(should_push_down_row_selection(&sparse_bitmap, 50));
        assert!(!should_push_down_row_selection(&sparse_bitmap, 10));
        assert!(!should_push_down_row_selection(&sparse_bitmap, 0));

        let dense_bitmap: Bitmap = MutableBitmap::from_len_set(5).into();
        assert!(!should_push_down_row_selection(&dense_bitmap, 100));

        let fragmented_bitmap: Bitmap = (0..1000).map(|i| i % 20 < 2).collect();
        assert!(!should_push_down_row_selection(&fragmented_bitmap, 100));

        let fragmented_part: Bitmap = (0..1000)
            .map(|i| i % 20 < 2 && (300..633).contains(&i))
            .collect();
        assert!(should_push_down_row_selection(&fragmented_part, 100));
    }

    #[test]
    fn test_estimate_block_bytes() {
        let raw = ChunkBytes {
            stats: None,
            raw: 7,
        };
        // Scales decoded bytes up to the whole block.
        assert_eq!(estimate_block_bytes(40, 2, 10, raw), 200);
        // Fully decoded block is reported as is.
        assert_eq!(estimate_block_bytes(40, 10, 10, raw), 40);
        assert_eq!(estimate_block_bytes(40, 12, 10, raw), 40);
        // Nothing decoded: fall back to the raw chunk sizes that were read.
        assert_eq!(estimate_block_bytes(0, 0, 10, raw), 7);

        // With statistics, their size is reported: a dictionary column decoded for a single
        // row is as large as for the whole block.
        let stats = ChunkBytes {
            stats: Some(50),
            raw: 7,
        };
        assert_eq!(estimate_block_bytes(40, 1, 10, stats), 50);
        assert_eq!(estimate_block_bytes(0, 0, 10, stats), 50);
        assert_eq!(estimate_block_bytes(40, 10, 10, stats), 50);
    }

    #[test]
    fn test_add_decoded_bytes() {
        let mut stats = BlockScanStats {
            rows: 10,
            bytes: 100,
        };
        // Fully decoded columns are added as is.
        stats.add_decoded_bytes(50, 10);
        assert_eq!(stats.bytes, 150);
        // Columns decoded for a subset of rows are scaled to the block.
        stats.add_decoded_bytes(10, 2);
        assert_eq!(stats.bytes, 200);
        // Nothing decoded leaves the stats untouched.
        stats.add_decoded_bytes(0, 0);
        assert_eq!(stats.bytes, 200);
    }

    #[test]
    fn test_raw_bytes_of_chunks() {
        let mut chunks = HashMap::new();
        chunks.insert(0, DataItem::RawData(opendal::Buffer::from(vec![0u8; 16])));
        chunks.insert(1, DataItem::RawData(opendal::Buffer::from(vec![0u8; 8])));
        assert_eq!(raw_bytes_of_chunks(&chunks), 24);
        assert_eq!(raw_bytes_of_chunks(&HashMap::new()), 0);
    }

    #[test]
    fn test_threshold_zero_disables_row_selection_pushdown() {
        let mut sparse_bitmap = MutableBitmap::from_len_zeroed(5);
        sparse_bitmap.set(2, true);
        let sparse_bitmap: Bitmap = sparse_bitmap.into();

        assert!(!should_push_down_row_selection(&sparse_bitmap, 0));
    }

    #[test]
    fn test_nested_runtime_filter_column_is_projectable() {
        let schema = TableSchema::new(vec![TableField::new("payload", TableDataType::Tuple {
            fields_name: vec!["value".to_string()],
            fields_type: vec![TableDataType::Number(NumberDataType::Int64)],
        })]);
        assert!(schema.index_of("payload:value").is_err());
        assert!(runtime_filter_column_is_projectable(
            &schema,
            "payload:value"
        ));

        let projection = Projection::from_column_names(&schema, &["payload:value"]).unwrap();
        let projected_schema = projection.project_schema(&schema);
        let projected_schema: DataSchema = (&projected_schema).into();
        let probe_expr = Expr::ColumnRef(ColumnRef {
            span: None,
            id: "payload:value".to_string(),
            data_type: DataType::Number(NumberDataType::Int64),
            display_name: "payload:value".to_string(),
        });
        let projected_expr = probe_expr
            .project_column_ref(|name| projected_schema.index_of(name))
            .unwrap();
        assert_eq!(
            projected_expr.column_refs().into_keys().collect::<Vec<_>>(),
            vec![0]
        );
    }

    #[test]
    fn test_row_offset_cursor() {
        let mut contiguous = RowOffsetCursor::new(None);
        assert_eq!(contiguous.take(3).iter().collect::<Vec<_>>(), vec![0, 1, 2]);
        assert_eq!(contiguous.take(2).iter().collect::<Vec<_>>(), vec![3, 4]);
        let mask: Bitmap = [false, true, false, true].into_iter().collect();
        assert_eq!(
            contiguous
                .take_filtered(4, Some(&mask))
                .iter()
                .collect::<Vec<_>>(),
            vec![6, 8]
        );
        assert_eq!(contiguous.take(1).iter().collect::<Vec<_>>(), vec![9]);

        // Set bits at: 0, 1, 2, 5, 6, 9
        let bitmap: Bitmap = [
            true, true, true, false, false, true, true, false, false, true,
        ]
        .into_iter()
        .collect();
        let mut cursor = RowOffsetCursor::new(Some(bitmap.clone()));
        assert_eq!(cursor.take(2).iter().collect::<Vec<_>>(), vec![0, 1]);
        assert_eq!(cursor.take(3).iter().collect::<Vec<_>>(), vec![2, 5, 6]);
        assert_eq!(cursor.take(1).iter().collect::<Vec<_>>(), vec![9]);

        // Filtered take advances past skipped rows, including all-false masks.
        let mut filtered = RowOffsetCursor::new(Some(bitmap));
        let mask_a: Bitmap = [false, true, false].into_iter().collect();
        let mask_empty: Bitmap = [false, false].into_iter().collect();
        let mask_all: Bitmap = [true].into_iter().collect();
        assert_eq!(
            filtered
                .take_filtered(3, Some(&mask_a))
                .iter()
                .collect::<Vec<_>>(),
            vec![1]
        );
        assert!(filtered.take_filtered(2, Some(&mask_empty)).is_empty());
        assert_eq!(
            filtered
                .take_filtered(1, Some(&mask_all))
                .iter()
                .collect::<Vec<_>>(),
            vec![9]
        );

        // A sliced bitmap with runs crossing bytes: rows 1..21 and 30..37 of the slice.
        let bits: Bitmap = (0..43)
            .map(|i| (4..24).contains(&i) || (33..40).contains(&i))
            .collect();
        let mut cursor = RowOffsetCursor::new(Some(bits.sliced(3, 40)));
        assert_eq!(
            cursor.take(5).iter().collect::<Vec<_>>(),
            (1..6).collect::<Vec<_>>()
        );
        assert_eq!(
            cursor.take(17).iter().collect::<Vec<_>>(),
            (6..21).chain(30..32).collect::<Vec<_>>()
        );
        assert_eq!(
            cursor.take(5).iter().collect::<Vec<_>>(),
            (32..37).collect::<Vec<_>>()
        );
    }

    #[test]
    fn test_block_queue() {
        let mut queue = BlockQueue::default();
        let first = int64_block(vec![0, 1, 2, 3]);
        let first_ptr = int64_values_ptr(&first);
        queue.push(first);
        queue.push(int64_block(vec![4, 5]));
        queue.push(int64_block(vec![6, 7, 8]));

        // A whole front block is returned as is.
        let popped = queue.pop_front(4);
        assert_eq!(int64_values(&popped), vec![0, 1, 2, 3]);
        assert_eq!(int64_values_ptr(&popped), first_ptr);
        // Rows never come from two blocks.
        assert_eq!(int64_values(&queue.pop_front(3)), vec![4, 5]);
        assert_eq!(int64_values(&queue.pop_front(1)), vec![6]);
        assert_eq!(int64_values(&queue.pop_front(5)), vec![7, 8]);
        assert!(queue.is_empty());
    }

    #[test]
    fn test_block_coalescer() {
        let mut coalescer = BlockCoalescer::new(Some(4));
        // Two small blocks coalesce into one block of 4 rows.
        coalescer.push(int64_block(vec![0, 1])).unwrap();
        coalescer.push(int64_block(vec![2, 3])).unwrap();
        // A block already at max_rows passes through without copying.
        let full = int64_block(vec![4, 5, 6, 7]);
        let full_ptr = int64_values_ptr(&full);
        coalescer.push(full).unwrap();
        // A single pending block flushed by an incoming block that won't fit is not copied.
        let solo = int64_block(vec![8, 9, 10]);
        let solo_ptr = int64_values_ptr(&solo);
        coalescer.push(solo).unwrap();
        coalescer.push(int64_block(vec![11, 12])).unwrap();
        coalescer.push(int64_block(vec![13])).unwrap();
        let mut queue = coalescer.finish().unwrap();

        let b0 = queue.pop_front(10);
        assert_eq!(int64_values(&b0), vec![0, 1, 2, 3]);
        let b1 = queue.pop_front(10);
        assert_eq!(int64_values(&b1), vec![4, 5, 6, 7]);
        assert_eq!(int64_values_ptr(&b1), full_ptr);
        let b2 = queue.pop_front(10);
        assert_eq!(int64_values(&b2), vec![8, 9, 10]);
        assert_eq!(int64_values_ptr(&b2), solo_ptr);
        let b3 = queue.pop_front(10);
        assert_eq!(int64_values(&b3), vec![11, 12, 13]);
        assert!(queue.is_empty());

        // Without coalescing, each pushed block stays separate.
        let mut passthrough = BlockCoalescer::new(None);
        passthrough.push(int64_block(vec![1])).unwrap();
        passthrough.push(int64_block(vec![2])).unwrap();
        let mut queue = passthrough.finish().unwrap();
        assert_eq!(int64_values(&queue.pop_front(10)), vec![1]);
        assert_eq!(int64_values(&queue.pop_front(10)), vec![2]);
        assert!(queue.is_empty());
    }

    // Remain batches that do not line up with the kept prewhere blocks are sliced at the
    // kept block boundaries.
    #[test]
    fn test_remain_assembler_slices_at_kept_blocks() {
        let mut queue = BlockQueue::default();
        queue.push(int64_block(vec![0, 1]));
        queue.push(int64_block(vec![2, 3, 4]));
        queue.push(int64_block(vec![5]));
        let mut assembler = RemainAssembler::Merge {
            kept_pre: Some(queue),
            sources: vec![ColumnSource::Remain(0), ColumnSource::Pre(0)],
        };

        let mut out = vec![];
        let remain = int64_block(vec![10, 11, 12, 13]);
        let remain_ptr = int64_values_ptr(&remain);
        assembler.assemble(remain, |block| out.push(block));
        assembler.assemble(int64_block(vec![14, 15]), |block| out.push(block));
        assembler.assert_drained();

        let columns = |block: &DataBlock| {
            (0..block.num_columns())
                .map(|i| int64_column_values(block, i))
                .collect::<Vec<_>>()
        };
        assert_eq!(out.iter().map(columns).collect::<Vec<_>>(), vec![
            vec![vec![10, 11], vec![0, 1]],
            vec![vec![12, 13], vec![2, 3]],
            vec![vec![14], vec![4]],
            vec![vec![15], vec![5]],
        ]);
        // The remain batch is sliced, not copied.
        assert_eq!(int64_values_ptr(&out[0]), remain_ptr);
    }

    fn int64_block(values: Vec<i64>) -> DataBlock {
        use databend_common_expression::FromData;
        use databend_common_expression::types::Int64Type;
        DataBlock::new_from_columns(vec![Int64Type::from_data(values)])
    }

    fn int64_column_values(block: &DataBlock, index: usize) -> Vec<i64> {
        use databend_common_expression::types::AccessType;
        use databend_common_expression::types::Int64Type;
        Int64Type::try_downcast_column(&block.get_by_offset(index).to_column())
            .unwrap()
            .iter()
            .copied()
            .collect()
    }

    fn int64_values(block: &DataBlock) -> Vec<i64> {
        int64_column_values(block, 0)
    }

    fn int64_values_ptr(block: &DataBlock) -> *const i64 {
        use databend_common_expression::types::AccessType;
        use databend_common_expression::types::Int64Type;
        Int64Type::try_downcast_column(&block.get_by_offset(0).to_column())
            .unwrap()
            .as_ptr()
    }

    fn column(name: &str, data_type: DataType) -> Expr<String> {
        Expr::ColumnRef(ColumnRef {
            span: None,
            id: name.to_string(),
            data_type,
            display_name: name.to_string(),
        })
    }

    fn call(name: &str, args: &[Expr<String>]) -> Expr<String> {
        check_function(None, name, &[], args.to_vec(), &BUILTIN_FUNCTIONS).unwrap()
    }

    fn int(value: i32) -> Expr<String> {
        Expr::Constant(databend_common_expression::Constant {
            span: None,
            scalar: databend_common_expression::Scalar::Number(value.into()),
            data_type: DataType::Number(NumberDataType::Int32),
        })
    }

    /// Per-stage decoded columns, retained columns after each stage, and the columns of the
    /// final `late_filter`.
    fn plan(
        filter: Expr<String>,
        output: &[usize],
        runtime_filter_columns: &[&String],
    ) -> Option<(Vec<(Vec<String>, Vec<String>, usize)>, Vec<String>)> {
        let schema = TableSchema::new(vec![
            TableField::new("a", TableDataType::Number(NumberDataType::Int32)),
            TableField::new("b", TableDataType::Number(NumberDataType::Int32)),
            TableField::new("s", TableDataType::Number(NumberDataType::Int32)),
        ]);
        let names: Vec<String> = filter.column_refs().into_keys().collect();
        let info = PrewhereInfo {
            output_columns: Projection::Columns(output.to_vec()),
            prewhere_columns: Projection::from_column_names(&schema, &names).unwrap(),
            remain_columns: Projection::Columns(vec![]),
            filter: filter.as_remote_expr(),
            virtual_column_ids: None,
        };
        let mut preread = Projection::from_column_names(&schema, runtime_filter_columns).unwrap();
        preread.merge(&info.prewhere_columns);
        let plan =
            plan_prewhere_stages(&info, &schema, runtime_filter_columns, &preread).unwrap()?;
        let mut seen_names: Vec<String> = Vec::new();
        let mut stages = Vec::new();
        for stage in plan.stages {
            let stage_schema = stage.projection.project_schema(&schema);
            let decoded: Vec<String> = stage_schema
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect();
            for name in &decoded {
                if !seen_names.contains(name) {
                    seen_names.push(name.clone());
                }
            }
            let mut retained: Vec<String> = seen_names
                .iter()
                .filter(|name| stage.retained_after.contains(name.as_str()))
                .cloned()
                .collect();
            retained.sort();
            stages.push((decoded, retained, stage.conjuncts));
        }
        let mut late: Vec<String> = plan
            .late_filter
            .map(|filter| filter.column_refs().into_keys().collect())
            .unwrap_or_default();
        late.sort();
        Some((stages, late))
    }

    #[test]
    fn test_plan_prewhere_stages() {
        let int32 = DataType::Number(NumberDataType::Int32);
        let a = column("a", int32.clone());
        let b = column("b", int32.clone());
        let s = column("s", int32.clone());
        let a_eq = call("eq", &[a.clone(), int(1)]);
        let a_lt = call("lt", &[a.clone(), int(10)]);
        let b_gt = call("gt", &[b.clone(), int(2)]);
        let s_lt = call("lt", &[s.clone(), int(3)]);
        let filter = |conjuncts: &[Expr<String>]| call("and_filters", conjuncts);

        let only_a = vec!["a".to_string()];
        let only_b = vec!["b".to_string()];
        let only_s = vec!["s".to_string()];

        // Three distinct columns split column-by-column: stage 0=[a], stage 1=[b], late=[s].
        let clauses = filter(&[a_eq.clone(), b_gt.clone(), s_lt.clone()]);
        assert_eq!(
            plan(clauses.clone(), &[2], &[]),
            Some((
                vec![
                    (only_a.clone(), vec![], 1),
                    (only_b.clone(), vec![], 1),
                ],
                only_s.clone()
            ))
        );
        let nested = filter(&[filter(&[a_eq.clone(), b_gt.clone()]), s_lt.clone()]);
        assert_eq!(
            plan(nested, &[2], &[]),
            Some((
                vec![
                    (only_a.clone(), vec![], 1),
                    (only_b.clone(), vec![], 1),
                ],
                only_s.clone()
            ))
        );

        // Same-column range bounds stay in a single stage (conjuncts == 2).
        let range_clauses = filter(&[a_eq.clone(), a_lt.clone(), b_gt.clone(), s_lt.clone()]);
        assert_eq!(
            plan(range_clauses, &[2], &[]),
            Some((
                vec![
                    (only_a.clone(), vec![], 2),
                    (only_b.clone(), vec![], 1),
                ],
                only_s.clone()
            ))
        );

        // Output and runtime filter dependencies retain `b` from stage 1 onward.
        let retained_b = Some((
            vec![
                (only_a.clone(), vec![], 1),
                (only_b.clone(), only_b.clone(), 1),
            ],
            only_s.clone(),
        ));
        assert_eq!(plan(clauses.clone(), &[1, 2], &[]), retained_b);
        assert_eq!(plan(clauses, &[2], &[&"b".to_string()]), retained_b);

        // `a` needed by a late conjunct is carried through stage 0 and stage 1.
        let a_plus_s = call("gt", &[call("plus", &[a.clone(), s.clone()]), int(0)]);
        assert_eq!(
            plan(filter(&[a_eq.clone(), b_gt.clone(), a_plus_s]), &[2], &[]),
            Some((
                vec![
                    (only_a.clone(), only_a.clone(), 1),
                    (only_b.clone(), only_a.clone(), 1),
                ],
                vec!["a".to_string(), "s".to_string()]
            ))
        );

        // Column `a` needed by stage 1 (`b < a`) is retained by stage 0 and dropped after stage 1.
        let b_lt_a = call("lt", &[b.clone(), a.clone()]);
        assert_eq!(
            plan(filter(&[a_eq.clone(), b_lt_a, s_lt.clone()]), &[2], &[]),
            Some((
                vec![
                    (only_a.clone(), only_a.clone(), 1),
                    (only_b.clone(), vec![], 1),
                ],
                only_s
            ))
        );

        // A new runtime filter column `s` justifies pushing both `a` and `b` into early stages.
        assert_eq!(
            plan(filter(&[a_eq.clone(), b_gt]), &[], &[&"s".to_string()]),
            Some((
                vec![(only_a, vec![], 1), (only_b, vec![], 1)],
                vec![]
            ))
        );

        // The first conjunct already reads every prewhere column: do not reorder.
        let a_plus_s = call("gt", &[call("plus", &[s.clone(), a.clone()]), int(0)]);
        assert_eq!(plan(filter(&[a_plus_s, a_eq]), &[2], &[]), None);
        assert_eq!(plan(s_lt.clone(), &[2], &[]), None);
        // A non-deterministic filter is evaluated as a whole.
        let random = call("gt", &[call("rand", &[]), call("to_float64", &[int(0)])]);
        assert_eq!(plan(filter(&[random, s_lt]), &[2], &[]), None);
    }

    #[test]
    fn test_stage_range_check_all_true_drop_and_null_safety() {
        use databend_common_expression::Constant;
        use databend_common_expression::Scalar;
        use databend_storages_common_table_meta::meta::ColumnMeta;
        use databend_storages_common_table_meta::meta::ColumnStatistics;
        use databend_storages_common_table_meta::meta::Compression;
        use databend_storages_common_table_meta::meta::SingleColumnMeta;

        let schema = Arc::new(TableSchema::new(vec![
            TableField::new("d", TableDataType::Date),
            TableField::new(
                "dn",
                TableDataType::Nullable(Box::new(TableDataType::Date)),
            ),
        ]));
        let func_ctx = FunctionContext::default();
        let make_part = |nums_rows: usize,
                         col_id: ColumnId,
                         min: i32,
                         max: i32,
                         null_count: u64,
                         include_meta: bool| {
            let mut stats = HashMap::new();
            stats.insert(col_id, ColumnStatistics {
                min: Scalar::Date(min),
                max: Scalar::Date(max),
                null_count,
                in_memory_size: 400,
                distinct_of_values: None,
                sum: None,
            });
            let mut metas = HashMap::new();
            if include_meta {
                metas.insert(
                    col_id,
                    ColumnMeta::Parquet(SingleColumnMeta {
                        offset: 0,
                        len: 100,
                        num_values: nums_rows as u64,
                    }),
                );
            }
            FuseBlockPartInfo {
                location: "stage_range.parquet".into(),
                bloom_filter_index_location: None,
                bloom_filter_index_size: 0,
                create_on: None,
                nums_rows,
                columns_meta: metas,
                columns_stat: Some(stats),
                compression: Compression::Lz4Raw,
                sort_min_max: None,
                block_meta_index: None,
                column_groups: vec![],
            }
        };

        let date_const = |days: i32| {
            Expr::Constant(Constant {
                span: None,
                scalar: Scalar::Date(days),
                data_type: DataType::Date,
            })
        };
        // d >= 8766 (1994-01-01) AND d < 9131 (1995-01-01)
        let d = column("d", DataType::Date);
        let filter_d = call("and_filters", &[
            call("gte", &[d.clone(), date_const(8766)]),
            call("lt", &[d, date_const(9131)]),
        ]);
        let check_d = StageRangeCheck::try_new(&func_ctx, &schema, &filter_d).unwrap();

        // Interior block [8800, 9000] is proven all-true.
        assert_eq!(
            check_d.evaluate(&make_part(100, 0, 8800, 9000, 0, true)),
            RangeResult::KeepAll
        );
        // Straddling block [8700, 8900] must be evaluated.
        assert_eq!(
            check_d.evaluate(&make_part(100, 0, 8700, 8900, 0, true)),
            RangeResult::KeepSome
        );
        // Disjoint block [9200, 9300] is proven all-false (Drop).
        assert_eq!(
            check_d.evaluate(&make_part(100, 0, 9200, 9300, 0, true)),
            RangeResult::Drop
        );
        // Empty block or schema-evolved column absent from columns_meta returns KeepSome.
        assert_eq!(
            check_d.evaluate(&make_part(0, 0, 8800, 9000, 0, true)),
            RangeResult::KeepSome
        );
        assert_eq!(
            check_d.evaluate(&make_part(100, 0, 8800, 9000, 0, false)),
            RangeResult::KeepSome
        );

        // Nullable column: `KeepAll` ONLY when null_count == 0; any NULL forces KeepSome.
        let dn = column("dn", DataType::Date.wrap_nullable());
        let filter_dn = call("and_filters", &[
            call("gte", &[dn.clone(), date_const(8766)]),
            call("lt", &[dn, date_const(9131)]),
        ]);
        let check_dn = StageRangeCheck::try_new(&func_ctx, &schema, &filter_dn).unwrap();
        assert_eq!(
            check_dn.evaluate(&make_part(100, 1, 8800, 9000, 0, true)),
            RangeResult::KeepAll
        );
        assert_eq!(
            check_dn.evaluate(&make_part(100, 1, 8800, 9000, 1, true)),
            RangeResult::KeepSome
        );
    }
}
