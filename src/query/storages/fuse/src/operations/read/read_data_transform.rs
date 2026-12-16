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

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_catalog::plan::InternalColumnType;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::PrewhereInfo;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::runtime_filter_info::RuntimeScanFilters;
use databend_common_catalog::runtime_filter_info::RuntimeScanStatistics;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::FunctionContext;
use databend_common_expression::TableSchema;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline_transforms::processors::AsyncBlockingTransform;
use databend_common_pipeline_transforms::processors::AsyncBlockingTransformer;
use databend_common_sql::IndexType;

use super::block_format::FuseParquetBlockFormat;
use super::condition_cache;
use super::condition_cache::ConditionKeys;
use super::parquet_data_source::BlockSource;
use super::parquet_data_source::ParquetDataSource;
use super::read_block_context::ReadBlockContext;
use super::read_state::BloomRuntimeFilterRef;
use super::read_state::eval_runtime_filters_any_match;
use super::read_state::project_rf;
use crate::FuseBlockPartInfo;
use crate::FuseStorageFormat;
use crate::io::BlockReadResult;
use crate::io::BlockReader;
use crate::io::FieldLevelsCache;
use crate::operations::read::block_partition_meta::BlockPartitionMeta;
use crate::operations::read::data_source_with_meta::DataSourceWithMeta;
use crate::pruning::ExprRuntimePruner;
use crate::pruning::RuntimeFilterExpr;

const TWO_PHASE_RF_WARMUP_BLOCKS: usize = 64;

/// Shared adaptive gate across all `ReadDataTransform` workers of a scan.
/// Starts in two-phase mode (reading only runtime-filter key columns first) and automatically
/// reverts to single-phase reads after `TWO_PHASE_RF_WARMUP_BLOCKS` if fewer than 25% of blocks
/// are skipped, preventing extra RTTs on dense-match scans.
#[derive(Default)]
pub struct TwoPhaseRfGate {
    evaluated: AtomicUsize,
    skipped: AtomicUsize,
}

impl TwoPhaseRfGate {
    #[inline]
    pub fn is_enabled(&self) -> bool {
        let eval = self.evaluated.load(Ordering::Relaxed);
        if eval < TWO_PHASE_RF_WARMUP_BLOCKS {
            return true;
        }
        let skip = self.skipped.load(Ordering::Relaxed);
        skip.saturating_mul(4) >= eval
    }

    #[inline]
    pub fn record(&self, skipped: bool) {
        self.evaluated.fetch_add(1, Ordering::Relaxed);
        if skipped {
            self.skipped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

struct TwoPhaseRfPlan {
    rf_reader: Arc<BlockReader>,
    rf_field_levels: FieldLevelsCache,
    rf_read_ctx: Arc<ReadBlockContext>,
    remain_read_ctx: Arc<ReadBlockContext>,
    rf_col_ids: HashSet<ColumnId>,
    remain_col_ids: HashSet<ColumnId>,
    filters: Vec<BloomRuntimeFilterRef>,
}

pub struct ReadDataTransform {
    func_ctx: FunctionContext,
    block_reader: Arc<BlockReader>,
    read_block_context: Arc<ReadBlockContext>,
    table_schema: Arc<TableSchema>,
    scan_id: IndexType,
    index_score: Option<InternalColumnType>,
    context: Arc<dyn TableContext>,
    runtime_scan_filters: RuntimeScanFilters,
    expr_runtime_pruner: Option<ExprRuntimePruner>,
    two_phase_rf_gate: Arc<TwoPhaseRfGate>,
    two_phase_rf: Option<TwoPhaseRfPlan>,
    two_phase_rf_initialized: bool,
    record_partitions: bool,
    parts: std::vec::IntoIter<PartInfoPtr>,
    /// The key of the prewhere filter in the condition cache, if it is cached.
    condition_keys: Option<ConditionKeys>,
    /// Reads only the output columns, for the blocks where the statistics show the prewhere
    /// filter true for every row (`BlockMetaIndex::prewhere_all_true`). `None` without a
    /// prewhere filter or with virtual columns, read apart from the block.
    all_true_read_block_context: Option<Arc<ReadBlockContext>>,
    /// Whether the scan outputs columns (or virtual columns), besides the internal ones.
    outputs_columns: bool,
}

impl ReadDataTransform {
    #[allow(clippy::too_many_arguments)]
    pub fn create(
        scan_id: IndexType,
        index_score: Option<InternalColumnType>,
        ctx: Arc<dyn TableContext>,
        table_schema: Arc<TableSchema>,
        block_reader: Arc<BlockReader>,
        read_block_context: Arc<ReadBlockContext>,
        all_true_read_block_context: Option<Arc<ReadBlockContext>>,
        two_phase_rf_gate: Arc<TwoPhaseRfGate>,
        record_partitions: bool,
        prewhere_info: Option<&PrewhereInfo>,
        condition_cache: bool,
        outputs_columns: bool,
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
    ) -> Result<ProcessorPtr> {
        let func_ctx = ctx.get_function_context()?;
        let condition_keys = match prewhere_info {
            Some(prewhere_info) if condition_cache => condition_cache::condition_keys(
                prewhere_info,
                &block_reader.original_schema,
                &func_ctx,
            ),
            _ => None,
        };
        let runtime_scan_filters = ctx.get_runtime_scan_filters(scan_id);
        Ok(ProcessorPtr::create(AsyncBlockingTransformer::create(
            input,
            output,
            ReadDataTransform {
                func_ctx,
                block_reader,
                read_block_context,
                table_schema,
                scan_id,
                index_score,
                context: ctx,
                runtime_scan_filters,
                expr_runtime_pruner: None,
                two_phase_rf_gate,
                two_phase_rf: None,
                two_phase_rf_initialized: false,
                record_partitions,
                parts: Vec::new().into_iter(),
                condition_keys,
                all_true_read_block_context,
                outputs_columns,
            },
        )))
    }

    fn create_two_phase_rf(&self) -> Result<Option<TwoPhaseRfPlan>> {
        if !matches!(
            self.read_block_context.storage_format(),
            FuseStorageFormat::Parquet
        ) || !matches!(self.block_reader.projection, Projection::Columns(_))
            || !self.two_phase_rf_gate.is_enabled()
        {
            return Ok(None);
        }
        let all_rf = self.context.get_runtime_filters(self.scan_id);
        if all_rf.is_empty() {
            return Ok(None);
        }
        let projected_schema = self.block_reader.data_schema();
        let ok = |n: &String| projected_schema.index_of(n).is_ok();
        let exact_usable =
            |e: &databend_common_catalog::runtime_filter_info::RuntimeFilterEntry| {
                e.exact.as_ref().is_some_and(|x| {
                    !x.probe_exprs.is_empty()
                        && x.probe_exprs
                            .iter()
                            .all(|p| p.column_refs().keys().all(&ok))
                })
            };
        let mut active_exact_cov = HashSet::new();
        for e in &all_rf {
            if exact_usable(e)
                && let Some(x) = &e.exact
            {
                active_exact_cov.extend(x.covered_filter_ids.iter().copied());
            }
        }
        let mut rf_entries = Vec::new();
        let mut rf_col_names = Vec::new();
        for e in all_rf {
            if e.stats.bloom_disabled() {
                continue;
            }
            let use_exact = exact_usable(&e);
            let ps = if use_exact {
                e.exact.as_ref().unwrap().probe_exprs.as_slice()
            } else if !active_exact_cov.contains(&e.id)
                && e.bloom.is_some()
                && e.probe_expr.column_refs().keys().all(&ok)
            {
                std::slice::from_ref(&e.probe_expr)
            } else {
                continue;
            };
            for n in ps.iter().flat_map(|p| p.column_refs().into_keys()) {
                if !rf_col_names.contains(&n) {
                    rf_col_names.push(n);
                }
            }
            rf_entries.push((e, use_exact));
        }
        if rf_col_names.is_empty() || rf_entries.is_empty() {
            return Ok(None);
        }

        let rf_name_refs: Vec<&String> = rf_col_names.iter().collect();
        let rf_projection =
            Projection::from_column_names(&self.block_reader.original_schema, &rf_name_refs)?;
        let remain_projection = self.block_reader.projection.difference(&rf_projection);
        let has_remain_base = !remain_projection.is_empty();
        if !has_remain_base && !self.read_block_context.has_virtual_reader() {
            return Ok(None);
        }

        let mut rf_reader = self.block_reader.change_projection(rf_projection)?;
        if !rf_reader.length_only_columns().is_empty() {
            let mut len_only = rf_reader.length_only_columns().clone();
            for id in rf_reader.schema().to_leaf_column_id_set() {
                len_only.remove(&id);
            }
            rf_reader = rf_reader.with_length_only_columns(len_only);
        }
        let rf_schema = rf_reader.data_schema();
        let filters: Vec<_> = rf_entries
            .iter()
            .filter_map(|(e, use_exact)| project_rf(e, *use_exact, &rf_schema))
            .collect();
        if filters.is_empty() {
            return Ok(None);
        }

        let remain_reader = self.block_reader.change_projection(remain_projection)?;
        let rf_col_ids = rf_reader.schema().to_leaf_column_id_set();
        let remain_col_ids = remain_reader.schema().to_leaf_column_id_set();
        let rf_read_ctx = ReadBlockContext::create(
            self.context.clone(),
            FuseStorageFormat::Parquet,
            rf_reader.read_context(),
            FuseParquetBlockFormat::create(),
            Arc::new(None),
        )?;
        let remain_read_ctx = ReadBlockContext::create(
            self.context.clone(),
            FuseStorageFormat::Parquet,
            remain_reader.read_context(),
            FuseParquetBlockFormat::create(),
            self.read_block_context.virtual_reader(),
        )?;
        let rf_field_levels = rf_reader.field_levels_cache();

        Ok(Some(TwoPhaseRfPlan {
            rf_reader,
            rf_field_levels,
            rf_read_ctx,
            remain_read_ctx,
            rf_col_ids,
            remain_col_ids,
            filters,
        }))
    }

    fn create_runtime_pruners(&self) -> Result<ExprRuntimePruner> {
        let read_settings = self.read_block_context.read_settings();
        let inlist_bloom_prune_threshold =
            self.context
                .get_settings()
                .get_inlist_runtime_bloom_prune_threshold()? as usize;
        let runtime_filters = self.context.get_runtime_filters(self.scan_id);

        let runtime_filter = ExprRuntimePruner::new(
            self.func_ctx.clone(),
            self.table_schema.clone(),
            self.block_reader.operator(),
            read_settings,
            self.block_reader.policy,
            inlist_bloom_prune_threshold,
            runtime_filters
                .iter()
                .flat_map(RuntimeFilterExpr::from_entry)
                .collect(),
        );

        Ok(runtime_filter)
    }
}

#[async_trait::async_trait]
impl AsyncBlockingTransform for ReadDataTransform {
    const NAME: &'static str = "AsyncReadDataTransform";

    async fn consume(&mut self, mut data: DataBlock) -> Result<()> {
        let meta = data
            .take_meta()
            .and_then(BlockPartitionMeta::downcast_from)
            .filter(|meta| !meta.part_ptr.is_empty())
            .ok_or_else(|| ErrorCode::Internal("AsyncReadDataTransform got wrong meta data"))?;

        if self.record_partitions {
            Profile::record_usize_profile(
                ProfileStatisticsName::ScanPartitions,
                meta.part_ptr.len(),
            );
        }

        self.expr_runtime_pruner = Some(self.create_runtime_pruners()?);
        if !self.two_phase_rf_initialized && self.context.has_bloom_runtime_filters(self.scan_id) {
            self.two_phase_rf = self.create_two_phase_rf()?;
            self.two_phase_rf_initialized = true;
        }
        self.parts = meta.part_ptr.into_iter();
        Ok(())
    }

    async fn transform(&mut self) -> Result<Option<DataBlock>> {
        // Batch only the metadata. Return each block before reading the next one so downstream
        // backpressure bounds both the read concurrency and the buffered block data.
        'parts: while let Some(part) = self.parts.next() {
            let expr_runtime_pruner = self.expr_runtime_pruner.as_ref().unwrap();
            let part_info = FuseBlockPartInfo::from_part(&part)?;
            let virtual_stats = part_info
                .block_meta_index
                .as_ref()
                .and_then(|index| index.virtual_block_meta.as_ref())
                .map(|meta| &meta.virtual_column_stats);
            let stats = RuntimeScanStatistics::new(part_info.columns_stat.as_ref(), virtual_stats)
                .with_row_count(Some(part_info.nums_rows as u64));
            if self.runtime_scan_filters.should_prune(stats)
                || expr_runtime_pruner.prune(&part).await?
            {
                continue;
            }
            // The index matches are every row this zero-column scan outputs, with
            // their scores: no Parquet read. `index_score` excludes prewhere, so this
            // never competes with the condition cache below.
            if let Some(key) = &self.index_score
                && let Some(matches) = part_info.covering_matches(key)
                && !self.context.has_bloom_runtime_filters(self.scan_id)
            {
                let offsets = matches.rows.iter().map(|&row| u64::from(row)).collect();
                return Ok(Some(DataBlock::empty_with_meta(
                    DataSourceWithMeta::create(vec![part], vec![BlockSource::IndexRows(offsets)]),
                )));
            }

            // A block where the statistics show the prewhere filter true for every row is read
            // without the columns only the filter reads, and not at all when the scan outputs no
            // column.
            let all_true_read_block_context = self
                .all_true_read_block_context
                .as_ref()
                .filter(|_| part_info.prewhere_all_true());
            if all_true_read_block_context.is_some() && !self.outputs_columns {
                return Ok(Some(DataBlock::empty_with_meta(
                    DataSourceWithMeta::create(vec![part], vec![BlockSource::Parquet(
                        ParquetDataSource::skipped(None),
                    )]),
                )));
            }
            // A block where the prewhere filter selected no row before is not read, nor one
            // where it knows the rows when the scan outputs no column.
            let condition = self
                .condition_keys
                .as_ref()
                .filter(|_| all_true_read_block_context.is_none())
                .and_then(|keys| condition_cache::lookup_condition(keys, part_info));
            if let Some(condition) = &condition {
                if condition.selects_nothing() {
                    continue;
                }
                if !self.outputs_columns && condition.is_exact() {
                    return Ok(Some(DataBlock::empty_with_meta(
                        DataSourceWithMeta::create(vec![part], vec![BlockSource::Parquet(
                            ParquetDataSource::skipped(Some(condition.clone())),
                        )]),
                    )));
                }
            }

            // Adaptive Two-Phase Runtime-Filter IO: when a selective runtime filter is active and
            // the non-filter columns (or virtual sidecar) dominate the block's IO, read only the
            // filter key columns first and skip remaining S3 reads completely on 0-match blocks.
            if !self.two_phase_rf_initialized
                && self.two_phase_rf_gate.is_enabled()
                && self.context.has_bloom_runtime_filters(self.scan_id)
            {
                self.two_phase_rf = self.create_two_phase_rf()?;
                self.two_phase_rf_initialized = true;
            }
            if all_true_read_block_context.is_none()
                && condition.is_none()
                && part_info.column_groups.is_empty()
                && part_info.nums_rows > 0
                && self.two_phase_rf_gate.is_enabled()
                && let Some(two_phase) = self.two_phase_rf.as_mut()
                && two_phase
                    .rf_col_ids
                    .iter()
                    .all(|id| part_info.columns_meta.contains_key(id))
            {
                let virtual_meta = part_info
                    .block_meta_index
                    .as_ref()
                    .and_then(|idx| idx.virtual_block_meta.as_ref());
                let rf_not_ignored = virtual_meta.is_none_or(|vm| {
                    two_phase
                        .rf_col_ids
                        .iter()
                        .all(|id| !vm.ignored_source_column_ids.contains(id))
                });
                let has_virtual_read = self.read_block_context.has_virtual_reader()
                    && virtual_meta.is_some_and(|vm| !vm.fields.is_empty());
                let rf_bytes: u64 = two_phase
                    .rf_col_ids
                    .iter()
                    .filter_map(|id| part_info.columns_meta.get(id))
                    .map(|m| m.offset_length().1)
                    .sum();
                let remain_bytes: u64 = two_phase
                    .remain_col_ids
                    .iter()
                    .filter(|id| {
                        virtual_meta.is_none_or(|vm| !vm.ignored_source_column_ids.contains(*id))
                    })
                    .filter_map(|id| part_info.columns_meta.get(id))
                    .map(|m| m.offset_length().1)
                    .sum();

                if rf_not_ignored && (has_virtual_read || remain_bytes > rf_bytes) {
                    let rf_data = two_phase.rf_read_ctx.read_base_only(part_info).await?;
                    let rf_block = two_phase.rf_reader.deserialize_files_with_field_levels(
                        part_info.nums_rows,
                        &part_info.data_files(),
                        rf_data.columns_chunks()?,
                        &FuseStorageFormat::Parquet,
                        Some(&mut two_phase.rf_field_levels),
                    )?;
                    let any_match = eval_runtime_filters_any_match(
                        &two_phase.filters,
                        &self.func_ctx,
                        &rf_block,
                        part_info.nums_rows,
                    )?;
                    if !any_match {
                        self.two_phase_rf_gate.record(true);
                        continue 'parts;
                    }
                    self.two_phase_rf_gate.record(false);
                    let mut phase2 = two_phase.remain_read_ctx.read_data(part.clone()).await?;
                    phase2.data = BlockReadResult::merge(vec![rf_data, phase2.data]);
                    phase2.condition = condition;
                    return Ok(Some(DataBlock::empty_with_meta(
                        DataSourceWithMeta::create(vec![part], vec![BlockSource::Parquet(phase2)]),
                    )));
                }
            }

            let read_block_context =
                all_true_read_block_context.unwrap_or(&self.read_block_context);
            let mut source = if self.runtime_scan_filters.is_empty() {
                read_block_context.read_data(part.clone()).await?
            } else {
                let read = read_block_context.read_data(part.clone());
                tokio::pin!(read);
                loop {
                    // Subscribe before checking so a boundary update cannot be missed.
                    let rechecks = self.runtime_scan_filters.recheck_notified();
                    debug_assert!(!rechecks.is_empty());
                    if self.runtime_scan_filters.should_prune(stats) {
                        continue 'parts;
                    }

                    tokio::select! {
                        result = &mut read => break result?,
                        _ = futures::future::select_all(rechecks) => {}
                    }
                }
            };

            source.condition = condition;
            return Ok(Some(DataBlock::empty_with_meta(
                DataSourceWithMeta::create(vec![part], vec![BlockSource::Parquet(source)]),
            )));
        }

        self.expr_runtime_pruner = None;
        Ok(None)
    }
}
