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
use std::sync::Arc;

use databend_common_catalog::plan::PrewhereInfo;
use databend_common_catalog::plan::Projection;
use databend_common_column::bitmap::expand;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::Expr;
use databend_common_expression::FieldIndex;
use databend_common_expression::FilterExecutor;
use databend_common_expression::FunctionCall;
use databend_common_expression::FunctionContext;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::DataType;
use databend_common_expression::types::MutableBitmap;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::local_fn;
use databend_storages_common_pruner::RangeIndexInput;
use databend_storages_common_pruner::RangePruner;
use databend_storages_common_pruner::RangePrunerCreator;
use databend_storages_common_pruner::RangeResult;

use super::condition_cache;
use super::read_state::BATCH_ROWS;
use super::read_state::BatchChunks;
use super::read_state::BlockCoalescer;
use super::read_state::BlockQueue;
use super::read_state::ChunkBytes;
use super::read_state::and_selection;
use super::read_state::block_logical_bytes;
use super::read_state::deserialize_selected;
use super::read_state::estimate_block_bytes;
use super::read_state::filter_surviving;
use super::read_state::into_raw_chunks;
use super::read_state::merge_retained;
use super::read_state::selected_rows;
use super::read_state::should_push_down_row_selection;
use crate::fuse_part::FuseBlockPartInfo;
use crate::io::BlockReader;
use crate::io::DataItem;
use crate::io::FieldLevelsCache;
use crate::io::RowSelection;

/// Per-stage min/max statistics check for skipping a stage's filter (and decode when
/// none of its newly decoded columns are retained) on blocks where block statistics prove
/// the stage's predicate holds for every row or for no row.
pub(super) struct StageRangeCheck {
    pruner: Arc<dyn RangePruner + Send + Sync>,
    /// Leaf column IDs of every column referenced by the stage's filter. All must be
    /// present in `part.columns_stat` and `part.columns_meta` before trusting `pruner`.
    column_ids: HashSet<ColumnId>,
}

impl StageRangeCheck {
    pub(super) fn try_new(
        func_ctx: &FunctionContext,
        original_schema: &TableSchemaRef,
        filter: &Expr<String>,
    ) -> Option<Self> {
        let refs = filter.column_refs();
        if refs.is_empty() {
            return None;
        }
        let mut column_ids = HashSet::new();
        for name in refs.keys() {
            let proj = Projection::from_column_names(original_schema, &[name.as_str()]).ok()?;
            column_ids.extend(proj.project_schema(original_schema).to_leaf_column_id_set());
        }
        if column_ids.is_empty() {
            return None;
        }
        let pruner = RangePrunerCreator::try_create_with_default_stats(
            func_ctx.clone(),
            original_schema,
            Some(filter),
            Default::default(),
        )
        .ok()?;
        Some(Self { pruner, column_ids })
    }

    pub(super) fn evaluate(&self, part: &FuseBlockPartInfo) -> RangeResult {
        if part.nums_rows == 0 {
            return RangeResult::KeepSome;
        }
        let Some(stats) = part.columns_stat.as_ref() else {
            return RangeResult::KeepSome;
        };
        if !self
            .column_ids
            .iter()
            .all(|id| stats.contains_key(id) && part.columns_meta.contains_key(id))
        {
            return RangeResult::KeepSome;
        }
        let input = RangeIndexInput {
            col_stats: stats,
            row_count: Some(part.nums_rows as u64),
            spatial_stats: None,
            virtual_col_stats: None,
        };
        self.pruner.evaluate(&input, Some(&part.columns_meta))
    }
}

/// One early stage of a multi-stage prewhere plan, executed before the final `pre_reader` stage.
///
/// Each stage decodes only its newly introduced columns for the rows surviving all previous
/// stages, merges any retained columns carried forward from earlier stages, evaluates its
/// conjuncts, and forwards only the columns still needed by subsequent stages, runtime filters,
/// or output.
pub(super) struct PrewhereStage {
    pub(super) reader: Arc<BlockReader>,
    pub(super) field_levels: FieldLevelsCache,
    pub(super) column_ids: HashSet<ColumnId>,
    /// Offsets in this stage's decoded block (`reader.data_schema()`) retained after this stage.
    pub(super) retained_new_indices: BTreeSet<FieldIndex>,
    /// Offsets in the previous stage's retained block still needed after this stage.
    pub(super) retained_prev_indices: BTreeSet<FieldIndex>,
    /// Offsets in this stage's merged evaluation block (`[new..., prev_retained...]`) retained
    /// after this stage. Matches `[retained_new_indices..., decode_len + retained_prev_indices...]`.
    pub(super) retained_eval_indices: BTreeSet<FieldIndex>,
    pub(super) filter: FilterExecutor,
    pub(super) range_check: Option<StageRangeCheck>,
}

impl PrewhereStage {
    pub(super) fn evaluate_range(&self, part: &FuseBlockPartInfo) -> RangeResult {
        self.range_check
            .as_ref()
            .map_or(RangeResult::KeepSome, |check| check.evaluate(part))
    }
}

/// Static plan for one early prewhere stage before building `BlockReader`s.
pub(super) struct PrewhereStagePlan {
    /// New columns decoded by this stage (disjoint from all other stages and `pre_reader`).
    pub(super) projection: Projection,
    /// Conjunct(s) evaluated by this stage in original table column names.
    pub(super) filter: Expr<String>,
    /// Number of top-level conjuncts in `filter`.
    pub(super) conjuncts: usize,
    /// Column names (from this stage or earlier stages) that must be retained after this stage.
    pub(super) retained_after: HashSet<String>,
}

/// Full multi-stage prewhere plan: 1+ early stages plus the optional remaining filter for
/// the final `pre_reader` stage.
pub(super) struct PrewhereStagesPlan {
    pub(super) stages: Vec<PrewhereStagePlan>,
    pub(super) late_filter: Option<Expr<String>>,
}

/// The conjuncts of a filter, split at the non-nullable ANDs.
pub(super) fn split_conjuncts(expr: &Expr<String>, conjuncts: &mut Vec<Expr<String>>) {
    match expr {
        Expr::FunctionCall(FunctionCall { function, args, .. })
            if matches!(function.signature.name.as_str(), "and" | "and_filters")
                && expr.data_type() == &DataType::Boolean =>
        {
            for arg in args {
                split_conjuncts(arg, conjuncts);
            }
        }
        _ => conjuncts.push(expr.clone()),
    }
}

/// A non-nullable boolean filter of the conjuncts.
pub(super) fn conjunction(mut conjuncts: Vec<Expr<String>>) -> Result<Expr<String>> {
    if conjuncts.len() == 1 && conjuncts[0].data_type() == &DataType::Boolean {
        return Ok(conjuncts.pop().unwrap());
    }
    let function = if conjuncts.len() == 1 {
        local_fn!("is_true")
    } else {
        local_fn!("and_filters")
    };
    function.call(conjuncts)
}

/// Partition the conjuncts of `prewhere_info.filter` into a column-by-column sequence of
/// early stages followed by the final `pre_reader` stage.
///
/// Conjuncts are consumed strictly in their given order (preserving guard ordering for
/// fallible expressions like `b <> 0 AND 10 / b > 1`):
/// - Each conjunct that introduces one or more not-yet-decoded prewhere columns starts a new
///   early stage, as long as at least one prewhere column still remains for the final
///   `pre_reader` stage.
/// - Any immediately following conjunct that references only already-decoded columns is
///   folded into the current stage (e.g., `d >= lo AND d < hi` runs in a single stage on `d`).
/// - Once a conjunct would exhaust all remaining prewhere columns (or references an internal
///   column not in `pre_columns`), it and all subsequent conjuncts belong to `late_filter`.
///
/// Returns `Ok(None)` when the first conjunct already consumes all prewhere columns (or the
/// filter is non-deterministic / uses virtual columns / non-column projections).
pub(super) fn plan_prewhere_stages(
    prewhere_info: &PrewhereInfo,
    schema: &TableSchema,
    runtime_filter_columns: &[&String],
    preread_projection: &Projection,
) -> Result<Option<PrewhereStagesPlan>> {
    let (
        Projection::Columns(pre_columns),
        Projection::Columns(output_columns),
        Projection::Columns(remain_columns),
    ) = (
        preread_projection,
        &prewhere_info.output_columns,
        &prewhere_info.remain_columns,
    )
    else {
        return Ok(None);
    };
    if prewhere_info
        .virtual_column_ids
        .as_ref()
        .is_some_and(|ids| !ids.is_empty())
        || !matches!(prewhere_info.prewhere_columns, Projection::Columns(_))
    {
        return Ok(None);
    }
    let filter = prewhere_info.filter.as_expr(&BUILTIN_FUNCTIONS);
    if !filter.is_deterministic(&BUILTIN_FUNCTIONS) {
        return Ok(None);
    }

    let mut conjuncts = Vec::new();
    split_conjuncts(&filter, &mut conjuncts);
    let column_index = |name: &String| {
        let (index, _) = schema.column_with_name(name)?;
        pre_columns.contains(&index).then_some(index)
    };

    struct RawStage {
        decode_cols: BTreeSet<usize>,
        conjuncts: Vec<Expr<String>>,
    }

    let mut decoded_so_far: BTreeSet<usize> = BTreeSet::new();
    let mut raw_stages: Vec<RawStage> = Vec::new();
    let mut consumed = 0;

    for conjunct in &conjuncts {
        let refs = conjunct.column_refs();
        if refs.is_empty() {
            break;
        }
        let mut new_cols = BTreeSet::new();
        let mut all_in_pre = true;
        for name in refs.keys() {
            let Some(index) = column_index(name) else {
                all_in_pre = false;
                break;
            };
            if !decoded_so_far.contains(&index) {
                new_cols.insert(index);
            }
        }
        if !all_in_pre {
            break;
        }

        if new_cols.is_empty() {
            // Only references columns already decoded by earlier stages or the current stage:
            // evaluate it in the current stage with zero additional decoding.
            let Some(current) = raw_stages.last_mut() else {
                break;
            };
            current.conjuncts.push(conjunct.clone());
            consumed += 1;
            continue;
        }

        // Leave at least one column for the final `pre_reader` stage.
        if decoded_so_far.len() + new_cols.len() >= pre_columns.len() {
            break;
        }

        decoded_so_far.extend(&new_cols);
        raw_stages.push(RawStage {
            decode_cols: new_cols,
            conjuncts: vec![conjunct.clone()],
        });
        consumed += 1;
    }

    if raw_stages.is_empty() {
        return Ok(None);
    }

    let late_conjuncts = conjuncts.split_off(consumed);
    let late_filter = (!late_conjuncts.is_empty())
        .then(|| conjunction(late_conjuncts))
        .transpose()?;

    // Compute, backwards from the final stage, which columns are still needed after each
    // early stage so filter-only columns are dropped as soon as their last consumer finishes.
    let mut needed: HashSet<String> = HashSet::new();
    for &idx in output_columns.iter().chain(remain_columns.iter()) {
        if let Some(field) = schema.fields().get(idx) {
            needed.insert(field.name().clone());
        }
    }
    for name in runtime_filter_columns {
        needed.insert((*name).clone());
    }
    if let Some(late) = late_filter.as_ref() {
        needed.extend(late.column_refs().into_keys());
    }

    let mut stage_plans = Vec::with_capacity(raw_stages.len());
    let mut needed_per_stage = vec![HashSet::new(); raw_stages.len()];
    for i in (0..raw_stages.len()).rev() {
        needed_per_stage[i] = needed.clone();
        for conjunct in &raw_stages[i].conjuncts {
            needed.extend(conjunct.column_refs().into_keys());
        }
    }

    for (raw, retained_after) in raw_stages.into_iter().zip(needed_per_stage) {
        let conjunct_count = raw.conjuncts.len();
        stage_plans.push(PrewhereStagePlan {
            projection: Projection::Columns(raw.decode_cols.into_iter().collect()),
            filter: conjunction(raw.conjuncts)?,
            conjuncts: conjunct_count,
            retained_after,
        });
    }

    Ok(Some(PrewhereStagesPlan {
        stages: stage_plans,
        late_filter,
    }))
}

/// Executable early stages and schema metadata produced by [`build_prewhere_stages`].
pub(super) struct BuiltPrewhereStages {
    pub(super) stages: Vec<PrewhereStage>,
    pub(super) final_retained_schema: DataSchema,
    pub(super) all_early_names: HashSet<String>,
    pub(super) late_filter: Option<Expr<String>>,
}

/// Build executable [`PrewhereStage`]s from a [`PrewhereStagesPlan`], returning the stages,
/// the schema of columns retained out of the last early stage (for merging into `pre_reader`),
/// and the names of all columns decoded across all early stages (for pruning `output_schema`).
pub(super) fn build_prewhere_stages(
    plan: PrewhereStagesPlan,
    block_reader: &Arc<BlockReader>,
    func_ctx: &FunctionContext,
    max_block_size: usize,
    make_executor: impl Fn(&Expr, &FunctionContext, usize) -> FilterExecutor,
) -> Result<BuiltPrewhereStages> {
    let mut stages = Vec::with_capacity(plan.stages.len());
    let mut prev_retained_schema = DataSchema::empty();
    let mut all_early_names = HashSet::new();

    for stage_plan in plan.stages {
        let reader = block_reader.change_projection(stage_plan.projection)?;
        let decode_schema = reader.data_schema();
        let decode_len = decode_schema.fields().len();
        for field in decode_schema.fields() {
            all_early_names.insert(field.name().clone());
        }

        // Evaluation block layout: newly decoded columns first, then retained columns from
        // previous stages.
        let mut eval_fields = decode_schema.fields().clone();
        eval_fields.extend(prev_retained_schema.fields().iter().cloned());
        let eval_schema = DataSchema::new(eval_fields);

        let range_check =
            StageRangeCheck::try_new(func_ctx, &block_reader.original_schema, &stage_plan.filter);
        let projected_filter = stage_plan
            .filter
            .project_column_ref(|name| eval_schema.index_of(name))?;

        let retained_new_indices: BTreeSet<FieldIndex> = decode_schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| stage_plan.retained_after.contains(f.name()))
            .map(|(idx, _)| idx)
            .collect();
        let retained_prev_indices: BTreeSet<FieldIndex> = prev_retained_schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| stage_plan.retained_after.contains(f.name()))
            .map(|(idx, _)| idx)
            .collect();
        let mut retained_eval_indices = retained_new_indices.clone();
        retained_eval_indices.extend(retained_prev_indices.iter().map(|&idx| decode_len + idx));

        let mut next_retained_fields =
            Vec::with_capacity(retained_new_indices.len() + retained_prev_indices.len());
        next_retained_fields.extend(
            retained_new_indices
                .iter()
                .map(|&idx| decode_schema.fields()[idx].clone()),
        );
        next_retained_fields.extend(
            retained_prev_indices
                .iter()
                .map(|&idx| prev_retained_schema.fields()[idx].clone()),
        );
        prev_retained_schema = DataSchema::new(next_retained_fields);

        stages.push(PrewhereStage {
            field_levels: reader.field_levels_cache(),
            column_ids: reader.projected_schema.to_leaf_column_id_set(),
            retained_new_indices,
            retained_prev_indices,
            retained_eval_indices,
            filter: make_executor(&projected_filter, func_ctx, max_block_size),
            range_check,
            reader,
        });
    }

    Ok(BuiltPrewhereStages {
        stages,
        final_retained_schema: prev_retained_schema,
        all_early_names,
        late_filter: plan.late_filter,
    })
}

pub(super) struct EarlyStagesOutput {
    pub(super) selection: Option<Bitmap>,
    pub(super) retained: Option<DataBlock>,
    pub(super) bytes: usize,
}

pub(super) enum EarlyBatchesResult {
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

/// Evaluates a single unfiltered stage in `BATCH_ROWS` batches (used when no prior
/// selection or retained columns exist yet, keeping peak decode footprint within L2/L3 cache).
fn run_unfiltered_stage_batches(
    stage: &mut PrewhereStage,
    part: &FuseBlockPartInfo,
    chunks: BatchChunks,
    coalesce_rows: Option<usize>,
) -> Result<(Bitmap, Option<BlockQueue>, usize)> {
    let chunk_bytes = ChunkBytes::of_buffers(part, &chunks);
    let mut batches =
        stage
            .reader
            .parquet_batches(part, chunks, None, BATCH_ROWS, &mut stage.field_levels)?;
    let mut bytes = 0;
    let mut bits = MutableBitmap::with_capacity(part.nums_rows);
    let mut retained =
        (!stage.retained_eval_indices.is_empty()).then(|| BlockCoalescer::new(coalesce_rows));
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
pub(super) fn filter_early_stages(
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

    let undecoded =
        |chunks: &HashMap<ColumnId, DataItem>| ChunkBytes::of_chunks(part, chunks).undecoded();
    let mut iter = stages.iter_mut().zip(stage_chunks).enumerate();
    while let Some((stage_idx, (stage, mut chunks))) = iter.next() {
        let range = if exact {
            RangeResult::KeepAll
        } else {
            stage.evaluate_range(part)
        };

        if range == RangeResult::Drop {
            total_bytes += undecoded(&chunks);
            total_bytes += iter
                .map(|(_, (_, chunks))| undecoded(&chunks))
                .sum::<usize>();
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
                total_bytes += undecoded(&chunks);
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
                        run_unfiltered_stage_batches(stage, part, raw, None)?;
                    total_bytes += bytes;
                    if stage_idx == 0
                        && unpruned
                        && let Some(key) = record_leading
                    {
                        condition_cache::insert(key, part, &stage_sel);
                    }
                    if stage_sel.null_count() == stage_sel.len() {
                        total_bytes += iter
                            .map(|(_, (_, chunks))| undecoded(&chunks))
                            .sum::<usize>();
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
            total_bytes += iter
                .map(|(_, (_, chunks))| undecoded(&chunks))
                .sum::<usize>();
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
pub(super) fn run_early_stages_batched(
    stages: &mut [PrewhereStage],
    stage_chunks: Vec<BatchChunks>,
    part: &FuseBlockPartInfo,
    index_selection: Option<Bitmap>,
    selectivity_threshold: u64,
) -> Result<EarlyBatchesResult> {
    let mut selection = index_selection;
    let mut prev_retained: Option<BlockQueue> = None;
    let mut total_bytes = 0usize;

    let undecoded = |chunks: &BatchChunks| ChunkBytes::of_buffers(part, chunks).undecoded();
    let mut iter = stages.iter_mut().zip(stage_chunks);
    while let Some((stage, chunks)) = iter.next() {
        let range = stage.evaluate_range(part);
        let chunk_bytes = ChunkBytes::of_buffers(part, &chunks);

        if range == RangeResult::Drop {
            total_bytes += chunk_bytes.undecoded();
            total_bytes += iter.map(|(_, chunks)| undecoded(&chunks)).sum::<usize>();
            return Ok(EarlyBatchesResult::Empty { bytes: total_bytes });
        }

        if range == RangeResult::KeepAll {
            if stage.retained_new_indices.is_empty() {
                total_bytes += chunk_bytes.undecoded();
                prev_retained = project_retained_queue(prev_retained, &stage.retained_prev_indices);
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
                BATCH_ROWS,
                &mut stage.field_levels,
            )?;
            let mut prev_q = project_retained_queue(prev_retained, &stage.retained_prev_indices);
            let mut next_retained = BlockCoalescer::new(Some(BATCH_ROWS));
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
                    merge_retained(prev_q.as_mut(), projected, |piece| {
                        next_retained.push(piece)
                    })?;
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
        if selection.is_none() && prev_retained.is_none() {
            let (stage_sel, retained, bytes) =
                run_unfiltered_stage_batches(stage, part, chunks, Some(BATCH_ROWS))?;
            total_bytes += bytes;
            if stage_sel.null_count() == stage_sel.len() {
                total_bytes += iter.map(|(_, chunks)| undecoded(&chunks)).sum::<usize>();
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
            BATCH_ROWS,
            &mut stage.field_levels,
        )?;
        let expected_rows = selection
            .as_ref()
            .map_or(part.nums_rows, |s| s.len() - s.null_count());
        let mut stage_bits = MutableBitmap::with_capacity(expected_rows);
        let mut next_retained = (!stage.retained_eval_indices.is_empty())
            .then(|| BlockCoalescer::new(Some(BATCH_ROWS)));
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
                merge_retained(prev_retained.as_mut(), stage_batch, |piece| {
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
                    Ok(())
                })?;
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
            total_bytes += iter.map(|(_, chunks)| undecoded(&chunks)).sum::<usize>();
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
