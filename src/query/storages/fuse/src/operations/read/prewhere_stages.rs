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
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_catalog::plan::PrewhereInfo;
use databend_common_catalog::plan::Projection;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::DataSchema;
use databend_common_expression::Expr;
use databend_common_expression::FieldIndex;
use databend_common_expression::FilterExecutor;
use databend_common_expression::FunctionCall;
use databend_common_expression::FunctionContext;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::local_fn;
use databend_storages_common_pruner::RangeIndexInput;
use databend_storages_common_pruner::RangePruner;
use databend_storages_common_pruner::RangePrunerCreator;
use databend_storages_common_pruner::RangeResult;

use crate::fuse_part::FuseBlockPartInfo;
use crate::io::BlockReader;
use crate::io::FieldLevelsCache;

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
