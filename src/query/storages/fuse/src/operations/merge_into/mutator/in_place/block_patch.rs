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

//! The in-place matched path of MERGE INTO and UPDATE ... FROM.
//!
//! The matched rows are sorted by `_row_id`, so the rows of a target block come in order and
//! together. [`BlockPatch`] applies the matched clauses to one target block, read once, and
//! produces the block with the updated rows in place and the deleted rows removed.

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::hash_map::Entry as StdEntry;

use ahash::AHashMap;
use databend_common_catalog::plan::split_row_id;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::EvaluateOptions;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FieldIndex;
use databend_common_expression::FunctionContext;
use databend_common_expression::RawExpr;
use databend_common_expression::RemoteExpr;
use databend_common_expression::ScalarRef;
use databend_common_expression::type_check::check;
use databend_common_expression::types::Buffer;
use databend_common_expression::types::DataType;
use databend_common_expression::types::MutableBitmap;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::VectorScalarRef;
use databend_common_expression::types::geography::GeographyRef;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_hashtable::RowPtr;
use databend_common_sql::executor::physical_plans::MatchExpr;

use super::super::MatchedOps;
use super::super::MatchedOpsResult;
use super::super::clause_claim::claim_clause_rows;
use super::super::clause_claim::prepare_filter_expr;
use super::cluster_order::evaluated_cluster_keys_changed as check_eval_cluster_keys_changed;
use crate::statistics::ClusterStatsGenerator;

/// How the in-place path of a mutation patches target blocks. Built by the physical planner.
///
/// A payload block holds `_row_id` at position 0, then the source columns the matched clauses
/// read. The clauses are evaluated over the payload followed by `target_columns`.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct InPlaceUpdateSpec {
    pub payload_num_columns: usize,
    /// Whether the clauses read `_row_id` as Nullable. The payload holds it as UInt64, the
    /// type the rows are sorted by.
    pub wrap_row_id: bool,
    /// The target columns the clauses read: (position in the stored block, wrap in Nullable).
    /// They include every assigned column: a row an UPDATE clause takes keeps the current
    /// value of a column the clause does not assign.
    pub target_columns: Vec<(usize, bool)>,
    /// The clauses, over the payload followed by `target_columns`.
    pub matched: MatchExpr,
    /// Field of `schema_with_stream()` -> its position in the evaluation input.
    pub field_index_of_input_schema: HashMap<FieldIndex, usize>,
    /// The assigned columns: (field of `schema_with_stream()`, position in the stored block).
    pub update_columns: Vec<(FieldIndex, usize)>,
    /// Stored computed columns that depend on an assigned column: (position in the stored
    /// block, expression over the positions of the stored block).
    pub computed_columns: Vec<(usize, RemoteExpr)>,
    /// `Some` for `UPDATE ... FROM` with `error_on_nondeterministic_update = 0`: these payload
    /// columns take, per target row, the first non-NULL value among its matched rows. The
    /// rows are reduced before they are packed into tasks, see `TransformBlockTaskPacker`.
    pub any_columns: Option<Vec<usize>>,
    /// The positions in the stored block of the cluster key columns in `update_columns` or
    /// `computed_columns`. See [`PatchedBlock::cluster_key_changed`].
    pub cluster_key_positions: Vec<usize>,
}

const UNTOUCHED: u8 = 0;
const UPDATED: u8 = 1;
const DELETED: u8 = 2;

pub(crate) fn multiple_source_rows_matched() -> ErrorCode {
    ErrorCode::MultipleSourceRowsMatched(
        "multi rows from source match one and the same row in the target_table multi times",
    )
}

/// The `_row_id` column of `block`.
pub(crate) fn row_ids(block: &DataBlock, row_id_offset: usize) -> Buffer<u64> {
    let column = block
        .get_by_offset(row_id_offset)
        .to_column()
        .remove_nullable();
    column.into_number().unwrap().into_u_int64().unwrap()
}

/// The offsets in their target block of the rows of `block`, from its `_row_id` column.
pub(crate) fn row_offsets(block: &DataBlock, row_id_offset: usize) -> Vec<u32> {
    row_ids(block, row_id_offset)
        .iter()
        .map(|row_id| split_row_id(*row_id).1 as u32)
        .collect()
}

/// Whether `runs` (sorted ascending by `_row_id` within one target block prefix) covers every row
/// offset `0..block_row_count` with no gaps or out-of-range offsets.
pub(crate) fn is_runs_covering_full_block(block_row_count: u64, runs: &[DataBlock]) -> bool {
    let total_rows: usize = runs.iter().map(DataBlock::num_rows).sum();
    if block_row_count == 0 || (total_rows as u64) < block_row_count {
        return false;
    }
    let mut expected_next: u64 = 0;
    for run in runs {
        for &rid in row_ids(run, 0).iter() {
            let off = split_row_id(rid).1;
            if off >= block_row_count {
                return false;
            }
            if off == expected_next {
                expected_next += 1;
            } else if expected_next == 0 || off + 1 != expected_next {
                return false;
            }
        }
    }
    expected_next == block_row_count
}

pub(super) fn full_column(entry: &BlockEntry) -> Column {
    entry.to_column().decode_owned()
}

pub(super) fn cast_column(
    entry: &BlockEntry,
    num_rows: usize,
    data_type: &DataType,
    func_ctx: &FunctionContext,
) -> Result<Column> {
    if &entry.data_type() == data_type {
        return Ok(full_column(entry));
    }
    let expr = check(
        RawExpr::Cast {
            span: None,
            is_try: false,
            expr: Box::new(RawExpr::ColumnRef {
                span: None,
                id: 0,
                data_type: entry.data_type(),
                display_name: "".to_string(),
            }),
            dest_type: data_type.clone(),
        },
        &BUILTIN_FUNCTIONS,
    )?;
    let block = DataBlock::new(vec![entry.clone()], num_rows);
    let value = Evaluator::new(&block, func_ctx, &BUILTIN_FUNCTIONS).run(&expr)?;
    Ok(value
        .convert_to_full_column(data_type, num_rows)
        .decode_owned())
}

/// `base` with the rows `src` points at in `patches` replaced: row `i` of the result is row
/// `src[i].row_index` of `base` if `src[i].chunk_index` is 0, else of
/// `patches[src[i].chunk_index - 1]`.
pub(super) fn patch_column(
    base: Column,
    patches: impl Iterator<Item = Column>,
    data_type: &DataType,
    src: &[RowPtr],
) -> Column {
    let columns = std::iter::once(base).chain(patches).collect::<Vec<_>>();
    let columns = Column::take_downcast_column_vec(&columns);
    Column::take_column_vec_indices(&columns, data_type.clone(), src)
}

/// [`InPlaceUpdateSpec`] resolved against the table.
pub(crate) struct PatchSpec {
    pub(super) wrap_row_id: bool,
    pub(super) target_columns: Vec<(usize, bool)>,
    /// Mask over `target_columns`: `true` iff `MatchedOps::apply` actually reads that slot (either
    /// referenced by a condition/assignment expression or preserved across a partial multi-clause
    /// `UPDATE`). Slots with `false` are never read and are unconditionally overwritten on every
    /// updated row, so `evaluate_runs` fills them with a zero-cost constant placeholder.
    pub(super) eval_target_mask: Vec<bool>,
    /// Stored positions of `target_columns` where `eval_target_mask` is `true`.
    pub(super) eval_target_positions: Vec<usize>,
    pub(super) ops: MatchedOps,
    /// (field of `schema_with_stream()`, position in the stored block, stored type).
    pub(super) update_columns: Vec<(FieldIndex, usize, DataType)>,
    pub(super) computed_columns: Vec<(usize, Expr, DataType)>,
    pub(super) cluster_key_positions: Vec<usize>,
    pub(super) func_ctx: FunctionContext,
}

impl PatchSpec {
    /// `stored_types` are the types of the columns of a stored block.
    pub(crate) fn try_create(
        spec: &InPlaceUpdateSpec,
        stored_types: &[DataType],
        func_ctx: FunctionContext,
    ) -> Result<Self> {
        let mut needed_inputs = HashSet::new();
        for (cond, update_list) in &spec.matched {
            if let Some(c) = cond {
                let expr = c.as_expr(&BUILTIN_FUNCTIONS);
                needed_inputs.extend(
                    expr.column_refs()
                        .keys()
                        .copied()
                        .filter(|&id| id >= spec.payload_num_columns),
                );
            }
            if let Some(ulist) = update_list {
                for (_, remote_expr) in ulist {
                    let expr = remote_expr.as_expr(&BUILTIN_FUNCTIONS);
                    needed_inputs.extend(
                        expr.column_refs()
                            .keys()
                            .copied()
                            .filter(|&id| id >= spec.payload_num_columns),
                    );
                }
                for &(field_idx, _) in &spec.update_columns {
                    if !ulist.iter().any(|(uf, _)| *uf == field_idx)
                        && let Some(&in_pos) = spec.field_index_of_input_schema.get(&field_idx)
                    {
                        needed_inputs.insert(in_pos);
                    }
                }
            }
        }
        let mut eval_target_mask = Vec::with_capacity(spec.target_columns.len());
        let mut eval_target_positions = Vec::new();
        for (t_idx, &(stored_pos, _)) in spec.target_columns.iter().enumerate() {
            let needed = needed_inputs.contains(&(spec.payload_num_columns + t_idx));
            eval_target_mask.push(needed);
            if needed {
                eval_target_positions.push(stored_pos);
            }
        }
        let ops = MatchedOps::create(
            &func_ctx,
            0,
            &spec.matched,
            spec.field_index_of_input_schema.clone(),
        )?;
        Ok(Self {
            wrap_row_id: spec.wrap_row_id,
            target_columns: spec.target_columns.clone(),
            eval_target_mask,
            eval_target_positions,
            ops,
            update_columns: spec
                .update_columns
                .iter()
                .map(|(field, position)| (*field, *position, stored_types[*position].clone()))
                .collect(),
            computed_columns: spec
                .computed_columns
                .iter()
                .map(|(position, expr)| {
                    (
                        *position,
                        expr.as_expr(&BUILTIN_FUNCTIONS),
                        stored_types[*position].clone(),
                    )
                })
                .collect(),
            cluster_key_positions: spec.cluster_key_positions.clone(),
            func_ctx,
        })
    }
}

/// Zero-IO full-block `DELETE` classifier used by `TransformInPlacePrefetch` before reading
/// Parquet or Bloom files. All expression evaluation runs strictly on `Event::Sync`
/// (`QueryWorkerPool`), never on `GlobalIORuntime`.
pub(crate) enum PayloadDeletePrecheck {
    /// First matched clause is unconditional `DELETE` (`(None, None)`): every matched row is
    /// deleted with zero expression evaluation.
    Unconditional,
    /// All matched clauses are payload-only `DELETE`s (`target_columns.is_empty()` and no
    /// `UPDATE` clause): evaluate [`EvaluatedPatchDelta`] once on `Event::Sync` when
    /// `total_run_rows >= block_meta.row_count`; either all rows are deleted (zero IO) or the
    /// evaluated delta is forwarded to [`BlockPatch`] without re-evaluation.
    AllPayloadDeletes(Box<PatchSpec>),
    /// Leading deterministic payload-only `DELETE` clause(s) followed by `UPDATE` or
    /// target-column clauses (e.g. CDC `WHEN MATCHED AND s.op = 'D' THEN DELETE WHEN MATCHED THEN UPDATE ...`):
    /// when `runs` covers `0..block_meta.row_count`, evaluate those leading `DELETE`s on
    /// `Event::Sync`; if they consume 100% of `runs`, no row reaches later clauses and the whole
    /// block is deleted with zero IO.
    LeadingPayloadDeletes {
        wrap_row_id: bool,
        payload_num_columns: usize,
        predicates: Vec<Expr>,
        func_ctx: FunctionContext,
    },
}

impl PayloadDeletePrecheck {
    pub(crate) fn try_create(
        spec: &InPlaceUpdateSpec,
        stored_types: &[DataType],
        func_ctx: FunctionContext,
    ) -> Result<Option<Self>> {
        if matches!(spec.matched.first(), Some((None, None))) {
            return Ok(Some(Self::Unconditional));
        }
        if !spec.matched.is_empty()
            && spec.target_columns.is_empty()
            && spec.matched.iter().all(|(_, u)| u.is_none())
        {
            return Ok(Some(Self::AllPayloadDeletes(Box::new(
                PatchSpec::try_create(spec, stored_types, func_ctx)?,
            ))));
        }
        let mut predicates = Vec::new();
        for (cond, update) in &spec.matched {
            if update.is_some() {
                break;
            }
            let Some(remote_expr) = cond else {
                break;
            };
            let expr = remote_expr.as_expr(&BUILTIN_FUNCTIONS);
            let payload_only = expr
                .column_refs()
                .keys()
                .all(|&col_id| col_id < spec.payload_num_columns);
            if !payload_only || !expr.is_deterministic(&BUILTIN_FUNCTIONS) {
                break;
            }
            predicates.push(prepare_filter_expr(expr)?);
        }
        if predicates.is_empty() {
            Ok(None)
        } else {
            Ok(Some(Self::LeadingPayloadDeletes {
                wrap_row_id: spec.wrap_row_id,
                payload_num_columns: spec.payload_num_columns,
                predicates,
                func_ctx,
            }))
        }
    }

    pub(crate) fn leading_consumes_all_runs(
        wrap_row_id: bool,
        payload_num_columns: usize,
        predicates: &[Expr],
        func_ctx: &FunctionContext,
        runs: &[DataBlock],
    ) -> Result<bool> {
        for run in runs {
            if run.is_empty() {
                continue;
            }
            let num_rows = run.num_rows();
            let mut entries = run.columns()[..payload_num_columns].to_vec();
            if wrap_row_id {
                entries[0] = entries[0].to_column().wrap_nullable(None).into();
            }
            let payload_block = DataBlock::new(entries, num_rows);
            let evaluator = Evaluator::new(&payload_block, func_ctx, &BUILTIN_FUNCTIONS);
            let mut options = EvaluateOptions::default();
            let mut unclaimed = None;
            let mut all_deleted = false;
            for pred in predicates {
                let (_, exhausted) = claim_clause_rows(
                    &evaluator,
                    Some(pred),
                    &mut unclaimed,
                    &mut options,
                    num_rows,
                )?;
                if exhausted {
                    all_deleted = true;
                    break;
                }
            }
            if !all_deleted {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// 0-based pointer into [`EvaluatedPatchDelta::updates`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct UpdatePtr {
    pub(super) chunk_idx: u32,
    pub(super) row_idx: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RowDeltaState {
    Updated(UpdatePtr),
    Deleted,
}

/// Evaluated row-level mutation delta for one target block (`0..origin_num_rows`), shared across
/// payload-only pre-evaluation, [`super::turbo_patch::try_patch_turbo`], and [`BlockPatch`] so
/// matched clauses, casts, and stored computed columns are never evaluated twice when turbo
/// patching falls back.
pub(crate) struct EvaluatedPatchDelta {
    /// Sorted ascending by row offset: `(row_offset, UpdatePtr)` into `updates`.
    pub(super) updated_rows: Vec<(u32, UpdatePtr)>,
    /// Sorted ascending distinct deleted row offsets.
    pub(super) deleted_offsets: Vec<u32>,
    /// Assigned columns of updated rows in `PatchSpec::update_columns` order, cast to stored types.
    pub(super) updates: Vec<DataBlock>,
    /// Optional pre-evaluated `STORED` computed columns over `updated_rows` (indexed
    /// `0..updated_rows.len()` in ascending `row_offset` order).
    pub(super) computed_values: HashMap<usize, Column>,
}

impl EvaluatedPatchDelta {
    pub(crate) fn is_empty(&self) -> bool {
        self.updated_rows.is_empty() && self.deleted_offsets.is_empty()
    }

    pub(crate) fn deleted_count(&self) -> usize {
        self.deleted_offsets.len()
    }

    pub(crate) fn evaluate_runs<F>(
        origin_num_rows: usize,
        capacity_hint: usize,
        spec: &PatchSpec,
        runs: Vec<DataBlock>,
        mut load_target_column: F,
    ) -> Result<Self>
    where
        F: FnMut(usize, &[u32]) -> Result<BlockEntry>,
    {
        let mut seen: AHashMap<u32, RowDeltaState> = AHashMap::with_capacity(capacity_hint);
        let mut updates: Vec<DataBlock> = Vec::with_capacity(runs.len());

        for run in runs {
            if run.is_empty() {
                continue;
            }
            let offsets = row_offsets(&run, 0);
            let num_rows = run.num_rows();
            let mut entries = run.take_columns();
            if spec.wrap_row_id {
                entries[0] = entries[0].to_column().wrap_nullable(None).into();
            }
            for (t_idx, &(position, wrap_nullable)) in spec.target_columns.iter().enumerate() {
                if spec.eval_target_mask[t_idx] {
                    let column = load_target_column(position, offsets.as_slice())?;
                    entries.push(if wrap_nullable {
                        column.to_column().wrap_nullable(None).into()
                    } else {
                        column
                    });
                } else {
                    entries.push(BlockEntry::new_const_column(
                        DataType::Null,
                        databend_common_expression::Scalar::Null,
                        num_rows,
                    ));
                }
            }

            let MatchedOpsResult {
                delete_row_ids,
                updated,
            } = spec.ops.apply(DataBlock::new(entries, num_rows))?;

            for row_ids in &delete_row_ids {
                for offset in row_offsets(row_ids, 0) {
                    if offset as usize >= origin_num_rows {
                        return Err(ErrorCode::Internal(format!(
                            "in-place delete row offset {offset} out of bounds for block with {origin_num_rows} rows"
                        )));
                    }
                    match seen.entry(offset) {
                        StdEntry::Occupied(e) => {
                            if matches!(e.get(), RowDeltaState::Updated(_)) {
                                return Err(multiple_source_rows_matched());
                            }
                            // Deleting a row twice is idempotent.
                        }
                        StdEntry::Vacant(e) => {
                            e.insert(RowDeltaState::Deleted);
                        }
                    }
                }
            }

            if updated.is_empty() {
                continue;
            }
            let chunk_idx = updates.len() as u32;
            for (row_idx, offset) in row_offsets(&updated, 0).into_iter().enumerate() {
                if offset as usize >= origin_num_rows {
                    return Err(ErrorCode::Internal(format!(
                        "in-place update row offset {offset} out of bounds for block with {origin_num_rows} rows"
                    )));
                }
                if seen
                    .insert(
                        offset,
                        RowDeltaState::Updated(UpdatePtr {
                            chunk_idx,
                            row_idx: row_idx as u32,
                        }),
                    )
                    .is_some()
                {
                    return Err(multiple_source_rows_matched());
                }
            }
            let values = spec
                .update_columns
                .iter()
                .map(|(field, _, data_type)| {
                    let entry = updated.get_by_offset(spec.ops.value_position(*field));
                    Ok(cast_column(entry, updated.num_rows(), data_type, &spec.func_ctx)?.into())
                })
                .collect::<Result<Vec<_>>>()?;
            updates.push(DataBlock::new(values, updated.num_rows()));
        }

        let mut updated_rows = Vec::new();
        let mut deleted_offsets = Vec::new();
        for (offset, state) in seen {
            match state {
                RowDeltaState::Updated(ptr) => updated_rows.push((offset, ptr)),
                RowDeltaState::Deleted => deleted_offsets.push(offset),
            }
        }
        updated_rows.sort_unstable_by_key(|&(off, _)| off);
        deleted_offsets.sort_unstable();
        Ok(Self {
            updated_rows,
            deleted_offsets,
            updates,
            computed_values: HashMap::new(),
        })
    }
}

/// The result of patching a block: `block` is `None` if every row was deleted.
pub(crate) struct PatchedBlock {
    pub block: Option<DataBlock>,
    pub updated_rows: u64,
    pub deleted_rows: u64,
    /// Whether an updated row holds a value of a cluster key column other than its stored
    /// one. If not, the stored cluster key columns are kept, and the block keeps the order
    /// of the stored block.
    pub cluster_key_changed: bool,
    /// The positions of the assigned and computed columns whose updated rows hold other values
    /// than the stored block. The others hold the stored columns.
    pub changed_columns: BTreeSet<usize>,
}

/// One target block being patched. Fed the matched rows of the block, in any number of runs,
/// then finished.
pub(crate) struct BlockPatch {
    /// The stored block as read. Only the columns the patch replaces are decoded.
    stored: DataBlock,
    /// Per row of `stored`: UNTOUCHED, UPDATED or DELETED.
    state: Vec<u8>,
    /// Per row of `stored`: where its assigned values are. Chunk 0 is `stored`, chunk `k` is
    /// `updates[k - 1]`.
    src: Vec<RowPtr>,
    /// The assigned columns of updated rows, in `PatchSpec::update_columns` order, cast to the
    /// stored types.
    updates: Vec<DataBlock>,
    /// Optional pre-evaluated `STORED` computed columns from [`EvaluatedPatchDelta`].
    computed_values: HashMap<usize, Column>,
}

impl BlockPatch {
    pub(crate) fn from_delta(stored: DataBlock, delta: EvaluatedPatchDelta) -> Self {
        let num_rows = stored.num_rows();
        let mut state = vec![UNTOUCHED; num_rows];
        let mut src: Vec<RowPtr> = (0..num_rows as u32)
            .map(|row_index| RowPtr {
                chunk_index: 0,
                row_index,
            })
            .collect();
        for (offset, ptr) in delta.updated_rows {
            state[offset as usize] = UPDATED;
            src[offset as usize] = RowPtr {
                chunk_index: ptr.chunk_idx + 1,
                row_index: ptr.row_idx,
            };
        }
        for offset in delta.deleted_offsets {
            state[offset as usize] = DELETED;
        }
        Self {
            stored,
            state,
            src,
            updates: delta.updates,
            computed_values: delta.computed_values,
        }
    }

    /// Applies the clauses and returns the patched block, or `None` if no row changed.
    /// When `cluster_check` provides `(generator, true)` (meaning the stored block already has
    /// `cluster_stats` matching `generator.cluster_key_id`), expression cluster keys are evaluated
    /// over only the updated rows so updates that keep the evaluated key values (such as
    /// same-month timestamp updates under `CLUSTER BY (DATE_TRUNC(MONTH, ts), ...)`) avoid
    /// re-sorting all columns and demoting the block's clustering level to 0.
    pub(crate) fn finish(
        self,
        spec: &PatchSpec,
        cluster_check: Option<(&ClusterStatsGenerator, bool)>,
    ) -> Result<Option<PatchedBlock>> {
        let updated_rows = self.state.iter().filter(|state| **state == UPDATED).count();
        let deleted_rows = self.state.iter().filter(|state| **state == DELETED).count();
        if updated_rows == 0 && deleted_rows == 0 {
            return Ok(None);
        }

        let num_rows = self.stored.num_rows();
        let mut entries = self.stored.take_columns();
        let mut changed_columns = BTreeSet::new();
        let mut prev_cluster_cols = Vec::new();
        let updated_positions: Vec<usize> = self
            .state
            .iter()
            .enumerate()
            .filter_map(|(row, state)| (*state == UPDATED).then_some(row))
            .collect();

        for (k, (_, position, data_type)) in spec.update_columns.iter().enumerate() {
            let unchanged = updated_positions.iter().all(|&row| {
                let ptr = self.src[row];
                let patch_entry = self.updates[ptr.chunk_index as usize - 1].get_by_offset(k);
                match (
                    entries[*position].index(row),
                    patch_entry.index(ptr.row_index as usize),
                ) {
                    (Some(old), Some(new)) => same_value(old, new),
                    _ => false,
                }
            });
            if unchanged {
                continue;
            }
            if spec.cluster_key_positions.contains(position) {
                prev_cluster_cols.push((*position, entries[*position].clone()));
            }
            let base = full_column(&entries[*position]);
            let patches = self
                .updates
                .iter()
                .map(|update| update.get_by_offset(k).to_column());
            entries[*position] = patch_column(base, patches, data_type, &self.src).into();
            changed_columns.insert(*position);
        }

        if !spec.computed_columns.is_empty() && updated_rows > 0 {
            let mut updated = Vec::with_capacity(updated_rows);
            let mut src = Vec::with_capacity(num_rows);
            for (row, state) in self.state.iter().enumerate() {
                if *state == UPDATED {
                    src.push(RowPtr {
                        chunk_index: 1,
                        row_index: updated.len() as u32,
                    });
                    updated.push(row as u32);
                } else {
                    src.push(RowPtr {
                        chunk_index: 0,
                        row_index: row as u32,
                    });
                }
            }
            let mut updated_block_opt: Option<DataBlock> = None;
            let mut computed_values = self.computed_values;
            for (position, expr, data_type) in &spec.computed_columns {
                let value = if let Some(pre) = computed_values.remove(position) {
                    pre
                } else {
                    let updated_block = match &updated_block_opt {
                        Some(b) => b,
                        None => {
                            let b = DataBlock::new(entries.clone(), num_rows)
                                .take(updated.as_slice())?;
                            updated_block_opt.insert(b)
                        }
                    };
                    Evaluator::new(updated_block, &spec.func_ctx, &BUILTIN_FUNCTIONS)
                        .run(expr)?
                        .convert_to_full_column(data_type, updated_rows)
                        .decode_owned()
                };
                let unchanged = updated.iter().enumerate().all(|(i, &row)| {
                    match (entries[*position].index(row as usize), value.index(i)) {
                        (Some(old), Some(new)) => same_value(old, new),
                        _ => false,
                    }
                });
                if unchanged {
                    continue;
                }
                if spec.cluster_key_positions.contains(position)
                    && !prev_cluster_cols.iter().any(|(p, _)| p == position)
                {
                    prev_cluster_cols.push((*position, entries[*position].clone()));
                }
                let base = full_column(&entries[*position]);
                entries[*position] =
                    patch_column(base, std::iter::once(value), data_type, &src).into();
                changed_columns.insert(*position);
            }
        }
        let mut cluster_key_changed = !prev_cluster_cols.is_empty();
        if cluster_key_changed
            && updated_rows > 0
            && let Some((generator, true)) = cluster_check
        {
            cluster_key_changed = evaluated_cluster_keys_changed(
                generator,
                &entries,
                &prev_cluster_cols,
                &self.state,
                num_rows,
            )?;
        }

        let mut block = DataBlock::new(entries, num_rows);
        if deleted_rows > 0 {
            let mut bitmap = MutableBitmap::with_capacity(num_rows);
            for state in &self.state {
                bitmap.push(*state != DELETED);
            }
            block = block.filter_with_bitmap(&bitmap.into())?;
        }
        Ok(Some(PatchedBlock {
            block: (!block.is_empty()).then_some(block),
            updated_rows: updated_rows as u64,
            deleted_rows: deleted_rows as u64,
            cluster_key_changed,
            changed_columns,
        }))
    }
}

/// Delegates expression `CLUSTER BY` evaluation over ONLY `UPDATED` rows to
/// [`super::cluster_order::evaluated_cluster_keys_changed`].
fn evaluated_cluster_keys_changed(
    generator: &ClusterStatsGenerator,
    entries: &[BlockEntry],
    prev_cluster_cols: &[(usize, BlockEntry)],
    state: &[u8],
    num_rows: usize,
) -> Result<bool> {
    let changed_positions: Vec<usize> = prev_cluster_cols.iter().map(|(p, _)| *p).collect();
    let updated: Vec<u32> = state
        .iter()
        .enumerate()
        .filter_map(|(row, s)| (*s == UPDATED).then_some(row as u32))
        .collect();
    check_eval_cluster_keys_changed(
        generator,
        &changed_positions,
        entries.len(),
        updated.len(),
        |col_idx| {
            let after_sliced = DataBlock::new(vec![entries[col_idx].clone()], num_rows)
                .take(updated.as_slice())?
                .take_columns()
                .pop()
                .unwrap();
            let before_sliced = if let Some((_, prev_entry)) =
                prev_cluster_cols.iter().find(|(p, _)| *p == col_idx)
            {
                DataBlock::new(vec![prev_entry.clone()], num_rows)
                    .take(updated.as_slice())?
                    .take_columns()
                    .pop()
                    .unwrap()
            } else {
                after_sliced.clone()
            };
            Ok(Some((before_sliced, after_sliced)))
        },
    )
}

/// Whether `patched` holds the value of `stored` in every updated row, as the same
/// representation: two NULLs are the same, two floats are the same if their bits are.
#[cfg(test)]
fn same_updated_values(stored: &BlockEntry, patched: &BlockEntry, state: &[u8]) -> bool {
    state
        .iter()
        .enumerate()
        .filter(|(_, state)| **state == UPDATED)
        .all(|(row, _)| match (stored.index(row), patched.index(row)) {
            (Some(stored), Some(patched)) => same_value(stored, patched),
            _ => false,
        })
}

/// Whether `left` and `right` are stored the same. `==` is not: it holds for `-0.0` and `0.0`,
/// for a `TIMESTAMP_TZ` instant at two offsets, for `1 month` and `30 days`, and for two JSON
/// encodings of one value.
pub(super) fn same_value(left: ScalarRef, right: ScalarRef) -> bool {
    match (left, right) {
        (ScalarRef::Null, ScalarRef::Null)
        | (ScalarRef::EmptyArray, ScalarRef::EmptyArray)
        | (ScalarRef::EmptyMap, ScalarRef::EmptyMap) => true,
        (
            ScalarRef::Number(NumberScalar::Float32(left)),
            ScalarRef::Number(NumberScalar::Float32(right)),
        ) => left.to_bits() == right.to_bits(),
        (
            ScalarRef::Number(NumberScalar::Float64(left)),
            ScalarRef::Number(NumberScalar::Float64(right)),
        ) => left.to_bits() == right.to_bits(),
        // The integers, the floats are above.
        (ScalarRef::Number(left), ScalarRef::Number(right)) => left == right,
        // The value and the size.
        (ScalarRef::Decimal(left), ScalarRef::Decimal(right)) => left == right,
        (ScalarRef::Boolean(left), ScalarRef::Boolean(right)) => left == right,
        (ScalarRef::String(left), ScalarRef::String(right)) => left == right,
        (ScalarRef::Timestamp(left), ScalarRef::Timestamp(right))
        | (ScalarRef::TimestampNtz(left), ScalarRef::TimestampNtz(right)) => left == right,
        (ScalarRef::Date(left), ScalarRef::Date(right)) => left == right,
        // The instant and the offset.
        (ScalarRef::TimestampTz(left), ScalarRef::TimestampTz(right)) => left.0 == right.0,
        // The months, the days and the microseconds.
        (ScalarRef::Interval(left), ScalarRef::Interval(right)) => left.0 == right.0,
        (ScalarRef::Binary(left), ScalarRef::Binary(right))
        | (ScalarRef::Bitmap(left), ScalarRef::Bitmap(right))
        | (ScalarRef::Variant(left), ScalarRef::Variant(right))
        | (ScalarRef::Geometry(left), ScalarRef::Geometry(right))
        | (ScalarRef::Geography(GeographyRef(left)), ScalarRef::Geography(GeographyRef(right))) => {
            left == right
        }
        (
            ScalarRef::Vector(VectorScalarRef::Int8(left)),
            ScalarRef::Vector(VectorScalarRef::Int8(right)),
        ) => left == right,
        (
            ScalarRef::Vector(VectorScalarRef::Float32(left)),
            ScalarRef::Vector(VectorScalarRef::Float32(right)),
        ) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right)
                    .all(|(left, right)| left.to_bits() == right.to_bits())
        }
        (ScalarRef::Opaque(left), ScalarRef::Opaque(right)) => left == right,
        (ScalarRef::Tuple(left), ScalarRef::Tuple(right)) => {
            left.len() == right.len()
                && left
                    .into_iter()
                    .zip(right)
                    .all(|(left, right)| same_value(left, right))
        }
        (ScalarRef::Array(left), ScalarRef::Array(right))
        | (ScalarRef::Map(left), ScalarRef::Map(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right.iter())
                    .all(|(left, right)| same_value(left, right))
        }
        // Different kinds: a NULL and a value.
        _ => false,
    }
}

/// Records that the patch of `prefix` starts. A target block must be patched once only, as
/// a second patch would write over the first.
pub(crate) fn start_prefix(finished: &mut HashSet<u64>, prefix: u64) -> Result<()> {
    if !finished.insert(prefix) {
        return Err(ErrorCode::Internal(format!(
            "in-place update: target block with row id prefix {prefix} is patched twice"
        )));
    }
    Ok(())
}

/// Splits `block` into runs of consecutive rows with the same target block, as
/// (row id prefix, run).
pub(crate) fn split_runs(block: &DataBlock) -> Vec<(u64, DataBlock)> {
    let column = block.get_by_offset(0).to_column().remove_nullable();
    let row_ids = column.into_number().unwrap().into_u_int64().unwrap();
    let mut runs = Vec::new();
    let mut start = 0;
    for row in 1..=row_ids.len() {
        let prefix = split_row_id(row_ids[start]).0;
        if row == row_ids.len() || split_row_id(row_ids[row]).0 != prefix {
            runs.push((prefix, block.slice(start..row)));
            start = row;
        }
    }
    runs
}

#[cfg(test)]
mod tests {
    use databend_common_catalog::plan::compute_row_id;
    use databend_common_column::types::months_days_micros;
    use databend_common_column::types::timestamp_tz;
    use databend_common_expression::FromData;
    use databend_common_expression::Scalar;
    use databend_common_expression::types::AccessType;
    use databend_common_expression::types::F32;
    use databend_common_expression::types::Float32Type;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::UInt64Type;
    use itertools::Itertools;

    use super::*;

    fn row_ids(rows: &[(u64, u64)]) -> BlockEntry {
        UInt64Type::from_data(
            rows.iter()
                .map(|(prefix, offset)| compute_row_id(*prefix, *offset))
                .collect::<Vec<_>>(),
        )
        .into()
    }

    fn int32_values(block: &DataBlock, index: usize) -> Vec<i32> {
        let column = block.get_by_offset(index).to_column();
        Int32Type::try_downcast_column(&column).unwrap().to_vec()
    }

    #[test]
    fn test_same_value_compares_representations() {
        let f32 = |value: f32| Scalar::Number(NumberScalar::Float32(value.into()));
        let f64 = |value: f64| Scalar::Number(NumberScalar::Float64(value.into()));
        let same = |left: &Scalar, right: &Scalar| same_value(left.as_ref(), right.as_ref());
        assert!(same(&f32(1.5), &f32(1.5)));
        assert!(!same(&f32(0.0), &f32(-0.0)));
        assert!(!same(&f64(-0.0), &f64(0.0)));
        assert!(same(&f64(f64::NAN), &f64(f64::NAN)));
        let other_nan = f64::from_bits(f64::NAN.to_bits() | 1);
        assert!(!same(&f64(f64::NAN), &f64(other_nan)));
        assert!(same(&Scalar::Null, &Scalar::Null));
        assert!(!same(&Scalar::Null, &f32(0.0)));
        assert!(same(
            &Scalar::String("a".to_string()),
            &Scalar::String("a".to_string())
        ));
        assert!(!same(
            &Scalar::Tuple(vec![f32(1.0), f32(0.0)]),
            &Scalar::Tuple(vec![f32(1.0), f32(-0.0)])
        ));
        let array = |value: f32| Scalar::Array(Float32Type::from_data(vec![F32::from(value)]));
        assert!(same(&array(2.0), &array(2.0)));
        assert!(!same(&array(0.0), &array(-0.0)));

        // `==` holds for one instant at two offsets, and for `1 month` and `30 days`.
        let utc = Scalar::TimestampTz(timestamp_tz::new(1_000_000, 0));
        let east8 = Scalar::TimestampTz(timestamp_tz::new(1_000_000, 8 * 3600));
        assert!(utc == east8);
        assert!(!same(&utc, &east8));
        assert!(same(&east8, &east8.clone()));
        let month = Scalar::Interval(months_days_micros::new(1, 0, 0));
        let days = Scalar::Interval(months_days_micros::new(0, 30, 0));
        assert!(month == days);
        assert!(!same(&month, &days));
        assert!(same(&month, &month.clone()));

        // Two NULLs are the same value; only the updated rows are compared.
        let stored = BlockEntry::from(Int32Type::from_opt_data(vec![None, Some(1), Some(2)]));
        let patched = BlockEntry::from(Int32Type::from_opt_data(vec![None, Some(1), None]));
        assert!(same_updated_values(&stored, &patched, &[
            UPDATED, UPDATED, UNTOUCHED
        ]));
        assert!(!same_updated_values(&stored, &patched, &[
            UPDATED, UPDATED, UPDATED
        ]));
    }

    #[test]
    fn test_start_prefix_twice() {
        let mut started = HashSet::new();
        start_prefix(&mut started, 1).unwrap();
        start_prefix(&mut started, 2).unwrap();
        let err = start_prefix(&mut started, 1).unwrap_err();
        assert_eq!(err.code(), ErrorCode::INTERNAL);
    }

    #[test]
    fn test_split_runs() {
        let block = DataBlock::new(
            vec![
                row_ids(&[(1, 0), (1, 1), (2, 0), (1, 2)]),
                Int32Type::from_data(vec![0, 1, 2, 3]).into(),
            ],
            4,
        );
        let runs = split_runs(&block);
        let runs = runs
            .iter()
            .map(|(prefix, run)| (*prefix, int32_values(run, 1)))
            .collect_vec();
        assert_eq!(runs, vec![(1, vec![0, 1]), (2, vec![2]), (1, vec![3])]);
    }

    #[test]
    fn test_is_runs_covering_full_block() {
        let make_run = |rows: &[(u64, u64)]| DataBlock::new(vec![row_ids(rows)], rows.len());

        // Empty block never triggers zero-IO full-block delete.
        assert!(!is_runs_covering_full_block(0, &[]));
        assert!(!is_runs_covering_full_block(0, &[make_run(&[(1, 0)])]));

        // Exact coverage across single run, multiple runs, and adjacent duplicates.
        assert!(is_runs_covering_full_block(3, &[make_run(&[
            (7, 0),
            (7, 1),
            (7, 2)
        ])]));
        assert!(is_runs_covering_full_block(4, &[
            make_run(&[(7, 0), (7, 1)]),
            make_run(&[(7, 2), (7, 3)])
        ]));
        assert!(is_runs_covering_full_block(3, &[
            make_run(&[(7, 0), (7, 0)]),
            make_run(&[(7, 1), (7, 2), (7, 2)])
        ]));

        // Partial coverage, interior gap, missing row 0, and out-of-bounds offset all return false.
        assert!(!is_runs_covering_full_block(3, &[make_run(&[
            (7, 0),
            (7, 1)
        ])]));
        assert!(!is_runs_covering_full_block(3, &[make_run(&[
            (7, 0),
            (7, 0),
            (7, 1)
        ])]));
        assert!(!is_runs_covering_full_block(3, &[make_run(&[
            (7, 0),
            (7, 2),
            (7, 2)
        ])]));
        assert!(!is_runs_covering_full_block(3, &[make_run(&[
            (7, 1),
            (7, 2),
            (7, 3)
        ])]));
        assert!(!is_runs_covering_full_block(3, &[make_run(&[
            (7, 0),
            (7, 1),
            (7, 2),
            (7, 3)
        ])]));
    }

    #[test]
    fn test_block_patch_from_delta_reuses_evaluated_clauses_and_computed() {
        use databend_common_expression::types::NumberDataType;

        let int_dt = DataType::Number(NumberDataType::Int32);
        let stored = DataBlock::new(
            vec![
                Int32Type::from_data(vec![10, 20, 30, 40]).into(),
                Int32Type::from_data(vec![100, 200, 300, 400]).into(),
            ],
            4,
        );
        // Stored schema: col 0 = base val, col 1 = STORED computed col.
        // Payload: col 0 = _row_id, col 1 = op (0 = delete, 1 = update), col 2 = new_val.
        let cond_delete = check(
            RawExpr::FunctionCall {
                span: None,
                name: "eq".to_string(),
                params: vec![],
                args: vec![
                    RawExpr::ColumnRef {
                        span: None,
                        id: 1,
                        data_type: int_dt.clone(),
                        display_name: "op".to_string(),
                    },
                    RawExpr::Constant {
                        span: None,
                        scalar: Scalar::Number(NumberScalar::Int32(0)),
                        data_type: None,
                    },
                ],
            },
            &BUILTIN_FUNCTIONS,
        )
        .unwrap()
        .as_remote_expr();
        let new_val_expr = Expr::ColumnRef(databend_common_expression::ColumnRef {
            span: None,
            id: 2,
            data_type: int_dt.clone(),
            display_name: "new_val".to_string(),
        })
        .as_remote_expr();

        // Poisoned computed expression (`1 / 0`) proves `BlockPatch::finish` reuses
        // `delta.computed_values` instead of re-running `Evaluator` on fallback.
        let poison_computed = check(
            RawExpr::FunctionCall {
                span: None,
                name: "divide".to_string(),
                params: vec![],
                args: vec![
                    RawExpr::Constant {
                        span: None,
                        scalar: Scalar::Number(NumberScalar::Int32(1)),
                        data_type: None,
                    },
                    RawExpr::Constant {
                        span: None,
                        scalar: Scalar::Number(NumberScalar::Int32(0)),
                        data_type: None,
                    },
                ],
            },
            &BUILTIN_FUNCTIONS,
        )
        .unwrap()
        .as_remote_expr();

        let update_spec = InPlaceUpdateSpec {
            payload_num_columns: 3,
            wrap_row_id: false,
            target_columns: vec![(0, false)],
            matched: vec![
                (Some(cond_delete), None),
                (None, Some(vec![(0, new_val_expr)])),
            ],
            field_index_of_input_schema: HashMap::from([(0, 3)]),
            update_columns: vec![(0, 0)],
            computed_columns: vec![(1, poison_computed)],
            any_columns: None,
            cluster_key_positions: vec![],
        };
        let patch_spec = PatchSpec::try_create(
            &update_spec,
            &[int_dt.clone(), int_dt.clone()],
            FunctionContext::default(),
        )
        .unwrap();

        // Row 1 deleted (`op = 0`), rows 0 and 3 updated (`op = 1`), row 2 untouched.
        let run = DataBlock::new(
            vec![
                row_ids(&[(5, 0), (5, 1), (5, 3)]),
                Int32Type::from_data(vec![1, 0, 1]).into(),
                Int32Type::from_data(vec![15, 0, 45]).into(),
            ],
            3,
        );
        let mut delta =
            EvaluatedPatchDelta::evaluate_runs(4, 3, &patch_spec, vec![run], |pos, offsets| {
                stored.get_by_offset(pos).take(offsets)
            })
            .unwrap();
        assert_eq!(delta.deleted_offsets, vec![1]);
        assert_eq!(delta.updated_rows.len(), 2);

        // Pre-populate computed column values for updated rows [0, 3] as turbo Step 5 does.
        delta
            .computed_values
            .insert(1, Int32Type::from_data(vec![150, 450]));

        let patched = BlockPatch::from_delta(stored, delta)
            .finish(&patch_spec, None)
            .unwrap()
            .unwrap();
        assert_eq!(patched.updated_rows, 2);
        assert_eq!(patched.deleted_rows, 1);
        let out_block = patched.block.unwrap();
        assert_eq!(int32_values(&out_block, 0), vec![15, 30, 45]);
        assert_eq!(int32_values(&out_block, 1), vec![150, 300, 450]);
    }

    #[test]
    fn test_eval_target_mask_and_single_clause_prefilter_short_circuit() {
        use databend_common_expression::types::NumberDataType;

        let int_dt = DataType::Number(NumberDataType::Int32);
        // Stored schema: [ver, ratio, keep_col].
        // Payload: [_row_id, s_ver, s_denom].
        // Single conditional clause: `WHEN MATCHED AND s_ver > t.ver AND s_denom != 0 THEN UPDATE SET ver = s_ver, ratio = 100 / s_denom`
        // Notice `target_columns` includes both `ver` (pos 0, read by condition) and `ratio` (pos 1, unread by condition or RHS!).
        let cond = check(
            RawExpr::FunctionCall {
                span: None,
                name: "and".to_string(),
                params: vec![],
                args: vec![
                    RawExpr::FunctionCall {
                        span: None,
                        name: "gt".to_string(),
                        params: vec![],
                        args: vec![
                            RawExpr::ColumnRef {
                                span: None,
                                id: 1,
                                data_type: int_dt.clone(),
                                display_name: "s_ver".to_string(),
                            },
                            RawExpr::ColumnRef {
                                span: None,
                                id: 3, // target_columns[0] = ver
                                data_type: int_dt.clone(),
                                display_name: "t_ver".to_string(),
                            },
                        ],
                    },
                    RawExpr::FunctionCall {
                        span: None,
                        name: "noteq".to_string(),
                        params: vec![],
                        args: vec![
                            RawExpr::ColumnRef {
                                span: None,
                                id: 2,
                                data_type: int_dt.clone(),
                                display_name: "s_denom".to_string(),
                            },
                            RawExpr::Constant {
                                span: None,
                                scalar: Scalar::Number(NumberScalar::Int32(0)),
                                data_type: None,
                            },
                        ],
                    },
                ],
            },
            &BUILTIN_FUNCTIONS,
        )
        .unwrap()
        .as_remote_expr();

        let rhs_ver = Expr::ColumnRef(databend_common_expression::ColumnRef {
            span: None,
            id: 1,
            data_type: int_dt.clone(),
            display_name: "s_ver".to_string(),
        })
        .as_remote_expr();
        let rhs_ratio = check(
            RawExpr::Cast {
                span: None,
                is_try: false,
                dest_type: int_dt.clone(),
                expr: Box::new(RawExpr::FunctionCall {
                    span: None,
                    name: "div".to_string(),
                    params: vec![],
                    args: vec![
                        RawExpr::Constant {
                            span: None,
                            scalar: Scalar::Number(NumberScalar::Int32(100)),
                            data_type: None,
                        },
                        RawExpr::ColumnRef {
                            span: None,
                            id: 2,
                            data_type: int_dt.clone(),
                            display_name: "s_denom".to_string(),
                        },
                    ],
                }),
            },
            &BUILTIN_FUNCTIONS,
        )
        .unwrap()
        .as_remote_expr();

        let single_spec = InPlaceUpdateSpec {
            payload_num_columns: 3,
            wrap_row_id: false,
            target_columns: vec![(0, false), (1, false)],
            matched: vec![(
                Some(cond.clone()),
                Some(vec![(0, rhs_ver.clone()), (1, rhs_ratio.clone())]),
            )],
            field_index_of_input_schema: HashMap::from([(0, 3), (1, 4)]),
            update_columns: vec![(0, 0), (1, 1)],
            computed_columns: vec![],
            any_columns: None,
            cluster_key_positions: vec![],
        };
        let patch_spec = PatchSpec::try_create(
            &single_spec,
            &[int_dt.clone(), int_dt.clone(), int_dt.clone()],
            FunctionContext::default(),
        )
        .unwrap();

        // Only `ver` (pos 0) is needed for clause evaluation; `ratio` (pos 1) is NOT loaded!
        assert_eq!(patch_spec.eval_target_mask, vec![true, false]);
        assert_eq!(patch_spec.eval_target_positions, vec![0]);

        // Multi-clause CDC (`WHEN MATCHED AND s_denom = -1 THEN DELETE WHEN MATCHED AND ... THEN UPDATE`)
        // also avoids loading unread overwritten target column `ratio` (pos 1)!
        let del_cond = check(
            RawExpr::FunctionCall {
                span: None,
                name: "eq".to_string(),
                params: vec![],
                args: vec![
                    RawExpr::ColumnRef {
                        span: None,
                        id: 2,
                        data_type: int_dt.clone(),
                        display_name: "s_denom".to_string(),
                    },
                    RawExpr::Constant {
                        span: None,
                        scalar: Scalar::Number(NumberScalar::Int32(-1)),
                        data_type: None,
                    },
                ],
            },
            &BUILTIN_FUNCTIONS,
        )
        .unwrap()
        .as_remote_expr();
        let cdc_multi_spec = InPlaceUpdateSpec {
            matched: vec![
                (Some(del_cond), None),
                (Some(cond), Some(vec![(0, rhs_ver), (1, rhs_ratio)])),
            ],
            ..single_spec.clone()
        };
        let cdc_patch_spec = PatchSpec::try_create(
            &cdc_multi_spec,
            &[int_dt.clone(), int_dt.clone(), int_dt.clone()],
            FunctionContext::default(),
        )
        .unwrap();
        assert_eq!(cdc_patch_spec.eval_target_mask, vec![true, false]);
        assert_eq!(cdc_patch_spec.eval_target_positions, vec![0]);

        // Row 0 has `s_denom = 0` (filtered out by condition before `100 / s_denom` runs!),
        // Row 2 has `s_ver = 20 > 10` and `s_denom = 4` -> `ratio = 25`.
        let run = DataBlock::new(
            vec![
                row_ids(&[(1, 0), (1, 2)]),
                Int32Type::from_data(vec![20, 20]).into(),
                Int32Type::from_data(vec![0, 4]).into(),
            ],
            2,
        );
        let stored_ver: BlockEntry = Int32Type::from_data(vec![10, 10, 10, 10]).into();
        let delta =
            EvaluatedPatchDelta::evaluate_runs(4, 2, &cdc_patch_spec, vec![run], |pos, offsets| {
                assert_eq!(pos, 0, "unread target column must not be loaded");
                stored_ver.take(offsets)
            })
            .unwrap();
        assert_eq!(delta.updated_rows.len(), 1);
        assert_eq!(delta.updated_rows[0].0, 2);
        assert_eq!(int32_values(&delta.updates[0], 0), vec![20]);
        assert_eq!(int32_values(&delta.updates[0], 1), vec![25]);

        // Multi-clause partial assignment: Clause 1 sets only col 0, Clause 2 sets only col 1 ->
        // BOTH target columns must be marked in `eval_target_mask` so unassigned columns preserve stored values.
        let c1 = check(
            RawExpr::FunctionCall {
                span: None,
                name: "eq".to_string(),
                params: vec![],
                args: vec![
                    RawExpr::ColumnRef {
                        span: None,
                        id: 1,
                        data_type: int_dt.clone(),
                        display_name: "tag".to_string(),
                    },
                    RawExpr::Constant {
                        span: None,
                        scalar: Scalar::Number(NumberScalar::Int32(1)),
                        data_type: None,
                    },
                ],
            },
            &BUILTIN_FUNCTIONS,
        )
        .unwrap()
        .as_remote_expr();
        let rhs_c1 = Expr::ColumnRef(databend_common_expression::ColumnRef {
            span: None,
            id: 2,
            data_type: int_dt.clone(),
            display_name: "v".to_string(),
        })
        .as_remote_expr();
        let multi_spec = InPlaceUpdateSpec {
            payload_num_columns: 3,
            wrap_row_id: false,
            target_columns: vec![(0, false), (1, false)],
            matched: vec![
                (Some(c1), Some(vec![(0, rhs_c1.clone())])),
                (None, Some(vec![(1, rhs_c1)])),
            ],
            field_index_of_input_schema: HashMap::from([(0, 3), (1, 4)]),
            update_columns: vec![(0, 0), (1, 1)],
            computed_columns: vec![],
            any_columns: None,
            cluster_key_positions: vec![],
        };
        let multi_patch = PatchSpec::try_create(
            &multi_spec,
            &[int_dt.clone(), int_dt],
            FunctionContext::default(),
        )
        .unwrap();
        assert_eq!(multi_patch.eval_target_mask, vec![true, true]);
        assert_eq!(multi_patch.eval_target_positions, vec![0, 1]);
    }

    #[test]
    fn test_leading_payload_deletes_short_circuits_and_checks_full_consumption() {
        use databend_common_expression::types::NumberDataType;

        let int_dt = DataType::Number(NumberDataType::Int32);
        // Payload: col 0 = _row_id, col 1 = denom (Int32).
        // Clause 1: `WHEN MATCHED AND denom = 0 THEN DELETE`
        // Clause 2: `WHEN MATCHED AND 100 DIV denom > 5 THEN DELETE`
        // Clause 3: `WHEN MATCHED THEN UPDATE SET v = 1`
        let c1 = check(
            RawExpr::FunctionCall {
                span: None,
                name: "eq".to_string(),
                params: vec![],
                args: vec![
                    RawExpr::ColumnRef {
                        span: None,
                        id: 1,
                        data_type: int_dt.clone(),
                        display_name: "denom".to_string(),
                    },
                    RawExpr::Constant {
                        span: None,
                        scalar: Scalar::Number(NumberScalar::Int32(0)),
                        data_type: None,
                    },
                ],
            },
            &BUILTIN_FUNCTIONS,
        )
        .unwrap()
        .as_remote_expr();
        let c2 = check(
            RawExpr::FunctionCall {
                span: None,
                name: "gt".to_string(),
                params: vec![],
                args: vec![
                    RawExpr::FunctionCall {
                        span: None,
                        name: "div".to_string(),
                        params: vec![],
                        args: vec![
                            RawExpr::Constant {
                                span: None,
                                scalar: Scalar::Number(NumberScalar::Int32(100)),
                                data_type: None,
                            },
                            RawExpr::ColumnRef {
                                span: None,
                                id: 1,
                                data_type: int_dt.clone(),
                                display_name: "denom".to_string(),
                            },
                        ],
                    },
                    RawExpr::Constant {
                        span: None,
                        scalar: Scalar::Number(NumberScalar::Int32(5)),
                        data_type: None,
                    },
                ],
            },
            &BUILTIN_FUNCTIONS,
        )
        .unwrap()
        .as_remote_expr();
        let rhs = check(
            RawExpr::Constant {
                span: None,
                scalar: Scalar::Number(NumberScalar::Int32(1)),
                data_type: None,
            },
            &BUILTIN_FUNCTIONS,
        )
        .unwrap()
        .as_remote_expr();

        let spec = InPlaceUpdateSpec {
            payload_num_columns: 2,
            wrap_row_id: false,
            target_columns: vec![(0, false)],
            matched: vec![
                (Some(c1), None),
                (Some(c2), None),
                (None, Some(vec![(0, rhs)])),
            ],
            field_index_of_input_schema: HashMap::from([(0, 2)]),
            update_columns: vec![(0, 0)],
            computed_columns: vec![],
            any_columns: None,
            cluster_key_positions: vec![],
        };
        let Some(PayloadDeletePrecheck::LeadingPayloadDeletes {
            wrap_row_id,
            payload_num_columns,
            predicates,
            func_ctx,
        }) = PayloadDeletePrecheck::try_create(
            &spec,
            std::slice::from_ref(&int_dt),
            FunctionContext::default(),
        )
        .unwrap()
        else {
            panic!("expected LeadingPayloadDeletes");
        };
        assert_eq!(predicates.len(), 2);

        // Run 1: denom = [0, 10] -> row 0 deleted by c1 (short-circuiting c2's 100 DIV 0!), row 1 deleted by c2 -> true!
        let all_deleted_run = DataBlock::new(
            vec![
                row_ids(&[(1, 0), (1, 1)]),
                Int32Type::from_data(vec![0, 10]).into(),
            ],
            2,
        );
        assert!(
            PayloadDeletePrecheck::leading_consumes_all_runs(
                wrap_row_id,
                payload_num_columns,
                &predicates,
                &func_ctx,
                &[all_deleted_run],
            )
            .unwrap()
        );

        // Run 2: denom = [0, 50] -> row 0 deleted by c1, row 1 (`100 DIV 50 = 2 <= 5`) survives -> false!
        let partial_run = DataBlock::new(
            vec![
                row_ids(&[(1, 0), (1, 1)]),
                Int32Type::from_data(vec![0, 50]).into(),
            ],
            2,
        );
        assert!(
            !PayloadDeletePrecheck::leading_consumes_all_runs(
                wrap_row_id,
                payload_num_columns,
                &predicates,
                &func_ctx,
                &[partial_run],
            )
            .unwrap()
        );
    }
}
