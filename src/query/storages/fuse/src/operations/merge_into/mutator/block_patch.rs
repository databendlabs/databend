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

use databend_common_catalog::plan::split_row_id;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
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
use databend_common_sql::evaluator::BlockOperator;
use databend_common_sql::executor::physical_plans::MatchExpr;

use super::MatchedOps;
use super::MatchedOpsResult;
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
        let ops = MatchedOps::create(
            &func_ctx,
            0,
            &spec.matched,
            spec.field_index_of_input_schema.clone(),
            spec.payload_num_columns + spec.target_columns.len(),
            false,
        );
        Ok(Self {
            wrap_row_id: spec.wrap_row_id,
            target_columns: spec.target_columns.clone(),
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
}

impl BlockPatch {
    pub(crate) fn new(stored: DataBlock) -> Self {
        let num_rows = stored.num_rows();
        Self {
            stored,
            state: vec![UNTOUCHED; num_rows],
            src: (0..num_rows as u32)
                .map(|row_index| RowPtr {
                    chunk_index: 0,
                    row_index,
                })
                .collect(),
            updates: vec![],
        }
    }

    /// Feeds matched rows of this block, as a payload block. The rows of the block come
    /// sorted by `_row_id`, in any number of runs.
    pub(crate) fn apply(&mut self, spec: &PatchSpec, run: DataBlock) -> Result<()> {
        if run.is_empty() {
            return Ok(());
        }
        let offsets = row_offsets(&run, 0);
        let num_rows = run.num_rows();
        let mut entries = run.take_columns();
        if spec.wrap_row_id {
            entries[0] = entries[0].to_column().wrap_nullable(None).into();
        }
        for (position, wrap_nullable) in &spec.target_columns {
            let column = self
                .stored
                .get_by_offset(*position)
                .take(offsets.as_slice())?;
            entries.push(if *wrap_nullable {
                column.to_column().wrap_nullable(None).into()
            } else {
                column
            });
        }

        let MatchedOpsResult {
            delete_row_ids,
            updated,
        } = spec.ops.apply(DataBlock::new(entries, num_rows))?;

        for row_ids in &delete_row_ids {
            for offset in row_offsets(row_ids, 0) {
                let state = &mut self.state[offset as usize];
                match *state {
                    UPDATED => return Err(multiple_source_rows_matched()),
                    // Deleting a row twice is idempotent.
                    _ => *state = DELETED,
                }
            }
        }

        if updated.is_empty() {
            return Ok(());
        }
        let chunk_index = self.updates.len() as u32 + 1;
        for (row_index, offset) in row_offsets(&updated, 0).into_iter().enumerate() {
            let state = &mut self.state[offset as usize];
            if *state != UNTOUCHED {
                return Err(multiple_source_rows_matched());
            }
            *state = UPDATED;
            self.src[offset as usize] = RowPtr {
                chunk_index,
                row_index: row_index as u32,
            };
        }
        let values = spec
            .update_columns
            .iter()
            .map(|(field, _, data_type)| {
                let entry = updated.get_by_offset(spec.ops.value_position(*field));
                Ok(cast_column(entry, updated.num_rows(), data_type, &spec.func_ctx)?.into())
            })
            .collect::<Result<Vec<_>>>()?;
        self.updates
            .push(DataBlock::new(values, updated.num_rows()));
        Ok(())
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
            let updated_block =
                DataBlock::new(entries.clone(), num_rows).take(updated.as_slice())?;
            let evaluator = Evaluator::new(&updated_block, &spec.func_ctx, &BUILTIN_FUNCTIONS);
            for (position, expr, data_type) in &spec.computed_columns {
                let value = evaluator
                    .run(expr)?
                    .convert_to_full_column(data_type, updated_rows)
                    .decode_owned();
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

/// Evaluates expression `CLUSTER BY` keys over only the `UPDATED` rows (replacing unreferenced
/// wide payload columns with zero-cost `Const(Null)` placeholders) and checks whether any
/// evaluated cluster key value actually changed.
fn evaluated_cluster_keys_changed(
    generator: &ClusterStatsGenerator,
    entries: &[BlockEntry],
    prev_cluster_cols: &[(usize, BlockEntry)],
    state: &[u8],
    num_rows: usize,
) -> Result<bool> {
    if generator.eval_operators.is_empty() || generator.vector_operator().is_some() {
        return Ok(true);
    }
    if generator.stats_keys().iter().any(|key| {
        key.source_column_id.is_some()
            && prev_cluster_cols.iter().any(|(pos, _)| *pos == key.offset)
    }) {
        return Ok(true);
    }

    let base_cols = generator
        .out_fields
        .len()
        .saturating_sub(generator.extra_key_num);
    if base_cols > entries.len() {
        return Ok(true);
    }

    let mut referenced = BTreeSet::new();
    for op in &generator.eval_operators {
        match op {
            BlockOperator::Map {
                exprs,
                projections: None,
            } => {
                for expr in exprs {
                    for &col_id in expr.column_refs().keys() {
                        if col_id < base_cols {
                            referenced.insert(col_id);
                        }
                    }
                }
            }
            _ => return Ok(true),
        }
    }

    let updated: Vec<u32> = state
        .iter()
        .enumerate()
        .filter_map(|(row, s)| (*s == UPDATED).then_some(row as u32))
        .collect();
    let slice_len = updated.len();
    if slice_len == 0 {
        return Ok(false);
    }

    let dummy = BlockEntry::new_const_column(
        DataType::Null,
        databend_common_expression::Scalar::Null,
        slice_len,
    );
    let mut before_cols = Vec::with_capacity(base_cols);
    let mut after_cols = Vec::with_capacity(base_cols);
    for (col_idx, after_entry) in entries[..base_cols].iter().enumerate() {
        if referenced.contains(&col_idx) {
            let after_sliced = DataBlock::new(vec![after_entry.clone()], num_rows)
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
            before_cols.push(before_sliced);
            after_cols.push(after_sliced);
        } else {
            before_cols.push(dummy.clone());
            after_cols.push(dummy.clone());
        }
    }

    let before_eval = generator
        .eval_operators
        .iter()
        .try_fold(DataBlock::new(before_cols, slice_len), |block, op| {
            op.execute(&generator.func_ctx, block)
        })?;
    let after_eval = generator
        .eval_operators
        .iter()
        .try_fold(DataBlock::new(after_cols, slice_len), |block, op| {
            op.execute(&generator.func_ctx, block)
        })?;

    for key in generator.stats_keys() {
        if key.source_column_id.is_some() {
            continue;
        }
        if key.offset >= before_eval.num_columns() || key.offset >= after_eval.num_columns() {
            return Ok(true);
        }
        let b_col = before_eval.get_by_offset(key.offset);
        let a_col = after_eval.get_by_offset(key.offset);
        for row in 0..slice_len {
            let same = match (b_col.index(row), a_col.index(row)) {
                (Some(l), Some(r)) => same_value(l, r),
                _ => false,
            };
            if !same {
                return Ok(true);
            }
        }
    }
    Ok(false)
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
    fn test_evaluated_cluster_keys_changed_skips_same_bucket_updates() -> Result<()> {
        use databend_common_expression::BlockThresholds;
        use databend_common_expression::DataField;
        use databend_common_expression::types::NumberDataType;
        use databend_common_expression::types::StringType;

        use crate::statistics::ClusterStatsKey;
        use crate::statistics::ClusterStatsLayout;

        // Schema: (id: Int32, ts_day: Int32, wide_payload: String), CLUSTER BY (ts_day / 30, id)
        let int_ty = DataType::Number(NumberDataType::Int32);
        let expr = check(
            RawExpr::FunctionCall {
                span: None,
                name: "div".to_string(),
                params: vec![],
                args: vec![
                    RawExpr::ColumnRef {
                        span: None,
                        id: 1,
                        data_type: int_ty.clone(),
                        display_name: "ts_day".to_string(),
                    },
                    RawExpr::Constant {
                        span: None,
                        scalar: Scalar::Number(NumberScalar::Int32(30)),
                        data_type: Some(int_ty.clone()),
                    },
                ],
            },
            &BUILTIN_FUNCTIONS,
        )?;
        let out_fields = vec![
            DataField::new("id", int_ty.clone()),
            DataField::new("ts_day", int_ty.clone()),
            DataField::new("wide_payload", DataType::String),
            DataField::new("month_bucket", expr.data_type().clone()),
        ];
        let stats_keys = vec![
            ClusterStatsKey {
                offset: 3,
                source_column_id: None,
            },
            ClusterStatsKey {
                offset: 0,
                source_column_id: Some(0),
            },
        ];
        let generator = ClusterStatsGenerator::new(
            1,
            stats_keys,
            1,
            2,
            BlockThresholds::default(),
            vec![BlockOperator::Map {
                exprs: vec![expr],
                projections: None,
            }],
            ClusterStatsLayout::Linear,
            out_fields,
            FunctionContext::default(),
        );

        let before_ts: BlockEntry = Int32Type::from_data(vec![5, 10, 40]).into();
        let same_bucket_ts: BlockEntry = Int32Type::from_data(vec![5, 29, 40]).into();
        let next_bucket_ts: BlockEntry = Int32Type::from_data(vec![5, 31, 40]).into();
        let ids: BlockEntry = Int32Type::from_data(vec![1, 2, 3]).into();
        let payload: BlockEntry = StringType::from_data(vec!["p0", "p1", "p2"]).into();
        let state = [UNTOUCHED, UPDATED, UNTOUCHED];

        // Row 1 updates ts_day 10 -> 29: `10 / 30 == 29 / 30 == 0` => cluster key unchanged!
        assert!(!evaluated_cluster_keys_changed(
            &generator,
            &[ids.clone(), same_bucket_ts.clone(), payload.clone()],
            &[(1, before_ts.clone())],
            &state,
            3,
        )?);

        // Row 1 updates ts_day 10 -> 31: `10 / 30 == 0 != 31 / 30 == 1` => cluster key changed!
        assert!(evaluated_cluster_keys_changed(
            &generator,
            &[ids.clone(), next_bucket_ts, payload.clone()],
            &[(1, before_ts.clone())],
            &state,
            3,
        )?);

        // Direct cluster key `id` changed => fast-path returns true without expression eval.
        let changed_ids: BlockEntry = Int32Type::from_data(vec![1, 99, 3]).into();
        assert!(evaluated_cluster_keys_changed(
            &generator,
            &[changed_ids, same_bucket_ts, payload],
            &[(0, ids), (1, before_ts)],
            &state,
            3,
        )?);
        Ok(())
    }
}
