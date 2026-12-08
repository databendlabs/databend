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
//! [`super::MatchedRowGrouper`] collects the matched rows of a pipeline lane and emits them
//! grouped by target block. [`BlockPatch`] applies the matched clauses to one target block, read once, and
//! produces the block with the updated rows in place and the deleted rows removed.

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;

use ahash::AHashMap;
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
use databend_common_expression::types::DataType;
use databend_common_expression::types::MutableBitmap;
use databend_common_expression::types::NumberScalar;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_hashtable::RowPtr;
use databend_common_sql::executor::physical_plans::MatchExpr;

use super::MatchedOps;
use super::MatchedOpsResult;
use super::matched_ops::LastUpdateOps;

/// How the in-place path of a mutation patches target blocks. Built by the physical planner.
///
/// A payload block holds `_row_id` at position 0, then the source columns the matched clauses
/// read. The clauses are evaluated over the payload followed by `target_columns`.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct InPlaceUpdateSpec {
    pub payload_num_columns: usize,
    /// The target columns the clauses read: (position in the stored block, wrap in Nullable).
    /// Unless `last_update` is set, they include every assigned column: a row an UPDATE
    /// clause takes keeps the current value of a column the clause does not assign.
    pub target_columns: Vec<(usize, bool)>,
    /// The clauses, over the payload followed by `target_columns`.
    pub matched: MatchExpr,
    /// Field of `schema_with_stream()` -> its position in the evaluation input.
    pub field_index_of_input_schema: HashMap<FieldIndex, usize>,
    /// Set when the last clause is the only UPDATE: its values in `matched` are the assigned
    /// expressions, not `if(...)` over the current values. See [`LastUpdateOps`].
    pub last_update: bool,
    /// The assigned columns: (field of `schema_with_stream()`, position in the stored block).
    pub update_columns: Vec<(FieldIndex, usize)>,
    /// Stored computed columns that depend on an assigned column: (position in the stored
    /// block, expression over the positions of the stored block).
    pub computed_columns: Vec<(usize, RemoteExpr)>,
    /// `Some` for `UPDATE ... FROM` with `error_on_nondeterministic_update = 0`: these payload
    /// columns take, per target row, the first non-NULL value among its matched rows.
    pub any_columns: Option<Vec<usize>>,
    /// The positions in the stored block of the cluster key columns in `update_columns` or
    /// `computed_columns`. See [`PatchedBlock::cluster_key_changed`].
    pub cluster_key_positions: Vec<usize>,
    /// Set for a table that takes partial updates, when no clause deletes rows: how the
    /// patched blocks whose changed columns are only some of the columns are written.
    pub partial_update: Option<PartialUpdateMode>,
}

/// How a mutation that updates the matched rows in place writes a patched block of a table
/// that takes partial updates, when the block keeps its cluster key values and some of its
/// columns.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum PartialUpdateMode {
    /// The changed columns, as a column group file of the stored block. Only the columns the
    /// clauses read or write are read.
    ColumnGroup,
    /// The block whole, which older binaries read, and its changed columns also as a column
    /// group file, which this binary reads. See `enable_partial_update_dual_write`.
    DualWrite,
}

const UNTOUCHED: u8 = 0;
const UPDATED: u8 = 1;
const DELETED: u8 = 2;

fn multiple_source_rows_matched() -> ErrorCode {
    ErrorCode::MultipleSourceRowsMatched(
        "multi rows from source match one and the same row in the target_table multi times",
    )
}

/// The offsets in their target block of the rows of `block`, from its `_row_id` column.
fn row_offsets(block: &DataBlock, row_id_offset: usize) -> Vec<u32> {
    let column = block
        .get_by_offset(row_id_offset)
        .to_column()
        .remove_nullable();
    let row_ids = column.into_number().unwrap().into_u_int64().unwrap();
    row_ids
        .iter()
        .map(|row_id| split_row_id(*row_id).1 as u32)
        .collect()
}

pub(super) fn full_column(entry: &BlockEntry) -> Column {
    entry.to_column().decode_owned()
}

fn cast_column(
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
fn patch_column(
    base: Column,
    patches: impl Iterator<Item = Column>,
    data_type: &DataType,
    src: &[RowPtr],
) -> Column {
    let columns = std::iter::once(base).chain(patches).collect::<Vec<_>>();
    let columns = Column::take_downcast_column_vec(&columns);
    Column::take_column_vec_indices(&columns, data_type.clone(), src)
}

enum PatchOps {
    Clauses(MatchedOps),
    LastUpdate(LastUpdateOps),
}

impl PatchOps {
    fn apply(&self, block: DataBlock) -> Result<MatchedOpsResult> {
        match self {
            PatchOps::Clauses(ops) => ops.apply(block),
            PatchOps::LastUpdate(ops) => ops.apply(block),
        }
    }

    fn value_position(&self, field_index: FieldIndex) -> usize {
        match self {
            PatchOps::Clauses(ops) => ops.value_position(field_index),
            PatchOps::LastUpdate(ops) => ops.value_position(field_index),
        }
    }
}

/// [`InPlaceUpdateSpec`] resolved against the table.
pub(crate) struct PatchSpec {
    target_columns: Vec<(usize, bool)>,
    ops: PatchOps,
    /// (field of `schema_with_stream()`, position in the stored block, stored type).
    update_columns: Vec<(FieldIndex, usize, DataType)>,
    computed_columns: Vec<(usize, Expr, DataType)>,
    any_columns: Option<Vec<usize>>,
    cluster_key_positions: Vec<usize>,
    func_ctx: FunctionContext,
}

impl PatchSpec {
    /// `stored_types` are the types of the columns of a stored block.
    pub(crate) fn try_create(
        spec: &InPlaceUpdateSpec,
        stored_types: &[DataType],
        func_ctx: FunctionContext,
    ) -> Result<Self> {
        let input_num_fields = spec.payload_num_columns + spec.target_columns.len();
        let ops = if spec.last_update {
            PatchOps::LastUpdate(LastUpdateOps::try_create(
                &func_ctx,
                &spec.matched,
                input_num_fields,
            )?)
        } else {
            PatchOps::Clauses(MatchedOps::try_create(
                &func_ctx,
                0,
                &spec.matched,
                spec.field_index_of_input_schema.clone(),
                input_num_fields,
                false,
                false,
            )?)
        };
        Ok(Self {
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
            any_columns: spec.any_columns.clone(),
            cluster_key_positions: spec.cluster_key_positions.clone(),
            func_ctx,
        })
    }

    /// The positions in the stored block of the columns the patch reads or writes.
    pub(crate) fn columns(&self) -> BTreeSet<usize> {
        let mut positions = BTreeSet::new();
        positions.extend(self.target_columns.iter().map(|(position, _)| *position));
        positions.extend(self.update_columns.iter().map(|(_, position, _)| *position));
        for (position, expr, _) in &self.computed_columns {
            positions.insert(*position);
            positions.extend(expr.column_refs().into_keys());
        }
        positions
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

/// One target block being patched. Fed the matched rows of the block, in any order and in any
/// number of runs, then finished.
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
    /// The runs not yet evaluated, when `PatchSpec::any_columns` is set.
    pending: Vec<DataBlock>,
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
            pending: vec![],
        }
    }

    /// Feeds matched rows of this block, as a payload block.
    pub(crate) fn apply(&mut self, spec: &PatchSpec, run: DataBlock) -> Result<()> {
        if run.is_empty() {
            return Ok(());
        }
        if spec.any_columns.is_some() {
            // A later run may hold the first non-NULL value of a column of an earlier row.
            self.pending.push(run);
            return Ok(());
        }
        self.evaluate(spec, run)
    }

    fn evaluate(&mut self, spec: &PatchSpec, run: DataBlock) -> Result<()> {
        let offsets = row_offsets(&run, 0);
        let num_rows = run.num_rows();
        let mut entries = run.take_columns();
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
    pub(crate) fn finish(mut self, spec: &PatchSpec) -> Result<Option<PatchedBlock>> {
        if let Some(any_columns) = &spec.any_columns {
            let runs = std::mem::take(&mut self.pending);
            if !runs.is_empty() {
                let merged = merge_any_per_column(&DataBlock::concat(&runs)?, any_columns)?;
                self.evaluate(spec, merged)?;
            }
        }

        let updated_rows = self.state.iter().filter(|state| **state == UPDATED).count();
        let deleted_rows = self.state.iter().filter(|state| **state == DELETED).count();
        if updated_rows == 0 && deleted_rows == 0 {
            return Ok(None);
        }

        let num_rows = self.stored.num_rows();
        let mut entries = self.stored.take_columns();
        let written = spec
            .update_columns
            .iter()
            .map(|(_, position, _)| *position)
            .chain(
                spec.computed_columns
                    .iter()
                    .map(|(position, _, _)| *position),
            )
            .collect::<BTreeSet<_>>();
        let stored_columns = written
            .iter()
            .map(|position| (*position, entries[*position].clone()))
            .collect::<Vec<_>>();
        for (k, (_, position, data_type)) in spec.update_columns.iter().enumerate() {
            let base = full_column(&entries[*position]);
            let patches = self
                .updates
                .iter()
                .map(|update| update.get_by_offset(k).to_column());
            entries[*position] = patch_column(base, patches, data_type, &self.src).into();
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
                let base = full_column(&entries[*position]);
                entries[*position] =
                    patch_column(base, std::iter::once(value), data_type, &src).into();
            }
        }

        let mut changed_columns = written;
        for (position, stored) in stored_columns {
            if same_updated_values(&stored, &entries[position], &self.state) {
                entries[position] = stored;
                changed_columns.remove(&position);
            }
        }
        let cluster_key_changed = spec
            .cluster_key_positions
            .iter()
            .any(|position| changed_columns.contains(position));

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

/// Whether `patched` holds the value of `stored` in every updated row, as the same
/// representation: two NULLs are the same, two floats are the same if their bits are.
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

fn same_value(left: ScalarRef, right: ScalarRef) -> bool {
    match (left, right) {
        (
            ScalarRef::Number(NumberScalar::Float32(left)),
            ScalarRef::Number(NumberScalar::Float32(right)),
        ) => left.to_bits() == right.to_bits(),
        (
            ScalarRef::Number(NumberScalar::Float64(left)),
            ScalarRef::Number(NumberScalar::Float64(right)),
        ) => left.to_bits() == right.to_bits(),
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
        (left, right) => left == right,
    }
}

/// One row per target row of `block`: each column in `any_columns` takes the first non-NULL
/// value among the rows of that target row, or NULL if there is none; other columns take the
/// first row.
fn merge_any_per_column(block: &DataBlock, any_columns: &[usize]) -> Result<DataBlock> {
    let offsets = row_offsets(block, 0);
    let mut groups = AHashMap::<u32, usize>::with_capacity(offsets.len());
    let mut first_rows = Vec::new();
    let mut group_of_row = Vec::with_capacity(offsets.len());
    for (row, offset) in offsets.iter().enumerate() {
        let group = *groups.entry(*offset).or_insert_with(|| {
            first_rows.push(row as u32);
            first_rows.len() - 1
        });
        group_of_row.push(group);
    }

    let mut entries = block
        .columns()
        .iter()
        .map(|entry| entry.take(first_rows.as_slice()))
        .collect::<Result<Vec<_>>>()?;
    for column_index in any_columns {
        let column = block.get_by_offset(*column_index).to_column();
        let (_, Some(validity)) = column.validity() else {
            // No row is NULL, or every row is: the first row is the result.
            continue;
        };
        let mut rows = first_rows.clone();
        let mut found = vec![false; first_rows.len()];
        for (row, group) in group_of_row.iter().enumerate() {
            if !found[*group] && validity.get_bit(row) {
                found[*group] = true;
                rows[*group] = row as u32;
            }
        }
        entries[*column_index] = BlockEntry::from(column).take(rows.as_slice())?;
    }
    Ok(DataBlock::new(entries, first_rows.len()))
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
    use databend_common_expression::ColumnRef;
    use databend_common_expression::Constant;
    use databend_common_expression::FromData;
    use databend_common_expression::Scalar;
    use databend_common_expression::type_check::check_function;
    use databend_common_expression::types::AccessType;
    use databend_common_expression::types::F32;
    use databend_common_expression::types::Float32Type;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_expression::types::UInt64Type;
    use itertools::Itertools;

    use super::*;

    const PREFIX: u64 = 7;

    fn int32() -> DataType {
        DataType::Number(NumberDataType::Int32)
    }

    fn column(id: usize, data_type: DataType) -> Expr {
        Expr::ColumnRef(ColumnRef {
            span: None,
            id,
            data_type,
            display_name: format!("#{id}"),
        })
    }

    fn function(name: &str, args: Vec<Expr>) -> Expr {
        check_function(None, name, &[], args, &BUILTIN_FUNCTIONS).unwrap()
    }

    fn row_ids(rows: &[(u64, u64)]) -> BlockEntry {
        UInt64Type::from_data(
            rows.iter()
                .map(|(prefix, offset)| compute_row_id(*prefix, *offset))
                .collect::<Vec<_>>(),
        )
        .into()
    }

    /// Payload `(_row_id, s)` with target rows `offsets` of block `PREFIX`.
    fn payload(rows: &[(u64, i32)]) -> DataBlock {
        let ids = rows
            .iter()
            .map(|(offset, _)| (PREFIX, *offset))
            .collect_vec();
        let values = rows.iter().map(|(_, value)| *value).collect_vec();
        DataBlock::new(
            vec![row_ids(&ids), Int32Type::from_data(values).into()],
            rows.len(),
        )
    }

    /// A stored block `(a, b)` of `num_rows` rows: `a` is the row number, `b` is 0.
    fn stored(num_rows: i32) -> DataBlock {
        DataBlock::new(
            vec![
                Int32Type::from_data((0..num_rows).collect_vec()).into(),
                Int32Type::from_data(vec![0; num_rows as usize]).into(),
            ],
            num_rows as usize,
        )
    }

    /// `WHEN s = -1 THEN DELETE WHEN s = -2 THEN DELETE WHEN MATCHED THEN UPDATE SET b = s`,
    /// over `(_row_id, s, b)`.
    fn spec(computed_columns: Vec<(usize, RemoteExpr)>) -> PatchSpec {
        keyed_spec(computed_columns, vec![])
    }

    /// [`spec`], with the columns at `cluster_key_positions` in the cluster key.
    fn keyed_spec(
        computed_columns: Vec<(usize, RemoteExpr)>,
        cluster_key_positions: Vec<usize>,
    ) -> PatchSpec {
        let is = |value: i32| {
            function("eq", vec![
                column(1, int32()),
                Expr::Constant(Constant {
                    span: None,
                    scalar: Scalar::Number(NumberScalar::Int32(value)),
                    data_type: int32(),
                }),
            ])
            .as_remote_expr()
        };
        let set_b = function("if", vec![
            column(3, DataType::Boolean),
            column(1, int32()),
            column(2, int32()),
        ]);
        let spec = InPlaceUpdateSpec {
            payload_num_columns: 2,
            target_columns: vec![(1, false)],
            matched: vec![
                (Some(is(-1)), None),
                (Some(is(-2)), None),
                (None, Some(vec![(1, set_b.as_remote_expr())])),
            ],
            field_index_of_input_schema: HashMap::from([(1, 2)]),
            last_update: false,
            update_columns: vec![(1, 1)],
            computed_columns,
            any_columns: None,
            cluster_key_positions,
            partial_update: None,
        };
        PatchSpec::try_create(
            &spec,
            &[int32(), int32(), int32()],
            FunctionContext::default(),
        )
        .unwrap()
    }

    fn patch(
        spec: &PatchSpec,
        num_rows: i32,
        runs: Vec<DataBlock>,
    ) -> Result<Option<PatchedBlock>> {
        let mut patch = BlockPatch::new(stored(num_rows));
        for run in runs {
            patch.apply(spec, run)?;
        }
        patch.finish(spec)
    }

    fn int32_values(block: &DataBlock, index: usize) -> Vec<i32> {
        let column = block.get_by_offset(index).to_column();
        Int32Type::try_downcast_column(&column).unwrap().to_vec()
    }

    #[test]
    fn test_patch_does_not_depend_on_row_order() {
        let spec = spec(vec![]);
        let rows = [(1, 10), (3, 30), (0, -1), (4, -2), (4, -1)];
        for permutation in rows.iter().copied().permutations(rows.len()) {
            for split in [1, 2, rows.len()] {
                let runs = permutation.chunks(split).map(payload).collect();
                let result = patch(&spec, 5, runs).unwrap().unwrap();
                let block = result.block.unwrap();
                assert_eq!(int32_values(&block, 0), vec![1, 2, 3]);
                assert_eq!(int32_values(&block, 1), vec![10, 0, 30]);
                assert_eq!((result.updated_rows, result.deleted_rows), (2, 2));
            }
        }
    }

    #[test]
    fn test_patch_rejects_a_row_matched_twice() {
        let spec = spec(vec![]);
        let is_1135 = |runs: Vec<DataBlock>| {
            let err = patch(&spec, 3, runs).err().unwrap();
            assert_eq!(err.code(), ErrorCode::MULTIPLE_SOURCE_ROWS_MATCHED);
        };
        // update + update, in one run and across runs
        is_1135(vec![payload(&[(1, 10), (1, 11)])]);
        is_1135(vec![payload(&[(1, 10)]), payload(&[(1, 11)])]);
        // update + delete, in both orders, in one run and across runs
        is_1135(vec![payload(&[(1, 10), (1, -1)])]);
        is_1135(vec![payload(&[(1, -1)]), payload(&[(1, 10)])]);
        is_1135(vec![payload(&[(1, 10)]), payload(&[(1, -2)])]);

        // delete + delete counts once, also through two DELETE clauses
        let result = patch(&spec, 3, vec![
            payload(&[(1, -1), (1, -2)]),
            payload(&[(1, -1)]),
        ])
        .unwrap()
        .unwrap();
        assert_eq!((result.updated_rows, result.deleted_rows), (0, 1));
        assert_eq!(int32_values(&result.block.unwrap(), 0), vec![0, 2]);
    }

    #[test]
    fn test_patch_unchanged_and_fully_deleted_blocks() {
        let spec = spec(vec![]);
        // a matched row no clause takes is no change
        let set_nothing = InPlaceUpdateSpec {
            payload_num_columns: 2,
            target_columns: vec![(1, false)],
            matched: vec![(
                Some(
                    Expr::Constant(Constant {
                        span: None,
                        scalar: Scalar::Boolean(false),
                        data_type: DataType::Boolean,
                    })
                    .as_remote_expr(),
                ),
                None,
            )],
            field_index_of_input_schema: HashMap::new(),
            last_update: false,
            update_columns: vec![],
            computed_columns: vec![],
            any_columns: None,
            cluster_key_positions: vec![],
            partial_update: None,
        };
        let set_nothing = PatchSpec::try_create(
            &set_nothing,
            &[int32(), int32()],
            FunctionContext::default(),
        )
        .unwrap();
        assert!(
            patch(&set_nothing, 2, vec![payload(&[(0, 1)])])
                .unwrap()
                .is_none()
        );

        let result = patch(&spec, 2, vec![payload(&[(0, -1), (1, -2)])])
            .unwrap()
            .unwrap();
        assert!(result.block.is_none());
        assert_eq!(result.deleted_rows, 2);
    }

    #[test]
    fn test_patch_recomputes_computed_columns_of_updated_rows() {
        // c = a + b, stored as 100 in every row to show which rows are recomputed.
        let c = function("plus", vec![column(0, int32()), column(1, int32())]);
        let c = check_cast(c, &int32());
        let spec = spec(vec![(2, c.as_remote_expr())]);
        let mut stored = stored(3);
        stored.add_entry(Int32Type::from_data(vec![100; 3]).into());
        let mut patch = BlockPatch::new(stored);
        patch.apply(&spec, payload(&[(1, 10), (2, -1)])).unwrap();
        let block = patch.finish(&spec).unwrap().unwrap().block.unwrap();
        assert_eq!(int32_values(&block, 1), vec![0, 10]);
        assert_eq!(int32_values(&block, 2), vec![100, 11]);
    }

    fn check_cast(expr: Expr, data_type: &DataType) -> Expr {
        databend_common_expression::type_check::check_cast(
            None,
            false,
            expr,
            data_type,
            &BUILTIN_FUNCTIONS,
        )
        .unwrap()
    }

    #[test]
    fn test_patch_any_per_column() {
        // UPDATE SET b = s1, c = s2 over (_row_id, s1, s2, b, c), all nullable.
        let nullable_int32 = int32().wrap_nullable();
        let set = |field: usize, value: usize, target: usize| {
            let expr = function("if", vec![
                column(5, DataType::Boolean),
                column(value, nullable_int32.clone()),
                column(target, nullable_int32.clone()),
            ]);
            (field, expr.as_remote_expr())
        };
        let spec = InPlaceUpdateSpec {
            payload_num_columns: 3,
            target_columns: vec![(1, false), (2, false)],
            matched: vec![(None, Some(vec![set(1, 1, 3), set(2, 2, 4)]))],
            field_index_of_input_schema: HashMap::from([(1, 3), (2, 4)]),
            last_update: false,
            update_columns: vec![(1, 1), (2, 2)],
            computed_columns: vec![],
            any_columns: Some(vec![1, 2]),
            cluster_key_positions: vec![],
            partial_update: None,
        };
        let types = vec![int32(), nullable_int32.clone(), nullable_int32.clone()];
        let spec = PatchSpec::try_create(&spec, &types, FunctionContext::default()).unwrap();

        let row = |offset: u64, s1: Option<i32>, s2: Option<i32>| {
            DataBlock::new(
                vec![
                    row_ids(&[(PREFIX, offset)]),
                    Int32Type::from_opt_data(vec![s1]).into(),
                    Int32Type::from_opt_data(vec![s2]).into(),
                ],
                1,
            )
        };
        let run = |rows: Vec<DataBlock>| {
            let stored = DataBlock::new(
                vec![
                    Int32Type::from_data(vec![0, 1]).into(),
                    Int32Type::from_opt_data(vec![Some(0), Some(0)]).into(),
                    Int32Type::from_opt_data(vec![Some(0), Some(0)]).into(),
                ],
                2,
            );
            let mut patch = BlockPatch::new(stored);
            for row in rows {
                patch.apply(&spec, row).unwrap();
            }
            let result = patch.finish(&spec).unwrap().unwrap();
            assert_eq!(result.updated_rows, 2);
            let block = result.block.unwrap();
            let values = |index: usize| {
                let full = block.get_by_offset(index).to_column();
                let column = Int32Type::try_downcast_column(&full.remove_nullable()).unwrap();
                let validity = full.validity().1.unwrap();
                (0..2)
                    .map(|row| validity.get_bit(row).then(|| column[row]))
                    .collect_vec()
            };
            (values(1), values(2))
        };

        // Target row 0: s1 = (NULL, 5), s2 = (1, 2) in one order and the other.
        // Target row 1: every s1 is NULL.
        let (b, c) = run(vec![
            row(0, None, Some(1)),
            row(1, None, Some(7)),
            row(0, Some(5), Some(2)),
        ]);
        assert_eq!((b, c), (vec![Some(5), None], vec![Some(1), Some(7)]));
        let (b, c) = run(vec![
            row(0, Some(5), Some(2)),
            row(1, None, None),
            row(0, None, Some(1)),
            row(1, None, Some(7)),
        ]);
        assert_eq!((b, c), (vec![Some(5), None], vec![Some(2), Some(7)]));
    }

    /// `WHEN s = -1 THEN DELETE WHEN MATCHED AND <condition> THEN UPDATE SET b = 100 DIV s`
    /// over the payload `(_row_id, s)`. Unless `last_update`, the value is
    /// `if(predicate, 100 DIV s, b)` over `(_row_id, s, b)`, as for several UPDATE clauses.
    fn div_spec(last_update: bool, condition: Expr) -> PatchSpec {
        let is_deleted = function("eq", vec![
            column(1, int32()),
            Expr::Constant(Constant {
                span: None,
                scalar: Scalar::Number(NumberScalar::Int32(-1)),
                data_type: int32(),
            }),
        ]);
        let hundred = Expr::Constant(Constant {
            span: None,
            scalar: Scalar::Number(NumberScalar::Int32(100)),
            data_type: int32(),
        });
        let value = check_cast(function("div", vec![hundred, column(1, int32())]), &int32());
        let (target_columns, value, field_index_of_input_schema) = if last_update {
            (vec![], value, HashMap::new())
        } else {
            let value = function("if", vec![
                column(3, DataType::Boolean),
                value,
                column(2, int32()),
            ]);
            (vec![(1, false)], value, HashMap::from([(1, 2)]))
        };
        let spec = InPlaceUpdateSpec {
            payload_num_columns: 2,
            target_columns,
            matched: vec![
                (Some(is_deleted.as_remote_expr()), None),
                (
                    Some(condition.as_remote_expr()),
                    Some(vec![(1, value.as_remote_expr())]),
                ),
            ],
            field_index_of_input_schema,
            last_update,
            update_columns: vec![(1, 1)],
            computed_columns: vec![],
            any_columns: None,
            cluster_key_positions: vec![],
            partial_update: None,
        };
        PatchSpec::try_create(&spec, &[int32(), int32()], FunctionContext::default()).unwrap()
    }

    #[test]
    fn test_last_update_evaluates_values_of_taken_rows_only() {
        let s_is = |name: &str| {
            function(name, vec![
                column(1, int32()),
                Expr::Constant(Constant {
                    span: None,
                    scalar: Scalar::Number(NumberScalar::Int32(0)),
                    data_type: int32(),
                }),
            ])
        };
        let rows = [(0, -1), (1, 0), (2, 5), (3, 4)];
        for last_update in [false, true] {
            // The row with s = 0 is not taken, so 100 DIV 0 is not evaluated.
            let spec = div_spec(last_update, s_is("noteq"));
            let result = patch(&spec, 5, vec![payload(&rows)]).unwrap().unwrap();
            let block = result.block.unwrap();
            assert_eq!(int32_values(&block, 0), vec![1, 2, 3, 4]);
            assert_eq!(int32_values(&block, 1), vec![0, 20, 25, 0]);
            assert_eq!((result.updated_rows, result.deleted_rows), (2, 1));

            // The row with s = 0 is taken: both forms fail with the same error.
            let spec = div_spec(last_update, s_is("gte"));
            let err = patch(&spec, 5, vec![payload(&rows)]).err().unwrap();
            assert_eq!(err.code(), ErrorCode::BAD_ARGUMENTS, "{err}");
        }
    }

    #[test]
    fn test_patch_detects_changed_cluster_key_values() {
        // b is the cluster key: setting it to its stored value 0, in any row, keeps it.
        let spec = keyed_spec(vec![], vec![1]);
        let result = patch(&spec, 5, vec![payload(&[(1, 0), (3, 0), (0, -1)])])
            .unwrap()
            .unwrap();
        assert!(!result.cluster_key_changed);
        assert_eq!(int32_values(&result.block.unwrap(), 1), vec![0; 4]);

        let result = patch(&spec, 5, vec![payload(&[(1, 0)]), payload(&[(3, 7)])])
            .unwrap()
            .unwrap();
        assert!(result.cluster_key_changed);
        assert_eq!(int32_values(&result.block.unwrap(), 1), vec![0, 0, 0, 7, 0]);

        // A deleted row does not change the key.
        let result = patch(&spec, 5, vec![payload(&[(2, -2)])]).unwrap().unwrap();
        assert!(!result.cluster_key_changed);

        // Without a cluster key column, a change is not looked for.
        let result = patch(&keyed_spec(vec![], vec![]), 5, vec![payload(&[(3, 7)])])
            .unwrap()
            .unwrap();
        assert!(!result.cluster_key_changed);

        // A computed cluster key column: c = a + b changes when b does.
        let c = check_cast(
            function("plus", vec![column(0, int32()), column(1, int32())]),
            &int32(),
        );
        let spec = keyed_spec(vec![(2, c.as_remote_expr())], vec![2]);
        for (value, changed) in [(0, false), (5, true)] {
            let mut stored = stored(3);
            stored.add_entry(Int32Type::from_data(vec![0, 1, 2]).into());
            let mut patch = BlockPatch::new(stored);
            patch.apply(&spec, payload(&[(1, value)])).unwrap();
            let result = patch.finish(&spec).unwrap().unwrap();
            assert_eq!(result.cluster_key_changed, changed, "b = {value}");
        }
    }

    #[test]
    fn test_patch_keeps_unchanged_columns() {
        // SET b = s over a stored b of 0: setting 0 keeps b.
        let result = patch(&spec(vec![]), 5, vec![payload(&[(1, 0), (3, 0)])])
            .unwrap()
            .unwrap();
        assert_eq!(result.changed_columns, BTreeSet::new());
        assert_eq!(result.updated_rows, 2);
        assert_eq!(int32_values(&result.block.unwrap(), 1), vec![0; 5]);

        // One updated row of another value changes the column.
        let result = patch(&spec(vec![]), 5, vec![
            payload(&[(1, 0)]),
            payload(&[(3, 7)]),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(result.changed_columns, BTreeSet::from([1]));
        assert_eq!(int32_values(&result.block.unwrap(), 1), vec![0, 0, 0, 7, 0]);

        // A computed column is compared too: c = a + b keeps its values when b does.
        let c = check_cast(
            function("plus", vec![column(0, int32()), column(1, int32())]),
            &int32(),
        );
        let spec = spec(vec![(2, c.as_remote_expr())]);
        for (value, changed) in [(0, vec![]), (5, vec![1, 2])] {
            let mut stored = stored(3);
            stored.add_entry(Int32Type::from_data(vec![0, 1, 2]).into());
            let mut patch = BlockPatch::new(stored);
            patch.apply(&spec, payload(&[(1, value)])).unwrap();
            let result = patch.finish(&spec).unwrap().unwrap();
            assert_eq!(
                result.changed_columns,
                BTreeSet::from_iter(changed),
                "b = {value}"
            );
        }
    }

    #[test]
    fn test_patch_spec_columns() {
        // b is assigned and read; c = a + b reads a.
        let c = check_cast(
            function("plus", vec![column(0, int32()), column(1, int32())]),
            &int32(),
        );
        assert_eq!(spec(vec![]).columns(), BTreeSet::from([1]));
        assert_eq!(
            spec(vec![(2, c.as_remote_expr())]).columns(),
            BTreeSet::from([0, 1, 2])
        );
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
}
