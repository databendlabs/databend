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
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::DataType;
use databend_common_expression::types::MutableBitmap;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::StringColumn;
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

/// Row `i` of the result is row `src[i].row_index` of `columns[src[i].chunk_index]`.
fn gather(columns: &[Column], data_type: &DataType, src: &[RowPtr]) -> Column {
    let columns = Column::take_downcast_column_vec(columns);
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
    /// Whether [`PatchedBlock::changed_columns`] holds exactly the changed columns, as a block
    /// of a table that takes partial updates may be written as its changed columns only.
    /// Otherwise a block is written whole once one of its columns changes, so after that
    /// only the cluster key columns are compared.
    track_all_changed_columns: bool,
    /// Whether a block with no deleted row and no changed column is not written. If not, no
    /// column outside the cluster key is compared unless `track_all_changed_columns`.
    can_skip_unchanged_block: bool,
    func_ctx: FunctionContext,
}

impl PatchSpec {
    /// `stored_types` are the types of the columns of a stored block. `can_skip_unchanged_block`
    /// is false for a table with change tracking: its patched blocks are always written.
    pub(crate) fn try_create(
        spec: &InPlaceUpdateSpec,
        stored_types: &[DataType],
        can_skip_unchanged_block: bool,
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
            track_all_changed_columns: spec.partial_update.is_some(),
            can_skip_unchanged_block,
            func_ctx,
        })
    }

    /// Whether the column at `position` is compared with the stored one over the updated rows
    /// of a block, given the columns found changed so far.
    fn compares(
        &self,
        position: usize,
        deleted_rows: usize,
        changed_columns: &BTreeSet<usize>,
    ) -> bool {
        self.track_all_changed_columns
            || self.cluster_key_positions.contains(&position)
            || (self.can_skip_unchanged_block && deleted_rows == 0 && changed_columns.is_empty())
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
    /// than the stored block. The others hold the stored columns. A column that
    /// [`PatchSpec::compares`] skips counts as changed.
    pub changed_columns: BTreeSet<usize>,
    /// Per row of the stored block, whether `block` keeps it; `None` if no row was deleted.
    pub kept_rows: Option<Bitmap>,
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
        let mut entries = std::mem::replace(&mut self.stored, DataBlock::empty()).take_columns();
        let mut changed_columns = BTreeSet::new();
        if updated_rows > 0 {
            self.patch_updated_rows(spec, deleted_rows, &mut entries, &mut changed_columns)?;
        }
        let cluster_key_changed = spec
            .cluster_key_positions
            .iter()
            .any(|position| changed_columns.contains(position));

        let mut block = DataBlock::new(entries, num_rows);
        let mut kept_rows = None;
        if deleted_rows > 0 {
            let mut bitmap = MutableBitmap::with_capacity(num_rows);
            for state in &self.state {
                bitmap.push(*state != DELETED);
            }
            let bitmap: Bitmap = bitmap.into();
            block = block.filter_with_bitmap(&bitmap)?;
            kept_rows = Some(bitmap);
        }
        Ok(Some(PatchedBlock {
            block: (!block.is_empty()).then_some(block),
            updated_rows: updated_rows as u64,
            deleted_rows: deleted_rows as u64,
            cluster_key_changed,
            changed_columns,
            kept_rows,
        }))
    }

    /// Replaces the updated rows of the assigned and computed columns in `entries` whose
    /// updated rows change, and adds their positions to `changed_columns`. Only the updated
    /// rows are compared, before a column is patched.
    fn patch_updated_rows(
        &self,
        spec: &PatchSpec,
        deleted_rows: usize,
        entries: &mut [BlockEntry],
        changed_columns: &mut BTreeSet<usize>,
    ) -> Result<()> {
        // The updated rows of the stored block, and where their assigned values are in
        // `self.updates`.
        let mut updated = Vec::new();
        let mut update_src = Vec::new();
        let mut in_order = self.updates.len() == 1;
        for (row, state) in self.state.iter().enumerate() {
            if *state == UPDATED {
                let RowPtr {
                    chunk_index,
                    row_index,
                } = self.src[row];
                in_order &= row_index == updated.len() as u32;
                updated.push(row as u32);
                update_src.push(RowPtr {
                    chunk_index: chunk_index - 1,
                    row_index,
                });
            }
        }
        let stored_updated_rows = |entry: &BlockEntry| -> Result<Column> {
            Ok(entry.take(updated.as_slice())?.to_column().decode_owned())
        };

        for (k, (_, position, data_type)) in spec.update_columns.iter().enumerate() {
            let updates = self
                .updates
                .iter()
                .map(|update| update.get_by_offset(k).to_column());
            if spec.compares(*position, deleted_rows, changed_columns) {
                let values = if in_order {
                    self.updates[0].get_by_offset(k).to_column()
                } else {
                    gather(&updates.clone().collect::<Vec<_>>(), data_type, &update_src)
                };
                if same_column_values(&stored_updated_rows(&entries[*position])?, &values) {
                    continue;
                }
            }
            changed_columns.insert(*position);
            let columns = std::iter::once(full_column(&entries[*position]))
                .chain(updates)
                .collect::<Vec<_>>();
            entries[*position] = gather(&columns, data_type, &self.src).into();
        }

        if spec.computed_columns.is_empty() {
            return Ok(());
        }
        let updated_block =
            DataBlock::new(entries.to_vec(), self.state.len()).take(updated.as_slice())?;
        let evaluator = Evaluator::new(&updated_block, &spec.func_ctx, &BUILTIN_FUNCTIONS);
        let mut src = None;
        for (position, expr, data_type) in &spec.computed_columns {
            let values = evaluator
                .run(expr)?
                .convert_to_full_column(data_type, updated.len())
                .decode_owned();
            if spec.compares(*position, deleted_rows, changed_columns) {
                let stored = updated_block.get_by_offset(*position).to_column();
                if same_column_values(&stored.decode_owned(), &values) {
                    continue;
                }
            }
            changed_columns.insert(*position);
            // Chunk 0 is the stored column, chunk 1 is `values`.
            let src = src.get_or_insert_with(|| {
                let mut src = (0..self.state.len() as u32)
                    .map(|row_index| RowPtr {
                        chunk_index: 0,
                        row_index,
                    })
                    .collect::<Vec<_>>();
                for (row_index, row) in updated.iter().enumerate() {
                    src[*row as usize] = RowPtr {
                        chunk_index: 1,
                        row_index: row_index as u32,
                    };
                }
                src
            });
            let columns = [full_column(&entries[*position]), values];
            entries[*position] = gather(&columns, data_type, src).into();
        }
        Ok(())
    }
}

/// Whether `left` and `right` hold the same values as the same representation: two NULLs
/// are the same, two floats are the same if their bits are.
fn same_column_values(left: &Column, right: &Column) -> bool {
    if left.len() != right.len() {
        return false;
    }
    match (left, right) {
        (Column::Null { .. }, Column::Null { .. })
        | (Column::EmptyArray { .. }, Column::EmptyArray { .. })
        | (Column::EmptyMap { .. }, Column::EmptyMap { .. }) => true,
        (Column::Boolean(left), Column::Boolean(right)) => left == right,
        (
            Column::Number(NumberColumn::Float32(left)),
            Column::Number(NumberColumn::Float32(right)),
        ) => left
            .iter()
            .zip(right.iter())
            .all(|(left, right)| left.to_bits() == right.to_bits()),
        (
            Column::Number(NumberColumn::Float64(left)),
            Column::Number(NumberColumn::Float64(right)),
        ) => left
            .iter()
            .zip(right.iter())
            .all(|(left, right)| left.to_bits() == right.to_bits()),
        (Column::Number(left), Column::Number(right)) => left == right,
        (Column::Decimal(left), Column::Decimal(right))
            if std::mem::discriminant(left) == std::mem::discriminant(right) =>
        {
            left == right
        }
        (Column::Timestamp(left), Column::Timestamp(right))
        | (Column::TimestampNtz(left), Column::TimestampNtz(right)) => left == right,
        (Column::Date(left), Column::Date(right)) => left == right,
        (Column::String(left), Column::String(right)) => {
            (0..left.len()).all(|row| StringColumn::equal(left, row, right, row))
        }
        (Column::Binary(left), Column::Binary(right))
        | (Column::Bitmap(left), Column::Bitmap(right))
        | (Column::Variant(left), Column::Variant(right))
        | (Column::Geometry(left), Column::Geometry(right)) => left.iter().eq(right.iter()),
        (Column::Tuple(left), Column::Tuple(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right)
                    .all(|(left, right)| same_column_values(left, right))
        }
        (Column::Nullable(left), Column::Nullable(right)) => {
            let validity = left.validity();
            validity == right.validity()
                && (same_column_values(left.column(), right.column())
                    // The values under the NULLs may differ.
                    || (validity.true_count() < validity.len()
                        && (0..validity.len()).all(|row| {
                            !validity.get_bit(row)
                                // SAFETY: `row` < the length of both columns.
                                || unsafe {
                                    same_value(
                                        left.column().index_unchecked(row),
                                        right.column().index_unchecked(row),
                                    )
                                }
                        })))
        }
        // SAFETY: `row` < the length of both columns.
        _ => (0..left.len()).all(|row| unsafe {
            same_value(left.index_unchecked(row), right.index_unchecked(row))
        }),
    }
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
    use databend_common_expression::ColumnBuilder;
    use databend_common_expression::ColumnRef;
    use databend_common_expression::Constant;
    use databend_common_expression::FromData;
    use databend_common_expression::Scalar;
    use databend_common_expression::type_check::check_function;
    use databend_common_expression::types::AccessType;
    use databend_common_expression::types::Bitmap;
    use databend_common_expression::types::F32;
    use databend_common_expression::types::F64;
    use databend_common_expression::types::Float32Type;
    use databend_common_expression::types::Float64Type;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_expression::types::StringType;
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
            true,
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
                // The stored rows the block keeps, for the columns a patch did not read.
                let kept = result.kept_rows.unwrap();
                assert_eq!(kept.iter().collect_vec(), vec![
                    false, true, true, true, false
                ]);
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

        // No deleted row, no bitmap.
        let result = patch(&spec, 3, vec![payload(&[(1, 10)])]).unwrap().unwrap();
        assert!(result.kept_rows.is_none());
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
            true,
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
        let spec = PatchSpec::try_create(&spec, &types, true, FunctionContext::default()).unwrap();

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
        PatchSpec::try_create(&spec, &[int32(), int32()], true, FunctionContext::default()).unwrap()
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
    }

    #[test]
    fn test_same_column_values_compares_representations() {
        let same = |left: Column, right: Column| same_column_values(&left, &right);
        let f32s = |values: &[f32]| {
            Float32Type::from_data(values.iter().map(|v| F32::from(*v)).collect::<Vec<_>>())
        };
        let f64s = |values: &[f64]| {
            Float64Type::from_data(values.iter().map(|v| F64::from(*v)).collect::<Vec<_>>())
        };
        assert!(same(f32s(&[1.5, f32::NAN]), f32s(&[1.5, f32::NAN])));
        assert!(!same(f32s(&[1.5, 0.0]), f32s(&[1.5, -0.0])));
        assert!(!same(f64s(&[-0.0]), f64s(&[0.0])));
        assert!(same(f64s(&[f64::NAN]), f64s(&[f64::NAN])));
        let other_nan = f64::from_bits(f64::NAN.to_bits() | 1);
        assert!(!same(f64s(&[f64::NAN]), f64s(&[other_nan])));
        assert!(!same(f64s(&[1.0]), f64s(&[1.0, 1.0])));
        let strings = |values: &[&str]| StringType::from_data(values.to_vec());
        assert!(same(
            strings(&["a", "long string value"]),
            strings(&["a", "long string value"])
        ));
        assert!(!same(
            strings(&["a", "long string value"]),
            strings(&["a", "long string valuf"])
        ));

        // Two NULLs are the same, whatever value is under them.
        let nullable = |values: Column, validity: &[bool]| {
            values.wrap_nullable(Some(Bitmap::from_iter(validity.iter().copied())))
        };
        let ints = |values: Vec<i32>| Int32Type::from_data(values);
        assert!(same(
            nullable(ints(vec![1, 2, 3]), &[true, false, true]),
            nullable(ints(vec![1, 9, 3]), &[true, false, true])
        ));
        assert!(!same(
            nullable(ints(vec![1, 2, 3]), &[true, false, true]),
            nullable(ints(vec![1, 2, 4]), &[true, false, true])
        ));
        assert!(!same(
            nullable(ints(vec![1, 2, 3]), &[true, true, true]),
            nullable(ints(vec![1, 2, 3]), &[true, false, true])
        ));
        assert!(same(
            nullable(strings(&["x", "y"]), &[false, true]),
            nullable(strings(&["z", "y"]), &[false, true])
        ));
        assert!(!same(
            nullable(f32s(&[0.0, 7.0]), &[true, false]),
            nullable(f32s(&[-0.0, 7.0]), &[true, false])
        ));

        let tuple = |values: &[f32]| Column::Tuple(vec![ints(vec![1; values.len()]), f32s(values)]);
        assert!(same(tuple(&[2.0]), tuple(&[2.0])));
        assert!(!same(tuple(&[0.0]), tuple(&[-0.0])));
        let array = |value: f32| {
            ColumnBuilder::repeat(
                &Scalar::Array(f32s(&[value])).as_ref(),
                2,
                &DataType::Array(Box::new(DataType::Number(NumberDataType::Float32))),
            )
            .build()
        };
        assert!(same(array(2.0), array(2.0)));
        assert!(!same(array(0.0), array(-0.0)));
    }

    /// `WHEN MATCHED THEN UPDATE SET <column i> = s<i>` for every column of the stored types
    /// `types`, over the payload `(_row_id, s0, s1, ...)`.
    fn set_all_spec(
        types: &[DataType],
        cluster_key_positions: Vec<usize>,
        partial_update: Option<PartialUpdateMode>,
        can_skip_unchanged_block: bool,
    ) -> PatchSpec {
        let update_list = types
            .iter()
            .enumerate()
            .map(|(i, data_type)| (i, column(i + 1, data_type.clone()).as_remote_expr()))
            .collect();
        let spec = InPlaceUpdateSpec {
            payload_num_columns: types.len() + 1,
            target_columns: vec![],
            matched: vec![(None, Some(update_list))],
            field_index_of_input_schema: HashMap::new(),
            last_update: true,
            update_columns: (0..types.len()).map(|i| (i, i)).collect(),
            computed_columns: vec![],
            any_columns: None,
            cluster_key_positions,
            partial_update,
        };
        PatchSpec::try_create(
            &spec,
            types,
            can_skip_unchanged_block,
            FunctionContext::default(),
        )
        .unwrap()
    }

    /// A payload of block `PREFIX`: `(_row_id, s0, s1, ...)`.
    fn set_all_payload(offsets: &[u64], values: Vec<Column>) -> DataBlock {
        let ids = offsets.iter().map(|offset| (PREFIX, *offset)).collect_vec();
        let mut entries = vec![row_ids(&ids)];
        entries.extend(values.into_iter().map(BlockEntry::from));
        DataBlock::new(entries, offsets.len())
    }

    #[test]
    fn test_patch_compares_updated_rows_in_any_order() {
        // SET a = s0, b = s1 over a stored a = row, b = 0.0, exact changed columns.
        let float64 = DataType::Number(NumberDataType::Float64);
        let spec = set_all_spec(
            &[int32(), float64.clone()],
            vec![],
            Some(PartialUpdateMode::ColumnGroup),
            true,
        );
        let stored = || {
            DataBlock::new(
                vec![
                    Int32Type::from_data((0..6).collect_vec()).into(),
                    Float64Type::from_data(vec![F64::from(0.0); 6]).into(),
                ],
                6,
            )
        };
        let rows = [(4, 0.0), (1, 0.0), (5, -0.0), (2, 0.0)];
        for permutation in rows.iter().copied().permutations(rows.len()) {
            for split in [1, 3, rows.len()] {
                for b_changes in [false, true] {
                    let mut patch = BlockPatch::new(stored());
                    for run in permutation.chunks(split) {
                        let offsets = run.iter().map(|(offset, _)| *offset).collect_vec();
                        let a = Int32Type::from_data(
                            offsets.iter().map(|o| *o as i32).collect::<Vec<_>>(),
                        );
                        let b = run
                            .iter()
                            .map(|(_, b)| F64::from(if b_changes { *b } else { 0.0 }))
                            .collect::<Vec<_>>();
                        let payload = set_all_payload(&offsets, vec![a, Float64Type::from_data(b)]);
                        patch.apply(&spec, payload).unwrap();
                    }
                    let result = patch.finish(&spec).unwrap().unwrap();
                    let block = result.block.unwrap();
                    assert_eq!(result.updated_rows, 4);
                    assert_eq!(int32_values(&block, 0), (0..6).collect_vec());
                    let b = block.get_by_offset(1).to_column();
                    let b = Float64Type::try_downcast_column(&b).unwrap();
                    let bits = b.iter().map(|b| b.to_bits()).collect_vec();
                    let mut expected = vec![0.0f64.to_bits(); 6];
                    if b_changes {
                        expected[5] = (-0.0f64).to_bits();
                        assert_eq!(result.changed_columns, BTreeSet::from([1]));
                    } else {
                        assert_eq!(result.changed_columns, BTreeSet::new());
                    }
                    assert_eq!(bits, expected, "{permutation:?} {split} {b_changes}");
                }
            }
        }
    }

    #[test]
    fn test_patch_compares_until_a_column_changes() {
        // SET a = s0, b = s1, c = s2 over a stored (row, 0, 0); c is the cluster key.
        let types = [int32(), int32(), int32()];
        let run = |spec: &PatchSpec, a: i32, b: i32, c: i32| {
            let mut stored = stored(4);
            stored.add_entry(Int32Type::from_data(vec![0; 4]).into());
            let mut patch = BlockPatch::new(stored);
            let column = |value: i32| Int32Type::from_data(vec![value; 2]);
            let payload = set_all_payload(&[3, 1], vec![
                Int32Type::from_data(vec![3 + a, 1 + a]),
                column(b),
                column(c),
            ]);
            patch.apply(spec, payload).unwrap();
            let result = patch.finish(spec).unwrap().unwrap();
            let block = result.block.unwrap();
            let values = (0..3).map(|i| int32_values(&block, i)).collect_vec();
            (result.changed_columns, result.cluster_key_changed, values)
        };
        let whole = set_all_spec(&types, vec![2], None, true);
        let set = |positions: &[usize]| BTreeSet::from_iter(positions.iter().copied());

        // a changes: b is then not compared and counts as changed, c is still compared.
        let (changed, key_changed, values) = run(&whole, 10, 0, 0);
        assert_eq!((changed, key_changed), (set(&[0, 1]), false));
        assert_eq!(values, vec![vec![0, 11, 2, 13], vec![0; 4], vec![0; 4]]);
        let (changed, key_changed, values) = run(&whole, 10, 0, 5);
        assert_eq!((changed, key_changed), (set(&[0, 1, 2]), true));
        assert_eq!(values[2], vec![0, 5, 0, 5]);
        // Nothing changes: the block is not written.
        let (changed, key_changed, values) = run(&whole, 0, 0, 0);
        assert_eq!((changed, key_changed), (set(&[]), false));
        assert_eq!(values, vec![vec![0, 1, 2, 3], vec![0; 4], vec![0; 4]]);
        // b changes after an unchanged a.
        let (changed, _, values) = run(&whole, 0, 6, 0);
        assert_eq!(changed, set(&[1]));
        assert_eq!(values[1], vec![0, 6, 0, 6]);

        // A table that takes partial updates tracks every changed column.
        let exact = set_all_spec(&types, vec![2], Some(PartialUpdateMode::ColumnGroup), true);
        assert_eq!(run(&exact, 10, 0, 0).0, set(&[0]));
        assert_eq!(run(&exact, 0, 0, 5).0, set(&[2]));
        // A block of a table with change tracking is always written: only the key is compared.
        let tracked = set_all_spec(&types, vec![2], None, false);
        assert_eq!(run(&tracked, 0, 0, 0).0, set(&[0, 1]));
        assert_eq!(run(&tracked, 0, 0, 5).0, set(&[0, 1, 2]));

        // A block with a deleted row is written whole: SET b = 0 is not compared then.
        let result = patch(&spec(vec![]), 3, vec![payload(&[(1, 0), (2, -1)])])
            .unwrap()
            .unwrap();
        assert_eq!(result.changed_columns, set(&[1]));
        assert_eq!(int32_values(&result.block.unwrap(), 1), vec![0, 0]);
        let result = patch(&spec(vec![]), 3, vec![payload(&[(1, 0)])])
            .unwrap()
            .unwrap();
        assert_eq!(result.changed_columns, set(&[]));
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
