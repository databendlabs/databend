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

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::Field;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnId;
use databend_common_expression::ComputedExpr;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FieldIndex;
use databend_common_expression::FilterVisitor;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::Value;
use databend_common_expression::type_check::check_cast;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::nullable::NullableColumn;
use databend_common_expression::visitor::ValueVisitor;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_sql::parse_computed_field_index_expr;
use databend_common_storage::ColumnNodes;
use databend_storages_common_cache::CachedColumnArray;
use databend_storages_common_table_meta::meta::BlockDataFile;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::ColumnMeta;

use super::BlockReader;
use super::block_reader_merge_io::DataItem;
use super::parquet::RowSelection;
use super::parquet::column_by_name;

/// Lightweight per-query dependency map for projected `STORED` computed columns.
///
/// Used by partition builders (`projection_part`) so blocks that already store a
/// `STORED` column pay zero extra metadata overhead, while legacy blocks missing the
/// `STORED` column retain the `ColumnMeta` of its dependency base columns for fallback.
#[derive(Clone, Debug, Default)]
pub struct StoredColumnDeps {
    /// Each projected stored column's leaf IDs paired with its dependency base leaf IDs.
    entries: Vec<(Vec<ColumnId>, Vec<ColumnId>)>,
}

impl StoredColumnDeps {
    pub fn try_new(
        ctx: &Arc<dyn TableContext>,
        original_schema: &TableSchema,
        projection: &Projection,
    ) -> Result<Option<Self>> {
        let root_slots = projected_stored_roots(original_schema, projection);
        if root_slots.is_empty() {
            return Ok(None);
        }

        let data_schema = Arc::new(DataSchema::from(original_schema));
        let mut entries = Vec::with_capacity(root_slots.len());
        for (_, root_idx, _, stored_leaf_ids) in root_slots {
            let root_field = &original_schema.fields[root_idx];
            let Some(ComputedExpr::Stored(sql)) = root_field.computed_expr() else {
                continue;
            };
            let expr = parse_computed_field_index_expr(ctx.clone(), data_schema.clone(), sql)?;
            let mut dep_leaf_ids = Vec::new();
            for dep_idx in expr.column_refs().keys().copied().collect::<BTreeSet<_>>() {
                dep_leaf_ids.extend(original_schema.fields[dep_idx].leaf_column_ids());
            }
            entries.push((stored_leaf_ids, dep_leaf_ids));
        }

        if entries.is_empty() {
            Ok(None)
        } else {
            Ok(Some(Self { entries }))
        }
    }

    /// Returns dependency leaf IDs required for any projected stored column missing from `meta`
    /// that are not already present in `columns_meta`.
    pub fn missing_dep_ids(
        &self,
        meta: &BlockMeta,
        columns_meta: &HashMap<ColumnId, ColumnMeta>,
    ) -> Vec<ColumnId> {
        let mut extra = Vec::new();
        for (stored_leaf_ids, dep_leaf_ids) in &self.entries {
            if stored_leaf_ids
                .iter()
                .all(|id| meta.column_meta(id).is_some())
            {
                continue;
            }
            for &dep_id in dep_leaf_ids {
                if !columns_meta.contains_key(&dep_id) && !extra.contains(&dep_id) {
                    extra.push(dep_id);
                }
            }
        }
        extra
    }
}

#[derive(Clone)]
struct DepField {
    orig_field_idx: FieldIndex,
    name: String,
    leaf_column_ids: Vec<ColumnId>,
    data_type: DataType,
    /// If this dependency is already projected at top level in `BlockReader::projected_schema`,
    /// its slot index so decoded entries can be reused without double-decoding.
    proj_idx: Option<usize>,
}

#[derive(Clone)]
struct StoredColumnTarget {
    proj_idx: usize,
    stored_leaf_ids: Vec<ColumnId>,
    dep_fields: Vec<DepField>,
    expr: Expr<FieldIndex>,
    inner_path: Vec<usize>,
    output_type: DataType,
}

/// Additional column reads and adjusted ignore set required for a legacy block
/// that is missing one or more projected `STORED` columns.
#[derive(Default)]
pub struct StoredFallbackIoPlan {
    pub extra_columns: Vec<(ColumnId, Field, DataType)>,
    pub adjusted_ignore: Option<HashSet<ColumnId>>,
}

/// Pre-compiled per-block read-time fallback for projected `STORED` computed columns.
///
/// When a block already stores a projected `STORED` column (either in its base file or
/// in a `_cg/` column-group file), this fallback does zero IO and zero evaluation.
/// When a legacy block lacks the `STORED` column, `BlockReadContext` fetches the column's
/// base dependencies in the same merge-IO pass and `BlockReader` evaluates the deterministic
/// stored expression on the fly.
pub struct StoredColumnFallback {
    targets: Vec<StoredColumnTarget>,
    func_ctx: FunctionContext,
    /// Leaf column descriptors of all dependency columns, keyed by Parquet leaf index.
    all_dep_entries: BTreeMap<FieldIndex, (ColumnId, Field, DataType)>,
    all_dep_column_ids: HashSet<ColumnId>,
    deps: StoredColumnDeps,
}

impl StoredColumnFallback {
    pub fn try_new(
        ctx: &Arc<dyn TableContext>,
        original_schema: &TableSchemaRef,
        column_nodes: &ColumnNodes,
        projection: &Projection,
        projected_schema: &TableSchemaRef,
    ) -> Result<Option<Arc<Self>>> {
        let root_slots = projected_stored_roots(original_schema, projection);
        if root_slots.is_empty() {
            return Ok(None);
        }

        // Map top-level projected original field indices to their slot in `projected_schema`.
        let mut top_level_proj_slot: HashMap<FieldIndex, usize> = HashMap::new();
        match projection {
            Projection::Columns(indices) => {
                for (slot, &orig_idx) in indices.iter().enumerate() {
                    top_level_proj_slot.entry(orig_idx).or_insert(slot);
                }
            }
            Projection::InnerColumns(path_indices) => {
                for (slot, path) in path_indices.values().enumerate() {
                    if path.len() == 1 {
                        top_level_proj_slot.entry(path[0]).or_insert(slot);
                    }
                }
            }
        }

        let data_schema = Arc::new(DataSchema::from(original_schema.as_ref()));
        let mut targets = Vec::with_capacity(root_slots.len());
        let mut dep_orig_indices = BTreeSet::new();
        let mut dep_entries_for_parts = Vec::with_capacity(root_slots.len());

        for (proj_idx, root_idx, inner_path, stored_leaf_ids) in root_slots {
            let root_field = &original_schema.fields[root_idx];
            let Some(ComputedExpr::Stored(sql)) = root_field.computed_expr() else {
                continue;
            };
            let bound = parse_computed_field_index_expr(ctx.clone(), data_schema.clone(), sql)?;
            let root_type: DataType = root_field.data_type().into();
            let bound = check_cast(None, false, bound, &root_type, &BUILTIN_FUNCTIONS)?;

            let referenced: Vec<FieldIndex> = bound
                .column_refs()
                .keys()
                .copied()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            let mut local_map = HashMap::with_capacity(referenced.len());
            let mut dep_fields = Vec::with_capacity(referenced.len());
            let mut dep_leaf_ids = Vec::new();
            for (local_idx, orig_idx) in referenced.into_iter().enumerate() {
                dep_orig_indices.insert(orig_idx);
                local_map.insert(orig_idx, local_idx);
                let field = &original_schema.fields[orig_idx];
                let leaves = field.leaf_column_ids();
                dep_leaf_ids.extend_from_slice(&leaves);
                dep_fields.push(DepField {
                    orig_field_idx: orig_idx,
                    name: field.name().clone(),
                    leaf_column_ids: leaves,
                    data_type: field.data_type().into(),
                    proj_idx: top_level_proj_slot.get(&orig_idx).copied(),
                });
            }

            let expr = bound.project_column_ref(|orig_idx| {
                local_map.get(orig_idx).copied().ok_or_else(|| {
                    ErrorCode::Internal(format!(
                        "Missing stored column dependency index {orig_idx}"
                    ))
                })
            })?;

            dep_entries_for_parts.push((stored_leaf_ids.clone(), dep_leaf_ids));
            targets.push(StoredColumnTarget {
                proj_idx,
                stored_leaf_ids,
                dep_fields,
                expr,
                inner_path,
                output_type: projected_schema.fields[proj_idx].data_type().into(),
            });
        }

        if targets.is_empty() {
            return Ok(None);
        }

        let dep_projection = Projection::Columns(dep_orig_indices.into_iter().collect());
        let dep_nodes: Vec<_> = dep_projection
            .project_column_nodes(column_nodes)?
            .into_iter()
            .cloned()
            .collect();
        let all_dep_entries = BlockReader::build_projection_indices(&dep_nodes);
        let all_dep_column_ids = all_dep_entries
            .values()
            .map(|(col_id, _, _)| *col_id)
            .collect();
        let func_ctx = ctx.get_function_context()?;

        Ok(Some(Arc::new(Self {
            targets,
            func_ctx,
            all_dep_entries,
            all_dep_column_ids,
            deps: StoredColumnDeps {
                entries: dep_entries_for_parts,
            },
        })))
    }

    pub fn deps(&self) -> &StoredColumnDeps {
        &self.deps
    }

    pub fn all_dep_column_ids(&self) -> &HashSet<ColumnId> {
        &self.all_dep_column_ids
    }

    /// Computes additional `(ColumnId, Field, DataType)` entries to fetch for a block whose
    /// `files` are missing one or more projected `STORED` columns, along with an adjusted
    /// `ignore_column_ids` set (removing any needed dependency columns if they were ignored).
    ///
    /// Returns an empty plan on materialized blocks so they pay zero extra IO.
    pub fn extra_io_for_files(
        &self,
        files: &[BlockDataFile<'_>],
        project_indices: &BTreeMap<FieldIndex, (ColumnId, Field, DataType)>,
        ignore_column_ids: &Option<HashSet<ColumnId>>,
    ) -> StoredFallbackIoPlan {
        let mut needed_deps: HashSet<ColumnId> = HashSet::new();
        for target in &self.targets {
            if let Some(ignored) = ignore_column_ids
                && target.stored_leaf_ids.iter().all(|id| ignored.contains(id))
            {
                continue;
            }
            let stored_present = target
                .stored_leaf_ids
                .iter()
                .all(|id| files.iter().any(|f| f.col_metas.contains_key(id)));
            if !stored_present {
                for dep in &target.dep_fields {
                    needed_deps.extend(dep.leaf_column_ids.iter().copied());
                }
            }
        }
        if needed_deps.is_empty() {
            return StoredFallbackIoPlan::default();
        }

        let projected_ids: HashSet<ColumnId> = project_indices
            .values()
            .map(|(col_id, _, _)| *col_id)
            .collect();
        let mut extra_columns = Vec::new();
        for (col_id, field, dt) in self.all_dep_entries.values() {
            if needed_deps.contains(col_id) && !projected_ids.contains(col_id) {
                extra_columns.push((*col_id, field.clone(), dt.clone()));
            }
        }

        let adjusted_ignore = ignore_column_ids.as_ref().and_then(|ignored| {
            if needed_deps.iter().any(|id| ignored.contains(id)) {
                let mut filtered = ignored.clone();
                for id in &needed_deps {
                    filtered.remove(id);
                }
                Some(filtered)
            } else {
                None
            }
        });

        StoredFallbackIoPlan {
            extra_columns,
            adjusted_ignore,
        }
    }

    /// Returns indices into `self.targets` for targets missing from `present_chunk`.
    pub fn missing_targets<F>(&self, present_chunk: F) -> Vec<usize>
    where F: Fn(&ColumnId) -> bool {
        self.targets
            .iter()
            .enumerate()
            .filter_map(|(idx, target)| {
                let present = target.stored_leaf_ids.iter().all(&present_chunk);
                (!present).then_some(idx)
            })
            .collect()
    }

    /// Returns whether any projected field position in `positions` is a missing stored column.
    pub fn has_missing_in_positions<F>(&self, positions: &[usize], present_chunk: F) -> bool
    where F: Fn(&ColumnId) -> bool {
        self.targets.iter().any(|target| {
            positions.contains(&target.proj_idx)
                && !target.stored_leaf_ids.iter().all(&present_chunk)
        })
    }

    /// Returns dependency leaf column IDs needed by the targets in `missing_indices`.
    pub fn missing_dep_column_ids(&self, missing_indices: &[usize]) -> HashSet<ColumnId> {
        let mut ids = HashSet::new();
        for &idx in missing_indices {
            for dep in &self.targets[idx].dep_fields {
                ids.extend(dep.leaf_column_ids.iter().copied());
            }
        }
        ids
    }

    /// Evaluates missing stored targets and writes their computed entries into `entries`.
    #[allow(clippy::too_many_arguments)]
    pub fn fill_missing_entries(
        &self,
        missing_indices: &[usize],
        entries: &mut [BlockEntry],
        record_batch: &RecordBatch,
        column_chunks: &HashMap<ColumnId, DataItem>,
        all_field_default_vals: &[Scalar],
        result_rows: usize,
        selection: Option<&RowSelection>,
    ) -> Result<()> {
        for &target_idx in missing_indices {
            let target = &self.targets[target_idx];
            let mut dep_entries = Vec::with_capacity(target.dep_fields.len());
            for dep in &target.dep_fields {
                if let Some(proj_idx) = dep.proj_idx {
                    dep_entries.push(entries[proj_idx].clone());
                    continue;
                }
                let entry = decode_dep_field(
                    dep,
                    record_batch,
                    column_chunks,
                    all_field_default_vals,
                    result_rows,
                    selection,
                )?;
                dep_entries.push(entry);
            }
            entries[target.proj_idx] = self.eval_target(target, dep_entries, result_rows)?;
        }
        Ok(())
    }

    /// Evaluates missing stored targets for one streaming batch of `ParquetBatches`.
    pub fn fill_missing_batch_entries<V>(
        &self,
        missing_indices: &[usize],
        entries: &mut [BlockEntry],
        record_batch: &RecordBatch,
        column_chunks: &HashMap<ColumnId, V>,
        all_field_default_vals: &[Scalar],
        batch_rows: usize,
    ) -> Result<()> {
        for &target_idx in missing_indices {
            let target = &self.targets[target_idx];
            let mut dep_entries = Vec::with_capacity(target.dep_fields.len());
            for dep in &target.dep_fields {
                if let Some(proj_idx) = dep.proj_idx {
                    dep_entries.push(entries[proj_idx].clone());
                    continue;
                }
                let present = dep
                    .leaf_column_ids
                    .iter()
                    .all(|id| column_chunks.contains_key(id));
                let value = if present {
                    let array = column_by_name(record_batch, std::slice::from_ref(&dep.name));
                    Value::from_arrow_rs(array, &dep.data_type)?
                } else {
                    Value::Scalar(all_field_default_vals[dep.orig_field_idx].clone())
                };
                dep_entries.push(BlockEntry::new(value, || {
                    (dep.data_type.clone(), batch_rows)
                }));
            }
            entries[target.proj_idx] = self.eval_target(target, dep_entries, batch_rows)?;
        }
        Ok(())
    }

    /// Evaluates all stored targets from table default values (when a block stores none of them).
    pub fn fill_default_entries(
        &self,
        entries: &mut [BlockEntry],
        all_field_default_vals: &[Scalar],
        num_rows: usize,
    ) -> Result<()> {
        for target in &self.targets {
            let dep_entries = target
                .dep_fields
                .iter()
                .map(|dep| {
                    BlockEntry::new(
                        Value::Scalar(all_field_default_vals[dep.orig_field_idx].clone()),
                        || (dep.data_type.clone(), num_rows),
                    )
                })
                .collect();
            entries[target.proj_idx] = self.eval_target(target, dep_entries, num_rows)?;
        }
        Ok(())
    }

    fn eval_target(
        &self,
        target: &StoredColumnTarget,
        dep_entries: Vec<BlockEntry>,
        num_rows: usize,
    ) -> Result<BlockEntry> {
        let input_block = DataBlock::new(dep_entries, num_rows);
        let evaluator = Evaluator::new(&input_block, &self.func_ctx, &BUILTIN_FUNCTIONS);
        let mut value = evaluator.run(&target.expr)?;
        if !target.inner_path.is_empty() {
            value = extract_inner_tuple_value(value, &target.inner_path, num_rows)?;
        }
        Ok(BlockEntry::new(value, || {
            (target.output_type.clone(), num_rows)
        }))
    }
}

fn projected_stored_roots(
    original_schema: &TableSchema,
    projection: &Projection,
) -> Vec<(usize, FieldIndex, Vec<usize>, Vec<ColumnId>)> {
    let mut roots = Vec::new();
    match projection {
        Projection::Columns(indices) => {
            for (proj_idx, &orig_idx) in indices.iter().enumerate() {
                let field = &original_schema.fields[orig_idx];
                if matches!(field.computed_expr(), Some(ComputedExpr::Stored(_))) {
                    roots.push((proj_idx, orig_idx, Vec::new(), field.leaf_column_ids()));
                }
            }
        }
        Projection::InnerColumns(path_indices) => {
            let projected_schema = original_schema.inner_project(path_indices);
            for (proj_idx, path) in path_indices.values().enumerate() {
                let Some(&root_idx) = path.first() else {
                    continue;
                };
                if matches!(
                    original_schema.fields[root_idx].computed_expr(),
                    Some(ComputedExpr::Stored(_))
                ) {
                    roots.push((
                        proj_idx,
                        root_idx,
                        path[1..].to_vec(),
                        projected_schema.fields[proj_idx].leaf_column_ids(),
                    ));
                }
            }
        }
    }
    roots
}

fn decode_dep_field(
    dep: &DepField,
    record_batch: &RecordBatch,
    column_chunks: &HashMap<ColumnId, DataItem>,
    all_field_default_vals: &[Scalar],
    result_rows: usize,
    selection: Option<&RowSelection>,
) -> Result<BlockEntry> {
    let first_id = dep.leaf_column_ids[0];
    let all_present = dep
        .leaf_column_ids
        .iter()
        .all(|id| column_chunks.contains_key(id));
    let value = if !all_present {
        Value::Scalar(all_field_default_vals[dep.orig_field_idx].clone())
    } else {
        match column_chunks.get(&first_id) {
            Some(DataItem::ColumnArray(cached)) => {
                let mut value = match &cached.0 {
                    CachedColumnArray::Arrow(array) => {
                        Value::from_arrow_rs(array.clone(), &dep.data_type)?
                    }
                    CachedColumnArray::Column(column) => Value::Column(column.clone()),
                };
                if let Some(selection) = selection {
                    let mut filter_visitor = FilterVisitor::new(&selection.bitmap);
                    filter_visitor.visit_value(value)?;
                    value = filter_visitor.take_result().unwrap();
                }
                value
            }
            Some(DataItem::RawData(_)) => {
                let array = column_by_name(record_batch, std::slice::from_ref(&dep.name));
                Value::from_arrow_rs(array, &dep.data_type)?
            }
            None => Value::Scalar(all_field_default_vals[dep.orig_field_idx].clone()),
        }
    };
    Ok(BlockEntry::new(value, || {
        (dep.data_type.clone(), result_rows)
    }))
}

fn extract_inner_tuple_value(
    mut value: Value<AnyType>,
    path: &[usize],
    num_rows: usize,
) -> Result<Value<AnyType>> {
    for &step in path {
        value = match value {
            Value::Scalar(Scalar::Null) => Value::Scalar(Scalar::Null),
            Value::Scalar(Scalar::Tuple(mut fields)) => {
                if step >= fields.len() {
                    return Err(ErrorCode::Internal(format!(
                        "Tuple subfield index {step} out of bounds ({})",
                        fields.len()
                    )));
                }
                Value::Scalar(fields.swap_remove(step))
            }
            Value::Column(Column::Tuple(mut fields)) => {
                if step >= fields.len() {
                    return Err(ErrorCode::Internal(format!(
                        "Tuple subfield index {step} out of bounds ({})",
                        fields.len()
                    )));
                }
                Value::Column(fields.swap_remove(step))
            }
            Value::Column(Column::Nullable(nullable)) => {
                let (column, validity) = nullable.destructure();
                let inner = match column {
                    Column::Tuple(mut fields) => {
                        if step >= fields.len() {
                            return Err(ErrorCode::Internal(format!(
                                "Tuple subfield index {step} out of bounds ({})",
                                fields.len()
                            )));
                        }
                        fields.swap_remove(step)
                    }
                    other => {
                        return Err(ErrorCode::Internal(format!(
                            "Expected tuple column inside nullable for inner projection, got {other:?}"
                        )));
                    }
                };
                let combined = match inner {
                    Column::Nullable(mut inner_nullable) => {
                        inner_nullable.merge_validity(&validity);
                        Column::Nullable(inner_nullable)
                    }
                    other => Column::Nullable(Box::new(NullableColumn::new(other, validity))),
                };
                Value::Column(combined)
            }
            Value::Column(Column::Null { .. }) => Value::Column(Column::Null { len: num_rows }),
            other => {
                return Err(ErrorCode::Internal(format!(
                    "Expected tuple value for inner projection, got {other:?}"
                )));
            }
        };
    }
    Ok(value)
}
