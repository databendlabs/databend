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

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_schema::DataType;
use arrow_schema::Field;
use arrow_schema::FieldRef;
use arrow_schema::Schema;
use databend_common_catalog::plan::Projection;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::arrow::ProjectionMask;
use parquet::schema::types::SchemaDescriptor;
use parquet::schema::types::Type;

use crate::variant::codec::is_parquet_variant_struct_field;

/// Format-specific identity resolution is supplied by the table engine. The
/// Parquet source does not interpret table properties or manufacture field IDs.
pub trait ParquetSchemaResolver: Send + Sync {
    fn resolve(&self, file: &SchemaDescriptor) -> Result<SchemaDescriptor>;
    fn read_schema(&self) -> Arc<ParquetReadSchema>;
}

/// An explicit logical schema for readers that match columns by stable file IDs.
/// Ordinary Parquet reads retain their existing projection/name matching rules.
/// IDs here belong to the file format, not TableSchema's internal column IDs.
pub struct ParquetReadSchema {
    schema: Arc<Schema>,
    /// File field IDs whose absence from a Parquet file must not be silently NULL-filled
    /// (e.g. Iceberg identity-partition source columns in Hive-migrated files or v3 fields
    /// carrying a non-materializable `initial-default`).
    non_null_fill_ids: HashSet<i32>,
    /// Single-row constant Arrow arrays keyed by file field ID used to materialize Iceberg v3
    /// `initial-default` values when reading Parquet files written before the field was added.
    default_values: HashMap<i32, ArrayRef>,
}

impl ParquetReadSchema {
    pub fn new(schema: Schema) -> Self {
        Self {
            schema: Arc::new(schema),
            non_null_fill_ids: HashSet::new(),
            default_values: HashMap::new(),
        }
    }

    pub fn with_non_null_fill_ids(mut self, non_null_fill_ids: HashSet<i32>) -> Self {
        self.non_null_fill_ids = non_null_fill_ids;
        self
    }

    pub fn with_default_values(mut self, default_values: HashMap<i32, ArrayRef>) -> Self {
        self.default_values = default_values;
        self
    }

    pub fn with_extra_non_null_fill_ids(&self, extra_ids: &[i32]) -> Arc<Self> {
        let mut non_null_fill_ids = self.non_null_fill_ids.clone();
        non_null_fill_ids.extend(extra_ids.iter().copied());
        Arc::new(Self {
            schema: self.schema.clone(),
            non_null_fill_ids,
            default_values: self.default_values.clone(),
        })
    }

    pub fn non_null_fill_ids(&self) -> &HashSet<i32> {
        &self.non_null_fill_ids
    }

    pub fn default_values(&self) -> &HashMap<i32, ArrayRef> {
        &self.default_values
    }

    /// Returns top-level file field IDs whose logical Arrow type is nanosecond `Timestamp`.
    pub fn nanosecond_timestamp_field_ids(&self) -> HashSet<i32> {
        let mut ids = HashSet::new();
        for field in self.schema.fields() {
            if matches!(
                field.data_type(),
                DataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, _)
            ) && let Ok(Some(id)) = parquet_field_id(field)
            {
                ids.insert(id);
            }
        }
        ids
    }

    pub fn field_id(&self, path: &str) -> Result<i32> {
        parquet_field_id(self.field(path)?)?.ok_or_else(|| {
            ErrorCode::TableSchemaMismatch(format!("Missing file field ID for {path}"))
        })
    }

    /// Keep the requested runtime types and tuple names while restoring only
    /// file-format IDs from the explicit logical schema, including nested IDs.
    pub(crate) fn field_for_read(&self, field: &TableField) -> Result<Field> {
        with_field_ids(
            &Field::from(field),
            self.field_with_nullability(field.name())?.0,
        )
    }

    fn field(&self, path: &str) -> Result<&Field> {
        Ok(self.field_with_nullability(path)?.0)
    }

    fn field_with_nullability(&self, path: &str) -> Result<(&Field, bool)> {
        fn visit<'a>(
            field: &'a Field,
            prefix: &str,
            path: &str,
            ancestor_nullable: bool,
            found: &mut Option<(&'a Field, bool)>,
        ) -> Result<()> {
            let nullable = ancestor_nullable || field.is_nullable();
            if prefix == path {
                if found.is_some() {
                    return Err(ErrorCode::TableSchemaMismatch(format!(
                        "Ambiguous field path {path}"
                    )));
                }
                *found = Some((field, nullable));
                return Ok(());
            }
            if !path
                .strip_prefix(prefix)
                .is_some_and(|rest| rest.starts_with(':'))
            {
                return Ok(());
            }
            if is_parquet_variant_struct_field(field) {
                return Ok(());
            }
            if let DataType::Struct(fields) = field.data_type() {
                for child in fields {
                    visit(
                        child,
                        &format!("{prefix}:{}", child.name()),
                        path,
                        nullable,
                        found,
                    )?;
                }
            }
            Ok(())
        }
        let mut found = None;
        for field in self.schema.fields() {
            visit(field, field.name(), path, false, &mut found)?;
        }
        found.ok_or_else(|| ErrorCode::TableSchemaMismatch(format!("Unknown field path {path}")))
    }

    pub fn project(
        &self,
        projection: &Projection,
        table: &TableSchema,
        file: &SchemaDescriptor,
    ) -> Result<(ProjectionMask, Vec<usize>)> {
        if !file.root_schema().get_fields().is_empty() && !has_any_field_id(file.root_schema()) {
            return Err(ErrorCode::TableSchemaMismatch(
                "Parquet file has no Iceberg field IDs",
            ));
        }
        let output = projection.project_schema(table);
        let mut leaves = Vec::new();
        for field in output.fields() {
            let Some(node) =
                self.find_file_node_with_nullability(field.name(), field.is_nullable(), file)?
            else {
                continue;
            };
            let mut field_leaf_ptrs = Vec::new();
            collect_leaf_ptrs(node, &mut field_leaf_ptrs);
            leaves.extend((0..file.num_columns()).filter(|&idx| {
                let ptr = std::ptr::from_ref(file.column(idx).self_type());
                field_leaf_ptrs.contains(&ptr)
            }));
        }
        leaves.sort_unstable();
        leaves.dedup();
        Ok((ProjectionMask::leaves(file, leaves.clone()), leaves))
    }

    pub(crate) fn find_file_node_for_field_name<'a>(
        &self,
        field_name: &str,
        file: &'a SchemaDescriptor,
    ) -> Result<Option<&'a Type>> {
        if !file.root_schema().get_fields().is_empty() && !has_any_field_id(file.root_schema()) {
            return Err(ErrorCode::TableSchemaMismatch(
                "Parquet file has no Iceberg field IDs",
            ));
        }
        let (_, logical_nullable) = self.field_with_nullability(field_name)?;
        self.find_file_node_with_nullability(field_name, logical_nullable, file)
    }

    fn find_file_node_with_nullability<'a>(
        &self,
        field_name: &str,
        target_nullable: bool,
        file: &'a SchemaDescriptor,
    ) -> Result<Option<&'a Type>> {
        let (logical_field, logical_nullable) = self.field_with_nullability(field_name)?;
        let id = parquet_field_id(logical_field)?.ok_or_else(|| {
            ErrorCode::TableSchemaMismatch(format!("Missing file field ID for {field_name}"))
        })?;
        let Some(node) = find_field(file.root_schema(), id) else {
            if (self.default_values.contains_key(&id)
                && !field_contains_id(logical_field, &self.non_null_fill_ids)?)
                || (target_nullable
                    && logical_nullable
                    && !field_contains_id(logical_field, &self.non_null_fill_ids)?)
            {
                // Column or inner field added after this Parquet file was written:
                // materialized via `initial-default` or NULL-filled.
                return Ok(None);
            }
            return Err(ErrorCode::TableSchemaMismatch(format!(
                "Field {field_name} (file ID {id}) does not exist in the Parquet file"
            )));
        };
        ensure_guarded_descendants_present(logical_field, node, &self.non_null_fill_ids)?;
        Ok(Some(node))
    }
}

fn with_field_ids(target: &Field, logical: &Field) -> Result<Field> {
    let data_type = match (target.data_type(), logical.data_type()) {
        (DataType::Struct(target), DataType::Struct(logical)) => {
            let fields = target
                .iter()
                .map(|target| {
                    let logical = logical
                        .iter()
                        .find(|field| field.name() == target.name())
                        .ok_or_else(|| {
                            ErrorCode::TableSchemaMismatch(format!(
                                "Unknown logical child {}",
                                target.name()
                            ))
                        })?;
                    Ok(Arc::new(with_field_ids(target, logical)?))
                })
                .collect::<Result<Vec<FieldRef>>>()?;
            DataType::Struct(fields.into())
        }
        (DataType::LargeList(target), DataType::List(logical) | DataType::LargeList(logical)) => {
            DataType::LargeList(Arc::new(with_field_ids(target, logical)?))
        }
        (DataType::Map(target, ordered), DataType::Map(logical, _)) => {
            DataType::Map(Arc::new(with_field_ids(target, logical)?), *ordered)
        }
        _ => target.data_type().clone(),
    };
    let mut metadata = target.metadata().clone();
    metadata.remove(PARQUET_FIELD_ID_META_KEY);
    if let Some(id) = logical.metadata().get(PARQUET_FIELD_ID_META_KEY) {
        metadata.insert(PARQUET_FIELD_ID_META_KEY.to_string(), id.clone());
    }
    Ok(target
        .clone()
        .with_data_type(data_type)
        .with_metadata(metadata))
}

pub(crate) fn project_schema(
    projection: &Projection,
    table: &TableSchema,
    file: &SchemaDescriptor,
    read_schema: Option<&ParquetReadSchema>,
) -> Result<(ProjectionMask, Vec<usize>)> {
    match read_schema {
        Some(schema) => schema.project(projection, table, file),
        None => Ok(projection.to_arrow_projection(file)),
    }
}

/// Message/root names are not column identity and do not affect decoding. All
/// field attributes (IDs, order, physical encodings and nesting) must still match.
pub(crate) fn same_read_schema(left: &SchemaDescriptor, right: &SchemaDescriptor) -> bool {
    left.root_schema().get_fields() == right.root_schema().get_fields()
}

pub(crate) fn parquet_field_id(field: &Field) -> Result<Option<i32>> {
    field
        .metadata()
        .get(PARQUET_FIELD_ID_META_KEY)
        .map(|id| {
            id.parse().map_err(|e| {
                ErrorCode::TableSchemaMismatch(format!("Invalid Parquet field ID {id}: {e}"))
            })
        })
        .transpose()
}

fn has_any_field_id(field: &Type) -> bool {
    if field.get_basic_info().has_id() {
        return true;
    }
    match field {
        Type::GroupType { fields, .. } => fields.iter().any(|child| has_any_field_id(child)),
        Type::PrimitiveType { .. } => false,
    }
}

fn field_contains_id(field: &Field, disallowed_ids: &HashSet<i32>) -> Result<bool> {
    if disallowed_ids.is_empty() {
        return Ok(false);
    }
    if let Some(id) = parquet_field_id(field)?
        && disallowed_ids.contains(&id)
    {
        return Ok(true);
    }
    match field.data_type() {
        DataType::Struct(fields) => {
            for child in fields {
                if field_contains_id(child, disallowed_ids)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        DataType::List(elem) | DataType::LargeList(elem) => field_contains_id(elem, disallowed_ids),
        DataType::Map(entries, _) => field_contains_id(entries, disallowed_ids),
        _ => Ok(false),
    }
}

fn find_field(field: &Type, id: i32) -> Option<&Type> {
    let info = field.get_basic_info();
    if info.has_id() && info.id() == id {
        return Some(field);
    }
    if let Type::GroupType { fields, .. } = field {
        return fields.iter().find_map(|field| find_field(field, id));
    }
    None
}

fn ensure_guarded_descendants_present(
    logical: &Field,
    file_node: &Type,
    disallowed_ids: &HashSet<i32>,
) -> Result<()> {
    if disallowed_ids.is_empty() || is_parquet_variant_struct_field(logical) {
        return Ok(());
    }
    match logical.data_type() {
        DataType::Struct(fields) => {
            for child in fields {
                if !field_contains_id(child, disallowed_ids)? {
                    continue;
                }
                let child_id = parquet_field_id(child)?.ok_or_else(|| {
                    ErrorCode::TableSchemaMismatch(format!(
                        "Missing file field ID for {}",
                        child.name()
                    ))
                })?;
                let Some(child_node) = find_field(file_node, child_id) else {
                    return Err(ErrorCode::TableSchemaMismatch(format!(
                        "Field {} (file ID {child_id}) does not exist in the Parquet file",
                        child.name()
                    )));
                };
                ensure_guarded_descendants_present(child, child_node, disallowed_ids)?;
            }
            Ok(())
        }
        DataType::List(elem) | DataType::LargeList(elem) => {
            if field_contains_id(elem, disallowed_ids)? {
                ensure_guarded_descendants_present(elem, file_node, disallowed_ids)?;
            }
            Ok(())
        }
        DataType::Map(entries, _) => {
            if field_contains_id(entries, disallowed_ids)? {
                ensure_guarded_descendants_present(entries, file_node, disallowed_ids)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn collect_leaf_ptrs(field: &Type, ptrs: &mut Vec<*const Type>) {
    match field {
        Type::PrimitiveType { .. } => {
            ptrs.push(std::ptr::from_ref(field));
        }
        Type::GroupType { fields, .. } => {
            for child in fields {
                collect_leaf_ptrs(child, ptrs);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn field(name: &str, ty: DataType, id: i32) -> Field {
        Field::new(name, ty, true).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            id.to_string(),
        )]))
    }

    #[test]
    fn identity_paths_respect_literal_colons_at_each_schema_boundary() {
        let schema = ParquetReadSchema::new(Schema::new(vec![
            field("a:b", DataType::Int64, 1),
            field(
                "parent:x",
                DataType::Struct(vec![field("child:y", DataType::Int64, 3)].into()),
                2,
            ),
        ]));
        assert_eq!(schema.field_id("a:b").unwrap(), 1);
        assert_eq!(schema.field_id("parent:x:child:y").unwrap(), 3);
        let ambiguous = ParquetReadSchema::new(Schema::new(vec![
            field("a:b", DataType::Int64, 1),
            field(
                "a",
                DataType::Struct(vec![field("b", DataType::Int64, 3)].into()),
                2,
            ),
        ]));
        assert!(
            ambiguous
                .field_id("a:b")
                .unwrap_err()
                .message()
                .contains("Ambiguous")
        );
    }

    #[test]
    fn reader_reuse_ignores_only_message_names_not_file_encodings_or_ids() {
        use parquet::schema::parser::parse_message_type;
        let descriptor =
            |message: &str| SchemaDescriptor::new(Arc::new(parse_message_type(message).unwrap()));
        let expected = descriptor(
            "message expected { OPTIONAL INT64 k = 1; OPTIONAL FIXED_LEN_BYTE_ARRAY(7) d (DECIMAL(15,2)) = 2; }",
        );
        let same = descriptor(
            "message file { OPTIONAL INT64 k = 1; OPTIONAL FIXED_LEN_BYTE_ARRAY(7) d (DECIMAL(15,2)) = 2; }",
        );
        assert!(same_read_schema(&expected, &same));
        let other_encoding = descriptor(
            "message file { OPTIONAL INT64 k = 1; OPTIONAL INT64 d (DECIMAL(15,2)) = 2; }",
        );
        assert!(!same_read_schema(&expected, &other_encoding));
        let other_id = descriptor(
            "message file { OPTIONAL INT64 k = 3; OPTIONAL FIXED_LEN_BYTE_ARRAY(7) d (DECIMAL(15,2)) = 2; }",
        );
        assert!(!same_read_schema(&expected, &other_id));
        let other_order = descriptor(
            "message file { OPTIONAL FIXED_LEN_BYTE_ARRAY(7) d (DECIMAL(15,2)) = 2; OPTIONAL INT64 k = 1; }",
        );
        assert!(!same_read_schema(&expected, &other_order));
    }

    #[test]
    fn target_projection_restores_nested_file_ids_without_using_column_ordinals() {
        let logical = Schema::new(vec![
            field(
                "item",
                DataType::Struct(vec![field("value", DataType::Int64, 30)].into()),
                10,
            ),
            field(
                "list",
                DataType::List(Arc::new(field("element", DataType::Int64, 50))),
                40,
            ),
        ]);
        let table = TableSchema::try_from(&logical).unwrap();
        let schema = ParquetReadSchema::new(logical);
        let item = schema.field_for_read(&table.fields()[0]).unwrap();
        assert_eq!(parquet_field_id(&item).unwrap(), Some(10));
        let DataType::Struct(children) = item.data_type() else {
            panic!()
        };
        assert_eq!(parquet_field_id(&children[0]).unwrap(), Some(30));
        let list = schema.field_for_read(&table.fields()[1]).unwrap();
        let DataType::LargeList(element) = list.data_type() else {
            panic!()
        };
        assert_eq!(parquet_field_id(element).unwrap(), Some(50));
        assert_eq!(element.data_type(), &DataType::Int64);
        let nested = table.inner_project(&std::collections::BTreeMap::from([(0, vec![0, 0])]));
        assert_eq!(
            parquet_field_id(&schema.field_for_read(&nested.fields()[0]).unwrap()).unwrap(),
            Some(30)
        );
    }

    #[test]
    fn added_optional_columns_and_nested_fields_project_zero_leaves_on_older_files() {
        use std::collections::BTreeMap;

        use parquet::schema::parser::parse_message_type;

        let logical = Schema::new(vec![
            field("id", DataType::Int64, 1).with_nullable(false),
            field("added_top", DataType::Utf8, 2),
            field(
                "added_struct",
                DataType::Struct(
                    vec![field("req_child", DataType::Int64, 4).with_nullable(false)].into(),
                ),
                3,
            ),
            field(
                "existing_req_struct",
                DataType::Struct(
                    vec![
                        field("keep", DataType::Int64, 6).with_nullable(false),
                        field("added_opt_child", DataType::Utf8, 7),
                    ]
                    .into(),
                ),
                5,
            )
            .with_nullable(false),
            field("missing_req", DataType::Int64, 8).with_nullable(false),
        ]);
        let table = TableSchema::try_from(&logical).unwrap();
        let read_schema = ParquetReadSchema::new(logical);
        let old_file = SchemaDescriptor::new(Arc::new(
            parse_message_type(
                "message old { REQUIRED INT64 id = 1; REQUIRED group existing_req_struct = 5 { REQUIRED INT64 keep = 6; } }",
            )
            .unwrap(),
        ));

        // Projecting existing + newly added optional top-level & optional struct selects only existing leaf 0.
        let (_, leaves) = read_schema
            .project(&Projection::Columns(vec![0, 1, 2]), &table, &old_file)
            .unwrap();
        assert_eq!(leaves, vec![0]);

        // Projecting ONLY added optional columns selects 0 physical leaves without error.
        let (_, leaves) = read_schema
            .project(&Projection::Columns(vec![1]), &table, &old_file)
            .unwrap();
        assert!(leaves.is_empty());

        // Inner projection on a required child of an added nullable struct, or an added optional
        // child of an existing required struct, also selects 0 physical leaves.
        let inner = Projection::InnerColumns(BTreeMap::from([(0, vec![2, 0]), (1, vec![3, 1])]));
        let (_, leaves) = read_schema.project(&inner, &table, &old_file).unwrap();
        assert!(leaves.is_empty());

        // Missing required top-level column still fails.
        assert!(
            read_schema
                .project(&Projection::Columns(vec![4]), &table, &old_file)
                .is_err()
        );

        // Per-file identity-partition guard: an old file written before `ADD COLUMN part_col;
        // ADD PARTITION FIELD part_col` (unpartitioned spec, no extra IDs) NULL-fills `part_col`,
        // whereas a file whose own spec has `identity(part_col)` (`with_extra_non_null_fill_ids`)
        // fails closed when `part_col` is absent from the Parquet file.
        let base_evolved = ParquetReadSchema::new(Schema::new(vec![
            field("id", DataType::Int64, 1).with_nullable(false),
            field("part_col", DataType::Utf8, 2),
            field(
                "added_struct_with_default",
                DataType::Struct(vec![field("child_with_default", DataType::Int64, 4)].into()),
                3,
            ),
            field(
                "existing_req_struct",
                DataType::Struct(
                    vec![
                        field("keep", DataType::Int64, 6).with_nullable(false),
                        field("added_child_with_default", DataType::Utf8, 7),
                    ]
                    .into(),
                ),
                5,
            )
            .with_nullable(false),
        ]))
        .with_non_null_fill_ids(HashSet::from([4, 7]));
        let evolved_table = TableSchema::try_from(base_evolved.schema.as_ref()).unwrap();

        // Old-spec file: `part_col` (ID 2) is not guarded on this file and NULL-fills cleanly.
        let (_, old_spec_leaves) = base_evolved
            .project(&Projection::Columns(vec![0, 1]), &evolved_table, &old_file)
            .unwrap();
        assert_eq!(old_spec_leaves, vec![0]);

        // New-spec file lacking `part_col` (e.g. Hive `add_files`): per-file guard rejects NULL-fill.
        let new_spec_schema = base_evolved.with_extra_non_null_fill_ids(&[2]);
        assert!(
            new_spec_schema
                .project(&Projection::Columns(vec![1]), &evolved_table, &old_file)
                .is_err()
        );

        // Table-wide `initial-default` guard: fails both on a newly added struct (ID 3 -> child 4)
        // AND when projecting an existing struct (ID 5) that is missing a newly added child with
        // `initial-default` (ID 7), while projecting only the existing sibling `keep` (ID 6) works.
        assert!(
            base_evolved
                .project(&Projection::Columns(vec![2]), &evolved_table, &old_file)
                .is_err()
        );
        assert!(
            base_evolved
                .project(&Projection::Columns(vec![3]), &evolved_table, &old_file)
                .is_err()
        );
        let keep_only = Projection::InnerColumns(BTreeMap::from([(0, vec![3, 0])]));
        let (_, keep_leaves) = base_evolved
            .project(&keep_only, &evolved_table, &old_file)
            .unwrap();
        assert_eq!(keep_leaves, vec![1]);
    }

    #[test]
    fn variant_group_projects_idless_inner_leaves_and_default_values_allow_missing_required_col() {
        use arrow_array::StringArray;
        use parquet::arrow::ArrowSchemaConverter;

        use crate::variant::codec::parquet_variant_struct_field;

        let logical = Schema::new(vec![
            field("id", DataType::Int64, 1).with_nullable(false),
            parquet_variant_struct_field("payload", true, Some(2)),
            field("status", DataType::Utf8, 3).with_nullable(false),
        ]);
        let file_desc = ArrowSchemaConverter::new().convert(&logical).unwrap();
        let table = TableSchema::new(vec![
            databend_common_expression::TableField::new(
                "id",
                databend_common_expression::TableDataType::Number(
                    databend_common_expression::types::NumberDataType::Int64,
                ),
            ),
            databend_common_expression::TableField::new(
                "payload",
                databend_common_expression::TableDataType::Nullable(Box::new(
                    databend_common_expression::TableDataType::Variant,
                )),
            ),
            databend_common_expression::TableField::new(
                "status",
                databend_common_expression::TableDataType::String,
            ),
        ]);
        let default_status: ArrayRef = Arc::new(StringArray::from(vec!["active"]));
        let read_schema = ParquetReadSchema::new(logical)
            .with_default_values(HashMap::from([(3, default_status)]));

        // Projecting only `payload` (column 1) selects both ID-less `metadata` and `value` leaves (1, 2).
        let (_, variant_leaves) = read_schema
            .project(&Projection::Columns(vec![1]), &table, &file_desc)
            .unwrap();
        assert_eq!(variant_leaves, vec![1, 2]);

        // Reading an older file lacking required `status` (ID 3) succeeds because `default_values` has ID 3.
        let old_only_id = SchemaDescriptor::new(Arc::new(
            parquet::schema::parser::parse_message_type("message old { REQUIRED INT64 id = 1; }")
                .unwrap(),
        ));
        let (_, leaves) = read_schema
            .project(&Projection::Columns(vec![0, 2]), &table, &old_only_id)
            .unwrap();
        assert_eq!(leaves, vec![0]);
    }
}
