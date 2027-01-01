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

//! Apache Iceberg Format Version 3 metadata, schema, column-default (`initial-default` /
//! `write-default`), Parquet `LogicalType::Variant` schema mapping, and row-lineage manifest
//! inheritance helpers.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_array::BinaryArray;
use arrow_array::BooleanArray;
use arrow_array::Date32Array;
use arrow_array::Decimal128Array;
use arrow_array::FixedSizeBinaryArray;
use arrow_array::Float32Array;
use arrow_array::Float64Array;
use arrow_array::Int32Array;
use arrow_array::Int64Array;
use arrow_array::StringArray;
use arrow_array::StructArray;
use arrow_array::Time64MicrosecondArray;
use arrow_array::TimestampMicrosecondArray;
use arrow_array::TimestampNanosecondArray;
use arrow_array::new_null_array;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field as ArrowField;
use arrow_schema::Fields as ArrowFields;
use arrow_schema::Schema as ArrowSchema;
use arrow_schema::TimeUnit;
use databend_common_ast::ast::Expr as AstExpr;
use databend_common_ast::ast::Literal as AstLiteral;
use databend_common_ast::ast::quote::QuotedString;
use databend_common_ast::parser::Dialect;
use databend_common_ast::parser::parse_expr;
use databend_common_ast::parser::tokenize_sql;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::Constant;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::ICEBERG_ROW_ID_COL_NAME;
use databend_common_expression::LAST_UPDATED_SEQ_NUM_COL_NAME;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::Value;
use databend_common_expression::type_check::check_cast;
use databend_common_expression::type_check::check_function;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalDataType;
use databend_common_expression::types::DecimalScalar;
use databend_common_expression::types::DecimalSize;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::i256;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_storages_parquet::ICEBERG_PHYSICAL_LAST_UPDATED_SEQ_FIELD_ID;
use databend_common_storages_parquet::ICEBERG_PHYSICAL_ROW_ID_FIELD_ID;
use databend_common_storages_parquet::parquet_variant_struct_field;
use iceberg::spec::FormatVersion;
use iceberg::spec::ListType;
use iceberg::spec::Literal;
use iceberg::spec::ManifestEntryRef;
use iceberg::spec::ManifestFile;
use iceberg::spec::ManifestStatus;
use iceberg::spec::MapType;
use iceberg::spec::NestedField;
use iceberg::spec::NestedFieldRef;
use iceberg::spec::PrimitiveLiteral;
use iceberg::spec::PrimitiveType;
use iceberg::spec::Schema as IcebergSchema;
use iceberg::spec::StructType;
use iceberg::spec::TableMetadata;
use iceberg::spec::Type as IcebergType;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use uuid::Uuid;

pub const FORMAT_VERSION_PROP: &str = "format-version";

/// Parses an Iceberg `format-version` string (`"1"`, `"2"`, or `"3"`).
pub fn parse_format_version(raw: &str) -> Result<FormatVersion> {
    match raw.trim() {
        "1" => Ok(FormatVersion::V1),
        "2" => Ok(FormatVersion::V2),
        "3" => Ok(FormatVersion::V3),
        other => Err(ErrorCode::TableOptionInvalid(format!(
            "Invalid Iceberg `{FORMAT_VERSION_PROP}` value '{other}': expected '1', '2', or '3'"
        ))),
    }
}

/// Formats an Iceberg `FormatVersion` as its integer number (`1`, `2`, or `3`).
pub const fn format_version_number(ver: FormatVersion) -> i32 {
    match ver {
        FormatVersion::V1 => 1,
        FormatVersion::V2 => 2,
        FormatVersion::V3 => 3,
    }
}

/// Returns true if `schema` contains any Iceberg Format Version 3 features (`variant`,
/// `timestamp_ns`, `timestamptz_ns`, `initial-default`, or `write-default`).
pub fn schema_requires_v3(schema: &IcebergSchema) -> bool {
    fn field_requires_v3(field: &NestedField) -> bool {
        if field.initial_default.is_some() || field.write_default.is_some() {
            return true;
        }
        type_requires_v3(field.field_type.as_ref())
    }

    fn type_requires_v3(ty: &IcebergType) -> bool {
        match ty {
            IcebergType::Primitive(
                PrimitiveType::Variant | PrimitiveType::TimestampNs | PrimitiveType::TimestamptzNs,
            ) => true,
            IcebergType::Primitive(_) => false,
            IcebergType::Struct(st) => st.fields().iter().any(|f| field_requires_v3(f)),
            IcebergType::List(list) => field_requires_v3(&list.element_field),
            IcebergType::Map(map) => {
                field_requires_v3(&map.key_field) || field_requires_v3(&map.value_field)
            }
        }
    }

    schema
        .as_struct()
        .fields()
        .iter()
        .any(|f| field_requires_v3(f))
}

/// Resolves the target Iceberg `FormatVersion` for `CREATE TABLE`:
/// - Removes `"format-version"` from `properties` (re-inserting it only for REST `CreateTableRequest`).
/// - Defaults to `FormatVersion::V2` when no v3 features are present, and auto-promotes to
///   `FormatVersion::V3` when the schema uses `VARIANT` or column defaults.
/// - Rejects explicit `format-version < 3` when v3 schema features are present.
pub fn resolve_create_format_version(
    properties: &mut HashMap<String, String>,
    schema: &IcebergSchema,
    keep_format_prop_for_rest: bool,
) -> Result<FormatVersion> {
    let explicit_key = properties
        .keys()
        .find(|k| {
            k.eq_ignore_ascii_case(FORMAT_VERSION_PROP) || k.eq_ignore_ascii_case("format_version")
        })
        .cloned();
    let explicit = match explicit_key {
        Some(k) => {
            let raw = properties.remove(&k).unwrap_or_default();
            Some(parse_format_version(&raw)?)
        }
        None => None,
    };

    let needs_v3 = schema_requires_v3(schema);
    let version = match explicit {
        Some(ver) if ver < FormatVersion::V3 && needs_v3 => {
            return Err(ErrorCode::TableEngineNotSupported(format!(
                "Iceberg format-version {} does not support VARIANT, nanosecond timestamps, or column DEFAULT values; set '{FORMAT_VERSION_PROP}' = '3'",
                format_version_number(ver)
            )));
        }
        Some(ver) => ver,
        None if needs_v3 => FormatVersion::V3,
        None => FormatVersion::V2,
    };

    if keep_format_prop_for_rest && version != FormatVersion::V2 {
        properties.insert(
            FORMAT_VERSION_PROP.to_string(),
            format_version_number(version).to_string(),
        );
    }
    Ok(version)
}

/// Converts an Iceberg `Schema` (v1/v2/v3, including `PrimitiveType::Variant`, `TimestampNs`,
/// `TimestamptzNs`, and `write-default`) directly into Databend `TableField`s with exact Iceberg
/// 1-based `column_id`s.
pub fn iceberg_schema_to_databend_fields(schema: &IcebergSchema) -> Result<Vec<TableField>> {
    let mut out = Vec::with_capacity(schema.as_struct().fields().len());
    for field in schema.as_struct().fields() {
        let mut dt = iceberg_type_to_databend(field.field_type.as_ref())?;
        if !field.required && !dt.is_nullable() {
            dt = TableDataType::Nullable(Box::new(dt));
        }
        let col_id = ColumnId::try_from(field.id).map_err(|_| {
            ErrorCode::TableSchemaMismatch(format!(
                "Invalid negative Iceberg field ID {} on column '{}'",
                field.id, field.name
            ))
        })?;
        let mut tf = TableField::new_from_column_id(&field.name, dt, col_id);
        if let Some(write_default) = &field.write_default {
            let sql_expr = iceberg_literal_to_sql_default_expr(
                write_default,
                field.field_type.as_ref(),
            )
            .ok_or_else(|| {
                ErrorCode::TableEngineNotSupported(format!(
                    "Unsupported Iceberg v3 write-default literal {:?} on column '{}' of type {}",
                    write_default, field.name, field.field_type
                ))
            })?;
            tf.default_expr = Some(sql_expr);
        }
        out.push(tf);
    }
    Ok(out)
}

fn iceberg_type_to_databend(ty: &IcebergType) -> Result<TableDataType> {
    match ty {
        IcebergType::Primitive(prim) => match prim {
            PrimitiveType::Boolean => Ok(TableDataType::Boolean),
            PrimitiveType::Int => Ok(TableDataType::Number(NumberDataType::Int32)),
            PrimitiveType::Long | PrimitiveType::Time => {
                Ok(TableDataType::Number(NumberDataType::Int64))
            }
            PrimitiveType::Float => Ok(TableDataType::Number(NumberDataType::Float32)),
            PrimitiveType::Double => Ok(TableDataType::Number(NumberDataType::Float64)),
            PrimitiveType::Decimal { precision, scale } => {
                let p = u8::try_from(*precision).map_err(|_| {
                    ErrorCode::TableSchemaMismatch(format!("Invalid decimal precision {precision}"))
                })?;
                let s = u8::try_from(*scale).map_err(|_| {
                    ErrorCode::TableSchemaMismatch(format!("Invalid decimal scale {scale}"))
                })?;
                if p == 0 || p > 38 || s > p {
                    return Err(ErrorCode::TableSchemaMismatch(format!(
                        "Unsupported Iceberg decimal({precision}, {scale})"
                    )));
                }
                Ok(TableDataType::Decimal(DecimalDataType::Decimal128(
                    DecimalSize::new_unchecked(p, s),
                )))
            }
            PrimitiveType::Date => Ok(TableDataType::Date),
            PrimitiveType::Timestamp
            | PrimitiveType::Timestamptz
            | PrimitiveType::TimestampNs
            | PrimitiveType::TimestamptzNs => Ok(TableDataType::Timestamp),
            PrimitiveType::String => Ok(TableDataType::String),
            PrimitiveType::Uuid | PrimitiveType::Fixed(_) | PrimitiveType::Binary => {
                Ok(TableDataType::Binary)
            }
            PrimitiveType::Variant => Ok(TableDataType::Variant),
        },
        IcebergType::Struct(st) => {
            let mut names = Vec::with_capacity(st.fields().len());
            let mut types = Vec::with_capacity(st.fields().len());
            for child in st.fields() {
                let mut child_dt = iceberg_type_to_databend(child.field_type.as_ref())?;
                if !child.required && !child_dt.is_nullable() {
                    child_dt = TableDataType::Nullable(Box::new(child_dt));
                }
                names.push(child.name.clone());
                types.push(child_dt);
            }
            Ok(TableDataType::Tuple {
                fields_name: names,
                fields_type: types,
            })
        }
        IcebergType::List(list) => {
            let mut elem_dt = iceberg_type_to_databend(list.element_field.field_type.as_ref())?;
            if !list.element_field.required && !elem_dt.is_nullable() {
                elem_dt = TableDataType::Nullable(Box::new(elem_dt));
            }
            Ok(TableDataType::Array(Box::new(elem_dt)))
        }
        IcebergType::Map(map) => {
            let key_dt = iceberg_type_to_databend(map.key_field.field_type.as_ref())?;
            let mut val_dt = iceberg_type_to_databend(map.value_field.field_type.as_ref())?;
            if !map.value_field.required && !val_dt.is_nullable() {
                val_dt = TableDataType::Nullable(Box::new(val_dt));
            }
            Ok(TableDataType::Map(Box::new(TableDataType::Tuple {
                fields_name: vec![map.key_field.name.clone(), map.value_field.name.clone()],
                fields_type: vec![key_dt, val_dt],
            })))
        }
    }
}

/// Converts a Databend `TableSchema` directly into an Iceberg `Schema`, preserving `1-based`
/// field IDs and tuple-leaf spacing, mapping `TableDataType::Variant` -> `PrimitiveType::Variant`,
/// and attaching `initial-default` / `write-default` for constant SQL `DEFAULT` expressions.
pub fn databend_schema_to_iceberg_schema(schema: &TableSchema) -> Result<IcebergSchema> {
    let mut root_ids = Vec::with_capacity(schema.fields().len());
    let mut cursor: i32 = 1;
    for f in schema.fields() {
        let min_from_schema = i32::try_from(f.column_id)
            .ok()
            .and_then(|id| id.checked_add(1))
            .ok_or_else(|| {
                ErrorCode::TableSchemaMismatch(
                    "Iceberg schema exceeds maximum field ID".to_string(),
                )
            })?;
        let top_id = cursor.max(min_from_schema);
        root_ids.push(top_id);
        let span = i32::try_from(f.data_type.num_leaf_columns().max(1)).map_err(|_| {
            ErrorCode::TableSchemaMismatch("Iceberg schema exceeds maximum field ID".to_string())
        })?;
        cursor = top_id.checked_add(span).ok_or_else(|| {
            ErrorCode::TableSchemaMismatch("Iceberg schema exceeds maximum field ID".to_string())
        })?;
    }

    let mut next_field_id = cursor;
    let mut fields = Vec::with_capacity(schema.fields().len());
    for (f, top_field_id) in schema.fields().iter().zip(root_ids) {
        if f.computed_expr().is_some() || f.auto_increment_expr().is_some() {
            return Err(ErrorCode::TableEngineNotSupported(format!(
                "Iceberg does not support computed or AUTOINCREMENT column `{}`",
                f.name()
            )));
        }
        let default_scalar = match f.default_expr() {
            Some(expr_sql) => Some(evaluate_constant_default_sql(expr_sql, f.data_type())?),
            None => None,
        };
        let nested = build_databend_nested_field(
            &f.name,
            &f.data_type,
            !(f.is_nullable() || f.data_type.is_nullable()),
            top_field_id,
            &mut next_field_id,
            default_scalar.as_ref(),
        )?;
        fields.push(Arc::new(nested));
    }

    IcebergSchema::builder()
        .with_fields(fields)
        .build()
        .map_err(|e| ErrorCode::TableSchemaMismatch(format!("Invalid Iceberg schema: {e}")))
}

/// Builds an added `NestedFieldRef` for `ALTER TABLE ... ADD COLUMN` with optional Iceberg v3
/// `initial-default` and `write-default`.
pub fn build_added_v3_iceberg_field(
    field: &TableField,
    start_field_id: i32,
    default_scalar: Option<&Scalar>,
) -> Result<NestedFieldRef> {
    let mut next_field_id = start_field_id.checked_add(1).ok_or_else(|| {
        ErrorCode::TableSchemaMismatch("Iceberg schema exceeds maximum field ID".to_string())
    })?;
    let required = !(field.is_nullable() || field.data_type().is_nullable());
    let nested = build_databend_nested_field(
        field.name(),
        field.data_type(),
        required,
        start_field_id,
        &mut next_field_id,
        default_scalar,
    )?;
    Ok(Arc::new(nested))
}

fn allocate_nested_id(next_field_id: &mut i32) -> Result<i32> {
    let id = *next_field_id;
    *next_field_id = next_field_id.checked_add(1).ok_or_else(|| {
        ErrorCode::TableSchemaMismatch("Iceberg schema exceeds maximum field ID".to_string())
    })?;
    Ok(id)
}

fn build_databend_nested_field(
    name: &str,
    ty: &TableDataType,
    required: bool,
    field_id: i32,
    next_field_id: &mut i32,
    default_scalar: Option<&Scalar>,
) -> Result<NestedField> {
    let ice_ty = databend_type_to_iceberg(ty, next_field_id)?;
    let mut field = NestedField::new(field_id, name, ice_ty.clone(), required);
    if let Some(scalar) = default_scalar {
        if matches!(scalar, Scalar::Null) {
            if required {
                return Err(ErrorCode::BadArguments(format!(
                    "Required Iceberg column `{name}` cannot have NULL as DEFAULT"
                )));
            }
        } else {
            let lit = databend_scalar_to_iceberg_literal(scalar, &ice_ty)?.ok_or_else(|| {
                ErrorCode::TableEngineNotSupported(format!(
                    "Iceberg v3 does not support DEFAULT literal {scalar:?} for column `{name}` of type {ice_ty}"
                ))
            })?;
            lit.clone().try_into_json(&ice_ty).map_err(|e| {
                ErrorCode::TableEngineNotSupported(format!(
                    "Invalid Iceberg v3 JSON default literal for `{name}`: {e}"
                ))
            })?;
            field.initial_default = Some(lit.clone());
            field.write_default = Some(lit);
        }
    }
    Ok(field)
}

fn databend_type_to_iceberg(ty: &TableDataType, next_field_id: &mut i32) -> Result<IcebergType> {
    match ty {
        TableDataType::Nullable(inner) => databend_type_to_iceberg(inner, next_field_id),
        TableDataType::Boolean => Ok(IcebergType::Primitive(PrimitiveType::Boolean)),
        TableDataType::String => Ok(IcebergType::Primitive(PrimitiveType::String)),
        TableDataType::Binary => Ok(IcebergType::Primitive(PrimitiveType::Binary)),
        TableDataType::Date => Ok(IcebergType::Primitive(PrimitiveType::Date)),
        TableDataType::Timestamp | TableDataType::TimestampNtz => {
            Ok(IcebergType::Primitive(PrimitiveType::Timestamp))
        }
        TableDataType::TimestampTz => Ok(IcebergType::Primitive(PrimitiveType::Timestamptz)),
        TableDataType::Variant => Ok(IcebergType::Primitive(PrimitiveType::Variant)),
        TableDataType::Number(number) => match number {
            NumberDataType::Int8
            | NumberDataType::Int16
            | NumberDataType::Int32
            | NumberDataType::UInt8
            | NumberDataType::UInt16 => Ok(IcebergType::Primitive(PrimitiveType::Int)),
            NumberDataType::Int64 | NumberDataType::UInt32 => {
                Ok(IcebergType::Primitive(PrimitiveType::Long))
            }
            NumberDataType::UInt64 => Ok(IcebergType::Primitive(PrimitiveType::Decimal {
                precision: 20,
                scale: 0,
            })),
            NumberDataType::Float32 => Ok(IcebergType::Primitive(PrimitiveType::Float)),
            NumberDataType::Float64 => Ok(IcebergType::Primitive(PrimitiveType::Double)),
        },
        TableDataType::Decimal(decimal) => {
            let (precision, scale) = match decimal {
                DecimalDataType::Decimal64(size)
                | DecimalDataType::Decimal128(size)
                | DecimalDataType::Decimal256(size) => (size.precision(), size.scale()),
            };
            if precision > 38 {
                return Err(ErrorCode::TableEngineNotSupported(format!(
                    "Iceberg does not support DECIMAL({precision}, {scale}): the precision must not exceed 38"
                )));
            }
            Ok(IcebergType::Primitive(PrimitiveType::Decimal {
                precision: precision as u32,
                scale: scale as u32,
            }))
        }
        TableDataType::Array(inner) => {
            let elem_id = allocate_nested_id(next_field_id)?;
            let elem_ty = databend_type_to_iceberg(inner, next_field_id)?;
            let elem_field = NestedField::list_element(elem_id, elem_ty, !inner.is_nullable());
            Ok(IcebergType::List(ListType {
                element_field: Arc::new(elem_field),
            }))
        }
        TableDataType::Map(inner) => {
            let TableDataType::Tuple {
                fields_name: _,
                fields_type,
            } = inner.as_ref()
            else {
                return Err(ErrorCode::TableEngineNotSupported(
                    "Iceberg map type must have a key/value tuple".to_string(),
                ));
            };
            let key_id = allocate_nested_id(next_field_id)?;
            let key_ty = databend_type_to_iceberg(&fields_type[0], next_field_id)?;
            let val_id = allocate_nested_id(next_field_id)?;
            let val_ty = databend_type_to_iceberg(&fields_type[1], next_field_id)?;
            Ok(IcebergType::Map(MapType {
                key_field: Arc::new(NestedField::map_key_element(key_id, key_ty)),
                value_field: Arc::new(NestedField::map_value_element(
                    val_id,
                    val_ty,
                    !fields_type[1].is_nullable(),
                )),
            }))
        }
        TableDataType::Tuple {
            fields_name,
            fields_type,
        } => {
            let mut children = Vec::with_capacity(fields_name.len());
            for (child_name, child_dt) in fields_name.iter().zip(fields_type) {
                let child_id = allocate_nested_id(next_field_id)?;
                let child_ice = databend_type_to_iceberg(child_dt, next_field_id)?;
                children.push(Arc::new(NestedField::new(
                    child_id,
                    child_name,
                    child_ice,
                    !child_dt.is_nullable(),
                )));
            }
            Ok(IcebergType::Struct(StructType::new(children)))
        }
        other => Err(ErrorCode::TableEngineNotSupported(format!(
            "Iceberg does not support column type {other}"
        ))),
    }
}

/// Controls which physical Iceberg v3 row-lineage override columns are written into Parquet files.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IcebergLineageWriteMode {
    /// Standard `INSERT` / `CTAS` (no physical override columns; inherits `first_row_id` &
    /// `data_sequence_number` from manifest metadata).
    None,
    /// `UPDATE` / `MERGE` delta writes: preserves `_row_id` (`2147483540`), while updated rows get
    /// the new commit's `data_sequence_number` as `_last_updated_sequence_number`.
    RowIdOnly,
    /// `OPTIMIZE TABLE ... COMPACT` (`Operation::Replace`): preserves BOTH `_row_id` (`2147483540`)
    /// AND `_last_updated_sequence_number` (`2147483539`) of every surviving row.
    FullLineage,
}

/// Appends a trailing nullable `Int64` `_iceberg_row_id` slot to `schema` for Iceberg v3
/// `UPDATE` / `MERGE` writes so updated rows carry their existing row IDs into physical Parquet
/// field `2147483540` while newly inserted (`WHEN NOT MATCHED`) rows default to `NULL`.
pub fn append_iceberg_row_id_write_field(schema: &TableSchema) -> TableSchema {
    let mut fields = schema.fields().clone();
    fields.push(TableField::new_from_column_id(
        ICEBERG_ROW_ID_COL_NAME,
        TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int64))),
        schema.next_column_id,
    ));
    TableSchema {
        fields,
        metadata: schema.metadata.clone(),
        next_column_id: schema.next_column_id.saturating_add(1),
    }
}

/// Appends trailing nullable `Int64` `_iceberg_row_id` and `_last_updated_sequence_number` slots
/// to `schema` for Iceberg v3 compaction writes.
pub fn append_iceberg_full_lineage_write_fields(schema: &TableSchema) -> TableSchema {
    let with_row_id = append_iceberg_row_id_write_field(schema);
    let mut fields = with_row_id.fields;
    fields.push(TableField::new_from_column_id(
        LAST_UPDATED_SEQ_NUM_COL_NAME,
        TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int64))),
        with_row_id.next_column_id,
    ));
    TableSchema {
        fields,
        metadata: with_row_id.metadata,
        next_column_id: with_row_id.next_column_id.saturating_add(1),
    }
}

/// Converts an Iceberg `Schema` into the physical Parquet Arrow `Schema` used by Databend's
/// Parquet reader and writer, mapping `PrimitiveType::Variant` to `parquet_variant_struct_field`
/// (`Struct(metadata: Binary non-null, value: Binary non-null)` + `VariantType` extension).
pub fn iceberg_schema_to_parquet_arrow_schema(schema: &IcebergSchema) -> Result<ArrowSchema> {
    iceberg_schema_to_parquet_arrow_schema_with_mode(schema, IcebergLineageWriteMode::None)
}

/// Converts an Iceberg `Schema` into the physical Parquet Arrow `Schema` with the requested
/// [`IcebergLineageWriteMode`] override columns appended.
pub fn iceberg_schema_to_parquet_arrow_schema_with_mode(
    schema: &IcebergSchema,
    mode: IcebergLineageWriteMode,
) -> Result<ArrowSchema> {
    let mut fields = schema
        .as_struct()
        .fields()
        .iter()
        .map(|f| iceberg_field_to_parquet_arrow_field(f))
        .collect::<Result<Vec<_>>>()?;
    if matches!(
        mode,
        IcebergLineageWriteMode::RowIdOnly | IcebergLineageWriteMode::FullLineage
    ) {
        fields.push(
            ArrowField::new("_row_id", ArrowDataType::Int64, true).with_metadata(HashMap::from([
                (
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    ICEBERG_PHYSICAL_ROW_ID_FIELD_ID.to_string(),
                ),
            ])),
        );
    }
    if matches!(mode, IcebergLineageWriteMode::FullLineage) {
        fields.push(
            ArrowField::new("_last_updated_sequence_number", ArrowDataType::Int64, true)
                .with_metadata(HashMap::from([(
                    PARQUET_FIELD_ID_META_KEY.to_string(),
                    ICEBERG_PHYSICAL_LAST_UPDATED_SEQ_FIELD_ID.to_string(),
                )])),
        );
    }
    Ok(ArrowSchema::new(fields))
}

fn iceberg_field_to_parquet_arrow_field(field: &NestedField) -> Result<ArrowField> {
    let nullable = !field.required;
    if matches!(
        field.field_type.as_ref(),
        IcebergType::Primitive(PrimitiveType::Variant)
    ) {
        return Ok(parquet_variant_struct_field(
            &field.name,
            nullable,
            Some(field.id),
        ));
    }

    let arrow_ty = match field.field_type.as_ref() {
        IcebergType::Primitive(prim) => match prim {
            PrimitiveType::Boolean => ArrowDataType::Boolean,
            PrimitiveType::Int => ArrowDataType::Int32,
            PrimitiveType::Long => ArrowDataType::Int64,
            PrimitiveType::Float => ArrowDataType::Float32,
            PrimitiveType::Double => ArrowDataType::Float64,
            PrimitiveType::Decimal { precision, scale } => {
                ArrowDataType::Decimal128(*precision as u8, *scale as i8)
            }
            PrimitiveType::Date => ArrowDataType::Date32,
            PrimitiveType::Time => ArrowDataType::Time64(TimeUnit::Microsecond),
            PrimitiveType::Timestamp => ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
            PrimitiveType::Timestamptz => {
                ArrowDataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
            }
            PrimitiveType::TimestampNs => ArrowDataType::Timestamp(TimeUnit::Nanosecond, None),
            PrimitiveType::TimestamptzNs => {
                ArrowDataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
            }
            PrimitiveType::String => ArrowDataType::Utf8,
            PrimitiveType::Uuid => ArrowDataType::FixedSizeBinary(16),
            PrimitiveType::Fixed(len) => ArrowDataType::FixedSizeBinary(*len as i32),
            PrimitiveType::Binary => ArrowDataType::Binary,
            PrimitiveType::Variant => unreachable!("handled above"),
        },
        IcebergType::Struct(st) => {
            let children = st
                .fields()
                .iter()
                .map(|c| iceberg_field_to_parquet_arrow_field(c).map(Arc::new))
                .collect::<Result<Vec<_>>>()?;
            ArrowDataType::Struct(ArrowFields::from(children))
        }
        IcebergType::List(list) => {
            let elem = iceberg_field_to_parquet_arrow_field(&list.element_field)?;
            ArrowDataType::List(Arc::new(elem))
        }
        IcebergType::Map(map) => {
            let key = iceberg_field_to_parquet_arrow_field(&map.key_field)?;
            let val = iceberg_field_to_parquet_arrow_field(&map.value_field)?;
            let entries = ArrowField::new(
                "key_value",
                ArrowDataType::Struct(ArrowFields::from(vec![key, val])),
                false,
            );
            ArrowDataType::Map(Arc::new(entries), false)
        }
    };

    Ok(
        ArrowField::new(&field.name, arrow_ty, nullable).with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.to_string(),
            field.id.to_string(),
        )])),
    )
}

/// Evaluates a constant SQL default expression string (`"42"`, `"'active'"`, `"'2025-01-02'::DATE"`,
/// `"-5"`, etc.) to a Databend `Scalar` cast to `target_table_type`.
pub fn evaluate_constant_default_sql(
    expr_sql: &str,
    target_table_type: &TableDataType,
) -> Result<Scalar> {
    let tokens = tokenize_sql(expr_sql).map_err(|e| {
        ErrorCode::SemanticError(format!(
            "Failed to tokenize Iceberg column DEFAULT `{expr_sql}`: {e}"
        ))
    })?;
    let ast = parse_expr(&tokens, Dialect::default()).map_err(|e| {
        ErrorCode::SemanticError(format!(
            "Failed to parse Iceberg column DEFAULT `{expr_sql}`: {e}"
        ))
    })?;
    let expr = ast_to_const_expr(&ast)?;
    let target_dt = DataType::from(target_table_type);
    let casted = if expr.data_type() == &target_dt {
        expr
    } else {
        check_cast(None, false, expr, &target_dt, &BUILTIN_FUNCTIONS)?
    };
    let func_ctx = FunctionContext::default();
    let evaluator = Evaluator::new_constant(&func_ctx, &BUILTIN_FUNCTIONS);
    let val = evaluator.run(&casted)?;
    Ok(match val {
        Value::Scalar(scalar) => scalar,
        Value::Column(col) => col.index(0).map_or(Scalar::Null, |s| s.to_owned()),
    })
}

fn ast_to_const_expr(ast: &AstExpr) -> Result<Expr> {
    match ast {
        AstExpr::Literal { value: lit, .. } => {
            let (scalar, data_type) = match lit {
                AstLiteral::Null => (Scalar::Null, DataType::Null),
                AstLiteral::Boolean(b) => (Scalar::Boolean(*b), DataType::Boolean),
                AstLiteral::UInt64(u) => {
                    if let Ok(i) = i64::try_from(*u) {
                        (
                            Scalar::Number(NumberScalar::Int64(i)),
                            DataType::Number(NumberDataType::Int64),
                        )
                    } else {
                        (
                            Scalar::Number(NumberScalar::UInt64(*u)),
                            DataType::Number(NumberDataType::UInt64),
                        )
                    }
                }
                AstLiteral::Float64(f) => (
                    Scalar::Number(NumberScalar::Float64((*f).into())),
                    DataType::Number(NumberDataType::Float64),
                ),
                AstLiteral::Decimal256 {
                    value,
                    precision,
                    scale,
                } => {
                    if *precision == 0 || *precision > 76 || scale > precision {
                        return Err(ErrorCode::BadArguments(format!(
                            "Invalid DECIMAL({precision}, {scale}) literal in Iceberg column DEFAULT"
                        )));
                    }
                    let sz = DecimalSize::new_unchecked(*precision, *scale);
                    (
                        Scalar::Decimal(DecimalScalar::Decimal256(i256(*value), sz)),
                        DataType::Decimal(sz),
                    )
                }
                AstLiteral::String(s) => (Scalar::String(s.clone()), DataType::String),
                AstLiteral::Binary(b) => (Scalar::Binary(b.clone()), DataType::Binary),
            };
            Ok(Expr::Constant(Constant {
                span: None,
                scalar,
                data_type,
            }))
        }
        AstExpr::Cast {
            expr, target_type, ..
        } => {
            let inner = ast_to_const_expr(expr)?;
            let target_table_ty = resolve_ast_type_to_table_type(target_type)?;
            let dest = DataType::from(&target_table_ty);
            check_cast(None, false, inner, &dest, &BUILTIN_FUNCTIONS)
        }
        AstExpr::UnaryOp { op, expr, .. } => {
            let inner = ast_to_const_expr(expr)?;
            let fn_name = match op {
                databend_common_ast::ast::UnaryOperator::Plus => "plus",
                databend_common_ast::ast::UnaryOperator::Minus => "minus",
                databend_common_ast::ast::UnaryOperator::Not => "not",
                other => {
                    return Err(ErrorCode::TableEngineNotSupported(format!(
                        "Unsupported unary operator `{other:?}` in Iceberg column DEFAULT"
                    )));
                }
            };
            check_function(None, fn_name, &[], vec![inner], &BUILTIN_FUNCTIONS)
        }
        AstExpr::FunctionCall { func, .. }
            if !func.distinct
                && func.params.is_empty()
                && func.order_by.is_empty()
                && func.filter.is_none()
                && func.window.is_none()
                && func.lambda.is_none() =>
        {
            let fn_name = func.name.name.to_ascii_lowercase();
            let is_det = BUILTIN_FUNCTIONS
                .properties
                .get(&fn_name)
                .is_none_or(|p| p.is_deterministic());
            if !is_det {
                return Err(ErrorCode::TableEngineNotSupported(format!(
                    "Iceberg v3 column DEFAULT function `{fn_name}` must be deterministic"
                )));
            }
            let args = func
                .args
                .iter()
                .map(ast_to_const_expr)
                .collect::<Result<Vec<_>>>()?;
            check_function(None, &fn_name, &[], args, &BUILTIN_FUNCTIONS)
        }
        other => Err(ErrorCode::TableEngineNotSupported(format!(
            "Iceberg v3 column DEFAULT must be a deterministic constant literal, got `{other:#}`"
        ))),
    }
}

fn resolve_ast_type_to_table_type(
    ty: &databend_common_ast::ast::TypeName,
) -> Result<TableDataType> {
    use databend_common_ast::ast::TypeName as AstType;
    Ok(match ty {
        AstType::Boolean => TableDataType::Boolean,
        AstType::Int8 => TableDataType::Number(NumberDataType::Int8),
        AstType::Int16 => TableDataType::Number(NumberDataType::Int16),
        AstType::Int32 => TableDataType::Number(NumberDataType::Int32),
        AstType::Int64 => TableDataType::Number(NumberDataType::Int64),
        AstType::UInt8 => TableDataType::Number(NumberDataType::UInt8),
        AstType::UInt16 => TableDataType::Number(NumberDataType::UInt16),
        AstType::UInt32 => TableDataType::Number(NumberDataType::UInt32),
        AstType::UInt64 => TableDataType::Number(NumberDataType::UInt64),
        AstType::Float32 => TableDataType::Number(NumberDataType::Float32),
        AstType::Float64 => TableDataType::Number(NumberDataType::Float64),
        AstType::String => TableDataType::String,
        AstType::Binary => TableDataType::Binary,
        AstType::Date => TableDataType::Date,
        AstType::Timestamp => TableDataType::Timestamp,
        AstType::TimestampTz => TableDataType::TimestampTz,
        AstType::TimestampNtz => TableDataType::TimestampNtz,
        AstType::Variant => TableDataType::Variant,
        AstType::Decimal { precision, scale } => {
            if *precision == 0 || *precision > 38 || scale > precision {
                return Err(ErrorCode::BadArguments(format!(
                    "Unsupported Iceberg DECIMAL({precision}, {scale})"
                )));
            }
            TableDataType::Decimal(DecimalDataType::Decimal128(DecimalSize::new_unchecked(
                *precision, *scale,
            )))
        }
        AstType::Nullable(inner) => {
            TableDataType::Nullable(Box::new(resolve_ast_type_to_table_type(inner)?))
        }
        AstType::NotNull(inner) => resolve_ast_type_to_table_type(inner)?,
        other => {
            return Err(ErrorCode::TableEngineNotSupported(format!(
                "Unsupported cast target `{other}` in Iceberg column DEFAULT"
            )));
        }
    })
}

/// Converts a Databend `Scalar` into an Iceberg `Literal` matching `ice_ty` for v3
/// `initial-default` / `write-default`.
pub fn databend_scalar_to_iceberg_literal(
    scalar: &Scalar,
    ice_ty: &IcebergType,
) -> Result<Option<Literal>> {
    if matches!(scalar, Scalar::Null) {
        return Ok(None);
    }
    let IcebergType::Primitive(prim) = ice_ty else {
        return Ok(None);
    };
    let lit = match (prim, scalar) {
        (PrimitiveType::Boolean, Scalar::Boolean(v)) => Literal::bool(*v),
        (PrimitiveType::Int, Scalar::Number(n)) => {
            let v: i32 = match n {
                NumberScalar::Int8(i) => *i as i32,
                NumberScalar::Int16(i) => *i as i32,
                NumberScalar::Int32(i) => *i,
                NumberScalar::Int64(i) => i32::try_from(*i).ok().ok_or_else(|| {
                    ErrorCode::BadArguments("DEFAULT integer overflows 32-bit INT")
                })?,
                NumberScalar::UInt8(i) => *i as i32,
                NumberScalar::UInt16(i) => *i as i32,
                NumberScalar::UInt32(i) => i32::try_from(*i).ok().ok_or_else(|| {
                    ErrorCode::BadArguments("DEFAULT integer overflows 32-bit INT")
                })?,
                _ => return Ok(None),
            };
            Literal::int(v)
        }
        (PrimitiveType::Long, Scalar::Number(n)) => {
            let v: i64 = match n {
                NumberScalar::Int8(i) => *i as i64,
                NumberScalar::Int16(i) => *i as i64,
                NumberScalar::Int32(i) => *i as i64,
                NumberScalar::Int64(i) => *i,
                NumberScalar::UInt8(i) => *i as i64,
                NumberScalar::UInt16(i) => *i as i64,
                NumberScalar::UInt32(i) => *i as i64,
                NumberScalar::UInt64(i) => i64::try_from(*i).ok().ok_or_else(|| {
                    ErrorCode::BadArguments("DEFAULT integer overflows 64-bit BIGINT")
                })?,
                _ => return Ok(None),
            };
            Literal::long(v)
        }
        (PrimitiveType::Float, Scalar::Number(n)) => match n {
            NumberScalar::Float32(f) => Literal::float(f.0),
            NumberScalar::Float64(f) => Literal::float(f.0 as f32),
            _ => return Ok(None),
        },
        (PrimitiveType::Double, Scalar::Number(n)) => match n {
            NumberScalar::Float32(f) => Literal::double(f.0 as f64),
            NumberScalar::Float64(f) => Literal::double(f.0),
            _ => return Ok(None),
        },
        (PrimitiveType::Decimal { scale, .. }, Scalar::Decimal(dec)) => {
            let (raw, src_scale) = match dec {
                DecimalScalar::Decimal64(v, sz) => (*v as i128, sz.scale() as u32),
                DecimalScalar::Decimal128(v, sz) => (*v, sz.scale() as u32),
                DecimalScalar::Decimal256(v, sz) => {
                    let narrowed = i128::try_from(v.0).map_err(|_| {
                        ErrorCode::BadArguments("Decimal256 DEFAULT overflows 128-bit Decimal")
                    })?;
                    (narrowed, sz.scale() as u32)
                }
            };
            let scaled = if *scale >= src_scale {
                let factor = 10_i128.checked_pow(*scale - src_scale).ok_or_else(|| {
                    ErrorCode::BadArguments("Decimal DEFAULT scale conversion overflow")
                })?;
                raw.checked_mul(factor).ok_or_else(|| {
                    ErrorCode::BadArguments("Decimal DEFAULT scale conversion overflow")
                })?
            } else {
                let factor = 10_i128.checked_pow(src_scale - *scale).ok_or_else(|| {
                    ErrorCode::BadArguments("Decimal DEFAULT scale conversion overflow")
                })?;
                raw / factor
            };
            Literal::decimal(scaled)
        }
        (PrimitiveType::Date, Scalar::Date(d)) => Literal::date(*d),
        (PrimitiveType::Timestamp, Scalar::Timestamp(ts) | Scalar::TimestampNtz(ts)) => {
            Literal::timestamp(*ts)
        }
        (PrimitiveType::Timestamptz, Scalar::TimestampTz(ts)) => {
            Literal::timestamptz(ts.timestamp())
        }
        (PrimitiveType::TimestampNs, Scalar::Timestamp(ts) | Scalar::TimestampNtz(ts)) => {
            Literal::Primitive(PrimitiveLiteral::Long(ts.saturating_mul(1_000)))
        }
        (PrimitiveType::TimestamptzNs, Scalar::TimestampTz(ts)) => {
            Literal::Primitive(PrimitiveLiteral::Long(ts.timestamp().saturating_mul(1_000)))
        }
        (PrimitiveType::String, Scalar::String(s)) => Literal::string(s.as_str()),
        (PrimitiveType::Binary | PrimitiveType::Fixed(_), Scalar::Binary(b)) => {
            Literal::binary(b.clone())
        }
        _ => return Ok(None),
    };
    Ok(Some(lit))
}

/// Formats an Iceberg `write-default` `Literal` back into a session-independent Databend SQL
/// literal expression so `INSERT INTO tbl (subset_cols)` automatically populates `write-default`.
pub fn iceberg_literal_to_sql_default_expr(lit: &Literal, ty: &IcebergType) -> Option<String> {
    let (IcebergType::Primitive(prim), Literal::Primitive(p)) = (ty, lit) else {
        return None;
    };
    match (prim, p) {
        (PrimitiveType::Boolean, PrimitiveLiteral::Boolean(b)) => Some(b.to_string()),
        (PrimitiveType::Int, PrimitiveLiteral::Int(v)) => Some(v.to_string()),
        (PrimitiveType::Long, PrimitiveLiteral::Long(v)) => Some(v.to_string()),
        (PrimitiveType::Float, PrimitiveLiteral::Float(v)) if v.0.is_finite() => {
            Some(format!("CAST({} AS FLOAT)", v.0))
        }
        (PrimitiveType::Double, PrimitiveLiteral::Double(v)) if v.0.is_finite() => {
            Some(format!("CAST({} AS DOUBLE)", v.0))
        }
        (PrimitiveType::Decimal { precision, scale }, PrimitiveLiteral::Int128(v)) => {
            let sign = if *v < 0 { "-" } else { "" };
            let abs = v.unsigned_abs();
            if *scale == 0 {
                Some(format!("CAST('{sign}{abs}' AS DECIMAL({precision}, 0))"))
            } else {
                let factor = 10_u128.checked_pow(*scale)?;
                let whole = abs / factor;
                let frac = abs % factor;
                let width = *scale as usize;
                Some(format!(
                    "CAST('{sign}{whole}.{frac:0width$}' AS DECIMAL({precision}, {scale}))"
                ))
            }
        }
        (PrimitiveType::Date, PrimitiveLiteral::Int(days)) => {
            let dt = chrono::NaiveDate::from_num_days_from_ce_opt(days.checked_add(719_163)?)?;
            Some(format!("CAST('{}' AS DATE)", dt.format("%Y-%m-%d")))
        }
        (PrimitiveType::Time, PrimitiveLiteral::Long(us)) => Some(us.to_string()),
        (PrimitiveType::Timestamp | PrimitiveType::Timestamptz, PrimitiveLiteral::Long(us)) => {
            let dt = chrono::DateTime::from_timestamp_micros(*us)?;
            Some(format!(
                "CAST('{}' AS TIMESTAMP)",
                dt.format("%Y-%m-%dT%H:%M:%S%.6fZ")
            ))
        }
        (PrimitiveType::TimestampNs | PrimitiveType::TimestamptzNs, PrimitiveLiteral::Long(ns)) => {
            let dt = chrono::DateTime::from_timestamp_micros(ns.div_euclid(1_000))?;
            Some(format!(
                "CAST('{}' AS TIMESTAMP)",
                dt.format("%Y-%m-%dT%H:%M:%S%.6fZ")
            ))
        }
        (PrimitiveType::String, PrimitiveLiteral::String(s)) => {
            Some(QuotedString(s.as_str(), '\'').to_string())
        }
        (PrimitiveType::Uuid, PrimitiveLiteral::UInt128(u)) => {
            let hex_str = Uuid::from_u128(*u).simple().to_string();
            Some(format!("to_binary('{hex_str}', 'HEX')"))
        }
        (PrimitiveType::Binary | PrimitiveType::Fixed(_), PrimitiveLiteral::Binary(bytes)) => {
            let hex_str: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
            Some(format!("to_binary('{hex_str}', 'HEX')"))
        }
        _ => None,
    }
}

/// Collects 1-row Arrow `ArrayRef`s for all materializable `initial-default` fields in `metadata`,
/// alongside `unmaterializable_ids` (which must remain fail-closed in `non_null_fill_ids`).
pub fn collect_initial_default_arrays(
    metadata: &TableMetadata,
) -> (HashMap<i32, ArrayRef>, HashSet<i32>) {
    fn literal_to_single_row_array(lit: &Literal, ty: &IcebergType) -> Option<ArrayRef> {
        match (ty, lit) {
            (IcebergType::Primitive(prim), Literal::Primitive(p)) => match (prim, p) {
                (PrimitiveType::Boolean, PrimitiveLiteral::Boolean(v)) => {
                    Some(Arc::new(BooleanArray::from(vec![*v])))
                }
                (PrimitiveType::Int, PrimitiveLiteral::Int(v)) => {
                    Some(Arc::new(Int32Array::from(vec![*v])))
                }
                (PrimitiveType::Long, PrimitiveLiteral::Long(v)) => {
                    Some(Arc::new(Int64Array::from(vec![*v])))
                }
                (PrimitiveType::Float, PrimitiveLiteral::Float(v)) => {
                    Some(Arc::new(Float32Array::from(vec![v.0])))
                }
                (PrimitiveType::Double, PrimitiveLiteral::Double(v)) => {
                    Some(Arc::new(Float64Array::from(vec![v.0])))
                }
                (PrimitiveType::Decimal { precision, scale }, PrimitiveLiteral::Int128(v)) => {
                    let arr = Decimal128Array::from(vec![*v])
                        .with_precision_and_scale(*precision as u8, *scale as i8)
                        .ok()?;
                    Some(Arc::new(arr))
                }
                (PrimitiveType::Date, PrimitiveLiteral::Int(days)) => {
                    Some(Arc::new(Date32Array::from(vec![*days])))
                }
                (PrimitiveType::Time, PrimitiveLiteral::Long(us)) => {
                    Some(Arc::new(Time64MicrosecondArray::from(vec![*us])))
                }
                (PrimitiveType::Timestamp, PrimitiveLiteral::Long(us)) => {
                    Some(Arc::new(TimestampMicrosecondArray::from(vec![*us])))
                }
                (PrimitiveType::Timestamptz, PrimitiveLiteral::Long(us)) => Some(Arc::new(
                    TimestampMicrosecondArray::from(vec![*us]).with_timezone("UTC"),
                )),
                (PrimitiveType::TimestampNs, PrimitiveLiteral::Long(ns)) => {
                    Some(Arc::new(TimestampNanosecondArray::from(vec![*ns])))
                }
                (PrimitiveType::TimestamptzNs, PrimitiveLiteral::Long(ns)) => Some(Arc::new(
                    TimestampNanosecondArray::from(vec![*ns]).with_timezone("UTC"),
                )),
                (PrimitiveType::String, PrimitiveLiteral::String(s)) => {
                    Some(Arc::new(StringArray::from(vec![s.as_str()])))
                }
                (PrimitiveType::Binary, PrimitiveLiteral::Binary(b)) => {
                    Some(Arc::new(BinaryArray::from(vec![b.as_slice()])))
                }
                (PrimitiveType::Fixed(len), PrimitiveLiteral::Binary(b))
                    if b.len() == *len as usize =>
                {
                    let arr =
                        FixedSizeBinaryArray::try_from_iter(std::iter::once(b.as_slice())).ok()?;
                    Some(Arc::new(arr))
                }
                (PrimitiveType::Uuid, PrimitiveLiteral::UInt128(u)) => {
                    let bytes = Uuid::from_u128(*u).into_bytes();
                    let arr =
                        FixedSizeBinaryArray::try_from_iter(std::iter::once(bytes.as_slice()))
                            .ok()?;
                    Some(Arc::new(arr))
                }
                _ => None,
            },
            (IcebergType::Struct(st), Literal::Struct(s))
                if st.fields().len() == s.fields().len() =>
            {
                let mut arrow_fields = Vec::with_capacity(st.fields().len());
                let mut cols = Vec::with_capacity(st.fields().len());
                for (child_f, child_val) in st.fields().iter().zip(s.fields().iter()) {
                    let arrow_child = iceberg_field_to_parquet_arrow_field(child_f).ok()?;
                    let col = match child_val {
                        Some(v) => literal_to_single_row_array(v, child_f.field_type.as_ref())?,
                        None if !child_f.required => new_null_array(arrow_child.data_type(), 1),
                        None => return None,
                    };
                    arrow_fields.push(arrow_child);
                    cols.push(col);
                }
                let sa = StructArray::try_new(ArrowFields::from(arrow_fields), cols, None).ok()?;
                Some(Arc::new(sa))
            }
            _ => None,
        }
    }

    fn visit_fields(
        fields: &[NestedFieldRef],
        defaults: &mut HashMap<i32, ArrayRef>,
        unmaterializable: &mut HashSet<i32>,
    ) {
        for field in fields {
            if let Some(lit) = &field.initial_default {
                match literal_to_single_row_array(lit, field.field_type.as_ref()) {
                    Some(arr) => {
                        unmaterializable.remove(&field.id);
                        defaults.insert(field.id, arr);
                    }
                    None => {
                        if !defaults.contains_key(&field.id) {
                            unmaterializable.insert(field.id);
                        }
                    }
                }
            }
            match field.field_type.as_ref() {
                IcebergType::Struct(st) => visit_fields(st.fields(), defaults, unmaterializable),
                IcebergType::List(list) => visit_fields(
                    std::slice::from_ref(&list.element_field),
                    defaults,
                    unmaterializable,
                ),
                IcebergType::Map(map) => {
                    visit_fields(
                        std::slice::from_ref(&map.key_field),
                        defaults,
                        unmaterializable,
                    );
                    visit_fields(
                        std::slice::from_ref(&map.value_field),
                        defaults,
                        unmaterializable,
                    );
                }
                IcebergType::Primitive(_) => {}
            }
        }
    }

    let mut defaults = HashMap::new();
    let mut unmaterializable = HashSet::new();
    for schema in metadata.schemas_iter() {
        visit_fields(
            schema.as_struct().fields(),
            &mut defaults,
            &mut unmaterializable,
        );
    }
    // Current schema takes final precedence for active fields.
    visit_fields(
        metadata.current_schema().as_struct().fields(),
        &mut defaults,
        &mut unmaterializable,
    );
    (defaults, unmaterializable)
}

/// Resolves per-entry `(first_row_id, data_sequence_number)` across all entries of a `ManifestFile`
/// following the Apache Iceberg Format Version 3 manifest inheritance specification:
/// - `data_sequence_number`: `entry.sequence_number().unwrap_or(manifest_file.sequence_number)`.
/// - `first_row_id`:
///   - Any non-deleted entry (`ManifestStatus::Added` or `ManifestStatus::Existing`) with
///     `data_file.first_row_id() == None` inherits the running `manifest_file.first_row_id` and
///     advances it by `data_file.record_count()` (including pre-v3 `Existing` entries in manifests
///     assigned a `first_row_id` upon upgrading to v3).
///   - Any non-deleted entry with explicit `data_file.first_row_id()` uses that explicit value
///     without consuming from the running counter.
///   - `ManifestStatus::Deleted` entries return `None`.
pub fn resolve_manifest_entries_lineage(
    manifest_file: &ManifestFile,
    entries: &[ManifestEntryRef],
) -> Vec<Option<(Option<i64>, i64)>> {
    let mut running_first_row_id = manifest_file
        .first_row_id
        .and_then(|v| i64::try_from(v).ok());
    let mut out = Vec::with_capacity(entries.len());

    for entry in entries {
        if entry.status() == ManifestStatus::Deleted {
            out.push(None);
            continue;
        }
        let data_seq = entry
            .sequence_number()
            .unwrap_or(manifest_file.sequence_number);
        let first_row_id = match entry.data_file().first_row_id() {
            Some(explicit) => Some(explicit),
            None => {
                if let Some(cur) = running_first_row_id {
                    let count = i64::try_from(entry.data_file().record_count()).unwrap_or(0);
                    running_first_row_id = cur.checked_add(count);
                    Some(cur)
                } else {
                    None
                }
            }
        };
        out.push(Some((first_row_id, data_seq)));
    }
    out
}

#[cfg(test)]
mod tests {
    use iceberg::spec::DataContentType;
    use iceberg::spec::DataFileBuilder;
    use iceberg::spec::DataFileFormat;
    use iceberg::spec::ManifestContentType;
    use iceberg::spec::ManifestEntry;
    use iceberg::spec::PartitionSpec;
    use iceberg::spec::SortOrder;
    use iceberg::spec::Struct;
    use iceberg::spec::TableMetadataBuilder;

    use super::*;

    #[test]
    fn test_resolve_create_format_version_auto_promotes_variant_and_defaults_and_guards_v2() {
        let plain_schema =
            databend_schema_to_iceberg_schema(&TableSchema::new(vec![TableField::new(
                "id",
                TableDataType::Number(NumberDataType::Int64),
            )]))
            .unwrap();
        let mut props = HashMap::new();
        assert_eq!(
            resolve_create_format_version(&mut props, &plain_schema, false).unwrap(),
            FormatVersion::V2
        );

        let variant_schema = databend_schema_to_iceberg_schema(&TableSchema::new(vec![
            TableField::new("id", TableDataType::Number(NumberDataType::Int64)),
            TableField::new("payload", TableDataType::Variant),
        ]))
        .unwrap();
        assert!(schema_requires_v3(&variant_schema));
        let mut auto_props = HashMap::new();
        assert_eq!(
            resolve_create_format_version(&mut auto_props, &variant_schema, true).unwrap(),
            FormatVersion::V3
        );
        assert_eq!(
            auto_props.get(FORMAT_VERSION_PROP).map(String::as_str),
            Some("3")
        );

        let mut glue_props = HashMap::from([(FORMAT_VERSION_PROP.to_string(), "3".to_string())]);
        assert_eq!(
            resolve_create_format_version(&mut glue_props, &plain_schema, false).unwrap(),
            FormatVersion::V3
        );
        assert!(!glue_props.contains_key(FORMAT_VERSION_PROP));

        // Explicit v2 with VARIANT must fail closed.
        let mut bad_v2 = HashMap::from([(FORMAT_VERSION_PROP.to_string(), "2".to_string())]);
        assert!(resolve_create_format_version(&mut bad_v2, &variant_schema, false).is_err());
    }

    #[test]
    fn test_v3_schema_variant_and_column_defaults_roundtrip_and_materialize() {
        let mut status_field = TableField::new("status", TableDataType::String);
        status_field.default_expr = Some("'active'".to_string());
        let mut count_field = TableField::new("cnt", TableDataType::Number(NumberDataType::Int32));
        count_field.default_expr = Some("42".to_string());

        let db_schema = TableSchema::new(vec![
            TableField::new("id", TableDataType::Number(NumberDataType::Int64)),
            TableField::new(
                "payload",
                TableDataType::Nullable(Box::new(TableDataType::Variant)),
            ),
            status_field,
            count_field,
        ]);
        let ice_schema = databend_schema_to_iceberg_schema(&db_schema).unwrap();
        assert!(schema_requires_v3(&ice_schema));
        assert_eq!(
            ice_schema
                .field_by_name("payload")
                .unwrap()
                .field_type
                .as_ref(),
            &IcebergType::Primitive(PrimitiveType::Variant)
        );
        assert_eq!(
            ice_schema.field_by_name("status").unwrap().initial_default,
            Some(Literal::string("active"))
        );
        assert_eq!(
            ice_schema.field_by_name("cnt").unwrap().write_default,
            Some(Literal::int(42))
        );

        let roundtripped = iceberg_schema_to_databend_fields(&ice_schema).unwrap();
        assert_eq!(
            roundtripped[1].data_type,
            TableDataType::Nullable(Box::new(TableDataType::Variant))
        );
        assert_eq!(roundtripped[2].default_expr.as_deref(), Some("'active'"));
        assert_eq!(roundtripped[3].default_expr.as_deref(), Some("42"));

        let map_and_tstz_schema = IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::optional(
                    1,
                    "mp",
                    IcebergType::Map(MapType {
                        key_field: Arc::new(NestedField::map_key_element(
                            2,
                            IcebergType::Primitive(PrimitiveType::String),
                        )),
                        value_field: Arc::new(NestedField::map_value_element(
                            3,
                            IcebergType::Primitive(PrimitiveType::Long),
                            false,
                        )),
                    }),
                )
                .into(),
                NestedField::required(
                    4,
                    "ts_ns",
                    IcebergType::Primitive(PrimitiveType::TimestamptzNs),
                )
                .into(),
            ])
            .build()
            .unwrap();
        let converted_extra = iceberg_schema_to_databend_fields(&map_and_tstz_schema).unwrap();
        assert_eq!(
            converted_extra[0].data_type.remove_nullable(),
            TableDataType::Map(Box::new(TableDataType::Tuple {
                fields_name: vec!["key".to_string(), "value".to_string()],
                fields_type: vec![
                    TableDataType::String,
                    TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int64))),
                ],
            }))
        );
        assert_eq!(converted_extra[1].data_type, TableDataType::Timestamp);

        let meta = TableMetadataBuilder::new(
            ice_schema,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "s3://b/wh/t".to_string(),
            FormatVersion::V3,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        let (defaults, unmaterializable) = collect_initial_default_arrays(&meta);
        assert!(unmaterializable.is_empty());
        assert_eq!(defaults.len(), 2);
        let status_arr = defaults[&3].as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(status_arr.value(0), "active");
        let cnt_arr = defaults[&4].as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(cnt_arr.value(0), 42);
    }

    #[test]
    fn test_resolve_manifest_entries_lineage_assigns_running_row_ids_only_to_added_entries() {
        let mk_file = |path: &str, rows: u64, explicit_first: Option<i64>| {
            let mut b = DataFileBuilder::default();
            b.content(DataContentType::Data)
                .file_path(path.to_string())
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(1024)
                .record_count(rows)
                .partition(Struct::empty())
                .partition_spec_id(0);
            if let Some(fid) = explicit_first {
                b.first_row_id(Some(fid));
            }
            b.build().unwrap()
        };

        let mf = ManifestFile {
            manifest_path: "s3://b/m0.avro".to_string(),
            manifest_length: 512,
            partition_spec_id: 0,
            content: ManifestContentType::Data,
            sequence_number: 5,
            min_sequence_number: 2,
            added_snapshot_id: 100,
            added_files_count: Some(2),
            existing_files_count: Some(1),
            deleted_files_count: Some(1),
            added_rows_count: Some(150),
            existing_rows_count: Some(20),
            deleted_rows_count: Some(10),
            partitions: None,
            key_metadata: None,
            first_row_id: Some(1000),
        };

        let entries: Vec<ManifestEntryRef> = vec![
            // Pre-v3 Existing entry without explicit first_row_id -> inherits 1000, advances counter to 1010.
            Arc::new(
                ManifestEntry::builder()
                    .status(ManifestStatus::Existing)
                    .sequence_number(1)
                    .file_sequence_number(1)
                    .data_file(mk_file("s3://b/f_legacy_existing.parquet", 10, None))
                    .build(),
            ),
            // Added entry without explicit first_row_id -> inherits 1010, advances counter to 1110.
            Arc::new(
                ManifestEntry::builder()
                    .status(ManifestStatus::Added)
                    .data_file(mk_file("s3://b/f1.parquet", 100, None))
                    .build(),
            ),
            // Existing entry with explicit first_row_id=50 & seq=2 -> keeps (50, 2), counter stays 1110.
            Arc::new(
                ManifestEntry::builder()
                    .status(ManifestStatus::Existing)
                    .sequence_number(2)
                    .file_sequence_number(2)
                    .data_file(mk_file("s3://b/f_old.parquet", 20, Some(50)))
                    .build(),
            ),
            // Deleted entry -> None, counter stays 1110.
            Arc::new(
                ManifestEntry::builder()
                    .status(ManifestStatus::Deleted)
                    .sequence_number(1)
                    .file_sequence_number(1)
                    .data_file(mk_file("s3://b/f_del.parquet", 10, Some(10)))
                    .build(),
            ),
            // Second Added entry without explicit first_row_id -> inherits 1110, seq=5.
            Arc::new(
                ManifestEntry::builder()
                    .status(ManifestStatus::Added)
                    .data_file(mk_file("s3://b/f2.parquet", 50, None))
                    .build(),
            ),
        ];

        let resolved = resolve_manifest_entries_lineage(&mf, &entries);
        assert_eq!(resolved, vec![
            Some((Some(1000), 1)),
            Some((Some(1010), 5)),
            Some((Some(50), 2)),
            None,
            Some((Some(1110), 5)),
        ]);
    }

    #[test]
    fn test_v3_write_defaults_escape_backslashes_and_cover_timestamptz_time_uuid() {
        let tricky = "C:\\new\\tab\\07\\x41\\u0041'quote\"\nline2\t\0end";
        let str_sql = iceberg_literal_to_sql_default_expr(
            &Literal::string(tricky),
            &IcebergType::Primitive(PrimitiveType::String),
        )
        .unwrap();
        assert_eq!(
            evaluate_constant_default_sql(&str_sql, &TableDataType::String).unwrap(),
            Scalar::String(tricky.to_string())
        );

        let uuid_val = Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
        let mut f_tstz = NestedField::required(
            1,
            "ts_tz",
            IcebergType::Primitive(PrimitiveType::Timestamptz),
        );
        f_tstz.write_default = Some(Literal::timestamptz(0));
        let mut f_tstz_ns = NestedField::required(
            2,
            "ts_tz_ns",
            IcebergType::Primitive(PrimitiveType::TimestamptzNs),
        );
        f_tstz_ns.write_default = Some(Literal::Primitive(PrimitiveLiteral::Long(
            1_700_000_000_123_456_789,
        )));
        let mut f_time =
            NestedField::required(3, "tm", IcebergType::Primitive(PrimitiveType::Time));
        f_time.write_default = Some(Literal::Primitive(PrimitiveLiteral::Long(3_600_000_000)));
        let mut f_uuid =
            NestedField::required(4, "uid", IcebergType::Primitive(PrimitiveType::Uuid));
        f_uuid.write_default = Some(Literal::Primitive(PrimitiveLiteral::UInt128(
            uuid_val.as_u128(),
        )));

        let ice_schema = IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                Arc::new(f_tstz),
                Arc::new(f_tstz_ns),
                Arc::new(f_time),
                Arc::new(f_uuid),
            ])
            .build()
            .unwrap();

        let fields = iceberg_schema_to_databend_fields(&ice_schema).unwrap();
        // Verify evaluation under a non-UTC session timezone (`Asia/Shanghai`, UTC+8) preserves
        // exact Iceberg microsecond instants without shifting by 8 hours.
        let eval_under_tz = |expr_sql: &str, target: &TableDataType, tz_name: &str| -> Scalar {
            let tokens = tokenize_sql(expr_sql).unwrap();
            let ast = parse_expr(&tokens, Dialect::default()).unwrap();
            let expr = ast_to_const_expr(&ast).unwrap();
            let target_dt = DataType::from(target);
            let casted = if expr.data_type() == &target_dt {
                expr
            } else {
                check_cast(None, false, expr, &target_dt, &BUILTIN_FUNCTIONS).unwrap()
            };
            let func_ctx = FunctionContext {
                tz: tz_name.parse().unwrap(),
                ..Default::default()
            };
            let evaluator = Evaluator::new_constant(&func_ctx, &BUILTIN_FUNCTIONS);
            match evaluator.run(&casted).unwrap() {
                Value::Scalar(s) => s,
                Value::Column(c) => c.index(0).unwrap().to_owned(),
            }
        };
        assert_eq!(
            eval_under_tz(
                fields[0].default_expr().unwrap(),
                &TableDataType::Timestamp,
                "Asia/Shanghai"
            ),
            Scalar::Timestamp(0)
        );
        assert_eq!(
            eval_under_tz(
                fields[1].default_expr().unwrap(),
                &TableDataType::Timestamp,
                "Asia/Shanghai"
            ),
            Scalar::Timestamp(1_700_000_000_123_456)
        );
        assert_eq!(
            evaluate_constant_default_sql(
                fields[2].default_expr().unwrap(),
                &TableDataType::Number(NumberDataType::Int64)
            )
            .unwrap(),
            Scalar::Number(NumberScalar::Int64(3_600_000_000))
        );
        assert_eq!(
            evaluate_constant_default_sql(
                fields[3].default_expr().unwrap(),
                &TableDataType::Binary
            )
            .unwrap(),
            Scalar::Binary(uuid_val.as_bytes().to_vec())
        );

        let arrow_with_lineage = iceberg_schema_to_parquet_arrow_schema_with_mode(
            &ice_schema,
            IcebergLineageWriteMode::RowIdOnly,
        )
        .unwrap();
        let last = arrow_with_lineage.fields().last().unwrap();
        assert_eq!(last.name(), "_row_id");
        assert_eq!(
            last.metadata().get(PARQUET_FIELD_ID_META_KEY),
            Some(&ICEBERG_PHYSICAL_ROW_ID_FIELD_ID.to_string())
        );
    }
}
