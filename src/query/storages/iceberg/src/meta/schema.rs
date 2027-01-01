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

//! Conversion between Databend `TableSchema` / `PARTITION BY` DDL definitions, Apache Iceberg
//! v2/v3 schemas (strictly positive 1-based field IDs), partition specs (`identity`, `year`,
//! `month`, `day`, `hour`, `bucket`, `truncate` with `1000+` partition field IDs), and physical
//! Parquet Arrow schemas (including `LogicalType::Variant` and v3 row-lineage override columns).

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field as ArrowField;
use arrow_schema::Fields as ArrowFields;
use arrow_schema::Schema as ArrowSchema;
use arrow_schema::TimeUnit;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::types::DecimalDataType;
use databend_common_expression::types::DecimalSize;
use databend_common_expression::types::NumberDataType;
use databend_common_meta_app::schema::CreateTableReq;
use databend_common_meta_app::schema::TablePartition;
use databend_common_storages_parquet::ICEBERG_PHYSICAL_LAST_UPDATED_SEQ_FIELD_ID;
use databend_common_storages_parquet::ICEBERG_PHYSICAL_ROW_ID_FIELD_ID;
use databend_common_storages_parquet::parquet_variant_struct_field;
use iceberg::TableCreation;
use iceberg::spec::FormatVersion;
use iceberg::spec::ListType;
use iceberg::spec::MapType;
use iceberg::spec::NestedField;
use iceberg::spec::NestedFieldRef;
use iceberg::spec::PartitionSpec;
use iceberg::spec::PrimitiveType;
use iceberg::spec::Schema as IcebergSchema;
use iceberg::spec::StructType;
use iceberg::spec::Transform;
use iceberg::spec::Type as IcebergType;
use iceberg::spec::UnboundPartitionField;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

use super::defaults::databend_scalar_to_iceberg_literal;
use super::defaults::evaluate_constant_default_sql;
use super::defaults::iceberg_literal_to_sql_default_expr;
use super::lineage::IcebergLineageWriteMode;
use super::sort_order::extract_sort_order_property;

pub(crate) fn get_table_schema(table: &iceberg::table::Table) -> Result<TableSchema> {
    let meta = table.metadata();
    let fields = iceberg_schema_to_databend_fields(meta.current_schema().as_ref())?;
    let max_field_id = fields.iter().map(|f| f.column_id).max().unwrap_or(0);
    let last_col_id = u32::try_from(meta.last_column_id()).unwrap_or(0);
    let next_column_id = max_field_id.max(last_col_id).saturating_add(1);
    Ok(TableSchema {
        fields,
        metadata: BTreeMap::new(),
        next_column_id,
    })
}

pub(crate) fn convert_table_schema(
    schema: &TableSchema,
    db_name: &str,
    table_name: &str,
) -> Result<IcebergSchema> {
    databend_schema_to_iceberg_schema(schema).map_err(|err| match err.code() {
        ErrorCode::TABLE_ENGINE_NOT_SUPPORTED
        | ErrorCode::BAD_ARGUMENTS
        | ErrorCode::SEMANTIC_ERROR => err,
        _ => ErrorCode::Internal(format!(
            "Iceberg create table {db_name}.{table_name} failed: {err}"
        )),
    })
}

pub(crate) fn build_table_creation_option(
    req: &CreateTableReq,
    mut properties: HashMap<String, String>,
    schema: IcebergSchema,
    format_version: FormatVersion,
) -> Result<TableCreation> {
    let sort_order =
        extract_sort_order_property(&mut properties, &schema)?.filter(|o| !o.is_unsorted());
    let builder = TableCreation::builder()
        .name(req.table_name().to_string())
        .format_version(format_version)
        .properties(properties)
        .sort_order_opt(sort_order)
        .schema(schema.clone());

    if let Some(ref partition) = req.table_partition {
        match partition {
            TablePartition::Identity { columns } => {
                let spec = build_partition_spec(columns, &req.table_meta.schema, &schema)?;
                Ok(builder.partition_spec(spec).build())
            }
        }
    } else {
        Ok(builder.build())
    }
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

/// Converts an Iceberg `Schema` into the physical Parquet Arrow `Schema` used by Databend's
/// Parquet reader and writer, mapping `PrimitiveType::Variant` to `parquet_variant_struct_field`.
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

pub(super) fn iceberg_field_to_parquet_arrow_field(field: &NestedField) -> Result<ArrowField> {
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

fn parse_partition_spec_item<'a>(
    raw: &'a str,
    req_schema: &TableSchema,
) -> Result<(&'a str, Transform, String)> {
    if req_schema.field_with_name(raw).is_ok() {
        return Ok((raw, Transform::Identity, raw.to_string()));
    }

    if let Some((fn_raw, rest)) = raw.split_once('(')
        && let Some(inner) = rest.strip_suffix(')')
    {
        let fn_name = fn_raw.trim().to_ascii_lowercase();
        match fn_name.as_str() {
            "year" | "years" => {
                let col = inner.trim();
                return Ok((col, Transform::Year, format!("{col}_year")));
            }
            "month" | "months" => {
                let col = inner.trim();
                return Ok((col, Transform::Month, format!("{col}_month")));
            }
            "day" | "days" => {
                let col = inner.trim();
                return Ok((col, Transform::Day, format!("{col}_day")));
            }
            "hour" | "hours" => {
                let col = inner.trim();
                return Ok((col, Transform::Hour, format!("{col}_hour")));
            }
            "bucket" => {
                let Some((num_str, col_raw)) = inner.split_once(',') else {
                    return Err(ErrorCode::BadArguments(format!(
                        "Invalid Iceberg bucket partition `{raw}`: expected bucket(N, column)"
                    )));
                };
                let n = num_str.trim().parse::<u32>().map_err(|_| {
                    ErrorCode::BadArguments(format!(
                        "Invalid Iceberg bucket count in `{raw}`: expected positive u32"
                    ))
                })?;
                if n == 0 {
                    return Err(ErrorCode::BadArguments(
                        "Iceberg bucket count must be >= 1".to_string(),
                    ));
                }
                let col = col_raw.trim();
                return Ok((col, Transform::Bucket(n), format!("{col}_bucket")));
            }
            "truncate" => {
                let Some((width_str, col_raw)) = inner.split_once(',') else {
                    return Err(ErrorCode::BadArguments(format!(
                        "Invalid Iceberg truncate partition `{raw}`: expected truncate(W, column)"
                    )));
                };
                let w = width_str.trim().parse::<u32>().map_err(|_| {
                    ErrorCode::BadArguments(format!(
                        "Invalid Iceberg truncate width in `{raw}`: expected positive u32"
                    ))
                })?;
                if w == 0 {
                    return Err(ErrorCode::BadArguments(
                        "Iceberg truncate width must be >= 1".to_string(),
                    ));
                }
                let col = col_raw.trim();
                return Ok((col, Transform::Truncate(w), format!("{col}_trunc")));
            }
            "identity" => {
                let col = inner.trim();
                return Ok((col, Transform::Identity, col.to_string()));
            }
            _ => {
                return Err(ErrorCode::BadArguments(format!(
                    "Unsupported Iceberg partition transform `{raw}`"
                )));
            }
        }
    }

    Ok((raw, Transform::Identity, raw.to_string()))
}

fn validate_partition_transform_type(
    col: &str,
    ty: &TableDataType,
    transform: Transform,
) -> Result<()> {
    let base = ty.remove_nullable();
    let is_int = matches!(
        base,
        TableDataType::Number(
            NumberDataType::Int8
                | NumberDataType::Int16
                | NumberDataType::Int32
                | NumberDataType::Int64
                | NumberDataType::UInt8
                | NumberDataType::UInt16
                | NumberDataType::UInt32
                | NumberDataType::UInt64
        )
    );
    let is_decimal = matches!(base, TableDataType::Decimal(_));
    let is_date = matches!(base, TableDataType::Date);
    let is_timestamp = matches!(
        base,
        TableDataType::Timestamp | TableDataType::TimestampTz | TableDataType::TimestampNtz
    );
    let is_string = matches!(base, TableDataType::String);
    let is_binary = matches!(base, TableDataType::Binary);
    let is_string_or_binary = is_string || is_binary;
    let is_bool = matches!(base, TableDataType::Boolean);

    let valid = match transform {
        Transform::Identity => is_bool || is_int || is_decimal || is_date || is_string_or_binary,
        Transform::Year | Transform::Month | Transform::Day => is_date || is_timestamp,
        Transform::Hour => is_timestamp,
        Transform::Bucket(_) => {
            is_int || is_decimal || is_date || is_timestamp || is_string_or_binary
        }
        Transform::Truncate(_) => is_int || is_decimal || is_string,
        Transform::Void => true,
        _ => false,
    };

    if !valid {
        return Err(ErrorCode::TableOptionInvalid(format!(
            "Iceberg partition transform `{transform}` cannot be applied to column `{col}` of type {ty}"
        )));
    }
    Ok(())
}

pub(crate) fn build_partition_spec(
    items: &[String],
    req_schema: &TableSchema,
    ice_schema: &IcebergSchema,
) -> Result<PartitionSpec> {
    let mut fields = Vec::with_capacity(items.len());
    let mut used_names = HashSet::with_capacity(items.len());

    for raw in items {
        let (col, transform, base_name) = parse_partition_spec_item(raw, req_schema)?;
        let origin_ty = &req_schema.field_with_name(col)?.data_type;
        validate_partition_transform_type(col, origin_ty, transform)?;

        let Some(field) = ice_schema.field_by_name(col) else {
            return Err(ErrorCode::Internal(format!(
                "Cannot find partition source field '{col}' in Iceberg schema"
            )));
        };

        let mut field_name = base_name.clone();
        let mut suffix = 2usize;
        while !used_names.insert(field_name.clone()) {
            field_name = format!("{base_name}_{suffix}");
            suffix += 1;
        }

        fields.push(UnboundPartitionField {
            source_id: field.id,
            name: field_name,
            field_id: None,
            transform,
        });
    }

    PartitionSpec::builder(ice_schema.clone())
        .with_spec_id(1)
        .add_unbound_fields(fields)
        .map_err(|err| {
            ErrorCode::TableOptionInvalid(format!("Invalid Iceberg partition spec: {err}"))
        })?
        .build()
        .map_err(|err| {
            ErrorCode::TableOptionInvalid(format!("Failed to build Iceberg partition spec: {err}"))
        })
}

#[cfg(test)]
mod tests {
    use iceberg::spec::Literal;

    use super::*;

    fn convert(fields: Vec<TableField>) -> IcebergSchema {
        convert_table_schema(&TableSchema::new(fields), "db", "t").unwrap()
    }

    #[test]
    fn test_decimal_and_nested_schema_conversion_and_field_id_spacing() {
        for (decimal, precision, scale) in [
            (
                DecimalDataType::Decimal64(DecimalSize::new_unchecked(10, 2)),
                10,
                2,
            ),
            (
                DecimalDataType::Decimal128(DecimalSize::new_unchecked(20, 4)),
                20,
                4,
            ),
            (
                DecimalDataType::Decimal256(DecimalSize::new_unchecked(38, 6)),
                38,
                6,
            ),
        ] {
            let schema = convert(vec![TableField::new("x", TableDataType::Decimal(decimal))]);
            assert_eq!(
                schema.field_by_name("x").unwrap().field_type.as_ref(),
                &IcebergType::Primitive(PrimitiveType::Decimal { precision, scale })
            );
        }

        let over_38 = TableSchema::new(vec![TableField::new(
            "x",
            TableDataType::Decimal(DecimalDataType::Decimal256(DecimalSize::new_unchecked(
                39, 2,
            ))),
        )]);
        assert!(convert_table_schema(&over_38, "db", "t").is_err());

        let nested = convert(vec![
            TableField::new("st", TableDataType::Tuple {
                fields_name: vec!["a".to_string(), "b".to_string()],
                fields_type: vec![
                    TableDataType::Number(NumberDataType::Int32),
                    TableDataType::Nullable(Box::new(TableDataType::String)),
                ],
            }),
            TableField::new(
                "tail",
                TableDataType::Array(Box::new(TableDataType::Variant)),
            ),
        ]);
        assert_eq!(nested.field_by_name("st").unwrap().id, 1);
        assert_eq!(nested.field_by_name("tail").unwrap().id, 3);
    }

    #[test]
    fn test_v3_variant_defaults_and_lineage_arrow_schema_roundtrip() {
        let mut status_field = TableField::new("status", TableDataType::String);
        status_field.default_expr = Some("'active'".to_string());
        let db_schema = TableSchema::new(vec![
            TableField::new("id", TableDataType::Number(NumberDataType::Int64)),
            TableField::new(
                "payload",
                TableDataType::Nullable(Box::new(TableDataType::Variant)),
            ),
            status_field,
        ]);
        let ice_schema = databend_schema_to_iceberg_schema(&db_schema).unwrap();
        assert_eq!(
            ice_schema.field_by_name("status").unwrap().initial_default,
            Some(Literal::string("active"))
        );

        let roundtripped = iceberg_schema_to_databend_fields(&ice_schema).unwrap();
        assert_eq!(
            roundtripped[1].data_type,
            TableDataType::Nullable(Box::new(TableDataType::Variant))
        );
        assert_eq!(roundtripped[2].default_expr.as_deref(), Some("'active'"));

        let arrow_full = iceberg_schema_to_parquet_arrow_schema_with_mode(
            &ice_schema,
            IcebergLineageWriteMode::FullLineage,
        )
        .unwrap();
        let n = arrow_full.fields().len();
        assert_eq!(arrow_full.field(n - 2).name(), "_row_id");
        assert_eq!(
            arrow_full.field(n - 1).name(),
            "_last_updated_sequence_number"
        );
    }

    #[test]
    fn test_hidden_and_identity_partition_specs_follow_iceberg_v2() {
        let req_schema = TableSchema::new(vec![
            TableField::new("id", TableDataType::Number(NumberDataType::Int64)),
            TableField::new("dt", TableDataType::Date),
            TableField::new("ts_m", TableDataType::Timestamp),
            TableField::new("region", TableDataType::String),
            TableField::new("score", TableDataType::Number(NumberDataType::Float64)),
        ]);
        let ice_schema = convert_table_schema(&req_schema, "db", "t").unwrap();

        let spec = build_partition_spec(
            &[
                "year(dt)".to_string(),
                "hour(ts_m)".to_string(),
                "bucket(16, id)".to_string(),
                "truncate(4, region)".to_string(),
            ],
            &req_schema,
            &ice_schema,
        )
        .unwrap();
        assert_eq!(spec.fields().len(), 4);
        assert_eq!(spec.fields()[0].field_id, 1000);

        for invalid in [
            "score",
            "ts_m",
            "bucket(8, score)",
            "hour(dt)",
            "bucket(0, id)",
        ] {
            assert!(
                build_partition_spec(&[invalid.to_string()], &req_schema, &ice_schema).is_err(),
                "expected `{invalid}` to be rejected"
            );
        }
    }
}
