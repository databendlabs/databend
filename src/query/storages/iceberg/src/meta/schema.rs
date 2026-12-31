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

//! Conversion between Databend `TableSchema` / `PARTITION BY` DDL definitions and Apache Iceberg
//! v2 schemas (strictly positive 1-based field IDs) and partition specs (`identity`, `year`,
//! `month`, `day`, `hour`, `bucket`, `truncate` with `1000+` partition field IDs).

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field;
use arrow_schema::Schema;
use arrow_schema::TimeUnit;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::types::NumberDataType;
use databend_common_meta_app::schema::CreateTableReq;
use databend_common_meta_app::schema::TablePartition;
use iceberg::TableCreation;
use iceberg::arrow::arrow_schema_to_schema;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::PartitionSpec;
use iceberg::spec::Schema as IcebergSchema;
use iceberg::spec::Transform;
use iceberg::spec::UnboundPartitionField;

const PARQUET_FIELD_ID_META_KEY: &str = "PARQUET:field_id";
type IcebergFieldId = i32;

pub(crate) fn get_table_schema(table: &iceberg::table::Table) -> Result<TableSchema> {
    let meta = table.metadata();
    let arrow_schema = schema_to_arrow_schema(meta.current_schema().as_ref()).map_err(|e| {
        ErrorCode::ReadTableDataError(format!("Cannot convert table metadata: {e:?}"))
    })?;
    let mut fields = Vec::with_capacity(arrow_schema.fields().len());

    for arrow_f in arrow_schema.fields().iter() {
        let field_id: ColumnId = arrow_f
            .metadata()
            .get(PARQUET_FIELD_ID_META_KEY)
            .map(|s| s.parse::<ColumnId>())
            .transpose()?
            .unwrap_or(0);
        let mut field = TableField::from_foreign_arrow(arrow_f.as_ref())?;
        field.column_id = field_id;
        fields.push(field);
    }
    let metadata: BTreeMap<String, String> = arrow_schema.metadata().clone().into_iter().collect();
    Ok(TableSchema {
        fields,
        metadata,
        next_column_id: 0,
    })
}

pub(crate) fn convert_table_schema(
    schema: &TableSchema,
    db_name: &str,
    table_name: &str,
) -> Result<IcebergSchema> {
    // Iceberg field IDs must be strictly positive (>= 1) and unique across all top-level and
    // nested struct/list/map fields, while preserving Databend's `num_leaf_columns()` spacing
    // between top-level columns so `Metadata::add_table`'s derived tuple leaf IDs (`column_id + i`)
    // never collide with subsequent top-level `column_id`s.
    let mut root_ids = Vec::with_capacity(schema.fields().len());
    let mut cursor: IcebergFieldId = 1;
    for f in schema.fields() {
        let min_from_schema = IcebergFieldId::try_from(f.column_id)
            .ok()
            .and_then(|id| id.checked_add(1))
            .ok_or_else(|| {
                ErrorCode::TableSchemaMismatch(
                    "Iceberg schema exceeds maximum field ID".to_string(),
                )
            })?;
        let top_id = cursor.max(min_from_schema);
        root_ids.push(top_id);
        let span =
            IcebergFieldId::try_from(f.data_type.num_leaf_columns().max(1)).map_err(|_| {
                ErrorCode::TableSchemaMismatch(
                    "Iceberg schema exceeds maximum field ID".to_string(),
                )
            })?;
        cursor = top_id.checked_add(span).ok_or_else(|| {
            ErrorCode::TableSchemaMismatch("Iceberg schema exceeds maximum field ID".to_string())
        })?;
    }

    let mut next_field_id = cursor;
    let mut fields = Vec::with_capacity(schema.fields().len());
    for (f, top_field_id) in schema.fields().iter().zip(root_ids) {
        let field =
            databend_field_to_arrow(&f.name, &f.data_type, top_field_id, &mut next_field_id)?;
        fields.push(field.with_nullable(f.is_nullable() || f.data_type.is_nullable()));
    }
    let metadata = schema
        .metadata
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();

    let arrow_schema = Schema::new(fields).with_metadata(metadata);
    arrow_schema_to_schema(&arrow_schema).map_err(|err| {
        ErrorCode::Internal(format!(
            "Iceberg create table {}.{} failed: {err:?}",
            db_name, table_name
        ))
    })
}

pub(crate) fn build_added_iceberg_field(
    name: &str,
    ty: &TableDataType,
    start_field_id: i32,
) -> Result<iceberg::spec::NestedFieldRef> {
    let mut next_field_id = start_field_id.checked_add(1).ok_or_else(|| {
        ErrorCode::TableSchemaMismatch("Iceberg schema exceeds maximum field ID".to_string())
    })?;
    let arrow_field =
        databend_field_to_arrow(name, ty, start_field_id, &mut next_field_id)?.with_nullable(true);
    let arrow_schema = Schema::new(vec![arrow_field]);
    let converted = arrow_schema_to_schema(&arrow_schema).map_err(|err| {
        ErrorCode::AlterTableError(format!(
            "Failed to convert added Iceberg column `{name}`: {err:?}"
        ))
    })?;
    converted
        .as_struct()
        .fields()
        .first()
        .cloned()
        .ok_or_else(|| ErrorCode::Internal("Converted Iceberg field list is empty".to_string()))
}

pub(crate) fn build_table_creation_option(
    req: &CreateTableReq,
    properties: HashMap<String, String>,
    schema: IcebergSchema,
) -> Result<TableCreation> {
    let builder = TableCreation::builder()
        .name(req.table_name().to_string())
        .properties(properties)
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

fn databend_field_to_arrow(
    name: &str,
    ty: &TableDataType,
    field_id: IcebergFieldId,
    next_field_id: &mut IcebergFieldId,
) -> Result<Field> {
    let arrow_ty = databend_type_to_arrow(ty, next_field_id)?;
    let metadata = HashMap::from([(PARQUET_FIELD_ID_META_KEY.to_string(), field_id.to_string())]);
    Ok(Field::new(name, arrow_ty, ty.is_nullable()).with_metadata(metadata))
}

fn next_nested_field(
    name: &str,
    ty: &TableDataType,
    next_field_id: &mut IcebergFieldId,
) -> Result<Field> {
    let field_id = *next_field_id;
    *next_field_id = next_field_id.checked_add(1).ok_or_else(|| {
        ErrorCode::TableSchemaMismatch("Iceberg schema exceeds maximum field ID".to_string())
    })?;
    databend_field_to_arrow(name, ty, field_id, next_field_id)
}

fn databend_type_to_arrow(
    ty: &TableDataType,
    next_field_id: &mut IcebergFieldId,
) -> Result<ArrowDataType> {
    use databend_common_expression::types::DecimalDataType;

    let arrow_ty = match ty {
        TableDataType::Boolean => ArrowDataType::Boolean,
        TableDataType::String => ArrowDataType::Utf8,
        TableDataType::Binary => ArrowDataType::Binary,
        TableDataType::Date => ArrowDataType::Date32,
        TableDataType::Timestamp => ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
        TableDataType::TimestampTz => {
            ArrowDataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        }
        TableDataType::TimestampNtz => ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
        TableDataType::Number(number) => match number {
            NumberDataType::Int8 | NumberDataType::Int16 | NumberDataType::Int32 => {
                ArrowDataType::Int32
            }
            NumberDataType::Int64 => ArrowDataType::Int64,
            NumberDataType::UInt8 | NumberDataType::UInt16 => ArrowDataType::Int32,
            NumberDataType::UInt32 => ArrowDataType::Int64,
            // Iceberg has no unsigned integer type; the full uint64 range fits this decimal.
            NumberDataType::UInt64 => ArrowDataType::Decimal128(20, 0),
            NumberDataType::Float32 => ArrowDataType::Float32,
            NumberDataType::Float64 => ArrowDataType::Float64,
        },
        TableDataType::Decimal(decimal) => {
            let (precision, scale) = match decimal {
                DecimalDataType::Decimal64(size) => (size.precision(), size.scale() as i8),
                DecimalDataType::Decimal128(size) => (size.precision(), size.scale() as i8),
                DecimalDataType::Decimal256(size) => (size.precision(), size.scale() as i8),
            };
            if precision > 38 {
                return Err(ErrorCode::TableEngineNotSupported(format!(
                    "Iceberg does not support DECIMAL({precision}, {scale}): the precision must not exceed 38"
                )));
            }
            ArrowDataType::Decimal128(precision, scale)
        }
        TableDataType::Nullable(inner) => databend_type_to_arrow(inner, next_field_id)?,
        TableDataType::Array(inner) => {
            let element = next_nested_field("element", inner, next_field_id)?;
            ArrowDataType::List(Arc::new(element))
        }
        TableDataType::Map(inner) => {
            let TableDataType::Tuple {
                fields_name,
                fields_type,
            } = inner.as_ref()
            else {
                return Err(ErrorCode::TableEngineNotSupported(
                    "Iceberg map type must have a key/value tuple".to_string(),
                ));
            };
            let key = next_nested_field(&fields_name[0], &fields_type[0], next_field_id)?;
            let key = key.with_nullable(false);
            let value = next_nested_field(&fields_name[1], &fields_type[1], next_field_id)?;
            let entries = Field::new(
                "key_value",
                ArrowDataType::Struct(vec![key, value].into()),
                false,
            );
            ArrowDataType::Map(Arc::new(entries), false)
        }
        TableDataType::Tuple {
            fields_name,
            fields_type,
        } => {
            let mut fields = Vec::with_capacity(fields_name.len());
            for (name, ty) in fields_name.iter().zip(fields_type) {
                fields.push(next_nested_field(name, ty, next_field_id)?);
            }
            ArrowDataType::Struct(fields.into())
        }
        _ => {
            let field = Field::from(&TableField::new("", ty.clone()));
            field.data_type().clone()
        }
    };
    Ok(arrow_ty)
}

fn parse_partition_spec_item<'a>(
    raw: &'a str,
    req_schema: &TableSchema,
) -> Result<(&'a str, Transform, String)> {
    // If a column literally matches `raw` (even if backticked with parentheses), bind as Identity.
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

    // Fall back to column lookup so missing columns emit the standard schema lookup error.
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
            // Let PartitionSpec::builder assign Iceberg v2 partition field IDs (>= 1000).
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
    use databend_common_expression::types::DecimalDataType;
    use databend_common_expression::types::DecimalSize;
    use iceberg::spec::PrimitiveType;
    use iceberg::spec::Type;

    use super::*;

    fn convert(fields: Vec<TableField>) -> IcebergSchema {
        convert_table_schema(&TableSchema::new(fields), "db", "t").unwrap()
    }

    #[test]
    fn test_decimal_columns_become_iceberg_decimals() {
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
                &Type::Primitive(PrimitiveType::Decimal { precision, scale })
            );
        }
    }

    #[test]
    fn test_decimal_above_iceberg_precision_is_rejected() {
        let schema = TableSchema::new(vec![TableField::new(
            "x",
            TableDataType::Decimal(DecimalDataType::Decimal256(DecimalSize::new_unchecked(
                39, 2,
            ))),
        )]);
        let err = convert_table_schema(&schema, "db", "t").unwrap_err();
        assert!(
            err.message().contains("precision must not exceed 38"),
            "{err}"
        );
    }

    #[test]
    fn test_nested_columns_get_unique_field_ids() {
        let schema = convert(vec![
            TableField::new("st", TableDataType::Tuple {
                fields_name: vec!["a".to_string(), "b".to_string()],
                fields_type: vec![
                    TableDataType::Number(NumberDataType::Int64),
                    TableDataType::String,
                ],
            }),
            TableField::new(
                "li",
                TableDataType::Array(Box::new(TableDataType::Number(NumberDataType::Int64))),
            ),
            TableField::new(
                "mp",
                TableDataType::Map(Box::new(TableDataType::Tuple {
                    fields_name: vec!["key".to_string(), "value".to_string()],
                    fields_type: vec![
                        TableDataType::String,
                        TableDataType::Number(NumberDataType::Int64),
                    ],
                })),
            ),
        ]);

        let Type::Struct(st) = schema.field_by_name("st").unwrap().field_type.as_ref() else {
            panic!("expected a struct column");
        };
        assert_eq!(st.fields().len(), 2);

        let Type::List(li) = schema.field_by_name("li").unwrap().field_type.as_ref() else {
            panic!("expected a list column");
        };
        assert_eq!(
            li.element_field.field_type.as_ref(),
            &Type::Primitive(PrimitiveType::Long)
        );

        let Type::Map(mp) = schema.field_by_name("mp").unwrap().field_type.as_ref() else {
            panic!("expected a map column");
        };
        assert!(mp.key_field.required, "iceberg map keys are required");

        let mut ids: Vec<i32> = schema
            .as_struct()
            .fields()
            .iter()
            .map(|f| f.id)
            .chain(std::iter::once(st.fields()[0].id))
            .chain(std::iter::once(st.fields()[1].id))
            .chain(std::iter::once(li.element_field.id))
            .chain(std::iter::once(mp.key_field.id))
            .chain(std::iter::once(mp.value_field.id))
            .collect();
        let total = ids.len();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), total, "nested field ids must be unique");
        assert!(ids.iter().all(|&id| id >= 1));
    }

    #[test]
    fn test_hidden_and_identity_partition_specs_follow_iceberg_v2() {
        let req_schema = TableSchema::new(vec![
            TableField::new("id", TableDataType::Number(NumberDataType::Int64)),
            TableField::new("dt", TableDataType::Date),
            TableField::new("ts_m", TableDataType::Timestamp),
            TableField::new("ts_d", TableDataType::Timestamp),
            TableField::new("ts_h", TableDataType::Timestamp),
            TableField::new("region", TableDataType::String),
            TableField::new("payload", TableDataType::Binary),
            TableField::new(
                "price",
                TableDataType::Decimal(DecimalDataType::Decimal128(DecimalSize::new_unchecked(
                    18, 2,
                ))),
            ),
            TableField::new("score", TableDataType::Number(NumberDataType::Float64)),
        ]);
        let ice_schema = convert_table_schema(&req_schema, "db", "t").unwrap();

        let spec = build_partition_spec(
            &[
                "year(dt)".to_string(),
                "month(ts_m)".to_string(),
                "day(ts_d)".to_string(),
                "hour(ts_h)".to_string(),
                "bucket(16, id)".to_string(),
                "truncate(4, region)".to_string(),
                "price".to_string(),
            ],
            &req_schema,
            &ice_schema,
        )
        .unwrap();

        let summary: Vec<(&str, Transform, i32)> = spec
            .fields()
            .iter()
            .map(|f| (f.name.as_str(), f.transform, f.field_id))
            .collect();
        assert_eq!(summary, vec![
            ("dt_year", Transform::Year, 1000),
            ("ts_m_month", Transform::Month, 1001),
            ("ts_d_day", Transform::Day, 1002),
            ("ts_h_hour", Transform::Hour, 1003),
            ("id_bucket", Transform::Bucket(16), 1004),
            ("region_trunc", Transform::Truncate(4), 1005),
            ("price", Transform::Identity, 1006),
        ]);

        for invalid in [
            "score",
            "ts_m",
            "identity(ts_m)",
            "bucket(8, score)",
            "hour(dt)",
            "year(id)",
            "truncate(4, dt)",
            "truncate(2, payload)",
            "bucket(0, id)",
        ] {
            assert!(
                build_partition_spec(&[invalid.to_string()], &req_schema, &ice_schema).is_err(),
                "expected `{invalid}` to be rejected"
            );
        }
    }

    #[test]
    fn test_top_level_field_ids_preserve_tuple_leaf_spacing() {
        let schema = convert(vec![
            TableField::new("s", TableDataType::Tuple {
                fields_name: vec!["a".to_string(), "b".to_string()],
                fields_type: vec![
                    TableDataType::Number(NumberDataType::Int32),
                    TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int32))),
                ],
            }),
            TableField::new(
                "tail",
                TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int32))),
            ),
        ]);
        assert_eq!(schema.field_by_name("s").unwrap().id, 1);
        assert_eq!(schema.field_by_name("tail").unwrap().id, 3);
    }
}
