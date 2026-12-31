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
use std::sync::Arc;

use arrow_array::Array;
use arrow_array::ArrayRef;
use arrow_array::LargeListArray;
use arrow_array::ListArray;
use arrow_array::MapArray;
use arrow_array::StructArray;
use arrow_array::new_null_array;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field as ArrowField;
use arrow_schema::Schema as ArrowSchema;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::ScalarRef;
use databend_common_expression::types::DecimalScalar;
use databend_common_expression::types::NumberScalar;
use databend_common_storages_parquet::is_parquet_variant_struct_field;
use databend_common_storages_parquet::jsonb_array_to_parquet_variant_with_mask;
use iceberg::spec::Datum;
use iceberg::spec::Literal;
use iceberg::spec::PartitionKey;
use iceberg::spec::PartitionSpec;
use iceberg::spec::PrimitiveLiteral;
use iceberg::spec::PrimitiveType;
use iceberg::spec::Schema as IcebergSchema;
use iceberg::spec::Struct as IcebergStruct;
use iceberg::transform::BoxedTransformFunction;
use iceberg::transform::TransformFunction;
use iceberg::transform::create_transform_function;

pub(crate) struct PreparedPartitionBatch {
    pub partition_key: Option<PartitionKey>,
    pub record_batch: arrow_array::RecordBatch,
}

/// Validated binding of one Iceberg partition-spec field to its input Arrow/DataBlock column.
/// Shared by both write-routing exchanges and rolling Parquet data-file writers.
#[derive(Clone, Debug)]
pub(crate) enum BoundPartitionField {
    Void,
    Column {
        column_index: usize,
        field_name: String,
        transform: iceberg::spec::Transform,
        source_type: PrimitiveType,
    },
}

/// Runtime transform instance for one bound partition field.
pub(crate) enum PartitionSource {
    Void,
    Column {
        column_index: usize,
        transform: BoxedTransformFunction,
        source_type: PrimitiveType,
    },
}

pub(crate) fn prepare_partition_batches(
    block: DataBlock,
    iceberg_schema: &Arc<IcebergSchema>,
    partition_spec: &Arc<PartitionSpec>,
    arrow_schema: &Arc<ArrowSchema>,
) -> Result<Vec<PreparedPartitionBatch>> {
    if block.is_empty() {
        return Ok(Vec::new());
    }

    if partition_spec.fields().is_empty() {
        let record_batch = block_to_record_batch(block, arrow_schema.clone())?;
        return Ok(vec![PreparedPartitionBatch {
            partition_key: None,
            record_batch,
        }]);
    }

    let partition_sources = bind_partition_sources(partition_spec, iceberg_schema, arrow_schema)?;

    let num_rows = block.num_rows();
    let mut group_map: HashMap<IcebergStruct, usize> = HashMap::new();
    let mut groups: Vec<(IcebergStruct, Vec<u32>)> = Vec::new();

    for row_idx in 0..num_rows {
        let partition_value = extract_partition_value(&block, row_idx, &partition_sources)?;
        if let Some(&group_idx) = group_map.get(&partition_value) {
            groups[group_idx].1.push(row_idx as u32);
        } else {
            let idx = groups.len();
            group_map.insert(partition_value.clone(), idx);
            groups.push((partition_value, vec![row_idx as u32]));
        }
    }

    let total_groups = groups.len();
    let mut prepared = Vec::with_capacity(total_groups);
    let mut block_opt = Some(block);

    for (partition_value, row_indices) in groups {
        let partition_key = PartitionKey::new(
            partition_spec.as_ref().clone(),
            iceberg_schema.clone(),
            partition_value,
        );
        let part_block = if total_groups == 1 {
            block_opt.take().expect("single partition consumes block")
        } else {
            block_opt
                .as_ref()
                .expect("multi-partition borrows block")
                .take_with_optimize_size(row_indices.as_slice())?
        };
        let record_batch = block_to_record_batch(part_block, arrow_schema.clone())?;
        prepared.push(PreparedPartitionBatch {
            partition_key: Some(partition_key),
            record_batch,
        });
    }

    Ok(prepared)
}

pub(crate) fn bind_partition_fields(
    partition_spec: &PartitionSpec,
    iceberg_schema: &IcebergSchema,
    arrow_schema: &ArrowSchema,
) -> Result<Vec<BoundPartitionField>> {
    let partition_fields = partition_spec.fields();
    let mut bound = Vec::with_capacity(partition_fields.len());

    for field in partition_fields {
        if matches!(field.transform, iceberg::spec::Transform::Void) {
            bound.push(BoundPartitionField::Void);
            continue;
        }
        let source_id = field.source_id;
        let schema_field = iceberg_schema.field_by_id(source_id).ok_or_else(|| {
            ErrorCode::Internal(format!(
                "Partition source field {source_id} not found in schema"
            ))
        })?;

        let field_name = &schema_field.name;
        let col_idx = arrow_schema
            .fields()
            .iter()
            .position(|f| f.name() == field_name)
            .ok_or_else(|| {
                ErrorCode::Internal(format!(
                    "Partition column {field_name} not found in arrow schema"
                ))
            })?;

        let source_type = match schema_field.field_type.as_ref() {
            iceberg::spec::Type::Primitive(primitive) => primitive.clone(),
            _ => {
                return Err(ErrorCode::TableEngineNotSupported(format!(
                    "Iceberg partition source column '{field_name}' is not a primitive type"
                )));
            }
        };

        let _ = create_transform_function(&field.transform).map_err(|err| {
            ErrorCode::TableEngineNotSupported(format!(
                "Iceberg partition transform '{}' on column '{field_name}' is not supported: {err}",
                field.transform
            ))
        })?;

        bound.push(BoundPartitionField::Column {
            column_index: col_idx,
            field_name: field_name.clone(),
            transform: field.transform,
            source_type,
        });
    }

    Ok(bound)
}

pub(crate) fn instantiate_partition_sources(
    fields: &[BoundPartitionField],
) -> Result<Vec<PartitionSource>> {
    fields
        .iter()
        .map(|field| match field {
            BoundPartitionField::Void => Ok(PartitionSource::Void),
            BoundPartitionField::Column {
                column_index,
                field_name,
                transform,
                source_type,
            } => {
                let func = create_transform_function(transform).map_err(|err| {
                    ErrorCode::TableEngineNotSupported(format!(
                        "Iceberg partition transform '{transform}' on column '{field_name}' is not supported: {err}"
                    ))
                })?;
                Ok(PartitionSource::Column {
                    column_index: *column_index,
                    transform: func,
                    source_type: source_type.clone(),
                })
            }
        })
        .collect()
}

pub(crate) fn bind_partition_sources(
    partition_spec: &Arc<PartitionSpec>,
    iceberg_schema: &Arc<IcebergSchema>,
    arrow_schema: &Arc<ArrowSchema>,
) -> Result<Vec<PartitionSource>> {
    let fields = bind_partition_fields(partition_spec, iceberg_schema, arrow_schema)?;
    instantiate_partition_sources(&fields)
}

pub(crate) fn extract_partition_value(
    block: &DataBlock,
    row_idx: usize,
    partition_sources: &[PartitionSource],
) -> Result<IcebergStruct> {
    let mut literals: Vec<Option<Literal>> = Vec::with_capacity(partition_sources.len());

    for source in partition_sources {
        match source {
            PartitionSource::Void => literals.push(None),
            PartitionSource::Column {
                column_index,
                transform,
                source_type,
            } => {
                let entry = &block.columns()[*column_index];
                let column = entry.to_column();
                let value = column.index(row_idx);
                literals.push(transform_partition_literal(
                    value,
                    source_type,
                    transform.as_ref(),
                )?);
            }
        }
    }

    Ok(IcebergStruct::from_iter(literals))
}

/// Convert a databend block into a record batch of the iceberg table schema.
fn block_to_record_batch(
    block: DataBlock,
    arrow_schema: Arc<ArrowSchema>,
) -> Result<arrow_array::RecordBatch> {
    use arrow_array::RecordBatch;

    let num_rows = block.num_rows();
    if arrow_schema.fields().is_empty() {
        return Ok(RecordBatch::try_new_with_options(
            arrow_schema,
            vec![],
            &arrow_array::RecordBatchOptions::default().with_row_count(Some(num_rows)),
        )?);
    }

    let mut arrays = Vec::with_capacity(block.columns().len());
    for (entry, field) in block.columns().iter().zip(arrow_schema.fields()) {
        let array = entry.to_column().maybe_gc().into_arrow_rs();
        let array = convert_arrow_array_to_iceberg_field(&array, field.as_ref())?;
        arrays.push(array);
    }

    Ok(RecordBatch::try_new(arrow_schema, arrays)?)
}

fn field_contains_parquet_variant(field: &ArrowField) -> bool {
    if is_parquet_variant_struct_field(field) {
        return true;
    }
    match field.data_type() {
        ArrowDataType::Struct(children) => children
            .iter()
            .any(|c| field_contains_parquet_variant(c.as_ref())),
        ArrowDataType::List(elem) | ArrowDataType::LargeList(elem) => {
            field_contains_parquet_variant(elem.as_ref())
        }
        ArrowDataType::Map(entries, _) => field_contains_parquet_variant(entries.as_ref()),
        _ => false,
    }
}

fn convert_arrow_array_to_iceberg_field(
    array: &ArrayRef,
    target_field: &ArrowField,
) -> Result<ArrayRef> {
    convert_arrow_array_to_iceberg_field_masked(array, target_field, None)
}

fn expand_offset_mask<O: arrow_array::OffsetSizeTrait>(
    len: usize,
    is_row_null: impl Fn(usize) -> bool,
    parent_mask: Option<&[bool]>,
    offsets: &[O],
    child_len: usize,
) -> Option<Vec<bool>> {
    let mut mask: Option<Vec<bool>> = None;
    for row in 0..len {
        if is_row_null(row) || parent_mask.is_some_and(|m| m[row]) {
            let start = offsets[row].as_usize();
            let end = offsets[row + 1].as_usize();
            if start < end {
                let buf = mask.get_or_insert_with(|| vec![false; child_len]);
                for slot in &mut buf[start..end] {
                    *slot = true;
                }
            }
        }
    }
    mask
}

fn convert_arrow_array_to_iceberg_field_masked(
    array: &ArrayRef,
    target_field: &ArrowField,
    masked_rows: Option<&[bool]>,
) -> Result<ArrayRef> {
    if array.data_type() == &ArrowDataType::Null && target_field.is_nullable() {
        return Ok(new_null_array(target_field.data_type(), array.len()));
    }
    if is_parquet_variant_struct_field(target_field) {
        return jsonb_array_to_parquet_variant_with_mask(
            array.as_ref(),
            masked_rows,
            target_field.is_nullable(),
        );
    }
    if !field_contains_parquet_variant(target_field) {
        if array.data_type() == target_field.data_type() {
            return Ok(array.clone());
        }
        return arrow_cast::cast_with_options(
            array,
            target_field.data_type(),
            &arrow_cast::CastOptions {
                safe: false,
                ..Default::default()
            },
        )
        .map_err(|err| {
            ErrorCode::TableSchemaMismatch(format!(
                "Cannot cast column '{}' from {:?} to {:?} for the iceberg table: {err}",
                target_field.name(),
                array.data_type(),
                target_field.data_type(),
            ))
        });
    }

    match target_field.data_type() {
        ArrowDataType::Struct(target_children) => {
            let sa = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    ErrorCode::TableSchemaMismatch(format!(
                        "Expected StructArray for column '{}', got {:?}",
                        target_field.name(),
                        array.data_type()
                    ))
                })?;
            if sa.num_columns() != target_children.len() {
                return Err(ErrorCode::TableSchemaMismatch(format!(
                    "Struct column '{}' has {} fields, expected {}",
                    target_field.name(),
                    sa.num_columns(),
                    target_children.len()
                )));
            }
            let child_mask = if sa.null_count() > 0 || masked_rows.is_some() {
                Some(
                    (0..sa.len())
                        .map(|i| sa.is_null(i) || masked_rows.is_some_and(|m| m[i]))
                        .collect::<Vec<bool>>(),
                )
            } else {
                None
            };
            let mut cols = Vec::with_capacity(target_children.len());
            for (col, child_field) in sa.columns().iter().zip(target_children.iter()) {
                cols.push(convert_arrow_array_to_iceberg_field_masked(
                    col,
                    child_field.as_ref(),
                    child_mask.as_deref(),
                )?);
            }
            let out = StructArray::try_new(target_children.clone(), cols, sa.nulls().cloned())?;
            Ok(Arc::new(out))
        }
        ArrowDataType::List(target_elem) => {
            if let Some(la) = array.as_any().downcast_ref::<ListArray>() {
                let elem_mask = if la.null_count() > 0 || masked_rows.is_some() {
                    expand_offset_mask(
                        la.len(),
                        |i| la.is_null(i),
                        masked_rows,
                        la.offsets(),
                        la.values().len(),
                    )
                } else {
                    None
                };
                let values = convert_arrow_array_to_iceberg_field_masked(
                    la.values(),
                    target_elem,
                    elem_mask.as_deref(),
                )?;
                let out = ListArray::try_new(
                    target_elem.clone(),
                    la.offsets().clone(),
                    values,
                    la.nulls().cloned(),
                )?;
                Ok(Arc::new(out))
            } else if let Some(lla) = array.as_any().downcast_ref::<LargeListArray>() {
                let elem_mask = if lla.null_count() > 0 || masked_rows.is_some() {
                    expand_offset_mask(
                        lla.len(),
                        |i| lla.is_null(i),
                        masked_rows,
                        lla.offsets(),
                        lla.values().len(),
                    )
                } else {
                    None
                };
                let values = convert_arrow_array_to_iceberg_field_masked(
                    lla.values(),
                    target_elem,
                    elem_mask.as_deref(),
                )?;
                let tmp = LargeListArray::try_new(
                    target_elem.clone(),
                    lla.offsets().clone(),
                    values,
                    lla.nulls().cloned(),
                )?;
                arrow_cast::cast(&tmp, &ArrowDataType::List(target_elem.clone())).map_err(|err| {
                    ErrorCode::BadDataValueType(format!(
                        "Cannot narrow LargeList column '{}' to 32-bit Iceberg List: {err}",
                        target_field.name()
                    ))
                })
            } else {
                Err(ErrorCode::TableSchemaMismatch(format!(
                    "Expected ListArray or LargeListArray for column '{}', got {:?}",
                    target_field.name(),
                    array.data_type()
                )))
            }
        }
        ArrowDataType::LargeList(target_elem) => {
            if let Some(lla) = array.as_any().downcast_ref::<LargeListArray>() {
                let elem_mask = if lla.null_count() > 0 || masked_rows.is_some() {
                    expand_offset_mask(
                        lla.len(),
                        |i| lla.is_null(i),
                        masked_rows,
                        lla.offsets(),
                        lla.values().len(),
                    )
                } else {
                    None
                };
                let values = convert_arrow_array_to_iceberg_field_masked(
                    lla.values(),
                    target_elem,
                    elem_mask.as_deref(),
                )?;
                let out = LargeListArray::try_new(
                    target_elem.clone(),
                    lla.offsets().clone(),
                    values,
                    lla.nulls().cloned(),
                )?;
                Ok(Arc::new(out))
            } else if let Some(la) = array.as_any().downcast_ref::<ListArray>() {
                let elem_mask = if la.null_count() > 0 || masked_rows.is_some() {
                    expand_offset_mask(
                        la.len(),
                        |i| la.is_null(i),
                        masked_rows,
                        la.offsets(),
                        la.values().len(),
                    )
                } else {
                    None
                };
                let values = convert_arrow_array_to_iceberg_field_masked(
                    la.values(),
                    target_elem,
                    elem_mask.as_deref(),
                )?;
                let tmp = ListArray::try_new(
                    target_elem.clone(),
                    la.offsets().clone(),
                    values,
                    la.nulls().cloned(),
                )?;
                arrow_cast::cast(&tmp, &ArrowDataType::LargeList(target_elem.clone())).map_err(
                    |err| {
                        ErrorCode::TableSchemaMismatch(format!(
                            "Cannot widen List column '{}' to LargeList: {err}",
                            target_field.name()
                        ))
                    },
                )
            } else {
                Err(ErrorCode::TableSchemaMismatch(format!(
                    "Expected LargeListArray or ListArray for column '{}', got {:?}",
                    target_field.name(),
                    array.data_type()
                )))
            }
        }
        ArrowDataType::Map(target_entries_field, ordered) => {
            let ma = array.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
                ErrorCode::TableSchemaMismatch(format!(
                    "Expected MapArray for column '{}', got {:?}",
                    target_field.name(),
                    array.data_type()
                ))
            })?;
            let elem_mask = if ma.null_count() > 0 || masked_rows.is_some() {
                expand_offset_mask(
                    ma.len(),
                    |i| ma.is_null(i),
                    masked_rows,
                    ma.offsets(),
                    ma.entries().len(),
                )
            } else {
                None
            };
            let entries_ref: ArrayRef = Arc::new(ma.entries().clone());
            let converted_entries = convert_arrow_array_to_iceberg_field_masked(
                &entries_ref,
                target_entries_field.as_ref(),
                elem_mask.as_deref(),
            )?;
            let entries_struct = converted_entries
                .as_any()
                .downcast_ref::<StructArray>()
                .expect("converted Map entries must be StructArray")
                .clone();
            let out = MapArray::try_new(
                target_entries_field.clone(),
                ma.offsets().clone(),
                entries_struct,
                ma.nulls().cloned(),
                *ordered,
            )?;
            Ok(Arc::new(out))
        }
        other => Err(ErrorCode::TableSchemaMismatch(format!(
            "Unsupported nested Variant container {:?} on column '{}'",
            other,
            target_field.name()
        ))),
    }
}

/// Serialize a primitive value with iceberg's binary single-value serialization, the format
/// [`Datum::try_from_bytes`] parses.
fn iceberg_value_bytes(ty: &PrimitiveType, value: &PrimitiveLiteral) -> Result<Vec<u8>> {
    let bytes = match (ty, value) {
        (PrimitiveType::Boolean, PrimitiveLiteral::Boolean(v)) => vec![u8::from(*v)],
        (PrimitiveType::Int | PrimitiveType::Date, PrimitiveLiteral::Int(v)) => {
            v.to_le_bytes().to_vec()
        }
        (
            PrimitiveType::Long
            | PrimitiveType::Time
            | PrimitiveType::Timestamp
            | PrimitiveType::Timestamptz
            | PrimitiveType::TimestampNs
            | PrimitiveType::TimestamptzNs,
            PrimitiveLiteral::Long(v),
        ) => v.to_le_bytes().to_vec(),
        (PrimitiveType::Float, PrimitiveLiteral::Float(v)) => v.0.to_le_bytes().to_vec(),
        (PrimitiveType::Double, PrimitiveLiteral::Double(v)) => v.0.to_le_bytes().to_vec(),
        (PrimitiveType::String, PrimitiveLiteral::String(v)) => v.clone().into_bytes(),
        (PrimitiveType::Binary | PrimitiveType::Fixed(_), PrimitiveLiteral::Binary(v)) => v.clone(),
        (PrimitiveType::Decimal { .. }, PrimitiveLiteral::Int128(v)) => v.to_be_bytes().to_vec(),
        (PrimitiveType::Uuid, PrimitiveLiteral::UInt128(v)) => v.to_be_bytes().to_vec(),
        (ty, value) => {
            return Err(ErrorCode::TableEngineNotSupported(format!(
                "Iceberg cannot use partition source value {value:?} as type {ty}"
            )));
        }
    };
    Ok(bytes)
}

/// Apply a partition transform to one source value.
fn transform_partition_literal(
    scalar: Option<ScalarRef>,
    source_type: &PrimitiveType,
    transform: &dyn TransformFunction,
) -> Result<Option<Literal>> {
    let Some(literal) = scalar_to_iceberg_literal(scalar)? else {
        return Ok(None);
    };
    let primitive = literal.as_primitive_literal().ok_or_else(|| {
        ErrorCode::TableEngineNotSupported(
            "Iceberg partition source value must be a primitive value".to_string(),
        )
    })?;
    let bytes = iceberg_value_bytes(source_type, &primitive)?;
    let datum = Datum::try_from_bytes(&bytes, source_type.clone()).map_err(|err| {
        ErrorCode::Internal(format!("Iceberg partition source value is invalid: {err}"))
    })?;
    let transformed = transform
        .transform_literal(&datum)
        .map_err(|err| ErrorCode::Internal(format!("Iceberg partition transform failed: {err}")))?;
    Ok(transformed.map(Literal::from))
}

fn scalar_to_iceberg_literal(scalar: Option<ScalarRef>) -> Result<Option<Literal>> {
    match scalar {
        None => Ok(None),
        Some(s) => {
            let lit = match s {
                ScalarRef::Null => return Ok(None),
                ScalarRef::Boolean(v) => Literal::bool(v),
                ScalarRef::Number(n) => match n {
                    NumberScalar::Int8(v) => Literal::int(v as i32),
                    NumberScalar::Int16(v) => Literal::int(v as i32),
                    NumberScalar::Int32(v) => Literal::int(v),
                    NumberScalar::Int64(v) => Literal::long(v),
                    NumberScalar::UInt8(v) => Literal::int(v as i32),
                    NumberScalar::UInt16(v) => Literal::int(v as i32),
                    NumberScalar::UInt32(v) => Literal::long(v as i64),
                    NumberScalar::UInt64(v) => Literal::decimal(v as i128),
                    NumberScalar::Float32(v) => Literal::float(v.0),
                    NumberScalar::Float64(v) => Literal::double(v.0),
                },
                ScalarRef::Decimal(dec) => match dec {
                    DecimalScalar::Decimal64(v, _) => Literal::decimal(v as i128),
                    DecimalScalar::Decimal128(v, _) => Literal::decimal(v),
                    DecimalScalar::Decimal256(v, _) => {
                        let unscaled = i128::try_from(v.0).map_err(|_| {
                            ErrorCode::TableSchemaMismatch(
                                "Decimal256 value exceeds Iceberg 128-bit decimal range"
                                    .to_string(),
                            )
                        })?;
                        Literal::decimal(unscaled)
                    }
                },
                ScalarRef::String(v) => Literal::string(v),
                ScalarRef::Binary(v) => Literal::binary(v.to_vec()),
                ScalarRef::Date(v) => Literal::date(v),
                ScalarRef::Timestamp(v) | ScalarRef::TimestampNtz(v) => Literal::timestamp(v),
                ScalarRef::TimestampTz(v) => Literal::timestamptz(v.timestamp()),
                _ => {
                    return Err(ErrorCode::Unimplemented(format!(
                        "Unsupported partition column type: {:?}",
                        s
                    )));
                }
            };
            Ok(Some(lit))
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::DecimalSize;
    use iceberg::arrow::schema_to_arrow_schema;
    use iceberg::spec::Transform;

    use super::*;
    use crate::write::rolling_writer::MAX_CONCURRENT_PARTITION_WRITERS;

    fn transform_value(
        value: ScalarRef,
        source_type: PrimitiveType,
        transform: Transform,
    ) -> Option<Literal> {
        let transform = create_transform_function(&transform).unwrap();
        transform_partition_literal(Some(value), &source_type, transform.as_ref()).unwrap()
    }

    #[test]
    fn test_identity_bucket_truncate_decimal_and_binary_partition_values() {
        let value = ScalarRef::Number(NumberScalar::Int64(7));
        assert_eq!(
            transform_value(value, PrimitiveType::Long, Transform::Identity),
            Some(Literal::long(7))
        );

        let value = ScalarRef::Number(NumberScalar::Int32(34));
        assert_eq!(
            transform_value(value, PrimitiveType::Int, Transform::Bucket(10)),
            Some(Literal::int(9))
        );

        let value = ScalarRef::Number(NumberScalar::Int32(-1));
        assert_eq!(
            transform_value(value, PrimitiveType::Int, Transform::Truncate(10)),
            Some(Literal::int(-10))
        );

        let dec = ScalarRef::Decimal(DecimalScalar::Decimal128(
            12345,
            DecimalSize::new_unchecked(10, 2),
        ));
        assert_eq!(
            transform_value(
                dec,
                PrimitiveType::Decimal {
                    precision: 10,
                    scale: 2
                },
                Transform::Identity
            ),
            Some(Literal::decimal(12345))
        );

        let bin = ScalarRef::Binary(b"\x01\x02\x03");
        assert_eq!(
            transform_value(bin.clone(), PrimitiveType::Binary, Transform::Identity),
            Some(Literal::binary(vec![1, 2, 3]))
        );
        assert!(transform_value(bin, PrimitiveType::Binary, Transform::Bucket(8)).is_some());

        let str_val = ScalarRef::String("abcdef");
        assert_eq!(
            transform_value(str_val, PrimitiveType::String, Transform::Truncate(3)),
            Some(Literal::string("abc"))
        );

        assert_eq!(
            transform_value(ScalarRef::Null, PrimitiveType::Int, Transform::Bucket(10)),
            None
        );
    }

    #[test]
    fn test_prepare_partition_batches_splits_many_partitions_and_nulls() {
        use arrow_array::cast::AsArray;
        use databend_common_expression::types::Int32Type;
        use databend_common_expression::types::Int64Type;
        use databend_common_expression::types::StringType;
        use databend_common_expression::utils::FromData;
        use iceberg::spec::NestedField;
        use iceberg::spec::Type;
        use iceberg::spec::UnboundPartitionField;

        let ice_schema = Arc::new(
            IcebergSchema::builder()
                .with_schema_id(0)
                .with_fields(vec![
                    NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::optional(2, "region", Type::Primitive(PrimitiveType::String))
                        .into(),
                    NestedField::optional(3, "bucket_src", Type::Primitive(PrimitiveType::Int))
                        .into(),
                ])
                .build()
                .unwrap(),
        );
        let arrow_schema = Arc::new(schema_to_arrow_schema(&ice_schema).unwrap());

        let part_spec = Arc::new(
            PartitionSpec::builder(ice_schema.clone())
                .with_spec_id(1)
                .add_unbound_fields(vec![
                    UnboundPartitionField {
                        source_id: 2,
                        field_id: None,
                        name: "region".to_string(),
                        transform: Transform::Identity,
                    },
                    UnboundPartitionField {
                        source_id: 3,
                        field_id: None,
                        name: "bucket_src_bucket".to_string(),
                        transform: Transform::Bucket(4),
                    },
                ])
                .unwrap()
                .build()
                .unwrap(),
        );

        let mut ids = Vec::new();
        let mut regions: Vec<Option<String>> = Vec::new();
        let mut srcs = Vec::new();
        for i in 0..48_i64 {
            ids.push(Some(i));
            regions.push((i % 6 != 5).then(|| format!("R{}", i % 6)));
            srcs.push((i != 47).then_some((i * 13) as i32));
        }
        let multi_block = DataBlock::new_from_columns(vec![
            Int64Type::from_opt_data(ids),
            StringType::from_opt_data(regions),
            Int32Type::from_opt_data(srcs),
        ]);

        let batches =
            prepare_partition_batches(multi_block, &ice_schema, &part_spec, &arrow_schema).unwrap();
        assert!(batches.len() > MAX_CONCURRENT_PARTITION_WRITERS);
        let mut recovered_ids: Vec<i64> = batches
            .iter()
            .flat_map(|b| {
                assert!(b.partition_key.is_some());
                b.record_batch
                    .column(0)
                    .as_primitive::<arrow_array::types::Int64Type>()
                    .values()
                    .iter()
                    .copied()
                    .collect::<Vec<_>>()
            })
            .collect();
        recovered_ids.sort_unstable();
        assert_eq!(recovered_ids, (0..48_i64).collect::<Vec<_>>());
    }

    #[test]
    fn test_bind_partition_sources_supports_void_and_rejects_invalid() {
        use iceberg::spec::NestedField;
        use iceberg::spec::StructType;
        use iceberg::spec::Type;

        let ice_schema = Arc::new(
            IcebergSchema::builder()
                .with_schema_id(0)
                .with_fields(vec![
                    NestedField::optional(
                        1,
                        "st",
                        Type::Struct(StructType::new(vec![
                            NestedField::optional(2, "k", Type::Primitive(PrimitiveType::Int))
                                .into(),
                        ])),
                    )
                    .into(),
                ])
                .build()
                .unwrap(),
        );
        let arrow_schema = Arc::new(schema_to_arrow_schema(&ice_schema).unwrap());

        let void_spec: PartitionSpec = serde_json::from_str(
            r#"{"spec-id":2,"fields":[{"source-id":99,"field-id":1000,"name":"dropped_void","transform":"void"}]}"#,
        )
        .unwrap();
        let sources =
            bind_partition_sources(&Arc::new(void_spec), &ice_schema, &arrow_schema).unwrap();
        assert_eq!(sources.len(), 1);
        assert_eq!(
            extract_partition_value(&DataBlock::empty(), 0, &sources).unwrap(),
            IcebergStruct::from_iter([None])
        );
    }

    #[test]
    fn test_nested_variant_containers_convert_to_parquet_variant_record_batch() {
        use databend_common_expression::Column;
        use databend_common_expression::ColumnBuilder;
        use databend_common_expression::Scalar;
        use databend_common_expression::TableDataType;
        use databend_common_expression::TableField;
        use databend_common_expression::TableSchema;
        use databend_common_expression::types::DataType;
        use databend_common_expression::types::StringType;
        use databend_common_expression::types::VariantType;
        use databend_common_expression::utils::FromData;
        use databend_common_storages_parquet::parquet_variant_array_to_jsonb;

        use crate::meta::v3::databend_schema_to_iceberg_schema;
        use crate::meta::v3::iceberg_schema_to_parquet_arrow_schema;

        let db_schema = TableSchema::new(vec![
            TableField::new(
                "arr_v",
                TableDataType::Array(Box::new(TableDataType::Variant)),
            ),
            TableField::new("tup_v", TableDataType::Tuple {
                fields_name: vec!["k".to_string(), "v".to_string()],
                fields_type: vec![TableDataType::String, TableDataType::Variant],
            }),
            TableField::new(
                "map_v",
                TableDataType::Map(Box::new(TableDataType::Tuple {
                    fields_name: vec!["key".to_string(), "value".to_string()],
                    fields_type: vec![TableDataType::String, TableDataType::Variant],
                })),
            ),
        ]);
        let ice_schema = databend_schema_to_iceberg_schema(&db_schema).unwrap();
        let arrow_schema = Arc::new(iceberg_schema_to_parquet_arrow_schema(&ice_schema).unwrap());

        let jb1 = jsonb::parse_owned_jsonb(br#"{"x":1}"#).unwrap().to_vec();
        let jb2 = jsonb::parse_owned_jsonb(br#"{"y":2}"#).unwrap().to_vec();

        let arr_col = ColumnBuilder::repeat(
            &Scalar::Array(VariantType::from_data(vec![jb1.clone(), jb2.clone()])).as_ref(),
            1,
            &DataType::from(&db_schema.fields()[0].data_type),
        )
        .build();
        let tup_col = ColumnBuilder::repeat(
            &Scalar::Tuple(vec![
                Scalar::String("t1".to_string()),
                Scalar::Variant(jb1.clone()),
            ])
            .as_ref(),
            1,
            &DataType::from(&db_schema.fields()[1].data_type),
        )
        .build();
        let map_col = ColumnBuilder::repeat(
            &Scalar::Map(Column::Tuple(vec![
                StringType::from_data(vec!["mk"]),
                VariantType::from_data(vec![jb2]),
            ]))
            .as_ref(),
            1,
            &DataType::from(&db_schema.fields()[2].data_type),
        )
        .build();

        let block = DataBlock::new_from_columns(vec![arr_col, tup_col, map_col]);
        let rb = block_to_record_batch(block, arrow_schema.clone()).unwrap();
        assert_eq!(rb.num_rows(), 1);
        assert_eq!(rb.schema(), arrow_schema);

        let list_out = rb.column(0).as_any().downcast_ref::<ListArray>().unwrap();
        let decoded_list_vals = parquet_variant_array_to_jsonb(list_out.values().as_ref()).unwrap();
        assert_eq!(decoded_list_vals.len(), 2);

        let tup_out = rb.column(1).as_any().downcast_ref::<StructArray>().unwrap();
        let decoded_tup_v = parquet_variant_array_to_jsonb(tup_out.column(1).as_ref()).unwrap();
        assert_eq!(decoded_tup_v.len(), 1);

        let map_out = rb.column(2).as_any().downcast_ref::<MapArray>().unwrap();
        let decoded_map_v =
            parquet_variant_array_to_jsonb(map_out.entries().column(1).as_ref()).unwrap();
        assert_eq!(decoded_map_v.len(), 1);

        // Also verify a nullable STRUCT/TUPLE containing a required (non-nullable) VARIANT child:
        // NULL rows hold empty default bytes (`b""`) in the underlying child column via
        // `ColumnBuilder::push_default()`, which must be masked by parent validity without error.
        let nullable_tup_dt = TableDataType::Nullable(Box::new(TableDataType::Tuple {
            fields_name: vec!["k".to_string(), "v".to_string()],
            fields_type: vec![TableDataType::String, TableDataType::Variant],
        }));
        let nullable_db_schema =
            TableSchema::new(vec![TableField::new("opt_tup", nullable_tup_dt.clone())]);
        let nullable_ice_schema = databend_schema_to_iceberg_schema(&nullable_db_schema).unwrap();
        let nullable_arrow_schema =
            Arc::new(iceberg_schema_to_parquet_arrow_schema(&nullable_ice_schema).unwrap());

        let expr_dt = DataType::from(&nullable_tup_dt);
        let mut builder = ColumnBuilder::with_capacity(&expr_dt, 3);
        builder.push_default(); // Row 0: SQL NULL (leaves b"" in required Variant child!)
        builder.push(
            Scalar::Tuple(vec![Scalar::String("ok".to_string()), Scalar::Variant(jb1)]).as_ref(),
        );
        builder.push_default(); // Row 2: SQL NULL
        let nullable_col = builder.build();

        let nullable_rb = block_to_record_batch(
            DataBlock::new_from_columns(vec![nullable_col]),
            nullable_arrow_schema.clone(),
        )
        .unwrap();
        assert_eq!(nullable_rb.num_rows(), 3);
        let opt_struct = nullable_rb
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert!(opt_struct.is_null(0));
        assert!(!opt_struct.is_null(1));
        assert!(opt_struct.is_null(2));
        // Required Variant child must stay null-free (`null_count() == 0`) while row 1 decodes cleanly.
        assert_eq!(opt_struct.column(1).null_count(), 0);
        let decoded_child = parquet_variant_array_to_jsonb(opt_struct.column(1).as_ref()).unwrap();
        let large = decoded_child
            .as_any()
            .downcast_ref::<arrow_array::LargeBinaryArray>()
            .unwrap();
        assert_eq!(
            jsonb::from_slice(large.value(1)).unwrap().to_string(),
            r#"{"x":1}"#
        );
    }
}
