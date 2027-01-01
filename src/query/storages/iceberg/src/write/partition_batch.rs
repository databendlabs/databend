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

//! Iceberg partition-spec binding, row-level partition transform key extraction, and per-partition
//! [`arrow_array::RecordBatch`] batching.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::Schema as ArrowSchema;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::ScalarRef;
use databend_common_expression::types::DecimalScalar;
use databend_common_expression::types::NumberScalar;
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

use super::arrow_convert::block_to_record_batch;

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
        (PrimitiveType::Uuid, PrimitiveLiteral::Binary(v)) => {
            if v.len() != 16 {
                return Err(ErrorCode::BadDataValueType(format!(
                    "Invalid Iceberg UUID binary length {}, expected 16 bytes",
                    v.len()
                )));
            }
            v.clone()
        }
        (ty, value) => {
            return Err(ErrorCode::TableEngineNotSupported(format!(
                "Iceberg cannot use partition source value {value:?} as type {ty}"
            )));
        }
    };
    Ok(bytes)
}

fn transform_partition_literal(
    scalar: Option<ScalarRef>,
    source_type: &PrimitiveType,
    transform: &dyn TransformFunction,
) -> Result<Option<Literal>> {
    let Some(literal) = scalar_to_iceberg_literal(scalar, source_type)? else {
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

fn scale_micros_to_nanos_literal(micros: i64) -> Result<Literal> {
    let nanos = micros.checked_mul(1_000).ok_or_else(|| {
        ErrorCode::BadDataValueType(format!(
            "Timestamp value {micros} microseconds overflows Iceberg nanosecond range"
        ))
    })?;
    Ok(Literal::long(nanos))
}

fn scalar_to_iceberg_literal(
    scalar: Option<ScalarRef>,
    source_type: &PrimitiveType,
) -> Result<Option<Literal>> {
    let is_nanos_ts = matches!(
        source_type,
        PrimitiveType::TimestampNs | PrimitiveType::TimestamptzNs
    );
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
                ScalarRef::Timestamp(v) | ScalarRef::TimestampNtz(v) => {
                    if is_nanos_ts {
                        scale_micros_to_nanos_literal(v)?
                    } else {
                        Literal::timestamp(v)
                    }
                }
                ScalarRef::TimestampTz(v) => {
                    if is_nanos_ts {
                        scale_micros_to_nanos_literal(v.timestamp())?
                    } else {
                        Literal::timestamptz(v.timestamp())
                    }
                }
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
    use arrow_array::cast::AsArray;
    use databend_common_expression::types::DecimalSize;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::StringType;
    use databend_common_expression::utils::FromData;
    use iceberg::arrow::schema_to_arrow_schema;
    use iceberg::spec::NestedField;
    use iceberg::spec::Transform;
    use iceberg::spec::Type;
    use iceberg::spec::UnboundPartitionField;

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
    fn test_partition_transforms_and_void_evolution() {
        assert_eq!(
            transform_value(
                ScalarRef::Number(NumberScalar::Int64(7)),
                PrimitiveType::Long,
                Transform::Identity
            ),
            Some(Literal::long(7))
        );
        assert_eq!(
            transform_value(
                ScalarRef::Number(NumberScalar::Int32(34)),
                PrimitiveType::Int,
                Transform::Bucket(10)
            ),
            Some(Literal::int(9))
        );
        assert_eq!(
            transform_value(
                ScalarRef::Number(NumberScalar::Int32(-1)),
                PrimitiveType::Int,
                Transform::Truncate(10)
            ),
            Some(Literal::int(-10))
        );
        assert_eq!(
            transform_value(
                ScalarRef::Decimal(DecimalScalar::Decimal128(
                    12345,
                    DecimalSize::new_unchecked(10, 2)
                )),
                PrimitiveType::Decimal {
                    precision: 10,
                    scale: 2
                },
                Transform::Identity
            ),
            Some(Literal::decimal(12345))
        );
        assert_eq!(
            transform_value(ScalarRef::Null, PrimitiveType::Int, Transform::Bucket(10)),
            None
        );

        // Iceberg v3 nanosecond timestamps (`TimestampNs` / `TimestamptzNs`) scale SQL microsecond
        // scalars by 1,000 while keeping compaction's raw `Int64` nanosecond values lossless.
        for micros in [0_i64, 1_000_000, -1_000_001] {
            let expected_ns = micros * 1_000;
            for src_ty in [PrimitiveType::TimestampNs, PrimitiveType::TimestamptzNs] {
                assert_eq!(
                    transform_value(
                        ScalarRef::Timestamp(micros),
                        src_ty.clone(),
                        Transform::Identity
                    ),
                    Some(Literal::Primitive(PrimitiveLiteral::Long(expected_ns)))
                );
                let bucket_fn = create_transform_function(&Transform::Bucket(16)).unwrap();
                let datum = match src_ty {
                    PrimitiveType::TimestampNs => Datum::timestamp_nanos(expected_ns),
                    PrimitiveType::TimestamptzNs => Datum::timestamptz_nanos(expected_ns),
                    _ => unreachable!(),
                };
                let expected_bucket = bucket_fn
                    .transform_literal(&datum)
                    .unwrap()
                    .map(Literal::from);
                assert_eq!(
                    transform_value(
                        ScalarRef::Timestamp(micros),
                        src_ty.clone(),
                        Transform::Bucket(16)
                    ),
                    expected_bucket
                );
                assert_eq!(
                    transform_value(
                        ScalarRef::Number(NumberScalar::Int64(expected_ns)),
                        src_ty,
                        Transform::Bucket(16)
                    ),
                    expected_bucket
                );
            }
        }
        // Sub-microsecond compaction nanosecond timestamps preserve exact nanosecond identity.
        assert_eq!(
            transform_value(
                ScalarRef::Number(NumberScalar::Int64(1_700_000_000_123_456_789)),
                PrimitiveType::TimestampNs,
                Transform::Identity
            ),
            Some(Literal::Primitive(PrimitiveLiteral::Long(
                1_700_000_000_123_456_789
            )))
        );

        // UUID partition transforms decode 16-byte Databend Binary scalars into canonical Iceberg UUIDs
        // and reject malformed lengths.
        let uuid = uuid::Uuid::parse_str("f79c3e09-677c-4bbd-a479-3f349cb785e7").unwrap();
        let expected_uuid_bucket = create_transform_function(&Transform::Bucket(16))
            .unwrap()
            .transform_literal(&Datum::uuid(uuid))
            .unwrap()
            .map(Literal::from);
        assert_eq!(
            transform_value(
                ScalarRef::Binary(uuid.as_bytes()),
                PrimitiveType::Uuid,
                Transform::Bucket(16)
            ),
            expected_uuid_bucket
        );
        assert_eq!(
            transform_value(
                ScalarRef::Binary(uuid.as_bytes()),
                PrimitiveType::Uuid,
                Transform::Identity
            ),
            Some(Literal::uuid(uuid))
        );
        let id_fn = create_transform_function(&Transform::Identity).unwrap();
        assert!(
            transform_partition_literal(
                Some(ScalarRef::Binary(&[1, 2, 3])),
                &PrimitiveType::Uuid,
                id_fn.as_ref(),
            )
            .is_err()
        );

        let ice_schema = Arc::new(
            IcebergSchema::builder()
                .with_schema_id(0)
                .with_fields(vec![
                    NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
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
        assert_eq!(
            extract_partition_value(&DataBlock::empty(), 0, &sources).unwrap(),
            IcebergStruct::from_iter([None])
        );
    }

    #[test]
    fn test_prepare_partition_batches_splits_many_partitions_and_nulls() {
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

        let ids: Vec<Option<i64>> = (0..48_i64).map(Some).collect();
        let regions: Vec<Option<String>> = (0..48_i64)
            .map(|i| (i % 6 != 5).then(|| format!("R{}", i % 6)))
            .collect();
        let srcs: Vec<Option<i32>> = (0..48_i64)
            .map(|i| (i != 47).then_some((i * 13) as i32))
            .collect();
        let multi_block = DataBlock::new_from_columns(vec![
            Int64Type::from_opt_data(ids),
            StringType::from_opt_data(regions),
            Int32Type::from_opt_data(srcs),
        ]);

        let batches =
            prepare_partition_batches(multi_block, &ice_schema, &part_spec, &arrow_schema).unwrap();
        assert!(batches.len() > MAX_CONCURRENT_PARTITION_WRITERS);
        let mut recovered: Vec<i64> = batches
            .iter()
            .flat_map(|b| {
                b.record_batch
                    .column(0)
                    .as_primitive::<arrow_array::types::Int64Type>()
                    .values()
                    .iter()
                    .copied()
                    .collect::<Vec<_>>()
            })
            .collect();
        recovered.sort_unstable();
        assert_eq!(recovered, (0..48_i64).collect::<Vec<_>>());
    }
}
