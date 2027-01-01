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

//! Zero-IO in-memory Apache Iceberg partition pruner for [`SnapshotManifestIndex`].
//!
//! Evaluates pushed-down predicates (`=`, `!=`, `IN`, `IS NULL`, `IS NOT NULL`, `<`, `<=`, `>`,
//! `>=`, `BETWEEN`, `AND`, `OR`) directly against each manifest entry's `(partition_spec_id,
//! partition: Struct)` tuple using Iceberg's canonical `TransformFunction`s (`Identity`,
//! `Bucket(N)`, `Truncate(W)`, `Year`, `Month`, `Day`, `Hour`), supporting partition-spec
//! evolution across historical specs in the same snapshot without falling back to uncached Avro
//! `table.scan().plan_files()`.

use std::collections::HashMap;

use databend_common_expression::RemoteExpr;
use databend_common_expression::Scalar;
use databend_common_expression::TableSchema;
use databend_common_expression::types::DecimalScalar;
use databend_common_expression::types::NumberScalar;
use iceberg::spec::Datum;
use iceberg::spec::Literal;
use iceberg::spec::PartitionSpec;
use iceberg::spec::PrimitiveLiteral;
use iceberg::spec::PrimitiveType;
use iceberg::spec::Schema as IcebergSchema;
use iceberg::spec::Struct;
use iceberg::spec::TableMetadata;
use iceberg::spec::Transform;
use iceberg::spec::Type as IcebergType;
use iceberg::transform::create_transform_function;

use crate::read::predicate::decimal_datum;

struct SpecFieldBinding {
    partition_pos: usize,
    transform: Transform,
    source_type: PrimitiveType,
}

struct CompiledSpecPruner {
    by_col_name: HashMap<String, Vec<SpecFieldBinding>>,
}

/// Evaluates a filter expression conservatively (`false` = proven disjoint, `true` = keep)
/// against per-file Iceberg partition tuples across all partition specs of a table.
pub(crate) struct IcebergPartitionPruner {
    filter: RemoteExpr<String>,
    specs: HashMap<i32, CompiledSpecPruner>,
}

impl IcebergPartitionPruner {
    pub fn try_create(
        metadata: &TableMetadata,
        table_schema: &TableSchema,
        filter: &RemoteExpr<String>,
    ) -> Option<Self> {
        let current_schema = metadata.current_schema();
        let mut id_to_name: HashMap<i32, (String, PrimitiveType)> = HashMap::new();
        for field in table_schema.fields() {
            let field_id = field.column_id as i32;
            let Some(ice_field) = current_schema.field_by_id(field_id) else {
                continue;
            };
            if ice_field.initial_default.is_some() {
                continue;
            }
            let IcebergType::Primitive(prim_ty) = ice_field.field_type.as_ref() else {
                continue;
            };
            if matches!(prim_ty, PrimitiveType::Variant) {
                continue;
            }
            id_to_name.insert(field_id, (field.name().clone(), prim_ty.clone()));
        }
        if id_to_name.is_empty() {
            return None;
        }

        let mut specs = HashMap::new();
        for spec in metadata.partition_specs_iter() {
            if let Some(compiled) = compile_spec(spec.as_ref(), current_schema, &id_to_name) {
                specs.insert(spec.spec_id(), compiled);
            }
        }
        if specs.is_empty() {
            return None;
        }

        Some(Self {
            filter: filter.clone(),
            specs,
        })
    }

    pub fn should_keep(&self, partition_spec_id: i32, partition: &Struct) -> bool {
        let Some(spec_pruner) = self.specs.get(&partition_spec_id) else {
            return true;
        };
        eval_expr(&self.filter, spec_pruner, partition)
    }
}

fn compile_spec(
    spec: &PartitionSpec,
    _current_schema: &IcebergSchema,
    id_to_name: &HashMap<i32, (String, PrimitiveType)>,
) -> Option<CompiledSpecPruner> {
    let mut by_col_name: HashMap<String, Vec<SpecFieldBinding>> = HashMap::new();
    for (pos, part_field) in spec.fields().iter().enumerate() {
        if matches!(part_field.transform, Transform::Void) {
            continue;
        }
        let Some((col_name, source_type)) = id_to_name.get(&part_field.source_id) else {
            continue;
        };
        if create_transform_function(&part_field.transform).is_err() {
            continue;
        }
        by_col_name
            .entry(col_name.clone())
            .or_default()
            .push(SpecFieldBinding {
                partition_pos: pos,
                transform: part_field.transform,
                source_type: source_type.clone(),
            });
    }
    (!by_col_name.is_empty()).then_some(CompiledSpecPruner { by_col_name })
}

fn is_order_preserving(transform: Transform) -> bool {
    matches!(
        transform,
        Transform::Identity
            | Transform::Year
            | Transform::Month
            | Transform::Day
            | Transform::Hour
            | Transform::Truncate(_)
    )
}

fn eval_expr(
    expr: &RemoteExpr<String>,
    spec_pruner: &CompiledSpecPruner,
    partition: &Struct,
) -> bool {
    match expr {
        RemoteExpr::Constant { scalar, .. } => {
            !matches!(scalar, Scalar::Boolean(false) | Scalar::Null)
        }
        RemoteExpr::FunctionCall { id, args, .. } => {
            let fn_name = id.name();
            match fn_name.as_ref() {
                "is_true" if args.len() == 1 => eval_expr(&args[0], spec_pruner, partition),
                "and" | "and_filters" => args
                    .iter()
                    .all(|arg| eval_expr(arg, spec_pruner, partition)),
                "or" | "or_filters" => args
                    .iter()
                    .any(|arg| eval_expr(arg, spec_pruner, partition)),
                "is_null" if args.len() == 1 => {
                    let Some((_, col_name, _, _)) = args[0].as_column_ref() else {
                        return true;
                    };
                    let Some(bindings) = spec_pruner.by_col_name.get(col_name) else {
                        return true;
                    };
                    // Every non-Void Iceberg transform preserves NULL (`T(NULL) == NULL`), so if a
                    // file's partition value is non-NULL, the source column cannot be NULL!
                    bindings.iter().all(|b| {
                        partition
                            .fields()
                            .get(b.partition_pos)
                            .is_none_or(Option::is_none)
                    })
                }
                "is_not_null" if args.len() == 1 => {
                    let Some((_, col_name, _, _)) = args[0].as_column_ref() else {
                        return true;
                    };
                    let Some(bindings) = spec_pruner.by_col_name.get(col_name) else {
                        return true;
                    };
                    // Only `Transform::Identity` guarantees `T(x) IS NULL => x IS NULL` (Wait: in
                    // Iceberg spec, ALL standard transforms map non-null inputs to non-null outputs
                    // and NULL to NULL!). Verify conservatively:
                    bindings.iter().all(|b| {
                        partition
                            .fields()
                            .get(b.partition_pos)
                            .is_none_or(Option::is_some)
                    })
                }
                "inlist" | "in" if args.len() >= 2 => {
                    let Some((_, col_name, _, _)) = args[0].as_column_ref() else {
                        return true;
                    };
                    let Some(bindings) = spec_pruner.by_col_name.get(col_name) else {
                        return true;
                    };
                    let mut const_scalars = Vec::with_capacity(args.len() - 1);
                    for item in &args[1..] {
                        let RemoteExpr::Constant { scalar, .. } = item else {
                            return true;
                        };
                        if matches!(scalar, Scalar::Null) {
                            continue;
                        }
                        const_scalars.push(scalar);
                    }
                    if const_scalars.is_empty() {
                        return false;
                    }
                    bindings
                        .iter()
                        .all(|b| eval_in_binding(b, &const_scalars, partition))
                }
                "between" if args.len() == 3 => {
                    let (
                        Some((_, col_name, _, _)),
                        Some((_, low_scalar, _)),
                        Some((_, high_scalar, _)),
                    ) = (
                        args[0].as_column_ref(),
                        args[1].as_constant(),
                        args[2].as_constant(),
                    )
                    else {
                        return true;
                    };
                    if matches!(low_scalar, Scalar::Null) || matches!(high_scalar, Scalar::Null) {
                        return false;
                    }
                    let Some(bindings) = spec_pruner.by_col_name.get(col_name) else {
                        return true;
                    };
                    bindings.iter().all(|b| {
                        eval_cmp_binding(b, "gte", low_scalar, partition)
                            && eval_cmp_binding(b, "lte", high_scalar, partition)
                    })
                }
                op @ ("eq" | "=" | "ne" | "noteq" | "!=" | "lt" | "<" | "le" | "lte" | "<="
                | "gt" | ">" | "ge" | "gte" | ">=")
                    if args.len() == 2 =>
                {
                    if let (Some((_, col_name, _, _)), Some((_, scalar, _))) =
                        (args[0].as_column_ref(), args[1].as_constant())
                    {
                        return eval_col_cmp(spec_pruner, col_name, op, scalar, partition);
                    }
                    if let (Some((_, scalar, _)), Some((_, col_name, _, _))) =
                        (args[0].as_constant(), args[1].as_column_ref())
                    {
                        let flipped = match op {
                            "lt" | "<" => "gt",
                            "le" | "lte" | "<=" => "gte",
                            "gt" | ">" => "lt",
                            "ge" | "gte" | ">=" => "lte",
                            other => other,
                        };
                        return eval_col_cmp(spec_pruner, col_name, flipped, scalar, partition);
                    }
                    true
                }
                _ => true,
            }
        }
        _ => true,
    }
}

fn eval_col_cmp(
    spec_pruner: &CompiledSpecPruner,
    col_name: &str,
    op: &str,
    scalar: &Scalar,
    partition: &Struct,
) -> bool {
    if matches!(scalar, Scalar::Null) {
        return false;
    }
    let Some(bindings) = spec_pruner.by_col_name.get(col_name) else {
        return true;
    };
    bindings
        .iter()
        .all(|b| eval_cmp_binding(b, op, scalar, partition))
}

fn eval_in_binding(binding: &SpecFieldBinding, scalars: &[&Scalar], partition: &Struct) -> bool {
    let Some(part_slot) = partition.fields().get(binding.partition_pos) else {
        return true;
    };
    let Some(Literal::Primitive(actual_prim)) = part_slot.as_ref() else {
        // Partition value is NULL -> `NULL IN (non-null constants)` is never TRUE.
        return false;
    };
    let Ok(tf) = create_transform_function(&binding.transform) else {
        return true;
    };
    let mut allowed = Vec::with_capacity(scalars.len());
    for s in scalars {
        let Some(datum) = scalar_to_source_datum(s, &binding.source_type) else {
            return true;
        };
        let Ok(Some(proj_datum)) = tf.transform_literal(&datum) else {
            return true;
        };
        allowed.push(proj_datum.literal().clone());
    }
    allowed.iter().any(|cand| cand == actual_prim)
}

fn eval_cmp_binding(
    binding: &SpecFieldBinding,
    op: &str,
    scalar: &Scalar,
    partition: &Struct,
) -> bool {
    let Some(part_slot) = partition.fields().get(binding.partition_pos) else {
        return true;
    };
    let Some(Literal::Primitive(actual_prim)) = part_slot.as_ref() else {
        // Partition value is NULL -> comparison with non-null constant cannot be TRUE.
        return false;
    };

    let is_eq = matches!(op, "eq" | "=");
    let is_ne = matches!(op, "ne" | "noteq" | "!=");
    if !is_eq && !is_ne && !is_order_preserving(binding.transform) {
        return true;
    }
    // Non-injective transforms (`Bucket`, `Truncate`, `Year`, `Month`, `Day`, `Hour`) map multiple
    // distinct source values to the same partition bucket, so `col != c` may still match other
    // values in the same bucket unless `transform == Identity`!
    if is_ne && !matches!(binding.transform, Transform::Identity) {
        return true;
    }

    let Some(datum) = scalar_to_source_datum(scalar, &binding.source_type) else {
        return true;
    };
    let Ok(tf) = create_transform_function(&binding.transform) else {
        return true;
    };
    let Ok(Some(proj_datum)) = tf.transform_literal(&datum) else {
        return true;
    };
    let target_prim = proj_datum.literal();

    let Some(ord) = compare_primitive_literals(actual_prim, target_prim) else {
        return true;
    };

    match op {
        "eq" | "=" => ord.is_eq(),
        "ne" | "noteq" | "!=" => ord.is_ne(),
        // Monotonic non-decreasing transform `T`: `x < c => T(x) <= T(c)` (inclusive projection!).
        // Strict `<` is valid ONLY for injective `Transform::Identity`.
        "lt" | "<" => {
            if matches!(binding.transform, Transform::Identity) {
                ord.is_lt()
            } else {
                ord.is_le()
            }
        }
        "le" | "lte" | "<=" => ord.is_le(),
        "gt" | ">" => {
            if matches!(binding.transform, Transform::Identity) {
                ord.is_gt()
            } else {
                ord.is_ge()
            }
        }
        "ge" | "gte" | ">=" => ord.is_ge(),
        _ => true,
    }
}

fn compare_primitive_literals(
    lhs: &PrimitiveLiteral,
    rhs: &PrimitiveLiteral,
) -> Option<std::cmp::Ordering> {
    match (lhs, rhs) {
        (PrimitiveLiteral::Boolean(a), PrimitiveLiteral::Boolean(b)) => Some(a.cmp(b)),
        (PrimitiveLiteral::Int(a), PrimitiveLiteral::Int(b)) => Some(a.cmp(b)),
        (PrimitiveLiteral::Long(a), PrimitiveLiteral::Long(b)) => Some(a.cmp(b)),
        (PrimitiveLiteral::Int128(a), PrimitiveLiteral::Int128(b)) => Some(a.cmp(b)),
        (PrimitiveLiteral::UInt128(a), PrimitiveLiteral::UInt128(b)) => Some(a.cmp(b)),
        (PrimitiveLiteral::String(a), PrimitiveLiteral::String(b)) => Some(a.cmp(b)),
        (PrimitiveLiteral::Binary(a), PrimitiveLiteral::Binary(b)) => Some(a.cmp(b)),
        _ => None,
    }
}

fn scalar_to_source_datum(scalar: &Scalar, source_type: &PrimitiveType) -> Option<Datum> {
    match (source_type, scalar) {
        (PrimitiveType::Boolean, Scalar::Boolean(v)) => Some(Datum::bool(*v)),
        (PrimitiveType::Int, Scalar::Number(num)) => {
            let v: i32 = match num {
                NumberScalar::Int8(x) => (*x).into(),
                NumberScalar::Int16(x) => (*x).into(),
                NumberScalar::Int32(x) => *x,
                NumberScalar::Int64(x) => i32::try_from(*x).ok()?,
                NumberScalar::UInt8(x) => (*x).into(),
                NumberScalar::UInt16(x) => (*x).into(),
                NumberScalar::UInt32(x) => i32::try_from(*x).ok()?,
                NumberScalar::UInt64(x) => i32::try_from(*x).ok()?,
                _ => return None,
            };
            Some(Datum::int(v))
        }
        (PrimitiveType::Long, Scalar::Number(num)) => {
            let v: i64 = match num {
                NumberScalar::Int8(x) => (*x).into(),
                NumberScalar::Int16(x) => (*x).into(),
                NumberScalar::Int32(x) => (*x).into(),
                NumberScalar::Int64(x) => *x,
                NumberScalar::UInt8(x) => (*x).into(),
                NumberScalar::UInt16(x) => (*x).into(),
                NumberScalar::UInt32(x) => (*x).into(),
                NumberScalar::UInt64(x) => i64::try_from(*x).ok()?,
                _ => return None,
            };
            Some(Datum::long(v))
        }
        (PrimitiveType::Date, Scalar::Date(d)) => Some(Datum::date(*d)),
        (PrimitiveType::Timestamp, Scalar::Timestamp(ts) | Scalar::TimestampNtz(ts)) => {
            Some(Datum::timestamp_micros(*ts))
        }
        (PrimitiveType::Timestamptz, Scalar::Timestamp(ts) | Scalar::TimestampNtz(ts)) => {
            Some(Datum::timestamptz_micros(*ts))
        }
        (PrimitiveType::Timestamptz, Scalar::TimestampTz(ts)) => {
            Some(Datum::timestamptz_micros(ts.timestamp()))
        }
        (PrimitiveType::TimestampNs, Scalar::Timestamp(ts) | Scalar::TimestampNtz(ts)) => {
            Some(Datum::timestamp_nanos(ts.checked_mul(1_000)?))
        }
        (PrimitiveType::TimestamptzNs, Scalar::Timestamp(ts) | Scalar::TimestampNtz(ts)) => {
            Some(Datum::timestamptz_nanos(ts.checked_mul(1_000)?))
        }
        (PrimitiveType::TimestamptzNs, Scalar::TimestampTz(ts)) => {
            Some(Datum::timestamptz_nanos(ts.timestamp().checked_mul(1_000)?))
        }
        (PrimitiveType::String, Scalar::String(s)) => Some(Datum::string(s.as_str())),
        (PrimitiveType::Binary, Scalar::Binary(b)) => Some(Datum::binary(b.clone())),
        (PrimitiveType::Fixed(len), Scalar::Binary(b)) if b.len() == *len as usize => {
            Some(Datum::fixed(b.clone()))
        }
        (PrimitiveType::Decimal { precision, scale }, Scalar::Decimal(dec)) => {
            let target_p = u8::try_from(*precision).ok()?;
            let target_s = u8::try_from(*scale).ok()?;
            let (raw, src_s): (i128, u8) = match dec {
                DecimalScalar::Decimal64(v, sz) => (*v as i128, sz.scale()),
                DecimalScalar::Decimal128(v, sz) => (*v, sz.scale()),
                DecimalScalar::Decimal256(v, sz) => (i128::try_from(v.0).ok()?, sz.scale()),
            };
            let rescaled = if target_s >= src_s {
                let factor = 10_i128.checked_pow((target_s - src_s) as u32)?;
                raw.checked_mul(factor)?
            } else {
                let factor = 10_i128.checked_pow((src_s - target_s) as u32)?;
                if raw % factor != 0 {
                    return None;
                }
                raw / factor
            };
            decimal_datum(rescaled, target_p, target_s)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::FunctionID;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;
    use iceberg::spec::FormatVersion;
    use iceberg::spec::NestedField;
    use iceberg::spec::SortOrder;
    use iceberg::spec::TableMetadataBuilder;
    use iceberg::spec::UnboundPartitionField;

    use super::*;

    fn col_ref(name: &str, dt: DataType) -> RemoteExpr<String> {
        RemoteExpr::ColumnRef {
            span: None,
            id: name.to_string(),
            data_type: dt,
            display_name: name.to_string(),
        }
    }

    fn const_expr(scalar: Scalar, dt: DataType) -> RemoteExpr<String> {
        RemoteExpr::Constant {
            span: None,
            scalar,
            data_type: dt,
        }
    }

    fn call_fn(name: &str, args: Vec<RemoteExpr<String>>) -> RemoteExpr<String> {
        RemoteExpr::FunctionCall {
            span: None,
            id: Box::new(FunctionID::Builtin {
                name: name.to_string(),
                id: 0,
            }),
            generics: vec![],
            args,
            return_type: DataType::Boolean,
        }
    }

    #[test]
    fn test_bucket_and_day_partition_pruner_handles_eq_in_range_and_null_partitions() {
        let ice_schema = IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::optional(1, "item_id", IcebergType::Primitive(PrimitiveType::Long))
                    .into(),
                NestedField::optional(
                    2,
                    "created_ts",
                    IcebergType::Primitive(PrimitiveType::Timestamp),
                )
                .into(),
            ])
            .build()
            .unwrap();
        let spec = PartitionSpec::builder(ice_schema.clone())
            .with_spec_id(1)
            .add_unbound_fields(vec![
                UnboundPartitionField {
                    source_id: 1,
                    field_id: Some(1000),
                    name: "item_id_bucket".to_string(),
                    transform: Transform::Bucket(16),
                },
                UnboundPartitionField {
                    source_id: 2,
                    field_id: Some(1001),
                    name: "created_ts_day".to_string(),
                    transform: Transform::Day,
                },
            ])
            .unwrap()
            .build()
            .unwrap();
        let metadata = TableMetadataBuilder::new(
            ice_schema,
            spec,
            SortOrder::unsorted_order(),
            "s3://b/wh/t".to_string(),
            FormatVersion::V3,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        let table_schema = TableSchema::new_from_column_ids(
            vec![
                TableField::new_from_column_id(
                    "item_id",
                    TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int64))),
                    1,
                ),
                TableField::new_from_column_id(
                    "created_ts",
                    TableDataType::Nullable(Box::new(TableDataType::Timestamp)),
                    2,
                ),
            ],
            Default::default(),
            3,
        );

        let bucket_tf = create_transform_function(&Transform::Bucket(16)).unwrap();
        let target_id = 1_094_579_238_i64;
        let expected_bucket = match bucket_tf
            .transform_literal(&Datum::long(target_id))
            .unwrap()
            .unwrap()
            .literal()
        {
            PrimitiveLiteral::Int(b) => *b,
            other => panic!("unexpected bucket literal: {other:?}"),
        };
        let other_bucket = (expected_bucket + 1) % 16;

        // `WHERE item_id = 1094579238 AND created_ts >= 2025-11-10T12:00:00Z`
        // Day(2025-11-10) = 20402 days since epoch; a file in day 20402 MUST survive `>` / `>=`
        // inclusive projection, while day 20401 is pruned!
        let ts_2025_11_10_noon = 20_402_i64 * 86_400_000_000 + 43_200_000_000;
        let filter = call_fn("and", vec![
            call_fn("eq", vec![
                col_ref("item_id", DataType::Number(NumberDataType::Int64)),
                const_expr(
                    Scalar::Number(NumberScalar::Int64(target_id)),
                    DataType::Number(NumberDataType::Int64),
                ),
            ]),
            call_fn("gt", vec![
                col_ref("created_ts", DataType::Timestamp),
                const_expr(Scalar::Timestamp(ts_2025_11_10_noon), DataType::Timestamp),
            ]),
        ]);

        let pruner = IcebergPartitionPruner::try_create(&metadata, &table_schema, &filter).unwrap();
        let spec_id = metadata.default_partition_spec_id();

        // Matching bucket + same day (inclusive projection for strict `>`!) -> KEPT.
        let matching_part = Struct::from_iter([
            Some(Literal::int(expected_bucket)),
            Some(Literal::int(20_402)),
        ]);
        assert!(pruner.should_keep(spec_id, &matching_part));

        // Wrong bucket -> PRUNED.
        let wrong_bucket_part =
            Struct::from_iter([Some(Literal::int(other_bucket)), Some(Literal::int(20_402))]);
        assert!(!pruner.should_keep(spec_id, &wrong_bucket_part));

        // Earlier day (20401 < 20402) -> PRUNED.
        let old_day_part = Struct::from_iter([
            Some(Literal::int(expected_bucket)),
            Some(Literal::int(20_401)),
        ]);
        assert!(!pruner.should_keep(spec_id, &old_day_part));

        // NULL bucket partition -> PRUNED on `item_id = ...`, KEPT on `item_id IS NULL`.
        let null_part = Struct::from_iter([None, Some(Literal::int(20_402))]);
        assert!(!pruner.should_keep(spec_id, &null_part));

        let is_null_filter = call_fn("is_null", vec![col_ref(
            "item_id",
            DataType::Nullable(Box::new(DataType::Number(NumberDataType::Int64))),
        )]);
        let null_pruner =
            IcebergPartitionPruner::try_create(&metadata, &table_schema, &is_null_filter).unwrap();
        assert!(null_pruner.should_keep(spec_id, &null_part));
        assert!(!null_pruner.should_keep(spec_id, &matching_part));
    }
}
