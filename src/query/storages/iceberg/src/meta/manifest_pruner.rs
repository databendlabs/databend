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

//! Manifest-level Apache Iceberg partition `FieldSummary` range pruner.
//!
//! Evaluates pushed-down predicates against `ManifestFile.partitions` (`contains_null`,
//! `contains_nan`, `lower_bound`, `upper_bound`) so large tables falling back from
//! `SnapshotManifestIndex` skip disjoint Avro manifest downloads before object-storage I/O.

use databend_common_expression::RemoteExpr;
use databend_common_expression::Scalar;
use iceberg::spec::Datum;
use iceberg::spec::FieldSummary;
use iceberg::spec::PrimitiveLiteral;
use iceberg::spec::Transform;
use iceberg::transform::create_transform_function;

use super::partition_pruner::CompiledSpecPruner;
use super::partition_pruner::SpecFieldBinding;
use super::partition_pruner::compare_primitive_literals;
use super::partition_pruner::is_order_preserving;
use super::partition_pruner::scalar_to_source_datum_range;

pub(super) fn eval_manifest_expr(
    expr: &RemoteExpr<String>,
    spec_pruner: &CompiledSpecPruner,
    summaries: &[FieldSummary],
) -> bool {
    match expr {
        RemoteExpr::Constant { scalar, .. } => {
            !matches!(scalar, Scalar::Boolean(false) | Scalar::Null)
        }
        RemoteExpr::FunctionCall { id, args, .. } => {
            let fn_name = id.name();
            match fn_name.as_ref() {
                "is_true" if args.len() == 1 => {
                    eval_manifest_expr(&args[0], spec_pruner, summaries)
                }
                "and" | "and_filters" => args
                    .iter()
                    .all(|arg| eval_manifest_expr(arg, spec_pruner, summaries)),
                "or" | "or_filters" => args
                    .iter()
                    .any(|arg| eval_manifest_expr(arg, spec_pruner, summaries)),
                "is_null" if args.len() == 1 => {
                    let Some((_, col_name, _, _)) = args[0].as_column_ref() else {
                        return true;
                    };
                    let Some(bindings) = spec_pruner.by_col_name.get(col_name) else {
                        return true;
                    };
                    bindings.iter().all(|b| {
                        summaries
                            .get(b.partition_pos)
                            .is_none_or(|s| s.contains_null)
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
                        .all(|b| eval_manifest_in_binding(b, &const_scalars, summaries))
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
                        eval_manifest_cmp_binding(b, "gte", low_scalar, summaries)
                            && eval_manifest_cmp_binding(b, "lte", high_scalar, summaries)
                    })
                }
                op @ ("eq" | "=" | "ne" | "noteq" | "!=" | "lt" | "<" | "le" | "lte" | "<="
                | "gt" | ">" | "ge" | "gte" | ">=")
                    if args.len() == 2 =>
                {
                    if let (Some((_, col_name, _, _)), Some((_, scalar, _))) =
                        (args[0].as_column_ref(), args[1].as_constant())
                    {
                        if matches!(scalar, Scalar::Null) {
                            return false;
                        }
                        let Some(bindings) = spec_pruner.by_col_name.get(col_name) else {
                            return true;
                        };
                        return bindings
                            .iter()
                            .all(|b| eval_manifest_cmp_binding(b, op, scalar, summaries));
                    }
                    if let (Some((_, scalar, _)), Some((_, col_name, _, _))) =
                        (args[0].as_constant(), args[1].as_column_ref())
                    {
                        if matches!(scalar, Scalar::Null) {
                            return false;
                        }
                        let flipped = match op {
                            "lt" | "<" => "gt",
                            "le" | "lte" | "<=" => "gte",
                            "gt" | ">" => "lt",
                            "ge" | "gte" | ">=" => "lte",
                            other => other,
                        };
                        let Some(bindings) = spec_pruner.by_col_name.get(col_name) else {
                            return true;
                        };
                        return bindings
                            .iter()
                            .all(|b| eval_manifest_cmp_binding(b, flipped, scalar, summaries));
                    }
                    true
                }
                _ => true,
            }
        }
        _ => true,
    }
}

fn decode_manifest_summary_bounds(
    binding: &SpecFieldBinding,
    summaries: &[FieldSummary],
) -> Option<(PrimitiveLiteral, PrimitiveLiteral)> {
    let summary = summaries.get(binding.partition_pos)?;
    if summary.contains_nan == Some(true) {
        return None;
    }
    let part_ty = binding.partition_type.as_ref()?;
    let (Some(low_bytes), Some(high_bytes)) = (&summary.lower_bound, &summary.upper_bound) else {
        return None;
    };
    let low = Datum::try_from_bytes(low_bytes, part_ty.clone()).ok()?;
    let high = Datum::try_from_bytes(high_bytes, part_ty.clone()).ok()?;
    Some((low.literal().clone(), high.literal().clone()))
}

fn eval_manifest_in_binding(
    binding: &SpecFieldBinding,
    scalars: &[&Scalar],
    summaries: &[FieldSummary],
) -> bool {
    let Some((min_prim, max_prim)) = decode_manifest_summary_bounds(binding, summaries) else {
        return true;
    };
    let Ok(tf) = create_transform_function(&binding.transform) else {
        return true;
    };
    let mut allowed = Vec::with_capacity(scalars.len());
    for s in scalars {
        let Some((low_datum, high_datum)) = scalar_to_source_datum_range(s, &binding.source_type)
        else {
            return true;
        };
        if low_datum != high_datum && !is_order_preserving(binding.transform) {
            return true;
        }
        let (Ok(Some(proj_low)), Ok(Some(proj_high))) = (
            tf.transform_literal(&low_datum),
            tf.transform_literal(&high_datum),
        ) else {
            return true;
        };
        allowed.push((proj_low.literal().clone(), proj_high.literal().clone()));
    }
    allowed.iter().any(|(proj_low, proj_high)| {
        compare_primitive_literals(&max_prim, proj_low).is_none_or(|o| o.is_ge())
            && compare_primitive_literals(&min_prim, proj_high).is_none_or(|o| o.is_le())
    })
}

fn eval_manifest_cmp_binding(
    binding: &SpecFieldBinding,
    op: &str,
    scalar: &Scalar,
    summaries: &[FieldSummary],
) -> bool {
    let Some((min_prim, max_prim)) = decode_manifest_summary_bounds(binding, summaries) else {
        return true;
    };
    let is_eq = matches!(op, "eq" | "=");
    let is_ne = matches!(op, "ne" | "noteq" | "!=");
    if !is_eq && !is_ne && !is_order_preserving(binding.transform) {
        return true;
    }
    if is_ne && !matches!(binding.transform, Transform::Identity) {
        return true;
    }
    let Some((low_datum, high_datum)) = scalar_to_source_datum_range(scalar, &binding.source_type)
    else {
        return true;
    };
    let is_exact_point = low_datum == high_datum;
    if !is_exact_point && (!is_order_preserving(binding.transform) || is_ne) {
        return true;
    }
    let Ok(tf) = create_transform_function(&binding.transform) else {
        return true;
    };
    let (Ok(Some(proj_low)), Ok(Some(proj_high))) = (
        tf.transform_literal(&low_datum),
        tf.transform_literal(&high_datum),
    ) else {
        return true;
    };
    let low_prim = proj_low.literal();
    let high_prim = proj_high.literal();

    match op {
        "eq" | "=" => {
            compare_primitive_literals(&max_prim, low_prim).is_none_or(|o| o.is_ge())
                && compare_primitive_literals(&min_prim, high_prim).is_none_or(|o| o.is_le())
        }
        "ne" | "noteq" | "!=" => {
            !(compare_primitive_literals(&min_prim, low_prim).is_some_and(|o| o.is_eq())
                && compare_primitive_literals(&max_prim, high_prim).is_some_and(|o| o.is_eq()))
        }
        "lt" | "<" => {
            if matches!(binding.transform, Transform::Identity) && is_exact_point {
                compare_primitive_literals(&min_prim, low_prim).is_none_or(|o| o.is_lt())
            } else {
                compare_primitive_literals(&min_prim, high_prim).is_none_or(|o| o.is_le())
            }
        }
        "le" | "lte" | "<=" => {
            compare_primitive_literals(&min_prim, high_prim).is_none_or(|o| o.is_le())
        }
        "gt" | ">" => {
            if matches!(binding.transform, Transform::Identity) && is_exact_point {
                compare_primitive_literals(&max_prim, high_prim).is_none_or(|o| o.is_gt())
            } else {
                compare_primitive_literals(&max_prim, low_prim).is_none_or(|o| o.is_ge())
            }
        }
        "ge" | "gte" | ">=" => {
            compare_primitive_literals(&max_prim, low_prim).is_none_or(|o| o.is_ge())
        }
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use databend_common_expression::FunctionID;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use iceberg::spec::FormatVersion;
    use iceberg::spec::ManifestContentType;
    use iceberg::spec::ManifestFile;
    use iceberg::spec::NestedField;
    use iceberg::spec::PartitionSpec;
    use iceberg::spec::PrimitiveType;
    use iceberg::spec::Schema as IcebergSchema;
    use iceberg::spec::SortOrder;
    use iceberg::spec::TableMetadataBuilder;
    use iceberg::spec::Type as IcebergType;
    use iceberg::spec::UnboundPartitionField;

    use super::*;
    use crate::meta::partition_pruner::IcebergPartitionPruner;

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
            args,
            generics: Vec::new(),
            return_type: DataType::Boolean,
        }
    }

    #[test]
    fn test_manifest_summary_pruner_skips_disjoint_bucket_and_day_manifests() {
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

        let ts_day_20402 = 20_402_i64 * 86_400_000_000 + 43_200_000_000;
        let filter = call_fn("and", vec![
            call_fn("eq", vec![
                col_ref("item_id", DataType::Number(NumberDataType::Int64)),
                const_expr(
                    Scalar::Number(NumberScalar::Int64(target_id)),
                    DataType::Number(NumberDataType::Int64),
                ),
            ]),
            call_fn("gte", vec![
                col_ref("created_ts", DataType::Timestamp),
                const_expr(Scalar::Timestamp(ts_day_20402), DataType::Timestamp),
            ]),
        ]);
        let pruner = IcebergPartitionPruner::try_create(&metadata, &table_schema, &filter).unwrap();
        let spec_id = metadata.default_partition_spec_id();

        let mk_mf = |b_min: i32, b_max: i32, d_min: i32, d_max: i32| ManifestFile {
            manifest_path: "s3://b/wh/t/metadata/m.avro".to_string(),
            manifest_length: 4096,
            partition_spec_id: spec_id,
            content: ManifestContentType::Data,
            sequence_number: 1,
            min_sequence_number: 1,
            added_snapshot_id: 1,
            added_files_count: Some(10),
            existing_files_count: Some(0),
            deleted_files_count: Some(0),
            added_rows_count: Some(100),
            existing_rows_count: Some(0),
            deleted_rows_count: Some(0),
            partitions: Some(vec![
                FieldSummary {
                    contains_null: false,
                    contains_nan: None,
                    lower_bound: Some(Datum::int(b_min).to_bytes().unwrap()),
                    upper_bound: Some(Datum::int(b_max).to_bytes().unwrap()),
                },
                FieldSummary {
                    contains_null: false,
                    contains_nan: None,
                    lower_bound: Some(Datum::date(d_min).to_bytes().unwrap()),
                    upper_bound: Some(Datum::date(d_max).to_bytes().unwrap()),
                },
            ]),
            key_metadata: None,
            first_row_id: Some(0),
        };

        assert!(pruner.should_keep_manifest(&mk_mf(0, 15, 20_400, 20_405)));
        assert!(!pruner.should_keep_manifest(&mk_mf(0, 15, 20_300, 20_401)));
        let other_b = if expected_bucket > 0 { 0 } else { 1 };
        assert!(!pruner.should_keep_manifest(&mk_mf(other_b, other_b, 20_402, 20_405)));
    }
}
