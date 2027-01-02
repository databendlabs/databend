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
use iceberg::spec::FieldSummary;
use iceberg::spec::Literal;
use iceberg::spec::ManifestFile;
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
    partition_type: Option<PrimitiveType>,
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

    /// Evaluates the pushed-down filter against a `ManifestFile`'s partition `FieldSummary`
    /// bounds (`contains_null`, `lower_bound`, `upper_bound`) so fallback scan planners can skip
    /// entire disjoint manifests before downloading or decoding Avro.
    pub fn should_keep_manifest(&self, mf: &ManifestFile) -> bool {
        let (Some(spec_pruner), Some(summaries)) = (
            self.specs.get(&mf.partition_spec_id),
            mf.partitions.as_deref(),
        ) else {
            return true;
        };
        eval_manifest_expr(&self.filter, spec_pruner, summaries)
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
        let partition_type = part_field
            .transform
            .result_type(&IcebergType::Primitive(source_type.clone()))
            .ok()
            .and_then(|ty| match ty {
                IcebergType::Primitive(p) => Some(p),
                _ => None,
            });
        by_col_name
            .entry(col_name.clone())
            .or_default()
            .push(SpecFieldBinding {
                partition_pos: pos,
                transform: part_field.transform,
                source_type: source_type.clone(),
                partition_type,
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
    allowed.iter().any(|(low, high)| {
        if low == high {
            actual_prim == low
        } else {
            compare_primitive_literals(actual_prim, low).is_none_or(|o| o.is_ge())
                && compare_primitive_literals(actual_prim, high).is_none_or(|o| o.is_le())
        }
    })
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

    let (Some(ord_low), Some(ord_high)) = (
        compare_primitive_literals(actual_prim, low_prim),
        compare_primitive_literals(actual_prim, high_prim),
    ) else {
        return true;
    };

    match op {
        "eq" | "=" => ord_low.is_ge() && ord_high.is_le(),
        "ne" | "noteq" | "!=" => ord_low.is_ne(),
        // Monotonic non-decreasing transform `T`: `x < c => T(x) <= T(c_high)` (inclusive projection!).
        // Strict `<` is valid ONLY for injective `Transform::Identity` with an exact point literal.
        "lt" | "<" => {
            if matches!(binding.transform, Transform::Identity) && is_exact_point {
                ord_low.is_lt()
            } else {
                ord_high.is_le()
            }
        }
        "le" | "lte" | "<=" => ord_high.is_le(),
        "gt" | ">" => {
            if matches!(binding.transform, Transform::Identity) && is_exact_point {
                ord_high.is_gt()
            } else {
                ord_low.is_ge()
            }
        }
        "ge" | "gte" | ">=" => ord_low.is_ge(),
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

fn eval_manifest_expr(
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
) -> Option<Result<(PrimitiveLiteral, PrimitiveLiteral), ()>> {
    let summary = summaries.get(binding.partition_pos)?;
    if summary.contains_nan == Some(true) {
        return None;
    }
    let part_ty = binding.partition_type.as_ref()?;
    match (&summary.lower_bound, &summary.upper_bound) {
        (Some(low_bytes), Some(high_bytes)) => {
            let low = Datum::try_from_bytes(low_bytes, part_ty.clone()).ok()?;
            let high = Datum::try_from_bytes(high_bytes, part_ty.clone()).ok()?;
            Some(Ok((low.literal().clone(), high.literal().clone())))
        }
        // Only when `lower_bound` and `upper_bound` are both absent AND `!contains_null` could a
        // writer have omitted bounds; when `contains_null` is true without bounds, either all
        // entries are NULL or bounds were omitted, so only prune when we have decoded bounds.
        _ => None,
    }
}

fn eval_manifest_in_binding(
    binding: &SpecFieldBinding,
    scalars: &[&Scalar],
    summaries: &[FieldSummary],
) -> bool {
    let Some(Ok((min_prim, max_prim))) = decode_manifest_summary_bounds(binding, summaries) else {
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
    let Some(Ok((min_prim, max_prim))) = decode_manifest_summary_bounds(binding, summaries) else {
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

/// Projects a microsecond-precision SQL timestamp `ts_us` to an inclusive nanosecond interval
/// `[low_ns, high_ns]` covering every nanosecond value that maps to `ts_us` under either
/// Euclidean floor (`div_euclid(1_000)`) or truncation toward zero (`/ 1_000`).
fn micros_to_nanos_inclusive_range(ts_us: i64) -> Option<(i64, i64)> {
    let base = ts_us.checked_mul(1_000)?;
    let low = if ts_us > 0 {
        base
    } else {
        base.checked_sub(999)?
    };
    let high = base.checked_add(999)?;
    Some((low, high))
}

fn scalar_to_source_datum_range(
    scalar: &Scalar,
    source_type: &PrimitiveType,
) -> Option<(Datum, Datum)> {
    let point = |d: Datum| Some((d.clone(), d));
    match (source_type, scalar) {
        (PrimitiveType::Boolean, Scalar::Boolean(v)) => point(Datum::bool(*v)),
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
            point(Datum::int(v))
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
            point(Datum::long(v))
        }
        (PrimitiveType::Date, Scalar::Date(d)) => point(Datum::date(*d)),
        (PrimitiveType::Timestamp, Scalar::Timestamp(ts) | Scalar::TimestampNtz(ts)) => {
            point(Datum::timestamp_micros(*ts))
        }
        (PrimitiveType::Timestamptz, Scalar::Timestamp(ts) | Scalar::TimestampNtz(ts)) => {
            point(Datum::timestamptz_micros(*ts))
        }
        (PrimitiveType::Timestamptz, Scalar::TimestampTz(ts)) => {
            point(Datum::timestamptz_micros(ts.timestamp()))
        }
        (PrimitiveType::TimestampNs, Scalar::Timestamp(ts) | Scalar::TimestampNtz(ts)) => {
            let (low, high) = micros_to_nanos_inclusive_range(*ts)?;
            Some((Datum::timestamp_nanos(low), Datum::timestamp_nanos(high)))
        }
        (PrimitiveType::TimestamptzNs, Scalar::Timestamp(ts) | Scalar::TimestampNtz(ts)) => {
            let (low, high) = micros_to_nanos_inclusive_range(*ts)?;
            Some((
                Datum::timestamptz_nanos(low),
                Datum::timestamptz_nanos(high),
            ))
        }
        (PrimitiveType::TimestamptzNs, Scalar::TimestampTz(ts)) => {
            let (low, high) = micros_to_nanos_inclusive_range(ts.timestamp())?;
            Some((
                Datum::timestamptz_nanos(low),
                Datum::timestamptz_nanos(high),
            ))
        }
        (PrimitiveType::String, Scalar::String(s)) => point(Datum::string(s.as_str())),
        (PrimitiveType::Binary, Scalar::Binary(b)) => point(Datum::binary(b.clone())),
        (PrimitiveType::Fixed(len), Scalar::Binary(b)) if b.len() == *len as usize => {
            point(Datum::fixed(b.clone()))
        }
        (PrimitiveType::Uuid, Scalar::Binary(b)) => {
            let bytes: [u8; 16] = b.as_slice().try_into().ok()?;
            point(Datum::uuid(uuid::Uuid::from_bytes(bytes)))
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
            point(decimal_datum(rescaled, target_p, target_s)?)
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

    #[test]
    fn test_v3_nanosecond_timestamp_partition_pruner_projects_conservatively() {
        let ice_schema = IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::optional(
                    1,
                    "ts_ns",
                    IcebergType::Primitive(PrimitiveType::TimestampNs),
                )
                .into(),
                NestedField::optional(
                    2,
                    "tstz_ns",
                    IcebergType::Primitive(PrimitiveType::TimestamptzNs),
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
                    name: "ts_ns".to_string(),
                    transform: Transform::Identity,
                },
                UnboundPartitionField {
                    source_id: 2,
                    field_id: Some(1001),
                    name: "tstz_ns_bucket".to_string(),
                    transform: Transform::Bucket(16),
                },
            ])
            .unwrap()
            .build()
            .unwrap();
        let metadata = TableMetadataBuilder::new(
            ice_schema,
            spec,
            SortOrder::unsorted_order(),
            "s3://b/wh/t_ns".to_string(),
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
                    "ts_ns",
                    TableDataType::Nullable(Box::new(TableDataType::Timestamp)),
                    1,
                ),
                TableField::new_from_column_id(
                    "tstz_ns",
                    TableDataType::Nullable(Box::new(TableDataType::Timestamp)),
                    2,
                ),
            ],
            Default::default(),
            3,
        );
        let spec_id = metadata.default_partition_spec_id();

        // Sub-microsecond `1,500 ns` maps to SQL `1 us` -> `WHERE ts_ns = 1` MUST keep `1,500 ns`
        // and prune `5,000 ns`, while `Bucket(16)` on `tstz_ns = 1` stays unpruned conservatively.
        let eq_one_us = call_fn("and", vec![
            call_fn("eq", vec![
                col_ref("ts_ns", DataType::Timestamp),
                const_expr(Scalar::Timestamp(1), DataType::Timestamp),
            ]),
            call_fn("eq", vec![
                col_ref("tstz_ns", DataType::Timestamp),
                const_expr(Scalar::Timestamp(1), DataType::Timestamp),
            ]),
        ]);
        let pruner =
            IcebergPartitionPruner::try_create(&metadata, &table_schema, &eq_one_us).unwrap();
        assert!(pruner.should_keep(
            spec_id,
            &Struct::from_iter([Some(Literal::long(1_500)), Some(Literal::int(7))])
        ));
        assert!(!pruner.should_keep(
            spec_id,
            &Struct::from_iter([Some(Literal::long(5_000)), Some(Literal::int(7))])
        ));

        // Pre-1970 negative sub-microsecond `-1,500 ns` maps to `-1 us` (truncation) or `-2 us`
        // (Euclidean floor) -> both `= -1` and `= -2` keep `-1,500 ns`, while `= -5` prunes it.
        for candidate_us in [-1_i64, -2_i64] {
            let f = call_fn("eq", vec![
                col_ref("ts_ns", DataType::Timestamp),
                const_expr(Scalar::Timestamp(candidate_us), DataType::Timestamp),
            ]);
            let p = IcebergPartitionPruner::try_create(&metadata, &table_schema, &f).unwrap();
            assert!(p.should_keep(
                spec_id,
                &Struct::from_iter([Some(Literal::long(-1_500)), Some(Literal::int(0))])
            ));
        }
        let far_neg = call_fn("eq", vec![
            col_ref("ts_ns", DataType::Timestamp),
            const_expr(Scalar::Timestamp(-5), DataType::Timestamp),
        ]);
        let p_far = IcebergPartitionPruner::try_create(&metadata, &table_schema, &far_neg).unwrap();
        assert!(!p_far.should_keep(
            spec_id,
            &Struct::from_iter([Some(Literal::long(-1_500)), Some(Literal::int(0))])
        ));
    }

    #[test]
    fn test_manifest_summary_pruner_skips_disjoint_bucket_and_day_manifests() {
        use iceberg::spec::ManifestContentType;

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

        // Manifest covering bucket [0, 15] and days [20400, 20405] overlaps -> KEEP.
        assert!(pruner.should_keep_manifest(&mk_mf(0, 15, 20_400, 20_405)));
        // Manifest covering only days [20300, 20401] is strictly before day 20402 -> PRUNE!
        assert!(!pruner.should_keep_manifest(&mk_mf(0, 15, 20_300, 20_401)));
        // Manifest covering single disjoint bucket -> PRUNE!
        let other_b = if expected_bucket > 0 { 0 } else { 1 };
        assert!(!pruner.should_keep_manifest(&mk_mf(other_b, other_b, 20_402, 20_405)));
    }
}
