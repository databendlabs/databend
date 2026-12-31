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

use databend_common_expression::RemoteExpr;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchema;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalScalar;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberScalar;
use iceberg::expr::Predicate;
use iceberg::expr::Reference;
use iceberg::spec::Datum;
use iceberg::spec::PrimitiveType;
use iceberg::spec::Schema as IcebergSchema;
use iceberg::spec::Type as IcebergType;
use log::debug;

#[derive(Clone, Debug)]
struct ResolvedColumn {
    reference: String,
    table_type: TableDataType,
    snapshot_type: Option<PrimitiveType>,
}

pub struct PredicateBuilder {
    references: HashMap<String, Option<ResolvedColumn>>,
}

impl PredicateBuilder {
    pub fn new(schema: &TableSchema) -> Self {
        let mut references = HashMap::new();
        for field in schema.fields() {
            collect_references(
                field.data_type(),
                field.name(),
                field.name(),
                &mut references,
            );
        }
        Self { references }
    }

    fn resolved(&self, name: &str) -> Option<&ResolvedColumn> {
        self.references.get(name)?.as_ref()
    }

    fn reference(&self, name: &str) -> Option<Reference> {
        self.resolved(name).map(|c| Reference::new(&c.reference))
    }

    /// iceberg-rust binds predicates against the scanned snapshot's schema,
    /// which can differ from the current schema after renames, added columns or
    /// type promotion. Translate each current reference through its field ID.
    /// Fields absent from the snapshot, or whose type changed, are left
    /// unpushed so binding can never fail or compare against a different type.
    pub fn bind_to_snapshot(mut self, current: &IcebergSchema, snapshot: &IcebergSchema) -> Self {
        for resolved in self.references.values_mut() {
            *resolved = resolved.take().and_then(|mut col| {
                let id = current.field_id_by_name(&col.reference)?;
                let current_field = current.field_by_id(id)?;
                let snapshot_field = snapshot.field_by_id(id)?;
                if current_field.field_type != snapshot_field.field_type
                    || current_field.initial_default.is_some()
                    || snapshot_field.initial_default.is_some()
                {
                    return None;
                }
                let IcebergType::Primitive(prim_ty) = snapshot_field.field_type.as_ref() else {
                    return None;
                };
                if matches!(
                    prim_ty,
                    PrimitiveType::Variant
                        | PrimitiveType::TimestampNs
                        | PrimitiveType::TimestamptzNs
                ) {
                    return None;
                }
                col.reference = snapshot.name_by_field_id(id)?.to_owned();
                col.snapshot_type = Some(prim_ty.clone());
                Some(col)
            });
        }
        self
    }

    pub fn build(&self, expr: &RemoteExpr<String>) -> (bool, Predicate) {
        match expr {
            RemoteExpr::Constant {
                span: _,
                scalar,
                data_type,
            } if data_type.remove_nullable() == DataType::Boolean => {
                let value = scalar.as_boolean();
                let is_true = value.copied().unwrap_or(false);
                if is_true {
                    (false, Predicate::AlwaysTrue)
                } else {
                    (false, Predicate::AlwaysFalse)
                }
            }

            // is_true
            RemoteExpr::FunctionCall { id, args, .. }
                if args.len() == 1 && id.name().as_ref() == "is_true" =>
            {
                self.build(&args[0])
            }

            // unary (`is_null`, `is_not_null`)
            RemoteExpr::FunctionCall { id, args, .. }
                if args.len() == 1 && matches!(args[0], RemoteExpr::ColumnRef { .. }) =>
            {
                let (_, name, _, _) = args[0].as_column_ref().unwrap();
                let Some(r) = self.reference(name) else {
                    return (true, Predicate::AlwaysTrue);
                };
                if let Some(op) = build_unary(r, id.name().as_ref()) {
                    return (false, op);
                }
                (true, Predicate::AlwaysTrue)
            }

            // not
            RemoteExpr::FunctionCall { id, args, .. }
                if args.len() == 1 && id.name().as_ref() == "not" =>
            {
                let (uncertain, predicate) = self.build(&args[0]);
                if uncertain {
                    return (true, Predicate::AlwaysTrue);
                }

                let predicate = match predicate {
                    Predicate::AlwaysTrue => Predicate::AlwaysFalse,
                    Predicate::AlwaysFalse => Predicate::AlwaysTrue,
                    _ => predicate.negate(),
                };

                (false, predicate)
            }

            // logical operators
            RemoteExpr::FunctionCall { id, args, .. }
                if args.len() >= 2
                    && ["and", "and_filters", "or", "or_filters"].contains(&id.name().as_ref()) =>
            {
                let is_and = matches!(id.name().as_ref(), "and" | "and_filters");
                let initial = if is_and {
                    Predicate::AlwaysTrue
                } else {
                    Predicate::AlwaysFalse
                };

                let mut uncertain = false;
                let mut predicate = initial;
                for arg in args {
                    let (arg_uncertain, arg_predicate) = self.build(arg);
                    if !is_and && arg_uncertain {
                        return (true, Predicate::AlwaysTrue);
                    }
                    uncertain |= arg_uncertain;
                    predicate = if is_and {
                        predicate.and(arg_predicate)
                    } else {
                        predicate.or(arg_predicate)
                    };
                }

                (uncertain, predicate)
            }

            // IN / NOT IN (`inlist`, `in`, `not_inlist`, `not_in`)
            RemoteExpr::FunctionCall { id, args, .. }
                if args.len() >= 2
                    && matches!(
                        id.name().as_ref(),
                        "inlist" | "in" | "not_inlist" | "not_in"
                    )
                    && matches!(args[0], RemoteExpr::ColumnRef { .. }) =>
            {
                let (_, name, _, _) = args[0].as_column_ref().unwrap();
                let Some(col) = self.resolved(name) else {
                    return (true, Predicate::AlwaysTrue);
                };
                let r = Reference::new(&col.reference);
                let is_not_in = matches!(id.name().as_ref(), "not_inlist" | "not_in");
                let mut literals = Vec::with_capacity(args.len() - 1);
                let mut saw_null = false;
                for arg in &args[1..] {
                    let RemoteExpr::Constant { scalar, .. } = arg else {
                        return (true, Predicate::AlwaysTrue);
                    };
                    if matches!(scalar, Scalar::Null) {
                        if is_not_in {
                            // `col NOT IN (..., NULL)` has SQL 3-valued UNKNOWN/FALSE semantics;
                            // leave uncertain so outer `NOT` or `OR` never misevaluates it.
                            return (true, Predicate::AlwaysTrue);
                        }
                        saw_null = true;
                        continue;
                    }
                    let Some(datum) = scalar_to_datum_for_column(scalar, col) else {
                        return (true, Predicate::AlwaysTrue);
                    };
                    literals.push(datum);
                }
                if literals.is_empty() {
                    return (saw_null, Predicate::AlwaysFalse);
                }
                let pred = if is_not_in {
                    r.is_not_in(literals)
                } else {
                    r.is_in(literals)
                };
                // If an `IN` list skipped a NULL item, mark uncertain so `NOT (col IN (1, NULL))`
                // stays unpushed while positive `col IN (1, NULL)` still prunes to `col IN (1)`.
                (saw_null, pred)
            }

            // BETWEEN (`between(col, low, high)`)
            RemoteExpr::FunctionCall { id, args, .. }
                if args.len() == 3
                    && id.name().as_ref() == "between"
                    && matches!(args[0], RemoteExpr::ColumnRef { .. })
                    && matches!(args[1], RemoteExpr::Constant { .. })
                    && matches!(args[2], RemoteExpr::Constant { .. }) =>
            {
                let (_, name, _, _) = args[0].as_column_ref().unwrap();
                let Some(col) = self.resolved(name) else {
                    return (true, Predicate::AlwaysTrue);
                };
                let r = Reference::new(&col.reference);
                let (_, low_scalar, _) = args[1].as_constant().unwrap();
                let (_, high_scalar, _) = args[2].as_constant().unwrap();
                if let (Some(low), Some(high)) = (
                    scalar_to_datum_for_column(low_scalar, col),
                    scalar_to_datum_for_column(high_scalar, col),
                ) {
                    let pred = r
                        .clone()
                        .greater_than_or_equal_to(low)
                        .and(r.less_than_or_equal_to(high));
                    return (false, pred);
                }
                (true, Predicate::AlwaysTrue)
            }

            // binary {a op datum}
            RemoteExpr::FunctionCall { id, args, .. }
                if args.len() == 2
                    && matches!(args[0], RemoteExpr::ColumnRef { .. })
                    && matches!(args[1], RemoteExpr::Constant { .. }) =>
            {
                let (_, name, _, _) = args[0].as_column_ref().unwrap();
                let Some(col) = self.resolved(name) else {
                    return (true, Predicate::AlwaysTrue);
                };
                let r = Reference::new(&col.reference);
                let (_, constant_scalar, _) = args[1].as_constant().unwrap();
                let op_name = id.name();
                if matches!(op_name.as_ref(), "starts_with" | "like")
                    && let Scalar::String(pattern) = constant_scalar
                    && matches!(col.table_type, TableDataType::String)
                    && let Some((uncertain, pred)) =
                        build_prefix_match(r.clone(), op_name.as_ref(), pattern)
                {
                    return (uncertain, pred);
                }

                if let Some(datum) = scalar_to_datum_for_column(constant_scalar, col)
                    && let Some(op) = build_binary(r, op_name.as_ref(), datum)
                {
                    return (false, op);
                }
                (true, Predicate::AlwaysTrue)
            }

            // binary {datum op a}
            RemoteExpr::FunctionCall { id, args, .. }
                if args.len() == 2
                    && matches!(args[1], RemoteExpr::ColumnRef { .. })
                    && matches!(args[0], RemoteExpr::Constant { .. }) =>
            {
                let val = args[0].as_constant().unwrap();
                let (_, name, _, _) = args[1].as_column_ref().unwrap();
                let Some(col) = self.resolved(name) else {
                    return (true, Predicate::AlwaysTrue);
                };
                if let Some(datum) = scalar_to_datum_for_column(val.1, col)
                    && let Some(op) = build_reverse_binary(
                        Reference::new(&col.reference),
                        id.name().as_ref(),
                        datum,
                    )
                {
                    return (false, op);
                }
                (true, Predicate::AlwaysTrue)
            }

            v => {
                debug!("predicate build for {v:?} is not supported yet");
                (true, Predicate::AlwaysTrue)
            }
        }
    }
}

fn collect_references(
    data_type: &TableDataType,
    flat_name: &str,
    reference: &str,
    references: &mut HashMap<String, Option<ResolvedColumn>>,
) {
    if let TableDataType::Nullable(inner) = data_type {
        return collect_references(inner, flat_name, reference, references);
    }
    if matches!(data_type, TableDataType::Variant) {
        return;
    }
    references
        .entry(flat_name.to_owned())
        .and_modify(|existing| {
            if existing.as_ref().map(|c| c.reference.as_str()) != Some(reference) {
                *existing = None;
            }
        })
        .or_insert_with(|| {
            Some(ResolvedColumn {
                reference: reference.to_owned(),
                table_type: data_type.clone(),
                snapshot_type: None,
            })
        });
    if let TableDataType::Tuple {
        fields_name,
        fields_type,
    } = data_type
    {
        for (name, ty) in fields_name.iter().zip(fields_type) {
            collect_references(
                ty,
                &format!("{flat_name}:{name}"),
                &format!("{reference}.{name}"),
                references,
            );
        }
    }
}

fn build_unary(r: Reference, op: &str) -> Option<Predicate> {
    let op = match op {
        "is_null" => r.is_null(),
        "is_not_null" => r.is_not_null(),
        _ => return None,
    };
    Some(op)
}

fn build_prefix_match(r: Reference, op: &str, pattern_str: &str) -> Option<(bool, Predicate)> {
    match op {
        "starts_with" => {
            if pattern_str.is_empty() {
                Some((false, r.is_not_null()))
            } else {
                Some((false, r.starts_with(Datum::string(pattern_str))))
            }
        }
        "like" => {
            let prefix = pattern_str.strip_suffix('%')?;
            if prefix.contains(['%', '_', '\\']) {
                return None;
            }
            if prefix.is_empty() {
                Some((true, r.is_not_null()))
            } else {
                // Mark uncertain so `NOT (col LIKE 'abc%')` does not negate into `not_starts_with`
                // over nullable columns, while positive / AND conjuncts prune manifests by prefix.
                Some((true, r.starts_with(Datum::string(prefix))))
            }
        }
        _ => None,
    }
}

fn build_binary(r: Reference, op: &str, datum: Datum) -> Option<Predicate> {
    let op = match op {
        "lt" | "<" => r.less_than(datum),
        "le" | "lte" | "<=" => r.less_than_or_equal_to(datum),
        "gt" | ">" => r.greater_than(datum),
        "ge" | "gte" | ">=" => r.greater_than_or_equal_to(datum),
        "eq" | "=" => r.equal_to(datum),
        "ne" | "noteq" | "!=" => r.not_equal_to(datum),
        _ => return None,
    };
    Some(op)
}

fn build_reverse_binary(r: Reference, op: &str, datum: Datum) -> Option<Predicate> {
    let op = match op {
        "lt" | "<" => r.greater_than(datum),
        "le" | "lte" | "<=" => r.greater_than_or_equal_to(datum),
        "gt" | ">" => r.less_than(datum),
        "ge" | "gte" | ">=" => r.less_than_or_equal_to(datum),
        "eq" | "=" => r.equal_to(datum),
        "ne" | "noteq" | "!=" => r.not_equal_to(datum),
        _ => return None,
    };
    Some(op)
}

pub(crate) fn decimal_datum(unscaled: i128, precision: u8, scale: u8) -> Option<Datum> {
    if precision == 0 || precision > 38 || scale > precision {
        return None;
    }
    let max_exclusive = 10_u128.pow(precision as u32);
    if unscaled.unsigned_abs() >= max_exclusive {
        return None;
    }
    Datum::try_from_bytes(&unscaled.to_be_bytes(), PrimitiveType::Decimal {
        precision: precision as u32,
        scale: scale as u32,
    })
    .ok()
}

fn rescale_decimal_i128(unscaled: i128, src_s: u8, target_p: u8, target_s: u8) -> Option<Datum> {
    let rescaled = if target_s >= src_s {
        let factor = 10_i128.checked_pow((target_s - src_s) as u32)?;
        unscaled.checked_mul(factor)?
    } else {
        let factor = 10_i128.checked_pow((src_s - target_s) as u32)?;
        if unscaled % factor != 0 {
            return None;
        }
        unscaled / factor
    };
    decimal_datum(rescaled, target_p, target_s)
}

fn scalar_to_decimal_datum(scalar: &Scalar, target_p: u8, target_s: u8) -> Option<Datum> {
    if target_p == 0 || target_p > 38 || target_s > target_p {
        return None;
    }
    match scalar {
        Scalar::Decimal(dec) => match dec {
            DecimalScalar::Decimal64(d, size) => {
                rescale_decimal_i128(*d as i128, size.scale(), target_p, target_s)
            }
            DecimalScalar::Decimal128(d, size) => {
                rescale_decimal_i128(*d, size.scale(), target_p, target_s)
            }
            DecimalScalar::Decimal256(d, size) => {
                let src_s = size.scale();
                if src_s > target_s {
                    let diff = (src_s - target_s) as u32;
                    let factor: i128 = 10_i128.checked_pow(diff)?;
                    let zero = databend_common_expression::types::decimal::i256::default().0;
                    if d.0 % factor != zero {
                        return None;
                    }
                    let narrowed = i128::try_from(d.0 / factor).ok()?;
                    decimal_datum(narrowed, target_p, target_s)
                } else {
                    let narrowed = i128::try_from(d.0).ok()?;
                    rescale_decimal_i128(narrowed, src_s, target_p, target_s)
                }
            }
        },
        Scalar::Number(n) => {
            let int_val: i128 = match n {
                NumberScalar::Int8(i) => *i as i128,
                NumberScalar::Int16(i) => *i as i128,
                NumberScalar::Int32(i) => *i as i128,
                NumberScalar::Int64(i) => *i as i128,
                NumberScalar::UInt8(i) => *i as i128,
                NumberScalar::UInt16(i) => *i as i128,
                NumberScalar::UInt32(i) => *i as i128,
                NumberScalar::UInt64(i) => *i as i128,
                NumberScalar::Float32(_) | NumberScalar::Float64(_) => return None,
            };
            rescale_decimal_i128(int_val, 0, target_p, target_s)
        }
        _ => None,
    }
}

fn scalar_to_datum_for_column(scalar: &Scalar, col: &ResolvedColumn) -> Option<Datum> {
    let target_decimal = match &col.snapshot_type {
        Some(PrimitiveType::Decimal { precision, scale }) => {
            Some((u8::try_from(*precision).ok()?, u8::try_from(*scale).ok()?))
        }
        None => match &col.table_type {
            TableDataType::Decimal(dec) => Some((dec.size().precision(), dec.size().scale())),
            _ => None,
        },
        _ => None,
    };
    if let Some((target_p, target_s)) = target_decimal {
        return scalar_to_decimal_datum(scalar, target_p, target_s);
    }

    if matches!(col.snapshot_type, Some(PrimitiveType::Int))
        || (col.snapshot_type.is_none()
            && matches!(
                col.table_type,
                TableDataType::Number(
                    NumberDataType::Int8
                        | NumberDataType::Int16
                        | NumberDataType::Int32
                        | NumberDataType::UInt8
                        | NumberDataType::UInt16
                )
            ))
    {
        return match scalar {
            Scalar::Number(NumberScalar::Int8(i)) => Some(Datum::int(*i as i32)),
            Scalar::Number(NumberScalar::Int16(i)) => Some(Datum::int(*i as i32)),
            Scalar::Number(NumberScalar::Int32(i)) => Some(Datum::int(*i)),
            Scalar::Number(NumberScalar::Int64(i)) => i32::try_from(*i).ok().map(Datum::int),
            Scalar::Number(NumberScalar::UInt8(i)) => Some(Datum::int(*i as i32)),
            Scalar::Number(NumberScalar::UInt16(i)) => Some(Datum::int(*i as i32)),
            Scalar::Number(NumberScalar::UInt32(i)) => i32::try_from(*i).ok().map(Datum::int),
            Scalar::Number(NumberScalar::UInt64(i)) => i32::try_from(*i).ok().map(Datum::int),
            _ => None,
        };
    }

    if matches!(col.snapshot_type, Some(PrimitiveType::Timestamptz))
        && let Scalar::Timestamp(ts) = scalar
    {
        return Some(Datum::timestamptz_micros(*ts));
    }

    let datum = scalar_to_datum(scalar)?;
    if let Some(prim_ty) = &col.snapshot_type {
        return datum.to(&IcebergType::Primitive(prim_ty.clone())).ok();
    }
    Some(datum)
}

fn scalar_to_datum(scalar: &Scalar) -> Option<Datum> {
    let val = match scalar {
        Scalar::Number(n) => match n {
            NumberScalar::Int8(i) => Datum::int(*i as i32),
            NumberScalar::Int16(i) => Datum::int(*i as i32),
            NumberScalar::Int32(i) => Datum::int(*i),
            NumberScalar::Int64(i) => Datum::long(*i),
            NumberScalar::UInt8(i) => Datum::int(*i as i32),
            NumberScalar::UInt16(i) => Datum::int(*i as i32),
            NumberScalar::UInt32(i) if *i <= i32::MAX as u32 => Datum::int(*i as i32),
            NumberScalar::UInt64(i) if *i <= i64::MAX as u64 => Datum::long(*i as i64),
            NumberScalar::Float32(f) => Datum::float(*f),
            NumberScalar::Float64(f) => Datum::double(*f),
            _ => return None,
        },
        Scalar::Decimal(dec) => match dec {
            DecimalScalar::Decimal64(d, size) => {
                return decimal_datum(*d as i128, size.precision(), size.scale());
            }
            DecimalScalar::Decimal128(d, size) => {
                return decimal_datum(*d, size.precision(), size.scale());
            }
            DecimalScalar::Decimal256(d, size) => {
                let unscaled = i128::try_from(d.0).ok()?;
                return decimal_datum(unscaled, size.precision(), size.scale());
            }
        },
        Scalar::Timestamp(ts) | Scalar::TimestampNtz(ts) => Datum::timestamp_micros(*ts),
        Scalar::TimestampTz(ts) => Datum::timestamptz_micros(ts.timestamp()),
        Scalar::Date(d) => Datum::date(*d),
        Scalar::Boolean(b) => Datum::bool(*b),
        Scalar::Binary(b) => Datum::binary(b.clone()),
        Scalar::String(s) => Datum::string(s),
        _ => return None,
    };
    Some(val)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use databend_common_expression::FunctionID;
    use databend_common_expression::TableField;
    use databend_common_expression::types::DecimalDataType;
    use databend_common_expression::types::DecimalSize;
    use iceberg::expr::Bind;
    use iceberg::spec::NestedField;
    use iceberg::spec::Type;

    use super::*;

    fn builder() -> PredicateBuilder {
        PredicateBuilder::new(&TableSchema::new(vec![
            TableField::new("report_time", TableDataType::Timestamp),
            TableField::new("event_name", TableDataType::String),
            TableField::new("source_flag", TableDataType::String),
            TableField::new("page", TableDataType::String),
            TableField::new(
                "amount",
                TableDataType::Decimal(DecimalDataType::Decimal128(DecimalSize::new_unchecked(
                    18, 2,
                ))),
            ),
            TableField::new("item", TableDataType::Tuple {
                fields_name: vec!["value".to_owned()],
                fields_type: vec![TableDataType::String],
            }),
        ]))
    }

    fn column(name: &str, data_type: DataType) -> RemoteExpr<String> {
        RemoteExpr::ColumnRef {
            span: None,
            id: name.to_string(),
            data_type,
            display_name: name.to_string(),
        }
    }

    fn constant(scalar: Scalar, data_type: DataType) -> RemoteExpr<String> {
        RemoteExpr::Constant {
            span: None,
            scalar,
            data_type,
        }
    }

    fn function(name: &str, args: Vec<RemoteExpr<String>>) -> RemoteExpr<String> {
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

    fn string_eq(column_name: &str, value: &str) -> RemoteExpr<String> {
        function("eq", vec![
            column(column_name, DataType::String),
            constant(Scalar::String(value.to_string()), DataType::String),
        ])
    }

    #[test]
    fn test_build_databend_comparison_names() {
        let timestamp = 1_784_197_641_000_000;
        let expr = function("gte", vec![
            column("report_time", DataType::Timestamp),
            constant(Scalar::Timestamp(timestamp), DataType::Timestamp),
        ]);

        let (uncertain, predicate) = builder().build(&expr);

        assert!(!uncertain);
        assert_eq!(
            predicate,
            Reference::new("report_time")
                .greater_than_or_equal_to(Datum::timestamp_micros(timestamp))
        );
    }

    #[test]
    fn test_decimal_in_between_and_prefix_like_predicates() {
        let dec_size = DecimalSize::new_unchecked(18, 2);
        let dec_ty = DataType::Decimal(dec_size);
        let dec_const = |v: i128| {
            constant(
                Scalar::Decimal(DecimalScalar::Decimal128(v, dec_size)),
                dec_ty.clone(),
            )
        };

        let between_expr = function("between", vec![
            column("amount", dec_ty.clone()),
            dec_const(10_000),
            dec_const(50_050),
        ]);
        let (uncertain, pred) = builder().build(&between_expr);
        assert!(!uncertain);
        let ice_schema = Arc::new(
            IcebergSchema::builder()
                .with_fields(vec![
                    NestedField::optional(
                        1,
                        "amount",
                        Type::Primitive(PrimitiveType::Decimal {
                            precision: 18,
                            scale: 2,
                        }),
                    )
                    .into(),
                    NestedField::optional(2, "event_name", Type::Primitive(PrimitiveType::String))
                        .into(),
                ])
                .build()
                .unwrap(),
        );
        assert!(pred.bind(ice_schema.clone(), true).is_ok());

        let in_expr = function("inlist", vec![
            column("event_name", DataType::String),
            constant(Scalar::String("click".to_string()), DataType::String),
            constant(Scalar::String("purchase".to_string()), DataType::String),
        ]);
        let (uncertain, in_pred) = builder().build(&in_expr);
        assert!(!uncertain);
        assert!(in_pred.bind(ice_schema.clone(), true).is_ok());

        // `NOT IN` with NULL stays uncertain (`AlwaysTrue`) to preserve SQL 3-valued logic.
        let not_in_with_null = function("not_inlist", vec![
            column("event_name", DataType::String),
            constant(Scalar::String("click".to_string()), DataType::String),
            constant(Scalar::Null, DataType::Null),
        ]);
        let (uncertain, pred) = builder().build(&not_in_with_null);
        assert!(uncertain);
        assert_eq!(pred, Predicate::AlwaysTrue);

        // `LIKE 'order_%'` has wildcard `_` in prefix -> unpushed, whereas `LIKE 'order-%'` pushes `starts_with("order-")`.
        let like_prefix = function("like", vec![
            column("event_name", DataType::String),
            constant(Scalar::String("order-%".to_string()), DataType::String),
        ]);
        let (uncertain, pred) = builder().build(&like_prefix);
        assert!(uncertain);
        assert_eq!(
            pred,
            Reference::new("event_name").starts_with(Datum::string("order-"))
        );

        let like_wildcard_in_prefix = function("like", vec![
            column("event_name", DataType::String),
            constant(Scalar::String("order_%".to_string()), DataType::String),
        ]);
        let (_, pred) = builder().build(&like_wildcard_in_prefix);
        assert_eq!(pred, Predicate::AlwaysTrue);
    }

    #[test]
    fn test_nested_field_paths_use_iceberg_separator() {
        let (uncertain, predicate) = builder().build(&string_eq("item:value", "test"));
        assert!(!uncertain);
        assert_eq!(
            predicate,
            Reference::new("item.value").equal_to(Datum::string("test"))
        );
    }

    #[test]
    fn literal_colons_in_field_names_are_not_path_separators() {
        let schema = TableSchema::new(vec![
            TableField::new("a:b", TableDataType::String),
            TableField::new("parent:x", TableDataType::Tuple {
                fields_name: vec!["child:y".to_owned()],
                fields_type: vec![TableDataType::String],
            }),
        ]);
        let builder = PredicateBuilder::new(&schema);
        for (name, reference) in [("a:b", "a:b"), ("parent:x:child:y", "parent:x.child:y")] {
            let (uncertain, predicate) = builder.build(&string_eq(name, "test"));
            assert!(!uncertain);
            assert_eq!(
                predicate,
                Reference::new(reference).equal_to(Datum::string("test"))
            );
        }
    }

    #[test]
    fn ambiguous_flattened_paths_do_not_prune_a_different_field() {
        let schema = TableSchema::new(vec![
            TableField::new("item:value", TableDataType::String),
            TableField::new("item", TableDataType::Tuple {
                fields_name: vec!["value".to_owned()],
                fields_type: vec![TableDataType::String],
            }),
        ]);
        let (uncertain, predicate) =
            PredicateBuilder::new(&schema).build(&string_eq("item:value", "test"));
        assert!(uncertain);
        assert_eq!(predicate, Predicate::AlwaysTrue);
    }

    #[test]
    fn snapshot_binding_follows_field_ids_and_skips_unbindable_fields() {
        use iceberg::spec::StructType;

        let iceberg_schema = |fields: Vec<NestedField>| {
            IcebergSchema::builder()
                .with_fields(fields.into_iter().map(Arc::new))
                .build()
                .unwrap()
        };
        let long = || Type::Primitive(PrimitiveType::Long);
        let string = || Type::Primitive(PrimitiveType::String);
        let nested = |child: &str| {
            Type::Struct(StructType::new(vec![Arc::new(NestedField::optional(
                5,
                child,
                string(),
            ))]))
        };
        let snapshot = iceberg_schema(vec![
            NestedField::optional(1, "old_k", long()),
            NestedField::optional(2, "p", Type::Primitive(PrimitiveType::Int)),
            NestedField::optional(4, "s", nested("old_v")),
        ]);
        let current = iceberg_schema(vec![
            NestedField::optional(1, "k", long()),
            NestedField::optional(2, "p", long()),
            NestedField::optional(3, "new_c", long()),
            NestedField::optional(4, "s", nested("v")),
        ]);
        let table = TableSchema::new(vec![
            TableField::new("k", TableDataType::Number(NumberDataType::Int64)),
            TableField::new("p", TableDataType::Number(NumberDataType::Int64)),
            TableField::new("new_c", TableDataType::Number(NumberDataType::Int64)),
            TableField::new("s", TableDataType::Tuple {
                fields_name: vec!["v".to_owned()],
                fields_type: vec![TableDataType::String],
            }),
        ]);
        let builder = PredicateBuilder::new(&table).bind_to_snapshot(&current, &snapshot);
        let int_eq = |name: &str| {
            function("eq", vec![
                column(name, DataType::Number(NumberDataType::Int64)),
                constant(
                    Scalar::Number(NumberScalar::Int64(1)),
                    DataType::Number(NumberDataType::Int64),
                ),
            ])
        };

        let (uncertain, predicate) = builder.build(&int_eq("k"));
        assert!(!uncertain);
        assert_eq!(predicate, Reference::new("old_k").equal_to(Datum::long(1)));
        let (uncertain, predicate) = builder.build(&string_eq("s:v", "x"));
        assert!(!uncertain);
        assert_eq!(
            predicate,
            Reference::new("s.old_v").equal_to(Datum::string("x"))
        );
        for name in ["new_c", "p"] {
            let (uncertain, predicate) = builder.build(&int_eq(name));
            assert!(uncertain, "{name}");
            assert_eq!(predicate, Predicate::AlwaysTrue);
        }
        let (uncertain, predicate) =
            builder.build(&function("and_filters", vec![int_eq("new_c"), int_eq("k")]));
        assert!(uncertain);
        assert_eq!(predicate, Reference::new("old_k").equal_to(Datum::long(1)));
        assert!(predicate.bind(Arc::new(snapshot), true).is_ok());
    }

    #[test]
    fn test_and_keeps_supported_conjuncts_and_or_drops_partial() {
        let unsupported = function("unsupported", vec![column(
            "report_time",
            DataType::Timestamp,
        )]);
        let event_name = string_eq("event_name", "game_end");
        let (uncertain, predicate) =
            builder().build(&function("is_true", vec![function("and_filters", vec![
                unsupported.clone(),
                event_name.clone(),
            ])]));
        assert!(uncertain);
        assert_eq!(
            predicate,
            Reference::new("event_name").equal_to(Datum::string("game_end"))
        );

        let (uncertain, predicate) =
            builder().build(&function("or_filters", vec![unsupported, event_name]));
        assert!(uncertain);
        assert_eq!(predicate, Predicate::AlwaysTrue);
    }

    #[test]
    fn test_decimal_rescaling_integer_promotion_and_safe_overflow_fallback() {
        let ice_schema = IcebergSchema::builder()
            .with_fields(vec![
                NestedField::optional(
                    1,
                    "price",
                    IcebergType::Primitive(PrimitiveType::Decimal {
                        precision: 15,
                        scale: 2,
                    }),
                )
                .into(),
                NestedField::optional(
                    2,
                    "gmt_offset",
                    IcebergType::Primitive(PrimitiveType::Decimal {
                        precision: 5,
                        scale: 2,
                    }),
                )
                .into(),
                NestedField::optional(3, "qty_int", IcebergType::Primitive(PrimitiveType::Int))
                    .into(),
                NestedField::optional(
                    4,
                    "ts_tz",
                    IcebergType::Primitive(PrimitiveType::Timestamptz),
                )
                .into(),
            ])
            .build()
            .unwrap();
        let table_schema = TableSchema::new(vec![
            TableField::new(
                "price",
                TableDataType::Decimal(DecimalDataType::Decimal128(DecimalSize::new_unchecked(
                    15, 2,
                ))),
            ),
            TableField::new(
                "gmt_offset",
                TableDataType::Decimal(DecimalDataType::Decimal128(DecimalSize::new_unchecked(
                    5, 2,
                ))),
            ),
            TableField::new("qty_int", TableDataType::Number(NumberDataType::Int32)),
            TableField::new("ts_tz", TableDataType::Timestamp),
        ]);
        let pb = PredicateBuilder::new(&table_schema).bind_to_snapshot(&ice_schema, &ice_schema);
        let ice_schema_arc = Arc::new(ice_schema);

        // Decimal(2, 2) literal `0.05` against Decimal(15, 2) column (TPC-H Q6 / Q22).
        let lit_2_2 = DecimalSize::new_unchecked(2, 2);
        let expr_dec_2_2 = function("gte", vec![
            column(
                "price",
                DataType::Decimal(DecimalSize::new_unchecked(15, 2)),
            ),
            constant(
                Scalar::Decimal(DecimalScalar::Decimal64(5, lit_2_2)),
                DataType::Decimal(lit_2_2),
            ),
        ]);
        let (uncertain, pred) = pb.build(&expr_dec_2_2);
        assert!(!uncertain);
        assert!(pred.bind(ice_schema_arc.clone(), true).is_ok());

        // Decimal(3, 0) literal `100` and Int32 literal `50` against Decimal(15, 2) (TPC-H Q19 / TPC-DS).
        let lit_3_0 = DecimalSize::new_unchecked(3, 0);
        let expr_between = function("between", vec![
            column(
                "price",
                DataType::Decimal(DecimalSize::new_unchecked(15, 2)),
            ),
            constant(
                Scalar::Number(NumberScalar::Int32(50)),
                DataType::Number(NumberDataType::Int32),
            ),
            constant(
                Scalar::Decimal(DecimalScalar::Decimal64(100, lit_3_0)),
                DataType::Decimal(lit_3_0),
            ),
        ]);
        let (uncertain, pred) = pb.build(&expr_between);
        assert!(!uncertain);
        assert_eq!(
            pred,
            Reference::new("price")
                .greater_than_or_equal_to(decimal_datum(5_000, 15, 2).unwrap())
                .and(
                    Reference::new("price")
                        .less_than_or_equal_to(decimal_datum(10_000, 15, 2).unwrap())
                )
        );
        assert!(pred.bind(ice_schema_arc.clone(), true).is_ok());

        // Sub-scale non-zero literal `0.055` (`Decimal(3, 3)`) on `Decimal(15, 2)` falls back safely.
        let lit_3_3 = DecimalSize::new_unchecked(3, 3);
        let expr_subscale = function("gt", vec![
            column(
                "price",
                DataType::Decimal(DecimalSize::new_unchecked(15, 2)),
            ),
            constant(
                Scalar::Decimal(DecimalScalar::Decimal64(55, lit_3_3)),
                DataType::Decimal(lit_3_3),
            ),
        ]);
        let (uncertain, pred) = pb.build(&expr_subscale);
        assert!(uncertain);
        assert_eq!(pred, Predicate::AlwaysTrue);

        // Precision overflow (`1000.00` >= 10^5 on `Decimal(5, 2)`) falls back safely instead of DataInvalid.
        let lit_6_2 = DecimalSize::new_unchecked(6, 2);
        let expr_overflow = function("lt", vec![
            column(
                "gmt_offset",
                DataType::Decimal(DecimalSize::new_unchecked(5, 2)),
            ),
            constant(
                Scalar::Decimal(DecimalScalar::Decimal64(100_000, lit_6_2)),
                DataType::Decimal(lit_6_2),
            ),
        ]);
        let (uncertain, pred) = pb.build(&expr_overflow);
        assert!(uncertain);
        assert_eq!(pred, Predicate::AlwaysTrue);

        // Out-of-range Int64 literal on Iceberg Int32 column falls back safely; Timestamptz binds cleanly.
        let expr_i64_overflow = function("eq", vec![
            column("qty_int", DataType::Number(NumberDataType::Int32)),
            constant(
                Scalar::Number(NumberScalar::Int64(5_000_000_000)),
                DataType::Number(NumberDataType::Int64),
            ),
        ]);
        let (uncertain, pred) = pb.build(&expr_i64_overflow);
        assert!(uncertain);
        assert_eq!(pred, Predicate::AlwaysTrue);

        let expr_tstz = function("gte", vec![
            column("ts_tz", DataType::Timestamp),
            constant(
                Scalar::Timestamp(1_700_000_000_000_000),
                DataType::Timestamp,
            ),
        ]);
        let (uncertain, pred) = pb.build(&expr_tstz);
        assert!(!uncertain);
        assert!(pred.bind(ice_schema_arc, true).is_ok());
    }
}
