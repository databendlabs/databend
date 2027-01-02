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

//! Apache Iceberg Format Version 3 column `initial-default` and `write-default` SQL constant
//! evaluation, literal roundtripping, and single-row Arrow default array materialization.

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
use arrow_schema::Fields as ArrowFields;
use databend_common_ast::ast::Expr as AstExpr;
use databend_common_ast::ast::Literal as AstLiteral;
use databend_common_ast::ast::quote::QuotedString;
use databend_common_ast::parser::Dialect;
use databend_common_ast::parser::parse_expr;
use databend_common_ast::parser::tokenize_sql;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Constant;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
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
use iceberg::spec::Literal;
use iceberg::spec::NestedFieldRef;
use iceberg::spec::PrimitiveLiteral;
use iceberg::spec::PrimitiveType;
use iceberg::spec::TableMetadata;
use iceberg::spec::Type as IcebergType;
use uuid::Uuid;

use super::schema::iceberg_field_to_parquet_arrow_field;

/// Evaluates a constant SQL default expression string (`"42"`, `"'active'"`, `"'2025-01-02'::DATE"`,
/// `"-5"`, etc.) to a Databend `Scalar` cast to `target_table_type`.
pub fn evaluate_constant_default_sql(
    expr_sql: &str,
    target_table_type: &TableDataType,
) -> Result<Scalar> {
    evaluate_constant_default_sql_with_ctx(expr_sql, target_table_type, &FunctionContext::default())
}

fn evaluate_constant_default_sql_with_ctx(
    expr_sql: &str,
    target_table_type: &TableDataType,
    func_ctx: &FunctionContext,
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
    let evaluator = Evaluator::new_constant(func_ctx, &BUILTIN_FUNCTIONS);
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

#[cfg(test)]
mod tests {
    use iceberg::spec::FormatVersion;
    use iceberg::spec::NestedField;
    use iceberg::spec::PartitionSpec;
    use iceberg::spec::Schema as IcebergSchema;
    use iceberg::spec::SortOrder;
    use iceberg::spec::TableMetadataBuilder;

    use super::*;
    use crate::meta::schema::iceberg_schema_to_databend_fields;

    #[test]
    fn test_v3_write_defaults_escape_backslashes_and_preserve_tz_independent_instants() {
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
        let shanghai_ctx = FunctionContext {
            tz: "Asia/Shanghai".parse().unwrap(),
            ..Default::default()
        };
        assert_eq!(
            evaluate_constant_default_sql_with_ctx(
                fields[0].default_expr().unwrap(),
                &TableDataType::Timestamp,
                &shanghai_ctx
            )
            .unwrap(),
            Scalar::Timestamp(0)
        );
        assert_eq!(
            evaluate_constant_default_sql_with_ctx(
                fields[1].default_expr().unwrap(),
                &TableDataType::Timestamp,
                &shanghai_ctx
            )
            .unwrap(),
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
    }

    #[test]
    fn test_collect_initial_default_arrays_materializes_primitives() {
        let mut f_str =
            NestedField::required(1, "status", IcebergType::Primitive(PrimitiveType::String));
        f_str.initial_default = Some(Literal::string("active"));
        let mut f_cnt = NestedField::required(2, "cnt", IcebergType::Primitive(PrimitiveType::Int));
        f_cnt.initial_default = Some(Literal::int(42));
        let schema = IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![Arc::new(f_str), Arc::new(f_cnt)])
            .build()
            .unwrap();
        let meta = TableMetadataBuilder::new(
            schema,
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
        assert_eq!(
            defaults[&1]
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "active"
        );
        assert_eq!(
            defaults[&2]
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0),
            42
        );
    }
}
