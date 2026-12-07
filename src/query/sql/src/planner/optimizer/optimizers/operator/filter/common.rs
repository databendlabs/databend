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

use std::collections::HashSet;

use databend_common_base::base::OrderedFloat;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::Constant;
use databend_common_expression::Domain;
use databend_common_expression::Expr;
use databend_common_expression::FoldRules;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::conversion::classify_conversion;
use databend_common_expression::expr::Cast;
use databend_common_expression::type_check::check_function;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberScalar;
use databend_common_functions::BUILTIN_FUNCTIONS;

use crate::ScalarExpr;
use crate::plans::BoundColumnRef;
use crate::plans::CastExpr;
use crate::plans::ConstantExpr;
use crate::plans::FunctionCall;

pub fn check_uint_range(max: u64, value: &Scalar) -> (bool, u64) {
    let value = match *value {
        Scalar::Number(NumberScalar::UInt8(value)) => value as u64,
        Scalar::Number(NumberScalar::UInt16(value)) => value as u64,
        Scalar::Number(NumberScalar::UInt32(value)) => value as u64,
        Scalar::Number(NumberScalar::UInt64(value)) => value,
        Scalar::Number(NumberScalar::Int8(value)) if value >= 0 => value as u64,
        Scalar::Number(NumberScalar::Int16(value)) if value >= 0 => value as u64,
        Scalar::Number(NumberScalar::Int32(value)) if value >= 0 => value as u64,
        Scalar::Number(NumberScalar::Int64(value)) if value >= 0 => value as u64,
        _ => return (false, 0),
    };
    (value <= max, value)
}

pub fn check_int_range(min: i64, max: i64, value: &Scalar) -> (bool, i64) {
    let value = match *value {
        Scalar::Number(NumberScalar::UInt8(value)) => value as i64,
        Scalar::Number(NumberScalar::UInt16(value)) => value as i64,
        Scalar::Number(NumberScalar::UInt32(value)) => value as i64,
        Scalar::Number(NumberScalar::UInt64(value)) if value <= i64::MAX as u64 => value as i64,
        Scalar::Number(NumberScalar::Int8(value)) => value as i64,
        Scalar::Number(NumberScalar::Int16(value)) => value as i64,
        Scalar::Number(NumberScalar::Int32(value)) => value as i64,
        Scalar::Number(NumberScalar::Int64(value)) => value,
        _ => return (false, 0),
    };
    (value >= min && value <= max, value)
}

pub fn check_float_range(min: f64, max: f64, value: &Scalar) -> (bool, f64) {
    let value = match *value {
        Scalar::Number(NumberScalar::Float32(value)) => value.into_inner() as f64,
        Scalar::Number(NumberScalar::Float64(value)) => value.into_inner(),
        _ => return (false, 0.0),
    };
    (value >= min && value <= max, value)
}

pub fn remove_trivial_type_cast(left: ScalarExpr, right: ScalarExpr) -> (ScalarExpr, ScalarExpr) {
    let (cast, span, value, cast_on_left) = match (&left, &right) {
        // The constant is converted to the column type, so only its value matters.
        (
            ScalarExpr::CastExpr(cast),
            ScalarExpr::ConstantExpr(ConstantExpr { span, value })
            | ScalarExpr::TypedConstantExpr(ConstantExpr { span, value }, _),
        ) => (cast, span, value, true),
        (
            ScalarExpr::ConstantExpr(ConstantExpr { span, value })
            | ScalarExpr::TypedConstantExpr(ConstantExpr { span, value }, _),
            ScalarExpr::CastExpr(cast),
        ) => (cast, span, value, false),
        _ => return (left, right),
    };

    let CastExpr {
        argument,
        target_type,
        is_try,
        ..
    } = cast;
    let ScalarExpr::BoundColumnRef(BoundColumnRef { column, .. }) = &**argument else {
        return (left, right);
    };
    // Removing a cast must preserve both equality and ordering. Narrowing and
    // integer-to-float casts can merge distinct values even if the constant fits.
    if *is_try
        || !matches!(target_type.remove_nullable(), DataType::Number(_))
        || !classify_conversion(&column.data_type, target_type).is_lossless_injective()
    {
        return (left, right);
    }

    let converted_value = match *column.data_type {
        DataType::Number(NumberDataType::UInt8)
        | DataType::Nullable(deref!(DataType::Number(NumberDataType::UInt8))) => {
            let (is_trivial, value) = check_uint_range(u8::MAX as u64, value);
            is_trivial.then(|| Scalar::Number(NumberScalar::UInt8(value as u8)))
        }
        DataType::Number(NumberDataType::UInt16)
        | DataType::Nullable(deref!(DataType::Number(NumberDataType::UInt16))) => {
            let (is_trivial, value) = check_uint_range(u16::MAX as u64, value);
            is_trivial.then(|| Scalar::Number(NumberScalar::UInt16(value as u16)))
        }
        DataType::Number(NumberDataType::UInt32)
        | DataType::Nullable(deref!(DataType::Number(NumberDataType::UInt32))) => {
            let (is_trivial, value) = check_uint_range(u32::MAX as u64, value);
            is_trivial.then(|| Scalar::Number(NumberScalar::UInt32(value as u32)))
        }
        DataType::Number(NumberDataType::UInt64)
        | DataType::Nullable(deref!(DataType::Number(NumberDataType::UInt64))) => {
            let (is_trivial, value) = check_uint_range(u64::MAX, value);
            is_trivial.then(|| Scalar::Number(NumberScalar::UInt64(value)))
        }
        DataType::Number(NumberDataType::Int8)
        | DataType::Nullable(deref!(DataType::Number(NumberDataType::Int8))) => {
            let (is_trivial, value) = check_int_range(i8::MIN as i64, i8::MAX as i64, value);
            is_trivial.then(|| Scalar::Number(NumberScalar::Int8(value as i8)))
        }
        DataType::Number(NumberDataType::Int16)
        | DataType::Nullable(deref!(DataType::Number(NumberDataType::Int16))) => {
            let (is_trivial, value) = check_int_range(i16::MIN as i64, i16::MAX as i64, value);
            is_trivial.then(|| Scalar::Number(NumberScalar::Int16(value as i16)))
        }
        DataType::Number(NumberDataType::Int32)
        | DataType::Nullable(deref!(DataType::Number(NumberDataType::Int32))) => {
            let (is_trivial, value) = check_int_range(i32::MIN as i64, i32::MAX as i64, value);
            is_trivial.then(|| Scalar::Number(NumberScalar::Int32(value as i32)))
        }
        DataType::Number(NumberDataType::Int64)
        | DataType::Nullable(deref!(DataType::Number(NumberDataType::Int64))) => {
            let (is_trivial, value) = check_int_range(i64::MIN, i64::MAX, value);
            is_trivial.then(|| Scalar::Number(value.into()))
        }
        DataType::Number(NumberDataType::Float32)
        | DataType::Nullable(deref!(DataType::Number(NumberDataType::Float32))) => {
            let (is_trivial, value) = check_float_range(f32::MIN as f64, f32::MAX as f64, value);
            (is_trivial && (value as f32) as f64 == value)
                .then(|| Scalar::Number(NumberScalar::Float32(OrderedFloat(value as f32))))
        }
        DataType::Number(NumberDataType::Float64)
        | DataType::Nullable(deref!(DataType::Number(NumberDataType::Float64))) => {
            let (is_trivial, value) = check_float_range(f64::MIN, f64::MAX, value);
            is_trivial.then(|| Scalar::Number(NumberScalar::Float64(OrderedFloat(value))))
        }
        _ => None,
    };

    let Some(value) = converted_value else {
        return (left, right);
    };
    let constant = ScalarExpr::ConstantExpr(ConstantExpr { span: *span, value });

    // Preserve operand order because this helper does not own the comparison operator.
    if cast_on_left {
        ((**argument).clone(), constant)
    } else {
        (constant, (**argument).clone())
    }
}

const MAX_CONTAINS_CAST_REWRITE_LEN: usize = 4096;

/// Rewrite `contains(const_array, CAST(expr AS dest_type))` (and `to_string(expr)`) into
/// `contains(typed_const_array, expr)` when the cast is lossless, injective, non-throwing,
/// and non-float, and the constant array has no NULL elements.
///
/// This eliminates per-row casts (such as `Int64 -> String` or `Decimal -> String`) during
/// execution and exposes native column predicates to Partition/Range/Bloom pruners.
pub fn rewrite_contains_cast_in_expr(expr: &mut ScalarExpr) -> Result<bool> {
    let ScalarExpr::FunctionCall(func) = expr else {
        return Ok(false);
    };

    match func.func_name.as_str() {
        "and" | "and_filters" | "or" | "or_filters" | "not" => {
            let mut changed = false;
            for arg in &mut func.arguments {
                changed |= rewrite_contains_cast_in_expr(arg)?;
            }
            if changed {
                func.refresh_return_type()?;
            }
            Ok(changed)
        }
        "contains" => try_rewrite_contains_cast_call(expr),
        _ => Ok(false),
    }
}

fn try_rewrite_contains_cast_call(expr: &mut ScalarExpr) -> Result<bool> {
    let mut changed = false;
    while let ScalarExpr::FunctionCall(func) = expr {
        if func.func_name != "contains" || func.arguments.len() != 2 {
            break;
        }
        let Some((array_span, array_col, array_type)) = extract_const_array(&func.arguments[0])
        else {
            break;
        };
        if array_col.len() > MAX_CONTAINS_CAST_REWRITE_LEN {
            break;
        }
        if matches!(array_col, Column::Nullable(nullable) if nullable.validity().null_count() > 0) {
            break;
        }
        let DataType::Array(elem_ty) = array_type.remove_nullable() else {
            break;
        };
        let Some((inner_expr, dest_type)) = extract_scalar_cast_like(&func.arguments[1]) else {
            break;
        };

        let src_type = inner_expr.data_type().into_owned();
        let src_inner = src_type.remove_nullable();
        let dest_inner = dest_type.remove_nullable();
        if src_inner == dest_inner || elem_ty.remove_nullable() != dest_inner {
            break;
        }
        if !is_fast_contains_target_type(&src_inner) {
            break;
        }
        if !classify_conversion(&src_type, &dest_type).is_lossless_injective() {
            break;
        }

        let func_ctx = FunctionContext::default();
        if FoldRules::cast_domain(
            &func_ctx,
            &BUILTIN_FUNCTIONS,
            &src_type,
            &dest_type,
            false,
            &Domain::full(&src_type),
        )
        .is_none()
        {
            break;
        }

        let Some(scalars) =
            reverse_cast_array_elements(&func_ctx, array_col, &dest_inner, &src_inner)
        else {
            break;
        };

        if scalars.is_empty() && !src_type.is_nullable() && !func.return_type.is_nullable() {
            *expr = ScalarExpr::ConstantExpr(ConstantExpr {
                span: func.span,
                value: Scalar::Boolean(false),
            });
            changed = true;
            break;
        }

        let mut builder = ColumnBuilder::with_capacity(&src_inner, scalars.len());
        for scalar in &scalars {
            builder.push(scalar.as_ref());
        }
        let new_array_type = DataType::Array(Box::new(src_inner));
        let new_array_expr = ScalarExpr::TypedConstantExpr(
            ConstantExpr {
                span: array_span,
                value: Scalar::Array(builder.build()),
            },
            new_array_type,
        );

        let Ok(candidate) = FunctionCall::new(
            func.span,
            func.func_name.clone(),
            func.params.clone(),
            vec![new_array_expr, inner_expr.clone()],
        ) else {
            break;
        };
        if candidate.return_type != func.return_type {
            break;
        }
        *expr = ScalarExpr::FunctionCall(candidate);
        changed = true;
    }
    Ok(changed)
}

fn is_fast_contains_target_type(ty: &DataType) -> bool {
    match ty {
        DataType::Number(n) => !n.is_float(),
        DataType::Decimal(_)
        | DataType::String
        | DataType::Date
        | DataType::Timestamp
        | DataType::Boolean => true,
        _ => false,
    }
}

fn extract_const_array(
    expr: &ScalarExpr,
) -> Option<(databend_common_ast::Span, &Column, DataType)> {
    match expr {
        ScalarExpr::ConstantExpr(ConstantExpr {
            span,
            value: Scalar::Array(col),
        }) => Some((*span, col, expr.data_type().into_owned())),
        ScalarExpr::TypedConstantExpr(
            ConstantExpr {
                span,
                value: Scalar::Array(col),
            },
            ty,
        ) => Some((*span, col, ty.clone())),
        _ => None,
    }
}

fn extract_scalar_cast_like(expr: &ScalarExpr) -> Option<(&ScalarExpr, DataType)> {
    match expr {
        ScalarExpr::CastExpr(CastExpr {
            is_try: false,
            argument,
            target_type,
            ..
        }) => Some((argument.as_ref(), (**target_type).clone())),
        ScalarExpr::FunctionCall(FunctionCall {
            func_name,
            arguments,
            return_type,
            ..
        }) if func_name.starts_with("to_") && arguments.len() == 1 => {
            Some((&arguments[0], (**return_type).clone()))
        }
        _ => None,
    }
}

fn reverse_cast_array_elements(
    func_ctx: &FunctionContext,
    array_col: &Column,
    dest_inner: &DataType,
    src_inner: &DataType,
) -> Option<Vec<Scalar>> {
    let mut seen = HashSet::with_capacity(array_col.len());
    let mut scalars = Vec::with_capacity(array_col.len());
    for scalar_ref in array_col.iter() {
        if scalar_ref.is_null() {
            return None;
        }
        let elem_const = Constant {
            span: None,
            scalar: scalar_ref.to_owned(),
            data_type: dest_inner.clone(),
        };
        let reverse_cast: Expr<String> = Cast {
            span: None,
            is_try: false,
            expr: Box::new(elem_const.clone().into()),
            dest_type: src_inner.clone(),
        }
        .into();
        let Some(converted) = FoldRules::eval_constant(func_ctx, &BUILTIN_FUNCTIONS, &reverse_cast)
            .and_then(|s| s.as_ref().domain(src_inner).as_singleton())
        else {
            continue;
        };
        if converted.is_null() {
            continue;
        }
        let forward_cast: Expr<String> = Cast {
            span: None,
            is_try: false,
            expr: Box::new(
                Constant {
                    span: None,
                    scalar: converted.clone(),
                    data_type: src_inner.clone(),
                }
                .into(),
            ),
            dest_type: dest_inner.clone(),
        }
        .into();
        let Ok(eq) = check_function::<String>(
            None,
            "eq",
            &[],
            vec![forward_cast, elem_const.into()],
            &BUILTIN_FUNCTIONS,
        ) else {
            continue;
        };
        if matches!(
            FoldRules::eval_constant(func_ctx, &BUILTIN_FUNCTIONS, &eq),
            Some(Scalar::Boolean(true))
        ) && seen.insert(converted.clone())
        {
            scalars.push(converted);
        }
    }
    Some(scalars)
}
