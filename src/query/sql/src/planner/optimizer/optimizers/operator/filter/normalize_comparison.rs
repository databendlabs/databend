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

use databend_common_expression::Expr;
use databend_common_expression::conversion::classify_conversion;
use databend_common_expression::conversion::convert_constant_exact;
use databend_common_expression::types::DataType;

use crate::ColumnBinding;
use crate::ScalarExpr;
use crate::plans::ComparisonOp;
use crate::plans::ConstantExpr;
use crate::plans::FunctionCall;

/// Normalize only comparisons whose resolved casts preserve ordering and equality.
/// A bound between two representable values must not be rounded onto either one.
pub(super) fn normalize_comparison(predicate: &mut ScalarExpr) {
    if let Some(normalized) = normalized_comparison(predicate) {
        *predicate = normalized.into();
    }
}

fn normalized_comparison(predicate: &ScalarExpr) -> Option<FunctionCall> {
    let ScalarExpr::FunctionCall(call) = predicate else {
        return None;
    };
    let op = ComparisonOp::try_from_func_name(&call.func_name)?;
    let [left, right] = call.arguments.as_slice() else {
        return None;
    };
    let (column, literal, reversed) = match (cast_input(left), cast_input(right)) {
        (
            ScalarExpr::BoundColumnRef(col),
            ScalarExpr::ConstantExpr(_) | ScalarExpr::TypedConstantExpr(_, _),
        ) => (col, right, false),
        (
            ScalarExpr::ConstantExpr(_) | ScalarExpr::TypedConstantExpr(_, _),
            ScalarExpr::BoundColumnRef(col),
        ) => (col, left, true),
        _ => return None,
    };
    let column_type = &column.column.data_type;
    let ty = column_type.remove_nullable_ref();
    if matches!(left, ScalarExpr::BoundColumnRef(_))
        && matches!(
            right,
            ScalarExpr::ConstantExpr(_) | ScalarExpr::TypedConstantExpr(_, _)
        )
        && right.data_type().remove_nullable_ref() == ty
    {
        return None;
    }

    // ScalarExpr omits implicit casts. Check the actual comparison before
    // removing any casts, including those inserted by overload resolution.
    let Expr::FunctionCall(checked) = predicate.as_expr().ok()? else {
        return None;
    };
    let [a, b] = checked.args.as_slice() else {
        return None;
    };
    let (a, b, op) = if reversed {
        (b, a, op.reverse())
    } else {
        (a, b, op)
    };
    let lhs = a.data_type().remove_nullable_ref();
    let rhs = b.data_type().remove_nullable_ref();
    if lhs != rhs && !matches!((lhs, rhs), (DataType::Decimal(_), DataType::Decimal(_))) {
        return None;
    }
    let Expr::ColumnRef(_) = strip_exact_casts(a)? else {
        return None;
    };
    let Expr::Constant(c) = strip_exact_casts(b)? else {
        return None;
    };
    let constant = ConstantExpr {
        span: literal.span(),
        value: convert_constant_exact(&c.scalar, ty)?,
    };
    // A join can widen a non-null column to Nullable. Keep that comparison's
    // result type without leaving a cast on the storage column.
    let constant = if call.return_type.is_nullable() && !column_type.is_nullable() {
        ScalarExpr::TypedConstantExpr(constant, ty.clone().wrap_nullable())
    } else {
        constant.into()
    };
    let result = FunctionCall::new(call.span, op.to_func_name(), vec![], vec![
        column.clone().into(),
        constant,
    ])
    .ok()?;
    (result.return_type == call.return_type).then_some(result)
}

fn cast_input(mut expr: &ScalarExpr) -> &ScalarExpr {
    while let ScalarExpr::CastExpr(cast) = expr {
        expr = &cast.argument;
    }
    expr
}

fn strip_exact_casts(mut expr: &Expr<ColumnBinding>) -> Option<&Expr<ColumnBinding>> {
    while let Expr::Cast(cast) = expr {
        let from = cast.expr.data_type();
        let to = &cast.dest_type;
        if cast.is_try || !classify_conversion(from, to).is_lossless_injective() {
            return None;
        }
        match (from.remove_nullable_ref(), to.remove_nullable_ref()) {
            (DataType::Number(_), DataType::Number(_) | DataType::Decimal(_))
            | (DataType::Decimal(_), DataType::Decimal(_))
            | (DataType::EmptyArray, DataType::Array(_)) => (),
            (a, b) if a == b => (),
            _ => return None,
        }
        expr = &cast.expr;
    }
    Some(expr)
}
