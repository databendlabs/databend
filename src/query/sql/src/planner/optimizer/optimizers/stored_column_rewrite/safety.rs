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

use databend_common_expression::ColumnIndex;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::FunctionID;
use databend_common_expression::FunctionKind;
use databend_common_expression::FunctionRegistry;
use databend_common_expression::cast_plan::CastPlan;
use databend_common_expression::cast_plan::CastStep;
use databend_common_expression::cast_plan::resolve_cast_plan;
use databend_common_expression::types::DataType;

/// Safety predicate deciding whether an expression can be transparently matched against
/// and rewritten to a persisted `STORED` column in the current session context.
///
/// Compared with `Expr::is_context_independent`, this checker:
/// 1. Recurses into composite `CastStep`s (`VariantToArray`, `VariantToMap`, `Elements`, `Tuple`)
///    and `LambdaFunctionCall` bodies (`array_filter`, `array_transform`, ...);
/// 2. Allows rounding-only numeric/decimal casts (e.g. `String/Variant -> Number/Decimal`)
///    when the query session uses the default `rounding_mode` matching `STORED` materialization;
/// 3. Strictly rejects non-deterministic functions and session-sensitive conversions
///    (timezone, date/binary/geometry formats, `now()`, `today()`, `current_user()`, etc.).
pub(super) fn is_expr_safe<I: ColumnIndex>(
    expr: &Expr<I>,
    func_ctx: &FunctionContext,
    registry: &FunctionRegistry,
) -> bool {
    match expr {
        Expr::ColumnRef(_) | Expr::Constant(_) => true,
        Expr::Cast(cast) => {
            resolve_cast_plan(cast.expr.data_type(), &cast.dest_type, registry)
                .is_some_and(|plan| is_cast_plan_safe(&plan, func_ctx, registry))
                && is_expr_safe(&cast.expr, func_ctx, registry)
        }
        Expr::FunctionCall(call) => {
            is_function_id_safe(
                &call.id,
                &call.function.signature.name,
                &call.function.signature.args_type,
                func_ctx,
                registry,
            ) && call
                .args
                .iter()
                .all(|arg| is_expr_safe(arg, func_ctx, registry))
        }
        Expr::LambdaFunctionCall(call) => {
            let lambda_op_deterministic = registry
                .get_property(&call.name)
                .is_none_or(|p| p.kind == FunctionKind::Scalar && !p.non_deterministic);
            lambda_op_deterministic
                && call
                    .args
                    .iter()
                    .all(|arg| is_expr_safe(arg, func_ctx, registry))
                && is_expr_safe(&call.lambda_expr, func_ctx, registry)
        }
    }
}

fn is_cast_plan_safe(
    plan: &CastPlan,
    func_ctx: &FunctionContext,
    registry: &FunctionRegistry,
) -> bool {
    match &plan.step {
        CastStep::Identity | CastStep::Null | CastStep::Empty | CastStep::ToVector => true,
        CastStep::Function { call, value_call } => {
            is_function_id_safe(
                &call.id,
                &call.function.signature.name,
                &call.function.signature.args_type,
                func_ctx,
                registry,
            ) && is_function_id_safe(
                &value_call.id,
                &value_call.function.signature.name,
                &value_call.function.signature.args_type,
                func_ctx,
                registry,
            )
        }
        CastStep::Nullable(inner)
        | CastStep::FromNullable(inner)
        | CastStep::ToNullable(inner)
        | CastStep::Elements(inner)
        | CastStep::VariantToArray(inner)
        | CastStep::VariantToMap(inner) => is_cast_plan_safe(inner, func_ctx, registry),
        CastStep::Chain(steps) | CastStep::Tuple(steps) => steps
            .iter()
            .all(|step| is_cast_plan_safe(step, func_ctx, registry)),
    }
}

fn is_function_id_safe(
    id: &FunctionID,
    sig_name: &str,
    args_type: &[DataType],
    func_ctx: &FunctionContext,
    registry: &FunctionRegistry,
) -> bool {
    let Some(property) = registry.get_property(sig_name) else {
        return false;
    };
    if property.kind != FunctionKind::Scalar
        || property.non_deterministic
        || !property.context_deps.is_empty()
    {
        return false;
    }
    if !registry.is_context_dependent(id) {
        return true;
    }
    is_default_rounding_numeric_cast(sig_name, args_type, func_ctx)
}

/// Numeric and decimal casts registered under `register_context_dependent` only read
/// `FunctionContext::rounding_mode`. Databend's SQL default `numeric_cast_option` is
/// `"rounding"` (`rounding_mode == true`), so these casts are safe to match against
/// persisted `STORED` columns whenever the query session uses default rounding mode.
fn is_default_rounding_numeric_cast(
    sig_name: &str,
    args_type: &[DataType],
    func_ctx: &FunctionContext,
) -> bool {
    if !func_ctx.rounding_mode {
        return false;
    }
    let is_numeric_or_decimal_cast = matches!(
        sig_name,
        "to_decimal"
            | "try_to_decimal"
            | "as_decimal"
            | "to_int8"
            | "to_int16"
            | "to_int32"
            | "to_int64"
            | "to_uint8"
            | "to_uint16"
            | "to_uint32"
            | "to_uint64"
            | "to_float32"
            | "to_float64"
            | "try_to_int8"
            | "try_to_int16"
            | "try_to_int32"
            | "try_to_int64"
            | "try_to_uint8"
            | "try_to_uint16"
            | "try_to_uint32"
            | "try_to_uint64"
            | "try_to_float32"
            | "try_to_float64"
    );
    if !is_numeric_or_decimal_cast {
        return false;
    }
    // Only allow pure value conversions (single-arg String/Number/Decimal/Boolean/Variant ->
    // Number/Decimal) so format-string overloads or temporal/binary sources stay excluded.
    args_type.len() == 1
        && matches!(
            args_type[0].remove_nullable(),
            DataType::String
                | DataType::Number(_)
                | DataType::Decimal(_)
                | DataType::Boolean
                | DataType::Variant
        )
}
