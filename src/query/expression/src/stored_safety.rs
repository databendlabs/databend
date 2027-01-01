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

//! Session-independence validation for transparent routing of expressions to persisted `STORED` columns.

use chrono::format::Item;
use chrono::format::StrftimeItems;

use crate::ColumnIndex;
use crate::Constant;
use crate::Expr;
use crate::FunctionCall;
use crate::FunctionContext;
use crate::FunctionKind;
use crate::FunctionRegistry;
use crate::Scalar;
use crate::cast_plan::resolve_cast_plan;
use crate::types::DataType;
use crate::utils::date_format::pg_format_to_strftime;
use crate::utils::date_format::strftime_carries_explicit_instant;

impl<Index: ColumnIndex> Expr<Index> {
    /// Whether this expression is deterministic and session-safe for transparent routing
    /// to a persisted `STORED` column in `func_ctx`.
    #[recursive::recursive]
    pub fn is_stored_eval_safe(
        &self,
        func_ctx: &FunctionContext,
        registry: &FunctionRegistry,
    ) -> bool {
        match self {
            Expr::ColumnRef(_) | Expr::Constant(_) => true,
            Expr::Cast(cast) => {
                resolve_cast_plan(cast.expr.data_type(), &cast.dest_type, registry)
                    .is_some_and(|plan| plan.is_stored_eval_safe(func_ctx, registry))
                    && cast.expr.is_stored_eval_safe(func_ctx, registry)
            }
            Expr::FunctionCall(call) => {
                (registry.is_stored_eval_safe_function(
                    &call.id,
                    &call.function.signature.name,
                    &call.function.signature.args_type,
                    func_ctx,
                ) || is_stored_eval_safe_datetime_format_call(call, func_ctx))
                    && call
                        .args
                        .iter()
                        .all(|arg| arg.is_stored_eval_safe(func_ctx, registry))
            }
            Expr::LambdaFunctionCall(call) => {
                // `Evaluator::run_array_reduce` casts each lambda iteration result back to the
                // array element type outside `lambda_expr`; validate that implicit cast plan too.
                let reduce_cast_safe = !call.name.eq_ignore_ascii_case("array_reduce")
                    || match call
                        .args
                        .last()
                        .map(|arg| arg.data_type().remove_nullable())
                    {
                        Some(DataType::Array(elem_ty))
                            if call.lambda_expr.data_type() != elem_ty.as_ref() =>
                        {
                            resolve_cast_plan(call.lambda_expr.data_type(), &elem_ty, registry)
                                .is_some_and(|plan| plan.is_stored_eval_safe(func_ctx, registry))
                        }
                        _ => true,
                    };
                reduce_cast_safe
                    && registry
                        .get_property(&call.name)
                        .is_none_or(|p| p.kind == FunctionKind::Scalar && p.is_deterministic())
                    && call
                        .args
                        .iter()
                        .all(|arg| arg.is_stored_eval_safe(func_ctx, registry))
                    && call.lambda_expr.is_stored_eval_safe(func_ctx, registry)
            }
        }
    }
}

fn is_stored_eval_safe_datetime_format_call<I: ColumnIndex>(
    call: &FunctionCall<I>,
    func_ctx: &FunctionContext,
) -> bool {
    let name = call.function.signature.name.as_str();
    let is_ts = matches!(name, "to_timestamp" | "try_to_timestamp");
    let is_date = matches!(name, "to_date" | "try_to_date");
    if !is_ts && !is_date {
        return false;
    }
    let [val_arg, fmt_arg] = call.args.as_slice() else {
        return false;
    };
    let Some(raw_fmt) = extract_const_string_arg(fmt_arg) else {
        return false;
    };
    if val_arg.data_type().remove_nullable() != DataType::String || raw_fmt.is_empty() {
        return false;
    }

    let oracle_translated = pg_format_to_strftime(raw_fmt);
    let is_oracle = func_ctx.date_format_style.eq_ignore_ascii_case("oracle");
    if !is_oracle && oracle_translated != raw_fmt {
        return false;
    }
    let effective_fmt = if is_oracle {
        oracle_translated.as_str()
    } else {
        raw_fmt
    };

    if is_date {
        StrftimeItems::new(effective_fmt).all(|item| !matches!(item, Item::Error))
    } else {
        func_ctx.parse_datetime_ignore_remainder && strftime_carries_explicit_instant(effective_fmt)
    }
}

fn extract_const_string_arg<I: ColumnIndex>(expr: &Expr<I>) -> Option<&str> {
    match expr {
        Expr::Constant(Constant {
            scalar: Scalar::String(s),
            ..
        }) => Some(s.as_str()),
        Expr::Cast(cast)
            if !cast.is_try && cast.dest_type.remove_nullable() == DataType::String =>
        {
            extract_const_string_arg(&cast.expr)
        }
        _ => None,
    }
}
