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

use databend_common_exception::Result;
use databend_common_expression::ColumnIndex;
use databend_common_expression::Expr;
use databend_common_expression::type_check;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::local_fn;

/// Wrap the expression into `is_true(try_cast(<expr> as boolean))` to make sure the expression
/// will always return a boolean value.
pub fn cast_expr_to_non_null_boolean<Index: ColumnIndex>(expr: Expr<Index>) -> Result<Expr<Index>> {
    if expr.data_type() == &DataType::Boolean {
        Ok(expr)
    } else {
        local_fn!("is_true").call(vec![type_check::check_cast(
            None,
            true,
            expr,
            &DataType::Boolean,
            &BUILTIN_FUNCTIONS,
        )?])
    }
}

/// Normalizes a filter predicate to non-null `DataType::Boolean`, pushing `not` through
/// `and` / `or` via three-valued De Morgan's laws and rewriting top-level boolean chains into
/// short-circuiting `and_filters` / `or_filters` so `FilterExecutor` and `Evaluator::partial_run`
/// (including inside `if(...)` pre-filters) short-circuit positive and negated predicates uniformly.
pub fn prepare_short_circuit_filter_expr<Index: ColumnIndex>(
    expr: Expr<Index>,
) -> Result<Expr<Index>> {
    fn is_bool_or_null(dt: &DataType) -> bool {
        dt.is_null() || dt.remove_nullable() == DataType::Boolean
    }

    fn negate_leaf<Index: ColumnIndex>(expr: Expr<Index>) -> Result<Expr<Index>> {
        let bool_expr = if matches!(expr.data_type(), DataType::Boolean)
            || matches!(expr.data_type(), DataType::Nullable(inner) if **inner == DataType::Boolean)
        {
            expr
        } else {
            type_check::check_cast(
                None,
                true,
                expr,
                &DataType::Nullable(Box::new(DataType::Boolean)),
                &BUILTIN_FUNCTIONS,
            )?
        };
        local_fn!("not").call(vec![bool_expr])
    }

    fn rewrite<Index: ColumnIndex>(expr: Expr<Index>, negated: bool) -> Result<Expr<Index>> {
        match expr {
            Expr::FunctionCall(mut call) => match call.function.signature.name.as_str() {
                "not" if call.args.len() == 1 => rewrite(call.args.pop().unwrap(), !negated),
                "and" if call.args.len() >= 2 => {
                    let args = call
                        .args
                        .into_iter()
                        .map(|arg| rewrite(arg, negated))
                        .collect::<Result<Vec<_>>>()?;
                    if negated {
                        local_fn!("or_filters").call(args)
                    } else {
                        local_fn!("and_filters").call(args)
                    }
                }
                "or" if call.args.len() >= 2 => {
                    let args = call
                        .args
                        .into_iter()
                        .map(|arg| rewrite(arg, negated))
                        .collect::<Result<Vec<_>>>()?;
                    if negated {
                        local_fn!("and_filters").call(args)
                    } else {
                        local_fn!("or_filters").call(args)
                    }
                }
                "and_filters" if call.args.len() >= 2 => {
                    if negated {
                        let args = call
                            .args
                            .into_iter()
                            .map(|arg| {
                                local_fn!("not").call(vec![cast_expr_to_non_null_boolean(
                                    rewrite(arg, false)?,
                                )?])
                            })
                            .collect::<Result<Vec<_>>>()?;
                        local_fn!("or_filters").call(args)
                    } else {
                        let args = call
                            .args
                            .into_iter()
                            .map(|arg| rewrite(arg, false))
                            .collect::<Result<Vec<_>>>()?;
                        local_fn!("and_filters").call(args)
                    }
                }
                "or_filters" if call.args.len() >= 2 => {
                    if negated {
                        let args = call
                            .args
                            .into_iter()
                            .map(|arg| {
                                local_fn!("not").call(vec![cast_expr_to_non_null_boolean(
                                    rewrite(arg, false)?,
                                )?])
                            })
                            .collect::<Result<Vec<_>>>()?;
                        local_fn!("and_filters").call(args)
                    } else {
                        let args = call
                            .args
                            .into_iter()
                            .map(|arg| rewrite(arg, false))
                            .collect::<Result<Vec<_>>>()?;
                        local_fn!("or_filters").call(args)
                    }
                }
                "is_true" if call.args.len() == 1 && is_bool_or_null(call.args[0].data_type()) => {
                    let inner = rewrite(call.args.pop().unwrap(), false)?;
                    if negated {
                        local_fn!("not").call(vec![cast_expr_to_non_null_boolean(inner)?])
                    } else {
                        Ok(inner)
                    }
                }
                _ if negated => negate_leaf(Expr::FunctionCall(call)),
                _ => Ok(Expr::FunctionCall(call)),
            },
            other if negated => negate_leaf(other),
            other => Ok(other),
        }
    }

    cast_expr_to_non_null_boolean(rewrite(expr, false)?)
}

#[cfg(test)]
mod tests {
    use databend_common_expression::Column;
    use databend_common_expression::DataBlock;
    use databend_common_expression::Evaluator;
    use databend_common_expression::FromData;
    use databend_common_expression::FunctionContext;
    use databend_common_expression::RawExpr;
    use databend_common_expression::Scalar;
    use databend_common_expression::Value;
    use databend_common_expression::types::Bitmap;
    use databend_common_expression::types::BooleanType;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;

    use super::*;

    fn col_ref(id: usize, name: &str, data_type: DataType) -> RawExpr {
        RawExpr::ColumnRef {
            span: None,
            id,
            data_type,
            display_name: name.to_string(),
        }
    }

    fn int32_lit(v: i32) -> RawExpr {
        RawExpr::Constant {
            span: None,
            scalar: Scalar::Number(NumberScalar::Int32(v)),
            data_type: None,
        }
    }

    fn fn_call(name: &str, args: Vec<RawExpr>) -> RawExpr {
        RawExpr::FunctionCall {
            span: None,
            name: name.to_string(),
            params: vec![],
            args,
        }
    }

    #[test]
    fn test_prepare_short_circuit_filter_expr_negated_and_null_semantics() -> Result<()> {
        let null_i32 = DataType::Nullable(Box::new(DataType::Number(NumberDataType::Int32)));
        let null_bool = DataType::Nullable(Box::new(DataType::Boolean));
        let fctx = FunctionContext::default();

        // 1. `NOT (denom = 0 OR 100 DIV denom > 5)` over `[Some(0), Some(5), Some(50), None]`:
        // short-circuits `100 DIV 0` on row 0 and maps `NOT (FALSE OR NULL) = NULL` -> `false` on row 3.
        let neg_or_raw = fn_call("not", vec![fn_call("or", vec![
            fn_call("eq", vec![
                col_ref(0, "denom", null_i32.clone()),
                int32_lit(0),
            ]),
            fn_call("gt", vec![
                fn_call("div", vec![
                    int32_lit(100),
                    col_ref(0, "denom", null_i32.clone()),
                ]),
                int32_lit(5),
            ]),
        ])]);
        let neg_or = prepare_short_circuit_filter_expr(type_check::check(
            neg_or_raw.clone(),
            &BUILTIN_FUNCTIONS,
        )?)?;
        let blk = DataBlock::new_from_columns(vec![Int32Type::from_opt_data(vec![
            Some(0),
            Some(5),
            Some(50),
            None,
        ])]);
        let eval = Evaluator::new(&blk, &fctx, &BUILTIN_FUNCTIONS);
        assert_eq!(
            eval.run(&neg_or)?,
            Value::Column(Column::Boolean(Bitmap::from([false, false, true, false])))
        );

        // 2. `NOT ((denom = 0 OR 100 DIV denom > 5) IS TRUE)` (`IS NOT TRUE`):
        // short-circuits `100 DIV 0` on row 0 and maps `NULL IS NOT TRUE` -> `true` on row 3.
        let is_not_true_raw = fn_call("not", vec![fn_call("is_true", vec![match neg_or_raw {
            RawExpr::FunctionCall { mut args, .. } => args.pop().unwrap(),
            _ => unreachable!(),
        }])]);
        let is_not_true = prepare_short_circuit_filter_expr(type_check::check(
            is_not_true_raw,
            &BUILTIN_FUNCTIONS,
        )?)?;
        assert_eq!(
            eval.run(&is_not_true)?,
            Value::Column(Column::Boolean(Bitmap::from([false, false, true, true])))
        );

        // 3. `NOT (denom != 0 AND 100 DIV denom <= 5)` over `[Some(0), Some(5), Some(50), None]`:
        // short-circuits `100 DIV 0` on row 0 (`NOT (FALSE AND _) = TRUE`) and maps `NULL` -> `false` on row 3.
        let neg_and_raw = fn_call("not", vec![fn_call("and", vec![
            fn_call("noteq", vec![
                col_ref(0, "denom", null_i32.clone()),
                int32_lit(0),
            ]),
            fn_call("lte", vec![
                fn_call("div", vec![
                    int32_lit(100),
                    col_ref(0, "denom", null_i32.clone()),
                ]),
                int32_lit(5),
            ]),
        ])]);
        let neg_and =
            prepare_short_circuit_filter_expr(type_check::check(neg_and_raw, &BUILTIN_FUNCTIONS)?)?;
        assert_eq!(
            eval.run(&neg_and)?,
            Value::Column(Column::Boolean(Bitmap::from([true, true, false, false])))
        );

        // 4. Exhaustive 3x3 three-valued truth-table parity on `NOT (a AND b)` and `NOT (a OR b)`.
        let a_vals = vec![
            Some(true),
            Some(true),
            Some(true),
            Some(false),
            Some(false),
            Some(false),
            None,
            None,
            None,
        ];
        let b_vals = vec![
            Some(true),
            Some(false),
            None,
            Some(true),
            Some(false),
            None,
            Some(true),
            Some(false),
            None,
        ];
        let truth_blk = DataBlock::new_from_columns(vec![
            BooleanType::from_opt_data(a_vals),
            BooleanType::from_opt_data(b_vals),
        ]);
        let truth_eval = Evaluator::new(&truth_blk, &fctx, &BUILTIN_FUNCTIONS);
        for op in ["and", "or"] {
            let raw = fn_call("not", vec![fn_call(op, vec![
                col_ref(0, "a", null_bool.clone()),
                col_ref(1, "b", null_bool.clone()),
            ])]);
            let checked = type_check::check(raw, &BUILTIN_FUNCTIONS)?;
            let baseline = cast_expr_to_non_null_boolean(checked.clone())?;
            let rewritten = prepare_short_circuit_filter_expr(checked)?;
            assert_eq!(truth_eval.run(&rewritten)?, truth_eval.run(&baseline)?);
        }
        Ok(())
    }
}
