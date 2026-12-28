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

use databend_common_ast::Span;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::FunctionCall as ASTFunctionCall;
use databend_common_ast::ast::Literal;
use databend_common_ast::ast::Window;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Scalar;
use databend_common_expression::aggregate::aggregate_function::RawAggregateCall;
use databend_common_expression::types::DataType;
use databend_common_expression::types::Decimal;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::decimal::DecimalSize;
use databend_common_expression::types::i256;
use databend_common_functions::GENERAL_WITHIN_GROUP_FUNCTIONS;
use databend_common_functions::aggregates::AGGR_REGISTRY;
use smallvec::SmallVec;
use unicase::Ascii;

use super::CoreExpr;
use super::CoreExprArena;
use super::CoreExprArgs;
use super::CoreExprId;
use super::CoreFunctionParams;
use super::CoreOrderByExprs;
use super::TypeCheckAdapter;
use super::TypeChecker;
use crate::binder::ExprContext;
use crate::binder::GroupingScopeState;
use crate::plans::AggregateFunction;
use crate::plans::AggregateFunctionScalarSortDesc;
use crate::plans::CastExpr;
use crate::plans::ConstantExpr;
use crate::plans::ScalarExpr;

fn aggregate_base_name(func_name: &str) -> &str {
    let if_suffix_len = "_if".len();
    if let Some(suffix) = func_name.get(func_name.len().saturating_sub(if_suffix_len)..)
        && suffix.eq_ignore_ascii_case("_if")
    {
        return &func_name[..func_name.len() - if_suffix_len];
    }
    func_name
}

impl<'a> CoreExprArena<'a> {
    pub(super) fn try_lower_aggregate_function(
        &mut self,
        original_expr: &'a Expr,
        span: Span,
        func_name: &str,
        func: &'a ASTFunctionCall,
    ) -> Result<Option<CoreExprId>> {
        if func.has_explicit_lambda() || !self.aggregate_function_registry.contains(func_name) {
            return Ok(None);
        }

        let ASTFunctionCall {
            distinct,
            args,
            params,
            order_by,
            filter,
            window,
            ..
        } = func;
        let display_name = format!("{original_expr:#}");
        let mut func_name = func_name.to_string();

        let remove_count_args = filter.is_none()
            && func_name.eq_ignore_ascii_case("count")
            && !*distinct
            && args
                .iter()
                .all(|expr| matches!(expr, Expr::Literal { value, .. } if *value != Literal::Null));
        let params = self.lower_function_params(params)?;
        let mut args = self.lower_expr_args(args)?;
        let order_by = self.lower_order_by_exprs(order_by)?;

        if let Some(filter) = filter {
            if *distinct {
                return Err(
                    ErrorCode::SemanticError("DISTINCT aggregate FILTER is not supported")
                        .set_span(span),
                );
            }
            let supports_filter = self
                .aggregate_function_registry
                .descriptor(&func_name)
                .is_some_and(|descriptor| descriptor.features().supports_filter);
            if !supports_filter {
                return Err(ErrorCode::SemanticError(format!(
                    "FILTER clause is not supported for aggregate function `{func_name}`"
                ))
                .set_span(span));
            }
            args.push(self.lower_ast_expr(filter)?);
            func_name = format!("{func_name}_if");
        }

        Ok(Some(if let Some(window) = window {
            let window = super::window::CoreWindowDesc {
                ignore_nulls: window.ignore_nulls,
                window: self.lower_window(&window.window)?,
            };
            self.alloc(CoreExpr::AggregateWindowFunction {
                display_name,
                span,
                func_name,
                distinct: *distinct,
                params,
                args,
                remove_count_args,
                order_by,
                window,
            })
        } else {
            self.alloc(CoreExpr::AggregateFunction {
                display_name,
                span,
                func_name,
                distinct: *distinct,
                params,
                args,
                remove_count_args,
                order_by,
            })
        }))
    }

    pub(super) fn ensure_within_group_function_call(
        &self,
        span: Span,
        func_name: &str,
        has_order_by: bool,
    ) -> Result<()> {
        let base_func_name = aggregate_base_name(func_name);
        if has_order_by && !GENERAL_WITHIN_GROUP_FUNCTIONS.contains(&Ascii::new(base_func_name)) {
            return Err(ErrorCode::SemanticError(
                "only aggregate functions allowed in within group syntax",
            )
            .set_span(span));
        }
        Ok(())
    }

    pub(super) fn lower_count_all_expr(
        &mut self,
        display_name: String,
        span: Span,
        filter: Option<&'a Expr>,
        window: Option<&'a Window>,
    ) -> Result<CoreExprId> {
        if let Some(filter) = filter {
            let mut args = SmallVec::new();
            let one = self.alloc(CoreExpr::Literal {
                span,
                value: Scalar::Number(NumberScalar::UInt64(1)),
            });
            args.push(one);
            args.push(self.lower_ast_expr(filter)?);

            return Ok(if let Some(window) = window {
                let window = super::window::CoreWindowDesc {
                    ignore_nulls: None,
                    window: self.lower_window(window)?,
                };
                self.alloc(CoreExpr::AggregateWindowFunction {
                    display_name,
                    span,
                    func_name: "count_if".to_string(),
                    distinct: false,
                    params: SmallVec::new(),
                    args,
                    remove_count_args: false,
                    order_by: SmallVec::new(),
                    window,
                })
            } else {
                self.alloc(CoreExpr::AggregateFunction {
                    display_name,
                    span,
                    func_name: "count_if".to_string(),
                    distinct: false,
                    params: SmallVec::new(),
                    args,
                    remove_count_args: false,
                    order_by: SmallVec::new(),
                })
            });
        }

        if let Some(window) = window {
            let window = self.lower_window(window)?;
            Ok(self.alloc(CoreExpr::CountAllWindowFunction {
                display_name,
                span,
                window,
            }))
        } else {
            Ok(self.alloc(CoreExpr::AggregateFunction {
                display_name,
                span,
                func_name: "count".to_string(),
                distinct: false,
                params: SmallVec::new(),
                args: SmallVec::new(),
                remove_count_args: true,
                order_by: SmallVec::new(),
            }))
        }
    }
}

/// Children bound in the aggregate-argument context, before constructing the call.
struct AggregateArguments {
    scalars: Vec<ScalarExpr>,
    types: Vec<DataType>,
    sort_descs: Vec<AggregateFunctionScalarSortDesc>,
}

impl<'a, A> TypeChecker<'a, A>
where A: TypeCheckAdapter
{
    #[allow(clippy::too_many_arguments)]
    pub(super) fn resolve_aggregate_call(
        &mut self,
        arena: &CoreExprArena<'_>,
        display_name: &str,
        span: Span,
        func_name: &str,
        distinct: bool,
        params: &CoreFunctionParams,
        args: &CoreExprArgs,
        remove_count_args: bool,
        order_by: &CoreOrderByExprs,
        in_window_call: bool,
    ) -> Result<(AggregateFunction, DataType)> {
        if let Some(kind) = self.scope.row_definition() {
            return Err(super::definition::aggregate_in_definition(kind).set_span(span));
        }
        let base_func_name = aggregate_base_name(func_name);
        if !order_by.is_empty()
            && !GENERAL_WITHIN_GROUP_FUNCTIONS.contains(&Ascii::new(base_func_name))
        {
            return Err(ErrorCode::SemanticError(
                "only aggregate functions allowed in within group syntax",
            )
            .set_span(span));
        }
        let new_params = self.resolve_core_function_params(arena, span, params, "aggregate")?;
        let in_window = self.in_window_function;
        self.in_window_function = self.in_window_function || in_window_call;
        let in_aggregate_function = self.in_aggregate_function;
        // The arguments of a grouped aggregate are evaluated before it, those of
        // a window aggregate after it.
        let suspended = !in_window_call && self.suspend_grouping_key_scope();
        let result = (|| {
            let arguments =
                self.resolve_aggregate_arguments(arena, span, func_name, args, order_by)?;
            self.resolve_aggregate_function(
                span,
                func_name,
                display_name.to_string(),
                distinct,
                new_params,
                arguments.scalars,
                arguments.types,
                arguments.sort_descs,
                remove_count_args,
            )
        })();
        self.resume_grouping_key_scope(suspended);
        self.in_window_function = in_window;
        self.in_aggregate_function = in_aggregate_function;
        result
    }

    /// Run `f`, which binds the arguments of an aggregate function or a UDAF
    /// script. In a clause that prefers aliases, they are bound in
    /// `ExprContext::InAggregateFunction`: the arguments are evaluated before
    /// the aggregate, where the clause's own checks do not apply, e.g. a
    /// set-returning function in `HAVING sum(unnest(...))`.
    pub(super) fn in_aggregate_arguments<T>(&mut self, f: impl FnOnce(&mut Self) -> T) -> T {
        let context = self.bind_context.expr_context;
        if !context.name_order().prefers_aliases() {
            return f(self);
        }
        self.bind_context.expr_context = ExprContext::InAggregateFunction;
        let result = f(self);
        self.bind_context.expr_context = context;
        result
    }

    /// Run `f`, which binds an expression as an argument of a grouped
    /// aggregate function written where the expression is, as
    /// `resolve_aggregate_call` binds the arguments: evaluated before the
    /// aggregate, where another aggregate function is nested.
    pub(super) fn as_sql_udf_aggregate_argument<T>(&mut self, f: impl FnOnce(&mut Self) -> T) -> T {
        let having = self.sql_udf_having_argument;
        self.sql_udf_having_argument |= self.bind_context.expr_context == ExprContext::HavingClause;
        let in_window = std::mem::replace(&mut self.in_window_function, false);
        let in_aggregate = std::mem::replace(&mut self.in_aggregate_function, true);
        let suspended = self.suspend_grouping_key_scope();
        let result = self.in_aggregate_arguments(f);
        self.resume_grouping_key_scope(suspended);
        self.in_aggregate_function = in_aggregate;
        self.in_window_function = in_window;
        self.sql_udf_having_argument = having;
        result
    }

    /// Whether the arguments of a grouped aggregate function or of a UDAF
    /// script are being bound, which are evaluated before the aggregate.
    pub(super) fn in_aggregate_argument(&self) -> bool {
        (self.in_aggregate_function && !self.in_window_function)
            || matches!(
                self.bind_context.grouping_scope_state(),
                Some(GroupingScopeState::Suspended)
            )
    }

    /// Ordered child traversal only. Keep widening before WITHIN GROUP keys,
    /// and preserve the existing argument alias/context transitions on errors.
    fn resolve_aggregate_arguments(
        &mut self,
        arena: &CoreExprArena<'_>,
        span: Span,
        func_name: &str,
        args: &CoreExprArgs,
        order_by: &CoreOrderByExprs,
    ) -> Result<AggregateArguments> {
        // Lowering rejects those written in a lambda body, also in the body of
        // a SQL UDF called in one; this one is built while binding.
        if !self.lambda_params.is_empty() {
            return Err(ErrorCode::SemanticError(
                "aggregate functions can not be used in lambda function".to_string(),
            )
            .set_span(span));
        }

        if self.in_aggregate_function {
            if self.in_window_function {
                // An aggregate may appear as the argument of a window aggregate,
                // but grouped aggregates cannot be nested.
                self.in_window_function = false;
            } else {
                self.in_aggregate_function = false;
                return Err(ErrorCode::SemanticError(
                    "aggregate function calls cannot be nested".to_string(),
                )
                .set_span(span));
            }
        }

        // Which aliases the arguments see is decided where their names are
        // resolved, see `NameOrder::in_aggregate_arguments`.
        self.in_aggregate_function = true;
        let arguments_result =
            self.in_aggregate_arguments(|this| this.resolve_expr_args(arena, args));
        self.in_aggregate_function = false;
        let (mut arguments, mut arg_types) = arguments_result?;
        if self.can_rewrite_stored_columns() {
            for arg in &mut arguments {
                self.try_rewrite_stored_columns(arg, false)?;
            }
        }

        self.try_widen_sum_decimal_argument(func_name, &mut arguments, &mut arg_types)?;

        let sort_descs = order_by
            .iter()
            .map(|order_by| {
                let deref!((mut scalar_expr, _)) =
                    self.in_aggregate_arguments(|this| this.resolve_core(arena, order_by.expr))?;
                self.try_rewrite_stored_columns(&mut scalar_expr, false)?;

                Ok(AggregateFunctionScalarSortDesc {
                    expr: scalar_expr,
                    nulls_first: order_by.nulls_first.unwrap_or(false),
                    asc: order_by.asc.unwrap_or(true),
                })
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(AggregateArguments {
            scalars: arguments,
            types: arg_types,
            sort_descs,
        })
    }

    /// Resolve aggregation function call.
    fn resolve_aggregate_function(
        &mut self,
        span: Span,
        func_name: &str,
        display_name: String,
        distinct: bool,
        params: Vec<Scalar>,
        mut arguments: Vec<ScalarExpr>,
        mut arg_types: Vec<DataType>,
        sort_descs: Vec<AggregateFunctionScalarSortDesc>,
        remove_count_args: bool,
    ) -> Result<(AggregateFunction, DataType)> {
        // Convert the delimiter of string_agg to params
        let base_func_name = aggregate_base_name(func_name);
        let expected_config_args = if base_func_name == func_name { 2 } else { 3 };
        // DISTINCT and STATE keep the same legacy configuration argument.
        // Only IF adds a trailing data argument (its condition).
        let base_func_name = ["_distinct", "_state"]
            .iter()
            .find_map(|suffix| {
                let split = base_func_name.len().checked_sub(suffix.len())?;
                base_func_name
                    .get(split..)?
                    .eq_ignore_ascii_case(suffix)
                    .then(|| &base_func_name[..split])
            })
            .unwrap_or(base_func_name);
        let params = if (base_func_name.eq_ignore_ascii_case("string_agg")
            || base_func_name.eq_ignore_ascii_case("listagg")
            || base_func_name.eq_ignore_ascii_case("group_concat"))
            && arguments.len() == expected_config_args
            && params.is_empty()
        {
            let delimiter_value = ConstantExpr::try_from(arguments[1].clone());
            if arg_types[1] != DataType::String || delimiter_value.is_err() {
                return Err(ErrorCode::SemanticError(format!(
                    "The delimiter of `{base_func_name}` must be a constant string"
                )));
            }
            arguments.remove(1);
            arg_types.remove(1);
            let delimiter = delimiter_value.unwrap();
            vec![delimiter.value]
        } else {
            params
        };

        // Convert the num_buckets of histogram to params
        let params = if base_func_name.eq_ignore_ascii_case("histogram")
            && arguments.len() == expected_config_args
            && params.is_empty()
        {
            let max_num_buckets: u64 = self.constant_number(None, &arguments[1])?;

            arguments.remove(1);
            arg_types.remove(1);
            vec![Scalar::Number(NumberScalar::UInt64(max_num_buckets))]
        } else {
            params
        };

        // DISTINCT keeps only the unique argument values, so independent sort
        // keys cannot be recovered. Follow PostgreSQL: every ORDER BY
        // expression of a DISTINCT aggregate must appear in its argument list.
        if distinct
            && sort_descs
                .iter()
                .any(|desc| !arguments.contains(&desc.expr))
        {
            return Err(ErrorCode::SemanticError(
                "in an aggregate with DISTINCT, ORDER BY expressions must appear in argument list",
            )
            .set_span(span));
        }

        let agg_func = AGGR_REGISTRY
            .resolve(RawAggregateCall {
                name: func_name,
                params: &params,
                args_type: &arg_types,
                distinct,
                order_by: &[],
            })
            .map_err(|e| e.set_span(span))?;
        let signature = agg_func.signature();

        let args = if remove_count_args { vec![] } else { arguments };

        let new_agg_func = AggregateFunction {
            span,
            display_name,
            func_name: signature.name.clone(),
            distinct: signature.distinct,
            params,
            args,
            return_type: Box::new(signature.return_type.clone()),
            sort_descs,
        };

        let data_type = signature.return_type.clone();

        Ok((new_agg_func, data_type))
    }

    fn try_widen_sum_decimal_argument(
        &self,
        func_name: &str,
        arguments: &mut [ScalarExpr],
        arg_types: &mut [DataType],
    ) -> Result<()> {
        let base_func_name = aggregate_base_name(func_name);
        let expected_args_len = if base_func_name.len() == func_name.len() {
            1
        } else {
            2
        };
        if !base_func_name.eq_ignore_ascii_case("sum")
            || arguments.len() != expected_args_len
            || !self.adapter.enable_decimal_sum_widening()?
        {
            return Ok(());
        }

        let input_is_nullable = arg_types[0].is_nullable();
        let DataType::Decimal(size) = arg_types[0].remove_nullable() else {
            return Ok(());
        };

        if !size.can_carried_by_128() || size.precision() <= i64::MAX_PRECISION {
            return Ok(());
        }

        let mut target_type = DataType::Decimal(DecimalSize::new_unchecked(
            i256::MAX_PRECISION,
            size.scale(),
        ));
        if input_is_nullable {
            target_type = target_type.wrap_nullable();
        }

        arguments[0] = ScalarExpr::CastExpr(CastExpr {
            span: arguments[0].span(),
            is_try: false,
            argument: Box::new(arguments[0].clone()),
            target_type: Box::new(target_type.clone()),
        });
        arg_types[0] = target_type;

        Ok(())
    }
}
