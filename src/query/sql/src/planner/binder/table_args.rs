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
use std::sync::Arc;

use databend_common_ast::ast::BinaryOperator;
use databend_common_ast::ast::ColumnID;
use databend_common_ast::ast::ColumnRef;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::Query;
use databend_common_ast::visit::VisitControl;
use databend_common_ast::visit::VisitResult;
use databend_common_ast::visit::Visitor;
use databend_common_ast::visit::Walk;
use databend_common_catalog::table_args::TableArgs;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;

use crate::DefinitionScope;
use crate::ScalarBinder;
use crate::ScalarExpr;
use crate::planner::QueryExecutor;
use crate::plans::AsyncFunctionArgument;
use crate::plans::AsyncFunctionCall;
use crate::plans::ConstantExpr;
use crate::plans::Visitor as ScalarVisitor;
use crate::plans::walk_expr;

/// Check if an AST expression contains a subquery
pub(crate) fn contains_subquery(expr: &Expr) -> bool {
    struct SubqueryFinder;

    impl Visitor for SubqueryFinder {
        type Error = std::convert::Infallible;
        type Break = ();

        fn visit_query(&mut self, _query: &Query) -> VisitResult {
            Ok(VisitControl::Break(()))
        }
    }

    matches!(
        expr.walk(&mut SubqueryFinder).unwrap(),
        VisitControl::Break(())
    )
}

/// Execute a subquery and extract a single scalar value from the result.
///
/// The subquery runs as a separate statement, so it must be planned in the
/// `definition_scope` of the SQL it was written in: inside a view, unqualified
/// tables resolve in the view's database, not in the reader's session.
pub(crate) fn execute_subquery_for_scalar(
    subquery_executor: &Arc<dyn QueryExecutor>,
    expr: &Expr,
    definition_scope: &DefinitionScope,
) -> Result<Scalar> {
    let sql = format!("SELECT {}", expr);
    let scope = definition_scope.clone();
    let data_blocks = databend_common_base::runtime::block_on(async {
        subquery_executor.execute_query_in_scope(&sql, scope).await
    })?;

    if data_blocks.is_empty() {
        return Ok(Scalar::Null);
    }

    let block = DataBlock::concat(&data_blocks)?;

    if block.num_columns() != 1 {
        return Err(ErrorCode::SemanticError(
            "Scalar subquery in table function argument must return exactly one column".to_string(),
        ));
    }

    if block.num_rows() > 1 {
        return Err(ErrorCode::SemanticError(
            "Scalar subquery in table function argument returned more than one row".to_string(),
        ));
    }

    if block.num_rows() == 0 {
        return Ok(Scalar::Null);
    }

    let column = &block.columns()[0];
    let col_value = column.value();
    Ok(col_value.index(0).unwrap().to_owned())
}

fn contains_presigned_url_call(scalar: &ScalarExpr) -> bool {
    struct PresignedUrlFinder(bool);

    impl ScalarVisitor<'_> for PresignedUrlFinder {
        fn visit(&mut self, expr: &ScalarExpr) -> Result<()> {
            if self.0 {
                return Ok(());
            }
            walk_expr(self, expr)
        }

        fn visit_async_function_call(&mut self, call: &AsyncFunctionCall) -> Result<()> {
            if matches!(call.func_arg, AsyncFunctionArgument::GetPresignedUrl(_)) {
                self.0 = true;
            }
            Ok(())
        }
    }

    let mut finder = PresignedUrlFinder(false);
    finder.visit(scalar).unwrap();
    finder.0
}

/// Try to fold an expression to a constant scalar value.
/// If constant folding fails and the expression contains a subquery or a
/// column-free `get_presigned_url` call, execute it and return the scalar
/// result.
fn try_fold_to_scalar(
    scalar: ScalarExpr,
    ast_expr: &Expr,
    scalar_binder: &ScalarBinder<'_>,
    subquery_executor: &Option<Arc<dyn QueryExecutor>>,
    definition_scope: &DefinitionScope,
) -> Result<Scalar> {
    match scalar.constant_value(&scalar_binder.get_func_ctx()?) {
        Some((scalar, _)) => Ok(scalar),
        None => {
            if contains_subquery(ast_expr)
                || (contains_presigned_url_call(&scalar) && scalar.used_columns().is_empty())
            {
                if let Some(executor) = subquery_executor {
                    return execute_subquery_for_scalar(executor, ast_expr, definition_scope);
                }
                return Err(ErrorCode::Internal(
                    "Subquery executor is not available for evaluating table function arguments"
                        .to_string(),
                ));
            }
            Err(ErrorCode::Unimplemented(format!(
                "Unsupported table argument type: {:?}",
                scalar
            )))
        }
    }
}

pub(crate) fn malformed_named_table_arg_error(func_name: &str, expr: &Expr) -> Option<ErrorCode> {
    let Expr::BinaryOp {
        op: BinaryOperator::Eq,
        left,
        ..
    } = expr
    else {
        return None;
    };

    let Expr::ColumnRef {
        column:
            ColumnRef {
                database: None,
                table: None,
                column: ColumnID::Name(name),
            },
        ..
    } = left.as_ref()
    else {
        return None;
    };

    ErrorCode::SemanticError(format!(
        "Table function '{}' uses `=>` for named arguments; replace `{} = ...` with `{} => ...`.",
        func_name, name.name, name.name
    ))
    .set_span(expr.span())
    .into()
}

pub fn bind_table_args(
    func_name: &str,
    scalar_binder: &mut ScalarBinder<'_>,
    params: &[Expr],
    named_params: &[(Identifier, Expr)],
    subquery_executor: &Option<Arc<dyn QueryExecutor>>,
    definition_scope: &DefinitionScope,
) -> Result<TableArgs> {
    let mut args = Vec::with_capacity(params.len());
    for arg in params.iter() {
        if let Some(err) = malformed_named_table_arg_error(func_name, arg) {
            return Err(err);
        }

        let scalar = scalar_binder.bind(arg)?.0;
        args.push((scalar, arg));
    }

    let mut named_args = Vec::with_capacity(named_params.len());
    for (name, arg) in named_params.iter() {
        named_args.push((name.clone(), scalar_binder.bind(arg)?.0, arg));
    }

    let positioned_args = args
        .into_iter()
        .map(|(scalar, ast_expr)| {
            try_fold_to_scalar(
                scalar,
                ast_expr,
                scalar_binder,
                subquery_executor,
                definition_scope,
            )
        })
        .collect::<Result<Vec<_>>>()?;

    let named_args: HashMap<String, Scalar> = named_args
        .into_iter()
        .map(|(name, scalar, ast_expr)| match scalar {
            ScalarExpr::ConstantExpr(ConstantExpr { value, .. }) => Ok((name.name, value)),
            _ => {
                let value = try_fold_to_scalar(
                    scalar,
                    ast_expr,
                    scalar_binder,
                    subquery_executor,
                    definition_scope,
                )?;
                Ok((name.name, value))
            }
        })
        .collect::<Result<HashMap<_, _>>>()?;

    Ok(TableArgs {
        positioned: positioned_args,
        named: named_args,
    })
}

#[cfg(test)]
mod tests {
    use databend_common_ast::parser::Dialect;
    use databend_common_ast::parser::parse_expr;
    use databend_common_ast::parser::tokenize_sql;

    use super::contains_subquery;

    #[test]
    fn test_contains_like_subquery_in_bracket_key() {
        for modifier in ["any", "all", "some"] {
            let sql = format!("map([true], [1])['a' like {modifier} (select 'a')]");
            let tokens = tokenize_sql(&sql).unwrap();
            let expr = parse_expr(&tokens, Dialect::PostgreSQL).unwrap();
            assert!(contains_subquery(&expr), "{sql}");
        }
    }

    #[test]
    fn test_contains_subquery_through_expression_children() {
        let wrappers = [
            "substring({value} from 1)",
            "substring('1' from {value})",
            "substring('1' from 1 for {value})",
            "trim({value})",
            "trim(both {value} from '1')",
            "position({value} in '1')",
            "position('1' in {value})",
            "{value} -> 'a'",
            "parse_json('{}') -> {value}",
            "extract(day from {value})",
            "date_part(day, {value})",
            "date_add(day, {value}, '2026-01-01'::date)",
            "date_add(day, 1, {value})",
            "date_sub(day, {value}, '2026-01-01'::date)",
            "date_sub(day, 1, {value})",
            "date_diff(day, {value}, '2026-01-01'::date)",
            "date_diff(day, '2026-01-01'::date, {value})",
            "date_trunc(day, {value})",
            "{'a': {value}}",
            "[1][{value}]",
            "{value}[1]",
            "coalesce({value}, 1)",
            "array_transform([1], x -> {value})",
        ];
        for wrapper in wrappers {
            for (value, expected) in [("(select 1)", true), ("1", false)] {
                let sql = wrapper.replace("{value}", value);
                let tokens = tokenize_sql(&sql).unwrap();
                let expr = parse_expr(&tokens, Dialect::PostgreSQL).unwrap();
                assert_eq!(contains_subquery(&expr), expected, "{sql}");
            }
        }
    }
}
