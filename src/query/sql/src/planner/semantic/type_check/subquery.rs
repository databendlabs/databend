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

use std::clone::Share;
use std::collections::HashSet;

use databend_common_ast::Span;
use databend_common_ast::ast::BinaryOperator;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::FunctionCall as ASTFunctionCall;
use databend_common_ast::ast::Query;
use databend_common_ast::ast::SelectTarget;
use databend_common_ast::ast::SetExpr;
use databend_common_ast::ast::SubqueryModifier;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Symbol;
use databend_common_expression::aggregate_function::AggregateRegistry;
use databend_common_expression::types::DataType;
use derive_visitor::Drive;
use derive_visitor::Visitor;
use smallvec::smallvec;

use super::AstPool;
use super::CoreExpr;
use super::CoreExprArena;
use super::CoreExprId;
use super::FullTypeCheckAdapter;
use super::TypeCheckSubqueryPlan;
use super::TypeChecker;
use super::definition::ScopeKind;
use crate::BindContext;
use crate::ColumnSet;
use crate::MetadataRef;
use crate::binder::Binder;
use crate::optimizer::ir::RelExpr;
use crate::optimizer::ir::SExpr;
use crate::planner::semantic::NameResolutionContext;
use crate::plans::RelOperator;
use crate::plans::ScalarExpr;
use crate::plans::SubqueryComparisonOp;
use crate::plans::SubqueryExpr;
use crate::plans::SubqueryType;

impl<'a> CoreExprArena<'a> {
    pub(super) fn lower_binary_op_expr(
        &mut self,
        span: Span,
        op: &'a BinaryOperator,
        left: &'a Expr,
        right: &'a Expr,
    ) -> Result<CoreExprId> {
        let Expr::Subquery {
            subquery,
            modifier: Some(modifier),
            ..
        } = right
        else {
            return self.lower_special_binary_op_expr(span, op, left, right);
        };

        let child_expr = self.lower_ast_expr(left)?;
        match modifier {
            SubqueryModifier::Any | SubqueryModifier::Some => {
                let compare_op = SubqueryComparisonOp::try_from(op)?;
                Ok(self.subquery(
                    span,
                    subquery,
                    SubqueryType::Any,
                    Some(child_expr),
                    Some(compare_op),
                ))
            }
            SubqueryModifier::All => {
                let contrary_op = op.to_contrary()?;
                let compare_op = SubqueryComparisonOp::try_from(&contrary_op)?;
                let subquery = self.subquery(
                    span,
                    subquery,
                    SubqueryType::Any,
                    Some(child_expr),
                    Some(compare_op),
                );
                Ok(self.call(span, "not", smallvec![subquery]))
            }
        }
    }

    pub(super) fn subquery(
        &mut self,
        span: Span,
        subquery: &'a Query,
        typ: SubqueryType,
        child_expr: Option<CoreExprId>,
        compare_op: Option<SubqueryComparisonOp>,
    ) -> CoreExprId {
        self.alloc(CoreExpr::Subquery {
            span,
            subquery,
            typ,
            child_expr,
            compare_op,
        })
    }

    pub(super) fn like_subquery(
        &mut self,
        span: Span,
        expr: &'a Expr,
        subquery: &'a Query,
        modifier: &'a SubqueryModifier,
        escape: &'a Option<String>,
    ) -> Result<CoreExprId> {
        let child_expr = self.lower_ast_expr(expr)?;
        match modifier {
            SubqueryModifier::Any | SubqueryModifier::Some => Ok(self.subquery(
                span,
                subquery,
                SubqueryType::Any,
                Some(child_expr),
                Some(SubqueryComparisonOp::Like(escape.clone())),
            )),
            SubqueryModifier::All => {
                let op = BinaryOperator::Like(escape.clone());
                let contrary_op = op.to_contrary()?;
                let compare_op = SubqueryComparisonOp::try_from(&contrary_op)?;
                let subquery = self.subquery(
                    span,
                    subquery,
                    SubqueryType::Any,
                    Some(child_expr),
                    Some(compare_op),
                );
                Ok(self.call(span, "not", smallvec![subquery]))
            }
        }
    }
}

impl FullTypeCheckAdapter {
    pub(super) fn bind_subquery(
        &self,
        ast_pool: &AstPool,
        parent_context: &BindContext,
        name_resolution_ctx: &NameResolutionContext,
        metadata: MetadataRef,
        subquery: &Query,
    ) -> Result<TypeCheckSubqueryPlan> {
        let mut binder = Binder::new(
            self.ctx.clone(),
            self.dependencies.catalog_manager.clone(),
            name_resolution_ctx.clone(),
            metadata,
        )
        .with_ast_pool(ast_pool.share())
        .with_definition_scope(parent_context.definition_scope.clone());

        // Use the current bind context as the parent so the subquery can resolve outer columns.
        let mut bind_context = BindContext::with_parent(parent_context.clone())?;
        let (s_expr, output_context) = binder.bind_query(&mut bind_context, subquery)?;
        Ok(TypeCheckSubqueryPlan {
            s_expr,
            output_context,
        })
    }
}

impl<'a, A> TypeChecker<'a, A>
where A: super::TypeCheckAdapter
{
    /// Bind `subquery`, whose ASTs built while binding are moved into
    /// `ast_pool`, the pool of the arena that the subquery is a node of.
    pub fn resolve_subquery(
        &mut self,
        ast_pool: &AstPool,
        span: databend_common_ast::Span,
        typ: SubqueryType,
        subquery: &Query,
        child_expr: Option<(ScalarExpr, DataType)>,
        compare_op: Option<SubqueryComparisonOp>,
    ) -> Result<Box<(ScalarExpr, DataType)>> {
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum ScalarOutputKind {
            OuterOnlyNoAggregate,
            OuterOnlyWithAggregate,
            Other,
        }

        fn merge_scalar_output_kind(
            lhs: ScalarOutputKind,
            rhs: ScalarOutputKind,
        ) -> ScalarOutputKind {
            match (lhs, rhs) {
                (ScalarOutputKind::Other, _) | (_, ScalarOutputKind::Other) => {
                    ScalarOutputKind::Other
                }
                (ScalarOutputKind::OuterOnlyWithAggregate, _)
                | (_, ScalarOutputKind::OuterOnlyWithAggregate) => {
                    ScalarOutputKind::OuterOnlyWithAggregate
                }
                _ => ScalarOutputKind::OuterOnlyNoAggregate,
            }
        }

        fn find_output_scalar(s_expr: &SExpr, target: Symbol) -> Option<ScalarExpr> {
            fn is_identity_projection(target: Symbol, scalar: &ScalarExpr) -> bool {
                matches!(
                    scalar,
                    ScalarExpr::BoundColumnRef(column_ref) if column_ref.column.index == target
                )
            }

            match s_expr.plan() {
                RelOperator::EvalScalar(eval_scalar) => {
                    if let Some(item) = eval_scalar.items.iter().find(|item| item.index == target)
                        && !is_identity_projection(target, &item.scalar)
                    {
                        return Some(item.scalar.clone());
                    }
                }
                RelOperator::Aggregate(aggregate) => {
                    if let Some(item) = aggregate
                        .aggregate_functions
                        .iter()
                        .find(|item| item.index == target)
                        && !is_identity_projection(target, &item.scalar)
                    {
                        return Some(item.scalar.clone());
                    }
                    if let Some(item) = aggregate
                        .group_items
                        .iter()
                        .find(|item| item.index == target)
                        && !is_identity_projection(target, &item.scalar)
                    {
                        return Some(item.scalar.clone());
                    }
                }
                _ => {}
            }

            for child in s_expr.children() {
                if let Some(scalar) = find_output_scalar(child, target) {
                    return Some(scalar);
                }
            }

            None
        }

        fn classify_scalar_output(
            s_expr: &SExpr,
            scalar: &ScalarExpr,
            outer_columns: &ColumnSet,
            visiting: &mut HashSet<Symbol>,
        ) -> ScalarOutputKind {
            match scalar {
                ScalarExpr::BoundColumnRef(column_ref) => {
                    let index = column_ref.column.index;
                    if outer_columns.contains(&index) {
                        return ScalarOutputKind::OuterOnlyNoAggregate;
                    }

                    if !visiting.insert(index) {
                        return ScalarOutputKind::Other;
                    }

                    let kind = find_output_scalar(s_expr, index)
                        .map(|scalar| {
                            classify_scalar_output(s_expr, &scalar, outer_columns, visiting)
                        })
                        .unwrap_or(ScalarOutputKind::Other);
                    visiting.remove(&index);
                    kind
                }
                ScalarExpr::ConstantExpr(_) | ScalarExpr::TypedConstantExpr(_, _) => {
                    ScalarOutputKind::OuterOnlyNoAggregate
                }
                ScalarExpr::AggregateFunction(aggregate) => {
                    let used_columns = aggregate
                        .exprs()
                        .flat_map(|expr| expr.used_columns())
                        .collect::<ColumnSet>();
                    if !used_columns.is_empty() && used_columns.is_subset(outer_columns) {
                        ScalarOutputKind::OuterOnlyWithAggregate
                    } else {
                        ScalarOutputKind::Other
                    }
                }
                ScalarExpr::UDAFCall(udaf) => {
                    let used_columns = udaf
                        .arguments
                        .iter()
                        .flat_map(|expr| expr.used_columns())
                        .collect::<ColumnSet>();
                    if !used_columns.is_empty() && used_columns.is_subset(outer_columns) {
                        ScalarOutputKind::OuterOnlyWithAggregate
                    } else {
                        ScalarOutputKind::Other
                    }
                }
                ScalarExpr::FunctionCall(func) => {
                    let mut kind = ScalarOutputKind::OuterOnlyNoAggregate;
                    for arg in &func.arguments {
                        kind = merge_scalar_output_kind(
                            kind,
                            classify_scalar_output(s_expr, arg, outer_columns, visiting),
                        );
                    }
                    kind
                }
                ScalarExpr::CastExpr(cast) => {
                    classify_scalar_output(s_expr, &cast.argument, outer_columns, visiting)
                }
                ScalarExpr::LambdaFunction(lambda) => {
                    let mut kind = ScalarOutputKind::OuterOnlyNoAggregate;
                    for arg in &lambda.args {
                        kind = merge_scalar_output_kind(
                            kind,
                            classify_scalar_output(s_expr, arg, outer_columns, visiting),
                        );
                    }
                    kind
                }
                ScalarExpr::UDFCall(udf) => {
                    let mut kind = ScalarOutputKind::OuterOnlyNoAggregate;
                    for arg in &udf.arguments {
                        kind = merge_scalar_output_kind(
                            kind,
                            classify_scalar_output(s_expr, arg, outer_columns, visiting),
                        );
                    }
                    kind
                }
                ScalarExpr::UDFLambdaCall(udf_lambda) => {
                    classify_scalar_output(s_expr, &udf_lambda.scalar, outer_columns, visiting)
                }
                ScalarExpr::AsyncFunctionCall(async_call) => {
                    let mut kind = ScalarOutputKind::OuterOnlyNoAggregate;
                    for arg in &async_call.arguments {
                        kind = merge_scalar_output_kind(
                            kind,
                            classify_scalar_output(s_expr, arg, outer_columns, visiting),
                        );
                    }
                    kind
                }
                ScalarExpr::WindowFunction(_) | ScalarExpr::SubqueryExpr(_) => {
                    ScalarOutputKind::Other
                }
            }
        }

        fn has_outer_only_aggregate_output(
            s_expr: &SExpr,
            output_column: Symbol,
            outer_columns: &ColumnSet,
        ) -> bool {
            let Some(output_scalar) = find_output_scalar(s_expr, output_column) else {
                return false;
            };

            matches!(
                classify_scalar_output(s_expr, &output_scalar, outer_columns, &mut HashSet::new()),
                ScalarOutputKind::OuterOnlyWithAggregate
            )
        }

        let TypeCheckSubqueryPlan {
            s_expr,
            output_context,
        } = match &self.scope.kind {
            ScopeKind::Query => self.adapter.bind_subquery(
                ast_pool,
                self.bind_context,
                self.column_names(),
                self.metadata.clone(),
                subquery,
            )?,
            ScopeKind::Definition(binding) => {
                if let Some(kind) = self.scope.row_definition() {
                    return Err(ErrorCode::SemanticError(format!(
                        "subqueries are not supported in the body of a {kind}"
                    ))
                    .set_span(span));
                }
                let mut parent = BindContext::new();
                parent.binding_depth = self.bind_context.depth();
                parent.udf_cache = self.bind_context.udf_cache.clone();
                let before_aggregate = self.in_aggregate_argument();
                parent.definition_scope =
                    binding.query_scope(before_aggregate, self.sql_udf_depth)?;
                let result = self.adapter.bind_subquery(
                    ast_pool,
                    &parent,
                    self.column_names(),
                    self.metadata.clone(),
                    subquery,
                );
                self.record_query_parameter_uses(&parent.definition_scope, before_aggregate);
                result?
            }
        };
        if matches!(self.scope.kind, ScopeKind::Query) {
            self.bind_context
                .cte_context
                .set_cte_context_and_name(output_context.cte_context);
        }

        // IN and = ANY compare row values positionally; other subquery
        // comparisons retain their existing single-column requirement.
        let tuple_arity = child_expr.as_ref().and_then(|(_, ty)| {
            match (typ, &compare_op, ty.remove_nullable()) {
                (SubqueryType::Any, Some(SubqueryComparisonOp::Equal), DataType::Tuple(fields)) => {
                    Some(fields.len())
                }
                _ => None,
            }
        });
        let output_arity = output_context.columns.len();
        let tuple_column = tuple_arity.is_some_and(|arity| {
            output_arity == 1
                && matches!(output_context.columns[0].data_type.as_ref().remove_nullable(), DataType::Tuple(fields) if fields.len() == arity)
        });
        if (typ == SubqueryType::Scalar || typ == SubqueryType::Any)
            && match tuple_arity {
                Some(arity) => output_arity != arity && !tuple_column,
                None => output_arity > 1,
            }
        {
            let expected = tuple_arity
                .map_or_else(|| "only one column".to_string(), |n| format!("{n} columns"));
            return Err(ErrorCode::SemanticError(format!(
                "Subquery must return {expected}, but got {output_arity} columns"
            ))
            .set_span(span));
        }

        let output_column = output_context.columns[0].clone();
        // Separate columns are compared field by field by the decorrelator,
        // which keeps SQL three-valued semantics for NULL fields.
        let row_columns = if tuple_arity.is_some() && output_arity > 1 {
            output_context.columns.clone()
        } else {
            vec![]
        };

        let mut contain_agg = None;
        if let SetExpr::Select(select_stmt) = &subquery.body {
            if typ == SubqueryType::Scalar {
                let select = &select_stmt.select_list[0];
                if matches!(select, SelectTarget::AliasedExpr { .. }) {
                    // Check if contain aggregation function
                    #[derive(Visitor)]
                    #[visitor(Expr(enter), ASTFunctionCall(enter))]
                    struct AggFuncVisitor {
                        contain_agg: bool,
                        aggregate_function_registry: &'static AggregateRegistry,
                    }
                    impl AggFuncVisitor {
                        fn enter_ast_function_call(&mut self, func: &ASTFunctionCall) {
                            self.contain_agg = self.contain_agg
                                || self
                                    .aggregate_function_registry
                                    .contains(&func.name.to_string());
                        }
                        fn enter_expr(&mut self, expr: &Expr) {
                            self.contain_agg = self.contain_agg
                                || matches!(expr, Expr::CountAll { window: None, .. });
                        }
                    }
                    let mut visitor = AggFuncVisitor {
                        contain_agg: false,
                        aggregate_function_registry: self.adapter.aggregate_function_registry(),
                    };
                    select.drive(&mut visitor);
                    contain_agg = Some(visitor.contain_agg);
                }
            }
        }

        let deref!(mut data_type) = output_column.data_type.clone();

        let rel_expr = RelExpr::with_s_expr(&s_expr);
        let rel_prop = rel_expr.derive_relational_prop()?;

        if typ == SubqueryType::Scalar
            && contain_agg == Some(true)
            && !rel_prop.outer_columns.is_empty()
            && has_outer_only_aggregate_output(
                &s_expr,
                output_context.columns[0].index,
                &rel_prop.outer_columns,
            )
        {
            return Err(ErrorCode::SemanticError(
                "unsupported scalar subquery: aggregate output references only outer columns"
                    .to_string(),
            )
            .set_span(span));
        }

        let mut child_scalar = None;
        if let Some((scalar, expr_ty)) = child_expr {
            child_scalar = Some(Box::new(scalar));
            // wrap nullable to make sure expr and list values have common type.
            if expr_ty.is_nullable() {
                data_type = data_type.wrap_nullable();
            }
        }

        if typ.eq(&SubqueryType::Scalar) {
            data_type = data_type.wrap_nullable();
        }
        let subquery_expr = SubqueryExpr {
            span,
            subquery: Box::new(s_expr),
            child_expr: child_scalar,
            compare_op,
            output_column,
            row_columns,
            projection_index: None,
            data_type: Box::new(data_type),
            typ,
            outer_columns: rel_prop.outer_columns.clone(),
            contain_agg,
        };
        let data_type = subquery_expr.output_data_type();
        Ok(Box::new((subquery_expr.into(), data_type)))
    }
}
