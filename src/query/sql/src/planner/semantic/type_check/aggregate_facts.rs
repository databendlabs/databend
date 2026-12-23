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

//! Facts about the aggregates of lowered expressions, known before they are
//! bound.
//!
//! Some decisions about a SELECT depend on all of its clauses, e.g. whether
//! it is grouped, while binding a clause has effects that belong to the phase
//! it is bound in, e.g. registering its aggregate functions. The decisions
//! read these facts instead, which the lowering classifies with the same
//! nodes the type checker binds, so no clause is bound early.

use std::collections::HashSet;
use std::ops::ControlFlow;

use databend_common_ast::Span;
use databend_common_ast::ast::ColumnID;
use databend_common_ast::ast::ColumnRef;
use databend_common_ast::ast::Identifier;
use databend_common_expression::Scalar;
use databend_common_expression::types::NumberScalar;
use smallvec::SmallVec;

use super::CoreExpr;
use super::CoreExprArena;
use super::CoreExprId;
use super::window::CoreWindow;
use super::window::CoreWindowDesc;
use crate::NameResolutionContext;
use crate::binder::ResolvedRef;
use crate::binder::SelectItemId;
use crate::planner::semantic::normalize_identifier;

/// Where a node is, relative to the constructs that change what an aggregate
/// function in it means.
#[derive(Clone, Copy, Default)]
struct Region {
    /// In the arguments or the specification of a window function, which are
    /// evaluated after the aggregate.
    in_window: bool,
    /// In the specification of a window function, where an aggregate
    /// function must be one the SELECT already has.
    in_window_spec: bool,
    /// In the body of a lambda function.
    in_lambda_body: bool,
}

/// The user-defined functions that are aggregate functions, by normalized
/// name, and how to normalize the names of calls.
pub(crate) struct UdafNames<'a> {
    pub(crate) names: &'a HashSet<String>,
    pub(crate) name_resolution_ctx: &'a NameResolutionContext,
}

impl UdafNames<'_> {
    fn contains(&self, name: &Identifier) -> bool {
        self.names
            .contains(&normalize_identifier(name, self.name_resolution_ctx).name)
    }
}

impl<'a> CoreExprArena<'a> {
    /// Whether the expression makes its SELECT grouped: it calls an aggregate
    /// function outside subqueries, window specifications and lambda bodies,
    /// as `sum(a)` in `sum(sum(a)) OVER ()`. `grouping()` alone does not.
    pub(crate) fn contains_grouping_aggregate(
        &self,
        root: CoreExprId,
        udafs: &UdafNames<'_>,
    ) -> bool {
        self.any_outside_subqueries(root, |expr, region| {
            !region.in_window_spec && !region.in_lambda_body && is_aggregate(expr, udafs)
        })
    }

    /// Whether the expression calls an aggregate function outside subqueries,
    /// window functions and lambda bodies.
    pub(crate) fn contains_aggregate_outside_windows(
        &self,
        root: CoreExprId,
        udafs: &UdafNames<'_>,
    ) -> bool {
        self.any_outside_subqueries(root, |expr, region| {
            !region.in_window && !region.in_lambda_body && is_aggregate(expr, udafs)
        })
    }

    /// Whether the SELECT item at `root` is evaluated after the aggregate of
    /// its SELECT: it calls an aggregate function or `grouping()` outside
    /// subqueries, also in the arguments of a window function, or refers by
    /// alias to an item that is, which `aggregate_item` tells of the item a
    /// name refers to. One walk, which stops at the first such node.
    ///
    /// A name refers to the last of the items with its alias, as the items
    /// it sees are resolved in order, see `AliasLookup`. An item sees the
    /// aliases of the items before it only, but for the arguments of
    /// `grouping()`, which see those of GROUP BY: the walk stops at the call,
    /// visited before its arguments, so `aggregate_item` is only asked of an
    /// item before `root`.
    pub(crate) fn depends_on_aggregate(
        &self,
        root: CoreExprId,
        udafs: &UdafNames<'_>,
        mut aggregate_item: impl FnMut(SelectItemId) -> bool,
    ) -> bool {
        self.any_outside_subqueries(root, |expr, _| match expr {
            CoreExpr::ColumnRef {
                resolved: Some(resolved),
                ..
            } => match resolved.as_ref() {
                Ok(ResolvedRef::Items(items)) => items
                    .iter()
                    .copied()
                    .max_by_key(|item| item.position())
                    .is_some_and(&mut aggregate_item),
                _ => false,
            },
            expr => is_aggregate_or_grouping(expr, udafs),
        })
    }

    /// The name of the node if it is a bare name: an unqualified column
    /// reference by name.
    pub(crate) fn bare_name(&self, id: CoreExprId) -> Option<&'a Identifier> {
        match self.get(id) {
            CoreExpr::ColumnRef {
                column:
                    ColumnRef {
                        database: None,
                        table: None,
                        column: ColumnID::Name(ident),
                    },
                ..
            } => Some(ident),
            _ => None,
        }
    }

    /// The span and value of the node if it is an unsigned integer literal.
    /// Read after names are resolved for a node written as a column
    /// reference, it is the value a script variable reference that SQL names nothing by
    /// stands for, see `ScriptVarRef`, which ORDER BY and GROUP BY read as a
    /// position in the SELECT list.
    pub(crate) fn position_literal(&self, id: CoreExprId) -> Option<(Span, u64)> {
        match self.get(id) {
            CoreExpr::Literal {
                span,
                value: Scalar::Number(NumberScalar::UInt64(value)),
            } => Some((*span, *value)),
            _ => None,
        }
    }

    /// Whether the expression has a subquery, also in a lambda body.
    pub(crate) fn contains_subquery(&self, root: CoreExprId) -> bool {
        self.any_outside_subqueries(root, |expr, _| matches!(expr, CoreExpr::Subquery { .. }))
    }

    /// The names of the calls of user-defined functions outside subqueries.
    pub(crate) fn udf_call_names(&self, root: CoreExprId) -> Vec<&'a Identifier> {
        let mut names = Vec::new();
        // Never breaks.
        let _ = self.visit_outside_subqueries(root, &mut |expr, _| {
            if let CoreExpr::UdfCall { name, .. } = expr {
                names.push(*name);
            }
            ControlFlow::Continue(())
        });
        names
    }

    /// Whether `found` holds of a node outside subqueries, visited before
    /// its children, see `visit_outside_subqueries`.
    fn any_outside_subqueries(
        &self,
        root: CoreExprId,
        mut found: impl FnMut(&CoreExpr<'a>, Region) -> bool,
    ) -> bool {
        self.visit_outside_subqueries(root, &mut |expr, region| match found(expr, region) {
            true => ControlFlow::Break(()),
            false => ControlFlow::Continue(()),
        })
        .is_break()
    }

    /// Visit the nodes under `root` outside subqueries, each before its
    /// children, until `visit` breaks.
    fn visit_outside_subqueries<'s>(
        &'s self,
        root: CoreExprId,
        visit: &mut impl FnMut(&'s CoreExpr<'a>, Region) -> ControlFlow<()>,
    ) -> ControlFlow<()> {
        let mut pending = vec![(root, Region::default())];
        while let Some((id, region)) = pending.pop() {
            let expr = self.get(id);
            visit(expr, region)?;
            let window = Region {
                in_window: true,
                ..region
            };
            let window_spec = Region {
                in_window_spec: true,
                ..window
            };
            match expr {
                CoreExpr::LambdaFunction {
                    args, lambda_expr, ..
                } => {
                    pending.extend(args.iter().map(|arg| (*arg, region)));
                    pending.push((*lambda_expr, Region {
                        in_lambda_body: true,
                        ..region
                    }));
                }
                CoreExpr::AggregateWindowFunction {
                    params,
                    args,
                    order_by,
                    window: desc,
                    ..
                } => {
                    pending.extend(
                        params
                            .iter()
                            .map(|(_, param)| *param)
                            .chain(args.iter().copied())
                            .chain(order_by.iter().map(|order| order.expr))
                            .map(|id| (id, window)),
                    );
                    pending.extend(window_exprs(desc).map(|id| (id, window_spec)));
                }
                CoreExpr::GeneralWindowFunction {
                    args,
                    order_by,
                    window: desc,
                    ..
                } => {
                    pending.extend(
                        args.iter()
                            .copied()
                            .chain(order_by.iter().map(|order| order.expr))
                            .map(|id| (id, window)),
                    );
                    pending.extend(window_exprs(desc).map(|id| (id, window_spec)));
                }
                CoreExpr::CountAllWindowFunction { window: spec, .. } => {
                    pending.extend(window_spec_exprs(spec).map(|id| (id, window_spec)));
                }
                expr => pending.extend(children(expr).into_iter().map(|id| (id, region))),
            }
        }
        ControlFlow::Continue(())
    }
}

/// Whether the node calls an aggregate function or `grouping()`, which are
/// evaluated after the aggregate.
fn is_aggregate_or_grouping(expr: &CoreExpr<'_>, udafs: &UdafNames<'_>) -> bool {
    is_aggregate(expr, udafs)
        || matches!(expr, CoreExpr::Call { func_name, .. } if func_name.eq_ignore_ascii_case("grouping"))
}

/// Whether the node calls an aggregate function, i.e. is evaluated by the
/// aggregate.
fn is_aggregate(expr: &CoreExpr<'_>, udafs: &UdafNames<'_>) -> bool {
    match expr {
        CoreExpr::AggregateFunction { .. } => true,
        CoreExpr::UdfCall { name, .. } => udafs.contains(name),
        _ => false,
    }
}

/// The children of a node other than a window or lambda function, outside
/// subqueries.
fn children(expr: &CoreExpr<'_>) -> SmallVec<[CoreExprId; 4]> {
    match expr {
        CoreExpr::ColumnRef { .. }
        | CoreExpr::Literal { .. }
        | CoreExpr::StageLocation { .. }
        | CoreExpr::LambdaFunction { .. }
        | CoreExpr::AggregateWindowFunction { .. }
        | CoreExpr::GeneralWindowFunction { .. }
        | CoreExpr::CountAllWindowFunction { .. } => SmallVec::new(),
        CoreExpr::Array { exprs, .. } | CoreExpr::Tuple { exprs, .. } => exprs.clone(),
        CoreExpr::Map { kvs, .. } => kvs.iter().map(|(_, value)| *value).collect(),
        CoreExpr::MapAccess { expr, .. } | CoreExpr::Cast { expr, .. } => {
            SmallVec::from_slice(&[*expr])
        }
        CoreExpr::Call { args, .. } | CoreExpr::SetReturningFunction { args, .. } => args.clone(),
        CoreExpr::UdfCall { args, .. } => args.iter().map(|(_, arg)| *arg).collect(),
        CoreExpr::ScalarFunction { params, args, .. } => params
            .iter()
            .map(|(_, param)| *param)
            .chain(args.iter().copied())
            .collect(),
        CoreExpr::InList { expr, list, .. } => {
            std::iter::once(*expr).chain(list.iter().copied()).collect()
        }
        CoreExpr::Subquery { child_expr, .. } => child_expr.iter().copied().collect(),
        CoreExpr::SpecialFunction { function, .. } => function.args().into_iter().collect(),
        CoreExpr::SearchFunction { function, .. } => function.args().collect(),
        CoreExpr::AsyncFunction { function, .. } => function.args().into_iter().collect(),
        CoreExpr::AggregateFunction {
            params,
            args,
            order_by,
            ..
        } => params
            .iter()
            .map(|(_, param)| *param)
            .chain(args.iter().copied())
            .chain(order_by.iter().map(|order| order.expr))
            .collect(),
    }
}

fn window_exprs<'b>(desc: &'b CoreWindowDesc<'_>) -> impl Iterator<Item = CoreExprId> + 'b {
    window_spec_exprs(&desc.window)
}

/// The expressions of an inline window specification. A named window is
/// lowered where it is defined.
fn window_spec_exprs<'b>(window: &'b CoreWindow<'_>) -> impl Iterator<Item = CoreExprId> + 'b {
    let spec = match window {
        CoreWindow::WindowSpec(spec) => Some(spec),
        CoreWindow::WindowReference(_) | CoreWindow::Unresolved(_) => None,
    };
    spec.into_iter().flat_map(|spec| {
        spec.partition_by
            .iter()
            .copied()
            .chain(spec.order_by.iter().map(|order| order.expr))
            .chain(spec.window_frame.iter().flat_map(|frame| frame.exprs()))
    })
}

#[cfg(test)]
mod tests {
    use databend_common_ast::parser::Dialect;
    use databend_common_ast::parser::parse_expr;
    use databend_common_ast::parser::tokenize_sql;

    use super::*;
    use crate::AstPool;

    /// `(contains_grouping_aggregate, contains_aggregate_outside_windows,
    /// contains_aggregate)` of `sql`, with `my_udaf` a user-defined aggregate
    /// function.
    fn facts(sql: &str) -> (bool, bool, bool) {
        let tokens = tokenize_sql(sql).unwrap();
        let expr = parse_expr(&tokens, Dialect::PostgreSQL).unwrap();
        let ast_pool = AstPool::new();
        let mut arena = CoreExprArena::new(&ast_pool, 0, &NameResolutionContext::default());
        let root = arena.lower_ast_expr(&expr).unwrap();
        let names = HashSet::from(["my_udaf".to_string()]);
        let name_resolution_ctx = NameResolutionContext::default();
        let udafs = UdafNames {
            names: &names,
            name_resolution_ctx: &name_resolution_ctx,
        };
        (
            arena.contains_grouping_aggregate(root, &udafs),
            arena.contains_aggregate_outside_windows(root, &udafs),
            arena.depends_on_aggregate(root, &udafs, |_| false),
        )
    }

    #[test]
    fn classifies_aggregates_by_region() {
        for (sql, expected) in [
            ("a + 1", (false, false, false)),
            ("sum(a) + 1", (true, true, true)),
            ("count(*)", (true, true, true)),
            ("my_udaf(a)", (true, true, true)),
            ("my_scalar_udf(a)", (false, false, false)),
            // A window function itself is evaluated after the aggregate.
            ("sum(a) OVER ()", (false, false, false)),
            ("count(*) OVER ()", (false, false, false)),
            // An aggregate in its arguments makes the SELECT grouped.
            ("sum(sum(a)) OVER ()", (true, false, true)),
            ("first_value(my_udaf(a)) OVER ()", (true, false, true)),
            // One in its specification does not, but is evaluated by the
            // aggregate.
            ("row_number() OVER (ORDER BY max(a))", (false, false, true)),
            (
                "row_number() OVER (PARTITION BY my_udaf(a))",
                (false, false, true),
            ),
            ("sum(sum(a)) OVER (ORDER BY max(a))", (true, false, true)),
            ("grouping(a)", (false, false, true)),
            ("(SELECT sum(a) FROM t)", (false, false, false)),
            ("a IN (SELECT max(b) FROM t)", (false, false, false)),
            ("max(b) IN (SELECT 1)", (true, true, true)),
            ("array_transform([1], x -> x + a)", (false, false, false)),
            ("array_transform([sum(a)], x -> x + 1)", (true, true, true)),
            ("coalesce(a, max(b))", (true, true, true)),
            ("CAST(sum(a) AS STRING)", (true, true, true)),
        ] {
            assert_eq!(facts(sql), expected, "{sql}");
        }
    }

    #[test]
    fn collects_names_outside_subqueries() {
        let tokens = tokenize_sql(
            "f(a, t.b) + (SELECT g(c)) + h(d) + array_sum(array_transform([e], x -> x + y))",
        )
        .unwrap();
        let expr = parse_expr(&tokens, Dialect::PostgreSQL).unwrap();
        let ast_pool = AstPool::new();
        let mut arena = CoreExprArena::new(&ast_pool, 0, &NameResolutionContext::default());
        let root = arena.lower_ast_expr(&expr).unwrap();
        let mut udfs = arena
            .udf_call_names(root)
            .iter()
            .map(|name| name.name.clone())
            .collect::<Vec<_>>();
        udfs.sort();
        assert_eq!(udfs, ["f", "h"]);
    }
}
