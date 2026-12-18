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

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;

use databend_common_exception::Result;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::format_runtime_keypaths;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use jsonb::keypath::OwnedKeyPaths;

use super::canonical::CanonicalExpr;
use super::canonical::PathSegment;
use super::canonical::ResolvedColumn;
use super::catalog::BoundStoredTarget;
use super::catalog::StoredColumnCatalog;
use super::safety::is_expr_safe;
use crate::ColumnEntry;
use crate::ColumnSet;
use crate::IndexType;
use crate::Metadata;
use crate::Symbol;
use crate::binder::wrap_cast;
use crate::optimizer::ir::SExpr;
use crate::optimizer::ir::ScanRequiredColumns;
use crate::plans::AggregateFunction;
use crate::plans::BoundColumnRef;
use crate::plans::CastExpr;
use crate::plans::ConstantExpr;
use crate::plans::FunctionCall;
use crate::plans::JoinType;
use crate::plans::RelOperator;
use crate::plans::ScalarExpr;
use crate::plans::Window;
use crate::plans::WindowFuncType;

/// Bottom-up scope metadata propagated from child operators to their parents.
#[derive(Default)]
struct ScopeInfo {
    /// Base tables whose `Scan` outputs flow directly through this subtree.
    available_tables: HashSet<IndexType>,
    /// Subset of `available_tables` that have been NULL-padded by an outer join below.
    null_padded_tables: HashSet<IndexType>,
    /// Trivial exact-type aliases produced by child `EvalScalar` items that were rewritten
    /// to directly reference a `STORED` column (`alias_sym -> BoundColumnRef(stored_sym)`).
    trivial_aliases: HashMap<Symbol, BoundColumnRef>,
}

/// Ambient outer scope available inside correlated `SubqueryExpr`s.
#[derive(Clone, Default)]
struct AmbientScope {
    available_tables: HashSet<IndexType>,
    null_padded_tables: HashSet<IndexType>,
}

pub(super) struct RewriteOutcome {
    pub expr: SExpr,
    pub rewritten_by_table: BTreeMap<IndexType, ColumnSet>,
    pub exact_rewrites: u64,
    pub prefix_rewrites: u64,
}

pub(super) struct PlanRewriter<'a> {
    metadata: &'a Metadata,
    catalog: &'a StoredColumnCatalog,
    func_ctx: &'a FunctionContext,
    /// `STORED` column symbols introduced by rewrites, grouped by `Scan(table_index)`.
    required_scan_columns: BTreeMap<IndexType, ScanRequiredColumns>,
    /// Set of `STORED` column symbols that were chosen as rewrite targets.
    rewritten_stored_symbols: HashSet<Symbol>,
    exact_rewrites: u64,
    prefix_rewrites: u64,
}

impl<'a> PlanRewriter<'a> {
    pub(super) fn new(
        metadata: &'a Metadata,
        catalog: &'a StoredColumnCatalog,
        func_ctx: &'a FunctionContext,
    ) -> Self {
        Self {
            metadata,
            catalog,
            func_ctx,
            required_scan_columns: BTreeMap::new(),
            rewritten_stored_symbols: HashSet::new(),
            exact_rewrites: 0,
            prefix_rewrites: 0,
        }
    }

    pub(super) fn rewrite(mut self, root: SExpr) -> Result<RewriteOutcome> {
        let ambient = AmbientScope::default();
        let (rewritten, _) = self.rewrite_node(&root, &ambient)?;
        let expr = rewritten.unwrap_or(root);
        let expr = if self.required_scan_columns.is_empty() {
            expr
        } else {
            expr.add_column_indexes_to_scans(&self.required_scan_columns)
        };
        let rewritten_by_table = self
            .required_scan_columns
            .into_iter()
            .map(|(table_index, req)| (table_index, req.columns))
            .collect();
        Ok(RewriteOutcome {
            expr,
            rewritten_by_table,
            exact_rewrites: self.exact_rewrites,
            prefix_rewrites: self.prefix_rewrites,
        })
    }

    /// Recursively rewrite `expr` bottom-up, returning `(Some(new_expr), scope)` when
    /// any descendant or scalar expression changed, or `(None, scope)` when untouched.
    #[recursive::recursive]
    fn rewrite_node(
        &mut self,
        expr: &SExpr,
        ambient: &AmbientScope,
    ) -> Result<(Option<SExpr>, ScopeInfo)> {
        match expr.plan() {
            RelOperator::Scan(scan) => {
                let mut available_tables = HashSet::new();
                available_tables.insert(scan.table_index);
                let scope = ScopeInfo {
                    available_tables,
                    null_padded_tables: HashSet::new(),
                    trivial_aliases: HashMap::new(),
                };
                if let Some(predicates) = &scan.push_down_predicates {
                    let mut new_predicates = predicates.clone();
                    let mut changed = false;
                    for pred in &mut new_predicates {
                        changed |= self.rewrite_scalar_expr(pred, &scope, ambient, false)?;
                    }
                    if changed {
                        let mut new_scan = scan.clone();
                        new_scan.push_down_predicates = Some(new_predicates);
                        return Ok((Some(expr.replace_plan(new_scan)), scope));
                    }
                }
                Ok((None, scope))
            }
            RelOperator::EvalScalar(eval) => {
                let (new_child, child_scope) = self.rewrite_node(expr.child(0)?, ambient)?;
                let mut new_items = eval.items.clone();
                let mut plan_changed = false;
                for item in &mut new_items {
                    plan_changed |=
                        self.rewrite_scalar_expr(&mut item.scalar, &child_scope, ambient, true)?;
                }

                let mut out_aliases = child_scope.trivial_aliases.clone();
                for item in &new_items {
                    if let ScalarExpr::BoundColumnRef(col_ref) = &item.scalar
                        && self
                            .rewritten_stored_symbols
                            .contains(&col_ref.column.index)
                        && self.metadata.column(item.index).data_type() == *col_ref.column.data_type
                    {
                        out_aliases.insert(item.index, col_ref.clone());
                    } else {
                        out_aliases.remove(&item.index);
                    }
                }

                let out_scope = ScopeInfo {
                    available_tables: child_scope.available_tables,
                    null_padded_tables: child_scope.null_padded_tables,
                    trivial_aliases: out_aliases,
                };
                let new_expr = rebuild_unary(expr, new_child, plan_changed, || {
                    let mut new_eval = eval.clone();
                    new_eval.items = new_items;
                    RelOperator::EvalScalar(new_eval)
                });
                Ok((new_expr, out_scope))
            }
            RelOperator::Filter(filter) => {
                let (new_child, child_scope) = self.rewrite_node(expr.child(0)?, ambient)?;
                let mut new_predicates = filter.predicates.clone();
                let mut plan_changed = false;
                for pred in &mut new_predicates {
                    plan_changed |= self.rewrite_scalar_expr(pred, &child_scope, ambient, true)?;
                }
                let new_expr = rebuild_unary(expr, new_child, plan_changed, || {
                    let mut new_filter = filter.clone();
                    new_filter.predicates = new_predicates;
                    RelOperator::Filter(new_filter)
                });
                Ok((new_expr, child_scope))
            }
            RelOperator::Join(join) => {
                let (new_left, left_scope) = self.rewrite_node(expr.child(0)?, ambient)?;
                let (new_right, right_scope) = self.rewrite_node(expr.child(1)?, ambient)?;

                // Inside ON conditions, this join's own NULL-padding has not happened yet.
                let mut on_scope = ScopeInfo::default();
                on_scope
                    .available_tables
                    .extend(left_scope.available_tables.iter().copied());
                on_scope
                    .available_tables
                    .extend(right_scope.available_tables.iter().copied());
                on_scope
                    .null_padded_tables
                    .extend(left_scope.null_padded_tables.iter().copied());
                on_scope
                    .null_padded_tables
                    .extend(right_scope.null_padded_tables.iter().copied());
                on_scope
                    .trivial_aliases
                    .extend(left_scope.trivial_aliases.clone());
                on_scope
                    .trivial_aliases
                    .extend(right_scope.trivial_aliases.clone());

                let mut new_join = join.clone();
                let mut plan_changed = false;
                for cond in &mut new_join.equi_conditions {
                    plan_changed |=
                        self.rewrite_scalar_expr(&mut cond.left, &on_scope, ambient, true)?;
                    plan_changed |=
                        self.rewrite_scalar_expr(&mut cond.right, &on_scope, ambient, true)?;
                }
                for cond in &mut new_join.non_equi_conditions {
                    plan_changed |= self.rewrite_scalar_expr(cond, &on_scope, ambient, true)?;
                }
                if plan_changed {
                    new_join.spatial_join = None;
                }

                let out_scope = compute_join_output_scope(join.join_type, left_scope, right_scope);
                let new_expr = rebuild_binary(expr, new_left, new_right, plan_changed, || {
                    RelOperator::Join(new_join)
                });
                Ok((new_expr, out_scope))
            }
            RelOperator::Aggregate(agg) => {
                let (new_child, child_scope) = self.rewrite_node(expr.child(0)?, ambient)?;
                let mut new_agg = agg.clone();
                let mut plan_changed = false;
                // Only rewrite complex non-column-ref group scalars; keep `item.index` intact.
                for item in &mut new_agg.group_items {
                    if !item.scalar.is_column_ref() {
                        plan_changed |= self.rewrite_scalar_expr(
                            &mut item.scalar,
                            &child_scope,
                            ambient,
                            true,
                        )?;
                    }
                }
                // Forward trivial aliases into aggregate arguments so `RuleFoldCountAggregate`
                // sees `BoundColumnRef(stored_sym)` directly.
                for item in &mut new_agg.aggregate_functions {
                    plan_changed |=
                        self.rewrite_scalar_expr(&mut item.scalar, &child_scope, ambient, true)?;
                }
                let new_expr = rebuild_unary(expr, new_child, plan_changed, || {
                    RelOperator::Aggregate(new_agg)
                });
                Ok((new_expr, ScopeInfo::default()))
            }
            RelOperator::Sort(sort) => {
                let (new_child, child_scope) = self.rewrite_node(expr.child(0)?, ambient)?;
                let mut new_sort = sort.clone();
                let mut plan_changed = false;
                for item in &mut new_sort.items {
                    if let Some(target) = child_scope.trivial_aliases.get(&item.index) {
                        item.index = target.column.index;
                        plan_changed = true;
                    }
                }
                if let Some(window_part) = &mut new_sort.window_partition {
                    for item in &mut window_part.partition_by {
                        if !item.scalar.is_column_ref() {
                            plan_changed |= self.rewrite_scalar_expr(
                                &mut item.scalar,
                                &child_scope,
                                ambient,
                                false,
                            )?;
                        }
                    }
                    plan_changed |= self.rewrite_window_func_type(
                        &mut window_part.func,
                        &child_scope,
                        ambient,
                    )?;
                }
                let new_expr = rebuild_unary(expr, new_child, plan_changed, || {
                    RelOperator::Sort(new_sort)
                });
                Ok((new_expr, child_scope))
            }
            RelOperator::TopN(top_n) => {
                let (new_child, child_scope) = self.rewrite_node(expr.child(0)?, ambient)?;
                let mut new_top_n = top_n.clone();
                let mut plan_changed = false;
                for item in &mut new_top_n.items {
                    if let Some(target) = child_scope.trivial_aliases.get(&item.index) {
                        item.index = target.column.index;
                        plan_changed = true;
                    }
                }
                let new_expr = rebuild_unary(expr, new_child, plan_changed, || {
                    RelOperator::TopN(new_top_n)
                });
                Ok((new_expr, child_scope))
            }
            RelOperator::Limit(_) => {
                let (new_child, child_scope) = self.rewrite_node(expr.child(0)?, ambient)?;
                let new_expr =
                    new_child.map(|c| expr.replace_children(vec![std::sync::Arc::new(c)]));
                Ok((new_expr, child_scope))
            }
            RelOperator::Window(window) => {
                let (new_child, child_scope) = self.rewrite_node(expr.child(0)?, ambient)?;
                let mut new_window = window.clone();
                let plan_changed = self.rewrite_window(&mut new_window, &child_scope, ambient)?;
                let new_expr = rebuild_unary(expr, new_child, plan_changed, || {
                    RelOperator::Window(new_window)
                });
                Ok((new_expr, child_scope))
            }
            RelOperator::WindowGroup(group) => {
                let (new_child, child_scope) = self.rewrite_node(expr.child(0)?, ambient)?;
                let mut new_group = group.clone();
                let mut plan_changed = false;
                for item in &mut new_group.scalar_items {
                    plan_changed |=
                        self.rewrite_scalar_expr(&mut item.scalar, &child_scope, ambient, true)?;
                }
                for window in &mut new_group.windows {
                    plan_changed |= self.rewrite_window(window, &child_scope, ambient)?;
                }
                let new_expr = rebuild_unary(expr, new_child, plan_changed, || {
                    RelOperator::WindowGroup(new_group)
                });
                Ok((new_expr, child_scope))
            }
            RelOperator::ProjectSet(project_set) => {
                let (new_child, child_scope) = self.rewrite_node(expr.child(0)?, ambient)?;
                let mut new_ps = project_set.clone();
                let mut plan_changed = false;
                for srf in &mut new_ps.srfs {
                    plan_changed |=
                        self.rewrite_scalar_expr(&mut srf.scalar, &child_scope, ambient, true)?;
                }
                let new_expr = rebuild_unary(expr, new_child, plan_changed, || {
                    RelOperator::ProjectSet(new_ps)
                });
                Ok((new_expr, child_scope))
            }
            RelOperator::Udf(udf) => {
                let (new_child, child_scope) = self.rewrite_node(expr.child(0)?, ambient)?;
                let mut new_udf = udf.clone();
                let mut plan_changed = false;
                for item in &mut new_udf.items {
                    plan_changed |=
                        self.rewrite_scalar_expr(&mut item.scalar, &child_scope, ambient, true)?;
                }
                let new_expr =
                    rebuild_unary(expr, new_child, plan_changed, || RelOperator::Udf(new_udf));
                Ok((new_expr, child_scope))
            }
            RelOperator::AsyncFunction(async_fn) => {
                let (new_child, child_scope) = self.rewrite_node(expr.child(0)?, ambient)?;
                let mut new_async = async_fn.clone();
                let mut plan_changed = false;
                for item in &mut new_async.items {
                    plan_changed |=
                        self.rewrite_scalar_expr(&mut item.scalar, &child_scope, ambient, true)?;
                }
                let new_expr = rebuild_unary(expr, new_child, plan_changed, || {
                    RelOperator::AsyncFunction(new_async)
                });
                Ok((new_expr, child_scope))
            }
            RelOperator::UnionAll(union_all) => {
                let (new_left, left_scope) = self.rewrite_node(expr.child(0)?, ambient)?;
                let (new_right, right_scope) = self.rewrite_node(expr.child(1)?, ambient)?;
                let mut new_union = union_all.clone();
                let mut plan_changed = false;
                for (_, coercion) in &mut new_union.left_outputs {
                    if let Some(scalar) = coercion {
                        plan_changed |=
                            self.rewrite_scalar_expr(scalar, &left_scope, ambient, true)?;
                    }
                }
                for (_, coercion) in &mut new_union.right_outputs {
                    if let Some(scalar) = coercion {
                        plan_changed |=
                            self.rewrite_scalar_expr(scalar, &right_scope, ambient, true)?;
                    }
                }
                let new_expr = rebuild_binary(expr, new_left, new_right, plan_changed, || {
                    RelOperator::UnionAll(new_union)
                });
                Ok((new_expr, ScopeInfo::default()))
            }
            RelOperator::Sequence(_) => {
                let mut new_children = Vec::with_capacity(expr.arity());
                let mut any_changed = false;
                let mut last_scope = ScopeInfo::default();
                for child in expr.children() {
                    let (rewritten_child, scope) = self.rewrite_node(child, ambient)?;
                    if let Some(new_c) = rewritten_child {
                        any_changed = true;
                        new_children.push(std::sync::Arc::new(new_c));
                    } else {
                        new_children.push(std::sync::Arc::new(child.clone()));
                    }
                    last_scope = scope;
                }
                let new_expr = any_changed.then(|| expr.replace_children(new_children));
                Ok((new_expr, last_scope))
            }
            RelOperator::MaterializedCTE(_) => {
                let (new_child, _) = self.rewrite_node(expr.child(0)?, ambient)?;
                let new_expr =
                    new_child.map(|c| expr.replace_children(vec![std::sync::Arc::new(c)]));
                Ok((new_expr, ScopeInfo::default()))
            }
            RelOperator::DummyTableScan(_)
            | RelOperator::ConstantTableScan(_)
            | RelOperator::ExpressionScan(_)
            | RelOperator::CacheScan(_)
            | RelOperator::RecursiveCteScan(_)
            | RelOperator::Mutation(_)
            | RelOperator::CompactBlock(_)
            | RelOperator::MutationSource(_)
            | RelOperator::MaterializedCTERef(_) => {
                let mut new_children = Vec::with_capacity(expr.arity());
                let mut any_changed = false;
                for child in expr.children() {
                    let (rewritten_child, _) = self.rewrite_node(child, ambient)?;
                    if let Some(new_c) = rewritten_child {
                        any_changed = true;
                        new_children.push(std::sync::Arc::new(new_c));
                    } else {
                        new_children.push(std::sync::Arc::new(child.clone()));
                    }
                }
                let new_expr = any_changed.then(|| expr.replace_children(new_children));
                Ok((new_expr, ScopeInfo::default()))
            }
        }
    }

    fn rewrite_window(
        &mut self,
        window: &mut Window,
        scope: &ScopeInfo,
        ambient: &AmbientScope,
    ) -> Result<bool> {
        let mut changed = false;
        for arg in &mut window.arguments {
            if !arg.scalar.is_column_ref() {
                changed |= self.rewrite_scalar_expr(&mut arg.scalar, scope, ambient, false)?;
            }
        }
        for part in &mut window.partition_by {
            if !part.scalar.is_column_ref() {
                changed |= self.rewrite_scalar_expr(&mut part.scalar, scope, ambient, false)?;
            }
        }
        for order in &mut window.order_by {
            if !order.order_by_item.scalar.is_column_ref() {
                changed |= self.rewrite_scalar_expr(
                    &mut order.order_by_item.scalar,
                    scope,
                    ambient,
                    false,
                )?;
            }
        }
        changed |= self.rewrite_window_func_type(&mut window.function, scope, ambient)?;
        Ok(changed)
    }

    fn rewrite_window_func_type(
        &mut self,
        func: &mut WindowFuncType,
        scope: &ScopeInfo,
        ambient: &AmbientScope,
    ) -> Result<bool> {
        match func {
            WindowFuncType::Aggregate(agg_func) => {
                // Keep `window.function` argument symbols aligned with `window.arguments`
                // and `Sort::pre_projection`; child `EvalScalar` already rewrote them.
                self.rewrite_aggregate_function(agg_func, scope, ambient, false)
            }
            _ => Ok(false),
        }
    }

    fn rewrite_aggregate_function(
        &mut self,
        agg_func: &mut AggregateFunction,
        scope: &ScopeInfo,
        ambient: &AmbientScope,
        allow_alias_forward: bool,
    ) -> Result<bool> {
        let mut changed = false;
        for arg in &mut agg_func.args {
            changed |= self.rewrite_scalar_expr(arg, scope, ambient, allow_alias_forward)?;
        }
        for sort_desc in &mut agg_func.sort_descs {
            changed |=
                self.rewrite_scalar_expr(&mut sort_desc.expr, scope, ambient, allow_alias_forward)?;
        }
        Ok(changed)
    }

    /// Top-down exact match -> longest `VARIANT` prefix match -> recurse children.
    #[recursive::recursive]
    fn rewrite_scalar_expr(
        &mut self,
        scalar: &mut ScalarExpr,
        scope: &ScopeInfo,
        ambient: &AmbientScope,
        allow_alias_forward: bool,
    ) -> Result<bool> {
        // 0. Forward trivial aliases (`alias_sym -> BoundColumnRef(stored_sym)`) when allowed.
        if allow_alias_forward
            && let ScalarExpr::BoundColumnRef(col_ref) = scalar
            && let Some(target_ref) = scope.trivial_aliases.get(&col_ref.column.index)
            && *col_ref.column.data_type == *target_ref.column.data_type
        {
            *col_ref = target_ref.clone();
            return Ok(true);
        }

        // 1. Try whole-subtree exact match and longest VARIANT prefix match.
        if let Some(replacement) = self.try_match_scalar(scalar, scope, ambient)? {
            *scalar = replacement;
            return Ok(true);
        }

        // 2. Recurse into child scalar expressions and embedded subqueries.
        let mut changed = false;
        match scalar {
            ScalarExpr::BoundColumnRef(_)
            | ScalarExpr::ConstantExpr(_)
            | ScalarExpr::TypedConstantExpr(_, _) => {}
            ScalarExpr::FunctionCall(call) => {
                for arg in &mut call.arguments {
                    changed |=
                        self.rewrite_scalar_expr(arg, scope, ambient, allow_alias_forward)?;
                }
            }
            ScalarExpr::CastExpr(cast) => {
                changed |= self.rewrite_scalar_expr(
                    &mut cast.argument,
                    scope,
                    ambient,
                    allow_alias_forward,
                )?;
            }
            ScalarExpr::LambdaFunction(func) => {
                for arg in &mut func.args {
                    changed |=
                        self.rewrite_scalar_expr(arg, scope, ambient, allow_alias_forward)?;
                }
            }
            ScalarExpr::AggregateFunction(agg_func) => {
                changed |=
                    self.rewrite_aggregate_function(agg_func, scope, ambient, allow_alias_forward)?;
            }
            ScalarExpr::WindowFunction(win_func) => {
                for part in &mut win_func.partition_by {
                    changed |=
                        self.rewrite_scalar_expr(part, scope, ambient, allow_alias_forward)?;
                }
                for order in &mut win_func.order_by {
                    changed |= self.rewrite_scalar_expr(
                        &mut order.expr,
                        scope,
                        ambient,
                        allow_alias_forward,
                    )?;
                }
                changed |= self.rewrite_window_func_type(&mut win_func.func, scope, ambient)?;
            }
            ScalarExpr::SubqueryExpr(subquery) => {
                if let Some(child_expr) = &mut subquery.child_expr {
                    changed |=
                        self.rewrite_scalar_expr(child_expr, scope, ambient, allow_alias_forward)?;
                }
                let mut child_ambient = ambient.clone();
                child_ambient
                    .available_tables
                    .extend(scope.available_tables.iter().copied());
                child_ambient
                    .null_padded_tables
                    .extend(scope.null_padded_tables.iter().copied());
                let (new_sub, _) = self.rewrite_node(&subquery.subquery, &child_ambient)?;
                if let Some(new_sub) = new_sub {
                    subquery.subquery = Box::new(new_sub);
                    changed = true;
                }
            }
            ScalarExpr::UDFCall(udf) => {
                for arg in &mut udf.arguments {
                    changed |=
                        self.rewrite_scalar_expr(arg, scope, ambient, allow_alias_forward)?;
                }
            }
            ScalarExpr::UDAFCall(udaf) => {
                for arg in &mut udaf.arguments {
                    changed |=
                        self.rewrite_scalar_expr(arg, scope, ambient, allow_alias_forward)?;
                }
            }
            ScalarExpr::UDFLambdaCall(udf_lambda) => {
                changed |= self.rewrite_scalar_expr(
                    &mut udf_lambda.scalar,
                    scope,
                    ambient,
                    allow_alias_forward,
                )?;
            }
            ScalarExpr::AsyncFunctionCall(async_call) => {
                for arg in &mut async_call.arguments {
                    changed |=
                        self.rewrite_scalar_expr(arg, scope, ambient, allow_alias_forward)?;
                }
            }
        }
        Ok(changed)
    }

    /// Attempt exact match, then longest `VARIANT` prefix match, for a single-table
    /// candidate scalar expression.
    fn try_match_scalar(
        &mut self,
        scalar: &ScalarExpr,
        scope: &ScopeInfo,
        ambient: &AmbientScope,
    ) -> Result<Option<ScalarExpr>> {
        // Only lower expressions that can produce a valid `Expr<Symbol>`.
        if matches!(
            scalar,
            ScalarExpr::ConstantExpr(_)
                | ScalarExpr::TypedConstantExpr(_, _)
                | ScalarExpr::AggregateFunction(_)
                | ScalarExpr::WindowFunction(_)
                | ScalarExpr::SubqueryExpr(_)
                | ScalarExpr::UDFCall(_)
                | ScalarExpr::UDAFCall(_)
                | ScalarExpr::AsyncFunctionCall(_)
        ) {
            return Ok(None);
        }

        // Fast single-table & stored-catalog check before lowering to `Expr`.
        let Some((table_index, is_vc_backed)) = self.single_eligible_table(scalar, scope, ambient)
        else {
            return Ok(None);
        };
        let Some(table_catalog) = self.catalog.table(table_index) else {
            return Ok(None);
        };

        // Lower `ScalarExpr` -> typed `Expr<Symbol>`.
        let Ok(typed_expr) = scalar.as_expr_with(&|binding| binding.index) else {
            return Ok(None);
        };
        if !is_expr_safe(&typed_expr, self.func_ctx, &BUILTIN_FUNCTIONS) {
            return Ok(None);
        }

        let canonical =
            CanonicalExpr::from_expr(&typed_expr, self.func_ctx, &BUILTIN_FUNCTIONS, &|sym| {
                self.resolve_query_symbol(*sym, table_index)
            });
        let Some(canonical) = canonical else {
            return Ok(None);
        };

        let is_null_padded = scope.null_padded_tables.contains(&table_index)
            || ambient.null_padded_tables.contains(&table_index);
        let orig_type = scalar.data_type().into_owned();

        // 1. Exact match.
        if let Some(target) = table_catalog.lookup_exact(&canonical) {
            // Avoid rewriting a `BoundColumnRef` to itself.
            if matches!(scalar, ScalarExpr::BoundColumnRef(c) if c.column.index == target.symbol) {
                return Ok(None);
            }
            if target.should_route(is_vc_backed)
                && (!is_null_padded || target.strict_null_preserving)
                && target.data_type.remove_nullable() == orig_type.remove_nullable()
            {
                let replacement =
                    self.build_exact_replacement(target, &orig_type, is_null_padded, scalar.span());
                return Ok(Some(replacement));
            }
        }

        // 2. Longest VARIANT prefix match (only when the query expression is NOT already
        // backed by a flat leaf VirtualColumn, so we never regress a typed VC read to JSONB parsing).
        if !is_vc_backed {
            if let Some(replacement) = self.try_prefix_replacement(
                table_catalog,
                &canonical,
                &orig_type,
                is_null_padded,
                scalar.span(),
            )? {
                return Ok(Some(replacement));
            }
        }

        Ok(None)
    }

    /// Check that every column referenced by `scalar` belongs to a single base table
    /// reachable in `scope`/`ambient` that has eligible `STORED` columns.
    /// Returns `(table_index, is_vc_backed)`.
    fn single_eligible_table(
        &self,
        scalar: &ScalarExpr,
        scope: &ScopeInfo,
        ambient: &AmbientScope,
    ) -> Option<(IndexType, bool)> {
        let used = scalar.used_columns();
        if used.is_empty() {
            return None;
        }
        let mut target_table: Option<IndexType> = None;
        let mut is_vc_backed = false;

        for sym in used {
            if sym.as_usize() >= self.metadata.columns().len() {
                return None;
            }
            let table_index = match self.metadata.column(sym) {
                ColumnEntry::BaseTableColumn(base) if base.path_indices.is_none() => {
                    base.table_index
                }
                ColumnEntry::VirtualColumn(vc) => {
                    is_vc_backed = true;
                    vc.table_index
                }
                _ => return None,
            };
            match target_table {
                None => target_table = Some(table_index),
                Some(prev) if prev != table_index => return None,
                Some(_) => {}
            }
        }

        let table_index = target_table?;
        if !self.catalog.contains_table(table_index) {
            return None;
        }
        if !scope.available_tables.contains(&table_index)
            && !ambient.available_tables.contains(&table_index)
        {
            return None;
        }
        Some((table_index, is_vc_backed))
    }

    fn resolve_query_symbol(
        &self,
        sym: Symbol,
        expected_table: IndexType,
    ) -> Option<ResolvedColumn> {
        if sym.as_usize() >= self.metadata.columns().len() {
            return None;
        }
        match self.metadata.column(sym) {
            ColumnEntry::BaseTableColumn(base)
                if base.table_index == expected_table && base.path_indices.is_none() =>
            {
                Some(ResolvedColumn::Base(base.column_id))
            }
            ColumnEntry::VirtualColumn(vc) if vc.table_index == expected_table => {
                Some(ResolvedColumn::Virtual {
                    source_column_id: vc.source_column_id,
                    key_paths: vc.key_paths.clone(),
                    data_type: DataType::from(&vc.data_type),
                    is_try: vc.is_try,
                })
            }
            _ => None,
        }
    }

    fn build_exact_replacement(
        &mut self,
        target: &BoundStoredTarget,
        orig_type: &DataType,
        is_null_padded: bool,
        span: databend_common_ast::Span,
    ) -> ScalarExpr {
        self.record_required_stored_column(target.table_index, target.symbol);
        self.exact_rewrites += 1;
        let binding = target.column_binding(is_null_padded);
        let col_type = (*binding.data_type).clone();
        let col_ref: ScalarExpr = BoundColumnRef {
            span,
            column: binding,
        }
        .into();

        if &col_type == orig_type {
            col_ref
        } else {
            // Adjust only outer nullability so `ScalarExpr::data_type()` remains invariant.
            wrap_cast(&col_ref, orig_type)
        }
    }

    fn try_prefix_replacement(
        &mut self,
        table_catalog: &super::catalog::StoredTableCatalog,
        canonical: &CanonicalExpr,
        orig_type: &DataType,
        is_null_padded: bool,
        span: databend_common_ast::Span,
    ) -> Result<Option<ScalarExpr>> {
        enum PrefixKind<'a> {
            Variant(&'a [PathSegment]),
            VariantToString(&'a [PathSegment]),
            Cast {
                is_try: bool,
                dest_type: &'a DataType,
                path: &'a [PathSegment],
            },
        }

        let (src_col_id, kind) = match canonical {
            CanonicalExpr::VariantPath { .. } => {
                let Some((col_id, path)) = canonical.as_column_variant_path() else {
                    return Ok(None);
                };
                (col_id, PrefixKind::Variant(path))
            }
            CanonicalExpr::VariantToString(inner) => {
                let Some((col_id, path)) = inner.as_column_variant_path() else {
                    return Ok(None);
                };
                (col_id, PrefixKind::VariantToString(path))
            }
            CanonicalExpr::Cast {
                is_try,
                dest_type,
                expr,
            } => {
                let Some((col_id, path)) = expr.as_column_variant_path() else {
                    return Ok(None);
                };
                (col_id, PrefixKind::Cast {
                    is_try: *is_try,
                    dest_type,
                    path,
                })
            }
            _ => return Ok(None),
        };

        let path = match &kind {
            PrefixKind::Variant(p)
            | PrefixKind::VariantToString(p)
            | PrefixKind::Cast { path: p, .. } => *p,
        };
        let Some((target, suffix)) = table_catalog.lookup_variant_prefix(src_col_id, path) else {
            return Ok(None);
        };
        if is_null_padded && !target.strict_null_preserving {
            return Ok(None);
        }

        let suffix_keypaths = OwnedKeyPaths {
            paths: suffix.iter().map(PathSegment::to_owned_key_path).collect(),
        };
        let path_str = format_runtime_keypaths(&suffix_keypaths);
        let path_scalar: ScalarExpr = ConstantExpr {
            span: None,
            value: Scalar::String(path_str),
        }
        .into();

        let stored_ref: ScalarExpr = BoundColumnRef {
            span,
            column: target.column_binding(is_null_padded),
        }
        .into();

        let rebuilt: ScalarExpr = match kind {
            PrefixKind::Variant(_) => FunctionCall::new(span, "get_by_keypath", vec![], vec![
                stored_ref,
                path_scalar,
            ])?
            .into(),
            PrefixKind::VariantToString(_) => {
                FunctionCall::new(span, "get_by_keypath_string", vec![], vec![
                    stored_ref,
                    path_scalar,
                ])?
                .into()
            }
            PrefixKind::Cast {
                is_try, dest_type, ..
            } => {
                let extracted: ScalarExpr =
                    FunctionCall::new(span, "get_by_keypath", vec![], vec![
                        stored_ref,
                        path_scalar,
                    ])?
                    .into();
                CastExpr {
                    span,
                    is_try,
                    argument: Box::new(extracted),
                    target_type: Box::new(dest_type.clone()),
                }
                .into()
            }
        };

        let rebuilt_type = rebuilt.data_type().into_owned();
        if &rebuilt_type == orig_type {
            self.record_required_stored_column(target.table_index, target.symbol);
            self.prefix_rewrites += 1;
            Ok(Some(rebuilt))
        } else if rebuilt_type.remove_nullable() == orig_type.remove_nullable() {
            self.record_required_stored_column(target.table_index, target.symbol);
            self.prefix_rewrites += 1;
            Ok(Some(wrap_cast(&rebuilt, orig_type)))
        } else {
            Ok(None)
        }
    }

    fn record_required_stored_column(&mut self, table_index: IndexType, stored_sym: Symbol) {
        self.rewritten_stored_symbols.insert(stored_sym);
        self.required_scan_columns
            .entry(table_index)
            .or_insert_with(|| ScanRequiredColumns {
                columns: BTreeSet::new(),
                inverted_index: None,
                vector_index: None,
            })
            .columns
            .insert(stored_sym);
    }
}

fn compute_join_output_scope(join_type: JoinType, left: ScopeInfo, right: ScopeInfo) -> ScopeInfo {
    match join_type {
        JoinType::Inner | JoinType::InnerAny | JoinType::Cross | JoinType::Asof => {
            let mut available_tables = left.available_tables;
            available_tables.extend(right.available_tables);
            let mut null_padded_tables = left.null_padded_tables;
            null_padded_tables.extend(right.null_padded_tables);
            let mut trivial_aliases = left.trivial_aliases;
            trivial_aliases.extend(right.trivial_aliases);
            ScopeInfo {
                available_tables,
                null_padded_tables,
                trivial_aliases,
            }
        }
        JoinType::Left | JoinType::LeftAny | JoinType::LeftSingle | JoinType::LeftAsof => {
            let mut available_tables = left.available_tables;
            available_tables.extend(right.available_tables.iter().copied());
            let mut null_padded_tables = left.null_padded_tables;
            null_padded_tables.extend(right.available_tables);
            ScopeInfo {
                available_tables,
                null_padded_tables,
                trivial_aliases: left.trivial_aliases,
            }
        }
        JoinType::Right | JoinType::RightAny | JoinType::RightSingle | JoinType::RightAsof => {
            let mut available_tables = left.available_tables.clone();
            available_tables.extend(right.available_tables);
            let mut null_padded_tables = right.null_padded_tables;
            null_padded_tables.extend(left.available_tables);
            ScopeInfo {
                available_tables,
                null_padded_tables,
                trivial_aliases: right.trivial_aliases,
            }
        }
        JoinType::Full | JoinType::FullAsof => {
            let mut available_tables = left.available_tables;
            available_tables.extend(right.available_tables);
            let null_padded_tables = available_tables.clone();
            ScopeInfo {
                available_tables,
                null_padded_tables,
                trivial_aliases: HashMap::new(),
            }
        }
        JoinType::LeftSemi | JoinType::LeftAnti | JoinType::RightMark => left,
        JoinType::RightSemi | JoinType::RightAnti | JoinType::LeftMark => right,
    }
}

fn rebuild_unary(
    expr: &SExpr,
    new_child: Option<SExpr>,
    plan_changed: bool,
    build_plan: impl FnOnce() -> RelOperator,
) -> Option<SExpr> {
    match (new_child, plan_changed) {
        (None, false) => None,
        (Some(child), false) => Some(expr.replace_children(vec![std::sync::Arc::new(child)])),
        (None, true) => Some(expr.replace_plan(build_plan())),
        (Some(child), true) => Some(
            expr.replace_children(vec![std::sync::Arc::new(child)])
                .replace_plan(build_plan()),
        ),
    }
}

fn rebuild_binary(
    expr: &SExpr,
    new_left: Option<SExpr>,
    new_right: Option<SExpr>,
    plan_changed: bool,
    build_plan: impl FnOnce() -> RelOperator,
) -> Option<SExpr> {
    if new_left.is_none() && new_right.is_none() && !plan_changed {
        return None;
    }
    let children_changed = new_left.is_some() || new_right.is_some();
    let base = if children_changed {
        let left = new_left
            .map(std::sync::Arc::new)
            .unwrap_or_else(|| expr.children[0].clone());
        let right = new_right
            .map(std::sync::Arc::new)
            .unwrap_or_else(|| expr.children[1].clone());
        expr.replace_children(vec![left, right])
    } else {
        expr.clone()
    };
    if plan_changed {
        Some(base.replace_plan(build_plan()))
    } else {
        Some(base)
    }
}
