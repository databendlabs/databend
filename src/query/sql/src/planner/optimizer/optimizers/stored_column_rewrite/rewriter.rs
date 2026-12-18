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
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_exception::Result;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::format_runtime_keypaths;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use jsonb::keypath::OwnedKeyPath;
use jsonb::keypath::OwnedKeyPaths;

use super::canonical::CanonicalExpr;
use super::canonical::ResolvedColumn;
use super::catalog::BoundStoredTarget;
use super::catalog::StoredColumnCatalog;
use super::catalog::StoredTableCatalog;
use super::safety::is_expr_safe;
use crate::ColumnEntry;
use crate::ColumnSet;
use crate::IndexType;
use crate::Metadata;
use crate::Symbol;
use crate::binder::wrap_cast;
use crate::optimizer::ir::SExpr;
use crate::plans::BoundColumnRef;
use crate::plans::CastExpr;
use crate::plans::ConstantExpr;
use crate::plans::FunctionCall;
use crate::plans::JoinType;
use crate::plans::RelOperator;
use crate::plans::ScalarExpr;
use crate::plans::ScalarItem;
use crate::plans::SortItem;
use crate::plans::SubqueryExpr;
use crate::plans::VisitorMut;
use crate::plans::Window;
use crate::plans::WindowFunc;
use crate::plans::WindowFuncType;
use crate::plans::walk_expr_mut;

/// Unified scope state combining local child-scan availability, outer-join NULL-padding,
/// trivial `EvalScalar` aliases, and enclosing correlated / `LATERAL` table visibility.
#[derive(Clone, Default)]
struct RewriteScope {
    /// Base tables directly reachable at this node (local child scans + inherited outer tables).
    available_tables: HashSet<IndexType>,
    /// Subset of `available_tables` NULL-padded by an outer join.
    null_padded_tables: HashSet<IndexType>,
    /// Enclosing correlated / `LATERAL` tables preserved across local pipeline breakers.
    inherited_tables: HashSet<IndexType>,
    inherited_null_padded: HashSet<IndexType>,
    /// Trivial exact-type aliases (`alias_sym -> BoundColumnRef(stored_sym)`) from child `EvalScalar`.
    trivial_aliases: HashMap<Symbol, BoundColumnRef>,
}

impl RewriteScope {
    fn reset_local(&self) -> Self {
        Self {
            available_tables: self.inherited_tables.clone(),
            null_padded_tables: self.inherited_null_padded.clone(),
            inherited_tables: self.inherited_tables.clone(),
            inherited_null_padded: self.inherited_null_padded.clone(),
            trivial_aliases: HashMap::new(),
        }
    }

    fn for_scan(&self, table_index: IndexType) -> Self {
        let mut scope = self.reset_local();
        scope.available_tables.insert(table_index);
        scope
    }

    fn as_inherited(&self) -> Self {
        Self {
            available_tables: self.available_tables.clone(),
            null_padded_tables: self.null_padded_tables.clone(),
            inherited_tables: self.available_tables.clone(),
            inherited_null_padded: self.null_padded_tables.clone(),
            trivial_aliases: HashMap::new(),
        }
    }

    fn union_for_on(&self, right: &Self) -> Self {
        let mut available_tables = self.available_tables.clone();
        available_tables.extend(right.available_tables.iter().copied());
        let mut null_padded_tables = self.null_padded_tables.clone();
        null_padded_tables.extend(right.null_padded_tables.iter().copied());
        let mut trivial_aliases = self.trivial_aliases.clone();
        trivial_aliases.extend(right.trivial_aliases.clone());
        Self {
            available_tables,
            null_padded_tables,
            inherited_tables: self.inherited_tables.clone(),
            inherited_null_padded: self.inherited_null_padded.clone(),
            trivial_aliases,
        }
    }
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
    rewritten_by_table: BTreeMap<IndexType, ColumnSet>,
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
            rewritten_by_table: BTreeMap::new(),
            exact_rewrites: 0,
            prefix_rewrites: 0,
        }
    }

    pub(super) fn rewrite(mut self, root: SExpr) -> Result<RewriteOutcome> {
        let initial_scope = RewriteScope::default();
        let (rewritten, _) = self.rewrite_node(&root, &initial_scope)?;
        let mut expr = rewritten.unwrap_or(root);
        if !self.rewritten_by_table.is_empty()
            && let Some(injected) = inject_scans_in_sexpr(&expr, &self.rewritten_by_table)
        {
            expr = injected;
        }
        Ok(RewriteOutcome {
            expr,
            rewritten_by_table: self.rewritten_by_table,
            exact_rewrites: self.exact_rewrites,
            prefix_rewrites: self.prefix_rewrites,
        })
    }

    fn is_rewritten_stored_symbol(&self, sym: Symbol) -> bool {
        self.rewritten_by_table
            .values()
            .any(|cols| cols.contains(&sym))
    }

    /// Recursively rewrite `expr` bottom-up, returning `(Some(new_expr), scope)` when
    /// any descendant or scalar expression changed, or `(None, scope)` when untouched.
    #[recursive::recursive]
    fn rewrite_node(
        &mut self,
        expr: &SExpr,
        inherited: &RewriteScope,
    ) -> Result<(Option<SExpr>, RewriteScope)> {
        match expr.plan() {
            RelOperator::Scan(scan) => {
                let scope = inherited.for_scan(scan.table_index);
                if let Some(predicates) = &scan.push_down_predicates {
                    let mut new_predicates = predicates.clone();
                    let mut changed = false;
                    for pred in &mut new_predicates {
                        changed |= self.rewrite_scalar_expr(pred, &scope, false)?;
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
                let (new_child, mut scope) = self.rewrite_node(expr.child(0)?, inherited)?;
                let mut new_items = eval.items.clone();
                let plan_changed = self.rewrite_scalar_items(&mut new_items, &scope)?;

                for item in &new_items {
                    if let ScalarExpr::BoundColumnRef(col_ref) = &item.scalar
                        && self.is_rewritten_stored_symbol(col_ref.column.index)
                        && self.metadata.column(item.index).data_type() == *col_ref.column.data_type
                    {
                        scope.trivial_aliases.insert(item.index, col_ref.clone());
                    } else {
                        scope.trivial_aliases.remove(&item.index);
                    }
                }

                let new_expr = rebuild_unary(expr, new_child, plan_changed, || {
                    let mut new_eval = eval.clone();
                    new_eval.items = new_items;
                    RelOperator::EvalScalar(new_eval)
                });
                Ok((new_expr, scope))
            }
            RelOperator::Filter(filter) => {
                let (new_child, child_scope) = self.rewrite_node(expr.child(0)?, inherited)?;
                let mut new_predicates = filter.predicates.clone();
                let mut plan_changed = false;
                for pred in &mut new_predicates {
                    plan_changed |= self.rewrite_scalar_expr(pred, &child_scope, true)?;
                }
                let new_expr = rebuild_unary(expr, new_child, plan_changed, || {
                    let mut new_filter = filter.clone();
                    new_filter.predicates = new_predicates;
                    RelOperator::Filter(new_filter)
                });
                Ok((new_expr, child_scope))
            }
            RelOperator::Join(join) => {
                let (new_left, left_scope) = self.rewrite_node(expr.child(0)?, inherited)?;
                let lateral_inherited = join.is_lateral.then(|| left_scope.as_inherited());
                let (new_right, right_scope) = self.rewrite_node(
                    expr.child(1)?,
                    lateral_inherited.as_ref().unwrap_or(inherited),
                )?;

                // Inside ON conditions, this join's own NULL-padding has not happened yet.
                let on_scope = left_scope.union_for_on(&right_scope);
                let mut new_join = join.clone();
                let mut plan_changed = false;
                for cond in &mut new_join.equi_conditions {
                    plan_changed |= self.rewrite_scalar_expr(&mut cond.left, &on_scope, true)?;
                    plan_changed |= self.rewrite_scalar_expr(&mut cond.right, &on_scope, true)?;
                }
                for cond in &mut new_join.non_equi_conditions {
                    plan_changed |= self.rewrite_scalar_expr(cond, &on_scope, true)?;
                }
                if plan_changed {
                    new_join.spatial_join = None;
                }

                let out_scope =
                    compute_join_output_scope(join.join_type, left_scope, right_scope, inherited);
                let new_expr = rebuild_binary(expr, new_left, new_right, plan_changed, || {
                    RelOperator::Join(new_join)
                });
                Ok((new_expr, out_scope))
            }
            RelOperator::Aggregate(agg) => {
                let (new_child, child_scope) = self.rewrite_node(expr.child(0)?, inherited)?;
                let mut new_agg = agg.clone();
                let mut plan_changed = false;
                for item in &mut new_agg.group_items {
                    if !item.scalar.is_column_ref() {
                        plan_changed |=
                            self.rewrite_scalar_expr(&mut item.scalar, &child_scope, true)?;
                    }
                }
                // Forward trivial aliases into aggregate arguments so `RuleFoldCountAggregate`
                // sees `BoundColumnRef(stored_sym)` directly.
                plan_changed |=
                    self.rewrite_scalar_items(&mut new_agg.aggregate_functions, &child_scope)?;
                let out_scope = child_scope.reset_local();
                let new_expr = rebuild_unary(expr, new_child, plan_changed, || {
                    RelOperator::Aggregate(new_agg)
                });
                Ok((new_expr, out_scope))
            }
            RelOperator::Sort(sort) => {
                let (new_child, child_scope) = self.rewrite_node(expr.child(0)?, inherited)?;
                let mut new_sort = sort.clone();
                let plan_changed = new_sort.window_partition.is_none()
                    && new_sort.pre_projection.is_none()
                    && forward_sort_items(&mut new_sort.items, &child_scope.trivial_aliases);
                let new_expr = rebuild_unary(expr, new_child, plan_changed, || {
                    RelOperator::Sort(new_sort)
                });
                Ok((new_expr, child_scope))
            }
            RelOperator::TopN(top_n) => {
                let (new_child, child_scope) = self.rewrite_node(expr.child(0)?, inherited)?;
                let mut new_top_n = top_n.clone();
                let plan_changed =
                    forward_sort_items(&mut new_top_n.items, &child_scope.trivial_aliases);
                let new_expr = rebuild_unary(expr, new_child, plan_changed, || {
                    RelOperator::TopN(new_top_n)
                });
                Ok((new_expr, child_scope))
            }
            RelOperator::Window(window) => {
                let (new_child, child_scope) = self.rewrite_node(expr.child(0)?, inherited)?;
                let mut new_window = window.clone();
                let plan_changed = self.rewrite_window(&mut new_window, &child_scope)?;
                let new_expr = rebuild_unary(expr, new_child, plan_changed, || {
                    RelOperator::Window(new_window)
                });
                Ok((new_expr, child_scope))
            }
            RelOperator::WindowGroup(group) => {
                let (new_child, child_scope) = self.rewrite_node(expr.child(0)?, inherited)?;
                let mut new_group = group.clone();
                let mut plan_changed = false;
                for item in &mut new_group.scalar_items {
                    if !item.scalar.is_column_ref() {
                        plan_changed |=
                            self.rewrite_scalar_expr(&mut item.scalar, &child_scope, true)?;
                    }
                }
                for window in &mut new_group.windows {
                    plan_changed |= self.rewrite_window(window, &child_scope)?;
                }
                let new_expr = rebuild_unary(expr, new_child, plan_changed, || {
                    RelOperator::WindowGroup(new_group)
                });
                Ok((new_expr, child_scope))
            }
            RelOperator::ProjectSet(_) | RelOperator::Udf(_) | RelOperator::AsyncFunction(_) => {
                let (new_child, child_scope) = self.rewrite_node(expr.child(0)?, inherited)?;
                let mut new_op = expr.plan().clone();
                let plan_changed = match &mut new_op {
                    RelOperator::ProjectSet(ps) => {
                        self.rewrite_scalar_items(&mut ps.srfs, &child_scope)?
                    }
                    RelOperator::Udf(udf) => {
                        self.rewrite_scalar_items(&mut udf.items, &child_scope)?
                    }
                    RelOperator::AsyncFunction(af) => {
                        self.rewrite_scalar_items(&mut af.items, &child_scope)?
                    }
                    _ => unreachable!(),
                };
                let new_expr = rebuild_unary(expr, new_child, plan_changed, || new_op);
                Ok((new_expr, child_scope))
            }
            RelOperator::UnionAll(union_all) => {
                let (new_left, left_scope) = self.rewrite_node(expr.child(0)?, inherited)?;
                let (new_right, right_scope) = self.rewrite_node(expr.child(1)?, inherited)?;
                let mut new_union = union_all.clone();
                let mut plan_changed = false;
                for (_, coercion) in &mut new_union.left_outputs {
                    if let Some(scalar) = coercion {
                        plan_changed |= self.rewrite_scalar_expr(scalar, &left_scope, true)?;
                    }
                }
                for (_, coercion) in &mut new_union.right_outputs {
                    if let Some(scalar) = coercion {
                        plan_changed |= self.rewrite_scalar_expr(scalar, &right_scope, true)?;
                    }
                }
                let new_expr = rebuild_binary(expr, new_left, new_right, plan_changed, || {
                    RelOperator::UnionAll(new_union)
                });
                Ok((new_expr, inherited.reset_local()))
            }
            RelOperator::Limit(_) | RelOperator::Sequence(_) => {
                self.rewrite_children_only(expr, inherited)
            }
            RelOperator::MaterializedCTE(_)
            | RelOperator::DummyTableScan(_)
            | RelOperator::ConstantTableScan(_)
            | RelOperator::ExpressionScan(_)
            | RelOperator::CacheScan(_)
            | RelOperator::RecursiveCteScan(_)
            | RelOperator::Mutation(_)
            | RelOperator::CompactBlock(_)
            | RelOperator::MutationSource(_)
            | RelOperator::MaterializedCTERef(_) => {
                let (new_expr, _) = self.rewrite_children_only(expr, inherited)?;
                Ok((new_expr, inherited.reset_local()))
            }
        }
    }

    fn rewrite_scalar_items(
        &mut self,
        items: &mut [ScalarItem],
        scope: &RewriteScope,
    ) -> Result<bool> {
        let mut changed = false;
        for item in items {
            changed |= self.rewrite_scalar_expr(&mut item.scalar, scope, true)?;
        }
        Ok(changed)
    }

    fn rewrite_children_only(
        &mut self,
        expr: &SExpr,
        inherited: &RewriteScope,
    ) -> Result<(Option<SExpr>, RewriteScope)> {
        let mut new_children = Vec::with_capacity(expr.arity());
        let mut any_changed = false;
        let mut last_scope = inherited.reset_local();
        for child in &expr.children {
            let (rewritten_child, scope) = self.rewrite_node(child, inherited)?;
            if let Some(new_c) = rewritten_child {
                any_changed = true;
                new_children.push(Arc::new(new_c));
            } else {
                new_children.push(child.clone());
            }
            last_scope = scope;
        }
        let new_expr = any_changed.then(|| expr.replace_children(new_children));
        Ok((new_expr, last_scope))
    }

    fn rewrite_window(&mut self, window: &mut Window, scope: &RewriteScope) -> Result<bool> {
        let mut changed = false;
        for arg in &mut window.arguments {
            if !arg.scalar.is_column_ref() {
                changed |= self.rewrite_scalar_expr(&mut arg.scalar, scope, true)?;
            }
        }
        for part in &mut window.partition_by {
            if !part.scalar.is_column_ref() {
                changed |= self.rewrite_scalar_expr(&mut part.scalar, scope, true)?;
            }
        }
        for order in &mut window.order_by {
            if !order.order_by_item.scalar.is_column_ref() {
                changed |=
                    self.rewrite_scalar_expr(&mut order.order_by_item.scalar, scope, true)?;
            }
        }
        // Keep `window.function` argument symbols aligned with `window.arguments` and
        // `Sort::pre_projection`; child `EvalScalar` already rewrote plain column refs.
        for_each_window_func_expr_mut(&mut window.function, |expr| {
            if !expr.is_column_ref() {
                changed |= self.rewrite_scalar_expr(expr, scope, false)?;
            }
            Ok(())
        })?;
        Ok(changed)
    }

    /// Top-down exact match -> longest `VARIANT` prefix match -> recurse children.
    fn rewrite_scalar_expr(
        &mut self,
        scalar: &mut ScalarExpr,
        scope: &RewriteScope,
        allow_alias_forward: bool,
    ) -> Result<bool> {
        let mut visitor = ScalarRewriteVisitor {
            rewriter: self,
            scope,
            allow_alias_forward,
            changed: false,
        };
        visitor.visit(scalar)?;
        Ok(visitor.changed)
    }

    /// Attempt exact match, then longest `VARIANT` prefix match, for a single-table
    /// candidate scalar expression.
    fn try_match_scalar(
        &mut self,
        scalar: &ScalarExpr,
        scope: &RewriteScope,
    ) -> Result<Option<ScalarExpr>> {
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

        let Some((table_index, is_vc_backed)) = self.single_eligible_table(scalar, scope) else {
            return Ok(None);
        };
        let Some(table_catalog) = self.catalog.table(table_index) else {
            return Ok(None);
        };

        let Ok(typed_expr) = scalar.as_expr_with(&|binding| binding.index) else {
            return Ok(None);
        };
        if !is_expr_safe(&typed_expr, self.func_ctx, &BUILTIN_FUNCTIONS) {
            return Ok(None);
        }

        let Some(canonical) =
            CanonicalExpr::from_expr(&typed_expr, self.func_ctx, &BUILTIN_FUNCTIONS, &|sym| {
                self.resolve_query_symbol(*sym, table_index)
            })
        else {
            return Ok(None);
        };

        let is_null_padded = scope.null_padded_tables.contains(&table_index);
        let orig_type = scalar.data_type().into_owned();

        // 1. Exact match.
        if let Some(target) = table_catalog.lookup_exact(&canonical) {
            if matches!(scalar, ScalarExpr::BoundColumnRef(c) if c.column.index == target.symbol())
            {
                return Ok(None);
            }
            if (!is_null_padded || target.strict_null_preserving)
                && target.data_type().remove_nullable() == orig_type.remove_nullable()
            {
                return Ok(Some(self.build_exact_replacement(
                    target,
                    &orig_type,
                    is_null_padded,
                    scalar.span(),
                )));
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

    fn single_eligible_table(
        &self,
        scalar: &ScalarExpr,
        scope: &RewriteScope,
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
        if !self.catalog.contains_table(table_index)
            || !scope.available_tables.contains(&table_index)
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
        self.record_required_stored_column(target.table_index(), target.symbol());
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
            wrap_cast(&col_ref, orig_type)
        }
    }

    fn try_prefix_replacement(
        &mut self,
        table_catalog: &StoredTableCatalog,
        canonical: &CanonicalExpr,
        orig_type: &DataType,
        is_null_padded: bool,
        span: databend_common_ast::Span,
    ) -> Result<Option<ScalarExpr>> {
        enum PrefixKind<'a> {
            Variant(&'a [OwnedKeyPath]),
            VariantToString(&'a [OwnedKeyPath]),
            Cast {
                is_try: bool,
                dest_type: &'a DataType,
                path: &'a [OwnedKeyPath],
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
            paths: suffix.to_vec(),
        };
        let path_scalar: ScalarExpr = ConstantExpr {
            span: None,
            value: Scalar::String(format_runtime_keypaths(&suffix_keypaths)),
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
            self.record_required_stored_column(target.table_index(), target.symbol());
            self.prefix_rewrites += 1;
            Ok(Some(rebuilt))
        } else if rebuilt_type.remove_nullable() == orig_type.remove_nullable() {
            self.record_required_stored_column(target.table_index(), target.symbol());
            self.prefix_rewrites += 1;
            Ok(Some(wrap_cast(&rebuilt, orig_type)))
        } else {
            Ok(None)
        }
    }

    fn record_required_stored_column(&mut self, table_index: IndexType, stored_sym: Symbol) {
        self.rewritten_by_table
            .entry(table_index)
            .or_default()
            .insert(stored_sym);
    }
}

struct ScalarRewriteVisitor<'a, 'b> {
    rewriter: &'b mut PlanRewriter<'a>,
    scope: &'b RewriteScope,
    allow_alias_forward: bool,
    changed: bool,
}

impl<'e> VisitorMut<'e> for ScalarRewriteVisitor<'_, '_> {
    fn visit(&mut self, expr: &'e mut ScalarExpr) -> Result<()> {
        if self.allow_alias_forward
            && let ScalarExpr::BoundColumnRef(col_ref) = expr
            && let Some(target_ref) = self.scope.trivial_aliases.get(&col_ref.column.index)
            && *col_ref.column.data_type == *target_ref.column.data_type
        {
            *col_ref = target_ref.clone();
            self.changed = true;
            return Ok(());
        }

        if let Some(replacement) = self.rewriter.try_match_scalar(expr, self.scope)? {
            *expr = replacement;
            self.changed = true;
            return Ok(());
        }

        walk_expr_mut(self, expr)
    }

    fn visit_window_function(&mut self, window: &'e mut WindowFunc) -> Result<()> {
        for expr in &mut window.partition_by {
            self.visit(expr)?;
        }
        for expr in &mut window.order_by {
            self.visit(&mut expr.expr)?;
        }
        let prev = self.allow_alias_forward;
        self.allow_alias_forward = false;
        let res = for_each_window_func_expr_mut(&mut window.func, |e| {
            if !e.is_column_ref() {
                self.visit(e)
            } else {
                Ok(())
            }
        });
        self.allow_alias_forward = prev;
        res
    }

    fn visit_subquery_expr(&mut self, subquery: &'e mut SubqueryExpr) -> Result<()> {
        if let Some(child_expr) = subquery.child_expr.as_mut() {
            self.visit(child_expr)?;
        }
        let sub_inherited = self.scope.as_inherited();
        let (mut new_sub, _) = self
            .rewriter
            .rewrite_node(&subquery.subquery, &sub_inherited)?;
        if !self.rewriter.rewritten_by_table.is_empty() {
            let candidate = new_sub.as_ref().unwrap_or(&subquery.subquery);
            if let Some(injected) =
                inject_scans_in_sexpr(candidate, &self.rewriter.rewritten_by_table)
            {
                new_sub = Some(injected);
            }
        }
        if let Some(new_sub) = new_sub {
            subquery.subquery = Box::new(new_sub);
            self.changed = true;
        }
        Ok(())
    }
}

#[recursive::recursive]
fn inject_scans_in_sexpr(expr: &SExpr, required: &BTreeMap<IndexType, ColumnSet>) -> Option<SExpr> {
    if let RelOperator::Scan(scan) = expr.plan() {
        let cols = required.get(&scan.table_index)?;
        if cols.is_subset(&scan.columns) {
            return None;
        }
        let mut new_scan = scan.clone();
        new_scan.columns.extend(cols.iter().copied());
        return Some(expr.replace_plan(RelOperator::Scan(new_scan)));
    }
    let mut new_children: Option<Vec<Arc<SExpr>>> = None;
    for (idx, child) in expr.children.iter().enumerate() {
        if let Some(updated) = inject_scans_in_sexpr(child, required) {
            new_children.get_or_insert_with(|| expr.children.clone())[idx] = Arc::new(updated);
        }
    }
    new_children.map(|children| expr.replace_children(children))
}

fn forward_sort_items(items: &mut [SortItem], aliases: &HashMap<Symbol, BoundColumnRef>) -> bool {
    let mut changed = false;
    for item in items {
        if let Some(target) = aliases.get(&item.index) {
            item.index = target.column.index;
            changed = true;
        }
    }
    changed
}

fn for_each_window_func_expr_mut(
    func: &mut WindowFuncType,
    mut f: impl FnMut(&mut ScalarExpr) -> Result<()>,
) -> Result<()> {
    match func {
        WindowFuncType::Aggregate(agg) => {
            for expr in agg.exprs_mut() {
                f(expr)?;
            }
        }
        WindowFuncType::LagLead(lag_lead) => {
            f(&mut lag_lead.arg)?;
            if let Some(default) = &mut lag_lead.default {
                f(default)?;
            }
        }
        WindowFuncType::NthValue(nth) => f(&mut nth.arg)?,
        WindowFuncType::RowNumber
        | WindowFuncType::Rank
        | WindowFuncType::DenseRank
        | WindowFuncType::PercentRank
        | WindowFuncType::Ntile(_)
        | WindowFuncType::CumeDist => {}
    }
    Ok(())
}

fn compute_join_output_scope(
    join_type: JoinType,
    left: RewriteScope,
    right: RewriteScope,
    inherited: &RewriteScope,
) -> RewriteScope {
    let left_local: Vec<IndexType> = left
        .available_tables
        .difference(&left.inherited_tables)
        .copied()
        .collect();
    let right_local: Vec<IndexType> = right
        .available_tables
        .difference(&right.inherited_tables)
        .copied()
        .collect();
    let right_local_null_padded: Vec<IndexType> = right
        .null_padded_tables
        .difference(&right.inherited_null_padded)
        .copied()
        .collect();

    match join_type {
        JoinType::Inner | JoinType::InnerAny | JoinType::Cross | JoinType::Asof => {
            let mut out = left.union_for_on(&right);
            out.inherited_tables = inherited.inherited_tables.clone();
            out.inherited_null_padded = inherited.inherited_null_padded.clone();
            out
        }
        JoinType::Left | JoinType::LeftAny | JoinType::LeftSingle | JoinType::LeftAsof => {
            let mut out = left;
            out.available_tables.extend(right_local.iter().copied());
            out.null_padded_tables.extend(right_local);
            out
        }
        JoinType::Right | JoinType::RightAny | JoinType::RightSingle | JoinType::RightAsof => {
            let mut out = inherited.reset_local();
            out.trivial_aliases = right.trivial_aliases;
            out.available_tables.extend(right_local);
            out.null_padded_tables.extend(right_local_null_padded);
            out.available_tables.extend(left_local.iter().copied());
            out.null_padded_tables.extend(left_local);
            out
        }
        JoinType::Full | JoinType::FullAsof => {
            let mut out = inherited.reset_local();
            out.available_tables.extend(left_local.iter().copied());
            out.available_tables.extend(right_local.iter().copied());
            out.null_padded_tables.extend(left_local);
            out.null_padded_tables.extend(right_local);
            out
        }
        JoinType::LeftSemi | JoinType::LeftAnti | JoinType::RightMark => left,
        JoinType::RightSemi | JoinType::RightAnti | JoinType::LeftMark => {
            let mut out = inherited.reset_local();
            out.trivial_aliases = right.trivial_aliases;
            out.available_tables.extend(right_local);
            out.null_padded_tables.extend(right_local_null_padded);
            out
        }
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
        (Some(child), false) => Some(expr.replace_children(vec![Arc::new(child)])),
        (None, true) => Some(expr.replace_plan(build_plan())),
        (Some(child), true) => Some(
            expr.replace_children(vec![Arc::new(child)])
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
    let base = if new_left.is_some() || new_right.is_some() {
        let left = new_left
            .map(Arc::new)
            .unwrap_or_else(|| expr.children[0].clone());
        let right = new_right
            .map(Arc::new)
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
