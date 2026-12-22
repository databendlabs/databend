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

//! Binding the expressions after the aggregate of a grouped SELECT.
//!
//! Each node is matched to the keys of the active scopes before its children,
//! from the innermost scope; a subquery or lambda body also sees the keys of
//! the SELECT around it. So the outermost match wins: in
//! `GROUPING SETS ((a), (a + 1))`, `a + 1` is the key `a + 1`, not the key `a`
//! plus one. A global aggregate has an active scope without keys, where only
//! columns are checked.
//!
//! Keys match by how they are written, without binding the node, see
//! `identity.rs`. A key of grouping sets out of its domain is rejected; an
//! ordinary one is only matched where its SELECT item is named, by position
//! or alias.
//!
//! The pre-aggregate form of a SELECT item, which an alias stands for before
//! the aggregate and in the arguments of aggregate functions, is bound with
//! the scope suspended, see `pre_aggregate.rs`. After the aggregate, an item
//! only has a form if binding it registers no aggregate or set-returning
//! function, binds no subquery and allocates no symbol, see
//! [`TypeChecker::is_grouping_key_eligible`]. Debug builds check this.

use std::collections::HashMap;
use std::sync::Arc;

use databend_common_ast::Span;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use smallvec::SmallVec;
use smallvec::smallvec;

use super::CoreExpr;
use super::CoreExprArena;
use super::CoreExprId;
use super::TypeCheckAdapter;
use super::TypeChecker;
use super::resolve_names::is_lambda_param;
use super::scalar_fold::BoundScalar;
use crate::BindContext;
use crate::ColumnBinding;
use crate::binder::AggregateRewriter;
use crate::binder::ExprContext;
use crate::binder::GroupingScopeState;
use crate::binder::ItemValues;
use crate::binder::ResolvedRef;
use crate::binder::SetReturningAnalyzer;
use crate::plans::BoundColumnRef;
use crate::plans::ScalarExpr;
use crate::plans::VisitorMut;

mod identity;

pub use identity::GroupingKeyIdentities;
pub(crate) use identity::IdentityContext;
pub(crate) use identity::IdentityMemo;
use identity::node_span;

#[derive(Clone, Debug, Default)]
pub(super) struct GroupingKeyState {
    /// Whether the arguments of a `grouping()` call that is rejected later
    /// are being bound, see `resolve_grouping`.
    in_grouping_arguments: bool,
    /// Whether the pre-aggregate form of a SELECT item is being bound, which
    /// keeps a long IN list as a list, see `in_list.rs`.
    binding_item_form: bool,
}

#[derive(Default)]
pub(super) struct GroupingKeyMemo {
    /// Whether a subtree binds without phase-sensitive effects, by node.
    eligibility: HashMap<usize, bool>,
    /// The identities of nodes, see `identity.rs`.
    identity: identity::IdentityMemo,
}

/// Counts of what binding registers, which binding the pre-aggregate form of
/// a SELECT item after the aggregate must leave unchanged.
#[cfg(debug_assertions)]
#[derive(Debug, PartialEq, Eq)]
pub(super) struct PhaseEffects {
    tables: usize,
    symbols: usize,
    aggregate_calls: usize,
    set_returning_functions: usize,
}

impl CoreExprArena<'_> {
    /// What the column references under `id` refer to, under the nodes that
    /// `grouping_key_children` walks, as they are walked, so that a caller
    /// may stop at the first it needs. The SELECT items that aggregate
    /// facts walk differ, see `CoreExprArena::depends_on_aggregate`: they
    /// include lambda bodies and window functions.
    pub(super) fn grouping_key_references(
        &self,
        id: CoreExprId,
    ) -> impl Iterator<Item = Result<&ResolvedRef>> {
        let mut pending = vec![id];
        std::iter::from_fn(move || {
            while let Some(id) = pending.pop() {
                pending.extend(grouping_key_children(self.get(id)).into_iter().flatten());
                if let Some(reference) = self.resolved_ref(id) {
                    return Some(reference);
                }
            }
            None
        })
    }
}

/// The children of a node that binds without phase-sensitive effects if its
/// children do, or `None`.
fn grouping_key_children(expr: &CoreExpr<'_>) -> Option<SmallVec<[CoreExprId; 4]>> {
    Some(match expr {
        CoreExpr::ColumnRef { .. } | CoreExpr::Literal { .. } => smallvec![],
        CoreExpr::Array { exprs, .. } | CoreExpr::Tuple { exprs, .. } => exprs.clone(),
        CoreExpr::Map { kvs, .. } => kvs.iter().map(|(_, value)| *value).collect(),
        CoreExpr::MapAccess { expr, .. } | CoreExpr::Cast { expr, .. } => smallvec![*expr],
        CoreExpr::Call {
            func_name, args, ..
        } => {
            if func_name.eq_ignore_ascii_case("grouping") {
                return None;
            }
            args.clone()
        }
        CoreExpr::ScalarFunction { params, args, .. } => params
            .iter()
            .map(|(_, param)| *param)
            .chain(args.iter().copied())
            .collect(),
        CoreExpr::InList { expr, list, .. } => {
            std::iter::once(*expr).chain(list.iter().copied()).collect()
        }
        CoreExpr::SpecialFunction { function, .. } => function.args().into_iter().collect(),
        CoreExpr::AsyncFunction { function, .. } => function.args().into_iter().collect(),
        CoreExpr::UdfCall {
            args, filter: None, ..
        } => args.iter().map(|(_, arg)| *arg).collect(),
        // The body of a lambda is not a child, see `is_lambda_body_eligible`.
        CoreExpr::LambdaFunction { args, .. } => args.clone(),
        CoreExpr::UdfCall { .. }
        | CoreExpr::SearchFunction { .. }
        | CoreExpr::SetReturningFunction { .. }
        | CoreExpr::Subquery { .. }
        | CoreExpr::AggregateFunction { .. }
        | CoreExpr::AggregateWindowFunction { .. }
        | CoreExpr::CountAllWindowFunction { .. }
        | CoreExpr::GeneralWindowFunction { .. }
        | CoreExpr::StageLocation { .. } => return None,
    })
}

fn active_scope(bind_context: &BindContext) -> bool {
    matches!(
        bind_context.grouping_scope_state(),
        Some(GroupingScopeState::Active)
    )
}

/// The current context, at position 0, then its ancestors.
fn context_chain(bind_context: &BindContext) -> impl Iterator<Item = &BindContext> {
    std::iter::successors(Some(bind_context), |context| context.parent.as_deref())
}

impl<A> TypeChecker<'_, A>
where A: TypeCheckAdapter
{
    /// Run `f`, which binds another arena, with a memo of its own.
    pub(super) fn with_own_grouping_key_memo<R>(&mut self, f: impl FnOnce(&mut Self) -> R) -> R {
        let memo = std::mem::take(&mut self.grouping_key_memo);
        let result = f(self);
        self.grouping_key_memo = memo;
        result
    }

    /// Whether the subtree binds without phase-sensitive effects: it has no
    /// subquery, search, window, aggregate or set-returning function, nor
    /// `grouping()`, nor a parameter of a lambda being bound.
    #[recursive::recursive]
    pub(super) fn is_grouping_key_eligible(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
    ) -> bool {
        if let Some(eligible) = self.grouping_key_memo.eligibility.get(&id.index) {
            return *eligible;
        }
        let eligible = match arena.get(id) {
            _ if is_lambda_param(arena, id) => false,
            CoreExpr::LambdaFunction {
                args, lambda_expr, ..
            } => {
                args.iter()
                    .all(|arg| self.is_grouping_key_eligible(arena, *arg))
                    && self.is_lambda_body_eligible(arena, *lambda_expr, 1)
            }
            expr => grouping_key_children(expr).is_some_and(|children| {
                children
                    .iter()
                    .all(|child| self.is_grouping_key_eligible(arena, *child))
            }),
        };
        self.grouping_key_memo
            .eligibility
            .insert(id.index, eligible);
        eligible
    }

    /// The parameters of the `depth` lambdas of the subtree around the node
    /// are allowed in it. Not memoized: in the body, eligibility differs from
    /// that of the same nodes tried alone.
    #[recursive::recursive]
    fn is_lambda_body_eligible(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
        depth: usize,
    ) -> bool {
        match arena.get(id) {
            CoreExpr::ColumnRef { .. } => match arena.resolved_ref(id) {
                // A parameter of a lambda in the subtree, not of one being
                // bound.
                Some(Ok(ResolvedRef::LambdaParam(param))) => param.depth < depth,
                _ => true,
            },
            CoreExpr::LambdaFunction {
                args, lambda_expr, ..
            } => {
                args.iter()
                    .all(|arg| self.is_lambda_body_eligible(arena, *arg, depth))
                    && self.is_lambda_body_eligible(arena, *lambda_expr, depth + 1)
            }
            expr => grouping_key_children(expr).is_some_and(|children| {
                children
                    .iter()
                    .all(|child| self.is_lambda_body_eligible(arena, *child, depth))
            }),
        }
    }

    pub(super) fn binding_item_form(&self) -> bool {
        self.grouping_key.binding_item_form
    }

    /// Bind the pre-aggregate form of a SELECT item: the keys of this SELECT
    /// are not matched, nor its columns checked.
    pub(super) fn with_item_form_binding<R>(&mut self, f: impl FnOnce(&mut Self) -> R) -> R {
        let suspended = self.suspend_grouping_key_scope();
        let binding_item_form = std::mem::replace(&mut self.grouping_key.binding_item_form, true);
        let result = f(self);
        self.grouping_key.binding_item_form = binding_item_form;
        self.resume_grouping_key_scope(suspended);
        result
    }

    /// E.g. in aggregate arguments, evaluated before the aggregate. Returns
    /// whether to resume.
    pub(super) fn suspend_grouping_key_scope(&mut self) -> bool {
        match &mut self.bind_context.grouping_key_scope {
            Some(scope) if scope.state == GroupingScopeState::Active => {
                scope.state = GroupingScopeState::Suspended;
                true
            }
            _ => false,
        }
    }

    pub(super) fn resume_grouping_key_scope(&mut self, suspended: bool) {
        if suspended && let Some(scope) = &mut self.bind_context.grouping_key_scope {
            scope.state = GroupingScopeState::Active;
        }
    }

    fn active_scopes(&self) -> impl Iterator<Item = (usize, &BindContext)> {
        context_chain(self.bind_context)
            .enumerate()
            .filter(|(_, context)| active_scope(context))
    }

    /// The keys of the active scopes that have keys, from the innermost.
    fn keyed_scopes(&self) -> Vec<(usize, Arc<GroupingKeyIdentities>)> {
        self.active_scopes()
            .filter(|(_, context)| context.aggregate_info.has_grouping_keys())
            .filter_map(|(position, context)| {
                let identities = context
                    .grouping_key_scope
                    .as_ref()?
                    .key_identities
                    .clone()?;
                Some((position, identities))
            })
            .collect()
    }

    /// Rewrite an aggregate function to its output at once, before folding
    /// could drop it: a global aggregate still emits a row.
    pub(super) fn rewrite_grouped_output(&mut self, scalar: &mut ScalarExpr) -> Result<()> {
        if !active_scope(self.bind_context) {
            return Ok(());
        }
        match scalar {
            ScalarExpr::AggregateFunction(_) | ScalarExpr::UDAFCall(_) => {
                // The set-returning functions in the arguments are evaluated
                // before the aggregate.
                let suspended = self.suspend_grouping_key_scope();
                let rewrite_res = (|| -> Result<()> {
                    if let ScalarExpr::UDAFCall(udaf) = scalar
                        && self.can_rewrite_stored_columns()
                    {
                        for arg in &mut udaf.arguments {
                            self.try_rewrite_stored_columns(arg, false)?;
                        }
                    }
                    SetReturningAnalyzer::new(self.bind_context, self.metadata.clone())
                        .visit(scalar)
                })();
                self.resume_grouping_key_scope(suspended);
                rewrite_res?;
                AggregateRewriter::rewrite_expr(
                    &mut self.bind_context.aggregate_info,
                    self.metadata.clone(),
                    scalar,
                )?;
            }
            _ => {}
        }
        Ok(())
    }

    pub(super) fn in_grouping_arguments(&self) -> bool {
        self.grouping_key.in_grouping_arguments
    }

    /// The arguments resolve names as GROUP BY does. Outside the active scope
    /// the call is bound as is and rejected later, see `AggregateInfo::check_grouping`.
    pub(super) fn resolve_grouping(
        &mut self,
        arena: &CoreExprArena<'_>,
        span: Span,
        func_name: &str,
        args: &[CoreExprId],
    ) -> Result<BoundScalar> {
        if active_scope(self.bind_context) {
            let positions = self
                .with_grouping_argument_values(|this| this.grouping_key_positions(arena, args))?;
            let call = self
                .bind_context
                .aggregate_info
                .grouping_of_keys(span, &positions)?;
            let data_type = (*call.return_type).clone();
            return Ok(self.bind_derived(call.into(), data_type));
        }
        let args = self.with_grouping_argument_values(|this| {
            let in_grouping_arguments =
                std::mem::replace(&mut this.grouping_key.in_grouping_arguments, true);
            let args = args
                .iter()
                .map(|arg| this.resolve_core_bound(arena, *arg))
                .collect::<Result<Vec<_>>>();
            this.grouping_key.in_grouping_arguments = in_grouping_arguments;
            args
        })?;
        let result = self.resolve_call(span, func_name, args)?;
        Ok(self.bind_derived(result.scalar, result.data_type))
    }

    /// Run `f`, which binds the arguments of `grouping()`.
    fn with_grouping_argument_values<T>(&mut self, f: impl FnOnce(&mut Self) -> T) -> T {
        let expr_context = self
            .bind_context
            .replace_expr_context(ExprContext::GroupClaue);
        // The arguments are bound in the context of GROUP BY, whose names
        // they were resolved as, see `resolve_names.rs`, with the
        // pre-aggregate forms of the items they refer to.
        let values = match &self.select_items {
            Some(_) => ItemValues::PreAggregate,
            None => ItemValues::empty(),
        };
        let item_values = std::mem::replace(&mut self.item_values, values);
        let result = f(self);
        self.item_values = item_values;
        self.bind_context.expr_context = expr_context;
        result
    }

    /// Internal and virtual columns bind idempotently, so their symbols are
    /// not counted.
    #[cfg(debug_assertions)]
    pub(super) fn phase_effects(&self) -> PhaseEffects {
        let metadata = self.metadata.read();
        PhaseEffects {
            tables: metadata.tables().len(),
            symbols: metadata.columns().len()
                - self.bind_context.bound_internal_columns.len()
                - self.bind_context.bound_virtual_columns.len(),
            aggregate_calls: self.bind_context.aggregate_info.aggregate_calls().count(),
            set_returning_functions: self.bind_context.srf_info.srfs.len(),
        }
    }

    /// Whether an access over `base` may match keys. A key of an enclosing
    /// SELECT is over its columns.
    pub(super) fn matches_grouping_keys(
        &self,
        arena: &CoreExprArena<'_>,
        base: CoreExprId,
    ) -> bool {
        let Some(&(innermost, _)) = self.keyed_scopes().first() else {
            return false;
        };
        innermost == 0
            || arena
                .grouping_key_references(base)
                .any(|reference| match reference {
                    Ok(ResolvedRef::Column(column)) => self
                        .bind_context
                        .symbol_owner(column.index)
                        .is_some_and(|(position, _)| position >= innermost),
                    _ => true,
                })
    }

    pub(super) fn in_active_grouping_scope(&self) -> bool {
        self.active_scopes().next().is_some()
    }

    pub(super) fn try_resolve_grouping_key(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
    ) -> Result<Option<BoundScalar>> {
        for (position, identities) in self.keyed_scopes() {
            if let Some(bound) = self.grouping_key_output(arena, id, position, &identities)? {
                return Ok(Some(bound));
            }
        }
        Ok(None)
    }

    /// `scalar` is the item after the aggregate. In aggregate arguments the
    /// alias stands for the form of the item instead; without one, an alias
    /// over an aggregate output is nested aggregates.
    pub(super) fn resolve_grouped_alias(
        &mut self,
        position: usize,
        scalar: ScalarExpr,
    ) -> Result<ScalarExpr> {
        if !matches!(
            self.bind_context.grouping_scope_state(),
            Some(GroupingScopeState::Suspended)
        ) {
            return Ok(scalar);
        }
        if let Some(form) = self.pre_aggregate_form(position)? {
            return Ok(form);
        }
        if scalar.used_columns().iter().any(|index| {
            self.bind_context
                .aggregate_info
                .has_aggregate_call_index(*index)
        }) {
            return Err(ErrorCode::SemanticError(
                "aggregate function calls cannot be nested",
            ));
        }
        Ok(scalar)
    }

    pub(super) fn check_grouping_column(
        &mut self,
        span: Span,
        column: &ColumnBinding,
    ) -> Result<()> {
        let Some((_, owner)) = self.bind_context.symbol_owner(column.index) else {
            return Ok(());
        };
        if !active_scope(owner)
            || owner
                .grouping_key_scope
                .as_ref()
                .is_some_and(|scope| !scope.input_columns.contains(&column.index))
            || owner.aggregate_info.is_grouping_key_output(column.index)
        {
            return Ok(());
        }
        Err(ErrorCode::SemanticError(format!(
            "column \"{}\" must appear in the GROUP BY clause or be used in an aggregate function",
            column.column_name
        ))
        .set_span(span))
    }
}

impl<'a, A> TypeChecker<'a, A>
where A: TypeCheckAdapter
{
    /// The identities of the nodes of the arena being bound, see
    /// `IdentityContext`.
    fn identity(&mut self) -> IdentityContext<'_, 'a> {
        IdentityContext::new(
            self.select_items.as_ref().map(|items| items.exprs()),
            self.session_names,
            &mut self.grouping_key_memo.identity,
        )
    }

    /// Only grouping sets have keys for `grouping()`; an argument that is no
    /// key is an error.
    pub(in super::super) fn grouping_key_positions(
        &mut self,
        arena: &CoreExprArena<'_>,
        args: &[CoreExprId],
    ) -> databend_common_exception::Result<Vec<usize>> {
        let identities = self
            .bind_context
            .grouping_key_scope
            .as_ref()
            .and_then(|scope| scope.key_identities.clone())
            .filter(|_| self.bind_context.aggregate_info.grouping_sets().is_some());
        args.iter()
            .map(|arg| {
                let position = match &identities {
                    Some(identities) => self
                        .identity()
                        .grouping_argument_key(arena, *arg, identities)?,
                    None => None,
                };
                position.ok_or_else(|| {
                    self.bind_context
                        .aggregate_info
                        .grouping_argument_error()
                        .set_span(node_span(arena.get(*arg)))
                })
            })
            .collect()
    }

    /// A node without columns refers to no enclosing SELECT, so it is no key
    /// of one, nor is a set-returning function. A set-returning function in
    /// a key but no key itself cannot be evaluated again after the aggregate.
    pub(super) fn grouping_key_output(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
        scope: usize,
        identities: &GroupingKeyIdentities,
    ) -> Result<Option<BoundScalar>> {
        let is_srf = matches!(arena.get(id), CoreExpr::SetReturningFunction { .. });
        // Binding rejects a set-returning function in these clauses, key or
        // not.
        let srf_rejected = matches!(
            self.bind_context.expr_context,
            ExprContext::WhereClause | ExprContext::HavingClause | ExprContext::QualifyClause
        );
        if is_srf && (scope != 0 || srf_rejected) {
            return Ok(None);
        }
        let part = self
            .identity()
            .grouping_key_part(arena, id, identities, scope, true)
            .filter(|part| scope == 0 || !identities.is_column_free(*part));
        let key = part.and_then(|part| identities.key(part));
        if is_srf && part.is_some() && key.is_none() {
            return Err(ErrorCode::SemanticError(
                "set-returning function is used inside a GROUP BY expression and cannot be evaluated again after aggregation; reference the group key by alias or position",
            )
            .set_span(node_span(arena.get(id))));
        }
        let Some(key) = key else {
            return self.grouping_key_path_output(arena, id, scope, identities);
        };
        let Some(column) = context_chain(self.bind_context)
            .nth(scope)
            .and_then(|context| context.aggregate_info.grouping_key_output(key))
        else {
            return Ok(None);
        };
        let data_type = (*column.data_type).clone();
        let span = node_span(arena.get(id));
        Ok(Some(self.bind_derived(
            BoundColumnRef { span, column }.into(),
            data_type,
        )))
    }

    /// `j['x']['y']` over the key `j['x']`, see the module documentation. The
    /// longest key wins, as the outermost node does. Over the key `j`, the
    /// base itself matches, so this is not reached. Only the keys that end in
    /// the paths of this node are tried: binding `expr`, which may be an alias
    /// of an access, reads the others.
    fn grouping_key_path_output(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
        scope: usize,
        identities: &GroupingKeyIdentities,
    ) -> Result<Option<BoundScalar>> {
        let CoreExpr::MapAccess {
            span,
            expr_span,
            paths,
            ..
        } = arena.get(id)
        else {
            return Ok(None);
        };
        let Some(path) = self
            .identity()
            .access_path(arena, id, identities, scope, true)
        else {
            return Ok(None);
        };
        let inner = path.paths.len() - paths.len();
        let key = (inner + 1..path.paths.len()).rev().find_map(|len| {
            let part = identities.access_part(path.base, &path.paths[..len])?;
            let key = identities
                .key(part)
                .filter(|_| scope == 0 || !identities.is_column_free(part))?;
            Some((len, key))
        });
        let Some((len, key)) = key else {
            return Ok(None);
        };
        let Some(column) = context_chain(self.bind_context)
            .nth(scope)
            .and_then(|context| context.aggregate_info.grouping_key_output(key))
        else {
            return Ok(None);
        };
        let data_type = (*column.data_type).clone();
        let output = BoundColumnRef {
            span: *expr_span,
            column,
        };
        let rest = paths.iter().skip(len - inner).cloned().collect();
        let scalar =
            self.resolve_map_access_from_scalar(*span, *expr_span, output.into(), data_type, rest)?;
        Ok(Some(self.bind_derived_pair(scalar)))
    }
}

#[cfg(test)]
mod tests {
    use databend_common_ast::parser::Dialect;
    use databend_common_ast::parser::parse_expr;
    use databend_common_ast::parser::tokenize_sql;
    use databend_common_expression::FunctionContext;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::NumberDataType;
    use databend_common_meta_app::tenant::Tenant;
    use databend_common_settings::Settings;
    use parking_lot::RwLock;

    use super::*;
    use crate::AstPool;
    use crate::Metadata;
    use crate::NameResolutionContext;
    use crate::Symbol;
    use crate::Visibility;
    use crate::binder::ColumnBindingBuilder;
    use crate::binder::GroupingKeyScope;
    use crate::planner::semantic::type_check::persisted::PersistedTypeCheckAdapter;

    fn number_context() -> BindContext {
        let mut context = BindContext::new();
        context.add_column_binding(
            ColumnBindingBuilder::new(
                "number".into(),
                Symbol::new(0),
                Box::new(DataType::Number(NumberDataType::Int64)),
                Visibility::Visible,
            )
            .build(),
        );
        context.grouping_key_scope = Some(GroupingKeyScope {
            state: GroupingScopeState::GroupBy,
            input_columns: context.column_set(),
            key_identities: None,
        });
        context
    }

    #[test]
    fn pair_adapter_and_bound_entry_agree() -> Result<()> {
        let mut context = number_context();
        let settings = Settings::create(Tenant::new_literal("default"));
        let adapter = PersistedTypeCheckAdapter::new(&settings, FunctionContext::default())?;
        let names = NameResolutionContext::default();
        let mut checker = TypeChecker::try_create_with_adapter(
            &mut context,
            adapter,
            &names,
            RwLock::new(Metadata::default()).into(),
            &[],
        )?;
        // Keys of GROUP BY.
        for sql in [
            "number + (40 + 2)",
            "CAST(is_null(number) AS INT)",
            "coalesce(number, 40 + 2)",
            "(number, 40 + 2)",
            "number IN (1, 2)",
        ] {
            let tokens = tokenize_sql(sql)?;
            let expr = parse_expr(&tokens, Dialect::PostgreSQL)?;
            let ast_pool = AstPool::new();
            let mut arena = checker.core_expr_arena(&ast_pool);
            let root = arena.lower_ast_expr(&expr)?;
            checker.resolve_names_here(&mut arena, root);
            let bound = checker
                .with_own_grouping_key_memo(|checker| checker.resolve_core_bound(&arena, root))?;
            let pair =
                checker.with_own_grouping_key_memo(|checker| checker.resolve_core(&arena, root))?;
            assert_eq!(bound.scalar, pair.0, "{sql}");
            assert_eq!(bound.data_type, pair.1, "{sql}");
        }
        Ok(())
    }
}
