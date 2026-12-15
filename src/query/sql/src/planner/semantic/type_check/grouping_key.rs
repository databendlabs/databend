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
//! Keys of grouping sets match by how they are written, without binding the
//! node, see `identity.rs`. Ordinary keys match by the pre-aggregate form of
//! the node, bound again in the `Match` mode and compared with
//! `ScalarExpr::eq`; there an alias stands for the form of its item.
//!
//! Details of ordinary keys:
//! - Only candidates are tried: nodes with a column or a call, and without
//!   subqueries, search, window or aggregate functions, `grouping()`, or the
//!   parameters of a lambda being bound. A lambda is a candidate as a whole,
//!   as its body refers to its parameters by position.
//! - A form that is a deterministic constant matches no key, and a
//!   set-returning function only a key of this SELECT.
//! - A form is bound speculatively. An ungrouped column of an enclosing scope
//!   is deferred, as the node may still match a key of that scope, and raised
//!   where the form becomes the binding. Any other error fails the query:
//!   keys and forms fold alike, so the node would fail anyway.
//! - Binding a form must register no aggregate or set-returning function,
//!   bind no subquery and allocate no symbol; candidates exclude the nodes
//!   that would, and a long IN list stays a list. Debug builds check this.
//! - [`GroupingKeyMemo`] is keyed by node index, so it is only valid for the
//!   arena being bound; only its SELECT items are keyed by position.

use std::collections::HashMap;
use std::ops::ControlFlow;

use databend_common_ast::Span;
use databend_common_ast::ast::ColumnID;
use databend_common_ast::ast::ColumnRef;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use smallvec::SmallVec;
use smallvec::smallvec;

use super::CoreExpr;
use super::CoreExprArena;
use super::CoreExprId;
use super::TypeCheckAdapter;
use super::TypeChecker;
use super::scalar_fold::BoundScalar;
use crate::BindContext;
use crate::ColumnBinding;
use crate::Visibility;
use crate::binder::AggregateRewriter;
use crate::binder::AliasLookup;
use crate::binder::Any;
use crate::binder::ColumnBindingBuilder;
use crate::binder::ExprContext;
use crate::binder::Finder;
use crate::binder::GroupingScopeState;
use crate::binder::SetReturningAnalyzer;
use crate::planner::semantic::normalize_identifier;
use crate::plans::BoundColumnRef;
use crate::plans::ScalarExpr;
use crate::plans::Visitor;
use crate::plans::VisitorMut;

mod identity;

pub use identity::GroupingKeyIdentities;

/// The same binding code binds expressions or pre-aggregate forms.
#[derive(Clone, Debug, Default)]
pub(super) enum GroupingKeyMode {
    #[default]
    Bind,
    /// Binds forms for a scope, compared with its ordinary keys or standing
    /// for SELECT items before the aggregate.
    Match(MatchState),
}

#[derive(Clone, Debug)]
pub(super) struct MatchState {
    /// The position of the scope in the context chain, 0 for the local one.
    /// Keys of this scope and of the scopes nested in it are not matched.
    scope: usize,
    /// Set if the form refers to an alias whose item has no pre-aggregate
    /// form; the node is then not matched.
    input_unavailable: bool,
    deferred_error: Option<ErrorCode>,
}

impl MatchState {
    fn new(scope: usize) -> Self {
        Self {
            scope,
            input_unavailable: false,
            deferred_error: None,
        }
    }

    /// Take over the flags of a form nested in the one being bound.
    fn add(&mut self, form: &PreAggregateForm) {
        self.input_unavailable |= form.input_unavailable;
        if self.deferred_error.is_none() {
            self.deferred_error = form.deferred_error.clone();
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct GroupingKeyState {
    mode: GroupingKeyMode,
    /// Whether the arguments of a `grouping()` call that is rejected later
    /// are being bound, see `resolve_grouping`.
    in_grouping_arguments: bool,
}

#[derive(Default)]
pub(super) struct GroupingKeyMemo {
    eligibility: HashMap<usize, Eligibility>,
    /// The key output that a node binds to, or `None`, by node and the first
    /// scope matched: 0 when binding, one past the scope of the form when
    /// matching.
    marks: HashMap<(usize, usize), Option<BoundScalar>>,
    /// By node and scope.
    forms: HashMap<(usize, usize), Box<PreAggregateForm>>,
    /// By node and scope, see `identity.rs`.
    parts: HashMap<(usize, usize), Option<identity::PartId>>,
    /// The SELECT items that aliases expand to, by position, see
    /// `identity.rs`. An item is expanded once however often it is named.
    items: identity::ItemMemo,
}

#[derive(Clone, Copy)]
struct Eligibility {
    eligible: bool,
    has_column: bool,
    /// Whether the subtree calls a function, which may not be deterministic.
    has_call: bool,
}

impl Eligibility {
    const INELIGIBLE: Self = Self {
        eligible: false,
        has_column: false,
        has_call: false,
    };

    fn leaf(has_column: bool) -> Self {
        Self {
            eligible: true,
            has_column,
            has_call: false,
        }
    }

    fn add(&mut self, child: Self) {
        self.has_column |= child.has_column;
        self.has_call |= child.has_call;
    }

    fn mark_node(&mut self, expr: &CoreExpr<'_>) {
        if !self.eligible {
            return;
        }
        self.has_column |= matches!(expr, CoreExpr::ColumnRef { .. });
        self.has_call |= is_call_node(expr);
    }

    /// A literal calls no function, so it is no candidate.
    fn is_candidate(self) -> bool {
        self.eligible && (self.has_column || self.has_call)
    }
}

/// Counts of what binding registers, which speculative binding must leave
/// unchanged.
#[cfg(debug_assertions)]
#[derive(Debug, PartialEq, Eq)]
pub(super) struct PhaseEffects {
    tables: usize,
    symbols: usize,
    aggregate_calls: usize,
    set_returning_functions: usize,
}

#[derive(Clone)]
struct PreAggregateForm {
    bound: BoundScalar,
    input_unavailable: bool,
    deferred_error: Option<ErrorCode>,
}

impl PreAggregateForm {
    fn new(bound: BoundScalar, state: MatchState) -> Self {
        Self {
            bound,
            input_unavailable: state.input_unavailable,
            deferred_error: state.deferred_error,
        }
    }

    /// Not if it refers to an alias without form, or to an ungrouped column
    /// of an enclosing scope.
    fn is_comparable(&self) -> bool {
        !self.input_unavailable && self.deferred_error.is_none()
    }
}

impl CoreExprArena<'_> {
    pub(super) fn grouping_key_column_refs(&self, id: CoreExprId) -> Vec<&ColumnRef> {
        let mut column_refs = Vec::new();
        let mut pending = vec![id];
        while let Some(id) = pending.pop() {
            if let CoreExpr::ColumnRef { column, .. } = self.get(id) {
                column_refs.push(*column);
            }
            pending.extend(grouping_key_children(self.get(id)).into_iter().flatten());
        }
        column_refs
    }
}

fn is_call_node(expr: &CoreExpr<'_>) -> bool {
    matches!(
        expr,
        CoreExpr::Call { .. }
            | CoreExpr::ScalarFunction { .. }
            | CoreExpr::SpecialFunction { .. }
            | CoreExpr::AsyncFunction { .. }
            | CoreExpr::UdfCall { .. }
    )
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
        // The body of a lambda is not a child, see `lambda_body_eligibility`.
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

    fn is_grouping_key_candidate(&mut self, arena: &CoreExprArena<'_>, id: CoreExprId) -> bool {
        self.grouping_key_eligibility(arena, id).is_candidate()
    }

    /// Whether the subtree binds without phase-sensitive effects; it need not
    /// be a candidate.
    pub(super) fn is_grouping_key_eligible(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
    ) -> bool {
        self.grouping_key_eligibility(arena, id).eligible
    }

    fn grouping_key_srf_arguments(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
    ) -> Option<Eligibility> {
        let CoreExpr::SetReturningFunction { args, .. } = arena.get(id) else {
            return None;
        };
        Some(self.are_grouping_key_eligible(arena, args.iter().copied()))
            .filter(|args| args.eligible)
    }

    fn are_grouping_key_eligible(
        &mut self,
        arena: &CoreExprArena<'_>,
        ids: impl Iterator<Item = CoreExprId>,
    ) -> Eligibility {
        let mut all = Eligibility::leaf(false);
        for id in ids {
            let eligibility = self.grouping_key_eligibility(arena, id);
            if !eligibility.eligible {
                return Eligibility::INELIGIBLE;
            }
            all.add(eligibility);
        }
        all
    }

    #[recursive::recursive]
    fn grouping_key_eligibility(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
    ) -> Eligibility {
        if let Some(eligibility) = self.grouping_key_memo.eligibility.get(&id.index) {
            return *eligibility;
        }
        let expr = arena.get(id);
        let eligibility = match expr {
            CoreExpr::ColumnRef { column, .. } if self.is_lambda_param_ref(column) => {
                Eligibility::INELIGIBLE
            }
            CoreExpr::LambdaFunction {
                args,
                lambda_params,
                lambda_expr,
                ..
            } => {
                let args = self.are_grouping_key_eligible(arena, args.iter().copied());
                let mut params = vec![lambda_params.clone()];
                let body = self.lambda_body_eligibility(arena, *lambda_expr, &mut params);
                if args.eligible && body.eligible {
                    let mut eligibility = args;
                    eligibility.add(body);
                    eligibility.has_call = true;
                    eligibility
                } else {
                    Eligibility::INELIGIBLE
                }
            }
            _ => self.grouping_key_eligibility_of_children(arena, expr),
        };
        self.grouping_key_memo
            .eligibility
            .insert(id.index, eligibility);
        eligibility
    }

    fn grouping_key_eligibility_of_children(
        &mut self,
        arena: &CoreExprArena<'_>,
        expr: &CoreExpr<'_>,
    ) -> Eligibility {
        match grouping_key_children(expr) {
            None => Eligibility::INELIGIBLE,
            Some(children) => {
                let mut eligibility = self.are_grouping_key_eligible(arena, children.into_iter());
                eligibility.mark_node(expr);
                eligibility
            }
        }
    }

    fn is_lambda_param_ref(&self, column: &ColumnRef) -> bool {
        self.unqualified_name(column)
            .is_some_and(|name| self.lambda_param(&name).is_some())
    }

    fn unqualified_name(&self, column: &ColumnRef) -> Option<String> {
        match column {
            ColumnRef {
                database: None,
                table: None,
                column: ColumnID::Name(ident),
            } => Some(normalize_identifier(ident, self.name_resolution_ctx).name),
            _ => None,
        }
    }

    /// The parameters `params` are allowed in the body. Not memoized: in the
    /// body, eligibility differs from that of the same nodes tried alone.
    #[recursive::recursive]
    fn lambda_body_eligibility(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
        params: &mut Vec<Vec<String>>,
    ) -> Eligibility {
        let expr = arena.get(id);
        match expr {
            CoreExpr::ColumnRef { column, .. } => {
                let name = self.unqualified_name(column);
                if name
                    .as_ref()
                    .is_some_and(|name| params.iter().flatten().any(|param| param == name))
                {
                    Eligibility::leaf(false)
                } else if self.is_lambda_param_ref(column) {
                    Eligibility::INELIGIBLE
                } else {
                    Eligibility::leaf(true)
                }
            }
            CoreExpr::LambdaFunction {
                args,
                lambda_params,
                lambda_expr,
                ..
            } => {
                let mut eligibility = self.lambda_body_children_eligibility(arena, args, params);
                params.push(lambda_params.clone());
                let body = self.lambda_body_eligibility(arena, *lambda_expr, params);
                params.pop();
                if !eligibility.eligible || !body.eligible {
                    return Eligibility::INELIGIBLE;
                }
                eligibility.add(body);
                eligibility.has_call = true;
                eligibility
            }
            _ => match grouping_key_children(expr) {
                None => Eligibility::INELIGIBLE,
                Some(children) => {
                    let mut eligibility =
                        self.lambda_body_children_eligibility(arena, &children, params);
                    eligibility.mark_node(expr);
                    eligibility
                }
            },
        }
    }

    fn lambda_body_children_eligibility(
        &mut self,
        arena: &CoreExprArena<'_>,
        children: &[CoreExprId],
        params: &mut Vec<Vec<String>>,
    ) -> Eligibility {
        let mut eligibility = Eligibility::leaf(false);
        for child in children {
            let child = self.lambda_body_eligibility(arena, *child, params);
            if !child.eligible {
                return Eligibility::INELIGIBLE;
            }
            eligibility.add(child);
        }
        eligibility
    }

    pub(super) fn grouping_key_input_scope(&self) -> Option<usize> {
        match &self.grouping_key.mode {
            GroupingKeyMode::Bind => None,
            GroupingKeyMode::Match(state) => Some(state.scope),
        }
    }

    fn match_state(&mut self) -> Option<&mut MatchState> {
        match &mut self.grouping_key.mode {
            GroupingKeyMode::Bind => None,
            GroupingKeyMode::Match(state) => Some(state),
        }
    }

    /// Restores the mode even on error.
    fn with_match_mode<R>(
        &mut self,
        scope: usize,
        bind: impl FnOnce(&mut Self) -> Result<R>,
    ) -> (Result<R>, MatchState) {
        let mode = std::mem::replace(
            &mut self.grouping_key.mode,
            GroupingKeyMode::Match(MatchState::new(scope)),
        );
        let result = bind(self);
        let GroupingKeyMode::Match(state) = std::mem::replace(&mut self.grouping_key.mode, mode)
        else {
            unreachable!("the match mode is only left here");
        };
        (result, state)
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

    /// While a form is bound for a scope, only the scopes around it.
    fn active_scopes(&self) -> impl Iterator<Item = (usize, &BindContext)> {
        let first = self
            .grouping_key_input_scope()
            .map_or(0, |position| position + 1);
        context_chain(self.bind_context)
            .enumerate()
            .skip(first)
            .filter(|(_, context)| active_scope(context))
    }

    fn matched_scopes(&self) -> Vec<usize> {
        self.active_scopes()
            .filter(|(_, context)| context.aggregate_info.has_grouping_keys())
            .map(|(position, _)| position)
            .collect()
    }

    /// Rewrite an aggregate function to its output at once, before folding
    /// could drop it: a global aggregate still emits a row.
    pub(super) fn rewrite_grouped_output(&mut self, scalar: &mut ScalarExpr) -> Result<()> {
        if self.grouping_key_input_scope().is_some() || !active_scope(self.bind_context) {
            return Ok(());
        }
        match scalar {
            ScalarExpr::AggregateFunction(_) | ScalarExpr::UDAFCall(_) => {
                // The set-returning functions in the arguments are evaluated
                // before the aggregate.
                let suspended = self.suspend_grouping_key_scope();
                let srfs = SetReturningAnalyzer::new(self.bind_context, self.metadata.clone())
                    .visit(scalar);
                self.resume_grouping_key_scope(suspended);
                srfs?;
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
        if self.grouping_key_input_scope().is_none() && active_scope(self.bind_context) {
            let positions =
                self.with_grouping_argument_names(|this| this.grouping_key_positions(arena, args))?;
            let call = self
                .bind_context
                .aggregate_info
                .grouping_of_keys(span, &positions)?;
            let data_type = (*call.return_type).clone();
            return Ok(self.bind_derived(call.into(), data_type));
        }
        let args = self.with_grouping_argument_names(|this| {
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

    fn with_grouping_argument_names<T>(&mut self, f: impl FnOnce(&mut Self) -> T) -> T {
        let expr_context = self
            .bind_context
            .replace_expr_context(ExprContext::GroupClaue);
        let group_by_aliases = match &self.select_items {
            Some(items) => items.exprs().group_by_aliases(),
            None => AliasLookup::all(&[]),
        };
        let aliases = std::mem::replace(&mut self.aliases, group_by_aliases);
        let result = f(self);
        self.aliases = aliases;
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

    pub(super) fn matches_grouping_sets_keys(&self) -> bool {
        self.active_scopes().any(|(_, context)| {
            context.aggregate_info.has_grouping_keys()
                && context
                    .grouping_key_scope
                    .as_ref()
                    .is_some_and(|scope| scope.key_identities.is_some())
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
        let scopes = self.matched_scopes();
        if scopes.is_empty() {
            return Ok(None);
        }
        let first = self
            .grouping_key_input_scope()
            .map_or(0, |position| position + 1);
        if let Some(mark) = self.grouping_key_memo.marks.get(&(id.index, first)) {
            return Ok(mark.clone());
        }
        #[cfg(debug_assertions)]
        let effects = self.phase_effects();
        let mark = self.mark_grouping_key(arena, id, &scopes);
        #[cfg(debug_assertions)]
        debug_assert_eq!(
            effects,
            self.phase_effects(),
            "matching a node to grouping keys must not have phase-sensitive effects"
        );
        let mark = mark?;
        self.grouping_key_memo
            .marks
            .insert((id.index, first), mark.clone());
        Ok(mark)
    }

    fn mark_grouping_key(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
        scopes: &[usize],
    ) -> Result<Option<BoundScalar>> {
        for &position in scopes {
            let identities = context_chain(self.bind_context)
                .nth(position)
                .and_then(|context| context.grouping_key_scope.as_ref())
                .and_then(|scope| scope.key_identities.clone());
            match identities {
                Some(identities) => {
                    if let Some(bound) =
                        self.grouping_sets_key_output(arena, id, position, &identities)?
                    {
                        return Ok(Some(bound));
                    }
                }
                None => match self.mark_ordinary_grouping_key(arena, id, position)? {
                    ControlFlow::Break(mark) => return Ok(mark),
                    ControlFlow::Continue(()) => {}
                },
            }
        }
        Ok(None)
    }

    /// `Continue` tries the scopes around it.
    fn mark_ordinary_grouping_key(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
        position: usize,
    ) -> Result<ControlFlow<Option<BoundScalar>>> {
        let eligibility = self.grouping_key_eligibility(arena, id);
        // A literal, or a tuple of them, calls no function, so is no ordinary
        // key, nor a key of an enclosing SELECT, which it does not refer to.
        let is_srf = if eligibility.is_candidate() {
            false
        } else if self.grouping_key_srf_arguments(arena, id).is_some() {
            true
        } else {
            return Ok(ControlFlow::Break(None));
        };
        // Set-returning functions are only keys of this SELECT.
        if is_srf && position != 0 {
            return Ok(ControlFlow::Break(None));
        }
        let input = self.bind_form(arena, id, position)?;
        if !input.is_comparable() {
            return Ok(ControlFlow::Continue(()));
        }
        let input = input.bound;
        // Folded, it would match any expression of the same constant.
        let constant = input.facts.column_free && input.facts.deterministic;
        if !is_srf && constant && !eligibility.has_column {
            return Ok(ControlFlow::Break(None));
        }
        let context = context_chain(self.bind_context).nth(position).unwrap();
        let input = input.scalar;
        let column = if is_srf {
            lookup_grouping_key_srf(context, &input)?
        } else {
            context.aggregate_info.lookup_grouping_key_output(&input)
        };
        Ok(match column {
            Some(column) => {
                let data_type = (*column.data_type).clone();
                let span = input.span();
                ControlFlow::Break(Some(
                    self.bind_derived(BoundColumnRef { span, column }.into(), data_type),
                ))
            }
            None => ControlFlow::Continue(()),
        })
    }

    /// Memoized for candidates. An error fails the query.
    fn bind_form(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
        scope: usize,
    ) -> Result<PreAggregateForm> {
        if let Some(form) = self.grouping_key_memo.forms.get(&(id.index, scope)) {
            return Ok(form.as_ref().clone());
        }
        let (result, state) =
            self.with_match_mode(scope, |checker| checker.resolve_core_bound_node(arena, id));
        let form = PreAggregateForm::new(result?, state);
        if self.is_grouping_key_candidate(arena, id) {
            self.grouping_key_memo
                .forms
                .insert((id.index, scope), Box::new(form.clone()));
        }
        Ok(form)
    }

    /// The form as the binding of the node, raising a deferred error. `None`
    /// if it refers to an alias whose item has no form.
    pub(super) fn resolve_pre_aggregate_node(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
    ) -> Result<Option<ScalarExpr>> {
        let (result, state) =
            self.with_match_mode(0, |checker| checker.resolve_checked_core(arena, id));
        let deref!((scalar, _)) = result?;
        if let Some(err) = state.deferred_error {
            return Err(err);
        }
        Ok((!state.input_unavailable).then_some(scalar))
    }

    /// A node nested in the form being bound.
    pub(super) fn resolve_grouping_key_form_node(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
        scope: usize,
    ) -> Result<BoundScalar> {
        let form = self.bind_form(arena, id, scope)?;
        if let Some(state) = self.match_state() {
            state.add(&form);
        }
        Ok(form.bound)
    }

    /// `scalar` is the item after the aggregate. In aggregate arguments and
    /// while matching ordinary keys, the alias stands for the form of the
    /// item instead; without one, the node is not matched, and in aggregate
    /// arguments an alias over an aggregate output is nested aggregates.
    pub(super) fn resolve_grouped_alias(
        &mut self,
        position: usize,
        scalar: ScalarExpr,
    ) -> Result<ScalarExpr> {
        let matching = self.grouping_key_input_scope().is_some();
        // Outside matching, the pre-aggregate form is only needed in the
        // arguments of an aggregate function.
        let suspended = matches!(
            self.bind_context.grouping_scope_state(),
            Some(GroupingScopeState::Suspended)
        );
        if !matching && !suspended {
            return Ok(scalar);
        }
        match self.pre_aggregate_form(position)? {
            Some(form) => Ok(form),
            None => {
                if let Some(state) = self.match_state() {
                    state.input_unavailable = true;
                }
                if !matching
                    && scalar.used_columns().iter().any(|index| {
                        self.bind_context
                            .aggregate_info
                            .has_aggregate_call_index(*index)
                    })
                {
                    return Err(ErrorCode::SemanticError(
                        "aggregate function calls cannot be nested",
                    ));
                }
                Ok(scalar)
            }
        }
    }

    /// While a form is bound, only the scopes around it are checked, and the
    /// error is deferred.
    pub(super) fn check_grouping_column(
        &mut self,
        span: Span,
        column: &ColumnBinding,
    ) -> Result<()> {
        let first = self
            .grouping_key_input_scope()
            .map_or(0, |position| position + 1);
        let Some((position, owner)) = self.bind_context.symbol_owner(column.index) else {
            return Ok(());
        };
        if position < first
            || !active_scope(owner)
            || owner
                .grouping_key_scope
                .as_ref()
                .is_some_and(|scope| !scope.input_columns.contains(&column.index))
            || owner.aggregate_info.is_grouping_key_output(column.index)
        {
            return Ok(());
        }
        let err = ErrorCode::SemanticError(format!(
            "column \"{}\" must appear in the GROUP BY clause or be used in an aggregate function",
            column.column_name
        ))
        .set_span(span);
        match self.match_state() {
            Some(state) => {
                state.deferred_error.get_or_insert(err);
                Ok(())
            }
            None => Err(err),
        }
    }
}

/// A set-returning function matches a key over the output of the same
/// set-returning function below the aggregate.
fn lookup_grouping_key_srf(
    context: &BindContext,
    input: &ScalarExpr,
) -> Result<Option<ColumnBinding>> {
    // Keys refer to registered set-returning functions by their outputs.
    let span = input.span();
    let mut input = input.clone();
    for srf in context.srf_info.srfs.iter().map(|srf| &srf.item) {
        // Bound column references compare by symbol and table only.
        let column = BoundColumnRef {
            span: None,
            column: ColumnBindingBuilder::new(
                String::new(),
                srf.index,
                Box::new(srf.scalar.data_type().into_owned()),
                Visibility::Visible,
            )
            .build(),
        };
        input.replace_sub_scalar(srf.scalar.clone(), column.into())?;
    }
    if let Some(column) = context.aggregate_info.lookup_grouping_key_output(&input) {
        return Ok(Some(column));
    }
    // A remaining SRF cannot read an input hidden inside a composite key,
    // rather than expanding it again after grouping.
    let refers_to_srf_input = |scalar: &ScalarExpr| match scalar {
        ScalarExpr::BoundColumnRef(column) => context
            .srf_info
            .srfs
            .iter()
            .any(|srf| srf.item.index == column.column.index),
        _ => false,
    };
    let mut input_refs = Finder::new(&refers_to_srf_input);
    input_refs.visit(&input)?;
    if input_refs.scalars().is_empty() {
        return Ok(None);
    }
    let used_by_key = |scalar: &ScalarExpr| input_refs.scalars().contains(&scalar);
    let mut used_by_key = Any::new(&used_by_key);
    for key in context.aggregate_info.group_items() {
        used_by_key.visit(&key.scalar)?;
        if used_by_key.result() {
            return Err(ErrorCode::SemanticError(
                "set-returning function is used inside a GROUP BY expression and cannot be evaluated again after aggregation; reference the group key by alias or position",
            )
            .set_span(span));
        }
    }
    Ok(None)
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
    use crate::binder::GroupingKeyScope;
    use crate::binder::GroupingScopeState;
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
            state: GroupingScopeState::Suspended,
            input_columns: context.column_set(),
            key_identities: None,
        });
        context
    }

    fn with_checker(
        check: impl FnOnce(&mut TypeChecker<'_, PersistedTypeCheckAdapter>) -> Result<()>,
    ) -> Result<()> {
        with_context_checker(&mut number_context(), check)
    }

    fn with_context_checker<R>(
        context: &mut BindContext,
        check: impl FnOnce(&mut TypeChecker<'_, PersistedTypeCheckAdapter>) -> Result<R>,
    ) -> Result<R> {
        let settings = Settings::create(Tenant::new_literal("default"));
        let adapter = PersistedTypeCheckAdapter::new(&settings, FunctionContext::default())?;
        let names = NameResolutionContext::default();
        let mut checker = TypeChecker::try_create_with_adapter(
            context,
            adapter,
            &names,
            RwLock::new(Metadata::default()).into(),
            &[],
        )?;
        check(&mut checker)
    }

    // Integration tests cannot see the memoized forms.
    #[test]
    fn failed_form_fails_the_node() -> Result<()> {
        // Forms matched to the ordinary keys of an active scope.
        let mut context = number_context();
        context.grouping_key_scope.as_mut().unwrap().state = GroupingScopeState::Active;
        with_context_checker(&mut context, |checker| {
            let tokens = tokenize_sql("CAST([abs(1)] AS DATE)")?;
            let expr = parse_expr(&tokens, Dialect::PostgreSQL)?;
            let ast_pool = AstPool::new();
            let mut arena = checker.core_expr_arena(&ast_pool);
            let root = arena.lower_ast_expr(&expr)?;
            let (result, form) = checker.with_own_grouping_key_memo(|checker| {
                assert!(checker.is_grouping_key_candidate(&arena, root));
                #[cfg(debug_assertions)]
                let effects = checker.phase_effects();
                let result = checker.resolve_core_bound(&arena, root);
                #[cfg(debug_assertions)]
                assert_eq!(effects, checker.phase_effects());
                let form = checker
                    .grouping_key_memo
                    .forms
                    .get(&(root.index, 0))
                    .cloned();
                (result, form)
            });
            // The form of the cast fails, which fails the cast with its error,
            // and is not memoized.
            let err = result.unwrap_err();
            assert!(
                err.message().contains("to type `Date`"),
                "{}",
                err.message()
            );
            assert!(form.is_none());
            Ok(())
        })
    }

    // Integration tests cannot see which forms are bound.
    #[test]
    fn scope_without_keys_binds_no_form() -> Result<()> {
        // A global aggregate: an active scope without keys.
        let mut context = number_context();
        context.grouping_key_scope.as_mut().unwrap().state = GroupingScopeState::Active;
        with_context_checker(&mut context, |checker| {
            for (sql, ungrouped) in [("abs(1) + 1", false), ("number + 1", true)] {
                let tokens = tokenize_sql(sql)?;
                let expr = parse_expr(&tokens, Dialect::PostgreSQL)?;
                let ast_pool = AstPool::new();
                let mut arena = checker.core_expr_arena(&ast_pool);
                let root = arena.lower_ast_expr(&expr)?;
                let (result, forms) = checker.with_own_grouping_key_memo(|checker| {
                    assert!(checker.is_grouping_key_candidate(&arena, root));
                    let result = checker.resolve_core_bound(&arena, root);
                    (result, checker.grouping_key_memo.forms.len())
                });
                // No node is a key, so none is bound as a form, but the input
                // column is still checked.
                assert_eq!(forms, 0, "{sql}");
                match result {
                    Ok(_) => assert!(!ungrouped, "{sql}"),
                    Err(err) => {
                        assert!(ungrouped, "{sql}");
                        assert!(err.message().contains("must appear in the GROUP BY"));
                    }
                }
            }
            Ok(())
        })
    }

    // Integration tests cannot inspect the private input memo or its facts.
    #[test]
    fn input_memo_preserves_facts_and_reported_type() -> Result<()> {
        with_checker(|checker| {
            let tokens = tokenize_sql("number + 1")?;
            let expr = parse_expr(&tokens, Dialect::PostgreSQL)?;
            let ast_pool = AstPool::new();
            let mut arena = checker.core_expr_arena(&ast_pool);
            let root = arena.lower_ast_expr(&expr)?;
            let (result, _) =
                checker.with_match_mode(0, |checker| checker.resolve_core_bound(&arena, root));
            let first = result?;
            assert!(!first.facts.column_free);

            // A producer's declared type need not equal scalar.data_type().
            let reported_type = DataType::Boolean.wrap_nullable();
            let Some(form) = checker.grouping_key_memo.forms.get_mut(&(root.index, 0)) else {
                panic!("the form of a candidate is memoized");
            };
            form.bound.data_type = reported_type.clone();
            form.input_unavailable = true;
            form.deferred_error = Some(ErrorCode::SemanticError("deferred input error"));
            let (result, input) =
                checker.with_match_mode(0, |checker| checker.resolve_core_bound(&arena, root));
            let cached = result?;
            assert!(input.input_unavailable);
            assert_eq!(
                input.deferred_error.unwrap().message(),
                "deferred input error"
            );
            assert_eq!(cached.scalar, first.scalar);
            assert_eq!(cached.data_type, reported_type);
            assert_eq!(cached.facts.domain, first.facts.domain);
            assert_eq!(cached.facts.column_free, first.facts.column_free);
            assert_eq!(cached.facts.removable, first.facts.removable);
            assert_eq!(cached.facts.deterministic, first.facts.deterministic);
            assert_eq!(cached.facts.evaluable, first.facts.evaluable);
            Ok(())
        })
    }

    #[test]
    fn pair_adapter_and_bound_entry_agree() -> Result<()> {
        with_checker(|checker| {
            {
                // A key of GROUP BY.
                let scope = checker.bind_context.grouping_key_scope.as_mut().unwrap();
                scope.state = GroupingScopeState::GroupBy;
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
                    let bound = checker.with_own_grouping_key_memo(|checker| {
                        checker.resolve_core_bound(&arena, root)
                    })?;
                    let pair = checker
                        .with_own_grouping_key_memo(|checker| checker.resolve_core(&arena, root))?;
                    assert_eq!(bound.scalar, pair.0, "{sql}");
                    assert_eq!(bound.data_type, pair.1, "{sql}");
                }
            }
            Ok(())
        })
    }

    #[test]
    fn match_mode_restores_after_nested_errors() -> Result<()> {
        with_checker(|checker| {
            let (result, _) = checker.with_match_mode(1, |checker| {
                assert_eq!(checker.grouping_key_input_scope(), Some(1));
                let (nested, _) = checker.with_match_mode(2, |checker| {
                    assert_eq!(checker.grouping_key_input_scope(), Some(2));
                    Err::<(), _>(ErrorCode::SemanticError("nested binding failed"))
                });
                assert!(nested.is_err());
                assert_eq!(checker.grouping_key_input_scope(), Some(1));
                nested
            });
            assert!(result.is_err());
            assert_eq!(checker.grouping_key_input_scope(), None);
            Ok(())
        })
    }
}
