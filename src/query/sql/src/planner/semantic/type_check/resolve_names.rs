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

//! Resolving names, before an expression is bound.
//!
//! A name is resolved where it is written: inside the lambdas around it,
//! then in the namespace of the expression. That of a clause of a query
//! block is its input columns, in the order the clause gives columns and
//! aliases, see `NameOrder`, with the SELECT items it sees by alias; that of
//! the body of a definition is the parameters of the definition, see
//! `resolve_definition`. What a
//! column reference refers to, or the error resolving it, is recorded on its
//! node and reported where the node is bound. The binder of a SELECT
//! resolves its clauses, see [`CoreExprArena::resolve_names`]; the type
//! checker resolves an expression bound on its own, and one it builds while
//! binding a node, where the node is written, see [`NameEnv`].
//!
//! The arguments of aggregate, set-returning and async functions and of
//! `grouping()` see the aliases that the type checker bound them with before
//! names were resolved first. A node is in one scope: an expression of a
//! query block is in one clause, except for a named window, whose definition
//! is lowered where it is referred to, see
//! `CoreExprArena::lower_window_references`, and resolved there.

use std::collections::HashSet;
use std::sync::Arc;

use databend_common_ast::ast::ColumnID;
use databend_common_ast::ast::ColumnRef;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::Query;
use databend_common_ast::ast::SelectTarget;
use databend_common_ast::ast::SetExpr;
use databend_common_ast::span::merge_span;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use smallvec::SmallVec;

use super::CoreExpr;
use super::CoreExprArena;
use super::CoreExprId;
use super::window::CoreWindow;
use crate::BindContext;
use crate::NameResolutionContext;
use crate::binder::AliasLookup;
use crate::binder::ExprContext;
use crate::binder::LambdaParamId;
use crate::binder::NameOrder;
use crate::binder::ParamId;
use crate::binder::ResolvedRef;
use crate::binder::VisibleAliases;
use crate::planner::semantic::normalize_identifier;

impl CoreExprArena<'_> {
    /// What the column reference at `id` refers to, or the error resolving
    /// it, or `None` if the node is no column reference. A name is resolved
    /// before its expression is bound, see the module documentation.
    pub(crate) fn resolved_ref(&self, id: CoreExprId) -> Option<Result<&ResolvedRef>> {
        let CoreExpr::ColumnRef {
            column, resolved, ..
        } = self.get(id)
        else {
            return None;
        };
        Some(match resolved.as_deref() {
            Some(Ok(reference)) => Ok(reference),
            Some(Err(err)) => Err(err.clone()),
            None => Err(ErrorCode::Internal(format!(
                "the name {column} is not resolved before it is bound"
            ))),
        })
    }
}

/// Whether the column reference at `id` is a parameter of a lambda around it.
pub(super) fn is_lambda_param(arena: &CoreExprArena<'_>, id: CoreExprId) -> bool {
    matches!(
        arena.resolved_ref(id),
        Some(Ok(ResolvedRef::LambdaParam(_)))
    )
}

/// Where the names of a clause of a query block are resolved before it is
/// bound.
pub(crate) struct ClauseScope<'s> {
    pub(crate) input: &'s BindContext,
    pub(crate) name_resolution_ctx: &'s NameResolutionContext,
    /// Whether a name of the clause is a column or an alias first, see
    /// `ExprContext::name_order`.
    pub(crate) order: NameOrder,
    /// The SELECT items that the clause sees by alias.
    pub(crate) aliases: AliasLookup<'s>,
    /// The SELECT items that the arguments of `grouping()` see by alias, see
    /// `TypeChecker::with_grouping_argument_values`.
    pub(crate) grouping_aliases: AliasLookup<'s>,
    /// The normalized names of the UDAF scripts that the query block calls,
    /// whose arguments are aggregate arguments.
    pub(crate) udaf_scripts: &'s HashSet<String>,
    /// The parameters of the lambdas around the clause, the innermost last,
    /// for an expression bound in a lambda body.
    pub(crate) lambda_params: Vec<Vec<String>>,
}

/// A name in the body of a compatible definition that is no parameter of it,
/// which stands for the column of that name of the table the definition is
/// applied to: an implicit parameter, see `ImplicitParams`. The names are
/// normalized as written.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ImplicitParam {
    pub(crate) database: Option<String>,
    pub(crate) table: Option<String>,
    pub(crate) name: String,
}

/// The implicit parameters of a compatible definition, whose body may name
/// columns of the table it is applied to, as before definitions read only
/// their parameters. They follow the declared parameters, in the order their
/// names are first written.
pub(crate) struct ImplicitParams<'s> {
    /// How the names are normalized: as the session does, as they were when
    /// a body was resolved where it was applied.
    names: &'s NameResolutionContext,
    params: Vec<ImplicitParam>,
    /// Whether the parameters are known: in an expression built while the
    /// body is bound, a name that is none of them is an error.
    known: bool,
}

impl<'s> ImplicitParams<'s> {
    /// The implicit parameters of a body that is resolved.
    pub(crate) fn collect(names: &'s NameResolutionContext) -> Self {
        Self {
            names,
            params: Vec::new(),
            known: false,
        }
    }

    /// The implicit parameters `params` of a body being bound.
    pub(crate) fn known(names: &'s NameResolutionContext, params: Vec<ImplicitParam>) -> Self {
        Self {
            names,
            params,
            known: true,
        }
    }

    /// The position of the implicit parameter `column` among them.
    fn position(&mut self, column: &ColumnRef, name: &Identifier) -> Option<usize> {
        let normalize = |ident: &Identifier| normalize_identifier(ident, self.names).name;
        let param = ImplicitParam {
            database: column.database.as_ref().map(normalize),
            table: column.table.as_ref().map(normalize),
            name: normalize(name),
        };
        if let Some(position) = self.params.iter().position(|p| *p == param) {
            return Some(position);
        }
        if self.known {
            return None;
        }
        self.params.push(param);
        Some(self.params.len() - 1)
    }
}

/// Where a name that is no lambda parameter comes from.
#[derive(Clone, Copy)]
enum Namespace<'s> {
    /// The input columns and the SELECT aliases of a clause of a query block.
    Query(&'s ClauseScope<'s>),
    /// The parameters, by normalized name, of the definition whose body is
    /// resolved, see `resolve_definition`: the only other names it sees,
    /// but for the implicit parameters of a compatible definition.
    Definition(&'s [String]),
}

struct Resolver<'s> {
    namespace: Namespace<'s>,
    name_resolution_ctx: &'s NameResolutionContext,
    order: NameOrder,
    aliases: AliasLookup<'s>,
    lambda_params: Vec<Vec<String>>,
    in_udf_arguments: bool,
    /// The implicit parameters of a compatible definition, see
    /// `ImplicitParams`.
    implicit: Option<ImplicitParams<'s>>,
}

/// Where a node that binds an expression built while binding it was
/// written, so that the names of the expression resolve there: a column
/// reference, which may stand for the expression of a virtual computed column
/// or a masking policy, a UDF call, which may expand to the body of a SQL UDF
/// that aggregates, and a search function, which names columns in a string.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct NameEnv {
    pub(crate) order: NameOrder,
    pub(crate) aliases: VisibleAliases,
    pub(crate) lambda_params: Vec<Vec<String>>,
}

/// How the children of a node are resolved.
#[derive(Clone, Copy)]
enum Children {
    /// As the node.
    Same,
    /// As the arguments of `grouping()`.
    Grouping,
    /// As the arguments of an aggregate function.
    Aggregate,
    /// As the arguments of a set-returning or async function.
    Function,
}

impl<'a> CoreExprArena<'a> {
    /// Resolve the names under `root`, an expression of a clause of a query
    /// block, in `scope`, see the module documentation.
    pub(crate) fn resolve_names(&mut self, root: CoreExprId, scope: &ClauseScope<'_>) {
        let mut resolver = Resolver::in_clause(scope);
        self.resolve_node(&mut resolver, root);
        self.lower_script_values();
    }

    /// Resolve the names under `root`, the body of a definition whose
    /// parameters are `params`, by normalized name, or an expression in it
    /// in the lambdas whose parameters are `lambda_params`. A name in the
    /// body is a lambda parameter, then a parameter of the definition; the
    /// body sees no other name: what it reads is given by its parameters
    /// where it is applied. `names` is how the definition normalizes its
    /// names, which the arena is lowered with too, never those of the session
    /// that applies it. The body of a compatible definition also names the
    /// columns of the table it is applied to, its `implicit` parameters,
    /// which are returned: a parameter is matched by name whatever its
    /// qualifier, as when parameters were replaced by name.
    pub(crate) fn resolve_definition(
        &mut self,
        root: CoreExprId,
        params: &[String],
        implicit: Option<ImplicitParams<'_>>,
        lambda_params: Vec<Vec<String>>,
        names: &NameResolutionContext,
    ) -> Vec<ImplicitParam> {
        // A definition names no window.
        self.lower_window_references(&Default::default(), names);
        let mut resolver = Resolver {
            namespace: Namespace::Definition(params),
            name_resolution_ctx: names,
            // The body sees no SELECT alias.
            order: NameOrder::ColumnsOnly,
            aliases: AliasLookup::all(&[]),
            lambda_params,
            in_udf_arguments: false,
            implicit,
        };
        self.resolve_node(&mut resolver, root);
        resolver
            .implicit
            .map(|implicit| implicit.params)
            .unwrap_or_default()
    }

    #[recursive::recursive]
    fn resolve_node(&mut self, resolver: &mut Resolver<'_>, id: CoreExprId) {
        let mut children: SmallVec<[(Children, CoreExprId); 8]> = SmallVec::new();
        let mut add = |how: Children, ids: &mut dyn Iterator<Item = CoreExprId>| {
            children.extend(ids.map(|id| (how, id)));
        };
        match self.get(id) {
            CoreExpr::ColumnRef {
                column, resolved, ..
            } => {
                let column = *column;
                if let Some(name) = resolver.script_var_ref(column) {
                    // A node may be a child of several nodes of one expression;
                    // it resolves once.
                    if resolved.is_none() {
                        self.resolve_script_var_ref(resolver, id, column, name);
                    }
                    return;
                }
                let result = resolver.resolve_reference(column);
                // A node may be a child of several nodes of one expression; it
                // is in one scope, so it resolves once.
                if let Some(first) = resolved {
                    debug_assert!(
                        match (first.as_ref(), &result) {
                            (Ok(first), Ok(result)) => first == result,
                            (first, result) => first.is_err() == result.is_err(),
                        },
                        "the name {column} resolves to different references in one expression"
                    );
                    return;
                }
                self.record_name_env(resolver, id);
                if let CoreExpr::ColumnRef { resolved, .. } = self.get_mut(id) {
                    *resolved = Some(Box::new(result));
                }
                return;
            }
            CoreExpr::Literal { .. } | CoreExpr::StageLocation { .. } => return,
            CoreExpr::Array { exprs, .. } | CoreExpr::Tuple { exprs, .. } => {
                add(Children::Same, &mut exprs.iter().copied())
            }
            CoreExpr::Map { kvs, .. } => add(Children::Same, &mut kvs.iter().map(|(_, v)| *v)),
            CoreExpr::MapAccess { expr, .. } | CoreExpr::Cast { expr, .. } => {
                add(Children::Same, &mut std::iter::once(*expr))
            }
            CoreExpr::Call {
                func_name, args, ..
            } => {
                let how = if func_name.eq_ignore_ascii_case("grouping") {
                    Children::Grouping
                } else {
                    Children::Same
                };
                add(how, &mut args.iter().copied())
            }
            CoreExpr::UdfCall { name, args, .. } => {
                let (name, args) = (*name, args.clone());
                self.record_name_env(resolver, id);
                let name = normalize_identifier(name, resolver.name_resolution_ctx).name;
                // The arguments of a UDAF script see aliases as those of an
                // aggregate function; a definition sees none.
                let udaf = match resolver.namespace {
                    Namespace::Query(scope) => scope.udaf_scripts.contains(&name),
                    Namespace::Definition(_) => false,
                };
                let how = if udaf {
                    Children::Aggregate
                } else {
                    Children::Same
                };
                add(how, &mut args.iter().map(|(_, arg)| *arg))
            }
            CoreExpr::LambdaFunction {
                args,
                lambda_params,
                lambda_expr,
                ..
            } => {
                let (args, params, body) = (args.clone(), lambda_params.clone(), *lambda_expr);
                for arg in args {
                    self.resolve_node(resolver, arg);
                }
                // See `LambdaBodyState`: the body sees no SELECT alias.
                resolver.lambda_params.push(params);
                let aliases = std::mem::replace(&mut resolver.aliases, AliasLookup::all(&[]));
                self.resolve_node(resolver, body);
                resolver.aliases = aliases;
                resolver.lambda_params.pop();
                return;
            }
            CoreExpr::SearchFunction { function, .. } => {
                let args = function.args().collect::<SmallVec<[_; 4]>>();
                self.record_name_env(resolver, id);
                add(Children::Same, &mut args.into_iter())
            }
            CoreExpr::SpecialFunction { function, .. } => {
                add(Children::Same, &mut function.args().into_iter())
            }
            CoreExpr::AsyncFunction { function, .. } => {
                add(Children::Function, &mut function.args().into_iter())
            }
            CoreExpr::SetReturningFunction { args, .. } => {
                add(Children::Function, &mut args.iter().copied())
            }
            CoreExpr::ScalarFunction { params, args, .. } => add(
                Children::Same,
                &mut params.iter().map(|(_, p)| *p).chain(args.iter().copied()),
            ),
            CoreExpr::InList { expr, list, .. } => add(
                Children::Same,
                &mut std::iter::once(*expr).chain(list.iter().copied()),
            ),
            CoreExpr::Subquery {
                child_expr,
                subquery,
                ..
            } => {
                add(Children::Same, &mut child_expr.iter().copied());
                let subquery = *subquery;
                if resolver.in_udf_arguments {
                    self.resolve_plain_subquery(resolver, subquery);
                }
            }
            CoreExpr::AggregateFunction {
                params,
                args,
                order_by,
                ..
            }
            | CoreExpr::AggregateWindowFunction {
                params,
                args,
                order_by,
                ..
            } => {
                // See `TypeChecker::resolve_aggregate_call`.
                add(Children::Same, &mut params.iter().map(|(_, p)| *p));
                add(
                    Children::Aggregate,
                    &mut args
                        .iter()
                        .copied()
                        .chain(order_by.iter().map(|order| order.expr)),
                );
            }
            CoreExpr::GeneralWindowFunction { args, order_by, .. } => add(
                Children::Same,
                &mut args
                    .iter()
                    .copied()
                    .chain(order_by.iter().map(|order| order.expr)),
            ),
            CoreExpr::CountAllWindowFunction { .. } => {}
        }
        let in_udf_arguments = resolver.in_udf_arguments;
        resolver.in_udf_arguments |= matches!(self.get(id), CoreExpr::UdfCall { .. });
        for (how, child) in children {
            match how {
                Children::Same => self.resolve_node(resolver, child),
                Children::Grouping => {
                    // The arguments of `grouping()` resolve as GROUP BY.
                    let aliases = match resolver.namespace {
                        Namespace::Query(scope) => scope.grouping_aliases,
                        Namespace::Definition(_) => AliasLookup::all(&[]),
                    };
                    resolver.with(ExprContext::GroupClaue.name_order(), aliases, |resolver| {
                        self.resolve_node(resolver, child)
                    })
                }
                Children::Aggregate => {
                    resolver.in_aggregate_arguments(|resolver| self.resolve_node(resolver, child))
                }
                Children::Function => {
                    let order = resolver.order.in_function_arguments();
                    let aliases = resolver.aliases;
                    resolver.with(order, aliases, |resolver| {
                        self.resolve_node(resolver, child)
                    })
                }
            }
        }
        resolver.in_udf_arguments = in_udf_arguments;
        self.resolve_window(resolver, id);
    }

    fn resolve_plain_subquery(&mut self, resolver: &Resolver<'_>, query: &'a Query) {
        let Namespace::Query(scope) = resolver.namespace else {
            return;
        };
        if !scope.input.definition_scope.has_script_var_refs() {
            return;
        }
        let Some(expr) = plain_select_expr(query) else {
            return;
        };
        let Ok(input) = BindContext::with_parent(scope.input.clone()) else {
            return;
        };
        let scope = ClauseScope {
            input: &input,
            name_resolution_ctx: scope.name_resolution_ctx,
            order: ExprContext::SelectClause.name_order(),
            aliases: AliasLookup::all(&[]),
            grouping_aliases: AliasLookup::all(&[]),
            udaf_scripts: scope.udaf_scripts,
            lambda_params: Vec::new(),
        };
        let mut arena = Self::with_aggregate_function_registry(
            self.ast_pool,
            self.week_start,
            self.aggregate_function_registry,
            scope.name_resolution_ctx,
        );
        if let Ok(root) = arena.lower_ast_expr(expr) {
            let mut resolver = Resolver::in_clause(&scope);
            resolver.in_udf_arguments = true;
            arena.resolve_node(&mut resolver, root);
            self.script_var_values.extend(arena.script_var_values);
        }
    }

    /// Resolve the script variable reference at `id` to its value if SQL resolves
    /// nothing by it, or fail as ambiguous.
    fn resolve_script_var_ref<'s>(
        &mut self,
        resolver: &mut Resolver<'s>,
        id: CoreExprId,
        column: &ColumnRef,
        name: ScopedScriptVarRef<'s, '_>,
    ) {
        let value = match resolver.try_resolve_script_var_ref(&name) {
            Ok(None) => Ok(self.ast_pool().alloc(name.value)),
            Ok(Some(_)) => Err(ambiguous_script_var_ref(&name)),
            Err(err) => Err(err),
        };
        let lowered = value
            .as_ref()
            .map_err(Clone::clone)
            .and_then(|value| self.lower_ast_expr(value));
        if resolver.in_udf_arguments {
            self.script_var_values
                .insert(std::ptr::from_ref(column).addr(), value);
        }
        match lowered {
            Ok(value) => {
                self.nodes.swap(id.index, value.index);
                self.resolve_node(resolver, id);
            }
            Err(err) => {
                self.record_name_env(resolver, id);
                if let CoreExpr::ColumnRef { resolved, .. } = self.get_mut(id) {
                    *resolved = Some(Box::new(Err(err)));
                }
            }
        }
    }

    /// Record where the node at `id` is written, see `NameEnv`.
    fn record_name_env(&mut self, resolver: &Resolver<'_>, id: CoreExprId) {
        let env = resolver.name_env();
        let index = match self.name_envs.last() {
            Some(last) if **last == env => self.name_envs.len() - 1,
            _ => {
                self.name_envs.push(Arc::new(env));
                self.name_envs.len() - 1
            }
        };
        self.node_envs.insert(id, index);
    }

    /// Where the node at `id` is written, if it may bind an expression built
    /// while binding it, see `NameEnv`.
    pub(super) fn name_env(&self, id: CoreExprId) -> Option<&Arc<NameEnv>> {
        self.node_envs.get(&id).map(|index| &self.name_envs[*index])
    }

    /// Resolve the window of the node at `id` if it is a window function. A
    /// named window is lowered where it is referred to before names are
    /// resolved, see `CoreExprArena::lower_window_references`.
    fn resolve_window(&mut self, resolver: &mut Resolver<'_>, id: CoreExprId) {
        let exprs = match self.get(id) {
            CoreExpr::AggregateWindowFunction { window, .. }
            | CoreExpr::GeneralWindowFunction { window, .. } => window_exprs(&window.window),
            CoreExpr::CountAllWindowFunction { window, .. } => window_exprs(window),
            _ => return,
        };
        for expr in exprs {
            self.resolve_node(resolver, expr);
        }
    }
}

/// The error for `column` in the body of a definition, which is no
/// parameter of it.
fn undefined_name(column: &ColumnRef, span: databend_common_ast::Span) -> ErrorCode {
    ErrorCode::SemanticError(format!("column {column} doesn't exist")).set_span(span)
}

fn ambiguous_script_var_ref(name: &ScopedScriptVarRef<'_, '_>) -> ErrorCode {
    let column = name.column;
    match name.table {
        None => ErrorCode::SemanticError(format!(
            "`{column}` is ambiguous in a subquery: use `:{column}` for the script variable, \
             or qualify the column with its table name"
        ))
        .set_span(column.span),
        Some(table) => ErrorCode::SemanticError(format!(
            "`{table}.{column}` is ambiguous in a subquery: assign `{table}.{column}` to a \
             variable and use it as `:var`, or use a table alias other than `{table}`"
        ))
        .set_span(merge_span(table.span, column.span)),
    }
}

/// A script variable reference in the clause `scope` where it is resolved.
struct ScopedScriptVarRef<'s, 'c> {
    scope: &'s ClauseScope<'s>,
    /// The row variable of `r.col`, or `None` for a bare name.
    table: Option<&'c Identifier>,
    column: &'c Identifier,
    /// The value it stands for if SQL names nothing by it.
    value: Expr,
}

// Only a single projection without other clauses has no local names.
fn plain_select_expr(query: &Query) -> Option<&Expr> {
    let SetExpr::Select(select) = &query.body else {
        return None;
    };
    let plain = query.with.is_none()
        && query.order_by.is_empty()
        && query.limit.is_empty()
        && query.offset.is_none()
        && select.from.is_empty()
        && select.selection.is_none()
        && select.group_by.is_none()
        && select.having.is_none()
        && select.window_list.is_none()
        && select.qualify.is_none();
    match select.select_list.as_slice() {
        [SelectTarget::AliasedExpr { expr, alias: None }] if plain => Some(expr),
        _ => None,
    }
}

/// The expressions of a window specification written in place.
fn window_exprs(window: &CoreWindow<'_>) -> SmallVec<[CoreExprId; 4]> {
    match window {
        CoreWindow::WindowSpec(spec) => spec
            .partition_by
            .iter()
            .copied()
            .chain(spec.order_by.iter().map(|order| order.expr))
            .chain(spec.window_frame.iter().flat_map(|frame| frame.exprs()))
            .collect(),
        CoreWindow::WindowReference(_) | CoreWindow::Unresolved(_) => SmallVec::new(),
    }
}

impl<'s> Resolver<'s> {
    fn in_clause(scope: &'s ClauseScope<'s>) -> Self {
        Resolver {
            namespace: Namespace::Query(scope),
            name_resolution_ctx: scope.name_resolution_ctx,
            order: scope.order,
            aliases: scope.aliases,
            lambda_params: scope.lambda_params.clone(),
            in_udf_arguments: false,
            implicit: None,
        }
    }

    /// `column` as a script variable reference. Definition bodies have none.
    fn script_var_ref<'c>(&self, column: &'c ColumnRef) -> Option<ScopedScriptVarRef<'s, 'c>> {
        let Namespace::Query(scope) = self.namespace else {
            return None;
        };
        let ColumnRef {
            database: None,
            table,
            column: ColumnID::Name(ident),
        } = column
        else {
            return None;
        };
        let value = scope
            .input
            .definition_scope
            .script_var_ref(table.as_ref(), ident)?
            .clone();
        Some(ScopedScriptVarRef {
            scope,
            table: table.as_ref(),
            column: ident,
            value,
        })
    }

    /// Like `resolve_reference`, but `None` if `name` refers to nothing.
    fn try_resolve_script_var_ref(
        &self,
        name: &ScopedScriptVarRef<'s, '_>,
    ) -> Result<Option<ResolvedRef>> {
        let names = self.name_resolution_ctx;
        let table = name
            .table
            .map(|table| normalize_identifier(table, names).name);
        let column = normalize_identifier(name.column, names);
        if table.is_none()
            && let Some(param) = self.lambda_param(&column.name)
        {
            return Ok(Some(ResolvedRef::LambdaParam(param)));
        }
        name.scope.input.try_resolve_name_in(
            self.order,
            None,
            table.as_deref(),
            &column,
            self.aliases,
            names,
        )
    }

    /// What `column` refers to where the resolver is. An unqualified name
    /// is a lambda parameter before it is anything else; other names come
    /// from the namespace of the resolver.
    fn resolve_reference(&mut self, column: &ColumnRef) -> Result<ResolvedRef> {
        let names = self.name_resolution_ctx;
        let ColumnRef {
            database,
            table,
            column: ident,
        } = column;
        let database = database
            .as_ref()
            .map(|ident| normalize_identifier(ident, names).name);
        let table = table
            .as_ref()
            .map(|ident| normalize_identifier(ident, names).name);
        let unqualified = database.is_none() && table.is_none();
        match ident {
            ColumnID::Name(ident) => {
                let name = normalize_identifier(ident, names);
                if unqualified && let Some(param) = self.lambda_param(&name.name) {
                    return Ok(ResolvedRef::LambdaParam(param));
                }
                match self.namespace {
                    Namespace::Query(scope) => scope.input.resolve_name_in(
                        self.order,
                        database.as_deref(),
                        table.as_deref(),
                        &name,
                        self.aliases,
                        names,
                    ),
                    Namespace::Definition(params) => {
                        let compatible = self.implicit.is_some();
                        if let Some(position) = params
                            .iter()
                            .position(|param| (unqualified || compatible) && *param == name.name)
                        {
                            return Ok(ResolvedRef::Parameter(ParamId::new(position)));
                        }
                        self.implicit
                            .as_mut()
                            .and_then(|implicit| implicit.position(column, ident))
                            .map(|position| {
                                ResolvedRef::Parameter(ParamId::new(params.len() + position))
                            })
                            .ok_or_else(|| undefined_name(column, ident.span))
                    }
                }
            }
            ColumnID::Position(pos) => match self.namespace {
                Namespace::Query(scope) => scope.input.search_column_position(
                    pos.span,
                    database.as_deref(),
                    table.as_deref(),
                    pos.pos,
                ),
                Namespace::Definition(_) => Err(undefined_name(column, pos.span)),
            },
        }
    }

    /// The parameter `name` of the innermost lambda around the resolver that
    /// has one.
    fn lambda_param(&self, name: &str) -> Option<LambdaParamId> {
        self.lambda_params
            .iter()
            .rev()
            .enumerate()
            .find_map(|(depth, params)| {
                let index = params.iter().position(|param| param == name)?;
                Some(LambdaParamId { depth, index })
            })
    }

    fn name_env(&self) -> NameEnv {
        NameEnv {
            order: self.order,
            aliases: self.aliases.visible(),
            lambda_params: self.lambda_params.clone(),
        }
    }

    fn with<T>(
        &mut self,
        order: NameOrder,
        aliases: AliasLookup<'s>,
        f: impl FnOnce(&mut Self) -> T,
    ) -> T {
        let order = std::mem::replace(&mut self.order, order);
        let aliases = std::mem::replace(&mut self.aliases, aliases);
        let result = f(self);
        self.aliases = aliases;
        self.order = order;
        result
    }

    /// Resolve the arguments of an aggregate function, see
    /// `NameOrder::in_aggregate_arguments`.
    fn in_aggregate_arguments<T>(&mut self, f: impl FnOnce(&mut Self) -> T) -> T {
        let order = self.order.in_aggregate_arguments();
        let aliases = self.aliases;
        self.with(order, aliases, f)
    }
}

#[cfg(test)]
mod tests {
    use databend_common_ast::parser::Dialect;
    use databend_common_ast::parser::parse_expr;
    use databend_common_ast::parser::tokenize_sql;

    use super::*;
    use crate::planner::semantic::AstPool;

    /// The lambda parameters that the column references of `sql`, a body of
    /// a definition with the parameter `p`, resolve to, by name as written.
    fn lambda_params_of(sql: &str) -> Vec<(String, Option<LambdaParamId>)> {
        let tokens = tokenize_sql(sql).unwrap();
        let expr = parse_expr(&tokens, Dialect::PostgreSQL).unwrap();
        let ast_pool = AstPool::new();
        let names = NameResolutionContext::default();
        let mut arena = CoreExprArena::new(&ast_pool, 0, &names);
        let root = arena.lower_ast_expr(&expr).unwrap();
        arena.resolve_definition(root, &["p".to_string()], None, Vec::new(), &names);
        let mut refs = arena
            .nodes
            .iter()
            .enumerate()
            .filter_map(|(index, node)| match node {
                CoreExpr::ColumnRef { column, .. } => Some((index, column.to_string())),
                _ => None,
            })
            .map(|(index, name)| {
                let param = match arena.resolved_ref(CoreExprId { index }) {
                    Some(Ok(ResolvedRef::LambdaParam(param))) => Some(*param),
                    _ => None,
                };
                (name, param)
            })
            .collect::<Vec<_>>();
        refs.sort_by(|a, b| a.0.cmp(&b.0));
        refs
    }

    fn param(depth: usize, index: usize) -> Option<LambdaParamId> {
        Some(LambdaParamId { depth, index })
    }

    #[test]
    fn lambda_params_resolve_to_their_positions() {
        // Counted out from the innermost lambda.
        assert_eq!(
            lambda_params_of("array_transform(p, x -> array_transform(p, y -> x + y))"),
            vec![
                ("p".to_string(), None),
                ("p".to_string(), None),
                ("x".to_string(), param(1, 0)),
                ("y".to_string(), param(0, 0)),
            ]
        );
        // The position in the parameter list.
        assert_eq!(lambda_params_of("map_filter(p, (k, v) -> v > k)"), vec![
            ("k".to_string(), param(0, 0)),
            ("p".to_string(), None),
            ("v".to_string(), param(0, 1)),
        ]);
        // An inner parameter shadows an outer one of the same name.
        assert_eq!(
            lambda_params_of("array_transform(p, x -> array_transform(p, x -> x))"),
            vec![
                ("p".to_string(), None),
                ("p".to_string(), None),
                ("x".to_string(), param(0, 0)),
            ]
        );
    }
}
