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

//! The keys of a grouped SELECT by how they are written.
//!
//! The identity of a node is a tag and the identities of its children, with
//! names resolved to symbols; nothing is bound. The subtrees of the keys of a
//! SELECT are its parts, and after the aggregate a node is the key whose part
//! it is. Tags hold no arena node, so the nodes of subqueries, in arenas of
//! their own, match the parts too.
//!
//! The domain is columns, literals, calls but `grouping()`, casts, tuples,
//! arrays, maps, accesses with literal paths, IN lists and special functions
//! that do not depend on the session. Ordinary keys also have set-returning,
//! lambda, async, user-defined and session functions, and functions with
//! parameters; a lambda parameter is identified by its position. An ordinary
//! key out of the domain is only matched where its SELECT item is named. A
//! key of grouping sets out of it is rejected, but for subqueries in a SELECT
//! item that GROUP BY names by position or alias: the item reads the key
//! output itself, and nothing is matched to it.
//!
//! Details:
//! - `t.a + 1` is the key `a + 1`, `1 + a` is not, and `get(j, 'x')`, an
//!   ordinary call, is not `j['x']`.
//! - Keys are registered as GROUP BY binds them, so `a + 2` and
//!   `a + (1 + 1)` are two parts of one key.
//! - Lowering merges literal paths into one node, so `j['x']['y']` and
//!   `j:x:y` are one node and hold no node `j['x']`. An access over an alias
//!   of an access is merged too: `k['y']` with `SELECT j['x'] AS k` is
//!   `j['x']['y']`. Such an access reads the longest key that is a prefix of
//!   its paths and takes the rest from it.
//! - A SELECT alias expands to the expression of its item, whose names
//!   resolve as in the SELECT list, as in Snowflake: `k + 1` is the key
//!   `a + 1` with `SELECT a AS k`, however either is written. An alias of the
//!   column of its name, `a` or `a AS a`, is the column. Only the aliases of
//!   the SELECT of the keys expand.
//! - A part without columns is no key of an enclosing SELECT.

use std::collections::HashMap;
use std::collections::VecDeque;

use databend_common_ast::Span;
use databend_common_ast::ast::ColumnID;
use databend_common_ast::ast::ColumnRef;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::Literal;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Scalar;
use databend_common_expression::resolve_type_name;
use databend_common_expression::types::DataType;
use smallvec::SmallVec;
use smallvec::smallvec;

use super::super::CoreExpr;
use super::super::CoreExprArena;
use super::super::CoreExprId;
use super::super::TypeCheckAdapter;
use super::super::TypeChecker;
use super::super::async_functions::CoreAsyncFunction;
use super::super::lambda::LambdaBodyState;
use super::super::scalar_fold::BoundScalar;
use super::super::special_function::SpecialFunction;
use super::context_chain;
use crate::Symbol;
use crate::binder::AliasLookup;
use crate::binder::ExprContext;
use crate::binder::NameResolutionResult;
use crate::binder::SelectItemSource;
use crate::planner::semantic::normalize_identifier;
use crate::plans::BoundColumnRef;
use crate::plans::ScalarExpr;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum NodeTag {
    Column(Symbol),
    Literal(Scalar),
    Call(&'static str),
    /// The target type as the cast binds it, see `resolve_bound_cast`.
    Cast {
        is_try: bool,
        target_type: DataType,
    },
    Tuple,
    Array,
    Map(Vec<String>),
    MapAccess(Vec<String>),
    InList {
        not: bool,
    },
    Special(String),
    // Only ordinary keys have the nodes below, see `NodeTag::is_ordinary_only`.
    SetReturning(&'static str),
    /// The children are the arguments, then the body.
    Lambda {
        func_name: &'static str,
        params: usize,
    },
    /// A parameter of the lambda `depth` levels around, 0 for the innermost.
    LambdaParam {
        depth: usize,
        index: usize,
    },
    Async(String),
    Udf(String),
    ScalarFunction {
        func_name: &'static str,
        params: Vec<String>,
    },
    Session(&'static str),
}

impl NodeTag {
    /// The keys of grouping sets reject these nodes, see `key_binding.test`.
    fn is_ordinary_only(&self) -> bool {
        matches!(
            self,
            NodeTag::SetReturning(_)
                | NodeTag::Lambda { .. }
                | NodeTag::LambdaParam { .. }
                | NodeTag::Async(_)
                | NodeTag::Udf(_)
                | NodeTag::ScalarFunction { .. }
                | NodeTag::Session(_)
        )
    }
}

struct AliasReference {
    name: String,
    positions: SmallVec<[usize; 2]>,
}

fn map_access_paths(paths: &VecDeque<(Span, Literal)>) -> Vec<String> {
    paths.iter().map(|(_, path)| path.to_string()).collect()
}

pub(super) type PartId = u32;

type PartChildren = SmallVec<[PartId; 4]>;

/// An access as the part of its base and its paths, merged as lowering
/// merges written paths; no paths for any other node. The access need not be
/// a part.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct AccessPath {
    base: PartId,
    paths: Vec<String>,
}

impl AccessPath {
    fn node(base: PartId) -> Self {
        Self {
            base,
            paths: vec![],
        }
    }
}

/// By position of the SELECT item.
#[derive(Default)]
pub(super) struct ItemMemo {
    /// Looked up, see `item_access_path`.
    paths: HashMap<usize, Option<AccessPath>>,
    /// Inserted, see `insert_item_parts`.
    parts: HashMap<usize, PartId>,
    /// See `item_subqueries_out_of_domain`.
    subqueries: HashMap<usize, Option<bool>>,
    /// See `select_item_key`.
    keys: HashMap<usize, Option<usize>>,
}

/// Several parts may be one key, e.g. `1 + 1` and `2`.
#[derive(Clone, Debug, Default)]
pub struct GroupingKeyIdentities {
    parts: HashMap<(NodeTag, PartChildren), PartId>,
    /// By part.
    column_free: Vec<bool>,
    /// The parts that are accesses.
    accesses: HashMap<PartId, AccessPath>,
    /// Part to position in the group items.
    keys: HashMap<PartId, usize>,
    /// SELECT item named by GROUP BY to position in the group items.
    item_keys: HashMap<usize, usize>,
    /// Whether the keys are ordinary, which allows the nodes of
    /// `NodeTag::is_ordinary_only`.
    ordinary: bool,
}

impl GroupingKeyIdentities {
    pub(crate) fn ordinary() -> Self {
        Self {
            ordinary: true,
            ..Default::default()
        }
    }

    fn get(&self, node: &(NodeTag, PartChildren)) -> Option<PartId> {
        self.parts.get(node).copied()
    }

    fn insert(&mut self, node: (NodeTag, PartChildren)) -> PartId {
        let node = self.merge_access(node);
        if let Some(part) = self.get(&node) {
            return part;
        }
        let part = self.column_free.len() as PartId;
        let column_free = !matches!(node.0, NodeTag::Column(_))
            && node.1.iter().all(|child| self.column_free[*child as usize]);
        self.column_free.push(column_free);
        if let (NodeTag::MapAccess(paths), [base]) = (&node.0, node.1.as_slice()) {
            self.accesses.insert(part, AccessPath {
                base: *base,
                paths: paths.clone(),
            });
        }
        self.parts.insert(node, part);
        part
    }

    /// An access over an access, which an alias may be, is one access.
    fn merge_access(&self, node: (NodeTag, PartChildren)) -> (NodeTag, PartChildren) {
        if let (NodeTag::MapAccess(paths), [child]) = (&node.0, node.1.as_slice())
            && let Some(inner) = self.accesses.get(child)
        {
            let paths = inner.paths.iter().chain(paths).cloned().collect();
            return (NodeTag::MapAccess(paths), smallvec![inner.base]);
        }
        node
    }

    fn access_part(&self, base: PartId, paths: &[String]) -> Option<PartId> {
        self.get(&(NodeTag::MapAccess(paths.to_vec()), smallvec![base]))
    }

    fn path_part(&self, path: &AccessPath) -> Option<PartId> {
        match path.paths.is_empty() {
            true => Some(path.base),
            false => self.access_part(path.base, &path.paths),
        }
    }

    fn insert_key(&mut self, part: PartId, key: usize) {
        self.keys.entry(part).or_insert(key);
    }

    fn key(&self, part: PartId) -> Option<usize> {
        self.keys.get(&part).copied()
    }

    fn insert_item_key(&mut self, position: usize, key: usize) {
        self.item_keys.entry(position).or_insert(key);
    }

    fn item_key(&self, position: usize) -> Option<usize> {
        self.item_keys.get(&position).copied()
    }

    pub(crate) fn column_key(&self, column: Symbol) -> Option<usize> {
        let part = self.get(&(NodeTag::Column(column), smallvec![]))?;
        self.key(part)
    }
}

/// What identifies an async function besides its arguments.
fn async_function_tag(function: &CoreAsyncFunction<'_>) -> String {
    match function {
        CoreAsyncFunction::NextVal { sequence } => format!("nextval/{sequence}"),
        CoreAsyncFunction::DictGet(function) => format!("dict_get/{}", function.dictionary),
        CoreAsyncFunction::ReadFile(function) => {
            format!("read_file/{}", function.stage.is_some())
        }
        CoreAsyncFunction::Sleep(_) => "sleep".to_string(),
    }
}

fn special_function_tag(function: &SpecialFunction) -> NodeTag {
    NodeTag::Special(match function {
        SpecialFunction::Coalesce { .. } => "coalesce".to_string(),
        SpecialFunction::Decode { .. } => "decode".to_string(),
        SpecialFunction::ArraySort {
            sort_order,
            nulls_order,
            ..
        } => format!(
            "array_sort/{}/{}",
            sort_order.is_some(),
            nulls_order.is_some()
        ),
        SpecialFunction::ArrayAggregate { .. } => "array_aggregate".to_string(),
        SpecialFunction::CastToVariant {
            func_name, is_try, ..
        } => format!("{func_name}/{is_try}"),
        SpecialFunction::GreatestOrLeast {
            func_name,
            ignore_nulls,
            ..
        } => format!("{func_name}/{ignore_nulls}"),
        SpecialFunction::DecodeString { func_name, .. }
        | SpecialFunction::Scalar { func_name, .. } => func_name.to_string(),
        SpecialFunction::Namespace(function) => return NodeTag::Session(function.name()),
        SpecialFunction::Session(function) => return NodeTag::Session(function.name()),
        SpecialFunction::Auth(function) => return NodeTag::Session(function.name()),
        SpecialFunction::IsRoleInSession { .. } => return NodeTag::Session("is_role_in_session"),
        SpecialFunction::Timezone => return NodeTag::Session("timezone"),
        SpecialFunction::LastQueryId { .. } => return NodeTag::Session("last_query_id"),
        SpecialFunction::GetVariable { .. } => return NodeTag::Session("getvariable"),
    })
}

fn describe_out_of_domain(expr: &CoreExpr<'_>) -> String {
    match expr {
        CoreExpr::ColumnRef { column, .. } => format!("the column {column}"),
        CoreExpr::Call { func_name, .. } => format!("{func_name}()"),
        CoreExpr::SetReturningFunction { func_name, .. } => {
            format!("set-returning function {func_name}")
        }
        CoreExpr::LambdaFunction { func_name, .. } => format!("lambda function {func_name}"),
        CoreExpr::UdfCall { name, .. } => format!("user-defined function {name}"),
        CoreExpr::ScalarFunction { func_name, .. } => {
            format!("function {func_name} with parameters")
        }
        CoreExpr::AsyncFunction { function, .. } => {
            let name = match function {
                CoreAsyncFunction::NextVal { .. } => "nextval",
                CoreAsyncFunction::DictGet(_) => "dict_get",
                CoreAsyncFunction::ReadFile(_) => "read_file",
                CoreAsyncFunction::Sleep(_) => "sleep",
            };
            format!("async function {name}")
        }
        CoreExpr::SpecialFunction { .. } => "a function that depends on the session".to_string(),
        CoreExpr::SearchFunction { .. } => "a search function".to_string(),
        CoreExpr::Subquery { .. } => "a subquery".to_string(),
        CoreExpr::StageLocation { .. } => "a stage location".to_string(),
        CoreExpr::AggregateFunction { .. } => "an aggregate function".to_string(),
        CoreExpr::AggregateWindowFunction { .. }
        | CoreExpr::CountAllWindowFunction { .. }
        | CoreExpr::GeneralWindowFunction { .. } => "a window function".to_string(),
        CoreExpr::Literal { .. }
        | CoreExpr::Array { .. }
        | CoreExpr::Map { .. }
        | CoreExpr::Tuple { .. }
        | CoreExpr::MapAccess { .. }
        | CoreExpr::InList { .. }
        | CoreExpr::Cast { .. } => "an expression".to_string(),
    }
}

fn node_span(expr: &CoreExpr<'_>) -> Span {
    match expr {
        CoreExpr::ColumnRef { span, .. }
        | CoreExpr::Literal { span, .. }
        | CoreExpr::Call { span, .. }
        | CoreExpr::Cast { span, .. }
        | CoreExpr::Tuple { span, .. }
        | CoreExpr::Array { span, .. }
        | CoreExpr::Map { span, .. }
        | CoreExpr::MapAccess { span, .. }
        | CoreExpr::InList { span, .. }
        | CoreExpr::SpecialFunction { span, .. }
        | CoreExpr::SetReturningFunction { span, .. }
        | CoreExpr::LambdaFunction { span, .. }
        | CoreExpr::UdfCall { span, .. }
        | CoreExpr::ScalarFunction { span, .. }
        | CoreExpr::AsyncFunction { span, .. }
        | CoreExpr::SearchFunction { span, .. }
        | CoreExpr::Subquery { span, .. }
        | CoreExpr::StageLocation { span, .. }
        | CoreExpr::AggregateFunction { span, .. }
        | CoreExpr::AggregateWindowFunction { span, .. }
        | CoreExpr::CountAllWindowFunction { span, .. }
        | CoreExpr::GeneralWindowFunction { span, .. } => *span,
    }
}

impl<A> TypeChecker<'_, A>
where A: TypeCheckAdapter
{
    /// `None` out of the domain.
    fn identity_node(
        &self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
    ) -> Option<(NodeTag, SmallVec<[CoreExprId; 4]>)> {
        Some(match arena.get(id) {
            CoreExpr::ColumnRef { column, .. } => match self.identity_lambda_param(column) {
                Some(param) => (param, smallvec![]),
                None => (NodeTag::Column(self.identity_column(column)?), smallvec![]),
            },
            CoreExpr::Literal { value, .. } => (NodeTag::Literal(value.clone()), smallvec![]),
            CoreExpr::Call {
                func_name, args, ..
            } => {
                if func_name.eq_ignore_ascii_case("grouping") {
                    return None;
                }
                (NodeTag::Call(func_name), args.clone())
            }
            CoreExpr::Cast {
                is_try,
                expr,
                target_type,
                ..
            } => (
                NodeTag::Cast {
                    is_try: *is_try,
                    target_type: DataType::from(&resolve_type_name(target_type, true).ok()?),
                },
                smallvec![*expr],
            ),
            CoreExpr::Tuple { exprs, .. } => (NodeTag::Tuple, exprs.clone()),
            CoreExpr::Array { exprs, .. } => (NodeTag::Array, exprs.clone()),
            CoreExpr::Map { kvs, .. } => (
                NodeTag::Map(kvs.iter().map(|(key, _)| key.to_string()).collect()),
                kvs.iter().map(|(_, value)| *value).collect(),
            ),
            CoreExpr::MapAccess { expr, paths, .. } => {
                (NodeTag::MapAccess(map_access_paths(paths)), smallvec![
                    *expr
                ])
            }
            CoreExpr::InList {
                expr, list, not, ..
            } => (
                NodeTag::InList { not: *not },
                std::iter::once(*expr).chain(list.iter().copied()).collect(),
            ),
            CoreExpr::SpecialFunction { function, .. } => (
                special_function_tag(function),
                function.args().into_iter().collect(),
            ),
            CoreExpr::SetReturningFunction {
                func_name, args, ..
            } => (NodeTag::SetReturning(func_name), args.clone()),
            CoreExpr::LambdaFunction {
                func_name,
                args,
                lambda_params,
                lambda_expr,
                ..
            } => (
                NodeTag::Lambda {
                    func_name,
                    params: lambda_params.len(),
                },
                args.iter().copied().chain([*lambda_expr]).collect(),
            ),
            CoreExpr::AsyncFunction { function, .. } => (
                NodeTag::Async(async_function_tag(function)),
                function.args().into_iter().collect(),
            ),
            CoreExpr::UdfCall {
                name,
                args,
                filter: None,
                has_window: false,
                ..
            } => (
                NodeTag::Udf(normalize_identifier(name, self.name_resolution_ctx).name),
                args.iter().map(|(_, arg)| *arg).collect(),
            ),
            CoreExpr::ScalarFunction {
                func_name,
                params,
                args,
                ..
            } => (
                NodeTag::ScalarFunction {
                    func_name,
                    params: params.iter().map(|(name, _)| name.clone()).collect(),
                },
                params
                    .iter()
                    .map(|(_, param)| *param)
                    .chain(args.iter().copied())
                    .collect(),
            ),
            _ => return None,
        })
    }

    /// The body of a lambda node, and its parameters, which the identity of
    /// the body refers to by position, see `NodeTag::LambdaParam`.
    fn lambda_body(arena: &CoreExprArena<'_>, id: CoreExprId) -> Option<(CoreExprId, Vec<String>)> {
        match arena.get(id) {
            CoreExpr::LambdaFunction {
                lambda_params,
                lambda_expr,
                ..
            } => Some((*lambda_expr, lambda_params.clone())),
            _ => None,
        }
    }

    /// Run `f` on `child` of the node `id`, with the parameters in scope if
    /// it is the body of a lambda, whose names resolve as `LambdaBodyState`.
    fn with_identity_child<T>(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
        child: CoreExprId,
        f: impl FnOnce(&mut Self) -> T,
    ) -> T {
        let Some((_, params)) = Self::lambda_body(arena, id).filter(|(body, _)| *body == child)
        else {
            return f(self);
        };
        let state = LambdaBodyState::enter(self);
        self.grouping_key.identity_lambda_params.push(params);
        let result = f(self);
        self.grouping_key.identity_lambda_params.pop();
        state.leave(self);
        result
    }

    fn identity_lambda_param(&self, column: &ColumnRef) -> Option<NodeTag> {
        let name = self.unqualified_name(column)?;
        self.grouping_key
            .identity_lambda_params
            .iter()
            .rev()
            .enumerate()
            .find_map(|(depth, params)| {
                let index = params.iter().position(|param| *param == name)?;
                Some(NodeTag::LambdaParam { depth, index })
            })
    }

    /// Other aliases are expanded before, see `alias_reference`. A computed
    /// column is identified by its symbol, not its expression.
    fn identity_column(&self, column: &ColumnRef) -> Option<Symbol> {
        if self.is_lambda_param_ref(column) {
            return None;
        }
        match self.resolve_column_name(column).ok()? {
            NameResolutionResult::Column(binding) => Some(binding.index),
            NameResolutionResult::Alias { index, .. } => self.same_name_column(index),
            NameResolutionResult::SelectItems { positions, .. } => {
                let mut columns = positions
                    .iter()
                    .map(|position| self.same_name_column(*position));
                let first = columns.next()??;
                columns.all(|column| column == Some(first)).then_some(first)
            }
            NameResolutionResult::InternalColumn(_) => None,
        }
    }

    /// `a` or `a AS a`. A cast over the column, which takes its name too, is
    /// not.
    fn is_same_name_column_item(&self, position: usize) -> bool {
        let Some(items) = &self.select_items else {
            return false;
        };
        let item = items.exprs().item(position);
        match &item.source {
            SelectItemSource::Expr {
                expr:
                    Expr::ColumnRef {
                        column:
                            ColumnRef {
                                column: ColumnID::Name(ident),
                                ..
                            },
                        ..
                    },
                ..
            } => normalize_identifier(ident, self.name_resolution_ctx).name == item.alias,
            // A column that `*` expands to.
            SelectItemSource::Star {
                scalar: ScalarExpr::BoundColumnRef(column),
                ..
            } => column.column.column_name == item.alias,
            SelectItemSource::Expr { .. } | SelectItemSource::Star { .. } => false,
        }
    }

    fn same_name_column(&self, position: usize) -> Option<Symbol> {
        if !self.is_same_name_column_item(position) {
            return None;
        }
        match &self.select_items.as_ref()?.exprs().item(position).source {
            SelectItemSource::Star { column, .. } => Some(*column),
            SelectItemSource::Expr {
                expr:
                    Expr::ColumnRef {
                        column:
                            ColumnRef {
                                database,
                                table,
                                column: ColumnID::Name(ident),
                            },
                        ..
                    },
                ..
            } => {
                let normalize = |ident| normalize_identifier(ident, self.name_resolution_ctx).name;
                let database = database.as_ref().map(normalize);
                let table = table.as_ref().map(normalize);
                let ident = normalize_identifier(ident, self.name_resolution_ctx);
                match self
                    .bind_context
                    .resolve_name(
                        database.as_deref(),
                        table.as_deref(),
                        &ident,
                        AliasLookup::all(&[]),
                        self.name_resolution_ctx,
                    )
                    .ok()?
                {
                    NameResolutionResult::Column(binding) => Some(binding.index),
                    _ => None,
                }
            }
            SelectItemSource::Expr { .. } => None,
        }
    }

    fn alias_reference(&self, arena: &CoreExprArena<'_>, id: CoreExprId) -> Option<AliasReference> {
        let CoreExpr::ColumnRef { column, .. } = arena.get(id) else {
            return None;
        };
        if self.is_lambda_param_ref(column) || self.identity_lambda_param(column).is_some() {
            return None;
        }
        let (name, positions) = match self.resolve_column_name(column).ok()? {
            NameResolutionResult::Alias { alias, index, .. } => (alias, smallvec![index]),
            NameResolutionResult::SelectItems { alias, positions } => (alias, positions.into()),
            NameResolutionResult::Column(_) | NameResolutionResult::InternalColumn(_) => {
                return None;
            }
        };
        let same_name_column = positions
            .iter()
            .all(|position| self.is_same_name_column_item(*position));
        (!same_name_column).then_some(AliasReference { name, positions })
    }

    /// The names of the item as in the SELECT list: an input column first, then
    /// an alias of an item before it, whichever clause refers to the item.
    fn with_select_item_names<T>(&mut self, position: usize, f: impl FnOnce(&mut Self) -> T) -> T {
        let Some(lookup) = self
            .select_items
            .as_ref()
            .map(|items| items.exprs().select_item_lookup(position))
        else {
            return f(self);
        };
        let aliases = std::mem::replace(&mut self.aliases, lookup);
        let expr_context = self
            .bind_context
            .replace_expr_context(ExprContext::SelectClause);
        let lambda_params = std::mem::take(&mut self.lambda_params);
        let identity_lambda_params = std::mem::take(&mut self.grouping_key.identity_lambda_params);
        let result = f(self);
        self.grouping_key.identity_lambda_params = identity_lambda_params;
        self.lambda_params = lambda_params;
        self.bind_context.expr_context = expr_context;
        self.aliases = aliases;
        result
    }

    /// Rejects the first node out of the domain, also in the item of an alias.
    #[recursive::recursive]
    fn insert_grouping_key_parts(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
        identities: &mut GroupingKeyIdentities,
    ) -> Result<PartId> {
        if let Some(alias) = self.alias_reference(arena, id) {
            return self.insert_alias_item_parts(arena, id, &alias, identities);
        }
        let Some((tag, children)) = self
            .identity_node(arena, id)
            .filter(|(tag, _)| identities.ordinary || !tag.is_ordinary_only())
        else {
            let expr = arena.get(id);
            return Err(ErrorCode::SemanticError(format!(
                "{} cannot be part of a key of grouping sets; compute the key in a subquery and group by its output",
                describe_out_of_domain(expr)
            ))
            .set_span(node_span(expr)));
        };
        let children = children
            .into_iter()
            .map(|child| {
                self.with_identity_child(arena, id, child, |this| {
                    this.insert_grouping_key_parts(arena, child, identities)
                })
            })
            .collect::<Result<PartChildren>>()?;
        Ok(identities.insert((tag, children)))
    }

    /// The items of an alias must be one part, as their forms must be equal
    /// to bind it, see `resolve_pre_aggregate_alias`.
    fn insert_alias_item_parts(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
        alias: &AliasReference,
        identities: &mut GroupingKeyIdentities,
    ) -> Result<PartId> {
        let mut result = None;
        for &position in &alias.positions {
            let part = self.insert_item_parts(position, identities)?;
            match result {
                Some(first) if first != part => {
                    return Err(ErrorCode::SemanticError(format!(
                        "column {} reference or alias is ambiguous, please use another alias name",
                        alias.name
                    ))
                    .set_span(node_span(arena.get(id))));
                }
                _ => result = Some(part),
            }
        }
        result.ok_or_else(|| {
            ErrorCode::Internal(format!("alias {} names no SELECT item", alias.name))
        })
    }

    /// Memoized, as an item may be named many times, e.g. in `k + k`.
    fn insert_item_parts(
        &mut self,
        position: usize,
        identities: &mut GroupingKeyIdentities,
    ) -> Result<PartId> {
        if let Some(part) = self.grouping_key_memo.items.parts.get(&position) {
            return Ok(*part);
        }
        let Some(items) = self.select_items.as_ref().map(|items| items.exprs()) else {
            return Err(ErrorCode::Internal("SELECT items are not available"));
        };
        let part = match &items.item(position).source {
            SelectItemSource::Expr { root, .. } => self
                .with_select_item_names(position, |this| {
                    this.insert_grouping_key_parts(items.arena(), *root, identities)
                })?,
            SelectItemSource::Star { column, .. } => {
                identities.insert((NodeTag::Column(*column), smallvec![]))
            }
        };
        self.grouping_key_memo.items.parts.insert(position, part);
        Ok(part)
    }

    pub(crate) fn add_key_identity(
        &mut self,
        arena: &CoreExprArena<'_>,
        root: CoreExprId,
        key: usize,
        identities: &mut GroupingKeyIdentities,
    ) -> Result<()> {
        let part = self.insert_grouping_key_parts(arena, root, identities)?;
        identities.insert_key(part, key);
        Ok(())
    }

    /// The item reads the key output without being matched, see
    /// `Binder::bind_select_list`. So an item with subqueries is a key too,
    /// with no parts: the subquery is evaluated once, and written again
    /// elsewhere it is no key.
    pub(crate) fn add_item_key_identity(
        &mut self,
        position: usize,
        key: usize,
        identities: &mut GroupingKeyIdentities,
    ) -> Result<()> {
        identities.insert_item_key(position, key);
        if self.item_subqueries_out_of_domain(position) == Some(true) {
            return Ok(());
        }
        let part = self.insert_item_parts(position, identities)?;
        identities.insert_key(part, key);
        Ok(())
    }

    /// `Some(true)` if the nodes out of the domain, also in the items of
    /// aliases, are subqueries and there is one, `None` if one is no subquery.
    #[recursive::recursive]
    fn subqueries_out_of_domain(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
    ) -> Option<bool> {
        if let Some(alias) = self.alias_reference(arena, id) {
            let mut found = false;
            for &position in &alias.positions {
                found |= self.item_subqueries_out_of_domain(position)?;
            }
            return Some(found);
        }
        match self.identity_node(arena, id) {
            Some((_, children)) => {
                let mut found = false;
                for child in children {
                    found |= self.with_identity_child(arena, id, child, |this| {
                        this.subqueries_out_of_domain(arena, child)
                    })?;
                }
                Some(found)
            }
            None => matches!(arena.get(id), CoreExpr::Subquery { .. }).then_some(true),
        }
    }

    /// Memoized, as `insert_item_parts`.
    fn item_subqueries_out_of_domain(&mut self, position: usize) -> Option<bool> {
        if let Some(found) = self.grouping_key_memo.items.subqueries.get(&position) {
            return *found;
        }
        let items = self.select_items.as_ref()?.exprs();
        let found = match &items.item(position).source {
            SelectItemSource::Expr { root, .. } => self.with_select_item_names(position, |this| {
                this.subqueries_out_of_domain(items.arena(), *root)
            }),
            SelectItemSource::Star { .. } => Some(false),
        };
        self.grouping_key_memo
            .items
            .subqueries
            .insert(position, found);
        found
    }

    /// Only aliases at scope 0 expand. Only a node of the arena being bound may
    /// be memoized, as the memo is keyed by node index.
    #[recursive::recursive]
    fn grouping_key_part(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
        identities: &GroupingKeyIdentities,
        scope: usize,
        memo: bool,
    ) -> Option<PartId> {
        // In a lambda body, the identity of a node depends on the lambdas
        // around it.
        let memo = memo && self.grouping_key.identity_lambda_params.is_empty();
        if memo && let Some(part) = self.grouping_key_memo.parts.get(&(id.index, scope)) {
            return *part;
        }
        let alias = match scope {
            0 => self.alias_reference(arena, id),
            _ => None,
        };
        let part = match alias {
            Some(alias) => self
                .alias_access_path(&alias, identities)
                .and_then(|path| identities.path_part(&path)),
            None if matches!(arena.get(id), CoreExpr::MapAccess { .. }) => self
                .access_path(arena, id, identities, scope, memo)
                .and_then(|path| identities.path_part(&path)),
            None => self.identity_node(arena, id).and_then(|(tag, children)| {
                let children = children
                    .into_iter()
                    .map(|child| {
                        self.with_identity_child(arena, id, child, |this| {
                            this.grouping_key_part(arena, child, identities, scope, memo)
                        })
                    })
                    .collect::<Option<PartChildren>>()?;
                identities.get(&(tag, children))
            }),
        };
        if memo {
            self.grouping_key_memo.parts.insert((id.index, scope), part);
        }
        part
    }

    /// The base of an access need be a part, but not the access, as lowering
    /// holds no node for a prefix of written paths.
    #[recursive::recursive]
    fn access_path(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
        identities: &GroupingKeyIdentities,
        scope: usize,
        memo: bool,
    ) -> Option<AccessPath> {
        if scope == 0
            && let Some(alias) = self.alias_reference(arena, id)
        {
            return self.alias_access_path(&alias, identities);
        }
        match arena.get(id) {
            CoreExpr::MapAccess { expr, paths, .. } => {
                let mut path = self.access_path(arena, *expr, identities, scope, memo)?;
                path.paths.extend(map_access_paths(paths));
                Some(path)
            }
            _ => self
                .grouping_key_part(arena, id, identities, scope, memo)
                .map(AccessPath::node),
        }
    }

    fn alias_access_path(
        &mut self,
        alias: &AliasReference,
        identities: &GroupingKeyIdentities,
    ) -> Option<AccessPath> {
        let mut result: Option<AccessPath> = None;
        for &position in &alias.positions {
            let path = self.item_access_path(position, identities)?;
            if result.as_ref().is_some_and(|first| *first != path) {
                return None;
            }
            result = Some(path);
        }
        result
    }

    /// Memoized by position, as the item is not in the arena being bound.
    fn item_access_path(
        &mut self,
        position: usize,
        identities: &GroupingKeyIdentities,
    ) -> Option<AccessPath> {
        if let Some(path) = self.grouping_key_memo.items.paths.get(&position) {
            return path.clone();
        }
        let items = self.select_items.as_ref()?.exprs();
        let path = match &items.item(position).source {
            SelectItemSource::Expr { root, .. } => self.with_select_item_names(position, |this| {
                this.access_path(items.arena(), *root, identities, 0, false)
            }),
            SelectItemSource::Star { column, .. } => identities
                .get(&(NodeTag::Column(*column), smallvec![]))
                .map(AccessPath::node),
        };
        self.grouping_key_memo
            .items
            .paths
            .insert(position, path.clone());
        path
    }

    fn select_item_part(
        &mut self,
        position: usize,
        identities: &GroupingKeyIdentities,
    ) -> Option<PartId> {
        let path = self.item_access_path(position, identities)?;
        identities.path_part(&path)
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
                    Some(identities) => self.grouping_argument_key(arena, *arg, identities)?,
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

    /// A bare alias is the key its items are, which may be an item key with
    /// no parts.
    fn grouping_argument_key(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
        identities: &GroupingKeyIdentities,
    ) -> Result<Option<usize>> {
        if arena.bare_name(id).is_some()
            && let CoreExpr::ColumnRef { column, .. } = arena.get(id)
        {
            let positions = match self.resolve_column_name(column)? {
                NameResolutionResult::Alias { index, .. } => vec![index],
                NameResolutionResult::SelectItems { positions, .. } => positions,
                NameResolutionResult::Column(_) | NameResolutionResult::InternalColumn(_) => {
                    vec![]
                }
            };
            if !positions.is_empty() {
                return Ok(self.select_items_key(&positions, identities));
            }
        }
        Ok(self
            .grouping_key_part(arena, id, identities, 0, true)
            .and_then(|part| identities.key(part)))
    }

    /// The key of the items an alias names, if they are one.
    fn select_items_key(
        &mut self,
        positions: &[usize],
        identities: &GroupingKeyIdentities,
    ) -> Option<usize> {
        let mut result = None;
        for &position in positions {
            let key = self.select_item_key(position, identities)?;
            if result.is_some_and(|first| first != key) {
                return None;
            }
            result = Some(key);
        }
        result
    }

    /// The key an item reads: an item key, the key of the items its bare
    /// alias names, whose value it has, or the key it is written as. An item
    /// key with subqueries has no parts, so `m` with `SELECT (SELECT 1) AS k,
    /// k AS m` is that key only through `k`. Memoized, as
    /// `insert_item_parts`.
    #[recursive::recursive]
    fn select_item_key(
        &mut self,
        position: usize,
        identities: &GroupingKeyIdentities,
    ) -> Option<usize> {
        if let Some(key) = identities.item_key(position) {
            return Some(key);
        }
        if let Some(key) = self.grouping_key_memo.items.keys.get(&position) {
            return *key;
        }
        let items = self.select_items.as_ref()?.exprs();
        let alias = match &items.item(position).source {
            SelectItemSource::Expr { root, .. } => self.with_select_item_names(position, |this| {
                this.alias_reference(items.arena(), *root)
            }),
            SelectItemSource::Star { .. } => None,
        };
        let key = match alias {
            Some(alias) => self.select_items_key(&alias.positions, identities),
            None => self
                .select_item_part(position, identities)
                .and_then(|part| identities.key(part)),
        };
        self.grouping_key_memo.items.keys.insert(position, key);
        key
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
            .grouping_key_part(arena, id, identities, scope, true)
            .filter(|part| scope == 0 || !identities.column_free[*part as usize]);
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
        let Some(path) = self.access_path(arena, id, identities, scope, true) else {
            return Ok(None);
        };
        let inner = path.paths.len() - paths.len();
        let key = (inner + 1..path.paths.len()).rev().find_map(|len| {
            let part = identities.access_part(path.base, &path.paths[..len])?;
            let key = identities
                .key(part)
                .filter(|_| scope == 0 || !identities.column_free[part as usize])?;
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
