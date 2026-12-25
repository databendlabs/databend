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
//!   the SELECT of the keys expand, see `item_column`.
//! - A part without columns is no key of an enclosing SELECT.

use std::collections::HashMap;
use std::collections::VecDeque;

use databend_common_ast::Span;
use databend_common_ast::ast::Literal;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::Scalar;
use databend_common_expression::resolve_type_name;
use databend_common_expression::types::DataType;
use smallvec::SmallVec;
use smallvec::smallvec;

use super::super::CoreExpr;
use super::super::CoreExprArena;
use super::super::CoreExprId;
use super::super::async_functions::CoreAsyncFunction;
use super::super::special_function::SpecialFunction;
use crate::IndexType;
use crate::NameResolutionContext;
use crate::Symbol;
use crate::binder::LambdaParamId;
use crate::binder::ResolvedRef;
use crate::binder::SelectClauseExprs;
use crate::binder::SelectItemSource;
use crate::planner::semantic::normalize_identifier;
use crate::plans::ScalarExpr;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum NodeTag {
    Column(Symbol),
    /// An internal column of a table, which has no symbol before binding
    /// adds it, see `ResolvedRef::InternalColumn`.
    InternalColumn(IndexType, ColumnId),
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
        params: usize,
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

/// The SELECT items, by position, that an alias to expand refers to.
struct AliasReference {
    positions: SmallVec<[usize; 2]>,
}

/// The name written at the column reference `id`, for diagnostics.
fn written_name(arena: &CoreExprArena<'_>, id: CoreExprId) -> String {
    match arena.get(id) {
        CoreExpr::ColumnRef { column, .. } => column.column.to_string(),
        _ => String::new(),
    }
}

fn map_access_paths(paths: &VecDeque<(Span, Literal)>) -> Vec<String> {
    paths.iter().map(|(_, path)| path.to_string()).collect()
}

type PartId = u32;

type PartChildren = SmallVec<[PartId; 4]>;

/// An access as the part of its base and its paths, merged as lowering
/// merges written paths; no paths for any other node. The access need not be
/// a part.
#[derive(Clone, Debug, PartialEq, Eq)]
struct AccessPath {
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

/// Lookups by position of the SELECT item.
#[derive(Default)]
struct ItemMemo {
    /// See `item_access_path`.
    paths: HashMap<usize, Option<AccessPath>>,
    /// See `select_item_key`.
    keys: HashMap<usize, Option<usize>>,
}

/// How a node reads the keys of a SELECT, see `IdentityContext::key_match`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum KeyMatch {
    /// The node is the key.
    Exact(usize),
    /// The node is an access whose first `consumed` paths of its own reach
    /// the key: it reads the key output and takes the rest of its paths from
    /// it.
    Prefix { key: usize, consumed: usize },
    /// The node is a part of a key, but neither a key nor an access over one.
    Part,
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
    fn get(&self, node: &(NodeTag, PartChildren)) -> Option<PartId> {
        self.parts.get(node).copied()
    }

    fn insert(&mut self, node: (NodeTag, PartChildren)) -> PartId {
        let node = self.merge_access(node);
        if let Some(part) = self.get(&node) {
            return part;
        }
        let part = self.column_free.len() as PartId;
        let column_free = !matches!(node.0, NodeTag::Column(_) | NodeTag::InternalColumn(..))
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

    /// The key that GROUP BY names the SELECT item at `position` as, by
    /// position or alias.
    pub(crate) fn item_key(&self, position: usize) -> Option<usize> {
        self.item_keys.get(&position).copied()
    }

    /// Whether the part has no columns, see the module documentation.
    fn is_column_free(&self, part: PartId) -> bool {
        self.column_free[part as usize]
    }

    /// Whether the part may be a key of the SELECT `scope` levels out: a
    /// part without columns is no key of an enclosing SELECT.
    fn is_key_in_scope(&self, part: PartId, scope: usize) -> bool {
        scope == 0 || !self.is_column_free(part)
    }

    pub(crate) fn column_key(&self, column: Symbol) -> Option<usize> {
        let part = self.get(&(NodeTag::Column(column), smallvec![]))?;
        self.key(part)
    }
}

/// What identifies an async function besides its arguments.
fn async_function_tag(function: &CoreAsyncFunction<'_>) -> String {
    match function {
        // TODO: The tag uses the sequence name as written; the display name of
        // the bound call, by which the async rewriter shares one value among
        // calls, uses it normalized. Since v1.2.968, before keys were matched
        // by how they are written, `nextval(S)` reads the value of `nextval(s)`,
        // but `nextval("s")`, which names the same sequence, is another call
        // with another value, in a key too. Decide whether a name written two
        // ways is one call.
        CoreAsyncFunction::NextVal { sequence } => format!("nextval/{sequence}"),
        CoreAsyncFunction::ReadFile(function) => {
            format!("read_file/{}", function.stage.is_some())
        }
        CoreAsyncFunction::GetPresignedUrl(function) => {
            format!("get_presigned_url/{}", function.expire.is_some())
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
                CoreAsyncFunction::ReadFile(_) => "read_file",
                CoreAsyncFunction::GetPresignedUrl(_) => "get_presigned_url",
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

pub(super) fn node_span(expr: &CoreExpr<'_>) -> Span {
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

/// The children of a node in the domain, see the module documentation, or
/// `None` for a node out of it. Whether a node is in the domain depends only
/// on how it is written. The body of a lambda is its last child, see
/// `is_lambda_body`.
pub(super) fn domain_children(expr: &CoreExpr<'_>) -> Option<SmallVec<[CoreExprId; 4]>> {
    Some(match expr {
        CoreExpr::ColumnRef { .. } | CoreExpr::Literal { .. } => smallvec![],
        CoreExpr::Call {
            func_name, args, ..
        } => {
            if func_name.eq_ignore_ascii_case("grouping") {
                return None;
            }
            args.clone()
        }
        CoreExpr::Cast { expr, .. } | CoreExpr::MapAccess { expr, .. } => smallvec![*expr],
        CoreExpr::Tuple { exprs, .. } | CoreExpr::Array { exprs, .. } => exprs.clone(),
        CoreExpr::Map { kvs, .. } => kvs.iter().map(|(_, value)| *value).collect(),
        CoreExpr::InList { expr, list, .. } => {
            std::iter::once(*expr).chain(list.iter().copied()).collect()
        }
        CoreExpr::SpecialFunction { function, .. } => function.args().into_iter().collect(),
        CoreExpr::SetReturningFunction { args, .. } => args.clone(),
        CoreExpr::LambdaFunction {
            args, lambda_expr, ..
        } => args.iter().copied().chain([*lambda_expr]).collect(),
        CoreExpr::AsyncFunction { function, .. } => function.args().into_iter().collect(),
        CoreExpr::UdfCall {
            args,
            filter: None,
            has_window: false,
            ..
        } => args.iter().map(|(_, arg)| *arg).collect(),
        CoreExpr::ScalarFunction { params, args, .. } => params
            .iter()
            .map(|(_, param)| *param)
            .chain(args.iter().copied())
            .collect(),
        CoreExpr::UdfCall { .. }
        | CoreExpr::SearchFunction { .. }
        | CoreExpr::Subquery { .. }
        | CoreExpr::StageLocation { .. }
        | CoreExpr::AggregateFunction { .. }
        | CoreExpr::AggregateWindowFunction { .. }
        | CoreExpr::CountAllWindowFunction { .. }
        | CoreExpr::GeneralWindowFunction { .. } => return None,
    })
}

/// Whether `child` of the node `id` is the body of a lambda, which sees its
/// parameters.
pub(super) fn is_lambda_body(arena: &CoreExprArena<'_>, id: CoreExprId, child: CoreExprId) -> bool {
    matches!(
        arena.get(id),
        CoreExpr::LambdaFunction { lambda_expr, .. } if *lambda_expr == child
    )
}

/// Whether the lambda parameter `param`, referred to under `lambda_depth`
/// lambdas of a subtree, is one of them, not one of a lambda around the
/// subtree.
pub(super) fn is_param_in_subtree(param: LambdaParamId, lambda_depth: usize) -> bool {
    param.depth < lambda_depth
}

/// What the identity of a node depends on besides the node, see the module
/// documentation: the SELECT items whose aliases expand, how the names of
/// user-defined functions are normalized, and the lambdas entered so far.
/// Nothing is bound.
pub(super) struct IdentityContext<'s, 'e> {
    items: Option<&'s SelectClauseExprs<'e>>,
    object_names: &'s NameResolutionContext,
    memo: &'s mut IdentityMemo,
    /// How many lambdas around the node whose identity is computed are in
    /// the node.
    lambda_depth: usize,
}

/// The lookups of `IdentityContext` memoized for one arena.
#[derive(Default)]
pub(super) struct IdentityMemo {
    /// By node and scope, see `grouping_key_part`.
    parts: HashMap<(usize, usize), Option<PartId>>,
    /// The SELECT items that aliases expand to, by position. An item is
    /// expanded once however often it is named.
    items: ItemMemo,
}

impl<'s, 'e> IdentityContext<'s, 'e> {
    /// `items` are the SELECT items whose aliases expand, the SELECT of the
    /// keys; `object_names` normalizes the names of user-defined functions,
    /// as the session does.
    pub(super) fn new(
        items: Option<&'s SelectClauseExprs<'e>>,
        object_names: &'s NameResolutionContext,
        memo: &'s mut IdentityMemo,
    ) -> Self {
        Self {
            items,
            object_names,
            memo,
            lambda_depth: 0,
        }
    }

    /// `None` out of the domain, or for a node in it without an identity.
    fn identity_node(
        &self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
    ) -> Option<(NodeTag, SmallVec<[CoreExprId; 4]>)> {
        let children = domain_children(arena.get(id))?;
        Some((self.identity_tag(arena, id)?, children))
    }

    /// The tag of a node in the domain, see `domain_children`. A column has
    /// none unless its name is resolved, see `identity_column`, and a cast
    /// none unless its target type is.
    fn identity_tag(&self, arena: &CoreExprArena<'_>, id: CoreExprId) -> Option<NodeTag> {
        Some(match arena.get(id) {
            CoreExpr::ColumnRef { .. } => self.identity_column(arena, id)?,
            CoreExpr::Literal { value, .. } => NodeTag::Literal(value.clone()),
            CoreExpr::Call { func_name, .. } => NodeTag::Call(func_name),
            CoreExpr::Cast {
                is_try,
                target_type,
                ..
            } => NodeTag::Cast {
                is_try: *is_try,
                target_type: DataType::from(&resolve_type_name(target_type, true).ok()?),
            },
            CoreExpr::Tuple { .. } => NodeTag::Tuple,
            CoreExpr::Array { .. } => NodeTag::Array,
            CoreExpr::Map { kvs, .. } => {
                NodeTag::Map(kvs.iter().map(|(key, _)| key.to_string()).collect())
            }
            CoreExpr::MapAccess { paths, .. } => NodeTag::MapAccess(map_access_paths(paths)),
            CoreExpr::InList { not, .. } => NodeTag::InList { not: *not },
            CoreExpr::SpecialFunction { function, .. } => special_function_tag(function),
            CoreExpr::SetReturningFunction { func_name, .. } => NodeTag::SetReturning(func_name),
            CoreExpr::LambdaFunction {
                func_name,
                lambda_params,
                ..
            } => NodeTag::Lambda {
                func_name,
                params: lambda_params.len(),
            },
            CoreExpr::AsyncFunction { function, .. } => {
                NodeTag::Async(async_function_tag(function))
            }
            CoreExpr::UdfCall { name, .. } => {
                NodeTag::Udf(normalize_identifier(name, self.object_names).name)
            }
            CoreExpr::ScalarFunction {
                func_name, params, ..
            } => NodeTag::ScalarFunction {
                func_name,
                params: params.len(),
            },
            _ => return None,
        })
    }

    /// Run `f` on `child` of the node `id`, inside the lambda if it is the
    /// body of one. The names of the body are resolved, as a lambda body sees
    /// them, see `resolve_names.rs`, to the positions of the parameters, see
    /// `NodeTag::LambdaParam`.
    fn with_identity_child<T>(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
        child: CoreExprId,
        f: impl FnOnce(&mut Self) -> T,
    ) -> T {
        if !is_lambda_body(arena, id, child) {
            return f(self);
        }
        self.lambda_depth += 1;
        let result = f(self);
        self.lambda_depth -= 1;
        result
    }

    /// The parameter `param` of a lambda around the node whose identity is
    /// computed, `None` for one of a lambda outside it.
    fn identity_lambda_param(&self, param: LambdaParamId) -> Option<NodeTag> {
        is_param_in_subtree(param, self.lambda_depth).then_some(NodeTag::LambdaParam {
            depth: param.depth,
            index: param.index,
        })
    }

    /// Other aliases are expanded before, see `alias_reference`. A computed
    /// column is identified by its symbol, not its expression.
    fn identity_column(&self, arena: &CoreExprArena<'_>, id: CoreExprId) -> Option<NodeTag> {
        Some(match arena.resolved_ref(id)?.ok()? {
            ResolvedRef::Column(binding) => NodeTag::Column(binding.index),
            ResolvedRef::InternalColumn {
                table_index,
                column,
            } => NodeTag::InternalColumn(*table_index, column.column_id()),
            ResolvedRef::Items(items) => {
                let mut columns = items.iter().map(|item| self.item_column(item.position()));
                let first = columns.next()??;
                if !columns.all(|column| column == Some(first)) {
                    return None;
                }
                NodeTag::Column(first)
            }
            ResolvedRef::LambdaParam(param) => self.identity_lambda_param(*param)?,
            ResolvedRef::Parameter(_) => return None,
        })
    }

    /// The column that the SELECT item at `position` is, if it is a column
    /// named as its item, `a` or `a AS a`, or a column that `*` expands to:
    /// its alias is a name of the column, so a reference to the item is the
    /// column, in the keys of any SELECT. Another item, `a AS k` too, stands
    /// for its value, and its alias expands only for the keys of its own
    /// SELECT, see `alias_reference`: in a subquery, `k + 1` is `k` plus one,
    /// not a key `a + 1` of the enclosing SELECT. A cast over the column,
    /// which takes its name, is no column.
    fn item_column(&self, position: usize) -> Option<Symbol> {
        let items = self.items?;
        let item = items.item(position);
        match &item.source {
            SelectItemSource::Star {
                scalar: ScalarExpr::BoundColumnRef(_),
                column,
            } => Some(*column),
            SelectItemSource::Expr { root, .. } => match items.arena().resolved_ref(*root) {
                Some(Ok(ResolvedRef::Column(binding))) if binding.column_name == item.alias => {
                    Some(binding.index)
                }
                _ => None,
            },
            SelectItemSource::Star { .. } => None,
        }
    }

    fn alias_reference(&self, arena: &CoreExprArena<'_>, id: CoreExprId) -> Option<AliasReference> {
        let ResolvedRef::Items(items) = arena.resolved_ref(id)?.ok()? else {
            return None;
        };
        // Items that are columns of their names are those columns, see
        // `item_column`.
        if items
            .iter()
            .all(|item| self.item_column(item.position()).is_some())
        {
            return None;
        }
        Some(AliasReference {
            positions: items.iter().map(|item| item.position()).collect(),
        })
    }

    /// How the node `id` reads the keys `identities` of the SELECT `scope`
    /// levels out, `None` if it reads none. A key wins over an access over
    /// one, which wins over a part.
    pub(super) fn key_match(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
        identities: &GroupingKeyIdentities,
        scope: usize,
    ) -> Option<KeyMatch> {
        let part = self
            .grouping_key_part(arena, id, identities, scope, true)
            .filter(|part| identities.is_key_in_scope(*part, scope));
        if let Some(key) = part.and_then(|part| identities.key(part)) {
            return Some(KeyMatch::Exact(key));
        }
        if let Some(prefix) = self.access_prefix_key(arena, id, identities, scope) {
            return Some(prefix);
        }
        part.map(|_| KeyMatch::Part)
    }

    /// Whether every column under the node `id` is under a node that reads
    /// one of the keys `identities` of this SELECT, as binding after the
    /// aggregate matches the nodes, outermost first, see `key_match`. A node
    /// out of the domain reads none. The items of an alias are walked as
    /// matching expands them.
    #[recursive::recursive]
    fn reads_only_keys(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
        identities: &GroupingKeyIdentities,
    ) -> bool {
        if matches!(
            self.key_match(arena, id, identities, 0),
            Some(KeyMatch::Exact(_) | KeyMatch::Prefix { .. })
        ) {
            return true;
        }
        if let Some(alias) = self.alias_reference(arena, id) {
            return alias
                .positions
                .iter()
                .all(|position| self.item_reads_only_keys(*position, identities));
        }
        let Some((tag, children)) = self.identity_node(arena, id) else {
            return false;
        };
        if matches!(tag, NodeTag::Column(_) | NodeTag::InternalColumn(..)) {
            return false;
        }
        children.into_iter().all(|child| {
            self.with_identity_child(arena, id, child, |this| {
                this.reads_only_keys(arena, child, identities)
            })
        })
    }

    fn item_reads_only_keys(
        &mut self,
        position: usize,
        identities: &GroupingKeyIdentities,
    ) -> bool {
        let Some(items) = self.items else {
            return false;
        };
        match &items.item(position).source {
            SelectItemSource::Expr { root, .. } => {
                self.reads_only_keys(items.arena(), *root, identities)
            }
            SelectItemSource::Star { column, .. } => identities.column_key(*column).is_some(),
        }
    }

    /// `j['x']['y']` over the key `j['x']`, see the module documentation. The
    /// longest key wins, as the outermost node does. Over the key `j`, the
    /// base itself matches, so this is not reached. Only the keys that end in
    /// the paths of this node are tried: binding its base, which may be an
    /// alias of an access, reads the others.
    fn access_prefix_key(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
        identities: &GroupingKeyIdentities,
        scope: usize,
    ) -> Option<KeyMatch> {
        let CoreExpr::MapAccess { paths, .. } = arena.get(id) else {
            return None;
        };
        let path = self.access_path(arena, id, identities, scope, true)?;
        let inner = path.paths.len() - paths.len();
        (inner + 1..path.paths.len()).rev().find_map(|len| {
            let part = identities.access_part(path.base, &path.paths[..len])?;
            let key = identities
                .key(part)
                .filter(|_| identities.is_key_in_scope(part, scope))?;
            Some(KeyMatch::Prefix {
                key,
                consumed: len - inner,
            })
        })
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
        let memo = memo && self.lambda_depth == 0;
        if memo && let Some(part) = self.memo.parts.get(&(id.index, scope)) {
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
            self.memo.parts.insert((id.index, scope), part);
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
        if let Some(path) = self.memo.items.paths.get(&position) {
            return path.clone();
        }
        let items = self.items?;
        let path = match &items.item(position).source {
            SelectItemSource::Expr { root, .. } => {
                self.access_path(items.arena(), *root, identities, 0, false)
            }
            SelectItemSource::Star { column, .. } => identities
                .get(&(NodeTag::Column(*column), smallvec![]))
                .map(AccessPath::node),
        };
        self.memo.items.paths.insert(position, path.clone());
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

    /// A bare alias is the key its items are, which may be an item key with
    /// no parts.
    pub(super) fn grouping_argument_key(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
        identities: &GroupingKeyIdentities,
    ) -> Result<Option<usize>> {
        if arena.bare_name(id).is_some()
            && let Some(reference) = arena.resolved_ref(id)
        {
            let positions = match reference? {
                ResolvedRef::Items(items) => items.iter().map(|item| item.position()).collect(),
                _ => vec![],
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
        if let Some(key) = self.memo.items.keys.get(&position) {
            return *key;
        }
        let items = self.items?;
        let alias = match &items.item(position).source {
            SelectItemSource::Expr { root, .. } => self.alias_reference(items.arena(), *root),
            SelectItemSource::Star { .. } => None,
        };
        let key = match alias {
            Some(alias) => self.select_items_key(&alias.positions, identities),
            None => self
                .select_item_part(position, identities)
                .and_then(|part| identities.key(part)),
        };
        self.memo.items.keys.insert(position, key);
        key
    }
}

/// A key as GROUP BY writes it.
pub(crate) enum WrittenKey {
    Expr(CoreExprId),
    /// A SELECT item named by position or alias.
    Item(usize),
}

/// Why a key has no identity: a node out of the domain, or an alias whose
/// items are different parts. A key of grouping sets is rejected for it;
/// nothing is matched to an ordinary key, see `Binder::resolve_group_items`.
#[derive(Clone)]
pub(crate) struct NoIdentity(ErrorCode);

impl NoIdentity {
    pub(crate) fn into_error(self) -> ErrorCode {
        self.0
    }
}

/// What registering a node of a key finds: the part it is, or why it is
/// none. The subtrees in the domain are parts either way, so that a
/// set-returning function in a key with a subquery is found as a part of it
/// however the key is written, see `KeyMatch::Part`.
#[derive(Clone)]
enum Registered {
    Part(PartId),
    NoPart(Box<Unidentified>),
}

impl Registered {
    fn no_part(unidentified: Unidentified) -> Self {
        Self::NoPart(Box::new(unidentified))
    }
}

/// The nodes that a subtree has no identity for, in the order they are
/// written.
#[derive(Clone)]
struct Unidentified {
    /// The first of them.
    first: NoIdentity,
    /// The first that is not a subquery, which a SELECT item that is a key
    /// may hold, see `KeyRegistry::add_item`.
    other: Option<NoIdentity>,
}

impl Unidentified {
    fn node(arena: &CoreExprArena<'_>, id: CoreExprId) -> Self {
        let expr = arena.get(id);
        let reason = NoIdentity(
            ErrorCode::SemanticError(format!(
                "{} cannot be part of a key of grouping sets; compute the key in a subquery and group by its output",
                describe_out_of_domain(expr)
            ))
            .set_span(node_span(expr)),
        );
        let other = (!matches!(expr, CoreExpr::Subquery { .. })).then(|| reason.clone());
        Self {
            first: reason,
            other,
        }
    }

    /// A reason that no subquery is, such as an ambiguous alias.
    fn other(reason: NoIdentity) -> Self {
        Self {
            first: reason.clone(),
            other: Some(reason),
        }
    }

    /// `next` is written after the nodes of `found`.
    fn merge(found: Option<Self>, next: Self) -> Self {
        match found {
            Some(found) => Self {
                other: found.other.or(next.other),
                first: found.first,
            },
            None => next,
        }
    }
}

/// The identities of the keys of a SELECT while GROUP BY registers them,
/// published by `finish`.
pub(crate) struct KeyRegistry {
    identities: GroupingKeyIdentities,
    /// What each SELECT item registers, by position: an item may be named
    /// many times, e.g. in `k + k`, and by many keys.
    items: HashMap<usize, Registered>,
}

impl KeyRegistry {
    /// For the keys of an ordinary GROUP BY, which may have the nodes of
    /// `NodeTag::is_ordinary_only`.
    pub(crate) fn ordinary() -> Self {
        Self::new(GroupingKeyIdentities {
            ordinary: true,
            ..Default::default()
        })
    }

    pub(crate) fn grouping_sets() -> Self {
        Self::new(GroupingKeyIdentities::default())
    }

    fn new(identities: GroupingKeyIdentities) -> Self {
        Self {
            identities,
            items: HashMap::new(),
        }
    }

    pub(crate) fn finish(self) -> GroupingKeyIdentities {
        self.identities
    }

    /// Whether each way in `written` that GROUP BY writes a key reads only
    /// the keys registered so far, written in a SELECT whose items are
    /// `items`, see `register`. Then the key is computed from them after the
    /// aggregate, where the nodes written as it are matched to them; else it
    /// needs a group item of its own, even if its bound form is computed
    /// from theirs, e.g. after folding.
    pub(crate) fn reads_only_keys(
        &self,
        items: &SelectClauseExprs<'_>,
        object_names: &NameResolutionContext,
        written: &[WrittenKey],
    ) -> bool {
        let mut memo = IdentityMemo::default();
        let mut cx = IdentityContext::new(Some(items), object_names, &mut memo);
        written.iter().all(|written| match written {
            WrittenKey::Expr(root) => cx.reads_only_keys(items.arena(), *root, &self.identities),
            WrittenKey::Item(position) => cx.item_reads_only_keys(*position, &self.identities),
        })
    }

    /// Register `key` as each way in `written` that GROUP BY writes it, in a
    /// SELECT whose items are `items`; `object_names` normalizes the names of
    /// user-defined functions, as the session does. The names of the keys
    /// are resolved, as GROUP BY binds them; their identities read nothing
    /// that binding adds. Every way is registered, and the first without an
    /// identity is returned.
    pub(crate) fn register(
        &mut self,
        items: &SelectClauseExprs<'_>,
        object_names: &NameResolutionContext,
        written: &[WrittenKey],
        key: usize,
    ) -> std::result::Result<(), NoIdentity> {
        // Registering only reads how nodes are identified, never the lookups
        // that the memo holds.
        let mut memo = IdentityMemo::default();
        let mut cx = IdentityContext::new(Some(items), object_names, &mut memo);
        let mut result = Ok(());
        for written in written {
            let added = match written {
                WrittenKey::Expr(root) => self.add_expr(&mut cx, items.arena(), *root, key),
                WrittenKey::Item(position) => self.add_item(&mut cx, *position, key),
            };
            if result.is_ok() {
                result = added;
            }
        }
        result
    }

    /// A key written in GROUP BY with a node out of the domain has no
    /// identity, a subquery too: written again in the SELECT list, it would
    /// be evaluated again.
    fn add_expr(
        &mut self,
        cx: &mut IdentityContext<'_, '_>,
        arena: &CoreExprArena<'_>,
        root: CoreExprId,
        key: usize,
    ) -> std::result::Result<(), NoIdentity> {
        match self.register_node(cx, arena, root) {
            Registered::Part(part) => {
                self.identities.insert_key(part, key);
                Ok(())
            }
            Registered::NoPart(unidentified) => Err(unidentified.first),
        }
    }

    /// The item reads the key output without being matched, see
    /// `Binder::bind_select_list`. So an item with subqueries is a key too,
    /// with no part of its own: the subquery is evaluated once, and written
    /// again elsewhere it is no key. Any other node out of the domain leaves
    /// it without an identity.
    fn add_item(
        &mut self,
        cx: &mut IdentityContext<'_, '_>,
        position: usize,
        key: usize,
    ) -> std::result::Result<(), NoIdentity> {
        self.identities.insert_item_key(position, key);
        match self.register_item(cx, position) {
            Registered::Part(part) => {
                self.identities.insert_key(part, key);
                Ok(())
            }
            Registered::NoPart(unidentified) => match unidentified.other {
                Some(reason) => Err(reason),
                None => Ok(()),
            },
        }
    }

    /// Inserts the parts of the subtree in the domain, also in the item of
    /// an alias, and finds the nodes out of it. A node of
    /// `NodeTag::is_ordinary_only` is out of the domain of the keys of
    /// grouping sets, its arguments in it.
    #[recursive::recursive]
    fn register_node(
        &mut self,
        cx: &mut IdentityContext<'_, '_>,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
    ) -> Registered {
        if let Some(alias) = cx.alias_reference(arena, id) {
            return self.register_alias(cx, arena, id, &alias);
        }
        let Some((tag, children)) = cx.identity_node(arena, id) else {
            let unidentified = Unidentified::node(arena, id);
            // The left operand of `x IN (SELECT ..)` and of the other subquery
            // comparisons is written in this SELECT, unlike the subquery: its
            // nodes are parts, and checked against the domain, as any other.
            let child = match arena.get(id) {
                CoreExpr::Subquery {
                    child_expr: Some(child),
                    ..
                } => *child,
                _ => return Registered::no_part(unidentified),
            };
            let unidentified = match self.register_node(cx, arena, child) {
                Registered::Part(_) => unidentified,
                Registered::NoPart(found) => Unidentified::merge(Some(unidentified), *found),
            };
            return Registered::no_part(unidentified);
        };
        let mut unidentified = (!self.identities.ordinary && tag.is_ordinary_only())
            .then(|| Unidentified::node(arena, id));
        let mut parts = PartChildren::new();
        for child in children {
            let registered =
                cx.with_identity_child(arena, id, child, |cx| self.register_node(cx, arena, child));
            match registered {
                Registered::Part(part) => parts.push(part),
                Registered::NoPart(found) => {
                    unidentified = Some(Unidentified::merge(unidentified, *found));
                }
            }
        }
        match unidentified {
            Some(unidentified) => Registered::no_part(unidentified),
            None => Registered::Part(self.identities.insert((tag, parts))),
        }
    }

    /// The items of an alias must be one part, as their forms must be equal
    /// to bind it, see `resolve_pre_aggregate_alias`.
    fn register_alias(
        &mut self,
        cx: &mut IdentityContext<'_, '_>,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
        alias: &AliasReference,
    ) -> Registered {
        let mut part = None;
        let mut unidentified = None;
        for &position in &alias.positions {
            match self.register_item(cx, position) {
                Registered::Part(item) => match part {
                    Some(first) if first != item => {
                        let reason = NoIdentity(
                            ErrorCode::SemanticError(format!(
                                "column {} reference or alias is ambiguous, please use another alias name",
                                written_name(arena, id)
                            ))
                            .set_span(node_span(arena.get(id))),
                        );
                        unidentified = Some(Unidentified::merge(
                            unidentified,
                            Unidentified::other(reason),
                        ));
                    }
                    _ => part = Some(item),
                },
                Registered::NoPart(found) => {
                    unidentified = Some(Unidentified::merge(unidentified, *found));
                }
            }
        }
        match (unidentified, part) {
            (Some(unidentified), _) => Registered::no_part(unidentified),
            (None, Some(part)) => Registered::Part(part),
            (None, None) => {
                Registered::no_part(Unidentified::other(NoIdentity(ErrorCode::Internal(
                    format!("alias {} names no SELECT item", written_name(arena, id)),
                ))))
            }
        }
    }

    fn register_item(&mut self, cx: &mut IdentityContext<'_, '_>, position: usize) -> Registered {
        if let Some(registered) = self.items.get(&position) {
            return registered.clone();
        }
        let Some(items) = cx.items else {
            return Registered::no_part(Unidentified::other(NoIdentity(ErrorCode::Internal(
                "SELECT items are not available",
            ))));
        };
        let registered = match &items.item(position).source {
            SelectItemSource::Expr { root, .. } => self.register_node(cx, items.arena(), *root),
            SelectItemSource::Star { column, .. } => Registered::Part(
                self.identities
                    .insert((NodeTag::Column(*column), smallvec![])),
            ),
        };
        self.items.insert(position, registered.clone());
        registered
    }
}
