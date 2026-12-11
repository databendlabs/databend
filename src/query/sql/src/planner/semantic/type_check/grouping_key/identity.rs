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

//! The keys of grouping sets by how they are written.
//!
//! The identity of a node is a tag and the identities of its children, with
//! names resolved to symbols; nothing is bound. The subtrees of the keys of a
//! SELECT are its parts, and after the aggregate a node is the key whose part
//! it is. Tags hold no arena node, so the nodes of subqueries, in arenas of
//! their own, match the parts too.
//!
//! The domain is columns, literals, calls but `grouping()`, casts, tuples,
//! arrays, maps, accesses with literal paths, IN lists and special functions
//! that do not depend on the session. A key out of it is rejected, but for
//! subqueries in a SELECT item that GROUP BY names by position or alias: the
//! item reads the key output itself, and nothing is matched to it.
//!
//! Details:
//! - `t.a + 1` is the key `a + 1`, `1 + a` is not, and `get(j, 'x')`, an
//!   ordinary call, is not `j['x']`.
//! - Keys are registered as GROUP BY binds them, so `a + 2` and
//!   `a + (1 + 1)` are two parts of one key.
//! - Lowering merges literal paths into one node, so `j['x']['y']` and
//!   `j:x:y` are one node and hold no node `j['x']`. Such an access reads the
//!   longest key that is a prefix of its paths and takes the rest from it.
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

/// Several parts may be one key, e.g. `1 + 1` and `2`.
#[derive(Clone, Debug, Default)]
pub struct GroupingKeyIdentities {
    parts: HashMap<(NodeTag, PartChildren), PartId>,
    /// By part.
    column_free: Vec<bool>,
    /// Part to position in the group items.
    keys: HashMap<PartId, usize>,
    /// SELECT item named by GROUP BY to position in the group items.
    item_keys: HashMap<usize, usize>,
}

impl GroupingKeyIdentities {
    fn get(&self, node: &(NodeTag, PartChildren)) -> Option<PartId> {
        self.parts.get(node).copied()
    }

    fn insert(&mut self, node: (NodeTag, PartChildren)) -> PartId {
        if let Some(part) = self.get(&node) {
            return part;
        }
        let part = self.column_free.len() as PartId;
        let column_free = !matches!(node.0, NodeTag::Column(_))
            && node.1.iter().all(|child| self.column_free[*child as usize]);
        self.column_free.push(column_free);
        self.parts.insert(node, part);
        part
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

    fn insert_column_key(&mut self, column: Symbol, key: usize) {
        let part = self.insert((NodeTag::Column(column), smallvec![]));
        self.insert_key(part, key);
    }

    pub(crate) fn column_key(&self, column: Symbol) -> Option<usize> {
        let part = self.get(&(NodeTag::Column(column), smallvec![]))?;
        self.key(part)
    }
}

/// `None` for a function that depends on the session.
fn special_function_tag(function: &SpecialFunction) -> Option<String> {
    Some(match function {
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
        SpecialFunction::Namespace(_)
        | SpecialFunction::Session(_)
        | SpecialFunction::Auth(_)
        | SpecialFunction::IsRoleInSession { .. }
        | SpecialFunction::Timezone
        | SpecialFunction::LastQueryId { .. }
        | SpecialFunction::GetVariable { .. } => return None,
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
            CoreExpr::ColumnRef { column, .. } => {
                (NodeTag::Column(self.identity_column(column)?), smallvec![])
            }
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
                NodeTag::Special(special_function_tag(function)?),
                function.args().into_iter().collect(),
            ),
            _ => return None,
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
        if self.is_lambda_param_ref(column) {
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
        let result = f(self);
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
        let Some((tag, children)) = self.identity_node(arena, id) else {
            let expr = arena.get(id);
            return Err(ErrorCode::SemanticError(format!(
                "{} cannot be part of a key of grouping sets; compute the key in a subquery and group by its output",
                describe_out_of_domain(expr)
            ))
            .set_span(node_span(expr)));
        };
        let children = children
            .into_iter()
            .map(|child| self.insert_grouping_key_parts(arena, child, identities))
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
        let Some(items) = self.select_items.as_ref().map(|items| items.exprs()) else {
            return Err(ErrorCode::Internal("SELECT items are not available"));
        };
        let mut result = None;
        for &position in &alias.positions {
            let part = match &items.item(position).source {
                SelectItemSource::Expr { root, .. } => self
                    .with_select_item_names(position, |this| {
                        this.insert_grouping_key_parts(items.arena(), *root, identities)
                    })?,
                SelectItemSource::Star { column, .. } => {
                    identities.insert((NodeTag::Column(*column), smallvec![]))
                }
            };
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

    pub(crate) fn add_grouping_sets_key(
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
    pub(crate) fn add_grouping_sets_item_key(
        &mut self,
        position: usize,
        key: usize,
        identities: &mut GroupingKeyIdentities,
    ) -> Result<()> {
        let Some(items) = self.select_items.as_ref().map(|items| items.exprs()) else {
            return Err(ErrorCode::Internal("SELECT items are not available"));
        };
        identities.insert_item_key(position, key);
        match &items.item(position).source {
            SelectItemSource::Expr { root, .. } => self.with_select_item_names(position, |this| {
                if this.subqueries_out_of_domain(items.arena(), *root) == Some(true) {
                    return Ok(());
                }
                this.add_grouping_sets_key(items.arena(), *root, key, identities)
            }),
            SelectItemSource::Star { column, .. } => {
                identities.insert_column_key(*column, key);
                Ok(())
            }
        }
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
            let items = self.select_items.as_ref()?.exprs();
            let mut found = false;
            for &position in &alias.positions {
                if let SelectItemSource::Expr { root, .. } = &items.item(position).source {
                    found |= self.with_select_item_names(position, |this| {
                        this.subqueries_out_of_domain(items.arena(), *root)
                    })?;
                }
            }
            return Some(found);
        }
        match self.identity_node(arena, id) {
            Some((_, children)) => {
                let mut found = false;
                for child in children {
                    found |= self.subqueries_out_of_domain(arena, child)?;
                }
                Some(found)
            }
            None => matches!(arena.get(id), CoreExpr::Subquery { .. }).then_some(true),
        }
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
        if memo && let Some(part) = self.grouping_key_memo.parts.get(&(id.index, scope)) {
            return *part;
        }
        let alias = match scope {
            0 => self.alias_reference(arena, id),
            _ => None,
        };
        let part = match alias {
            Some(alias) => self.alias_item_part(&alias, identities),
            None => self.identity_node(arena, id).and_then(|(tag, children)| {
                let children = children
                    .into_iter()
                    .map(|child| self.grouping_key_part(arena, child, identities, scope, memo))
                    .collect::<Option<PartChildren>>()?;
                identities.get(&(tag, children))
            }),
        };
        if memo {
            self.grouping_key_memo.parts.insert((id.index, scope), part);
        }
        part
    }

    fn alias_item_part(
        &mut self,
        alias: &AliasReference,
        identities: &GroupingKeyIdentities,
    ) -> Option<PartId> {
        let mut result = None;
        for &position in &alias.positions {
            let part = self.select_item_part(position, identities)?;
            if result.is_some_and(|first| first != part) {
                return None;
            }
            result = Some(part);
        }
        result
    }

    /// Not memoized: the item is not in the arena being bound.
    fn select_item_part(
        &mut self,
        position: usize,
        identities: &GroupingKeyIdentities,
    ) -> Option<PartId> {
        let items = self.select_items.as_ref()?.exprs();
        match &items.item(position).source {
            SelectItemSource::Expr { root, .. } => self.with_select_item_names(position, |this| {
                this.grouping_key_part(items.arena(), *root, identities, 0, false)
            }),
            SelectItemSource::Star { column, .. } => {
                identities.get(&(NodeTag::Column(*column), smallvec![]))
            }
        }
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
            .and_then(|scope| scope.key_identities.clone());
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
                let mut keys = positions.iter().map(|position| {
                    identities.item_key(*position).or_else(|| {
                        self.select_item_part(*position, identities)
                            .and_then(|part| identities.key(part))
                    })
                });
                let first = keys.next().flatten();
                return Ok(first.filter(|first| keys.all(|key| key == Some(*first))));
            }
        }
        Ok(self
            .grouping_key_part(arena, id, identities, 0, true)
            .and_then(|part| identities.key(part)))
    }

    /// A node without columns refers to no enclosing SELECT, so it is no key
    /// of one.
    pub(super) fn grouping_sets_key_output(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
        scope: usize,
        identities: &GroupingKeyIdentities,
    ) -> Result<Option<BoundScalar>> {
        let key = self
            .grouping_key_part(arena, id, identities, scope, true)
            .filter(|part| scope == 0 || !identities.column_free[*part as usize])
            .and_then(|part| identities.key(part));
        let Some(key) = key else {
            return self.grouping_sets_path_key_output(arena, id, scope, identities);
        };
        let Some(column) = context_chain(self.bind_context)
            .nth(scope)
            .and_then(|context| context.aggregate_info.grouping_sets_key_output(key))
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
    /// base itself matches, so this is not reached.
    fn grouping_sets_path_key_output(
        &mut self,
        arena: &CoreExprArena<'_>,
        id: CoreExprId,
        scope: usize,
        identities: &GroupingKeyIdentities,
    ) -> Result<Option<BoundScalar>> {
        let CoreExpr::MapAccess {
            span,
            expr_span,
            expr,
            paths,
        } = arena.get(id)
        else {
            return Ok(None);
        };
        let Some(base) = self.grouping_key_part(arena, *expr, identities, scope, true) else {
            return Ok(None);
        };
        let tags = map_access_paths(paths);
        let key = (1..tags.len()).rev().find_map(|len| {
            let part =
                identities.get(&(NodeTag::MapAccess(tags[..len].to_vec()), smallvec![base]))?;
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
            .and_then(|context| context.aggregate_info.grouping_sets_key_output(key))
        else {
            return Ok(None);
        };
        let data_type = (*column.data_type).clone();
        let output = BoundColumnRef {
            span: *expr_span,
            column,
        };
        let rest = paths.iter().skip(len).cloned().collect();
        let scalar =
            self.resolve_map_access_from_scalar(*span, *expr_span, output.into(), data_type, rest)?;
        Ok(Some(self.bind_derived_pair(scalar)))
    }
}
