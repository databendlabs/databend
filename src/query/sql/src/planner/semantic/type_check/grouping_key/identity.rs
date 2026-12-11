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

//! The keys of grouping sets by what they are written as.
//!
//! A node is identified by a tag of its own and the identities of its
//! children, with column names resolved to symbols; nothing is bound. The
//! subtrees of the keys of a SELECT with grouping sets are its parts, kept in
//! [`GroupingKeyIdentities`], and a part that is a whole key maps to the
//! expression the key is bound to. After the aggregate, a node is the key
//! whose part it is, which is decided without binding it; a node out of the
//! domain below, or with a child that is no part, is no key.
//!
//! The domain: references to columns, literals, calls but `grouping()`,
//! casts, tuples, arrays, maps, accesses with literal paths, IN lists and the
//! special functions with arguments that do not depend on the session. A key
//! of grouping sets must be in it, see `add_grouping_sets_key`, so a node out
//! of it is no key either. A SELECT item that GROUP BY names by position or
//! alias is the key without a node matched to it, see
//! `add_grouping_sets_item_key`, so it may hold subqueries too.
//!
//! An access with literal paths, written with brackets, `:` or `.N`, is one
//! node of its base and all its paths, as lowering merges them, so
//! `j['x']['y']` and `j:x:y` are one node. An access that is no key but
//! extends the paths of a key over the same base reads the output of the key
//! and takes the rest of its paths from it, the longest such key first, see
//! `grouping_sets_path_key_output`. Function calls, `get`, `->`, `get_by_keypath` and
//! `json_extract_path_text` among them, are ordinary calls, so
//! `get(j, 'x')` is not the key `j['x']`.
//!
//! As the tags hold no node of an arena, the parts of a SELECT are those of
//! the nodes of its subqueries too, whose arenas are others.
//!
//! # Aliases
//!
//! A SELECT alias that is not the column of its name, see
//! `is_same_name_column_item`, stands for the expression of its item, whose
//! names resolve as in the SELECT list, as in Snowflake: with `SELECT a AS k`,
//! `k + 1` is the key `a + 1`, whether the key is written as `a + 1` or as
//! `k + 1`. Where a node over an alias is no key, the alias stands for the
//! value of its item, which is its expression read over the keys. Only the
//! aliases of the SELECT of the keys are expanded; in a subquery, an alias of
//! its own is no part of a key of an enclosing SELECT.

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

/// A node of a key without its children.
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
    /// The keys of a map, which are literals.
    Map(Vec<String>),
    /// The literal paths of an access.
    MapAccess(Vec<String>),
    InList {
        not: bool,
    },
    Special(String),
}

/// The SELECT items that a name resolves to as an alias that is not the
/// column of its name.
struct AliasReference {
    name: String,
    positions: SmallVec<[usize; 2]>,
}

/// The literal paths of an access, as identified.
fn map_access_paths(paths: &VecDeque<(Span, Literal)>) -> Vec<String> {
    paths.iter().map(|(_, path)| path.to_string()).collect()
}

pub(super) type PartId = u32;

type PartChildren = SmallVec<[PartId; 4]>;

/// The subtrees of the keys of grouping sets of a SELECT, by identity, see
/// the module documentation. Several parts may be one key, e.g. `1 + 1` and
/// `2`, which fold to the same expression.
#[derive(Clone, Debug, Default)]
pub struct GroupingKeyIdentities {
    parts: HashMap<(NodeTag, PartChildren), PartId>,
    /// Whether the subtree of each part, by id, references no column.
    column_free: Vec<bool>,
    /// The position in the group items of the key that a part is written as.
    keys: HashMap<PartId, usize>,
    /// The position in the group items of the key that a SELECT item, by
    /// position, is, as GROUP BY names it by position or alias.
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

    /// Add the key at position `key` in the group items that a SELECT item
    /// expanded from `*`, the column `column`, is.
    fn insert_column_key(&mut self, column: Symbol, key: usize) {
        let part = self.insert((NodeTag::Column(column), smallvec![]));
        self.insert_key(part, key);
    }

    /// The position in the group items of the key that the column `column`
    /// is, as a SELECT item expanded from `*` is.
    pub(crate) fn column_key(&self, column: Symbol) -> Option<usize> {
        let part = self.get(&(NodeTag::Column(column), smallvec![]))?;
        self.key(part)
    }
}

/// The tag of a special function with arguments that does not depend on the
/// session, which is identified by it and its arguments.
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

/// What a node out of the domain is, for the error that rejects a key with
/// it.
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

/// The span of a node in the domain.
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
    /// The tag of the node and its children, or `None` if the node is out
    /// of the domain.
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

    /// The symbol of the column that a column reference stands for, or
    /// `None` if it stands for something else. An alias stands for the value
    /// of its item after the aggregate, which is no key, but the alias of an
    /// item that is the column of its name stands for the column. A computed
    /// column is identified by its symbol, not by its expression.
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

    /// Whether the SELECT item at `position` is a column named as written,
    /// such as `a` or `a AS a`, whose alias then stands for the column. A
    /// cast over the column, which takes its name too, is not.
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

    /// The column that the SELECT item at `position` is, if it is the column
    /// of its name, see `is_same_name_column_item`.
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

    /// The SELECT items that a column reference names as an alias that is
    /// not the column of its name, see `is_same_name_column_item`.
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

    /// Run `f` with the names that the SELECT item at `position` sees, as it
    /// is bound in the SELECT list: an input column first, then the alias of
    /// an item before it.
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

    /// Add the subtrees of a key to `identities`, with its aliases expanded,
    /// and return the part of the key, or the error that rejects its first
    /// node out of the domain, also through the item of an alias.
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

    /// Add the parts of the items that an alias names to `identities`. The
    /// items must be the same part, as their pre-aggregate forms must be the
    /// same to bind the alias, see `resolve_pre_aggregate_alias`.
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

    /// Add the key of grouping sets written at `root`, at position `key` in
    /// the group items, to `identities`. A key out of the domain is rejected.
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

    /// Add the key of grouping sets that the SELECT item at `position` is,
    /// named by GROUP BY by position or alias, at position `key` in the group
    /// items, to `identities`. The item is read as it is bound in the SELECT
    /// list. The item binds to the output of the key without being matched,
    /// see `Binder::bind_select_list`, so an item whose only nodes out of the
    /// domain are subqueries is a key too, with no parts: no other node is
    /// matched to it, and a subquery written again elsewhere is evaluated
    /// again.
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

    /// Whether the nodes of the subtree out of the domain, also through the
    /// items of its aliases, are all subqueries: `None` if one is no
    /// subquery, and otherwise whether there is a subquery.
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

    /// The part of the keys `identities` that the node is, if any, for the
    /// keys of the scope at `scope` in the context chain. An alias of the
    /// SELECT of the keys, at scope 0, is the part of its item. With `memo`,
    /// the result is memoized by node and scope; only a node of the arena
    /// being bound may be, since the memo is keyed by its node indices.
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

    /// The part of the keys `identities` that the items an alias names are,
    /// if they are the same one.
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

    /// The part of the keys `identities` that the SELECT item at `position`
    /// is as a whole, read as it is bound in the SELECT list. The item is not
    /// in the arena being bound, so its parts are not memoized.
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

    /// The positions in the group items of the keys that the arguments of a
    /// `grouping()` call after the aggregate of this SELECT are, see
    /// `resolve_grouping`. An argument that is no key is an error, and only
    /// grouping sets have keys for `grouping()`.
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

    /// The position in the group items of the key that a `grouping()`
    /// argument is: an alias, as a whole, is the key that each of its SELECT
    /// items is, and any other argument the key that it is, with its aliases
    /// expanded.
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

    /// The output of the key of grouping sets of the scope at `scope`, whose
    /// keys are `identities`, that the node is. A node that references no
    /// column refers to no enclosing SELECT, so it is no key of one. A node
    /// that is no key but a path below a key reads the output of the key, see
    /// `grouping_sets_path_key_output`.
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

    /// The output of the key of the scope at `scope` that an access with
    /// literal paths, which is no key, extends over the same base, with the
    /// rest of its paths taken from it, e.g. `j['x']['y']` for the key
    /// `j['x']`. Lowering merges the paths into one node, so no node is the
    /// key; the longest key wins, as the outermost node does. A key that is a
    /// column is no path: `j['x']` over the key `j` reads the output of `j`
    /// as its base is bound.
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
