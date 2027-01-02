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

//! The clauses of a SELECT after FROM, as written and lowered.
//!
//! The clauses are lowered once, into one arena that every clause is bound
//! from, see [`SelectClauseExprs`]. The SELECT items are collected with them:
//! stars are expanded, and the alias and the target of every item are known
//! before any clause is bound. The aggregates that decisions about the SELECT
//! depend on are found in the lowered clauses before they are bound, see
//! [`Binder::analyze_select_aggregates`] and `type_check/aggregate_facts.rs`.

use std::collections::BTreeSet;
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_ast::ast::Expr;
use databend_common_ast::ast::GroupBy;
use databend_common_ast::ast::Indirection;
use databend_common_ast::ast::OrderByExpr;
use databend_common_ast::ast::SelectTarget;
use databend_common_base::runtime::block_on;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::principal::UDFDefinition;
use databend_common_meta_app::principal::UserDefinedFunction;
use databend_common_users::UserApiProvider;

use super::aggregate::GroupItem;
use super::aggregate::LoweredGroupBy;
use super::project::select_item_name;
use crate::AstPool;
use crate::NameResolutionContext;
use crate::Symbol;
use crate::planner::binder::AliasLookup;
use crate::planner::binder::AliasTable;
use crate::planner::binder::BindContext;
use crate::planner::binder::Binder;
use crate::planner::binder::ExprContext;
use crate::planner::binder::ItemPrefix;
use crate::planner::semantic::ClauseScope;
use crate::planner::semantic::CoreExprArena;
use crate::planner::semantic::CoreExprId;
use crate::planner::semantic::FullTypeCheckAdapter;
use crate::planner::semantic::UdafNames;
use crate::planner::semantic::normalize_identifier;
use crate::planner::semantic::sql_udf_aggregates;
use crate::planner::semantic::sql_udf_body;
use crate::plans::ScalarExpr;

/// The clauses of a SELECT after FROM, lowered into one arena, with the
/// SELECT items collected. Each expression is lowered once: the aggregates
/// are found in, and every clause is bound from, these nodes.
pub(crate) struct SelectClauseExprs<'a> {
    arena: CoreExprArena<'a>,
    select_list: &'a [SelectTarget],
    items: Vec<SelectItemExpr<'a>>,
    /// Positions of the expression items, whose aliases later items may use.
    expr_positions: Arc<[usize]>,
    /// Positions of the items with an explicit alias, which GROUP BY may use.
    aliased_positions: Arc<[usize]>,
    selection: Option<CoreExprId>,
    group_by: Option<LoweredGroupBy>,
    having: Option<CoreExprId>,
    qualify: Option<CoreExprId>,
    /// The node of each ORDER BY expression.
    order_by: Vec<CoreExprId>,
}

/// The clauses of a SELECT after FROM, as written.
#[derive(Clone, Copy, Default)]
pub(crate) struct SelectClauses<'a> {
    pub(crate) select_list: &'a [SelectTarget],
    pub(crate) selection: Option<&'a Expr>,
    pub(crate) group_by: Option<&'a GroupBy>,
    pub(crate) having: Option<&'a Expr>,
    pub(crate) qualify: Option<&'a Expr>,
    pub(crate) order_by: &'a [OrderByExpr],
}

/// A SELECT item of a query block: its position in the SELECT list after
/// stars are expanded, which every clause of the block refers to it by.
/// Aliases only name items; a name resolved to an item refers to it by this.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct SelectItemId(usize);

impl SelectItemId {
    pub(crate) fn new(position: usize) -> Self {
        Self(position)
    }

    pub(crate) fn position(self) -> usize {
        self.0
    }
}

pub(crate) struct SelectItemExpr<'a> {
    pub(crate) alias: String,
    pub(crate) source: SelectItemSource<'a>,
    /// The position of the SELECT target the item is, or is expanded from.
    pub(crate) target: usize,
}

#[allow(clippy::large_enum_variant)]
pub(crate) enum SelectItemSource<'a> {
    /// A column expanded from `*`, bound when the star is expanded to
    /// `scalar`, which is the expression of a computed or masked column.
    Star { scalar: ScalarExpr, column: Symbol },
    /// An expression, lowered to the node `root` of the arena.
    Expr { expr: &'a Expr, root: CoreExprId },
}

impl<'a> SelectClauseExprs<'a> {
    /// The positions that GROUP BY ALL stands for: those of the items that
    /// contain no aggregate function and refer to no earlier item that does,
    /// see `CoreExprArena::depends_on_aggregate`.
    pub(crate) fn group_by_all(
        &self,
        names: &NameResolutionContext,
        udafs: &HashSet<String>,
    ) -> Vec<usize> {
        let udafs = UdafNames {
            names: udafs,
            name_resolution_ctx: names,
        };
        let mut aggregates = Vec::with_capacity(self.items.len());
        let mut keys = Vec::new();
        for (position, item) in self.items.iter().enumerate() {
            let aggregate = match item.source {
                SelectItemSource::Star { .. } => false,
                SelectItemSource::Expr { root, .. } => {
                    self.arena.depends_on_aggregate(root, &udafs, |item| {
                        debug_assert!(
                            item.position() < position,
                            "an item refers by alias only to the items before it"
                        );
                        aggregates[item.position()]
                    })
                }
            };
            aggregates.push(aggregate);
            if !aggregate {
                keys.push(position);
            }
        }
        keys
    }

    pub(crate) fn arena(&self) -> &CoreExprArena<'a> {
        &self.arena
    }

    /// Resolve the names of the clauses before they are bound, each where it
    /// is written, see `resolve_names.rs`: names of the SELECT list, WHERE
    /// and GROUP BY are input columns first, those of HAVING, QUALIFY and
    /// ORDER BY aliases first. A named window is lowered where it is referred
    /// to, and its names resolved there.
    /// `grouped` is whether the SELECT is grouped, where the arguments of
    /// `grouping()` see the aliases that GROUP BY sees, and `udaf_scripts` are
    /// the UDAF scripts that the clauses call by normalized name.
    pub(crate) fn resolve_names(
        &mut self,
        input_context: &BindContext,
        name_resolution_ctx: &NameResolutionContext,
        udaf_scripts: &HashSet<String>,
        grouped: bool,
    ) -> Result<()> {
        let Self {
            arena,
            items,
            expr_positions,
            aliased_positions,
            selection,
            group_by,
            having,
            qualify,
            order_by,
            ..
        } = self;
        let table = AliasTable::PreAggregate(items);
        let all = AliasLookup::new(table, None);
        let group_by_aliases = AliasLookup::new(table, Some(ItemPrefix::all(aliased_positions)));
        let grouping_aliases = if grouped {
            group_by_aliases
        } else {
            AliasLookup::all(&[])
        };
        let scope = |context: ExprContext, aliases| ClauseScope {
            input: input_context,
            name_resolution_ctx,
            order: context.name_order(),
            aliases,
            grouping_aliases,
            udaf_scripts,
            lambda_params: Vec::new(),
        };

        for (position, item) in items.iter().enumerate() {
            if let SelectItemSource::Expr { root, .. } = item.source {
                // An item sees the aliases of the expression items before it.
                let aliases =
                    AliasLookup::new(table, Some(ItemPrefix::before(expr_positions, position)));
                arena.resolve_names(root, &scope(ExprContext::SelectClause, aliases));
            }
        }
        if let Some(root) = selection {
            arena.resolve_names(*root, &scope(ExprContext::WhereClause, all));
        }
        if let Some(LoweredGroupBy::Expanded(group)) = group_by {
            // An item in several grouping sets is one node, resolved once.
            let mut resolved = HashSet::new();
            for item in group.items() {
                if let GroupItem::Expr { root, .. } = item
                    && resolved.insert(*root)
                {
                    arena.resolve_names(*root, &scope(ExprContext::GroupClaue, group_by_aliases));
                }
            }
            group.resolve_positions(arena, items.len())?;
        }
        for (root, context) in having
            .iter()
            .map(|root| (*root, ExprContext::HavingClause))
            .chain(
                qualify
                    .iter()
                    .map(|root| (*root, ExprContext::QualifyClause)),
            )
            .chain(
                order_by
                    .iter()
                    .map(|root| (*root, ExprContext::OrderByClause)),
            )
        {
            arena.resolve_names(root, &scope(context, all));
        }
        Ok(())
    }

    /// The expression roots of the SELECT items.
    pub(crate) fn item_roots(&self) -> impl Iterator<Item = CoreExprId> + '_ {
        self.items.iter().filter_map(|item| match item.source {
            SelectItemSource::Expr { root, .. } => Some(root),
            SelectItemSource::Star { .. } => None,
        })
    }

    /// The SELECT target that the item at `position` is, or is expanded from.
    pub(crate) fn target(&self, position: usize) -> &'a SelectTarget {
        &self.select_list[self.items[position].target]
    }

    /// The expression items and their nodes.
    pub(crate) fn item_roots_by_id(&self) -> impl Iterator<Item = (SelectItemId, CoreExprId)> + '_ {
        self.items
            .iter()
            .enumerate()
            .filter_map(|(position, item)| match item.source {
                SelectItemSource::Expr { root, .. } => Some((SelectItemId(position), root)),
                SelectItemSource::Star { .. } => None,
            })
    }

    pub(crate) fn selection(&self) -> Option<CoreExprId> {
        self.selection
    }

    pub(crate) fn group_by(&self) -> Option<&LoweredGroupBy> {
        self.group_by.as_ref()
    }

    pub(crate) fn having(&self) -> Option<CoreExprId> {
        self.having
    }

    pub(crate) fn qualify(&self) -> Option<CoreExprId> {
        self.qualify
    }

    /// The node of the ORDER BY expression at `position`.
    pub(crate) fn order_by(&self, position: usize) -> CoreExprId {
        self.order_by[position]
    }

    /// The nodes of the ORDER BY expressions.
    pub(crate) fn order_by_roots(&self) -> &[CoreExprId] {
        &self.order_by
    }

    pub(crate) fn len(&self) -> usize {
        self.items.len()
    }

    pub(crate) fn item(&self, position: usize) -> &SelectItemExpr<'a> {
        &self.items[position]
    }

    pub(crate) fn alias(&self, position: usize) -> &str {
        &self.items[position].alias
    }

    /// The aliases of all items, as WHERE sees them.
    pub(crate) fn lookup(&self) -> AliasLookup<'_> {
        AliasLookup::new(AliasTable::PreAggregate(&self.items), None)
    }

    /// The aliases that the item at `position` sees: those of the expression
    /// items before it.
    pub(crate) fn select_item_lookup(&self, position: usize) -> AliasLookup<'_> {
        AliasLookup::new(
            AliasTable::PreAggregate(&self.items),
            Some(self.expr_items_before(position)),
        )
    }

    /// The expression items before the item at `position`, whose aliases
    /// the item sees.
    pub(crate) fn expr_items_before(&self, position: usize) -> ItemPrefix<'_> {
        ItemPrefix::before(&self.expr_positions, position)
    }

    /// The aliases that GROUP BY sees: those of the items with an explicit
    /// alias. A name in GROUP BY is an input column first, see
    /// `ExprContext::name_order`.
    pub(crate) fn group_by_aliases(&self) -> AliasLookup<'_> {
        AliasLookup::new(
            AliasTable::PreAggregate(&self.items),
            Some(ItemPrefix::all(&self.aliased_positions)),
        )
    }
}

impl Binder {
    /// Lower the clauses of a SELECT after FROM and collect its items. Stars
    /// are expanded, which binds the columns; nothing else is bound. The ASTs
    /// built while binding them are moved into `ast_pool`, a handle to the
    /// pool of the statement.
    pub(crate) fn lower_select_clauses<'a>(
        &self,
        ast_pool: &'a AstPool,
        input_context: &BindContext,
        written: SelectClauses<'a>,
    ) -> Result<SelectClauseExprs<'a>> {
        let SelectClauses {
            select_list,
            selection,
            group_by,
            having,
            qualify,
            order_by,
        } = written;
        let mut clauses = SelectClauseExprs {
            arena: CoreExprArena::for_adapter(
                ast_pool,
                &FullTypeCheckAdapter::new(self.ctx.clone())?,
                &self.name_resolution_ctx,
            )?,
            select_list,
            items: Vec::with_capacity(select_list.len()),
            expr_positions: Arc::from([]),
            aliased_positions: Arc::from([]),
            selection: None,
            group_by: None,
            having: None,
            qualify: None,
            order_by: Vec::with_capacity(order_by.len()),
        };
        let mut expr_positions = Vec::new();
        let mut aliased_positions = Vec::new();
        for (target_position, target) in select_list.iter().enumerate() {
            match target {
                SelectTarget::StarColumns {
                    qualified: names,
                    column_filter,
                } => {
                    if names.len() > 3 || names.is_empty() {
                        return Err(ErrorCode::SemanticError("Unsupported indirection type"));
                    }
                    let span = match names.last() {
                        Some(Indirection::Star(span)) => *span,
                        _ => None,
                    };
                    let mut star = Vec::new();
                    self.resolve_star_columns(
                        span,
                        input_context,
                        names.as_slice(),
                        column_filter,
                        &mut star,
                    )?;
                    for item in star {
                        clauses.items.push(SelectItemExpr {
                            alias: item.alias,
                            source: SelectItemSource::Star {
                                scalar: item.scalar,
                                column: item.column,
                            },
                            target: target_position,
                        });
                    }
                }
                SelectTarget::AliasedExpr { expr, alias } => {
                    let position = clauses.items.len();
                    expr_positions.push(position);
                    if alias.is_some() {
                        aliased_positions.push(position);
                    }
                    let root = clauses.arena.lower_ast_expr(expr)?;
                    let named = clauses
                        .arena
                        .with_script_values(expr, &input_context.definition_scope)?;
                    clauses.items.push(SelectItemExpr {
                        alias: select_item_name(
                            named.as_ref().unwrap_or(expr),
                            alias,
                            &self.name_resolution_ctx,
                        ),
                        source: SelectItemSource::Expr { expr, root },
                        target: target_position,
                    });
                }
            }
        }
        if clauses.items.is_empty() {
            return Err(ErrorCode::SemanticError("SELECT with no columns"));
        }
        clauses.expr_positions = expr_positions.into();
        clauses.aliased_positions = aliased_positions.into();
        clauses.selection = selection
            .map(|expr| clauses.arena.lower_ast_expr(expr))
            .transpose()?;
        clauses.group_by = group_by
            .map(|group_by| {
                LoweredGroupBy::lower(&mut clauses.arena, group_by, clauses.items.len())
            })
            .transpose()?;
        clauses.having = having
            .map(|expr| clauses.arena.lower_ast_expr(expr))
            .transpose()?;
        clauses.qualify = qualify
            .map(|expr| clauses.arena.lower_ast_expr(expr))
            .transpose()?;
        for order in order_by {
            let root = clauses.arena.lower_ast_expr(&order.expr)?;
            clauses.order_by.push(root);
        }
        // Before the aggregates of the clauses are found, so that a UDAF
        // called in a named window is one, see `analyze_select_aggregates`.
        clauses
            .arena
            .lower_window_references(&input_context.window_definitions, &self.name_resolution_ctx);
        Ok(clauses)
    }
}

/// The aggregates of the clauses of a SELECT after FROM.
pub(crate) struct SelectAggregates {
    /// The user-defined functions they call that aggregate: UDAFs, and SQL
    /// UDFs whose body calls an aggregate function.
    pub(crate) udaf_names: HashSet<String>,
    /// Whether the SELECT list, HAVING or ORDER BY calls an aggregate
    /// function, which makes the SELECT grouped even without GROUP BY.
    pub(crate) contains_aggregate: bool,
}

impl Binder {
    /// Load the user-defined aggregate functions that the clauses call and
    /// find whether they aggregate. Nothing is bound.
    pub(crate) fn analyze_select_aggregates(
        &self,
        bind_context: &BindContext,
        clauses: &SelectClauseExprs<'_>,
    ) -> Result<SelectAggregates> {
        let arena = clauses.arena();
        let roots = || {
            clauses
                .item_roots()
                .chain(clauses.having())
                .chain(clauses.qualify())
                .chain(clauses.order_by_roots().iter().copied())
        };
        let function_names = roots()
            .flat_map(|root| arena.udf_call_names(root))
            .map(|name| normalize_identifier(name, &self.name_resolution_ctx).name)
            .collect();
        let udaf_names = self.resolve_udaf_names(bind_context, function_names)?;
        let udafs = UdafNames {
            names: &udaf_names,
            name_resolution_ctx: &self.name_resolution_ctx,
        };

        if clauses
            .qualify()
            .is_some_and(|root| arena.contains_aggregate_outside_windows(root, &udafs))
        {
            return Err(ErrorCode::SemanticError(
                "Qualify clause must not contain aggregate functions",
            ));
        }
        let contains_aggregate = clauses
            .item_roots()
            .chain(clauses.having())
            .chain(clauses.order_by_roots().iter().copied())
            .any(|root| arena.contains_grouping_aggregate(root, &udafs));
        Ok(SelectAggregates {
            udaf_names,
            contains_aggregate,
        })
    }

    /// Resolve the names of `clauses`, lowered in `input_context`, see
    /// [`SelectClauseExprs::resolve_names`]. `udaf_names` are the aggregating
    /// UDFs that `analyze_select_aggregates` found the clauses call, and
    /// `grouped` whether the SELECT is grouped.
    pub(crate) fn resolve_select_names(
        &self,
        input_context: &BindContext,
        clauses: &mut SelectClauseExprs<'_>,
        udaf_names: &HashSet<String>,
        grouped: bool,
    ) -> Result<()> {
        let udaf_scripts = Self::udaf_scripts(input_context, udaf_names);
        clauses.resolve_names(
            input_context,
            &self.name_resolution_ctx,
            &udaf_scripts,
            grouped,
        )
    }

    /// The names in `udaf_names` of UDAF scripts, loaded into the UDF cache of
    /// `bind_context` by `analyze_select_aggregates`.
    fn udaf_scripts(bind_context: &BindContext, udaf_names: &HashSet<String>) -> HashSet<String> {
        let cache = bind_context.udf_cache.read();
        udaf_names
            .iter()
            .filter(|name| {
                matches!(
                    cache.get(*name),
                    Some(Some(UserDefinedFunction {
                        definition: UDFDefinition::UDAFScript(_),
                        ..
                    }))
                )
            })
            .cloned()
            .collect()
    }

    fn resolve_udaf_names(
        &self,
        bind_context: &BindContext,
        function_names: BTreeSet<String>,
    ) -> Result<HashSet<String>> {
        let tenant = self.ctx.get_tenant();
        let provider = UserApiProvider::instance();
        let mut load = |name: &str| -> Result<Option<UserDefinedFunction>> {
            if let Some(udf) = bind_context.udf_cache.read().get(name).cloned() {
                return Ok(udf);
            }
            let udf = block_on(provider.get_udf(&tenant, name))?;
            bind_context
                .udf_cache
                .write()
                .insert(name.to_string(), udf.clone());
            Ok(udf)
        };

        let mut udaf_names = HashSet::new();
        for name in function_names {
            let Some(udf) = load(&name)? else {
                continue;
            };
            let aggregates = if udf.definition.is_aggregate() {
                true
            } else if let Some(body) = sql_udf_body(&udf, self.dialect)? {
                sql_udf_aggregates(&body, &self.name_resolution_ctx, self.dialect, &mut load, 0)?
            } else {
                false
            };
            if aggregates {
                udaf_names.insert(name);
            }
        }

        Ok(udaf_names)
    }
}
