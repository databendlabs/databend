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

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_ast::Span;
use databend_common_ast::ast::ColumnFilter;
use databend_common_ast::ast::ColumnID;
use databend_common_ast::ast::ColumnRef;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::FunctionCall;
use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::Indirection;
use databend_common_ast::ast::LambdaArgument;
use databend_common_ast::ast::Literal;
use databend_common_ast::ast::SelectTarget;
use databend_common_ast::parser::parse_expr;
use databend_common_ast::parser::tokenize_sql;
use databend_common_ast::visit::VisitControl;
use databend_common_ast::visit::VisitorMut;
use databend_common_ast::visit::WalkMut;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::Scalar;
use itertools::Itertools;

use super::AggregateInfo;
use super::grouped_select::SelectItemForms;
use super::grouped_select::SelectItems;
use super::select_clauses::SelectClauses;
use super::select_clauses::SelectItemSource;
use crate::AstPool;
use crate::ColumnEntry;
use crate::DefinitionScope;
use crate::NameResolutionContext;
use crate::Symbol;
use crate::TypeChecker;
use crate::WindowChecker;
use crate::binder::AliasLookup;
use crate::binder::AliasTable;
use crate::binder::ExprContext;
use crate::binder::Visibility;
use crate::binder::select::SelectItem;
use crate::binder::select::SelectList;
use crate::binder::window::WindowInfo;
use crate::optimizer::ir::SExpr;
use crate::planner::binder::BindContext;
use crate::planner::binder::Binder;
use crate::planner::binder::ColumnBinding;
use crate::planner::binder::SelectClauseExprs;
use crate::planner::binder::scalar::ScalarBinder;
use crate::planner::semantic::column_masking_policy;
use crate::planner::semantic::compare_table_name;
use crate::planner::semantic::normalize_identifier;
use crate::plans::BoundColumnRef;
use crate::plans::EvalScalar;
use crate::plans::ScalarExpr;
use crate::plans::ScalarItem;
use crate::plans::SubqueryExpr;
use crate::plans::SubqueryType;
use crate::plans::VisitorMut as _;

struct RemoveIdentifierQuote<'a> {
    definition_scope: &'a DefinitionScope,
}

impl VisitorMut for RemoveIdentifierQuote<'_> {
    type Error = !;
    type Break = ();

    fn visit_expr(&mut self, expr: &mut Expr) -> std::result::Result<VisitControl, !> {
        if let Expr::ColumnRef {
            column:
                ColumnRef {
                    table,
                    column: ColumnID::Name(column),
                    ..
                },
            ..
        } = expr
            && let Some(value) = self.definition_scope.script_var_ref(table.as_ref(), column)
        {
            *expr = value.clone();
        }
        Ok(VisitControl::Continue)
    }

    fn visit_identifier(&mut self, ident: &mut Identifier) -> std::result::Result<VisitControl, !> {
        if !ident.is_hole() && !ident.is_variable() {
            ident.quote = None;
            ident.name = ident.name.to_lowercase();
        }
        Ok(VisitControl::Continue)
    }
}

/// A column that `*` expands to: its name, the expression it binds to, which
/// is not the column itself for a computed or masked column, and the column.
pub(super) struct StarColumn {
    pub(super) alias: String,
    pub(super) scalar: ScalarExpr,
    pub(super) column: Symbol,
}

pub struct SelectInfo {
    pub(super) source_scalars: HashMap<Symbol, ScalarItem>,
    pub(super) projection_scalars: HashMap<Symbol, ScalarItem>,
    pub(super) columns: Vec<ColumnBinding>,
}

pub(super) struct ProjectionPlanInput {
    pub items: Vec<ScalarItem>,
    pub output_columns: Vec<ColumnBinding>,
}

pub(super) struct DistinctPlanInput {
    pub pre_distinct_items: Vec<ScalarItem>,
    pub group_items: Vec<ScalarItem>,
}

impl SelectInfo {
    pub(super) fn from_columns(columns: Vec<ColumnBinding>) -> Self {
        Self {
            source_scalars: HashMap::new(),
            projection_scalars: HashMap::new(),
            columns,
        }
    }

    pub fn column_count(&self) -> usize {
        self.columns.len()
    }

    pub(super) fn column_at(&self, index: usize) -> Option<&ColumnBinding> {
        self.columns.get(index)
    }

    pub(super) fn into_projection_plan(self) -> Result<ProjectionPlanInput> {
        let SelectInfo {
            projection_scalars,
            columns,
            ..
        } = self;
        let mut output_columns = columns;
        let mut items = projection_scalars.into_values().collect::<Vec<_>>();

        for item in &items {
            if let Some(column) = output_columns
                .iter_mut()
                .find(|column| column.index == item.index)
            {
                column.data_type = Box::new(item.scalar.data_type().into_owned());
            }
        }

        items.sort_by_key(|item| item.index);
        Ok(ProjectionPlanInput {
            items,
            output_columns,
        })
    }

    pub(super) fn take_distinct_plan(&mut self, span: Span) -> DistinctPlanInput {
        let pre_distinct_items = self
            .projection_scalars
            .drain()
            .map(|(_, item)| item)
            .collect::<Vec<_>>();
        let group_items = self
            .columns
            .iter()
            .map(|column| ScalarItem {
                scalar: ScalarExpr::BoundColumnRef(BoundColumnRef {
                    span,
                    column: column.clone(),
                }),
                index: column.index,
            })
            .collect();

        DistinctPlanInput {
            pre_distinct_items,
            group_items,
        }
    }

    pub(super) fn source_scalar_item(&self, index: Symbol) -> Option<&ScalarItem> {
        self.source_scalars.get(&index)
    }

    pub(super) fn insert_scalar(&mut self, source_item: ScalarItem, projection_item: ScalarItem) {
        self.source_scalars.insert(source_item.index, source_item);
        self.projection_scalars
            .insert(projection_item.index, projection_item);
    }

    pub(super) fn rebuild_projection_items<F>(&mut self, mut prepare_item: F) -> Result<()>
    where F: FnMut(&ScalarItem) -> Result<ScalarItem> {
        self.projection_scalars.clear();
        for source_item in self.source_scalars.values() {
            let projection_item = prepare_item(source_item)?;
            self.projection_scalars
                .insert(projection_item.index, projection_item);
        }
        Ok(())
    }
}

impl Binder {
    pub(super) fn prepare_select_output_scalar(
        &self,
        bind_context: &BindContext,
        scalar: &ScalarExpr,
    ) -> Result<ScalarExpr> {
        let mut scalar = scalar.clone();
        let mut window_checker = WindowChecker::new(bind_context);
        window_checker.visit(&mut scalar)?;
        Ok(scalar)
    }

    pub(super) fn prepare_select_output_item(
        &self,
        bind_context: &BindContext,
        item: &ScalarItem,
    ) -> Result<ScalarItem> {
        Ok(ScalarItem {
            scalar: self.prepare_select_output_scalar(bind_context, &item.scalar)?,
            index: item.index,
        })
    }

    pub(crate) fn refresh_select_output(
        &self,
        bind_context: &BindContext,
        select_info: &mut SelectInfo,
    ) -> Result<()> {
        select_info
            .rebuild_projection_items(|item| self.prepare_select_output_item(bind_context, item))
    }

    /// Resolve which output slot a select item should project.
    ///
    /// Aggregate/UDAF/window analysis may already have registered a reusable slot for
    /// the item. Projection only decides whether to reuse that slot or allocate a new
    /// derived column; it does not perform aggregate/window semantic analysis.
    fn resolve_projection_column_binding(
        &mut self,
        agg_info: &AggregateInfo,
        window_info: &WindowInfo,
        item: &SelectItem<'_>,
    ) -> Result<ColumnBinding> {
        // A key of grouping sets is bound to its nullable output; an item that
        // equals the input of a key without being bound to it, e.g. a
        // constant, is evaluated after the aggregate and keeps its type.
        let column_binding = match &item.scalar {
            // A masked column that an item reads as it is is the result of a
            // policy, which may be a parameter of it, read unmasked, see
            // `TypeChecker::apply_masking_policy`. The output is a column of
            // its own: with the symbol of the base column, a query over this
            // one would mask it again.
            ScalarExpr::BoundColumnRef(column_ref)
                if column_masking_policy(
                    &self.metadata.read(),
                    self.dialect,
                    column_ref.column.index,
                )
                .is_some() =>
            {
                self.create_derived_column_binding(
                    item.alias.clone(),
                    item.scalar.data_type().into_owned(),
                )
            }
            ScalarExpr::BoundColumnRef(column_ref) => {
                let mut column_binding = column_ref.column.clone();
                // A virtual column explicitly projected by the SELECT list must be visible.
                // Generated hidden CTE outputs are marked invisible separately at the CTE
                // boundary. Preserve the original visibility for every other column kind.
                column_binding.column_name = item.alias.clone();
                if matches!(
                    self.metadata.read().column(column_binding.index),
                    ColumnEntry::VirtualColumn(_)
                ) {
                    column_binding.visibility = Visibility::Visible;
                }
                column_binding
            }
            ScalarExpr::AggregateFunction(agg) => agg_info
                .lookup_aggregate_function_column(agg, &item.alias)
                .unwrap(),
            ScalarExpr::UDAFCall(udaf) => {
                agg_info.lookup_udaf_call_column(udaf, &item.alias).unwrap()
            }
            ScalarExpr::WindowFunction(win) => {
                window_info.lookup_window_column(win, &item.alias).unwrap()
            }
            _ => self.create_derived_column_binding(
                item.alias.clone(),
                item.scalar.data_type().into_owned(),
            ),
        };

        Ok(column_binding)
    }

    pub fn analyze_projection(
        &mut self,
        bind_context: &BindContext,
        select_list: &SelectList,
    ) -> Result<SelectInfo> {
        let mut columns = Vec::with_capacity(select_list.items.len());
        let mut source_scalars = HashMap::new();
        let mut projection_scalars = HashMap::new();
        for item in select_list.items.iter() {
            let column_binding = self.resolve_projection_column_binding(
                &bind_context.aggregate_info,
                &bind_context.windows,
                item,
            )?;
            let mut source_scalar = item.scalar.clone();
            if let ScalarExpr::SubqueryExpr(SubqueryExpr {
                typ,
                projection_index,
                contain_agg,
                ..
            }) = &mut source_scalar
                && *typ == SubqueryType::Any
            {
                *projection_index = Some(column_binding.index);
                *contain_agg = None;
            }
            let source_item = ScalarItem {
                scalar: source_scalar,
                index: column_binding.index,
            };
            let projection_item = self.prepare_select_output_item(bind_context, &source_item)?;
            let mut column_binding = column_binding;
            column_binding.data_type = Box::new(projection_item.scalar.data_type().into_owned());
            source_scalars.insert(source_item.index, source_item);
            projection_scalars.insert(projection_item.index, projection_item);
            columns.push(column_binding);
        }

        Ok(SelectInfo {
            source_scalars,
            projection_scalars,
            columns,
        })
    }

    pub fn bind_projection(
        &mut self,
        bind_context: &mut BindContext,
        select_info: SelectInfo,
        child: SExpr,
    ) -> Result<SExpr> {
        bind_context.expr_context = ExprContext::SelectClause;
        let plan = select_info.into_projection_plan()?;
        let eval_scalar = EvalScalar { items: plan.items };
        let new_expr = SExpr::create_unary(Arc::new(eval_scalar.into()), Arc::new(child));
        bind_context.columns = plan.output_columns;
        Ok(new_expr)
    }

    /// Bind a SELECT list that is not part of a SELECT statement, e.g. the
    /// select list of a COPY transform. It is lowered and bound like the
    /// SELECT list of a query without aggregates, see
    /// [`Self::bind_select_list`].
    pub fn normalize_select_list<'a>(
        &mut self,
        ast_pool: &'a AstPool,
        input_context: &mut BindContext,
        select_list: &'a [SelectTarget],
    ) -> Result<SelectList<'a>> {
        let mut clauses = self.lower_select_clauses(ast_pool, input_context, SelectClauses {
            select_list,
            ..Default::default()
        })?;
        self.resolve_select_names(input_context, &mut clauses, &HashSet::new(), false)?;
        let mut forms = SelectItemForms::new(&clauses);
        self.bind_select_list(input_context, &clauses, &mut forms)
    }

    /// Bind the SELECT items collected in `clauses` by `lower_select_clauses`.
    ///
    /// In a grouped query the list is bound after the keys are known, within
    /// the grouping scope, so that every expression over a key binds to the
    /// key output; `forms` holds the pre-aggregate forms that GROUP BY and
    /// WHERE refer to, see `grouped_select.rs`. Without a grouping scope the
    /// items are bound as they are, and no item has a pre-aggregate form.
    pub(crate) fn bind_select_list<'a>(
        &mut self,
        input_context: &mut BindContext,
        clauses: &SelectClauseExprs<'a>,
        forms: &mut SelectItemForms,
    ) -> Result<SelectList<'a>> {
        input_context.expr_context = ExprContext::SelectClause;

        let grouped = input_context.grouping_key_scope.is_some();
        let mut pre_group = SelectItems::new(clauses, forms);
        let select_item_keys = input_context.aggregate_info.select_item_keys().to_vec();
        let mut output = SelectList::default();
        // The bound items before the current one by position, whose aliases
        // later expression items see, so that an alias resolves to the
        // pre-aggregate form of its item where needed.
        let mut prev_items = Vec::with_capacity(clauses.len());

        for position in 0..clauses.len() {
            let item = clauses.item(position);
            // An item that GROUP BY refers to by position or alias is the key.
            let is_key = select_item_keys.contains(&position);
            let scalar = match &item.source {
                SelectItemSource::Star { scalar, column } if grouped => {
                    bind_grouped_star_item(input_context, scalar, *column, is_key)?
                }
                SelectItemSource::Star { scalar, .. } => scalar.clone(),
                SelectItemSource::Expr { expr, .. } => {
                    let key = is_key
                        .then(|| pre_group.bound_form(position))
                        .flatten()
                        .and_then(|form| {
                            input_context
                                .aggregate_info
                                .lookup_grouping_key_output(&form)
                        });
                    if let Some(column) = key {
                        BoundColumnRef {
                            span: expr.span(),
                            column,
                        }
                        .into()
                    } else {
                        let mut type_checker = TypeChecker::try_create_with_aliases(
                            input_context,
                            self.ctx.clone(),
                            &self.name_resolution_ctx,
                            self.metadata.clone(),
                            AliasLookup::new(
                                AliasTable::Bound(&prev_items),
                                Some(clauses.expr_items_before(position)),
                            ),
                            false,
                        )?;
                        type_checker.set_select_items(pre_group.reborrow());
                        type_checker.resolve_select_item(position)?.0
                    }
                }
            };

            prev_items.push((item.alias.clone(), scalar.clone()));
            output.items.push(SelectItem {
                select_target: clauses.target(position),
                scalar,
                alias: item.alias.clone(),
            });
        }
        Ok(output)
    }

    fn build_star_column(
        &self,
        span: Span,
        input_context: &BindContext,
        column_binding: ColumnBinding,
    ) -> Result<StarColumn> {
        let scalar = match column_binding.virtual_expr {
            Some(virtual_expr) => {
                let mut input_context = input_context.clone();
                input_context.allow_virtual_column = false;
                let mut scalar_binder = ScalarBinder::new(
                    &mut input_context,
                    self.ctx.clone(),
                    &self.name_resolution_ctx,
                    self.metadata.clone(),
                    &[],
                );
                let sql_tokens = tokenize_sql(virtual_expr.as_str())?;
                let expr = parse_expr(&sql_tokens, self.dialect)?;

                let resolved = scalar_binder.bind(&expr)?;
                crate::binder::widen_virtual_expr_to_declared_type(
                    resolved,
                    &column_binding.data_type,
                )
                .0
            }
            None => {
                let policy = {
                    let metadata = self.metadata.read();
                    column_masking_policy(&metadata, self.dialect, column_binding.index)
                };
                let mut scalar = ScalarExpr::BoundColumnRef(BoundColumnRef {
                    span,
                    column: column_binding.clone(),
                });
                // A masked column is masked as a column written by name is, see
                // `TypeChecker::apply_masking_policy`.
                if let Some(policy) = policy {
                    let mut input_context = input_context.clone();
                    let mut type_checker = TypeChecker::try_create(
                        &mut input_context,
                        self.ctx.clone(),
                        &self.name_resolution_ctx,
                        self.metadata.clone(),
                        &[],
                        false,
                    )?;
                    if let Some(masked) =
                        type_checker.apply_masking_policy(&column_binding, policy)?
                    {
                        scalar = masked.0;
                    }
                }
                scalar
            }
        };

        Ok(StarColumn {
            alias: column_binding.column_name,
            scalar,
            column: column_binding.index,
        })
    }

    pub(super) fn resolve_star_columns(
        &self,
        span: Span,
        input_context: &BindContext,
        names: &[Indirection],
        column_filter: &Option<ColumnFilter>,
        output: &mut Vec<StarColumn>,
    ) -> Result<()> {
        let excludes = column_filter.as_ref().and_then(|c| c.get_excludes());
        let mut to_exclude_columns = HashSet::new();
        if let Some(excludes) = excludes {
            for ex in excludes.iter() {
                let exclude = normalize_identifier(ex, &self.name_resolution_ctx).name;
                if to_exclude_columns.contains(&exclude) {
                    return Err(ErrorCode::SemanticError(format!(
                        "Duplicate entry `{exclude}` in EXCLUDE list"
                    )));
                }
                to_exclude_columns.insert(exclude);
            }
        }

        let mut excluded_columns = HashSet::new();

        let lambda = column_filter.as_ref().and_then(|c| c.get_lambda());

        let mut database = None;
        let mut table = None;
        if names.len() == 2 {
            if let Indirection::Identifier(ident) = &names[0] {
                table = Some(normalize_identifier(ident, &self.name_resolution_ctx).name);
            }
        } else if names.len() == 3 {
            if let Indirection::Identifier(ident) = &names[0] {
                database = Some(normalize_identifier(ident, &self.name_resolution_ctx).name);
            }
            if let Indirection::Identifier(ident) = &names[1] {
                table = Some(normalize_identifier(ident, &self.name_resolution_ctx).name);
            }
        }

        let mut match_database = false;
        let mut match_table = false;
        let star = table.is_none();
        let mut column_ids = Vec::new();
        let mut column_names = Vec::new();

        let mut adds = 0;

        for column_binding in input_context.all_column_bindings() {
            if column_binding.visibility != Visibility::Visible {
                continue;
            }

            match (&database, &column_binding.database_name) {
                (Some(t1), Some(t2)) if t1 != t2 => {
                    continue;
                }
                (Some(_), None) => continue,
                _ => {}
            }

            match_database = true;

            match (&table, &column_binding.table_name) {
                (Some(t1), Some(t2)) if !compare_table_name(t1, t2, &self.name_resolution_ctx) => {
                    continue;
                }
                (Some(_), None) => continue,
                _ => {}
            }

            match_table = true;

            if to_exclude_columns.contains(&column_binding.column_name) {
                excluded_columns.insert(column_binding.column_name.clone());
                continue;
            }

            // TODO: yangxiufeng refactor it with InVisible
            if star
                && column_binding.column_name.starts_with("_$")
                && column_binding.database_name == Some("system".to_string())
                && column_binding.table_name == Some("stage".to_string())
            {
                return Err(ErrorCode::SemanticError(
                    "select * from file only support Parquet format",
                ));
            }

            if lambda.is_some() {
                column_ids.push(column_binding.index);
                column_names.push(column_binding.column_name.clone())
            } else {
                output.push(self.build_star_column(span, input_context, column_binding.clone())?);
                adds += 1;
            }
        }

        for exclude in to_exclude_columns {
            if !excluded_columns.contains(&exclude) {
                return Err(ErrorCode::SemanticError(format!(
                    "Column `{exclude}` in EXCLUDE list not found in FROM clause"
                )));
            }
        }

        if let Some(database) = database {
            if !match_database {
                return Err(ErrorCode::UnknownDatabase(format!(
                    "Unknown database `{}` from bind context",
                    database,
                ))
                .set_span(span));
            }
        }

        if let Some(table) = &table {
            if !match_table {
                return Err(ErrorCode::UnknownTable(format!(
                    "Unknown table `{}` from bind context",
                    table,
                ))
                .set_span(span));
            }
        }

        // apply lambda expression
        if lambda.is_some() {
            let input_array = Expr::Array {
                span,
                exprs: column_names
                    .into_iter()
                    .map(|x| Expr::Literal {
                        span,
                        value: Literal::String(x),
                    })
                    .collect_vec(),
            };

            let expr = Expr::FunctionCall {
                span,
                func: FunctionCall {
                    name: Identifier::from_name(span, "array_apply"),
                    args: vec![input_array],
                    lambda: lambda.cloned().map(LambdaArgument::Lambda),
                    distinct: false,
                    params: vec![],
                    order_by: vec![],
                    filter: None,
                    window: None,
                },
            };

            let mut temp_ctx = BindContext::new();
            // The lambda is statement text, so it may hold script variable references.
            temp_ctx.definition_scope = input_context.definition_scope.clone();
            let mut type_checker = TypeChecker::try_create(
                &mut temp_ctx,
                self.ctx.clone(),
                &self.name_resolution_ctx,
                self.metadata.clone(),
                &[],
                true,
            )?;
            let (scalar, _) = *type_checker.resolve(&expr)?;
            match scalar.constant_value(&self.ctx.get_function_context()?) {
                Some((Scalar::Array(Column::Boolean(bitmap)), _)) => {
                    let mut new_column_idx = Vec::new();
                    for (index, val) in bitmap.iter().enumerate() {
                        if val {
                            new_column_idx.push(column_ids[index]);
                        }
                    }

                    adds += new_column_idx.len();

                    for column_binding in input_context
                        .all_column_bindings()
                        .iter()
                        .filter(|x| new_column_idx.contains(&x.index))
                    {
                        output.push(self.build_star_column(
                            span,
                            input_context,
                            column_binding.clone(),
                        )?);
                    }
                }
                new_expr => {
                    return Err(ErrorCode::SemanticError(format!(
                        "Column lambda expression must be constant folded: {:?}",
                        new_expr
                    ))
                    .set_span(span));
                }
            }
        }

        if adds == 0 {
            return Err(ErrorCode::SemanticError("SELECT with no columns"));
        }

        Ok(())
    }
}

/// The name of a SELECT item: its alias, or a name derived from the expression,
/// with script variable references read as their values.
pub(super) fn select_item_name(
    expr: &Expr,
    alias: &Option<Identifier>,
    definition_scope: &DefinitionScope,
    name_resolution_ctx: &NameResolutionContext,
) -> String {
    match (expr, alias) {
        (
            Expr::ColumnRef {
                column:
                    ColumnRef {
                        table,
                        column: ColumnID::Name(column),
                        ..
                    },
                ..
            },
            None,
        ) if definition_scope
            .script_var_ref(table.as_ref(), column)
            .is_none() =>
        {
            normalize_identifier(column, name_resolution_ctx).name
        }
        (
            Expr::Cast {
                expr: internal_expr,
                ..
            },
            None,
        ) => select_item_name(
            internal_expr.as_ref(),
            &None,
            definition_scope,
            name_resolution_ctx,
        ),
        (_, Some(alias)) => normalize_identifier(alias, name_resolution_ctx).name,
        _ => {
            let mut expr = expr.clone();
            let mut remove_quote_visitor = RemoveIdentifierQuote { definition_scope };
            expr.walk_mut(&mut remove_quote_visitor).unwrap();
            format!("{:#}", expr)
        }
    }
}

/// Bind a column expanded from `*` in a grouped SELECT, the column `column`
/// bound to `scalar`. It is built without the type checker, which matches the
/// other items to keys: a key binds to the key output, as does a column that
/// is a key of grouping sets, or whose expression is an ordinary key, and any
/// other column must be a key output.
fn bind_grouped_star_item(
    input_context: &BindContext,
    scalar: &ScalarExpr,
    column: Symbol,
    is_key: bool,
) -> Result<ScalarExpr> {
    let mut scalar = scalar.clone();
    let aggregate_info = &input_context.aggregate_info;
    let key_identities = input_context
        .grouping_key_scope
        .as_ref()
        .and_then(|scope| scope.key_identities.as_ref());
    let output = if is_key {
        aggregate_info.lookup_grouping_key_output(&scalar)
    } else if let Some(identities) = key_identities {
        identities
            .column_key(column)
            .and_then(|key| aggregate_info.grouping_key_output(key))
    } else {
        None
    };
    if let Some(column) = output {
        scalar = BoundColumnRef {
            span: scalar.span(),
            column,
        }
        .into();
    }
    let used_columns = scalar.used_columns();
    if let Some(column) = input_context.columns.iter().find(|column| {
        used_columns.contains(&column.index) && !aggregate_info.is_grouping_key_output(column.index)
    }) {
        return Err(ErrorCode::SemanticError(format!(
            "column \"{}\" must appear in the GROUP BY clause or be used in an aggregate function",
            column.column_name,
        ))
        .set_span(scalar.span()));
    }
    Ok(scalar)
}
