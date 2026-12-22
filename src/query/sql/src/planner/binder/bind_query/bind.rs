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
use std::sync::Arc;

use databend_common_ast::Span;
use databend_common_ast::ast::CTE;
use databend_common_ast::ast::ColumnDefinition;
use databend_common_ast::ast::CreateOption;
use databend_common_ast::ast::CreateTableSource;
use databend_common_ast::ast::CreateTableStmt;
use databend_common_ast::ast::Engine;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::Query;
use databend_common_ast::ast::SetExpr;
use databend_common_ast::ast::TableAlias;
use databend_common_ast::ast::TableReference;
use databend_common_ast::ast::TableType;
use databend_common_ast::ast::With;
use databend_common_ast::ast::quote::NamePosition;
use databend_common_ast::visit::VisitControl;
use databend_common_ast::visit::Visitor;
use databend_common_ast::visit::VisitorMut;
use databend_common_ast::visit::Walk;
use databend_common_ast::visit::WalkMut;
use databend_common_catalog::catalog::CATALOG_DEFAULT;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::types::convert_to_type_name;
use databend_storages_common_table_meta::table::OPT_KEY_MATERIALIZED_CTE;

use crate::CteResolution;
use crate::NameResolutionContext;
use crate::normalize_identifier;
use crate::optimizer::ir::SExpr;
use crate::planner::binder::BindContext;
use crate::planner::binder::Binder;
use crate::planner::binder::scalar::ScalarBinder;
use crate::plans::BoundColumnRef;
use crate::plans::ScalarExpr;
use crate::plans::Sort;
use crate::plans::SortItem;

#[derive(Debug, Default)]
struct CTERefCounter {
    cte_ref_count: HashMap<String, usize>,
    name_resolution_ctx: NameResolutionContext,
    cte_resolution: CteResolution,
}

impl Visitor for CTERefCounter {
    type Error = !;
    type Break = ();

    fn visit_table_reference(
        &mut self,
        table_ref: &TableReference,
    ) -> std::result::Result<VisitControl, !> {
        if let TableReference::Table { table, .. } = table_ref
            && self
                .cte_resolution
                .may_reference_cte(table.database.is_some())
        {
            let table_name = normalize_identifier(&table.table, &self.name_resolution_ctx).name;
            if let Some(count) = self.cte_ref_count.get_mut(&table_name) {
                *count += 1;
            }
        }
        Ok(VisitControl::Continue)
    }
}

impl Binder {
    /// Bind `query`, which is no text of the statement although it binds in
    /// it, such as the stored definition of a materialized view or the query
    /// that reads the changes of a stream: it writes no script name, see
    /// `ScriptName`. The scope of `bind_context` is the caller's on return.
    pub(crate) fn bind_query_without_script_names(
        &mut self,
        bind_context: &mut BindContext,
        query: &Query,
    ) -> Result<(SExpr, BindContext)> {
        let scope = self.definition_scope.without_script_names();
        let previous_scope = std::mem::replace(&mut self.definition_scope, scope);
        let result = self.bind_query(bind_context, query);
        bind_context.definition_scope = previous_scope.clone();
        self.definition_scope = previous_scope;
        let (s_expr, mut query_context) = result?;
        query_context.definition_scope = self.definition_scope.clone();
        Ok((s_expr, query_context))
    }

    #[recursive::recursive]
    pub(crate) fn bind_query(
        &mut self,
        bind_context: &mut BindContext,
        query: &Query,
    ) -> Result<(SExpr, BindContext)> {
        bind_context.definition_scope = self.definition_scope.clone();
        let mut with = query.with.clone();
        bind_context.allow_virtual_column = self.is_virtual_column_rewrite_enabled();
        if self.ctx.get_settings().get_enable_auto_materialize_cte()? {
            if let Some(with) = &mut with {
                if !with.recursive {
                    self.auto_materialize_cte(with, query)?;
                }
            }
        }

        bind_context.cte_context.virtual_column_outputs.clear();
        let rewritten_body = if bind_context.allow_virtual_column {
            if let Some(with) = &mut with {
                let mut body = query.body.clone();
                let virtual_column_outputs =
                    self.rewrite_materialized_cte_virtual_columns(bind_context, with, &mut body);
                bind_context.cte_context.virtual_column_outputs = virtual_column_outputs;
                Some(body)
            } else {
                None
            }
        } else {
            None
        };
        let body = rewritten_body.as_ref().unwrap_or(&query.body);

        self.init_cte(bind_context, &with)?;

        // Extract limit and offset from query.
        let (limit, offset) = self.extract_limit_and_offset(query)?;

        // Bind query body.
        let (mut s_expr, mut bind_context) =
            self.bind_set_expr(bind_context, body, &query.order_by, limit, None)?;

        // Bind order by for `SetOperation` and `Values`.
        s_expr = self.bind_query_order_by(&mut bind_context, query, s_expr)?;

        // Bind limit.
        s_expr = self.bind_query_limit(query, s_expr, limit, offset);

        if let Some(with) = &with {
            s_expr = self.bind_materialized_cte(with, s_expr, bind_context.cte_context.clone())?;
        }

        bind_context.reset_result_column_positions();

        Ok((s_expr, bind_context))
    }

    pub(crate) fn is_virtual_column_rewrite_enabled(&self) -> bool {
        self.ctx
            .get_settings()
            .get_enable_experimental_virtual_column()
            .unwrap_or_default()
    }

    fn auto_materialize_cte(&mut self, with: &mut With, query: &Query) -> Result<()> {
        let cte_ref_count = self.compute_cte_ref_count(with, query)?;

        // Update materialization based on reference count
        for cte in with.ctes.iter_mut() {
            let table_name = self.normalize_identifier(&cte.alias.name).name;
            if let Some(count) = cte_ref_count.get(&table_name) {
                log::info!("[CTE]cte_ref_count: {table_name} {count}");
                // Materialize if referenced more than once
                cte.materialized = !cte.user_specified_materialized && *count > 1;
            }
        }

        Ok(())
    }

    #[recursive::recursive]
    pub fn compute_cte_ref_count(
        &self,
        with: &With,
        query: &Query,
    ) -> Result<HashMap<String, usize>> {
        // Initialize the count of each CTE to 0
        let mut cte_ref_count: HashMap<String, usize> = HashMap::new();
        for cte in with.ctes.iter() {
            let table_name = self.normalize_identifier(&cte.alias.name).name;
            cte_ref_count.insert(table_name, 0);
        }

        // Count the number of times each CTE is referenced in the query
        let mut visitor = CTERefCounter {
            cte_ref_count,
            name_resolution_ctx: self.name_resolution_ctx.clone(),
            cte_resolution: self.definition_scope.cte_resolution(),
        };
        query.walk(&mut visitor)?;

        Ok(visitor.cte_ref_count)
    }

    pub(crate) fn bind_query_order_by(
        &mut self,
        bind_context: &mut BindContext,
        query: &Query,
        child: SExpr,
    ) -> Result<SExpr> {
        if !matches!(
            query.body,
            SetExpr::SetOperation(_) | SetExpr::Values { .. }
        ) || query.order_by.is_empty()
        {
            return Ok(child);
        }

        let mut scalar_binder = ScalarBinder::new(
            bind_context,
            self.ctx.clone(),
            &self.name_resolution_ctx,
            self.metadata.clone(),
            &[],
        );
        let mut order_by_items = Vec::with_capacity(query.order_by.len());

        let settings = self.ctx.get_settings();
        let default_nulls_first = settings.get_nulls_first();

        for order in query.order_by.iter() {
            // A name may bind to a value, as a script name that SQL names
            // nothing by does, which is no column either.
            let column = match &order.expr {
                Expr::ColumnRef { .. } => match scalar_binder.bind(&order.expr)?.0 {
                    ScalarExpr::BoundColumnRef(BoundColumnRef { column, .. }) => Some(column),
                    _ => None,
                },
                _ => None,
            };
            let Some(column) = column else {
                return Err(
                    ErrorCode::SemanticError("can only order by column".to_string())
                        .set_span(order.expr.span()),
                );
            };
            let asc = order.asc.unwrap_or(true);
            order_by_items.push(SortItem {
                index: column.index,
                asc,
                nulls_first: order
                    .nulls_first
                    .unwrap_or_else(|| default_nulls_first(asc)),
            });
        }
        let sort_plan = Sort {
            items: order_by_items,
            limit: None,
            after_exchange: None,
            pre_projection: None,
            window_partition: None,
        };
        Ok(SExpr::create_unary(
            Arc::new(sort_plan.into()),
            Arc::new(child),
        ))
    }

    #[recursive::recursive]
    pub fn m_cte_to_temp_table(
        &mut self,
        cte: &CTE,
        cte_index: usize,
        mut with: With,
        bind_context: &BindContext,
    ) -> Result<()> {
        let binding_depth = bind_context.next_depth()?;
        let engine = if self.ctx.get_settings().get_persist_materialized_cte()? {
            Engine::Fuse
        } else {
            Engine::Memory
        };
        let query_id = self.ctx.get_id();
        let database = self.ctx.get_current_database();
        let mut table_identifier = cte.alias.name.clone();
        table_identifier.name = format!("{}${}", table_identifier.name, query_id.replace("-", ""));
        let table_name = normalize_identifier(&table_identifier, &self.name_resolution_ctx).name;
        self.m_cte_table_name.insert(
            normalize_identifier(&cte.alias.name, &self.name_resolution_ctx).name,
            table_name.clone(),
        );
        if self
            .ctx
            .is_temp_table(CATALOG_DEFAULT, &database, &table_name)
        {
            return Err(ErrorCode::Internal(format!(
                "Temporary table {:?} already exists in current session, please change the materialized CTE name",
                table_name
            )));
        }

        let mut expr_replacer = TableNameReplacer::new(
            self.ctx.get_current_catalog(),
            database.clone(),
            self.m_cte_table_name.clone(),
            self.name_resolution_ctx.clone(),
            self.definition_scope.cte_resolution(),
        );
        let mut as_query = cte.query.clone();
        with.ctes.truncate(cte_index);
        with.ctes.retain(|cte| !cte.user_specified_materialized);
        as_query.with = if !with.ctes.is_empty() {
            Some(with)
        } else {
            None
        };
        as_query.walk_mut(&mut expr_replacer)?;

        let source = if cte.alias.columns.is_empty() {
            None
        } else {
            let mut definition_context = BindContext::new();
            definition_context.binding_depth = binding_depth;
            definition_context.binding_views = bind_context.binding_views.clone();
            let (_, definition_context) = self.bind_query(&mut definition_context, &as_query)?;
            let columns = &definition_context.columns;
            if columns.len() != cte.alias.columns.len() {
                return Err(ErrorCode::Internal("Number of columns does not match"));
            }
            Some(CreateTableSource::Columns {
                columns: columns
                    .iter()
                    .zip(cte.alias.columns.iter())
                    .map(|(column, ident)| {
                        let data_type = convert_to_type_name(&column.data_type);
                        ColumnDefinition {
                            name: ident.clone(),
                            data_type,
                            expr: None,
                            check: None,
                            comment: None,
                            stats_truncate_len: None,
                        }
                    })
                    .collect(),
                opt_table_indexes: None,
                opt_column_constraints: None,
                opt_table_constraints: None,
            })
        };

        let catalog = self.ctx.get_current_catalog();
        let create_table_stmt = CreateTableStmt {
            create_option: CreateOption::Create,
            catalog: Some(self.name_resolution_ctx.resolved_identifier(
                Span::None,
                &catalog,
                NamePosition::Ident,
            )?),
            database: Some(self.name_resolution_ctx.resolved_identifier(
                Span::None,
                &database,
                NamePosition::Ident,
            )?),
            table: table_identifier,
            source,
            engine: Some(engine),
            uri_location: None,
            cluster_by: None,
            ttl: None,
            // Marks the table as query scratch space, so it does not count as
            // session state (see `TempTblMgr::has_session_scoped_tables`).
            table_options: BTreeMap::from([(
                OPT_KEY_MATERIALIZED_CTE.to_string(),
                "1".to_string(),
            )]),
            partition_by: None,
            table_properties: Default::default(),
            as_query: Some(as_query),
            table_type: TableType::Temporary,
        };

        let create_table_sql = create_table_stmt.to_string();
        log::info!("[CTE]create_table_sql: {create_table_sql}");
        if let Some(subquery_executor) = &self.subquery_executor {
            let scope = self.definition_scope.clone();
            let _ = databend_common_base::runtime::block_on(async move {
                subquery_executor
                    .execute_query_in_scope(&create_table_sql, scope)
                    .await
            })?;
        } else {
            return Err(ErrorCode::Internal("Binder's Subquery executor is not set"));
        };

        self.ctx.add_m_cte_temp_table(&database, &table_name);

        self.ctx
            .evict_table_from_cache(&catalog, &database, &table_name)
    }
}

/// Replaces references to user-specified materialized CTEs with their temporary tables.
pub struct TableNameReplacer {
    catalog: String,
    database: String,
    new_name: HashMap<String, String>,
    name_resolution_ctx: NameResolutionContext,
    cte_resolution: CteResolution,
}

impl VisitorMut for TableNameReplacer {
    type Error = ErrorCode;
    type Break = ();

    fn visit_table_reference(
        &mut self,
        table_reference: &mut TableReference,
    ) -> Result<VisitControl> {
        if let TableReference::Table {
            span, table, alias, ..
        } = table_reference
            // Must agree with `bind_table`. Under `IgnoreQualifier` the qualifier is
            // the definition's database, which need not be `self.database`.
            && self
                .cte_resolution
                .may_reference_cte(table.database.is_some())
        {
            let name = normalize_identifier(&table.table, &self.name_resolution_ctx).name;
            if let Some(new_name) = self.new_name.get(&name) {
                // In strict mode, retain the CTE name as a source alias instead of
                // rewriting column qualifiers by name. A `t.n` elsewhere may refer
                // to a real `db.t` and must not become `temporary_t.n`.
                if self.cte_resolution == CteResolution::UnqualifiedOnly && alias.is_none() {
                    *alias = Some(TableAlias {
                        name: table.table.clone(),
                        columns: vec![],
                        keep_database_name: false,
                    });
                }
                table.table.name.clone_from(new_name);
                // Temporary CTE tables live in the session namespace, not in the view.
                table.catalog = Some(self.name_resolution_ctx.resolved_identifier(
                    *span,
                    &self.catalog,
                    NamePosition::Ident,
                )?);
                table.database = Some(self.name_resolution_ctx.resolved_identifier(
                    *span,
                    &self.database,
                    NamePosition::Ident,
                )?);
            }
        }
        Ok(VisitControl::Continue)
    }

    fn visit_expr(&mut self, expr: &mut Expr) -> Result<VisitControl> {
        if let Expr::ColumnRef { column, .. } = expr
            && self.cte_resolution == CteResolution::IgnoreQualifier
            && let Some(table_identifier) = &mut column.table
            && self.replace_identifier(table_identifier)
            && let Some(database) = &mut column.database
        {
            // The table reference now names the session temporary table, so a
            // database-qualified column must follow it there.
            *database = self.name_resolution_ctx.resolved_identifier(
                database.span,
                &self.database,
                NamePosition::ColumnQualifier,
            )?;
        }
        Ok(VisitControl::Continue)
    }
}

impl TableNameReplacer {
    pub fn new(
        catalog: String,
        database: String,
        new_name: HashMap<String, String>,
        name_resolution_ctx: NameResolutionContext,
        cte_resolution: CteResolution,
    ) -> Self {
        Self {
            catalog,
            database,
            new_name,
            name_resolution_ctx,
            cte_resolution,
        }
    }

    fn replace_identifier(&mut self, identifier: &mut Identifier) -> bool {
        let name = normalize_identifier(identifier, &self.name_resolution_ctx).name;
        let Some(new_name) = self.new_name.get(&name) else {
            return false;
        };
        identifier.name.clone_from(new_name);
        true
    }
}

#[cfg(test)]
mod tests {
    use databend_common_ast::ast::Statement;
    use databend_common_ast::parser::Dialect;
    use databend_common_ast::parser::parse_sql;
    use databend_common_ast::parser::tokenize_sql;

    use super::*;

    fn parse_query(sql: &str) -> Box<Query> {
        let tokens = tokenize_sql(sql).unwrap();
        let (Statement::Query(query), _) = parse_sql(&tokens, Dialect::PostgreSQL).unwrap() else {
            panic!("expected a query");
        };
        query
    }

    #[test]
    fn test_cte_ref_counter_legacy_mode() {
        let query = parse_query("WITH t AS (SELECT 1) SELECT * FROM db.t a, db.t b, t c");
        for (cte_resolution, expected) in [
            (CteResolution::UnqualifiedOnly, 1),
            (CteResolution::IgnoreQualifier, 3),
        ] {
            let mut counter = CTERefCounter {
                cte_ref_count: [("t".to_string(), 0)].into(),
                cte_resolution,
                ..Default::default()
            };
            let Ok(_) = query.walk(&mut counter);
            assert_eq!(counter.cte_ref_count["t"], expected);
        }
    }

    #[test]
    fn test_materialized_cte_replacer_legacy_mode() {
        // The temporary table lives in the session database, which need not be the
        // database that a legacy definition used to qualify its CTE references.
        for (cte_resolution, expected) in [
            (
                CteResolution::UnqualifiedOnly,
                "SELECT t.n, view_db.t.n, other.t.n FROM default.session_db.t_temp AS t, view_db.t, other.t",
            ),
            (
                CteResolution::IgnoreQualifier,
                "SELECT t_temp.n, session_db.t_temp.n, session_db.t_temp.n FROM default.session_db.t_temp, default.session_db.t_temp, default.session_db.t_temp",
            ),
        ] {
            let mut query =
                parse_query("SELECT t.n, view_db.t.n, other.t.n FROM t, view_db.t, other.t");
            let mut replacer = TableNameReplacer::new(
                "default".to_string(),
                "session_db".to_string(),
                [("t".to_string(), "t_temp".to_string())].into(),
                NameResolutionContext::default(),
                cte_resolution,
            );
            query.walk_mut(&mut replacer).unwrap();
            assert_eq!(query.to_string(), expected);
        }
    }
}
