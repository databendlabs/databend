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

use databend_common_ast::ast::AlterViewStmt;
use databend_common_ast::ast::CreateViewStmt;
use databend_common_ast::ast::DescribeViewStmt;
use databend_common_ast::ast::DropViewStmt;
use databend_common_ast::ast::FormatOptions;
use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::Indirection;
use databend_common_ast::ast::Query;
use databend_common_ast::ast::RefreshLineageStmt;
use databend_common_ast::ast::SelectStmt;
use databend_common_ast::ast::SelectTarget;
use databend_common_ast::ast::SetExpr;
use databend_common_ast::ast::ShowLimit;
use databend_common_ast::ast::ShowViewsStmt;
use databend_common_ast::ast::Statement;
use databend_common_ast::ast::TableAlias;
use databend_common_ast::ast::TableReference;
use databend_common_ast::ast::format_sql;
use databend_common_ast::ast::quote::NamePosition;
use databend_common_ast::ast::quote::QuotedIdent;
use databend_common_ast::ast::quote::QuotedString;
use databend_common_ast::visit::WalkMut;
use databend_common_exception::Result;
use databend_common_expression::DataField;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::types::DataType;
use log::debug;
use log::warn;

use crate::BindContext;
use crate::DefinitionScope;
use crate::SelectBuilder;
use crate::ViewRewriter;
use crate::binder::Binder;
use crate::binder::lineage_enabled;
use crate::planner::semantic::normalize_identifier;
use crate::plans::CreateViewPlan;
use crate::plans::DescribeViewPlan;
use crate::plans::DropViewPlan;
use crate::plans::Plan;
use crate::plans::RefreshLineagePlan;
use crate::plans::RefreshLineageSelector;
use crate::plans::RewriteKind;

impl Binder {
    pub(in crate::planner::binder) fn bind_refresh_lineage(
        &self,
        stmt: &RefreshLineageStmt,
    ) -> Plan {
        Plan::RefreshLineage(Box::new(RefreshLineagePlan {
            selector: RefreshLineageSelector::AllViews,
            dry_run: stmt.dry_run,
        }))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_create_view(
        &mut self,
        stmt: &CreateViewStmt,
    ) -> Result<Plan> {
        let CreateViewStmt {
            create_option,
            catalog,
            database,
            view,
            columns,
            query,
        } = stmt;
        let mut query = *query.clone();
        let tenant = self.ctx.get_tenant();
        let (catalog, database, view_name) =
            self.normalize_object_identifier_triple(catalog, database, view);
        let column_names = columns
            .iter()
            .map(|ident| normalize_identifier(ident, &self.name_resolution_ctx).name)
            .collect::<Vec<_>>();
        let mut visitor = ViewRewriter::new(&database, self.name_resolution_ctx.clone());
        query.walk_mut(&mut visitor)?;
        let subquery = format_sql(&query, FormatOptions::PERSISTED)?;
        let definition = if column_names.is_empty() {
            subquery.clone()
        } else {
            let definition = view_definition_with_columns(
                &query,
                self.name_resolution_ctx.resolved_identifier(
                    view.span,
                    &view_name,
                    NamePosition::AfterAs,
                )?,
                column_names
                    .iter()
                    .map(|name| {
                        self.name_resolution_ctx.resolved_identifier(
                            None,
                            name,
                            NamePosition::Ident,
                        )
                    })
                    .collect::<Result<_>>()?,
            );
            format_sql(&definition, FormatOptions::PERSISTED)?
        };
        let query_plan = if lineage_enabled() {
            match self.view_query_plan(&query, &catalog, &database).await {
                Ok(plan) => Some(Box::new(plan)),
                Err(error) => {
                    warn!("Failed to bind CREATE VIEW query for lineage: {:?}", error);
                    None
                }
            }
        } else {
            None
        };

        let plan = CreateViewPlan {
            create_option: create_option.clone().into(),
            tenant,
            catalog,
            database,
            view_name,
            column_names,
            subquery,
            definition,
            query_plan,
        };
        Ok(Plan::CreateView(plan.into()))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_alter_view(
        &mut self,
        stmt: &AlterViewStmt,
    ) -> Result<Plan> {
        let _ = stmt;
        // View dependencies are tracked from the stored query. Changing the
        // definition or output columns in place would require rewriting lineage
        // metadata and makes rename/restore semantics harder to reason about.
        // TODO: support ALTER VIEW <name> RENAME TO <new_name>.
        Err(databend_common_exception::ErrorCode::Unimplemented(
            "ALTER VIEW does not support changing the view query",
        ))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_drop_view(
        &mut self,
        stmt: &DropViewStmt,
    ) -> Result<Plan> {
        let DropViewStmt {
            if_exists,
            catalog,
            database,
            view,
        } = stmt;

        let tenant = self.ctx.get_tenant();
        let (catalog, database, view_name) =
            self.normalize_object_identifier_triple(catalog, database, view);
        let plan = DropViewPlan {
            if_exists: *if_exists,
            tenant,
            catalog,
            database,
            view_name,
        };
        Ok(Plan::DropView(plan.into()))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_show_views(
        &mut self,
        bind_context: &mut BindContext,
        stmt: &ShowViewsStmt,
    ) -> Result<Plan> {
        let ShowViewsStmt {
            catalog,
            database,
            full,
            limit,
            with_history,
        } = stmt;

        let database = self.check_database_exist(catalog, database).await?;

        let mut select_builder = if stmt.with_history {
            SelectBuilder::from("default.system.views_with_history")
        } else {
            SelectBuilder::from("default.system.views")
        };

        if *full {
            select_builder
                .with_column("name AS Views")
                .with_column("database AS Database")
                .with_column("catalog AS Catalog")
                .with_column("owner")
                .with_column("engine")
                .with_column("created_on AS create_time")
                .with_column("view_query");
        } else {
            select_builder.with_column(format!(
                "name AS {}",
                QuotedIdent(format!("Views_in_{database}"), '`')
            ));
        }

        if *with_history {
            select_builder.with_column("dropped_on AS drop_time");
        }

        select_builder
            .with_order_by("catalog")
            .with_order_by("database")
            .with_order_by("name");

        select_builder.with_filter(format!("database = {}", QuotedString(&database, '\'')));

        let catalog_name = match catalog {
            None => self.ctx.get_current_catalog(),
            Some(ident) => {
                let catalog = normalize_identifier(ident, &self.name_resolution_ctx).name;
                self.ctx.get_catalog(&catalog).await?;
                catalog
            }
        };

        select_builder.with_filter(format!("catalog = {}", QuotedString(&catalog_name, '\'')));
        let query = match limit {
            None => select_builder.build(),
            Some(ShowLimit::Like { pattern }) => {
                select_builder.with_filter(format!("name LIKE {}", QuotedString(pattern, '\'')));
                select_builder.build()
            }
            Some(ShowLimit::Where { selection }) => {
                select_builder.with_filter_expr(selection)?;
                select_builder.build()
            }
        };
        debug!("show views rewrite to: {:?}", query);
        self.bind_rewrite_to_query(
            bind_context,
            query.as_str(),
            RewriteKind::ShowTables(catalog_name, database),
        )
        .await
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_describe_view(
        &mut self,
        stmt: &DescribeViewStmt,
    ) -> Result<Plan> {
        let DescribeViewStmt {
            catalog,
            database,
            view,
        } = stmt;

        let (catalog, database, view_name) =
            self.normalize_object_identifier_triple(catalog, database, view);
        let schema = DataSchemaRefExt::create(vec![
            DataField::new("Field", DataType::String),
            DataField::new("Type", DataType::String),
            DataField::new("Null", DataType::String),
            DataField::new("Default", DataType::String),
            DataField::new("Extra", DataType::String),
        ]);

        Ok(Plan::DescribeView(Box::new(DescribeViewPlan {
            catalog,
            database,
            view_name,
            schema,
        })))
    }
    async fn view_query_plan(
        &mut self,
        query: &databend_common_ast::ast::Query,
        catalog: &str,
        database: &str,
    ) -> Result<Plan> {
        let stmt = Statement::Query(Box::new(query.clone()));
        let mut bind_context = BindContext::new();
        // A newly created definition binds in its own namespace with strict CTE
        // resolution, even when it is planned from a legacy-definition reader.
        let previous = std::mem::replace(
            &mut self.definition_scope,
            DefinitionScope::in_namespace(catalog.to_string(), database.to_string()),
        );
        let result = self.bind_statement(&mut bind_context, &stmt).await;
        self.definition_scope = previous;
        result
    }
}

/// `SELECT * FROM (<query>) AS <alias>(<columns>)`: the query of a view whose columns
/// are renamed to `columns`.
///
/// It is built as an AST and written like the query, so that every name in it is one
/// identifier of the stored text.
fn view_definition_with_columns(
    query: &Query,
    alias: Identifier,
    columns: Vec<Identifier>,
) -> Query {
    Query {
        span: None,
        with: None,
        body: SetExpr::Select(Box::new(SelectStmt {
            span: None,
            hints: None,
            distinct: false,
            top_n: None,
            select_list: vec![SelectTarget::StarColumns {
                qualified: vec![Indirection::Star(None)],
                column_filter: None,
            }],
            from: vec![TableReference::Subquery {
                span: None,
                lateral: false,
                subquery: Box::new(query.clone()),
                alias: Some(TableAlias {
                    name: alias,
                    columns,
                    keep_database_name: false,
                }),
                pivot: None,
                unpivot: None,
            }],
            selection: None,
            group_by: None,
            having: None,
            window_list: None,
            qualify: None,
        })),
        order_by: vec![],
        limit: vec![],
        offset: None,
        ignore_result: false,
    }
}
