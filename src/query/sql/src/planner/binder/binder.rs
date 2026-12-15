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
use std::mem;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Instant;

use databend_common_ast::ast::ExternalAccessStmt;
use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::Settings;
use databend_common_ast::ast::Statement;
use databend_common_ast::ast::quote::QuotedString;
use databend_common_ast::parser::Dialect;
use databend_common_ast::parser::parse_sql;
use databend_common_ast::parser::tokenize_sql;
use databend_common_catalog::catalog::CatalogManager;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::FunctionKind;
use databend_common_expression::SEARCH_MATCHED_COLUMN_ID;
use databend_common_expression::SEARCH_SCORE_COLUMN_ID;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_meta_app::principal::StageFileFormatType;
use databend_common_meta_app::schema::MVInfo;
use databend_storages_common_table_meta::table::is_stream_name;

use super::Any;
use crate::AstPool;
use crate::BindContext;
use crate::ColumnBinding;
use crate::DefinitionScope;
use crate::MetadataRef;
use crate::NameResolutionContext;
use crate::ScalarExpr;
use crate::TypeChecker;
use crate::Visibility;
use crate::binder::ColumnBindingBuilder;
use crate::binder::bind_query::ExpressionScanContext;
use crate::binder::parse_file_format;
use crate::binder::show::get_show_options;
use crate::binder::util::illegal_ident_name;
use crate::normalize_identifier;
use crate::optimizer::ir::SExpr;
use crate::optimizer::ir::ScanRequiredColumns;
use crate::planner::QueryExecutor;
use crate::plans::CreateFileFormatPlan;
use crate::plans::CreateRolePlan;
use crate::plans::DescConnectionPlan;
use crate::plans::DescUserPlan;
use crate::plans::DropConnectionPlan;
use crate::plans::DropFileFormatPlan;
use crate::plans::DropRolePlan;
use crate::plans::DropStagePlan;
use crate::plans::DropUserPlan;
use crate::plans::Plan;
use crate::plans::RewriteKind;
use crate::plans::ShowConnectionsPlan;
use crate::plans::ShowCreateConnectionPlan;
use crate::plans::ShowFileFormatsPlan;
use crate::plans::ShowPublicKeysPlan;
use crate::plans::UseCatalogPlan;
use crate::plans::UseDatabasePlan;
use crate::plans::Visitor;

/// The valid materialized views of source tables, by catalog name and source table id.
pub(crate) type MVSourceBindings = HashMap<(String, u64), Arc<Vec<MVInfo>>>;

/// Binder is responsible to transform AST of a query into a canonical logical SExpr.
///
/// During this phase, it will:
/// - Resolve columns and tables with Catalog
/// - Check semantic of query
/// - Validate expressions
/// - Build `Metadata`
#[derive(Clone)]
pub struct Binder {
    /// The pool of the statement, which owns the ASTs built while binding it.
    /// The binders of a statement share it, see `with_ast_pool`.
    pub(crate) ast_pool: AstPool,
    pub ctx: Arc<dyn TableContext>,
    pub dialect: Dialect,
    pub catalogs: Arc<CatalogManager>,
    pub name_resolution_ctx: NameResolutionContext,
    pub metadata: MetadataRef,
    /// The `ExpressionScanContext` is used to store the information of
    /// expression scan and hash join build cache.
    pub expression_scan_context: ExpressionScanContext,
    pub m_cte_table_name: HashMap<String, String>,
    /// Binder-local table instances that take precedence over catalog resolution.
    pub pre_resolved_tables: HashMap<(String, String, String), Arc<dyn Table>>,
    /// Materialized-view bindings of source tables already read while planning this statement,
    /// which the materialized-view rewrite uses instead of reading them again.
    pub(crate) pre_resolved_mv_bindings: MVSourceBindings,

    /// Where the SQL being bound was written. Authoritative: `BindContext` only
    /// carries a copy for binders created without access to this one.
    pub(crate) definition_scope: DefinitionScope,

    pub enable_result_cache: bool,

    pub enable_materialized_view_rewrite: bool,

    pub subquery_executor: Option<Arc<dyn QueryExecutor>>,
}

/// Rejects `unquoted_ident_case_sensitive = 1` with `quoted_ident_case_sensitive = 0`.
///
/// In that combination a quoted identifier is matched less strictly than an unquoted
/// one: `DIV` names `DIV`, but `"DIV"` names `div`. No other database works this way,
/// and SQL text that code writes from resolved names cannot always be read back as the
/// same names, so the combination is not supported. Statements that inspect or change
/// settings still run, so that a session can leave the combination.
pub(crate) fn check_supported_ident_case_settings(
    ctx: &dyn TableContext,
    stmt: &Statement,
) -> Result<()> {
    if is_settings_statement(stmt) {
        return Ok(());
    }
    let settings = ctx.get_settings();
    if settings.get_unquoted_ident_case_sensitive()?
        && !settings.get_quoted_ident_case_sensitive()?
        && !settings.get_allow_unsupported_ident_case_settings()?
    {
        return Err(ErrorCode::InvalidArgument(
            "unquoted_ident_case_sensitive = 1 with quoted_ident_case_sensitive = 0 is not \
             supported: a quoted identifier would be matched less strictly than an unquoted \
             one. Migrate by hand: choose a supported combination of these settings, and \
             rename the objects that cannot be named with it. Setting \
             allow_unsupported_ident_case_settings = 1 skips this check, but the behavior is \
             then undefined, with no guarantee across versions.",
        ));
    }
    Ok(())
}

fn is_settings_statement(stmt: &Statement) -> bool {
    match stmt {
        Statement::SetStmt { .. }
        | Statement::UnSetStmt { .. }
        | Statement::ShowSettings { .. } => true,
        Statement::StatementWithSettings { stmt, .. } => is_settings_statement(stmt),
        _ => false,
    }
}

impl Binder {
    pub fn new(
        ctx: Arc<dyn TableContext>,
        catalogs: Arc<CatalogManager>,
        name_resolution_ctx: NameResolutionContext,
        metadata: MetadataRef,
    ) -> Self {
        let dialect = ctx.get_settings().get_sql_dialect().unwrap_or_default();
        let enable_result_cache = ctx
            .get_settings()
            .get_enable_query_result_cache()
            .unwrap_or_default();
        let enable_materialized_view_rewrite = ctx
            .get_settings()
            .get_enable_materialized_view_rewrite()
            .unwrap_or(true);
        Binder {
            ast_pool: AstPool::new(),
            ctx,
            dialect,
            catalogs,
            name_resolution_ctx,
            metadata,
            expression_scan_context: ExpressionScanContext::new(),
            m_cte_table_name: HashMap::new(),
            pre_resolved_tables: HashMap::new(),
            pre_resolved_mv_bindings: MVSourceBindings::new(),
            definition_scope: DefinitionScope::session(),
            enable_result_cache,
            enable_materialized_view_rewrite,
            subquery_executor: None,
        }
    }

    /// Share `ast_pool`, the pool of the statement that this binder binds a
    /// part of, such as a subquery.
    pub(crate) fn with_ast_pool(mut self, ast_pool: AstPool) -> Self {
        self.ast_pool = ast_pool;
        self
    }

    pub fn with_definition_scope(mut self, scope: DefinitionScope) -> Self {
        self.definition_scope = scope;
        self
    }

    /// Checks that `bind_context` carries this binder's definition scope. A
    /// mismatch means some `BindContext` was built without copying it, and binders
    /// created from that context (e.g. for scalar subqueries) would fall back to
    /// another scope.
    pub(crate) fn debug_assert_definition_scope(&self, bind_context: &BindContext) {
        debug_assert_eq!(
            bind_context.definition_scope, self.definition_scope,
            "BindContext definition scope diverged from the binder's"
        );
    }

    pub fn with_materialized_view_rewrite(mut self, enable: bool) -> Self {
        self.enable_materialized_view_rewrite = enable;
        self
    }

    pub(crate) fn with_pre_resolved_mv_bindings(mut self, bindings: MVSourceBindings) -> Self {
        self.pre_resolved_mv_bindings = bindings;
        self
    }

    pub fn with_subquery_executor(
        mut self,
        subquery_executor: Option<Arc<dyn QueryExecutor>>,
    ) -> Self {
        self.subquery_executor = subquery_executor;
        self
    }

    #[async_backtrace::framed]
    #[fastrace::trace]
    pub async fn bind(mut self, stmt: &Statement) -> Result<Plan> {
        check_supported_ident_case_settings(self.ctx.as_ref(), stmt)?;
        let start = Instant::now();
        self.ctx
            .set_status_info("[SQL-BINDER] Binding SQL statement");
        let mut bind_context = BindContext::new();
        let plan = self.bind_statement(&mut bind_context, stmt).await?;
        if self.enable_materialized_view_rewrite {
            self.bind_query_materialized_views(&mut bind_context, &plan)
                .await?;
        }
        self.ctx.set_status_info(&format!(
            "[SQL-BINDER] Statement binding completed, execution time: {:?}",
            start.elapsed()
        ));
        Ok(plan)
    }

    #[async_recursion::async_recursion(#[recursive::recursive])]
    pub(crate) async fn bind_statement(
        &mut self,
        bind_context: &mut BindContext,
        stmt: &Statement,
    ) -> Result<Plan> {
        let plan = match stmt {
            Statement::Query(query) => {
                let (mut s_expr, bind_context) = self.bind_query(bind_context, query)?;

                // Remove unused cache columns and join conditions and construct ExpressionScan's child.
                (s_expr, _) = self.construct_expression_scan(&s_expr, self.metadata.clone())?;
                // A stored definition scope can change the meaning of identical SQL
                // text, so do not share ordinary result-cache keys.
                let formatted_ast = if self.definition_scope.is_session()
                    && self.ctx.get_settings().get_enable_query_result_cache()?
                {
                    Some(stmt.to_string())
                } else {
                    None
                };
                Plan::Query {
                    s_expr: Box::new(s_expr.into()),
                    metadata: self.metadata.clone(),
                    bind_context: Box::new(bind_context),
                    rewrite_kind: None,
                    ignore_result: query.ignore_result,
                    formatted_ast,
                }
            }

            Statement::StatementWithSettings { settings: _, stmt } => {
                if let deref!(Statement::StatementWithSettings { .. }) = stmt {
                    return Err(ErrorCode::SyntaxException("Invalid statement"));
                } else {
                    self.bind_statement(bind_context, stmt).await?
                }
            }

            Statement::Explain {
                query,
                options,
                kind,
            } => {
                self.bind_explain(bind_context, kind, options, query)
                    .await?
            }

            Statement::ReportIssue(sql) => self.bind_report_issue(sql).await?,

            Statement::ExplainAnalyze {
                partial,
                graphical,
                query,
            } => {
                if let Statement::Explain { .. } | Statement::ExplainAnalyze { .. } = query.as_ref()
                {
                    return Err(ErrorCode::SyntaxException(
                        "[SQL-BINDER] Invalid statement: nested EXPLAIN not supported",
                    ));
                }
                let plan = self.bind_statement(bind_context, query).await?;
                Plan::ExplainAnalyze {
                    partial: *partial,
                    graphical: *graphical,
                    plan: Box::new(plan),
                }
            }

            Statement::ShowFunctions { show_options } => {
                self.bind_show_functions(bind_context, show_options).await?
            }

            Statement::ShowUserFunctions { show_options } => {
                self.bind_show_user_functions(bind_context, show_options)
                    .await?
            }

            Statement::ShowTableFunctions { show_options } => {
                self.bind_show_table_functions(bind_context, show_options)
                    .await?
            }

            Statement::CopyIntoTable(stmt) => self.bind_copy_into_table(bind_context, stmt).await?,

            Statement::CopyIntoLocation(stmt) => {
                self.bind_copy_into_location(bind_context, stmt).await?
            }

            Statement::ShowMetrics { show_options } => {
                self.bind_show_metrics(bind_context, show_options).await?
            }
            Statement::ShowProcessList { show_options } => {
                self.bind_show_process_list(bind_context, show_options)
                    .await?
            }
            Statement::ShowEngines { show_options } => {
                self.bind_show_engines(bind_context, show_options).await?
            }
            Statement::ShowSettings { show_options } => {
                self.bind_show_settings(bind_context, show_options).await?
            }
            Statement::ShowVariables { show_options } => {
                self.bind_show_variables(bind_context, show_options).await?
            }
            Statement::ShowIndexes { show_options } => {
                self.bind_show_indexes(bind_context, show_options).await?
            }
            Statement::ShowLocks(stmt) => self.bind_show_locks(bind_context, stmt).await?,
            // Catalogs
            Statement::ShowCatalogs(stmt) => self.bind_show_catalogs(bind_context, stmt).await?,
            Statement::ShowCreateCatalog(stmt) => self.bind_show_create_catalogs(stmt).await?,
            Statement::CreateCatalog(stmt) => self.bind_create_catalog(stmt).await?,
            Statement::DropCatalog(stmt) => self.bind_drop_catalog(stmt).await?,
            Statement::UseCatalog { catalog } => {
                let catalog = normalize_identifier(catalog, &self.name_resolution_ctx).name;
                Plan::UseCatalog(Box::new(UseCatalogPlan { catalog }))
            }

            // Databases
            Statement::ShowDatabases(stmt) => self.bind_show_databases(bind_context, stmt).await?,
            Statement::ShowDropDatabases(stmt) => {
                self.bind_show_drop_databases(bind_context, stmt).await?
            }
            Statement::ShowCreateDatabase(stmt) => self.bind_show_create_database(stmt).await?,
            Statement::CreateDatabase(stmt) => self.bind_create_database(stmt).await?,
            Statement::DropDatabase(stmt) => self.bind_drop_database(stmt).await?,
            Statement::UndropDatabase(stmt) => self.bind_undrop_database(stmt).await?,
            Statement::AlterDatabase(stmt) => self.bind_alter_database(stmt).await?,
            Statement::CreateShare(stmt) => self.bind_create_share(stmt).await?,
            Statement::DropShare(stmt) => self.bind_drop_share(stmt).await?,
            Statement::AlterShare(stmt) => self.bind_alter_share(stmt).await?,
            Statement::GrantShare(stmt) => self.bind_grant_share(stmt).await?,
            Statement::RevokeShare(stmt) => self.bind_revoke_share(stmt).await?,
            Statement::ShowShares(stmt) => self.bind_show_shares(stmt).await?,
            Statement::DescShare(stmt) => self.bind_desc_share(stmt).await?,
            Statement::UseDatabase { database } => {
                let database = normalize_identifier(database, &self.name_resolution_ctx).name;
                Plan::UseDatabase(Box::new(UseDatabasePlan { database }))
            }
            // Columns
            Statement::ShowColumns(stmt) => self.bind_show_columns(bind_context, stmt).await?,
            // Tables
            Statement::ShowTables(stmt) => self.bind_show_tables(bind_context, stmt).await?,
            Statement::ShowCreateTable(stmt) => self.bind_show_create_table(stmt).await?,
            Statement::DescribeTable(stmt) => self.bind_describe_table(stmt).await?,
            Statement::ShowTablesStatus(stmt) => {
                self.bind_show_tables_status(bind_context, stmt).await?
            }
            Statement::ShowDropTables(stmt) => {
                self.bind_show_drop_tables(bind_context, stmt).await?
            }
            Statement::ShowStatistics(stmt) => {
                self.bind_show_statistics(bind_context, stmt).await?
            }
            Statement::AttachTable(stmt) => self.bind_attach_table(stmt).await?,
            Statement::CreateTable(stmt) => self.bind_create_table(stmt).await?,
            Statement::DropTable(stmt) => self.bind_drop_table(stmt).await?,
            Statement::UndropTable(stmt) => self.bind_undrop_table(stmt).await?,
            Statement::AlterTable(stmt) => self.bind_alter_table(bind_context, stmt).await?,
            Statement::RenameTable(stmt) => self.bind_rename_table(stmt).await?,
            Statement::TruncateTable(stmt) => self.bind_truncate_table(stmt).await?,
            Statement::OptimizeTable(stmt) => self.bind_optimize_table(bind_context, stmt).await?,
            Statement::VacuumTable(stmt) => self.bind_vacuum_table(bind_context, stmt).await?,
            Statement::VacuumTables(stmt) => self.bind_vacuum_tables(bind_context, stmt).await?,
            Statement::VacuumAll(stmt) => self.bind_vacuum_all(bind_context, stmt).await?,
            Statement::VacuumDropTable(stmt) => {
                self.bind_vacuum_drop_table(bind_context, stmt).await?
            }
            Statement::VacuumTemporaryFiles(stmt) => {
                self.bind_vacuum_temporary_files(bind_context, stmt).await?
            }
            Statement::AnalyzeTable(stmt) => self.bind_analyze_table(stmt).await?,
            Statement::ExistsTable(stmt) => self.bind_exists_table(stmt).await?,
            // Dictionaries
            Statement::CreateDictionary(stmt) => self.bind_create_dictionary(stmt).await?,
            Statement::DropDictionary(stmt) => self.bind_drop_dictionary(stmt).await?,
            Statement::ShowCreateDictionary(stmt) => self.bind_show_create_dictionary(stmt).await?,
            Statement::ShowDictionaries(stmt) => {
                self.bind_show_dictionaries(bind_context, stmt).await?
            }
            Statement::RenameDictionary(stmt) => self.bind_rename_dictionary(stmt).await?,
            // Views
            Statement::CreateView(stmt) => self.bind_create_view(stmt).await?,
            Statement::AlterView(stmt) => self.bind_alter_view(stmt).await?,
            Statement::DropView(stmt) => self.bind_drop_view(stmt).await?,
            Statement::ShowViews(stmt) => self.bind_show_views(bind_context, stmt).await?,
            Statement::DescribeView(stmt) => self.bind_describe_view(stmt).await?,
            Statement::RefreshLineage(stmt) => self.bind_refresh_lineage(stmt),
            Statement::CreateMaterializedView(stmt) => {
                self.bind_create_materialized_view(stmt).await?
            }
            Statement::AlterMaterializedView(stmt) => {
                self.bind_alter_materialized_view(stmt).await?
            }
            Statement::DropMaterializedView(stmt) => self.bind_drop_materialized_view(stmt).await?,
            Statement::RefreshMaterializedView(stmt) => {
                self.bind_refresh_materialized_view(stmt).await?
            }
            Statement::ShowCreateMaterializedView(stmt) => {
                self.bind_show_create_materialized_view(bind_context, stmt)
                    .await?
            }
            Statement::ShowMaterializedViews(stmt) => {
                self.bind_show_materialized_views(bind_context, stmt)
                    .await?
            }

            // Indexes
            Statement::CreateTableIndex(stmt) => {
                self.bind_create_table_index(bind_context, stmt).await?
            }
            Statement::DropTableIndex(stmt) => {
                self.bind_drop_table_index(bind_context, stmt).await?
            }
            Statement::RefreshTableIndex(stmt) => {
                self.bind_refresh_table_index(bind_context, stmt).await?
            }

            // Virtual Columns
            Statement::RefreshVirtualColumn(stmt) => self.bind_refresh_virtual_column(stmt).await?,
            Statement::VacuumVirtualColumn(stmt) => self.bind_vacuum_virtual_column(stmt).await?,
            Statement::ShowVirtualColumns(stmt) => {
                self.bind_show_virtual_columns(bind_context, stmt).await?
            }

            // Users
            Statement::CreateUser(stmt) => self.bind_create_user(stmt).await?,
            Statement::DropUser { if_exists, user } => Plan::DropUser(Box::new(DropUserPlan {
                if_exists: *if_exists,
                user: user.clone().into(),
            })),
            Statement::ShowUsers { show_options } => {
                let (show_limit, limit_str) = get_show_options(show_options, None);
                let query = format!(
                    "SELECT name, hostname, auth_type, is_configured, default_role, default_warehouse, roles, disabled, network_policy, password_policy, must_change_password FROM default.system.users {} ORDER BY name {}",
                    show_limit, limit_str
                );
                self.bind_rewrite_to_query(bind_context, &query, RewriteKind::ShowUsers)
                    .await?
            }
            Statement::AlterUser(stmt) => self.bind_alter_user(stmt).await?,
            Statement::DescribeUser { user } => Plan::DescUser(Box::new(DescUserPlan {
                user: user.clone().into(),
            })),
            Statement::ShowPublicKeys { user } => {
                Plan::ShowPublicKeys(Box::new(ShowPublicKeysPlan {
                    user: user.clone().into(),
                }))
            }

            // Roles
            Statement::ShowRoles { show_options } => {
                self.bind_show_roles(bind_context, show_options).await?
            }
            Statement::CreateRole {
                create_option,
                role_name,
                comment,
            } => {
                if illegal_ident_name(role_name) {
                    return Err(ErrorCode::IllegalRole(format!(
                        "[SQL-BINDER] Illegal role name [{}]: role names cannot contain quotes (' or \") or control characters (\\b or \\f)",
                        role_name
                    )));
                }
                Plan::CreateRole(Box::new(CreateRolePlan {
                    create_option: create_option.clone().into(),
                    role_name: role_name.to_string(),
                    comment: comment.clone(),
                }))
            }
            Statement::DropRole {
                if_exists,
                role_name,
            } => Plan::DropRole(Box::new(DropRolePlan {
                if_exists: *if_exists,
                role_name: role_name.to_string(),
            })),
            Statement::AlterRole(stmt) => {
                let action = match &stmt.action {
                    databend_common_ast::ast::AlterRoleAction::Comment(comment) => {
                        crate::plans::AlterRoleAction::Comment(comment.clone())
                    }
                };
                Plan::AlterRole(Box::new(crate::plans::AlterRolePlan {
                    if_exists: stmt.if_exists,
                    role_name: stmt.name.clone(),
                    action,
                }))
            }

            Statement::CreateTag(stmt) => self.bind_create_tag(stmt).await?,
            Statement::DropTag(stmt) => self.bind_drop_tag(stmt).await?,
            Statement::ShowTags(stmt) => self.bind_show_tags(bind_context, stmt).await?,
            Statement::AlterObjectTag(stmt) => self.bind_alter_object_tag(stmt).await?,

            // Stages
            Statement::ShowStages { show_options } => {
                let (show_limit, limit_str) = get_show_options(show_options, None);
                let query = format!(
                    "SELECT * FROM default.system.stages {} ORDER BY name {}",
                    show_limit, limit_str,
                );
                self.bind_rewrite_to_query(bind_context, &query, RewriteKind::ShowStages)
                    .await?
            }
            Statement::ListStage { location, pattern } => {
                let pattern = if let Some(pattern) = pattern {
                    format!(", pattern => {}", QuotedString(pattern, '\''))
                } else {
                    "".to_string()
                };
                self.bind_rewrite_to_query(
                    bind_context,
                    format!(
                        "SELECT * FROM LIST_STAGE(location => {}{pattern})",
                        QuotedString(format!("@{location}"), '\'')
                    )
                    .as_str(),
                    RewriteKind::ListStage,
                )
                .await?
            }
            Statement::DescribeStage { stage_name } => {
                self.bind_rewrite_to_query(
                    bind_context,
                    format!(
                        "SELECT * FROM default.system.stages WHERE name = {}",
                        QuotedString(stage_name, '\'')
                    )
                    .as_str(),
                    RewriteKind::DescribeStage,
                )
                .await?
            }
            Statement::CreateStage(stmt) => self.bind_create_stage(stmt).await?,
            Statement::AlterStage(stmt) => self.bind_alter_stage(stmt).await?,
            Statement::DropStage {
                stage_name,
                if_exists,
            } => {
                // Check user stage.
                if stage_name == "~" {
                    return Err(ErrorCode::StagePermissionDenied(
                        "[SQL-BINDER] User stage (~) is not allowed to be dropped",
                    ));
                }
                Plan::DropStage(Box::new(DropStagePlan {
                    if_exists: *if_exists,
                    name: stage_name.clone(),
                }))
            }
            Statement::RemoveStage { location, pattern } => {
                self.bind_remove_stage(location, pattern).await?
            }
            Statement::Insert(stmt) => self.bind_insert(bind_context, stmt).await?,
            Statement::InsertMultiTable(stmt) => {
                self.bind_insert_multi_table(bind_context, stmt).await?
            }
            Statement::Replace(stmt) => self.bind_replace(bind_context, stmt).await?,
            Statement::MergeInto(stmt) => self.bind_merge_into(bind_context, stmt).await?,
            Statement::Delete(stmt) => self.bind_delete(bind_context, stmt, None).await?,
            Statement::Update(stmt) => self.bind_update(bind_context, stmt).await?,

            // Permissions
            Statement::Grant(stmt) => self.bind_grant(stmt).await?,
            Statement::ShowGrants {
                principal,
                show_options,
            } => {
                self.bind_show_account_grants(bind_context, principal, show_options)
                    .await?
            }
            Statement::ShowObjectPrivileges(stmt) => {
                self.bind_show_object_privileges(bind_context, stmt).await?
            }
            Statement::ShowGrantsOfRole(stmt) => {
                self.bind_show_role_grantees(bind_context, stmt).await?
            }
            Statement::Revoke(stmt) => self.bind_revoke(stmt).await?,

            // File Formats
            Statement::CreateFileFormat {
                create_option,
                name,
                file_format_options,
            } => {
                if StageFileFormatType::from_str(name).is_ok() {
                    return Err(ErrorCode::SyntaxException(format!(
                        "[SQL-BINDER] File format '{name}' is reserved and cannot be used"
                    )));
                }
                let file_format_params = parse_file_format(
                    databend_common_meta_app::principal::FileFormatOptionsReader::from_ast(
                        file_format_options,
                    ),
                )?;
                Plan::CreateFileFormat(Box::new(CreateFileFormatPlan {
                    create_option: create_option.clone().into(),
                    name: name.clone(),
                    file_format_params,
                }))
            }
            Statement::DropFileFormat { if_exists, name } => {
                Plan::DropFileFormat(Box::new(DropFileFormatPlan {
                    if_exists: *if_exists,
                    name: name.clone(),
                }))
            }
            Statement::ShowFileFormats => Plan::ShowFileFormats(Box::new(ShowFileFormatsPlan {})),

            // Connections
            Statement::ExternalAccess(stmt) => {
                use ExternalAccessStmt::*;
                let mut stmt = stmt.clone();
                let name = match &mut stmt {
                    CreateNetworkRule { name, .. }
                    | AlterNetworkRule { name, .. }
                    | DropNetworkRule { name, .. }
                    | CreateIntegration { name, .. }
                    | AlterIntegration { name, .. }
                    | DropIntegration { name, .. } => name,
                };
                *name = self.normalize_identifier(name);
                let rules = match &mut stmt {
                    CreateIntegration { rules, .. } => Some(rules),
                    AlterIntegration { rules, .. } => rules.as_mut(),
                    _ => None,
                };
                if let Some(rules) = rules {
                    for rule in rules {
                        *rule = self.normalize_identifier(rule);
                    }
                }
                Plan::ExternalAccess(Box::new(stmt))
            }
            Statement::CreateConnection(stmt) => self.bind_create_connection(stmt).await?,
            Statement::DropConnection(stmt) => Plan::DropConnection(Box::new(DropConnectionPlan {
                if_exists: stmt.if_exists,
                name: stmt.name.to_string(),
            })),
            Statement::DescribeConnection(stmt) => {
                Plan::DescConnection(Box::new(DescConnectionPlan {
                    name: stmt.name.to_string(),
                }))
            }
            Statement::ShowCreateConnection(stmt) => {
                Plan::ShowCreateConnection(Box::new(ShowCreateConnectionPlan {
                    name: stmt.name.to_string(),
                }))
            }
            Statement::ShowConnections(_) => {
                Plan::ShowConnections(Box::new(ShowConnectionsPlan {}))
            }

            // UDFs
            Statement::CreateUDF(stmt) => self.bind_create_udf(stmt).await?,
            Statement::AlterUDF(stmt) => self.bind_alter_udf(stmt).await?,
            Statement::DropUDF {
                if_exists,
                udf_name,
            } => self.bind_drop_udf(*if_exists, udf_name).await?,
            Statement::Call(stmt) => self.bind_call(bind_context, stmt).await?,

            Statement::Presign(stmt) => self.bind_presign(bind_context, stmt).await?,

            Statement::SetStmt { settings } => {
                let Settings {
                    set_type,
                    identifiers,
                    values,
                } = settings;
                self.bind_set(bind_context, *set_type, identifiers, values)
                    .await?
            }

            Statement::UnSetStmt { settings } => {
                let Settings {
                    set_type,
                    identifiers,
                    ..
                } = settings;
                self.bind_unset(bind_context, *set_type, identifiers)
                    .await?
            }

            // RowAccessPolicy
            Statement::CreateRowAccessPolicy(stmt) => {
                if self
                    .ctx
                    .get_settings()
                    .get_enable_experimental_row_access_policy()?
                {
                    self.bind_create_row_access(stmt).await?
                } else {
                    return Err(ErrorCode::Unimplemented(
                        "Experimental Row Access Policy is unstable and may have compatibility issues. To use it, set enable_experimental_row_access_policy=1",
                    ));
                }
            }
            Statement::DropRowAccessPolicy(stmt) => {
                if self
                    .ctx
                    .get_settings()
                    .get_enable_experimental_row_access_policy()?
                {
                    self.bind_drop_row_access(stmt).await?
                } else {
                    return Err(ErrorCode::Unimplemented(
                        "Experimental Row Access Policy is unstable and may have compatibility issues. To use it, set enable_experimental_row_access_policy=1",
                    ));
                }
            }
            Statement::DescRowAccessPolicy(stmt) => {
                if self
                    .ctx
                    .get_settings()
                    .get_enable_experimental_row_access_policy()?
                {
                    self.bind_desc_row_access(stmt).await?
                } else {
                    return Err(ErrorCode::Unimplemented(
                        "Experimental Row Access Policy is unstable and may have compatibility issues. To use it, set enable_experimental_row_access_policy=1",
                    ));
                }
            }
            Statement::SetRole {
                is_default,
                role_name,
            } => {
                self.bind_set_role(bind_context, *is_default, role_name)
                    .await?
            }
            Statement::SetSecondaryRoles { option } => {
                self.bind_set_secondary_roles(bind_context, option).await?
            }

            Statement::KillStmt {
                kill_target,
                object_id,
            } => {
                self.bind_kill_stmt(bind_context, kill_target, object_id.as_str())
                    .await?
            }

            Statement::CreateDatamaskPolicy(stmt) => {
                self.bind_create_data_mask_policy(stmt).await?
            }
            Statement::DropDatamaskPolicy(stmt) => self.bind_drop_data_mask_policy(stmt).await?,
            Statement::DescDatamaskPolicy(stmt) => self.bind_desc_data_mask_policy(stmt).await?,
            Statement::CreateNetworkPolicy(stmt) => self.bind_create_network_policy(stmt).await?,
            Statement::AlterNetworkPolicy(stmt) => self.bind_alter_network_policy(stmt).await?,
            Statement::DropNetworkPolicy(stmt) => self.bind_drop_network_policy(stmt).await?,
            Statement::DescNetworkPolicy(stmt) => self.bind_desc_network_policy(stmt).await?,
            Statement::ShowNetworkPolicies => self.bind_show_network_policies().await?,
            Statement::CreatePasswordPolicy(stmt) => self.bind_create_password_policy(stmt).await?,
            Statement::AlterPasswordPolicy(stmt) => self.bind_alter_password_policy(stmt).await?,
            Statement::DropPasswordPolicy(stmt) => self.bind_drop_password_policy(stmt).await?,
            Statement::DescPasswordPolicy(stmt) => self.bind_desc_password_policy(stmt).await?,
            Statement::ShowPasswordPolicies { show_options } => {
                self.bind_show_password_policies(bind_context, show_options)
                    .await?
            }
            Statement::CreateTask(stmt) => self.bind_create_task(stmt).await?,
            Statement::AlterTask(stmt) => self.bind_alter_task(stmt).await?,
            Statement::DropTask(stmt) => self.bind_drop_task(stmt).await?,
            Statement::DescribeTask(stmt) => self.bind_describe_task(stmt).await?,
            Statement::ExecuteTask(stmt) => self.bind_execute_task(stmt).await?,
            Statement::ShowTasks(stmt) => self.bind_show_tasks(stmt).await?,

            // Streams
            Statement::CreateStream(stmt) => self.bind_create_stream(bind_context, stmt).await?,
            Statement::DropStream(stmt) => self.bind_drop_stream(stmt).await?,
            Statement::ShowStreams(stmt) => self.bind_show_streams(bind_context, stmt).await?,
            Statement::DescribeStream(stmt) => {
                self.bind_describe_stream(bind_context, stmt).await?
            }

            // Dynamic Table
            Statement::CreateDynamicTable(stmt) => self.bind_create_dynamic_table(stmt).await?,
            Statement::RefreshDynamicTable(stmt) => {
                let (catalog, database, table) = self.normalize_object_identifier_triple(
                    &stmt.catalog,
                    &stmt.database,
                    &stmt.table,
                );
                Plan::RefreshDynamicTable(Box::new(crate::plans::RefreshDynamicTablePlan {
                    tenant: self.ctx.get_tenant(),
                    catalog,
                    database,
                    table,
                }))
            }

            Statement::CreatePipe(_) => {
                todo!()
            }
            Statement::DescribePipe(_) => {
                todo!()
            }
            Statement::AlterPipe(_) => {
                todo!()
            }
            Statement::DropPipe(_) => {
                todo!()
            }
            Statement::CreateNotification(stmt) => self.bind_create_notification(stmt).await?,
            Statement::DropNotification(stmt) => self.bind_drop_notification(stmt).await?,
            Statement::AlterNotification(stmt) => self.bind_alter_notification(stmt).await?,
            Statement::DescribeNotification(stmt) => self.bind_desc_notification(stmt).await?,
            Statement::CreateSequence(stmt) => self.bind_create_sequence(stmt).await?,
            Statement::DropSequence(stmt) => self.bind_drop_sequence(stmt).await?,
            Statement::ShowSequences { show_options } => {
                self.bind_show_sequences(bind_context, show_options).await?
            }
            Statement::DescSequence { name } => self.bind_desc_sequence(name).await?,
            Statement::Begin => Plan::Begin,
            Statement::Commit => Plan::Commit,
            Statement::Abort => Plan::Abort,
            Statement::ExecuteImmediate(stmt) => self.bind_execute_immediate(stmt).await?,
            Statement::SetPriority { .. } => {
                return Err(ErrorCode::Unimplemented(
                    "SET PRIORITY is no longer supported",
                ));
            }
            Statement::System(stmt) => self.bind_system(stmt).await?,
            Statement::CreateProcedure(stmt) => {
                if self
                    .ctx
                    .get_settings()
                    .get_enable_experimental_procedure()?
                {
                    self.bind_create_procedure(stmt).await?
                } else {
                    return Err(ErrorCode::SyntaxException(
                        "[SQL-BINDER] CREATE PROCEDURE requires enable_experimental_procedure=1",
                    ));
                }
            }
            Statement::DropProcedure(stmt) => {
                if self
                    .ctx
                    .get_settings()
                    .get_enable_experimental_procedure()?
                {
                    self.bind_drop_procedure(stmt).await?
                } else {
                    return Err(ErrorCode::SyntaxException(
                        "[SQL-BINDER] DROP PROCEDURE requires enable_experimental_procedure=1",
                    ));
                }
            }
            Statement::ShowProcedures { show_options } => {
                if self
                    .ctx
                    .get_settings()
                    .get_enable_experimental_procedure()?
                {
                    self.bind_show_procedures(bind_context, show_options)
                        .await?
                } else {
                    return Err(ErrorCode::SyntaxException(
                        "[SQL-BINDER] SHOW PROCEDURES requires enable_experimental_procedure=1",
                    ));
                }
            }
            Statement::DescProcedure(stmt) => {
                if self
                    .ctx
                    .get_settings()
                    .get_enable_experimental_procedure()?
                {
                    self.bind_desc_procedure(stmt).await?
                } else {
                    return Err(ErrorCode::SyntaxException(
                        "[SQL-BINDER] DESC PROCEDURE requires enable_experimental_procedure=1",
                    ));
                }
            }
            Statement::CallProcedure(stmt) => {
                if self
                    .ctx
                    .get_settings()
                    .get_enable_experimental_procedure()?
                {
                    self.bind_call_procedure(bind_context, stmt).await?
                } else {
                    return Err(ErrorCode::SyntaxException(
                        "[SQL-BINDER] CALL PROCEDURE requires enable_experimental_procedure=1",
                    ));
                }
            }
            Statement::ShowOnlineNodes(v) => self.bind_show_online_nodes(v)?,
            Statement::ShowWarehouses(v) => self.bind_show_warehouses(v)?,
            Statement::UseWarehouse(v) => self.bind_use_warehouse(v)?,
            Statement::DropWarehouse(v) => self.bind_drop_warehouse(v)?,
            Statement::CreateWarehouse(v) => self.bind_create_warehouse(v)?,
            Statement::RenameWarehouse(v) => self.bind_rename_warehouse(v)?,
            Statement::ResumeWarehouse(v) => self.bind_resume_warehouse(v)?,
            Statement::SuspendWarehouse(v) => self.bind_suspend_warehouse(v)?,
            Statement::InspectWarehouse(v) => self.bind_inspect_warehouse(v)?,
            Statement::AddWarehouseCluster(v) => self.bind_add_warehouse_cluster(v)?,
            Statement::DropWarehouseCluster(v) => self.bind_drop_warehouse_cluster(v)?,
            Statement::RenameWarehouseCluster(v) => self.bind_rename_warehouse_cluster(v)?,
            Statement::AssignWarehouseNodes(v) => self.bind_assign_warehouse_nodes(v)?,
            Statement::UnassignWarehouseNodes(v) => self.bind_unassign_warehouse_nodes(v)?,
            Statement::ShowWorkers(v) => self.bind_show_workers(v)?,
            Statement::CreateWorker(v) => self.bind_create_worker(v)?,
            Statement::AlterWorker(v) => self.bind_alter_worker(v)?,
            Statement::DropWorker(v) => self.bind_drop_worker(v)?,
            Statement::ShowWorkloadGroups(v) => self.bind_show_workload_groups(v)?,
            Statement::CreateWorkloadGroup(v) => self.bind_create_workload_group(v)?,
            Statement::DropWorkloadGroup(v) => self.bind_drop_workload_group(v)?,
            Statement::RenameWorkloadGroup(v) => self.bind_rename_workload_group(v)?,
            Statement::SetWorkloadQuotasGroup(v) => self.bind_set_workload_group_quotas(v)?,
            Statement::UnsetWorkloadQuotasGroup(v) => self.bind_unset_workload_group_quotas(v)?,
        };

        match &plan {
            Plan::Explain { .. }
            | Plan::ExplainAnalyze { .. }
            | Plan::ExplainAst { .. }
            | Plan::ExplainSyntax { .. }
            | Plan::Query { .. } => {}
            Plan::CreateTable(plan)
                if is_stream_name(&plan.table, self.ctx.get_id().replace("-", "").as_str()) => {}
            _ => {
                let consume_streams = self.ctx.get_consume_streams(true)?;
                if !consume_streams.is_empty() {
                    return Err(ErrorCode::SyntaxException(
                        "[SQL-BINDER] WITH CONSUME is only allowed in query statements",
                    ));
                }
            }
        }

        Ok(plan)
    }

    pub(crate) fn normalize_identifier(&self, ident: &Identifier) -> Identifier {
        self.name_resolution_ctx.normalize_identifier(ident)
    }

    /// Bind an expr to a scalar expression.
    /// Used to fold expr to a constant expr.
    pub(crate) fn bind_expr(
        &mut self,
        expr: &databend_common_ast::ast::Expr,
    ) -> Result<ScalarExpr> {
        let mut temp_ctx = BindContext::new();
        let mut type_checker = TypeChecker::try_create(
            &mut temp_ctx,
            self.ctx.clone(),
            &self.name_resolution_ctx,
            self.metadata.clone(),
            &[],
            false,
        )?;
        let (scalar, _) = *type_checker.resolve(expr)?;
        Ok(scalar)
    }

    pub fn recursive_cte_column_type(data_type: &DataType) -> DataType {
        match data_type {
            DataType::Number(NumberDataType::UInt8)
            | DataType::Number(NumberDataType::UInt16)
            | DataType::Number(NumberDataType::UInt32) => DataType::Number(NumberDataType::UInt64),
            DataType::Number(NumberDataType::Int8)
            | DataType::Number(NumberDataType::Int16)
            | DataType::Number(NumberDataType::Int32) => DataType::Number(NumberDataType::Int64),
            _ => data_type.clone(),
        }
    }

    #[async_backtrace::framed]
    pub(crate) async fn bind_rewrite_to_query(
        &mut self,
        bind_context: &mut BindContext,
        query: &str,
        rewrite_kind_r: RewriteKind,
    ) -> Result<Plan> {
        let tokens = tokenize_sql(query)?;
        let (stmt, _) = parse_sql(&tokens, self.dialect)?;
        let mut plan = self.bind_statement(bind_context, &stmt).await?;

        if let Plan::Query { rewrite_kind, .. } = &mut plan {
            *rewrite_kind = Some(rewrite_kind_r)
        }
        Ok(plan)
    }

    /// Create a new ColumnBinding for derived column
    pub(crate) fn create_derived_column_binding(
        &mut self,
        column_name: String,
        data_type: DataType,
    ) -> ColumnBinding {
        let index = self
            .metadata
            .write()
            .add_derived_column(column_name.clone(), data_type.clone());
        ColumnBindingBuilder::new(column_name, index, Box::new(data_type), Visibility::Visible)
            .build()
    }

    /// Normalize MySQL-style catalog and database identifiers.
    ///
    /// This handles the special case where MySQL clients may emit `db`.``.`table`,
    /// where the empty middle segment should be treated as the absence of a catalog,
    /// and the first segment should be interpreted as the database name.
    ///
    /// Returns: (Option<catalog_name>, Option<database_name>)
    /// - Empty string identifiers are filtered out (treated as None)
    /// - If database is None but catalog is Some, catalog is promoted to database
    pub(crate) fn normalize_mysql_catalog_database_pair(
        &self,
        catalog: &Option<Identifier>,
        database: &Option<Identifier>,
    ) -> (Option<String>, Option<String>) {
        // Normalize and filter out empty strings
        let mut catalog_name = catalog
            .as_ref()
            .map(|ident| self.normalize_identifier(ident).name)
            .filter(|name| !name.is_empty());
        let mut database_name = database
            .as_ref()
            .map(|ident| self.normalize_identifier(ident).name)
            .filter(|name| !name.is_empty());

        // Handle MySQL's `db`.``.`table` syntax by promoting catalog to database
        if database_name.is_none() && catalog_name.is_some() {
            database_name = catalog_name.take();
        }

        (catalog_name, database_name)
    }

    /// Normalize [[<catalog>].<database>].<object>
    /// object like table, view ...
    pub fn normalize_object_identifier_triple(
        &self,
        catalog: &Option<Identifier>,
        database: &Option<Identifier>,
        object: &Identifier,
    ) -> (String, String, String) {
        let (catalog_name, database_name) =
            self.normalize_mysql_catalog_database_pair(catalog, database);

        let catalog_name = catalog_name.unwrap_or_else(|| self.ctx.get_current_catalog());
        let database_name = database_name.unwrap_or_else(|| self.ctx.get_current_database());
        let object_name = self.normalize_identifier(object).name;
        (catalog_name, database_name, object_name)
    }

    /// Normalize <identifier>
    pub fn normalize_object_identifier(&self, ident: &Identifier) -> String {
        normalize_identifier(ident, &self.name_resolution_ctx).name
    }

    pub(crate) fn check_allowed_scalar_expr_with_udf(&self, scalar: &ScalarExpr) -> Result<bool> {
        let f = |scalar: &ScalarExpr| {
            matches!(
                scalar,
                ScalarExpr::WindowFunction(_)
                    | ScalarExpr::SubqueryExpr(_)
                    | ScalarExpr::AsyncFunctionCall(_)
            ) || scalar.is_aggregate()
        };
        let mut any = Any::new(&f);
        any.visit(scalar)?;
        Ok(!any.result())
    }

    pub(crate) fn check_allowed_scalar_expr_with_subquery_for_copy_table(
        &self,
        scalar: &ScalarExpr,
    ) -> Result<bool> {
        let f = |scalar: &ScalarExpr| match scalar {
            ScalarExpr::AggregateFunction(_)
            | ScalarExpr::WindowFunction(_)
            | ScalarExpr::UDAFCall(_)
            | ScalarExpr::SubqueryExpr(_)
            | ScalarExpr::AsyncFunctionCall(_) => true,
            ScalarExpr::FunctionCall(func) => BUILTIN_FUNCTIONS
                .get_property(&func.func_name)
                .map(|property| property.kind == FunctionKind::SRF)
                .unwrap_or(true),
            _ => false,
        };
        let mut any = Any::new(&f);
        any.visit(scalar)?;
        Ok(!any.result())
    }

    pub(crate) fn add_bound_columns_into_expr(
        &mut self,
        bind_context: &mut BindContext,
        s_expr: SExpr,
    ) -> Result<SExpr> {
        if bind_context.bound_internal_columns.is_empty()
            && bind_context.bound_virtual_columns.is_empty()
        {
            return Ok(s_expr);
        }
        let bound_internal_columns = &bind_context.bound_internal_columns;

        let mut has_score = false;
        let mut has_matched = false;
        for (_, column_id) in bound_internal_columns.keys() {
            if *column_id == SEARCH_SCORE_COLUMN_ID {
                has_score = true;
            } else if *column_id == SEARCH_MATCHED_COLUMN_ID {
                has_matched = true;
            }
        }
        if has_score && !has_matched {
            return Err(ErrorCode::SemanticError(
                "[SQL-BINDER] Score function must be used together with match or query function"
                    .to_string(),
            ));
        }

        let mut required_columns = BTreeMap::<_, ScanRequiredColumns>::new();
        for ((table_index, _), column_index) in bound_internal_columns.iter() {
            required_columns
                .entry(*table_index)
                .or_default()
                .columns
                .insert(*column_index);
        }

        if !required_columns.is_empty() {
            let mut inverted_index_map = mem::take(&mut bind_context.inverted_index_map);
            let mut vector_index_map = mem::take(&mut bind_context.vector_index_map);
            for (table_index, required_columns) in required_columns.iter_mut() {
                required_columns.inverted_index =
                    inverted_index_map.shift_remove(table_index).map(|mut i| {
                        i.has_score = has_score;
                        i
                    });
                required_columns.vector_index = vector_index_map.shift_remove(table_index);
            }
        }

        let bound_virtual_columns = &bind_context.bound_virtual_columns;
        for (virtual_column_name, (_, column_index)) in bound_virtual_columns.iter() {
            required_columns
                .entry(virtual_column_name.table_index)
                .or_default()
                .columns
                .insert(*column_index);
        }

        Ok(s_expr.add_column_indexes_to_scans(&required_columns))
    }
}
