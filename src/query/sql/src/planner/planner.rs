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

// Logs from this module will show up as "[SQL-PLANNER] ...".
databend_common_tracing::register_module_tag!("[SQL-PLANNER]");

use std::sync::Arc;
use std::time::Instant;

use databend_common_ast::ast::Expr;
use databend_common_ast::ast::InsertSource;
use databend_common_ast::ast::InsertStmt;
use databend_common_ast::ast::Literal;
use databend_common_ast::ast::ReplaceStmt;
use databend_common_ast::ast::Statement;
use databend_common_ast::ast::substitute_params;
use databend_common_ast::parser::Dialect;
use databend_common_ast::parser::parse_expr;
use databend_common_ast::parser::parse_raw_insert_stmt;
use databend_common_ast::parser::parse_raw_replace_stmt;
use databend_common_ast::parser::parse_sql;
use databend_common_ast::parser::token::Token;
use databend_common_ast::parser::token::TokenKind;
use databend_common_ast::parser::token::Tokenizer;
use databend_common_ast::parser::tokenize_sql;
use databend_common_catalog::catalog::CatalogManager;
use databend_common_catalog::query_kind::QueryKind;
use databend_common_catalog::session_type::SessionType;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::ContextDeps;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use derive_visitor::DriveMut;
use log::info;
use log::warn;
use parking_lot::RwLock;
use sha2::Digest;
use sha2::Sha256;

use super::context_values::resolve_context_values;
use super::execution::RecordingQueryExecutor;
use super::semantic::AggregateRewriter;
use super::semantic::DistinctToGroupBy;
use super::statement_settings::apply_statement_settings;
use crate::BindContext;
use crate::Binder;
use crate::ColumnBindingBuilder;
use crate::ColumnEntry;
use crate::CountSetOps;
use crate::DefinitionScope;
use crate::Metadata;
use crate::NameResolutionContext;
use crate::ScalarBinder;
use crate::VariableNormalizer;
use crate::Visibility;
use crate::binder::check_supported_ident_case_settings;
use crate::binder::lineage_enabled;
use crate::optimizer::OptimizerContext;
use crate::optimizer::ir::SExpr;
use crate::optimizer::optimize;
use crate::planner::QueryExecutor;
use crate::plans::ConstantExpr;
use crate::plans::EvalScalar;
use crate::plans::Plan;
use crate::plans::ScalarExpr;
use crate::plans::ScalarItem;

const PROBE_INSERT_INITIAL_TOKENS: usize = 128;

/// Projection of a fixed DDL source, in the order expected by the insert schema.
pub enum RewriteItem {
    /// A stored column of the source, by column id.
    Column(ColumnId),
    /// SQL text bound against the source table. Reference columns only: a value rendered
    /// as text is read back in the session context.
    Nested(String),
    /// A typed value.
    Constant(Scalar, DataType),
}

pub struct Planner {
    pub(crate) ctx: Arc<dyn TableContext>,
    pub(crate) query_executor: Option<Arc<dyn QueryExecutor>>,
    definition_scope: DefinitionScope,
}

#[derive(Debug, Clone)]
pub struct PlanExtras {
    pub format: Option<String>,
    pub statement: Statement,
}

impl Planner {
    pub fn new(ctx: Arc<dyn TableContext>) -> Self {
        Planner {
            ctx,
            query_executor: None,
            definition_scope: DefinitionScope::session(),
        }
    }

    pub fn new_with_query_executor(
        ctx: Arc<dyn TableContext>,
        query_executor: Arc<dyn QueryExecutor>,
    ) -> Self {
        Planner {
            ctx,
            query_executor: Some(query_executor),
            definition_scope: DefinitionScope::session(),
        }
    }

    /// Bind SQL in `scope` rather than the session's, without changing the session.
    pub fn with_definition_scope(mut self, scope: DefinitionScope) -> Self {
        self.definition_scope = scope;
        self
    }

    /// Bind an existing stored definition as it was written, given its table options.
    /// See [`DefinitionScope::from_stored_options`].
    pub fn with_stored_definition(
        self,
        options: &std::collections::BTreeMap<String, String>,
    ) -> Self {
        self.with_definition_scope(DefinitionScope::from_stored_options(options))
    }

    #[async_backtrace::framed]
    #[fastrace::trace]
    pub async fn plan_sql(&mut self, sql: &str) -> Result<(Plan, PlanExtras)> {
        let extras = self.parse_sql(sql)?;
        let plan = self.plan_stmt(&extras.statement, false).await?;
        Ok((plan, extras))
    }

    /// Parse and bind `sql` without optimizing it or consulting the plan cache.
    ///
    /// Lineage consumers use this to inspect the logical plan exactly as written, since the
    /// optimizer may fold scans away or route them through materialized views.
    #[async_backtrace::framed]
    #[fastrace::trace]
    pub async fn bind_sql(&mut self, sql: &str) -> Result<Plan> {
        let extras = self.parse_sql(sql)?;
        let stmt = &extras.statement;
        let query_kind = get_query_kind(stmt);
        apply_statement_settings(self.ctx.clone(), stmt)?;
        let name_resolution_ctx =
            NameResolutionContext::try_from(self.ctx.get_settings().as_ref())?;
        let binder = Binder::new(
            self.ctx.clone(),
            CatalogManager::instance(),
            name_resolution_ctx,
            Metadata::default_ref(),
        )
        .with_subquery_executor(self.query_executor.clone())
        .with_definition_scope(self.definition_scope.clone());
        // Attach before bind for the same reason as `plan_stmt`: table sources such as
        // ParquetRSTable::create read the query string during binding.
        let attached = self.attach_masked_query_before_bind(query_kind, stmt);
        let plan = binder.bind(stmt).await;
        if !attached {
            self.attach_masked_query(query_kind, stmt);
        }
        plan
    }

    #[fastrace::trace]
    pub fn parse_sql_with_params(
        &self,
        sql: &str,
        params: &serde_json::Value,
    ) -> Result<PlanExtras> {
        self.parse_sql_inner(sql, Some(params))
    }

    pub fn parse_sql(&self, sql: &str) -> Result<PlanExtras> {
        self.parse_sql_inner(sql, None)
    }

    fn parse_sql_inner(&self, sql: &str, params: Option<&serde_json::Value>) -> Result<PlanExtras> {
        let settings = self.ctx.get_settings();
        let sql_dialect = settings.get_sql_dialect()?;
        // compile prql to sql for prql dialect
        let mut prql_converted = false;
        let final_sql: String = match sql_dialect == Dialect::PRQL {
            true => {
                let options = prqlc::Options::default();
                match prqlc::compile(sql, &options) {
                    // Neither the SQL nor the diagnostic is logged: both quote the
                    // statement, which may hold credentials.
                    Ok(res) => {
                        info!("PRQL to SQL conversion successful");
                        prql_converted = true;
                        res
                    }
                    Err(e) => {
                        warn!(
                            "PRQL to SQL conversion failed ({} diagnostics), fallback to raw SQL parsing",
                            e.inner.len()
                        );
                        sql.to_string()
                    }
                }
            }
            false => sql.to_string(),
        };

        // Step 1: Tokenize the SQL.
        let mut tokenizer = Tokenizer::new(&final_sql).peekable();

        let first_token = tokenizer
            .peek()
            .and_then(|token| Some(token.as_ref().ok()?.kind));
        let has_params = params.is_some();
        let is_insert_stmt = !has_params && matches!(first_token, Some(TokenKind::INSERT)) && {
            let mut tokenizer = Tokenizer::new(&final_sql);
            tokenizer.next_chunk::<3>().is_ok_and(|first_three_tokens| {
                matches!(first_token, Some(TokenKind::INSERT))
                    && !first_three_tokens.iter().any(|token| {
                        matches!(
                            token.as_ref().map(|t| t.kind),
                            Ok(TokenKind::ALL) | Ok(TokenKind::FIRST)
                        )
                    })
            })
        };
        let is_replace_stmt = !has_params && matches!(first_token, Some(TokenKind::REPLACE));
        let is_insert_or_replace_stmt = is_insert_stmt || is_replace_stmt;
        let mut tokens: Vec<Token> = if is_insert_or_replace_stmt {
            (&mut tokenizer)
                .take(PROBE_INSERT_INITIAL_TOKENS)
                .take_while(|token| token.is_ok())
                // Make sure the tokens stream is always ended with EOI.
                .chain(std::iter::once(Ok(Token::new_eoi(&final_sql))))
                .collect::<databend_common_ast::Result<_>>()
                .unwrap()
        } else {
            (&mut tokenizer)
                .collect::<databend_common_ast::Result<_>>()
                .map_err(ErrorCode::from)?
        };
        let session_type = self.ctx.get_session_type();
        let in_streaming_load = session_type == SessionType::HTTPStreamingLoad;

        loop {
            let res = try {
                // Step 2: Parse the SQL.
                let (mut stmt, format) = if is_insert_stmt {
                    (
                        parse_raw_insert_stmt(&tokens, sql_dialect, in_streaming_load)
                            .map_err(ErrorCode::from)?,
                        None,
                    )
                } else if is_replace_stmt {
                    (
                        parse_raw_replace_stmt(&tokens, sql_dialect).map_err(ErrorCode::from)?,
                        None,
                    )
                } else {
                    parse_sql(&tokens, sql_dialect).map_err(ErrorCode::from)?
                };
                if !matches!(stmt, Statement::SetStmt { .. })
                    && sql_dialect == Dialect::PRQL
                    && !prql_converted
                {
                    return Err(ErrorCode::SyntaxException("PRQL to SQL conversion failed"));
                }

                // Before the rewrites below and the rest of planning can fail.
                // The text is attached later, once it is final.
                self.ctx.attach_query_kind(get_query_kind(&stmt));
                // Bind before rewrites that can duplicate placeholders (e.g. AVG).
                if let Some(params) = params {
                    substitute_params(&mut stmt, params).map_err(|e| {
                        ErrorCode::BadArguments(format!("parameter substitution failed: {e}"))
                    })?;
                }
                self.replace_stmt(&mut stmt)?;

                PlanExtras {
                    format,
                    statement: stmt,
                }
            };

            let mut maybe_partial_insert = false;

            if is_insert_or_replace_stmt && matches!(tokenizer.peek(), Some(Ok(_))) {
                match res {
                    Ok(PlanExtras {
                        statement:
                            Statement::Insert(InsertStmt {
                                source: InsertSource::Select { .. },
                                ..
                            }),
                        ..
                    })
                    | Ok(PlanExtras {
                        statement:
                            Statement::Replace(ReplaceStmt {
                                source: InsertSource::Select { .. },
                                ..
                            }),
                        ..
                    }) => {
                        maybe_partial_insert = true;
                    }
                    _ => {}
                }
            }

            if (maybe_partial_insert || res.is_err()) && matches!(tokenizer.peek(), Some(Ok(_))) {
                // Remove the EOI.
                tokens.pop();
                // Take the whole tokenizer
                let iter = (&mut tokenizer)
                    .take_while(|token| token.is_ok())
                    .map(|token| token.unwrap())
                    // Make sure the tokens stream is always ended with EOI.
                    .chain(std::iter::once(Token::new_eoi(&final_sql)));
                tokens.extend(iter);
            } else {
                return res;
            }
        }
    }

    #[async_backtrace::framed]
    #[fastrace::trace]
    pub async fn plan_stmt(
        &mut self,
        stmt: &Statement,
        force_disable_distributed_optimization: bool,
    ) -> Result<Plan> {
        // Callers may pass a statement that was not parsed by this planner.
        self.ctx.attach_query_kind(get_query_kind(stmt));
        self.plan_stmt_with_materialized_view_rewrite(
            stmt,
            force_disable_distributed_optimization,
            self.ctx
                .get_settings()
                .get_enable_materialized_view_rewrite()?,
        )
        .await
    }

    pub async fn plan_stmt_without_materialized_view_rewrite(
        &mut self,
        stmt: &Statement,
        force_disable_distributed_optimization: bool,
    ) -> Result<Plan> {
        self.ctx.attach_query_kind(get_query_kind(stmt));
        self.plan_stmt_with_materialized_view_rewrite(
            stmt,
            force_disable_distributed_optimization,
            false,
        )
        .await
    }

    async fn plan_stmt_with_materialized_view_rewrite(
        &mut self,
        stmt: &Statement,
        force_disable_distributed_optimization: bool,
        enable_materialized_view_rewrite: bool,
    ) -> Result<Plan> {
        let start = Instant::now();
        let query_kind = get_query_kind(stmt);
        apply_statement_settings(self.ctx.clone(), stmt)?;
        let settings = self.ctx.get_settings();
        // Step 3: Bind AST with catalog, and generate a pure logical SExpr
        let name_resolution_ctx = NameResolutionContext::try_from(settings.as_ref())?;

        // The session-based cache key does not describe a definition scope: the same
        // SQL can bind differently in a stored definition and as an ordinary query.
        let mut plan_cache_context =
            if enable_materialized_view_rewrite && self.definition_scope.is_session() {
                let distributed =
                    self.enable_distributed_optimization(force_disable_distributed_optimization)?;
                self.build_plan_cache_context(name_resolution_ctx.clone(), stmt, distributed)
                    .await?
            } else {
                None
            };

        if let Some(cache_ctx) = &plan_cache_context {
            // A cached plan skips the binder, which checks the identifier case settings.
            check_supported_ident_case_settings(self.ctx.as_ref(), stmt)?;
            if let Some(plan) = self.get_cache(cache_ctx).await {
                info!(
                    "Logical plan retrieved from cache, elapsed: {:?}",
                    start.elapsed()
                );
                // update for clickhouse handler
                self.ctx.attach_query_str(query_kind, stmt.to_mask_sql());
                return Ok(plan);
            }
        }

        let query_specific_values = self.ctx.get_function_context()?.query_specific_values;
        let metadata = Arc::new(RwLock::new(Metadata::default()));
        let binder = Binder::new(
            self.ctx.clone(),
            CatalogManager::instance(),
            name_resolution_ctx,
            metadata.clone(),
        )
        .with_materialized_view_rewrite(enable_materialized_view_rewrite)
        .with_pre_resolved_mv_bindings(
            plan_cache_context
                .as_mut()
                .map(|cache_ctx| cache_ctx.take_mv_source_bindings())
                .unwrap_or_default(),
        )
        .with_subquery_executor(
            self.query_executor
                .clone()
                .map(|executor| RecordingQueryExecutor::wrap(executor, query_specific_values)),
        )
        .with_definition_scope(self.definition_scope.clone());

        // must attach before bind, because ParquetRSTable::create used it.
        let attached = self.attach_masked_query_before_bind(query_kind, stmt);
        let plan = binder.bind(stmt).await;
        if !attached {
            self.attach_masked_query(query_kind, stmt);
        }
        let plan = plan?;

        // Lineage describes what the user wrote, so capture it before the optimizer
        // rewrites the plan for execution.
        if lineage_enabled() {
            plan.capture_bound_query_lineage();
        }

        // Step 4: Optimize logical inputs, then select and finalize query implementations.
        // Single-statement EXECUTE IMMEDIATE can apply inner settings during binding.
        let settings = self.ctx.get_settings();
        // Logged once per statement here rather than in `is_optimizer_disabled`, which runs for
        // every rule on every plan node.
        if let Ok(skip_list) = settings.get_optimizer_skip_list()
            && !skip_list.is_empty()
        {
            log::warn!("Skipping optimizer components found in optimizer_skip_list: {skip_list}");
        }
        let func_ctx = self.ctx.get_function_context()?;
        let opt_ctx = OptimizerContext::new(self.ctx.clone(), metadata.clone(), func_ctx)
            .with_settings(&settings)?
            .set_enable_distributed_optimization(
                self.enable_distributed_optimization(force_disable_distributed_optimization)?,
            )
            .set_sample_executor(self.query_executor.clone())
            .clone();

        let optimized_plan = optimize(opt_ctx, plan).await?;

        let context_deps = self
            .ctx
            .get_function_context()?
            .query_specific_values
            .deps();
        match resolve_context_values(self.ctx.as_ref(), context_deps).await {
            Ok(context_values) => {
                self.key_result_cache_by_context(context_deps, &context_values);
                if let Some(cache_ctx) = plan_cache_context {
                    self.set_cache(
                        cache_ctx,
                        optimized_plan.clone(),
                        context_deps,
                        context_values,
                    )?;
                }
            }
            Err(err) => {
                // Neither cache can be keyed by the context, so neither may reuse the plan.
                warn!("Query context of the plan cannot be resolved for caches: {err}");
                self.ctx.result_cache_state().set_cacheable(false);
            }
        }

        info!(
            "Logical plan construction completed, elapsed: {:?}",
            start.elapsed()
        );
        Ok(optimized_plan)
    }

    /// Keys the query result cache by `context_values`, the values of `context_deps`, which the
    /// plan took values from: a cached result is reused only by a query that agrees on them.
    /// The key extras are listed in `system.query_cache`, so a value, such as a session variable
    /// or a user name, is listed by its digest.
    fn key_result_cache_by_context(&self, context_deps: ContextDeps, context_values: &[String]) {
        let result_cache_state = self.ctx.result_cache_state();
        for (dep, value) in context_deps.iter().zip(context_values) {
            let digest = Sha256::digest(value.as_bytes());
            result_cache_state.add_cache_key_extra(format!("{}:{digest:x}", dep.name()));
        }
    }

    /// Bind the original table directly. Never resolve the target by name or apply
    /// user query limits, result caching, or materialized view substitutions.
    ///
    /// Like RECLUSTER, a rewrite maintains the stored data: it reads every stored row
    /// and value, not the current user's view. Applying a row access policy would
    /// delete the hidden rows from the overwrite, and a masking policy would store the
    /// masked values.
    pub async fn plan_table_rewrite(
        &self,
        source: Arc<dyn Table>,
        items: Vec<RewriteItem>,
    ) -> Result<Plan> {
        let info = source.get_table_info();
        let database = info.database_name()?.to_string();
        let metadata = Arc::new(RwLock::new(Metadata::default()));
        let index = metadata.write().add_table(
            info.catalog().to_string(),
            database.clone(),
            source,
            None,
            false,
            false,
            None,
        );
        let names = NameResolutionContext::preserve_identifier_case();
        let mut binder = Binder::new(
            self.ctx.clone(),
            CatalogManager::instance(),
            names.clone(),
            metadata.clone(),
        )
        .with_materialized_view_rewrite(false);
        let (mut scan, mut input) = binder.bind_base_table_with_policy(
            &BindContext::new(),
            &database,
            index,
            None,
            &None,
            true,
            false,
        )?;
        let mut output = BindContext::new();
        let mut derived = Vec::new();
        for (pos, item) in items.into_iter().enumerate() {
            let (scalar, ty) = match item {
                RewriteItem::Column(id) => {
                    let m = metadata.read();
                    let column = input
                        .columns
                        .iter()
                        .find(|c| match m.column(c.index) {
                            ColumnEntry::BaseTableColumn(base) => {
                                base.column_id == id && base.path_indices.is_none()
                            }
                            _ => false,
                        })
                        .ok_or_else(|| {
                            ErrorCode::Internal(format!("Missing rewrite source column {id}"))
                        })?;
                    output.add_column_binding(column.clone());
                    continue;
                }
                RewriteItem::Nested(sql) => {
                    let ast = parse_expr(&tokenize_sql(&sql)?, Dialect::MySQL)?;
                    let mut scalar_binder = ScalarBinder::new(
                        &mut input,
                        self.ctx.clone(),
                        &names,
                        metadata.clone(),
                        &[],
                    );
                    scalar_binder.without_masking_policy();
                    scalar_binder.bind(&ast)?
                }
                RewriteItem::Constant(value, ty) => (
                    ScalarExpr::TypedConstantExpr(ConstantExpr { span: None, value }, ty.clone()),
                    ty,
                ),
            };
            let name = format!("_rewrite_{pos}");
            let index = metadata
                .write()
                .add_derived_column(name.clone(), ty.clone());
            output.add_column_binding(
                ColumnBindingBuilder::new(name, index, Box::new(ty), Visibility::Visible).build(),
            );
            derived.push(ScalarItem { scalar, index });
        }
        if !derived.is_empty() {
            scan = SExpr::create_unary(
                Arc::new(EvalScalar { items: derived }.into()),
                Arc::new(scan),
            );
        }
        let opt = OptimizerContext::new(
            self.ctx.clone(),
            metadata.clone(),
            self.ctx.get_function_context()?,
        )
        .with_settings(&self.ctx.get_settings())?
        .set_enable_distributed_optimization(self.enable_distributed_optimization(false)?)
        .clone();
        optimize(opt, Plan::Query {
            s_expr: Box::new(scan.into()),
            metadata,
            bind_context: Box::new(output),
            rewrite_kind: None,
            ignore_result: false,
            formatted_ast: None,
        })
        .await
    }

    /// Whether to optimize a statement for distributed execution: it runs on a cluster of more
    /// than one node, and neither the caller nor `enforce_local` keeps it on this node.
    fn enable_distributed_optimization(
        &self,
        force_disable_distributed_optimization: bool,
    ) -> Result<bool> {
        Ok(!force_disable_distributed_optimization
            && !self.ctx.get_cluster().is_empty()
            && !self.ctx.get_settings().get_enforce_local()?)
    }

    fn add_max_rows_limit(&self, statement: &mut Statement) {
        let max_rows = self.ctx.get_settings().get_max_result_rows().unwrap();
        if max_rows == 0 {
            return;
        }

        if let Statement::Query(query) = statement {
            if query.limit.is_empty() {
                query.limit = vec![Expr::Literal {
                    span: None,
                    value: Literal::UInt64(max_rows),
                }];
            }
        }
    }

    fn replace_stmt(&self, stmt: &mut Statement) -> Result<()> {
        let name_resolution_ctx =
            NameResolutionContext::try_from(self.ctx.get_settings().as_ref())?;

        let mut variable_normalizer =
            VariableNormalizer::new(&name_resolution_ctx, self.ctx.clone());

        stmt.drive_mut(&mut variable_normalizer);
        variable_normalizer.render_error()?;

        stmt.drive_mut(&mut DistinctToGroupBy::default());
        stmt.drive_mut(&mut AggregateRewriter::default());
        let mut set_ops_counter = CountSetOps::default();
        stmt.drive_mut(&mut set_ops_counter);
        let max_set_ops = self.ctx.get_settings().get_max_set_operator_count()?;
        if max_set_ops < set_ops_counter.count as u64 {
            return Err(ErrorCode::SyntaxException(format!(
                "Set operations count {} exceeds maximum limit {}",
                set_ops_counter.count, max_set_ops
            )));
        }

        self.add_max_rows_limit(stmt);
        Ok(())
    }
}

impl Planner {
    /// Dynamic SQL is attached by the binder after evaluating its script, and
    /// the first attached query text wins: skip it here. Returns whether `stmt`
    /// was attached. Then attaching it again after binding would repeat the same
    /// text and secrets, and the first attached text (and kind) is kept anyway,
    /// so callers skip it: masking formats the whole statement, which is costly
    /// for long statements.
    fn attach_masked_query_before_bind(&self, kind: QueryKind, stmt: &Statement) -> bool {
        if is_execute_immediate(stmt) {
            return false;
        }
        self.attach_masked_query(kind, stmt);
        true
    }

    /// Call after binding, also if it failed, unless `stmt` was attached before
    /// binding. The first attached query text wins, so for dynamic SQL this only
    /// records the statement, with its expression's literals hidden, if binding
    /// failed before evaluating it.
    fn attach_masked_query(&self, kind: QueryKind, stmt: &Statement) {
        let (sql, secrets) = stmt.to_mask_sql_with_secrets();
        self.ctx.add_query_secrets(secrets);
        self.ctx.attach_query_str(kind, sql);
    }
}

fn is_execute_immediate(stmt: &Statement) -> bool {
    match stmt {
        Statement::ExecuteImmediate(_) => true,
        Statement::StatementWithSettings { stmt, .. } => is_execute_immediate(stmt),
        _ => false,
    }
}

pub fn get_query_kind(stmt: &Statement) -> QueryKind {
    match stmt {
        Statement::Query { .. } => QueryKind::Query,
        Statement::StatementWithSettings { stmt, .. } => get_query_kind(stmt),
        Statement::CopyIntoTable(_) => QueryKind::CopyIntoTable,
        Statement::CopyIntoLocation(_) => QueryKind::CopyIntoLocation,
        Statement::Explain { .. } | Statement::ExplainAnalyze { .. } => QueryKind::Explain,
        Statement::Insert(_) => QueryKind::Insert,
        Statement::Replace(_)
        | Statement::Delete(_)
        | Statement::MergeInto(_)
        | Statement::OptimizeTable(_)
        | Statement::Update(_) => QueryKind::Update,
        _ => QueryKind::Other,
    }
}
