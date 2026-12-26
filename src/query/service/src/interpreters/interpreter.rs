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

// Logs from this module will show up as "[INTERPRETER] ...".
databend_common_tracing::register_module_tag!("[INTERPRETER]");

use std::sync::Arc;

use databend_common_ast::ast::AlterTableAction;
use databend_common_ast::ast::AlterTableStmt;
use databend_common_ast::ast::Literal;
use databend_common_ast::ast::ModifyColumnAction;
use databend_common_ast::ast::Statement;
use databend_common_ast::parser::mask_raw_sql_with_secrets;
use databend_common_base::base::short_sql;
use databend_common_base::runtime::ThreadTracker;
use databend_common_base::runtime::TrackingPayloadExt;
use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::query_kind::QueryKind;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_exception::ResultExt;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::SendableDataBlockStream;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_pipeline::core::SourcePipeBuilder;
use databend_common_pipeline::core::always_callback;
use databend_common_sql::PlanExtras;
use databend_common_sql::Planner;
use databend_common_sql::plans::Plan;
use databend_storages_common_cache::CacheManager;
use derive_visitor::DriveMut;
use derive_visitor::VisitorMut;
use md5::Digest;
use md5::Md5;

use crate::interpreters::common::QueryFinishHooks;
use crate::interpreters::common::log_query_finished;
use crate::interpreters::common::log_query_lineage;
use crate::interpreters::common::log_query_start;
use crate::interpreters::interpreter_txn_commit::execute_commit_statement;
use crate::pipelines::PipelineBuildResult;
use crate::pipelines::executor::ExecutorSettings;
use crate::pipelines::executor::PipelineCompleteExecutor;
use crate::pipelines::executor::PipelinePullingExecutor;
use crate::pipelines::memory_series::start_memory_series;
use crate::schedulers::ServiceQueryExecutor;
use crate::sessions::AcquireQueueGuard;
use crate::sessions::QueriesQueueManager;
use crate::sessions::QueryContext;
use crate::sessions::QueryEntry;
use crate::sessions::TableContext;
use crate::sessions::TableContextCachePolicy;
use crate::sessions::TableContextLicense;
use crate::sessions::TableContextProgress;
use crate::sessions::TableContextQueryIdentity;
use crate::sessions::TableContextQueryState;
use crate::sessions::TableContextSession;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTelemetry;
use crate::stream::DataBlockStream;
use crate::stream::PullingExecutorStream;

#[async_trait::async_trait]
/// Interpreter is a trait for different PlanNode
/// Each type of planNode has its own corresponding interpreter
pub trait Interpreter: Sync + Send {
    /// Return the name of Interpreter, such as "CreateDatabaseInterpreter"
    fn name(&self) -> &str;

    fn is_txn_command(&self) -> bool {
        false
    }

    fn is_ddl(&self) -> bool;

    /// Maintenance statements (ANALYZE, compaction, recluster, vacuum, refreshes) run under
    /// `CachePolicy::MAINTENANCE`: they bypass the disk cache, neither reading nor filling it,
    /// as it serves queries. They still use the memory caches.
    fn is_maintenance(&self) -> bool {
        false
    }

    /// Top-level entry point for user-facing queries (HTTP and MySQL handlers).
    /// Logs Start/Finish, runs hooks, collects profiles.
    /// Internal callers should use `execute_with_hooks()` with the appropriate `QueryFinishHooks`.
    #[async_backtrace::framed]
    #[fastrace::trace]
    async fn execute(&self, ctx: Arc<QueryContext>) -> Result<SendableDataBlockStream> {
        self.execute_with_hooks(ctx, QueryFinishHooks::top_level())
            .await
    }

    /// Build and run the pipeline with the given lifecycle hooks.
    /// All logging (start/finish) is handled here based on `hooks.log_finished`.
    ///
    /// Runs inside a tracking scope whose `io_stats` and `perf_query_token` are the
    /// query's own, so the pipeline nodes built here (which capture the current
    /// payload) attribute their storage IO and on-demand profiling samples to
    /// the query no matter which handler called us. Handlers that already
    /// installed them see no change.
    async fn execute_with_hooks(
        &self,
        ctx: Arc<QueryContext>,
        hooks: QueryFinishHooks,
    ) -> Result<SendableDataBlockStream> {
        let query_io_stats = ctx.get_local_io_stats();
        let query_perf_token = ctx.get_perf_query_token();
        let already_tracked = ThreadTracker::io_stats()
            .is_some_and(|current| Arc::ptr_eq(current, &query_io_stats))
            && ThreadTracker::perf_query_token() == query_perf_token;
        if self.is_maintenance() {
            ctx.set_cache_policy(ctx.cache_policy().at_most(CachePolicy::MAINTENANCE));
        }
        if already_tracked {
            return self.execute_with_hooks_inner(ctx, hooks).await;
        }

        let mut tracking_payload = ThreadTracker::new_tracking_payload();
        tracking_payload.io_stats = Some(query_io_stats);
        tracking_payload.perf_query_token = query_perf_token;
        tracking_payload
            .tracking(self.execute_with_hooks_inner(ctx, hooks))
            .await
    }

    async fn execute_with_hooks_inner(
        &self,
        ctx: Arc<QueryContext>,
        hooks: QueryFinishHooks,
    ) -> Result<SendableDataBlockStream> {
        if hooks.log_finished {
            log_query_start(&ctx);
        }
        let log_finished = hooks.log_finished;

        // `on_finished` is installed during build_pipeline_before_execute.
        // Failures before that need finish logging here; after that, all
        // failures (including Drop paths) are owned by the pipeline callback,
        // which is guaranteed by FinishedCallbackChain::apply to fire at most
        // once.
        let mut finish_hook_installed = false;
        let built_pipeline = match build_pipeline_before_execute(
            self,
            ctx.clone(),
            hooks,
            &mut finish_hook_installed,
        )
        .await
        {
            Ok(built_pipeline) => built_pipeline,
            Err(err) => {
                if log_finished && !finish_hook_installed {
                    log_query_finished(&ctx, Some(err.clone()));
                }
                return Err(err);
            }
        };

        execute_built_pipeline(self, built_pipeline).await
    }

    async fn get_dynamic_schema(&self) -> Option<DataSchemaRef> {
        None
    }

    /// The core of the databend processor which will execute the logical plan and build the pipeline
    // Share one lifetime between the receiver and future to avoid expensive
    // `Self: 'async_trait` obligations generated by async_trait.
    fn execute2(&self) -> futures::future::BoxFuture<'_, Result<PipelineBuildResult>>;

    fn set_source_pipe_builder(&self, _builder: Option<SourcePipeBuilder>) -> Result<()> {
        Err(ErrorCode::Unimplemented(format!(
            "UnImplement set_source_pipe_builder method for {:?}",
            self.name()
        )))
    }

    fn inject_result(&self) -> Result<SendableDataBlockStream> {
        Ok(Box::pin(DataBlockStream::create(None, vec![])))
    }
}

pub type InterpreterPtr = Arc<dyn Interpreter>;

enum BuiltPipeline {
    Finished(SendableDataBlockStream),
    Complete(Arc<PipelineCompleteExecutor>),
    Pulling(PipelinePullingExecutor),
}

async fn build_pipeline_before_execute(
    interpreter: &(impl Interpreter + ?Sized),
    ctx: Arc<QueryContext>,
    hooks: QueryFinishHooks,
    finish_hook_installed: &mut bool,
) -> Result<BuiltPipeline> {
    {
        let mutation_status = ctx.mutation_state().mutation_status();
        let mut mutation_status = mutation_status.write().unwrap();
        mutation_status.insert_rows = 0;
        mutation_status.deleted_rows = 0;
        mutation_status.update_rows = 0;
    }

    let make_error = || "failed to execute interpreter";

    ctx.set_status_info("Building execution pipeline");
    ctx.check_aborting().with_context(make_error)?;

    let allow_disk_cache = {
        let license_key = ctx.get_license_key();
        match LicenseManagerSwitch::instance().check_license(license_key.clone()) {
            Ok(_) => true,
            Err(e) if !license_key.is_empty() => {
                let msg = format!(
                    "CRITICAL ALERT: License validation FAILED - enterprise features DISABLED, System may operate in DEGRADED MODE with LIMITED CAPABILITIES and REDUCED PERFORMANCE. Please contact us at https://www.databend.com/contact-us/ or email hi@databend.com to restore full functionality: {}",
                    e
                );
                log::error!("{msg}");
                log::warn!("{msg}");
                false
            }
            _ => false,
        }
    };

    CacheManager::instance().set_disk_allowed(allow_disk_cache);

    // Only the top-level execution samples memory and takes the debug process memory limit, from
    // before the build, which already runs this node's non-root fragments of a distributed query.
    let memory_series = match hooks.log_finished {
        true => {
            let process_limit = ctx.get_settings().get_debug_process_memory_limit()?;
            if process_limit != 0
                && let Some(mem_stat) = ctx.get_query_memory_tracking()
            {
                mem_stat.set_process_limit(process_limit as i64);
            }
            start_memory_series(&ctx)?
        }
        false => None,
    };

    let mut build_res = interpreter.execute2().await?;

    if build_res.main_pipeline.is_empty() {
        if hooks.log_finished {
            log_query_finished(&ctx, None);
        }
        if hooks.log_lineage {
            log_query_lineage(&ctx);
        }
        return Ok(BuiltPipeline::Finished(Box::pin(DataBlockStream::create(
            None,
            vec![],
        ))));
    }

    if let Some(memory_series) = memory_series {
        memory_series.attach(&mut build_res.main_pipeline);
    }

    let query_ctx = ctx.clone();
    build_res
        .main_pipeline
        .set_on_finished(always_callback(hooks.into_callback(query_ctx)));
    *finish_hook_installed = true;

    ctx.set_status_info("Executing pipeline");

    let settings = ctx.get_settings();
    build_res.set_max_threads(settings.get_max_threads()? as usize);
    let settings = ExecutorSettings::try_create(ctx.clone())?;

    if build_res.main_pipeline.is_complete_pipeline()? {
        let mut pipelines = build_res.sources_pipelines;
        pipelines.push(build_res.main_pipeline);

        let complete_executor = PipelineCompleteExecutor::from_pipelines(pipelines, settings)?;

        ctx.set_executor(complete_executor.get_inner())?;
        Ok(BuiltPipeline::Complete(complete_executor))
    } else {
        // Record result progress as blocks are produced into the pulling
        // channel. See `PullingSink::progress` for why counting on the consumer
        // side undercounts `result_rows`.
        let pulling_executor = PipelinePullingExecutor::from_pipelines_with_progress(
            build_res,
            settings,
            Some(ctx.get_result_progress()),
        )?;

        ctx.set_executor(pulling_executor.get_inner())?;
        Ok(BuiltPipeline::Pulling(pulling_executor))
    }
}

async fn execute_built_pipeline(
    interpreter: &(impl Interpreter + ?Sized),
    built_pipeline: BuiltPipeline,
) -> Result<SendableDataBlockStream> {
    match built_pipeline {
        BuiltPipeline::Finished(stream) => Ok(stream),
        BuiltPipeline::Complete(complete_executor) => {
            complete_executor.execute().await?;
            interpreter.inject_result()
        }
        // Result progress is recorded by `PullingSink` while blocks are
        // produced, so no consumer-side wrapper is needed here.
        BuiltPipeline::Pulling(pulling_executor) => {
            Ok(Box::pin(PullingExecutorStream::create(pulling_executor)?))
        }
    }
}

/// There are two steps to execute a query:
/// 1. Plan the SQL
/// 2. Execute the plan -- interpreter
///
/// This function is used to plan the SQL. If an error occurs, we will log the query start and finished.
pub async fn interpreter_plan_sql(
    ctx: Arc<QueryContext>,
    sql: &str,
    acquire_queue: bool,
    params: Option<&serde_json::Value>,
) -> Result<(Plan, PlanExtras, AcquireQueueGuard)> {
    let result = plan_sql(ctx.clone(), sql, acquire_queue, params).await;
    let mut stmt = if let Ok((_, extras, _)) = &result {
        Some(extras.statement.clone())
    } else {
        // Only log if there's an error. Planning failed, so the SQL may not
        // parse; mask it before truncation can split a secret. Its values also
        // scrub the error text written to query history.
        let (masked, secrets) = mask_raw_sql_with_secrets(sql);
        ctx.add_query_secrets(secrets);
        ctx.attach_query_str(QueryKind::Unknown, masked);
        log_query_start(&ctx);
        log_query_finished(&ctx, result.as_ref().err().cloned());
        None
    };

    attach_query_hash(&ctx, &mut stmt, sql)?;

    result
}

pub async fn auto_commit_if_not_allowed_in_transaction(
    ctx: Arc<QueryContext>,
    stmt: &Statement,
) -> Result<()> {
    if !stmt.allowed_in_multi_statement() {
        execute_commit_statement(ctx.clone()).await?;
    }
    if !stmt.is_transaction_command() && ctx.txn_mgr().lock().is_fail() {
        let err = ErrorCode::CurrentTransactionIsAborted(
            "Current transaction is aborted, commands ignored until end of transaction block",
        );
        return Err(err);
    }
    Ok(())
}

/// A replayed query must bind only the tables its replay check allowed, and a
/// materialized view rewrite, or a cached plan, may add one.
async fn plan_stmt(ctx: &QueryContext, planner: &mut Planner, stmt: &Statement) -> Result<Plan> {
    if ctx.is_nested_execution_forbidden() {
        planner
            .plan_stmt_without_materialized_view_rewrite(stmt, false)
            .await
    } else {
        planner.plan_stmt(stmt, false).await
    }
}

// Note: Please synchronize the changes made in the plan_sql function to src/query/service/src/interpreters/interpreter_report_issue.rs
async fn plan_sql(
    ctx: Arc<QueryContext>,
    sql: &str,
    acquire_queue: bool,
    params: Option<&serde_json::Value>,
) -> Result<(Plan, PlanExtras, AcquireQueueGuard)> {
    let mut planner = Planner::new_with_query_executor(
        ctx.clone(),
        Arc::new(ServiceQueryExecutor::new(QueryContext::create_from(
            ctx.as_ref(),
        ))),
    );

    let extras = match params {
        Some(params) => planner.parse_sql_with_params(sql, params)?,
        None => planner.parse_sql(sql)?,
    };

    auto_commit_if_not_allowed_in_transaction(ctx.clone(), &extras.statement).await?;
    if !acquire_queue {
        // If queue guard is not required, plan the statement directly.
        let plan = plan_stmt(&ctx, &mut planner, &extras.statement).await?;
        return Ok((plan, extras, AcquireQueueGuard::create(vec![])));
    }

    let need_acquire_lock = need_acquire_lock(ctx.clone(), &extras.statement);
    if need_acquire_lock {
        // If a lock is required, acquire the queue guard before
        // planning the statement, to avoid potential deadlocks.
        // See PR https://github.com/databendlabs/databend/pull/16632
        let query_entry = QueryEntry::create_entry(&ctx, true)?;
        let guard = QueriesQueueManager::instance().acquire(query_entry).await?;
        let plan = plan_stmt(&ctx, &mut planner, &extras.statement).await?;
        Ok((plan, extras, guard))
    } else {
        // No lock is needed, plan the statement first, then acquire the queue guard.
        let plan = plan_stmt(&ctx, &mut planner, &extras.statement).await?;
        let query_entry = QueryEntry::create(&ctx, &plan)?;
        let guard = QueriesQueueManager::instance().acquire(query_entry).await?;
        Ok((plan, extras, guard))
    }
}

/// Without a statement, the query is hashed by its text `sql`, shortened.
pub(crate) fn attach_query_hash(
    ctx: &Arc<QueryContext>,
    stmt: &mut Option<Statement>,
    sql: &str,
) -> Result<()> {
    let (query_hash, query_parameterized_hash) = if let Some(stmt) = stmt {
        let query_hash = format!("{:x}", Md5::digest(stmt.to_string()));
        // Use Literal::Null replace literal. Ignore Literal.
        // SELECT * FROM t1 WHERE name = 'data' => SELECT * FROM t1 WHERE name = NULL
        // SELECT * FROM t1 WHERE name = 'bend' => SELECT * FROM t1 WHERE name = NULL
        #[derive(VisitorMut)]
        #[visitor(Literal(enter))]
        struct AstVisitor;

        impl AstVisitor {
            fn enter_literal(&mut self, lit: &mut Literal) {
                *lit = Literal::Null;
            }
        }

        stmt.drive_mut(&mut AstVisitor);

        (query_hash, format!("{:x}", Md5::digest(stmt.to_string())))
    } else {
        // Shortened only here: it counts the graphemes of long statements.
        let sql = short_sql(
            sql.to_string(),
            ctx.get_settings().get_short_sql_max_length()?,
        );
        let hash = format!("{:x}", Md5::digest(sql));
        (hash.to_string(), hash)
    };

    ctx.attach_query_hash(query_hash, query_parameterized_hash);
    Ok(())
}

/// Check if the statement need acquire a table lock.
fn need_acquire_lock(ctx: Arc<QueryContext>, stmt: &Statement) -> bool {
    if !ctx.get_settings().get_enable_table_lock().unwrap_or(false) {
        return false;
    }

    match stmt {
        Statement::Replace(_)
        | Statement::MergeInto(_)
        | Statement::Update(_)
        | Statement::Delete(_)
        | Statement::TruncateTable(_)
        | Statement::OptimizeTable(_) => true,
        Statement::AlterTable(AlterTableStmt { action, .. }) => matches!(
            action,
            AlterTableAction::MaterializeTableTtl
                | AlterTableAction::ModifyColumn {
                    action: ModifyColumnAction::SetDataType(_),
                }
        ),
        _ => false,
    }
}
