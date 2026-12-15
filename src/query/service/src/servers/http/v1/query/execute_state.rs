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
use std::sync::Arc;
use std::time::SystemTime;

use ExecuteState::*;
use databend_common_ast::parser::mask_raw_sql_secrets;
use databend_common_base::base::ProgressValues;
use databend_common_base::base::SpillProgress;
use databend_common_base::runtime::CatchUnwindFuture;
use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_exception::ResultExt;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::Scalar;
use databend_common_settings::Settings;
use databend_common_storage::DataOperator;
use databend_storages_common_cache::TempDirManager;
use databend_storages_common_session::TxnManagerRef;
use databend_storages_common_session::TxnState;
use futures::StreamExt;
use log::debug;
use log::error;
use log::info;
use log::warn;
use parking_lot::Mutex;
use serde::Deserialize;
use serde::Serialize;

use super::http_query::HttpSessionConf;
use super::http_query::ResponseState;
use super::http_query_manager::HttpQueryManager;
use super::sized_spsc::SizedChannelSender;
use crate::interpreters::Interpreter;
use crate::interpreters::InterpreterFactory;
use crate::interpreters::InterpreterQueryLog;
use crate::interpreters::hook_clear_m_cte_temp_table;
use crate::interpreters::interpreter_plan_sql;
use crate::servers::http::v1::http_query_handlers::ArrowFeatures;
use crate::servers::http::v1::http_query_handlers::QueryResponseSettings;
use crate::sessions::AcquireQueueGuard;
use crate::sessions::QueryAffect;
use crate::sessions::QueryContext;
use crate::sessions::Session;
use crate::sessions::TableContextProgress;
use crate::sessions::TableContextQueryIdentity;
use crate::sessions::TableContextQueryInfo;
use crate::sessions::TableContextQueryState;
use crate::sessions::TableContextSettings;
use crate::spillers::LiteSpiller;
use crate::spillers::SpillerConfig;
use crate::spillers::SpillerDiskConfig;
use crate::spillers::SpillerType;

type Sender = SizedChannelSender<LiteSpiller>;

pub(crate) const LEGACY_ARROW_RESULT_VERSION: u64 = 1;
pub(crate) const ARROW_FEATURE_NEGOTIATION_VERSION: u64 = 3;
pub(crate) const SERVER_MAX_ARROW_RESULT_VERSION: u64 = ARROW_FEATURE_NEGOTIATION_VERSION;

pub struct ExecutionError;

#[derive(Serialize, Deserialize, Debug, Copy, Clone, PartialEq, Eq)]
pub enum ExecuteStateKind {
    Starting,
    Running,
    Failed,
    Succeeded,
}

impl ExecuteStateKind {
    pub fn is_stopped(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed)
    }
}

impl std::fmt::Display for ExecuteStateKind {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{:?}", self)
    }
}

#[derive(Clone, Serialize, Deserialize, Default, Debug)]
pub struct Progresses {
    pub scan_progress: ProgressValues,
    pub write_progress: ProgressValues,
    pub result_progress: ProgressValues,
    pub total_scan: ProgressValues,
    pub spill_progress: SpillProgress,
}

impl Progresses {
    fn from_context(ctx: &Arc<QueryContext>) -> Self {
        Progresses {
            scan_progress: ctx.get_scan_progress_value(),
            write_progress: ctx.get_write_progress_value(),
            result_progress: ctx.get_result_progress_value(),
            total_scan: ctx.get_total_scan_value(),
            spill_progress: ctx.get_total_spill_progress(),
        }
    }
}

pub enum ExecuteState {
    Starting(ExecuteStarting),
    Running(ExecuteRunning),
    Stopped(Box<ExecuteStopped>),
}

impl ExecuteState {
    pub(crate) fn extract(&self) -> (ExecuteStateKind, Option<ErrorCode<ExecutionError>>) {
        match self {
            Starting(_) => (ExecuteStateKind::Starting, None),
            Running(_) => (ExecuteStateKind::Running, None),
            Stopped(v) => match &v.reason {
                Ok(_) => (ExecuteStateKind::Succeeded, None),
                Err(e) => (ExecuteStateKind::Failed, Some(e.clone())),
            },
        }
    }
}

pub struct ExecuteStarting {
    pub(crate) ctx: Arc<QueryContext>,
    pub(crate) sender: Option<Sender>,
    pub(crate) arrow_result_version: Option<u64>,
    pub(crate) arrow_features: Option<ArrowFeatures>,
}

pub struct ExecuteRunning {
    // used to kill query
    session: Arc<Session>,
    // mainly used to get progress for now
    pub(crate) ctx: Arc<QueryContext>,
    schema: DataSchemaRef,
    response_settings: Option<QueryResponseSettings>,
    has_result_set: bool,
    #[allow(dead_code)]
    queue_guard: AcquireQueueGuard,
}

pub struct ExecuteStopped {
    pub schema: DataSchemaRef,
    pub response_settings: Option<QueryResponseSettings>,
    pub has_result_set: Option<bool>,
    pub stats: Progresses,
    pub affect: Option<QueryAffect>,
    pub reason: Result<(), ExecutionError>,
    pub session_state: ExecutorSessionState,
    pub query_duration_ms: i64,
    pub warnings: Vec<String>,
}

pub struct Executor {
    pub query_id: String,
    pub state: ExecuteState,
    pub(super) sent_session: SentSession,
    pub(super) txn_saved: bool,
}

/// The session last sent to the client by a reply of this query.
#[derive(Default)]
pub(super) struct SentSession {
    pub(super) conf: Option<HttpSessionConf>,
    /// The highest page number whose reply carried `conf`, among replies that a later request
    /// for the same page can only retry.
    page: Option<usize>,
    /// The highest page number with a replayable reply, even if it omitted the session.
    replied: Option<usize>,
    /// Resend once if the page already had a replayable reply or a later poll carried
    /// a changed session without advancing the page.
    superseded: bool,
}

/// What a reply is for, as far as [`SentSession::reply`] needs to know.
#[derive(Clone, Copy)]
pub(super) struct SessionReply {
    pub(super) page_no: usize,
    /// The request is a POST retried with the same query ID.
    pub(super) retried: bool,
    /// A later request for `page_no` can only retry this reply: it does not point to `page_no`
    /// again, unlike an empty long-poll reply of a running query.
    pub(super) replayable: bool,
}

impl SentSession {
    /// The session for a reply.
    ///
    /// A session is sent only when it changed, so that the later pages of an earlier query do
    /// not overwrite the session of a query the client ran meanwhile (#18162). Three cases
    /// resend it unchanged, as the client may have lost the reply that carried it:
    /// - A retried POST.
    /// - A request for a page up to the last one whose replayable reply carried the session,
    ///   such as a retried last page. Polls of a page whose reply pointed to it again are not
    ///   retries.
    /// - The next request after a reply carried a new session that a retry of it may not get:
    ///   the page already had a replayable reply (a retried request and its original), or a
    ///   reply after the first one points to its own page again. Only once, so that polls do not
    ///   repeat it. The first reply is the one to the POST, which the client retries as a POST.
    pub(super) fn reply(
        &mut self,
        reply: SessionReply,
        session: HttpSessionConf,
    ) -> Option<HttpSessionConf> {
        let page_no = reply.page_no;
        let replay = reply.retried || self.page.is_some_and(|sent| page_no <= sent);
        let first = self.conf.is_none();
        let answered = self.replied.is_some_and(|replied| page_no <= replied);
        let changed = self.conf.as_ref() != Some(&session);
        if reply.replayable {
            self.replied = self.replied.max(Some(page_no));
        }
        if !replay && !changed && !self.superseded {
            return None;
        }
        self.superseded = changed && (answered || (!reply.replayable && !first));
        self.conf = Some(session.clone());
        if reply.replayable {
            self.page = self.page.max(Some(page_no));
        }
        Some(session)
    }
}

// ExecutorSessionState is used to record the session state when the query is stopped.
// The HTTP Query API returns the session state to the client on each request. The client
// may store these new session state, and pass it to the next http query request.
#[derive(Debug, Clone)]
pub struct ExecutorSessionState {
    pub current_catalog: String,
    pub current_database: String,
    pub current_role: Option<String>,
    pub secondary_roles: Option<Vec<String>>,
    pub settings: Arc<Settings>,
    pub txn_manager: TxnManagerRef,
    pub variables: HashMap<String, Scalar>,
    pub last_query_result_cache_key: String,
}

impl ExecutorSessionState {
    pub fn new(session: Arc<Session>) -> Self {
        let mut last_query_result_cache_key = String::new();

        if let Some(last_query_id) = session.get_current_query_id() {
            if let Some(meta_key) = session.get_query_result_cache_key(&last_query_id) {
                last_query_result_cache_key = meta_key;
            }
        }

        Self {
            current_catalog: session.get_current_catalog(),
            current_database: session.get_current_database(),
            current_role: session.get_current_role().map(|r| r.name),
            secondary_roles: session.get_secondary_roles(),
            settings: session.get_settings(),
            txn_manager: session.txn_mgr(),
            variables: session.get_all_variables(),
            last_query_result_cache_key,
        }
    }
}

impl Executor {
    pub(super) fn save_active_txn(&mut self) {
        if self.txn_saved
            || !self
                .sent_session
                .conf
                .as_ref()
                .is_some_and(|conf| conf.txn_state == Some(TxnState::Active))
        {
            return;
        }
        let Stopped(stopped) = &self.state else {
            return;
        };
        if stopped.reason.is_err() {
            return;
        }
        let session = &stopped.session_state;
        if session.txn_manager.lock().state() == TxnState::Active {
            let timeout = session
                .settings
                .get_idle_transaction_timeout_secs()
                .unwrap();
            HttpQueryManager::instance().add_txn(
                self.query_id.clone(),
                session.txn_manager.clone(),
                timeout,
            );
            self.txn_saved = true;
        }
    }

    pub fn get_response_state(&self) -> ResponseState {
        let (exe_state, err) = self.state.extract();
        let schema = match &self.state {
            Starting(_) => Default::default(),
            Running(r) => r.schema.clone(),
            Stopped(f) => f.schema.clone(),
        };

        let response_settings = match &self.state {
            Starting(_) => None,
            Running(r) => r.response_settings.clone(),
            Stopped(f) => f.response_settings.clone(),
        };

        let arrow_result_version = match &self.state {
            Starting(s) => s.arrow_result_version,
            Running(_) | Stopped(_) => response_settings
                .as_ref()
                .and_then(|settings| settings.arrow_result_version),
        };
        let arrow_features = match &self.state {
            Starting(s) => s.arrow_features.clone(),
            Running(_) | Stopped(_) => response_settings
                .as_ref()
                .and_then(|settings| settings.arrow_features.clone()),
        };

        ResponseState {
            running_time_ms: self.get_query_duration_ms(),
            progresses: self.get_progress(),
            state: exe_state,
            error: err,
            response_settings,
            arrow_result_version,
            arrow_features,
            warnings: self.get_warnings(),
            affect: self.get_affect(),
            schema,
            has_result_set: self.has_result_set(),
        }
    }

    pub fn has_result_set(&self) -> Option<bool> {
        match &self.state {
            Starting(_) => None,
            Running(r) => Some(r.has_result_set),
            Stopped(f) => f.has_result_set,
        }
    }

    pub fn get_progress(&self) -> Progresses {
        match &self.state {
            Starting(_) => Default::default(),
            Running(r) => Progresses::from_context(&r.ctx),
            Stopped(f) => f.stats.clone(),
        }
    }

    pub fn get_affect(&self) -> Option<QueryAffect> {
        match &self.state {
            Starting(_) => None,
            Running(r) => r.ctx.get_affect(),
            Stopped(r) => r.affect.clone(),
        }
    }

    pub fn get_warnings(&self) -> Vec<String> {
        match &self.state {
            Starting(_) => vec![],
            Running(r) => r.ctx.pop_warnings(),
            Stopped(r) => r.warnings.clone(),
        }
    }

    pub fn get_session_state(&self) -> ExecutorSessionState {
        match &self.state {
            Starting(r) => ExecutorSessionState::new(r.ctx.get_current_session()),
            Running(r) => ExecutorSessionState::new(r.ctx.get_current_session()),
            Stopped(r) => r.session_state.clone(),
        }
    }

    pub fn update_schema(this: &Arc<Mutex<Executor>>, schema: DataSchemaRef) {
        match &mut this.lock().state {
            Starting(_) => {}
            Running(r) => r.schema = schema,
            Stopped(f) => f.schema = schema,
        }
    }

    pub fn get_query_duration_ms(&self) -> i64 {
        match &self.state {
            Starting(ExecuteStarting { ctx, .. }) | Running(ExecuteRunning { ctx, .. }) => {
                ctx.get_query_duration_ms()
            }
            Stopped(f) => f.query_duration_ms,
        }
    }

    /// Returns false if the query was stopped (closed or killed) while Starting.
    pub fn start_to_running(this: &Arc<Mutex<Executor>>, state: ExecuteState) -> bool {
        let mut guard = this.lock();
        if let Starting(_) = &guard.state {
            guard.state = state;
            true
        } else {
            false
        }
    }

    pub fn fail_to_start(this: &Arc<Mutex<Executor>>, stopped: ExecuteStopped) {
        let mut guard = this.lock();
        if let Starting(_) = &guard.state {
            // Publish the failed transaction state before any page can return it.
            stopped.session_state.txn_manager.lock().set_fail();
            guard.state = Stopped(Box::new(stopped));
        }
    }

    pub fn stop<C>(this: &Arc<Mutex<Executor>>, reason: Result<(), C>) {
        let reason = reason.with_context(|| "execution stopped");
        let mut guard = this.lock();

        let state = match &guard.state {
            Starting(s) => {
                info!(
                    query_id = guard.query_id, reason:? = reason;
                    "Query state transitioning from Starting to Stopped"
                );

                s.ctx.get_abort_notify().notify_waiters();
                if let Err(e) = &reason {
                    InterpreterQueryLog::log_finish(
                        &s.ctx,
                        SystemTime::now(),
                        Some(e.clone()),
                        false,
                        &[],
                    )
                    .unwrap_or_else(|e| error!("Failed to write query_log: {:?}", e));
                }
                if let Err(e) = &reason {
                    if e.code() != ErrorCode::CLOSED_QUERY {
                        s.ctx.get_current_session().txn_mgr().lock().set_fail();
                    }
                }
                ExecuteStopped {
                    stats: Default::default(),
                    schema: Default::default(),
                    response_settings: None,
                    has_result_set: None,
                    reason: reason.clone(),
                    session_state: ExecutorSessionState::new(s.ctx.get_current_session()),
                    query_duration_ms: s.ctx.get_query_duration_ms(),
                    warnings: s.ctx.pop_warnings(),
                    affect: Default::default(),
                }
            }
            Running(r) => {
                info!(
                    "Query {} state transitioning from Running to Stopped, reason: {:?}",
                    guard.query_id, reason,
                );
                if let Err(e) = &reason {
                    if e.code() != ErrorCode::CLOSED_QUERY {
                        r.session.txn_mgr().lock().set_fail();
                    }
                    r.session.force_kill_query(e.clone());
                }
                ExecuteStopped {
                    stats: Progresses::from_context(&r.ctx),
                    schema: r.schema.clone(),
                    response_settings: r.response_settings.clone(),
                    has_result_set: Some(r.has_result_set),
                    reason: reason.clone(),
                    session_state: ExecutorSessionState::new(r.ctx.get_current_session()),
                    query_duration_ms: r.ctx.get_query_duration_ms(),
                    warnings: r.ctx.pop_warnings(),
                    affect: r.ctx.get_affect(),
                }
            }
            Stopped(s) => {
                debug!(
                    "Query {} already in Stopped state, original reason: {:?}, new reason: {:?}",
                    guard.query_id, s.reason, reason
                );
                return;
            }
        };
        info!(
            "Query {} state changed to Stopped, reason: {:?}",
            guard.query_id, reason
        );
        guard.state = Stopped(Box::new(state));
        guard.save_active_txn();
    }
}

impl ExecuteState {
    #[async_backtrace::framed]
    #[fastrace::trace(name = "ExecuteState::try_start_query")]
    pub(crate) async fn try_start_query(
        executor: Arc<Mutex<Executor>>,
        sql: String,
        params: Option<serde_json::Value>,
        session: Arc<Session>,
        ctx: Arc<QueryContext>,
        arrow_result_version: Option<u64>,
        arrow_features: Option<ArrowFeatures>,
        mut block_sender: Sender,
    ) -> Result<(), ExecutionError> {
        // Error path only: parsing to mask the SQL is not paid by every query.
        let make_error = || format!("failed to start query: {}", mask_raw_sql_secrets(&sql));

        info!("Preparing to plan SQL query");

        // Use interpreter_plan_sql, we can write the query log if an error occurs.
        let (plan, _, queue_guard) = interpreter_plan_sql(ctx.clone(), &sql, true, params.as_ref())
            .await
            .map_err(|err| err.display_with_sql(&sql))
            .with_context(make_error)?;

        Self::apply_settings(
            &ctx,
            arrow_result_version,
            arrow_features.as_ref(),
            &mut block_sender,
        )
        .with_context(make_error)?;

        let interpreter = InterpreterFactory::get(ctx.clone(), &plan)
            .await
            .with_context(make_error)?;
        let has_result_set = plan.has_result_set();
        // For dynamic schema, we just return empty schema and update it later.
        let is_dynamic_schema = plan.is_dynamic_schema();
        let schema = if has_result_set && !is_dynamic_schema {
            // check has_result_set first for safety
            plan.schema()
        } else {
            Default::default()
        };
        let settings = ctx.get_settings();
        let timezone = settings.get_timezone().with_context(make_error)?;
        let geometry_output_format = settings
            .get_geometry_output_format()
            .with_context(make_error)?
            .to_string();
        let binary_output_format = settings
            .get_binary_output_format()
            .with_context(make_error)?
            .as_str()
            .to_string();
        let http_json_result_mode = settings
            .get_http_json_result_mode()
            .with_context(make_error)?
            .as_str()
            .to_string();
        let response_settings = Some(QueryResponseSettings {
            timezone,
            geometry_output_format,
            binary_output_format,
            http_json_result_mode,
            arrow_result_version,
            arrow_features,
        });

        let running_state = ExecuteRunning {
            session,
            ctx: ctx.clone(),
            queue_guard,
            schema,
            response_settings,
            has_result_set,
        };
        // A query closed while Starting has already reported its final state.
        // Stopping it from Starting sets no abort flag, so it must not execute.
        if !Executor::start_to_running(&executor, Running(running_state)) {
            info!("Query was stopped before running, skipping execution");
            hook_clear_m_cte_temp_table(&ctx)
                .inspect_err(|e| warn!("clear_m_cte_temp_table fail: {e}"))
                .ok();
            block_sender.abort();
            return Ok(());
        }
        info!("Query state changed to Running");

        let executor_clone = executor.clone();
        let ctx_clone = ctx.clone();
        let block_sender_closer = block_sender.closer();

        let res = Self::pull_and_send(
            interpreter,
            is_dynamic_schema,
            plan.schema(),
            ctx_clone,
            block_sender,
            executor_clone.clone(),
        );
        match CatchUnwindFuture::create(res).await {
            Ok(Err(err)) => {
                Executor::stop(&executor_clone, Err(err));
                block_sender_closer.abort();
            }
            Err(e) => {
                Executor::stop(&executor_clone, Err(e));
                block_sender_closer.abort();
            }
            _ => {}
        }

        Ok(())
    }

    #[fastrace::trace(name = "ExecuteState::pull_and_send")]
    async fn pull_and_send(
        interpreter: Arc<dyn Interpreter>,
        is_dynamic_schema: bool,
        schema: DataSchemaRef,
        ctx: Arc<QueryContext>,
        mut sender: Sender,
        executor: Arc<Mutex<Executor>>,
    ) -> Result<(), ExecutionError> {
        let make_error = || format!("failed to execute {}", interpreter.name());

        let mut data_stream = interpreter
            .execute(ctx.clone())
            .await
            .with_context(make_error)?;
        match data_stream.next().await {
            None => {
                Self::send_data_block(
                    &mut sender,
                    &executor,
                    DataBlock::empty_with_schema(&schema),
                )
                .await
                .with_context(make_error)?;
                Executor::stop::<()>(&executor, Ok(()));
                sender.finish();
            }
            Some(Err(err)) => {
                Executor::stop(&executor, Err(err));
                sender.abort();
            }
            Some(Ok(block)) => {
                if is_dynamic_schema {
                    if let Some(schema) = interpreter.get_dynamic_schema().await {
                        info!(
                            "Dynamic schema detected, updating schema to have {} fields",
                            schema.fields().len()
                        );
                        Executor::update_schema(&executor, schema);
                    }
                }
                Self::send_data_block(&mut sender, &executor, block)
                    .await
                    .with_context(make_error)?;
                while let Some(block) = data_stream.next().await {
                    match block {
                        Ok(block) => {
                            Self::send_data_block(&mut sender, &executor, block)
                                .await
                                .with_context(make_error)?;
                        }
                        Err(err) => {
                            let err = err.with_context(make_error());
                            Executor::stop(&executor, Err(err.clone()));
                            sender.abort();
                            return Err(err);
                        }
                    };
                }
                Executor::stop::<()>(&executor, Ok(()));
                sender.finish();
            }
        }
        Ok(())
    }

    async fn send_data_block(
        sender: &mut Sender,
        executor: &Arc<Mutex<Executor>>,
        block: DataBlock,
    ) -> Result<bool> {
        match sender.send(block).await {
            Ok(ok) => Ok(ok),
            Err(err) => {
                Executor::stop(executor, Err(err.clone()));
                sender.abort();
                Err(err)
            }
        }
    }

    fn apply_settings(
        ctx: &Arc<QueryContext>,
        arrow_result_version: Option<u64>,
        arrow_features: Option<&ArrowFeatures>,
        block_sender: &mut Sender,
    ) -> Result<()> {
        let settings = ctx.get_settings();

        let spiller = if settings.get_enable_result_set_spilling()? {
            let temp_dir_manager = TempDirManager::instance();
            let disk_bytes_limit = GlobalConfig::instance()
                .spill
                .result_set_spill_bytes_limit();
            let enable_dio = settings.get_enable_dio()?;
            let disk_spill = temp_dir_manager
                .get_disk_spill_dir(disk_bytes_limit, &ctx.get_id())
                .map(|temp_dir| SpillerDiskConfig::new(temp_dir, enable_dio))
                .transpose()?;

            let location_prefix = ctx.query_id_spill_prefix();
            let config = SpillerConfig {
                spiller_type: SpillerType::ResultSet,
                location_prefix,
                disk_spill,
                use_parquet: settings.get_spilling_file_format()?.is_parquet(),
                writer_pool_bytes: settings
                    .get_spill_writer_memory_pool_size_mb()?
                    .saturating_mul(1024 * 1024),
            };
            let op = DataOperator::instance().spill_operator();
            Some(LiteSpiller::new(op, config)?)
        } else {
            None
        };

        // set_var may change settings
        let mut format_settings = ctx.get_output_format_settings()?;
        format_settings.http_arrow_use_jsonb =
            arrow_result_version == Some(LEGACY_ARROW_RESULT_VERSION);
        format_settings.http_arrow_use_decimal64 =
            use_decimal64_for_arrow_result(arrow_result_version, arrow_features);
        block_sender.plan_ready(format_settings, spiller);
        Ok(())
    }
}

fn use_decimal64_for_arrow_result(
    arrow_result_version: Option<u64>,
    arrow_features: Option<&ArrowFeatures>,
) -> bool {
    match arrow_result_version {
        Some(version) if version >= ARROW_FEATURE_NEGOTIATION_VERSION => !matches!(
            arrow_features.and_then(|features| features.decimal64),
            Some(false)
        ),
        _ => true,
    }
}

pub(crate) fn legacy_bendsql_python_arrow_result_version(user_agent: Option<&str>) -> Option<u64> {
    const MAX_JSONB_VERSION: (u64, u64, u64) = (0, 33, 7);

    parse_bendsql_python_version(user_agent)
        .is_some_and(|version| version <= MAX_JSONB_VERSION)
        .then_some(LEGACY_ARROW_RESULT_VERSION)
}

fn parse_bendsql_python_version(user_agent: Option<&str>) -> Option<(u64, u64, u64)> {
    const PREFIX: &str = "databend-driver-python/";

    let version = user_agent?
        .split_whitespace()
        .find_map(|part| part.strip_prefix(PREFIX))?;
    let mut parts = version.splitn(4, '.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch = parts
        .next()?
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect::<String>()
        .parse()
        .ok()?;

    Some((major, minor, patch))
}

#[cfg(test)]
mod tests {
    use databend_storages_common_session::TxnState;

    use super::HttpSessionConf;
    use super::LEGACY_ARROW_RESULT_VERSION;
    use super::SentSession;
    use super::SessionReply;
    use super::legacy_bendsql_python_arrow_result_version;

    fn session(txn_state: TxnState) -> HttpSessionConf {
        HttpSessionConf {
            txn_state: Some(txn_state),
            ..Default::default()
        }
    }

    /// A reply for `page_no` whose next request is a new page or `/final`.
    fn page(page_no: usize) -> SessionReply {
        SessionReply {
            page_no,
            retried: false,
            replayable: true,
        }
    }

    /// An empty reply of a running query, which points to `page_no` again.
    fn poll(page_no: usize) -> SessionReply {
        SessionReply {
            replayable: false,
            ..page(page_no)
        }
    }

    #[test]
    fn test_sent_session_is_resent_only_to_replays() {
        let auto = session(TxnState::AutoCommit);
        let active = session(TxnState::Active);
        let mut sent = SentSession::default();

        // The first reply carries the session; new pages do not repeat it.
        assert_eq!(sent.reply(page(0), auto.clone()), Some(auto.clone()));
        assert_eq!(sent.reply(page(1), auto.clone()), None);
        // A retried page 0 replays the reply that carried the session.
        assert_eq!(sent.reply(page(0), auto.clone()), Some(auto.clone()));
        // A retried page whose reply had no session does not get one.
        assert_eq!(sent.reply(page(1), auto.clone()), None);

        // The session changes at page 2. If that reply is lost, its retry carries it again.
        assert_eq!(sent.reply(page(2), active.clone()), Some(active.clone()));
        assert_eq!(sent.reply(page(2), active.clone()), Some(active.clone()));
        // A later page of this query does not resend it, so it cannot overwrite the session of
        // a query the client ran meanwhile.
        assert_eq!(sent.reply(page(3), active.clone()), None);
        assert_eq!(sent.reply(page(3), active.clone()), None);
    }

    #[test]
    fn test_sent_session_is_not_resent_to_polls() {
        let auto = session(TxnState::AutoCommit);
        let mut sent = SentSession::default();

        // A query with no rows yet: the POST and the polls of page 0 return empty pages. A lost
        // POST reply is retried as a POST, so the polls do not repeat it.
        assert_eq!(sent.reply(poll(0), auto.clone()), Some(auto.clone()));
        assert_eq!(sent.reply(poll(0), auto.clone()), None);
        assert_eq!(sent.reply(poll(0), auto.clone()), None);
        assert_eq!(sent.reply(poll(0), auto.clone()), None);
        // A retried POST replays the first reply.
        let retried = SessionReply {
            retried: true,
            ..poll(0)
        };
        assert_eq!(sent.reply(retried, auto.clone()), Some(auto.clone()));
        assert_eq!(sent.reply(poll(0), auto.clone()), None);
    }

    #[test]
    fn test_sent_session_changed_on_first_page_after_poll() {
        let mut sent = SentSession::default();
        let old = session(TxnState::AutoCommit);
        let new = session(TxnState::Active);
        assert_eq!(sent.reply(poll(0), old.clone()), Some(old));
        assert_eq!(sent.reply(page(0), new.clone()), Some(new.clone()));
        assert_eq!(sent.reply(page(1), new.clone()), None);
        assert_eq!(sent.reply(page(0), new.clone()), Some(new));
    }

    #[test]
    fn test_sent_session_changed_between_polls_is_resent_once() {
        let old_db = session(TxnState::AutoCommit);
        let new_db = HttpSessionConf {
            database: Some("db2".to_string()),
            ..old_db.clone()
        };
        let mut sent = SentSession::default();

        // A script runs `USE db2` while the polls of page 0 return empty pages.
        assert_eq!(sent.reply(poll(0), old_db.clone()), Some(old_db.clone()));
        assert_eq!(sent.reply(poll(0), old_db.clone()), None);
        assert_eq!(sent.reply(poll(0), new_db.clone()), Some(new_db.clone()));
        // The next request may come after a lost reply, so it resends once, then no more.
        assert_eq!(sent.reply(poll(0), new_db.clone()), Some(new_db.clone()));
        assert_eq!(sent.reply(poll(0), new_db.clone()), None);
        assert_eq!(sent.reply(poll(0), new_db.clone()), None);
    }

    #[test]
    fn test_sent_session_changed_on_a_lost_poll_is_resent_to_its_retry() {
        let auto = session(TxnState::AutoCommit);
        let fail = session(TxnState::Fail);
        let mut sent = SentSession::default();

        // Page 1 is the first reply for the page, empty, and carries the failed transaction. Its
        // reply is lost; the retry of page 1 cannot be told from the next poll, so it resends.
        assert_eq!(sent.reply(page(0), auto.clone()), Some(auto.clone()));
        assert_eq!(sent.reply(poll(1), fail.clone()), Some(fail.clone()));
        assert_eq!(sent.reply(page(1), fail.clone()), Some(fail.clone()));
        assert_eq!(sent.reply(page(2), fail.clone()), None);
    }

    #[test]
    fn test_sent_session_after_a_second_reply_with_a_new_session() {
        let auto = session(TxnState::AutoCommit);
        let fail = session(TxnState::Fail);
        let mut sent = SentSession::default();

        // A request for page 1 and its retry. The retry is answered first, then the session
        // changes and the original request is answered; the client reads the retry's reply.
        assert_eq!(sent.reply(page(0), auto.clone()), Some(auto.clone()));
        assert_eq!(sent.reply(page(1), auto.clone()), None);
        assert_eq!(sent.reply(page(1), fail.clone()), Some(fail.clone()));
        // So the next page carries the session again, once.
        assert_eq!(sent.reply(page(2), fail.clone()), Some(fail.clone()));
        assert_eq!(sent.reply(page(3), fail.clone()), None);
    }

    #[test]
    fn test_legacy_bendsql_python_arrow_result_version_range() {
        assert_eq!(
            legacy_bendsql_python_arrow_result_version(Some("databend-driver-python/0.33.7")),
            Some(LEGACY_ARROW_RESULT_VERSION)
        );
        assert_eq!(
            legacy_bendsql_python_arrow_result_version(Some("databend-driver-python/0.1.0")),
            Some(LEGACY_ARROW_RESULT_VERSION)
        );
        assert_eq!(
            legacy_bendsql_python_arrow_result_version(Some("databend-driver-python/0.33.8")),
            None
        );
        assert_eq!(
            legacy_bendsql_python_arrow_result_version(Some("bendsql/0.33.7")),
            None
        );
        assert_eq!(legacy_bendsql_python_arrow_result_version(None), None);
    }
}
