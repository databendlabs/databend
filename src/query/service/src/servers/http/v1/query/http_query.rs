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
use std::fmt::Debug;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use databend_common_ast::parser::format_sql_for_log;
use databend_common_base::runtime::CatchUnwindFuture;
use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_base::runtime::IoStats;
use databend_common_base::runtime::MemStat;
use databend_common_base::runtime::ThreadTracker;
use databend_common_base::runtime::TrackingPayloadExt;
use databend_common_catalog::session_type::SessionType;
use databend_common_catalog::table_context::StageAttachment;
use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_exception::ResultExt;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::Scalar;
use databend_common_meta_app::tenant::Tenant;
use databend_common_metrics::http::metrics_incr_http_response_errors_count;
use databend_common_settings::DefaultSettings;
use databend_common_settings::ScopeLevel;
use databend_common_settings::SettingMode;
use databend_storages_common_session::TempTblMgrRef;
use databend_storages_common_session::TxnState;
use fastrace::future::FutureExt;
use http::StatusCode;
use log::error;
use log::info;
use log::warn;
use parking_lot::Mutex;
use poem::IntoResponse;
use poem::web::Json;
use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;
use tokio::sync::Mutex as TokioMutex;
use tokio::sync::Notify;
use tokio::sync::OwnedMutexGuard;

use super::CloseReason;
use super::CredentialBinding;
use super::ExecuteState;
use super::ExecuteStateKind;
use super::Executor;
use super::HttpQueryContext;
use super::PageManager;
use super::ResponseData;
use super::Wait;
use super::blocks_serializer::BlocksSerializer;
use super::execute_state::ExecuteStarting;
use super::execute_state::ExecuteStopped;
use super::execute_state::ExecutionError;
use super::execute_state::ExecutorSessionState;
use super::execute_state::Progresses;
use super::result_cache_owner::load_result_cache_key;
use super::result_cache_owner::save_result_cache_key;
use crate::servers::http::error::QueryError;
use crate::servers::http::v1::ClientSessionManager;
use crate::servers::http::v1::HttpQueryManager;
use crate::servers::http::v1::QueryResponse;
use crate::servers::http::v1::QueryStats;
use crate::servers::http::v1::http_query_handlers::ArrowFeatures;
use crate::servers::http::v1::http_query_handlers::QueryResponseSettings;
use crate::servers::http::v1::session::apply_session_settings;
use crate::sessions::QueryAffect;
use crate::sessions::QueryContext;
use crate::sessions::Session;
use crate::sessions::TableContextCluster;

fn default_as_true() -> bool {
    true
}

#[derive(Deserialize, Clone)]
pub struct HttpQueryRequest {
    pub session_id: Option<String>,
    pub session: Option<HttpSessionConf>,
    pub sql: String,
    #[serde(default)]
    pub pagination: PaginationConf,
    #[serde(default = "default_as_true")]
    pub string_fields: bool,
    pub stage_attachment: Option<StageAttachmentConf>,
    #[serde(default)]
    pub params: Option<serde_json::Value>,
    pub arrow_result_version_max: Option<u64>,
    pub arrow_features: Option<ArrowFeatures>,
}

impl HttpQueryRequest {
    pub(crate) fn fail_to_start_sql(&self, err: ErrorCode) -> impl IntoResponse {
        metrics_incr_http_response_errors_count(err.name(), err.code());
        // `SessionTimeout` here means the server checked for the temporary
        // tables this session claims to own and found none: they expired on
        // this node. Tell the client, otherwise it keeps replaying the stale
        // state and every statement on the connection fails. `SessionLost` is
        // deliberately not handled: it also covers misroutes, where the tables
        // still exist on the original node.
        let temp_tables_gone = err.code() == ErrorCode::SESSION_TIMEOUT;
        let session = self
            .session
            .as_ref()
            .map(|s| s.after_failed_start(temp_tables_gone));
        Json(QueryResponse::failed_to_start(session, err))
    }
}

impl Debug for HttpQueryRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.debug_struct("HttpQueryRequest")
            .field("session_id", &self.session_id)
            .field("session", &self.session)
            .field("sql", &format_sql_for_log(&self.sql))
            .field("pagination", &self.pagination)
            .field("string_fields", &self.string_fields)
            .field("stage_attachment", &self.stage_attachment)
            // Bound values may contain credentials even when SQL uses placeholders.
            .field("params", &self.params.as_ref().map(|_| "<redacted>"))
            .field("arrow_result_version_max", &self.arrow_result_version_max)
            .field("arrow_features", &self.arrow_features)
            .finish()
    }
}

const DEFAULT_MAX_ROWS_IN_BUFFER: usize = 5 * 1000 * 1000;
const DEFAULT_MAX_ROWS_PER_PAGE: usize = 10000;
const DEFAULT_WAIT_TIME_SECS: u32 = 10;

fn default_max_rows_in_buffer() -> usize {
    DEFAULT_MAX_ROWS_IN_BUFFER
}

fn default_max_rows_per_page() -> usize {
    DEFAULT_MAX_ROWS_PER_PAGE
}

fn default_wait_time_secs() -> u32 {
    DEFAULT_WAIT_TIME_SECS
}

#[derive(Deserialize, Debug, Clone)]
pub struct PaginationConf {
    #[serde(default = "default_wait_time_secs")]
    pub(crate) wait_time_secs: u32,
    #[serde(default = "default_max_rows_in_buffer")]
    pub(crate) max_rows_in_buffer: usize,
    #[serde(default = "default_max_rows_per_page")]
    pub(crate) max_rows_per_page: usize,
}

impl Default for PaginationConf {
    fn default() -> Self {
        PaginationConf {
            wait_time_secs: DEFAULT_WAIT_TIME_SECS,
            max_rows_in_buffer: DEFAULT_MAX_ROWS_IN_BUFFER,
            max_rows_per_page: DEFAULT_MAX_ROWS_PER_PAGE,
        }
    }
}

impl PaginationConf {
    pub(crate) fn get_wait_type(&self) -> Wait {
        let t = self.wait_time_secs;
        if t > 0 {
            Wait::Deadline(Instant::now() + Duration::from_secs(t as u64))
        } else {
            Wait::Async
        }
    }
}

#[derive(Deserialize, Serialize, Debug, Default, Clone, Eq, PartialEq)]
pub struct ServerInfo {
    pub id: String,
    pub start_time: String,
}

fn is_default<T: Default + PartialEq>(t: &T) -> bool {
    *t == T::default()
}

#[derive(Deserialize, Serialize, Default, Clone, Eq, PartialEq)]
pub struct HttpSessionStateInternal {
    /// value is JSON of Scalar
    #[serde(default)]
    #[serde(skip_serializing_if = "is_default")]
    pub variables: Vec<(String, String)>,
    /// The result cache key of the last query. When restoring a session, only whether it is
    /// empty is used: the key itself is read from the server's record. It is still sent, for
    /// nodes of older versions.
    #[serde(default)]
    #[serde(skip_serializing_if = "is_default")]
    pub last_query_result_cache_key: String,
    #[serde(default)]
    #[serde(skip_serializing_if = "is_default")]
    pub has_temp_table: bool,
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_node_id: Option<String>,
    /// last_query_ids[0] is the last query id, last_query_ids[1] is the second last query id, etc.
    #[serde(default)]
    #[serde(skip_serializing_if = "is_default")]
    pub last_query_ids: Vec<String>,
}

impl HttpSessionStateInternal {
    fn new(
        variables: &HashMap<String, Scalar>,
        last_query_result_cache_key: String,
        has_temp_table: bool,
        last_node_id: Option<String>,
        last_query_ids: Vec<String>,
    ) -> Self {
        let variables = variables
            .iter()
            .map(|(k, v)| {
                (
                    k.clone(),
                    serde_json::to_string(&v).expect("fail to serialize Scalar"),
                )
            })
            .collect();
        Self {
            variables,
            last_query_result_cache_key,
            has_temp_table,
            last_node_id,
            last_query_ids,
        }
    }

    pub fn get_variables(&self) -> Result<HashMap<String, Scalar>> {
        let mut vars = HashMap::with_capacity(self.variables.len());
        for (k, v) in self.variables.iter() {
            match serde_json::from_str::<Scalar>(v) {
                Ok(s) => {
                    vars.insert(k.to_string(), s);
                }
                Err(e) => {
                    return Err(ErrorCode::BadBytes(format!(
                        "fail decode scalar from string '{v}', error: {e}"
                    )));
                }
            }
        }
        Ok(vars)
    }
}

fn serialize_as_json_string<S>(
    value: &Option<HttpSessionStateInternal>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error>
where
    S: Serializer,
{
    match value {
        Some(complex_value) => {
            let json_string =
                serde_json::to_string(complex_value).map_err(serde::ser::Error::custom)?;
            serializer.serialize_some(&json_string)
        }
        None => serializer.serialize_none(),
    }
}

fn deserialize_from_json_string<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<HttpSessionStateInternal>, D::Error>
where D: Deserializer<'de> {
    let json_string: Option<String> = Option::deserialize(deserializer)?;
    match json_string {
        Some(s) => {
            if s.is_empty() {
                return Ok(None);
            }
            let complex_value = serde_json::from_str(&s).map_err(serde::de::Error::custom)?;
            Ok(Some(complex_value))
        }
        None => Ok(None),
    }
}

#[derive(Deserialize, Serialize, Default, Clone, Eq, PartialEq)]
pub struct HttpSessionConf {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub database: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub secondary_roles: Option<Vec<String>>,
    // session level settings
    #[serde(skip_serializing_if = "Option::is_none")]
    pub settings: Option<BTreeMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub txn_state: Option<TxnState>,
    #[serde(default)]
    pub need_sticky: bool,
    #[serde(default)]
    pub need_keep_alive: bool,
    /// hide state not useful to clients
    /// so client only need to know there is a String field `internal`,
    /// which need to carry with session/conn
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(
        serialize_with = "serialize_as_json_string",
        deserialize_with = "deserialize_from_json_string"
    )]
    pub internal: Option<HttpSessionStateInternal>,
}

impl HttpSessionConf {
    /// The state a client should carry on with after a statement was rejected
    /// before it started. Client-side state (database, role, settings,
    /// variables) is kept; an active transaction is marked failed. With
    /// `temp_tables_gone` the server has established that the temporary tables
    /// this session claims no longer exist, so the session also stops being
    /// sticky.
    pub(crate) fn after_failed_start(&self, temp_tables_gone: bool) -> Self {
        let txn_state = if matches!(self.txn_state, Some(TxnState::Active)) {
            Some(TxnState::Fail)
        } else {
            self.txn_state.clone()
        };
        let internal = self.internal.clone().map(|mut internal| {
            if temp_tables_gone {
                internal.has_temp_table = false;
            }
            internal
        });
        let need_sticky = match &internal {
            Some(internal) => internal.has_temp_table,
            None => false,
        };
        HttpSessionConf {
            txn_state,
            need_sticky,
            need_keep_alive: need_sticky,
            internal,
            ..self.clone()
        }
    }
}

impl QueryResponse {
    /// Response for a statement rejected before a query existed, so there is
    /// no id, node or uri. `session` is the state the client should carry on
    /// with, see [`HttpSessionConf::after_failed_start`].
    pub(crate) fn failed_to_start(session: Option<HttpSessionConf>, err: ErrorCode) -> Self {
        QueryResponse {
            id: "".to_string(),
            stats: QueryStats::default(),
            state: ExecuteStateKind::Failed,
            affect: None,
            data: Arc::new(BlocksSerializer::empty()),
            schema: vec![],
            session_id: None,
            warnings: vec![],
            node_id: "".to_string(),
            session,
            next_uri: None,
            stats_uri: None,
            final_uri: None,
            kill_uri: None,
            error: Some(QueryError::from_error_code(err)),
            has_result_set: None,
            result_timeout_secs: None,
            settings: None,
        }
    }
}

impl Debug for HttpSessionStateInternal {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.debug_struct("HttpSessionStateInternal")
            // Variables may hold credentials, e.g. for dynamic SQL.
            .field(
                "variables",
                &self.variables.iter().map(|(k, _)| k).collect::<Vec<_>>(),
            )
            .field(
                "last_query_result_cache_key",
                &self.last_query_result_cache_key,
            )
            .field("has_temp_table", &self.has_temp_table)
            .field("last_node_id", &self.last_node_id)
            .field("last_query_ids", &self.last_query_ids)
            .finish()
    }
}

impl Debug for HttpSessionConf {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        // Write-only settings, such as `enterprise_license`, are never shown.
        let settings = self.settings.as_ref().map(|settings| {
            settings
                .iter()
                .map(
                    |(k, v)| match DefaultSettings::check_setting_mode(k, SettingMode::Read) {
                        Ok(_) => (k, v.as_str()),
                        Err(_) => (k, "***"),
                    },
                )
                .collect::<BTreeMap<_, _>>()
        });
        f.debug_struct("HttpSessionConf")
            .field("catalog", &self.catalog)
            .field("database", &self.database)
            .field("role", &self.role)
            .field("secondary_roles", &self.secondary_roles)
            .field("settings", &settings)
            .field("txn_state", &self.txn_state)
            .field("need_sticky", &self.need_sticky)
            .field("need_keep_alive", &self.need_keep_alive)
            .field("internal", &self.internal)
            .finish()
    }
}

impl HttpSessionConf {
    pub fn set_settings(&mut self, values: BTreeMap<String, String>) {
        let Some(settings) = self.settings.as_mut() else {
            self.settings = Some(values);
            return;
        };

        settings.extend(values)
    }

    // Read the session variables in the request, and set them to the current session.
    // the session variables includes:
    // - the current catalog
    // - the current database
    // - the current role
    // - the session-level settings, like max_threads, http_handler_result_timeout_secs, etc.
    // - the session-level query cache.
    pub async fn restore(&self, session: &Arc<Session>, http_ctx: &HttpQueryContext) -> Result<()> {
        let query_id = &http_ctx.query_id;
        let http_query_manager = HttpQueryManager::instance();
        if let Some(conf_settings) = &self.settings {
            apply_session_settings(&session.get_settings(), conf_settings)?;
        }
        if let Some(catalog) = &self.catalog {
            if !catalog.is_empty() {
                session.set_current_catalog(catalog.clone());
            }
        }
        if let Some(db) = &self.database {
            if !db.is_empty() {
                session.set_current_database(db.clone());
            }
        }
        if let Some(role) = &self.role {
            if !role.is_empty() {
                session.set_current_role_checked(role).await?;
            }
        }
        // Keep the client's list even if some roles were revoked since it was set: only the roles
        // still available take effect, and a re-granted role takes effect again.
        session.set_secondary_roles_unchecked(self.secondary_roles.clone());
        if let Some(state) = &self.internal {
            if !state.variables.is_empty() {
                session.set_all_variables(state.get_variables()?)
            }
        }
        http_ctx.restore_client_session_state(session);
        if let Some(state) = &self.internal {
            if let Some(id) = state.last_query_ids.first() {
                if let Some(last_query) = http_query_manager.get_query(id) {
                    let state = *last_query.client_state.lock();
                    if !matches!(state, ClientState::Closed(_)) {
                        warn!(
                            "Last query id not finished yet, id = {}, state = {:?}",
                            id, state
                        );
                    }
                }
                if !id.is_empty() {
                    // The client's copy of the key only says that the last query has one. The key
                    // itself is read from the record that the server keeps for the authenticated
                    // user, so the client cannot point `RESULT_SCAN` at another cache entry.
                    let key = if state.last_query_result_cache_key.is_empty() {
                        None
                    } else {
                        load_result_cache_key(
                            &http_ctx.authenticated_tenant,
                            &http_ctx.user_name,
                            id,
                        )
                        .await
                        .unwrap_or_else(|e| {
                            warn!("Failed to load the result cache key of query {}: {}", id, e);
                            None
                        })
                    };
                    session.restore_query_ids_results(id.to_owned(), key);
                }
            }
            let has_temp_table = session.temp_tbl_mgr().lock().has_session_scoped_tables();
            if state.has_temp_table {
                if let Some(id) = &state.last_node_id {
                    if http_query_manager.server_info.id != *id {
                        if http_ctx.fixed_coordinator_node {
                            return Err(ErrorCode::SessionLost(
                                "Temp table lost due to server restart.",
                            ));
                        } else {
                            return Err(ErrorCode::SessionLost(format!(
                                "Temp table lost due to server restart (at {}) or route error: node_id={} (expected {}); session_id={}, query_id={}, is_sticky_node={}",
                                http_query_manager.server_info.start_time,
                                http_query_manager.server_info.id,
                                id,
                                http_ctx.client_session_id.as_deref().unwrap_or("None"),
                                query_id,
                                http_ctx.is_sticky_node
                            )));
                        }
                    }
                } else {
                    return Err(ErrorCode::InvalidSessionState(
                        "contains temporary tables but missing last_server_info field".to_string(),
                    ));
                }
                if !has_temp_table {
                    match &http_ctx.client_session {
                        None => {
                            return Err(ErrorCode::InvalidSessionState(
                                "contains temporary tables but missing session info".to_string(),
                            ));
                        }
                        Some(s) => {
                            return Err(ErrorCode::SessionTimeout(format!(
                                "temporary tables in session {} expired after idle for more than {} seconds, when starting query {}",
                                s.header.id,
                                ClientSessionManager::instance().max_idle_time.as_secs(),
                                query_id,
                            )));
                        }
                    }
                }
            } else if has_temp_table {
                warn!("[TEMP-TABLE] Found unexpected Temp table.");
            }
        }
        try_set_txn(
            &http_ctx.query_id,
            session,
            &self.txn_state,
            &self.internal.clone().unwrap_or_default(),
            &http_query_manager,
        )?;
        Ok(())
    }
}

#[derive(Deserialize, Debug, Clone)]
pub struct StageAttachmentConf {
    /// location of the stage
    /// for example: @stage_name/path/to/file, @~/path/to/file
    pub(crate) location: String,
    pub(crate) file_format_options: Option<BTreeMap<String, String>>,
    pub(crate) copy_options: Option<BTreeMap<String, String>>,
}

#[derive(Debug, Clone)]
pub struct ResponseState {
    pub has_result_set: Option<bool>,
    pub schema: DataSchemaRef,
    pub response_settings: Option<QueryResponseSettings>,
    pub arrow_result_version: Option<u64>,
    pub arrow_features: Option<ArrowFeatures>,
    pub running_time_ms: i64,
    pub progresses: Progresses,
    pub state: ExecuteStateKind,
    pub affect: Option<QueryAffect>,
    pub error: Option<ErrorCode<ExecutionError>>,
    pub warnings: Vec<String>,
}

pub struct HttpQueryResponseInternal {
    pub data: Option<ResponseData>,
    pub session_id: String,
    pub session: Option<HttpSessionConf>,
    pub state: ResponseState,
    pub node_id: String,
    pub result_timeout_secs: u64,
}

impl HttpQueryResponseInternal {
    pub fn is_data_drained(&self) -> bool {
        self.data
            .as_ref()
            .map(|d| d.next_page_no.is_none())
            .unwrap_or(true)
    }

    pub fn has_active_cursor(&self) -> bool {
        self.data
            .as_ref()
            .is_some_and(|d| d.next_page_no.is_some_and(|n| n > 0))
    }
}

/// See [`HttpQuery::begin_read`]. Dropping it, as when the request is
/// cancelled, ends the read without marking the query drained.
pub struct PageReader {
    query: Option<Arc<HttpQuery>>,
}

impl PageReader {
    pub fn finish(mut self, drained: bool, has_active_cursor: bool) {
        if let Some(query) = self.query.take() {
            query.end_read(drained, has_active_cursor);
        }
    }
}

impl Drop for PageReader {
    fn drop(&mut self) {
        if let Some(query) = self.query.take() {
            query.end_read(false, false);
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub enum ClientState {
    LastAccess {
        ts: Instant,
        /// Requests reading a page now. The query does not expire while any
        /// reads, so one finishing cannot expire it under another.
        readers: usize,
        /// Before the first read, allow the submission its page wait as well.
        awaiting_first_read: bool,
        // if is_drained (exec should be stopped):
        // 1. no longer update ts.
        // 2. heartbeat_handler should notify client that no need for heartbeat anymore.
        is_drained: bool,
        has_active_cursor: bool,
    },
    // closed by client or server(timeout)
    Closed(ClientStateClosed),
}

impl ClientState {
    fn end_read(&mut self, now: Instant, drained: bool, has_active_cursor: bool) -> bool {
        match self {
            ClientState::LastAccess {
                ts,
                readers,
                awaiting_first_read,
                is_drained,
                has_active_cursor: active_cursor,
            } => {
                *readers = readers.saturating_sub(1);
                *awaiting_first_read = false;
                if !*is_drained {
                    *ts = now;
                    *is_drained = drained;
                    *active_cursor = (*active_cursor || has_active_cursor) && !drained;
                    drained
                } else {
                    false
                }
            }
            ClientState::Closed(_) => false,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ClientStateClosed {
    ts: Instant,
    pub reason: CloseReason,
    is_drained: bool,
    timeout_secs: u64,
}

impl ClientStateClosed {
    pub(crate) fn error_code(&self) -> ErrorCode {
        match self.reason {
            CloseReason::Finalized => ErrorCode::ClosedQuery("closed by client"),
            CloseReason::Canceled => ErrorCode::QueryCanceledByClient("canceled by client"),
            CloseReason::TimedOut => ErrorCode::QueryResultTimeout(format!(
                "timed out after {} secs, drained = {}",
                self.timeout_secs, self.is_drained
            )),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum TimeoutResult {
    Sleep(Duration),
    TimedOut,
    Remove,
}

pub struct HttpQuery {
    pub(crate) id: String,
    pub(crate) owner_tenant: Tenant,
    pub(crate) credential_binding: Option<CredentialBinding>,
    pub(crate) user_name: String,
    pub(crate) client_session_id: Option<String>,
    pagination: PaginationConf,

    // refs
    pub(crate) temp_tbl_mgr: TempTblMgrRef,
    pub(crate) query_mem_stat: Option<Arc<MemStat>>,
    pub(crate) query_io_stats: Arc<IoStats>,

    // cache only
    /// How long the query is kept without polls or heartbeats. Never 0: a session value of 0
    /// sets `kill_on_client_timeout` to false and uses the server default for post-stop retention.
    pub(crate) result_timeout_secs: u64,
    // Post-stop idle/tombstone cap so a large session timeout used for long execution
    // does not keep finished queries inflight after execution ends without an active cursor.
    stopped_result_timeout_secs: u64,
    /// False when the session sets `http_handler_result_timeout_secs = 0`: the query is never
    /// killed for missing polls while running, and post-stop retention uses `stopped_result_timeout_secs`.
    kill_on_client_timeout: bool,
    pub(crate) timeout_notify: Arc<Notify>,

    pub(crate) execute_state: Arc<Mutex<Executor>>,

    // client states
    client_state: Arc<Mutex<ClientState>>,
    pub(crate) page_manager: Arc<TokioMutex<PageManager>>,
    /// The result cache key last recorded in meta for this query, see `result_cache_owner`.
    saved_result_cache_key: Mutex<String>,
    /// Negotiated by the submission, see `submission_arrow_encoding`.
    arrow_result_version: Option<u64>,
    arrow_features: Option<ArrowFeatures>,
}

fn try_set_txn(
    query_id: &str,
    session: &Arc<Session>,
    txn_state: &Option<TxnState>,
    internal_state: &HttpSessionStateInternal,
    http_query_manager: &Arc<HttpQueryManager>,
) -> Result<()> {
    match txn_state {
        Some(TxnState::Active) => {
            http_query_manager.check_sticky_for_txn(&internal_state.last_node_id)?;
            let last_query_id = internal_state.last_query_ids.first().ok_or_else(|| {
                ErrorCode::InvalidSessionState(
                    "Invalid transaction state: transaction is active but last_query_ids is empty"
                        .to_string(),
                )
            })?;
            if let Some(txn_mgr) = http_query_manager.get_txn(last_query_id) {
                session.set_txn_mgr(txn_mgr);
                info!(
                    "Query {} continuing transaction from previous query {}",
                    query_id, last_query_id
                );
            } else {
                // the returned TxnState should be Fail
                return Err(ErrorCode::TransactionNotFound(format!(
                    "Cannot resume transaction: no stored state for last_query_id {last_query_id}"
                )));
            }
        }
        Some(TxnState::Fail) => session.txn_mgr().lock().force_set_fail(),
        _ => {}
    }
    Ok(())
}

impl HttpQuery {
    #[async_backtrace::framed]
    #[fastrace::trace(name = "HttpQuery::try_create")]
    pub async fn try_create(
        http_ctx: &HttpQueryContext,
        req: &HttpQueryRequest,
        arrow_result_version: Option<u64>,
        arrow_features: Option<ArrowFeatures>,
    ) -> Result<HttpQuery> {
        http_ctx.try_set_worksheet_session(&req.session).await?;
        let server_result_timeout_secs = http_ctx
            .session
            .get_settings()
            .get_http_handler_nonzero_result_timeout_secs()?;
        let (session, ctx) = http_ctx
            .create_session(&req.session, SessionType::HTTPQuery)
            .await?;
        let query_id = http_ctx.query_id.clone();
        let client_session_id = http_ctx.client_session_id.as_deref().unwrap_or("None");
        let node_id = &GlobalConfig::instance().query.node_id;
        info!(query_id = query_id, session_id = client_session_id, node_id = node_id, sql = format_sql_for_log(&req.sql).as_str(); "Creating new query");

        // Stage attachment is used to carry the data payload to the INSERT/REPLACE statements.
        // When stage attachment is specified, the query may look like `INSERT INTO mytbl VALUES;`,
        // and the data in the stage attachment (which is mostly a s3 path) will be inserted into
        // the table.
        if let Some(attachment) = &req.stage_attachment {
            ctx.attach_stage(StageAttachment {
                location: attachment.location.clone(),
                file_format_options: attachment.file_format_options.as_ref().map(|v| {
                    v.iter()
                        .map(|(k, v)| (k.to_lowercase(), v.to_owned()))
                        .collect::<BTreeMap<_, _>>()
                }),
                copy_options: attachment.copy_options.clone(),
            })
        };

        let settings = session.get_settings();
        let session_result_timeout_secs = settings.get_http_handler_result_timeout_secs()?;
        let kill_on_client_timeout = session_result_timeout_secs != 0;
        let result_timeout_secs = if kill_on_client_timeout {
            session_result_timeout_secs
        } else {
            server_result_timeout_secs
        };
        let stopped_result_timeout_secs = result_timeout_secs.min(server_result_timeout_secs);
        let timeout_notify = Arc::new(Notify::new());
        let stopped_notify = (!kill_on_client_timeout
            || stopped_result_timeout_secs < result_timeout_secs)
            .then(|| timeout_notify.clone());

        let (page_manager, sender) = PageManager::create(&req.pagination);
        let executor = Arc::new(Mutex::new(Executor {
            query_id: query_id.clone(),
            state: ExecuteState::Starting(ExecuteStarting {
                ctx: ctx.clone(),
                sender: Some(sender),
                arrow_result_version,
                arrow_features: arrow_features.clone(),
            }),
            last_session_conf: None,
            txn_saved: false,
            stopped_notify,
        }));

        Ok(HttpQuery {
            id: query_id,
            owner_tenant: http_ctx.authenticated_tenant.clone(),
            credential_binding: http_ctx.credential_binding.clone(),
            user_name: http_ctx.user_name.clone(),
            client_session_id: http_ctx.client_session_id.clone(),
            pagination: req.pagination.clone(),
            execute_state: executor,
            page_manager: Arc::new(TokioMutex::new(page_manager)),
            result_timeout_secs,
            stopped_result_timeout_secs,
            kill_on_client_timeout,
            timeout_notify,

            client_state: Arc::new(Mutex::new(ClientState::LastAccess {
                ts: Instant::now(),
                readers: 0,
                awaiting_first_read: true,
                is_drained: false,
                has_active_cursor: false,
            })),
            temp_tbl_mgr: session.temp_tbl_mgr(),
            query_mem_stat: ctx.get_query_memory_tracking(),
            query_io_stats: ctx.get_local_io_stats(),
            saved_result_cache_key: Default::default(),
            arrow_result_version,
            arrow_features,
        })
    }

    fn effective_result_timeout_secs(&self, data: Option<&ResponseData>) -> u64 {
        let has_active_cursor = data.is_some_and(|d| d.next_page_no.is_some_and(|n| n > 0));
        if has_active_cursor {
            self.result_timeout_secs
        } else {
            self.stopped_result_timeout_secs
        }
    }

    #[async_backtrace::framed]
    #[fastrace::trace(name = "HttpQuery::get_response_page",properties = {"page_no": "{page_no}"})]
    pub async fn get_response_page(&self, page_no: usize) -> Result<HttpQueryResponseInternal> {
        let page_manager = self.page_manager.clone().lock_owned().await;
        self.get_response_page_inner(page_manager, page_no, false)
            .await
    }

    /// Page 0 for the handler that started the query, with the page manager
    /// it locked before the query was published. A retried submission waits
    /// on that lock, then reads the same page 0. The session state is always
    /// included: a retry may have sent it first, but the client may receive
    /// only this response.
    pub(crate) async fn get_initial_response(
        &self,
        page_manager: OwnedMutexGuard<PageManager>,
    ) -> Result<HttpQueryResponseInternal> {
        self.get_response_page_inner(page_manager, 0, true).await
    }

    /// The Arrow result version and features the submission negotiated, which
    /// its responses are encoded with even if it failed to start.
    pub(crate) fn submission_arrow_encoding(&self) -> (Option<u64>, Option<ArrowFeatures>) {
        (self.arrow_result_version, self.arrow_features.clone())
    }

    /// Page 0 again for a retried submission, with the session state even
    /// if the lost response was the one that first carried it.
    pub(crate) async fn recover_initial_response(&self) -> Result<HttpQueryResponseInternal> {
        let page_manager = self.page_manager.clone().lock_owned().await;
        self.get_response_page_inner(page_manager, 0, true).await
    }

    async fn get_response_page_inner(
        &self,
        page_manager: OwnedMutexGuard<PageManager>,
        page_no: usize,
        include_session: bool,
    ) -> Result<HttpQueryResponseInternal> {
        let data = Some(self.get_page(page_manager, page_no).await?);
        let state = self.get_state();
        let session = self.get_response_session(include_session).await?;
        let result_timeout_secs = self.effective_result_timeout_secs(data.as_ref());

        Ok(HttpQueryResponseInternal {
            data,
            state,
            session,
            node_id: HttpQueryManager::instance().server_info.id.clone(),
            session_id: self.client_session_id.clone().unwrap_or_default(),
            result_timeout_secs,
        })
    }

    pub fn get_response_state_only(&self) -> HttpQueryResponseInternal {
        self.state_only_response(self.get_state())
    }

    fn state_only_response(&self, state: ResponseState) -> HttpQueryResponseInternal {
        HttpQueryResponseInternal {
            data: None,
            session_id: self.client_session_id.clone().unwrap_or_default(),
            node_id: HttpQueryManager::instance().server_info.id.clone(),
            state,
            session: None,
            result_timeout_secs: self.stopped_result_timeout_secs,
        }
    }

    fn get_state(&self) -> ResponseState {
        let state = self.execute_state.lock();
        state.get_response_state()
    }

    #[async_backtrace::framed]
    async fn get_response_session(&self, include_session: bool) -> Result<Option<HttpSessionConf>> {
        // reply the updated session state, includes:
        // - current_database: updated by USE XXX;
        // - role: updated by SET ROLE;
        // - secondary_roles: updated by SET SECONDARY ROLES ALL|NONE;
        // - settings: updated by SET XXX = YYY;
        // - query cache: last_query_id and result_scan

        let session_state = self.execute_state.lock().get_session_state();

        let settings = session_state
            .settings
            .as_ref()
            .into_iter()
            .filter(|item| matches!(item.level, ScopeLevel::Session))
            .map(|item| (item.name.to_string(), item.user_value.as_string()))
            .collect::<BTreeMap<_, _>>();
        let catalog = session_state.current_catalog.clone();
        let database = session_state.current_database.clone();
        let role = session_state.current_role.clone();
        let secondary_roles = session_state.secondary_roles.clone();
        let has_temp_table = self.temp_tbl_mgr.lock().has_session_scoped_tables();

        self.record_result_cache_key(&session_state).await?;

        let internal = HttpSessionStateInternal::new(
            &session_state.variables,
            session_state.last_query_result_cache_key,
            has_temp_table,
            Some(HttpQueryManager::instance().server_info.id.clone()),
            vec![self.id.clone()],
        );

        // The result page and the worker's successful stop both check whether
        // they are the second to arrive, under the same lock.
        let mut executor = self.execute_state.lock();
        let txn_state = session_state.txn_manager.lock().state();
        let need_sticky = txn_state == TxnState::Active || has_temp_table;
        let need_keep_alive = need_sticky;

        let session = HttpSessionConf {
            catalog: Some(catalog),
            database: Some(database),
            role,
            secondary_roles,
            settings: Some(settings),
            txn_state: Some(txn_state),
            need_sticky,
            need_keep_alive,

            internal: Some(internal),
        };
        // A retried submission may have lost the response that first carried this session.
        let session = if !include_session && executor.last_session_conf.as_ref() == Some(&session) {
            None
        } else {
            executor.last_session_conf = Some(session.clone());
            Some(session)
        };
        executor.save_active_txn();
        Ok(session)
    }

    /// Records the query's result cache key in meta, so that the next request of the session
    /// reads it back from there instead of from the session state that the client sends.
    ///
    /// The key is recorded before the response that carries it, and again whenever it changes.
    /// If recording fails, a later `RESULT_SCAN` of this query reports that no cache key is found.
    async fn record_result_cache_key(&self, session_state: &ExecutorSessionState) -> Result<()> {
        let cache_key = &session_state.last_query_result_cache_key;
        if cache_key.is_empty() || *self.saved_result_cache_key.lock() == *cache_key {
            return Ok(());
        }

        let ttl_secs = session_state.settings.get_query_result_cache_ttl_secs()?;
        let saved = save_result_cache_key(
            &self.owner_tenant,
            &self.user_name,
            &self.id,
            cache_key,
            Duration::from_secs(ttl_secs),
        )
        .await;

        match saved {
            Ok(()) => *self.saved_result_cache_key.lock() = cache_key.clone(),
            Err(e) => warn!(
                "Failed to save the result cache key of query {}: {}",
                self.id, e
            ),
        }
        Ok(())
    }

    #[async_backtrace::framed]
    async fn get_page(
        &self,
        mut page_manager: OwnedMutexGuard<PageManager>,
        page_no: usize,
    ) -> Result<ResponseData> {
        let page = page_manager
            .get_a_page(page_no, &self.pagination.get_wait_type())
            .await?;
        let response = ResponseData {
            page,
            next_page_no: page_manager.next_page_no(),
        };
        Ok(response)
    }

    /// The context the query will run in, before it is started.
    pub(crate) fn starting_context(&self) -> Result<Arc<QueryContext>> {
        match &self.execute_state.lock().state {
            ExecuteState::Starting(state) => Ok(state.ctx.clone()),
            _ => Err(ErrorCode::Internal(
                "Invalid query state: expected Starting state",
            )),
        }
    }

    /// With `require_read_only`, the statement runs only if its plan passes
    /// `check_replay_safe_plan`. The caller has checked it with `check_replay_safe`.
    pub(crate) fn start_query(
        &mut self,
        sql: String,
        params: Option<serde_json::Value>,
        require_read_only: bool,
    ) -> Result<()> {
        let (block_sender, query_context, arrow_result_version, arrow_features) = {
            let state = &mut self.execute_state.lock().state;
            let ExecuteState::Starting(state) = state else {
                return Err(ErrorCode::Internal(
                    "Invalid query state: expected Starting state",
                ));
            };

            (
                state.sender.take().unwrap(),
                state.ctx.clone(),
                state.arrow_result_version,
                state.arrow_features.clone(),
            )
        };

        let query_session = query_context.get_current_session();

        let query_state = self.execute_state.clone();
        let mut tracking_payload = ThreadTracker::new_tracking_payload();
        tracking_payload.warehouse_id = query_context.get_cluster().get_warehouse_id().ok();
        tracking_payload.io_stats = Some(query_context.get_local_io_stats());
        tracking_payload.perf_query_token = query_context.get_perf_query_token();

        GlobalQueryRuntime::instance().runtime().spawn(
            tracking_payload.tracking(
                async move {
                    let block_sender_closer = block_sender.closer();
                    if let Err(e) = CatchUnwindFuture::create(ExecuteState::try_start_query(
                        query_state.clone(),
                        sql,
                        params,
                        require_read_only,
                        query_session,
                        query_context.clone(),
                        arrow_result_version,
                        arrow_features,
                        block_sender,
                    ))
                    .await
                    .with_context(|| "failed to start query")
                    .flatten()
                    {
                        crate::interpreters::hook_clear_m_cte_temp_table(&query_context)
                            .inspect_err(|e| warn!("clear_m_cte_temp_table fail: {e}"))
                            .ok();
                        let state = ExecuteStopped {
                            stats: Progresses::default(),
                            schema: Default::default(),
                            response_settings: None,
                            has_result_set: None,
                            reason: Err(e.clone()),
                            session_state: ExecutorSessionState::new(
                                query_context.get_current_session(),
                            ),
                            query_duration_ms: query_context.get_query_duration_ms(),
                            affect: query_context.get_affect(),
                            warnings: query_context.pop_warnings(),
                            stopped_at: Instant::now(),
                        };

                        // The error is returned as is; its excerpt may quote credentials.
                        error!(
                            "Query state changed to Stopped, failed to start: {}",
                            query_context.query_secrets().scrub(&format!("{e:?}"))
                        );
                        Executor::fail_to_start(&query_state, state);
                        block_sender_closer.abort();
                    }
                }
                .in_span(fastrace::Span::enter_with_local_parent(
                    "HttpQuery::start_query",
                )),
            ),
        );

        Ok(())
    }

    #[async_backtrace::framed]
    pub async fn kill(&self, reason: ErrorCode) {
        // stop execution first to avoid page_handler get wrong EOF
        Executor::stop(&self.execute_state, Err(reason));
        self.page_manager.lock().await.close().await;
    }

    /// Keep the query from expiring until the returned reader is finished or
    /// dropped. A drained query is not extended.
    pub fn begin_read(self: &Arc<Self>) -> PageReader {
        let mut t = self.client_state.lock();
        let counted = match &mut *t {
            ClientState::LastAccess {
                ts,
                readers,
                is_drained: false,
                ..
            } => {
                *readers += 1;
                *ts = Instant::now();
                true
            }
            _ => false,
        };
        PageReader {
            query: counted.then(|| self.clone()),
        }
    }

    fn end_read(&self, drained: bool, has_active_cursor: bool) {
        let became_drained =
            self.client_state
                .lock()
                .end_read(Instant::now(), drained, has_active_cursor);
        if became_drained && self.stopped_result_timeout_secs < self.result_timeout_secs {
            self.timeout_notify.notify_one();
        }
    }

    pub fn mark_closed(&self, reason: CloseReason) -> Option<ClientStateClosed> {
        let stopped_at = matches!(reason, CloseReason::TimedOut)
            .then(|| self.execute_state.lock().stopped_at())
            .flatten();
        let closed = {
            let mut t = self.client_state.lock();
            match *t {
                ClientState::Closed(_) => None,
                ClientState::LastAccess {
                    ts,
                    is_drained,
                    has_active_cursor,
                    ..
                } => {
                    let st = ClientStateClosed {
                        ts: Instant::now(),
                        is_drained,
                        reason,
                        timeout_secs: effective_closed_timeout_secs(
                            is_drained,
                            has_active_cursor,
                            ts,
                            stopped_at,
                            self.result_timeout_secs,
                            self.stopped_result_timeout_secs,
                        ),
                    };
                    *t = ClientState::Closed(st);
                    Some(st)
                }
            }
        };
        if closed.is_some() {
            self.timeout_notify.notify_one();
        }
        closed
    }
    pub fn check_closed(&self) -> Option<ClientStateClosed> {
        let t = self.client_state.lock();
        if let ClientState::Closed(st) = *t {
            Some(st)
        } else {
            None
        }
    }

    // return Duration to sleep
    pub fn check_timeout(&self) -> TimeoutResult {
        let client_state = *self.client_state.lock();
        let stopped_at = match client_state {
            ClientState::LastAccess {
                is_drained: false,
                has_active_cursor,
                ..
            } if !self.kill_on_client_timeout || !has_active_cursor => {
                self.execute_state.lock().stopped_at()
            }
            _ => None,
        };
        check_timeout_state(
            client_state,
            stopped_at,
            self.kill_on_client_timeout,
            self.result_timeout_secs,
            self.stopped_result_timeout_secs,
            self.pagination.wait_time_secs as u64,
            Instant::now(),
        )
    }

    /// return true if no need to send heartbeat anymore
    #[async_backtrace::framed]
    #[fastrace::trace(name = "HttpQuery::on_heartbeat")]
    pub fn on_heartbeat(&self) -> bool {
        let mut client_state = self.client_state.lock();
        match &mut *client_state {
            ClientState::LastAccess { is_drained, ts, .. } => {
                if !(*is_drained) {
                    *ts = Instant::now()
                }
                *is_drained
            }
            ClientState::Closed { .. } => true,
        }
    }

    /// Query ownership is restricted to the originating tenant and user.
    /// These fields are immutable, including after the executor releases its session.
    pub(crate) fn check_owner(&self, ctx: &HttpQueryContext) -> poem::error::Result<()> {
        if self.owner_tenant != ctx.authenticated_tenant || self.user_name != ctx.user_name {
            return Err(query_owner_mismatch());
        }
        Ok(())
    }

    pub fn check_client_session_id(&self, id: &Option<String>) -> poem::error::Result<()> {
        if *id != self.client_session_id {
            return Err(client_session_mismatch());
        }
        Ok(())
    }
}

pub(crate) fn query_owner_mismatch() -> poem::error::Error {
    poem::error::Error::from_string(
        "Authentication error: query owner mismatch",
        StatusCode::UNAUTHORIZED,
    )
}

pub(crate) fn client_session_mismatch() -> poem::error::Error {
    poem::error::Error::from_string(
        "Authentication error: client session mismatch",
        StatusCode::UNAUTHORIZED,
    )
}

fn effective_closed_timeout_secs(
    is_drained: bool,
    has_active_cursor: bool,
    ts: Instant,
    stopped_at: Option<Instant>,
    result_timeout_secs: u64,
    stopped_result_timeout_secs: u64,
) -> u64 {
    let capped = is_drained
        || (!has_active_cursor
            && stopped_at.is_some_and(|s| {
                ts.max(s) + Duration::from_secs(stopped_result_timeout_secs)
                    < ts + Duration::from_secs(result_timeout_secs)
            }));
    if capped {
        stopped_result_timeout_secs
    } else {
        result_timeout_secs
    }
}

fn check_timeout_state(
    client_state: ClientState,
    stopped_at: Option<Instant>,
    kill_on_client_timeout: bool,
    result_timeout_secs: u64,
    stopped_result_timeout_secs: u64,
    wait_time_secs: u64,
    now: Instant,
) -> TimeoutResult {
    match client_state {
        ClientState::LastAccess {
            ts,
            readers,
            awaiting_first_read,
            is_drained,
            has_active_cursor,
        } => {
            if !kill_on_client_timeout && !is_drained && stopped_at.is_none() {
                // `http_handler_result_timeout_secs = 0`: never kill while running;
                // `Executor::stop` / `fail_to_start` notifies the watcher on completion.
                return TimeoutResult::Sleep(Duration::from_secs(stopped_result_timeout_secs));
            }
            let mut expire_at = match (kill_on_client_timeout, stopped_at) {
                (false, Some(stopped_at)) if !is_drained => {
                    ts.max(stopped_at) + Duration::from_secs(stopped_result_timeout_secs)
                }
                _ => ts + Duration::from_secs(result_timeout_secs),
            };
            if is_drained {
                expire_at = expire_at.min(ts + Duration::from_secs(stopped_result_timeout_secs));
            } else if !has_active_cursor {
                if let Some(stopped_at) = stopped_at {
                    expire_at = expire_at
                        .min(ts.max(stopped_at) + Duration::from_secs(stopped_result_timeout_secs));
                }
            }
            if readers > 0 || awaiting_first_read {
                expire_at += Duration::from_secs(wait_time_secs);
            }
            if readers > 0 {
                // Never expires under a reader; checked again when one may be done.
                let retry = Duration::from_secs(stopped_result_timeout_secs.max(1));
                TimeoutResult::Sleep(expire_at.checked_duration_since(now).unwrap_or(retry))
            } else if now >= expire_at {
                TimeoutResult::TimedOut
            } else {
                TimeoutResult::Sleep(expire_at - now)
            }
        }
        ClientState::Closed(st) => {
            let to = match st.reason {
                CloseReason::Finalized => stopped_result_timeout_secs.min(30),
                CloseReason::Canceled | CloseReason::TimedOut => stopped_result_timeout_secs,
            };
            let expire_at = st.ts + Duration::from_secs(to);
            if now >= expire_at {
                TimeoutResult::Remove
            } else {
                TimeoutResult::Sleep(expire_at - now)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use headers::Authorization;
    use poem::Endpoint;
    use poem::EndpointExt;
    use poem::Request;
    use poem::middleware::CookieJarManager;

    use super::BlocksSerializer;
    use super::ClientState;
    use super::ClientStateClosed;
    use super::CloseReason;
    use super::Duration;
    use super::ExecuteStateKind;
    use super::HttpQuery;
    use super::HttpQueryContext;
    use super::HttpQueryManager;
    use super::HttpQueryRequest;
    use super::HttpQueryResponseInternal;
    use super::Instant;
    use super::ResponseData;
    use super::ResponseState;
    use super::TimeoutResult;
    use super::TxnState;
    use super::check_timeout_state;
    use super::effective_closed_timeout_secs;
    use crate::servers::HttpHandlerKind;
    use crate::servers::http::error::HttpErrorCode;
    use crate::servers::http::middleware::EndpointKind;
    use crate::servers::http::middleware::HTTPSessionMiddleware;
    use crate::servers::http::v1::query::page_manager::Page;
    use crate::test_kits::TestFixture;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn final_does_not_save_an_unannounced_transaction() -> anyhow::Result<()> {
        #[poem::handler]
        async fn run(ctx: &HttpQueryContext) -> poem::Result<()> {
            let req: HttpQueryRequest = serde_json::from_value(serde_json::json!({
                "sql": "BEGIN",
                "pagination": {"wait_time_secs": 0},
            }))
            .unwrap();
            let mut query = HttpQuery::try_create(ctx, &req, None, None)
                .await
                .map_err(HttpErrorCode::server_error)?;

            // Assemble the first page before starting the interpreter, so that its
            // AutoCommit session does not depend on which runtime wins the race.
            let first = query
                .get_response_page(0)
                .await
                .map_err(HttpErrorCode::server_error)?;
            assert_eq!(first.state.state, ExecuteStateKind::Starting);
            assert_eq!(first.session.unwrap().txn_state, Some(TxnState::AutoCommit));
            query
                .start_query(req.sql, None, false)
                .map_err(HttpErrorCode::server_error)?;
            let state = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    let state = query.get_response_state_only().state.state;
                    if state.is_stopped() {
                        break state;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("BEGIN did not finish");
            assert_eq!(state, ExecuteStateKind::Succeeded);

            query.mark_closed(CloseReason::Finalized).unwrap();
            let finalized = query.get_response_state_only();
            assert_eq!(finalized.state.state, ExecuteStateKind::Succeeded);
            assert!(finalized.session.is_none());
            assert!(HttpQueryManager::instance().get_txn(&query.id).is_none());
            Ok(())
        }

        let _fixture = TestFixture::setup().await?;
        let endpoint = run
            .with(HTTPSessionMiddleware::create(
                HttpHandlerKind::Query,
                EndpointKind::StartQuery,
            ))
            .with(CookieJarManager::new());
        let response = endpoint
            .call(
                Request::builder()
                    .method(http::Method::POST)
                    .uri("/v1/query".parse()?)
                    .typed_header(Authorization::basic("root", ""))
                    .finish(),
            )
            .await?;
        assert_eq!(response.status(), http::StatusCode::OK);
        Ok(())
    }

    #[test]
    fn debug_masks_sql_and_hides_parameters() {
        let request: HttpQueryRequest = serde_json::from_value(serde_json::json!({
            "sql": "CREATE USER u IDENTIFIED BY 'request_secret'",
            "params": ["parameter_secret"],
        }))
        .unwrap();
        let logged = format!("{request:?}");
        assert!(!logged.contains("request_secret"), "{logged}");
        assert!(!logged.contains("parameter_secret"), "{logged}");

        let internal = r#"{"variables":[["p","{\"String\":\"variable_secret\"}"]]}"#;
        let request: HttpQueryRequest = serde_json::from_value(serde_json::json!({
            "sql": "SELECT 1",
            "session": {
                "settings": {"enterprise_license": "license_secret", "max_threads": "8"},
                "internal": internal,
            },
        }))
        .unwrap();
        let logged = format!("{request:?}");
        assert!(!logged.contains("license_secret"), "{logged}");
        assert!(!logged.contains("variable_secret"), "{logged}");
        assert!(logged.contains(r#""max_threads": "8""#), "{logged}");
        assert!(logged.contains(r#"variables: ["p"]"#), "{logged}");
    }

    #[test]
    fn debug_bounds_long_select_sql() {
        let vector = vec!["0.123456"; 1536].join(", ");
        let sql = format!("SELECT id FROM t ORDER BY cosine_distance(v, [{vector}]) LIMIT 10");
        let request: HttpQueryRequest =
            serde_json::from_value(serde_json::json!({ "sql": sql })).unwrap();
        let logged = format!("{request:?}");
        assert!(logged.contains("SELECT id FROM t ORDER BY"), "{logged}");
        assert!(logged.contains("... (+1533 more)]) LIMIT 10"), "{logged}");
    }

    #[test]
    fn check_timeout_state_caps_stopped_and_drained_without_active_cursor() {
        let t0 = Instant::now();
        let long_timeout = 43200;
        let stopped_timeout = 240;
        let wait = 10;
        let access = |ts, readers, awaiting_first_read, is_drained, has_active_cursor| {
            ClientState::LastAccess {
                ts,
                readers,
                awaiting_first_read,
                is_drained,
                has_active_cursor,
            }
        };

        // Running query keeps the full session timeout.
        let running = access(t0, 0, false, false, false);
        assert_eq!(
            check_timeout_state(running, None, true, long_timeout, stopped_timeout, wait, t0),
            TimeoutResult::Sleep(Duration::from_secs(long_timeout))
        );
        assert_eq!(
            check_timeout_state(
                access(t0, 1, false, false, false),
                None,
                true,
                long_timeout,
                stopped_timeout,
                wait,
                t0,
            ),
            TimeoutResult::Sleep(Duration::from_secs(long_timeout + wait))
        );

        // Stopped query without an active cursor caps idle time to stopped_timeout after stop.
        let stopped_at = t0 + Duration::from_secs(1800);
        assert_eq!(
            check_timeout_state(
                running,
                Some(stopped_at),
                true,
                long_timeout,
                stopped_timeout,
                wait,
                stopped_at,
            ),
            TimeoutResult::Sleep(Duration::from_secs(stopped_timeout))
        );
        assert_eq!(
            check_timeout_state(
                running,
                Some(stopped_at),
                true,
                long_timeout,
                stopped_timeout,
                wait,
                stopped_at + Duration::from_secs(stopped_timeout),
            ),
            TimeoutResult::TimedOut
        );

        // Monotonic cap: stopping near the end of result_timeout_secs never extends expiry.
        let late_stop = t0 + Duration::from_secs(long_timeout - 100);
        assert_eq!(
            check_timeout_state(
                running,
                Some(late_stop),
                true,
                long_timeout,
                stopped_timeout,
                wait,
                late_stop,
            ),
            TimeoutResult::Sleep(Duration::from_secs(100))
        );

        // Heartbeat or access after stop advances expiry from ts.max(stopped_at).
        let refreshed_ts = stopped_at + Duration::from_secs(100);
        assert_eq!(
            check_timeout_state(
                access(refreshed_ts, 0, false, false, false),
                Some(stopped_at),
                true,
                long_timeout,
                stopped_timeout,
                wait,
                refreshed_ts,
            ),
            TimeoutResult::Sleep(Duration::from_secs(stopped_timeout))
        );

        // Drained query caps idle time to stopped_timeout from ts.
        let drained = access(t0, 0, false, true, false);
        assert_eq!(
            check_timeout_state(drained, None, true, long_timeout, stopped_timeout, wait, t0),
            TimeoutResult::Sleep(Duration::from_secs(stopped_timeout))
        );
        assert_eq!(
            check_timeout_state(
                drained,
                None,
                true,
                long_timeout,
                stopped_timeout,
                wait,
                t0 + Duration::from_secs(stopped_timeout),
            ),
            TimeoutResult::TimedOut
        );

        // Stopped query with an active multi-page cursor keeps the full session timeout.
        let check_at = t0 + Duration::from_secs(1000);
        assert_eq!(
            check_timeout_state(
                access(t0, 0, false, false, true),
                Some(t0 + Duration::from_secs(10)),
                true,
                long_timeout,
                stopped_timeout,
                wait,
                check_at,
            ),
            TimeoutResult::Sleep(Duration::from_secs(long_timeout - 1000))
        );
    }

    #[test]
    fn check_timeout_state_zero_timeout_never_kills_running_and_caps_after_stop() {
        let t0 = Instant::now();
        let stopped_timeout = 240;
        let wait = 10;
        let running = ClientState::LastAccess {
            ts: t0,
            readers: 0,
            awaiting_first_read: false,
            is_drained: false,
            has_active_cursor: false,
        };

        // Never killed while running, even long past the server default.
        assert_eq!(
            check_timeout_state(
                running,
                None,
                false,
                stopped_timeout,
                stopped_timeout,
                wait,
                t0 + Duration::from_secs(86400),
            ),
            TimeoutResult::Sleep(Duration::from_secs(stopped_timeout))
        );

        // Once stopped, expires after stopped_timeout from ts.max(stopped_at) regardless of cursor.
        let stopped_at = t0 + Duration::from_secs(3600);
        for has_active_cursor in [false, true] {
            let state = ClientState::LastAccess {
                ts: t0,
                readers: 0,
                awaiting_first_read: false,
                is_drained: false,
                has_active_cursor,
            };
            assert_eq!(
                check_timeout_state(
                    state,
                    Some(stopped_at),
                    false,
                    stopped_timeout,
                    stopped_timeout,
                    wait,
                    stopped_at,
                ),
                TimeoutResult::Sleep(Duration::from_secs(stopped_timeout))
            );
            assert_eq!(
                check_timeout_state(
                    state,
                    Some(stopped_at),
                    false,
                    stopped_timeout,
                    stopped_timeout,
                    wait,
                    stopped_at + Duration::from_secs(stopped_timeout),
                ),
                TimeoutResult::TimedOut
            );
        }
    }

    #[test]
    fn check_timeout_state_preserves_short_session_timeout() {
        let t0 = Instant::now();
        let state = ClientState::LastAccess {
            ts: t0,
            readers: 0,
            awaiting_first_read: false,
            is_drained: false,
            has_active_cursor: false,
        };
        // When result_timeout_secs <= server default, stopped_at never extends expiry past ts + 2s.
        let stopped_at = t0 + Duration::from_secs(1);
        assert_eq!(
            check_timeout_state(state, Some(stopped_at), true, 2, 2, 2, stopped_at),
            TimeoutResult::Sleep(Duration::from_secs(1))
        );
        assert_eq!(
            check_timeout_state(
                state,
                Some(stopped_at),
                true,
                2,
                2,
                2,
                t0 + Duration::from_secs(2)
            ),
            TimeoutResult::TimedOut
        );
    }

    #[test]
    fn check_timeout_state_caps_closed_tombstones() {
        let t0 = Instant::now();
        let finalized = ClientState::Closed(ClientStateClosed {
            ts: t0,
            reason: CloseReason::Finalized,
            is_drained: true,
            timeout_secs: 240,
        });
        assert_eq!(
            check_timeout_state(finalized, None, true, 43200, 240, 10, t0),
            TimeoutResult::Sleep(Duration::from_secs(30))
        );
        assert_eq!(
            check_timeout_state(
                finalized,
                None,
                true,
                43200,
                240,
                10,
                t0 + Duration::from_secs(30)
            ),
            TimeoutResult::Remove
        );
        assert_eq!(
            check_timeout_state(finalized, None, true, 5, 5, 10, t0),
            TimeoutResult::Sleep(Duration::from_secs(5))
        );

        for reason in [CloseReason::Canceled, CloseReason::TimedOut] {
            let closed = ClientState::Closed(ClientStateClosed {
                ts: t0,
                reason,
                is_drained: false,
                timeout_secs: 240,
            });
            assert_eq!(
                check_timeout_state(closed, None, true, 43200, 240, 10, t0),
                TimeoutResult::Sleep(Duration::from_secs(240))
            );
            assert_eq!(
                check_timeout_state(
                    closed,
                    None,
                    true,
                    43200,
                    240,
                    10,
                    t0 + Duration::from_secs(240)
                ),
                TimeoutResult::Remove
            );
        }
    }

    #[test]
    fn has_active_cursor_tracks_multipage_progress() {
        let make_resp = |next_page_no: Option<Option<usize>>| HttpQueryResponseInternal {
            data: next_page_no.map(|next_page_no| ResponseData {
                page: Page {
                    data: std::sync::Arc::new(BlocksSerializer::empty()),
                },
                next_page_no,
            }),
            session_id: String::new(),
            session: None,
            state: ResponseState {
                has_result_set: Some(true),
                schema: Default::default(),
                response_settings: None,
                arrow_result_version: None,
                arrow_features: None,
                running_time_ms: 0,
                progresses: Default::default(),
                state: ExecuteStateKind::Succeeded,
                affect: None,
                error: None,
                warnings: vec![],
            },
            node_id: String::new(),
            result_timeout_secs: 60,
        };

        let no_data = make_resp(None);
        assert!(no_data.is_data_drained());
        assert!(!no_data.has_active_cursor());

        let drained = make_resp(Some(None));
        assert!(drained.is_data_drained());
        assert!(!drained.has_active_cursor());

        let waiting_page_0 = make_resp(Some(Some(0)));
        assert!(!waiting_page_0.is_data_drained());
        assert!(!waiting_page_0.has_active_cursor());

        let active_cursor = make_resp(Some(Some(1)));
        assert!(!active_cursor.is_data_drained());
        assert!(active_cursor.has_active_cursor());
    }

    #[test]
    fn client_state_preserves_active_cursor_across_out_of_order_polls() {
        let t0 = Instant::now();
        let mut state = ClientState::LastAccess {
            ts: t0,
            readers: 2,
            awaiting_first_read: true,
            is_drained: false,
            has_active_cursor: false,
        };

        // Newer page-0 response advances cursor to next_page_no = 1.
        assert!(!state.end_read(t0 + Duration::from_secs(1), false, true));
        // Overlapping older empty page-0 response (has_active_cursor = false) must not clear it.
        assert!(!state.end_read(t0 + Duration::from_secs(2), false, false));
        assert!(matches!(state, ClientState::LastAccess {
            readers: 0,
            awaiting_first_read: false,
            is_drained: false,
            has_active_cursor: true,
            ..
        }));

        // Draining clears has_active_cursor and notifies once; subsequent updates are ignored.
        assert!(state.end_read(t0 + Duration::from_secs(4), true, false));
        assert!(matches!(state, ClientState::LastAccess {
            readers: 0,
            awaiting_first_read: false,
            is_drained: true,
            has_active_cursor: false,
            ..
        }));
        assert!(!state.end_read(t0 + Duration::from_secs(5), true, false));
    }

    #[test]
    fn closed_timeout_error_reports_applied_timeout_secs() {
        let t0 = Instant::now();
        let stopped_at = Some(t0 + Duration::from_secs(10));

        // Running or active multi-page cursor uses the full session timeout.
        assert_eq!(
            effective_closed_timeout_secs(false, false, t0, None, 43200, 240),
            43200
        );
        assert_eq!(
            effective_closed_timeout_secs(false, true, t0, stopped_at, 43200, 240),
            43200
        );

        // Stopped without an active cursor or drained uses the post-stop cap.
        let capped_secs = effective_closed_timeout_secs(false, false, t0, stopped_at, 43200, 240);
        assert_eq!(capped_secs, 240);
        let closed = ClientStateClosed {
            ts: t0 + Duration::from_secs(250),
            reason: CloseReason::TimedOut,
            is_drained: false,
            timeout_secs: capped_secs,
        };
        assert_eq!(
            closed.error_code().message(),
            "timed out after 240 secs, drained = false"
        );

        let drained_secs = effective_closed_timeout_secs(true, false, t0, stopped_at, 43200, 240);
        assert_eq!(drained_secs, 240);
        let drained = ClientStateClosed {
            ts: t0 + Duration::from_secs(240),
            reason: CloseReason::TimedOut,
            is_drained: true,
            timeout_secs: drained_secs,
        };
        assert_eq!(
            drained.error_code().message(),
            "timed out after 240 secs, drained = true"
        );
    }
}
