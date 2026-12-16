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

use databend_common_ast::parser::mask_raw_sql_with_secrets;
use databend_common_base::base::GlobalInstance;
use databend_common_base::headers::HEADER_AUTH_METHOD;
use databend_common_base::headers::HEADER_CLIENT_CAPABILITIES;
use databend_common_base::headers::HEADER_QUERY_ATTEMPT;
use databend_common_base::headers::HEADER_QUERY_ID;
use databend_common_base::headers::HEADER_QUERY_PAGE_ROWS;
use databend_common_base::headers::HEADER_QUERY_STATE;
use databend_common_base::headers::HEADER_SESSION;
use databend_common_base::headers::HEADER_SESSION_ID;
use databend_common_base::headers::HEADER_TENANT;
use databend_common_base::runtime::GLOBAL_MEM_STAT;
use databend_common_base::runtime::MemStat;
use databend_common_base::runtime::ParentMemStat;
use databend_common_base::runtime::ThreadTracker;
use databend_common_base::runtime::TrackingPayloadExt;
use databend_common_base::runtime::drop_guard;
use databend_common_base::runtime::execute_futures_in_parallel;
use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_expression::DataSchema;
use databend_common_management::WorkloadGroupResourceManager;
use databend_common_metrics::http::metrics_incr_http_response_errors_count;
use databend_storages_common_session::TxnState;
use fastrace::prelude::*;
use headers::Header;
use headers::HeaderMapExt;
use http::HeaderMap;
use http::HeaderValue;
use http::Method;
use http::StatusCode;
use itertools::Itertools;
use log::error;
use log::info;
use log::warn;
use poem::EndpointExt;
use poem::FromRequest;
use poem::IntoResponse;
use poem::Request;
use poem::RequestBody;
use poem::Response;
use poem::Route;
use poem::error::Error as PoemError;
use poem::error::ResponseError;
use poem::error::Result as PoemResult;
use poem::get;
use poem::middleware::CookieJarManager;
use poem::post;
use poem::put;
use poem::web::Json;
use poem::web::Path;
use serde::Deserialize;
use serde::Serialize;
use tokio::sync::OwnedMutexGuard;
use uuid::Uuid;

use super::query::CloseReason;
use super::query::ExecuteStateKind;
use super::query::HttpQuery;
use super::query::HttpQueryRequest;
use super::query::HttpQueryResponseInternal;
use super::query::PageManager;
use super::query::QueryOwner;
use super::query::QueryStart;
use super::query::ReplayRefusal;
use super::query::ResponseState;
use super::query::check_replay_safe;
use super::query::execute_state::ARROW_FEATURE_NEGOTIATION_VERSION;
use super::query::execute_state::LEGACY_ARROW_RESULT_VERSION;
use super::query::execute_state::SERVER_MAX_ARROW_RESULT_VERSION;
use super::query::execute_state::legacy_bendsql_python_arrow_result_version;
use crate::clusters::ClusterDiscovery;
use crate::servers::HttpHandlerKind;
use crate::servers::http::error::HttpErrorCode;
use crate::servers::http::error::QueryError;
use crate::servers::http::middleware::EndpointKind;
use crate::servers::http::middleware::HTTPSessionMiddleware;
use crate::servers::http::middleware::MetricsMiddleware;
use crate::servers::http::middleware::forward_request_with_body;
use crate::servers::http::v1::HttpQueryContext;
use crate::servers::http::v1::HttpQueryManager;
use crate::servers::http::v1::HttpSessionConf;
use crate::servers::http::v1::catalog::catalog_stats_handler;
use crate::servers::http::v1::catalog::get_database_table_handler;
use crate::servers::http::v1::catalog::list_database_streams_handler;
use crate::servers::http::v1::catalog::list_database_table_fields_handler;
use crate::servers::http::v1::catalog::list_database_tables_handler;
use crate::servers::http::v1::catalog::list_databases_handler;
use crate::servers::http::v1::catalog::search_databases_handler;
use crate::servers::http::v1::catalog::search_tables_handler;
use crate::servers::http::v1::discovery_nodes;
use crate::servers::http::v1::login_handler;
use crate::servers::http::v1::logout_handler;
use crate::servers::http::v1::query::Progresses;
use crate::servers::http::v1::query::blocks_serializer::BlocksSerializer;
use crate::servers::http::v1::roles::list_roles_handler;
use crate::servers::http::v1::streaming_load_handler;
use crate::servers::http::v1::upload_to_stage;
use crate::servers::http::v1::users::create_user_handler;
use crate::servers::http::v1::users::list_users_handler;
use crate::servers::http::v1::verify_handler;
use crate::sessions::QueryAffect;

pub fn make_page_uri(query_id: &str, page_no: usize) -> String {
    format!("/v1/query/{}/page/{}", query_id, page_no)
}

pub fn make_state_uri(query_id: &str) -> String {
    format!("/v1/query/{}", query_id)
}

pub fn make_final_uri(query_id: &str) -> String {
    format!("/v1/query/{}/final", query_id)
}

pub fn make_kill_uri(query_id: &str) -> String {
    format!("/v1/query/{}/kill", query_id)
}

#[derive(Serialize, Deserialize, Debug, Default, Clone)]
pub struct QueryStats {
    #[serde(flatten)]
    pub progresses: Progresses,
    pub running_time_ms: i64,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct QueryResponseField {
    name: String,
    r#type: String,
}

impl QueryResponseField {
    pub fn from_schema(schema: &DataSchema) -> Vec<Self> {
        schema
            .fields()
            .iter()
            .map(|f| Self {
                name: f.name().to_string(),
                r#type: f.data_type().wrapped_display(),
            })
            .collect()
    }
}

// settings also used by driver, may be set in query/session/global level
// only available after binding
#[derive(Serialize, Debug, Clone)]
pub struct QueryResponseSettings {
    pub timezone: String,
    pub geometry_output_format: String,
    pub binary_output_format: String,
    pub http_json_result_mode: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub arrow_result_version: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub arrow_features: Option<ArrowFeatures>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq, Eq)]
pub struct ArrowFeatures {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decimal64: Option<bool>,
}

impl ArrowFeatures {
    pub(crate) fn decimal64_enabled() -> Self {
        Self {
            decimal64: Some(true),
        }
    }

    fn visible_enabled_only(&self) -> Option<Self> {
        self.decimal64
            .filter(|enabled| *enabled)
            .map(|_| Self::decimal64_enabled())
    }
}

#[derive(Serialize, Debug, Clone)]
pub struct QueryResponse {
    pub id: String,
    pub session_id: Option<String>,
    pub node_id: String,

    pub state: ExecuteStateKind,
    pub session: Option<HttpSessionConf>,
    // only sql query error
    pub error: Option<QueryError>,
    pub warnings: Vec<String>,

    // about results
    #[serde(skip_serializing_if = "Option::is_none")]
    pub has_result_set: Option<bool>,
    pub schema: Vec<QueryResponseField>,
    pub data: Arc<BlocksSerializer>,
    pub affect: Option<QueryAffect>,
    pub result_timeout_secs: Option<u64>,

    #[serde(skip_serializing_if = "Option::is_none")]
    pub settings: Option<QueryResponseSettings>,

    pub stats: QueryStats,

    pub stats_uri: Option<String>,
    // just call it after client not use it anymore, not care about the server-side behavior
    pub final_uri: Option<String>,
    pub next_uri: Option<String>,
    pub kill_uri: Option<String>,
}

impl QueryResponse {
    fn from_internal(
        id: String,
        HttpQueryResponseInternal {
            data,
            session_id,
            session,
            node_id,
            result_timeout_secs,
            state:
                ResponseState {
                    has_result_set,
                    schema,
                    running_time_ms,
                    progresses,
                    state,
                    affect,
                    error,
                    warnings,
                    response_settings,
                    arrow_result_version: _,
                    arrow_features: _,
                },
        }: HttpQueryResponseInternal,
        is_final: bool,
        encoding: ResponseEncoding,
    ) -> Response {
        let (data, next_uri) = if is_final {
            (Arc::new(BlocksSerializer::empty()), None)
        } else {
            match state {
                ExecuteStateKind::Running | ExecuteStateKind::Starting => match data {
                    None => (
                        Arc::new(BlocksSerializer::empty()),
                        Some(make_state_uri(&id)),
                    ),
                    Some(d) => {
                        let uri = match d.next_page_no {
                            Some(n) => Some(make_page_uri(&id, n)),
                            None => Some(make_state_uri(&id)),
                        };
                        (d.page.data, uri)
                    }
                },
                ExecuteStateKind::Failed => (
                    Arc::new(BlocksSerializer::empty()),
                    Some(make_final_uri(&id)),
                ),
                ExecuteStateKind::Succeeded => match data {
                    None => (
                        Arc::new(BlocksSerializer::empty()),
                        Some(make_final_uri(&id)),
                    ),
                    Some(d) => {
                        let uri = match d.next_page_no {
                            Some(n) => Some(make_page_uri(&id, n)),
                            None => Some(make_final_uri(&id)),
                        };
                        (d.page.data, uri)
                    }
                },
            }
        };

        if let Some(err) = &error {
            metrics_incr_http_response_errors_count(err.name(), err.code());
        }

        let rows = data.num_rows();
        debug_assert!(
            !matches!(encoding.format, QueryResultFormat::Arrow)
                || encoding.arrow_result_version.is_some()
        );
        let response_settings = response_settings.map(|mut settings| {
            settings.arrow_result_version = visible_arrow_result_version(&encoding);
            settings.arrow_features = visible_arrow_features(&encoding);
            settings
        });

        let mut res = QueryResponse {
            id: id.clone(),
            session_id: Some(session_id),
            node_id,
            state,
            session,
            stats: QueryStats {
                progresses,
                running_time_ms,
            },
            schema: vec![],
            data: Arc::new(BlocksSerializer::empty()),
            affect,
            warnings,
            next_uri,
            stats_uri: Some(make_state_uri(&id)),
            final_uri: Some(make_final_uri(&id)),
            kill_uri: Some(make_kill_uri(&id)),
            error: error.map(QueryError::from_error_code),
            has_result_set,
            result_timeout_secs: Some(result_timeout_secs),
            settings: response_settings,
        };

        match encoding.format {
            QueryResultFormat::Arrow if !schema.fields.is_empty() && !data.is_empty() => {
                let buf: Result<_, ErrorCode> = try {
                    const META_KEY: &str = "response_header";
                    let json_res = serde_json::to_string(&res).map_err(ErrorCode::from)?;
                    data.to_arrow_ipc(&schema, vec![(META_KEY.to_string(), json_res)])?
                };

                match buf {
                    Ok(buf) => Response::builder()
                        .header(HEADER_QUERY_ID, id)
                        .header(HEADER_QUERY_STATE, state.to_string())
                        .header(HEADER_QUERY_PAGE_ROWS, rows)
                        .content_type(encoding.format.content_type())
                        .body(buf),
                    Err(err) => Response::builder()
                        .status(StatusCode::INTERNAL_SERVER_ERROR)
                        .header(HEADER_QUERY_ID, id)
                        .body(err.to_string()),
                }
            }
            _ => {
                res.data = data;
                res.schema = QueryResponseField::from_schema(&schema);
                Json(res)
                    .with_header(HEADER_QUERY_ID, id)
                    .with_header(HEADER_QUERY_STATE, state.to_string())
                    .with_header(HEADER_QUERY_PAGE_ROWS, rows)
                    .into_response()
            }
        }
    }
}

fn visible_arrow_result_version(encoding: &ResponseEncoding) -> Option<u64> {
    match encoding.format {
        QueryResultFormat::Json => None,
        QueryResultFormat::Arrow => encoding
            .arrow_result_version
            .filter(|version| *version != LEGACY_ARROW_RESULT_VERSION),
    }
}

fn visible_arrow_features(encoding: &ResponseEncoding) -> Option<ArrowFeatures> {
    if matches!(encoding.format, QueryResultFormat::Json) {
        return None;
    }

    encoding
        .arrow_result_version
        .filter(|version| *version >= ARROW_FEATURE_NEGOTIATION_VERSION)
        .and_then(|_| {
            encoding
                .arrow_features
                .as_ref()
                .and_then(ArrowFeatures::visible_enabled_only)
        })
}

fn negotiate_arrow_result_version(
    req: &HttpQueryRequest,
    query_result_format: QueryResultFormat,
    user_agent: Option<&str>,
) -> Result<Option<u64>, ErrorCode> {
    if matches!(query_result_format, QueryResultFormat::Json) {
        return Ok(None);
    }

    if let Some(client_max) = req.arrow_result_version_max {
        if client_max == 0 {
            return Err(ErrorCode::BadArguments(format!(
                "arrow_result_version_max must be greater than 0",
            )));
        }
        return Ok(Some(client_max.min(SERVER_MAX_ARROW_RESULT_VERSION)));
    }

    if let Some(version) = legacy_bendsql_python_arrow_result_version(user_agent) {
        return Ok(Some(version));
    }

    Err(ErrorCode::BadArguments(format!(
        "Arrow responses require arrow_result_version_max in the request body to declare the client max supported Arrow result format version",
    )))
}

fn negotiate_arrow_features(
    req: &HttpQueryRequest,
    arrow_result_version: Option<u64>,
) -> Option<ArrowFeatures> {
    if arrow_result_version? < ARROW_FEATURE_NEGOTIATION_VERSION {
        return None;
    }

    Some(
        match req
            .arrow_features
            .as_ref()
            .and_then(|features| features.decimal64)
        {
            Some(false) => ArrowFeatures {
                decimal64: Some(false),
            },
            _ => ArrowFeatures::decimal64_enabled(),
        },
    )
}

fn require_negotiated_arrow_result_version(
    query_id: &str,
    query_result_format: QueryResultFormat,
    arrow_result_version: Option<u64>,
) -> Result<Option<u64>, ErrorCode> {
    if matches!(query_result_format, QueryResultFormat::Arrow) && arrow_result_version.is_none() {
        return Err(ErrorCode::BadArguments(format!(
            "Query {query_id} did not negotiate an Arrow result version when it started and cannot switch from JSON to Arrow later",
        )));
    }

    Ok(arrow_result_version)
}

#[derive(Serialize, Debug, Clone)]
pub struct StateResponse {
    pub state: ExecuteStateKind,
    pub error: Option<QueryError>,
    pub warnings: Vec<String>,
    pub stats: QueryStats,
}

#[derive(Debug, Clone)]
struct ResponseEncoding {
    format: QueryResultFormat,
    arrow_result_version: Option<u64>,
    arrow_features: Option<ArrowFeatures>,
}

impl StateResponse {
    pub(crate) fn from_internal(id: String, r: HttpQueryResponseInternal) -> impl IntoResponse {
        let state = r.state.clone();

        if let Some(err) = &r.state.error {
            metrics_incr_http_response_errors_count(err.name(), err.code());
        }

        let stats = QueryStats {
            progresses: state.progresses.clone(),
            running_time_ms: state.running_time_ms,
        };
        let rows = r.data.map(|d| d.page.data.num_rows()).unwrap_or_default();

        Json(StateResponse {
            state: state.state,
            stats,
            warnings: r.state.warnings,
            error: r.state.error.map(QueryError::from_error_code),
        })
        .with_header(HEADER_QUERY_ID, id)
        .with_header(HEADER_QUERY_STATE, state.state.to_string())
        .with_header(HEADER_QUERY_PAGE_ROWS, rows)
    }

    pub(crate) fn closed(query_id: &str, close_reason: CloseReason) -> impl IntoResponse {
        let id = query_id.to_string();
        let state = match close_reason {
            CloseReason::Finalized => ExecuteStateKind::Succeeded,
            _ => ExecuteStateKind::Failed,
        };
        Json(StateResponse {
            state,
            error: None,
            warnings: vec![],
            stats: Default::default(),
        })
        .with_header(HEADER_QUERY_ID, id)
        .with_header(HEADER_QUERY_STATE, state.to_string())
    }
}

/// final is not ACKed by client, so client should not depend on the final response,
///
/// for server:
/// 1. when response with `next_uri` =  `.../final`, all states should already be delivered to the client the latest in this response.
/// 2. `/final` SHOULD response with nothing but `next_uri` = `null`, BUT to tolerant old clients, we still keep some fields.
///
/// for clients:
/// 1. check `next_uri` before refer to other fields of the response.
///
/// the client in sql logic tests should follow this.
#[poem::handler]
async fn query_final_handler(
    ctx: &HttpQueryContext,
    query_result_format: QueryResultFormat,
    Path(query_id): Path<String>,
) -> PoemResult<impl IntoResponse> {
    ctx.check_node_id(&query_id)?;
    let root = get_http_tracing_span("http::query_final_handler", ctx, &query_id);
    let _t = SlowRequestLogTracker::new(ctx);
    async {
        info!(
            "Query {} received final request at {}, completing query execution",
            query_id,
            make_final_uri(&query_id)
        );
        let http_query_manager = HttpQueryManager::instance();
        match http_query_manager
            .close_query(&query_id, CloseReason::Finalized, Some(ctx))
            .await?
        {
            Some(query) => {
                let mut response = query.get_response_state_only();
                let encoding = ResponseEncoding {
                    format: query_result_format,
                    arrow_result_version: require_negotiated_arrow_result_version(
                        &query_id,
                        query_result_format,
                        response.state.arrow_result_version,
                    )
                    .map_err(HttpErrorCode::bad_request)?,
                    arrow_features: response.state.arrow_features.clone(),
                };
                response.state.affect = None;
                Ok(QueryResponse::from_internal(
                    query_id, response, true, encoding,
                ))
            }
            None => Err(query_id_not_found(&query_id, &ctx.node_id)),
        }
    }
    .in_span(root)
    .await
}

// currently implementation only support kill http query
#[poem::handler]
async fn query_cancel_handler(
    ctx: &HttpQueryContext,
    Path(query_id): Path<String>,
) -> PoemResult<impl IntoResponse> {
    ctx.check_node_id(&query_id)?;
    let root = get_http_tracing_span("http::query_cancel_handler", ctx, &query_id);
    let _t = SlowRequestLogTracker::new(ctx);
    async {
        info!(
            "Query {} received cancel request at {}, terminating execution",
            query_id,
            make_kill_uri(&query_id)
        );
        let http_query_manager = HttpQueryManager::instance();
        match http_query_manager
            .close_query(&query_id, CloseReason::Canceled, Some(ctx))
            .await?
        {
            Some(_) => Ok(StatusCode::OK),
            None => Err(query_id_not_found(&query_id, &ctx.node_id)),
        }
    }
    .in_span(root)
    .await
}

#[poem::handler]
async fn query_state_handler(
    ctx: &HttpQueryContext,
    attempt: QueryAttempt,
    Path(query_id): Path<String>,
) -> PoemResult<Response> {
    attempt.log_read_retry("poll", &query_id, None);
    ctx.check_node_id(&query_id)?;
    let root = attempt.span("http::query_state_handler", ctx, &query_id);

    async {
        match ctx.get_query(&query_id)? {
            Some(query) => {
                query.check_owner(ctx)?;
                if let Some(reason) = query.check_closed() {
                    Ok(StateResponse::closed(&query_id, reason.reason).into_response())
                } else {
                    let response = query.get_response_state_only();
                    Ok(StateResponse::from_internal(query_id, response).into_response())
                }
            }
            None => Err(query_id_not_found(&query_id, &ctx.node_id)),
        }
    }
    .in_span(root)
    .await
}

#[poem::handler]
async fn query_page_handler(
    ctx: &HttpQueryContext,
    query_result_format: QueryResultFormat,
    attempt: QueryAttempt,
    Path((query_id, page_no)): Path<(String, usize)>,
) -> PoemResult<impl IntoResponse> {
    attempt.log_read_retry("fetch_page", &query_id, Some(page_no));
    ctx.check_node_id(&query_id)?;

    let Some(query) = ctx.get_query(&query_id)? else {
        return Err(query_id_not_found(&query_id, &ctx.node_id));
    };

    query.check_owner(ctx)?;
    query.check_client_session_id(&ctx.client_session_id)?;
    ctx.try_refresh_worksheet_session().await.ok();

    let query_mem_stat = query.query_mem_stat.clone();
    let query_io_stats = query.query_io_stats.clone();

    let query_page_handle = {
        let query_id = query_id.clone();
        async move {
            if let Some(st) = query.check_closed() {
                info!(
                    "/query/{}/page/{} - query is close (reason: {:?})",
                    query_id, page_no, st
                );
                Err(query_id_closed(&query_id, st.reason))
            } else {
                let reader = query.begin_read();
                let resp = query.get_response_page(page_no).await.map_err(|err| {
                    info!(
                        "/query/{}/page/{} - get response page error (reason: {})",
                        query_id,
                        page_no,
                        err.message()
                    );
                    poem::Error::from_string(format!("{}", err.message()), StatusCode::NOT_FOUND)
                })?;
                let encoding = ResponseEncoding {
                    format: query_result_format,
                    arrow_result_version: require_negotiated_arrow_result_version(
                        &query_id,
                        query_result_format,
                        resp.state.arrow_result_version,
                    )
                    .map_err(HttpErrorCode::bad_request)?,
                    arrow_features: resp.state.arrow_features.clone(),
                };
                reader.finish(resp.is_data_drained(), resp.has_active_cursor());
                Ok(QueryResponse::from_internal(
                    query_id, resp, false, encoding,
                ))
            }
        }
    };

    let query_page_handle = {
        let root = attempt.span("http::query_page_handler", ctx, &query_id);
        let _t = SlowRequestLogTracker::new(ctx);
        query_page_handle.in_span(root)
    };

    let query_page_handle = {
        let mut tracking_payload = ThreadTracker::new_tracking_payload();
        tracking_payload.mem_stat = query_mem_stat;
        tracking_payload.query_id = Some(query_id.clone());
        tracking_payload.io_stats = Some(query_io_stats);

        tracking_payload.tracking(query_page_handle)
    };

    query_page_handle.await
}

async fn get_initial_query_response(
    ctx: &HttpQueryContext,
    query: &Arc<HttpQuery>,
    page_manager: OwnedMutexGuard<PageManager>,
    sql: &str,
) -> PoemResult<HttpQueryResponseInternal> {
    match query.get_initial_response(page_manager).await {
        Ok(response) => Ok(response),
        Err(err) => {
            // Bind cleanup to the query we just registered, not a replacement
            // that may have reused its ID while the page read was pending.
            let mut close_ctx = ctx.clone();
            close_ctx.authenticated_query = Some(query.clone());
            if let Err(close_err) = HttpQueryManager::instance()
                .close_query(&query.id, CloseReason::Canceled, Some(&close_ctx))
                .await
            {
                warn!(
                    "Failed to close query {} after initial page error: {close_err}",
                    query.id
                );
            }
            let err = err.display_with_sql(sql);
            Err(poem::Error::from_string(
                err.message(),
                StatusCode::NOT_FOUND,
            ))
        }
    }
}

/// Logs an error of `sql`, which is returned to its client as is. The
/// rendered excerpt and message may quote credentials of the SQL.
fn log_start_query_error(err: &ErrorCode, sql: &str) {
    let (_, secrets) = mask_raw_sql_with_secrets(sql);
    error!(
        "Failed to start SQL query, error: {}",
        secrets.scrub(&format!("{err:?}"))
    );
}

#[poem::handler]
#[async_backtrace::framed]
pub(crate) async fn query_handler(
    ctx: &HttpQueryContext,
    query_result_format: QueryResultFormat,
    attempt: QueryAttempt,
    Json(mut req): Json<HttpQueryRequest>,
) -> PoemResult<impl IntoResponse> {
    check_attempt_query_id(
        attempt.0,
        ctx.is_query_id_from_client.then_some(&ctx.query_id),
    )
    .map_err(HttpErrorCode::bad_request)?;
    let session = ctx.session.clone();
    let query_handle = async {
        let agent_info = ctx
            .user_agent
            .as_ref()
            .map(|s| format!("(from {s})"))
            .unwrap_or("".to_string());

        let client_session_id_info = ctx
            .client_session_id
            .as_ref()
            .map(|s| format!("(client_session_id={s})"))
            .unwrap_or("".to_string());
        info!(query_id = ctx.query_id, attempt:? = attempt.0;
            "New query request{}{}", agent_info, client_session_id_info);

        let http_query_manager = HttpQueryManager::instance();
        let mut reservation = match http_query_manager
            .reserve_query(&ctx.query_id, QueryOwner::of(ctx))
        {
            QueryStart::Reserved(reservation) => reservation,
            QueryStart::Existing(query) => {
                return recover_submitted_query(ctx, query_result_format, attempt, &query).await;
            }
            QueryStart::Preparing(owner) => {
                // As for a registered query in `recover_submitted_query`.
                owner.check(ctx, attempt.0.is_some())?;
                return Ok(submission_outcome_unknown(
                    ctx,
                    attempt,
                    "initial response is still pending",
                ));
            }
        };
        // A retry that finds no retained submission runs only a statement
        // without side effects: the original may have run elsewhere.
        let require_read_only = attempt.is_retry();
        // Refuse before `try_create` takes the stored transaction, so the
        // session can continue it with its next statement.
        if require_read_only
            && req
                .session
                .as_ref()
                .is_some_and(|s| s.txn_state == Some(TxnState::Active))
        {
            return Ok(submission_outcome_unknown(
                ctx,
                attempt,
                "no retained submission in an active transaction",
            ));
        }
        // Restoring such a session drops its temporary tables, which a refusal must keep.
        if require_read_only && ctx.resets_worksheet_session(&req.session) {
            return Ok(submission_outcome_unknown(
                ctx,
                attempt,
                "no retained submission, and restoring the session would reset it",
            ));
        }
        let sql = req.sql.clone();

        let arrow_result_version =
            negotiate_arrow_result_version(&req, query_result_format, ctx.user_agent.as_deref())
                .map_err(HttpErrorCode::bad_request)?;
        let arrow_features = negotiate_arrow_features(&req, arrow_result_version);

        match HttpQuery::try_create(ctx, &req, arrow_result_version, arrow_features.clone()).await {
            // The original may have run: a failure to restore its session says nothing about it.
            Err(err) if require_read_only => {
                // The message may quote SQL.
                info!(query_id = ctx.query_id;
                    "Cannot restore the session of a retried submission: {} ({})", err.name(), err.code());
                Ok(submission_outcome_unknown(
                    ctx,
                    attempt,
                    "no retained submission, and the session cannot be restored",
                ))
            }
            Err(err) => {
                let err = err.display_with_sql(&sql);
                log_start_query_error(&err, &sql);
                ctx.set_fail();
                Ok(req.fail_to_start_sql(err).into_response())
            }
            Ok(query) => {
                if require_read_only {
                    // Decided before the query starts, so the response is 409 or the query runs.
                    let query_ctx = query
                        .starting_context()
                        .map_err(HttpErrorCode::server_error)?;
                    if let Err(refusal) =
                        check_replay_safe(&query_ctx, &sql, req.params.as_ref()).await
                    {
                        return Ok(replay_refused(ctx, attempt, refusal));
                    }
                    // In case the binder still finds SQL to run.
                    query_ctx.forbid_nested_execution();
                }
                let query = match reservation.start(
                    query,
                    sql.clone(),
                    req.params.take(),
                    require_read_only,
                ) {
                    Ok(started) => started,
                    Err(err) => {
                        let err = err.display_with_sql(&sql);
                        log_start_query_error(&err, &sql);
                        ctx.set_fail();
                        return Ok(req.fail_to_start_sql(err).into_response());
                    }
                };
                let (query, page_manager) = query;
                let reader = query.begin_read();
                let resp = get_initial_query_response(ctx, &query, page_manager, &sql).await?;
                if is_outcome_unknown(&resp) {
                    // Refused by `check_replay_safe_plan` after the syntax check passed.
                    // Retained, so later retries are refused too, but expires as a finished query.
                    reader.finish(true, false);
                    return Ok(submission_outcome_unknown(
                        ctx,
                        attempt,
                        "no retained submission, and the statement is not replay safe",
                    ));
                }
                if matches!(resp.state.state, ExecuteStateKind::Failed) {
                    ctx.set_fail();
                }

                let (rows, next_page) = match &resp.data {
                    None => (0, None),
                    Some(p) => (p.page.data.num_rows(), p.next_page_no),
                };
                // The SQL is logged by `Creating new query` of the same query_id.
                info!(
                    "Initial response for query_id={}, state={:?}, rows={}, next_page={:?}",
                    query.id, resp.state.state, rows, next_page
                );
                reader.finish(resp.is_data_drained(), resp.has_active_cursor());
                Ok(QueryResponse::from_internal(
                    query.id.to_string(),
                    resp,
                    false,
                    ResponseEncoding {
                        format: query_result_format,
                        arrow_result_version,
                        arrow_features,
                    },
                )
                .into_response())
            }
        }
    };

    let query_handle = {
        let root = attempt.span("http::query_handler", ctx, &ctx.query_id);
        let _t = SlowRequestLogTracker::new(ctx);
        query_handle.in_span(root)
    };

    let query_handle = {
        let mut tracking_workload_group = None;
        let mut parent_mem_stat = ParentMemStat::StaticRef(&GLOBAL_MEM_STAT);

        if let Some(workload_id) = session.get_current_workload_group() {
            let mgr = GlobalInstance::get::<Arc<WorkloadGroupResourceManager>>();

            let workload_group = match mgr.get_workload(&workload_id).await {
                Ok(workload_group) => workload_group,
                Err(error) => {
                    return Ok(HttpErrorCode::error_code(error).as_response());
                }
            };

            log::info!(
                "[Workload-Group] attach workload group {}({}) for query {}, quotas: {:?}",
                workload_group.meta.name,
                workload_group.meta.id,
                ctx.query_id,
                workload_group.meta.quotas
            );

            parent_mem_stat = ParentMemStat::Normal(workload_group.mem_stat.clone());
            tracking_workload_group = Some(workload_group);
        } else if let Ok(user) = session.get_current_user() {
            log::info!(
                "[Workload-Group] The user {} does not have a workload group.",
                user.name
            );
        } else {
            log::info!(
                "[Workload-Group] The query {:?} does not have a workload group.",
                session.get_current_query_id()
            );
        }

        let name = Some(ctx.query_id.clone());
        let query_mem_stat = MemStat::create_child(name, 0, parent_mem_stat);
        let mut tracking_payload = ThreadTracker::new_tracking_payload();
        tracking_payload.query_id = Some(ctx.query_id.clone());
        tracking_payload.io_stats = Some(std::sync::Arc::new(
            databend_common_base::runtime::IoStats::default(),
        ));
        tracking_payload.mem_stat = Some(query_mem_stat);
        tracking_payload.workload_group_resource = tracking_workload_group;

        tracking_payload.tracking(query_handle)
    };

    query_handle.await
}

async fn recover_submitted_query(
    ctx: &HttpQueryContext,
    format: QueryResultFormat,
    attempt: QueryAttempt,
    query: &Arc<HttpQuery>,
) -> PoemResult<Response> {
    query.check_owner(ctx)?;
    if attempt.0.is_some() {
        query.check_client_session_id(&ctx.client_session_id)?;
    }
    // A legacy duplicate reads page 0 as before; only a marked one needs the original.
    if attempt.0.is_some() && query.check_closed().is_some() {
        return Ok(submission_outcome_unknown(
            ctx,
            attempt,
            "original query is closed",
        ));
    }

    let response = if attempt.0.is_some() {
        // Reading page 0 again may wait for data as long as a page request,
        // and is kept from expiring the same way.
        let reader = query.begin_read();
        let response = query.recover_initial_response().await;
        if let Ok(resp) = &response {
            reader.finish(resp.is_data_drained(), resp.has_active_cursor());
        }
        response
    } else {
        let reader = query.begin_read();
        let response = query.get_response_page(0).await;
        if let Ok(resp) = &response {
            reader.finish(resp.is_data_drained(), resp.has_active_cursor());
        }
        response
    };
    let resp = match response {
        Ok(resp) => resp,
        Err(_) if attempt.0.is_some() => {
            return Ok(submission_outcome_unknown(
                ctx,
                attempt,
                "initial response is unavailable",
            ));
        }
        Err(err) => {
            return Err(PoemError::from_string(err.message(), StatusCode::NOT_FOUND));
        }
    };
    // An earlier retry was registered but refused to run the statement.
    if attempt.0.is_some() && is_outcome_unknown(&resp) {
        return Ok(submission_outcome_unknown(
            ctx,
            attempt,
            "no retained submission, and the statement is not replay safe",
        ));
    }
    // As the original response was encoded, even if the query failed to start
    // and so reports no response settings. A JSON submission cannot switch to Arrow.
    let (arrow_result_version, arrow_features) = query.submission_arrow_encoding();
    let encoding = ResponseEncoding {
        format,
        arrow_result_version: require_negotiated_arrow_result_version(
            &ctx.query_id,
            format,
            arrow_result_version,
        )
        .map_err(HttpErrorCode::bad_request)?,
        arrow_features,
    };
    info!(query_id = ctx.query_id, attempt:? = attempt.0, state:? = resp.state.state;
        "Recovered existing query submission");
    Ok(QueryResponse::from_internal(
        ctx.query_id.clone(),
        resp,
        false,
        encoding,
    ))
}

/// The initial response of a retry that was refused by `check_replay_safe_plan`.
fn is_outcome_unknown(resp: &HttpQueryResponseInternal) -> bool {
    resp.state
        .error
        .as_ref()
        .is_some_and(|err| err.code() == ErrorCode::QUERY_SUBMISSION_OUTCOME_UNKNOWN)
}

fn replay_refused(
    ctx: &HttpQueryContext,
    attempt: QueryAttempt,
    refusal: ReplayRefusal,
) -> Response {
    match refusal {
        ReplayRefusal::Statement(reason) => submission_outcome_unknown(
            ctx,
            attempt,
            &format!("no retained submission, and the statement is not replay safe: {reason}"),
        ),
        // The check ran before privileges were checked: keep what it found from the client.
        ReplayRefusal::Hidden(detail) => {
            info!(query_id = ctx.query_id; "Retried submission is not replayed: {detail}");
            submission_outcome_unknown(
                ctx,
                attempt,
                "no retained submission, and the statement cannot be shown to be replay safe",
            )
        }
    }
}

fn submission_outcome_unknown(
    ctx: &HttpQueryContext,
    attempt: QueryAttempt,
    reason: &str,
) -> Response {
    info!(query_id = ctx.query_id, node_id = ctx.node_id, attempt:? = attempt.0;
        "Query submission outcome unknown: {reason}");
    outcome_unknown_response(ErrorCode::QuerySubmissionOutcomeUnknown(format!(
        "Query submission outcome unknown: {reason}"
    )))
}

/// The response to a submission whose earlier sends may have run, counted
/// like the errors of other responses.
pub(crate) fn outcome_unknown_response(err: ErrorCode) -> Response {
    metrics_incr_http_response_errors_count(err.name(), err.code());
    // Return the actual error code rather than letting json_response flatten it to the HTTP status.
    HttpErrorCode::new(err, StatusCode::CONFLICT).as_response()
}

#[derive(Deserialize, Serialize, Debug)]
struct HeartBeatRequest {
    node_to_queries: HashMap<String, Vec<String>>,
}

#[derive(Deserialize, Serialize)]
struct HeartBeatResponse {
    queries_to_remove: Vec<String>,
}

/// Keeps temporary tables and query results from timing out.
#[poem::handler]
#[async_backtrace::framed]
pub async fn heartbeat_handler(
    ctx: &HttpQueryContext,
    req: &Request,
    Json(body): Json<HeartBeatRequest>,
) -> poem::error::Result<impl IntoResponse> {
    let local_id = GlobalConfig::instance().query.node_id.clone();
    let queries = &body.node_to_queries.values().flatten().join(",");
    info!(
        "Received heartbeat, session={:?}, queries={}",
        ctx.client_session_id, queries
    );
    let mut queries_to_remove = vec![];
    let mut nodes_to_forwards = vec![];
    for (node_id, queries) in body.node_to_queries {
        if node_id == local_id {
            queries_to_remove.extend(HttpQueryManager::instance().on_heartbeat(queries, ctx));
        } else if let Some(node) = ClusterDiscovery::instance()
            .find_node_by_id(&node_id)
            .await
            .map_err(HttpErrorCode::server_error)?
        {
            let mut node_to_queries = HashMap::new();
            node_to_queries.insert(node_id.to_string(), queries);
            let body = HeartBeatRequest { node_to_queries };
            let body = serde_json::to_vec(&body).unwrap();
            nodes_to_forwards.push((node, body));
        } else {
            queries_to_remove.extend(queries)
        }
    }

    let num_task = nodes_to_forwards.len();
    if num_task > 0 {
        let mut tasks = Vec::with_capacity(num_task);
        let uri = req.uri().to_string();
        let method = req.method();
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        let agent = format!("databend-query/{}", ctx.version.semantic);
        headers.insert(
            http::header::USER_AGENT,
            HeaderValue::from_str(&agent).unwrap(),
        );
        headers.insert(
            http::header::AUTHORIZATION,
            req.headers()
                .get(http::header::AUTHORIZATION)
                .expect("heartbeat request should contain auth header")
                .to_owned(),
        );
        // Peer nodes authenticate the request again and resolve the same session.
        for name in [
            HEADER_AUTH_METHOD,
            HEADER_TENANT,
            HEADER_CLIENT_CAPABILITIES,
            HEADER_SESSION,
            HEADER_SESSION_ID,
            "cookie",
            "user-agent",
        ] {
            if let Some(value) = req.headers().get(name) {
                headers.insert(name, value.clone());
            }
        }
        // Reuse the IP that ingress authentication selected, including when
        // it came from the socket rather than a proxy header.
        if let Some(client_host) = &ctx.client_host {
            headers.insert(
                "x-real-ip",
                HeaderValue::from_str(client_host).map_err(poem::error::BadRequest)?,
            );
        }
        for (node, body) in nodes_to_forwards {
            let uri = uri.clone();
            let method = method.clone();
            let headers = headers.clone();

            tasks.push(async move {
                match forward_request_with_body(node, &uri, body, method, headers).await {
                    Ok(mut resp) => {
                        if resp.status() == StatusCode::OK {
                            Some(
                                resp.take_body()
                                    .into_json::<HeartBeatResponse>()
                                    .await
                                    .unwrap(),
                            )
                        } else {
                            warn!("Heartbeat forward failed: {:?}", resp);
                            None
                        }
                    }
                    Err(e) => {
                        warn!("Heartbeat forward error: {:?}", e);
                        None
                    }
                }
            });
        }
        let settings = ctx.session.get_settings();
        let num_threads = num_task.max(
            settings
                .get_max_threads()
                .map_err(HttpErrorCode::server_error)? as usize,
        );
        let responses = execute_futures_in_parallel(
            tasks,
            num_threads,
            num_threads * 2,
            "forward_heartbeat".to_owned(),
        )
        .await
        .map_err(HttpErrorCode::server_error)?;
        for response in responses.into_iter().flatten() {
            queries_to_remove.extend(response.queries_to_remove);
        }
    }

    Ok(Json(HeartBeatResponse { queries_to_remove }).into_response())
}

pub fn query_route() -> Route {
    // Note: endpoints except /v1/query may change without notice, use uris in response instead
    let rules = [
        ("/query", post(query_handler), EndpointKind::StartQuery),
        (
            "/query/:id",
            get(query_state_handler),
            EndpointKind::PollQuery,
        ),
        (
            "/query/:id/page/:page_no",
            get(query_page_handler),
            EndpointKind::PollQuery,
        ),
        (
            "/query/:id/kill",
            get(query_cancel_handler).post(query_cancel_handler),
            EndpointKind::PollQuery,
        ),
        (
            "/query/:id/final",
            get(query_final_handler).post(query_final_handler),
            EndpointKind::PollQuery,
        ),
        ("/session/login", post(login_handler), EndpointKind::Login),
        (
            "/session/logout",
            post(logout_handler),
            EndpointKind::Logout,
        ),
        (
            "/session/heartbeat",
            post(heartbeat_handler),
            EndpointKind::HeartBeat,
        ),
        ("/verify", post(verify_handler), EndpointKind::Verify),
        (
            "/upload_to_stage",
            put(upload_to_stage),
            EndpointKind::UploadToStage,
        ),
        (
            "/discovery_nodes",
            get(discovery_nodes),
            EndpointKind::SystemInfo,
        ),
        (
            "/catalog/databases",
            get(list_databases_handler),
            EndpointKind::Catalog,
        ),
        (
            "/catalog/databases/:database/tables",
            get(list_database_tables_handler),
            EndpointKind::Catalog,
        ),
        (
            "/catalog/databases/:database/tables/:table",
            get(get_database_table_handler),
            EndpointKind::Catalog,
        ),
        (
            "/catalog/databases/:database/tables/:table/fields",
            get(list_database_table_fields_handler),
            EndpointKind::Catalog,
        ),
        (
            "/catalog/databases/:database/streams",
            get(list_database_streams_handler),
            EndpointKind::Catalog,
        ),
        (
            "/catalog/search/tables",
            post(search_tables_handler),
            EndpointKind::Catalog,
        ),
        (
            "/catalog/search/databases",
            post(search_databases_handler),
            EndpointKind::Catalog,
        ),
        (
            "/catalog/stats",
            get(catalog_stats_handler),
            EndpointKind::Catalog,
        ),
        (
            "/users",
            get(list_users_handler).post(create_user_handler),
            EndpointKind::Metadata,
        ),
        (
            "/streaming_load",
            put(streaming_load_handler),
            EndpointKind::StreamingLoad,
        ),
        ("/roles", get(list_roles_handler), EndpointKind::Metadata),
    ];

    let mut route = Route::new();
    for (path, endpoint, kind) in rules.into_iter() {
        route = route.at(
            path,
            endpoint
                .with(MetricsMiddleware::new(path))
                .with(HTTPSessionMiddleware::create(HttpHandlerKind::Query, kind))
                .with(CookieJarManager::new()),
        );
    }

    route
}

fn query_id_closed(query_id: &str, closed_reason: CloseReason) -> PoemError {
    PoemError::from_string(
        format!("Query {query_id} is closed for {}", closed_reason),
        StatusCode::BAD_REQUEST,
    )
}

fn query_id_not_found(query_id: &str, node_id: &str) -> PoemError {
    PoemError::from_string(
        format!("Query ID {query_id} not found on node {node_id}"),
        StatusCode::NOT_FOUND,
    )
}

fn query_id_to_trace_id(query_id: &str) -> TraceId {
    let uuid = Uuid::parse_str(query_id).unwrap_or_else(|_| Uuid::now_v7());
    TraceId(uuid.as_u128())
}

/// The HTTP query endpoints are expected to be responses within 60 seconds.
/// If it exceeds far from 60 seconds, there might be something wrong, we should
/// log it.
pub(crate) struct SlowRequestLogTracker {
    started_at: std::time::Instant,
    method: String,
    uri: String,
}

impl SlowRequestLogTracker {
    pub(crate) fn new(ctx: &HttpQueryContext) -> Self {
        Self {
            started_at: std::time::Instant::now(),
            method: ctx.http_method.clone(),
            uri: ctx.uri.clone(),
        }
    }
}

impl Drop for SlowRequestLogTracker {
    fn drop(&mut self) {
        drop_guard(move || {
            let elapsed = self.started_at.elapsed();
            if elapsed.as_secs_f64() > 60.0 {
                warn!(
                    "Slow request detected on {} {}, elapsed time: {:.2}s",
                    self.method,
                    self.uri,
                    elapsed.as_secs_f64()
                );
            }
        })
    }
}

// get_http_tracing_span always return a valid span for tracing
// it will try to decode w3 traceparent and if empty or failed, it will create a new root span and throw a warning
pub(crate) fn get_http_tracing_span(
    name: &'static str,
    ctx: &HttpQueryContext,
    query_id: &str,
) -> Span {
    if let Some(parent) = ctx.trace_parent.as_ref() {
        let trace = parent.as_str();
        match SpanContext::decode_w3c_traceparent(trace) {
            Some(span_context) => {
                return Span::root(name, span_context)
                    .with_properties(|| ctx.to_fastrace_properties());
            }
            None => {
                warn!("Failed to decode trace parent: {}", trace);
            }
        }
    }

    let trace_id = query_id_to_trace_id(query_id);
    Span::root(name, SpanContext::new(trace_id, SpanId(rand::random())))
        .with_properties(|| ctx.to_fastrace_properties())
}

#[derive(Clone, Copy)]
struct QueryAttempt(Option<u32>);

impl QueryAttempt {
    fn span(self, name: &'static str, ctx: &HttpQueryContext, query_id: &str) -> Span {
        let span = get_http_tracing_span(name, ctx, query_id);
        if let Some(attempt) = self.0 {
            span.add_property(|| ("query_attempt", attempt.to_string()));
        }
        span
    }

    fn is_retry(self) -> bool {
        self.0.is_some_and(|n| n > 0)
    }

    fn log_read_retry(self, phase: &str, query_id: &str, page_no: Option<usize>) {
        if let Some(attempt) = self.0.filter(|&n| n > 0) {
            info!(query_id, phase, page_no:?, attempt; "Retrying query result request");
        }
    }
}

impl<'a> FromRequest<'a> for QueryAttempt {
    async fn from_request(req: &'a Request, _body: &mut RequestBody) -> PoemResult<Self> {
        match parse_query_attempt(req.headers()) {
            Ok(attempt) => Ok(Self(attempt)),
            Err(err) if req.method() == Method::POST => Err(HttpErrorCode::bad_request(err).into()),
            // On result GETs this header is telemetry only.
            Err(_) => Ok(Self(None)),
        }
    }
}

/// `X-DATABEND-QUERY-ATTEMPT`: absent, or a single unsigned 32-bit decimal integer.
fn parse_query_attempt(headers: &HeaderMap) -> Result<Option<u32>, ErrorCode> {
    let mut values = headers.get_all(HEADER_QUERY_ATTEMPT).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    value
        .to_str()
        .ok()
        .filter(|value| !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|value| value.parse().ok())
        .filter(|_| values.next().is_none())
        .map(Some)
        .ok_or_else(|| {
            ErrorCode::BadArguments(format!(
                "{HEADER_QUERY_ATTEMPT} must be a single unsigned 32-bit decimal integer"
            ))
        })
}

/// An attempt requires the stable query ID the client sent.
fn check_attempt_query_id(
    attempt: Option<u32>,
    client_query_id: Option<&String>,
) -> Result<(), ErrorCode> {
    if attempt.is_some() && client_query_id.is_none_or(|id| id.is_empty()) {
        return Err(ErrorCode::BadArguments(format!(
            "{HEADER_QUERY_ATTEMPT} requires a non-empty {HEADER_QUERY_ID}"
        )));
    }
    Ok(())
}

/// The attempt of a `POST /v1/query`, validated as `query_handler` does, for
/// a path that answers before it, such as a lost sticky node.
pub(crate) fn submission_attempt(
    headers: &HeaderMap,
    client_query_id: Option<&String>,
) -> Result<Option<u32>, ErrorCode> {
    let attempt = parse_query_attempt(headers)?;
    check_attempt_query_id(attempt, client_query_id)?;
    Ok(attempt)
}

#[derive(Debug, Clone, Copy)]
enum QueryResultFormat {
    Json,
    Arrow,
}

impl Header for QueryResultFormat {
    fn name() -> &'static http::HeaderName {
        &http::header::ACCEPT
    }

    fn decode<'i, I>(values: &mut I) -> Result<Self, headers::Error>
    where
        Self: Sized,
        I: Iterator<Item = &'i HeaderValue>,
    {
        if let Some(v) = values.next() {
            match v.to_str() {
                Ok(s) if s == QueryResultFormat::Arrow.content_type() => {
                    return Ok(QueryResultFormat::Arrow);
                }
                Err(_) => return Err(headers::Error::invalid()),
                _ => {}
            };
        }
        Ok(QueryResultFormat::Json)
    }

    fn encode<E: Extend<HeaderValue>>(&self, values: &mut E) {
        values.extend([HeaderValue::from_static(self.content_type())]);
    }
}

impl QueryResultFormat {
    pub const fn content_type(&self) -> &'static str {
        match self {
            QueryResultFormat::Json => "application/json",
            QueryResultFormat::Arrow => "application/vnd.apache.arrow.stream",
        }
    }
}

impl<'a> FromRequest<'a> for QueryResultFormat {
    async fn from_request(req: &'a Request, _body: &mut RequestBody) -> Result<Self, PoemError> {
        Ok(req
            .headers()
            .typed_get::<Self>()
            .unwrap_or(QueryResultFormat::Json))
    }
}

#[cfg(test)]
mod tests {
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;
    use databend_common_expression::DataField;
    use databend_common_expression::types::DataType;
    use databend_common_meta_store::LocalMetaService;
    use databend_meta_runtime::DatabendRuntime;
    use jwt_simple::prelude::Claims;
    use jwt_simple::prelude::Duration;
    use jwt_simple::prelude::ECDSAP256KeyPairLike;
    use jwt_simple::prelude::ES256KeyPair;
    use parking_lot::Mutex;
    use poem::Endpoint;
    use serde_json::json;
    use wiremock::Mock;
    use wiremock::MockServer;
    use wiremock::ResponseTemplate;
    use wiremock::matchers::body_json;
    use wiremock::matchers::header;
    use wiremock::matchers::method;
    use wiremock::matchers::path;

    use super::*;
    use crate::servers::http::v1::query::HttpQueryRequest;
    use crate::test_kits::ConfigBuilder;
    use crate::test_kits::TestFixture;

    #[tokio::test(flavor = "current_thread")]
    async fn test_heartbeat_forwards_auth_method_and_client_ip() -> anyhow::Result<()> {
        let meta = LocalMetaService::new_testing::<DatabendRuntime>("heartbeat").await?;
        let mut config = ConfigBuilder::create().build();
        config.meta.endpoints = meta.get_cached_endpoints().await?;
        let fixture = TestFixture::setup_with_config(&config).await?;
        let server = MockServer::start().await;
        let mut peer = config.clone();
        peer.query.node_id = "heartbeat-peer".to_string();
        peer.query.common.flight_api_address = "127.0.0.1:9091".to_string();
        peer.query.common.http_handler_port = server.address().port();
        let version = GlobalConfig::version();
        let meta_store = ClusterDiscovery::create_meta_client(&peer, version).await?;
        let discovery = ClusterDiscovery::try_create(&peer, version, meta_store).await?;
        discovery.register_to_metastore(&peer).await?;

        let key_pair = ES256KeyPair::generate();
        let public_key = STANDARD.encode(key_pair.public_key().to_der()?);
        fixture
            .execute_command(
                "CREATE NETWORK POLICY heartbeat_policy ALLOWED_IP_LIST=('192.0.2.1/32')",
            )
            .await?;
        fixture
            .execute_command(&format!("CREATE USER heartbeat_user IDENTIFIED WITH key_pair BY '{public_key}' WITH SET NETWORK POLICY='heartbeat_policy'"))
            .await?;
        let token =
            key_pair.sign(Claims::create(Duration::from_mins(5)).with_subject("heartbeat_user"))?;
        let authorization = format!("Bearer {token}");
        let body =
            json!({"node_to_queries": {"heartbeat-peer": ["active-query", "finished-query"]}});
        Mock::given(method("POST"))
            .and(path("/v1/session/heartbeat"))
            .and(header(http::header::AUTHORIZATION, authorization.as_str()))
            .and(header(HEADER_AUTH_METHOD, "keypair"))
            .and(header("x-real-ip", "192.0.2.1"))
            .and(body_json(&body))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"queries_to_remove": ["finished-query"]})),
            )
            .mount(&server)
            .await;

        let ep = Route::new().nest("/v1", query_route());
        let response = ep
            .call(
                Request::builder()
                    .method(http::Method::POST)
                    .uri("/v1/session/heartbeat".parse()?)
                    .content_type("application/json")
                    .header(http::header::AUTHORIZATION, authorization)
                    .header(HEADER_AUTH_METHOD, "keypair")
                    .header("x-forwarded-for", "192.0.2.1, 198.51.100.1")
                    .header("cf-connecting-ip", "198.51.100.2")
                    .body(serde_json::to_vec(&body)?),
            )
            .await?;
        assert_eq!(response.status(), StatusCode::OK);
        let response: HeartBeatResponse = response.into_body().into_json().await?;
        assert_eq!(response.queries_to_remove, ["finished-query"]);
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_query_attempt_does_not_start_while_reserved() -> anyhow::Result<()> {
        let _fixture = TestFixture::setup().await?;
        let ep = Route::new().nest("/v1", query_route());
        let manager = HttpQueryManager::instance();
        let query_id = "pending-submission-test";
        let reserve = |user_name: &str| {
            let owner = QueryOwner {
                tenant: GlobalConfig::instance().query.tenant_id.clone(),
                user_name: user_name.to_string(),
                client_session_id: None,
            };
            let QueryStart::Reserved(reservation) = manager.reserve_query(query_id, owner) else {
                panic!("initial reservation must succeed");
            };
            reservation
        };

        let submit = |attempt| {
            ep.call(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/query".parse().unwrap())
                    .header("authorization", "Basic cm9vdDo=")
                    .header("content-type", "application/json")
                    .header(HEADER_QUERY_ID, query_id)
                    .header(HEADER_QUERY_ATTEMPT, attempt)
                    .body(r#"{"sql":"SELECT 1"}"#),
            )
        };
        // Another user does not learn that the ID is in use.
        let reservation = reserve("other_user");
        let error = submit("1").await.err().unwrap();
        assert_eq!(error.status(), StatusCode::UNAUTHORIZED);
        drop(reservation);

        // Hold the same registry entry that the first handler owns across try_create.
        let reservation = reserve("root");
        for attempt in ["0", "1"] {
            let response = submit(attempt).await?;
            assert_eq!(response.status(), StatusCode::CONFLICT);
            assert!(manager.get_query(query_id).is_none());
            assert_eq!(manager.status().0, 0);
        }
        // Cancellation before spawn releases the reservation.
        drop(reservation);
        assert_eq!(submit("0").await?.status(), StatusCode::OK);
        assert_eq!(manager.status().0, 1);
        assert_eq!(submit("1").await?.status(), StatusCode::OK);
        assert_eq!(manager.status().0, 1);
        manager
            .close_query(query_id, CloseReason::Canceled, None)
            .await?;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_initial_page_error_closes_registered_query() -> anyhow::Result<()> {
        let _fixture = TestFixture::setup().await?;
        let captured = Arc::new(Mutex::new(None));
        let slot = captured.clone();
        let ep = Route::new().at(
            "/query",
            post(query_handler)
                .before(move |req: Request| {
                    *slot.lock() = req.extensions().get::<HttpQueryContext>().cloned();
                    async move { Ok(req) }
                })
                .with(HTTPSessionMiddleware::create(
                    HttpHandlerKind::Query,
                    EndpointKind::StartQuery,
                ))
                .with(CookieJarManager::new()),
        );
        let response = ep
            .call(
                Request::builder()
                    .method(http::Method::POST)
                    .uri("/query".parse()?)
                    .header("authorization", "Basic cm9vdDo=")
                    .header("content-type", "application/json")
                    .body(r#"{"sql":"SELECT number FROM numbers(3)","pagination":{"wait_time_secs":5,"max_rows_per_page":1}}"#),
            )
            .await?;
        assert_eq!(response.status(), StatusCode::OK);
        let ctx = captured.lock().take().unwrap();
        assert!(!ctx.is_query_id_from_client);
        assert!(ctx.authenticated_query.is_none());
        let manager = HttpQueryManager::instance();
        let query = manager.get_query(&ctx.query_id).unwrap();
        assert_eq!(manager.status().0, 1);
        assert!(query.check_closed().is_none());
        // Advance the real page manager so page 0 is no longer available.
        // This deterministically exercises the initial-read error cleanup
        // without a production failpoint or a mock page reader.
        query.get_response_page(1).await?;
        let error = get_initial_query_response(
            &ctx,
            &query,
            query.page_manager.clone().lock_owned().await,
            "SELECT number FROM numbers(3)",
        )
        .await
        .err()
        .unwrap();
        assert_eq!(error.status(), StatusCode::NOT_FOUND);
        assert!(error.to_string().contains("Invalid page number"));
        assert!(query.check_closed().is_some());
        assert_eq!(manager.status().0, 0);
        assert!(manager.status().1.is_some());
        let page = query.get_response_page(2).await?;
        assert_eq!(page.data.unwrap().page.data.num_rows(), 0);
        let response = ep
            .call(
                Request::builder()
                    .method(http::Method::POST)
                    .uri("/query".parse()?)
                    .header("authorization", "Basic cm9vdDo=")
                    .header("content-type", "application/json")
                    .body(r#"{"sql":"SELECT 1"}"#),
            )
            .await?;
        assert_eq!(response.status(), StatusCode::OK);
        let other_ctx = captured.lock().take().unwrap();
        let other = manager.get_query(&other_ctx.query_id).unwrap();
        assert_eq!(manager.status().0, 1);
        // Repeated cleanup must not decrement another query's active count.
        assert!(
            get_initial_query_response(
                &ctx,
                &query,
                query.page_manager.clone().lock_owned().await,
                "SELECT 1"
            )
            .await
            .is_err()
        );
        assert_eq!(manager.status().0, 1);
        assert!(other.check_closed().is_none());
        manager
            .close_query(&other.id, CloseReason::Canceled, None)
            .await?;
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_arrow_encoding_error_keeps_query_id() -> anyhow::Result<()> {
        let _fixture = TestFixture::setup().await?;
        let ep = Route::new().nest("/v1", query_route());
        let response = ep
            .call(
                Request::builder()
                    .method(poem::http::Method::POST)
                    .uri("/v1/query".parse()?)
                    .header("authorization", "Basic cm9vdDo=")
                    .header("content-type", "application/json")
                    .body(r#"{"sql":"SELECT 1","pagination":{"wait_time_secs":5}}"#),
            )
            .await?;
        assert_eq!(response.status(), StatusCode::OK);
        let body: serde_json::Value = response.into_body().into_json().await?;
        let id = body["id"].as_str().unwrap();
        let query = HttpQueryManager::instance().get_query(id).unwrap();
        let mut internal = query.get_response_page(0).await?;
        // A schema/column-count mismatch exercises the real Arrow encoder's
        // error path without adding a failpoint or mocking serialization.
        internal.state.schema = Arc::new(DataSchema::new(vec![
            DataField::new("first", DataType::Boolean),
            DataField::new("second", DataType::Boolean),
        ]));
        let response =
            QueryResponse::from_internal(id.to_string(), internal, false, ResponseEncoding {
                format: QueryResultFormat::Arrow,
                arrow_result_version: Some(SERVER_MAX_ARROW_RESULT_VERSION),
                arrow_features: None,
            });
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            response.headers().get(HEADER_QUERY_ID),
            Some(&HeaderValue::from_str(id)?)
        );
        let recovered_id = response.headers()[HEADER_QUERY_ID].to_str()?.to_string();
        let error = response.into_body().into_string().await?;
        assert!(error.contains("number of columns"), "{error}");
        // The client can use the ID from the error response to close the query.
        let response = ep
            .call(
                Request::builder()
                    .method(poem::http::Method::POST)
                    .uri(make_kill_uri(&recovered_id).parse()?)
                    .header("authorization", "Basic cm9vdDo=")
                    .finish(),
            )
            .await?;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(query.check_closed().is_some());
        Ok(())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_authenticated_query_rejects_reused_id() -> anyhow::Result<()> {
        async fn submit(ep: &Route, timeout_secs: u64) -> anyhow::Result<()> {
            let req = Request::builder()
                .method(poem::http::Method::POST)
                .uri("/v1/query".parse()?)
                .header("authorization", "Basic cm9vdDo=")
                .header("content-type", "application/json")
                .header("x-databend-query-id", "reused-identity-id")
                .body(serde_json::to_vec(&serde_json::json!({
                    "sql": "SELECT 1",
                    "pagination": {"wait_time_secs": 5},
                    "session": {"settings": {"http_handler_result_timeout_secs": timeout_secs.to_string()}}
                }))?);
            let response = ep.call(req).await?;
            assert_eq!(response.status(), StatusCode::OK);
            Ok(())
        }

        async fn capture_context() -> anyhow::Result<HttpQueryContext> {
            let captured = Arc::new(Mutex::new(None));
            let slot = captured.clone();
            let ep = Route::new().at(
                "/query/:id",
                poem::endpoint::make_sync(move |req| {
                    *slot.lock() = req.extensions().get::<HttpQueryContext>().cloned();
                    StatusCode::OK
                })
                .with(HTTPSessionMiddleware::create(
                    HttpHandlerKind::Query,
                    EndpointKind::PollQuery,
                ))
                .with(CookieJarManager::new()),
            );
            let req = Request::builder()
                .uri("/query/reused-identity-id".parse()?)
                .header("authorization", "Basic cm9vdDo=")
                .finish();
            let response = ep.call(req).await?;
            assert_eq!(response.status(), StatusCode::OK);
            let ctx = captured.lock().take().unwrap();
            Ok(ctx)
        }

        let _fixture = TestFixture::setup().await?;
        let ep = Route::new().nest("/v1", query_route());
        let missing_basic = capture_context().await?;
        assert!(missing_basic.authenticated_query.is_none());
        submit(&ep, 2).await?;
        let basic = capture_context().await?;
        assert!(basic.authorized_by_binding);
        let manager = HttpQueryManager::instance();
        let old_query = basic.get_query("reused-identity-id")?.unwrap();

        // Simulate query removal between authentication and handler execution.
        // The old Arc remains alive, but the same ID must not grant access to a
        // replacement with even the same owner and client session.
        manager
            .close_query(&old_query.id, CloseReason::Finalized, None)
            .await?;
        // Holding authenticated Arcs must not prevent the manager from removing
        // the old record. Wait for observed cleanup before reusing its ID.
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while manager.get_query(&old_query.id).is_some() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await?;
        submit(&ep, 60).await?;
        let current = HttpQueryManager::instance()
            .get_query(&old_query.id)
            .unwrap();
        assert!(!Arc::ptr_eq(&old_query, &current));

        // An old initial-page failure must not cancel a same-ID replacement.
        let error = get_initial_query_response(
            &basic,
            &old_query,
            old_query.page_manager.clone().lock_owned().await,
            "SELECT 1",
        )
        .await
        .err()
        .unwrap();
        assert_eq!(error.status(), StatusCode::NOT_FOUND);
        assert!(current.check_closed().is_none());
        assert_eq!(manager.status().0, 1);

        // Invoke the actual handlers with the contexts captured after middleware
        // authentication, rather than re-authenticating against the new object.
        let handlers = Route::new()
            .at("/query/:id", get(query_state_handler))
            .at("/query/:id/page/:page_no", get(query_page_handler))
            .at("/query/:id/final", get(query_final_handler))
            .at("/query/:id/kill", get(query_cancel_handler));
        for (ctx, expected) in [
            (&basic, StatusCode::UNAUTHORIZED),
            (&missing_basic, StatusCode::NOT_FOUND),
        ] {
            for suffix in ["", "/page/0", "/final", "/kill"] {
                let mut req = Request::builder()
                    .uri(format!("/query/{}{suffix}", old_query.id).parse()?)
                    .finish();
                req.extensions_mut().insert(ctx.clone());
                let response = handlers.call(req).await.err().unwrap();
                assert_eq!(response.status(), expected);
                assert!(current.check_closed().is_none());
            }
        }

        let fresh = capture_context().await?;
        let mut req = Request::builder()
            .uri(format!("/query/{}/final", old_query.id).parse()?)
            .finish();
        req.extensions_mut().insert(fresh);
        assert_eq!(handlers.call(req).await?.status(), StatusCode::OK);
        Ok(())
    }

    fn dummy_request(arrow_features: Option<ArrowFeatures>) -> HttpQueryRequest {
        HttpQueryRequest {
            session_id: None,
            session: None,
            sql: "select 1".to_string(),
            pagination: Default::default(),
            string_fields: true,
            stage_attachment: None,
            params: None,
            arrow_result_version_max: None,
            arrow_features,
        }
    }

    #[test]
    fn test_negotiate_arrow_features_preserves_explicit_decimal64_disable() {
        let features = negotiate_arrow_features(
            &dummy_request(Some(ArrowFeatures {
                decimal64: Some(false),
            })),
            Some(ARROW_FEATURE_NEGOTIATION_VERSION),
        );
        assert_eq!(
            features,
            Some(ArrowFeatures {
                decimal64: Some(false),
            })
        );
    }

    #[test]
    fn test_visible_arrow_features_hides_disabled_entries() {
        let encoding = ResponseEncoding {
            format: QueryResultFormat::Arrow,
            arrow_result_version: Some(ARROW_FEATURE_NEGOTIATION_VERSION),
            arrow_features: Some(ArrowFeatures {
                decimal64: Some(false),
            }),
        };
        assert_eq!(visible_arrow_features(&encoding), None);
    }
}
