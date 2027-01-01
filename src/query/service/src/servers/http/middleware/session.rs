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

// Logs from this module will show up as "[HTTP-SESSION] ...".
databend_common_tracing::register_module_tag!("[HTTP-SESSION]");

use std::collections::HashMap;
use std::sync::Arc;

use databend_common_base::base::GlobalInstance;
use databend_common_base::headers::HEADER_AUTH_METHOD;
use databend_common_base::headers::HEADER_CLIENT_CAPABILITIES;
use databend_common_base::headers::HEADER_NODE_ID;
use databend_common_base::headers::HEADER_QUERY_CONTEXT;
use databend_common_base::headers::HEADER_QUERY_ID;
use databend_common_base::headers::HEADER_STICKY;
use databend_common_base::headers::HEADER_TASK_OWNER_ROLE;
use databend_common_base::headers::HEADER_TENANT;
use databend_common_base::headers::HEADER_VERSION;
use databend_common_base::headers::HEADER_WAREHOUSE;
use databend_common_base::runtime::ThreadTracker;
use databend_common_catalog::session_type::SessionType;
use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::tenant::Tenant;
use databend_common_metrics::http::metrics_incr_http_response_errors_count;
use databend_meta_client::types::NodeInfo;
use fastrace::func_name;
use headers::authorization::Basic;
use headers::authorization::Bearer;
use headers::authorization::Credentials;
use http::HeaderMap;
use http::HeaderValue;
use http::Method;
use http::StatusCode;
use http::header::AUTHORIZATION;
use log::error;
use log::info;
use log::warn;
use opentelemetry::baggage::BaggageExt;
use opentelemetry::propagation::Extractor;
use opentelemetry::propagation::TextMapPropagator;
use opentelemetry_sdk::propagation::BaggagePropagator;
use poem::Addr;
use poem::Endpoint;
use poem::Error;
use poem::IntoResponse;
use poem::Middleware;
use poem::Request;
use poem::Response;
use poem::error::ResponseError;
use poem::error::Result as PoemResult;
use poem::web::Json;
use serde::Deserialize;
use uuid::Uuid;

use crate::auth::AuthMgr;
use crate::auth::Credential;
use crate::clusters::ClusterDiscovery;
use crate::ee_features::ResourcesManagement;
use crate::servers::http::error::HttpErrorCode;
use crate::servers::http::error::JsonErrorOnly;
use crate::servers::http::error::QueryError;
use crate::servers::http::middleware::ClientCapabilities;
use crate::servers::http::middleware::session_header::ClientSession;
use crate::servers::http::middleware::session_header::ClientSessionType;
use crate::servers::http::v1::CredentialBinding;
use crate::servers::http::v1::HttpQueryContext;
use crate::servers::http::v1::HttpQueryManager;
use crate::servers::http::v1::HttpSessionConf;
use crate::servers::http::v1::QueryResponse;
use crate::servers::http::v1::outcome_unknown_response;
use crate::servers::http::v1::submission_attempt;
use crate::servers::login_history::LoginEventType;
use crate::servers::login_history::LoginHandler;
use crate::servers::login_history::LoginHistory;
use crate::sessions::Session;
use crate::sessions::SessionManager;
use crate::sessions::TaskOwnerRole;
use crate::sessions::check_task_owner_role_caller;
use crate::sessions::run_as_task_owner_role;
const USER_AGENT: &str = "User-Agent";
const TRACE_PARENT: &str = "traceparent";

#[derive(Debug, Copy, Clone)]
pub enum EndpointKind {
    Login,
    Logout,
    HeartBeat,
    StartQuery,
    PollQuery,
    Verify,
    UploadToStage,
    SystemInfo,
    Catalog,
    Metadata,
    StreamingLoad,
}

impl EndpointKind {
    pub fn may_need_sticky(&self) -> bool {
        matches!(
            self,
            EndpointKind::StartQuery
                | EndpointKind::PollQuery
                | EndpointKind::Logout
                | EndpointKind::HeartBeat
                | EndpointKind::Catalog
        )
    }
}

pub struct HTTPSessionMiddleware {
    pub endpoint_kind: EndpointKind,
    pub auth_manager: Arc<AuthMgr>,
}

impl HTTPSessionMiddleware {
    pub fn create(endpoint_kind: EndpointKind) -> HTTPSessionMiddleware {
        let auth_manager = AuthMgr::instance();
        HTTPSessionMiddleware {
            endpoint_kind,
            auth_manager,
        }
    }
}

pub struct HeaderExtractor<'a>(pub &'a http::HeaderMap);
impl Extractor for HeaderExtractor<'_> {
    /// Get a value for a key from the HeaderMap.  If the value is not valid ASCII, returns None.
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|value| value.to_str().ok())
    }

    /// Collect all the keys from the HeaderMap.
    fn keys(&self) -> Vec<&str> {
        self.0
            .keys()
            .map(|value| value.as_str())
            .collect::<Vec<_>>()
    }
}

fn extract_baggage_from_headers(headers: &HeaderMap) -> Option<Vec<(String, String)>> {
    headers.get("baggage")?;
    let propagator = BaggagePropagator::new();
    let extractor = HeaderExtractor(headers);
    let result: Vec<(String, String)> = {
        let context = propagator.extract(&extractor);
        let baggage = context.baggage();
        baggage
            .iter()
            .map(|(key, (value, _metadata))| (key.to_string(), value.to_string()))
            .collect()
    };
    Some(result)
}

fn get_credential(req: &Request) -> Result<Credential> {
    let std_auth_headers: Vec<_> = req.headers().get_all(AUTHORIZATION).iter().collect();
    if std_auth_headers.len() > 1 {
        let msg = &format!(
            "Authentication error: multiple {} headers detected",
            AUTHORIZATION
        );
        return Err(ErrorCode::AuthenticateFailure(msg));
    }
    let mut auth_methods = req.headers().get_all(HEADER_AUTH_METHOD).iter();
    let is_keypair = auth_methods
        .next()
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("keypair"));
    if auth_methods.next().is_some() {
        return Err(ErrorCode::AuthenticateFailure(
            "Authentication error: multiple authentication methods provided",
        ));
    }
    let client_ip = get_client_ip(req);
    if std_auth_headers.is_empty() {
        Err(ErrorCode::AuthenticateFailure(
            "Authentication error: no authorization header provided",
        ))
    } else {
        get_credential_from_header(&std_auth_headers, client_ip, is_keypair)
    }
}

/// this function tries to get the client IP address from the headers. if the ip in header
/// not found, fallback to the remote address, which might be local proxy's ip address.
/// please note that when it comes with network policy, we need make sure the incoming
/// traffic comes from a trustworthy proxy instance.
fn get_client_ip(req: &Request) -> Option<String> {
    get_proxy_client_ip(req.headers())
        .map(str::to_owned)
        .or_else(|| get_connection_ip(req))
}

fn get_proxy_client_ip(headers: &HeaderMap) -> Option<&str> {
    for name in ["X-Real-IP", "X-Forwarded-For", "CF-Connecting-IP"] {
        if let Some(ip) = headers.get(name).and_then(|value| value.to_str().ok()) {
            return if name == "X-Forwarded-For" {
                ip.split(',').next()
            } else {
                Some(ip)
            };
        }
    }
    None
}

fn get_connection_ip(req: &Request) -> Option<String> {
    match req.remote_addr().0 {
        Addr::SocketAddr(addr) => Some(addr.ip().to_string()),
        Addr::Custom(..) => Some("127.0.0.1".to_string()),
        _ => None,
    }
}

fn network_policy_applies(session: &Session) -> bool {
    let Ok(user) = session.get_current_user() else {
        return true;
    };
    if user.option.network_policy().is_some() {
        return true;
    }
    let global = session
        .get_settings()
        .get_network_policy()
        .unwrap_or_default();
    !user.is_account_admin() && !global.is_empty()
}

fn decode_client_session(
    req: &Request,
    is_worksheet: bool,
    client_caps: &mut ClientCapabilities,
) -> Result<Option<ClientSession>> {
    if is_worksheet {
        Ok(ClientSession::try_decode_for_worksheet(req))
    } else {
        Ok(ClientSession::try_decode(req, client_caps)?)
    }
}

fn get_credential_from_header(
    std_auth_headers: &[&HeaderValue],
    client_ip: Option<String>,
    is_keypair: bool,
) -> Result<Credential> {
    let value = &std_auth_headers[0];
    if value.as_bytes().starts_with(b"Basic ") {
        match Basic::decode(value) {
            Some(basic) => {
                let name = basic.username().to_string();
                let password = basic.password().to_owned().as_bytes().to_vec();
                let password = (!password.is_empty()).then_some(password);
                let c = Credential::Password {
                    name,
                    password,
                    client_ip,
                };
                Ok(c)
            }
            None => Err(ErrorCode::AuthenticateFailure(
                "Authentication error: invalid Basic auth header format",
            )),
        }
    } else if value.as_bytes().starts_with(b"Bearer ") {
        match Bearer::decode(value) {
            Some(bearer) => {
                let token = bearer.token().to_string();
                if is_keypair {
                    Ok(Credential::KeyPair { token, client_ip })
                } else {
                    Ok(Credential::Jwt { token, client_ip })
                }
            }
            None => Err(ErrorCode::AuthenticateFailure(
                "Authentication error: invalid Bearer auth header format",
            )),
        }
    } else {
        Err(ErrorCode::AuthenticateFailure(
            "Authentication error: unsupported authorization header format",
        ))
    }
}

impl<E: Endpoint> Middleware<E> for HTTPSessionMiddleware {
    type Output = HTTPSessionEndpoint<E>;
    fn transform(&self, ep: E) -> Self::Output {
        HTTPSessionEndpoint {
            ep,
            endpoint_kind: self.endpoint_kind,
            auth_manager: self.auth_manager.clone(),
        }
    }
}

pub struct HTTPSessionEndpoint<E> {
    ep: E,
    pub endpoint_kind: EndpointKind,
    pub auth_manager: Arc<AuthMgr>,
}

impl<E> HTTPSessionEndpoint<E> {
    #[async_backtrace::framed]
    async fn auth(
        &self,
        req: &Request,
        query_id: String,
        is_query_id_from_client: bool,
        login_history: &mut LoginHistory,
        is_sticky_node: bool,
    ) -> Result<HttpQueryContext> {
        let client_host = get_client_ip(req);
        let node_id = GlobalConfig::instance().query.node_id.clone();
        login_history.client_ip = client_host.clone().unwrap_or_default();
        login_history.node_id = node_id.clone();
        let user_agent = req
            .headers()
            .get(USER_AGENT)
            .map(|id| id.to_str().unwrap().to_string());

        let mut client_caps = req
            .headers()
            .get(HEADER_CLIENT_CAPABILITIES)
            .map(|caps| caps.to_str().unwrap().to_string())
            .map(|caps| ClientCapabilities::parse(&caps))
            .unwrap_or_default();

        let is_worksheet = user_agent
            .as_ref()
            .map(|ua_str| {
                [
                    // only worksheet client run in browser.
                    // most browser ua contain multi of them
                    "Mozilla",
                    "Chrome",
                    "Firefox",
                    "Safari",
                    "Edge",
                    // worksheet start query with ua like DatabendCloud/worksheet=4703;
                    "worksheet",
                ]
                .iter()
                .any(|kw| ua_str.contains(kw))
            })
            .unwrap_or(false);

        login_history.user_agent = user_agent.clone().unwrap_or_default();

        let credential = get_credential(req)?;
        login_history.auth_type = credential.type_name();

        // Extract and record username from credential before authenticate
        // This ensures we log the username even if authentication failed
        if let Some(user_name) = credential.user_name() {
            login_history.user_name = user_name;
        }
        let session_manager = SessionManager::instance();

        let mut session = session_manager.create_session(SessionType::Dummy).await?;

        if let Some(value) = req.headers().get(HEADER_TENANT) {
            let name = value
                .to_str()
                .map_err(|_| ErrorCode::AuthenticateFailure("Invalid tenant header"))?;
            session.set_current_tenant(Tenant::new_or_err(name, func_name!())?)?;
        }
        // Compute against the tenant requested before authentication: a follow-up
        // repeats the submission's request, not its resolved (e.g. JWT) tenant.
        let credential_binding = match (&credential, self.endpoint_kind) {
            (
                Credential::Password { .. } | Credential::Jwt { .. } | Credential::KeyPair { .. },
                EndpointKind::StartQuery | EndpointKind::PollQuery,
            ) => CredentialBinding::from_request(&session.get_current_tenant(), req.headers()),
            _ => None,
        };
        let bound_query = match (&credential_binding, self.endpoint_kind) {
            (Some(binding), EndpointKind::PollQuery) => req
                .raw_path_param("id")
                .and_then(|id| HttpQueryManager::instance().get_query(id))
                .filter(|query| {
                    query
                        .credential_binding
                        .as_ref()
                        .is_some_and(|bound| bound.matches(binding, client_host.as_deref()))
                }),
            _ => None,
        };
        // The binding stands in for the submitter only within its own client
        // session. Any other session, including a new one, must authenticate
        // normally so a stale credential cannot touch or refresh other sessions.
        let mut decoded_client_session = None;
        let bound_query = match bound_query {
            Some(query) => {
                let client_session = decode_client_session(req, is_worksheet, &mut client_caps)?;
                let same_session = match &client_session {
                    None => query.client_session_id.is_none(),
                    Some(s) => {
                        !s.is_new_session && query.client_session_id.as_ref() == Some(&s.header.id)
                    }
                };
                decoded_client_session = Some(client_session);
                same_session.then_some(query)
            }
            None => None,
        };
        let is_bound_query = bound_query.is_some();
        let (user_name, authenticated_query, apply_network_policy) =
            if let Some(query) = bound_query {
                login_history.user_name = query.user_name.clone();
                // Check header syntax and caller eligibility only. Polling must not reauthorize
                // the task owner.
                if TaskOwnerRole::from_headers(req.headers())?.is_some() {
                    check_task_owner_role_caller(&query.user_name)?;
                }
                // Repeating the submission credential grants access to this query
                // even if the credential has since expired or changed.
                session.set_current_tenant(query.owner_tenant.clone())?;
                (query.user_name.clone(), Some(query), false)
            } else {
                let user_name = self.auth_manager.auth(&mut session, &credential).await?;
                login_history.user_name = user_name.clone();
                // Evaluate against the authenticated caller before task owner-role stripping
                // clears configured-user flags from the session's UserInfo.
                let apply_network_policy = network_policy_applies(&session);
                if let Some(owner) = TaskOwnerRole::from_headers(req.headers())? {
                    // Polling and session maintenance run no new statement, so skip owner-role
                    // authorization while still rejecting non-configured callers.
                    if matches!(
                        self.endpoint_kind,
                        EndpointKind::PollQuery | EndpointKind::HeartBeat | EndpointKind::Logout
                    ) {
                        check_task_owner_role_caller(&user_name)?;
                    } else {
                        run_as_task_owner_role(&session, &owner).await?;
                    }
                }
                let query = if matches!(self.endpoint_kind, EndpointKind::PollQuery) {
                    req.raw_path_param("id")
                        .and_then(|id| HttpQueryManager::instance().get_query(id))
                } else {
                    None
                };
                (user_name, query, apply_network_policy)
            };
        let authenticated_tenant = session.get_current_tenant();

        let mut client_session = match decoded_client_session {
            Some(client_session) => client_session,
            None => decode_client_session(req, is_worksheet, &mut client_caps)?,
        };
        if client_session.is_none() && !matches!(self.endpoint_kind, EndpointKind::PollQuery) {
            info!(
                "got request without session, url={}, headers={:?}",
                req.uri(),
                sanitize_request_headers(req.headers())
            );
        }

        login_history.disable_write = false;
        if let Some(s) = &mut client_session {
            let sid = s.header.id.clone();
            session.set_client_session_id(sid.clone());
            login_history.session_id = sid.clone();
            if !s.is_new_session || is_worksheet {
                // if session enabled by client:
                //     log for the first request of the session.
                // else:
                //     log every request, which can be distinguished by `session_id = ''`
                login_history.disable_write = true;
            }
            // A bound follow-up must not renew a client session.
            if ClientSessionType::IDOnly != s.typ && !is_bound_query {
                s.try_refresh_state(session.get_current_tenant(), &user_name, req.cookie())
                    .await?;
            }
        }
        if is_bound_query {
            // A bound follow-up is not a login: the credential was not verified.
            login_history.disable_write = true;
        }

        // Only a normally authenticated submission can establish a binding.
        // If a network policy applied, retain the IP it admitted, not the policy.
        let credential_binding = credential_binding
            .filter(|_| matches!(self.endpoint_kind, EndpointKind::StartQuery))
            .and_then(|binding| {
                if apply_network_policy {
                    binding.restrict_to_client_ip(client_host.as_deref())
                } else {
                    Some(binding)
                }
            });

        let session = session_manager.register_session(session)?;

        let expected_node_id = req
            .headers()
            .get(HEADER_NODE_ID)
            .map(|id| id.to_str().unwrap().to_string());

        let trace_parent = req
            .headers()
            .get(TRACE_PARENT)
            .map(|id| id.to_str().unwrap().to_string());
        let opentelemetry_baggage = extract_baggage_from_headers(req.headers());

        let version = GlobalConfig::version();
        Ok(HttpQueryContext {
            session,
            authenticated_tenant,
            authenticated_query,
            credential_binding,
            authorized_by_binding: is_bound_query,
            query_id,
            is_query_id_from_client,
            node_id,
            credential,
            expected_node_id,
            user_agent,
            trace_parent,
            opentelemetry_baggage,
            http_method: req.method().to_string(),
            uri: req.uri().to_string(),
            client_host,
            client_session_id: client_session.as_ref().map(|s| s.header.id.clone()),
            user_name,
            is_sticky_node,
            client_session,
            fixed_coordinator_node: is_worksheet,
            client_caps,
            version,
        })
    }
}

async fn forward_request(mut req: Request, node: Arc<NodeInfo>) -> PoemResult<Response> {
    let body = req.take_body().into_bytes().await?;
    let mut headers = req.headers().clone();
    headers.remove(http::header::HOST);
    // Without a proxy IP, the peer must use the client's address, not ours.
    if get_proxy_client_ip(&headers).is_none()
        && let Some(client_ip) = get_connection_ip(&req)
    {
        headers.insert(
            "x-real-ip",
            HeaderValue::from_str(&client_ip).map_err(poem::error::BadRequest)?,
        );
    }
    forward_request_with_body(
        node,
        &req.uri().to_string(),
        body,
        req.method().to_owned(),
        headers,
    )
    .await
}

pub async fn forward_request_with_body<T: Into<reqwest::Body>>(
    node: Arc<NodeInfo>,
    uri: &str,
    body: T,
    method: Method,
    headers: HeaderMap,
) -> PoemResult<Response> {
    let addr = node.http_address.clone();
    let config = GlobalConfig::instance();
    let scheme = if config.query.common.http_handler_tls_server_key.is_empty()
        || config.query.common.http_handler_tls_server_cert.is_empty()
    {
        "http"
    } else {
        "https"
    };
    let url = format!("{scheme}://{addr}/v1{}", uri);

    let client = reqwest::Client::new();
    let reqwest_request = client
        .request(method, &url)
        .headers(headers)
        .body(body)
        .build()
        .map_err(|e| {
            HttpErrorCode::bad_request(ErrorCode::BadArguments(format!(
                "fail to build forward request: {e}"
            )))
        })?;

    let response = client.execute(reqwest_request).await.map_err(|e| {
        HttpErrorCode::server_error(ErrorCode::Internal(format!(
            "fail to send forward request: {e}",
        )))
    })?;

    let status = StatusCode::from_u16(response.status().as_u16())
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let headers = response.headers().clone();
    let body = response.bytes().await.map_err(|e| {
        HttpErrorCode::server_error(ErrorCode::Internal(format!(
            "fail to send forward request: {e}",
        )))
    })?;
    let mut poem_resp = Response::builder().status(status).body(body);
    let headers_ref = poem_resp.headers_mut();
    for (key, value) in headers.iter() {
        headers_ref.insert(key, value.to_owned());
    }
    Ok(poem_resp)
}

/// The node this request is pinned to is no longer in the cluster, so the
/// session state it held (temporary tables, transaction) is gone for sure.
/// Reject the request. For `POST /v1/query`, which carries the client's
/// session state, hand back a corrected copy so the client stops pinning.
/// Page and final requests carry no session state; their next
/// `POST /v1/query` will.
async fn sticky_node_lost_response(
    mut req: Request,
    sticky_node_id: &str,
    endpoint_kind: EndpointKind,
    client_query_id: Option<&String>,
) -> Response {
    // A retried submission may have run on the lost node: its outcome is unknown,
    // which a failed start would deny. Its metadata is validated as on a live
    // node first. See `docs/designs/http-query-attempt.md`.
    let is_retried_submission = if matches!(endpoint_kind, EndpointKind::StartQuery) {
        match submission_attempt(req.headers(), client_query_id) {
            Ok(attempt) => attempt.is_some_and(|attempt| attempt > 0),
            Err(err) => return HttpErrorCode::bad_request(err).as_response(),
        }
    } else {
        false
    };
    let session = match endpoint_kind {
        EndpointKind::StartQuery if !is_retried_submission => {
            request_body_session_conf(&mut req).await
        }
        _ => None,
    };
    let msg = format!(
        "Sticky session state lost: node '{sticky_node_id}' not found in cluster, request={}",
        get_request_info(req)
    );
    warn!("{}", msg);
    if is_retried_submission {
        return outcome_unknown_response(ErrorCode::QuerySubmissionOutcomeUnknown(format!(
            "Query submission outcome unknown: sticky node '{sticky_node_id}' not found in cluster"
        )));
    }
    let err = ErrorCode::SessionNodeLost(msg);
    metrics_incr_http_response_errors_count(err.name(), err.code());
    // Built here instead of returned as Err: the outer `json_response`
    // wrapper flattens poem errors to the HTTP status, hiding the error code.
    match endpoint_kind {
        // Same body shape as the endpoint would have returned.
        EndpointKind::StartQuery | EndpointKind::PollQuery => {
            let session = session.map(|s| s.after_failed_start(true));
            (
                StatusCode::BAD_REQUEST,
                Json(QueryResponse::failed_to_start(session, err)),
            )
                .into_response()
        }
        _ => HttpErrorCode::bad_request(err).as_response(),
    }
}

/// Upper bound on a `POST /v1/query` body read before authentication, only to
/// recover the session state for a `SessionNodeLost` response. Larger bodies
/// are not read; the response then carries no session.
const STICKY_LOST_MAX_BODY_BYTES: usize = 1024 * 1024;

/// Best effort: the session state in the body of a `POST /v1/query`.
async fn request_body_session_conf(req: &mut Request) -> Option<HttpSessionConf> {
    if req.method() != Method::POST {
        return None;
    }
    // This runs before authentication: never buffer an unbounded body here.
    if req
        .headers()
        .get(http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok()?.parse::<usize>().ok())
        .is_some_and(|len| len > STICKY_LOST_MAX_BODY_BYTES)
    {
        return None;
    }
    #[derive(Deserialize)]
    struct SessionOnly {
        session: Option<HttpSessionConf>,
    }
    let body = req
        .take_body()
        .into_bytes_limit(STICKY_LOST_MAX_BODY_BYTES)
        .await
        .ok()?;
    serde_json::from_slice::<SessionOnly>(&body)
        .ok()
        .and_then(|r| r.session)
}

fn get_request_info(req: Request) -> String {
    format!(
        "method={} uri={} headers={:?}",
        req.method(),
        req.uri(),
        sanitize_request_headers(req.headers())
    )
}

impl<E: Endpoint> Endpoint for HTTPSessionEndpoint<E> {
    type Output = Response;

    #[async_backtrace::framed]
    async fn call(&self, mut req: Request) -> PoemResult<Self::Output> {
        let headers = req.headers().clone();

        // Validate header encoding before forwarding; query ids may use any prefix.
        let (query_id, is_query_id_from_client) = if let Some(v) = headers.get(HEADER_QUERY_ID) {
            let id = v.to_str().map_err(|_| {
                HttpErrorCode::bad_request(ErrorCode::BadArguments(
                    "X-DATABEND-QUERY-ID must be valid UTF-8",
                ))
            })?;
            (id.to_string(), true)
        } else {
            (Uuid::now_v7().simple().to_string(), false)
        };

        let mut is_sticky_node = false;

        if self.endpoint_kind.may_need_sticky() {
            if let Some(sticky_node_id) = headers.get(HEADER_STICKY) {
                let sticky_node_id = sticky_node_id
                    .to_str()
                    .map_err(|e| {
                        HttpErrorCode::bad_request(ErrorCode::BadArguments(format!(
                            "Invalid Header ({HEADER_STICKY}: {sticky_node_id:?}): {e}"
                        )))
                    })?
                    .to_string();
                is_sticky_node = true;
                let local_id = GlobalConfig::instance().query.node_id.clone();
                if local_id != sticky_node_id {
                    return if let Some(node) = ClusterDiscovery::instance()
                        .find_node_by_id(&sticky_node_id)
                        .await
                        .map_err(HttpErrorCode::server_error)?
                    {
                        log::info!(
                            "forwarding /v1{} from {local_id} to {sticky_node_id}",
                            req.uri()
                        );
                        forward_request(req, node).await
                    } else {
                        Ok(sticky_node_lost_response(
                            req,
                            &sticky_node_id,
                            self.endpoint_kind,
                            is_query_id_from_client.then_some(&query_id),
                        )
                        .await)
                    };
                }
            } else if let Some(warehouse) = headers.get(HEADER_WAREHOUSE) {
                let resources_management = GlobalInstance::get::<Arc<dyn ResourcesManagement>>();
                if resources_management.support_forward_warehouse_request() {
                    req.headers_mut().remove(HEADER_WAREHOUSE);

                    let warehouse = warehouse
                        .to_str()
                        .map_err(|e| {
                            HttpErrorCode::bad_request(ErrorCode::BadArguments(format!(
                                "Invalid value for header ({HEADER_WAREHOUSE}: {warehouse:?}): {e}"
                            )))
                        })?
                        .to_string();

                    let cluster_discovery = ClusterDiscovery::instance();

                    let forward_node = cluster_discovery.find_node_by_warehouse(&warehouse).await;

                    match forward_node {
                        Err(error) => {
                            return Err(HttpErrorCode::server_error(
                                error.add_message_back("(while in warehouse request forward)"),
                            )
                            .into());
                        }
                        Ok(None) => {
                            let msg = format!(
                                "Not find the '{}' warehouse; it is possible that all nodes of the warehouse have gone offline. Please exit the client and reconnect, or use `use warehouse <new_warehouse>`. request = {}.",
                                warehouse,
                                get_request_info(req)
                            );
                            warn!("{}", msg);
                            return Err(Error::from(HttpErrorCode::bad_request(
                                ErrorCode::UnknownWarehouse(msg),
                            )));
                        }
                        Ok(Some(node)) => {
                            let local_id = GlobalConfig::instance().query.node_id.clone();
                            if node.id != local_id {
                                log::info!(
                                    "forwarding /v1{} from {} to warehouse {}({})",
                                    req.uri(),
                                    local_id,
                                    warehouse,
                                    node.id
                                );
                                return forward_request(req, node).await;
                            }
                        }
                    }
                }

                log::warn!("Ignoring warehouse header: {HEADER_WAREHOUSE}={warehouse:?}");
            }
        };

        let uri = req.uri().clone();

        let mut login_history = LoginHistory::new();
        login_history.handler = LoginHandler::HTTP;
        login_history.connection_uri = uri.to_string();

        ThreadTracker::tracking_future(async move {
            match self
                .auth(
                    &req,
                    query_id,
                    is_query_id_from_client,
                    &mut login_history,
                    is_sticky_node,
                )
                .await
            {
                Ok(ctx) => {
                    login_history.event_type = LoginEventType::LoginSuccess;
                    login_history.write_to_log();
                    // Authorization errors retain the handler's HTTP response
                    // semantics; they are not failed credential authentication.
                    ctx.authorize_query()?;
                    let client_session = ctx.client_session.clone();
                    req.extensions_mut().insert(ctx);
                    self.ep.call(req).await.map(|v| {
                        let mut r = v.into_response();
                        if let Some(s) = client_session {
                            s.on_response(&mut r);
                        }
                        r
                    })
                }
                Err(err) => Ok(auth_error_response(err, &mut login_history, &req, &headers)),
            }
        })
        .await
    }
}

fn auth_error_response(
    err: ErrorCode,
    login_history: &mut LoginHistory,
    req: &Request,
    headers: &HeaderMap,
) -> Response {
    login_history.event_type = LoginEventType::LoginFailed;
    login_history.error_message = err.to_string();
    login_history.write_to_log();
    // A request that authenticated but may not use its task owner role is forbidden.
    let err = match err.code() {
        ErrorCode::PERMISSION_DENIED | ErrorCode::INVALID_ROLE
            if headers.contains_key(HEADER_TASK_OWNER_ROLE) =>
        {
            HttpErrorCode::new(err, StatusCode::FORBIDDEN)
        }
        _ => HttpErrorCode::error_code(err),
    };
    let method = req.method();
    let uri = req.uri();
    if matches!(
        err.status(),
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
    ) {
        warn!(
            "Authentication failure: {method} {uri}, headers={:?}, error={}",
            sanitize_request_headers(headers),
            err
        );
    } else {
        error!(
            "Request error: {method} {uri}, headers={:?}, error={}",
            sanitize_request_headers(headers),
            err
        );
    }
    err.as_response()
}

pub fn sanitize_request_headers(headers: &poem::http::HeaderMap) -> HashMap<String, String> {
    let sensitive_headers = [
        "authorization",
        "proxy-authorization",
        "cookie",
        "x-clickhouse-key",
        // May contain a credential-bearing SQL statement, even when the
        // endpoint eventually rejects it. Never log its original value.
        "x-databend-sql",
    ];
    headers
        .iter()
        .map(|(k, v)| {
            let k = k.as_str().to_lowercase();
            if sensitive_headers.contains(&k.as_str()) {
                (k, "******".to_string())
            } else if k.eq_ignore_ascii_case(HEADER_QUERY_CONTEXT) {
                // Session state: keep its sanitized `Debug` for diagnosis.
                let conf = v
                    .to_str()
                    .ok()
                    .and_then(|v| serde_json::from_str::<HttpSessionConf>(v.trim()).ok());
                let value = conf.map_or_else(|| "******".to_string(), |conf| format!("{conf:?}"));
                (k, value)
            } else {
                (k, v.to_str().unwrap_or_default().to_string())
            }
        })
        .collect()
}

pub async fn json_response<E: Endpoint>(next: E, req: Request) -> PoemResult<Response> {
    let mut resp = match next.call(req).await {
        Ok(resp) => resp.into_response(),
        Err(err) => (
            err.status(),
            Json(JsonErrorOnly {
                error: QueryError {
                    code: err.status().as_u16(),
                    sql_state: None,
                    message: err.to_string(),
                    detail: None,
                },
            }),
        )
            .into_response(),
    };
    resp.headers_mut().insert(
        HEADER_VERSION,
        GlobalConfig::version()
            .semantic
            .to_string()
            .parse()
            .unwrap(),
    );
    Ok(resp)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use databend_common_exception::ErrorCode;
    use databend_meta_client::types::NodeInfo;
    use poem::Request;
    use poem::Server;
    use poem::endpoint::make;
    use poem::http::HeaderMap;
    use poem::http::StatusCode;
    use poem::listener::TcpAcceptor;
    use tokio::net::TcpListener;
    use wiremock::Mock;
    use wiremock::MockServer;
    use wiremock::ResponseTemplate;
    use wiremock::matchers::path;

    use super::auth_error_response;
    use super::forward_request;
    use crate::servers::http::middleware::session::get_client_ip;
    use crate::servers::http::middleware::session::get_request_info;
    use crate::servers::http::middleware::session::sanitize_request_headers;
    use crate::servers::login_history::LoginEventType;
    use crate::servers::login_history::LoginHistory;
    use crate::test_kits::TestFixture;

    #[tokio::test(flavor = "current_thread")]
    async fn test_forward_request_preserves_client_ip() -> anyhow::Result<()> {
        let _fixture = TestFixture::setup().await?;
        let peer = MockServer::start().await;
        Mock::given(path("/v1/query"))
            .respond_with(ResponseTemplate::new(200))
            .mount(&peer)
            .await;
        let node = Arc::new(NodeInfo::create(
            "forward-peer".to_string(),
            String::new(),
            peer.address().to_string(),
            String::new(),
            String::new(),
            String::new(),
            String::new(),
        ));

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/query", listener.local_addr()?);
        let server = Server::new_with_acceptor(TcpAcceptor::from_tokio(listener)?);
        let endpoint = make(move |req| forward_request(req, node.clone()));
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(10))
            .build()?;
        let proxy_ips = "192.0.2.1, 198.51.100.1";
        tokio::select! {
            result = server.run(endpoint) => anyhow::bail!("ingress server exited: {result:?}"),
            result = async {
                client.get(&url).send().await?.error_for_status()?;
                client.get(&url).header("x-forwarded-for", proxy_ips).send().await?.error_for_status()?;
                Ok::<_, reqwest::Error>(())
            } => result?,
        }

        let requests = peer.received_requests().await.unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].headers["x-real-ip"], "127.0.0.1");
        assert!(!requests[1].headers.contains_key("x-real-ip"));
        assert_eq!(requests[1].headers["x-forwarded-for"], proxy_ips);
        Ok(())
    }

    #[test]
    fn test_authentication_failure_still_records_login_failure() {
        let req = Request::builder()
            .uri("/v1/query/existing/page/1".parse().unwrap())
            .finish();
        let mut history = LoginHistory::new();
        let err = ErrorCode::AuthenticateFailure("Incorrect password");
        let message = err.to_string();
        let response = auth_error_response(err, &mut history, &req, req.headers());
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert!(matches!(history.event_type, LoginEventType::LoginFailed));
        assert_eq!(history.error_message, message);
        assert!(!history.disable_write);
    }

    #[test]
    fn test_request_info_does_not_expose_credentials_or_body() {
        let req = poem::Request::builder()
            .uri("/v1/query".parse().unwrap())
            .header("authorization", "Basic dXNlcjpwYXNzd29yZA==")
            .header("proxy-authorization", "Basic proxy-secret")
            .header("cookie", "session=cookie-secret")
            .header("x-databend-sql", "CREATE USER u IDENTIFIED BY 'sql-secret'")
            .header(
                "x-databend-query-context",
                r#"{"database":"db1","settings":{"enterprise_license":"license-secret"}}"#,
            )
            .body("body-secret");
        let logged = get_request_info(req);
        assert!(logged.contains("/v1/query"));
        assert!(logged.contains("db1"), "{logged}");
        assert!(!logged.contains("secret"));
        assert!(!logged.contains("dXNlcjpwYXNzd29yZA=="));
    }

    #[test]
    fn test_parse_ip() {
        let req = poem::Request::builder()
            .header("X-Forwarded-For", "1.2.3.4")
            .finish();
        let ip = get_client_ip(&req);
        assert_eq!(ip, Some("1.2.3.4".to_string()));
    }

    #[test]
    fn test_sanitize_request_headers_masks_sensitive_values() {
        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer secret".parse().unwrap());
        headers.insert("cookie", "session=secret".parse().unwrap());
        headers.insert("x-clickhouse-key", "secret-key".parse().unwrap());
        headers.insert("x-clickhouse-user", "databend".parse().unwrap());

        let sanitized = sanitize_request_headers(&headers);

        assert_eq!(sanitized.get("authorization"), Some(&"******".to_string()));
        assert_eq!(sanitized.get("cookie"), Some(&"******".to_string()));
        assert_eq!(
            sanitized.get("x-clickhouse-key"),
            Some(&"******".to_string())
        );
        assert_eq!(
            sanitized.get("x-clickhouse-user"),
            Some(&"databend".to_string())
        );
    }
}
