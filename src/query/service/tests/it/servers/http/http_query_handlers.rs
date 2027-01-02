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

#![allow(clippy::unnecessary_unwrap)]
use std::collections::BTreeMap;
use std::fs::File;
use std::io::Cursor;
use std::io::Read;
use std::time::Duration;

use arrow_ipc::reader::StreamReader;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::SchemaRef;
use base64::engine::general_purpose;
use base64::prelude::*;
use chrono::SecondsFormat;
use databend_common_base::base::get_free_tcp_port;
use databend_common_base::headers::HEADER_CLIENT_CAPABILITIES;
use databend_common_base::headers::HEADER_QUERY_ATTEMPT;
use databend_common_base::headers::HEADER_QUERY_ID;
use databend_common_base::headers::HEADER_SESSION_ID;
use databend_common_base::headers::HEADER_STICKY;
use databend_common_base::headers::HEADER_TASK_OWNER_ROLE;
use databend_common_base::headers::HEADER_TASK_OWNER_ROLE_CREATED_ON;
use databend_common_base::headers::HEADER_VERSION;
use databend_common_config::UserAuthConfig;
use databend_common_config::UserConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::principal::AuthInfo;
use databend_common_meta_app::principal::PasswordHashMethod;
use databend_common_meta_app::principal::RoleInfo;
use databend_common_meta_app::principal::StageInfo;
use databend_common_meta_app::principal::UserInfo;
use databend_common_meta_app::schema::CreateOption;
use databend_common_storages_basic::gen_result_cache_meta_key;
use databend_common_storages_basic::gen_result_cache_prefix;
use databend_common_users::BUILTIN_ROLE_ACCOUNT_ADMIN;
use databend_common_users::BUILTIN_ROLE_PUBLIC;
use databend_common_users::CustomClaims;
use databend_common_users::EnsureUser;
use databend_common_users::UserApiProvider;
use databend_common_version::DATABEND_SEMVER;
use databend_query::servers::HttpHandler;
use databend_query::servers::admin::v1::instance_status::InstanceStatus;
use databend_query::servers::admin::v1::instance_status::instance_status_handler;
use databend_query::servers::http::error::QueryError;
use databend_query::servers::http::middleware::json_response;
use databend_query::servers::http::v1::ExecuteStateKind;
use databend_query::servers::http::v1::HttpSessionConf;
use databend_query::servers::http::v1::QueryResponseField;
use databend_query::servers::http::v1::QueryStats;
use databend_query::servers::http::v1::catalog;
use databend_query::servers::http::v1::make_page_uri;
use databend_query::servers::http::v1::query_route;
use databend_query::servers::http::v1::roles::ListRolesResponse;
use databend_query::servers::http::v1::users::CreateUserRequest;
use databend_query::servers::http::v1::users::ListUsersResponse;
use databend_query::sessions::QueryAffect;
use databend_query::test_kits::ConfigBuilder;
use databend_query::test_kits::TestFixture;
use databend_storages_common_session::TxnState;
use futures_util::future::try_join_all;
use headers::Header;
use headers::HeaderMapExt;
use http::HeaderMap;
use http::HeaderValue;
use http::Method;
use http::StatusCode;
use http::header;
use jwt_simple::algorithms::RS256KeyPair;
use jwt_simple::algorithms::RSAKeyPairLike;
use jwt_simple::claims::JWTClaims;
use jwt_simple::claims::NoCustomClaims;
use jwt_simple::prelude::Clock;
use poem::Endpoint;
use poem::EndpointExt;
use poem::Request;
use poem::Response;
use poem::Route;
use poem::get;
use pretty_assertions::assert_eq;
use serde::Deserialize;
use tokio::time::sleep;
use wiremock::Mock;
use wiremock::MockServer;
use wiremock::ResponseTemplate;
use wiremock::matchers::method;
use wiremock::matchers::path;

use crate::tests::tls_constants::*;

type EndpointType = Route;

fn unwrap_data<'a>(data: &'a [Vec<Option<String>>], null_as: &'a str) -> Vec<Vec<&'a str>> {
    data.iter()
        .map(|x| {
            x.iter()
                .map(|y| match y {
                    Some(y) => y.as_str(),
                    None => null_as,
                })
                .collect()
        })
        .collect()
}

struct TestHttpQueryRequest {
    ep: EndpointType,
    json: serde_json::Value,
    auth_header: HeaderValue,
    headers: HeaderMap,
    next_uri: Option<String>,
}

/// Copy for [QueryResponse](databend_query::servers::http::v1::QueryResponse) to deserialize
#[allow(dead_code)]
#[derive(Deserialize, Debug, Clone)]
pub struct TestQueryResponse {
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
    pub data: Vec<Vec<Option<String>>>,
    pub affect: Option<QueryAffect>,
    pub result_timeout_secs: Option<u64>,
    pub settings: Option<TestResultFormatSettings>,

    pub stats: QueryStats,

    pub stats_uri: Option<String>,
    // just call it after client not use it anymore, not care about the server-side behavior
    pub final_uri: Option<String>,
    pub next_uri: Option<String>,
    pub kill_uri: Option<String>,
}

#[derive(Deserialize, Debug, Clone)]
pub struct TestResultFormatSettings {
    pub arrow_result_version: Option<u64>,
    pub arrow_features: Option<TestArrowFeatures>,
}

#[derive(Deserialize, Debug, Clone)]
struct TestLoginResponse {
    version: String,
    session_id: String,
    server_max_arrow_result_version: u64,
    server_arrow_features: Option<TestArrowFeatures>,
}

#[derive(Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct TestArrowFeatures {
    decimal64: Option<bool>,
}

#[derive(Debug, Clone)]
struct TestArrowQueryResponse {
    header: TestQueryResponse,
    schema: SchemaRef,
    num_rows: usize,
}

impl TestHttpQueryRequest {
    fn new(json: serde_json::Value) -> Self {
        let ep = create_endpoint().unwrap();

        let root_auth_header = {
            let mut headers = HeaderMap::new();
            headers.typed_insert(headers::Authorization::basic("root", ""));
            headers["authorization"].clone()
        };

        Self {
            ep,
            json,
            auth_header: root_auth_header,
            headers: HeaderMap::new(),
            next_uri: None,
        }
    }

    fn with_basic_auth(mut self, username: &str, password: &str) -> Self {
        let mut headers = HeaderMap::new();
        headers.typed_insert(headers::Authorization::basic(username, password));
        self.auth_header = headers["authorization"].clone();
        self
    }

    fn with_headers(mut self, headers: HeaderMap) -> Self {
        self.headers = headers;
        self
    }

    async fn fetch_begin(&mut self) -> Result<(StatusCode, TestQueryResponse, String)> {
        let (status, resp, body) = self
            .do_request(Method::POST, "/v1/query")
            .await
            .map_err(|e| ErrorCode::Internal(e.to_string()))?;
        self.next_uri = resp.as_ref().and_then(|r| r.next_uri.clone());
        Ok((status, resp.unwrap(), body))
    }

    #[allow(unused)]
    async fn fetch_next(&mut self) -> Result<(StatusCode, Option<TestQueryResponse>, String)> {
        let (status, resp, body) = self
            .do_request(Method::GET, self.next_uri.as_ref().unwrap())
            .await?;
        self.next_uri = resp.as_ref().and_then(|r| r.next_uri.clone());
        Ok((status, resp, body))
    }

    async fn status(&mut self) -> InstanceStatus {
        let req = Request::builder()
            .uri("/v1_status".parse().unwrap())
            .method(Method::GET)
            .finish();
        let response = self
            .ep
            .call(req)
            .await
            .map_err(|e| ErrorCode::Internal(e.to_string()))
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().into_vec().await.unwrap();
        serde_json::from_str::<InstanceStatus>(&String::from_utf8_lossy(&body)).unwrap()
    }

    async fn fetch_total(&mut self) -> Result<TestHttpQueryFetchReply> {
        let mut resps = vec![];

        let (status, resp, _) = self.do_request(Method::POST, "/v1/query").await?;
        self.next_uri = resp.as_ref().and_then(|r| r.next_uri.clone());
        resps.push((status, resp.clone().unwrap()));

        while self.next_uri.is_some() {
            let (status, resp, _) = self
                .do_request(Method::GET, self.next_uri.as_ref().unwrap())
                .await?;
            self.next_uri = resp.as_ref().and_then(|r| r.next_uri.clone());
            if self.next_uri.is_some() {
                resps.push((status, resp.clone().unwrap()));
            }
        }

        Ok(TestHttpQueryFetchReply { resps })
    }

    async fn do_request(
        &self,
        method: Method,
        uri: &str,
    ) -> Result<(StatusCode, Option<TestQueryResponse>, String)> {
        let resp = self.do_request_raw(method, uri).await?;
        assert_eq!(
            resp.header(HEADER_VERSION),
            Some(DATABEND_SEMVER.to_string().as_str())
        );

        let status_code = resp.status();
        let body = resp.into_body().into_string().await.unwrap();
        let query_resp = serde_json::from_str::<TestQueryResponse>(&body)
            .map(Some)
            .unwrap_or_default();

        Ok((status_code, query_resp, body))
    }

    async fn do_arrow_request(
        &self,
        method: Method,
        uri: &str,
    ) -> anyhow::Result<(StatusCode, TestArrowQueryResponse)> {
        let resp = self.do_request_raw(method, uri).await?;
        assert_eq!(
            resp.header(HEADER_VERSION),
            Some(DATABEND_SEMVER.to_string().as_str())
        );

        let status_code = resp.status();
        let body = resp.into_body().into_vec().await?;
        let arrow_resp = decode_arrow_query_response(&body)?;
        Ok((status_code, arrow_resp))
    }

    async fn do_request_raw(&self, method: Method, uri: &str) -> Result<Response> {
        let content_type = "application/json";
        let body = serde_json::to_vec(&self.json).unwrap();

        let mut req = Request::builder()
            .uri(uri.parse().unwrap())
            .method(method)
            .header(header::CONTENT_TYPE, content_type)
            .header(header::AUTHORIZATION, self.auth_header.clone())
            .body(body);
        req.headers_mut().extend(self.headers.clone());

        let resp = self
            .ep
            .call(req)
            .await
            .map_err(|e| ErrorCode::Internal(e.to_string()))
            .unwrap();
        Ok(resp)
    }
}

async fn wait_query_counts(req: &mut TestHttpQueryRequest, expected: (u64, u64)) {
    let mut last = None;

    for _ in 0..100 {
        let status = req.status().await;
        let counts = (status.running_queries_count, status.inflight_queries_count);
        if counts == expected {
            return;
        }

        last = Some(counts);
        sleep(Duration::from_millis(50)).await;
    }

    assert_eq!(last.unwrap(), expected);
}

fn decode_arrow_query_response(body: &[u8]) -> anyhow::Result<TestArrowQueryResponse> {
    let mut reader = StreamReader::try_new(Cursor::new(body), None)?;
    let schema = reader.schema();
    let header = serde_json::from_str::<TestQueryResponse>(
        reader
            .schema()
            .metadata()
            .get("response_header")
            .ok_or_else(|| anyhow::anyhow!("missing response_header metadata"))?,
    )?;
    let mut num_rows = 0;
    for batch in &mut reader {
        num_rows += batch?.num_rows();
    }
    Ok(TestArrowQueryResponse {
        header,
        schema,
        num_rows,
    })
}

#[derive(Debug, Clone)]
struct TestHttpQueryFetchReply {
    pub resps: Vec<(StatusCode, TestQueryResponse)>,
}

impl TestHttpQueryFetchReply {
    fn last(&self) -> (StatusCode, TestQueryResponse) {
        self.resps.last().unwrap().clone()
    }

    fn data(&self) -> Vec<Vec<Option<String>>> {
        let mut result = vec![];
        for (_, resp) in &self.resps {
            result.extend(resp.data.clone());
        }
        result
    }

    fn state(&self) -> ExecuteStateKind {
        self.last().1.state
    }

    fn error(&self) -> Option<QueryError> {
        for (_, resp) in &self.resps {
            if let Some(e) = &resp.error {
                return Some(e.clone());
            }
        }
        None
    }
}

// TODO(youngsofun): add test for
// 1. query fail after started

async fn expect_end(ep: &EndpointType, result: TestQueryResponse) -> Result<()> {
    assert!(result.next_uri.is_some(), "{:?}", result);
    assert_eq!(result.data.len(), 0, "{:?}", result);
    assert!(result.error.is_none(), "{:?}", result);
    assert!(
        matches!(
            result.state,
            ExecuteStateKind::Succeeded | ExecuteStateKind::Running
        ),
        "{:?}",
        result
    );
    assert!(!result.schema.is_empty(), "{:?}", result);

    let next_uri = result.next_uri.clone().unwrap();
    if next_uri.contains("final") {
        check_final(ep, &next_uri).await?;
    } else {
        let (status, result) = get_uri_checked(ep, &next_uri).await?;
        assert_eq!(status, StatusCode::OK, "{:?}", result);
        assert_eq!(result.data.len(), 0, "{:?}", result);
        let next_uri = result.next_uri.clone().unwrap();
        check_final(ep, &next_uri).await?;
    }
    Ok(())
}

async fn check_final(ep: &EndpointType, final_uri: &str) -> Result<()> {
    let (status, result) = get_uri_checked(ep, final_uri).await?;
    assert!(final_uri.contains("final"), "{:?}", result);
    assert_eq!(status, StatusCode::OK, "{:?}", result);
    assert!(result.error.is_none(), "{:?}", result);
    assert!(result.next_uri.is_none(), "{:?}", result);
    assert_eq!(result.data.len(), 0, "{:?}", result);
    assert_eq!(result.state, ExecuteStateKind::Succeeded, "{:?}", result);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_query_error_is_returned_unscrubbed() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;
    let ep = create_endpoint()?;
    // Errors go back to the client that sent the SQL, as is, so that a
    // value or column named like a credential does not garble them. Only
    // logs and query history scrub them.
    for (sql, kept) in [
        (
            "CREATE USER u IDNETIFIED BY 'client_visible'",
            "client_visible",
        ),
        (
            "SELECT * FROM numbers(1) WHERE customer_key = customer_id",
            "customer_id",
        ),
    ] {
        let (status, result) =
            post_sql_to_endpoint_new_session(&ep, sql, 5, HeaderMap::default()).await?;
        assert_eq!(status, StatusCode::OK, "{:?}", result);
        let message = result.error.map(|e| e.message).unwrap_or_default();
        assert!(message.contains(kept), "{sql}: {message}");
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_legacy_deduplication_header_has_no_effect() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let table = format!("{}.writes", fixture.default_db_name());
    fixture
        .execute_command(&format!("CREATE TABLE {table}(id INT) ENGINE=FUSE"))
        .await?;
    let ep = create_endpoint()?;
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-databend-deduplicate-label",
        HeaderValue::from_static("legacy"),
    );
    let insert = format!("INSERT INTO {table} VALUES (1)");
    for _ in 0..2 {
        let (_, result) =
            post_sql_to_endpoint_new_session(&ep, &insert, 10, headers.clone()).await?;
        assert_eq!(result.state, ExecuteStateKind::Succeeded, "{result:?}");
    }
    let (_, result) =
        post_sql_to_endpoint(&ep, &format!("SELECT count() FROM {table}"), 10).await?;
    assert_eq!(result.data, [[Some("2".to_string())]]);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_simple_sql() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let sql = "select * from system.tables limit 10";
    let ep = create_endpoint()?;
    let (status, result) =
        post_sql_to_endpoint_new_session(&ep, sql, 5, HeaderMap::default()).await?;
    assert_eq!(status, StatusCode::OK, "{:?}", result);
    assert!(result.error.is_none(), "{:?}", result.error);

    let query_id = &result.id;
    let final_uri = result.final_uri.clone().unwrap();

    assert_eq!(result.state, ExecuteStateKind::Succeeded, "{:?}", result);
    assert_eq!(result.next_uri, Some(final_uri.clone()), "{:?}", result);
    assert_eq!(result.data.len(), 10, "{:?}", result);
    assert_eq!(result.schema.len(), 31, "{:?}", result);

    // get page, support retry
    let page_0_uri = make_page_uri(query_id, 0);
    for _ in 1..3 {
        let (status, result) = get_uri_checked(&ep, &page_0_uri).await?;
        assert_eq!(status, StatusCode::OK, "{:?}", result);
        assert!(result.error.is_none(), "{:?}", result);
        assert_eq!(result.data.len(), 10, "{:?}", result);
        assert_eq!(result.next_uri, Some(final_uri.clone()), "{:?}", result);
        assert!(!result.schema.is_empty(), "{:?}", result);
        assert_eq!(result.state, ExecuteStateKind::Succeeded, "{:?}", result);
    }

    // client retry
    let page_1_uri = make_page_uri(query_id, 1);
    let (_, result) = get_uri_checked(&ep, &page_1_uri).await?;
    assert_eq!(status, StatusCode::OK, "{:?}", result);
    assert!(result.error.is_none(), "{:?}", result);
    assert_eq!(result.data.len(), 0, "{:?}", result);
    assert_eq!(result.next_uri, Some(final_uri.clone()), "{:?}", result);

    // get page not expected
    let page_2_uri = make_page_uri(query_id, 2);
    let response = get_uri(&ep, &page_2_uri).await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND, "{:?}", result);
    let body = response.into_body().into_string().await.unwrap();
    assert_eq!(
        body,
        r#"{"error":{"code":404,"message":"Invalid page number: requested 2, current page is 1"}}"#
    );

    // final
    let (status, result) = get_uri_checked(&ep, &final_uri).await?;
    assert_eq!(status, StatusCode::OK, "{:?}", result);
    assert!(result.next_uri.is_none(), "{:?}", result);

    let response = get_uri(&ep, &page_0_uri).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{:?}", result);

    let sql = "show databases";
    let (status, result) = post_sql(sql, 1).await?;
    assert_eq!(status, StatusCode::OK, "{:?}", result);
    assert!(result.error.is_none(), "{:?}", result);
    // has only one column
    assert_eq!(result.schema.len(), 1, "{:?}", result);

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_show_databases() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let sql = "show databases";
    let (status, result) = post_sql(sql, 3).await?;
    assert_eq!(status, StatusCode::OK, "{:?}", result);
    assert!(result.error.is_none(), "{:?}", result);
    // has only one field: name
    assert_eq!(result.schema.len(), 1, "{:?}", result);

    let sql = "show full databases";
    let (status, result) = post_sql(sql, 1).await?;
    assert_eq!(status, StatusCode::OK, "{:?}", result);
    assert!(result.error.is_none(), "{:?}", result);
    // has three fields: catalog, owner, name
    assert_eq!(result.schema.len(), 3, "{:?}", result);

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_return_when_finish() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let wait_time_secs = 5;
    let sql = "create table t1(a int)";
    let ep = create_endpoint()?;
    let (status, result) =
        post_sql_to_endpoint_new_session(&ep, sql, wait_time_secs, HeaderMap::default()).await?;
    assert_eq!(status, StatusCode::OK, "{:?}", result);
    assert_eq!(result.state, ExecuteStateKind::Succeeded, "{:?}", result);
    for (sql, state) in [
        ("select * from numbers(1)", ExecuteStateKind::Succeeded),
        ("bad sql", ExecuteStateKind::Failed), // parse fail
        ("select cast(null as boolean)", ExecuteStateKind::Succeeded),
        ("create table t1(a int)", ExecuteStateKind::Failed),
    ] {
        let start_time = std::time::Instant::now();
        let json = serde_json::json!({ "sql": sql.to_string(), "pagination": {"wait_time_secs": wait_time_secs}, "session": { "settings": {}}});
        let (status, result) = TestHttpQueryRequest::new(json).fetch_total().await?.last();
        let duration = start_time.elapsed().as_secs_f64();
        let msg = || format!("{}: {:?}", sql, result);
        assert_eq!(status, StatusCode::OK, "{}", msg());
        assert_eq!(result.state, state, "{}", msg());
        // should not wait until wait_time_secs even if there is no more data
        assert!(
            duration < 5.0,
            "duration {} is too large than expect",
            msg()
        );
    }

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_client_query_id() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let ep = create_endpoint()?;
    for id in [
        "testqueryid",
        "p-",
        "p-55b05b74-80a6-49fd-b813-3ef25bf0f110",
    ] {
        let mut headers = HeaderMap::new();
        headers.insert("x-databend-query-id", id.parse()?);
        let (status, result) =
            post_sql_to_endpoint_new_session(&ep, "SELECT 1", 5, headers).await?;
        assert_eq!(status, StatusCode::OK);
        assert!(result.error.is_none(), "{result:?}");
        assert_eq!(result.id, id);
        assert_eq!(result.state, ExecuteStateKind::Succeeded);
        get_uri_checked(&ep, result.final_uri.as_ref().unwrap()).await?;
    }

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_kill_query_id_http_lifecycle() -> anyhow::Result<()> {
    use databend_query::sessions::QueriesQueueManager;
    use databend_query::sessions::QueryEntry;

    let mut config = ConfigBuilder::create().config();
    config.query.common.max_running_queries = 1;
    config.query.common.global_statement_queue = false;
    let fixture = TestFixture::setup_with_config(&config).await?;
    let ep = create_endpoint()?;
    let queue = QueriesQueueManager::instance();
    let (_, created) = post_sql_to_endpoint(
        &ep,
        "CREATE TABLE kill_http_queue ENGINE = MEMORY AS SELECT 1 AS n",
        5,
    )
    .await?;
    assert!(created.error.is_none(), "{created:?}");

    for (queued, prefixed) in [(false, false), (true, false), (false, true), (true, true)] {
        let holder_ctx = fixture.new_query_ctx().await?;
        let _holder = if queued {
            Some(
                queue
                    .acquire(QueryEntry::create_entry(&holder_ctx, true)?)
                    .await?,
            )
        } else {
            None
        };
        let id = if prefixed {
            format!("p-{}", uuid::Uuid::new_v4())
        } else {
            uuid::Uuid::new_v4().simple().to_string()
        };
        let mut headers = HeaderMap::new();
        headers.insert("x-databend-query-id", id.parse()?);
        let (_, started) = post_json_to_endpoint(
            &ep,
            &serde_json::json!({
                // numbers() alone is a light system-table query and bypasses the queue.
                "sql": "SELECT sleep(0.5), number FROM numbers(15000000000) CROSS JOIN kill_http_queue",
                "session": {"settings": {"http_handler_result_timeout_secs": "5"}},
                "pagination": {"wait_time_secs": 0, "max_rows_in_buffer": 2, "max_rows_per_page": 2},
            }),
            headers,
        ).await?;
        let state_uri = started.stats_uri.unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if queued {
                    if queue.length() == 1 {
                        break;
                    }
                } else {
                    let state: serde_json::Value = serde_json::from_str(
                        &get_uri(&ep, &state_uri)
                            .await
                            .into_body()
                            .into_string()
                            .await?,
                    )?;
                    assert_ne!(state["state"], "Failed", "{state}");
                    if state["state"] == "Running" {
                        break;
                    }
                }
                sleep(Duration::from_millis(10)).await;
            }
            anyhow::Ok(())
        })
        .await??;
        let (_, killed) = post_sql_to_endpoint(&ep, &format!("KILL QUERY '{}'", id), 5).await?;
        assert!(killed.error.is_none(), "{killed:?}");
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let state: serde_json::Value = serde_json::from_str(
                    &get_uri(&ep, &state_uri)
                        .await
                        .into_body()
                        .into_string()
                        .await?,
                )?;
                if state["state"] == "Failed" {
                    assert_eq!(state["error"]["code"], ErrorCode::QUERY_KILLED);
                    assert_eq!(state["error"]["sql_state"], "57000");
                    let error = state["error"].as_object().unwrap();
                    assert!(error["message"].is_string());
                    assert!(error.keys().all(|key| matches!(
                        key.as_str(),
                        "code" | "sql_state" | "message" | "detail"
                    )));
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
            anyhow::Ok(())
        })
        .await??;
        assert_eq!(queue.length(), 0);

        // SQL KILL leaves the HTTP result lifecycle intact: page/final return a
        // normal HTTP 200 envelope with Failed/QueryKilled.
        let (status, page) = get_uri_checked(&ep, started.next_uri.as_ref().unwrap()).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(page.state, ExecuteStateKind::Failed);
        let error = page.error.unwrap();
        assert_eq!(error.code, ErrorCode::QUERY_KILLED);
        assert!(
            error.message.contains("Query canceled by KILL"),
            "{error:?}"
        );
        let (status, finalized) = get_uri_checked(&ep, started.final_uri.as_ref().unwrap()).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(finalized.state, ExecuteStateKind::Failed);
        assert_eq!(finalized.error.unwrap().code, ErrorCode::QUERY_KILLED);

        // Finalized records are retained briefly, then HttpQueryManager removes them.
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if get_uri(&ep, &state_uri).await.status() == StatusCode::NOT_FOUND {
                    break;
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await?;
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_client_compatible_query_id() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let wait_time_secs = 5;
    let sql = "select * from numbers(1)";
    let ep = create_endpoint()?;
    let mut headers = HeaderMap::new();
    headers.insert("x-databend-query-id", "test-query-id".parse().unwrap());
    let (status, result) =
        post_sql_to_endpoint_new_session(&ep, sql, wait_time_secs, headers).await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(result.id, "test-query-id");

    Ok(())
}

// ref: query_log not recorded correctly.
// It could be uncommented when we remove SEE_YOU_AGAIN stmt

// #[tokio::test(flavor = "current_thread")]
// async fn test_bad_sql() -> anyhow::Result<()> {
//     let sql = "bad sql";
//     let ep = create_endpoint();
//     let (status, result) = post_sql_to_endpoint(&ep, sql, 1).await?;
//     assert_eq!(status, StatusCode::OK);
//     assert!(result.error.is_some(), "{:?}", result);
//     assert_eq!(result.data.len(), 0, "{:?}", result);
//     assert!(result.next_uri.is_none(), "{:?}", result);
//     assert_eq!(result.state, ExecuteStateKind::Failed, "{:?}", result);
//     assert!(result.schema.is_none(), "{:?}", result);
//
//     let sql = "select query_text, exception_code, exception_text, stack_trace from system.query_log where log_type=3";
//     let (status, result) = post_sql_to_endpoint(&ep, sql, 1).await?;
//     assert_eq!(status, StatusCode::OK, "{:?}", result);
//     assert_eq!(result.data.len(), 1, "{:?}", result);
//     assert_eq!(
//         result.data[0][0].as_str().unwrap(),
//         "bad sql",
//         "{:?}",
//         result
//     );
//     assert_eq!(
//         result.data[0][1].as_u64().unwrap(),
//         ErrorCode::SyntaxException("").code().to_u64().unwrap(),
//         "{:?}",
//         result
//     );
//
//     assert!(
//         result.data[0][2]
//             .as_str()
//             .unwrap()
//             .to_lowercase()
//             .contains("bad"),
//         "{:?}",
//         result
//     );
//
//     Ok(())
// }

#[tokio::test(flavor = "current_thread")]
async fn test_active_sessions() -> anyhow::Result<()> {
    let conf = ConfigBuilder::create()
        .max_active_sessions(2)
        .off_log()
        .build();
    let _fixture = TestFixture::setup_with_config(&conf).await?;
    let ep = create_endpoint()?;
    let sql = "select sleep(1)";
    let json = serde_json::json!({"sql": sql.to_string(), "pagination": {"wait_time_secs": 1}});

    let mut handlers = vec![];
    for _ in 0..3 {
        handlers.push(post_json_to_endpoint(&ep, &json, HeaderMap::default()));
    }
    let mut results = try_join_all(handlers)
        .await?
        .into_iter()
        .map(|(_status, resp)| resp.error.map(|e| e.message).unwrap_or_default())
        .collect::<Vec<_>>();
    results.sort();
    let msg = "Failed to upgrade session: Current active sessions (2) has exceeded the max_active_sessions limit (2)";
    let expect = vec!["", "", msg];
    assert_eq!(results, expect);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_wait_time_secs() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let ep = create_endpoint()?;
    let sql = "select sleep(0.001)";
    let json = serde_json::json!({"sql": sql.to_string(), "pagination": {"wait_time_secs": 0}});

    let (status, result) = post_json_to_endpoint(&ep, &json, HeaderMap::default()).await?;
    assert_eq!(result.state, ExecuteStateKind::Starting, "{:?}", result);
    assert_eq!(status, StatusCode::OK, "{:?}", result);
    let query_id = &result.id;
    let next_uri = make_page_uri(query_id, 0);
    assert!(result.error.is_none(), "{:?}", result);
    assert_eq!(result.data.len(), 0, "{:?}", result);
    assert_eq!(result.next_uri, Some(next_uri.clone()), "{:?}", result);

    let mut uri = make_page_uri(query_id, 0);
    let mut num_row = 0;
    for _ in 1..300 {
        sleep(Duration::from_millis(10)).await;
        let (status, result) = get_uri_checked(&ep, &uri).await?;
        assert_eq!(status, StatusCode::OK, "{:?}", result);
        assert!(result.error.is_none(), "{:?}", result);
        num_row += result.data.len();
        match &result.next_uri {
            Some(next_uri) => {
                assert!(
                    matches!(
                        result.state,
                        ExecuteStateKind::Succeeded
                            | ExecuteStateKind::Running
                            | ExecuteStateKind::Starting
                    ),
                    "{:?}",
                    result
                );
                uri = next_uri.clone();
            }
            None => {
                assert_eq!(result.state, ExecuteStateKind::Succeeded, "{:?}", result);
                // assert!(result.schema.is_empty(), "{:?}", result);
                assert_eq!(num_row, 1, "{:?}", result);

                return Ok(());
            }
        }
    }
    unreachable!("'{}' run for more than 3 secs", sql);
}

#[tokio::test(flavor = "current_thread")]
async fn test_buffer_size() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let rows = 100;
    let sql = format!("select * from numbers({})", rows);

    for buf_size in [0, 99, 100, 101] {
        let json = serde_json::json!({"sql": sql.to_string(), "pagination": {"wait_time_secs": 1, "max_rows_in_buffer": buf_size}});
        let reply = TestHttpQueryRequest::new(json).fetch_total().await?;
        assert_eq!(
            reply.data().len(),
            rows,
            "buf_size={}, result={:?}",
            buf_size,
            reply,
        );
        assert_eq!(reply.last().0, StatusCode::OK, "{} {:?}", buf_size, reply);
    }

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_pagination() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let ep = create_endpoint()?;
    let sql = "select * from numbers(10)";
    let json = serde_json::json!({"sql": sql.to_string(), "pagination": {"wait_time_secs": 6   , "max_rows_per_page": 2}, "session": { "settings": {}}});

    let (status, result) = post_json_to_endpoint(&ep, &json, HeaderMap::default()).await?;
    assert_eq!(status, StatusCode::OK, "{:?}", result);
    let query_id = &result.id;
    let next_uri = make_page_uri(query_id, 1);
    assert!(result.error.is_none(), "{:?}", result);
    assert_eq!(result.data.len(), 2, "{:?}", result);
    assert_eq!(result.next_uri, Some(next_uri), "{:?}", result);
    assert!(!result.schema.is_empty(), "{:?}", result);

    // get page not expected
    let uri = make_page_uri(query_id, 6);
    let response = get_uri(&ep, &uri).await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND, "{:?}", result);
    let body = response.into_body().into_string().await.unwrap();
    assert_eq!(
        body,
        r#"{"error":{"code":404,"message":"Invalid page number: requested 6, current page is 1"}}"#
    );

    let mut next_uri = result.next_uri.clone().unwrap();

    for page in 1..5 {
        let (status, result) = get_uri_checked(&ep, &next_uri).await?;
        let msg = || format!("page {}: {:?}", page, result);
        assert_eq!(status, StatusCode::OK, "{:?}", msg());
        assert!(result.error.is_none(), "{:?}", msg());
        assert!(!result.schema.is_empty(), "{:?}", result);
        if page == 5 {
            expect_end(&ep, result).await?;
        } else {
            assert_eq!(result.data.len(), 2, "{:?}", msg());
            assert!(result.next_uri.is_some(), "{:?}", msg());
            next_uri = result.next_uri.clone().unwrap();
        }
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 5)]
async fn test_result_timeout() -> anyhow::Result<()> {
    let config = ConfigBuilder::create()
        .http_handler_result_timeout(5u64)
        .build();
    let _fixture = TestFixture::setup_with_config(&config).await?;

    let json = serde_json::json!({
        "sql": "SELECT * from numbers(5)",
        "pagination": {"wait_time_secs": 5,  "max_rows_per_page": 1,},
        "session": { "settings": {"http_handler_result_timeout_secs": "1"}}}
    );
    let mut req = TestHttpQueryRequest::new(json);
    let status = req.status().await;
    assert_eq!(
        (status.running_queries_count, status.inflight_queries_count),
        (0, 0)
    );
    let (status, result, _) = req.fetch_begin().await?;
    let query_status = req.status().await;
    assert_eq!(query_status.inflight_queries_count, 1);
    assert_eq!(status, StatusCode::OK, "{:?}", result);
    assert_eq!(result.data.len(), 1);

    sleep(std::time::Duration::from_secs(6)).await;
    let status = req.status().await;
    assert_eq!(
        (status.running_queries_count, status.inflight_queries_count),
        (0, 0)
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 5)]
async fn test_final_releases_inflight_query() -> anyhow::Result<()> {
    let config = ConfigBuilder::create()
        .http_handler_result_timeout(60u64)
        .build();
    let _fixture = TestFixture::setup_with_config(&config).await?;

    let json = serde_json::json!({
        "sql": "SELECT * from numbers(5)",
        "pagination": {"wait_time_secs": 5, "max_rows_per_page": 1},
        "session": { "settings": {"http_handler_result_timeout_secs": "60"}}}
    );
    let mut req = TestHttpQueryRequest::new(json);
    let (status, result, _) = req.fetch_begin().await?;
    assert_eq!(status, StatusCode::OK, "{:?}", result);
    assert_eq!(result.data.len(), 1);
    let final_uri = result.final_uri.clone().unwrap();

    wait_query_counts(&mut req, (0, 1)).await;

    let (status, result, _) = req.do_request(Method::GET, &final_uri).await?;
    let result = result.unwrap();
    assert_eq!(status, StatusCode::OK, "{:?}", result);
    assert!(result.next_uri.is_none(), "{:?}", result);
    assert_eq!(result.state, ExecuteStateKind::Succeeded, "{:?}", result);

    let status = req.status().await;
    assert_eq!(
        (status.running_queries_count, status.inflight_queries_count),
        (0, 0)
    );
    Ok(())
}

async fn wait_query_removed(req: &TestHttpQueryRequest, stats_uri: &str) -> anyhow::Result<()> {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let (status, _, _) = req.do_request(Method::GET, stats_uri).await?;
            if status == StatusCode::NOT_FOUND {
                break anyhow::Ok(());
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 5)]
async fn test_stopped_query_keeps_session_result_timeout() -> anyhow::Result<()> {
    let config = ConfigBuilder::create()
        .http_handler_result_timeout(1u64)
        .build();
    let _fixture = TestFixture::setup_with_config(&config).await?;

    // A session timeout above the server default is kept after the query stops, even before
    // page 0 is read: a client without heartbeats may come back for the result slowly.
    let mut req = TestHttpQueryRequest::new(serde_json::json!({
        "sql": "SELECT sleep(0.2)",
        "pagination": {"wait_time_secs": 0},
        "session": {"settings": {"http_handler_result_timeout_secs": "4"}},
    }));
    let (status, result, _) = req.fetch_begin().await?;
    assert_eq!(status, StatusCode::OK, "{result:?}");
    assert_eq!(result.result_timeout_secs, Some(4), "{result:?}");

    wait_query_counts(&mut req, (0, 1)).await;
    sleep(Duration::from_secs(2)).await;
    assert_eq!(req.status().await.inflight_queries_count, 1);

    let (status, page0, _) = req.fetch_next().await?;
    assert_eq!(status, StatusCode::OK);
    let page0 = page0.unwrap();
    assert_eq!(page0.state, ExecuteStateKind::Succeeded, "{page0:?}");
    assert_eq!(page0.data.len(), 1, "{page0:?}");
    assert_eq!(page0.result_timeout_secs, Some(4), "{page0:?}");

    wait_query_counts(&mut req, (0, 0)).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 5)]
async fn test_result_timeout_zero_keeps_running_query() -> anyhow::Result<()> {
    let config = ConfigBuilder::create()
        .http_handler_result_timeout(1u64)
        .build();
    let _fixture = TestFixture::setup_with_config(&config).await?;

    // 1. Session timeout = 0 keeps a running query alive past the 1s server default without polls,
    // advertises the non-zero server default (1s) for client heartbeats, and keeps the result.
    let mut running = TestHttpQueryRequest::new(serde_json::json!({
        "sql": "SELECT sleep(2)",
        "pagination": {"wait_time_secs": 0},
        "session": {"settings": {"http_handler_result_timeout_secs": "0"}},
    }));
    let (status, result, _) = running.fetch_begin().await?;
    assert_eq!(status, StatusCode::OK, "{result:?}");
    assert!(!result.state.is_stopped(), "{result:?}");
    assert_eq!(result.result_timeout_secs, Some(1), "{result:?}");

    sleep(Duration::from_millis(1500)).await;
    let final_resp = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let (status, resp, _) = running.fetch_next().await?;
            assert_eq!(status, StatusCode::OK);
            let resp = resp.unwrap();
            if resp.next_uri == resp.final_uri {
                break anyhow::Ok(resp);
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await??;
    assert_eq!(
        final_resp.state,
        ExecuteStateKind::Succeeded,
        "{final_resp:?}"
    );
    assert_eq!(final_resp.data.len(), 1, "{final_resp:?}");
    wait_query_counts(&mut running, (0, 0)).await;

    // 2. An abandoned timeout = 0 query is released after the 1s server default once it stops.
    let mut abandoned = TestHttpQueryRequest::new(serde_json::json!({
        "sql": "SELECT sleep(0.2)",
        "pagination": {"wait_time_secs": 0},
        "session": {"settings": {"http_handler_result_timeout_secs": "0"}},
    }));
    let (status, result, _) = abandoned.fetch_begin().await?;
    assert_eq!(status, StatusCode::OK, "{result:?}");
    let abandoned_stats = result.stats_uri.clone().unwrap();
    wait_query_counts(&mut abandoned, (0, 0)).await;
    wait_query_removed(&abandoned, &abandoned_stats).await?;

    // 3. An abandoned timeout = 0 query whose result buffer is full cannot go on without the
    // client, so it is killed once the 1s server default passes after the buffer filled.
    let mut full_buffer = TestHttpQueryRequest::new(serde_json::json!({
        "sql": "SELECT * FROM numbers(100000000)",
        "pagination": {"wait_time_secs": 0, "max_rows_in_buffer": 10, "max_rows_per_page": 5},
        "session": {"settings": {"http_handler_result_timeout_secs": "0"}},
    }));
    let (status, result, _) = full_buffer.fetch_begin().await?;
    assert_eq!(status, StatusCode::OK, "{result:?}");
    let full_buffer_stats = result.stats_uri.clone().unwrap();
    wait_query_counts(&mut full_buffer, (0, 0)).await;
    wait_query_removed(&full_buffer, &full_buffer_stats).await?;

    // 4. A global 0 is rejected: it would keep every abandoned query of the tenant running.
    let ep = create_endpoint()?;
    let (status, set_resp) =
        post_sql_to_endpoint(&ep, "SET GLOBAL http_handler_result_timeout_secs = 0", 30).await?;
    assert_eq!(status, StatusCode::OK, "{set_resp:?}");
    let error = set_resp
        .error
        .as_ref()
        .expect("a global 0 must be rejected");
    assert!(error.message.contains("not globally"), "{set_resp:?}");

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_system_tables() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let ep = create_endpoint()?;

    let sql = "select name from system.tables where database='system' order by name";

    let (status, result) = post_sql_to_endpoint(&ep, sql, 3).await?;
    let data = unwrap_data(&result.data, "");
    assert_eq!(status, StatusCode::OK, "{:?}", result);
    assert!(!data.is_empty(), "{:?}", result);

    let table_names = data.into_iter().flatten().collect::<Vec<_>>();

    let skipped = [
        "credits", // slow for ci (> 1s) and maybe flaky
        "metrics", // QueryError: "Prometheus recorder is not initialized yet"
        "tasks",   // need to connect grpc server, tested on sqllogic test
        "notifications",
        "notification_history",
        "task_history", // same with tasks
        "tracing",      // Could be very large.
    ];
    for table_name in table_names {
        if skipped.contains(&table_name) {
            continue;
        };
        let sql = format!("select * from system.{}", table_name);
        let (status, result) = post_sql_to_endpoint(&ep, &sql, 1)
            .await
            .map_err(|e| ErrorCode::Internal(format!("system.{}: {}", table_name, e.message())))?;
        let error_message = format!("{}: status={:?}, result={:?}", table_name, status, result);
        assert_eq!(status, StatusCode::OK, "{}", error_message);
        assert!(result.error.is_none(), "{}", error_message);
        assert_eq!(
            result.state,
            ExecuteStateKind::Succeeded,
            "{}",
            error_message
        );
        assert!(result.next_uri.is_some(), "{:?}", result);
        assert!(!result.schema.is_empty(), "{:?}", result);
    }

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_insert() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let route = create_endpoint()?;

    let sqls = vec![
        ("create table t(a int) engine=fuse", 0, 0),
        ("insert into t(a) values (1),(2)", 1, 2),
        ("select * from t", 2, 0),
    ];

    for (sql, data_len, rows_written) in sqls {
        let json = serde_json::json!({"sql": sql.to_string(), "pagination": {"wait_time_secs": 3}});
        let (status, result) = post_json_to_endpoint(&route, &json, HeaderMap::default()).await?;
        assert_eq!(status, StatusCode::OK, "{:?}", result);
        assert!(result.error.is_none(), "{:?}", result.error);
        assert_eq!(result.data.len(), data_len, "{:?}", result);
        assert_eq!(result.state, ExecuteStateKind::Succeeded, "{:?}", result);
        assert_eq!(
            result.stats.progresses.write_progress.rows, rows_written,
            "{:?}",
            result
        );
    }

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_catalog_apis() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;
    let ep = create_endpoint()?;

    let sql = "create table t1(a int)";
    let (status, result) = post_sql_to_endpoint(&ep, sql, 10).await?;
    assert_eq!(status, StatusCode::OK, "{:?}", result);
    assert!(result.error.is_none(), "{:?}", result);
    assert_eq!(result.state, ExecuteStateKind::Succeeded);

    let response = get_uri(&ep, "/v1/catalog/databases").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().into_string().await.unwrap();
    let body: catalog::list_databases::ListDatabasesResponse = serde_json::from_str(&body).unwrap();
    assert_eq!(body.databases.len(), 3);
    assert_eq!(body.databases[0].name, "system");
    assert_eq!(body.databases[1].name, "information_schema");
    assert_eq!(body.databases[2].name, "default");

    let response = get_uri(&ep, "/v1/catalog/databases/default/tables").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().into_string().await.unwrap();
    let body: catalog::list_database_tables::ListDatabaseTablesResponse =
        serde_json::from_str(&body).unwrap();
    assert_eq!(body.tables.len(), 1);
    assert_eq!(body.tables[0].name, "t1");

    let response = get_uri(&ep, "/v1/catalog/databases/default/tables/t1").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().into_string().await.unwrap();
    let body: catalog::get_database_table::GetDatabaseTableResponse =
        serde_json::from_str(&body).unwrap();
    assert_eq!(body.table.unwrap().name, "t1");

    let response = get_uri(&ep, "/v1/catalog/databases/default/tables/t1/fields").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().into_string().await.unwrap();
    let body: catalog::list_database_table_fields::ListDatabaseTableFieldsResponse =
        serde_json::from_str(&body).unwrap();
    assert_eq!(body.fields.len(), 1);
    assert_eq!(body.fields[0].name, "a");

    // Explicitly selecting the default catalog keeps the same schema result.
    let response = get_uri(
        &ep,
        "/v1/catalog/databases/default/tables/t1/fields?catalog=default",
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().into_string().await.unwrap();
    let body: catalog::list_database_table_fields::ListDatabaseTableFieldsResponse =
        serde_json::from_str(&body).unwrap();
    assert_eq!(body.fields.len(), 1);
    assert_eq!(body.fields[0].name, "a");

    let sql = "create view v1 as select a as b from t1";
    let (status, result) = post_sql_to_endpoint(&ep, sql, 10).await?;
    assert_eq!(status, StatusCode::OK, "{:?}", result);
    assert!(result.error.is_none(), "{:?}", result.error);
    assert_eq!(result.state, ExecuteStateKind::Succeeded);

    // Resolving a view remains opt-in because it requires planning the stored query.
    let response = get_uri(&ep, "/v1/catalog/databases/default/tables/v1/fields").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().into_string().await.unwrap();
    let body: catalog::list_database_table_fields::ListDatabaseTableFieldsResponse =
        serde_json::from_str(&body).unwrap();
    assert!(body.fields.is_empty());

    let response = get_uri(
        &ep,
        "/v1/catalog/databases/default/tables/v1/fields?resolve_view=true",
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().into_string().await.unwrap();
    let body: catalog::list_database_table_fields::ListDatabaseTableFieldsResponse =
        serde_json::from_str(&body).unwrap();
    assert_eq!(body.fields.len(), 1);
    assert_eq!(body.fields[0].name, "b");
    assert_eq!(body.fields[0].r#type, "Int32 NULL");

    let (status, result) = post_sql_to_endpoint(&ep, "drop view v1", 10).await?;
    assert_eq!(status, StatusCode::OK, "{:?}", result);
    assert!(result.error.is_none(), "{:?}", result.error);
    assert_eq!(result.state, ExecuteStateKind::Succeeded);

    let response = get_uri(&ep, "/v1/catalog/stats").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().into_string().await.unwrap();
    let body: catalog::stats::CatalogStatsResponse = serde_json::from_str(&body).unwrap();
    assert_eq!(body.tables, 1);
    assert_eq!(body.databases, 3);

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_user_apis() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ep = create_endpoint()?;

    let req = CreateUserRequest {
        name: "test_user".to_string(),
        hostname: Some("%".to_string()),
        auth_type: Some("double_sha1_password".to_string()),
        auth_string: Some("test_password".to_string()),
        default_role: None,
        default_warehouse: None,
        roles: None,
        grant_all: Some(true),
    };
    let response = post_uri(
        &ep,
        "/v1/users",
        &serde_json::to_value(req).unwrap(),
        HeaderMap::default(),
    )
    .await?;
    assert_eq!(response.status(), StatusCode::OK);

    let response = get_uri(&ep, "/v1/users").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().into_string().await.unwrap();
    let body: ListUsersResponse = serde_json::from_str(&body).unwrap();
    assert_eq!(body.users.len(), 1);
    assert_eq!(body.users[0].name, "test_user");
    assert_eq!(body.users[0].hostname, "%");
    assert_eq!(body.users[0].auth_type, "double_sha1_password");
    assert_eq!(body.users[0].disabled, false);

    // Like `system.users`, the list is limited to the caller unless it
    // holds a global GRANT privilege.
    let req = CreateUserRequest {
        name: "plain_user".to_string(),
        hostname: Some("%".to_string()),
        auth_type: Some("double_sha1_password".to_string()),
        auth_string: Some("plain_password".to_string()),
        default_role: None,
        default_warehouse: None,
        roles: None,
        grant_all: None,
    };
    let response = post_uri(
        &ep,
        "/v1/users",
        &serde_json::to_value(req).unwrap(),
        HeaderMap::default(),
    )
    .await?;
    assert_eq!(response.status(), StatusCode::OK);

    // A user with the same name on another host is a different user. SQL can
    // not create one any more, but meta may still hold legacy hostnames.
    UserApiProvider::instance()
        .create_user(
            &fixture.default_tenant(),
            UserInfo::new("plain_user", "other-host", AuthInfo::None),
            &CreateOption::Create,
        )
        .await?;

    for (user, password, visible) in [
        ("plain_user", "plain_password", "plain_user"),
        (
            "test_user",
            "test_password",
            "plain_user,plain_user,test_user",
        ),
    ] {
        let response = ep
            .call(
                Request::builder()
                    .uri("/v1/users".parse().unwrap())
                    .method(Method::GET)
                    .typed_header(headers::Authorization::basic(user, password))
                    .finish(),
            )
            .await
            .unwrap_or_else(|err| err.into_response());
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().into_string().await.unwrap();
        let body: ListUsersResponse = serde_json::from_str(&body).unwrap();
        let mut names: Vec<_> = body.users.iter().map(|user| user.name.as_str()).collect();
        names.sort();
        assert_eq!(names.join(","), visible, "as {user}");
    }
    Ok(())
}

async fn post_create_user(
    ep: &EndpointType,
    req: &CreateUserRequest,
    auth: impl Header,
) -> Result<StatusCode> {
    let response = ep
        .call(
            Request::builder()
                .uri("/v1/users".parse().unwrap())
                .method(Method::POST)
                .header(header::CONTENT_TYPE, "application/json")
                .typed_header(auth)
                .body(serde_json::to_vec(req)?),
        )
        .await
        .unwrap_or_else(|err| err.into_response());
    Ok(response.status())
}

// POST /v1/users must check the session like `CREATE USER` does, not only the roles granted
// to the authenticated user.
#[tokio::test(flavor = "current_thread")]
async fn test_create_user_api_checks_session() -> anyhow::Result<()> {
    let kid = "test_kid";
    let key_pair = RS256KeyPair::generate(2048)?.with_key_id(kid);
    let rsa_components = key_pair.public_key().to_components();
    let e = general_purpose::URL_SAFE_NO_PAD.encode(rsa_components.e);
    let n = general_purpose::URL_SAFE_NO_PAD.encode(rsa_components.n);
    let j =
        serde_json::json!({"keys": [ {"kty": "RSA", "kid": kid, "e": e, "n": n, } ] }).to_string();

    let server = MockServer::start().await;
    let json_path = "/jwks.json";
    let template = ResponseTemplate::new(200).set_body_raw(j, "application/json");
    Mock::given(method("GET"))
        .and(path(json_path))
        .respond_with(template)
        .expect(1..)
        .mount(&server)
        .await;

    let config = ConfigBuilder::create()
        .jwt_key_file(format!("http://{}{}", server.address(), json_path))
        .build();
    let _fixture = TestFixture::setup_with_config(&config).await?;

    let ep = create_endpoint()?;

    // jwt_admin is granted account_admin. The cases that need no JWT are in
    // tests/suites/0_stateless/18_rbac/18_0036_http_users_api.sh.
    for sql in [
        "create role reporting",
        "create user jwt_admin identified with jwt",
        "grant role account_admin to user jwt_admin",
        "grant role reporting to user jwt_admin",
    ] {
        let (status, result) = post_sql_to_endpoint(&ep, sql, 1).await?;
        assert_eq!(status, StatusCode::OK, "{sql}: {result:?}");
        assert!(result.error.is_none(), "{sql}: {result:?}");
    }

    let sign = |role: Option<&str>| -> anyhow::Result<String> {
        let now = Clock::now_since_epoch();
        let claims = JWTClaims {
            issued_at: Some(now),
            expires_at: Some(now + jwt_simple::prelude::Duration::from_secs(10)),
            invalid_before: Some(now),
            audiences: None,
            issuer: None,
            jwt_id: None,
            subject: Some("jwt_admin".to_string()),
            nonce: None,
            custom: CustomClaims {
                tenant_id: None,
                role: role.map(|role| role.to_string()),
                ensure_user: None,
            },
        };
        let token = key_pair.sign(claims)?;
        Ok(token)
    };
    let new_admin = |name: &str| CreateUserRequest {
        name: name.to_string(),
        hostname: None,
        auth_type: Some("sha256_password".to_string()),
        auth_string: Some("test_password".to_string()),
        default_role: Some(BUILTIN_ROLE_ACCOUNT_ADMIN.to_string()),
        default_warehouse: None,
        roles: Some(vec![BUILTIN_ROLE_ACCOUNT_ADMIN.to_string()]),
        grant_all: None,
    };

    // The `role` claim of a JWT restricts the session to that role.
    let bearer = headers::Authorization::bearer(&sign(Some("reporting"))?).unwrap();
    let status = post_create_user(&ep, &new_admin("by_restricted_jwt"), bearer).await?;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Without the `role` claim the granted account_admin is in effect.
    let bearer = headers::Authorization::bearer(&sign(None)?).unwrap();
    let status = post_create_user(&ep, &new_admin("by_admin_jwt"), bearer).await?;
    assert_eq!(status, StatusCode::OK);

    let response = get_uri(&ep, "/v1/users").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().into_string().await.unwrap();
    let body: ListUsersResponse = serde_json::from_str(&body).unwrap();
    let mut names = body
        .users
        .iter()
        .map(|user| user.name.as_str())
        .collect::<Vec<_>>();
    names.sort();
    assert_eq!(names, vec!["by_admin_jwt", "jwt_admin"]);

    // Databend Cloud console tokens carry no `role` claim. `ensure_user` grants
    // the member's role and makes it the default role on every login.
    let sign_console = |name: &str, role: &str| -> anyhow::Result<String> {
        let now = Clock::now_since_epoch();
        let claims = JWTClaims {
            issued_at: Some(now),
            expires_at: Some(now + jwt_simple::prelude::Duration::from_secs(10)),
            invalid_before: Some(now),
            audiences: None,
            issuer: None,
            jwt_id: None,
            subject: Some(name.to_string()),
            nonce: None,
            custom: CustomClaims {
                tenant_id: None,
                role: None,
                ensure_user: Some(EnsureUser {
                    default_role: Some(role.to_string()),
                    roles: Some(vec![role.to_string()]),
                }),
            },
        };
        key_pair.sign(claims)
    };
    let list_users = async |token: String| -> anyhow::Result<Vec<String>> {
        let response = ep
            .call(
                Request::builder()
                    .uri("/v1/users".parse()?)
                    .method(Method::GET)
                    .typed_header(headers::Authorization::bearer(&token)?)
                    .finish(),
            )
            .await?;
        assert_eq!(response.status(), StatusCode::OK);
        let body: ListUsersResponse = response.into_body().into_json().await?;
        let mut names: Vec<_> = body.users.into_iter().map(|user| user.name).collect();
        names.sort();
        Ok(names)
    };

    let member = sign_console("console_member", BUILTIN_ROLE_PUBLIC)?;
    assert_eq!(list_users(member.clone()).await?, vec!["console_member"]);
    let bearer = headers::Authorization::bearer(&member).unwrap();
    let status = post_create_user(&ep, &new_admin("by_console_member"), bearer).await?;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // The console creates or resets its default SQL user like this.
    let admin = sign_console("console_admin", BUILTIN_ROLE_ACCOUNT_ADMIN)?;
    let cloudapp = CreateUserRequest {
        name: "cloudapp".to_string(),
        hostname: None,
        auth_type: Some("double_sha1_password".to_string()),
        auth_string: Some("test_password".to_string()),
        default_role: None,
        default_warehouse: None,
        roles: None,
        grant_all: Some(true),
    };
    let bearer = headers::Authorization::bearer(&admin).unwrap();
    assert_eq!(
        post_create_user(&ep, &cloudapp, bearer).await?,
        StatusCode::OK
    );
    assert_eq!(list_users(admin).await?, vec![
        "by_admin_jwt",
        "cloudapp",
        "console_admin",
        "console_member",
        "jwt_admin",
    ]);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_role_apis() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;
    let ep = create_endpoint()?;

    let response = get_uri(&ep, "/v1/roles").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().into_string().await.unwrap();
    let body: ListRolesResponse = serde_json::from_str(&body).unwrap();
    assert_eq!(body.roles.len(), 2);
    assert_eq!(body.roles[0].name, BUILTIN_ROLE_ACCOUNT_ADMIN);
    assert_eq!(body.roles[1].name, BUILTIN_ROLE_PUBLIC);
    Ok(())
}

async fn check_response(response: Response) -> Result<(StatusCode, TestQueryResponse)> {
    let status = response.status();
    let body = response.into_body().into_string().await.unwrap();
    let result = serde_json::from_str::<TestQueryResponse>(&body);
    assert!(
        result.is_ok(),
        "body ='{}', result='{:?}'",
        body,
        result.err()
    );
    Ok((status, result?))
}

async fn get_uri(ep: &EndpointType, uri: &str) -> Response {
    let basic = headers::Authorization::basic("root", "");
    ep.call(
        Request::builder()
            .uri(uri.parse().unwrap())
            .method(Method::GET)
            .typed_header(basic)
            .finish(),
    )
    .await
    .unwrap_or_else(|err| err.into_response())
}

async fn get_uri_with_headers(ep: &EndpointType, uri: &str, headers: HeaderMap) -> Response {
    let basic = headers::Authorization::basic("root", "");
    let mut req = Request::builder()
        .uri(uri.parse().unwrap())
        .method(Method::GET)
        .typed_header(basic)
        .finish();
    req.headers_mut().extend(headers);

    ep.call(req).await.unwrap_or_else(|err| err.into_response())
}

async fn get_arrow_uri(
    ep: &EndpointType,
    uri: &str,
    headers: HeaderMap,
) -> anyhow::Result<(StatusCode, TestArrowQueryResponse)> {
    let basic = headers::Authorization::basic("root", "");
    let mut req = Request::builder()
        .uri(uri.parse().unwrap())
        .method(Method::GET)
        .typed_header(basic)
        .finish();
    req.headers_mut().extend(headers);

    let response = ep.call(req).await?;
    assert_eq!(
        response.header(HEADER_VERSION),
        Some(DATABEND_SEMVER.to_string().as_str())
    );

    let status = response.status();
    let body = response.into_body().into_vec().await?;
    Ok((status, decode_arrow_query_response(&body)?))
}

async fn post_uri(
    ep: &EndpointType,
    uri: &str,
    json: &serde_json::Value,
    headers: HeaderMap,
) -> Result<Response> {
    let content_type = "application/json";
    let body = serde_json::to_vec(&json)?;
    let basic = headers::Authorization::basic("root", "");

    let mut req = Request::builder()
        .uri(uri.parse().unwrap())
        .method(Method::POST)
        .header(header::CONTENT_TYPE, content_type)
        .typed_header(basic)
        .body(body);
    req.headers_mut().extend(headers);

    let response = ep
        .call(req)
        .await
        .map_err(|e| ErrorCode::Internal(e.to_string()))?;
    Ok(response)
}

async fn get_uri_checked(ep: &EndpointType, uri: &str) -> Result<(StatusCode, TestQueryResponse)> {
    let response = get_uri(ep, uri).await;
    check_response(response).await
}

async fn post_sql(sql: &str, wait_time_secs: u64) -> Result<(StatusCode, TestQueryResponse)> {
    let json = serde_json::json!({"sql": sql.to_string(), "pagination": {"wait_time_secs": wait_time_secs}});
    post_json(&json).await
}

pub fn create_endpoint() -> Result<EndpointType> {
    Ok(Route::new()
        .nest("/v1", query_route().around(json_response))
        .at("/v1_status", get(instance_status_handler)))
}

async fn post_json(json: &serde_json::Value) -> Result<(StatusCode, TestQueryResponse)> {
    let ep = create_endpoint()?;
    post_json_to_endpoint(&ep, json, HeaderMap::default()).await
}

async fn post_sql_to_endpoint(
    ep: &EndpointType,
    sql: &str,
    wait_time_secs: u64,
) -> Result<(StatusCode, TestQueryResponse)> {
    post_sql_to_endpoint_new_session(ep, sql, wait_time_secs, HeaderMap::default()).await
}

pub(super) async fn post_sql_to_endpoint_new_session(
    ep: &EndpointType,
    sql: &str,
    wait_time_secs: u64,
    headers: HeaderMap,
) -> Result<(StatusCode, TestQueryResponse)> {
    let json = serde_json::json!({ "sql": sql.to_string(), "pagination": {"wait_time_secs": wait_time_secs}, "session": { "settings": {}}});
    post_json_to_endpoint(ep, &json, headers).await
}

async fn post_json_to_endpoint(
    ep: &EndpointType,
    json: &serde_json::Value,
    headers: HeaderMap,
) -> Result<(StatusCode, TestQueryResponse)> {
    let uri = "/v1/query";
    let response = post_uri(ep, uri, json, headers).await?;
    check_response(response).await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_upload_to_existing_streaming_load_stage() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    // Seed metadata directly to simulate a stage created before the name was reserved.
    UserApiProvider::instance()
        .add_stage(
            &fixture.default_tenant(),
            StageInfo::new_internal_stage("_streaming_load"),
            false,
            Some(BUILTIN_ROLE_ACCOUNT_ADMIN),
        )
        .await?;

    let db = fixture.default_db_name();
    let table = format!("{db}.uploaded_data");
    fixture
        .execute_command(&format!("create database {db}"))
        .await?;
    fixture
        .execute_command(&format!("create table {table}(id int)"))
        .await?;

    let ep = create_endpoint()?;
    let response = ep
        .call(
            Request::builder()
                .uri("/v1/upload_to_stage".parse()?)
                .method(Method::PUT)
                .typed_header(headers::Authorization::basic("root", ""))
                .header("x-databend-stage-name", "_streaming_load")
                .header(header::CONTENT_TYPE, "multipart/form-data; boundary=test")
                .body(concat!(
                    "--test\r\n",
                    "Content-Disposition: form-data; name=\"upload\"; filename=\"data.csv\"\r\n\r\n",
                    "42\n",
                    "\r\n--test--\r\n"
                )),
        )
        .await?;
    let status = response.status();
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        response.into_body().into_string().await?
    );

    fixture.execute_command("list @_streaming_load").await?;
    fixture
        .execute_command(&format!(
            "copy into {table} from @_streaming_load FILE_FORMAT = (TYPE = CSV) PURGE = FALSE"
        ))
        .await?;
    fixture
        .execute_command(&format!(
            "insert into {table} from @_streaming_load FILE_FORMAT = (TYPE = CSV)"
        ))
        .await?;

    let sql = format!("select id, count(*) from {table} group by id");
    let (_, result) = post_sql_to_endpoint(&ep, &sql, 10).await?;
    assert!(result.error.is_none(), "{result:?}");
    assert_eq!(unwrap_data(&result.data, "NULL"), vec![vec!["42", "2"]]);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_auth_jwt() -> anyhow::Result<()> {
    let user_name = "test_user";

    let kid = "test_kid";
    let key_pair = RS256KeyPair::generate(2048)?.with_key_id(kid);
    let rsa_components = key_pair.public_key().to_components();
    let e = general_purpose::URL_SAFE_NO_PAD.encode(rsa_components.e);
    let n = general_purpose::URL_SAFE_NO_PAD.encode(rsa_components.n);
    let j =
        serde_json::json!({"keys": [ {"kty": "RSA", "kid": kid, "e": e, "n": n, } ] }).to_string();

    let server = MockServer::start().await;
    let json_path = "/jwks.json";
    // Create a mock on the server.
    let template = ResponseTemplate::new(200).set_body_raw(j, "application/json");
    Mock::given(method("GET"))
        .and(path(json_path))
        .respond_with(template)
        .expect(1..)
        // Mounting the mock on the mock server - it's now effective!
        .mount(&server)
        .await;

    // Setup mock jwks url
    let config = ConfigBuilder::create()
        .jwt_key_file(format!("http://{}{}", server.address(), json_path))
        .build();
    let _fixture = TestFixture::setup_with_config(&config).await?;

    let ep = create_endpoint()?;

    let now = Clock::now_since_epoch();
    let claims = JWTClaims {
        issued_at: Some(now),
        expires_at: Some(now + jwt_simple::prelude::Duration::from_secs(10)),
        invalid_before: Some(now),
        audiences: None,
        issuer: None,
        jwt_id: None,
        subject: Some(user_name.to_string()),
        nonce: None,
        custom: NoCustomClaims {},
    };

    let token = key_pair.sign(claims)?;
    let bear = headers::Authorization::bearer(&token).unwrap();
    assert_auth_failure(&ep, bear).await?;

    Ok(())
}

async fn assert_auth_failure(ep: &EndpointType, header: impl Header) -> Result<()> {
    let sql = "select 1";

    let json = serde_json::json!({"sql": sql.to_string()});

    let path = "/v1/query";
    let uri = format!("{}?wait_time_secs={}", path, 3);
    let content_type = "application/json";
    let body = serde_json::to_vec(&json)?;

    let response = ep
        .call(
            Request::builder()
                .uri(uri.parse().unwrap())
                .method(Method::POST)
                .header(header::CONTENT_TYPE, content_type)
                .typed_header(header)
                .body(body),
        )
        .await
        .unwrap();

    let status = response.status();
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    Ok(())
}

async fn assert_auth_current_user(
    ep: &EndpointType,
    user_name: &str,
    header: impl Header,
    host: &str,
) -> Result<()> {
    let sql = "select current_user()";

    let json = serde_json::json!({"sql": sql.to_string()});

    let path = "/v1/query";
    let uri = format!("{}?wait_time_secs={}", path, 3);
    let content_type = "application/json";
    let body = serde_json::to_vec(&json)?;

    let response = ep
        .call(
            Request::builder()
                .uri(uri.parse().unwrap())
                .method(Method::POST)
                .header(header::CONTENT_TYPE, content_type)
                .typed_header(header)
                .body(body),
        )
        .await
        .unwrap();

    let (_, resp) = check_response(response).await?;
    let v = unwrap_data(&resp.data, "");
    assert_eq!(v.len(), 1);
    assert_eq!(v[0].len(), 1);
    assert_eq!(
        v[0][0],
        serde_json::Value::String(format!("'{}'@'{}'", user_name, host))
    );
    Ok(())
}

async fn assert_auth_current_role(
    ep: &EndpointType,
    role_name: &str,
    header: impl Header,
) -> Result<()> {
    let sql = "select current_role()";

    let json = serde_json::json!({"sql": sql.to_string()});

    let path = "/v1/query";
    let uri = format!("{}?wait_time_secs={}", path, 3);
    let content_type = "application/json";
    let body = serde_json::to_vec(&json)?;

    let response = ep
        .call(
            Request::builder()
                .uri(uri.parse().unwrap())
                .method(Method::POST)
                .header(header::CONTENT_TYPE, content_type)
                .typed_header(header)
                .body(body),
        )
        .await
        .unwrap();

    let (_, resp) = check_response(response).await?;
    let v = unwrap_data(&resp.data, "");
    assert_eq!(v.len(), 1);
    assert_eq!(v[0].len(), 1);
    assert_eq!(v[0][0], serde_json::Value::String(role_name.to_string()));
    Ok(())
}

async fn assert_auth_current_role_with_role(
    ep: &EndpointType,
    role_name: &str,
    role: &str,
    header: impl Header,
) -> Result<()> {
    let sql = "select current_role()";

    let json = serde_json::json!({"sql": sql.to_string(), "session": {"role": role.to_string()}});

    let path = "/v1/query";
    let uri = format!("{}?wait_time_secs={}", path, 3);
    let content_type = "application/json";
    let body = serde_json::to_vec(&json)?;

    let response = ep
        .call(
            Request::builder()
                .uri(uri.parse().unwrap())
                .method(Method::POST)
                .header(header::CONTENT_TYPE, content_type)
                .typed_header(header)
                .body(body),
        )
        .await
        .unwrap();

    let (_, resp) = check_response(response).await?;
    let v = unwrap_data(&resp.data, "");
    assert_eq!(v.len(), 1);
    assert_eq!(v[0].len(), 1);
    assert_eq!(v[0][0], serde_json::Value::String(role_name.to_string()));
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_auth_jwt_with_create_user() -> anyhow::Result<()> {
    let user_name = "user1";

    let kid = "test_kid";
    let key_pair = RS256KeyPair::generate(2048)?.with_key_id(kid);
    let rsa_components = key_pair.public_key().to_components();
    let e = general_purpose::URL_SAFE_NO_PAD.encode(rsa_components.e);
    let n = general_purpose::URL_SAFE_NO_PAD.encode(rsa_components.n);
    let j =
        serde_json::json!({"keys": [ {"kty": "RSA", "kid": kid, "e": e, "n": n, } ] }).to_string();

    let server = MockServer::start().await;
    let json_path = "/jwks.json";
    // Create a mock on the server.
    let template = ResponseTemplate::new(200).set_body_raw(j, "application/json");
    Mock::given(method("GET"))
        .and(path(json_path))
        .respond_with(template)
        .expect(1..)
        // Mounting the mock on the mock server - it's now effective!
        .mount(&server)
        .await;

    // Setup mock jwt
    let config = ConfigBuilder::create()
        .jwt_key_file(format!("http://{}{}", server.address(), json_path))
        .build();
    let _fixture = TestFixture::setup_with_config(&config).await?;

    let ep = create_endpoint()?;

    let now = Clock::now_since_epoch();
    let claims = JWTClaims {
        issued_at: Some(now),
        expires_at: Some(now + jwt_simple::prelude::Duration::from_secs(10)),
        invalid_before: Some(now),
        audiences: None,
        issuer: None,
        jwt_id: None,
        subject: Some(user_name.to_string()),
        nonce: None,
        custom: CustomClaims {
            tenant_id: None,
            role: Some(BUILTIN_ROLE_ACCOUNT_ADMIN.to_string()),
            ensure_user: Some(EnsureUser::default()),
        },
    };

    let token = key_pair.sign(claims)?;
    let bearer = headers::Authorization::bearer(&token).unwrap();
    assert_auth_current_user(&ep, user_name, bearer.clone(), "%").await?;
    assert_auth_current_role(&ep, BUILTIN_ROLE_ACCOUNT_ADMIN, bearer.clone()).await?;
    // assert_auth_current_role_with_restricted_role(&ep, BUILTIN_ROLE_PUBLIC, BUILTIN_ROLE_PUBLIC, bearer).await?;
    assert_auth_current_role_with_role(&ep, BUILTIN_ROLE_PUBLIC, BUILTIN_ROLE_PUBLIC, bearer)
        .await?;

    Ok(())
}

// need to support local_addr, but axum_server do not have local_addr callback
#[tokio::test(flavor = "current_thread")]
async fn test_http_handler_tls_server() -> anyhow::Result<()> {
    let config = ConfigBuilder::create()
        .http_handler_tls_server_key(TEST_SERVER_KEY)
        .http_handler_tls_server_cert(TEST_SERVER_CERT)
        .build();
    let _fixture = TestFixture::setup_with_config(&config).await?;

    let address_str = format!("127.0.0.1:{}", get_free_tcp_port());
    let mut srv = HttpHandler::create();

    let listening = srv.start(address_str.parse()?).await?;

    // test cert is issued for "localhost"
    let url = format!("https://{}:{}/v1/query", TEST_CN_NAME, listening.port());
    let sql = "select * from system.tables limit 10";
    let json = serde_json::json!({"sql": sql.to_string()});
    // load cert
    let mut buf = Vec::new();
    File::open(TEST_CA_CERT)?.read_to_end(&mut buf)?;
    let cert = reqwest::Certificate::from_pem(&buf).unwrap();

    // kick off
    let client = reqwest::Client::builder()
        .add_root_certificate(cert)
        .build()
        .unwrap();
    let resp = client
        .post(&url)
        .json(&json)
        .basic_auth("root", Some(""))
        .send()
        .await;
    assert!(resp.is_ok(), "{:?}", resp.err());
    let resp = resp.unwrap();
    assert!(resp.status().is_success());
    let res = resp.json::<TestQueryResponse>().await;
    assert!(res.is_ok(), "{:?}", res);
    let res = res.unwrap();
    assert!(!res.data.is_empty(), "{:?}", res);

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_http_handler_tls_server_failed_case_1() -> anyhow::Result<()> {
    let config = ConfigBuilder::create()
        .http_handler_tls_server_key(TEST_SERVER_KEY)
        .http_handler_tls_server_cert(TEST_SERVER_CERT)
        .build();
    let _fixture = TestFixture::setup_with_config(&config).await?;

    let address_str = format!("127.0.0.1:{}", get_free_tcp_port());
    let mut srv = HttpHandler::create();

    let listening = srv.start(address_str.parse()?).await?;

    // test cert is issued for "localhost"
    let url = format!("https://{}:{}/v1/query", TEST_CN_NAME, listening.port());
    let sql = "select * from system.tables limit 10";
    let json = serde_json::json!({"sql": sql.to_string()});

    // kick off
    let client = reqwest::Client::builder().build().unwrap();
    let resp = client.post(&url).json(&json).send().await;
    assert!(resp.is_err(), "{:?}", resp.err());

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_func_object_keys() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let sqls = vec![
        (
            "CREATE TABLE IF NOT EXISTS objects_test1(id TINYINT, obj JSON, var VARIANT) Engine=Fuse;",
            0,
        ),
        (
            "INSERT INTO objects_test1 VALUES (1, parse_json('{\"a\": 1, \"b\": [1,2,3]}'), parse_json('{\"1\": 2}'));",
            1,
        ),
        (
            "SELECT id, object_keys(obj), object_keys(var) FROM objects_test1;",
            1,
        ),
    ];

    for (sql, data_len) in sqls {
        let json = serde_json::json!({"sql": sql.to_string(), "pagination": {"wait_time_secs": 3}});
        let reply = TestHttpQueryRequest::new(json).fetch_total().await?;
        let (status, result) = reply.last();
        assert_eq!(status, StatusCode::OK);
        assert!(result.error.is_none(), "{:?}", result.error);
        assert_eq!(reply.data().len(), data_len);
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_stream_error_returns_json_error() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let sqls = vec![
        "create or replace table t02(id int, c1 varchar)",
        "create or replace table t01(id int, c1 int)",
        "insert into t01 values(1,1),(2,2)",
        "insert into t02 values(1,1),(2,2)",
        "insert into t02 values(3,'a')",
    ];

    for sql in sqls {
        let json = serde_json::json!({"sql": sql, "pagination": {"wait_time_secs": 3}});
        let reply = TestHttpQueryRequest::new(json).fetch_total().await?;
        assert!(
            reply.error().is_none(),
            "setup SQL '{sql}' failed: {:?}",
            reply.error()
        );
    }

    let json = serde_json::json!({
        "sql": "select a.id from t01 a join t02 b on a.c1=b.c1",
        "pagination": {"wait_time_secs": 3, "max_rows_per_page": 1}
    });
    let reply = TestHttpQueryRequest::new(json).fetch_total().await?;
    assert_eq!(reply.state(), ExecuteStateKind::Failed);
    let error = reply.error().expect("query should return a JSON error");
    assert_eq!(error.code, 1006);
    assert_eq!(error.sql_state.as_deref(), Some("22000"));

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_multi_partition() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let sqls = vec![
        ("create table tb2(id int, c1 varchar) Engine=Fuse;", 0),
        ("insert into tb2 values(1, 'mysql'),(1, 'databend')", 1),
        ("insert into tb2 values(2, 'mysql'),(2, 'databend')", 1),
        ("insert into tb2 values(3, 'mysql'),(3, 'databend')", 1),
        ("select * from tb2;", 6),
    ];

    let wait_time_secs = 5;
    for (sql, data_len) in sqls {
        let json = serde_json::json!({"sql": sql.to_string(), "pagination": {"wait_time_secs": wait_time_secs}});
        let reply = TestHttpQueryRequest::new(json).fetch_total().await?;
        assert!(reply.error().is_none(), "{:?}", reply.error());
        assert_eq!(
            reply.state(),
            ExecuteStateKind::Succeeded,
            "SQL '{sql}' not finish after {wait_time_secs} secs"
        );
        assert_eq!(reply.data().len(), data_len);
    }

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_affect() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let sqls = vec![
        (
            serde_json::json!({"sql": "set max_threads=1", "session": {"settings": {"max_threads": "6", "timezone": "Asia/Shanghai"}}}),
            Some(QueryAffect::ChangeSettings {
                keys: vec!["max_threads".to_string()],
                values: vec!["1".to_string()],
                is_globals: vec![false],
            }),
            Some(HttpSessionConf {
                catalog: Some("default".to_string()),
                database: Some("default".to_string()),
                role: Some(BUILTIN_ROLE_ACCOUNT_ADMIN.to_string()),
                secondary_roles: None,
                settings: Some(BTreeMap::from([
                    ("max_threads".to_string(), "1".to_string()),
                    ("timezone".to_string(), "Asia/Shanghai".to_string()),
                ])),
                txn_state: Some(TxnState::AutoCommit),
                need_sticky: false,
                need_keep_alive: false,
                internal: None,
            }),
        ),
        (
            serde_json::json!({"sql": "unset timezone", "session": {"settings": {"max_threads": "6", "timezone": "Asia/Shanghai"}}}),
            Some(QueryAffect::ChangeSettings {
                keys: vec!["timezone".to_string()],
                values: vec!["UTC".to_string()],
                // TODO(liyz): consider to return the complete settings after set or unset
                is_globals: vec![false],
            }),
            Some(HttpSessionConf {
                catalog: Some("default".to_string()),
                database: Some("default".to_string()),
                role: Some(BUILTIN_ROLE_ACCOUNT_ADMIN.to_string()),
                secondary_roles: None,
                settings: Some(BTreeMap::from([(
                    "max_threads".to_string(),
                    "6".to_string(),
                )])),
                txn_state: Some(TxnState::AutoCommit),
                need_sticky: false,
                need_keep_alive: false,
                internal: None,
            }),
        ),
        (
            serde_json::json!({"sql":  "create database if not exists db2", "session": {"settings": {"max_threads": "6"}}}),
            None,
            Some(HttpSessionConf {
                catalog: Some("default".to_string()),
                database: Some("default".to_string()),
                role: Some(BUILTIN_ROLE_ACCOUNT_ADMIN.to_string()),
                secondary_roles: None,
                settings: Some(BTreeMap::from([(
                    "max_threads".to_string(),
                    "6".to_string(),
                )])),
                txn_state: Some(TxnState::AutoCommit),
                need_sticky: false,
                need_keep_alive: false,
                internal: None,
            }),
        ),
        (
            serde_json::json!({"sql":  "use db2", "session": {"settings": {"max_threads": "6"}}}),
            Some(QueryAffect::UseDB {
                name: "db2".to_string(),
            }),
            Some(HttpSessionConf {
                catalog: Some("default".to_string()),
                database: Some("db2".to_string()),
                role: Some(BUILTIN_ROLE_ACCOUNT_ADMIN.to_string()),
                secondary_roles: None,
                settings: Some(BTreeMap::from([(
                    "max_threads".to_string(),
                    "6".to_string(),
                )])),
                txn_state: Some(TxnState::AutoCommit),
                need_sticky: false,
                need_keep_alive: false,
                internal: None,
            }),
        ),
        (
            serde_json::json!({"sql": "set global max_threads=2", "session": {"settings": {"max_threads": "4", "timezone": "Asia/Shanghai"}}}),
            Some(QueryAffect::ChangeSettings {
                keys: vec!["max_threads".to_string()],
                values: vec!["2".to_string()],
                is_globals: vec![true],
            }),
            Some(HttpSessionConf {
                catalog: Some("default".to_string()),
                database: Some("default".to_string()),
                role: Some(BUILTIN_ROLE_ACCOUNT_ADMIN.to_string()),
                secondary_roles: None,
                // The session value has a higher priority than the global value.
                settings: Some(BTreeMap::from([
                    ("max_threads".to_string(), "4".to_string()),
                    ("timezone".to_string(), "Asia/Shanghai".to_string()),
                ])),
                txn_state: Some(TxnState::AutoCommit),
                need_sticky: false,
                need_keep_alive: false,
                internal: None,
            }),
        ),
    ];

    for (json, affect, session_conf) in sqls {
        let mut result = TestHttpQueryRequest::new(json.clone())
            .fetch_total()
            .await?
            .last();
        if let Some(s) = result.1.session.as_mut() {
            s.internal = None;
        }
        assert_eq!(result.0, StatusCode::OK, "{} {:?}", json, result.1.error);
        assert!(result.1.error.is_none(), "{} {:?}", json, result.1.error);
        assert_eq!(result.1.state, ExecuteStateKind::Succeeded, "{}", json);
        assert_eq!(result.1.affect, affect, "{}", json);
        let session = result.1.session.map(|s| HttpSessionConf { ..s });

        assert_eq!(session, session_conf, "{}", json);
    }

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_session_secondary_roles() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let route = create_endpoint()?;

    let json = serde_json::json!({"sql":  "SELECT 1", "session": {"secondary_roles": vec!["role1".to_string()]}});
    let (_, result) = post_json_to_endpoint(&route, &json, HeaderMap::default()).await?;
    assert!(result.error.is_none());
    assert_eq!(result.state, ExecuteStateKind::Succeeded);
    assert_eq!(
        result.session.unwrap().secondary_roles,
        Some(vec!["role1".to_string()])
    );

    let json = serde_json::json!({"sql":  "select 1", "session": {"role": BUILTIN_ROLE_PUBLIC, "secondary_roles": Vec::<String>::new()}});
    let (_, result) = post_json_to_endpoint(&route, &json, HeaderMap::default()).await?;
    assert!(result.error.is_none());
    assert_eq!(result.state, ExecuteStateKind::Succeeded);
    assert_eq!(result.session.unwrap().secondary_roles, Some(vec![]));

    let json = serde_json::json!({"sql":  "select 1", "session": {"role": BUILTIN_ROLE_PUBLIC}});
    let (_, result) = post_json_to_endpoint(&route, &json, HeaderMap::default()).await?;
    assert!(result.error.is_none());
    assert_eq!(result.state, ExecuteStateKind::Succeeded);
    assert_eq!(result.session.unwrap().secondary_roles, None);

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_auth_configured_user() -> anyhow::Result<()> {
    let user_name = "conf_user";
    let pass_word = "conf_user_pwd";
    let hash_method = PasswordHashMethod::DoubleSha1;
    let hash_value = hash_method.hash(pass_word.as_bytes());

    let user_config = UserConfig {
        name: user_name.to_string(),
        auth: UserAuthConfig {
            auth_type: "double_sha1_password".to_string(),
            auth_string: Some(hex::encode(hash_value)),
        },
    };

    let config = ConfigBuilder::create()
        .add_user(user_name, user_config)
        .build();
    let _fixture = TestFixture::setup_with_config(&config).await?;

    let mut req = TestHttpQueryRequest::new(serde_json::json!({"sql": "select current_user()"}))
        .with_basic_auth(user_name, pass_word);
    let resp = req.fetch_total().await?.data();
    let v = unwrap_data(&resp, "");

    assert_eq!(v.len(), 1);
    assert_eq!(v[0].len(), 1);
    assert_eq!(
        v[0][0],
        serde_json::Value::String(format!("'{}'@'%'", user_name))
    );

    Ok(())
}

/// Exercise the handler's error mapping, not the earlier authentication rejection.
#[tokio::test(flavor = "current_thread")]
async fn test_verify_invalidated_task_owner() -> anyhow::Result<()> {
    use databend_common_meta_app::schema::CreateOption;
    use databend_common_users::RoleCacheManager;
    use databend_query::servers::http::middleware::EndpointKind;
    use databend_query::servers::http::middleware::HTTPSessionMiddleware;
    use databend_query::servers::http::v1::verify_handler;
    use poem::middleware::CookieJarManager;

    let fixture = TestFixture::setup().await?;
    let tenant = fixture.default_tenant();
    let owner = RoleInfo::new("verify_owner", None);
    let created_on = owner.created_on.to_rfc3339_opts(SecondsFormat::Nanos, true);
    UserApiProvider::instance()
        .create_role(&tenant, owner, &CreateOption::Create)
        .await?;
    let mut req = TestHttpQueryRequest::new(serde_json::json!({}));
    req.headers.insert(
        HEADER_TASK_OWNER_ROLE,
        HeaderValue::from_static("verify_owner"),
    );
    req.headers
        .insert(HEADER_TASK_OWNER_ROLE_CREATED_ON, created_on.parse()?);
    req.ep = Route::new().at(
        "/v1/verify",
        poem::post(verify_handler)
            .before(move |req: Request| {
                let tenant = tenant.clone();
                async move {
                    UserApiProvider::instance()
                        .drop_role(&tenant, "verify_owner".into(), false)
                        .await
                        .unwrap();
                    RoleCacheManager::instance()
                        .force_reload(&tenant)
                        .await
                        .unwrap();
                    Ok(req)
                }
            })
            .with(HTTPSessionMiddleware::create(EndpointKind::Verify))
            .with(CookieJarManager::new())
            .around(json_response),
    );
    let response = req.do_request_raw(Method::POST, "/v1/verify").await?;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert!(
        !UserApiProvider::instance()
            .exists_role(&fixture.default_tenant(), "verify_owner".into())
            .await?
    );
    Ok(())
}

/// The service that runs cloud tasks authenticates as a configured user, here root, and sends the
/// owner role of the task: the request then has only the privileges of that role, and none of the
/// configured user's own.
#[tokio::test(flavor = "current_thread")]
async fn test_task_owner_role_execution() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    for sql in [
        "create role r1",
        "create role r2",
        "grant role r2 to role r1",
        "create database task_owner_db",
        "create table task_owner_db.t1(a int)",
        "create table task_owner_db.t2(a int)",
        "insert into task_owner_db.t1 values (1), (2), (3)",
        "insert into task_owner_db.t2 values (1)",
        "grant select on task_owner_db.t1 to role r2",
        "create user u1 identified by 'p1'",
        "grant role r1 to u1",
    ] {
        // As root with role account_admin, which then owns the objects.
        let reply = TestHttpQueryRequest::new(serde_json::json!({ "sql": sql }))
            .fetch_total()
            .await?;
        assert!(
            reply.last().1.error.is_none(),
            "{sql}: {:?}",
            reply.last().1.error
        );
    }
    let tenant = fixture.default_tenant();
    let created_on = |role: &RoleInfo| role.created_on.to_rfc3339_opts(SecondsFormat::Nanos, true);
    let r1 = UserApiProvider::instance()
        .get_role(&tenant, "r1".to_string())
        .await?;

    let owner_headers = |owner: Option<(&str, Option<String>)>| {
        let mut headers = HeaderMap::new();
        if let Some((name, created_on)) = owner {
            headers.insert(HEADER_TASK_OWNER_ROLE, HeaderValue::from_str(name).unwrap());
            if let Some(created_on) = created_on {
                headers.insert(
                    HEADER_TASK_OWNER_ROLE_CREATED_ON,
                    HeaderValue::from_str(&created_on).unwrap(),
                );
            }
        }
        headers
    };
    let request = |json: serde_json::Value, owner: Option<(&str, Option<String>)>| {
        TestHttpQueryRequest::new(json).with_headers(owner_headers(owner))
    };
    let sql = |sql: &str| serde_json::json!({ "sql": sql });
    let owner_r1 = Some(("r1", Some(created_on(&r1))));

    // The current user stays the authenticated user, the current role is the owner role, and
    // the privileges of the roles granted to the owner role apply. Results over several pages
    // are read with the owner role headers too.
    let json = serde_json::json!({
        "sql": "select current_user(), current_role(), a from task_owner_db.t1 order by a",
        "pagination": { "wait_time_secs": 1, "max_rows_per_page": 1 },
    });
    let reply = request(json, owner_r1.clone()).fetch_total().await?;
    assert!(reply.resps.len() > 1, "expect several pages");
    let resp = reply.data();
    assert_eq!(unwrap_data(&resp, ""), vec![
        vec!["'root'@'%'", "r1", "1"],
        vec!["'root'@'%'", "r1", "2"],
        vec!["'root'@'%'", "r1", "3"],
    ]);
    let resp = request(sql("show roles"), owner_r1.clone())
        .fetch_total()
        .await?
        .data();
    let mut roles = resp
        .iter()
        .map(|row| row[0].clone().unwrap())
        .collect::<Vec<_>>();
    roles.sort();
    assert_eq!(roles, vec!["public", "r1", "r2"]);

    // Without the owner role, root keeps all its privileges. With it, the privileges that the
    // owner role does not have are denied, global ones included.
    let reply = request(sql("select * from task_owner_db.t2"), None)
        .fetch_total()
        .await?;
    assert!(reply.last().1.error.is_none(), "{:?}", reply.last().1.error);
    for denied in [
        "select * from task_owner_db.t2",
        "create database task_owner_db2",
        "create role r3",
        "set role account_admin",
        "set global enable_task_owner_role_execution = 1",
    ] {
        let reply = request(sql(denied), owner_r1.clone()).fetch_total().await?;
        let error = reply.last().1.error.expect("must be denied");
        assert!(
            [ErrorCode::PERMISSION_DENIED, ErrorCode::INVALID_ROLE].contains(&error.code),
            "{denied}: {error:?}"
        );
    }

    // account_admin is bound by name only, and retains account_admin privileges such as
    // managing global network_policy, while enable_task_owner_role_execution requires SUPER
    // on the active current role rather than only via secondary roles.
    let owner_admin = Some(("account_admin", None));
    let resp = request(sql("select current_role()"), owner_admin.clone())
        .fetch_total()
        .await?
        .data();
    assert_eq!(unwrap_data(&resp, ""), vec![vec!["account_admin"]]);
    for stmt in [
        "create network policy task_owner_np allowed_ip_list=('127.0.0.0/8')",
        "set global network_policy = 'task_owner_np'",
        "unset global network_policy",
        "drop network policy task_owner_np",
    ] {
        let reply = request(sql(stmt), owner_admin.clone())
            .fetch_total()
            .await?;
        assert!(
            reply.last().1.error.is_none(),
            "{stmt}: {:?}",
            reply.last().1.error
        );
    }
    for secondary_only in [
        "set global enable_task_owner_role_execution = 1",
        "unset global enable_task_owner_role_execution",
    ] {
        let reply = request(
            serde_json::json!({
                "sql": secondary_only,
                "session": { "role": "public" },
            }),
            owner_admin.clone(),
        )
        .fetch_total()
        .await?;
        let error = reply
            .last()
            .1
            .error
            .expect("secondary role must not change upgrade switch");
        assert_eq!(
            error.code,
            ErrorCode::PERMISSION_DENIED,
            "{secondary_only}: {error:?}"
        );
    }

    // Only a configured user may send an owner role, and it must be the role the task was bound
    // to.
    let old_r2 = UserApiProvider::instance()
        .get_role(&tenant, "r2".to_string())
        .await?;
    for sql in ["drop role r2", "create role r2"] {
        let reply = TestHttpQueryRequest::new(serde_json::json!({ "sql": sql }))
            .fetch_total()
            .await?;
        assert_eq!(
            reply.state(),
            ExecuteStateKind::Succeeded,
            "{sql}: {:?}",
            reply.error()
        );
    }
    let new_r2 = UserApiProvider::instance()
        .get_role(&tenant, "r2".to_string())
        .await?;
    assert_ne!(created_on(&old_r2), created_on(&new_r2));
    for (user, owner, code) in [
        // u1 may use r1, but is not a configured user.
        (
            ("u1", "p1"),
            ("r1", Some(created_on(&r1))),
            ErrorCode::PERMISSION_DENIED,
        ),
        (("root", ""), ("r1", None), ErrorCode::INVALID_ROLE),
        (("root", ""), ("public", None), ErrorCode::INVALID_ROLE),
        (
            ("root", ""),
            ("no_such_role", Some(created_on(&r1))),
            ErrorCode::INVALID_ROLE,
        ),
        (
            ("root", ""),
            ("r1", Some("2001-01-01T00:00:00Z".to_string())),
            ErrorCode::INVALID_ROLE,
        ),
        // r2 was dropped and created again under the same name: it is another role.
        (
            ("root", ""),
            ("r2", Some(created_on(&old_r2))),
            ErrorCode::INVALID_ROLE,
        ),
    ] {
        for path in ["/v1/query", "/v1/verify"] {
            let resp = request(sql("select 1"), Some(owner.clone()))
                .with_basic_auth(user.0, user.1)
                .do_request_raw(Method::POST, path)
                .await?;
            assert_eq!(
                resp.status(),
                StatusCode::FORBIDDEN,
                "{path} {user:?} {owner:?}"
            );
            let body = resp.into_body().into_string().await?;
            let body: serde_json::Value = serde_json::from_str(&body)?;
            assert_eq!(
                body["error"]["code"], code,
                "{path} {user:?} {owner:?}: {body}"
            );
        }
    }

    // Verification returns the roles of the owner role, for the warehouse access check.
    let resp = request(sql(""), owner_r1.clone())
        .do_request_raw(Method::POST, "/v1/verify")
        .await?;
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value = serde_json::from_str(&resp.into_body().into_string().await?)?;
    assert_eq!(body["user"], "root");
    let roles = body["roles"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r.as_str().unwrap().to_string())
        .collect::<Vec<_>>();
    // r2, granted to r1, was dropped and created again above.
    assert!(roles.contains(&"r1".to_string()), "{roles:?}");
    assert!(!roles.contains(&"account_admin".to_string()), "{roles:?}");

    // A submitted query is killed with the owner role headers, by the user that submitted it.
    // Concurrent tasks sharing the same service user remain isolated from non-SUPER owner roles
    // in `system.processes` and `KILL`.
    let sleep_json = serde_json::json!({
        "sql": "select sleep(1) from numbers(10)",
        "pagination": { "wait_time_secs": 0 },
    });
    let mut v0_req = request(sleep_json.clone(), None);
    let (v0_status, v0_resp, _) = v0_req.fetch_begin().await?;
    assert_eq!(v0_status, StatusCode::OK);
    let v0_query_id = v0_resp.id.clone();
    let v0_kill_uri = v0_resp.kill_uri.as_deref().expect("v0 kill uri");

    let mut req = request(sleep_json, owner_r1.clone());
    let (status, resp, _) = req.fetch_begin().await?;
    assert_eq!(status, StatusCode::OK);
    assert!(resp.error.is_none(), "{:?}", resp.error);
    let r1_query_id = resp.id.clone();
    let kill_uri = resp.kill_uri.as_deref().expect("kill uri");
    let page_uri = resp.next_uri.as_deref().expect("next page");

    let visible_to_r1 = request(
        sql("select current_query_id from system.processes where current_query_id is not null"),
        owner_r1.clone(),
    )
    .fetch_total()
    .await?
    .data();
    let visible_r1_ids = visible_to_r1
        .iter()
        .filter_map(|row| row[0].clone())
        .collect::<Vec<_>>();
    assert!(
        !visible_r1_ids.contains(&v0_query_id),
        "r1 must not see V0 task query: {visible_r1_ids:?}"
    );
    assert!(
        !visible_r1_ids.contains(&r1_query_id),
        "r1 must not see another r1 task query: {visible_r1_ids:?}"
    );

    for target_id in [&v0_query_id, &r1_query_id] {
        let kill_reply = request(sql(&format!("kill query '{target_id}'")), owner_r1.clone())
            .fetch_total()
            .await?;
        let err = kill_reply
            .last()
            .1
            .error
            .expect("non-SUPER task must not kill other task queries");
        assert_eq!(err.code, ErrorCode::PERMISSION_DENIED, "{err:?}");
    }

    let visible_to_admin = request(
        sql("select current_query_id from system.processes where current_query_id is not null"),
        Some(("account_admin", None)),
    )
    .fetch_total()
    .await?
    .data();
    let visible_admin_ids = visible_to_admin
        .iter()
        .filter_map(|row| row[0].clone())
        .collect::<Vec<_>>();
    assert!(
        visible_admin_ids.contains(&v0_query_id) && visible_admin_ids.contains(&r1_query_id),
        "account_admin task must see tenant queries: {visible_admin_ids:?}"
    );
    let v0_killed = request(sql(""), None)
        .do_request_raw(Method::POST, v0_kill_uri)
        .await?;
    assert_eq!(v0_killed.status(), StatusCode::OK);

    // Even when the submission credential matches, malformed headers must not reach the handler.
    for (method, uri) in [(Method::GET, page_uri), (Method::POST, kill_uri)] {
        let invalid = request(sql(""), Some(("%GG", Some(created_on(&r1)))))
            .do_request_raw(method, uri)
            .await?;
        assert_eq!(invalid.status(), StatusCode::UNAUTHORIZED);
    }

    // An obsolete binding is still well formed: follow-ups and session maintenance do not
    // authorize a new statement for a configured user.
    let stale = Some(("r1", Some("2001-01-01T00:00:00Z".to_string())));
    let page = request(sql(""), stale.clone())
        .do_request_raw(Method::GET, page_uri)
        .await?;
    assert_eq!(page.status(), StatusCode::OK);
    let resp = request(sql(""), stale.clone())
        .do_request_raw(Method::POST, kill_uri)
        .await?;
    assert_eq!(resp.status(), StatusCode::OK);
    let heartbeat = request(serde_json::json!({ "node_to_queries": {} }), stale.clone())
        .do_request_raw(Method::POST, "/v1/session/heartbeat")
        .await?;
    assert_eq!(heartbeat.status(), StatusCode::OK);
    let logout = request(serde_json::json!({}), stale)
        .do_request_raw(Method::POST, "/v1/session/logout")
        .await?;
    assert_eq!(logout.status(), StatusCode::OK);

    // Non-configured users are rejected with 403 on polling and session maintenance too.
    let mut u1_req = TestHttpQueryRequest::new(serde_json::json!({
        "sql": "select sleep(1) from numbers(10)",
        "pagination": { "wait_time_secs": 0 },
    }))
    .with_basic_auth("u1", "p1");
    let (u1_status, u1_resp, _) = u1_req.fetch_begin().await?;
    assert_eq!(u1_status, StatusCode::OK);
    let u1_page_uri = u1_resp.next_uri.as_deref().expect("u1 next page");
    let u1_kill_uri = u1_resp.kill_uri.as_deref().expect("u1 kill uri");
    let u1_final_uri = u1_resp.final_uri.as_deref().expect("u1 final uri");

    for (method, uri, body) in [
        (Method::GET, u1_page_uri, serde_json::json!({})),
        (Method::POST, u1_kill_uri, serde_json::json!({})),
        (Method::POST, u1_final_uri, serde_json::json!({})),
        (
            Method::GET,
            "/v1/query/no_such_query_id",
            serde_json::json!({}),
        ),
        (
            Method::POST,
            "/v1/session/heartbeat",
            serde_json::json!({ "node_to_queries": {} }),
        ),
        (Method::POST, "/v1/session/logout", serde_json::json!({})),
    ] {
        let resp = request(body, owner_r1.clone())
            .with_basic_auth("u1", "p1")
            .do_request_raw(method, uri)
            .await?;
        assert_eq!(resp.status(), StatusCode::FORBIDDEN, "{uri}");
        let resp_body = resp.into_body().into_string().await?;
        let resp_body: serde_json::Value = serde_json::from_str(&resp_body)?;
        assert_eq!(
            resp_body["error"]["code"],
            ErrorCode::PERMISSION_DENIED,
            "{uri}: {resp_body}"
        );
    }

    // Without owner headers, u1 can still clean up its own query.
    let u1_killed = TestHttpQueryRequest::new(serde_json::json!({}))
        .with_basic_auth("u1", "p1")
        .do_request_raw(Method::POST, u1_kill_uri)
        .await?;
    assert_eq!(u1_killed.status(), StatusCode::OK);
    let u1_final = TestHttpQueryRequest::new(serde_json::json!({}))
        .with_basic_auth("u1", "p1")
        .do_request_raw(Method::POST, u1_final_uri)
        .await?;
    assert_eq!(u1_final.status(), StatusCode::OK);

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_txn_error() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;
    let wait_time_secs = 5;

    let json =
        serde_json::json!({"sql": "begin", "pagination": {"wait_time_secs": wait_time_secs}});
    let reply = TestHttpQueryRequest::new(json).fetch_total().await?;
    let last = reply.last().1;
    let session = last.session.unwrap();

    {
        let mut session = session.clone();
        if let Some(info) = &mut session.internal.as_mut() {
            info.last_node_id = Some("abc".to_string());
        }
        let json = serde_json::json!({
            "sql": "select 1",
            "session": session,
            "pagination": {"wait_time_secs": wait_time_secs}
        });
        let reply = TestHttpQueryRequest::new(json).fetch_total().await?;
        assert_eq!(reply.last().1.error.unwrap().code, 5111u16);
        assert!(reply.last().1.error.unwrap().message.contains("restart"),);
    }

    {
        let mut session = session.clone();
        if let Some(s) = &mut session.internal.as_mut() {
            s.last_node_id = Some("abc".to_string())
        }
        let json = serde_json::json!({
            "sql": "select 1",
            "session": session,
            "pagination": {"wait_time_secs": wait_time_secs}
        });
        let reply = TestHttpQueryRequest::new(json).fetch_total().await?;
        assert_eq!(reply.last().1.error.unwrap().code, 5111u16);
        let message = reply.last().1.error.unwrap().message;
        assert!(
            reply.last().1.error.unwrap().message.contains("restart"),
            "error message={}",
            message
        );
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_txn_finalize_without_draining_results() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let begin = TestHttpQueryRequest::new(serde_json::json!({"sql": "begin"}))
        .fetch_total()
        .await?
        .last()
        .1;
    assert_eq!(begin.state, ExecuteStateKind::Succeeded, "{begin:?}");

    let mut query = TestHttpQueryRequest::new(serde_json::json!({
        "sql": "select sleep(1)",
        "session": begin.session,
        "pagination": {"wait_time_secs": 0},
    }));
    let (status, first, _) = query.fetch_begin().await?;
    assert_eq!(status, StatusCode::OK, "{first:?}");
    assert!(!first.state.is_stopped(), "{first:?}");
    assert!(first.data.is_empty(), "{first:?}");
    let session = first.session.unwrap();
    assert_eq!(session.txn_state, Some(TxnState::Active));
    let final_uri = first.final_uri.unwrap();

    // Wait for execution to finish without requesting any result page.
    let stats_uri = first.stats_uri.unwrap();
    let state = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let response = query.do_request_raw(Method::GET, &stats_uri).await?;
            assert_eq!(response.status(), StatusCode::OK);
            let body: serde_json::Value =
                serde_json::from_slice(&response.into_body().into_vec().await?)?;
            let state: ExecuteStateKind = serde_json::from_value(body["state"].clone())?;
            if state.is_stopped() {
                break Ok::<_, anyhow::Error>(state);
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await??;
    assert_eq!(state, ExecuteStateKind::Succeeded);

    // The next statement may arrive before the client's background /final.
    let next = TestHttpQueryRequest::new(serde_json::json!({
        "sql": "select 1",
        "session": session,
    }))
    .fetch_total()
    .await?
    .last()
    .1;
    assert_eq!(next.state, ExecuteStateKind::Succeeded, "{next:?}");
    let next_session = next.session.unwrap();
    assert_eq!(next_session.txn_state, Some(TxnState::Active));

    // Neither a late /final nor a retry may republish the consumed key.
    for _ in 0..2 {
        let (status, finalized, _) = query.do_request(Method::GET, &final_uri).await?;
        assert_eq!(status, StatusCode::OK, "{finalized:?}");
        let finalized = finalized.unwrap();
        assert_eq!(finalized.state, ExecuteStateKind::Succeeded);
        assert!(finalized.session.is_none());
    }
    let stale = TestHttpQueryRequest::new(serde_json::json!({
        "sql": "select 2",
        "session": session,
    }))
    .fetch_total()
    .await?
    .last()
    .1;
    assert_eq!(stale.error.unwrap().code, ErrorCode::TRANSACTION_NOT_FOUND);

    let commit = TestHttpQueryRequest::new(serde_json::json!({
        "sql": "commit",
        "session": next_session,
    }))
    .fetch_total()
    .await?
    .last()
    .1;
    assert_eq!(commit.state, ExecuteStateKind::Succeeded, "{commit:?}");
    assert_eq!(
        commit.session.unwrap().txn_state,
        Some(TxnState::AutoCommit)
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_txn_planning_failure_allows_rollback() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;
    let begin = TestHttpQueryRequest::new(serde_json::json!({"sql": "begin"}))
        .fetch_total()
        .await?
        .last()
        .1;
    let failed = TestHttpQueryRequest::new(serde_json::json!({
        "sql": "1;", "session": begin.session,
    }))
    .fetch_total()
    .await?
    .last()
    .1;
    assert_eq!(failed.state, ExecuteStateKind::Failed, "{failed:?}");
    let session = failed.session.unwrap();
    assert_eq!(session.txn_state, Some(TxnState::Fail));
    let rollback = TestHttpQueryRequest::new(serde_json::json!({
        "sql": "rollback", "session": session,
    }))
    .fetch_total()
    .await?
    .last()
    .1;
    assert_eq!(rollback.state, ExecuteStateKind::Succeeded, "{rollback:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_txn_timeout() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;
    let wait_time_secs = 5;

    let json = serde_json::json!({"sql": "begin", "session": { "settings": {"idle_transaction_timeout_secs": "1"}}, "pagination": {"wait_time_secs": wait_time_secs}});
    let reply = TestHttpQueryRequest::new(json).fetch_total().await?;
    let last = reply.last().1;
    let session = last.session.unwrap();
    sleep(Duration::from_secs(3)).await;

    let last_query_id = session
        .internal
        .as_ref()
        .unwrap()
        .last_query_ids
        .first()
        .unwrap()
        .to_string();
    let json = serde_json::json!({
        "sql": "select 1",
        "session": session,
        "pagination": {"wait_time_secs": wait_time_secs}
    });
    let reply = TestHttpQueryRequest::new(json).fetch_total().await?;
    let response = reply.last().1;
    let error = response.error.unwrap();
    assert_eq!(error.code, 4051);
    assert_eq!(
        error.message,
        format!("Cannot resume transaction: no stored state for last_query_id {last_query_id}")
    );
    let session = response.session.unwrap();
    assert_eq!(session.txn_state, Some(TxnState::Fail));

    let json = serde_json::json!({
        "sql": "select 1",
        "session": session,
        "pagination": {"wait_time_secs": wait_time_secs}
    });
    let response = TestHttpQueryRequest::new(json)
        .fetch_total()
        .await?
        .last()
        .1;
    assert_eq!(response.error.unwrap().code, 4050);

    let json = serde_json::json!({
        "sql": "rollback",
        "session": response.session.unwrap(),
        "pagination": {"wait_time_secs": wait_time_secs}
    });
    let response = TestHttpQueryRequest::new(json)
        .fetch_total()
        .await?
        .last()
        .1;
    assert!(response.error.is_none());
    let session = response.session.unwrap();
    assert_eq!(session.txn_state, Some(TxnState::AutoCommit));

    let json = serde_json::json!({
        "sql": "select 1",
        "session": session,
        "pagination": {"wait_time_secs": wait_time_secs}
    });
    let response = TestHttpQueryRequest::new(json)
        .fetch_total()
        .await?
        .last()
        .1;
    assert!(response.error.is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_result_scan_cache_key_from_session() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let tenant = fixture.default_tenant();
    let tenant = tenant.tenant_name();

    async fn run(
        sql: &str,
        session: serde_json::Value,
        (user, password): (&str, &str),
    ) -> Result<TestHttpQueryFetchReply> {
        let json = serde_json::json!({
            "sql": sql,
            "session": session,
            "pagination": {"wait_time_secs": 5}
        });
        TestHttpQueryRequest::new(json)
            .with_basic_auth(user, password)
            .fetch_total()
            .await
    }

    fn assert_no_cache_key(reply: &TestHttpQueryFetchReply, case: &str) {
        let error = reply.error();
        assert!(
            error
                .as_ref()
                .is_some_and(|e| e.message.contains("No cache key found in current session")),
            "{case}: error={error:?}, data={:?}",
            reply.data()
        );
    }

    let root = ("root", "");
    let other_user = ("result_scan_user", "result_scan_password");

    let settings = serde_json::json!({"settings": {
        "enable_query_result_cache": "1",
        "query_result_cache_min_execute_secs": "0"
    }});
    for sql in [
        "create table t_result_scan(a int)",
        "insert into t_result_scan values (1), (2)",
        "create user result_scan_user identified by 'result_scan_password'",
        // Passes the privilege check on `system.result_scan`, so that only the cache key decides
        // whether this user can read a cached result.
        "grant select on *.* to result_scan_user",
    ] {
        let reply = run(sql, settings.clone(), root).await?;
        assert!(reply.error().is_none(), "{sql}: {:?}", reply.error());
    }

    let reply = run("select a from t_result_scan order by a", settings, root).await?;
    assert!(reply.error().is_none(), "{:?}", reply.error());
    let session = reply.last().1.session.unwrap();
    let cache_key = session
        .internal
        .clone()
        .unwrap()
        .last_query_result_cache_key;
    assert!(
        cache_key.starts_with(&gen_result_cache_prefix(tenant)),
        "{cache_key}"
    );

    let result_scan = "select a from result_scan(last_query_id()) order by a";
    let expected = vec![vec![Some("1".to_string())], vec![Some("2".to_string())]];

    let with_key = |key: &str| -> anyhow::Result<serde_json::Value> {
        let mut session = session.clone();
        session
            .internal
            .as_mut()
            .unwrap()
            .last_query_result_cache_key = key.to_string();
        Ok(serde_json::to_value(&session)?)
    };

    // The session state returned by the server works.
    let reply = run(result_scan, serde_json::to_value(&session)?, root).await?;
    assert!(reply.error().is_none(), "{:?}", reply.error());
    assert_eq!(reply.data(), expected);

    // The client's copy of the key only says that the last query has one: the server reads the
    // key from its own record, so a key changed by the client is not used.
    let digest = cache_key.rsplit('/').next().unwrap();
    for key in [
        format!("__fd_database/{tenant}/default"),
        gen_result_cache_meta_key("other_tenant", digest),
        format!("{cache_key}/x"),
    ] {
        let reply = run(result_scan, with_key(&key)?, root).await?;
        assert!(reply.error().is_none(), "key={key}: {:?}", reply.error());
        assert_eq!(reply.data(), expected, "key={key}");
    }

    // An empty key says that the last query has none.
    let reply = run(result_scan, with_key("")?, root).await?;
    assert_no_cache_key(&reply, "empty key");

    // A query with no record, such as one that ran on a node of an older version, has no key,
    // whatever key the client sends.
    let mut no_record = session.clone();
    no_record.internal.as_mut().unwrap().last_query_ids = vec!["query_without_record".to_string()];
    let reply = run(result_scan, serde_json::to_value(&no_record)?, root).await?;
    assert_no_cache_key(&reply, "no record");

    // The record belongs to the user who ran the query: another user who sends the same session
    // state cannot read the cached result.
    let mut session = session.clone();
    session.role = None;
    session.secondary_roles = None;
    let reply = run(result_scan, serde_json::to_value(&session)?, other_user).await?;
    assert_no_cache_key(&reply, "another user");

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_has_result_set() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let sqls = vec![
        ("create table tb2(id int, c1 varchar) Engine=Fuse;", false),
        ("insert into tb2 values(1, 'mysql'),(1, 'databend')", true),
        ("select * from tb2;", true),
    ];

    let wait_time_secs = 5;
    for (sql, has_result_set) in sqls {
        let json = serde_json::json!({"sql": sql.to_string(), "pagination": {"wait_time_secs": wait_time_secs}});
        let reply = TestHttpQueryRequest::new(json).fetch_total().await?;
        assert!(reply.error().is_none(), "{:?}", reply.error());
        assert_eq!(
            reply.state(),
            ExecuteStateKind::Succeeded,
            "SQL '{sql}' not finish after {wait_time_secs} secs"
        );
        assert_eq!(reply.last().1.has_result_set, Some(has_result_set));
    }

    Ok(())
}

// FIXME:
#[ignore]
#[tokio::test(flavor = "current_thread")]
async fn test_max_size_per_page() -> anyhow::Result<()> {
    let _fixture =
        TestFixture::setup_with_config(&ConfigBuilder::create().off_log().config()).await?;

    let sql = "select repeat('1', 1000) as a, repeat('2', 1000) from numbers(10000)";
    let wait_time_secs = 5;
    let json = serde_json::json!({"sql": sql.to_string(), "pagination": {"wait_time_secs": wait_time_secs}});
    let (_, reply, body) = TestHttpQueryRequest::new(json).fetch_begin().await?;
    assert!(reply.error.is_none(), "{:?}", reply.error);
    let target = (4_usize * 1024 * 1024) as f64;
    assert!(
        (0.9..1.1).contains(&(body.len() as f64 / target)),
        "body len {} rows {}",
        body.len(),
        reply.data.len()
    );
    Ok(())
}

// FIXME:
#[ignore]
#[tokio::test(flavor = "current_thread")]
async fn test_max_size_per_page_total_rows() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;
    // bytes_limit / rows_limit = 1024 * 1024 * 10 / 10000 = 1048.567
    let sql = "select repeat('1', 1050) as a from numbers(20000)";
    let wait_time_secs = 5;
    let json = serde_json::json!({"sql": sql.to_string(), "pagination": {"wait_time_secs": wait_time_secs}});
    let reply = TestHttpQueryRequest::new(json).fetch_total().await?;
    assert!(reply.error().is_none(), "{:?}", reply.error());
    assert_eq!(reply.resps.len(), 6);
    assert_eq!(reply.data().len(), 20000, "{:?}", reply.error());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_null_response() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    {
        let sql = "select NULL";
        let json = serde_json::json!({"sql": sql.to_string(), "session": {"settings": {"format_null_as_str": "1"}}});
        let mut req = TestHttpQueryRequest::new(json);
        let resp = req.fetch_total().await?.data();

        assert_eq!(resp.len(), 1);
        assert_eq!(resp[0].len(), 1);
        assert_eq!(resp[0][0].clone().unwrap_or_default(), "NULL");
    }

    {
        let sql = "select NULL";
        let json = serde_json::json!({"sql": sql.to_string(), "session": {"settings": {"format_null_as_str": "0"}}});
        let mut req = TestHttpQueryRequest::new(json);
        let resp = req.fetch_total().await?.data();

        assert_eq!(resp[0].len(), 1);
        assert_eq!(resp.len(), 1);
        assert_eq!(resp[0][0], None);
    }

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_driver_json_result_mode() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let display_json = serde_json::json!({
        "sql": "select to_date(1), unhex('78')",
        "session": {
            "settings": {
                "binary_output_format": "base64",
                "http_json_result_mode": "display"
            }
        }
    });
    let req = TestHttpQueryRequest::new(display_json);
    let (status, _, body) = req.do_request(Method::POST, "/v1/query").await?;
    assert_eq!(status, StatusCode::OK);

    let body: serde_json::Value = serde_json::from_str(&body)?;
    assert_eq!(body["settings"]["http_json_result_mode"], "display");
    assert_eq!(body["data"][0], serde_json::json!(["1970-01-02", "eA=="]));

    let driver_json = serde_json::json!({
        "sql": "select to_date(1), unhex('78')",
        "session": {
            "settings": {
                "binary_output_format": "base64",
                "http_json_result_mode": "driver"
            }
        }
    });
    let req = TestHttpQueryRequest::new(driver_json);
    let (status, _, body) = req.do_request(Method::POST, "/v1/query").await?;
    assert_eq!(status, StatusCode::OK);

    let body: serde_json::Value = serde_json::from_str(&body)?;
    assert_eq!(body["settings"]["http_json_result_mode"], "driver");
    assert_eq!(body["data"][0], serde_json::json!(["1", "78"]));

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_driver_json_result_mode_timestamp_tz_sub_hour_offset() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let driver_json = serde_json::json!({
        "sql": "select to_timestamp_tz('2021-12-20 17:01:01.123456 +05:45')",
        "session": {
            "settings": {
                "http_json_result_mode": "driver"
            }
        }
    });
    let req = TestHttpQueryRequest::new(driver_json);
    let (status, _, body) = req.do_request(Method::POST, "/v1/query").await?;
    assert_eq!(status, StatusCode::OK);

    let body: serde_json::Value = serde_json::from_str(&body)?;
    assert_eq!(body["settings"]["http_json_result_mode"], "driver");
    assert_eq!(
        body["data"][0],
        serde_json::json!(["1639998961123456 20700"])
    );

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_arrow_query_requires_result_format_version_body() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let mut headers = HeaderMap::new();
    headers.insert(
        header::ACCEPT,
        "application/vnd.apache.arrow.stream".parse().unwrap(),
    );

    let req =
        TestHttpQueryRequest::new(serde_json::json!({"sql": "select 1"})).with_headers(headers);
    let response = req.do_request_raw(Method::POST, "/v1/query").await?;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let body = response.into_body().into_string().await?;
    assert!(body.contains("arrow_result_version_max"), "{body}");

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_arrow_query_legacy_bendsql_python_ua_fallback() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let mut headers = HeaderMap::new();
    headers.insert(
        header::ACCEPT,
        "application/vnd.apache.arrow.stream".parse().unwrap(),
    );
    headers.insert(
        header::USER_AGENT,
        "databend-driver-python/0.33.7".parse().unwrap(),
    );

    let req =
        TestHttpQueryRequest::new(serde_json::json!({"sql": "select 1"})).with_headers(headers);
    let (status, response) = req.do_arrow_request(Method::POST, "/v1/query").await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response.num_rows, 1);
    assert_eq!(
        response
            .header
            .settings
            .clone()
            .and_then(|settings| settings.arrow_result_version),
        None
    );

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_arrow_query_negotiates_result_format_version_in_metadata() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let ep = create_endpoint()?;
    let mut login_headers = HeaderMap::new();
    login_headers.insert(
        HEADER_CLIENT_CAPABILITIES,
        HeaderValue::from_static("session_header"),
    );
    let login = post_uri(
        &ep,
        "/v1/session/login",
        &serde_json::json!({}),
        login_headers,
    )
    .await?;
    assert_eq!(login.status(), StatusCode::OK);
    let login: TestLoginResponse = serde_json::from_str(&login.into_body().into_string().await?)?;
    assert_eq!(login.version, DATABEND_SEMVER.to_string());
    assert!(!login.session_id.is_empty());

    let mut headers = HeaderMap::new();
    headers.insert(
        header::ACCEPT,
        "application/vnd.apache.arrow.stream".parse().unwrap(),
    );

    let req = TestHttpQueryRequest::new(serde_json::json!({
        "sql": "select 1",
        "arrow_result_version_max": login.server_max_arrow_result_version + 1
    }))
    .with_headers(headers);
    let (status, response) = req.do_arrow_request(Method::POST, "/v1/query").await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response.num_rows, 1);
    assert_eq!(
        response
            .header
            .settings
            .clone()
            .and_then(|settings| settings.arrow_result_version),
        Some(login.server_max_arrow_result_version)
    );

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_arrow_query_page_keeps_negotiated_result_format_version() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let mut headers = HeaderMap::new();
    headers.insert(
        header::ACCEPT,
        "application/vnd.apache.arrow.stream".parse().unwrap(),
    );

    let req = TestHttpQueryRequest::new(serde_json::json!({
        "sql": "select * from numbers(10)",
        "pagination": {"wait_time_secs": 6, "max_rows_per_page": 2},
        "arrow_result_version_max": 2
    }))
    .with_headers(headers.clone());
    let (status, response) = req.do_arrow_request(Method::POST, "/v1/query").await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        response
            .header
            .settings
            .clone()
            .and_then(|settings| settings.arrow_result_version),
        Some(2)
    );
    assert_eq!(
        response
            .header
            .settings
            .clone()
            .and_then(|settings| settings.arrow_features)
            .and_then(|features| features.decimal64),
        None
    );

    let ep = create_endpoint()?;
    let next_uri = response.header.next_uri.clone().expect("expected next uri");
    let final_uri = response
        .header
        .final_uri
        .clone()
        .expect("expected final uri");
    let response = get_arrow_uri(&ep, &next_uri, headers.clone()).await?;
    assert_eq!(response.0, StatusCode::OK);
    assert_eq!(
        response
            .1
            .header
            .settings
            .clone()
            .and_then(|settings| settings.arrow_result_version),
        Some(2)
    );
    assert_eq!(
        response
            .1
            .header
            .settings
            .clone()
            .and_then(|settings| settings.arrow_features)
            .and_then(|features| features.decimal64),
        None
    );

    let (status, response) = get_uri_checked(&ep, &final_uri).await?;
    assert_eq!(status, StatusCode::OK);
    assert!(response.next_uri.is_none());

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_arrow_query_page_rejects_unnegotiated_version_switch() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let ep = create_endpoint()?;
    let json = serde_json::json!({
        "sql": "select * from numbers(10)",
        "pagination": {"wait_time_secs": 6, "max_rows_per_page": 2}
    });
    let (status, response) = post_json_to_endpoint(&ep, &json, HeaderMap::default()).await?;
    assert_eq!(status, StatusCode::OK);

    let next_uri = response.next_uri.expect("expected next uri");
    let mut headers = HeaderMap::new();
    headers.insert(
        header::ACCEPT,
        "application/vnd.apache.arrow.stream".parse().unwrap(),
    );

    let final_uri = response.final_uri.unwrap();
    let response = get_uri_with_headers(&ep, &next_uri, headers).await;
    let (status, _) = get_uri_checked(&ep, &final_uri).await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = response.into_body().into_string().await?;
    assert!(
        body.contains("cannot switch from JSON to Arrow later"),
        "{body}"
    );

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_arrow_query_retry_rejects_unnegotiated_version_switch() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let ep = create_endpoint()?;
    let mut start_headers = HeaderMap::new();
    start_headers.insert(
        "x-databend-query-id",
        "json-to-arrow-retry".parse().unwrap(),
    );
    let json = serde_json::json!({
        "sql": "select * from numbers(10)",
        "pagination": {"wait_time_secs": 6, "max_rows_per_page": 2}
    });
    let (status, response) = post_json_to_endpoint(&ep, &json, start_headers.clone()).await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response.id, "json-to-arrow-retry");

    start_headers.insert(
        header::ACCEPT,
        "application/vnd.apache.arrow.stream".parse().unwrap(),
    );
    let final_uri = response.final_uri.unwrap();
    let response = post_uri(&ep, "/v1/query", &json, start_headers).await?;
    let (status, _) = get_uri_checked(&ep, &final_uri).await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = response.into_body().into_string().await?;
    assert!(
        body.contains("cannot switch from JSON to Arrow later"),
        "{body}"
    );

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_login_with_catalog() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;
    let ep = create_endpoint()?;

    let login = |body: serde_json::Value| {
        let ep = &ep;
        async move {
            let mut headers = HeaderMap::new();
            headers.insert(
                HEADER_CLIENT_CAPABILITIES,
                HeaderValue::from_static("session_header"),
            );
            let response = post_uri(ep, "/v1/session/login", &body, headers).await?;
            let status = response.status();
            let body = response.into_body().into_string().await?;
            anyhow::Ok((status, body))
        }
    };

    let (status, body) = login(serde_json::json!({"catalog": "default"})).await?;
    assert_eq!(status, StatusCode::OK, "{body}");

    let (status, body) =
        login(serde_json::json!({"catalog": "default", "database": "default"})).await?;
    assert_eq!(status, StatusCode::OK, "{body}");

    // An empty catalog falls back to the current catalog.
    let (status, body) = login(serde_json::json!({"catalog": "", "database": "default"})).await?;
    assert_eq!(status, StatusCode::OK, "{body}");

    let (status, body) =
        login(serde_json::json!({"catalog": "default", "database": "not_exists"})).await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    let (status, body) = login(serde_json::json!({"catalog": "not_exists"})).await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    let (status, body) =
        login(serde_json::json!({"catalog": "not_exists", "database": "default"})).await?;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_login_negotiates_arrow_without_issuing_tokens() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let ep = create_endpoint()?;
    let mut headers = HeaderMap::new();
    headers.insert(
        HEADER_CLIENT_CAPABILITIES,
        HeaderValue::from_static("session_header"),
    );
    let response = post_uri(&ep, "/v1/session/login", &serde_json::json!({}), headers).await?;
    assert_eq!(response.status(), StatusCode::OK);

    let session_id = response.headers()["x-databend-session-id"]
        .to_str()?
        .to_string();
    assert!(!session_id.is_empty());
    let body: serde_json::Value = response.into_body().into_json().await?;
    assert!(body.get("tokens").is_none(), "{body}");
    let login: TestLoginResponse = serde_json::from_value(body)?;
    assert_eq!(login.version, DATABEND_SEMVER.to_string());
    assert_eq!(login.session_id, session_id);
    assert!(login.server_max_arrow_result_version >= 1);
    if login.server_max_arrow_result_version >= 3 {
        assert_eq!(
            login
                .server_arrow_features
                .and_then(|features| features.decimal64),
            Some(true)
        );
    }

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_login_ignores_legacy_token_parameters_and_unknown_settings() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;
    let ep = create_endpoint()?;
    let body = serde_json::json!({"settings": {"unknown_client_setting": "1"}});

    for param in [
        "disable_session_token=true",
        "disable_session_token=false",
        "dsable_session_token=true",
    ] {
        let uri = format!("/v1/session/login?{param}");
        let response = post_uri(&ep, &uri, &body, HeaderMap::new()).await?;
        assert_eq!(response.status(), StatusCode::OK, "{param}");
        let login: serde_json::Value = response.into_body().into_json().await?;
        assert!(login.get("session_id").is_none(), "{login}");
        assert!(login.get("tokens").is_none(), "{login}");
    }

    // Like /v1/query, login still rejects invalid values for known settings.
    let invalid = serde_json::json!({"settings": {"max_threads": "not-a-number"}});
    let response = post_uri(&ep, "/v1/session/login", &invalid, HeaderMap::new()).await?;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_arrow_query_v3_defaults_decimal64_feature_enabled() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let mut headers = HeaderMap::new();
    headers.insert(
        header::ACCEPT,
        "application/vnd.apache.arrow.stream".parse().unwrap(),
    );

    let req = TestHttpQueryRequest::new(serde_json::json!({
        "sql": "select cast(1.23 as decimal(10, 2)) as d",
        "arrow_result_version_max": 3
    }))
    .with_headers(headers);
    let (status, response) = req.do_arrow_request(Method::POST, "/v1/query").await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response.num_rows, 1);
    assert_eq!(
        response.schema.field(0).data_type(),
        &ArrowDataType::Decimal64(10, 2)
    );
    assert_eq!(
        response
            .header
            .settings
            .clone()
            .and_then(|settings| settings.arrow_result_version),
        Some(3)
    );
    assert_eq!(
        response
            .header
            .settings
            .clone()
            .and_then(|settings| settings.arrow_features)
            .and_then(|features| features.decimal64),
        Some(true)
    );

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_arrow_query_v3_allows_disabling_decimal64_feature() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let mut headers = HeaderMap::new();
    headers.insert(
        header::ACCEPT,
        "application/vnd.apache.arrow.stream".parse().unwrap(),
    );

    let req = TestHttpQueryRequest::new(serde_json::json!({
        "sql": "select cast(1.23 as decimal(10, 2)) as d",
        "arrow_result_version_max": 3,
        "arrow_features": {
            "decimal64": false
        }
    }))
    .with_headers(headers);
    let (status, response) = req.do_arrow_request(Method::POST, "/v1/query").await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response.num_rows, 1);
    assert_eq!(
        response.schema.field(0).data_type(),
        &ArrowDataType::Decimal128(10, 2)
    );
    assert_eq!(
        response
            .header
            .settings
            .clone()
            .and_then(|settings| settings.arrow_result_version),
        Some(3)
    );
    assert_eq!(
        response
            .header
            .settings
            .clone()
            .and_then(|settings| settings.arrow_features)
            .and_then(|features| features.decimal64),
        None
    );

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_arrow_query_page_keeps_disabled_decimal64_feature() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let mut headers = HeaderMap::new();
    headers.insert(
        header::ACCEPT,
        "application/vnd.apache.arrow.stream".parse().unwrap(),
    );

    let req = TestHttpQueryRequest::new(serde_json::json!({
        "sql": "select cast(number + 123 as decimal(10, 2)) as d from numbers(10)",
        "pagination": {"wait_time_secs": 6, "max_rows_per_page": 2},
        "arrow_result_version_max": 3,
        "arrow_features": {
            "decimal64": false
        }
    }))
    .with_headers(headers.clone());
    let (status, response) = req.do_arrow_request(Method::POST, "/v1/query").await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        response.schema.field(0).data_type(),
        &ArrowDataType::Decimal128(10, 2)
    );
    assert_eq!(
        response
            .header
            .settings
            .clone()
            .and_then(|settings| settings.arrow_features)
            .and_then(|features| features.decimal64),
        None
    );

    let ep = create_endpoint()?;
    let next_uri = response.header.next_uri.clone().expect("expected next uri");
    let final_uri = response.header.final_uri.unwrap();
    let response = get_arrow_uri(&ep, &next_uri, headers).await?;
    let (status, _) = get_uri_checked(&ep, &final_uri).await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response.0, StatusCode::OK);
    assert_eq!(
        response.1.schema.field(0).data_type(),
        &ArrowDataType::Decimal128(10, 2)
    );
    assert_eq!(
        response
            .1
            .header
            .settings
            .clone()
            .and_then(|settings| settings.arrow_features)
            .and_then(|features| features.decimal64),
        None
    );

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_query_owner_with_sandbox_settings() -> anyhow::Result<()> {
    let mut config = ConfigBuilder::create().config();
    config.query.common.internal_enable_sandbox_tenant = true;
    let _fixture = TestFixture::setup_with_config(&config).await?;
    let mut owner = TestHttpQueryRequest::new(serde_json::json!({
        "sql": "select * from numbers(10)",
        "pagination": {"wait_time_secs": 1, "max_rows_per_page": 1},
        "session": {"settings": {"sandbox_tenant": "sandbox"}},
    }));
    let (status, query, _) = owner.fetch_begin().await?;
    assert_eq!(status, StatusCode::OK);
    assert!(query.error.is_none(), "{query:?}");
    // Query settings do not change the authenticated owner of later requests.
    for uri in [
        format!("/v1/query/{}", query.id),
        make_page_uri(&query.id, 0),
        query.final_uri.unwrap(),
    ] {
        let response = owner.do_request_raw(Method::GET, &uri).await?;
        assert_eq!(response.status(), StatusCode::OK, "{uri}");
    }
    Ok(())
}

fn attempt_request(
    query_id: &str,
    attempt: &str,
    sql: &str,
) -> anyhow::Result<TestHttpQueryRequest> {
    let mut request = TestHttpQueryRequest::new(serde_json::json!({
        "sql": sql,
        "pagination": {"wait_time_secs": 5},
    }));
    request.headers.insert(HEADER_QUERY_ID, query_id.parse()?);
    request
        .headers
        .insert(HEADER_QUERY_ATTEMPT, attempt.parse()?);
    Ok(request)
}

#[tokio::test(flavor = "current_thread")]
async fn test_query_attempt_recovery_does_not_execute_sql_again() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;
    let ep = create_endpoint()?;
    for sql in [
        "CREATE TABLE query_attempt_t (a INT)",
        "CREATE VIEW query_attempt_v AS SELECT a FROM query_attempt_t",
        "CREATE VIEW query_attempt_numbers_v AS SELECT number FROM numbers(1)",
        "CREATE SEQUENCE query_attempt_seq",
        // Only the built-in `system` database holds system tables.
        r#"CREATE DATABASE "SYSTEM""#,
        r#"CREATE TABLE "SYSTEM".query_attempt_mem (a INT) ENGINE = Memory"#,
    ] {
        let (status, created) =
            post_sql_to_endpoint_new_session(&ep, sql, 5, HeaderMap::new()).await?;
        assert_eq!(status, StatusCode::OK);
        assert!(created.error.is_none(), "{sql}: {created:?}");
    }
    let post = |query_id: &str, attempt: &str, sql: &str| {
        let request = attempt_request(query_id, attempt, sql);
        async move { request?.do_request_raw(Method::POST, "/v1/query").await }
    };
    let assert_refused = |response: Response| async move {
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body: serde_json::Value = response.into_body().into_json().await?;
        assert_eq!(
            body["error"]["code"],
            ErrorCode::QUERY_SUBMISSION_OUTCOME_UNKNOWN,
            "{body}"
        );
        anyhow::Ok(
            body["error"]["message"]
                .as_str()
                .unwrap_or_default()
                .to_string(),
        )
    };
    let insert = "INSERT INTO query_attempt_t VALUES (1)";

    // A retry with no retained submission must not run a statement with side effects.
    assert_refused(post("attempt-miss", "1", insert).await?).await?;

    // A retry of a retained submission gets its response instead of running it again.
    let response = post("attempt-test", "0", insert).await?;
    let first: TestQueryResponse = response.into_body().into_json().await?;
    assert_eq!(first.state, ExecuteStateKind::Succeeded, "{first:?}");
    let response = post("attempt-test", "1", insert).await?;
    assert_eq!(response.status(), StatusCode::OK);
    let recovered: TestQueryResponse = response.into_body().into_json().await?;
    assert_eq!(recovered.id, first.id);
    assert_eq!(recovered.next_uri, first.next_uri);
    assert!(recovered.session.is_some(), "{recovered:?}");

    // Once the client has closed it, the outcome is unknown again.
    let final_uri = first.final_uri.as_ref().unwrap();
    attempt_request("attempt-test", "0", insert)?
        .do_request_raw(Method::POST, final_uri)
        .await?;
    assert_refused(post("attempt-test", "2", insert).await?).await?;

    // A missed read-only query may run again.
    for (query_id, sql) in [
        (
            "attempt-read-only",
            "SELECT COUNT(*) + 1 FROM query_attempt_v JOIN query_attempt_t USING (a)",
        ),
        // A qualified name is a table, even if a CTE has its name.
        (
            "attempt-read-only-qualified",
            "WITH query_attempt_t AS (SELECT 5 AS a) \
             SELECT COUNT(*) + 1 FROM default.query_attempt_t",
        ),
    ] {
        let response = post(query_id, "1", sql).await?;
        assert_eq!(response.status(), StatusCode::OK, "{sql}");
        let replayed: TestQueryResponse = response.into_body().into_json().await?;
        assert_eq!(replayed.data, vec![vec![Some("2".to_string())]], "{sql}");
    }

    // One that does not parse never ran, and gets its syntax error.
    let response = post("attempt-syntax-error", "1", "SELECT 1 +").await?;
    assert_eq!(response.status(), StatusCode::OK);
    let failed: TestQueryResponse = response.into_body().into_json().await?;
    assert_eq!(
        failed.error.map(|err| err.code),
        Some(ErrorCode::SYNTAX_EXCEPTION)
    );

    // Anything else is refused before planning. What is found in stored
    // definitions or the catalog is not shown, as privileges are not checked yet.
    const HIDDEN: &str = "the statement cannot be shown to be replay safe";
    for (query_id, sql, reason) in [
        (
            "attempt-nextval",
            "SELECT nextval(query_attempt_seq)",
            "calls `nextval`",
        ),
        (
            "attempt-table-function",
            "SELECT * FROM fuse_snapshot('default', 'query_attempt_t')",
            "table function `fuse_snapshot`",
        ),
        (
            "attempt-nested-nextval",
            "SELECT * FROM numbers((SELECT nextval(query_attempt_seq)))",
            "table function `numbers`",
        ),
        (
            "attempt-hint",
            "SELECT /*+ SET_VAR(unquoted_ident_case_sensitive = 1) */ COUNT(*) FROM query_attempt_t",
            "it has hints",
        ),
        (
            "attempt-consume",
            "SELECT * FROM query_attempt_t WITH (consume = true)",
            "with options",
        ),
        (
            "attempt-materialized-cte",
            "WITH c AS MATERIALIZED (SELECT a FROM query_attempt_t) SELECT * FROM c",
            "materialized CTE",
        ),
        (
            "attempt-call",
            "CALL SYSTEM$SEARCH_TABLES('query_attempt')",
            "not a query",
        ),
        (
            "attempt-view-table-function",
            "SELECT * FROM query_attempt_numbers_v",
            HIDDEN,
        ),
        (
            "attempt-qualified-missing",
            "WITH query_attempt_c AS (SELECT 1 AS a) SELECT * FROM default.query_attempt_c",
            HIDDEN,
        ),
        (
            "attempt-user-system-db",
            r#"SELECT * FROM "SYSTEM".query_attempt_mem"#,
            HIDDEN,
        ),
        (
            "attempt-unknown-table",
            "SELECT * FROM query_attempt_missing",
            HIDDEN,
        ),
    ] {
        let message = assert_refused(post(query_id, "1", sql).await?).await?;
        assert!(message.contains(reason), "{sql}: {message}");
        if reason == HIDDEN {
            assert!(
                !message.contains("query_attempt") && !message.contains("numbers"),
                "{sql}: {message}"
            );
        }
    }

    for (sql, expected) in [
        ("SELECT COUNT(*) FROM query_attempt_t", "1"),
        ("SELECT nextval(query_attempt_seq)", "1"),
    ] {
        let (status, result) =
            post_sql_to_endpoint_new_session(&ep, sql, 5, HeaderMap::new()).await?;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(result.data, vec![vec![Some(expected.to_string())]], "{sql}");
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_query_attempt_retry_during_slow_initial_page() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;
    let request = |attempt| -> anyhow::Result<TestHttpQueryRequest> {
        let mut request = attempt_request("attempt-slow-initial-page", attempt, "SELECT sleep(5)")?;
        request.json["pagination"]["wait_time_secs"] = 3.into();
        request.json["session"] =
            serde_json::json!({"settings": {"http_handler_result_timeout_secs": "1"}});
        Ok(request)
    };
    let (first, retry) = (request("0")?, request("1")?);
    // The retry arrives while the first request waits for page 0, and waits
    // after it returns empty at 3 seconds. The query must not expire at 4,
    // before its row at 5.
    let (first, retry) = tokio::join!(first.do_request_raw(Method::POST, "/v1/query"), async {
        sleep(Duration::from_secs(1)).await;
        retry.do_request_raw(Method::POST, "/v1/query").await
    });
    let first: TestQueryResponse = first?.into_body().into_json().await?;
    let retry: TestQueryResponse = retry?.into_body().into_json().await?;
    assert!(first.data.is_empty(), "{first:?}");
    assert_eq!(retry.id, first.id);
    assert!(retry.error.is_none(), "{retry:?}");
    assert_eq!(retry.data.len(), 1, "{retry:?}");
    assert!(retry.session.is_some(), "{retry:?}");
    Ok(())
}

async fn run_in_session(
    sql: &str,
    session: &Option<HttpSessionConf>,
) -> anyhow::Result<TestQueryResponse> {
    let response = TestHttpQueryRequest::new(serde_json::json!({"sql": sql, "session": session}))
        .fetch_total()
        .await?
        .last()
        .1;
    assert!(response.error.is_none(), "{sql}: {response:?}");
    Ok(response)
}

/// Refusals made before the session is restored must leave it as the client
/// can continue it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_query_attempt_refusal_keeps_session() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;
    let refused = |response: Response| async move {
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body: serde_json::Value = response.into_body().into_json().await?;
        assert_eq!(
            body["error"]["code"],
            ErrorCode::QUERY_SUBMISSION_OUTCOME_UNKNOWN,
            "{body}"
        );
        anyhow::Ok(())
    };

    // In an active transaction, whose earlier statements may not have run.
    run_in_session("CREATE TABLE query_attempt_txn_t (a INT)", &None).await?;
    let begin = run_in_session("BEGIN", &None).await?;
    let insert =
        run_in_session("INSERT INTO query_attempt_txn_t VALUES (1)", &begin.session).await?;
    let mut retry = attempt_request("attempt-in-txn", "1", "SELECT 1")?;
    retry.json["session"] = serde_json::to_value(&insert.session)?;
    refused(retry.do_request_raw(Method::POST, "/v1/query").await?).await?;
    let commit = run_in_session("COMMIT", &insert.session).await?;
    assert_eq!(
        commit.session.unwrap().txn_state,
        Some(TxnState::AutoCommit)
    );
    let count = run_in_session("SELECT COUNT(*) FROM query_attempt_txn_t", &None).await?;
    assert_eq!(count.data, vec![vec![Some("1".to_string())]]);

    // In a worksheet session, which restoring without its internal state resets.
    let worksheet =
        |sql: &str, session: &serde_json::Value| -> anyhow::Result<TestHttpQueryRequest> {
            let mut request = TestHttpQueryRequest::new(serde_json::json!({
                "sql": sql,
                "pagination": {"wait_time_secs": 5},
                "session": session,
            }));
            request
                .headers
                .insert(header::USER_AGENT, "Mozilla/5.0".parse()?);
            request
                .headers
                .insert(HEADER_SESSION_ID, "query-attempt-worksheet".parse()?);
            Ok(request)
        };
    let mut session = serde_json::json!({});
    for sql in [
        "CREATE TEMP TABLE query_attempt_tmp (a INT)",
        "INSERT INTO query_attempt_tmp VALUES (1)",
    ] {
        let response = worksheet(sql, &session)?
            .do_request_raw(Method::POST, "/v1/query")
            .await?;
        let body: serde_json::Value = response.into_body().into_json().await?;
        assert!(body["error"].is_null(), "{sql}: {body}");
        session = body["session"].clone();
    }
    let mut retry = worksheet("SELECT 1", &serde_json::json!({"settings": {}}))?;
    retry
        .headers
        .insert(HEADER_QUERY_ID, "attempt-worksheet".parse()?);
    retry.headers.insert(HEADER_QUERY_ATTEMPT, "1".parse()?);
    refused(retry.do_request_raw(Method::POST, "/v1/query").await?).await?;
    let response = worksheet("SELECT COUNT(*) FROM query_attempt_tmp", &session)?
        .do_request_raw(Method::POST, "/v1/query")
        .await?;
    let body: serde_json::Value = response.into_body().into_json().await?;
    assert_eq!(body["data"], serde_json::json!([["1"]]), "{body}");

    // On a lost sticky node, where the original may have run.
    let mut retry = attempt_request("attempt-lost-sticky-node", "1", "SELECT 1")?;
    retry
        .headers
        .insert(HEADER_STICKY, "query-attempt-lost-node".parse()?);
    refused(retry.do_request_raw(Method::POST, "/v1/query").await?).await?;
    // A first send did not run there, and gets the error as before.
    retry.headers.remove(HEADER_QUERY_ATTEMPT);
    let response = retry.do_request_raw(Method::POST, "/v1/query").await?;
    let body: serde_json::Value = response.into_body().into_json().await?;
    assert_eq!(
        body["error"]["code"],
        ErrorCode::SESSION_NODE_LOST,
        "{body}"
    );
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_query_attempt_rejects_invalid_metadata() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;
    let mut request = TestHttpQueryRequest::new(serde_json::json!({"sql": "SELECT 1"}));
    request.headers.insert(HEADER_QUERY_ATTEMPT, "0".parse()?);
    let response = request.do_request_raw(Method::POST, "/v1/query").await?;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST, "no query id");

    let response = attempt_request("invalid-attempt-test", "+0", "SELECT 1")?
        .do_request_raw(Method::POST, "/v1/query")
        .await?;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_client_query_id_retry_checks_tenant_owner() -> anyhow::Result<()> {
    let config = ConfigBuilder::create().with_management_mode().config();
    let _fixture = TestFixture::setup_with_config(&config).await?;

    let mut headers = HeaderMap::new();
    headers.insert("x-databend-tenant", "owner-tenant".parse()?);
    headers.insert("x-databend-query-id", "owner-retry-query".parse()?);
    headers.insert(
        header::COOKIE,
        "cookie_enabled=true; session_id=owner-session".parse()?,
    );
    let mut owner = TestHttpQueryRequest::new(serde_json::json!({
        "sql": "show settings",
        "pagination": {"wait_time_secs": 1, "max_rows_per_page": 1},
    }))
    .with_headers(headers.clone());
    let (status, query, _) = owner.fetch_begin().await?;
    assert_eq!(status, StatusCode::OK);
    assert!(query.error.is_none(), "{query:?}");
    assert_eq!(query.id, "owner-retry-query");
    assert_eq!(query.data.len(), 1);

    // Matching usernames and session IDs must not allow a cross-tenant retry.
    headers.insert("x-databend-tenant", "other-tenant".parse()?);
    let other = TestHttpQueryRequest::new(owner.json.clone()).with_headers(headers.clone());
    let response = other.do_request_raw(Method::POST, "/v1/query").await?;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let body = response.into_body().into_string().await?;
    for secret in ["owner-tenant", "owner-session", "root"] {
        assert!(!body.contains(secret), "{body}");
    }

    // The owner can still retry, with either its original or a separate session.
    headers.insert("x-databend-tenant", "owner-tenant".parse()?);
    for cookie in [
        Some("cookie_enabled=true; session_id=owner-session"),
        None,
        Some("cookie_enabled=true; session_id=other-session"),
    ] {
        headers.remove(header::COOKIE);
        if let Some(cookie) = cookie {
            headers.insert(header::COOKIE, cookie.parse()?);
        }
        let retry = TestHttpQueryRequest::new(owner.json.clone()).with_headers(headers.clone());
        let response = retry.do_request_raw(Method::POST, "/v1/query").await?;
        assert_eq!(response.status(), StatusCode::OK);
        let response: TestQueryResponse = response.into_body().into_json().await?;
        assert!(response.error.is_none(), "{response:?}");
        assert_eq!(response.id, query.id);
        assert_eq!(response.data, query.data);
    }
    let response = owner
        .do_request_raw(Method::POST, query.final_uri.as_ref().unwrap())
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_query_owner_tenant_isolation() -> anyhow::Result<()> {
    let config = ConfigBuilder::create().with_management_mode().config();
    let _fixture = TestFixture::setup_with_config(&config).await?;

    let cookie = "cookie_enabled=true; session_id=owner-session";
    let mut headers = HeaderMap::new();
    headers.insert("x-databend-tenant", "owner-tenant".parse()?);
    headers.insert(header::COOKIE, cookie.parse()?);
    let mut owner = TestHttpQueryRequest::new(serde_json::json!({
        "sql": "show settings",
        "pagination": {"wait_time_secs": 1, "max_rows_per_page": 1},
    }))
    .with_headers(headers.clone());
    let (status, query, _) = owner.fetch_begin().await?;
    assert_eq!(status, StatusCode::OK);
    assert!(query.error.is_none(), "{query:?}");

    // Same username and same client session ID, but a different tenant.
    headers.insert("x-databend-tenant", "other-tenant".parse()?);
    let mut other = TestHttpQueryRequest::new(serde_json::json!({})).with_headers(headers);
    for (method, suffix) in [
        (Method::GET, ""),
        (Method::GET, "/page/0"),
        (Method::GET, "/kill"),
        (Method::POST, "/kill"),
        (Method::GET, "/final"),
        (Method::POST, "/final"),
    ] {
        let response = other
            .do_request_raw(method, &format!("/v1/query/{}{suffix}", query.id))
            .await?;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let body = response.into_body().into_string().await?;
        for secret in ["owner-tenant", "owner-session", "root"] {
            assert!(!body.contains(secret), "{body}");
        }
    }
    other.json =
        serde_json::json!({"node_to_queries": {query.node_id.clone(): [query.id.clone()]}});
    let response = other
        .do_request_raw(Method::POST, "/v1/session/heartbeat")
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    let body: serde_json::Value = response.into_body().into_json().await?;
    assert_eq!(body["queries_to_remove"], serde_json::json!([query.id]));

    // The denied close requests did not close the original query.
    let response = owner
        .do_request_raw(Method::GET, &make_page_uri(&query.id, 0))
        .await?;
    assert_eq!(response.status(), StatusCode::OK);

    // Side-channel access needs the same tenant and user, not the same session.
    let mut side_channel = TestHttpQueryRequest::new(serde_json::json!({}));
    side_channel
        .headers
        .insert("x-databend-tenant", "owner-tenant".parse()?);
    for cookie in [None, Some("cookie_enabled=true; session_id=other-session")] {
        if let Some(cookie) = cookie {
            side_channel.headers.insert(header::COOKIE, cookie.parse()?);
        }
        let response = side_channel
            .do_request_raw(Method::GET, &format!("/v1/query/{}", query.id))
            .await?;
        assert_eq!(response.status(), StatusCode::OK);
        side_channel.json =
            serde_json::json!({"node_to_queries": {query.node_id.clone(): [query.id.clone()]}});
        let response = side_channel
            .do_request_raw(Method::POST, "/v1/session/heartbeat")
            .await?;
        assert_eq!(response.status(), StatusCode::OK);
        let body: serde_json::Value = response.into_body().into_json().await?;
        assert_eq!(body["queries_to_remove"], serde_json::json!([]));
        for suffix in ["/page/0", "/final"] {
            let response = side_channel
                .do_request_raw(Method::GET, &format!("/v1/query/{}{suffix}", query.id))
                .await?;
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        }
    }
    let response = side_channel
        .do_request_raw(Method::POST, &format!("/v1/query/{}/kill", query.id))
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    let response = owner
        .do_request_raw(Method::POST, query.final_uri.as_ref().unwrap())
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_arrow_query_page_keeps_negotiated_decimal64_feature() -> anyhow::Result<()> {
    let _fixture = TestFixture::setup().await?;

    let mut headers = HeaderMap::new();
    headers.insert(
        header::ACCEPT,
        "application/vnd.apache.arrow.stream".parse().unwrap(),
    );

    let req = TestHttpQueryRequest::new(serde_json::json!({
        "sql": "select * from numbers(10)",
        "pagination": {"wait_time_secs": 6, "max_rows_per_page": 2},
        "arrow_result_version_max": 3
    }))
    .with_headers(headers.clone());
    let (status, response) = req.do_arrow_request(Method::POST, "/v1/query").await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        response
            .header
            .settings
            .clone()
            .and_then(|settings| settings.arrow_features)
            .and_then(|features| features.decimal64),
        Some(true)
    );

    let ep = create_endpoint()?;
    let next_uri = response.header.next_uri.clone().expect("expected next uri");
    let final_uri = response.header.final_uri.unwrap();
    let response = get_arrow_uri(&ep, &next_uri, headers).await?;
    let (status, _) = get_uri_checked(&ep, &final_uri).await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response.0, StatusCode::OK);
    assert_eq!(
        response
            .1
            .header
            .settings
            .clone()
            .and_then(|settings| settings.arrow_features)
            .and_then(|features| features.decimal64),
        Some(true)
    );

    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_upload_to_stage_rejected_in_management_mode() -> anyhow::Result<()> {
    let config = ConfigBuilder::create().with_management_mode().config();
    let _fixture = TestFixture::setup_with_config(&config).await?;

    let ep = create_endpoint()?;
    let response = ep
        .call(
            Request::builder()
                .uri("/v1/upload_to_stage".parse()?)
                .method(Method::PUT)
                .typed_header(headers::Authorization::basic("root", ""))
                .header("x-databend-stage-name", "~")
                .header(header::CONTENT_TYPE, "multipart/form-data; boundary=test")
                .body(concat!(
                    "--test\r\n",
                    "Content-Disposition: form-data; name=\"upload\"; filename=\"data.csv\"\r\n\r\n",
                    "42\n",
                    "\r\n--test--\r\n"
                )),
        )
        .await?;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let body = response.into_body().into_string().await?;
    assert!(body.contains("management-mode"), "{body}");

    Ok(())
}
