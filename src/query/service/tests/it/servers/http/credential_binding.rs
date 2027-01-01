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

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE;
use databend_common_base::headers::HEADER_CLIENT_CAPABILITIES;
use databend_common_base::headers::HEADER_SESSION;
use databend_common_base::headers::HEADER_TENANT;
use databend_common_config::InnerConfig;
use databend_common_config::MetaServiceCache;
use databend_query::test_kits::ConfigBuilder;
use databend_query::test_kits::TestFixture;
use headers::HeaderMapExt;
use http::HeaderMap;
use http::HeaderValue;
use http::Method;
use http::StatusCode;
use poem::Endpoint;
use poem::Request;
use poem::Response;
use poem::Route;
use serde_json::json;

use super::http_query_handlers::TestQueryResponse;
use super::http_query_handlers::create_endpoint;
use super::http_query_handlers::post_sql_to_endpoint_new_session;

/// The test config without the watched copies of users and global settings (`user` and
/// `setting` in `cache.meta_service_caches`): these tests check a login right after `ALTER USER`,
/// `DROP USER` or `SET GLOBAL network_policy`, which the copies see only after the watch delay.
fn config() -> InnerConfig {
    let mut config = ConfigBuilder::create().build();
    config
        .cache
        .meta_service_caches
        .retain(|cache| !matches!(cache, MetaServiceCache::User | MetaServiceCache::Setting));
    config
}

async fn setup(config: InnerConfig) -> anyhow::Result<TestFixture> {
    Ok(TestFixture::setup_with_config(&config).await?)
}

fn basic_headers(user: &str, password: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.typed_insert(headers::Authorization::basic(user, password));
    headers
}

async fn request(
    ep: &Route,
    method: Method,
    uri: &str,
    headers: HeaderMap,
    body: serde_json::Value,
) -> Response {
    let mut req = Request::builder()
        .method(method)
        .uri(uri.parse().unwrap())
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(serde_json::to_vec(&body).unwrap());
    req.headers_mut().extend(headers);
    ep.call(req).await.unwrap_or_else(|err| err.into_response())
}

async fn start(ep: &Route, headers: HeaderMap) -> anyhow::Result<TestQueryResponse> {
    start_query(ep, headers, "SELECT * FROM numbers(5)").await
}

async fn start_query(
    ep: &Route,
    headers: HeaderMap,
    sql: &str,
) -> anyhow::Result<TestQueryResponse> {
    let response = request(
        ep,
        Method::POST,
        "/v1/query",
        headers,
        json!({
            "sql": sql,
            "pagination": {"wait_time_secs": 5, "max_rows_per_page": 1},
            "session": {"settings": {"http_handler_result_timeout_secs": "60"}}
        }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let result: TestQueryResponse = response.into_body().into_json().await?;
    assert!(result.error.is_none(), "{result:?}");
    assert_eq!(result.data.len(), 1);
    Ok(result)
}

async fn admin_sql(ep: &Route, sql: &str) -> anyhow::Result<()> {
    let (status, result) = post_sql_to_endpoint_new_session(ep, sql, 5, HeaderMap::new()).await?;
    assert_eq!(status, StatusCode::OK);
    assert!(result.error.is_none(), "{result:?}");
    assert_eq!(result.state.to_string(), "Succeeded");
    Ok(())
}

async fn get(ep: &Route, uri: &str, headers: HeaderMap) -> StatusCode {
    request(ep, Method::GET, uri, headers, json!(null))
        .await
        .status()
}

async fn submit(ep: &Route, headers: HeaderMap) -> StatusCode {
    let body = json!({"sql": "SELECT 1", "pagination": {"wait_time_secs": 5}});
    request(ep, Method::POST, "/v1/query", headers, body)
        .await
        .status()
}

async fn create_admin_user(
    ep: &Route,
    user: &str,
    password: &str,
    extra: &str,
) -> anyhow::Result<()> {
    admin_sql(
        ep,
        &format!("CREATE USER {user} IDENTIFIED BY '{password}' {extra}"),
    )
    .await?;
    admin_sql(ep, &format!("GRANT ROLE account_admin TO {user}")).await
}

#[tokio::test(flavor = "current_thread")]
async fn test_credential_binding_survives_password_change() -> anyhow::Result<()> {
    let _fixture = setup(config()).await?;
    let ep = create_endpoint()?;
    create_admin_user(&ep, "binding_user", "before", "").await?;
    let old = basic_headers("binding_user", "before");
    let new = basic_headers("binding_user", "after");
    let result = start(&ep, with_ip(old.clone(), "192.0.2.1")).await?;
    let state_uri = format!("/v1/query/{}", result.id);
    admin_sql(&ep, "ALTER USER binding_user IDENTIFIED BY 'after'").await?;

    // Without a network policy the binding is independent of the client IP.
    assert_eq!(
        get(&ep, &state_uri, with_ip(old.clone(), "192.0.2.2")).await,
        StatusCode::OK
    );
    assert_eq!(
        get(&ep, result.next_uri.as_ref().unwrap(), old.clone()).await,
        StatusCode::OK
    );
    assert_eq!(submit(&ep, old.clone()).await, StatusCode::UNAUTHORIZED);

    // A different credential falls back to ordinary authentication.
    assert_eq!(get(&ep, &state_uri, new.clone()).await, StatusCode::OK);
    let wrong = basic_headers("binding_user", "wrong");
    assert_eq!(get(&ep, &state_uri, wrong).await, StatusCode::UNAUTHORIZED);
    assert_eq!(submit(&ep, new).await, StatusCode::OK);

    // A bound follow-up does not look up the user.
    admin_sql(&ep, "DROP USER binding_user").await?;
    assert_eq!(get(&ep, &state_uri, old.clone()).await, StatusCode::OK);
    let final_response = request(
        &ep,
        Method::POST,
        result.final_uri.as_ref().unwrap(),
        old,
        json!(null),
    )
    .await;
    assert_eq!(final_response.status(), StatusCode::OK);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_credential_binding_is_per_query() -> anyhow::Result<()> {
    let _fixture = setup(config()).await?;
    let ep = create_endpoint()?;
    create_admin_user(&ep, "binding_a", "before", "").await?;
    create_admin_user(&ep, "binding_b", "secret", "").await?;
    let a = basic_headers("binding_a", "before");
    let b = basic_headers("binding_b", "secret");
    let query_a = start(&ep, a.clone()).await?;
    let query_b = start(&ep, b.clone()).await?;
    admin_sql(&ep, "ALTER USER binding_a IDENTIFIED BY 'after'").await?;

    // A's stale credential is bound to A's query, not to B's.
    let uri_b = format!("/v1/query/{}", query_b.id);
    assert_eq!(get(&ep, &uri_b, a.clone()).await, StatusCode::UNAUTHORIZED);
    // B's valid credential still cannot access A's query.
    let uri_a = format!("/v1/query/{}", query_a.id);
    assert_eq!(get(&ep, &uri_a, b).await, StatusCode::UNAUTHORIZED);
    assert_eq!(get(&ep, &uri_a, a).await, StatusCode::OK);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_credential_binding_includes_requested_tenant() -> anyhow::Result<()> {
    let mut config = config();
    config.query.common.management_mode = true;
    let _fixture = setup(config).await?;
    let ep = create_endpoint()?;
    let mut headers = basic_headers("root", "");
    headers.insert(HEADER_TENANT, HeaderValue::from_static("binding-tenant"));
    let result = start_query(&ep, headers.clone(), "SHOW SETTINGS").await?;
    let uri = format!("/v1/query/{}", result.id);
    assert_eq!(get(&ep, &uri, headers.clone()).await, StatusCode::OK);

    headers.insert(HEADER_TENANT, HeaderValue::from_static("another-tenant"));
    assert_eq!(get(&ep, &uri, headers).await, StatusCode::UNAUTHORIZED);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_credential_binding_avoids_password_lockout() -> anyhow::Result<()> {
    let _fixture = setup(config()).await?;
    let ep = create_endpoint()?;
    admin_sql(
        &ep,
        "CREATE PASSWORD POLICY binding_policy PASSWORD_MAX_RETRIES = 1 PASSWORD_LOCKOUT_TIME_MINS = 10",
    )
    .await?;
    create_admin_user(
        &ep,
        "binding_policy_user",
        "Before12345",
        "WITH SET PASSWORD POLICY = 'binding_policy'",
    )
    .await?;
    let old = basic_headers("binding_policy_user", "Before12345");
    let result = start(&ep, old.clone()).await?;
    admin_sql(
        &ep,
        "ALTER USER binding_policy_user IDENTIFIED BY 'After123456'",
    )
    .await?;

    // Bound polls are not login attempts, so they cannot count as failures.
    let uri = format!("/v1/query/{}", result.id);
    for _ in 0..3 {
        assert_eq!(get(&ep, &uri, old.clone()).await, StatusCode::OK);
    }
    let new = basic_headers("binding_policy_user", "After123456");
    assert_eq!(submit(&ep, new).await, StatusCode::OK);
    Ok(())
}

fn with_session(mut headers: HeaderMap, session_id: Option<&str>) -> HeaderMap {
    headers.insert(
        HEADER_CLIENT_CAPABILITIES,
        HeaderValue::from_static("session_header"),
    );
    if let Some(id) = session_id {
        let json = json!({"id": id, "last_refresh_time": 1}).to_string();
        headers.insert(
            HEADER_SESSION,
            HeaderValue::from_str(&URL_SAFE.encode(json)).unwrap(),
        );
    }
    headers
}

#[tokio::test(flavor = "current_thread")]
async fn test_credential_binding_stays_in_client_session() -> anyhow::Result<()> {
    let _fixture = setup(config()).await?;
    let ep = create_endpoint()?;
    create_admin_user(&ep, "binding_session_user", "before", "").await?;
    let old = basic_headers("binding_session_user", "before");
    let new = basic_headers("binding_session_user", "after");
    let in_session = start(&ep, with_session(old.clone(), Some("binding-s1"))).await?;
    let no_session = start(&ep, old.clone()).await?;
    admin_sql(&ep, "ALTER USER binding_session_user IDENTIFIED BY 'after'").await?;

    let uri = format!("/v1/query/{}", in_session.id);
    let kill_uri = in_session.kill_uri.as_ref().unwrap();
    let s1 = with_session(old.clone(), Some("binding-s1"));
    assert_eq!(get(&ep, &uri, s1).await, StatusCode::OK);
    // A stale credential cannot reach the query from another, new or missing
    // session: it falls back to ordinary authentication and fails.
    for headers in [
        with_session(old.clone(), Some("binding-s2")),
        with_session(old.clone(), None),
        old.clone(),
    ] {
        assert_eq!(
            get(&ep, &uri, headers.clone()).await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(get(&ep, kill_uri, headers).await, StatusCode::UNAUTHORIZED);
    }
    let uri = format!("/v1/query/{}", no_session.id);
    let headers = with_session(old.clone(), Some("binding-s1"));
    assert_eq!(get(&ep, &uri, headers).await, StatusCode::UNAUTHORIZED);
    assert_eq!(get(&ep, &uri, old).await, StatusCode::OK);

    // A valid credential keeps the existing cross-session state/kill access.
    let uri = format!("/v1/query/{}", in_session.id);
    let s2 = with_session(new, Some("binding-s2"));
    assert_eq!(get(&ep, &uri, s2.clone()).await, StatusCode::OK);
    assert_eq!(get(&ep, kill_uri, s2).await, StatusCode::OK);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_query_followup_requires_credentials() -> anyhow::Result<()> {
    let _fixture = setup(config()).await?;
    let ep = create_endpoint()?;
    let headers = basic_headers("root", "");
    let response = request(
        &ep,
        Method::POST,
        "/v1/query",
        headers.clone(),
        json!({"sql": "SELECT 1"}),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(!response.headers().contains_key("x-databend-query-token"));
    let result: TestQueryResponse = response.into_body().into_json().await?;
    assert!(result.error.is_none(), "{result:?}");
    let uri = format!("/v1/query/{}", result.id);
    assert_eq!(
        get(&ep, &uri, HeaderMap::new()).await,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(get(&ep, &uri, headers).await, StatusCode::OK);
    Ok(())
}

fn with_ip(mut headers: HeaderMap, ip: &'static str) -> HeaderMap {
    headers.insert("X-Real-IP", HeaderValue::from_static(ip));
    headers
}

#[tokio::test(flavor = "current_thread")]
async fn test_credential_binding_under_user_network_policy() -> anyhow::Result<()> {
    let _fixture = setup(config()).await?;
    let ep = create_endpoint()?;
    admin_sql(
        &ep,
        "CREATE NETWORK POLICY binding_net ALLOWED_IP_LIST=('127.0.0.0/8')",
    )
    .await?;
    create_admin_user(
        &ep,
        "binding_net_user",
        "before",
        "WITH SET NETWORK POLICY='binding_net'",
    )
    .await?;
    let old = basic_headers("binding_net_user", "before");
    let new = basic_headers("binding_net_user", "after");
    let source = with_ip(old.clone(), "127.0.0.1");
    let result = start(&ep, source.clone()).await?;
    let uri = format!("/v1/query/{}", result.id);
    admin_sql(&ep, "ALTER USER binding_net_user IDENTIFIED BY 'after'").await?;

    assert_eq!(get(&ep, &uri, source.clone()).await, StatusCode::OK);
    assert_eq!(
        get(&ep, result.next_uri.as_ref().unwrap(), source.clone()).await,
        StatusCode::OK
    );
    assert_eq!(submit(&ep, source.clone()).await, StatusCode::UNAUTHORIZED);

    // A different address inside the allowed range still needs a valid password.
    let other_ip = "127.0.0.2";
    assert_eq!(
        get(&ep, &uri, with_ip(old, other_ip)).await,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        get(&ep, &uri, with_ip(new.clone(), other_ip)).await,
        StatusCode::OK
    );

    // A policy change affects ordinary auth, but not a same-IP bound poll.
    admin_sql(
        &ep,
        "ALTER NETWORK POLICY binding_net SET BLOCKED_IP_LIST=('127.0.0.1/32')",
    )
    .await?;
    assert_eq!(get(&ep, &uri, source).await, StatusCode::OK);
    let blocked = with_ip(new, "127.0.0.1");
    assert_eq!(
        get(&ep, &uri, blocked.clone()).await,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(submit(&ep, blocked).await, StatusCode::UNAUTHORIZED);
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_credential_binding_under_global_network_policy() -> anyhow::Result<()> {
    let _fixture = setup(config()).await?;
    let ep = create_endpoint()?;
    admin_sql(
        &ep,
        "CREATE NETWORK POLICY binding_global_net ALLOWED_IP_LIST=('127.0.0.0/8')",
    )
    .await?;
    admin_sql(&ep, "SET GLOBAL network_policy = 'binding_global_net'").await?;
    admin_sql(
        &ep,
        "CREATE USER binding_global_user IDENTIFIED BY 'before'",
    )
    .await?;
    let old = basic_headers("binding_global_user", "before");
    let source = with_ip(old.clone(), "127.0.0.1");
    let result = start_query(&ep, source.clone(), "SELECT 1").await?;
    let uri = format!("/v1/query/{}", result.id);
    admin_sql(&ep, "ALTER USER binding_global_user IDENTIFIED BY 'after'").await?;

    assert_eq!(get(&ep, &uri, source).await, StatusCode::OK);
    assert_eq!(
        get(&ep, &uri, with_ip(old, "127.0.0.2")).await,
        StatusCode::UNAUTHORIZED
    );
    Ok(())
}
