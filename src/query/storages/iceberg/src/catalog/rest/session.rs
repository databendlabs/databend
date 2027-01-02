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

//! Per-catalog cached Apache Iceberg REST / Databricks Unity Catalog session manager.
//!
//! Coalesces `/v1/config` discovery (`defaults`, `overrides`, `uri`, `prefix`) and OAuth2
//! `client_credentials` Bearer tokens (`expires_in` with early refresh margin and automatic 1-time
//! refresh retry on `401 Unauthorized`) across all table loads, creations, and commits sharing the
//! same catalog properties. Automatically aligns Databricks Unity Catalog endpoints
//! (`/api/2.1/unity-catalog/iceberg-rest`) with `{origin}/oidc/v1/token`, `scope=all-apis`, and
//! `X-Iceberg-Access-Delegation: vended-credentials` when not explicitly overridden.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::LazyLock;
use std::time::Duration;
use std::time::Instant;

use databend_common_base::http_client::HttpClient;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use iceberg::NamespaceIdent;
use iceberg::TableIdent;
use lru::LruCache;
use parking_lot::Mutex;
use reqwest::StatusCode;
use reqwest::header::AUTHORIZATION;
use reqwest::header::CONTENT_TYPE;
use reqwest::header::HeaderMap;
use reqwest::header::HeaderName;
use reqwest::header::HeaderValue;
use serde::Deserialize;
use tokio::sync::Mutex as AsyncMutex;
use tokio::sync::OnceCell;

const MAX_CACHED_REST_SESSIONS: usize = 128;
const DEFAULT_OAUTH_TOKEN_TTL_SECS: u64 = 3600;
const OAUTH_REFRESH_MARGIN_SECS: u64 = 60;
const ACCESS_DELEGATION_HEADER: &str = "x-iceberg-access-delegation";

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct RestSessionKey {
    sorted_props: BTreeMap<String, String>,
}

impl RestSessionKey {
    fn from_props(props: &HashMap<String, String>) -> Self {
        Self {
            sorted_props: props
                .iter()
                .map(|(k, v)| (k.trim_matches('"').to_string(), v.clone()))
                .collect(),
        }
    }
}

static REST_SESSION_CACHE: LazyLock<Mutex<LruCache<RestSessionKey, Arc<RestSessionManager>>>> =
    LazyLock::new(|| {
        Mutex::new(LruCache::new(
            NonZeroUsize::new(MAX_CACHED_REST_SESSIONS).expect("non-zero capacity"),
        ))
    });

/// Returns a shared, cached [`RestSessionManager`] for `initial_props`.
pub(crate) fn get_or_create_rest_session(
    initial_props: &HashMap<String, String>,
) -> Arc<RestSessionManager> {
    let key = RestSessionKey::from_props(initial_props);
    if let Some(existing) = REST_SESSION_CACHE.lock().get(&key).cloned() {
        return existing;
    }
    let created = Arc::new(RestSessionManager::new(
        HttpClient::default().inner(),
        initial_props.clone(),
    ));
    let mut guard = REST_SESSION_CACHE.lock();
    if let Some(existing) = guard.get(&key).cloned() {
        return existing;
    }
    guard.put(key, created.clone());
    created
}

#[derive(Deserialize)]
struct OAuthTokenResponse {
    access_token: String,
    #[serde(default)]
    expires_in: Option<u64>,
}

#[derive(Deserialize)]
struct RestCatalogConfigResponse {
    #[serde(default)]
    defaults: HashMap<String, String>,
    #[serde(default)]
    overrides: HashMap<String, String>,
}

#[derive(Clone, Debug)]
struct CachedBearerToken {
    token: String,
    refresh_at: Option<Instant>,
    is_static: bool,
}

impl CachedBearerToken {
    fn is_fresh(&self, now: Instant) -> bool {
        self.is_static || self.refresh_at.is_none_or(|deadline| now < deadline)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ResolvedRestConfig {
    pub uri: String,
    pub prefix: Option<String>,
    pub merged_props: HashMap<String, String>,
    pub headers: HeaderMap,
    pub table_delegation_headers: HeaderMap,
}

impl ResolvedRestConfig {
    fn v1_base(&self) -> String {
        match &self.prefix {
            Some(prefix) => format!("{}/v1/{prefix}", self.uri),
            None => format!("{}/v1", self.uri),
        }
    }

    pub fn namespaces_url(&self) -> String {
        format!("{}/namespaces", self.v1_base())
    }

    pub fn namespace_url(&self, ns: &NamespaceIdent) -> String {
        format!("{}/namespaces/{}", self.v1_base(), ns.to_url_string())
    }

    pub fn namespace_properties_url(&self, ns: &NamespaceIdent) -> String {
        format!("{}/properties", self.namespace_url(ns))
    }

    pub fn tables_url(&self, ns: &NamespaceIdent) -> String {
        format!("{}/tables", self.namespace_url(ns))
    }

    pub fn register_table_url(&self, ns: &NamespaceIdent) -> String {
        format!("{}/register", self.namespace_url(ns))
    }

    pub fn table_url(&self, ident: &TableIdent) -> String {
        format!(
            "{}/tables/{}",
            self.namespace_url(ident.namespace()),
            ident.name()
        )
    }

    pub fn rename_table_url(&self) -> String {
        format!("{}/tables/rename", self.v1_base())
    }
}

/// Returns `true` when `uri` targets a Databricks Unity Catalog Iceberg REST endpoint.
pub(crate) fn is_unity_catalog_uri(uri: &str) -> bool {
    let lower = uri.to_ascii_lowercase();
    lower.contains("/unity-catalog/iceberg")
        || lower.contains(".databricks.com/")
        || lower.contains(".azuredatabricks.net/")
        || lower.contains(".databricks.azure.cn/")
}

/// Derives the default OAuth2 token endpoint and default OAuth scope for `base_uri`.
///
/// Databricks Unity Catalog workspaces expose OIDC M2M tokens at `{origin}/oidc/v1/token` with
/// `scope = "all-apis"`, whereas standard Iceberg REST servers default to `{base_uri}/v1/oauth/tokens`
/// with `scope = "catalog"`.
pub(crate) fn derive_default_oauth_endpoint_and_scope(base_uri: &str) -> (String, &'static str) {
    let trimmed = base_uri.trim_end_matches('/');
    if is_unity_catalog_uri(trimmed)
        && let Ok(parsed) = url::Url::parse(trimmed)
        && let Some(host) = parsed.host_str()
    {
        let origin = match parsed.port() {
            Some(port) => format!("{}://{host}:{port}", parsed.scheme()),
            None => format!("{}://{host}", parsed.scheme()),
        };
        return (format!("{origin}/oidc/v1/token"), "all-apis");
    }
    (format!("{trimmed}/v1/oauth/tokens"), "catalog")
}

pub(crate) fn build_rest_headers(props: &HashMap<String, String>) -> Result<HeaderMap> {
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    headers.insert(
        HeaderName::from_static("x-client-version"),
        HeaderValue::from_static("0.14.1"),
    );
    for (k, v) in props {
        let key = k.trim_matches('"');
        if let Some(raw_name) = key.strip_prefix("header.") {
            let name = HeaderName::from_str(raw_name).map_err(|e| {
                ErrorCode::BadArguments(format!("Invalid Iceberg REST header `{raw_name}`: {e}"))
            })?;
            let val = HeaderValue::from_str(v).map_err(|e| {
                ErrorCode::BadArguments(format!(
                    "Invalid Iceberg REST header value for `{raw_name}`: {e}"
                ))
            })?;
            headers.insert(name, val);
        }
    }
    Ok(headers)
}

fn build_table_delegation_headers(
    base_headers: &HeaderMap,
    uri: &str,
    props: &HashMap<String, String>,
) -> Result<HeaderMap> {
    let mut headers = base_headers.clone();
    let delegation_name = HeaderName::from_static(ACCESS_DELEGATION_HEADER);
    if headers.contains_key(&delegation_name) {
        return Ok(headers);
    }

    let configured = props
        .get("access-delegation")
        .or_else(|| props.get("rest.access-delegation"))
        .map(|s| s.trim());
    match configured {
        Some(val) if val.eq_ignore_ascii_case("none") || val.is_empty() => {}
        Some(val) => {
            let hv = HeaderValue::from_str(val).map_err(|e| {
                ErrorCode::BadArguments(format!("Invalid Iceberg `access-delegation` value: {e}"))
            })?;
            headers.insert(delegation_name, hv);
        }
        None if is_unity_catalog_uri(uri) => {
            headers.insert(
                delegation_name,
                HeaderValue::from_static("vended-credentials"),
            );
        }
        None => {}
    }
    Ok(headers)
}

#[derive(educe::Educe)]
#[educe(Debug)]
pub(crate) struct RestSessionManager {
    #[educe(Debug(ignore))]
    client: reqwest::Client,
    initial_props: HashMap<String, String>,
    #[educe(Debug(ignore))]
    config_cell: OnceCell<ResolvedRestConfig>,
    #[educe(Debug(ignore))]
    token_lock: AsyncMutex<Option<CachedBearerToken>>,
}

impl RestSessionManager {
    pub fn new(client: reqwest::Client, raw_props: HashMap<String, String>) -> Self {
        let initial_props = raw_props
            .into_iter()
            .map(|(k, v)| (k.trim_matches('"').to_string(), v))
            .collect();
        Self {
            client,
            initial_props,
            config_cell: OnceCell::new(),
            token_lock: AsyncMutex::new(None),
        }
    }

    async fn fetch_bearer_token_for_props(
        &self,
        base_uri: &str,
        headers: &HeaderMap,
        props: &HashMap<String, String>,
    ) -> Result<Option<CachedBearerToken>> {
        if let Some(token) = props.get("token").filter(|t| !t.is_empty()) {
            return Ok(Some(CachedBearerToken {
                token: token.clone(),
                refresh_at: None,
                is_static: true,
            }));
        }
        let Some(cred) = props.get("credential").filter(|c| !c.is_empty()) else {
            return Ok(None);
        };

        let (default_token_url, default_scope) = derive_default_oauth_endpoint_and_scope(base_uri);
        let token_url = props
            .get("oauth2-server-uri")
            .filter(|u| !u.trim().is_empty())
            .cloned()
            .unwrap_or(default_token_url);
        let effective_default_scope = if token_url.to_ascii_lowercase().ends_with("/oidc/v1/token")
        {
            "all-apis"
        } else {
            default_scope
        };

        let mut form: Vec<(&str, &str)> = vec![("grant_type", "client_credentials")];
        match cred.split_once(':') {
            Some((client_id, client_secret)) => {
                if !client_id.is_empty() {
                    form.push(("client_id", client_id));
                }
                form.push(("client_secret", client_secret));
            }
            None => form.push(("client_secret", cred.as_str())),
        }
        let scope = props
            .get("scope")
            .map(String::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(effective_default_scope);
        form.push(("scope", scope));
        if let Some(aud) = props.get("audience").filter(|a| !a.is_empty()) {
            form.push(("audience", aud.as_str()));
        }
        if let Some(res) = props.get("resource").filter(|r| !r.is_empty()) {
            form.push(("resource", res.as_str()));
        }

        let mut auth_headers = headers.clone();
        auth_headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/x-www-form-urlencoded"),
        );
        let resp = self
            .client
            .post(&token_url)
            .headers(auth_headers)
            .form(&form)
            .send()
            .await
            .map_err(|e| ErrorCode::Internal(format!("Iceberg REST OAuth request failed: {e}")))?;
        if resp.status() != StatusCode::OK {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(ErrorCode::Internal(format!(
                "Iceberg REST OAuth failed ({status}): {body}"
            )));
        }
        let parsed: OAuthTokenResponse = resp
            .json()
            .await
            .map_err(|e| ErrorCode::Internal(format!("Iceberg REST OAuth parse failed: {e}")))?;

        let ttl_secs = parsed
            .expires_in
            .filter(|&s| s > 0)
            .unwrap_or(DEFAULT_OAUTH_TOKEN_TTL_SECS);
        let margin_secs = OAUTH_REFRESH_MARGIN_SECS.min(ttl_secs / 5);
        let refresh_at =
            Instant::now().checked_add(Duration::from_secs(ttl_secs.saturating_sub(margin_secs)));

        Ok(Some(CachedBearerToken {
            token: parsed.access_token,
            refresh_at,
            is_static: false,
        }))
    }

    async fn get_or_refresh_token(
        &self,
        base_uri: &str,
        headers: &HeaderMap,
        props: &HashMap<String, String>,
    ) -> Result<Option<CachedBearerToken>> {
        let mut guard = self.token_lock.lock().await;
        if let Some(cached) = guard.as_ref()
            && cached.is_fresh(Instant::now())
        {
            return Ok(Some(cached.clone()));
        }
        let fetched = self
            .fetch_bearer_token_for_props(base_uri, headers, props)
            .await?;
        *guard = fetched.clone();
        Ok(fetched)
    }

    async fn invalidate_dynamic_token(&self, failed_token: &str) {
        let mut guard = self.token_lock.lock().await;
        if let Some(cached) = guard.as_ref()
            && !cached.is_static
            && cached.token == failed_token
        {
            *guard = None;
        }
    }

    pub async fn resolve_config(&self) -> Result<&ResolvedRestConfig> {
        self.config_cell
            .get_or_try_init(|| async {
                let mut uri = self
                    .initial_props
                    .get("uri")
                    .cloned()
                    .unwrap_or_default()
                    .trim_end_matches('/')
                    .to_string();
                let warehouse = self.initial_props.get("warehouse").cloned();
                let base_headers = build_rest_headers(&self.initial_props)?;

                let mut token = self
                    .get_or_refresh_token(&uri, &base_headers, &self.initial_props)
                    .await?;

                let send_cfg = |tok: Option<&CachedBearerToken>| {
                    let mut req = self
                        .client
                        .get(format!("{uri}/v1/config"))
                        .headers(base_headers.clone());
                    if let Some(wh) = warehouse.as_deref().filter(|w| !w.is_empty()) {
                        req = req.query(&[("warehouse", wh)]);
                    }
                    if let Some(t) = tok {
                        req = req.header(AUTHORIZATION, format!("Bearer {}", t.token));
                    }
                    req.send()
                };

                let mut cfg_resp = send_cfg(token.as_ref()).await.map_err(|e| {
                    ErrorCode::Internal(format!("Iceberg REST /v1/config failed: {e}"))
                })?;

                if cfg_resp.status() == StatusCode::UNAUTHORIZED
                    && let Some(prev) = token.as_ref().filter(|t| !t.is_static)
                {
                    self.invalidate_dynamic_token(&prev.token).await;
                    token = self
                        .get_or_refresh_token(&uri, &base_headers, &self.initial_props)
                        .await?;
                    cfg_resp = send_cfg(token.as_ref()).await.map_err(|e| {
                        ErrorCode::Internal(format!("Iceberg REST /v1/config retry failed: {e}"))
                    })?;
                }

                let mut merged_props = self.initial_props.clone();
                if cfg_resp.status() == StatusCode::OK {
                    let mut server_cfg: RestCatalogConfigResponse =
                        cfg_resp.json().await.map_err(|e| {
                            ErrorCode::Internal(format!("Iceberg REST config parse failed: {e}"))
                        })?;
                    if let Some(override_uri) = server_cfg.overrides.remove("uri") {
                        let trimmed = override_uri.trim_end_matches('/');
                        if !trimmed.is_empty() {
                            uri = trimmed.to_string();
                        }
                    }
                    let mut combined = server_cfg.defaults;
                    combined.extend(merged_props);
                    combined.extend(server_cfg.overrides);
                    merged_props = combined;
                } else if cfg_resp.status() == StatusCode::UNAUTHORIZED
                    || cfg_resp.status() == StatusCode::FORBIDDEN
                {
                    let status = cfg_resp.status();
                    let body = cfg_resp.text().await.unwrap_or_default();
                    return Err(ErrorCode::Internal(format!(
                        "Iceberg REST /v1/config authentication failed ({status}): {body}"
                    )));
                }

                let headers = build_rest_headers(&merged_props)?;
                let table_delegation_headers =
                    build_table_delegation_headers(&headers, &uri, &merged_props)?;

                if token.is_none() {
                    let _ = self
                        .get_or_refresh_token(&uri, &headers, &merged_props)
                        .await?;
                }

                let prefix = merged_props
                    .get("prefix")
                    .map(|p| p.trim_matches('/').to_string())
                    .filter(|p| !p.is_empty());

                Ok(ResolvedRestConfig {
                    uri,
                    prefix,
                    merged_props,
                    headers,
                    table_delegation_headers,
                })
            })
            .await
    }

    /// Executes an authenticated REST request using the cached `/v1/config` and Bearer token,
    /// transparently refreshing the OAuth2 token and retrying once on `401 Unauthorized`.
    pub async fn execute_authed<F>(
        &self,
        build_req: F,
    ) -> Result<(ResolvedRestConfig, reqwest::Response)>
    where
        F: Fn(&reqwest::Client, &ResolvedRestConfig) -> reqwest::RequestBuilder,
    {
        let cfg = self.resolve_config().await?.clone();
        let token = self
            .get_or_refresh_token(&cfg.uri, &cfg.headers, &cfg.merged_props)
            .await?;

        let send_once = |tok: Option<&CachedBearerToken>| {
            let mut req = build_req(&self.client, &cfg);
            if let Some(t) = tok {
                req = req.header(AUTHORIZATION, format!("Bearer {}", t.token));
            }
            req.send()
        };

        let resp = send_once(token.as_ref())
            .await
            .map_err(|e| ErrorCode::Internal(format!("Iceberg REST HTTP request failed: {e}")))?;

        if resp.status() == StatusCode::UNAUTHORIZED
            && let Some(prev) = token.as_ref().filter(|t| !t.is_static)
        {
            self.invalidate_dynamic_token(&prev.token).await;
            let refreshed = self
                .get_or_refresh_token(&cfg.uri, &cfg.headers, &cfg.merged_props)
                .await?;
            let retry_resp = send_once(refreshed.as_ref()).await.map_err(|e| {
                ErrorCode::Internal(format!("Iceberg REST HTTP retry request failed: {e}"))
            })?;
            return Ok((cfg, retry_resp));
        }

        Ok((cfg, resp))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn test_unity_catalog_uri_detection_and_default_oidc_derivation() {
        let uc = "https://adb-12345.7.azuredatabricks.net/api/2.1/unity-catalog/iceberg-rest";
        assert!(is_unity_catalog_uri(uc));
        let (token_url, scope) = derive_default_oauth_endpoint_and_scope(uc);
        assert_eq!(
            token_url,
            "https://adb-12345.7.azuredatabricks.net/oidc/v1/token"
        );
        assert_eq!(scope, "all-apis");

        let base = build_rest_headers(&HashMap::new()).unwrap();
        let delegated = build_table_delegation_headers(&base, uc, &HashMap::new()).unwrap();
        assert_eq!(
            delegated
                .get(ACCESS_DELEGATION_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("vended-credentials")
        );

        // Explicit `'access-delegation' = 'none'` suppresses automatic header injection.
        let suppressed = build_table_delegation_headers(
            &base,
            uc,
            &HashMap::from([("access-delegation".to_string(), "none".to_string())]),
        )
        .unwrap();
        assert!(!suppressed.contains_key(ACCESS_DELEGATION_HEADER));

        // Non-Unity REST catalog keeps standard `/v1/oauth/tokens` + `scope=catalog`.
        let std_uri = "https://polaris.example.com/api/catalog";
        assert!(!is_unity_catalog_uri(std_uri));
        assert_eq!(
            derive_default_oauth_endpoint_and_scope(std_uri),
            (
                "https://polaris.example.com/api/catalog/v1/oauth/tokens".to_string(),
                "catalog"
            )
        );
    }

    #[tokio::test]
    async fn test_rest_session_coalesces_oauth_and_config_and_retries_on_401() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let oauth_calls = Arc::new(AtomicUsize::new(0));
        let config_calls = Arc::new(AtomicUsize::new(0));
        let data_calls = Arc::new(AtomicUsize::new(0));

        let oauth_c = oauth_calls.clone();
        let config_c = config_calls.clone();
        let data_c = data_calls.clone();

        let server = databend_common_base::runtime::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let oauth_c = oauth_c.clone();
                let config_c = config_c.clone();
                let data_c = data_c.clone();
                databend_common_base::runtime::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    let first_line = req_str.lines().next().unwrap_or("");
                    let (status, body) = if first_line.starts_with("POST /oidc/v1/token") {
                        let seq = oauth_c.fetch_add(1, Ordering::SeqCst) + 1;
                        assert!(
                            req_str.contains("scope=all-apis"),
                            "expected Unity Catalog default scope=all-apis, got: {req_str}"
                        );
                        (
                            "200 OK",
                            format!(r#"{{"access_token":"tok_{seq}","expires_in":3600}}"#),
                        )
                    } else if first_line
                        .starts_with("GET /api/2.1/unity-catalog/iceberg-rest/v1/config")
                    {
                        config_c.fetch_add(1, Ordering::SeqCst);
                        (
                            "200 OK",
                            r#"{"defaults":{},"overrides":{"prefix":"catalogs/main"}}"#.to_string(),
                        )
                    } else if first_line.starts_with(
                        "GET /api/2.1/unity-catalog/iceberg-rest/v1/catalogs/main/namespaces",
                    ) {
                        let call_no = data_c.fetch_add(1, Ordering::SeqCst) + 1;
                        // Simulate server revoking `tok_1` on the 3rd data call -> 401 -> refresh to `tok_2`.
                        if call_no == 3 && req_str.contains("Bearer tok_1") {
                            ("401 Unauthorized", r#"{"error":"expired"}"#.to_string())
                        } else if call_no >= 3 && !req_str.contains("Bearer tok_2") {
                            ("401 Unauthorized", r#"{"error":"wrong_token"}"#.to_string())
                        } else {
                            ("200 OK", r#"{"namespaces":[["sales"]]}"#.to_string())
                        }
                    } else {
                        ("404 Not Found", "{}".to_string())
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                });
            }
        });

        let session = RestSessionManager::new(
            reqwest::Client::new(),
            HashMap::from([
                (
                    "uri".to_string(),
                    format!("http://{addr}/api/2.1/unity-catalog/iceberg-rest"),
                ),
                ("warehouse".to_string(), "main".to_string()),
                ("credential".to_string(), "cid:csecret".to_string()),
            ]),
        );

        // Two normal calls reuse the exact same `/v1/config` and OAuth token (1 call each).
        for _ in 0..2 {
            let (_, resp) = session
                .execute_authed(|client, cfg| {
                    client
                        .get(cfg.namespaces_url())
                        .headers(cfg.headers.clone())
                })
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
        }
        assert_eq!(oauth_calls.load(Ordering::SeqCst), 1);
        assert_eq!(config_calls.load(Ordering::SeqCst), 1);

        // 3rd call hits 401 on `tok_1`, refreshes token to `tok_2` without re-fetching `/v1/config`,
        // and succeeds transparently.
        let (_, resp3) = session
            .execute_authed(|client, cfg| {
                client
                    .get(cfg.namespaces_url())
                    .headers(cfg.headers.clone())
            })
            .await
            .unwrap();
        assert_eq!(resp3.status(), StatusCode::OK);
        assert_eq!(oauth_calls.load(Ordering::SeqCst), 2);
        assert_eq!(config_calls.load(Ordering::SeqCst), 1);
        assert_eq!(data_calls.load(Ordering::SeqCst), 4);

        server.abort();
    }
}
