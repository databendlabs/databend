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

//! Apache Iceberg REST Catalog OAuth2 session handling, Format Version 3 historical metadata JSON
//! normalization (`NormalizingRestCatalog`), and atomic REST `CommitTableRequest` execution.

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;

use async_trait::async_trait;
use databend_common_base::http_client::HttpClient;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use iceberg::Catalog;
use iceberg::Error as IcebergError;
use iceberg::ErrorKind as IcebergErrorKind;
use iceberg::Namespace;
use iceberg::NamespaceIdent;
use iceberg::TableCommit;
use iceberg::TableCreation;
use iceberg::TableIdent;
use iceberg::TableRequirement;
use iceberg::TableUpdate;
use iceberg::io::FileIO;
use iceberg::spec::TableMetadata;
use iceberg_catalog_rest::CommitTableRequest;
use iceberg_catalog_rest::CommitTableResponse;
use iceberg_catalog_rest::RestCatalog;
use reqwest::StatusCode;
use reqwest::header::AUTHORIZATION;
use reqwest::header::CONTENT_TYPE;
use reqwest::header::HeaderMap;
use reqwest::header::HeaderName;
use reqwest::header::HeaderValue;
use serde::Deserialize;

use super::commit_client::normalize_v3_metadata_json;

#[derive(Deserialize)]
struct OAuthTokenResponse {
    access_token: String,
}

#[derive(Deserialize)]
struct RestCatalogConfig {
    #[serde(default)]
    defaults: HashMap<String, String>,
    #[serde(default)]
    overrides: HashMap<String, String>,
}

fn build_rest_headers(props: &HashMap<String, String>) -> Result<HeaderMap> {
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    headers.insert(
        HeaderName::from_static("x-client-version"),
        HeaderValue::from_static("0.14.1"),
    );
    for (k, v) in props {
        if let Some(raw_name) = k.strip_prefix("header.") {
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

async fn resolve_rest_bearer_token(
    client: &reqwest::Client,
    base_uri: &str,
    headers: &HeaderMap,
    props: &HashMap<String, String>,
) -> Result<Option<String>> {
    if let Some(token) = props.get("token").filter(|t| !t.is_empty()) {
        return Ok(Some(token.clone()));
    }
    let Some(cred) = props.get("credential").filter(|c| !c.is_empty()) else {
        return Ok(None);
    };
    let token_url = props
        .get("oauth2-server-uri")
        .cloned()
        .unwrap_or_else(|| format!("{}/v1/oauth/tokens", base_uri.trim_end_matches('/')));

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
    let scope = props.get("scope").map_or("catalog", String::as_str);
    form.push(("scope", scope));
    if let Some(aud) = props.get("audience") {
        form.push(("audience", aud.as_str()));
    }
    if let Some(res) = props.get("resource") {
        form.push(("resource", res.as_str()));
    }

    let mut auth_headers = headers.clone();
    auth_headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/x-www-form-urlencoded"),
    );
    let resp = client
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
    Ok(Some(parsed.access_token))
}

struct RestSession {
    client: reqwest::Client,
    uri: String,
    merged_props: HashMap<String, String>,
    headers: HeaderMap,
    token: Option<String>,
}

impl RestSession {
    fn table_url(&self, ident: &TableIdent) -> String {
        let ns_encoded = ident.namespace().to_url_string();
        let tbl_name = ident.name();
        match self
            .merged_props
            .get("prefix")
            .map(|p| p.trim_matches('/'))
            .filter(|p| !p.is_empty())
        {
            Some(prefix) => {
                format!(
                    "{}/v1/{prefix}/namespaces/{ns_encoded}/tables/{tbl_name}",
                    self.uri
                )
            }
            None => format!("{}/v1/namespaces/{ns_encoded}/tables/{tbl_name}", self.uri),
        }
    }
}

async fn resolve_rest_session(initial_props: &HashMap<String, String>) -> Result<RestSession> {
    let client = HttpClient::default().inner();
    let mut uri = initial_props
        .get("uri")
        .cloned()
        .unwrap_or_default()
        .trim_end_matches('/')
        .to_string();
    let warehouse = initial_props.get("warehouse").cloned();

    let base_headers = build_rest_headers(initial_props)?;
    let mut token = resolve_rest_bearer_token(&client, &uri, &base_headers, initial_props).await?;

    let mut cfg_req = client
        .get(format!("{uri}/v1/config"))
        .headers(base_headers.clone());
    if let Some(wh) = warehouse.as_deref().filter(|w| !w.is_empty()) {
        cfg_req = cfg_req.query(&[("warehouse", wh)]);
    }
    if let Some(tok) = &token {
        cfg_req = cfg_req.header(AUTHORIZATION, format!("Bearer {tok}"));
    }
    let cfg_resp = cfg_req
        .send()
        .await
        .map_err(|e| ErrorCode::Internal(format!("Iceberg REST /v1/config failed: {e}")))?;
    let mut merged_props = initial_props.clone();
    if cfg_resp.status() == StatusCode::OK {
        let mut server_cfg: RestCatalogConfig = cfg_resp
            .json()
            .await
            .map_err(|e| ErrorCode::Internal(format!("Iceberg REST config parse failed: {e}")))?;
        if let Some(override_uri) = server_cfg.overrides.remove("uri") {
            uri = override_uri.trim_end_matches('/').to_string();
        }
        let mut combined = server_cfg.defaults;
        combined.extend(merged_props);
        combined.extend(server_cfg.overrides);
        merged_props = combined;
        if token.is_none() {
            let headers = build_rest_headers(&merged_props)?;
            token = resolve_rest_bearer_token(&client, &uri, &headers, &merged_props).await?;
        }
    }

    let headers = build_rest_headers(&merged_props)?;
    Ok(RestSession {
        client,
        uri,
        merged_props,
        headers,
        token,
    })
}

#[derive(Deserialize)]
pub(super) struct NormalizedLoadTableResult {
    #[serde(rename = "metadata-location")]
    pub metadata_location: Option<String>,
    pub metadata: TableMetadata,
    #[serde(default)]
    pub config: Option<HashMap<String, String>>,
}

pub(super) fn parse_normalized_rest_load_table_response(
    mut body_json: serde_json::Value,
) -> Result<NormalizedLoadTableResult> {
    if let Some(meta_json) = body_json.get_mut("metadata") {
        normalize_v3_metadata_json(meta_json);
    }
    serde_json::from_value(body_json)
        .map_err(|e| ErrorCode::Internal(format!("Iceberg REST load_table parse failed: {e}")))
}

async fn load_rest_table_normalized(
    ident: &TableIdent,
    initial_props: &HashMap<String, String>,
) -> iceberg::Result<iceberg::table::Table> {
    let to_ice_err = |kind: IcebergErrorKind, msg: String| IcebergError::new(kind, msg);
    let session = resolve_rest_session(initial_props)
        .await
        .map_err(|e| to_ice_err(IcebergErrorKind::Unexpected, e.message()))?;
    let table_url = session.table_url(ident);
    let mut req = session.client.get(&table_url).headers(session.headers);
    if let Some(tok) = &session.token {
        req = req.header(AUTHORIZATION, format!("Bearer {tok}"));
    }
    let resp = req.send().await.map_err(|e| {
        to_ice_err(
            IcebergErrorKind::Unexpected,
            format!("Iceberg REST load_table GET failed: {e}"),
        )
    })?;
    let status = resp.status();
    if status != StatusCode::OK {
        let body = resp.text().await.unwrap_or_default();
        let kind = if status == StatusCode::NOT_FOUND {
            IcebergErrorKind::TableNotFound
        } else {
            IcebergErrorKind::Unexpected
        };
        return Err(to_ice_err(
            kind,
            format!("Iceberg REST load_table failed ({status}): {body}"),
        ));
    }
    let body_json: serde_json::Value = resp.json().await.map_err(|e| {
        to_ice_err(
            IcebergErrorKind::DataInvalid,
            format!("Iceberg REST load_table invalid JSON: {e}"),
        )
    })?;
    let loaded = parse_normalized_rest_load_table_response(body_json)
        .map_err(|e| to_ice_err(IcebergErrorKind::DataInvalid, e.message()))?;

    let mut io_props = session.merged_props;
    if let Some(vended) = loaded.config {
        io_props.extend(vended);
    }
    let storage_path = loaded
        .metadata_location
        .as_deref()
        .unwrap_or_else(|| loaded.metadata.location());
    let file_io = FileIO::from_path(storage_path)?
        .with_props(io_props)
        .build()?;
    let mut builder = iceberg::table::Table::builder()
        .identifier(ident.clone())
        .metadata(Arc::new(loaded.metadata))
        .file_io(file_io);
    if let Some(loc) = loaded.metadata_location {
        builder = builder.metadata_location(loc);
    }
    builder.build()
}

pub(super) fn is_unnormalized_v3_rest_metadata_err(err: &IcebergError) -> bool {
    let detail = format!("{err:?}");
    detail.contains("TableMetadataEnum")
        || detail.contains("first-row-id")
        || detail.contains("added-rows")
}

/// Wrapper around [`RestCatalog`] that transparently normalizes Iceberg Format Version 3
/// `LoadTableResult` payloads containing pre-v3 historical snapshots without `first-row-id` /
/// `added-rows` (as returned by REST catalog servers after a v2->v3 upgrade).
#[derive(Debug)]
pub(crate) struct NormalizingRestCatalog {
    inner: RestCatalog,
    props: HashMap<String, String>,
}

impl NormalizingRestCatalog {
    pub fn new(inner: RestCatalog, props: HashMap<String, String>) -> Self {
        Self { inner, props }
    }
}

#[async_trait]
impl Catalog for NormalizingRestCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<Namespace> {
        self.inner.create_namespace(namespace, properties).await
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<Namespace> {
        self.inner.get_namespace(namespace).await
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
        self.inner.namespace_exists(namespace).await
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        self.inner.update_namespace(namespace, properties).await
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
        self.inner.drop_namespace(namespace).await
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        self.inner.list_tables(namespace).await
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> iceberg::Result<iceberg::table::Table> {
        self.inner.create_table(namespace, creation).await
    }

    async fn load_table(&self, table: &TableIdent) -> iceberg::Result<iceberg::table::Table> {
        match self.inner.load_table(table).await {
            Ok(tbl) => Ok(tbl),
            Err(err) if is_unnormalized_v3_rest_metadata_err(&err) => {
                load_rest_table_normalized(table, &self.props).await
            }
            Err(err) => Err(err),
        }
    }

    async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.inner.drop_table(table).await
    }

    async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
        self.inner.table_exists(table).await
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> iceberg::Result<()> {
        self.inner.rename_table(src, dest).await
    }

    async fn register_table(
        &self,
        table: &TableIdent,
        metadata_location: String,
    ) -> iceberg::Result<iceberg::table::Table> {
        match self.inner.register_table(table, metadata_location).await {
            Ok(tbl) => Ok(tbl),
            Err(err) if is_unnormalized_v3_rest_metadata_err(&err) => {
                load_rest_table_normalized(table, &self.props).await
            }
            Err(err) => Err(err),
        }
    }

    async fn update_table(&self, commit: TableCommit) -> iceberg::Result<iceberg::table::Table> {
        let ident = commit.identifier().clone();
        match self.inner.update_table(commit).await {
            Ok(tbl) => Ok(tbl),
            Err(err) if is_unnormalized_v3_rest_metadata_err(&err) => {
                load_rest_table_normalized(&ident, &self.props).await
            }
            Err(err) => Err(err),
        }
    }
}

pub(super) async fn commit_rest_table(
    table: &iceberg::table::Table,
    initial_props: &HashMap<String, String>,
    requirements: Vec<TableRequirement>,
    updates: Vec<TableUpdate>,
) -> Result<iceberg::table::Table> {
    let session = resolve_rest_session(initial_props).await?;
    let commit_url = session.table_url(table.identifier());

    let payload = CommitTableRequest {
        identifier: Some(table.identifier().clone()),
        requirements,
        updates,
    };
    let mut post_req = session
        .client
        .post(&commit_url)
        .headers(session.headers)
        .json(&payload);
    if let Some(tok) = &session.token {
        post_req = post_req.header(AUTHORIZATION, format!("Bearer {tok}"));
    }
    let resp = post_req
        .send()
        .await
        .map_err(|e| ErrorCode::Internal(format!("Iceberg REST commit POST failed: {e}")))?;
    let status = resp.status();
    if status != StatusCode::OK {
        let body = resp.text().await.unwrap_or_default();
        return match status {
            StatusCode::NOT_FOUND => Err(ErrorCode::UnknownTable(format!(
                "Iceberg table '{}' not found during commit: {body}",
                table.identifier()
            ))),
            StatusCode::CONFLICT => Err(ErrorCode::Internal(format!(
                "Iceberg commit conflict on '{}': {body}",
                table.identifier()
            ))),
            _ => Err(ErrorCode::Internal(format!(
                "Iceberg REST commit failed on '{}' ({status}): {body}",
                table.identifier()
            ))),
        };
    }
    let mut body_json: serde_json::Value = resp
        .json()
        .await
        .map_err(|e| ErrorCode::Internal(format!("Iceberg REST commit parse failed: {e}")))?;
    if let Some(meta_json) = body_json.get_mut("metadata") {
        normalize_v3_metadata_json(meta_json);
    }
    let committed: CommitTableResponse = serde_json::from_value(body_json)
        .map_err(|e| ErrorCode::Internal(format!("Iceberg REST commit parse failed: {e}")))?;
    iceberg::table::Table::builder()
        .identifier(table.identifier().clone())
        .metadata(Arc::new(committed.metadata))
        .metadata_location(committed.metadata_location)
        .file_io(table.file_io().clone())
        .build()
        .map_err(|e| ErrorCode::Internal(format!("Failed to build committed table: {e:?}")))
}
