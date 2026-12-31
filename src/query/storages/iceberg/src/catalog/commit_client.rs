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

//! Atomic Iceberg metadata commits (`Vec<TableRequirement>` + `Vec<TableUpdate>`) across REST,
//! AWS Glue, and AWS S3 Tables catalogs, used for schema evolution (`ALTER TABLE`), full-table
//! replacement (`TRUNCATE TABLE`, `INSERT OVERWRITE`), and v2 Merge-on-Read `RowDelta`
//! (`DELETE`, `UPDATE`, `MERGE INTO`).

use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;

use async_trait::async_trait;
use aws_config::BehaviorVersion;
use aws_config::Region;
use aws_config::SdkConfig;
use aws_sdk_glue::config::Credentials;
use aws_sdk_glue::config::SharedHttpClient;
use aws_sdk_glue::types::Column as GlueColumn;
use aws_sdk_glue::types::StorageDescriptor;
use aws_sdk_glue::types::TableInput;
use aws_smithy_http_client::Builder as SmithyClientBuilder;
use aws_smithy_http_client::ConnectorBuilder;
use aws_smithy_http_client::proxy::ProxyConfig;
use aws_smithy_http_client::tls::Provider;
use aws_smithy_http_client::tls::rustls_provider::CryptoMode;
use databend_common_base::http_client::HttpClient;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::schema::CatalogInfo;
use databend_common_meta_app::schema::CatalogOption;
use databend_common_meta_app::schema::IcebergCatalogOption;
use databend_common_meta_app::schema::IcebergGlueCatalogOption;
use databend_common_storage::StorageSecurityRegistry;
use iceberg::Catalog;
use iceberg::Error as IcebergError;
use iceberg::ErrorKind as IcebergErrorKind;
use iceberg::MetadataLocation;
use iceberg::Namespace;
use iceberg::NamespaceIdent;
use iceberg::TableCommit;
use iceberg::TableCreation;
use iceberg::TableIdent;
use iceberg::TableRequirement;
use iceberg::TableUpdate;
use iceberg::io::FileIO;
use iceberg::spec::FormatVersion;
use iceberg::spec::PrimitiveType;
use iceberg::spec::TableMetadata;
use iceberg::spec::TableMetadataBuilder;
use iceberg::spec::Type as IcebergType;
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

use super::builder::catalog_props;
use super::builder::ensure_secure_catalog_option;
use super::builder::glue_file_io_props;

#[async_trait]
pub(crate) trait IcebergCommitBackend: Send + Sync {
    async fn commit_updates(
        &self,
        table: &iceberg::table::Table,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> Result<iceberg::table::Table>;
}

pub(crate) struct CatalogInfoCommitBackend(pub Arc<CatalogInfo>);

#[async_trait]
impl IcebergCommitBackend for CatalogInfoCommitBackend {
    async fn commit_updates(
        &self,
        table: &iceberg::table::Table,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> Result<iceberg::table::Table> {
        let CatalogOption::Iceberg(opt) = &self.0.meta.catalog_option else {
            return Err(ErrorCode::Internal(
                "Expected IcebergCatalogOption on Iceberg table commit".to_string(),
            ));
        };
        let allow_insecure = StorageSecurityRegistry::allow_insecure();
        ensure_secure_catalog_option(opt, allow_insecure).map_err(|err| {
            ErrorCode::StorageInsecure(format!(
                "iceberg catalog `{}`: {}",
                self.0.name_ident.catalog_name,
                err.message()
            ))
        })?;
        let props = catalog_props(opt, allow_insecure)?;

        match opt {
            IcebergCatalogOption::Rest(_) => {
                commit_rest_table(table, &props, requirements, updates).await
            }
            IcebergCatalogOption::Glue(glue) => {
                commit_glue_table(table, &glue.address, &props, requirements, updates).await
            }
            IcebergCatalogOption::Storage(s3tables) => {
                commit_s3tables_table(
                    table,
                    &s3tables.address,
                    &s3tables.table_bucket_arn,
                    &props,
                    requirements,
                    updates,
                )
                .await
            }
            IcebergCatalogOption::Hms(_) => Err(ErrorCode::TableEngineNotSupported(
                "Hive Metastore Iceberg catalog does not support table updates".to_string(),
            )),
        }
    }
}

fn normalize_v3_metadata_json(meta_json: &mut serde_json::Value) {
    let Some(obj) = meta_json.as_object_mut() else {
        return;
    };
    if obj
        .get("format-version")
        .and_then(serde_json::Value::as_i64)
        != Some(3)
    {
        return;
    }
    obj.entry("next-row-id")
        .or_insert_with(|| serde_json::json!(0));
    if let Some(snaps) = obj
        .get_mut("snapshots")
        .and_then(serde_json::Value::as_array_mut)
    {
        for snap in snaps {
            if let Some(snap_obj) = snap.as_object_mut() {
                snap_obj
                    .entry("first-row-id")
                    .or_insert_with(|| serde_json::json!(0));
                snap_obj
                    .entry("added-rows")
                    .or_insert_with(|| serde_json::json!(0));
            }
        }
    }
}

/// Normalizes pre-v3 (`FormatVersion::V1` / `V2`) [`TableMetadata`] containing historical snapshots
/// without `row_range` (`first-row-id` / `added-rows`) so `iceberg-rust` 0.8's `TableMetadataV3`
/// serializer/deserializer accepts historical snapshots (`0, 0`) while keeping `next-row-id = 0`
/// for `ManifestListWriter::v3` to assign row IDs to surviving pre-v3 data manifests on the first
/// post-upgrade v3 commit.
fn prepare_metadata_for_v3_upgrade(metadata: &TableMetadata) -> Result<TableMetadata> {
    let v2_metadata = if metadata.format_version() == FormatVersion::V1 {
        metadata
            .clone()
            .into_builder(None)
            .upgrade_format_version(FormatVersion::V2)
            .map_err(|e| ErrorCode::Internal(format!("Failed to stage v1->v2 metadata: {e:?}")))?
            .build()
            .map_err(|e| ErrorCode::Internal(format!("Failed to build staged v2 metadata: {e:?}")))?
            .metadata
    } else {
        metadata.clone()
    };

    let mut json = serde_json::to_value(&v2_metadata).map_err(|e| {
        ErrorCode::Internal(format!("Failed to serialize pre-v3 Iceberg metadata: {e}"))
    })?;
    if let Some(obj) = json.as_object_mut() {
        obj.insert("format-version".to_string(), serde_json::json!(3));
    }
    normalize_v3_metadata_json(&mut json);
    serde_json::from_value(json).map_err(|e| {
        ErrorCode::Internal(format!(
            "Failed to deserialize upgraded Iceberg v3 metadata: {e}"
        ))
    })
}

pub(crate) const COMMIT_CONFLICT_MARKER: &str = "Iceberg commit conflict";

pub(crate) fn is_retryable_commit_conflict(err: &ErrorCode) -> bool {
    let msg = err.message();
    msg.contains(COMMIT_CONFLICT_MARKER)
        || msg.contains("ConcurrentModificationException")
        || msg.contains("ConflictException")
        || msg.contains("changed concurrently")
        || msg.contains("CommitFailed")
}

pub(crate) fn apply_table_updates(
    table: &iceberg::table::Table,
    requirements: &[TableRequirement],
    updates: Vec<TableUpdate>,
) -> Result<iceberg::table::Table> {
    for req in requirements {
        req.check(Some(table.metadata())).map_err(|e| {
            ErrorCode::Internal(format!(
                "{COMMIT_CONFLICT_MARKER}: requirement check failed: {e:?}"
            ))
        })?;
    }

    let upgrades_to_v3 = table.metadata().format_version() < FormatVersion::V3
        && updates.iter().any(|u| {
            matches!(u, TableUpdate::UpgradeFormatVersion {
                format_version: FormatVersion::V3
            })
        });
    let base_metadata = if upgrades_to_v3 {
        prepare_metadata_for_v3_upgrade(table.metadata())?
    } else {
        table.metadata().clone()
    };

    let current_loc = table.metadata_location().map(str::to_string);
    let mut builder = base_metadata.into_builder(current_loc.clone());
    for update in updates {
        builder = update
            .apply(builder)
            .map_err(|e| ErrorCode::Internal(format!("Iceberg metadata update failed: {e:?}")))?;
    }
    let metadata = Arc::new(
        builder
            .build()
            .map_err(|e| ErrorCode::Internal(format!("Failed to finalize metadata: {e:?}")))?
            .metadata,
    );

    let mut tbl_builder = iceberg::table::Table::builder()
        .identifier(table.identifier().clone())
        .metadata(metadata)
        .file_io(table.file_io().clone());
    if let Some(cur) = &current_loc {
        let next_loc = MetadataLocation::from_str(cur)
            .map_err(|e| ErrorCode::Internal(format!("Invalid metadata location '{cur}': {e:?}")))?
            .with_next_version()
            .to_string();
        tbl_builder = tbl_builder.metadata_location(next_loc);
    }
    tbl_builder
        .build()
        .map_err(|e| ErrorCode::Internal(format!("Failed to build staged Iceberg table: {e:?}")))
}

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
struct NormalizedLoadTableResult {
    #[serde(rename = "metadata-location")]
    metadata_location: Option<String>,
    metadata: TableMetadata,
    #[serde(default)]
    config: Option<HashMap<String, String>>,
}

fn parse_normalized_rest_load_table_response(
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

fn is_unnormalized_v3_rest_metadata_err(err: &IcebergError) -> bool {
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

async fn commit_rest_table(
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

fn ring_https_client() -> SharedHttpClient {
    SmithyClientBuilder::new().build_with_connector_fn(|settings, runtime_components| {
        let mut conn_builder =
            ConnectorBuilder::default().tls_provider(Provider::Rustls(CryptoMode::Ring));
        conn_builder.set_connector_settings(settings.cloned());
        if let Some(components) = runtime_components {
            conn_builder.set_sleep_impl(components.sleep_impl());
        }
        conn_builder.set_proxy_config(Some(ProxyConfig::from_env()));
        conn_builder.build()
    })
}

async fn create_aws_sdk_config(props: &HashMap<String, String>, endpoint_uri: &str) -> SdkConfig {
    let mut config =
        aws_config::defaults(BehaviorVersion::latest()).http_client(ring_https_client());
    if !endpoint_uri.trim().is_empty() {
        config = config.endpoint_url(endpoint_uri);
    }
    if let (Some(ak), Some(sk)) = (
        props.get("aws_access_key_id"),
        props.get("aws_secret_access_key"),
    ) {
        let token = props.get("aws_session_token").cloned();
        config = config.credentials_provider(Credentials::new(ak, sk, token, None, "properties"));
    }
    if let Some(profile) = props.get("profile_name") {
        config = config.profile_name(profile);
    }
    if let Some(region) = props
        .get("region_name")
        .or_else(|| props.get("aws_region"))
        .or_else(|| props.get("s3.region"))
    {
        config = config.region(Region::new(region.clone()));
    }
    config.load().await
}

async fn commit_glue_table(
    table: &iceberg::table::Table,
    endpoint_uri: &str,
    props: &HashMap<String, String>,
    requirements: Vec<TableRequirement>,
    updates: Vec<TableUpdate>,
) -> Result<iceberg::table::Table> {
    let sdk_cfg = create_aws_sdk_config(props, endpoint_uri).await;
    let client = aws_sdk_glue::Client::new(&sdk_cfg);
    let db_name = table.identifier().namespace().to_url_string();
    let tbl_name = table.identifier().name();
    let catalog_id = props.get("catalog_id").cloned();

    let mut get_req = client.get_table().database_name(&db_name).name(tbl_name);
    if let Some(cid) = &catalog_id {
        get_req = get_req.catalog_id(cid);
    }
    let get_out = get_req
        .send()
        .await
        .map_err(|e| ErrorCode::Internal(format!("Glue get_table failed: {e:?}")))?;
    let glue_tbl = get_out.table().ok_or_else(|| {
        ErrorCode::UnknownTable(format!("Glue table '{db_name}.{tbl_name}' missing"))
    })?;
    let version_id = glue_tbl.version_id().map(str::to_string);
    let prev_loc = glue_tbl
        .parameters()
        .and_then(|p| p.get("metadata_location"))
        .cloned()
        .ok_or_else(|| ErrorCode::Internal("Glue table missing metadata_location".to_string()))?;
    if table.metadata_location() != Some(prev_loc.as_str()) {
        return Err(ErrorCode::Internal(format!(
            "Glue table '{db_name}.{tbl_name}' changed concurrently (expected {prev_loc}, bound {:?})",
            table.metadata_location()
        )));
    }

    let staged = apply_table_updates(table, &requirements, updates)?;
    let new_loc = staged
        .metadata_location()
        .ok_or_else(|| ErrorCode::Internal("Staged Glue table missing metadata_location"))?;
    staged
        .metadata()
        .write_to(staged.file_io(), new_loc)
        .await
        .map_err(|e| ErrorCode::Internal(format!("Failed to write Glue metadata JSON: {e:?}")))?;

    let mut params = glue_tbl.parameters().cloned().unwrap_or_default();
    params.insert("table_type".to_string(), "ICEBERG".to_string());
    params.insert("metadata_location".to_string(), new_loc.to_string());
    params.insert("previous_metadata_location".to_string(), prev_loc);

    let sd = glue_tbl.storage_descriptor().cloned().unwrap_or_else(|| {
        StorageDescriptor::builder()
            .location(staged.metadata().location().to_string())
            .build()
    });
    let mut input_builder = TableInput::builder()
        .name(tbl_name)
        .set_parameters(Some(params))
        .storage_descriptor(sd)
        .table_type(glue_tbl.table_type().unwrap_or("EXTERNAL_TABLE"));
    if let Some(desc) = glue_tbl.description() {
        input_builder = input_builder.description(desc);
    }
    let table_input = input_builder
        .build()
        .map_err(|e| ErrorCode::Internal(format!("Failed to build Glue TableInput: {e:?}")))?;

    let mut upd_req = client
        .update_table()
        .database_name(&db_name)
        .set_skip_archive(Some(true))
        .set_version_id(version_id)
        .table_input(table_input);
    if let Some(cid) = &catalog_id {
        upd_req = upd_req.catalog_id(cid);
    }
    upd_req
        .send()
        .await
        .map_err(|e| ErrorCode::Internal(format!("Glue update_table commit failed: {e:?}")))?;
    Ok(staged)
}

async fn commit_s3tables_table(
    table: &iceberg::table::Table,
    endpoint_uri: &str,
    table_bucket_arn: &str,
    props: &HashMap<String, String>,
    requirements: Vec<TableRequirement>,
    updates: Vec<TableUpdate>,
) -> Result<iceberg::table::Table> {
    let sdk_cfg = create_aws_sdk_config(props, endpoint_uri).await;
    let client = aws_sdk_s3tables::Client::new(&sdk_cfg);
    let ns = table.identifier().namespace().to_url_string();
    let tbl_name = table.identifier().name();

    let get_out = client
        .get_table()
        .table_bucket_arn(table_bucket_arn)
        .namespace(&ns)
        .name(tbl_name)
        .send()
        .await
        .map_err(|e| ErrorCode::Internal(format!("S3Tables get_table failed: {e:?}")))?;
    if get_out.metadata_location() != table.metadata_location() {
        return Err(ErrorCode::Internal(format!(
            "S3Tables table '{ns}.{tbl_name}' changed concurrently"
        )));
    }

    let staged = apply_table_updates(table, &requirements, updates)?;
    let new_loc = staged
        .metadata_location()
        .ok_or_else(|| ErrorCode::Internal("Staged S3Tables table missing metadata_location"))?;
    staged
        .metadata()
        .write_to(staged.file_io(), new_loc)
        .await
        .map_err(|e| ErrorCode::Internal(format!("Failed to write S3Tables metadata: {e:?}")))?;

    client
        .update_table_metadata_location()
        .table_bucket_arn(table_bucket_arn)
        .namespace(&ns)
        .name(tbl_name)
        .version_token(get_out.version_token())
        .metadata_location(new_loc)
        .send()
        .await
        .map_err(|e| ErrorCode::Internal(format!("S3Tables commit failed: {e:?}")))?;
    Ok(staged)
}

fn iceberg_type_to_glue_hive_type(ty: &IcebergType) -> String {
    match ty {
        IcebergType::Primitive(prim) => match prim {
            PrimitiveType::Boolean => "boolean".to_string(),
            PrimitiveType::Int => "int".to_string(),
            PrimitiveType::Long => "bigint".to_string(),
            PrimitiveType::Float => "float".to_string(),
            PrimitiveType::Double => "double".to_string(),
            PrimitiveType::Date => "date".to_string(),
            PrimitiveType::Timestamp
            | PrimitiveType::Timestamptz
            | PrimitiveType::TimestamptzNs => "timestamp".to_string(),
            PrimitiveType::TimestampNs => "timestamp_ns".to_string(),
            PrimitiveType::Time
            | PrimitiveType::String
            | PrimitiveType::Uuid
            | PrimitiveType::Variant => "string".to_string(),
            PrimitiveType::Binary | PrimitiveType::Fixed(_) => "binary".to_string(),
            PrimitiveType::Decimal { precision, scale } => {
                format!("decimal({precision},{scale})")
            }
        },
        IcebergType::Struct(st) => {
            let inner: Vec<String> = st
                .fields()
                .iter()
                .map(|f| {
                    format!(
                        "{}:{}",
                        f.name,
                        iceberg_type_to_glue_hive_type(&f.field_type)
                    )
                })
                .collect();
            format!("struct<{}>", inner.join(", "))
        }
        IcebergType::List(list) => {
            format!(
                "array<{}>",
                iceberg_type_to_glue_hive_type(&list.element_field.field_type)
            )
        }
        IcebergType::Map(map) => {
            format!(
                "map<{},{}>",
                iceberg_type_to_glue_hive_type(&map.key_field.field_type),
                iceberg_type_to_glue_hive_type(&map.value_field.field_type)
            )
        }
    }
}

/// Creates an Iceberg v2/v3 table in AWS Glue Catalog (supporting `PrimitiveType::Variant` and
/// `Timestamptz` / `TimestamptzNs`, which `iceberg-catalog-glue` 0.8 rejects during Hive
/// `StorageDescriptor` column synthesis).
pub(super) async fn create_glue_table(
    catalog: &dyn iceberg::Catalog,
    info: &CatalogInfo,
    glue: &IcebergGlueCatalogOption,
    namespace: &NamespaceIdent,
    mut creation: TableCreation,
) -> Result<iceberg::table::Table> {
    let opt = IcebergCatalogOption::Glue(glue.clone());
    let allow_insecure = StorageSecurityRegistry::allow_insecure();
    ensure_secure_catalog_option(&opt, allow_insecure).map_err(|err| {
        ErrorCode::StorageInsecure(format!(
            "iceberg catalog `{}`: {}",
            info.name_ident.catalog_name,
            err.message()
        ))
    })?;
    let props = catalog_props(&opt, allow_insecure)?;

    let db_name = namespace.to_url_string();
    let table_name = creation.name.clone();
    let location = match &creation.location {
        Some(loc) => loc.clone(),
        None => {
            let ns = catalog.get_namespace(namespace).await.map_err(|e| {
                ErrorCode::UnknownDatabase(format!("Glue database '{db_name}' not found: {e:?}"))
            })?;
            let loc = match ns.properties().get("location") {
                Some(ns_loc) => format!("{}/{table_name}", ns_loc.trim_end_matches('/')),
                None => format!(
                    "{}/{db_name}.db/{table_name}",
                    glue.warehouse.trim_end_matches('/')
                ),
            };
            creation.location = Some(loc.clone());
            loc
        }
    };

    let metadata = TableMetadataBuilder::from_table_creation(creation)
        .map_err(|e| ErrorCode::Internal(format!("Invalid Iceberg table metadata: {e:?}")))?
        .build()
        .map_err(|e| ErrorCode::Internal(format!("Failed to build Iceberg metadata: {e:?}")))?
        .metadata;
    let metadata_location = MetadataLocation::new_with_table_location(location).to_string();

    let file_io = FileIO::from_path(&glue.warehouse)
        .map_err(|e| ErrorCode::BadArguments(format!("Invalid Glue warehouse URI: {e:?}")))?
        .with_props(glue_file_io_props(&glue.address, &props))
        .build()
        .map_err(|e| ErrorCode::Internal(format!("Failed to build Glue FileIO: {e:?}")))?;
    metadata
        .write_to(&file_io, &metadata_location)
        .await
        .map_err(|e| ErrorCode::Internal(format!("Failed to write Glue metadata JSON: {e:?}")))?;

    let mut glue_cols = Vec::with_capacity(metadata.current_schema().as_struct().fields().len());
    for field in metadata.current_schema().as_struct().fields() {
        let col_params = HashMap::from([
            ("iceberg.field.id".to_string(), field.id.to_string()),
            (
                "iceberg.field.optional".to_string(),
                (!field.required).to_string(),
            ),
            ("iceberg.field.current".to_string(), "true".to_string()),
        ]);
        let mut col_builder = GlueColumn::builder()
            .name(&field.name)
            .r#type(iceberg_type_to_glue_hive_type(&field.field_type))
            .set_parameters(Some(col_params));
        if let Some(doc) = &field.doc {
            col_builder = col_builder.comment(doc);
        }
        glue_cols.push(
            col_builder
                .build()
                .map_err(|e| ErrorCode::Internal(format!("Invalid Glue column: {e:?}")))?,
        );
    }

    let mut params = metadata.properties().clone();
    let description = params.remove("comment");
    params.insert("table_type".to_string(), "ICEBERG".to_string());
    params.insert("metadata_location".to_string(), metadata_location);

    let sd = StorageDescriptor::builder()
        .location(metadata.location().to_string())
        .set_columns(Some(glue_cols))
        .build();
    let mut table_input_builder = TableInput::builder()
        .name(&table_name)
        .table_type("EXTERNAL_TABLE")
        .storage_descriptor(sd)
        .set_parameters(Some(params));
    if let Some(desc) = description {
        table_input_builder = table_input_builder.description(desc);
    }
    let table_input = table_input_builder
        .build()
        .map_err(|e| ErrorCode::Internal(format!("Failed to build Glue TableInput: {e:?}")))?;

    let sdk_cfg = create_aws_sdk_config(&props, &glue.address).await;
    let client = aws_sdk_glue::Client::new(&sdk_cfg);
    let mut create_req = client
        .create_table()
        .database_name(&db_name)
        .table_input(table_input);
    if let Some(cid) = props.get("catalog_id") {
        create_req = create_req.catalog_id(cid);
    }
    create_req
        .send()
        .await
        .map_err(|e| ErrorCode::Internal(format!("Glue create_table failed: {e:?}")))?;

    let ident = TableIdent::new(NamespaceIdent::new(db_name), table_name);
    catalog
        .load_table(&ident)
        .await
        .map_err(|e| ErrorCode::Internal(format!("Failed to load created Glue table: {e:?}")))
}

#[cfg(test)]
mod tests {
    use iceberg::io::FileIOBuilder;
    use iceberg::spec::MAIN_BRANCH;
    use iceberg::spec::NestedField;
    use iceberg::spec::Operation;
    use iceberg::spec::PartitionSpec;
    use iceberg::spec::Schema;
    use iceberg::spec::Snapshot;
    use iceberg::spec::SortOrder;
    use iceberg::spec::Summary;

    use super::*;

    #[test]
    fn test_apply_table_updates_upgrades_v2_with_historical_snapshots_to_v3_and_roundtrips_json() {
        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "id", IcebergType::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();
        let v2_snap = Snapshot::builder()
            .with_snapshot_id(101)
            .with_sequence_number(1)
            .with_timestamp_ms(1_700_000_000_000)
            .with_manifest_list("memory:///wh/db/t/metadata/snap-101.avro")
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::from([(
                    "total-records".to_string(),
                    "5".to_string(),
                )]),
            })
            .with_schema_id(0)
            .build();
        let v2_meta = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "memory:///wh/db/t".to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .set_branch_snapshot(v2_snap, MAIN_BRANCH)
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        let table = iceberg::table::Table::builder()
            .identifier(TableIdent::new(NamespaceIdent::new("db".to_string()), "t".to_string()))
            .metadata(Arc::new(v2_meta))
            .metadata_location("memory:///wh/db/t/metadata/00001-00000000-0000-0000-0000-000000000001.metadata.json")
            .file_io(FileIOBuilder::new("memory").build().unwrap())
            .build()
            .unwrap();

        let staged = apply_table_updates(
            &table,
            &[TableRequirement::UuidMatch {
                uuid: table.metadata().uuid(),
            }],
            vec![
                TableUpdate::UpgradeFormatVersion {
                    format_version: FormatVersion::V3,
                },
                TableUpdate::SetProperties {
                    updates: HashMap::from([(
                        "write.parquet.compression-codec".to_string(),
                        "snappy".to_string(),
                    )]),
                },
            ],
        )
        .unwrap();

        assert_eq!(staged.metadata().format_version(), FormatVersion::V3);
        assert_eq!(staged.metadata().next_row_id(), 0);
        assert_eq!(staged.metadata().current_snapshot_id(), Some(101));

        let json_str = serde_json::to_string(staged.metadata()).unwrap();
        let parsed: TableMetadata = serde_json::from_str(&json_str).unwrap();
        assert_eq!(parsed.format_version(), FormatVersion::V3);
        assert_eq!(parsed.next_row_id(), 0);
        assert_eq!(
            parsed.snapshot_by_id(101).unwrap().row_range(),
            Some((0, 0))
        );

        // Simulate a REST catalog server's `LoadTableResult` JSON after upgrading a v2 table to v3
        // where historical snapshots lack `first-row-id` and `added-rows`:
        let mut raw_meta_json = serde_json::to_value(table.metadata()).unwrap();
        raw_meta_json["format-version"] = serde_json::json!(3);
        raw_meta_json["next-row-id"] = serde_json::json!(0);
        let raw_err = serde_json::from_value::<TableMetadata>(raw_meta_json.clone()).unwrap_err();
        let ice_err = IcebergError::new(
            IcebergErrorKind::Unexpected,
            "Failed to parse response from rest catalog server",
        )
        .with_source(raw_err);
        assert!(
            is_unnormalized_v3_rest_metadata_err(&ice_err),
            "actual serde error must trigger REST v3 metadata normalization: {ice_err:?}"
        );

        let load_resp = serde_json::json!({
            "metadata-location": "memory:///wh/db/t/metadata/00002.metadata.json",
            "metadata": raw_meta_json,
            "config": { "s3.region": "us-east-2" }
        });
        let loaded = parse_normalized_rest_load_table_response(load_resp).unwrap();
        assert_eq!(loaded.metadata.format_version(), FormatVersion::V3);
        assert_eq!(
            loaded.metadata.snapshot_by_id(101).unwrap().row_range(),
            Some((0, 0))
        );
        assert_eq!(
            loaded.config.unwrap().get("s3.region").map(String::as_str),
            Some("us-east-2")
        );
    }
}
