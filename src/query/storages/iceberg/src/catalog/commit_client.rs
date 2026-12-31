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
use databend_common_storage::StorageSecurityRegistry;
use iceberg::MetadataLocation;
use iceberg::TableRequirement;
use iceberg::TableUpdate;
use iceberg_catalog_rest::CommitTableRequest;
use iceberg_catalog_rest::CommitTableResponse;
use reqwest::StatusCode;
use reqwest::header::AUTHORIZATION;
use reqwest::header::CONTENT_TYPE;
use reqwest::header::HeaderMap;
use reqwest::header::HeaderName;
use reqwest::header::HeaderValue;
use serde::Deserialize;

use super::builder::catalog_props;
use super::builder::ensure_secure_catalog_option;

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

pub(crate) fn apply_table_updates(
    table: &iceberg::table::Table,
    requirements: &[TableRequirement],
    updates: Vec<TableUpdate>,
) -> Result<iceberg::table::Table> {
    for req in requirements {
        req.check(Some(table.metadata())).map_err(|e| {
            ErrorCode::Internal(format!("Iceberg commit requirement check failed: {e:?}"))
        })?;
    }

    let current_loc = table.metadata_location().map(str::to_string);
    let mut builder = table.metadata().clone().into_builder(current_loc.clone());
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

async fn commit_rest_table(
    table: &iceberg::table::Table,
    initial_props: &HashMap<String, String>,
    requirements: Vec<TableRequirement>,
    updates: Vec<TableUpdate>,
) -> Result<iceberg::table::Table> {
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
    let ns_encoded = table.identifier().namespace().to_url_string();
    let tbl_name = table.identifier().name();
    let commit_url = match merged_props
        .get("prefix")
        .map(|p| p.trim_matches('/'))
        .filter(|p| !p.is_empty())
    {
        Some(prefix) => format!("{uri}/v1/{prefix}/namespaces/{ns_encoded}/tables/{tbl_name}"),
        None => format!("{uri}/v1/namespaces/{ns_encoded}/tables/{tbl_name}"),
    };

    let payload = CommitTableRequest {
        identifier: Some(table.identifier().clone()),
        requirements,
        updates,
    };
    let mut post_req = client.post(&commit_url).headers(headers).json(&payload);
    if let Some(tok) = &token {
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
    let committed: CommitTableResponse = resp
        .json()
        .await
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

#[cfg(test)]
pub(crate) struct InMemoryCommitBackend(pub parking_lot::Mutex<iceberg::table::Table>);

#[cfg(test)]
#[async_trait]
impl IcebergCommitBackend for InMemoryCommitBackend {
    async fn commit_updates(
        &self,
        _table: &iceberg::table::Table,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> Result<iceberg::table::Table> {
        let current = self.0.lock().clone();
        let updated = apply_table_updates(&current, &requirements, updates)?;
        *self.0.lock() = updated.clone();
        Ok(updated)
    }
}
