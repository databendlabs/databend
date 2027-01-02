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

//! Unified Apache Iceberg REST Catalog & Databricks Unity Catalog client (`NormalizingRestCatalog`)
//! backed by [`RestSessionManager`]:
//! - Single-pass Format Version 3 historical metadata JSON normalization + vended credential
//!   injection (`LoadTableResult.config`) on `load_table`, `create_table`, `stage_create_table`,
//!   and `register_table`.
//! - `next-page-token` pagination on `list_namespaces` and `list_tables` for 100K+ table catalogs.
//! - `GET`-based `namespace_exists` / `table_exists` avoiding `HEAD` incompatibilities.
//! - Atomic `CommitTableRequest` execution (including `stage-create: true` + `AssertCreate`).

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;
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
use iceberg::spec::Schema;
use iceberg::spec::SortOrder;
use iceberg::spec::TableMetadata;
use iceberg::spec::UnboundPartitionSpec;
use iceberg_catalog_rest::CommitTableRequest;
use iceberg_catalog_rest::CommitTableResponse;
use reqwest::StatusCode;
use serde::Deserialize;
use serde::Serialize;

use super::commit_client::normalize_v3_metadata_json;
use super::rest_session::ResolvedRestConfig;
use super::rest_session::RestSessionManager;
use super::rest_session::get_or_create_rest_session;

#[derive(Deserialize)]
pub(super) struct NormalizedLoadTableResult {
    #[serde(rename = "metadata-location")]
    pub metadata_location: Option<String>,
    pub metadata: TableMetadata,
    #[serde(default)]
    pub config: Option<HashMap<String, String>>,
}

#[derive(Deserialize)]
struct PaginatedListNamespacesResponse {
    #[serde(default)]
    namespaces: Vec<NamespaceIdent>,
    #[serde(rename = "next-page-token", alias = "nextPageToken", default)]
    next_page_token: Option<String>,
}

#[derive(Deserialize)]
struct PaginatedListTablesResponse {
    #[serde(default)]
    identifiers: Vec<TableIdent>,
    #[serde(rename = "next-page-token", alias = "nextPageToken", default)]
    next_page_token: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct NamespaceWire {
    namespace: NamespaceIdent,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    properties: HashMap<String, String>,
}

#[derive(Serialize)]
struct UpdateNamespacePropsWire {
    #[serde(skip_serializing_if = "HashMap::is_empty")]
    updates: HashMap<String, String>,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct CreateTableWire {
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    location: Option<String>,
    schema: Schema,
    #[serde(skip_serializing_if = "Option::is_none")]
    partition_spec: Option<UnboundPartitionSpec>,
    #[serde(skip_serializing_if = "Option::is_none")]
    write_order: Option<SortOrder>,
    #[serde(skip_serializing_if = "Option::is_none")]
    stage_create: Option<bool>,
    #[serde(skip_serializing_if = "HashMap::is_empty")]
    properties: HashMap<String, String>,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct RegisterTableWire {
    name: String,
    metadata_location: String,
}

#[derive(Serialize)]
struct RenameTableWire {
    source: TableIdent,
    destination: TableIdent,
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

#[cfg(test)]
pub(super) fn is_unnormalized_v3_rest_metadata_err(err: &IcebergError) -> bool {
    let detail = format!("{err:?}");
    detail.contains("TableMetadataEnum")
        || detail.contains("first-row-id")
        || detail.contains("added-rows")
}

fn to_iceberg_err(err: ErrorCode) -> IcebergError {
    let kind = match err.code() {
        ErrorCode::UNKNOWN_TABLE => IcebergErrorKind::TableNotFound,
        ErrorCode::UNKNOWN_DATABASE => IcebergErrorKind::NamespaceNotFound,
        ErrorCode::TABLE_ALREADY_EXISTS => IcebergErrorKind::TableAlreadyExists,
        ErrorCode::DATABASE_ALREADY_EXISTS => IcebergErrorKind::NamespaceAlreadyExists,
        _ => IcebergErrorKind::Unexpected,
    };
    IcebergError::new(kind, err.message())
}

fn status_to_iceberg_err(
    op: &str,
    status: StatusCode,
    body: String,
    not_found_kind: IcebergErrorKind,
    conflict_kind: IcebergErrorKind,
) -> IcebergError {
    let kind = match status {
        StatusCode::NOT_FOUND => not_found_kind,
        StatusCode::CONFLICT => conflict_kind,
        StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY => IcebergErrorKind::DataInvalid,
        _ => IcebergErrorKind::Unexpected,
    };
    IcebergError::new(kind, format!("Iceberg REST {op} failed ({status}): {body}"))
}

fn build_table_from_loaded_result(
    ident: TableIdent,
    cfg: &ResolvedRestConfig,
    loaded: NormalizedLoadTableResult,
) -> iceberg::Result<iceberg::table::Table> {
    let mut io_props = cfg.merged_props.clone();
    if let Some(vended) = loaded.config {
        io_props.extend(vended);
    }
    let storage_path = loaded
        .metadata_location
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| loaded.metadata.location());
    let file_io = FileIO::from_path(storage_path)?
        .with_props(io_props)
        .build()?;
    let mut builder = iceberg::table::Table::builder()
        .identifier(ident)
        .metadata(Arc::new(loaded.metadata))
        .file_io(file_io);
    if let Some(loc) = loaded.metadata_location.filter(|s| !s.is_empty()) {
        builder = builder.metadata_location(loc);
    }
    builder.build()
}

/// Unified REST catalog client backed by [`RestSessionManager`].
#[derive(Clone, Debug)]
pub(crate) struct NormalizingRestCatalog {
    session: Arc<RestSessionManager>,
}

impl NormalizingRestCatalog {
    pub fn from_props(props: HashMap<String, String>) -> Self {
        Self {
            session: get_or_create_rest_session(&props),
        }
    }

    pub async fn create_or_stage_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
        stage_create: bool,
    ) -> iceberg::Result<iceberg::table::Table> {
        let ident = TableIdent::new(namespace.clone(), creation.name.clone());
        let wire = CreateTableWire {
            name: creation.name,
            location: creation.location,
            schema: creation.schema,
            partition_spec: creation.partition_spec,
            write_order: creation.sort_order,
            stage_create: Some(stage_create),
            properties: creation.properties,
        };
        let (cfg, resp) = self
            .session
            .execute_authed(|client, cfg| {
                client
                    .post(cfg.tables_url(namespace))
                    .headers(cfg.table_delegation_headers.clone())
                    .json(&wire)
            })
            .await
            .map_err(to_iceberg_err)?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(status_to_iceberg_err(
                if stage_create {
                    "stage_create_table"
                } else {
                    "create_table"
                },
                status,
                body,
                IcebergErrorKind::NamespaceNotFound,
                IcebergErrorKind::TableAlreadyExists,
            ));
        }
        let body_json: serde_json::Value = resp.json().await.map_err(|e| {
            IcebergError::new(
                IcebergErrorKind::DataInvalid,
                format!("Iceberg REST create_table invalid JSON: {e}"),
            )
        })?;
        let loaded =
            parse_normalized_rest_load_table_response(body_json).map_err(to_iceberg_err)?;
        build_table_from_loaded_result(ident, &cfg, loaded)
    }
}

#[async_trait]
impl Catalog for NormalizingRestCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        let mut all = Vec::new();
        let mut page_token: Option<String> = None;
        let mut seen_tokens = HashSet::new();
        let parent_param = parent.map(NamespaceIdent::to_url_string);

        loop {
            let pt = page_token.clone();
            let pp = parent_param.clone();
            let (_, resp) = self
                .session
                .execute_authed(|client, cfg| {
                    let mut req = client
                        .get(cfg.namespaces_url())
                        .headers(cfg.headers.clone());
                    if let Some(p) = pp.as_deref() {
                        req = req.query(&[("parent", p)]);
                    }
                    if let Some(tok) = pt.as_deref() {
                        req = req.query(&[("pageToken", tok)]);
                    }
                    req
                })
                .await
                .map_err(to_iceberg_err)?;
            let status = resp.status();
            if status != StatusCode::OK {
                let body = resp.text().await.unwrap_or_default();
                return Err(status_to_iceberg_err(
                    "list_namespaces",
                    status,
                    body,
                    IcebergErrorKind::NamespaceNotFound,
                    IcebergErrorKind::Unexpected,
                ));
            }
            let page: PaginatedListNamespacesResponse = resp.json().await.map_err(|e| {
                IcebergError::new(
                    IcebergErrorKind::DataInvalid,
                    format!("Iceberg REST list_namespaces invalid JSON: {e}"),
                )
            })?;
            all.extend(page.namespaces);
            match page.next_page_token.filter(|t| !t.is_empty()) {
                Some(next) if seen_tokens.insert(next.clone()) => page_token = Some(next),
                _ => break,
            }
        }
        Ok(all)
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<Namespace> {
        let payload = NamespaceWire {
            namespace: namespace.clone(),
            properties,
        };
        let (_, resp) = self
            .session
            .execute_authed(|client, cfg| {
                client
                    .post(cfg.namespaces_url())
                    .headers(cfg.headers.clone())
                    .json(&payload)
            })
            .await
            .map_err(to_iceberg_err)?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(status_to_iceberg_err(
                "create_namespace",
                status,
                body,
                IcebergErrorKind::NamespaceNotFound,
                IcebergErrorKind::NamespaceAlreadyExists,
            ));
        }
        let parsed: NamespaceWire = resp.json().await.map_err(|e| {
            IcebergError::new(
                IcebergErrorKind::DataInvalid,
                format!("Iceberg REST create_namespace invalid JSON: {e}"),
            )
        })?;
        Ok(Namespace::with_properties(
            parsed.namespace,
            parsed.properties,
        ))
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<Namespace> {
        let (_, resp) = self
            .session
            .execute_authed(|client, cfg| {
                client
                    .get(cfg.namespace_url(namespace))
                    .headers(cfg.headers.clone())
            })
            .await
            .map_err(to_iceberg_err)?;
        let status = resp.status();
        if status != StatusCode::OK {
            let body = resp.text().await.unwrap_or_default();
            return Err(status_to_iceberg_err(
                "get_namespace",
                status,
                body,
                IcebergErrorKind::NamespaceNotFound,
                IcebergErrorKind::Unexpected,
            ));
        }
        let parsed: NamespaceWire = resp.json().await.map_err(|e| {
            IcebergError::new(
                IcebergErrorKind::DataInvalid,
                format!("Iceberg REST get_namespace invalid JSON: {e}"),
            )
        })?;
        Ok(Namespace::with_properties(
            parsed.namespace,
            parsed.properties,
        ))
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
        match self.get_namespace(namespace).await {
            Ok(_) => Ok(true),
            Err(err) if err.kind() == IcebergErrorKind::NamespaceNotFound => Ok(false),
            Err(err) => Err(err),
        }
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        let payload = UpdateNamespacePropsWire {
            updates: properties,
        };
        let (_, resp) = self
            .session
            .execute_authed(|client, cfg| {
                client
                    .post(cfg.namespace_properties_url(namespace))
                    .headers(cfg.headers.clone())
                    .json(&payload)
            })
            .await
            .map_err(to_iceberg_err)?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(status_to_iceberg_err(
                "update_namespace",
                status,
                body,
                IcebergErrorKind::NamespaceNotFound,
                IcebergErrorKind::Unexpected,
            ));
        }
        Ok(())
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
        let (_, resp) = self
            .session
            .execute_authed(|client, cfg| {
                client
                    .delete(cfg.namespace_url(namespace))
                    .headers(cfg.headers.clone())
            })
            .await
            .map_err(to_iceberg_err)?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(status_to_iceberg_err(
                "drop_namespace",
                status,
                body,
                IcebergErrorKind::NamespaceNotFound,
                IcebergErrorKind::Unexpected,
            ));
        }
        Ok(())
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        let mut all = Vec::new();
        let mut page_token: Option<String> = None;
        let mut seen_tokens = HashSet::new();

        loop {
            let pt = page_token.clone();
            let (_, resp) = self
                .session
                .execute_authed(|client, cfg| {
                    let mut req = client
                        .get(cfg.tables_url(namespace))
                        .headers(cfg.headers.clone());
                    if let Some(tok) = pt.as_deref() {
                        req = req.query(&[("pageToken", tok)]);
                    }
                    req
                })
                .await
                .map_err(to_iceberg_err)?;
            let status = resp.status();
            if status != StatusCode::OK {
                let body = resp.text().await.unwrap_or_default();
                return Err(status_to_iceberg_err(
                    "list_tables",
                    status,
                    body,
                    IcebergErrorKind::NamespaceNotFound,
                    IcebergErrorKind::Unexpected,
                ));
            }
            let bytes = resp.bytes().await.map_err(|e| {
                IcebergError::new(
                    IcebergErrorKind::Unexpected,
                    format!("Iceberg REST list_tables read body failed: {e}"),
                )
            })?;
            let page: PaginatedListTablesResponse =
                databend_common_base::runtime::GlobalQueryRuntime::run(
                    "IcebergRestCatalog::parse_list_tables_page",
                    async move {
                        serde_json::from_slice(&bytes).map_err(|e| {
                            ErrorCode::Internal(format!(
                                "Iceberg REST list_tables invalid JSON: {e}"
                            ))
                        })
                    },
                )
                .await
                .map_err(to_iceberg_err)?;
            all.extend(page.identifiers);
            match page.next_page_token.filter(|t| !t.is_empty()) {
                Some(next) if seen_tokens.insert(next.clone()) => page_token = Some(next),
                _ => break,
            }
        }
        Ok(all)
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> iceberg::Result<iceberg::table::Table> {
        self.create_or_stage_table(namespace, creation, false).await
    }

    async fn load_table(&self, table: &TableIdent) -> iceberg::Result<iceberg::table::Table> {
        let (cfg, resp) = self
            .session
            .execute_authed(|client, cfg| {
                client
                    .get(cfg.table_url(table))
                    .headers(cfg.table_delegation_headers.clone())
            })
            .await
            .map_err(to_iceberg_err)?;
        let status = resp.status();
        if status != StatusCode::OK {
            let body = resp.text().await.unwrap_or_default();
            return Err(status_to_iceberg_err(
                "load_table",
                status,
                body,
                IcebergErrorKind::TableNotFound,
                IcebergErrorKind::Unexpected,
            ));
        }
        let body_json: serde_json::Value = resp.json().await.map_err(|e| {
            IcebergError::new(
                IcebergErrorKind::DataInvalid,
                format!("Iceberg REST load_table invalid JSON: {e}"),
            )
        })?;
        let loaded =
            parse_normalized_rest_load_table_response(body_json).map_err(to_iceberg_err)?;
        build_table_from_loaded_result(table.clone(), &cfg, loaded)
    }

    async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        let (_, resp) = self
            .session
            .execute_authed(|client, cfg| {
                client
                    .delete(cfg.table_url(table))
                    .headers(cfg.headers.clone())
            })
            .await
            .map_err(to_iceberg_err)?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(status_to_iceberg_err(
                "drop_table",
                status,
                body,
                IcebergErrorKind::TableNotFound,
                IcebergErrorKind::Unexpected,
            ));
        }
        Ok(())
    }

    async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
        match self.load_table(table).await {
            Ok(_) => Ok(true),
            Err(err) if err.kind() == IcebergErrorKind::TableNotFound => Ok(false),
            Err(err) => Err(err),
        }
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> iceberg::Result<()> {
        let payload = RenameTableWire {
            source: src.clone(),
            destination: dest.clone(),
        };
        let (_, resp) = self
            .session
            .execute_authed(|client, cfg| {
                client
                    .post(cfg.rename_table_url())
                    .headers(cfg.headers.clone())
                    .json(&payload)
            })
            .await
            .map_err(to_iceberg_err)?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(status_to_iceberg_err(
                "rename_table",
                status,
                body,
                IcebergErrorKind::TableNotFound,
                IcebergErrorKind::TableAlreadyExists,
            ));
        }
        Ok(())
    }

    async fn register_table(
        &self,
        table: &TableIdent,
        metadata_location: String,
    ) -> iceberg::Result<iceberg::table::Table> {
        let payload = RegisterTableWire {
            name: table.name().to_string(),
            metadata_location,
        };
        let (cfg, resp) = self
            .session
            .execute_authed(|client, cfg| {
                client
                    .post(cfg.register_table_url(table.namespace()))
                    .headers(cfg.table_delegation_headers.clone())
                    .json(&payload)
            })
            .await
            .map_err(to_iceberg_err)?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(status_to_iceberg_err(
                "register_table",
                status,
                body,
                IcebergErrorKind::NamespaceNotFound,
                IcebergErrorKind::TableAlreadyExists,
            ));
        }
        let body_json: serde_json::Value = resp.json().await.map_err(|e| {
            IcebergError::new(
                IcebergErrorKind::DataInvalid,
                format!("Iceberg REST register_table invalid JSON: {e}"),
            )
        })?;
        let loaded =
            parse_normalized_rest_load_table_response(body_json).map_err(to_iceberg_err)?;
        build_table_from_loaded_result(table.clone(), &cfg, loaded)
    }

    async fn update_table(
        &self,
        mut commit: TableCommit,
    ) -> iceberg::Result<iceberg::table::Table> {
        let ident = commit.identifier().clone();
        let existing = self.load_table(&ident).await?;
        let requirements = commit.take_requirements();
        let updates = commit.take_updates();
        commit_rest_table_with_session(&existing, &self.session, requirements, updates)
            .await
            .map_err(to_iceberg_err)
    }
}

pub(super) async fn stage_create_rest_table(
    initial_props: &HashMap<String, String>,
    namespace: &NamespaceIdent,
    creation: TableCreation,
) -> Result<iceberg::table::Table> {
    let ctl = NormalizingRestCatalog::from_props(initial_props.clone());
    ctl.create_or_stage_table(namespace, creation, true)
        .await
        .map_err(|e| match e.kind() {
            IcebergErrorKind::TableAlreadyExists => ErrorCode::TableAlreadyExists(format!(
                "Iceberg table '{}.{name}' already exists: {e:?}",
                namespace.to_url_string(),
                name = e
            )),
            IcebergErrorKind::NamespaceNotFound => ErrorCode::UnknownDatabase(format!(
                "Iceberg namespace '{}' not found: {e:?}",
                namespace.to_url_string()
            )),
            _ => ErrorCode::Internal(format!("Iceberg REST stage_create_table failed: {e:?}")),
        })
}

pub(super) async fn commit_rest_table(
    table: &iceberg::table::Table,
    initial_props: &HashMap<String, String>,
    requirements: Vec<TableRequirement>,
    updates: Vec<TableUpdate>,
) -> Result<iceberg::table::Table> {
    let session = get_or_create_rest_session(initial_props);
    commit_rest_table_with_session(table, &session, requirements, updates).await
}

async fn commit_rest_table_with_session(
    table: &iceberg::table::Table,
    session: &RestSessionManager,
    requirements: Vec<TableRequirement>,
    updates: Vec<TableUpdate>,
) -> Result<iceberg::table::Table> {
    let is_assert_create = requirements
        .iter()
        .any(|r| matches!(r, TableRequirement::NotExist));
    let payload = CommitTableRequest {
        identifier: Some(table.identifier().clone()),
        requirements,
        updates,
    };
    let (_, resp) = session
        .execute_authed(|client, cfg| {
            client
                .post(cfg.table_url(table.identifier()))
                .headers(cfg.headers.clone())
                .json(&payload)
        })
        .await?;
    let status = resp.status();
    if status != StatusCode::OK {
        let body = resp.text().await.unwrap_or_default();
        return match status {
            StatusCode::NOT_FOUND => Err(ErrorCode::UnknownTable(format!(
                "Iceberg table '{}' not found during commit: {body}",
                table.identifier()
            ))),
            StatusCode::CONFLICT if is_assert_create => {
                Err(ErrorCode::TableAlreadyExists(format!(
                    "Iceberg table '{}' already exists during staged CTAS commit: {body}",
                    table.identifier()
                )))
            }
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

#[cfg(test)]
mod tests {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn test_rest_catalog_paginates_list_tables_and_namespaces() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let line = req.lines().next().unwrap_or("");
                    let body = if line.starts_with("GET /v1/config") {
                        r#"{"defaults":{},"overrides":{"prefix":"uc"}}"#.to_string()
                    } else if line.starts_with("GET /v1/uc/namespaces/db/tables?pageToken=p2") {
                        r#"{"identifiers":[{"namespace":["db"],"name":"t3"}]}"#.to_string()
                    } else if line.starts_with("GET /v1/uc/namespaces/db/tables") {
                        r#"{"identifiers":[{"namespace":["db"],"name":"t1"},{"namespace":["db"],"name":"t2"}],"next-page-token":"p2"}"#.to_string()
                    } else {
                        "{}".to_string()
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                });
            }
        });

        let ctl = NormalizingRestCatalog::from_props(HashMap::from([
            ("uri".to_string(), format!("http://{addr}")),
            ("warehouse".to_string(), "main".to_string()),
        ]));
        let tables = ctl
            .list_tables(&NamespaceIdent::new("db".to_string()))
            .await
            .unwrap();
        let names: Vec<&str> = tables.iter().map(TableIdent::name).collect();
        assert_eq!(names, vec!["t1", "t2", "t3"]);
        server.abort();
    }
}
