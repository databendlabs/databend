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

//! Iceberg REST Catalog HTTP JSON wire payloads and Format Version 3 response normalization.

use std::collections::HashMap;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use iceberg::NamespaceIdent;
use iceberg::TableIdent;
use iceberg::spec::Schema;
use iceberg::spec::SortOrder;
use iceberg::spec::TableMetadata;
use iceberg::spec::UnboundPartitionSpec;
use serde::Deserialize;
use serde::Serialize;

use crate::catalog::commit_client::normalize_v3_metadata_json;

#[derive(Deserialize)]
pub(crate) struct NormalizedLoadTableResult {
    #[serde(rename = "metadata-location")]
    pub metadata_location: Option<String>,
    pub metadata: TableMetadata,
    #[serde(default)]
    pub config: Option<HashMap<String, String>>,
}

#[derive(Deserialize)]
pub(super) struct PaginatedListNamespacesResponse {
    #[serde(default)]
    pub namespaces: Vec<NamespaceIdent>,
    #[serde(rename = "next-page-token", alias = "nextPageToken", default)]
    pub next_page_token: Option<String>,
}

#[derive(Deserialize)]
pub(super) struct PaginatedListTablesResponse {
    #[serde(default)]
    pub identifiers: Vec<TableIdent>,
    #[serde(rename = "next-page-token", alias = "nextPageToken", default)]
    pub next_page_token: Option<String>,
}

#[derive(Serialize, Deserialize)]
pub(super) struct NamespaceWire {
    pub namespace: NamespaceIdent,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub properties: HashMap<String, String>,
}

#[derive(Serialize)]
pub(super) struct UpdateNamespacePropsWire {
    #[serde(skip_serializing_if = "HashMap::is_empty")]
    pub updates: HashMap<String, String>,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
pub(super) struct CreateTableWire {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
    pub schema: Schema,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition_spec: Option<UnboundPartitionSpec>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub write_order: Option<SortOrder>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stage_create: Option<bool>,
    #[serde(skip_serializing_if = "HashMap::is_empty")]
    pub properties: HashMap<String, String>,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
pub(super) struct RegisterTableWire {
    pub name: String,
    pub metadata_location: String,
}

#[derive(Serialize)]
pub(super) struct RenameTableWire {
    pub source: TableIdent,
    pub destination: TableIdent,
}

pub(crate) fn parse_normalized_rest_load_table_response(
    mut body_json: serde_json::Value,
) -> Result<NormalizedLoadTableResult> {
    if let Some(meta_json) = body_json.get_mut("metadata") {
        normalize_v3_metadata_json(meta_json);
    }
    serde_json::from_value(body_json)
        .map_err(|e| ErrorCode::Internal(format!("Iceberg REST load_table parse failed: {e}")))
}

#[cfg(test)]
pub(crate) fn is_unnormalized_v3_rest_metadata_err(err: &iceberg::Error) -> bool {
    let detail = format!("{err:?}");
    detail.contains("TableMetadataEnum")
        || detail.contains("first-row-id")
        || detail.contains("added-rows")
}
