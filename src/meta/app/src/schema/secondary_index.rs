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

use std::time::Duration;

use databend_common_expression::TableDataType;
use databend_meta_client::kvapi;
use serde::Deserialize;
use serde::Serialize;

use crate::schema::EmptyProto;
use crate::tenant::Tenant;
use crate::tenant_key::ident::TIdent;
use crate::tenant_key::resource::TenantResource;

pub const HISTORY_RETENTION: Duration = Duration::from_secs(3600);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, kvapi::KeyCodec)]
pub struct SecondaryIndexId {
    pub table_id: u64,
    pub version: String,
}

/// Per-attempt keys allow concurrent builders. GC can atomically test the
/// enclosing version prefix without modifying the publication sequence.
pub const BUILD_TTL: Duration = Duration::from_secs(300);

#[derive(Debug, Clone, PartialEq, Eq, kvapi::KeyCodec)]
pub struct IndexBuild {
    pub table_id: u64,
    pub version: String,
    pub attempt: String,
}

pub type BuildIdent = TIdent<BuildResource, IndexBuild>;
pub struct BuildResource;
impl TenantResource for BuildResource {
    const PREFIX: &'static str = "__fd_secondary_index_build";
    const TYPE: &'static str = "SecondaryIndexBuild";
    const HAS_TENANT: bool = false;
    type ValueType = EmptyProto;
}

impl SecondaryIndexId {
    pub fn build_key(&self, tenant: &Tenant, attempt: &str) -> BuildIdent {
        BuildIdent::new_generic(tenant, IndexBuild {
            table_id: self.table_id,
            version: self.version.clone(),
            attempt: attempt.into(),
        })
    }
}

pub enum BuildAction {
    Register(u64),
    Renew,
    Release,
}

pub type HeadIdent = TIdent<HeadResource, SecondaryIndexId>;
pub struct HeadResource;
impl TenantResource for HeadResource {
    const PREFIX: &'static str = "__fd_secondary_index";
    const TYPE: &'static str = "SecondaryIndexHead";
    const HAS_TENANT: bool = false;
    type ValueType = SecondaryIndexHead;
}

#[derive(Debug, Clone, PartialEq, Eq, kvapi::KeyCodec)]
pub struct RetiredIndex {
    pub table_id: u64,
    pub version: String,
    pub seq: u64,
}

pub type HistoryIdent = TIdent<HistoryResource, RetiredIndex>;
pub struct HistoryResource;
impl TenantResource for HistoryResource {
    const PREFIX: &'static str = "__fd_secondary_index_history";
    const TYPE: &'static str = "SecondaryIndexHistory";
    const HAS_TENANT: bool = false;
    type ValueType = SecondaryIndexHead;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SecondaryIndexHead {
    pub key_type: TableDataType,
    /// New files older than this fence can no longer be published.
    pub gc_before_ms: i64,
    /// None between CREATE and the first successful REFRESH, even for an empty table.
    pub snapshot: Option<SecondaryIndexSnapshot>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecondaryIndexSnapshot {
    pub format_version: u64,
    pub manifest: String,
    pub segments: String,
    pub blocks: String,
    pub blocks_footer_offset: u64,
}

impl SecondaryIndexSnapshot {
    pub const VERSION: u64 = 1;

    pub fn segments_location(&self) -> (String, u64) {
        (self.segments.clone(), self.format_version)
    }

    pub fn blocks_location(&self) -> (String, u64) {
        (self.blocks.clone(), self.format_version)
    }
}

/// A scan must see one publication across all pruning workers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinnedSecondaryIndex {
    pub table_id: u64,
    pub version: String,
    pub column_id: u32,
    pub key_type: TableDataType,
    pub snapshot: SecondaryIndexSnapshot,
}

/// The original OCC condition survives repeated REFRESHes within one transaction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SecondaryIndexUpdate {
    pub id: SecondaryIndexId,
    pub seq: u64,
    pub previous: SecondaryIndexHead,
    pub snapshot: SecondaryIndexSnapshot,
    pub first_write_ms: i64,
    /// All full builds contributing to this transaction.
    pub builds: Vec<String>,
}
