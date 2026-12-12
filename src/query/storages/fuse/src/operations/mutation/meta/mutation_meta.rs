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

use std::sync::Arc;

use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::local_block_meta_serde;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::ClusterStatistics;

use crate::BlockReadResult;
use crate::operations::common::BlockMetaIndex;
use crate::operations::mutation::CompactExtraInfo;
use crate::operations::mutation::DeletedSegmentInfo;

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
pub enum SerializeDataMeta {
    SerializeBlock(SerializeBlock),
    SerializeAppend,
    DeletedSegment(DeletedSegmentInfo),
    CompactExtras(CompactExtraInfo),
}

#[typetag::serde(name = "serialize_data_meta")]
impl BlockMetaInfo for SerializeDataMeta {
    fn equals(&self, info: &Box<dyn BlockMetaInfo>) -> bool {
        SerializeDataMeta::downcast_ref_from(info).is_some_and(|other| self == other)
    }

    fn clone_self(&self) -> Box<dyn BlockMetaInfo> {
        Box::new(self.clone())
    }
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum ClusterStatsGenType {
    Generally,
    WithOrigin(Option<ClusterStatistics>),
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
pub struct SerializeBlock {
    pub index: BlockMetaIndex,
    pub stats_type: ClusterStatsGenType,
    #[serde(default)]
    pub virtual_column_layout: Option<VirtualColumnLayout>,
    /// Rows affected by the logical UPDATE operation.
    #[serde(default)]
    pub logical_updated_rows: u64,
    #[serde(default)]
    pub logical_deleted_rows: u64,
    /// The TTL removed rows from the block, which may leave it too small to count as
    /// perfect.
    #[serde(default)]
    pub ttl_filtered: bool,
}

impl SerializeBlock {
    pub fn create(
        index: BlockMetaIndex,
        stats_type: ClusterStatsGenType,
        logical_updated_rows: u64,
        logical_deleted_rows: u64,
    ) -> Self {
        Self::create_with_virtual_layout(
            index,
            stats_type,
            logical_updated_rows,
            logical_deleted_rows,
            None,
        )
    }

    pub fn create_with_virtual_layout(
        index: BlockMetaIndex,
        stats_type: ClusterStatsGenType,
        logical_updated_rows: u64,
        logical_deleted_rows: u64,
        virtual_column_layout: Option<VirtualColumnLayout>,
    ) -> Self {
        SerializeBlock {
            index,
            stats_type,
            virtual_column_layout,
            logical_updated_rows,
            logical_deleted_rows,
            ttl_filtered: false,
        }
    }
}

pub enum CompactSourceMeta {
    Concat {
        read_res: Vec<BlockReadResult>,
        metas: Vec<Arc<BlockMeta>>,
        index: BlockMetaIndex,
        virtual_column_layout: Option<VirtualColumnLayout>,
    },
    Extras(CompactExtraInfo),
}

local_block_meta_serde!(CompactSourceMeta);

#[typetag::serde(name = "compact_data_source")]
impl BlockMetaInfo for CompactSourceMeta {}

impl std::fmt::Debug for CompactSourceMeta {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.debug_struct("CompactSourceMeta").finish()
    }
}
