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

//! Internal refresh plans, distributed block partitions, and per-stage pipeline payloads.

use std::any::Any;
use std::collections::hash_map::DefaultHasher;
use std::fmt::Debug;
use std::fmt::Formatter;
use std::fmt::Result as FmtResult;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;

use databend_common_catalog::plan::PartInfo;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::PartInfoType;
use databend_common_catalog::plan::Partitions;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::ColumnId;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::local_block_meta_serde;
use databend_common_meta_app::schema::TableIndex;
use databend_storages_common_index::BloomIndex;
use databend_storages_common_table_meta::meta::BlockIndexMeta;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::StatisticsOfSpatialColumns;
use databend_storages_common_table_meta::meta::StatisticsOfVectorColumns;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::meta::TableSnapshot;

use crate::BlockReadResult;
use crate::io::BlockReader;
use crate::io::SpatialIndexResult;
use crate::io::block_index::PendingVectorIndex;
use crate::operations::BlockMetaIndex;
use crate::operations::table_index::inverted_index::RefreshInvertedIndex;

/// Block-level partition unit for distributed or local table-index refresh.
#[derive(serde::Serialize, serde::Deserialize, PartialEq, Clone, Debug)]
pub struct IndexRefreshPartInfo {
    pub index: BlockMetaIndex,
    pub block_meta: Arc<BlockMeta>,
    /// Indices into the sorted active `index_names` list that need rebuilding on this block.
    pub missing: Vec<u16>,
}

#[typetag::serde(name = "table_index_refresh_part")]
impl PartInfo for IndexRefreshPartInfo {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn equals(&self, info: &Box<dyn PartInfo>) -> bool {
        info.as_any()
            .downcast_ref::<Self>()
            .is_some_and(|other| self == other)
    }

    fn hash(&self) -> u64 {
        let mut h = DefaultHasher::new();
        self.index.segment_idx.hash(&mut h);
        self.index.block_idx.hash(&mut h);
        h.finish()
    }

    fn part_type(&self) -> PartInfoType {
        PartInfoType::BlockLevel
    }
}

impl IndexRefreshPartInfo {
    pub fn create(
        index: BlockMetaIndex,
        block_meta: Arc<BlockMeta>,
        missing: Vec<u16>,
    ) -> PartInfoPtr {
        Arc::new(Box::new(Self {
            index,
            block_meta,
            missing,
        }))
    }

    pub fn from_part(info: &PartInfoPtr) -> Result<&Self> {
        info.as_any()
            .downcast_ref::<Self>()
            .ok_or_else(|| ErrorCode::Internal("Cannot downcast PartInfo to IndexRefreshPartInfo"))
    }
}

/// One index's definition, table-schema positions, and optional prepared builder state.
pub struct IndexSpec {
    pub index: TableIndex,
    pub fields: Vec<usize>,
    pub schema: TableSchemaRef,
    pub inverted: Option<RefreshInvertedIndex>,
}

/// Planned table-index refresh across one snapshot, ready for local or distributed execution.
pub struct PlannedTableIndexRefresh {
    pub snapshot: Arc<TableSnapshot>,
    /// Active indexes that actually need refreshing on at least one block, in sorted name order.
    pub indexes: Vec<TableIndex>,
    pub parts: Partitions,
    pub table_meta_timestamps: TableMetaTimestamps,
}

/// Stage 1 -> Stage 2 payload: prefetched compressed Parquet column chunks for one block.
pub struct TableIndexRefreshInput {
    pub part: IndexRefreshPartInfo,
    pub projection: Vec<usize>,
    pub block_reader: Arc<BlockReader>,
    pub read_res: BlockReadResult,
}

impl Debug for TableIndexRefreshInput {
    fn fmt(&self, f: &mut Formatter) -> FmtResult {
        f.write_str("TableIndexRefreshInput")
    }
}
local_block_meta_serde!(TableIndexRefreshInput);
#[typetag::serde(name = "table_index_refresh_input")]
impl BlockMetaInfo for TableIndexRefreshInput {}

pub struct PendingInvertedIndex {
    pub index_name: String,
    pub index_version: String,
    pub location: Location,
    pub data: Vec<u8>,
    pub bundle_size: u64,
    pub total_size: u64,
}

pub struct BuiltSpatialIndex {
    pub columns: SpatialIndexResult,
    pub stats: Option<StatisticsOfSpatialColumns>,
    pub ids: Vec<ColumnId>,
    pub name: String,
}

pub struct WrittenVectorIndex {
    pub metas: Vec<BlockIndexMeta>,
    pub statistics: Option<StatisticsOfVectorColumns>,
}

pub enum IndexArtifact {
    PendingInverted(PendingInvertedIndex),
    PendingVector(PendingVectorIndex),
    Bloom(BloomIndex),
    Spatial(BuiltSpatialIndex),
}

/// Stage 2 -> Stage 3 payload: CPU-built index artifacts ready for async upload & metadata assembly.
pub struct BuiltTableIndex {
    pub part: IndexRefreshPartInfo,
    pub artifacts: Vec<IndexArtifact>,
}

impl Debug for BuiltTableIndex {
    fn fmt(&self, f: &mut Formatter) -> FmtResult {
        f.write_str("BuiltTableIndex")
    }
}
local_block_meta_serde!(BuiltTableIndex);
#[typetag::serde(name = "built_table_index")]
impl BlockMetaInfo for BuiltTableIndex {}
