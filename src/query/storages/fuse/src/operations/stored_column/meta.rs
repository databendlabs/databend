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

use std::any::Any;
use std::collections::hash_map::DefaultHasher;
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
use databend_common_expression::local_block_meta_serde;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::meta::TableSnapshot;

use crate::BlockReadResult;
use crate::io::BlockSerialization;
use crate::operations::BlockMetaIndex;

/// Block-level partition unit for distributed `REFRESH STORED COLUMN` execution.
#[derive(serde::Serialize, serde::Deserialize, PartialEq, Clone, Debug)]
pub struct StoredColumnRefreshPartInfo {
    pub index: BlockMetaIndex,
    pub block_meta: Arc<BlockMeta>,
    /// Top-level `ColumnId`s of `STORED` computed columns to evaluate and write for this block.
    pub target_column_ids: Vec<ColumnId>,
    /// Existing secondary `_cg/` top-level `ColumnId`s to coalesce into the new `_cg/` file
    /// when the block's column-group count reaches the adaptive coalescing bound.
    pub coalesce_column_ids: Vec<ColumnId>,
    /// When `CHANGE_TRACKING = true` and this block still has NULL stream-origin columns,
    /// materialize `_origin_version` / `_origin_block_id` / `_origin_block_row_num` into the
    /// appended `_cg/` file so changing `block_meta.location` preserves stream row identity.
    #[serde(default)]
    pub materialize_stream_origin: bool,
    /// When `OVERWRITE` runs on a `CHANGE_TRACKING = true` table, overwritten values can differ
    /// from the prior stored column values; record a logical update delta so standard streams
    /// do not optimize into append-only mode and miss updated rows.
    #[serde(default)]
    pub record_logical_update: bool,
}

#[typetag::serde(name = "stored_column_refresh_part")]
impl PartInfo for StoredColumnRefreshPartInfo {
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

impl StoredColumnRefreshPartInfo {
    pub fn create(
        index: BlockMetaIndex,
        block_meta: Arc<BlockMeta>,
        target_column_ids: Vec<ColumnId>,
        coalesce_column_ids: Vec<ColumnId>,
        materialize_stream_origin: bool,
        record_logical_update: bool,
    ) -> PartInfoPtr {
        Arc::new(Box::new(Self {
            index,
            block_meta,
            target_column_ids,
            coalesce_column_ids,
            materialize_stream_origin,
            record_logical_update,
        }))
    }

    pub fn from_part(info: &PartInfoPtr) -> Result<&Self> {
        info.as_any().downcast_ref::<Self>().ok_or_else(|| {
            ErrorCode::Internal("Cannot downcast PartInfo to StoredColumnRefreshPartInfo")
        })
    }
}

/// Planned distributed `REFRESH STORED COLUMN` operation.
pub struct PlannedStoredColumnRefresh {
    pub snapshot: Arc<TableSnapshot>,
    pub parts: Partitions,
    /// `(column_id, stored_expr)` validated at commit time to abort if DDL changed a target column.
    pub expected_stored_columns: Vec<(ColumnId, String)>,
    pub table_meta_timestamps: TableMetaTimestamps,
}

/// Stage 1 -> Stage 2 payload: prefetched compressed Parquet chunks for one block.
pub struct StoredColumnRefreshInput {
    pub part: StoredColumnRefreshPartInfo,
    pub projection: Vec<usize>,
    pub read_res: BlockReadResult,
}

impl std::fmt::Debug for StoredColumnRefreshInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoredColumnRefreshInput")
            .field("index", &self.part.index)
            .field("targets", &self.part.target_column_ids)
            .finish()
    }
}

local_block_meta_serde!(StoredColumnRefreshInput);

#[typetag::serde(name = "stored_column_refresh_input")]
impl BlockMetaInfo for StoredColumnRefreshInput {}

/// Stage 2 -> Stage 3 payload: serialized `_cg/` Parquet + Bloom ready for async upload.
pub struct BuiltStoredColumnGroup {
    pub index: BlockMetaIndex,
    pub serialized: BlockSerialization,
    pub unchanged_column_ids: Vec<ColumnId>,
    pub logical_updated_rows: u64,
}

impl std::fmt::Debug for BuiltStoredColumnGroup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BuiltStoredColumnGroup")
            .field("index", &self.index)
            .finish()
    }
}

local_block_meta_serde!(BuiltStoredColumnGroup);

#[typetag::serde(name = "built_stored_column_group")]
impl BlockMetaInfo for BuiltStoredColumnGroup {}
