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
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_storages_common_table_meta::meta::BlockMeta;

use crate::operations::BlockMetaIndex;

/// Virtual-column refresh action attached to a unified block refresh task.
#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq, Clone, Copy, Debug, Default)]
pub enum VirtualRefreshMode {
    #[default]
    None,
    /// Block was already proven pathless during segment layout planning; attach `S1`
    /// (`DraftVirtualBlockMeta::empty_paths()`) to the block replacement without rebuilding.
    StampEmpty,
    /// Decode projected Variant columns and build/upload `_vb_v2` sidecars.
    BuildSidecar,
}

/// Per-component dirty block breakdown for observability, status strings, and summary output.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ComponentBlockCounts {
    pub stored_blocks: u64,
    pub index_blocks: u64,
    pub virtual_blocks: u64,
    pub fused_blocks: u64,
}

impl ComponentBlockCounts {
    pub fn record(&mut self, has_stored: bool, has_index: bool, has_virtual: bool) {
        if has_stored {
            self.stored_blocks += 1;
        }
        if has_index {
            self.index_blocks += 1;
        }
        if has_virtual {
            self.virtual_blocks += 1;
        }
        let active_kinds = u8::from(has_stored) + u8::from(has_index) + u8::from(has_virtual);
        if active_kinds > 1 {
            self.fused_blocks += 1;
        }
    }

    pub fn merge(&mut self, other: ComponentBlockCounts) {
        self.stored_blocks += other.stored_blocks;
        self.index_blocks += other.index_blocks;
        self.virtual_blocks += other.virtual_blocks;
        self.fused_blocks += other.fused_blocks;
    }

    pub fn format_components(&self) -> String {
        let mut tags = Vec::with_capacity(3);
        if self.stored_blocks > 0 {
            tags.push("stored");
        }
        if self.index_blocks > 0 {
            tags.push("index");
        }
        if self.virtual_blocks > 0 {
            tags.push("virtual");
        }
        if tags.is_empty() {
            "-".to_string()
        } else {
            tags.join("+")
        }
    }
}

/// Unified block-level partition unit carrying all co-scheduled physical refresh work
/// for a single block across local or distributed cluster workers.
#[derive(serde::Serialize, serde::Deserialize, PartialEq, Clone, Debug)]
pub struct UnifiedRefreshPartInfo {
    pub index: BlockMetaIndex,
    pub block_meta: Arc<BlockMeta>,
    /// Stored computed column IDs to materialize into a new `_cg/` column group.
    pub stored_target_column_ids: Vec<ColumnId>,
    /// Existing secondary `_cg/` column IDs coalesced into the new group.
    pub stored_coalesce_column_ids: Vec<ColumnId>,
    /// Materialize change-tracking stream origin columns alongside stored columns.
    #[serde(default)]
    pub materialize_stream_origin: bool,
    /// Indices into sorted `active_index_names` that need rebuilding on this block.
    pub missing_indexes: Vec<u16>,
    /// Virtual-column sidecar action on this block.
    #[serde(default)]
    pub virtual_mode: VirtualRefreshMode,
}

#[typetag::serde(name = "unified_refresh_part")]
impl PartInfo for UnifiedRefreshPartInfo {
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

/// Weighted I/O + CPU cost estimate in bytes for Cost-Weighted DRR scheduling.
pub(crate) fn estimate_block_weighted_bytes(
    file_size: u64,
    has_stored: bool,
    missing_indexes: usize,
    build_vc_sidecar: bool,
) -> u64 {
    let base = file_size.max(64 * 1024);
    let mut weight = base;
    if has_stored {
        weight = weight.saturating_add(base / 2);
    }
    if missing_indexes > 0 {
        weight = weight.saturating_add(base.saturating_mul(missing_indexes as u64));
    }
    if build_vc_sidecar {
        weight = weight.saturating_add(base);
    }
    weight
}

impl UnifiedRefreshPartInfo {
    pub fn create(self) -> PartInfoPtr {
        Arc::new(Box::new(self))
    }

    pub fn from_part(info: &PartInfoPtr) -> Result<&Self> {
        info.as_any().downcast_ref::<Self>().ok_or_else(|| {
            ErrorCode::Internal("Cannot downcast PartInfo to UnifiedRefreshPartInfo")
        })
    }

    /// Weighted I/O + CPU cost estimate in bytes for Cost-Weighted DRR scheduling.
    pub fn weighted_cost_bytes(&self) -> u64 {
        estimate_block_weighted_bytes(
            self.block_meta.file_size,
            !self.stored_target_column_ids.is_empty(),
            self.missing_indexes.len(),
            self.virtual_mode == VirtualRefreshMode::BuildSidecar,
        )
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use databend_storages_common_table_meta::meta::Compression;

    use super::*;

    fn mk_bm(file_size: u64) -> Arc<BlockMeta> {
        Arc::new(BlockMeta::new(
            100,
            file_size * 2,
            file_size,
            HashMap::new(),
            HashMap::new(),
            None,
            ("1/42/_b/b0.parquet".to_string(), 0),
            None,
            0,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Compression::Lz4,
            None,
        ))
    }

    #[test]
    fn test_component_block_counts_and_formatting() {
        let mut c = ComponentBlockCounts::default();
        assert_eq!(c.format_components(), "-");

        c.record(true, false, false);
        assert_eq!(c.format_components(), "stored");
        assert_eq!(c.fused_blocks, 0);

        c.record(true, true, true);
        assert_eq!(c.stored_blocks, 2);
        assert_eq!(c.index_blocks, 1);
        assert_eq!(c.virtual_blocks, 1);
        assert_eq!(c.fused_blocks, 1);
        assert_eq!(c.format_components(), "stored+index+virtual");
    }

    #[test]
    fn test_unified_part_info_serde_and_cost_weighting() {
        let base_only = UnifiedRefreshPartInfo {
            index: BlockMetaIndex {
                segment_idx: 0,
                block_idx: 0,
            },
            block_meta: mk_bm(1_000_000),
            stored_target_column_ids: vec![],
            stored_coalesce_column_ids: vec![],
            materialize_stream_origin: false,
            missing_indexes: vec![],
            virtual_mode: VirtualRefreshMode::StampEmpty,
        };
        let fused = UnifiedRefreshPartInfo {
            index: BlockMetaIndex {
                segment_idx: 0,
                block_idx: 1,
            },
            block_meta: mk_bm(1_000_000),
            stored_target_column_ids: vec![10],
            stored_coalesce_column_ids: vec![],
            materialize_stream_origin: true,
            missing_indexes: vec![0, 1],
            virtual_mode: VirtualRefreshMode::BuildSidecar,
        };
        assert!(fused.weighted_cost_bytes() > base_only.weighted_cost_bytes() * 3);

        let ptr = fused.clone().create();
        let wire = serde_json::to_vec(&ptr).unwrap();
        let decoded: PartInfoPtr = serde_json::from_slice(&wire).unwrap();
        assert_eq!(UnifiedRefreshPartInfo::from_part(&decoded).unwrap(), &fused);
    }
}
