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
use std::hash::*;
use std::sync::Arc;

use databend_common_catalog::plan::*;
use databend_common_exception::*;
use databend_common_expression::ColumnId;
use databend_storages_common_table_meta::meta::BlockMeta;

use crate::operations::BlockMetaIndex;

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq, Clone, Copy, Debug, Default)]
pub enum VirtualRefreshMode {
    #[default]
    None,
    StampEmpty,
    BuildSidecar,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ComponentBlockCounts {
    pub stored_blocks: u64,
    pub index_blocks: u64,
    pub virtual_blocks: u64,
    pub fused_blocks: u64,
}

impl ComponentBlockCounts {
    pub fn record(&mut self, stored: bool, index: bool, vc: bool) {
        self.stored_blocks += u64::from(stored);
        self.index_blocks += u64::from(index);
        self.virtual_blocks += u64::from(vc);
        self.fused_blocks += u64::from(u8::from(stored) + u8::from(index) + u8::from(vc) > 1);
    }
    pub fn merge(&mut self, o: Self) {
        self.stored_blocks += o.stored_blocks;
        self.index_blocks += o.index_blocks;
        self.virtual_blocks += o.virtual_blocks;
        self.fused_blocks += o.fused_blocks;
    }
    pub fn format_components(&self) -> String {
        let mut v = Vec::with_capacity(3);
        for (n, s) in [
            (self.stored_blocks, "stored"),
            (self.index_blocks, "index"),
            (self.virtual_blocks, "virtual"),
        ] {
            if n > 0 {
                v.push(s);
            }
        }
        if v.is_empty() {
            "-".into()
        } else {
            v.join("+")
        }
    }
}

#[derive(serde::Serialize, serde::Deserialize, PartialEq, Clone, Debug)]
pub struct UnifiedRefreshPartInfo {
    pub index: BlockMetaIndex,
    pub block_meta: Arc<BlockMeta>,
    pub stored_target_column_ids: Vec<ColumnId>,
    pub stored_coalesce_column_ids: Vec<ColumnId>,
    #[serde(default)]
    pub materialize_stream_origin: bool,
    pub missing_indexes: Vec<u16>,
    #[serde(default)]
    pub virtual_mode: VirtualRefreshMode,
}

#[typetag::serde(name = "unified_refresh_part")]
impl PartInfo for UnifiedRefreshPartInfo {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn equals(&self, info: &Box<dyn PartInfo>) -> bool {
        info.as_any().downcast_ref::<Self>() == Some(self)
    }
    fn hash(&self) -> u64 {
        let mut h = DefaultHasher::new();
        (self.index.segment_idx, self.index.block_idx).hash(&mut h);
        h.finish()
    }
    fn part_type(&self) -> PartInfoType {
        PartInfoType::BlockLevel
    }
}

impl UnifiedRefreshPartInfo {
    pub fn legacy_vc(index: BlockMetaIndex, block_meta: Arc<BlockMeta>) -> Self {
        Self {
            index,
            block_meta,
            stored_target_column_ids: Vec::new(),
            stored_coalesce_column_ids: Vec::new(),
            materialize_stream_origin: false,
            missing_indexes: Vec::new(),
            virtual_mode: VirtualRefreshMode::BuildSidecar,
        }
    }
    pub fn create(self) -> PartInfoPtr {
        Arc::new(Box::new(self))
    }
    pub fn from_part(info: &PartInfoPtr) -> Result<&Self> {
        info.as_any().downcast_ref::<Self>().ok_or_else(|| {
            ErrorCode::Internal("Cannot downcast PartInfo to UnifiedRefreshPartInfo")
        })
    }
    pub fn has_stored(&self) -> bool {
        !self.stored_target_column_ids.is_empty()
    }
    pub fn has_index(&self) -> bool {
        !self.missing_indexes.is_empty()
    }
}
