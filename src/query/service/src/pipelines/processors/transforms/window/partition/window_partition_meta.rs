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

use std::fmt::Debug;
use std::fmt::Formatter;

use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoPtr;
use databend_common_expression::DataBlock;
use databend_common_expression::local_block_meta_serde;

pub struct WindowPartitionMeta {
    // Each element in `partitioned_data` is (partition_id, data_block).
    pub partitioned_data: Vec<(usize, DataBlock)>,
    // Optional precomputed partition-key hashes aligned 1:1 with `partitioned_data`.
    pub partitioned_hashes: Option<Vec<Vec<u64>>>,
}

impl WindowPartitionMeta {
    pub fn create(partitioned_data: Vec<(usize, DataBlock)>) -> BlockMetaInfoPtr {
        Box::new(WindowPartitionMeta {
            partitioned_data,
            partitioned_hashes: None,
        })
    }

    pub fn create_with_hashes(
        partitioned_data: Vec<(usize, DataBlock)>,
        partitioned_hashes: Vec<Vec<u64>>,
    ) -> BlockMetaInfoPtr {
        Box::new(WindowPartitionMeta {
            partitioned_data,
            partitioned_hashes: Some(partitioned_hashes),
        })
    }
}

local_block_meta_serde!(WindowPartitionMeta);

impl Debug for WindowPartitionMeta {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        f.debug_struct("WindowPartitionMeta").finish()
    }
}

#[typetag::serde(name = "window_partition")]
impl BlockMetaInfo for WindowPartitionMeta {}
