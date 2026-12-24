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

use databend_common_frozen_api::FrozenAPI;
use serde::Deserialize;
use serde::Serialize;

use crate::meta::Location;

/// Pointer to the block directory of a SECONDARY index, kept in a snapshot of its hidden
/// table. The snapshot publishes the index rows and the directory that tells which blocks of
/// the base table they cover in one commit.
///
/// The directory is two parquet files written anew by every refresh:
///
/// - `segments`: the UUIDs of the covered base table segments, sorted by bytes.
/// - `blocks`: for every covered base table block, its UUID and the row of its segment in
///   `segments`, sorted by block UUID.
///
/// Only the footer position of `blocks` is recorded; everything else is in the files.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, FrozenAPI)]
pub struct BlockDirectoryMeta {
    pub segments_location: Location,
    pub blocks_location: Location,
    /// Offset of the parquet footer metadata of `blocks`; it runs to the end of the file.
    pub blocks_footer_offset: u64,
}

impl BlockDirectoryMeta {
    pub const VERSION: u64 = 1;

    pub fn paths(&self) -> [&str; 2] {
        [&self.segments_location.0, &self.blocks_location.0]
    }
}
