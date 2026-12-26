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

//! SECONDARY indexes: the block directory files of hidden table snapshots, and the base
//! blocks the index rows of a hidden block name for a predicate. Directory files are written
//! once, under new locations, and so are hidden blocks: nothing invalidates these entries.

use std::mem::size_of;
use std::sync::Arc;

use parquet::file::metadata::ParquetMetaData;
use uuid::Uuid;

use crate::CacheDef;
use crate::CachedItem;
use crate::Pool;

/// Footers of the `blocks` files of block directories, by file location.
pub struct DirectoryMeta;

impl CacheDef for DirectoryMeta {
    type Value = DirectoryFooter;
    const NAME: &'static str = "memory_cache_secondary_index_directory_meta";
    const POOL: Pool = Pool::Meta;
    const SHARE_LOADS: bool = true;
}

/// The footer of a `blocks` file, and the length of the file.
pub struct DirectoryFooter {
    pub metadata: Arc<ParquetMetaData>,
    pub file_len: u64,
}

impl CachedItem for DirectoryFooter {
    fn mem_bytes(&self) -> usize {
        size_of::<Self>() + self.metadata.memory_size()
    }

    /// Bounded by count in the legacy backend, as other footers.
    fn legacy_bytes(&self) -> usize {
        0
    }
}

/// Decoded rows of block directory files: a whole `segments` file by its location, and a
/// row group of a `blocks` file by `{location}#{row_group}`.
pub struct DirectoryRows;

impl CacheDef for DirectoryRows {
    type Value = DirectoryRowsValue;
    const NAME: &'static str = "memory_cache_secondary_index_directory_rows";
    const POOL: Pool = Pool::Meta;
    const SHARE_LOADS: bool = true;
}

/// Rows of a block directory file: the UUIDs, and the `segment_idx` of each for `blocks`,
/// none for `segments`.
pub struct DirectoryRowsValue {
    pub ids: Box<[Uuid]>,
    pub segment_idx: Box<[u32]>,
}

impl CachedItem for DirectoryRowsValue {
    fn mem_bytes(&self) -> usize {
        size_of::<Self>()
            + self.ids.len() * size_of::<Uuid>()
            + self.segment_idx.len() * size_of::<u32>()
    }
}

/// The distinct base blocks the index rows of a hidden block name whose key matches a
/// deterministic predicate (`enable_condition_cache`), by hidden block and predicate.
pub struct Hits;

impl CacheDef for Hits {
    type Value = HitsValue;
    const NAME: &'static str = "memory_cache_secondary_index_hits";
    const POOL: Pool = Pool::Index;
}

/// Block IDs, ascending.
pub struct HitsValue(pub Box<[Uuid]>);

impl CachedItem for HitsValue {
    fn mem_bytes(&self) -> usize {
        size_of::<Self>() + self.0.len() * size_of::<Uuid>()
    }
}
