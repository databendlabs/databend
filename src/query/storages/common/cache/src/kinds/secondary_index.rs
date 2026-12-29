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

//! Immutable secondary index directory files and LSM regions.

use std::mem::size_of;
use std::sync::Arc;

use bytes::Bytes;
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
    pub block_seq: Box<[u64]>,
    pub segment_idx: Box<[u32]>,
}

impl CachedItem for DirectoryRowsValue {
    fn mem_bytes(&self) -> usize {
        size_of::<Self>()
            + self.ids.len() * size_of::<Uuid>()
            + self.block_seq.len() * size_of::<u64>()
            + self.segment_idx.len() * size_of::<u32>()
    }
}

/// Cache the manifest and per-file fence indexes with other navigation
/// metadata. Streaming posting blocks must not evict them.
pub struct LsmMeta;

impl CacheDef for LsmMeta {
    type Value = LsmBytes;
    const NAME: &'static str = "memory_cache_secondary_index_lsm_meta";
    const POOL: Pool = Pool::Meta;
    const DISK: bool = true;
    const SHARE_LOADS: bool = true;
}

/// Filter and posting regions, addressed by immutable location and range.
pub struct Lsm;

impl CacheDef for Lsm {
    type Value = LsmBytes;
    const NAME: &'static str = "memory_cache_secondary_index_lsm";
    const POOL: Pool = Pool::Index;
    const DISK: bool = true;
    const SHARE_LOADS: bool = true;
}

pub struct LsmBytes(pub Bytes);

impl CachedItem for LsmBytes {
    fn mem_bytes(&self) -> usize {
        size_of::<Self>() + self.0.len()
    }
}
