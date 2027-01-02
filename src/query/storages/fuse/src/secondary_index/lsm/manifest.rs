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

use databend_common_exception::Result;
use databend_common_meta_app::schema::secondary_index::SecondaryIndexSnapshot;
use databend_storages_common_cache::DiskCachedStorage;
use databend_storages_common_cache::kinds::secondary_index::LsmBytes;
use databend_storages_common_table_meta::meta::Location;
use opendal::Operator;
use serde::Deserialize;
use serde::Serialize;

use super::codec::Key;
use super::deserialize;
use super::directory::Directory;
use super::invalid;
use crate::io::SecondaryIndexCache;
use crate::secondary_index::IndexObject;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Manifest {
    pub next_block_seq: u64,
    /// A tier with overlapping runs cannot become the base after a scrub
    /// shrinks the index. Only advance this boundary.
    pub base_level: u32,
    pub directory: Directory,
    pub runs: Vec<Run>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Run {
    pub level: u32,
    pub files: Vec<SstMeta>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct SstMeta {
    pub location: Location,
    pub min_key: Key,
    pub max_key: Key,
    pub file_size: u64,
    pub index_offset: u64,
    pub index_len: u64,
    pub filter_offset: u64,
    pub filter_len: u64,
    pub overflow_offset: u64,
    pub base_block_seq: u64,
    pub min_block_seq: u64,
    pub max_block_seq: u64,
    pub num_keys: u64,
    pub num_postings: u64,
    pub block_sample: Vec<u64>,
    pub split_keys: Vec<Key>,
    pub zstd: bool,
}

impl Run {
    pub fn new(level: u32, mut files: Vec<SstMeta>) -> Result<Self> {
        files.sort_unstable_by(|a, b| a.min_key.cmp(&b.min_key));
        if files
            .windows(2)
            .any(|pair| pair[0].max_key >= pair[1].min_key)
        {
            return Err(invalid("overlapping SST ranges within a run"));
        }
        Ok(Self { level, files })
    }
}

impl Manifest {
    pub fn files(&self) -> impl Iterator<Item = &SstMeta> {
        self.runs.iter().flat_map(|run| &run.files)
    }

    pub async fn read(
        op: &Operator,
        meta: &SecondaryIndexSnapshot,
        cache: &SecondaryIndexCache,
    ) -> Result<Self> {
        if meta.format_version != SecondaryIndexSnapshot::VERSION {
            return Err(invalid("unsupported manifest version"));
        }
        let path = &meta.manifest;
        let bytes = match cache.lsm_meta.lookup(path) {
            Some(bytes) => bytes,
            None => {
                let bytes = DiskCachedStorage::new(op.clone())
                    .read(
                        cache.lsm_meta.kind(),
                        path,
                        None,
                        cache.lsm_meta.policy().disk,
                    )
                    .await?;
                cache.lsm_meta.fill(path, LsmBytes(bytes))
            }
        };
        let manifest: Self = deserialize(&bytes.0)?;
        let (root, _) = path
            .rsplit_once("manifest/")
            .ok_or_else(|| invalid("invalid manifest path"))?;
        if manifest
            .files()
            .any(|file| !IndexObject::Posting.matches(root, &file.location.0))
        {
            return Err(invalid("SST outside the published index version"));
        }
        Ok(manifest)
    }
}
