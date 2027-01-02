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

//! The IO entry of readers: the disk cache in front of object storage. A read looks the unit up
//! on disk, reads storage on a miss, and, when the caller allows it, queues the bytes to be
//! written to disk. Concurrent misses of one unit read storage once.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use databend_common_base::base::GlobalInstance;
use databend_common_base::runtime::LimitMemGuard;
use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_storages_common_io::MergeIOReadResult;
use databend_storages_common_io::MergeIOReader;
use databend_storages_common_io::OwnerMemory;
use databend_storages_common_io::ReadSettings;
use futures::future::try_join_all;
use opendal::Buffer;
use opendal::Operator;

use crate::CacheFill;
use crate::CacheKind;
use crate::CacheManager;
use crate::DiskCache;
use crate::DiskKey;
use crate::SMALL_OBJECT_INLINE_BYTES;
use crate::StorageChunkCache;

/// Object storage behind the disk cache of the node. Cheap to clone.
#[derive(Clone)]
pub struct DiskCachedStorage {
    op: Operator,
    disk: Option<Arc<DiskCache>>,
    chunk_cache: Arc<StorageChunkCache>,
    /// Prepended to paths in disk cache keys: the storage of `op`, see [`Self::with_disk`].
    /// `None` without a disk cache, where keys are not used.
    key_prefix: Option<String>,
}

impl DiskCachedStorage {
    /// `op` behind the node's disk and chunk caches, if the node has a [`CacheManager`].
    pub fn new(op: Operator) -> Self {
        let (disk, chunk_cache) = match GlobalInstance::try_get::<Arc<CacheManager>>() {
            Some(m) => (m.disk(), m.chunk_cache()),
            None => (None, StorageChunkCache::global().clone()),
        };
        Self::with_caches(op, disk, chunk_cache)
    }

    /// `op` behind `disk`. Keys carry the scheme, name (the bucket) and root of `op`.
    ///
    /// Paths are relative to the operator root, and the disk cache is shared by every storage
    /// the node reads. An external or attached table, a shared table and a stage read another
    /// bucket or root than the tables of the default storage, under paths taken from their own
    /// metadata. Without the storage in the key, one of them could read, or replace, what the
    /// disk cache holds of another under the same path.
    pub fn with_disk(op: Operator, disk: Option<Arc<DiskCache>>) -> Self {
        Self::with_caches(op, disk, StorageChunkCache::active())
    }

    pub fn with_caches(
        op: Operator,
        disk: Option<Arc<DiskCache>>,
        chunk_cache: Arc<StorageChunkCache>,
    ) -> Self {
        let key_prefix = disk.as_ref().map(|_| {
            // The endpoint is not exposed by the operator and is not in the key, and the name
            // is empty for fs, hdfs, webhdfs and http: two storages on different endpoints
            // with the same scheme, name and root still share the entries of equal paths.
            let info = op.info();
            let root = info.root();
            let root = root.trim_matches('/');
            if root.is_empty() {
                format!("{}://{}/", info.scheme(), info.name())
            } else {
                format!("{}://{}/{}/", info.scheme(), info.name(), root)
            }
        });
        DiskCachedStorage {
            op,
            disk,
            chunk_cache,
            key_prefix,
        }
    }

    /// The object at `path` as the disk cache names it: the key prefix, then the path without
    /// leading slashes, which the operator ignores. Reads and evictions of the object so name
    /// one object alike whichever way its path is written.
    fn object_path(&self, path: &str) -> String {
        let path = path.trim_start_matches('/');
        match &self.key_prefix {
            Some(prefix) => format!("{prefix}{path}"),
            None => path.to_string(),
        }
    }

    /// The disk cache key of the object at `path`, or of `range` of it.
    pub fn key(&self, path: &str, range: Option<Range<u64>>) -> DiskKey {
        let path = self.object_path(path);
        match range {
            Some(range) => DiskKey::range(path, range),
            None => DiskKey::whole(path),
        }
    }

    /// Versioned disk cache key for `path` (or `range` of it), tagged with `version` (`ETag`,
    /// `MD5`, or `dedup_key`) so overwritten objects at the same path and size never hit stale
    /// cached entries.
    pub fn versioned_key(&self, path: &str, version: &str, range: Option<Range<u64>>) -> DiskKey {
        let path = self.object_path(path);
        match range {
            Some(range) => DiskKey::versioned_range(path, version, range),
            None => DiskKey::versioned_whole(path, version),
        }
    }

    /// Drops what the disk cache holds of the objects at `paths`, after they were rewritten in
    /// place or deleted (see `DiskCache::evict_object`). Paths of fuse tables are never reused
    /// otherwise; the memory caches of the decoded values are evicted by their own handles.
    /// Deleting the cached files is file system work, on a blocking thread, which runs to its
    /// end when the caller is cancelled: the objects are gone from storage either way. For the
    /// same reason it is not held to the caller's memory limit: a failed allocation would leave
    /// cached copies of deleted objects readable.
    pub async fn evict_objects(&self, paths: &[String]) -> Result<()> {
        let task = {
            let _unlimited = LimitMemGuard::enter_unlimited();
            self.chunk_cache.evict_objects(&self.op, paths);
            let Some(disk) = self.disk.clone() else {
                return Ok(());
            };
            let objects: Vec<String> = paths.iter().map(|p| self.object_path(p)).collect();
            databend_common_base::runtime::spawn_blocking(move || {
                let _unlimited = LimitMemGuard::enter_unlimited();
                for object in &objects {
                    disk.evict_object(object);
                }
            })
        };
        task.await
            .map_err(|e| ErrorCode::Internal(format!("disk cache eviction task failed: {e}")))
    }

    /// For writes, listing and deletes, which do not go through the disk cache.
    pub fn operator(&self) -> &Operator {
        &self.op
    }

    /// Whether a read of `len` bytes of `kind` with `fill` may be kept by the disk cache.
    pub fn admits(&self, kind: CacheKind, len: u64, fill: CacheFill) -> bool {
        self.disk_for(kind, fill)
            .is_some_and(|disk| disk.admits(kind, len))
    }

    /// Whether a read of `kind` with `fill` of `path`, or `range` of it, would be served by the
    /// disk cache: the entry is on disk or queued to be written.
    pub fn holds(
        &self,
        kind: CacheKind,
        path: &str,
        range: Option<Range<u64>>,
        fill: CacheFill,
    ) -> bool {
        self.disk_for(kind, fill)
            .is_some_and(|disk| disk.holds(kind, &self.key(path, range)))
    }

    /// Whether reads of `kind` with `fill` go through the disk cache.
    pub fn uses_disk(&self, kind: CacheKind, fill: CacheFill) -> bool {
        self.disk_for(kind, fill).is_some()
    }

    /// Whether reads with `fill` can admit compressed byte-range chunks into [`StorageChunkCache`].
    pub fn caches_chunks(&self, fill: CacheFill) -> bool {
        fill.reads()
            && fill.writes()
            && self.chunk_cache.is_enabled()
            && StorageChunkCache::is_cacheable_operator(&self.op)
    }

    fn disk_for(&self, kind: CacheKind, fill: CacheFill) -> Option<&Arc<DiskCache>> {
        self.disk
            .as_ref()
            .filter(|disk| fill.reads() && disk.is_enabled(kind))
    }

    /// The whole object at `path`, or `range` of it.
    pub async fn read(
        &self,
        kind: CacheKind,
        path: &str,
        range: Option<Range<u64>>,
        fill: CacheFill,
    ) -> Result<Bytes> {
        let key = self.key(path, range.clone());
        self.read_with_key(kind, path, key, range, fill).await
    }

    /// Reads `path` (or `range` of it) under a versioned disk-cache identity (`version`, such as
    /// `ETag`, `MD5`, or `dedup_key`), preventing stale hits when mutable stage objects are
    /// overwritten at the same path and size.
    pub async fn read_versioned(
        &self,
        kind: CacheKind,
        path: &str,
        version: &str,
        range: Option<Range<u64>>,
        fill: CacheFill,
    ) -> Result<Bytes> {
        let key = self.versioned_key(path, version, range.clone());
        self.read_with_key(kind, path, key, range, fill).await
    }

    async fn read_with_key(
        &self,
        kind: CacheKind,
        path: &str,
        key: DiskKey,
        range: Option<Range<u64>>,
        fill: CacheFill,
    ) -> Result<Bytes> {
        let Some(disk) = self.disk_for(kind, fill) else {
            return self.read_storage(path, range).await;
        };
        if let Some(bytes) = disk.get(kind, &key).await {
            Profile::record_usize_profile(
                ProfileStatisticsName::ScanBytesFromLocalDisk,
                bytes.len(),
            );
            return Ok(bytes);
        }
        let load = async {
            let bytes = self.read_storage(path, range.clone()).await?;
            disk.record_storage_read(kind, bytes.len() as u64);
            if fill.writes() {
                disk.put(kind, &key, bytes.clone()).await;
            }
            Ok(bytes)
        };
        disk.flight().run(&format!("{kind:?}/{key}"), load).await
    }

    async fn read_storage(&self, path: &str, range: Option<Range<u64>>) -> Result<Bytes> {
        let buffer = match range {
            Some(range) => self.op.read_with(path).range(range).await?,
            None => self.op.read(path).await?,
        };
        Ok(buffer.to_bytes())
    }

    /// Reads an entire small immutable object (`0..file_size`, `<= SMALL_OBJECT_INLINE_BYTES`),
    /// caching it on disk when `uses_disk(kind, fill)` is active, or in [`StorageChunkCache`]
    /// otherwise so both footer decoding and subsequent column sub-range reads share 1 GET.
    pub async fn read_small_whole(
        &self,
        kind: CacheKind,
        path: &str,
        file_size: u64,
        fill: CacheFill,
    ) -> Result<Bytes> {
        debug_assert!(file_size <= SMALL_OBJECT_INLINE_BYTES);
        if self.uses_disk(kind, fill) {
            return self.read(kind, path, Some(0..file_size), fill).await;
        }
        self.chunk_cache
            .read_small_file(&self.op, path, file_size, fill)
            .await
    }

    /// The units of `path` given by `units`, each a range taken from the object's metadata.
    /// Units on disk (or in [`StorageChunkCache`] when no disk cache serves `column::Data`) are
    /// returned in `cached`; the others are read from storage with merge IO, returned in `fetched`,
    /// and populated into cache unit by unit.
    pub async fn read_units(
        &self,
        kind: CacheKind,
        path: &str,
        units: &[(ColumnId, Range<u64>)],
        fill: CacheFill,
        settings: &ReadSettings,
    ) -> Result<UnitsRead> {
        let is_col_data = kind == CacheKind::of::<crate::kinds::column::Data>();
        let Some(disk) = self.disk_for(kind, fill) else {
            if is_col_data && fill.reads() && StorageChunkCache::is_cacheable_operator(&self.op) {
                return self
                    .chunk_cache
                    .read_units(&self.op, path, units, fill, settings)
                    .await;
            }
            let effective = if is_col_data {
                settings.with_bounded_fast_span(units)
            } else {
                *settings
            };
            let fetched =
                MergeIOReader::merge_io_read(&effective, self.op.clone(), path, units).await?;
            return Ok(UnitsRead {
                cached: HashMap::new(),
                fetched,
            });
        };
        let lookups = units.iter().map(|(id, range)| async move {
            let key = self.key(path, Some(range.clone()));
            (*id, range.clone(), disk.get(kind, &key).await)
        });
        let mut cached = HashMap::new();
        let mut misses = Vec::new();
        for (id, range, hit) in futures::future::join_all(lookups).await {
            match hit {
                Some(bytes) => {
                    Profile::record_usize_profile(
                        ProfileStatisticsName::ScanBytesFromLocalDisk,
                        bytes.len(),
                    );
                    cached.insert(id, bytes);
                }
                None => misses.push((id, range)),
            }
        }
        if misses.is_empty() {
            let fetched = MergeIOReadResult::create(
                OwnerMemory::create(vec![]),
                HashMap::new(),
                path.to_string(),
            );
            return Ok(UnitsRead { cached, fetched });
        }
        let load = self.fetch_units(kind, path, &misses, fill, settings, disk);
        // Readers missing the same units at once, as scans of the same columns do, share one
        // storage read. The object as the disk cache names it, prefix included: two storages
        // sharing the disk cache read different objects under one relative path.
        let object = self.key(path, None);
        let mut flight_key = format!("{kind:?}/{object}");
        for (id, range) in &misses {
            flight_key.push_str(&format!(":{id}={}-{}", range.start, range.end));
        }
        let fetched = disk.units_flight().run(&flight_key, load).await?;
        Ok(UnitsRead { cached, fetched })
    }

    /// Reads `misses` from storage with merge IO and queues them to disk unit by unit.
    async fn fetch_units(
        &self,
        kind: CacheKind,
        path: &str,
        misses: &[(ColumnId, Range<u64>)],
        fill: CacheFill,
        settings: &ReadSettings,
        disk: &DiskCache,
    ) -> Result<MergeIOReadResult> {
        let effective = if kind == CacheKind::of::<crate::kinds::column::Data>() {
            settings.with_bounded_fast_span(misses)
        } else {
            *settings
        };
        let fetched =
            MergeIOReader::merge_io_read(&effective, self.op.clone(), path, misses).await?;
        let miss_bytes: u64 = misses.iter().map(|(_, r)| r.end - r.start).sum();
        disk.record_storage_read(kind, miss_bytes);
        if fill.writes() {
            let fetched = &fetched;
            let puts = misses.iter().map(|(id, range)| async move {
                let Ok(unit) = fetched_unit_buffer(fetched, *id) else {
                    return;
                };
                // Copied out of the merged read buffer, so that a queued unit does not keep
                // the whole buffer alive, the queue accounting for the unit's bytes only; and
                // once the queue has room for it, so that units waiting for room hold no copy.
                let key = self.key(path, Some(range.clone()));
                // One copy, also of a buffer of several chunks.
                let copy = || Bytes::from(unit.to_vec());
                disk.put_with(kind, &key, unit.len() as u64, copy).await;
            });
            futures::future::join_all(puts).await;
        }
        Ok(fetched)
    }

    /// Several ranges of `path`, each its own unit, read concurrently.
    pub async fn read_ranges(
        &self,
        kind: CacheKind,
        path: &str,
        ranges: Vec<Range<u64>>,
        fill: CacheFill,
    ) -> Result<HashMap<Range<u64>, Bytes>> {
        let reads = ranges.into_iter().map(|range| async move {
            let bytes = self.read(kind, path, Some(range.clone()), fill).await?;
            Ok::<_, databend_common_exception::ErrorCode>((range, bytes))
        });
        Ok(try_join_all(reads).await?.into_iter().collect())
    }
}

/// Units of one object, from disk and from storage.
pub struct UnitsRead {
    pub cached: HashMap<ColumnId, Bytes>,
    pub fetched: MergeIOReadResult,
}

impl UnitsRead {
    /// The bytes of unit `id`, wherever they were read from.
    pub fn unit(&self, id: ColumnId) -> Option<Bytes> {
        match self.cached.get(&id) {
            Some(bytes) => Some(bytes.clone()),
            None => fetched_unit(&self.fetched, id).ok(),
        }
    }
}

fn fetched_unit(fetched: &MergeIOReadResult, id: ColumnId) -> Result<Bytes> {
    Ok(fetched_unit_buffer(fetched, id)?.to_bytes())
}

/// The bytes of unit `id` in `fetched`, as a view of the merged read buffer: no copy.
fn fetched_unit_buffer(fetched: &MergeIOReadResult, id: ColumnId) -> Result<Buffer> {
    let (chunk, range) = fetched.columns_chunk_offsets.get(&id).ok_or_else(|| {
        databend_common_exception::ErrorCode::Internal(format!(
            "unit {id} of {} was not read",
            fetched.block_path
        ))
    })?;
    let chunk = fetched
        .owner_memory
        .get_chunk(*chunk, &fetched.block_path)?;
    Ok(chunk.slice(range.clone()))
}
