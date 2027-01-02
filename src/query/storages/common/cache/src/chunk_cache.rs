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

//! Sharded byte-bounded in-memory compressed chunk cache and single-flight coalescer for
//! storage byte ranges (shared by FUSE blocks, FUSE virtual-column sidecars, Iceberg, Hive,
//! and external Parquet readers when no local disk cache serves the read).
//!
//! Eliminates:
//! 1. Repeated remote S3 GETs on compressed column chunks (e.g. FUSE `_vb_v2` virtual-column
//!    sidecars and external Parquet chunks) when local disk cache is absent or disabled;
//! 2. Duplicate concurrent S3 GET bursts across self-joins / CTEs / parallel scans;
//! 3. Serial `Footer GET + Column Chunk GET` round-trips on small objects (`<= SMALL_OBJECT_INLINE_BYTES`),
//!    where a single `0..file_size` whole-object read decodes the footer and serves subsequent
//!    column range reads zero-copy from RAM.

use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::hash_map::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::ops::Range;
use std::sync::Arc;
use std::sync::LazyLock;

use bytes::Bytes;
use databend_common_base::runtime::GLOBAL_MEM_STAT;
use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_storages_common_io::MergeIOReadResult;
use databend_storages_common_io::MergeIOReader;
use databend_storages_common_io::OwnerMemory;
use databend_storages_common_io::ReadSettings;
use lru::LruCache;
use opendal::Buffer;
use opendal::Operator;
use parking_lot::Mutex;

use crate::CacheFill;
use crate::SingleFlight;
use crate::UnitsRead;

/// Immutable Parquet / index / sidecar files up to this size (`256 KiB`) can be fetched in a
/// single `0..file_size` read, decoding the footer and serving all column chunks from RAM
/// without a second storage round-trip.
pub const SMALL_OBJECT_INLINE_BYTES: u64 = 256 * 1024;

/// Sentinel `end` offset marking a cached whole-object `0..bytes.len()` entry so sub-range
/// column lookups can slice directly out of a previously fetched small file in `O(1)`.
const WHOLE_OBJECT_END_SENTINEL: u64 = u64::MAX;

const NUM_SHARDS: usize = 16;
const MIN_CACHE_CAP_BYTES: usize = 256 * 1024 * 1024;
const FALLBACK_CACHE_CAP_BYTES: usize = 512 * 1024 * 1024;
const MAX_CACHE_CAP_BYTES: usize = 4 * 1024 * 1024 * 1024;
const MAX_SINGLE_ENTRY_BYTES: usize = 64 * 1024 * 1024;
/// Minimum free server memory headroom (at least 512 MiB or 12.5% of limit) required when
/// `GLOBAL_MEM_STAT` enforces a server limit.
const MIN_SERVER_HEADROOM_BYTES: u64 = 512 * 1024 * 1024;

fn detect_host_memory_bytes() -> Option<u64> {
    let meminfo = std::fs::read_to_string("/proc/meminfo").ok()?;
    for line in meminfo.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            let kb = rest.split_whitespace().next()?.parse::<u64>().ok()?;
            return kb.checked_mul(1024);
        }
    }
    None
}

fn default_capacity_bytes() -> usize {
    let limit = GLOBAL_MEM_STAT.get_limit();
    let total_mem = if limit > 0 {
        Some(limit as u64)
    } else {
        detect_host_memory_bytes()
    };
    match total_mem {
        Some(mem) => ((mem / 12) as usize).clamp(MIN_CACHE_CAP_BYTES, MAX_CACHE_CAP_BYTES),
        None => FALLBACK_CACHE_CAP_BYTES,
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct RangeCacheKey {
    storage_id: Arc<str>,
    path: Arc<str>,
    start: u64,
    end: u64,
}

struct ShardState {
    entries: LruCache<RangeCacheKey, Bytes>,
    resident_bytes: usize,
    cap_bytes: usize,
}

impl ShardState {
    fn new(cap_bytes: usize) -> Self {
        Self {
            entries: LruCache::unbounded(),
            resident_bytes: 0,
            cap_bytes,
        }
    }

    fn get(&mut self, key: &RangeCacheKey) -> Option<Bytes> {
        self.entries.get(key).cloned()
    }

    fn insert(&mut self, key: RangeCacheKey, value: Bytes) {
        let len = value.len();
        if len == 0 || len > self.cap_bytes || len > MAX_SINGLE_ENTRY_BYTES {
            return;
        }
        if let Some(prev) = self.entries.pop(&key) {
            self.resident_bytes = self.resident_bytes.saturating_sub(prev.len());
        }
        while self.resident_bytes + len > self.cap_bytes {
            let Some((_, evicted)) = self.entries.pop_lru() else {
                self.resident_bytes = 0;
                break;
            };
            self.resident_bytes = self.resident_bytes.saturating_sub(evicted.len());
        }
        self.resident_bytes += len;
        self.entries.put(key, value);
    }

    fn evict_paths(&mut self, storage_id: &str, paths: &HashSet<&str>) {
        let doomed: Vec<RangeCacheKey> = self
            .entries
            .iter()
            .filter(|(k, _)| k.storage_id.as_ref() == storage_id && paths.contains(k.path.as_ref()))
            .map(|(k, _)| k.clone())
            .collect();
        for key in doomed {
            if let Some(removed) = self.entries.pop(&key) {
                self.resident_bytes = self.resident_bytes.saturating_sub(removed.len());
            }
        }
    }

    fn clear_if_pressured(&mut self) {
        for _ in 0..4 {
            let Some((_, evicted)) = self.entries.pop_lru() else {
                self.resident_bytes = 0;
                break;
            };
            self.resident_bytes = self.resident_bytes.saturating_sub(evicted.len());
        }
    }
}

pub struct StorageChunkCache {
    shards: [Mutex<ShardState>; NUM_SHARDS],
    whole_file_flight: SingleFlight<Bytes>,
    units_flight: SingleFlight<MergeIOReadResult>,
}

impl StorageChunkCache {
    pub fn with_capacity(total_cap_bytes: usize) -> Self {
        let per_shard = (total_cap_bytes / NUM_SHARDS).max(1);
        Self {
            shards: std::array::from_fn(|_| Mutex::new(ShardState::new(per_shard))),
            whole_file_flight: SingleFlight::default(),
            units_flight: SingleFlight::default(),
        }
    }

    pub fn global() -> &'static Self {
        static GLOBAL: LazyLock<StorageChunkCache> =
            LazyLock::new(|| StorageChunkCache::with_capacity(default_capacity_bytes()));
        &GLOBAL
    }

    fn shard_index(key: &RangeCacheKey) -> usize {
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        (hasher.finish() as usize) % NUM_SHARDS
    }

    fn has_memory_headroom() -> bool {
        let limit = GLOBAL_MEM_STAT.get_limit();
        if limit <= 0 {
            return true;
        }
        let limit_u64 = limit as u64;
        let required_headroom = (limit_u64 / 8).max(MIN_SERVER_HEADROOM_BYTES);
        let used = GLOBAL_MEM_STAT.get_memory_usage() as u64;
        limit_u64.saturating_sub(used) >= required_headroom
    }

    pub fn storage_id(op: &Operator) -> Arc<str> {
        let info = op.info();
        let raw_root = info.root();
        let root = raw_root.trim_matches('/');
        let formatted = if root.is_empty() {
            format!("{}://{}/", info.scheme(), info.name())
        } else {
            format!("{}://{}/{root}/", info.scheme(), info.name())
        };
        Arc::from(formatted)
    }

    pub fn is_cacheable_operator(op: &Operator) -> bool {
        op.info().scheme() != opendal::Scheme::Memory.into_static()
    }

    fn get_exact_key(
        &self,
        storage_id: &Arc<str>,
        path: &Arc<str>,
        start: u64,
        end: u64,
    ) -> Option<Bytes> {
        let key = RangeCacheKey {
            storage_id: storage_id.clone(),
            path: path.clone(),
            start,
            end,
        };
        let idx = Self::shard_index(&key);
        self.shards[idx].lock().get(&key)
    }

    fn get_range(
        &self,
        storage_id: &Arc<str>,
        path: &Arc<str>,
        range: Range<u64>,
    ) -> Option<Bytes> {
        if let Some(hit) = self.get_exact_key(storage_id, path, range.start, range.end) {
            Profile::record_usize_profile(ProfileStatisticsName::ScanBytesFromDataCache, hit.len());
            return Some(hit);
        }
        // Serve sub-ranges out of a previously cached small whole-object entry (`<= 256 KiB`)
        // zero-copy without issuing a second storage GET.
        if range.end <= SMALL_OBJECT_INLINE_BYTES
            && let Some(whole) = self.get_exact_key(storage_id, path, 0, WHOLE_OBJECT_END_SENTINEL)
            && (range.end as usize) <= whole.len()
            && range.start <= range.end
        {
            let slice = whole.slice(range.start as usize..range.end as usize);
            Profile::record_usize_profile(
                ProfileStatisticsName::ScanBytesFromDataCache,
                slice.len(),
            );
            return Some(slice);
        }
        None
    }

    fn put_exact_key(
        &self,
        storage_id: &Arc<str>,
        path: &Arc<str>,
        start: u64,
        end: u64,
        bytes: Bytes,
    ) {
        let key = RangeCacheKey {
            storage_id: storage_id.clone(),
            path: path.clone(),
            start,
            end,
        };
        let idx = Self::shard_index(&key);
        let mut shard = self.shards[idx].lock();
        if !Self::has_memory_headroom() {
            shard.clear_if_pressured();
            return;
        }
        shard.insert(key, bytes);
    }

    /// Evicts any cached ranges belonging to `paths` under `op`.
    pub fn evict_objects(&self, op: &Operator, paths: &[String]) {
        if paths.is_empty() || !Self::is_cacheable_operator(op) {
            return;
        }
        let storage_id = Self::storage_id(op);
        let normalized: HashSet<&str> = paths.iter().map(|p| p.trim_start_matches('/')).collect();
        for shard in &self.shards {
            shard.lock().evict_paths(storage_id.as_ref(), &normalized);
        }
    }

    /// Reads an entire small file (`0..file_size`) once across concurrent callers and caches it
    /// in memory according to `fill` so both footer decoding and subsequent column-range reads
    /// hit RAM without another storage round-trip.
    pub async fn read_small_file(
        &self,
        op: &Operator,
        path: &str,
        file_size: u64,
        fill: CacheFill,
    ) -> Result<Bytes> {
        let normalized = path.trim_start_matches('/');
        if !fill.reads() || !Self::is_cacheable_operator(op) {
            let buf = op.read_with(normalized).range(0..file_size).await?;
            return Ok(buf.to_bytes());
        }

        let storage_id = Self::storage_id(op);
        let path_arc: Arc<str> = Arc::from(normalized);
        if let Some(hit) = self.get_exact_key(&storage_id, &path_arc, 0, WHOLE_OBJECT_END_SENTINEL)
            && hit.len() as u64 == file_size
        {
            Profile::record_usize_profile(ProfileStatisticsName::ScanBytesFromDataCache, hit.len());
            return Ok(hit);
        }

        let flight_key = format!("{storage_id}{normalized}:whole:{file_size}");
        self.whole_file_flight
            .run(&flight_key, async {
                if let Some(hit) =
                    self.get_exact_key(&storage_id, &path_arc, 0, WHOLE_OBJECT_END_SENTINEL)
                    && hit.len() as u64 == file_size
                {
                    Profile::record_usize_profile(
                        ProfileStatisticsName::ScanBytesFromDataCache,
                        hit.len(),
                    );
                    return Ok(hit);
                }
                let buf = op.read_with(normalized).range(0..file_size).await?;
                let bytes = buf.to_bytes();
                if fill.writes() {
                    self.put_exact_key(
                        &storage_id,
                        &path_arc,
                        0,
                        WHOLE_OBJECT_END_SENTINEL,
                        bytes.clone(),
                    );
                }
                Ok(bytes)
            })
            .await
    }

    /// Reads requested column-chunk `units` with in-memory range lookup, single-flight coalescing
    /// across concurrent scans, and merged storage I/O for misses.
    ///
    /// Units served from RAM are returned in [`UnitsRead::cached`]; units fetched from remote
    /// storage on a miss are returned in [`UnitsRead::fetched`] (and inserted into RAM when
    /// `fill.writes()` is true) so callers' remote-scan metrics stay exact.
    pub async fn read_units(
        &self,
        op: &Operator,
        location: &str,
        units: &[(ColumnId, Range<u64>)],
        fill: CacheFill,
        io_settings: &ReadSettings,
    ) -> Result<UnitsRead> {
        let normalized = location.trim_start_matches('/');
        if !fill.reads() || !Self::is_cacheable_operator(op) {
            let fetched =
                MergeIOReader::merge_io_read(io_settings, op.clone(), normalized, units).await?;
            return Ok(UnitsRead {
                cached: HashMap::new(),
                fetched,
            });
        }

        let storage_id = Self::storage_id(op);
        let path_arc: Arc<str> = Arc::from(normalized);

        let mut cached = HashMap::with_capacity(units.len());
        let mut misses = Vec::new();

        // Check whole-file entry once up front before per-column shard lookups when all ranges fit
        // within `SMALL_OBJECT_INLINE_BYTES`.
        let whole_opt = units
            .iter()
            .all(|(_, r)| r.end <= SMALL_OBJECT_INLINE_BYTES)
            .then(|| self.get_exact_key(&storage_id, &path_arc, 0, WHOLE_OBJECT_END_SENTINEL))
            .flatten();

        for (id, range) in units {
            if let Some(ref whole) = whole_opt
                && (range.end as usize) <= whole.len()
                && range.start <= range.end
            {
                let slice = whole.slice(range.start as usize..range.end as usize);
                Profile::record_usize_profile(
                    ProfileStatisticsName::ScanBytesFromDataCache,
                    slice.len(),
                );
                cached.insert(*id, slice);
            } else if let Some(hit) = self.get_range(&storage_id, &path_arc, range.clone()) {
                cached.insert(*id, hit);
            } else {
                misses.push((*id, range.clone()));
            }
        }

        if misses.is_empty() {
            let fetched = MergeIOReadResult::create(
                OwnerMemory::create(Vec::<(usize, Buffer)>::new()),
                HashMap::new(),
                location.to_string(),
            );
            return Ok(UnitsRead { cached, fetched });
        }

        let mut flight_key = format!("{storage_id}{normalized}");
        for (id, range) in &misses {
            flight_key.push_str(&format!(":{id}={}-{}", range.start, range.end));
        }

        let fetched = self
            .units_flight
            .run(&flight_key, async {
                let fetched =
                    MergeIOReader::merge_io_read(io_settings, op.clone(), normalized, &misses)
                        .await?;
                if fill.writes() {
                    let single_chunk = fetched.owner_memory.chunks.len() == 1 && misses.len() == 1;
                    for (id, range) in &misses {
                        let (chunk_idx, chunk_range) =
                            fetched.columns_chunk_offsets.get(id).ok_or_else(|| {
                                ErrorCode::Internal(format!(
                                    "storage range unit {id} of {normalized} was not read"
                                ))
                            })?;
                        let chunk = fetched.owner_memory.get_chunk(*chunk_idx, normalized)?;
                        let slice = chunk.slice(chunk_range.clone());
                        // Copy individual column chunks out of merged multi-chunk buffers before
                        // caching so retaining one hot column never pins skipped gap bytes in RAM.
                        let owned = if single_chunk && slice.len() <= MAX_SINGLE_ENTRY_BYTES {
                            slice.to_bytes()
                        } else {
                            Bytes::from(slice.to_vec())
                        };
                        self.put_exact_key(&storage_id, &path_arc, range.start, range.end, owned);
                    }
                }
                Ok(fetched)
            })
            .await?;

        Ok(UnitsRead { cached, fetched })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use opendal::raw::Access;
    use opendal::raw::Layer;
    use opendal::raw::LayeredAccess;
    use opendal::raw::OpList;
    use opendal::raw::OpRead;
    use opendal::raw::OpWrite;
    use opendal::raw::RpDelete;
    use opendal::raw::RpList;
    use opendal::raw::RpRead;
    use opendal::raw::RpWrite;
    use opendal::services::Fs;

    use super::*;

    #[derive(Clone, Default)]
    struct CountingLayer {
        reads: Arc<AtomicUsize>,
    }

    #[derive(Clone, Debug)]
    struct CountingAccessor<A> {
        inner: A,
        reads: Arc<AtomicUsize>,
    }

    impl<A: Access> Layer<A> for CountingLayer {
        type LayeredAccess = CountingAccessor<A>;

        fn layer(&self, inner: A) -> Self::LayeredAccess {
            CountingAccessor {
                inner,
                reads: self.reads.clone(),
            }
        }
    }

    impl<A: Access> LayeredAccess for CountingAccessor<A> {
        type Inner = A;
        type Reader = A::Reader;
        type Writer = A::Writer;
        type Lister = A::Lister;
        type Deleter = A::Deleter;

        fn inner(&self) -> &Self::Inner {
            &self.inner
        }

        async fn read(&self, path: &str, args: OpRead) -> opendal::Result<(RpRead, Self::Reader)> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.inner.read(path, args).await
        }

        async fn write(
            &self,
            path: &str,
            args: OpWrite,
        ) -> opendal::Result<(RpWrite, Self::Writer)> {
            self.inner.write(path, args).await
        }

        async fn list(&self, path: &str, args: OpList) -> opendal::Result<(RpList, Self::Lister)> {
            self.inner.list(path, args).await
        }

        async fn delete(&self) -> opendal::Result<(RpDelete, Self::Deleter)> {
            self.inner.delete().await
        }
    }

    #[test]
    fn test_shard_lru_eviction_and_object_invalidation() {
        let dir = tempfile::tempdir().unwrap();
        let builder = Fs::default().root(dir.path().to_str().unwrap());
        let op = Operator::new(builder).unwrap().finish();
        let cache = StorageChunkCache::with_capacity(NUM_SHARDS * 1024);
        let storage_id = StorageChunkCache::storage_id(&op);
        let path: Arc<str> = Arc::from("tbl/data/part0.parquet");

        for i in 0..80u64 {
            cache.put_exact_key(
                &storage_id,
                &path,
                i * 512,
                (i + 1) * 512,
                Bytes::from(vec![b'a'; 512]),
            );
        }

        for shard in &cache.shards {
            let guard = shard.lock();
            assert!(
                guard.resident_bytes <= guard.cap_bytes,
                "resident {} exceeded cap {}",
                guard.resident_bytes,
                guard.cap_bytes
            );
        }

        cache.evict_objects(&op, &["/tbl/data/part0.parquet".to_string()]);
        for shard in &cache.shards {
            assert_eq!(shard.lock().resident_bytes, 0);
        }
    }

    #[tokio::test]
    async fn test_per_query_layered_operators_share_cached_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let payload: Vec<u8> = (0..2048).map(|i| (i % 239) as u8).collect();
        std::fs::write(dir.path().join("block.parquet"), &payload).unwrap();

        let builder = Fs::default().root(dir.path().to_str().unwrap());
        let base_op = Operator::new(builder).unwrap().finish();

        // Simulate `FuseTable::try_create` wrapping a fresh `StorageMetricsLayer` per SQL query.
        let q1_layer = CountingLayer::default();
        let q1_reads = q1_layer.reads.clone();
        let op_q1 = base_op.clone().layer(q1_layer);

        let q2_layer = CountingLayer::default();
        let q2_reads = q2_layer.reads.clone();
        let op_q2 = base_op.layer(q2_layer);

        let cache = StorageChunkCache::with_capacity(16 * 1024 * 1024);
        let settings = ReadSettings::default();

        let first = cache
            .read_units(
                &op_q1,
                "block.parquet",
                &[(1, 128..640)],
                CacheFill::ReadWrite,
                &settings,
            )
            .await
            .unwrap();
        assert_eq!(first.unit(1).unwrap().as_ref(), &payload[128..640]);
        assert_eq!(q1_reads.load(Ordering::SeqCst), 1);

        let second = cache
            .read_units(
                &op_q2,
                "block.parquet",
                &[(1, 128..640)],
                CacheFill::ReadWrite,
                &settings,
            )
            .await
            .unwrap();
        assert_eq!(second.cached.len(), 1);
        assert_eq!(second.unit(1).unwrap().as_ref(), &payload[128..640]);
        assert_eq!(q2_reads.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_small_whole_file_serves_subrange_units_zero_get_and_singleflight() {
        let dir = tempfile::tempdir().unwrap();
        let payload: Vec<u8> = (0..4096).map(|i| (i % 251) as u8).collect();
        std::fs::write(dir.path().join("f.parquet"), &payload).unwrap();

        let counting = CountingLayer::default();
        let reads = counting.reads.clone();
        let builder = Fs::default().root(dir.path().to_str().unwrap());
        let op = Operator::new(builder).unwrap().layer(counting).finish();

        let cache = Arc::new(StorageChunkCache::with_capacity(16 * 1024 * 1024));
        let settings = ReadSettings {
            max_gap_size: 256,
            max_range_size: 8192,
            parquet_fast_read_bytes: 8192,
        };

        // 8 concurrent callers requesting the same 2 column units share 1 merged read.
        let mut handles = Vec::new();
        for _ in 0..8 {
            let c = cache.clone();
            let o = op.clone();
            let s = settings;
            handles.push(tokio::spawn(async move {
                c.read_units(
                    &o,
                    "f.parquet",
                    &[(0, 0..512), (1, 600..1024)],
                    CacheFill::ReadWrite,
                    &s,
                )
                .await
                .unwrap()
            }));
        }
        for h in handles {
            let out = h.await.unwrap();
            assert_eq!(out.unit(0).unwrap().as_ref(), &payload[0..512]);
            assert_eq!(out.unit(1).unwrap().as_ref(), &payload[600..1024]);
        }
        assert_eq!(reads.load(Ordering::SeqCst), 1);

        // Subsequent warm read hits RAM (`cached.len() == 2`, 0 extra storage reads).
        let warm = cache
            .read_units(
                &op,
                "f.parquet",
                &[(0, 0..512), (1, 600..1024)],
                CacheFill::ReadOnly,
                &settings,
            )
            .await
            .unwrap();
        assert_eq!(warm.cached.len(), 2);
        assert_eq!(reads.load(Ordering::SeqCst), 1);

        // A small whole-file read (`0..4096`) also serves new unseen sub-ranges (`2048..3000`)
        // zero-copy from RAM without another storage round-trip.
        let whole = cache
            .read_small_file(&op, "f.parquet", 4096, CacheFill::ReadWrite)
            .await
            .unwrap();
        assert_eq!(whole.as_ref(), payload.as_slice());
        assert_eq!(reads.load(Ordering::SeqCst), 2);

        let sub = cache
            .read_units(
                &op,
                "f.parquet",
                &[(7, 2048..3000)],
                CacheFill::ReadWrite,
                &settings,
            )
            .await
            .unwrap();
        assert_eq!(sub.cached.len(), 1);
        assert_eq!(sub.unit(7).unwrap().as_ref(), &payload[2048..3000]);
        assert_eq!(reads.load(Ordering::SeqCst), 2);
    }
}
