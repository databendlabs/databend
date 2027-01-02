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

//! Sharded byte-bounded in-memory cache and single-flight coalescer for immutable external
//! Parquet byte ranges (Iceberg, Hive, and result-cache reads when no local disk cache is active).
//!
//! Eliminates:
//! 1. Duplicate concurrent S3 GET bursts when a single query scans the same external table
//!    multiple times (e.g. multi-subquery / self-join / semi-anti join plans);
//! 2. Second serial S3 GETs on small Parquet files (`<= SMALL_PARQUET_INLINE_BYTES`), where a
//!    single whole-file read decodes the Parquet footer and serves every column chunk from RAM.

use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::ops::Range;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::Weak;

use bytes::Bytes;
use databend_common_base::runtime::GLOBAL_MEM_STAT;
use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_storages_common_cache::SingleFlight;
use databend_storages_common_io::MergeIOReader;
use databend_storages_common_io::ReadSettings as IoReadSettings;
use lru::LruCache;
use opendal::Operator;
use opendal::raw::AccessDyn;
use opendal::raw::Accessor;
use parking_lot::Mutex;

/// Parquet files up to this size are fetched in a single `0..file_size` read during `open_file`,
/// decoding the footer and serving all column chunks without a second storage round-trip.
pub const SMALL_PARQUET_INLINE_BYTES: u64 = 256 * 1024;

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
    accessor_addr: usize,
    storage_id: Arc<str>,
    path: Arc<str>,
    start: u64,
    end: u64,
}

struct CachedChunk {
    accessor: Weak<dyn AccessDyn>,
    bytes: Bytes,
}

struct ShardState {
    entries: LruCache<RangeCacheKey, CachedChunk>,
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

    fn get(&mut self, key: &RangeCacheKey, caller_accessor: &Accessor) -> Option<Bytes> {
        let matches = self.entries.get(key).map(|entry| {
            entry
                .accessor
                .upgrade()
                .filter(|live| Arc::ptr_eq(live, caller_accessor))
                .map(|_| entry.bytes.clone())
        })?;
        if matches.is_none()
            && let Some(stale) = self.entries.pop(key)
        {
            self.resident_bytes = self.resident_bytes.saturating_sub(stale.bytes.len());
        }
        matches
    }

    fn insert(&mut self, key: RangeCacheKey, accessor: &Accessor, value: Bytes) {
        let len = value.len();
        if len == 0 || len > self.cap_bytes || len > MAX_SINGLE_ENTRY_BYTES {
            return;
        }
        if let Some(prev) = self.entries.pop(&key) {
            self.resident_bytes = self.resident_bytes.saturating_sub(prev.bytes.len());
        }
        while self.resident_bytes + len > self.cap_bytes {
            let Some((_, evicted)) = self.entries.pop_lru() else {
                self.resident_bytes = 0;
                break;
            };
            self.resident_bytes = self.resident_bytes.saturating_sub(evicted.bytes.len());
        }
        self.resident_bytes += len;
        self.entries.put(key, CachedChunk {
            accessor: Arc::downgrade(accessor),
            bytes: value,
        });
    }

    fn clear_if_pressured(&mut self) {
        for _ in 0..4 {
            let Some((_, evicted)) = self.entries.pop_lru() else {
                self.resident_bytes = 0;
                break;
            };
            self.resident_bytes = self.resident_bytes.saturating_sub(evicted.bytes.len());
        }
    }
}

pub struct ParquetChunkCache {
    shards: [Mutex<ShardState>; NUM_SHARDS],
    whole_file_flight: SingleFlight<Bytes>,
    units_flight: SingleFlight<Arc<HashMap<ColumnId, Bytes>>>,
}

impl ParquetChunkCache {
    pub fn with_capacity(total_cap_bytes: usize) -> Self {
        let per_shard = (total_cap_bytes / NUM_SHARDS).max(1);
        Self {
            shards: std::array::from_fn(|_| Mutex::new(ShardState::new(per_shard))),
            whole_file_flight: SingleFlight::default(),
            units_flight: SingleFlight::default(),
        }
    }

    pub fn global() -> &'static Self {
        static GLOBAL: LazyLock<ParquetChunkCache> =
            LazyLock::new(|| ParquetChunkCache::with_capacity(default_capacity_bytes()));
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

    fn accessor_identity(op: &Operator) -> (Accessor, usize) {
        let accessor = op.clone().into_inner();
        let addr = Arc::as_ptr(&accessor) as *const () as usize;
        (accessor, addr)
    }

    fn get_range(
        &self,
        accessor: &Accessor,
        accessor_addr: usize,
        storage_id: &Arc<str>,
        path: &Arc<str>,
        range: Range<u64>,
    ) -> Option<Bytes> {
        let key = RangeCacheKey {
            accessor_addr,
            storage_id: storage_id.clone(),
            path: path.clone(),
            start: range.start,
            end: range.end,
        };
        let idx = Self::shard_index(&key);
        let hit = self.shards[idx].lock().get(&key, accessor)?;
        Profile::record_usize_profile(ProfileStatisticsName::ScanBytesFromDataCache, hit.len());
        Some(hit)
    }

    fn put_range(
        &self,
        accessor: &Accessor,
        accessor_addr: usize,
        storage_id: &Arc<str>,
        path: &Arc<str>,
        range: Range<u64>,
        bytes: Bytes,
    ) {
        let key = RangeCacheKey {
            accessor_addr,
            storage_id: storage_id.clone(),
            path: path.clone(),
            start: range.start,
            end: range.end,
        };
        let idx = Self::shard_index(&key);
        let mut shard = self.shards[idx].lock();
        if !Self::has_memory_headroom() {
            shard.clear_if_pressured();
            return;
        }
        shard.insert(key, accessor, bytes);
    }

    /// Reads an entire small Parquet file (`0..file_size`) once across concurrent callers and
    /// caches it in memory when `cacheable` is true.
    pub async fn read_small_file(
        &self,
        op: &Operator,
        path: &str,
        file_size: u64,
        cacheable: bool,
    ) -> Result<Bytes> {
        let normalized = path.trim_start_matches('/');
        if !cacheable || !Self::is_cacheable_operator(op) {
            let buf = op.read_with(normalized).range(0..file_size).await?;
            return Ok(buf.to_bytes());
        }

        let (accessor, accessor_addr) = Self::accessor_identity(op);
        let storage_id = Self::storage_id(op);
        let path_arc: Arc<str> = Arc::from(normalized);
        if let Some(hit) = self.get_range(
            &accessor,
            accessor_addr,
            &storage_id,
            &path_arc,
            0..file_size,
        ) {
            return Ok(hit);
        }

        let flight_key = format!("{accessor_addr:x}:{storage_id}{normalized}:0-{file_size}");
        self.whole_file_flight
            .run(&flight_key, async {
                if let Some(hit) = self.get_range(
                    &accessor,
                    accessor_addr,
                    &storage_id,
                    &path_arc,
                    0..file_size,
                ) {
                    return Ok(hit);
                }
                let buf = op.read_with(normalized).range(0..file_size).await?;
                let bytes = buf.to_bytes();
                self.put_range(
                    &accessor,
                    accessor_addr,
                    &storage_id,
                    &path_arc,
                    0..file_size,
                    bytes.clone(),
                );
                Ok(bytes)
            })
            .await
    }

    /// Reads requested column-chunk `units` with in-memory range lookup, single-flight coalescing
    /// across concurrent scans, and merged storage I/O for misses.
    pub async fn read_units_cached(
        &self,
        op: &Operator,
        location: &str,
        units: &[(ColumnId, Range<u64>)],
        io_settings: &IoReadSettings,
    ) -> Result<(HashMap<ColumnId, Bytes>, bool)> {
        let normalized = location.trim_start_matches('/');
        let (accessor, accessor_addr) = Self::accessor_identity(op);
        let storage_id = Self::storage_id(op);
        let path_arc: Arc<str> = Arc::from(normalized);

        let mut out = HashMap::with_capacity(units.len());
        let mut misses = Vec::new();

        for (id, range) in units {
            if let Some(hit) = self.get_range(
                &accessor,
                accessor_addr,
                &storage_id,
                &path_arc,
                range.clone(),
            ) {
                out.insert(*id, hit);
            } else {
                misses.push((*id, range.clone()));
            }
        }

        if misses.is_empty() {
            return Ok((out, units.len() > 1));
        }

        let mut flight_key = format!("{accessor_addr:x}:{storage_id}{normalized}");
        for (id, range) in &misses {
            flight_key.push_str(&format!(":{id}={}-{}", range.start, range.end));
        }

        let mut total_chunks = 0usize;
        let fetched_map = self
            .units_flight
            .run(&flight_key, async {
                let fetched =
                    MergeIOReader::merge_io_read(io_settings, op.clone(), normalized, &misses)
                        .await?;
                let single_chunk = fetched.owner_memory.chunks.len() == 1 && misses.len() == 1;
                let mut resolved = HashMap::with_capacity(misses.len());
                for (id, range) in &misses {
                    let (chunk_idx, chunk_range) =
                        fetched.columns_chunk_offsets.get(id).ok_or_else(|| {
                            ErrorCode::Internal(format!(
                                "parquet range unit {id} of {normalized} was not read"
                            ))
                        })?;
                    let chunk = fetched.owner_memory.get_chunk(*chunk_idx, normalized)?;
                    let slice = chunk.slice(chunk_range.clone());
                    // Copy individual column chunks out of merged multi-chunk buffers before
                    // caching so retaining one hot column never pins skipped gap bytes in memory.
                    let owned = if single_chunk && slice.len() <= MAX_SINGLE_ENTRY_BYTES {
                        slice.to_bytes()
                    } else {
                        Bytes::from(slice.to_vec())
                    };
                    self.put_range(
                        &accessor,
                        accessor_addr,
                        &storage_id,
                        &path_arc,
                        range.clone(),
                        owned.clone(),
                    );
                    resolved.insert(*id, owned);
                }
                Ok(Arc::new(resolved))
            })
            .await?;

        total_chunks += fetched_map.len();
        let hit_count = units.len().saturating_sub(misses.len());
        for (id, bytes) in fetched_map.iter() {
            out.insert(*id, bytes.clone());
        }
        Ok((out, total_chunks + hit_count > 1))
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
    fn test_shard_lru_evicts_within_byte_budget() {
        let dir =
            std::env::temp_dir().join(format!("parquet_chunk_cache_evict_{}", std::process::id()));
        let _ = std::fs::create_dir_all(&dir);
        let op = Operator::new(Fs::default().root(dir.to_str().unwrap()))
            .unwrap()
            .finish();
        let (accessor, accessor_addr) = ParquetChunkCache::accessor_identity(&op);
        let cache = ParquetChunkCache::with_capacity(NUM_SHARDS * 1024);
        let storage_id: Arc<str> = Arc::from("s3://bucket/warehouse/");
        let path: Arc<str> = Arc::from("data/part-0.parquet");

        for i in 0..40u64 {
            let start = i * 512;
            let end = start + 512;
            cache.put_range(
                &accessor,
                accessor_addr,
                &storage_id,
                &path,
                start..end,
                Bytes::from(vec![7u8; 512]),
            );
        }

        for shard in &cache.shards {
            let guard = shard.lock();
            assert!(
                guard.resident_bytes <= 1024,
                "resident {} exceeded cap 1024",
                guard.resident_bytes
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_default_capacity_stays_within_bounds() {
        let cap = default_capacity_bytes();
        assert!(
            (MIN_CACHE_CAP_BYTES..=MAX_CACHE_CAP_BYTES).contains(&cap),
            "default capacity {cap} outside [{MIN_CACHE_CAP_BYTES}, {MAX_CACHE_CAP_BYTES}]"
        );
    }

    #[tokio::test]
    async fn test_concurrent_reads_coalesce_and_hit_cache() -> Result<()> {
        let dir =
            std::env::temp_dir().join(format!("parquet_chunk_cache_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir)?;

        let reads = Arc::new(AtomicUsize::new(0));
        let builder = Fs::default().root(dir.to_str().unwrap());
        let op = Operator::new(builder)?
            .layer(CountingLayer {
                reads: reads.clone(),
            })
            .finish();

        let payload: Vec<u8> = (0..4096).map(|i| (i % 251) as u8).collect();
        op.write("tbl/part-0.parquet", payload.clone()).await?;

        let cache = Arc::new(ParquetChunkCache::with_capacity(16 * 1024 * 1024));
        let io_settings = IoReadSettings {
            max_gap_size: 1024,
            max_range_size: 8192,
            parquet_fast_read_bytes: 8192,
        };

        let results = futures::future::try_join_all((0..8).map(|_| {
            let cache = cache.clone();
            let op = op.clone();
            async move {
                cache
                    .read_units_cached(
                        &op,
                        "tbl/part-0.parquet",
                        &[(0, 0..512), (1, 1024..2048)],
                        &io_settings,
                    )
                    .await
            }
        }))
        .await?;

        assert_eq!(reads.load(Ordering::SeqCst), 1);
        for (units, _) in results {
            assert_eq!(units[&0].as_ref(), &payload[0..512]);
            assert_eq!(units[&1].as_ref(), &payload[1024..2048]);
        }

        let (warm, _) = cache
            .read_units_cached(
                &op,
                "tbl/part-0.parquet",
                &[(0, 0..512), (1, 1024..2048)],
                &io_settings,
            )
            .await?;
        assert_eq!(reads.load(Ordering::SeqCst), 1);
        assert_eq!(warm[&0].as_ref(), &payload[0..512]);
        assert_eq!(warm[&1].as_ref(), &payload[1024..2048]);

        let payload_len = payload.len() as u64;
        let small_results = futures::future::try_join_all((0..6).map(|_| {
            let cache = cache.clone();
            let op = op.clone();
            async move {
                cache
                    .read_small_file(&op, "tbl/part-0.parquet", payload_len, true)
                    .await
            }
        }))
        .await?;
        assert_eq!(reads.load(Ordering::SeqCst), 2);
        for full in small_results {
            assert_eq!(full.as_ref(), payload.as_slice());
        }
        let warm_small = cache
            .read_small_file(&op, "tbl/part-0.parquet", payload_len, true)
            .await?;
        assert_eq!(reads.load(Ordering::SeqCst), 2);
        assert_eq!(warm_small.as_ref(), payload.as_slice());

        // A distinct Operator instance (e.g. different credentials or custom endpoint) must not
        // hit cached bytes populated by `op`.
        let reads_other = Arc::new(AtomicUsize::new(0));
        let op_other = Operator::new(Fs::default().root(dir.to_str().unwrap()))?
            .layer(CountingLayer {
                reads: reads_other.clone(),
            })
            .finish();
        let _ = cache
            .read_small_file(&op_other, "tbl/part-0.parquet", payload_len, true)
            .await?;
        assert_eq!(reads_other.load(Ordering::SeqCst), 1);

        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }
}
