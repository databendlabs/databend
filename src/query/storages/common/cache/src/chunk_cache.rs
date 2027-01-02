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
use std::sync::Weak;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use databend_common_base::base::GlobalInstance;
use databend_common_base::runtime::GLOBAL_MEM_STAT;
use databend_common_base::runtime::GlobalStatBuffer;
use databend_common_base::runtime::LimitMemGuard;
use databend_common_base::runtime::MemStatBuffer;
use databend_common_base::runtime::ThreadTracker;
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
use opendal::raw::Access;
use opendal::raw::AccessorInfo;
use parking_lot::Mutex;

use crate::CacheFill;
use crate::CacheManager;
use crate::SingleFlight;
use crate::UnitsRead;
use crate::backend::ShrinkReport;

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

/// Runs `f` detached from any active per-query `MemStat` so buffers and LRU structures retained
/// by the cross-query chunk cache are charged only to `GLOBAL_MEM_STAT` (reclaimed under server
/// memory pressure by [`StorageChunkCache::shrink_for_pressure`]) and never pin or accumulate
/// against the loading query's `max_memory_usage`.
///
/// Flushes any pending positive allocations of the calling query first (when not under
/// [`LimitMemGuard::enter_unlimited`]) so hard per-query limit violations from prior query
/// allocations or transient I/O buffers are enforced before switching tracking context.
fn with_global_cache_mem_stat<R>(f: impl FnOnce() -> R) -> Result<R> {
    if ThreadTracker::mem_stat().is_none() {
        return Ok(f());
    }
    if !LimitMemGuard::is_unlimited()
        && let Err(oom) = MemStatBuffer::flush_current::<false>(0)
    {
        let _ = GlobalStatBuffer::current().flush::<false>(0);
        return Err(ErrorCode::MemoryExceedsLimit(format!("{oom:?}")));
    }
    let mut payload = ThreadTracker::new_tracking_payload();
    payload.mem_stat = None;
    let _tracking = ThreadTracker::tracking(payload);
    Ok(f())
}

fn flush_query_deallocations() {
    if ThreadTracker::mem_stat().is_some() && !LimitMemGuard::is_unlimited() {
        let _ = MemStatBuffer::flush_current::<false>(0);
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct RangeCacheKey {
    storage_id: Arc<str>,
    path: Arc<str>,
    start: u64,
    end: u64,
}

struct CachedChunk {
    backend_info: Weak<AccessorInfo>,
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

    fn get(
        &mut self,
        key: &RangeCacheKey,
        caller_backend: &Arc<AccessorInfo>,
    ) -> (Option<Bytes>, usize) {
        let Some(matches) = self.entries.get(key).map(|entry| {
            entry
                .backend_info
                .upgrade()
                .filter(|live| Arc::ptr_eq(live, caller_backend))
                .map(|_| entry.bytes.clone())
        }) else {
            return (None, 0);
        };
        let mut freed = 0usize;
        if matches.is_none()
            && let Some(stale) = self.entries.pop(key)
        {
            freed = stale.bytes.len();
            self.resident_bytes = self.resident_bytes.saturating_sub(freed);
        }
        (matches, freed)
    }

    fn insert(
        &mut self,
        key: RangeCacheKey,
        backend_info: &Arc<AccessorInfo>,
        value: Bytes,
    ) -> isize {
        let len = value.len();
        if len == 0 || len > self.cap_bytes || len > MAX_SINGLE_ENTRY_BYTES {
            return 0;
        }
        let before = self.resident_bytes;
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
            backend_info: Arc::downgrade(backend_info),
            bytes: value,
        });
        self.resident_bytes as isize - before as isize
    }

    fn evict_paths(&mut self, storage_id: &str, paths: &HashSet<&str>) -> usize {
        let before = self.resident_bytes;
        let doomed: Vec<RangeCacheKey> = self
            .entries
            .iter()
            .filter(|(k, _)| k.storage_id.as_ref() == storage_id && paths.contains(k.path.as_ref()))
            .map(|(k, _)| k.clone())
            .collect();
        for key in doomed {
            if let Some(removed) = self.entries.pop(&key) {
                self.resident_bytes = self.resident_bytes.saturating_sub(removed.bytes.len());
            }
        }
        before.saturating_sub(self.resident_bytes)
    }

    fn set_cap(&mut self, cap_bytes: usize) -> usize {
        let before = self.resident_bytes;
        self.cap_bytes = cap_bytes;
        if cap_bytes == 0 {
            self.entries.clear();
            self.resident_bytes = 0;
        } else {
            while self.resident_bytes > self.cap_bytes {
                let Some((_, evicted)) = self.entries.pop_lru() else {
                    self.resident_bytes = 0;
                    break;
                };
                self.resident_bytes = self.resident_bytes.saturating_sub(evicted.bytes.len());
            }
        }
        before.saturating_sub(self.resident_bytes)
    }

    fn pop_one_lru_entry(&mut self) -> Option<(RangeCacheKey, CachedChunk, usize)> {
        let (k, v) = self.entries.pop_lru()?;
        let len = v.bytes.len();
        self.resident_bytes = self.resident_bytes.saturating_sub(len);
        Some((k, v, len))
    }

    fn clear_if_pressured(&mut self) -> usize {
        let before = self.resident_bytes;
        for _ in 0..4 {
            let Some((_, evicted)) = self.entries.pop_lru() else {
                self.resident_bytes = 0;
                break;
            };
            self.resident_bytes = self.resident_bytes.saturating_sub(evicted.bytes.len());
        }
        before.saturating_sub(self.resident_bytes)
    }
}

struct ChunkCacheLimits {
    pool_cap: usize,
    column_data_cap: usize,
    table_data_enabled: bool,
}

impl ChunkCacheLimits {
    fn effective_cap(&self) -> usize {
        if self.table_data_enabled {
            self.pool_cap.min(self.column_data_cap)
        } else {
            0
        }
    }
}

pub struct StorageChunkCache {
    shards: [Mutex<ShardState>; NUM_SHARDS],
    total_resident: AtomicUsize,
    total_cap: AtomicUsize,
    limits: Mutex<ChunkCacheLimits>,
    default_pool_cap: usize,
    default_column_data_cap: usize,
    default_table_data_enabled: bool,
    whole_file_flight: SingleFlight<Bytes>,
    units_flight: SingleFlight<MergeIOReadResult>,
}

impl StorageChunkCache {
    pub fn default_capacity_for(max_server_memory_usage: u64) -> usize {
        if max_server_memory_usage > 0 {
            ((max_server_memory_usage / 12) as usize).min(MAX_CACHE_CAP_BYTES)
        } else {
            default_capacity_bytes()
        }
    }

    fn per_shard_cap(total_cap_bytes: usize) -> usize {
        if total_cap_bytes == 0 {
            0
        } else {
            (total_cap_bytes / NUM_SHARDS).max(1)
        }
    }

    pub fn with_capacity(total_cap_bytes: usize) -> Self {
        Self::with_limits(total_cap_bytes, usize::MAX, true)
    }

    pub fn with_limits(
        pool_cap_bytes: usize,
        column_data_cap_bytes: usize,
        table_data_enabled: bool,
    ) -> Self {
        let initial = ChunkCacheLimits {
            pool_cap: pool_cap_bytes,
            column_data_cap: column_data_cap_bytes,
            table_data_enabled,
        };
        let effective = initial.effective_cap();
        let per_shard = Self::per_shard_cap(effective);
        Self {
            shards: std::array::from_fn(|_| Mutex::new(ShardState::new(per_shard))),
            total_resident: AtomicUsize::new(0),
            total_cap: AtomicUsize::new(effective),
            limits: Mutex::new(initial),
            default_pool_cap: pool_cap_bytes,
            default_column_data_cap: column_data_cap_bytes,
            default_table_data_enabled: table_data_enabled,
            whole_file_flight: SingleFlight::default(),
            units_flight: SingleFlight::default(),
        }
    }

    pub fn global() -> &'static Arc<Self> {
        static GLOBAL: LazyLock<Arc<StorageChunkCache>> =
            LazyLock::new(|| Arc::new(StorageChunkCache::with_capacity(default_capacity_bytes())));
        &GLOBAL
    }

    /// Returns the `StorageChunkCache` managed by the process [`CacheManager`] when initialized
    /// (honoring `set_cache_capacity` and `shrink_for_pressure`), falling back to [`Self::global`]
    /// in isolated tests without a global [`CacheManager`].
    pub fn active() -> Arc<Self> {
        GlobalInstance::try_get::<Arc<CacheManager>>()
            .map(|m| m.chunk_cache())
            .unwrap_or_else(|| Self::global().clone())
    }

    #[inline]
    pub fn is_enabled(&self) -> bool {
        self.total_cap.load(Ordering::Relaxed) > 0
    }

    #[inline]
    pub fn capacity_bytes(&self) -> usize {
        self.total_cap.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn resident_bytes(&self) -> usize {
        self.total_resident.load(Ordering::Relaxed)
    }

    fn apply_resident_delta(&self, delta: isize) {
        if delta > 0 {
            self.total_resident
                .fetch_add(delta as usize, Ordering::Relaxed);
        } else if delta < 0 {
            self.total_resident
                .fetch_sub((-delta) as usize, Ordering::Relaxed);
        }
    }

    fn update_limits(&self, mutate: impl FnOnce(&mut ChunkCacheLimits)) {
        let _unlimited = LimitMemGuard::enter_unlimited();
        // Hold `self.limits` across both `total_cap` publication and per-shard resizing so
        // concurrent resize calls cannot interleave and leave shard capacities larger than the
        // latest effective limit (`self.limits` is never acquired while holding a shard lock).
        let mut limits = self.limits.lock();
        mutate(&mut limits);
        let effective = limits.effective_cap();
        self.total_cap.store(effective, Ordering::Relaxed);
        let per_shard = Self::per_shard_cap(effective);
        let mut freed_total = 0usize;
        for shard in &self.shards {
            freed_total += shard.lock().set_cap(per_shard);
        }
        if freed_total > 0 {
            self.apply_resident_delta(-(freed_total as isize));
        }
    }

    /// Resizes or disables (`0`) the pool-level capacity constraint, immediately evicting excess
    /// or all entries while preserving independent kind constraints.
    pub fn set_capacity(&self, pool_cap_bytes: usize) {
        self.set_pool_capacity(pool_cap_bytes);
    }

    pub fn set_pool_capacity(&self, pool_cap_bytes: usize) {
        self.update_limits(|l| l.pool_cap = pool_cap_bytes);
    }

    pub fn set_column_data_capacity(&self, cap_bytes: usize) {
        self.update_limits(|l| l.column_data_cap = cap_bytes);
    }

    pub fn restore_default_column_data_capacity(&self) {
        let default_cap = self.default_column_data_cap;
        self.update_limits(|l| l.column_data_cap = default_cap);
    }

    pub fn set_table_data_enabled(&self, enabled: bool) {
        self.update_limits(|l| l.table_data_enabled = enabled);
    }

    pub fn restore_default_table_data_enabled(&self) {
        let default_enabled = self.default_table_data_enabled;
        self.update_limits(|l| l.table_data_enabled = default_enabled);
    }

    /// Restores all pool and kind constraints configured at construction.
    pub fn restore_default_capacity(&self) {
        let pool_cap = self.default_pool_cap;
        let col_cap = self.default_column_data_cap;
        let tbl_enabled = self.default_table_data_enabled;
        self.update_limits(|l| {
            l.pool_cap = pool_cap;
            l.column_data_cap = col_cap;
            l.table_data_enabled = tbl_enabled;
        });
    }

    /// Evicts unpinned compressed chunks under server memory pressure until `relieved()` is true.
    ///
    /// Invoked from [`CacheManager::shrink_for_pressure`] on an allocating thread that may hold
    /// any lock: never blocks (`try_lock`), never allocates, never logs, and drops victims only
    /// after releasing the shard lock.
    pub fn shrink_for_pressure(&self, relieved: &dyn Fn() -> bool) -> ShrinkReport {
        if self.total_resident.load(Ordering::Relaxed) == 0 {
            return ShrinkReport::default();
        }
        let mut report = ShrinkReport::default();
        loop {
            let mut evicted_in_round = 0usize;
            for shard in &self.shards {
                if relieved() {
                    return report;
                }
                let victim = {
                    let Some(mut guard) = shard.try_lock() else {
                        continue;
                    };
                    guard.pop_one_lru_entry()
                };
                if let Some((key, chunk, freed)) = victim {
                    self.apply_resident_delta(-(freed as isize));
                    report.freed += freed;
                    report.evicted += 1;
                    evicted_in_round += 1;
                    drop(chunk);
                    drop(key);
                }
            }
            if evicted_in_round > 0 {
                report.batches += 1;
            } else {
                break;
            }
        }
        report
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

    fn can_admit_len(&self, len: usize) -> bool {
        let total_cap = self.capacity_bytes();
        total_cap > 0
            && len > 0
            && len <= MAX_SINGLE_ENTRY_BYTES
            && len <= Self::per_shard_cap(total_cap)
            && Self::has_memory_headroom()
    }

    fn backend_identity(op: &Operator) -> (Arc<AccessorInfo>, Arc<str>) {
        // `AccessDyn::info()` delegates through every `LayeredAccess` (such as per-query
        // `StorageMetricsLayer`) directly to the leaf storage backend's `Arc<AccessorInfo>`.
        // Keying on that leaf `Arc` pointer shares cached chunks across per-query layered
        // `Operator` wrappers of the same cached backend while isolating distinct backends
        // (e.g. different S3 endpoints or credentials sharing the same bucket and root).
        let backend_info = op.clone().into_inner().info();
        let backend_addr = Arc::as_ptr(&backend_info) as usize;
        let raw_root = backend_info.root();
        let root = raw_root.trim_matches('/');
        let formatted = if root.is_empty() {
            format!(
                "{}@{backend_addr:x}://{}/",
                backend_info.scheme(),
                backend_info.name()
            )
        } else {
            format!(
                "{}@{backend_addr:x}://{}/{root}/",
                backend_info.scheme(),
                backend_info.name()
            )
        };
        (backend_info, Arc::from(formatted))
    }

    pub fn storage_id(op: &Operator) -> Arc<str> {
        Self::backend_identity(op).1
    }

    pub fn is_cacheable_operator(op: &Operator) -> bool {
        op.info().scheme() != opendal::Scheme::Memory.into_static()
    }

    fn get_exact_key(
        &self,
        backend_info: &Arc<AccessorInfo>,
        storage_id: &Arc<str>,
        path: &Arc<str>,
        start: u64,
        end: u64,
    ) -> Option<Bytes> {
        if !self.is_enabled() {
            return None;
        }
        let key = RangeCacheKey {
            storage_id: storage_id.clone(),
            path: path.clone(),
            start,
            end,
        };
        let idx = Self::shard_index(&key);
        let (hit, freed) = self.shards[idx].lock().get(&key, backend_info);
        if freed > 0 {
            self.apply_resident_delta(-(freed as isize));
        }
        hit
    }

    fn get_range(
        &self,
        backend_info: &Arc<AccessorInfo>,
        storage_id: &Arc<str>,
        path: &Arc<str>,
        range: Range<u64>,
    ) -> Option<Bytes> {
        if let Some(hit) =
            self.get_exact_key(backend_info, storage_id, path, range.start, range.end)
        {
            Profile::record_usize_profile(ProfileStatisticsName::ScanBytesFromDataCache, hit.len());
            return Some(hit);
        }
        // Serve sub-ranges out of a previously cached small whole-object entry (`<= 256 KiB`)
        // zero-copy without issuing a second storage GET.
        if range.end <= SMALL_OBJECT_INLINE_BYTES
            && let Some(whole) =
                self.get_exact_key(backend_info, storage_id, path, 0, WHOLE_OBJECT_END_SENTINEL)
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
        backend_info: &Arc<AccessorInfo>,
        storage_id: &Arc<str>,
        path: &Arc<str>,
        start: u64,
        end: u64,
        bytes: Bytes,
    ) {
        if !self.is_enabled() {
            return;
        }
        // Long key strings (>= 512-byte allocator threshold) are re-allocated under the global
        // cache tracking scope so cached keys never retain a finished query's `MemStat`.
        let key_storage_id = if storage_id.len() >= 256 {
            Arc::from(storage_id.as_ref())
        } else {
            storage_id.clone()
        };
        let key_path = if path.len() >= 256 {
            Arc::from(path.as_ref())
        } else {
            path.clone()
        };
        let key = RangeCacheKey {
            storage_id: key_storage_id,
            path: key_path,
            start,
            end,
        };
        let idx = Self::shard_index(&key);
        let delta = {
            let mut shard = self.shards[idx].lock();
            if !Self::has_memory_headroom() {
                -(shard.clear_if_pressured() as isize)
            } else {
                shard.insert(key, backend_info, bytes)
            }
        };
        self.apply_resident_delta(delta);
    }

    /// Evicts any cached ranges belonging to `paths` under `op`.
    ///
    /// Runs outside the caller's query memory limit so post-delete/vacuum invalidation never
    /// panics or leaves deleted bytes readable in RAM when a query is at its memory cap.
    pub fn evict_objects(&self, op: &Operator, paths: &[String]) {
        if paths.is_empty()
            || self.total_resident.load(Ordering::Relaxed) == 0
            || !Self::is_cacheable_operator(op)
        {
            return;
        }
        let _unlimited = LimitMemGuard::enter_unlimited();
        let storage_id = Self::storage_id(op);
        let normalized: HashSet<&str> = paths.iter().map(|p| p.trim_start_matches('/')).collect();
        let mut freed_total = 0usize;
        for shard in &self.shards {
            freed_total += shard.lock().evict_paths(storage_id.as_ref(), &normalized);
        }
        if freed_total > 0 {
            self.apply_resident_delta(-(freed_total as isize));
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
        if !fill.reads() || !self.is_enabled() || !Self::is_cacheable_operator(op) {
            let buf = op.read_with(normalized).range(0..file_size).await?;
            return Ok(buf.to_bytes());
        }

        let (backend_info, storage_id) = Self::backend_identity(op);
        let path_arc: Arc<str> = Arc::from(normalized);
        if let Some(hit) = self.get_exact_key(
            &backend_info,
            &storage_id,
            &path_arc,
            0,
            WHOLE_OBJECT_END_SENTINEL,
        ) && hit.len() as u64 == file_size
        {
            Profile::record_usize_profile(ProfileStatisticsName::ScanBytesFromDataCache, hit.len());
            return Ok(hit);
        }

        let flight_key = format!("{storage_id}{normalized}:whole:{file_size}");
        self.whole_file_flight
            .run(&flight_key, async {
                if let Some(hit) = self.get_exact_key(
                    &backend_info,
                    &storage_id,
                    &path_arc,
                    0,
                    WHOLE_OBJECT_END_SENTINEL,
                ) && hit.len() as u64 == file_size
                {
                    Profile::record_usize_profile(
                        ProfileStatisticsName::ScanBytesFromDataCache,
                        hit.len(),
                    );
                    return Ok(hit);
                }
                let buf = op.read_with(normalized).range(0..file_size).await?;
                let raw = buf.to_bytes();
                if fill.writes() && self.can_admit_len(raw.len()) {
                    let cached = with_global_cache_mem_stat(|| {
                        let copy = Bytes::copy_from_slice(&raw);
                        self.put_exact_key(
                            &backend_info,
                            &storage_id,
                            &path_arc,
                            0,
                            WHOLE_OBJECT_END_SENTINEL,
                            copy.clone(),
                        );
                        copy
                    })?;
                    drop(raw);
                    flush_query_deallocations();
                    return Ok(cached);
                }
                Ok(raw)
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
        if !fill.reads() || !self.is_enabled() || !Self::is_cacheable_operator(op) {
            let effective = io_settings.with_bounded_fast_span(units);
            let fetched =
                MergeIOReader::merge_io_read(&effective, op.clone(), normalized, units).await?;
            return Ok(UnitsRead {
                cached: HashMap::new(),
                fetched,
            });
        }

        let (backend_info, storage_id) = Self::backend_identity(op);
        let path_arc: Arc<str> = Arc::from(normalized);

        let mut cached = HashMap::with_capacity(units.len());
        let mut misses = Vec::new();

        // Check whole-file entry once up front before per-column shard lookups when all ranges fit
        // within `SMALL_OBJECT_INLINE_BYTES`.
        let whole_opt = units
            .iter()
            .all(|(_, r)| r.end <= SMALL_OBJECT_INLINE_BYTES)
            .then(|| {
                self.get_exact_key(
                    &backend_info,
                    &storage_id,
                    &path_arc,
                    0,
                    WHOLE_OBJECT_END_SENTINEL,
                )
            })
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
            } else if let Some(hit) =
                self.get_range(&backend_info, &storage_id, &path_arc, range.clone())
            {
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
                let effective_settings = io_settings.with_bounded_fast_span(&misses);
                let raw_fetched = MergeIOReader::merge_io_read(
                    &effective_settings,
                    op.clone(),
                    normalized,
                    &misses,
                )
                .await?;
                let write_cache = fill.writes() && self.is_enabled();
                let mut any_admitted = false;
                let mut all_whole_chunks = true;
                for (id, _) in &misses {
                    let (chunk_idx, chunk_range) =
                        raw_fetched.columns_chunk_offsets.get(id).ok_or_else(|| {
                            ErrorCode::Internal(format!(
                                "storage range unit {id} of {normalized} was not read"
                            ))
                        })?;
                    let chunk = raw_fetched.owner_memory.get_chunk(*chunk_idx, normalized)?;
                    if chunk_range.start != 0 || chunk_range.end != chunk.len() {
                        all_whole_chunks = false;
                    }
                    if write_cache && self.can_admit_len(chunk_range.len()) {
                        any_admitted = true;
                    }
                }
                if !any_admitted && all_whole_chunks {
                    return Ok(raw_fetched);
                }

                let mut detached_chunks = Vec::with_capacity(misses.len());
                let mut detached_offsets = HashMap::with_capacity(misses.len());
                for (unit_idx, (id, range)) in misses.iter().enumerate() {
                    let (chunk_idx, chunk_range) =
                        raw_fetched.columns_chunk_offsets.get(id).ok_or_else(|| {
                            ErrorCode::Internal(format!(
                                "storage range unit {id} of {normalized} was not read"
                            ))
                        })?;
                    let chunk = raw_fetched.owner_memory.get_chunk(*chunk_idx, normalized)?;
                    let unit_len = chunk_range.len();
                    let buf = if write_cache && self.can_admit_len(unit_len) {
                        let slice_bytes = chunk.slice(chunk_range.clone()).to_bytes();
                        let owned = with_global_cache_mem_stat(|| {
                            let copy = Bytes::copy_from_slice(&slice_bytes);
                            self.put_exact_key(
                                &backend_info,
                                &storage_id,
                                &path_arc,
                                range.start,
                                range.end,
                                copy.clone(),
                            );
                            copy
                        })?;
                        Buffer::from(owned)
                    } else if chunk_range.start == 0 && chunk_range.end == chunk.len() {
                        chunk.clone()
                    } else {
                        let slice_bytes = chunk.slice(chunk_range.clone()).to_bytes();
                        Buffer::from(Bytes::copy_from_slice(&slice_bytes))
                    };
                    detached_chunks.push((unit_idx, buf));
                    detached_offsets.insert(*id, (unit_idx, 0..unit_len));
                }
                drop(raw_fetched);
                if any_admitted {
                    flush_query_deallocations();
                }
                Ok(MergeIOReadResult::create(
                    OwnerMemory::create(detached_chunks),
                    detached_offsets,
                    location.to_string(),
                ))
            })
            .await?;

        Ok(UnitsRead { cached, fetched })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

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
        let (backend_info, storage_id) = StorageChunkCache::backend_identity(&op);
        let path: Arc<str> = Arc::from("tbl/data/part0.parquet");

        for i in 0..80u64 {
            cache.put_exact_key(
                &backend_info,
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
    async fn test_per_query_layered_operators_share_cache_while_distinct_backends_isolate() {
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

        // Simulate a distinct storage backend instance configured with the exact same root/name
        // (e.g. a second S3 endpoint sharing bucket + root).
        let other_layer = CountingLayer::default();
        let other_reads = other_layer.reads.clone();
        let distinct_backend_op = Operator::new(Fs::default().root(dir.path().to_str().unwrap()))
            .unwrap()
            .layer(other_layer)
            .finish();

        let cache = StorageChunkCache::with_capacity(16 * 1024 * 1024);
        let settings = ReadSettings {
            max_gap_size: 1024,
            max_range_size: 4096,
            parquet_fast_read_bytes: 4096,
        };

        let first = cache
            .read_units(
                &op_q1,
                "block.parquet",
                &[(1, 128..384), (2, 1024..1280)],
                CacheFill::ReadWrite,
                &settings,
            )
            .await
            .unwrap();
        assert_eq!(first.unit(1).unwrap().as_ref(), &payload[128..384]);
        assert_eq!(first.unit(2).unwrap().as_ref(), &payload[1024..1280]);
        // Cold merged response must detach individual unit buffers rather than retaining the
        // intervening 640-byte skipped gap `[384..1024)`.
        let retained_bytes: usize = first
            .fetched
            .owner_memory
            .chunks
            .values()
            .map(|b| b.len())
            .sum();
        assert_eq!(retained_bytes, 512);
        assert_eq!(q1_reads.load(Ordering::SeqCst), 1);

        let second = cache
            .read_units(
                &op_q2,
                "block.parquet",
                &[(1, 128..384), (2, 1024..1280)],
                CacheFill::ReadWrite,
                &settings,
            )
            .await
            .unwrap();
        assert_eq!(second.cached.len(), 2);
        assert_eq!(second.unit(1).unwrap().as_ref(), &payload[128..384]);
        assert_eq!(q2_reads.load(Ordering::SeqCst), 0);

        let isolated = cache
            .read_units(
                &distinct_backend_op,
                "block.parquet",
                &[(1, 128..384)],
                CacheFill::ReadWrite,
                &settings,
            )
            .await
            .unwrap();
        assert!(isolated.cached.is_empty());
        assert_eq!(other_reads.load(Ordering::SeqCst), 1);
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
            handles.push(databend_common_base::runtime::spawn(async move {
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

    #[tokio::test]
    async fn test_partial_cache_hit_does_not_amplify_cold_miss_span() {
        let dir = tempfile::tempdir().unwrap();
        let file_len = 1024 * 1024;
        let payload: Vec<u8> = (0..file_len).map(|i| (i % 251) as u8).collect();
        std::fs::write(dir.path().join("wide.parquet"), &payload).unwrap();

        let counting = CountingLayer::default();
        let reads = counting.reads.clone();
        let op = Operator::new(Fs::default().root(dir.path().to_str().unwrap()))
            .unwrap()
            .layer(counting)
            .finish();

        let cache = StorageChunkCache::with_capacity(16 * 1024 * 1024);
        let settings = ReadSettings {
            max_gap_size: 256 * 1024,
            max_range_size: 8 * 1024 * 1024,
            parquet_fast_read_bytes: 1024 * 1024,
        };

        // Warm a 300 KiB middle column `[200 KiB .. 500 KiB)`.
        let mid_range = (200 * 1024)..(500 * 1024);
        let _ = cache
            .read_units(
                &op,
                "wide.parquet",
                &[(1, mid_range.clone())],
                CacheFill::ReadWrite,
                &settings,
            )
            .await
            .unwrap();
        assert_eq!(reads.load(Ordering::SeqCst), 1);

        // Request the warm middle column alongside two tiny cold outer columns `0..64` and
        // `900 KiB..900 KiB + 64`: fast-span planning must run after removing the warm hit,
        // issuing two 64-byte reads instead of one amplified 900 KiB span read.
        let tail_start = 900 * 1024;
        let out = cache
            .read_units(
                &op,
                "wide.parquet",
                &[
                    (0, 0..64),
                    (1, mid_range.clone()),
                    (2, tail_start..(tail_start + 64)),
                ],
                CacheFill::ReadWrite,
                &settings,
            )
            .await
            .unwrap();
        assert_eq!(out.cached.len(), 1);
        assert_eq!(out.unit(0).unwrap().as_ref(), &payload[0..64]);
        assert_eq!(
            out.unit(1).unwrap().as_ref(),
            &payload[mid_range.start as usize..mid_range.end as usize]
        );
        assert_eq!(
            out.unit(2).unwrap().as_ref(),
            &payload[tail_start as usize..(tail_start + 64) as usize]
        );
        assert_eq!(reads.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn test_concurrent_limit_resizes_keep_shard_caps_consistent() {
        let large = 1024 * 1024 * 1024; // 1 GiB
        let small = 16 * 1024 * 1024; // 16 MiB
        let cache = Arc::new(StorageChunkCache::with_limits(large, large, true));
        let barrier = Arc::new(std::sync::Barrier::new(4));

        std::thread::scope(|s| {
            for worker in 0..4usize {
                let cache = cache.clone();
                let barrier = barrier.clone();
                s.spawn(move || {
                    barrier.wait();
                    for step in 0..128usize {
                        let cap = if (worker + step) % 2 == 0 {
                            large
                        } else {
                            small
                        };
                        if worker % 2 == 0 {
                            cache.set_pool_capacity(cap);
                        } else {
                            cache.set_column_data_capacity(cap);
                        }
                    }
                });
            }
        });

        let expected_per_shard = StorageChunkCache::per_shard_cap(cache.capacity_bytes());
        for shard in &cache.shards {
            assert_eq!(shard.lock().cap_bytes, expected_per_shard);
        }

        // Force a final shrink to `small` and verify shard caps match `per_shard_cap(small)`.
        cache.set_pool_capacity(small);
        assert_eq!(cache.capacity_bytes(), small);
        let small_per_shard = StorageChunkCache::per_shard_cap(small);
        for shard in &cache.shards {
            assert_eq!(shard.lock().cap_bytes, small_per_shard);
        }
    }
}
