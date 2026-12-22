// Copyright 2026 Datafuse Labs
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

//! Real allocator -> memory manager -> shared store -> tracked deallocation. Separate binary
//! because the allocator, memory limits and reclaim handler are process-global.

use std::alloc::GlobalAlloc;
use std::alloc::Layout;
use std::cell::Cell;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::time::Duration;

use databend_common_base::mem_allocator::TrackingGlobalAllocator;
use databend_common_base::runtime::GLOBAL_MEM_STAT;
use databend_common_base::runtime::GLOBAL_QUERIES_MANAGER;
use databend_common_base::runtime::GlobalStatBuffer;
use databend_common_base::runtime::LimitMemGuard;
use databend_common_base::runtime::MemStat;
use databend_common_base::runtime::MemStatBuffer;
use databend_common_base::runtime::Thread;
use databend_common_base::runtime::ThreadTracker;
use databend_storages_common_cache::CacheKind;
use databend_storages_common_cache::CachedItem;
use databend_storages_common_cache::MemCache;
use databend_storages_common_cache::PoolCaps;
use databend_storages_common_cache::backend::KindStore;
use databend_storages_common_cache::kinds::column;
use databend_storages_common_cache::kinds::table;
use databend_storages_common_cache::shared::SharedStore;

thread_local! {
    // Enabled only around memory-manager operations; count allocations and unguarded ones.
    static CHECK_GUARD: Cell<(bool, usize, usize)> = const { Cell::new((false, 0, 0)) };
}

fn check_guard() {
    let _ = CHECK_GUARD.try_with(|c| {
        let (active, allocations, unguarded) = c.get();
        if active {
            c.set((
                true,
                allocations + 1,
                unguarded + usize::from(!LimitMemGuard::is_unlimited()),
            ));
        }
    });
}

struct CheckedAllocator;
static TRACKING: TrackingGlobalAllocator = TrackingGlobalAllocator::create();

unsafe impl GlobalAlloc for CheckedAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        check_guard();
        unsafe { TRACKING.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        check_guard();
        unsafe { TRACKING.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        check_guard();
        unsafe { TRACKING.realloc(ptr, layout, size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { TRACKING.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: CheckedAllocator = CheckedAllocator;

fn assert_guarded_allocations(f: impl FnOnce()) {
    CHECK_GUARD.with(|c| c.set((true, 0, 0)));
    f();
    let (_, allocations, unguarded) = CHECK_GUARD.with(|c| c.replace((false, 0, 0)));
    assert!(
        allocations > 0,
        "the operation did not exercise an allocation"
    );
    assert_eq!(
        unguarded, 0,
        "memory-manager allocation could reenter reclaim"
    );
}

struct Blob(Vec<u8>);

impl CachedItem for Blob {
    fn mem_bytes(&self) -> usize {
        self.0.capacity()
    }
}

fn flush() {
    let _guard = LimitMemGuard::enter_unlimited();
    MemStatBuffer::current().flush::<false>(0).unwrap();
    GlobalStatBuffer::current().flush::<false>(0).unwrap();
}

/// Simulate other live memory rather than physically allocating the minimum 256 MiB limit.
/// The cache buffers, requesting allocation and their allocation metadata are all real.
struct Pressure {
    bytes: i64,
    limit: usize,
}

impl Pressure {
    fn new() -> Self {
        flush();
        let bytes = 256 << 20;
        let limit = GLOBAL_MEM_STAT.get_memory_usage() + bytes as usize;
        GLOBAL_MEM_STAT.set_limit(limit as i64, false);
        let _guard = LimitMemGuard::enter_unlimited();
        GLOBAL_MEM_STAT.record_memory::<false>(bytes, 0).unwrap();
        Self { bytes, limit }
    }
}

impl Drop for Pressure {
    fn drop(&mut self) {
        let _guard = LimitMemGuard::enter_unlimited();
        GLOBAL_MEM_STAT.set_limit(0, false);
        GLOBAL_MEM_STAT.rollback(self.bytes);
    }
}

fn exercise() {
    ThreadTracker::init();
    let store = Arc::new(SharedStore::new(
        PoolCaps {
            meta: 8 << 20,
            index: 0,
            data: 8 << 20,
        },
        [],
        1,
    ));
    let cache = MemCache::new(store.clone(), CacheKind::of::<table::Snapshot>());
    let data_cache = MemCache::new(store.clone(), CacheKind::of::<column::Data>());
    let calls = Arc::new(AtomicUsize::new(0));
    let kills = Arc::new(AtomicUsize::new(0));
    GLOBAL_QUERIES_MANAGER.set_gc_handle({
        let kills = kills.clone();
        move |_, _| {
            kills.fetch_add(1, Ordering::Relaxed);
            true
        }
    });
    GLOBAL_QUERIES_MANAGER.set_reclaim_handle({
        let (store, calls) = (store.clone(), calls.clone());
        move |relieved| {
            assert!(LimitMemGuard::is_unlimited());
            calls.fetch_add(1, Ordering::Relaxed);
            store.shrink_for_pressure(relieved).freed
        }
    });

    // Both operations really allocate in the manager: resource registration, then the first
    // insertion in killed_resources during cleanup. Neither may recursively start reclaim.
    let tag = "guarded-memory-manager".to_string();
    let stat = MemStat::create(tag.clone());
    assert_guarded_allocations(|| {
        GLOBAL_QUERIES_MANAGER.request_exceeded_memory(&stat, Some(&tag))
    });
    assert_guarded_allocations(|| GLOBAL_QUERIES_MANAGER.drop_memory_stat(Some(&tag)));
    drop(stat);

    // Allocate the queue's reusable slots outside a query. Only the payload allocation
    // below should retain the finished loader's MemStat.
    cache.put("tracked", Blob(Vec::new()));
    assert!(cache.evict("tracked"));
    for queried in [true, false] {
        let owner = MemStat::create("finished-cache-loader".to_string());
        let mut payload = ThreadTracker::new_tracking_payload();
        payload.mem_stat = Some(owner.clone());
        {
            let tracking = ThreadTracker::tracking(payload);
            assert!(cache.put("tracked", Blob(vec![0; 1 << 20])).is_charged());
            tracking.flush().unwrap();
        }
        flush();
        // No Weak: allocator metadata requires MemStat to have no weak references. After
        // dropping this handle, only allocations retained by the cache own the finished stat.
        // The count is exactly 2 because the 1 MiB buffer is the only allocation above the
        // tracker's 512-byte threshold made under `owner`: the queue's slot was allocated
        // above, and `Charged<Blob>` and the key are smaller. A change to either moves it.
        assert_eq!(
            Arc::strong_count(&owner),
            2,
            "only the cached buffer should retain the stat"
        );
        drop(owner);

        let requester = MemStat::create("requesting-query".to_string());
        let mut payload = ThreadTracker::new_tracking_payload();
        if queried {
            payload.mem_stat = Some(requester);
        }
        let before = calls.load(Ordering::Relaxed);
        let pressure = Pressure::new();
        {
            let tracking = ThreadTracker::tracking(payload);
            let allocation = vec![0u8; 512 << 10];
            // This flush crosses the global limit. Reclaim must free tracked cache memory,
            // including its last MemStat references, then observe the buffered frees.
            tracking.flush().unwrap();
            assert_eq!(calls.load(Ordering::Relaxed), before + 1);
            assert_eq!(
                store
                    .kind_stats(CacheKind::of::<table::Snapshot>())
                    .resident,
                0
            );
            assert!(GLOBAL_MEM_STAT.get_memory_usage() <= pressure.limit);
            std::hint::black_box(&allocation);
        }
        drop(pressure);
        flush();
    }
    assert_eq!(kills.load(Ordering::Relaxed), 0);
    assert_eq!(store.reclaim_stats().unwrap().freed_bytes, 2 << 20);

    // Soft target reclaim (used by operator spill checks) must free only enough tracked cache
    // memory to drop below `target` (evicting `Pool::Data` first, stopping before `Pool::Meta`),
    // flush buffered deallocations, and keep remaining entries.
    assert!(
        data_cache
            .put("spill-data", Blob(vec![0; 1 << 20]))
            .is_charged()
    );
    assert!(cache.put("spill-meta", Blob(vec![0; 1 << 20])).is_charged());
    flush();
    let target = GLOBAL_MEM_STAT.get_memory_usage() - (512 << 10);
    CHECK_GUARD.with(|c| c.set((true, 0, 0)));
    let after = GLOBAL_MEM_STAT.reclaim_to_target(target);
    let (_, _, unguarded) = CHECK_GUARD.with(|c| c.replace((false, 0, 0)));
    assert_eq!(unguarded, 0, "target reclaim ran unguarded allocation");
    assert!(after < target, "after={after}, target={target}");
    assert_eq!(
        store.kind_stats(CacheKind::of::<column::Data>()).resident,
        0
    );
    assert_eq!(
        store
            .kind_stats(CacheKind::of::<table::Snapshot>())
            .resident,
        1 << 20
    );

    // Drain remaining cache entry, then verify repeated target checks on an empty store do not
    // inflate `reclaim_stats().count`.
    GLOBAL_MEM_STAT.reclaim_to_target(1);
    assert_eq!(
        store
            .kind_stats(CacheKind::of::<table::Snapshot>())
            .resident,
        0
    );
    let stats_before_empty = store.reclaim_stats().unwrap();
    assert_eq!(stats_before_empty.freed_bytes, 4 << 20);
    GLOBAL_MEM_STAT.reclaim_to_target(1);
    assert_eq!(
        store.reclaim_stats().unwrap().count,
        stats_before_empty.count
    );

    // Reclaiming unrelated cache memory must not consume pending positive allocations of a
    // hard-limited query under `LimitMemGuard::enter_unlimited()`: `tracking.flush()` must still
    // observe and report the hard query limit violation.
    assert!(
        data_cache
            .put("unrelated-cache", Blob(vec![0; 2 << 20]))
            .is_charged()
    );
    flush();
    let hard_query = MemStat::create("hard-limited-query".to_string());
    hard_query.set_limit(256 << 20, false);
    {
        let _guard = LimitMemGuard::enter_unlimited();
        hard_query.record_memory::<false>(255 << 20, 0).unwrap();
    }
    let mut payload = ThreadTracker::new_tracking_payload();
    payload.mem_stat = Some(hard_query.clone());
    {
        let tracking = ThreadTracker::tracking(payload);
        // +2 MiB (< 4 MiB TLS buffer threshold) stays buffered in `MemStatBuffer`.
        let pending_alloc = vec![0u8; 2 << 20];
        let spill_target = GLOBAL_MEM_STAT.get_memory_usage() + (1 << 20);
        let after = GLOBAL_MEM_STAT.reclaim_to_target(spill_target);
        assert!(after < spill_target, "after={after}, target={spill_target}");
        assert_eq!(
            store.kind_stats(CacheKind::of::<column::Data>()).resident,
            0
        );
        assert!(
            tracking.flush().is_err(),
            "hard query limit violation was swallowed by cache reclaim flush"
        );
        std::hint::black_box(&pending_alloc);
    }
    {
        let _guard = LimitMemGuard::enter_unlimited();
        hard_query.set_limit(0, false);
        hard_query.rollback(255 << 20);
    }
    drop(hard_query);
    flush();

    // Re-entrant accounting regression: when flushing cache deallocations drops the last
    // `Arc<MemStat>` of finished queries (`MemStat::drop` -> `drop_memory_stat` growing
    // `killed_resources` on the global allocator), `reclaim_to_target` / `restore_positive_current`
    // must drain all re-entrant buffer work before reinstalling parked positive query bytes so
    // `GLOBAL_MEM_STAT` never permanently undercounts.
    // Warm `resources`, `groups`, and `killed_resources` capacity for a >512-byte tag so all
    // internal HashMap buckets are pre-allocated and exact round-trip drift is 0 bytes.
    GLOBAL_QUERIES_MANAGER.set_reclaim_handle(|_| 0);
    {
        let warm_tag = format!("finished-cache-owner-warm-{}", "x".repeat(700));
        let warm_stat = MemStat::create(warm_tag.clone());
        GLOBAL_QUERIES_MANAGER.request_exceeded_memory(&warm_stat, Some(&warm_tag));
        drop(warm_stat);
        drop(warm_tag);
        flush();
    }
    let baseline_clean = GLOBAL_MEM_STAT.get_memory_usage();
    let active_query = MemStat::create("active-query-with-parked-positive".to_string());
    for round in 0..8 {
        // Register a >512-byte tag in `request_exceeded_memory` so `MemStat::drop` ->
        // `drop_memory_stat` frees >=512-byte Strings on the global allocator (writing into
        // `MemStatBuffer` re-entrantly while flushing the finished owner's `CachedStat`).
        let tag = format!("finished-cache-owner-{round:02}-{}", "x".repeat(700));
        let finished_owner = MemStat::create(tag.clone());
        GLOBAL_QUERIES_MANAGER.request_exceeded_memory(&finished_owner, Some(&tag));
        let mut owner_payload = ThreadTracker::new_tracking_payload();
        owner_payload.mem_stat = Some(finished_owner.clone());
        let cached_buf = {
            let tracking = ThreadTracker::tracking(owner_payload);
            let buf = vec![0u8; 64 << 10];
            tracking.flush().unwrap();
            buf
        };
        drop(finished_owner);
        drop(tag);
        flush();

        let held = std::sync::Mutex::new(Some(cached_buf));
        // Custom handler frees `cached_buf` without calling `relieved`, leaving the finished
        // owner's `CachedStat` buffered until the post-handler / restore drain runs.
        GLOBAL_QUERIES_MANAGER.set_reclaim_handle(move |_| {
            let dropped = held.lock().unwrap().take();
            dropped.map_or(0, |v| v.capacity())
        });

        let mut active_payload = ThreadTracker::new_tracking_payload();
        active_payload.mem_stat = Some(active_query.clone());
        {
            let tracking = ThreadTracker::tracking(active_payload);
            let parked_alloc = vec![0u8; 32 << 10];
            let target = GLOBAL_MEM_STAT.get_memory_usage() + (16 << 10);
            let _ = GLOBAL_MEM_STAT.reclaim_to_target(target);
            tracking.flush().unwrap();
            drop(parked_alloc);
            tracking.flush().unwrap();
        }
        flush();
    }
    assert_eq!(
        active_query.get_memory_usage(),
        0,
        "active query usage drifted after parked positive restore"
    );
    drop(active_query);
    GLOBAL_QUERIES_MANAGER.set_reclaim_handle(|_| 0);
    flush();
    assert_eq!(
        GLOBAL_MEM_STAT.get_memory_usage(),
        baseline_clean,
        "re-entrant MemStat::drop accounting drifted across parked positive restore"
    );
}

#[test]
fn test_tracked_reclaim_and_memory_manager_guards() {
    let (done, result) = mpsc::channel();
    let thread = Thread::spawn(move || {
        exercise();
        done.send(()).unwrap();
    });
    result
        .recv_timeout(Duration::from_secs(30))
        .expect("tracked reclaim did not finish");
    thread.join().unwrap();
}
