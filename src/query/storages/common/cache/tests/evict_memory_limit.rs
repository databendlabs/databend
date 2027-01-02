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

//! Dropping the cached copies of deleted objects is not held to the memory limit of the query
//! that deleted them. Own binary for the tracking allocator and the allocation error hook.

use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use databend_common_base::mem_allocator::TrackingGlobalAllocator;
use databend_common_base::runtime::LimitMemGuard;
use databend_common_base::runtime::MemStat;
use databend_common_base::runtime::ThreadTracker;
use databend_common_base::set_alloc_error_hook;
use databend_storages_common_cache::CacheFill;
use databend_storages_common_cache::CacheKind;
use databend_storages_common_cache::DiskCache;
use databend_storages_common_cache::DiskCachedStorage;
use databend_storages_common_cache::StorageChunkCache;
use databend_storages_common_cache::kinds::column;
use opendal::Operator;
use opendal::services::Fs;

#[global_allocator]
static ALLOCATOR: TrackingGlobalAllocator = TrackingGlobalAllocator::create();

const PATH: &str = "1/2/_b/block.parquet";
const LIMIT: i64 = 256 << 20;

#[tokio::test(flavor = "current_thread")]
async fn test_evict_objects_at_the_memory_limit_of_the_query() {
    set_alloc_error_hook();
    ThreadTracker::init();
    let dir = tempfile::TempDir::new().unwrap();
    let storage_dir = tempfile::TempDir::new().unwrap();
    let disk = Arc::new(DiskCache::new(dir.path(), 1 << 30, [1 << 20; 3], false).unwrap());
    let op = Operator::new(Fs::default().root(storage_dir.path().to_str().unwrap()))
        .unwrap()
        .finish();
    op.write(PATH, Bytes::from_static(b"deleted"))
        .await
        .unwrap();
    // Populate `StorageChunkCache` as well so `evict_objects` exercises both RAM and disk
    // cache invalidation on a cacheable non-Memory operator under an exhausted query limit.
    let ram_populated = StorageChunkCache::global()
        .read_small_file(&op, PATH, 7, CacheFill::ReadWrite)
        .await
        .unwrap();
    assert_eq!(ram_populated.as_ref(), b"deleted");

    let storage = DiskCachedStorage::with_disk(op.clone(), Some(disk.clone()));
    let kind = CacheKind::of::<column::Data>();
    let key = storage.key(PATH, None);
    assert!(disk.put(kind, &key, Bytes::from_static(b"deleted")).await);
    let deadline = Instant::now() + Duration::from_secs(10);
    while !disk.contains(kind, &key) {
        assert!(Instant::now() < deadline, "the entry was not written");
        std::thread::sleep(Duration::from_millis(5));
    }

    // Enough paths for their keys to take one allocation past the tracker's 4 MiB buffer, which
    // is then charged to the query; the cached one last.
    let mut paths: Vec<String> = (0..200_000).map(|i| format!("{i:0>32}")).collect();
    paths.push(PATH.to_string());

    // A query already at its limit: any allocation charged to it fails.
    let query = MemStat::create("deleting-query".to_string());
    query.set_limit(LIMIT, false);
    {
        let _unlimited = LimitMemGuard::enter_unlimited();
        query.record_memory::<false>(LIMIT, 0).unwrap();
    }
    let mut payload = ThreadTracker::new_tracking_payload();
    payload.mem_stat = Some(query.clone());
    let evicted = {
        let _tracking = ThreadTracker::tracking(payload);
        ThreadTracker::tracking_future(storage.evict_objects(&paths))
    };
    evicted.await.unwrap();
    assert!(!disk.contains(kind, &key));
    op.write(PATH, Bytes::from_static(b"fresh!!"))
        .await
        .unwrap();
    let after = StorageChunkCache::global()
        .read_small_file(&op, PATH, 7, CacheFill::ReadOnly)
        .await
        .unwrap();
    assert_eq!(after.as_ref(), b"fresh!!");

    let _unlimited = LimitMemGuard::enter_unlimited();
    query.rollback(LIMIT);
}

#[test]
fn test_chunk_cache_streaming_scan_does_not_accumulate_query_mem_stat() {
    set_alloc_error_hook();
    ThreadTracker::init();
    let storage_dir = tempfile::TempDir::new().unwrap();
    let cache = StorageChunkCache::with_capacity(64 << 20);
    let block_bytes = 2 << 20;
    let block_count = 8usize;
    let query = MemStat::create("streaming-cold-scan".to_string());
    query.set_limit(8 << 20, false);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let op = Operator::new(Fs::default().root(storage_dir.path().to_str().unwrap()))
            .unwrap()
            .finish();
        for i in 0..block_count {
            let path = format!("stream/block_{i}.parquet");
            op.write(&path, vec![(i as u8).wrapping_add(1); block_bytes])
                .await
                .unwrap();
        }

        // Hard 8 MiB per-query limit while streaming 16 MiB of cold 2 MiB blocks into a 64 MiB
        // global chunk cache: cached chunks must be charged to GLOBAL_MEM_STAT, not retained on
        // the loading query's MemStat across blocks.
        let settings = databend_storages_common_io::ReadSettings::default();
        // Initialize one-time global I/O metric registries outside the tracked query so exact
        // byte and Arc<MemStat> assertions measure `StorageChunkCache` retention alone.
        op.write("stream/warmup.parquet", vec![0_u8; 4096])
            .await
            .unwrap();
        let _ = cache
            .read_units(
                &op,
                "stream/warmup.parquet",
                &[(0_u32, 0..4096)],
                CacheFill::ReadWrite,
                &settings,
            )
            .await
            .unwrap();
        cache.evict_objects(&op, &["stream/warmup.parquet".to_string()]);

        for i in 0..block_count {
            let path = format!("stream/block_{i}.parquet");
            let units = vec![
                (0_u32, 0..(1 << 20)),
                (1_u32, (1 << 20)..(block_bytes as u64)),
            ];
            let mut payload = ThreadTracker::new_tracking_payload();
            payload.mem_stat = Some(query.clone());
            let read_fut = {
                let _tracking = ThreadTracker::tracking(payload);
                ThreadTracker::tracking_future(cache.read_units(
                    &op,
                    &path,
                    &units,
                    CacheFill::ReadWrite,
                    &settings,
                ))
            };
            let res = read_fut.await.unwrap();
            assert!(res.cached.is_empty());
            assert_eq!(res.fetched.columns_chunk_offsets.len(), 2);
            drop(res);
        }
    });
    drop(rt);
    let _ = databend_common_base::runtime::MemStatBuffer::flush_current::<false>(0);

    assert_eq!(cache.resident_bytes(), block_count * block_bytes);
    assert_eq!(
        query.get_memory_usage(),
        0,
        "cached compressed chunks leaked onto the loading query's MemStat"
    );
    assert_eq!(
        Arc::strong_count(&query),
        1,
        "StorageChunkCache retained an Arc<MemStat> reference to a finished query"
    );
}
