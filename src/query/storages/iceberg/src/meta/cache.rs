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

//! Immutable single-flight caches for parsed Iceberg snapshot statistics and snapshot tables.
//!
//! Iceberg snapshots are immutable: once `(table_uuid, snapshot_id, schema_id)` has been
//! aggregated from its manifest list and Avro manifests, its row counts, column bounds, and
//! manifest objects never change. Keeping catalog `TableMetadata` lookups live while caching
//! snapshot statistics and `iceberg::table::Table` `ObjectCache` instances guarantees multi-node
//! Read-After-Write consistency with zero redundant manifest IO across repeated or self-joined scans.

use std::collections::hash_map::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::LazyLock;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use lru::LruCache;
use parking_lot::Mutex;
use tokio::sync::OnceCell;
use uuid::Uuid;

use super::statistics::IcebergStatistics;
use crate::catalog::credential::has_vended_aws_credential;
use crate::catalog::credential::with_refreshing_credentials;

const SNAPSHOT_STATS_CACHE_CAPACITY: usize = 4096;
const SNAPSHOT_TABLE_CACHE_CAPACITY: usize = 512;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct SnapshotStatsKey {
    table_uuid: Uuid,
    snapshot_id: i64,
    schema_id: i32,
}

type StatsCell = Arc<OnceCell<Arc<IcebergStatistics>>>;

struct SnapshotStatisticsCache {
    entries: Mutex<LruCache<SnapshotStatsKey, StatsCell>>,
}

impl SnapshotStatisticsCache {
    fn new(capacity: usize) -> Self {
        Self {
            entries: Mutex::new(LruCache::new(
                NonZeroUsize::new(capacity.max(1)).expect("non-zero capacity"),
            )),
        }
    }

    fn cell_for(&self, key: SnapshotStatsKey) -> StatsCell {
        let mut guard = self.entries.lock();
        if let Some(cell) = guard.get(&key) {
            return cell.clone();
        }
        let cell = Arc::new(OnceCell::new());
        guard.put(key, cell.clone());
        cell
    }

    fn seed(&self, key: SnapshotStatsKey, stats: Arc<IcebergStatistics>) {
        let cell = Arc::new(OnceCell::new());
        let _ = cell.set(stats);
        self.entries.lock().put(key, cell);
    }

    fn invalidate_table(&self, table_uuid: Uuid) {
        let mut guard = self.entries.lock();
        let keys: Vec<SnapshotStatsKey> = guard
            .iter()
            .filter_map(|(k, _)| (k.table_uuid == table_uuid).then_some(*k))
            .collect();
        for key in keys {
            guard.pop(&key);
        }
    }
}

static GLOBAL_SNAPSHOT_STATS_CACHE: LazyLock<SnapshotStatisticsCache> =
    LazyLock::new(|| SnapshotStatisticsCache::new(SNAPSHOT_STATS_CACHE_CAPACITY));

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct SnapshotTableKey {
    table_uuid: Uuid,
    snapshot_id: Option<i64>,
    schema_id: i32,
    metadata_location: String,
    readonly: bool,
    file_io_fingerprint: u64,
}

struct SnapshotTableCache {
    entries: Mutex<LruCache<SnapshotTableKey, iceberg::table::Table>>,
}

impl SnapshotTableCache {
    fn new(capacity: usize) -> Self {
        Self {
            entries: Mutex::new(LruCache::new(
                NonZeroUsize::new(capacity.max(1)).expect("non-zero capacity"),
            )),
        }
    }

    fn get_or_try_insert(
        &self,
        key: SnapshotTableKey,
        build: impl FnOnce() -> Result<iceberg::table::Table>,
    ) -> Result<iceberg::table::Table> {
        if let Some(existing) = self.entries.lock().get(&key) {
            return Ok(existing.clone());
        }
        let created = build()?;
        let mut guard = self.entries.lock();
        if let Some(existing) = guard.get(&key) {
            return Ok(existing.clone());
        }
        guard.put(key, created.clone());
        Ok(created)
    }

    fn invalidate_table(&self, table_uuid: Uuid) {
        let mut guard = self.entries.lock();
        let keys: Vec<SnapshotTableKey> = guard
            .iter()
            .filter(|(k, _)| k.table_uuid == table_uuid)
            .map(|(k, _)| k.clone())
            .collect();
        for key in keys {
            guard.pop(&key);
        }
    }
}

static GLOBAL_SNAPSHOT_TABLE_CACHE: LazyLock<SnapshotTableCache> =
    LazyLock::new(|| SnapshotTableCache::new(SNAPSHOT_TABLE_CACHE_CAPACITY));

fn compute_file_io_fingerprint(table: &iceberg::table::Table) -> u64 {
    let vended_aws = has_vended_aws_credential(table);
    let (scheme, props, _) = table.file_io().clone().into_builder().into_parts();
    let mut pairs: Vec<(&str, &str)> = props
        .iter()
        .filter(|(k, _)| {
            if !vended_aws {
                return true;
            }
            !matches!(
                k.as_str(),
                "s3.access-key-id" | "s3.secret-access-key" | "s3.session-token"
            ) && !k.ends_with("expires-at-ms")
        })
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    pairs.sort_unstable();
    let mut hasher = DefaultHasher::new();
    scheme.hash(&mut hasher);
    pairs.hash(&mut hasher);
    hasher.finish()
}

/// Reuses an immutable snapshot's [`iceberg::table::Table`] (and its internal manifest
/// `ObjectCache`) across repeated scans and self-joins while keeping vended credentials refreshing.
pub(crate) fn cache_or_reuse_snapshot_table(
    catalog: Arc<dyn iceberg::Catalog>,
    table: iceberg::table::Table,
) -> Result<iceberg::table::Table> {
    let key = SnapshotTableKey {
        table_uuid: table.metadata().uuid(),
        snapshot_id: table.metadata().current_snapshot_id(),
        schema_id: table.metadata().current_schema_id(),
        metadata_location: table.metadata_location().unwrap_or_default().to_string(),
        readonly: table.readonly(),
        file_io_fingerprint: compute_file_io_fingerprint(&table),
    };
    GLOBAL_SNAPSHOT_TABLE_CACHE
        .get_or_try_insert(key, || with_refreshing_credentials(catalog, table))
}

fn resolve_snapshot(
    table: &iceberg::table::Table,
    snapshot_id: Option<i64>,
) -> Result<Option<&iceberg::spec::Snapshot>> {
    let meta = table.metadata();
    match snapshot_id {
        Some(id) => meta
            .snapshot_by_id(id)
            .map(|snap| Some(snap.as_ref()))
            .ok_or_else(|| {
                ErrorCode::TableHistoricalDataNotFound(format!(
                    "Snapshot {id} not found in table '{}'",
                    table.identifier().name()
                ))
            }),
        None => Ok(meta.current_snapshot().map(Arc::as_ref)),
    }
}

/// Lazily loads and caches [`IcebergStatistics`] for the target snapshot of `table`,
/// coalescing concurrent callers for the same `(table_uuid, snapshot_id, schema_id)`.
pub(crate) async fn load_snapshot_statistics(
    table: &iceberg::table::Table,
    snapshot_id: Option<i64>,
) -> Result<Arc<IcebergStatistics>> {
    let Some(snapshot) = resolve_snapshot(table, snapshot_id)? else {
        return Ok(Arc::new(IcebergStatistics::default()));
    };
    let key = SnapshotStatsKey {
        table_uuid: table.metadata().uuid(),
        snapshot_id: snapshot.snapshot_id(),
        schema_id: table.metadata().current_schema_id(),
    };
    let cell = GLOBAL_SNAPSHOT_STATS_CACHE.cell_for(key);
    cell.get_or_try_init(|| async {
        let parsed = IcebergStatistics::parse_snapshot(table, snapshot).await?;
        Ok(Arc::new(parsed))
    })
    .await
    .cloned()
}

/// Seeds the node-local snapshot statistics cache when statistics were already transported
/// via `engine_options`.
pub(crate) fn seed_snapshot_statistics(
    table: &iceberg::table::Table,
    snapshot_id: Option<i64>,
    stats: Arc<IcebergStatistics>,
) {
    let Ok(Some(snapshot)) = resolve_snapshot(table, snapshot_id) else {
        return;
    };
    let key = SnapshotStatsKey {
        table_uuid: table.metadata().uuid(),
        snapshot_id: snapshot.snapshot_id(),
        schema_id: table.metadata().current_schema_id(),
    };
    GLOBAL_SNAPSHOT_STATS_CACHE.seed(key, stats);
}

pub(crate) fn invalidate_table_statistics(table_uuid: Uuid) {
    GLOBAL_SNAPSHOT_STATS_CACHE.invalidate_table(table_uuid);
    GLOBAL_SNAPSHOT_TABLE_CACHE.invalidate_table(table_uuid);
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use super::*;

    #[tokio::test]
    async fn test_snapshot_statistics_cache_coalesces_and_invalidates_by_table_uuid() {
        let cache = SnapshotStatisticsCache::new(16);
        let uuid_a = Uuid::new_v4();
        let uuid_b = Uuid::new_v4();
        let key_a1 = SnapshotStatsKey {
            table_uuid: uuid_a,
            snapshot_id: 101,
            schema_id: 0,
        };
        let key_a2 = SnapshotStatsKey {
            table_uuid: uuid_a,
            snapshot_id: 102,
            schema_id: 0,
        };
        let key_b1 = SnapshotStatsKey {
            table_uuid: uuid_b,
            snapshot_id: 201,
            schema_id: 0,
        };

        let loads = Arc::new(AtomicUsize::new(0));
        let results = futures::future::join_all((0..8).map(|_| {
            let cell = cache.cell_for(key_a1);
            let loads = loads.clone();
            async move {
                cell.get_or_try_init(|| async {
                    loads.fetch_add(1, Ordering::SeqCst);
                    Ok::<_, ErrorCode>(Arc::new(IcebergStatistics {
                        record_count: 42,
                        ..Default::default()
                    }))
                })
                .await
                .unwrap()
                .record_count
            }
        }))
        .await;
        for count in results {
            assert_eq!(count, 42);
        }
        assert_eq!(loads.load(Ordering::SeqCst), 1);

        cache.seed(
            key_a2,
            Arc::new(IcebergStatistics {
                record_count: 99,
                ..Default::default()
            }),
        );
        cache.seed(
            key_b1,
            Arc::new(IcebergStatistics {
                record_count: 7,
                ..Default::default()
            }),
        );

        cache.invalidate_table(uuid_a);
        assert!(cache.cell_for(key_a1).get().is_none());
        assert!(cache.cell_for(key_a2).get().is_none());
        assert_eq!(cache.cell_for(key_b1).get().unwrap().record_count, 7);
    }
}
