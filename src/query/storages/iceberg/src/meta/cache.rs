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

//! Catalog table TTL cache (`memory_cache_iceberg_table`) and immutable single-flight snapshot
//! statistics cache.
//!
//! `IcebergTableReader` integrates with Databend's `Pool::Meta` cache (`kinds::iceberg::Table`)
//! to avoid redundant catalog `load_table` round-trips while synchronously refreshing entries
//! whose vended STS/OAuth2 credentials reach `refresh_at` and immediately evicting entries on
//! local DDL/DML mutations. `SnapshotStatisticsCache` lazily parses and caches `IcebergStatistics`
//! per immutable `(table_uuid, snapshot_id, schema_id)` so metadata-only operations (`SHOW TABLES`,
//! `USE`, `CREATE TABLE`, `INSERT`) never eagerly download Avro manifests.

use std::borrow::Cow;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::LazyLock;
use std::time::Duration;

use databend_common_base::base::GlobalInstance;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::schema::CatalogInfo;
use databend_storages_common_cache::CacheManager;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::IcebergTableCacheValue;
use databend_storages_common_cache::Reader;
use databend_storages_common_cache::TTLReader;
use databend_storages_common_cache::kinds;
use lru::LruCache;
use parking_lot::Mutex;
use tokio::sync::OnceCell;
use uuid::Uuid;

use super::statistics::IcebergStatistics;
use crate::IcebergTable;
use crate::catalog::credential::vended_credential_refresh_at;

const SNAPSHOT_STATS_CACHE_CAPACITY: usize = 4096;
const TABLE_CACHE_TTL: Duration = Duration::from_secs(600);
pub(crate) const SEP_STR: &str = "\u{001f}";

/// Loads an [`IcebergTable`] by its `{catalog}\u{1f}{database}\u{1f}{table}` cache key.
pub struct IcebergTableLoader {
    catalog: Arc<dyn iceberg::Catalog>,
    info: Arc<CatalogInfo>,
}

pub type IcebergTableReader = TTLReader<IcebergTableLoader>;

pub(crate) fn table_cache_key(catalog_name: &str, database_name: &str, table_name: &str) -> String {
    format!("{catalog_name}{SEP_STR}{database_name}{SEP_STR}{table_name}")
}

fn parse_table_cache_key(cache_key: &str) -> Result<(&str, &str)> {
    let keys: Vec<&str> = cache_key.split(SEP_STR).collect();
    if keys.len() != 3 {
        return Err(ErrorCode::Internal(format!(
            "Invalid iceberg table cache key: {cache_key:?}"
        )));
    }
    Ok((keys[1], keys[2]))
}

impl Reader for IcebergTableLoader {
    type Key = String;
    type Item = IcebergTableCacheValue;

    fn cache_key<'a>(&self, key: &'a String) -> Cow<'a, str> {
        Cow::Borrowed(key)
    }

    #[async_backtrace::framed]
    async fn read(&self, key: &String, _ctx: &CachePolicy) -> Result<IcebergTableCacheValue> {
        let (database_name, table_name) = parse_table_cache_key(key)?;
        let iceberg = IcebergTable::try_create_from_iceberg_catalog(
            self.catalog.clone(),
            self.info.clone(),
            database_name,
            table_name,
        )
        .await?;

        let credential_refresh_at = vended_credential_refresh_at(iceberg.iceberg_table());
        Ok(IcebergTableCacheValue::new(
            Arc::new(iceberg),
            credential_refresh_at,
        ))
    }
}

pub(crate) fn try_iceberg_table_cache_reader(
    catalog: Arc<dyn iceberg::Catalog>,
    info: Arc<CatalogInfo>,
) -> Option<IcebergTableReader> {
    let manager = GlobalInstance::try_get::<Arc<CacheManager>>()?;
    let cache = manager.cache::<kinds::iceberg::Table>();
    Some(IcebergTableReader::new(
        cache,
        IcebergTableLoader { catalog, info },
        TABLE_CACHE_TTL,
    ))
}

/// Immediately evicts `(catalog_name, database_name, table_name)` from `memory_cache_iceberg_table`
/// (and invalidates any cached snapshot statistics for its UUID) after a local DDL or DML change.
pub(crate) fn evict_table_cache(catalog_name: &str, database_name: &str, table_name: &str) {
    let Some(manager) = GlobalInstance::try_get::<Arc<CacheManager>>() else {
        return;
    };
    let cache = manager.cache::<kinds::iceberg::Table>();
    let key = table_cache_key(catalog_name, database_name, table_name);
    if let Some(entry) = cache.lookup(&key)
        && let Ok(iceberg_tbl) = IcebergTable::try_from_table(entry.table().as_ref())
    {
        invalidate_table_statistics(iceberg_tbl.iceberg_table().metadata().uuid());
    }
    cache.evict(&key);
}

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
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use super::*;

    #[test]
    fn test_table_cache_key_roundtrip_and_invalid_key_rejection() -> Result<()> {
        let cache_key = table_cache_key("iceberg_rest", "db1", "tbl1");
        let (database_name, table_name) = parse_table_cache_key(&cache_key)?;
        assert_eq!(database_name, "db1");
        assert_eq!(table_name, "tbl1");

        let err = parse_table_cache_key("db1\u{001f}tbl1").unwrap_err();
        assert!(err.message().contains("Invalid iceberg table cache key"));
        Ok(())
    }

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
