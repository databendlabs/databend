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
use std::collections::HashMap;
use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::LazyLock;
use std::time::Duration;
use std::time::Instant;

use databend_common_base::base::GlobalInstance;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::schema::CatalogInfo;
use databend_storages_common_cache::CacheManager;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::IcebergTableCacheValue;
use databend_storages_common_cache::Reader;
use databend_storages_common_cache::TTLReader;
use databend_storages_common_cache::TTLValue;
use databend_storages_common_cache::kinds;
use lru::LruCache;
use parking_lot::Mutex;
use tokio::sync::OnceCell;
use uuid::Uuid;

use super::statistics::IcebergStatistics;
use crate::IcebergTable;
use crate::catalog::credential::vended_credential_refresh_at;
use crate::read::file_stats::IcebergDataFileMeta;
use crate::read::file_stats::MAX_GLOBAL_FILE_INDEX_BYTES;

const SNAPSHOT_STATS_CACHE_CAPACITY: usize = 4096;
const TABLE_CACHE_TTL: Duration = Duration::from_secs(600);
pub(crate) const SEP_STR: &str = "\u{001f}";

/// Loads an [`IcebergTable`] by its `{catalog}\u{1f}{database}\u{1f}{table}` cache key.
pub struct IcebergTableLoader {
    catalog: Arc<dyn iceberg::Catalog>,
    info: Arc<CatalogInfo>,
}

pub type IcebergTableReader = TTLReader<IcebergTableLoader>;

fn hash_json_canonical(val: &serde_json::Value, hasher: &mut impl std::hash::Hasher) {
    use std::hash::Hash;
    match val {
        serde_json::Value::Null => 0u8.hash(hasher),
        serde_json::Value::Bool(b) => {
            1u8.hash(hasher);
            b.hash(hasher);
        }
        serde_json::Value::Number(n) => {
            2u8.hash(hasher);
            n.to_string().hash(hasher);
        }
        serde_json::Value::String(s) => {
            3u8.hash(hasher);
            s.hash(hasher);
        }
        serde_json::Value::Array(arr) => {
            4u8.hash(hasher);
            arr.len().hash(hasher);
            for item in arr {
                hash_json_canonical(item, hasher);
            }
        }
        serde_json::Value::Object(map) => {
            5u8.hash(hasher);
            map.len().hash(hasher);
            let mut entries: Vec<_> = map.iter().collect();
            entries.sort_unstable_by_key(|(k, _)| *k);
            for (k, v) in entries {
                k.hash(hasher);
                hash_json_canonical(v, hasher);
            }
        }
    }
}

/// Produces a deterministic tenant-, catalog-ID-, creation-timestamp-, and option-scoped
/// identifier for [`CatalogInfo`] (order-independent across `HashMap` property deserializations)
/// so multi-tenant servers and `DROP CATALOG` + `CREATE CATALOG` never share stale cache entries.
pub(crate) fn catalog_cache_scope(info: &CatalogInfo) -> String {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::Hash;
    use std::hash::Hasher;

    let mut hasher = DefaultHasher::new();
    info.id.catalog_id.hash(&mut hasher);
    info.name_ident.tenant.hash(&mut hasher);
    info.name_ident.catalog_name.hash(&mut hasher);
    info.meta.created_on.timestamp_nanos_opt().hash(&mut hasher);
    if let Ok(opt_val) = serde_json::to_value(&info.meta.catalog_option) {
        hash_json_canonical(&opt_val, &mut hasher);
    }
    format!(
        "{}:{}:{:016x}",
        info.name_ident.tenant,
        info.name_ident.catalog_name,
        hasher.finish()
    )
}

pub(crate) fn table_cache_key(info: &CatalogInfo, database_name: &str, table_name: &str) -> String {
    let catalog_scope = catalog_cache_scope(info);
    format!("{catalog_scope}{SEP_STR}{database_name}{SEP_STR}{table_name}")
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

/// Immediately evicts `(info, database_name, table_name)` from `memory_cache_iceberg_table`
/// (and invalidates any cached snapshot statistics for its UUID) after a local DDL or DML change.
pub(crate) fn evict_table_cache(info: &CatalogInfo, database_name: &str, table_name: &str) {
    let Some(manager) = GlobalInstance::try_get::<Arc<CacheManager>>() else {
        return;
    };
    let cache = manager.cache::<kinds::iceberg::Table>();
    let key = table_cache_key(info, database_name, table_name);
    if let Some(entry) = cache.lookup(&key)
        && let Ok(iceberg_tbl) = IcebergTable::try_from_table(entry.table().as_ref())
    {
        invalidate_table_statistics(iceberg_tbl.iceberg_table().metadata().uuid());
    }
    cache.evict(&key);
}

/// Fast non-network lookup for a non-expired cached [`IcebergTable`] in `memory_cache_iceberg_table`,
/// avoiding per-table `list_namespaces` catalog RPCs on warm queries.
pub(crate) fn lookup_fresh_cached_table(
    info: &CatalogInfo,
    database_name: &str,
    table_name: &str,
) -> Option<Arc<dyn Table>> {
    let manager = GlobalInstance::try_get::<Arc<CacheManager>>()?;
    let cache = manager.cache::<kinds::iceberg::Table>();
    let key = table_cache_key(info, database_name, table_name);
    let entry = cache.lookup(&key)?;
    if entry.is_expired(&TABLE_CACHE_TTL) {
        return None;
    }
    record_cached_table(info, database_name, table_name);
    Some(entry.table())
}

#[derive(Default)]
struct NamespaceCacheState {
    live_namespaces: HashMap<(String, String), Instant>,
    cached_tables: HashMap<(String, String), HashSet<String>>,
}

static GLOBAL_NAMESPACE_CACHE: LazyLock<Mutex<NamespaceCacheState>> =
    LazyLock::new(|| Mutex::new(NamespaceCacheState::default()));

pub(crate) fn is_namespace_cached(info: &CatalogInfo, database_name: &str) -> bool {
    let key = (catalog_cache_scope(info), database_name.to_string());
    let mut guard = GLOBAL_NAMESPACE_CACHE.lock();
    let Some(&loaded_at) = guard.live_namespaces.get(&key) else {
        return false;
    };
    if Instant::now() <= loaded_at + TABLE_CACHE_TTL {
        true
    } else {
        guard.live_namespaces.remove(&key);
        false
    }
}

pub(crate) fn record_namespace_cached(info: &CatalogInfo, database_name: &str) {
    GLOBAL_NAMESPACE_CACHE.lock().live_namespaces.insert(
        (catalog_cache_scope(info), database_name.to_string()),
        Instant::now(),
    );
}

pub(crate) fn record_catalog_namespaces<'a>(
    info: &CatalogInfo,
    databases: impl IntoIterator<Item = &'a str>,
) {
    let scope = catalog_cache_scope(info);
    let now = Instant::now();
    let mut guard = GLOBAL_NAMESPACE_CACHE.lock();
    guard.live_namespaces.retain(|(cat, _), _| cat != &scope);
    for db in databases {
        guard
            .live_namespaces
            .insert((scope.clone(), db.to_string()), now);
    }
}

pub(crate) fn record_cached_table(info: &CatalogInfo, database_name: &str, table_name: &str) {
    let scope = catalog_cache_scope(info);
    let mut guard = GLOBAL_NAMESPACE_CACHE.lock();
    guard
        .live_namespaces
        .insert((scope.clone(), database_name.to_string()), Instant::now());
    guard
        .cached_tables
        .entry((scope, database_name.to_string()))
        .or_default()
        .insert(table_name.to_string());
}

pub(crate) fn evict_database_cache(info: &CatalogInfo, database_name: &str) {
    let scope = catalog_cache_scope(info);
    let tables = {
        let mut guard = GLOBAL_NAMESPACE_CACHE.lock();
        let key = (scope, database_name.to_string());
        guard.live_namespaces.remove(&key);
        guard.cached_tables.remove(&key)
    };
    if let Some(tables) = tables {
        for table_name in tables {
            evict_table_cache(info, database_name, &table_name);
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct SnapshotStatsKey {
    table_uuid: Uuid,
    snapshot_id: i64,
    schema_id: i32,
}

type StatsCell = Arc<OnceCell<Arc<IcebergStatistics>>>;

struct SnapshotCacheInner {
    entries: LruCache<SnapshotStatsKey, StatsCell>,
    file_indexes: LruCache<SnapshotStatsKey, (usize, Arc<HashMap<String, IcebergDataFileMeta>>)>,
    total_file_index_bytes: usize,
    max_file_index_bytes: usize,
}

struct SnapshotStatisticsCache {
    inner: Mutex<SnapshotCacheInner>,
}

impl SnapshotStatisticsCache {
    fn new(capacity: usize) -> Self {
        Self::with_budgets(capacity, MAX_GLOBAL_FILE_INDEX_BYTES)
    }

    fn with_budgets(capacity: usize, max_file_index_bytes: usize) -> Self {
        let cap = NonZeroUsize::new(capacity.max(1)).expect("non-zero capacity");
        Self {
            inner: Mutex::new(SnapshotCacheInner {
                entries: LruCache::new(cap),
                file_indexes: LruCache::unbounded(),
                total_file_index_bytes: 0,
                max_file_index_bytes,
            }),
        }
    }

    fn cell_for(&self, key: SnapshotStatsKey) -> StatsCell {
        let mut guard = self.inner.lock();
        if let Some(cell) = guard.entries.get(&key) {
            return cell.clone();
        }
        let cell = Arc::new(OnceCell::new());
        if let Some((evicted_key, _)) = guard.entries.push(key, cell.clone())
            && let Some((bytes, _)) = guard.file_indexes.pop(&evicted_key)
        {
            guard.total_file_index_bytes = guard.total_file_index_bytes.saturating_sub(bytes);
        }
        cell
    }

    fn record_file_index(
        &self,
        key: SnapshotStatsKey,
        index: Arc<HashMap<String, IcebergDataFileMeta>>,
        bytes: usize,
    ) {
        if bytes == 0 {
            return;
        }
        let mut guard = self.inner.lock();
        if bytes > guard.max_file_index_bytes {
            return;
        }
        if !guard.entries.contains(&key) {
            return;
        }
        if let Some((prev_bytes, _)) = guard.file_indexes.pop(&key) {
            guard.total_file_index_bytes = guard.total_file_index_bytes.saturating_sub(prev_bytes);
        }
        while guard.total_file_index_bytes + bytes > guard.max_file_index_bytes {
            let Some((_, (evicted_bytes, _))) = guard.file_indexes.pop_lru() else {
                guard.total_file_index_bytes = 0;
                break;
            };
            guard.total_file_index_bytes =
                guard.total_file_index_bytes.saturating_sub(evicted_bytes);
        }
        guard.total_file_index_bytes += bytes;
        guard.file_indexes.put(key, (bytes, index));
    }

    fn peek_file_index(
        &self,
        key: SnapshotStatsKey,
    ) -> Option<Arc<HashMap<String, IcebergDataFileMeta>>> {
        self.inner
            .lock()
            .file_indexes
            .get(&key)
            .map(|(_, idx)| idx.clone())
    }

    fn seed(&self, key: SnapshotStatsKey, stats: Arc<IcebergStatistics>) {
        let mut guard = self.inner.lock();
        if let Some(existing) = guard.entries.peek(&key)
            && existing.get().is_some()
        {
            return;
        }
        let cell = Arc::new(OnceCell::new());
        let _ = cell.set(stats);
        if let Some((evicted_key, _)) = guard.entries.push(key, cell)
            && let Some((bytes, _)) = guard.file_indexes.pop(&evicted_key)
        {
            guard.total_file_index_bytes = guard.total_file_index_bytes.saturating_sub(bytes);
        }
    }

    fn invalidate_table(&self, table_uuid: Uuid) {
        let mut guard = self.inner.lock();
        let keys: Vec<SnapshotStatsKey> = guard
            .entries
            .iter()
            .filter_map(|(k, _)| (k.table_uuid == table_uuid).then_some(*k))
            .collect();
        for key in keys {
            guard.entries.pop(&key);
            if let Some((bytes, _)) = guard.file_indexes.pop(&key) {
                guard.total_file_index_bytes = guard.total_file_index_bytes.saturating_sub(bytes);
            }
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

/// Lazily loads and caches [`IcebergStatistics`] (and per-file manifest bounds) for the target
/// snapshot of `table`, coalescing concurrent callers for `(table_uuid, snapshot_id, schema_id)`.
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
    let stats = cell
        .get_or_try_init(|| async {
            let (parsed, file_index) =
                IcebergStatistics::parse_snapshot_with_file_index(table, snapshot).await?;
            let stats = Arc::new(parsed);
            if let Some((bytes, index)) = file_index {
                GLOBAL_SNAPSHOT_STATS_CACHE.record_file_index(key, Arc::new(index), bytes);
            }
            Ok::<_, ErrorCode>(stats)
        })
        .await?;
    Ok(stats.clone())
}

/// Non-blocking lookup of cached per-file manifest bounds populated during snapshot statistics loading.
pub(crate) fn peek_snapshot_file_index(
    table: &iceberg::table::Table,
    snapshot_id: Option<i64>,
) -> Option<Arc<HashMap<String, IcebergDataFileMeta>>> {
    let snapshot = resolve_snapshot(table, snapshot_id).ok()??;
    let key = SnapshotStatsKey {
        table_uuid: table.metadata().uuid(),
        snapshot_id: snapshot.snapshot_id(),
        schema_id: table.metadata().current_schema_id(),
    };
    GLOBAL_SNAPSHOT_STATS_CACHE.peek_file_index(key)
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
        use databend_common_meta_app::schema::CatalogOption;
        use databend_common_meta_app::schema::IcebergCatalogOption;
        use databend_common_meta_app::schema::IcebergRestCatalogOption;

        let make_info = |pairs: &[(&str, &str)]| {
            let mut props = HashMap::new();
            for (k, v) in pairs {
                props.insert((*k).to_string(), (*v).to_string());
            }
            let mut info = CatalogInfo::default();
            info.name_ident.tenant = "tenant_a".to_string();
            info.name_ident.catalog_name = "ice_ctl".to_string();
            info.meta.catalog_option =
                CatalogOption::Iceberg(IcebergCatalogOption::Rest(IcebergRestCatalogOption {
                    uri: "http://127.0.0.1:8181".to_string(),
                    warehouse: "s3://bucket/wh".to_string(),
                    props,
                }));
            info
        };

        let info_a = make_info(&[
            ("s3.endpoint", "http://127.0.0.1:9000"),
            ("s3.region", "us-east-1"),
            ("s3.access-key-id", "ak"),
        ]);
        let info_a_reordered = make_info(&[
            ("s3.access-key-id", "ak"),
            ("s3.region", "us-east-1"),
            ("s3.endpoint", "http://127.0.0.1:9000"),
        ]);
        assert_eq!(
            catalog_cache_scope(&info_a),
            catalog_cache_scope(&info_a_reordered),
            "catalog_cache_scope must be deterministic across HashMap orderings"
        );

        let mut info_b = info_a.clone();
        info_b.name_ident.tenant = "tenant_b".to_string();

        let mut info_recreated = info_a.clone();
        info_recreated.id.catalog_id = 2;

        assert_ne!(catalog_cache_scope(&info_a), catalog_cache_scope(&info_b));
        assert_ne!(
            catalog_cache_scope(&info_a),
            catalog_cache_scope(&info_recreated)
        );

        let cache_key = table_cache_key(&info_a, "db1", "tbl1");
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

        let budget_cache = SnapshotStatisticsCache::with_budgets(16, 100);
        budget_cache.seed(key_a1, Arc::new(IcebergStatistics::default()));
        budget_cache.seed(key_a2, Arc::new(IcebergStatistics::default()));
        budget_cache.record_file_index(key_a1, Arc::new(HashMap::new()), 60);
        budget_cache.record_file_index(key_a2, Arc::new(HashMap::new()), 60);
        assert!(budget_cache.peek_file_index(key_a1).is_none());
        assert!(budget_cache.peek_file_index(key_a2).is_some());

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
