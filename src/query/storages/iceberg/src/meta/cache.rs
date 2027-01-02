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
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use async_trait::async_trait;
use databend_common_base::base::GlobalInstance;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::schema::CatalogInfo;
use databend_common_meta_app::schema::CatalogOption;
use databend_common_meta_app::schema::IcebergCatalogOption;
use databend_storages_common_cache::CacheManager;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::IcebergTableCacheValue;
use databend_storages_common_cache::Reader;
use databend_storages_common_cache::TTLReader;
use databend_storages_common_cache::TTLValue;
use databend_storages_common_cache::kinds;
use lru::LruCache;
use parking_lot::Mutex;
use serde::Deserialize;
use serde::Serialize;
use tokio::sync::OnceCell;
use uuid::Uuid;

use super::manifest_index::SnapshotManifestIndex;
use super::statistics::IcebergStatistics;
use crate::IcebergTable;
use crate::catalog::credential::vended_credential_refresh_at;
use crate::read::file_stats::MAX_GLOBAL_FILE_INDEX_BYTES;

const SNAPSHOT_STATS_CACHE_CAPACITY: usize = 4096;
const DATABASE_EPOCH_CACHE_CAPACITY: usize = 16_384;
const NAMESPACE_EXISTS_CACHE_CAPACITY: usize = 16_384;
/// Short table-pointer TTL (`5s`) so Multi-Cluster reader warehouses and external Iceberg writers
/// (e.g. Databricks Predictive Optimization / Spark) become visible within seconds without manual
/// `REFRESH CACHE`, while immutable `(table_uuid, snapshot_id, schema_id)` statistics and manifest
/// indexes stay cached across table-pointer reloads with zero S3 manifest re-reads.
const TABLE_CACHE_TTL: Duration = Duration::from_secs(5);
const NAMESPACE_EXISTS_TTL: Duration = Duration::from_secs(5);
pub(crate) const SEP_STR: &str = "\u{001f}";
static ICEBERG_CACHE_MUTATION_EPOCH: AtomicU64 = AtomicU64::new(0);
static NEXT_DATABASE_CACHE_EPOCH: AtomicU64 = AtomicU64::new(1);

static DATABASE_CACHE_EPOCHS: LazyLock<Mutex<LruCache<String, u64>>> = LazyLock::new(|| {
    Mutex::new(LruCache::new(
        NonZeroUsize::new(DATABASE_EPOCH_CACHE_CAPACITY).expect("non-zero capacity"),
    ))
});

static NAMESPACE_EXISTS_CACHE: LazyLock<Mutex<LruCache<String, Instant>>> = LazyLock::new(|| {
    Mutex::new(LruCache::new(
        NonZeroUsize::new(NAMESPACE_EXISTS_CACHE_CAPACITY).expect("non-zero capacity"),
    ))
});

/// Cluster-internal Flight RPC payload for invalidating Iceberg table/database cache entries on
/// all peer nodes in the same MPP query cluster immediately after a DDL, DML, compaction, or
/// `REFRESH CACHE` statement.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum IcebergCacheEviction {
    Table {
        catalog_scope: String,
        database_name: String,
        table_name: String,
    },
    Database {
        catalog_scope: String,
        database_name: String,
    },
}

/// Registered at `databend-query` startup to broadcast [`IcebergCacheEviction`]s to peer nodes.
#[async_trait]
pub trait IcebergCacheEvictionBroadcaster: Send + Sync {
    async fn broadcast(&self, eviction: IcebergCacheEviction);
}

/// Monotonic generation bumped on every local Iceberg DDL/DML cache eviction so concurrent
/// in-flight misses that started before an eviction never leave a pre-mutation table cached.
pub(crate) fn current_cache_mutation_epoch() -> u64 {
    ICEBERG_CACHE_MUTATION_EPOCH.load(Ordering::Acquire)
}

/// Loads an [`IcebergTable`] by its `{catalog}\u{1f}{database}\u{1f}{table}` cache key.
pub struct IcebergTableLoader {
    catalog: Arc<dyn iceberg::Catalog>,
    info: Arc<CatalogInfo>,
}

pub type IcebergTableReader = TTLReader<IcebergTableLoader>;

fn hash_sorted_props(props: &HashMap<String, String>, hasher: &mut impl std::hash::Hasher) {
    use std::hash::Hash;

    let mut entries: Vec<(&str, &str)> = props
        .iter()
        .map(|(k, v)| (k.trim_matches('"'), v.as_str()))
        .collect();
    entries.sort_unstable_by_key(|(k, _)| *k);
    entries.len().hash(hasher);
    for (k, v) in entries {
        k.hash(hasher);
        v.hash(hasher);
    }
}

fn hash_catalog_option(option: &CatalogOption, hasher: &mut impl std::hash::Hasher) {
    use std::hash::Hash;

    match option {
        CatalogOption::Iceberg(iceberg_opt) => {
            1u8.hash(hasher);
            match iceberg_opt {
                IcebergCatalogOption::Rest(rest) => {
                    1u8.hash(hasher);
                    rest.uri.hash(hasher);
                    rest.warehouse.hash(hasher);
                    hash_sorted_props(&rest.props, hasher);
                }
                IcebergCatalogOption::Hms(hms) => {
                    2u8.hash(hasher);
                    hms.address.hash(hasher);
                    hms.warehouse.hash(hasher);
                    hash_sorted_props(&hms.props, hasher);
                }
                IcebergCatalogOption::Glue(glue) => {
                    3u8.hash(hasher);
                    glue.address.hash(hasher);
                    glue.warehouse.hash(hasher);
                    hash_sorted_props(&glue.props, hasher);
                }
                IcebergCatalogOption::Storage(storage) => {
                    4u8.hash(hasher);
                    storage.address.hash(hasher);
                    storage.table_bucket_arn.hash(hasher);
                    hash_sorted_props(&storage.props, hasher);
                }
            }
        }
        other => {
            0u8.hash(hasher);
            format!("{other:?}").hash(hasher);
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
    hash_catalog_option(&info.meta.catalog_option, &mut hasher);
    format!(
        "{}:{}:{:016x}",
        info.name_ident.tenant,
        info.name_ident.catalog_name,
        hasher.finish()
    )
}

fn database_scope_key(catalog_scope: &str, database_name: &str) -> String {
    format!("{catalog_scope}{SEP_STR}{database_name}")
}

fn current_database_epoch(catalog_scope: &str, database_name: &str) -> u64 {
    let key = database_scope_key(catalog_scope, database_name);
    DATABASE_CACHE_EPOCHS.lock().get(&key).copied().unwrap_or(0)
}

fn table_cache_key_from_scope(
    catalog_scope: &str,
    database_name: &str,
    table_name: &str,
) -> String {
    let db_epoch = current_database_epoch(catalog_scope, database_name);
    format!("{catalog_scope}:{db_epoch}{SEP_STR}{database_name}{SEP_STR}{table_name}")
}

pub(crate) fn table_cache_key(info: &CatalogInfo, database_name: &str, table_name: &str) -> String {
    let catalog_scope = catalog_cache_scope(info);
    table_cache_key_from_scope(&catalog_scope, database_name, table_name)
}

pub(crate) fn lookup_fresh_namespace_exists(info: &CatalogInfo, database_name: &str) -> bool {
    let key = database_scope_key(&catalog_cache_scope(info), database_name);
    let mut guard = NAMESPACE_EXISTS_CACHE.lock();
    if let Some(&expires_at) = guard.get(&key) {
        if Instant::now() < expires_at {
            return true;
        }
        guard.pop(&key);
    }
    false
}

pub(crate) fn record_namespace_exists(info: &CatalogInfo, database_name: &str) {
    let key = database_scope_key(&catalog_cache_scope(info), database_name);
    NAMESPACE_EXISTS_CACHE
        .lock()
        .put(key, Instant::now() + NAMESPACE_EXISTS_TTL);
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

/// Applies a table or database cache eviction locally on this node.
pub fn apply_local_iceberg_cache_eviction(eviction: &IcebergCacheEviction) {
    ICEBERG_CACHE_MUTATION_EPOCH.fetch_add(1, Ordering::AcqRel);
    match eviction {
        IcebergCacheEviction::Table {
            catalog_scope,
            database_name,
            table_name,
        } => {
            let Some(manager) = GlobalInstance::try_get::<Arc<CacheManager>>() else {
                return;
            };
            let cache = manager.cache::<kinds::iceberg::Table>();
            let key = table_cache_key_from_scope(catalog_scope, database_name, table_name);
            if let Some(entry) = cache.lookup(&key)
                && let Ok(iceberg_tbl) = IcebergTable::try_from_table(entry.table().as_ref())
            {
                invalidate_table_statistics(iceberg_tbl.iceberg_table().metadata().uuid());
            }
            cache.evict(&key);
        }
        IcebergCacheEviction::Database {
            catalog_scope,
            database_name,
        } => {
            let db_key = database_scope_key(catalog_scope, database_name);
            NAMESPACE_EXISTS_CACHE.lock().pop(&db_key);
            let next_epoch = NEXT_DATABASE_CACHE_EPOCH.fetch_add(1, Ordering::AcqRel);
            DATABASE_CACHE_EPOCHS.lock().put(db_key, next_epoch);
        }
    }
}

/// Immediately evicts `(info, database_name, table_name)` from the local node's cache.
#[cfg(test)]
pub(crate) fn evict_table_cache(info: &CatalogInfo, database_name: &str, table_name: &str) {
    let eviction = IcebergCacheEviction::Table {
        catalog_scope: catalog_cache_scope(info),
        database_name: database_name.to_string(),
        table_name: table_name.to_string(),
    };
    apply_local_iceberg_cache_eviction(&eviction);
}

/// Evicts `(info, database_name, table_name)` locally AND synchronously broadcasts eviction across
/// all peer nodes in the same query cluster so subsequent reads routed to any coordinator node
/// observe `0 ms` read-after-write consistency.
pub(crate) async fn evict_table_cache_cluster(
    info: &CatalogInfo,
    database_name: &str,
    table_name: &str,
) {
    let eviction = IcebergCacheEviction::Table {
        catalog_scope: catalog_cache_scope(info),
        database_name: database_name.to_string(),
        table_name: table_name.to_string(),
    };
    apply_local_iceberg_cache_eviction(&eviction);
    if let Some(broadcaster) = GlobalInstance::try_get::<Arc<dyn IcebergCacheEvictionBroadcaster>>()
    {
        broadcaster.broadcast(eviction).await;
    }
}

/// Atomically invalidates all cached tables in `(info, database_name)` in `O(1)` locally and across
/// all peer nodes in the same query cluster.
pub(crate) async fn evict_database_cache_cluster(info: &CatalogInfo, database_name: &str) {
    let eviction = IcebergCacheEviction::Database {
        catalog_scope: catalog_cache_scope(info),
        database_name: database_name.to_string(),
    };
    apply_local_iceberg_cache_eviction(&eviction);
    if let Some(broadcaster) = GlobalInstance::try_get::<Arc<dyn IcebergCacheEvictionBroadcaster>>()
    {
        broadcaster.broadcast(eviction).await;
    }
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
    Some(entry.table())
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
    manifest_indexes: LruCache<SnapshotStatsKey, (usize, Arc<SnapshotManifestIndex>)>,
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
                manifest_indexes: LruCache::unbounded(),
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
            && let Some((bytes, _)) = guard.manifest_indexes.pop(&evicted_key)
        {
            guard.total_file_index_bytes = guard.total_file_index_bytes.saturating_sub(bytes);
        }
        cell
    }

    fn record_manifest_index(
        &self,
        key: SnapshotStatsKey,
        index: Arc<SnapshotManifestIndex>,
        bytes: usize,
    ) {
        let bytes = bytes.max(1);
        let mut guard = self.inner.lock();
        if bytes > guard.max_file_index_bytes {
            return;
        }
        if !guard.entries.contains(&key) {
            return;
        }
        if let Some((prev_bytes, _)) = guard.manifest_indexes.pop(&key) {
            guard.total_file_index_bytes = guard.total_file_index_bytes.saturating_sub(prev_bytes);
        }
        while guard.total_file_index_bytes + bytes > guard.max_file_index_bytes {
            let Some((_, (evicted_bytes, _))) = guard.manifest_indexes.pop_lru() else {
                guard.total_file_index_bytes = 0;
                break;
            };
            guard.total_file_index_bytes =
                guard.total_file_index_bytes.saturating_sub(evicted_bytes);
        }
        guard.total_file_index_bytes += bytes;
        guard.manifest_indexes.put(key, (bytes, index));
    }

    fn peek_manifest_index(&self, key: SnapshotStatsKey) -> Option<Arc<SnapshotManifestIndex>> {
        self.inner
            .lock()
            .manifest_indexes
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
            && let Some((bytes, _)) = guard.manifest_indexes.pop(&evicted_key)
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
            if let Some((bytes, _)) = guard.manifest_indexes.pop(&key) {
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
            let (parsed, manifest_index) =
                IcebergStatistics::parse_snapshot_with_manifest_index(table, snapshot).await?;
            let stats = Arc::new(parsed);
            if let Some((bytes, index)) = manifest_index {
                GLOBAL_SNAPSHOT_STATS_CACHE.record_manifest_index(key, Arc::new(index), bytes);
            }
            Ok::<_, ErrorCode>(stats)
        })
        .await?;
    Ok(stats.clone())
}

/// Non-blocking lookup of the cached [`SnapshotManifestIndex`] populated during snapshot
/// statistics loading.
pub(crate) fn peek_snapshot_manifest_index(
    table: &iceberg::table::Table,
    snapshot_id: Option<i64>,
) -> Option<Arc<SnapshotManifestIndex>> {
    let snapshot = resolve_snapshot(table, snapshot_id).ok()??;
    let key = SnapshotStatsKey {
        table_uuid: table.metadata().uuid(),
        snapshot_id: snapshot.snapshot_id(),
        schema_id: table.metadata().current_schema_id(),
    };
    GLOBAL_SNAPSHOT_STATS_CACHE.peek_manifest_index(key)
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

        let epoch_before = current_cache_mutation_epoch();
        evict_table_cache(&info_a, "db1", "tbl1");
        assert!(current_cache_mutation_epoch() > epoch_before);

        // Database-level O(1) epoch bump rotates cache keys for `db1` without affecting `db2`.
        let key_db1_before = table_cache_key(&info_a, "db1", "tbl1");
        let key_db2_before = table_cache_key(&info_a, "db2", "tbl1");
        apply_local_iceberg_cache_eviction(&IcebergCacheEviction::Database {
            catalog_scope: catalog_cache_scope(&info_a),
            database_name: "db1".to_string(),
        });
        assert_ne!(table_cache_key(&info_a, "db1", "tbl1"), key_db1_before);
        assert_eq!(table_cache_key(&info_a, "db2", "tbl1"), key_db2_before);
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
        budget_cache.record_manifest_index(
            key_a1,
            Arc::new(SnapshotManifestIndex::new(Vec::new(), true, true)),
            60,
        );
        budget_cache.record_manifest_index(
            key_a2,
            Arc::new(SnapshotManifestIndex::new(Vec::new(), true, true)),
            60,
        );
        assert!(budget_cache.peek_manifest_index(key_a1).is_none());
        assert!(budget_cache.peek_manifest_index(key_a2).is_some());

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
