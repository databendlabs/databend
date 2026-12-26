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

use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::hash_map::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;
use std::sync::LazyLock;

use databend_common_base::base::GlobalInstance;
use databend_common_catalog::table::Table;
use databend_common_meta_app::schema::TableIndexType;
use parking_lot::Mutex;

use crate::FuseTable;
use crate::operations::stored_column::stored_sql;
use crate::operations::virtual_column::virtual_column_source_fields;

const DEFAULT_CLEAN_LEDGER_CAPACITY: usize = 65_536;

#[derive(Clone, Debug, PartialEq, Eq)]
struct CleanStamp {
    snapshot_location: String,
    digest: u64,
}

/// Computes a deterministic definition digest of all refreshable physical accelerations
/// active on `table` under `(allow_stored, allow_virtual)`.
///
/// Returns `None` when the table has zero active refreshable artifacts configured, allowing
/// `REFRESH ALL` / `REFRESH DATABASE` to bypass the table in O(1) without reading S3.
pub fn compute_refresh_digest(
    table: &FuseTable,
    vector_build_threshold: usize,
    allow_stored: bool,
    allow_virtual: bool,
) -> Option<u64> {
    let schema = table.schema();
    let table_info = table.get_table_info();
    let mut hasher = DefaultHasher::new();
    let mut has_any = false;

    // 1. Stored computed columns (only when license permits stored column refresh).
    if allow_stored {
        for field in schema.fields() {
            if let Some(sql) = stored_sql(field) {
                has_any = true;
                1u8.hash(&mut hasher);
                field.column_id().hash(&mut hasher);
                field.data_type().to_string().hash(&mut hasher);
                sql.hash(&mut hasher);
            }
        }
    }

    // 2. Refreshable table indexes (BTreeMap iterates in deterministic sorted name order).
    let mut has_vector = false;
    for (name, idx) in &table_info.meta.indexes {
        if !matches!(
            idx.index_type,
            TableIndexType::Inverted
                | TableIndexType::Vector
                | TableIndexType::Ngram
                | TableIndexType::Spatial
        ) {
            continue;
        }
        has_any = true;
        if idx.index_type == TableIndexType::Vector {
            has_vector = true;
        }
        2u8.hash(&mut hasher);
        name.hash(&mut hasher);
        (idx.index_type.clone() as u8).hash(&mut hasher);
        idx.version.hash(&mut hasher);
        idx.column_ids.hash(&mut hasher);
        for (k, v) in &idx.options {
            k.hash(&mut hasher);
            v.hash(&mut hasher);
        }
    }
    if has_vector {
        vector_build_threshold.hash(&mut hasher);
        let th = table.get_block_thresholds();
        th.max_rows_per_block.hash(&mut hasher);
        th.min_rows_per_block.hash(&mut hasher);
        th.max_bytes_per_block.hash(&mut hasher);
        th.min_bytes_per_block.hash(&mut hasher);
        th.max_compressed_per_block.hash(&mut hasher);
        th.min_compressed_per_block.hash(&mut hasher);
    }

    // 3. Virtual column sidecars (only when caller holds virtual-column SUPER/owner privilege).
    if allow_virtual && table.enable_virtual_column() {
        let (_, variant_indices) = virtual_column_source_fields(&schema);
        if !variant_indices.is_empty() {
            has_any = true;
            3u8.hash(&mut hasher);
            let policy = table.virtual_column_layout_policy();
            policy.max_direct_columns.hash(&mut hasher);
            policy.max_path_statistics.hash(&mut hasher);
            for idx in variant_indices {
                schema.field(idx).column_id().hash(&mut hasher);
            }
        }
    }

    has_any.then(|| hasher.finish())
}

/// Zero-side-effect clean watermark ledger and per-table in-flight claim guard.
///
/// Keyed by `(tenant, catalog, table_id) -> (snapshot_location, refresh_digest)` and
/// registered in `GlobalInstance` so multi-tenant servers and parallel `TestFixture`
/// threads stay strictly isolated.
/// Unlike persisting options via Meta KV (`UpsertTableOptionReq`), this never bumps
/// `table_info.ident.seq`, preserving Materialized View source checkpoints and keeping
/// `SHOW CREATE TABLE` completely untouched while skipping clean tables with 0 S3 calls.
pub struct RefreshCleanLedger {
    capacity: usize,
    clean: Mutex<HashMap<(String, String, u64), CleanStamp>>,
    in_flight: Mutex<HashSet<(String, String, u64)>>,
}

pub struct TableRefreshClaimGuard {
    ledger: Arc<RefreshCleanLedger>,
    key: (String, String, u64),
}

impl Drop for TableRefreshClaimGuard {
    fn drop(&mut self) {
        self.ledger.in_flight.lock().remove(&self.key);
    }
}

impl RefreshCleanLedger {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(16),
            clean: Mutex::new(HashMap::new()),
            in_flight: Mutex::new(HashSet::new()),
        }
    }

    pub fn init_global() {
        GlobalInstance::set(Arc::new(Self::new(DEFAULT_CLEAN_LEDGER_CAPACITY)));
    }

    pub fn instance() -> Arc<Self> {
        if let Some(inst) = GlobalInstance::try_get::<Arc<Self>>() {
            return inst;
        }
        static FALLBACK: LazyLock<Arc<RefreshCleanLedger>> =
            LazyLock::new(|| Arc::new(RefreshCleanLedger::new(DEFAULT_CLEAN_LEDGER_CAPACITY)));
        FALLBACK.clone()
    }

    /// Returns `true` when `(tenant, catalog, table_id)` was already verified 100% converged at
    /// `snapshot_location` under the exact same `digest`.
    pub fn is_known_clean(
        &self,
        tenant: &str,
        catalog: &str,
        table_id: u64,
        snapshot_location: &str,
        digest: u64,
    ) -> bool {
        let key = (tenant.to_string(), catalog.to_string(), table_id);
        self.clean.lock().get(&key).is_some_and(|stamp| {
            stamp.digest == digest && stamp.snapshot_location == snapshot_location
        })
    }

    /// Records that `(tenant, catalog, table_id)` has zero remaining refresh debt at `snapshot_location`.
    pub fn mark_clean(
        &self,
        tenant: &str,
        catalog: &str,
        table_id: u64,
        snapshot_location: String,
        digest: u64,
    ) {
        let mut guard = self.clean.lock();
        if guard.len() >= self.capacity {
            // Bounded eviction: drop roughly half the arbitrary entries rather than growing unbounded.
            let to_remove: Vec<_> = guard.keys().take(self.capacity / 2).cloned().collect();
            for k in to_remove {
                guard.remove(&k);
            }
        }
        guard.insert(
            (tenant.to_string(), catalog.to_string(), table_id),
            CleanStamp {
                snapshot_location,
                digest,
            },
        );
    }

    /// Attempts to claim `(tenant, catalog, table_id)` for multi-table batch scheduling so
    /// concurrent `REFRESH ALL` runs do not duplicate work on the same table at the same instant.
    pub fn try_claim_table(
        self: &Arc<Self>,
        tenant: &str,
        catalog: &str,
        table_id: u64,
    ) -> Option<TableRefreshClaimGuard> {
        let key = (tenant.to_string(), catalog.to_string(), table_id);
        if self.in_flight.lock().insert(key.clone()) {
            Some(TableRefreshClaimGuard {
                ledger: self.clone(),
                key,
            })
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_clean_ledger_invalidates_on_snapshot_or_digest_change() {
        let ledger = RefreshCleanLedger::new(32);
        assert!(!ledger.is_known_clean("t1", "default", 42, "1/42/_ss/snap1_v4.mpk", 1001));

        ledger.mark_clean(
            "t1",
            "default",
            42,
            "1/42/_ss/snap1_v4.mpk".to_string(),
            1001,
        );
        assert!(ledger.is_known_clean("t1", "default", 42, "1/42/_ss/snap1_v4.mpk", 1001));

        // Any new DML/INSERT changes snapshot_location -> automatic cache miss.
        assert!(!ledger.is_known_clean("t1", "default", 42, "1/42/_ss/snap2_v4.mpk", 1001));
        // Any DDL adding/replacing an index, stored column, or VC policy changes digest -> miss.
        assert!(!ledger.is_known_clean("t1", "default", 42, "1/42/_ss/snap1_v4.mpk", 2002));
        // Different tenant, catalog, or table_id -> miss.
        assert!(!ledger.is_known_clean("t2", "default", 42, "1/42/_ss/snap1_v4.mpk", 1001));
        assert!(!ledger.is_known_clean("t1", "other", 42, "1/42/_ss/snap1_v4.mpk", 1001));
    }

    #[test]
    fn test_clean_ledger_claim_guard_releases_on_drop() {
        let ledger = Arc::new(RefreshCleanLedger::new(32));
        let guard = ledger.try_claim_table("t1", "default", 7);
        assert!(guard.is_some());
        assert!(ledger.try_claim_table("t1", "default", 7).is_none());
        assert!(ledger.try_claim_table("t2", "default", 7).is_some());
        assert!(ledger.try_claim_table("t1", "default", 8).is_some());
        drop(guard);
        assert!(ledger.try_claim_table("t1", "default", 7).is_some());
    }

    #[test]
    fn test_clean_ledger_respects_capacity_bound() {
        let ledger = RefreshCleanLedger::new(16);
        for id in 0..40u64 {
            ledger.mark_clean("t1", "default", id, format!("snap_{id}"), 99);
        }
        assert!(ledger.clean.lock().len() <= 16);
        assert!(ledger.is_known_clean("t1", "default", 39, "snap_39", 99));
    }
}
