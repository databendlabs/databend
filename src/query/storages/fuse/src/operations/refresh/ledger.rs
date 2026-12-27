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

const DEFAULT_CAPACITY: usize = 65_536;
type TableKey = (String, String, u64);

/// Identifies the derived data that a refresh of all components builds for `table`; `None` if
/// it has none.
pub fn compute_refresh_digest(table: &FuseTable, vector_threshold: usize) -> Option<u64> {
    let schema = table.schema();
    let mut hasher = DefaultHasher::new();
    let mut has_any = false;
    let mut has_vector_index = false;

    for field in schema.fields() {
        if let Some(sql) = stored_sql(field) {
            has_any = true;
            (1u8, field.column_id(), field.data_type().to_string(), sql).hash(&mut hasher);
        }
    }
    for (name, index) in &table.get_table_info().meta.indexes {
        if index.index_type != TableIndexType::Bloom {
            has_any = true;
            has_vector_index |= index.index_type == TableIndexType::Vector;
            (
                2u8,
                name,
                index.index_type.clone() as u8,
                &index.version,
                &index.column_ids,
            )
                .hash(&mut hasher);
            for option in &index.options {
                option.hash(&mut hasher);
            }
        }
    }
    if has_vector_index {
        let thresholds = table.get_block_thresholds();
        vector_threshold.hash(&mut hasher);
        (
            thresholds.max_rows_per_block,
            thresholds.min_rows_per_block,
            thresholds.max_bytes_per_block,
            thresholds.min_bytes_per_block,
            thresholds.max_compressed_per_block,
            thresholds.min_compressed_per_block,
        )
            .hash(&mut hasher);
    }
    if table.enable_virtual_column() {
        let (_, variant_indices) = virtual_column_source_fields(&schema);
        if !variant_indices.is_empty() {
            has_any = true;
            let policy = table.virtual_column_layout_policy();
            (3u8, policy.max_direct_columns, policy.max_path_statistics).hash(&mut hasher);
            for index in variant_indices {
                schema.field(index).column_id().hash(&mut hasher);
            }
        }
    }
    has_any.then(|| hasher.finish())
}

pub struct RefreshCleanLedger {
    capacity: usize,
    clean: Mutex<HashMap<TableKey, (String, u64)>>,
    in_flight: Mutex<HashSet<TableKey>>,
}

pub struct TableRefreshClaimGuard {
    ledger: Arc<RefreshCleanLedger>,
    key: TableKey,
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
        GlobalInstance::set(Arc::new(Self::new(DEFAULT_CAPACITY)));
    }

    pub fn instance() -> Arc<Self> {
        static FALLBACK: LazyLock<Arc<RefreshCleanLedger>> =
            LazyLock::new(|| Arc::new(RefreshCleanLedger::new(DEFAULT_CAPACITY)));
        GlobalInstance::try_get::<Arc<Self>>().unwrap_or_else(|| FALLBACK.clone())
    }

    pub fn is_known_clean(
        &self,
        tenant: &str,
        catalog: &str,
        table_id: u64,
        snapshot_loc: &str,
        digest: u64,
    ) -> bool {
        self.clean
            .lock()
            .get(&(tenant.into(), catalog.into(), table_id))
            .is_some_and(|(loc, recorded_digest)| *recorded_digest == digest && loc == snapshot_loc)
    }

    pub fn mark_clean(
        &self,
        tenant: &str,
        catalog: &str,
        table_id: u64,
        snapshot_loc: String,
        digest: u64,
    ) {
        let mut clean = self.clean.lock();
        if clean.len() >= self.capacity {
            let evict: Vec<_> = clean.keys().take(self.capacity / 2).cloned().collect();
            for key in evict {
                clean.remove(&key);
            }
        }
        clean.insert(
            (tenant.into(), catalog.into(), table_id),
            (snapshot_loc, digest),
        );
    }

    pub fn try_claim_table(
        self: &Arc<Self>,
        tenant: &str,
        catalog: &str,
        table_id: u64,
    ) -> Option<TableRefreshClaimGuard> {
        let key = (tenant.into(), catalog.into(), table_id);
        self.in_flight
            .lock()
            .insert(key.clone())
            .then(|| TableRefreshClaimGuard {
                ledger: self.clone(),
                key,
            })
    }
}
