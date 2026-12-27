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

use std::collections::hash_map::DefaultHasher;
use std::collections::*;
use std::hash::*;
use std::sync::*;

use databend_common_base::base::GlobalInstance;
use databend_common_catalog::table::Table;
use databend_common_meta_app::schema::TableIndexType;
use parking_lot::Mutex;

use crate::FuseTable;
use crate::operations::stored_column::stored_sql;
use crate::operations::virtual_column::virtual_column_source_fields;

const DEFAULT_CAPACITY: usize = 65_536;
type TableKey = (String, String, u64);

pub fn compute_refresh_digest(
    table: &FuseTable,
    vector_threshold: usize,
    allow_stored: bool,
    allow_virtual: bool,
) -> Option<u64> {
    let schema = table.schema();
    let (mut h, mut any, mut has_vec) = (DefaultHasher::new(), false, false);
    if allow_stored {
        for f in schema.fields() {
            if let Some(sql) = stored_sql(f) {
                any = true;
                (1u8, f.column_id(), f.data_type().to_string(), sql).hash(&mut h);
            }
        }
    }
    for (name, idx) in &table.get_table_info().meta.indexes {
        if idx.index_type != TableIndexType::Bloom {
            any = true;
            has_vec |= idx.index_type == TableIndexType::Vector;
            (
                2u8,
                name,
                idx.index_type.clone() as u8,
                &idx.version,
                &idx.column_ids,
            )
                .hash(&mut h);
            idx.options.iter().for_each(|kv| kv.hash(&mut h));
        }
    }
    if has_vec {
        let t = table.get_block_thresholds();
        vector_threshold.hash(&mut h);
        (t.max_rows_per_block, t.min_rows_per_block).hash(&mut h);
        (t.max_bytes_per_block, t.min_bytes_per_block).hash(&mut h);
        (t.max_compressed_per_block, t.min_compressed_per_block).hash(&mut h);
    }
    if allow_virtual && table.enable_virtual_column() {
        let (_, vars) = virtual_column_source_fields(&schema);
        if !vars.is_empty() {
            any = true;
            let p = table.virtual_column_layout_policy();
            (3u8, p.max_direct_columns, p.max_path_statistics).hash(&mut h);
            for i in vars {
                schema.field(i).column_id().hash(&mut h);
            }
        }
    }
    any.then(|| h.finish())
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
    pub fn is_known_clean(&self, tenant: &str, cat: &str, id: u64, loc: &str, digest: u64) -> bool {
        self.clean
            .lock()
            .get(&(tenant.into(), cat.into(), id))
            .is_some_and(|(l, d)| *d == digest && l == loc)
    }
    pub fn mark_clean(&self, tenant: &str, cat: &str, id: u64, loc: String, digest: u64) {
        let mut g = self.clean.lock();
        if g.len() >= self.capacity {
            let evict: Vec<_> = g.keys().take(self.capacity / 2).cloned().collect();
            for k in evict {
                g.remove(&k);
            }
        }
        g.insert((tenant.into(), cat.into(), id), (loc, digest));
    }
    pub fn try_claim_table(
        self: &Arc<Self>,
        tenant: &str,
        cat: &str,
        id: u64,
    ) -> Option<TableRefreshClaimGuard> {
        let key = (tenant.into(), cat.into(), id);
        self.in_flight
            .lock()
            .insert(key.clone())
            .then(|| TableRefreshClaimGuard {
                ledger: self.clone(),
                key,
            })
    }
}
