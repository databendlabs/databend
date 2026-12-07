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

use databend_common_cache::Cache;
use databend_common_cache::LruCache;
use databend_common_cache::MemSized;
use databend_common_meta_app::schema::TableIdHint;
use databend_common_meta_app::schema::TableNameIdent;
use parking_lot::Mutex;

/// The ids table names last resolved to, which `TableApi::get_table_with_db` checks in one
/// meta-service round trip instead of resolving the names again.
///
/// A hint is never trusted: an outdated one, after a rename, drop, or replace on any node, costs
/// the round trips the lookup would take without it and is then replaced.
pub struct TableIdHints {
    hints: Mutex<LruCache<String, CachedHint>>,
}

struct CachedHint(TableIdHint);

impl MemSized for CachedHint {
    fn mem_bytes(&self) -> usize {
        size_of::<TableIdHint>()
    }
}

impl TableIdHints {
    /// About 100 bytes an entry.
    const CAPACITY: usize = 16 * 1024;

    pub fn new() -> Self {
        Self::with_capacity(Self::CAPACITY)
    }

    fn with_capacity(capacity: usize) -> Self {
        Self {
            hints: Mutex::new(LruCache::with_items_capacity(capacity)),
        }
    }

    pub fn get(&self, name: &TableNameIdent) -> Option<TableIdHint> {
        self.hints.lock().get(&Self::key(name)).map(|hint| hint.0)
    }

    /// Records what `name` resolved to; `None` when it resolved to no table.
    pub fn set(&self, name: &TableNameIdent, hint: Option<TableIdHint>) {
        let key = Self::key(name);
        let mut hints = self.hints.lock();
        match hint {
            Some(hint) => {
                hints.insert(key, CachedHint(hint));
            }
            None => {
                hints.pop(&key);
            }
        }
    }

    fn key(name: &TableNameIdent) -> String {
        // A name may hold any character but NUL.
        format!(
            "{}\0{}\0{}",
            name.tenant.tenant_name(),
            name.db_name,
            name.table_name
        )
    }
}

impl Default for TableIdHints {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use databend_common_meta_app::schema::TableIdHint;
    use databend_common_meta_app::schema::TableNameIdent;
    use databend_common_meta_app::tenant::Tenant;

    use super::TableIdHints;

    #[test]
    fn test_table_id_hints() {
        let tenant = Tenant::new_literal("tenant");
        let name = |db: &str, table: &str| TableNameIdent::new(tenant.clone(), db, table);
        let hint = |db_id, table_id| TableIdHint { db_id, table_id };
        let hints = TableIdHints::with_capacity(2);

        assert_eq!(hints.get(&name("db", "t")), None);
        hints.set(&name("db", "t"), Some(hint(1, 2)));
        assert_eq!(hints.get(&name("db", "t")), Some(hint(1, 2)));
        // The names are not joined ambiguously.
        assert_eq!(hints.get(&name("dbt", "")), None);
        assert_eq!(hints.get(&name("db", "T")), None);

        hints.set(&name("db", "t"), Some(hint(1, 3)));
        assert_eq!(hints.get(&name("db", "t")), Some(hint(1, 3)));
        hints.set(&name("db", "t"), None);
        assert_eq!(hints.get(&name("db", "t")), None);

        // The least recently used hint is evicted.
        hints.set(&name("db", "a"), Some(hint(1, 4)));
        hints.set(&name("db", "b"), Some(hint(1, 5)));
        assert_eq!(hints.get(&name("db", "a")), Some(hint(1, 4)));
        hints.set(&name("db", "c"), Some(hint(1, 6)));
        assert_eq!(hints.get(&name("db", "b")), None);
        assert_eq!(hints.get(&name("db", "a")), Some(hint(1, 4)));
        assert_eq!(hints.get(&name("db", "c")), Some(hint(1, 6)));
    }
}
