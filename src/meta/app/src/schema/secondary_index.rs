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

//! The binding between a SECONDARY index and the hidden table that stores its data.
//!
//! `CREATE INDEX` registers, in one Meta transaction, the index definition on the base table
//! and a hidden Fuse table in the database of the base table. Each side names the other by ID:
//! the index option [`OPT_KEY_INDEX_TABLE_ID`] holds the ID of the hidden table, and the table
//! option [`OPT_KEY_SECONDARY_INDEX_OF`] of the hidden table holds the ID of the base table.
//! Both are decimal strings maintained by the system only.

use crate::schema::TableIndex;
use crate::schema::TableIndexType;
use crate::schema::TableMeta;

/// Index option of a SECONDARY index: the ID of its hidden table.
pub const OPT_KEY_INDEX_TABLE_ID: &str = "index_table_id";

/// Table option of a hidden index table: the ID of the table it indexes.
pub const OPT_KEY_SECONDARY_INDEX_OF: &str = "secondary_index_of";

/// Internal name of the hidden table of version `index_version` of an index on `table_id`.
pub fn secondary_index_table_name(table_id: u64, index_version: &str) -> String {
    format!("__secondary_index_{table_id}_{index_version}")
}

/// What automatic maintenance of the hidden table of a SECONDARY index is bound to: the
/// version of the index and its hidden table. Maintenance reaches the hidden table only
/// through it, by ID, and stops once the index is dropped or created again.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SecondaryIndexBinding {
    /// The base table.
    pub table_id: u64,
    pub index_name: String,
    pub index_version: String,
    pub index_table_id: u64,
}

impl TableIndex {
    /// The ID of the hidden table of a SECONDARY index, from [`OPT_KEY_INDEX_TABLE_ID`].
    pub fn index_table_id(&self) -> Result<u64, String> {
        if self.index_type != TableIndexType::Secondary {
            return Err(format!("index {} is not a SECONDARY index", self.name));
        }
        let value = self
            .options
            .get(OPT_KEY_INDEX_TABLE_ID)
            .ok_or_else(|| format!("index {} has no option {OPT_KEY_INDEX_TABLE_ID}", self.name))?;
        value.parse::<u64>().map_err(|_| {
            format!(
                "index {} has an invalid option {OPT_KEY_INDEX_TABLE_ID}: '{value}'",
                self.name
            )
        })
    }
}

impl TableMeta {
    /// Whether this is the hidden table of a SECONDARY index, of any table.
    pub fn is_secondary_index_table(&self) -> bool {
        self.options.contains_key(OPT_KEY_SECONDARY_INDEX_OF)
    }

    /// Whether this is the hidden table of a SECONDARY index of the table `table_id`.
    pub fn is_secondary_index_table_of(&self, table_id: u64) -> bool {
        self.options
            .get(OPT_KEY_SECONDARY_INDEX_OF)
            .is_some_and(|owner| *owner == table_id.to_string())
    }
}
