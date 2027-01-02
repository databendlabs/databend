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

//! Symmetric concrete storage-engine classification for execution and DDL/DML dispatch.
//!
//! Upper layers (`databend-query` interpreters and physical-plan builders) match
//! [`StorageTable::from_table`] exhaustively instead of chaining ad-hoc `if let`
//! downcasts or engine-name string checks, keeping `FuseTable`, `IcebergTable`,
//! `PaimonTable`, and future catalog engines on equal footing.

use databend_common_catalog::table::Table;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_iceberg::IcebergTable;
use databend_common_storages_paimon::PaimonTable;

/// Peer view over a concrete [`Table`] implementation.
pub enum StorageTable<'a> {
    Fuse(&'a FuseTable),
    Iceberg(&'a IcebergTable),
    Paimon(&'a PaimonTable),
    Other(&'a dyn Table),
}

impl<'a> StorageTable<'a> {
    /// Classifies `table` into its concrete storage engine variant in one pass.
    pub fn from_table(table: &'a dyn Table) -> Self {
        let any = table.as_any();
        if let Some(fuse) = any.downcast_ref::<FuseTable>() {
            Self::Fuse(fuse)
        } else if let Some(iceberg) = any.downcast_ref::<IcebergTable>() {
            Self::Iceberg(iceberg)
        } else if let Some(paimon) = any.downcast_ref::<PaimonTable>() {
            Self::Paimon(paimon)
        } else {
            Self::Other(table)
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_meta_app::schema::TableIdent;
    use databend_common_meta_app::schema::TableInfo;
    use databend_common_meta_app::schema::TableMeta;
    use databend_common_storages_basic::NullTable;

    use super::StorageTable;

    #[test]
    fn test_storage_table_classifies_non_lakehouse_table_as_other() {
        let info = TableInfo {
            ident: TableIdent::new(1, 1),
            desc: "'default'.'t_null'".to_string(),
            name: "t_null".to_string(),
            meta: TableMeta {
                engine: "NULL".to_string(),
                ..Default::default()
            },
            ..Default::default()
        };
        let tbl = NullTable::try_create(info).unwrap();
        assert!(matches!(
            StorageTable::from_table(tbl.as_ref()),
            StorageTable::Other(other) if other.engine() == "NULL"
        ));
    }
}
