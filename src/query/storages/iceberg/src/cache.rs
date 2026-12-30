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

use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::schema::CatalogInfo;
use databend_storages_common_cache::CacheManager;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::IcebergTableCacheValue;
use databend_storages_common_cache::Reader;
use databend_storages_common_cache::TTLReader;
use databend_storages_common_cache::kinds;

use crate::IcebergTable;
use crate::credential::credential_refresh_at;

/// Loads an iceberg table by its `table_cache_key`.
pub struct IcebergTableLoader {
    catalog: Arc<dyn iceberg::Catalog>,
    info: Arc<CatalogInfo>,
}

pub type IcebergTableReader = TTLReader<IcebergTableLoader>;

pub(crate) const SEP_STR: &str = "\u{001f}";

/// The key includes the catalog id, which is new each time a catalog is created: a table loaded
/// by a dropped catalog keeps that catalog's storage credentials, so it must not be served to a
/// catalog created later under the same name.
pub(crate) fn table_cache_key(
    catalog_info: &CatalogInfo,
    database_name: &str,
    table_name: &str,
) -> String {
    format!(
        "{}{SEP_STR}{}{SEP_STR}{database_name}{SEP_STR}{table_name}",
        catalog_info.catalog_name(),
        catalog_info.id.catalog_id,
    )
}

fn parse_table_cache_key(cache_key: &str) -> Result<(&str, &str)> {
    let keys: Vec<&str> = cache_key.split(SEP_STR).collect();
    if keys.len() != 4 {
        return Err(ErrorCode::Internal(format!(
            "Invalid iceberg table cache key: {cache_key:?}"
        )));
    }
    Ok((keys[2], keys[3]))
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

        let credential_refresh_at = credential_refresh_at(iceberg.iceberg_table());
        Ok(IcebergTableCacheValue::new(
            Arc::new(iceberg),
            credential_refresh_at,
        ))
    }
}

pub fn iceberg_table_cache_reader(
    catalog: Arc<dyn iceberg::Catalog>,
    info: Arc<CatalogInfo>,
) -> IcebergTableReader {
    let cache = CacheManager::instance().cache::<kinds::iceberg::Table>();
    IcebergTableReader::new(
        cache,
        IcebergTableLoader { catalog, info },
        Duration::from_secs(600),
    )
}

#[cfg(test)]
mod tests {
    use databend_common_meta_app::schema::CatalogMeta;
    use databend_common_meta_app::schema::CatalogOption;
    use databend_common_meta_app::schema::catalog_id_ident::CatalogId;
    use databend_common_meta_app::schema::catalog_name_ident::CatalogNameIdent;
    use databend_common_meta_app::tenant::Tenant;

    use super::*;

    fn catalog_info(catalog_id: u64) -> CatalogInfo {
        CatalogInfo::new(
            CatalogNameIdent::new(Tenant::new_literal("test"), "iceberg_rest"),
            CatalogId::new(catalog_id),
            CatalogMeta {
                catalog_option: CatalogOption::Default,
                created_on: Default::default(),
            },
        )
    }

    #[test]
    fn test_table_cache_key_roundtrip() -> Result<()> {
        let cache_key = table_cache_key(&catalog_info(1), "db1", "tbl1");
        let (database_name, table_name) = parse_table_cache_key(&cache_key)?;
        assert_eq!(database_name, "db1");
        assert_eq!(table_name, "tbl1");
        Ok(())
    }

    /// A catalog dropped and created again under the same name gets a new id, so tables cached
    /// by the dropped one, with its storage credentials, are not served to the new one.
    #[test]
    fn test_table_cache_key_differs_for_recreated_catalog() {
        let dropped = table_cache_key(&catalog_info(1), "db1", "tbl1");
        let recreated = table_cache_key(&catalog_info(2), "db1", "tbl1");
        assert_ne!(dropped, recreated);
    }

    #[test]
    fn test_parse_invalid_table_cache_key() {
        let err = parse_table_cache_key("iceberg_rest\u{001f}db1\u{001f}tbl1").unwrap_err();
        assert!(err.message().contains("Invalid iceberg table cache key"));
    }
}
