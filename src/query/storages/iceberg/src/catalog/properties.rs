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

//! Apache Iceberg table property updates and format-version upgrades (`ALTER TABLE ... SET OPTIONS`
//! and `ALTER TABLE ... UNSET OPTIONS`) via atomic catalog [`TableUpdate`] commits.

use std::collections::BTreeMap;
use std::collections::HashMap;

use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use iceberg::TableRequirement;
use iceberg::TableUpdate;
use iceberg::spec::TableMetadata;
use iceberg::spec::TableProperties;

use super::commit_client::CatalogInfoCommitBackend;
use super::commit_client::IcebergCommitBackend;
use crate::IcebergTable;
use crate::meta::cache::evict_table_cache_cluster;
use crate::meta::cache::invalidate_table_statistics;
use crate::meta::lineage::FORMAT_VERSION_PROP;
use crate::meta::lineage::format_version_number;
use crate::meta::lineage::parse_format_version;
use crate::meta::sort_order::SORT_ORDER_PROP;
use crate::meta::sort_order::extract_sort_order_property;
use crate::meta::sort_order::is_sort_order_key;
use crate::write::rolling_writer::build_parquet_writer_properties;

fn is_format_version_key(key: &str) -> bool {
    key.eq_ignore_ascii_case(FORMAT_VERSION_PROP) || key.eq_ignore_ascii_case("format_version")
}

/// Validates and plans Iceberg [`TableUpdate`]s for `ALTER TABLE ... SET OPTIONS (...)`,
/// converting `'format-version' = '2' | '3'` into `TableUpdate::UpgradeFormatVersion` and
/// rejecting format-version downgrades or invalid writer properties.
pub(crate) fn plan_set_table_properties(
    metadata: &TableMetadata,
    options: &BTreeMap<String, String>,
) -> Result<Vec<TableUpdate>> {
    let mut target_format_version = None;
    let mut set_props = HashMap::new();

    for (raw_key, raw_val) in options {
        let key = raw_key.trim().trim_matches(['"', '`']);
        if key.is_empty() {
            return Err(ErrorCode::TableOptionInvalid(
                "Iceberg table property name must not be empty".to_string(),
            ));
        }
        if is_format_version_key(key) {
            let requested = parse_format_version(raw_val)?;
            if requested < metadata.format_version() {
                return Err(ErrorCode::TableOptionInvalid(format!(
                    "Cannot downgrade Iceberg table `{FORMAT_VERSION_PROP}` from {} to {}",
                    format_version_number(metadata.format_version()),
                    format_version_number(requested)
                )));
            }
            if requested > metadata.format_version() {
                target_format_version = Some(requested);
            }
            continue;
        }
        set_props.insert(key.to_string(), raw_val.clone());
    }

    let target_sort_order =
        extract_sort_order_property(&mut set_props, metadata.current_schema().as_ref())?;

    if !set_props.is_empty() {
        let mut merged = metadata.properties().clone();
        merged.extend(set_props.iter().map(|(k, v)| (k.clone(), v.clone())));
        let _ = build_parquet_writer_properties(&merged)?;
        if let Some(target_bytes) =
            merged.get(TableProperties::PROPERTY_WRITE_TARGET_FILE_SIZE_BYTES)
        {
            let parsed = target_bytes.trim().parse::<usize>().map_err(|e| {
                ErrorCode::TableOptionInvalid(format!(
                    "Invalid Iceberg `{}`='{target_bytes}': {e}",
                    TableProperties::PROPERTY_WRITE_TARGET_FILE_SIZE_BYTES
                ))
            })?;
            if parsed == 0 {
                return Err(ErrorCode::TableOptionInvalid(format!(
                    "Iceberg `{}` must be > 0",
                    TableProperties::PROPERTY_WRITE_TARGET_FILE_SIZE_BYTES
                )));
            }
        }
    }

    let mut updates = Vec::new();
    if let Some(format_version) = target_format_version {
        updates.push(TableUpdate::UpgradeFormatVersion { format_version });
    }
    if let Some(sort_order) = target_sort_order {
        if sort_order.is_unsorted() {
            updates.push(TableUpdate::SetDefaultSortOrder { sort_order_id: 0 });
        } else {
            updates.push(TableUpdate::AddSortOrder { sort_order });
            updates.push(TableUpdate::SetDefaultSortOrder { sort_order_id: -1 });
        }
    }
    if !set_props.is_empty() {
        updates.push(TableUpdate::SetProperties { updates: set_props });
    }
    Ok(updates)
}

/// Validates and plans Iceberg [`TableUpdate`]s for `ALTER TABLE ... UNSET OPTIONS (...)`.
pub(crate) fn plan_unset_table_properties(keys: &[String]) -> Result<Vec<TableUpdate>> {
    let mut removals = Vec::with_capacity(keys.len());
    for raw_key in keys {
        let key = raw_key.trim().trim_matches(['"', '`']);
        if key.is_empty() {
            return Err(ErrorCode::TableOptionInvalid(
                "Iceberg table property name must not be empty".to_string(),
            ));
        }
        if is_format_version_key(key) {
            return Err(ErrorCode::TableOptionInvalid(format!(
                "Iceberg `{FORMAT_VERSION_PROP}` cannot be unset"
            )));
        }
        if is_sort_order_key(key) {
            return Err(ErrorCode::TableOptionInvalid(format!(
                "Use `SET OPTIONS ('{SORT_ORDER_PROP}' = 'unsorted')` to clear Iceberg sort order"
            )));
        }
        if !removals.iter().any(|existing: &String| existing == key) {
            removals.push(key.to_string());
        }
    }
    if removals.is_empty() {
        return Ok(Vec::new());
    }
    Ok(vec![TableUpdate::RemoveProperties { removals }])
}

impl IcebergTable {
    pub async fn set_table_properties(&self, options: &BTreeMap<String, String>) -> Result<()> {
        if self.snapshot_id.is_some() {
            return Err(ErrorCode::TableEngineNotSupported(
                "ALTER TABLE SET OPTIONS is not supported on a time-travel Iceberg table snapshot"
                    .to_string(),
            ));
        }
        let options = options.clone();
        self.commit_property_updates("SET OPTIONS", move |meta| {
            plan_set_table_properties(meta, &options)
        })
        .await
    }

    pub async fn unset_table_properties(&self, keys: &[String]) -> Result<()> {
        if self.snapshot_id.is_some() {
            return Err(ErrorCode::TableEngineNotSupported(
                "ALTER TABLE UNSET OPTIONS is not supported on a time-travel Iceberg table snapshot"
                    .to_string(),
            ));
        }
        let keys = keys.to_vec();
        self.commit_property_updates("UNSET OPTIONS", move |_meta| {
            plan_unset_table_properties(&keys)
        })
        .await
    }

    async fn commit_property_updates<F>(&self, op_name: &'static str, build: F) -> Result<()>
    where F: FnOnce(&TableMetadata) -> Result<Vec<TableUpdate>> + Send + 'static {
        let catalog = self.catalog().clone();
        let catalog_info = self.get_table_info().catalog_info.clone();
        let bound_uuid = self.table.metadata().uuid();
        let db_name = self.table.identifier().namespace().to_url_string();
        let table_name = self.table.identifier().name().to_string();

        GlobalQueryRuntime::run("IcebergTable::commit_property_updates", async move {
            let latest = Self::load_iceberg_table(catalog, &db_name, &table_name).await?;
            let meta = latest.metadata();
            if meta.uuid() != bound_uuid {
                return Err(ErrorCode::UnknownTable(format!(
                    "Iceberg table '{db_name}.{table_name}' was dropped and recreated concurrently"
                )));
            }
            let updates = build(meta)?;
            if updates.is_empty() {
                return Ok(());
            }
            let requirements = vec![TableRequirement::UuidMatch { uuid: meta.uuid() }];
            let table_uuid = meta.uuid();
            let committer = CatalogInfoCommitBackend(catalog_info.clone());
            committer
                .commit_updates(&latest, requirements, updates)
                .await
                .map_err(|err| {
                    ErrorCode::AlterTableError(format!(
                        "Failed to commit Iceberg {op_name} on '{db_name}.{table_name}': {}",
                        err.message()
                    ))
                })?;
            invalidate_table_statistics(table_uuid);
            evict_table_cache_cluster(&catalog_info, &db_name, &table_name).await;
            Ok(())
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use iceberg::spec::FormatVersion;
    use iceberg::spec::NestedField;
    use iceberg::spec::PartitionSpec;
    use iceberg::spec::PrimitiveType;
    use iceberg::spec::Schema;
    use iceberg::spec::SortOrder;
    use iceberg::spec::TableMetadataBuilder;
    use iceberg::spec::Type;

    use super::*;

    fn make_metadata(ver: FormatVersion) -> TableMetadata {
        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();
        TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "s3://b/wh/t".to_string(),
            ver,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata
    }

    #[test]
    fn test_plan_set_and_unset_table_properties_handles_v3_upgrade_and_guards_downgrade() {
        let v2_meta = make_metadata(FormatVersion::V2);
        let updates = plan_set_table_properties(
            &v2_meta,
            &BTreeMap::from([
                ("format-version".to_string(), "3".to_string()),
                (
                    "write.parquet.compression-codec".to_string(),
                    "zstd".to_string(),
                ),
            ]),
        )
        .unwrap();
        assert_eq!(updates.len(), 2);
        assert!(matches!(updates[0], TableUpdate::UpgradeFormatVersion {
            format_version: FormatVersion::V3
        }));

        // Setting same format-version = 2 produces no redundant UpgradeFormatVersion update.
        let noop_ver = plan_set_table_properties(
            &v2_meta,
            &BTreeMap::from([("format-version".to_string(), "2".to_string())]),
        )
        .unwrap();
        assert!(noop_ver.is_empty());

        // Downgrading v3 -> v2 must fail closed.
        let v3_meta = make_metadata(FormatVersion::V3);
        assert!(
            plan_set_table_properties(
                &v3_meta,
                &BTreeMap::from([("format-version".to_string(), "2".to_string())]),
            )
            .is_err()
        );

        // Invalid compression codec must fail closed before catalog commit.
        assert!(
            plan_set_table_properties(
                &v3_meta,
                &BTreeMap::from([(
                    "write.parquet.compression-codec".to_string(),
                    "bogus".to_string()
                )]),
            )
            .is_err()
        );

        // Unsetting format-version is rejected; unsetting ordinary properties succeeds.
        assert!(plan_unset_table_properties(&["format-version".to_string()]).is_err());
        let unset =
            plan_unset_table_properties(&["write.parquet.compression-codec".to_string()]).unwrap();
        assert_eq!(unset, vec![TableUpdate::RemoveProperties {
            removals: vec!["write.parquet.compression-codec".to_string()],
        }]);
    }
}
