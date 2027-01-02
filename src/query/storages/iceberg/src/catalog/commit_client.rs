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

//! Atomic Iceberg metadata commits (`Vec<TableRequirement>` + `Vec<TableUpdate>`) dispatcher and
//! metadata staging across REST, AWS Glue, and AWS S3 Tables catalogs.

use std::str::FromStr;
use std::sync::Arc;

use async_trait::async_trait;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::schema::CatalogInfo;
use databend_common_meta_app::schema::CatalogOption;
use databend_common_meta_app::schema::IcebergCatalogOption;
use databend_common_storage::StorageSecurityRegistry;
use iceberg::MetadataLocation;
use iceberg::TableRequirement;
use iceberg::TableUpdate;
use iceberg::spec::FormatVersion;
use iceberg::spec::TableMetadata;

use super::aws_commit::commit_glue_table;
use super::aws_commit::commit_s3tables_table;
use super::builder::catalog_props;
use super::builder::ensure_secure_catalog_option;
use super::rest_catalog::commit_rest_table;

#[async_trait]
pub(crate) trait IcebergCommitBackend: Send + Sync {
    async fn commit_updates(
        &self,
        table: &iceberg::table::Table,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> Result<iceberg::table::Table>;
}

pub(crate) struct CatalogInfoCommitBackend(pub Arc<CatalogInfo>);

#[async_trait]
impl IcebergCommitBackend for CatalogInfoCommitBackend {
    async fn commit_updates(
        &self,
        table: &iceberg::table::Table,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> Result<iceberg::table::Table> {
        let CatalogOption::Iceberg(opt) = &self.0.meta.catalog_option else {
            return Err(ErrorCode::Internal(
                "Expected IcebergCatalogOption on Iceberg table commit".to_string(),
            ));
        };
        let allow_insecure = StorageSecurityRegistry::allow_insecure();
        ensure_secure_catalog_option(opt, allow_insecure).map_err(|err| {
            ErrorCode::StorageInsecure(format!(
                "iceberg catalog `{}`: {}",
                self.0.name_ident.catalog_name,
                err.message()
            ))
        })?;
        let props = catalog_props(opt, allow_insecure)?;

        match opt {
            IcebergCatalogOption::Rest(_) => {
                commit_rest_table(table, &props, requirements, updates).await
            }
            IcebergCatalogOption::Glue(glue) => {
                commit_glue_table(table, &glue.address, &props, requirements, updates).await
            }
            IcebergCatalogOption::Storage(s3tables) => {
                commit_s3tables_table(
                    table,
                    &s3tables.address,
                    &s3tables.table_bucket_arn,
                    &props,
                    requirements,
                    updates,
                )
                .await
            }
            IcebergCatalogOption::Hms(_) => Err(ErrorCode::TableEngineNotSupported(
                "Hive Metastore Iceberg catalog does not support table updates".to_string(),
            )),
        }
    }
}

pub(super) fn normalize_v3_metadata_json(meta_json: &mut serde_json::Value) {
    let Some(obj) = meta_json.as_object_mut() else {
        return;
    };
    if obj
        .get("format-version")
        .and_then(serde_json::Value::as_i64)
        != Some(3)
    {
        return;
    }
    obj.entry("next-row-id")
        .or_insert_with(|| serde_json::json!(0));
    if let Some(snaps) = obj
        .get_mut("snapshots")
        .and_then(serde_json::Value::as_array_mut)
    {
        for snap in snaps {
            if let Some(snap_obj) = snap.as_object_mut() {
                snap_obj
                    .entry("first-row-id")
                    .or_insert_with(|| serde_json::json!(0));
                snap_obj
                    .entry("added-rows")
                    .or_insert_with(|| serde_json::json!(0));
            }
        }
    }
}

fn prepare_metadata_for_v3_upgrade(metadata: &TableMetadata) -> Result<TableMetadata> {
    let v2_metadata = if metadata.format_version() == FormatVersion::V1 {
        metadata
            .clone()
            .into_builder(None)
            .upgrade_format_version(FormatVersion::V2)
            .map_err(|e| ErrorCode::Internal(format!("Failed to stage v1->v2 metadata: {e:?}")))?
            .build()
            .map_err(|e| ErrorCode::Internal(format!("Failed to build staged v2 metadata: {e:?}")))?
            .metadata
    } else {
        metadata.clone()
    };

    let mut json = serde_json::to_value(&v2_metadata).map_err(|e| {
        ErrorCode::Internal(format!("Failed to serialize pre-v3 Iceberg metadata: {e}"))
    })?;
    if let Some(obj) = json.as_object_mut() {
        obj.insert("format-version".to_string(), serde_json::json!(3));
    }
    normalize_v3_metadata_json(&mut json);
    serde_json::from_value(json).map_err(|e| {
        ErrorCode::Internal(format!(
            "Failed to deserialize upgraded Iceberg v3 metadata: {e}"
        ))
    })
}

pub(crate) const COMMIT_CONFLICT_MARKER: &str = "Iceberg commit conflict";

pub(crate) fn is_retryable_commit_conflict(err: &ErrorCode) -> bool {
    let msg = err.message();
    msg.contains(COMMIT_CONFLICT_MARKER)
        || msg.contains("ConcurrentModificationException")
        || msg.contains("ConflictException")
        || msg.contains("changed concurrently")
        || msg.contains("CommitFailed")
}

pub(crate) fn apply_table_updates(
    table: &iceberg::table::Table,
    requirements: &[TableRequirement],
    updates: Vec<TableUpdate>,
) -> Result<iceberg::table::Table> {
    for req in requirements {
        req.check(Some(table.metadata())).map_err(|e| {
            ErrorCode::Internal(format!(
                "{COMMIT_CONFLICT_MARKER}: requirement check failed: {e:?}"
            ))
        })?;
    }

    let upgrades_to_v3 = table.metadata().format_version() < FormatVersion::V3
        && updates.iter().any(|u| {
            matches!(u, TableUpdate::UpgradeFormatVersion {
                format_version: FormatVersion::V3
            })
        });
    let base_metadata = if upgrades_to_v3 {
        prepare_metadata_for_v3_upgrade(table.metadata())?
    } else {
        table.metadata().clone()
    };

    let current_loc = table.metadata_location().map(str::to_string);
    let mut builder = base_metadata.into_builder(current_loc.clone());
    for update in updates {
        builder = update
            .apply(builder)
            .map_err(|e| ErrorCode::Internal(format!("Iceberg metadata update failed: {e:?}")))?;
    }
    let metadata = Arc::new(
        builder
            .build()
            .map_err(|e| ErrorCode::Internal(format!("Failed to finalize metadata: {e:?}")))?
            .metadata,
    );

    let mut tbl_builder = iceberg::table::Table::builder()
        .identifier(table.identifier().clone())
        .metadata(metadata)
        .file_io(table.file_io().clone());
    if let Some(cur) = &current_loc {
        let next_loc = MetadataLocation::from_str(cur)
            .map_err(|e| ErrorCode::Internal(format!("Invalid metadata location '{cur}': {e:?}")))?
            .with_next_version()
            .to_string();
        tbl_builder = tbl_builder.metadata_location(next_loc);
    }
    tbl_builder
        .build()
        .map_err(|e| ErrorCode::Internal(format!("Failed to build staged Iceberg table: {e:?}")))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use iceberg::Error as IcebergError;
    use iceberg::ErrorKind as IcebergErrorKind;
    use iceberg::NamespaceIdent;
    use iceberg::TableIdent;
    use iceberg::io::FileIOBuilder;
    use iceberg::spec::MAIN_BRANCH;
    use iceberg::spec::NestedField;
    use iceberg::spec::Operation;
    use iceberg::spec::PartitionSpec;
    use iceberg::spec::PrimitiveType;
    use iceberg::spec::Schema;
    use iceberg::spec::Snapshot;
    use iceberg::spec::SortOrder;
    use iceberg::spec::Summary;
    use iceberg::spec::TableMetadataBuilder;
    use iceberg::spec::Type as IcebergType;

    use super::*;
    use crate::catalog::rest_catalog::is_unnormalized_v3_rest_metadata_err;
    use crate::catalog::rest_catalog::parse_normalized_rest_load_table_response;

    #[test]
    fn test_apply_table_updates_upgrades_v2_with_historical_snapshots_to_v3_and_normalizes_rest() {
        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "id", IcebergType::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap();
        let v2_snap = Snapshot::builder()
            .with_snapshot_id(101)
            .with_sequence_number(1)
            .with_timestamp_ms(1_700_000_000_000)
            .with_manifest_list("memory:///wh/db/t/metadata/snap-101.avro")
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::from([(
                    "total-records".to_string(),
                    "5".to_string(),
                )]),
            })
            .with_schema_id(0)
            .build();
        let v2_meta = TableMetadataBuilder::new(
            schema,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "memory:///wh/db/t".to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .set_branch_snapshot(v2_snap, MAIN_BRANCH)
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        let table = iceberg::table::Table::builder()
            .identifier(TableIdent::new(
                NamespaceIdent::new("db".to_string()),
                "t".to_string(),
            ))
            .metadata(Arc::new(v2_meta))
            .metadata_location(
                "memory:///wh/db/t/metadata/00001-00000000-0000-0000-0000-000000000001.metadata.json",
            )
            .file_io(FileIOBuilder::new("memory").build().unwrap())
            .build()
            .unwrap();

        let staged = apply_table_updates(
            &table,
            &[TableRequirement::UuidMatch {
                uuid: table.metadata().uuid(),
            }],
            vec![TableUpdate::UpgradeFormatVersion {
                format_version: FormatVersion::V3,
            }],
        )
        .unwrap();

        assert_eq!(staged.metadata().format_version(), FormatVersion::V3);
        let parsed: TableMetadata =
            serde_json::from_str(&serde_json::to_string(staged.metadata()).unwrap()).unwrap();
        assert_eq!(
            parsed.snapshot_by_id(101).unwrap().row_range(),
            Some((0, 0))
        );

        let mut raw_meta_json = serde_json::to_value(table.metadata()).unwrap();
        raw_meta_json["format-version"] = serde_json::json!(3);
        raw_meta_json["next-row-id"] = serde_json::json!(0);
        let raw_err = serde_json::from_value::<TableMetadata>(raw_meta_json.clone()).unwrap_err();
        let ice_err = IcebergError::new(
            IcebergErrorKind::Unexpected,
            "Failed to parse response from rest catalog server",
        )
        .with_source(raw_err);
        assert!(is_unnormalized_v3_rest_metadata_err(&ice_err));

        let loaded = parse_normalized_rest_load_table_response(serde_json::json!({
            "metadata-location": "memory:///wh/db/t/metadata/00002.metadata.json",
            "metadata": raw_meta_json,
            "config": { "s3.region": "us-east-2" }
        }))
        .unwrap();
        assert_eq!(
            loaded.metadata.snapshot_by_id(101).unwrap().row_range(),
            Some((0, 0))
        );
    }
}
