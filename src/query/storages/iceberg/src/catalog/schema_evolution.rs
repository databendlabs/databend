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

//! Apache Iceberg schema evolution (`ALTER TABLE ... ADD / DROP / RENAME COLUMN`) via atomic
//! catalog [`TableCommit`] updates (`TableUpdate::AddSchema` + `TableUpdate::SetCurrentSchema`),
//! preserving Iceberg field IDs so existing Parquet data files resolve by ID without rewriting.

use std::sync::Arc;

use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Scalar;
use databend_common_expression::TableField;
use iceberg::TableRequirement;
use iceberg::TableUpdate;
use iceberg::spec::DataContentType;
use iceberg::spec::DataFile;
use iceberg::spec::DataFileFormat;
use iceberg::spec::FormatVersion;
use iceberg::spec::NestedField;
use iceberg::spec::NestedFieldRef;
use iceberg::spec::Schema as IcebergSchema;
use iceberg::spec::TableMetadata;
use iceberg::spec::Transform;

use super::commit_client::CatalogInfoCommitBackend;
use super::commit_client::IcebergCommitBackend;
use super::credential::with_refreshing_credentials;
use crate::IcebergTable;
use crate::io::IcebergFileIO;
use crate::meta::cache::evict_table_cache_cluster;
use crate::meta::cache::invalidate_table_statistics;
use crate::meta::defaults::evaluate_constant_default_sql;
use crate::meta::manifest_io::load_manifest_cached;
use crate::meta::manifest_io::load_manifest_list_with_io;
use crate::meta::schema::build_added_v3_iceberg_field;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IcebergAddColumnPosition {
    First,
    After(String),
    End,
}

const WRITE_FORMAT_DEFAULT_PROP: &str = "write.format.default";

pub(crate) fn ensure_parquet_schema_evolution_supported(metadata: &TableMetadata) -> Result<()> {
    if let Some(fmt) = metadata.properties().get(WRITE_FORMAT_DEFAULT_PROP)
        && !fmt.eq_ignore_ascii_case("parquet")
    {
        return Err(ErrorCode::TableEngineNotSupported(format!(
            "Iceberg schema evolution is only supported for Parquet tables (found {WRITE_FORMAT_DEFAULT_PROP}='{fmt}')"
        )));
    }
    Ok(())
}

fn is_supported_schema_evolution_file(df: &DataFile) -> bool {
    df.file_format() == DataFileFormat::Parquet
        || (df.content_type() == DataContentType::PositionDeletes
            && df.file_format() == DataFileFormat::Puffin)
}

async fn ensure_live_snapshot_files_are_parquet(table: &iceberg::table::Table) -> Result<()> {
    let meta = table.metadata();
    let Some(snap) = meta.current_snapshot() else {
        return Ok(());
    };
    let ice_file_io = IcebergFileIO::new(table.file_io().clone(), meta.location());
    let manifest_list = load_manifest_list_with_io(table, snap, &ice_file_io).await?;
    for mf in manifest_list.entries() {
        let manifest = load_manifest_cached(&ice_file_io, table.file_io(), mf).await?;
        for entry in manifest.entries() {
            if entry.is_alive() && !is_supported_schema_evolution_file(entry.data_file()) {
                return Err(ErrorCode::TableEngineNotSupported(format!(
                    "Iceberg schema evolution is only supported when all live table files are Parquet (found {:?})",
                    entry.data_file().file_format()
                )));
            }
        }
    }
    Ok(())
}

pub(crate) fn evolve_schema_add_column(
    metadata: &TableMetadata,
    field: &TableField,
    default_scalar: Option<&Scalar>,
    pos: &IcebergAddColumnPosition,
    if_not_exists: bool,
) -> Result<Option<IcebergSchema>> {
    if field.computed_expr().is_some() || field.auto_increment_expr().is_some() {
        return Err(ErrorCode::TableEngineNotSupported(
            "Iceberg ADD COLUMN does not support DEFAULT or computed columns".to_string(),
        ));
    }
    if (default_scalar.is_some() || field.default_expr().is_some())
        && metadata.format_version() < FormatVersion::V3
    {
        return Err(ErrorCode::TableEngineNotSupported(
            "Iceberg ADD COLUMN does not support DEFAULT or computed columns".to_string(),
        ));
    }

    let resolved_default = match (default_scalar, field.default_expr()) {
        (Some(scalar), _) => Some(scalar.clone()),
        (None, Some(sql)) => Some(evaluate_constant_default_sql(sql, field.data_type())?),
        (None, None) => None,
    };

    let has_non_null_initial_default = resolved_default
        .as_ref()
        .is_some_and(|s| !matches!(s, Scalar::Null));
    if !field.is_nullable() && !field.data_type().is_nullable() && !has_non_null_initial_default {
        return Err(ErrorCode::AlterTableError(format!(
            "Iceberg ADD COLUMN `{}` requires the new column to be nullable",
            field.name()
        )));
    }

    let current = metadata.current_schema();
    if current.field_by_name(field.name()).is_some() {
        if if_not_exists {
            return Ok(None);
        }
        return Err(ErrorCode::AlterTableError(format!(
            "Column `{}` already exists",
            field.name()
        )));
    }

    let existing = current.as_struct().fields();
    let insert_at = match pos {
        IcebergAddColumnPosition::First => 0,
        IcebergAddColumnPosition::End => existing.len(),
        IcebergAddColumnPosition::After(after_name) => {
            let idx = existing
                .iter()
                .position(|f| f.name == *after_name)
                .ok_or_else(|| {
                    ErrorCode::UnknownColumn(format!("Unknown column `{after_name}`"))
                })?;
            idx + 1
        }
    };

    let start_field_id = metadata.last_column_id().checked_add(1).ok_or_else(|| {
        ErrorCode::TableSchemaMismatch("Iceberg schema exceeds maximum field ID".to_string())
    })?;
    let added = build_added_v3_iceberg_field(field, start_field_id, resolved_default.as_ref())?;

    let mut fields: Vec<NestedFieldRef> = Vec::with_capacity(existing.len() + 1);
    fields.extend_from_slice(&existing[..insert_at]);
    fields.push(added);
    fields.extend_from_slice(&existing[insert_at..]);

    let new_schema_id = next_schema_id(metadata)?;
    let schema = IcebergSchema::builder()
        .with_schema_id(new_schema_id)
        .with_identifier_field_ids(current.identifier_field_ids())
        .with_fields(fields)
        .build()
        .map_err(|err| {
            ErrorCode::AlterTableError(format!("Failed to build evolved Iceberg schema: {err}"))
        })?;
    Ok(Some(schema))
}

pub(crate) fn evolve_schema_drop_column(
    metadata: &TableMetadata,
    column_name: &str,
) -> Result<IcebergSchema> {
    let current = metadata.current_schema();
    let Some(target) = current.field_by_name(column_name) else {
        return Err(ErrorCode::UnknownColumn(format!(
            "Unknown column `{column_name}`"
        )));
    };
    let existing = current.as_struct().fields();
    if existing.len() <= 1 {
        return Err(ErrorCode::AlterTableError(
            "Cannot drop the only column of an Iceberg table".to_string(),
        ));
    }

    for spec in metadata.partition_specs_iter() {
        if spec
            .fields()
            .iter()
            .any(|pf| !matches!(pf.transform, Transform::Void) && pf.source_id == target.id)
        {
            return Err(ErrorCode::AlterTableError(format!(
                "Cannot drop column `{column_name}` because it is referenced by Iceberg partition spec {}",
                spec.spec_id()
            )));
        }
    }

    let fields: Vec<NestedFieldRef> = existing
        .iter()
        .filter(|f| f.id != target.id)
        .cloned()
        .collect();
    let identifier_ids: Vec<i32> = current
        .identifier_field_ids()
        .filter(|&id| id != target.id)
        .collect();

    let new_schema_id = next_schema_id(metadata)?;
    IcebergSchema::builder()
        .with_schema_id(new_schema_id)
        .with_identifier_field_ids(identifier_ids)
        .with_fields(fields)
        .build()
        .map_err(|err| {
            ErrorCode::AlterTableError(format!("Failed to build evolved Iceberg schema: {err}"))
        })
}

pub(crate) fn evolve_schema_rename_column(
    metadata: &TableMetadata,
    old_name: &str,
    new_name: &str,
) -> Result<Option<IcebergSchema>> {
    let current = metadata.current_schema();
    if current.field_by_name(old_name).is_none() {
        return Err(ErrorCode::UnknownColumn(format!(
            "Unknown column `{old_name}`"
        )));
    }
    if old_name == new_name {
        return Ok(None);
    }
    if current.field_by_name(new_name).is_some() {
        return Err(ErrorCode::AlterTableError(format!(
            "Column `{new_name}` already exists"
        )));
    }

    let fields: Vec<NestedFieldRef> = current
        .as_struct()
        .fields()
        .iter()
        .map(|f| {
            if f.name == old_name {
                let mut renamed = NestedField::clone(f.as_ref());
                renamed.name = new_name.to_string();
                Arc::new(renamed)
            } else {
                f.clone()
            }
        })
        .collect();

    let new_schema_id = next_schema_id(metadata)?;
    let schema = IcebergSchema::builder()
        .with_schema_id(new_schema_id)
        .with_identifier_field_ids(current.identifier_field_ids())
        .with_fields(fields)
        .build()
        .map_err(|err| {
            ErrorCode::AlterTableError(format!("Failed to build evolved Iceberg schema: {err}"))
        })?;
    Ok(Some(schema))
}

fn next_schema_id(metadata: &TableMetadata) -> Result<i32> {
    metadata
        .schemas_iter()
        .map(|s| s.schema_id())
        .max()
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| ErrorCode::AlterTableError("Iceberg schema_id overflow".to_string()))
}

impl IcebergTable {
    pub async fn add_column(
        &self,
        field: &TableField,
        default_scalar: Option<&Scalar>,
        pos: IcebergAddColumnPosition,
        if_not_exists: bool,
    ) -> Result<()> {
        self.check_not_time_travel("ALTER TABLE ADD COLUMN")?;
        let field = field.clone();
        let default_scalar = default_scalar.cloned();
        self.commit_schema_evolution(true, move |meta| {
            evolve_schema_add_column(meta, &field, default_scalar.as_ref(), &pos, if_not_exists)
        })
        .await
    }

    pub async fn drop_column(&self, column_name: &str) -> Result<()> {
        self.check_not_time_travel("ALTER TABLE DROP COLUMN")?;
        let col = column_name.to_string();
        self.commit_schema_evolution(false, move |meta| {
            evolve_schema_drop_column(meta, &col).map(Some)
        })
        .await
    }

    pub async fn rename_column(&self, old_name: &str, new_name: &str) -> Result<()> {
        self.check_not_time_travel("ALTER TABLE RENAME COLUMN")?;
        let old = old_name.to_string();
        let new = new_name.to_string();
        self.commit_schema_evolution(false, move |meta| {
            evolve_schema_rename_column(meta, &old, &new)
        })
        .await
    }

    fn check_not_time_travel(&self, op: &str) -> Result<()> {
        if self.snapshot_id.is_some() {
            return Err(ErrorCode::TableEngineNotSupported(format!(
                "{op} is not supported on a time-travel Iceberg table snapshot"
            )));
        }
        Ok(())
    }

    async fn commit_schema_evolution<F>(
        &self,
        require_last_field_id: bool,
        build: F,
    ) -> Result<()>
    where
        F: FnOnce(&TableMetadata) -> Result<Option<IcebergSchema>> + Send + 'static,
    {
        let catalog = self.catalog().clone();
        let catalog_info = self.get_table_info().catalog_info.clone();
        let bound_uuid = self.table.metadata().uuid();
        let db_name = self.table.identifier().namespace().to_url_string();
        let table_name = self.table.identifier().name().to_string();

        GlobalQueryRuntime::run("IcebergTable::commit_schema_evolution", async move {
            let latest = Self::load_iceberg_table(catalog, &db_name, &table_name).await?;
            let meta = latest.metadata();
            if meta.uuid() != bound_uuid {
                return Err(ErrorCode::UnknownTable(format!(
                    "Iceberg table '{db_name}.{table_name}' was dropped and recreated concurrently"
                )));
            }
            ensure_parquet_schema_evolution_supported(meta)?;
            let Some(new_schema) = build(meta)? else {
                return Ok(());
            };
            ensure_live_snapshot_files_are_parquet(&latest).await?;

            let mut requirements = vec![
                TableRequirement::UuidMatch { uuid: meta.uuid() },
                TableRequirement::CurrentSchemaIdMatch {
                    current_schema_id: meta.current_schema_id(),
                },
            ];
            if require_last_field_id {
                requirements.push(TableRequirement::LastAssignedFieldIdMatch {
                    last_assigned_field_id: meta.last_column_id(),
                });
            }
            let updates = vec![
                TableUpdate::AddSchema { schema: new_schema },
                TableUpdate::SetCurrentSchema { schema_id: -1 },
            ];
            let table_uuid = meta.uuid();
            let committer = CatalogInfoCommitBackend(catalog_info.clone());
            committer
                .commit_updates(&latest, requirements, updates)
                .await
                .map_err(|err| {
                    ErrorCode::AlterTableError(format!(
                        "Failed to commit Iceberg schema evolution on '{db_name}.{table_name}': {}",
                        err.message()
                    ))
                })?;
            invalidate_table_statistics(table_uuid);
            evict_table_cache_cluster(&catalog_info, &db_name, &table_name).await;
            Ok(())
        })
        .await
    }

    /// Atomically evolves an Iceberg table's schema during `COPY INTO` when Parquet/NDJSON schema
    /// inference discovers one or more new nullable columns, committing a single `AddSchema` +
    /// `SetCurrentSchema(-1)` catalog update and returning the reloaded [`IcebergTable`] with
    /// authoritative Iceberg field IDs.
    pub async fn evolve_schema_for_copy(
        &self,
        inferred_schema: &databend_common_expression::TableSchema,
        case_sensitive: bool,
    ) -> Result<IcebergTable> {
        let catalog = self.catalog().clone();
        let catalog_info = self.get_table_info().catalog_info.clone();
        let bound_uuid = self.table.metadata().uuid();
        let db_name = self.table.identifier().namespace().to_url_string();
        let table_name = self.table.identifier().name().to_string();
        let inferred_fields = inferred_schema.fields().clone();

        GlobalQueryRuntime::run("IcebergTable::evolve_schema_for_copy", async move {
            let latest = Self::load_iceberg_table(catalog.clone(), &db_name, &table_name).await?;
            let meta = latest.metadata();
            if meta.uuid() != bound_uuid {
                return Err(ErrorCode::UnknownTable(format!(
                    "Iceberg table '{db_name}.{table_name}' was dropped and recreated concurrently"
                )));
            }
            ensure_parquet_schema_evolution_supported(meta)?;

            let existing_names: std::collections::HashSet<String> = meta
                .current_schema()
                .as_struct()
                .fields()
                .iter()
                .map(|f| {
                    if case_sensitive {
                        f.name.clone()
                    } else {
                        f.name.to_lowercase()
                    }
                })
                .collect();

            let mut working_meta = meta.clone();
            let mut added_any = false;
            for field in &inferred_fields {
                let norm = if case_sensitive {
                    field.name().clone()
                } else {
                    field.name().to_lowercase()
                };
                if existing_names.contains(&norm) {
                    continue;
                }
                let mut nullable_field = field.clone();
                nullable_field.data_type = nullable_field.data_type.wrap_nullable();
                if let Some(next_schema) = evolve_schema_add_column(
                    &working_meta,
                    &nullable_field,
                    None,
                    &IcebergAddColumnPosition::End,
                    true,
                )? {
                    working_meta = working_meta
                        .into_builder(None)
                        .add_schema(next_schema)
                        .map_err(|e| {
                            ErrorCode::AlterTableError(format!(
                                "Failed to stage COPY INTO Iceberg schema evolution: {e:?}"
                            ))
                        })?
                        .set_current_schema(-1)
                        .map_err(|e| {
                            ErrorCode::AlterTableError(format!(
                                "Failed to set current schema during COPY INTO evolution: {e:?}"
                            ))
                        })?
                        .build()
                        .map_err(|e| {
                            ErrorCode::AlterTableError(format!(
                                "Failed to build evolved Iceberg metadata: {e:?}"
                            ))
                        })?
                        .metadata;
                    added_any = true;
                }
            }

            if !added_any {
                return Self::from_iceberg_table(
                    catalog,
                    catalog_info,
                    &db_name,
                    &table_name,
                    latest,
                );
            }

            ensure_live_snapshot_files_are_parquet(&latest).await?;
            let final_schema = working_meta.current_schema().as_ref().clone();
            let requirements = vec![
                TableRequirement::UuidMatch { uuid: meta.uuid() },
                TableRequirement::CurrentSchemaIdMatch {
                    current_schema_id: meta.current_schema_id(),
                },
                TableRequirement::LastAssignedFieldIdMatch {
                    last_assigned_field_id: meta.last_column_id(),
                },
            ];
            let updates = vec![
                TableUpdate::AddSchema {
                    schema: final_schema,
                },
                TableUpdate::SetCurrentSchema { schema_id: -1 },
            ];
            let committer = CatalogInfoCommitBackend(catalog_info.clone());
            let committed = committer
                .commit_updates(&latest, requirements, updates)
                .await
                .map_err(|err| {
                    ErrorCode::AlterTableError(format!(
                        "Failed to commit COPY INTO Iceberg schema evolution on '{db_name}.{table_name}': {}",
                        err.message()
                    ))
                })?;
            invalidate_table_statistics(meta.uuid());
            evict_table_cache_cluster(&catalog_info, &db_name, &table_name).await;
            let refreshed = with_refreshing_credentials(catalog.clone(), committed)?;
            Self::from_iceberg_table(catalog, catalog_info, &db_name, &table_name, refreshed)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use databend_common_expression::TableDataType;
    use databend_common_expression::types::NumberDataType;
    use iceberg::spec::FormatVersion;
    use iceberg::spec::PartitionSpec;
    use iceberg::spec::PrimitiveType;
    use iceberg::spec::SortOrder;
    use iceberg::spec::TableMetadataBuilder;
    use iceberg::spec::Type;

    use super::*;

    fn partitioned_metadata() -> TableMetadata {
        let schema = IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2, "region", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .unwrap();
        let spec = PartitionSpec::builder(schema.clone())
            .with_spec_id(0)
            .add_partition_field("region", "region", Transform::Identity)
            .unwrap()
            .build()
            .unwrap();
        TableMetadataBuilder::new(
            schema,
            spec,
            SortOrder::unsorted_order(),
            "memory:///wh/db/t".to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata
    }

    #[test]
    fn test_evolve_schema_add_rename_and_drop_column_preserves_field_ids() {
        let meta = partitioned_metadata();

        // Non-nullable ADD COLUMN must be rejected.
        let non_null_field = TableField::new("extra", TableDataType::Number(NumberDataType::Int64));
        assert!(
            evolve_schema_add_column(
                &meta,
                &non_null_field,
                None,
                &IcebergAddColumnPosition::End,
                false
            )
            .is_err()
        );

        // Nullable nested ARRAY column allocates monotonically strictly greater field IDs.
        let array_field = TableField::new(
            "tags",
            TableDataType::Nullable(Box::new(TableDataType::Array(Box::new(
                TableDataType::Nullable(Box::new(TableDataType::String)),
            )))),
        );
        let added_schema = evolve_schema_add_column(
            &meta,
            &array_field,
            None,
            &IcebergAddColumnPosition::After("id".to_string()),
            false,
        )
        .unwrap()
        .unwrap();
        assert_eq!(added_schema.schema_id(), 1);
        let names: Vec<&str> = added_schema
            .as_struct()
            .fields()
            .iter()
            .map(|f| f.name.as_str())
            .collect();
        assert_eq!(names, vec!["id", "tags", "region"]);
        assert_eq!(added_schema.field_by_name("tags").unwrap().id, 3);
        assert!(added_schema.highest_field_id() >= 4);

        let meta_v1 = meta
            .into_builder(None)
            .add_schema(added_schema)
            .unwrap()
            .set_current_schema(-1)
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        // IF NOT EXISTS on duplicate returns None cleanly.
        assert!(
            evolve_schema_add_column(
                &meta_v1,
                &array_field,
                None,
                &IcebergAddColumnPosition::End,
                true
            )
            .unwrap()
            .is_none()
        );

        // Rename preserves original field ID.
        let renamed_schema = evolve_schema_rename_column(&meta_v1, "tags", "labels")
            .unwrap()
            .unwrap();
        assert_eq!(renamed_schema.field_by_name("labels").unwrap().id, 3);

        let meta_v2 = meta_v1
            .into_builder(None)
            .add_schema(renamed_schema)
            .unwrap()
            .set_current_schema(-1)
            .unwrap()
            .build()
            .unwrap()
            .metadata;

        // Dropping partition source column `region` is rejected.
        let part_drop_err = evolve_schema_drop_column(&meta_v2, "region").unwrap_err();
        assert!(
            part_drop_err.message().contains("partition spec"),
            "{part_drop_err}"
        );

        // Dropping non-partition column `labels` succeeds and keeps `id` (1) and `region` (2).
        let dropped_schema = evolve_schema_drop_column(&meta_v2, "labels").unwrap();
        assert!(dropped_schema.field_by_name("labels").is_none());
        assert_eq!(dropped_schema.field_by_name("id").unwrap().id, 1);
        assert_eq!(dropped_schema.field_by_name("region").unwrap().id, 2);

        // Tables configured with non-Parquet `write.format.default` (e.g. ORC) must fail closed.
        assert!(ensure_parquet_schema_evolution_supported(&meta_v2).is_ok());
        let orc_meta = meta_v2
            .clone()
            .into_builder(None)
            .set_properties(HashMap::from([(
                "write.format.default".to_string(),
                "orc".to_string(),
            )]))
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let orc_err = ensure_parquet_schema_evolution_supported(&orc_meta).unwrap_err();
        assert_eq!(orc_err.code(), ErrorCode::TABLE_ENGINE_NOT_SUPPORTED);

        // FormatVersion::V2 rejects ADD COLUMN DEFAULT with [1302], whereas upgraded V3 populates
        // both `initial-default` and `write-default` (even on required NOT NULL columns).
        let mut def_field = TableField::new("tier", TableDataType::Number(NumberDataType::Int32));
        def_field.default_expr = Some("7".to_string());
        let v2_def_err = evolve_schema_add_column(
            &meta_v2,
            &def_field,
            None,
            &IcebergAddColumnPosition::End,
            false,
        )
        .unwrap_err();
        assert_eq!(v2_def_err.code(), ErrorCode::TABLE_ENGINE_NOT_SUPPORTED);

        let meta_v3 = meta_v2
            .into_builder(None)
            .upgrade_format_version(FormatVersion::V3)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let v3_added = evolve_schema_add_column(
            &meta_v3,
            &def_field,
            None,
            &IcebergAddColumnPosition::End,
            false,
        )
        .unwrap()
        .unwrap();
        let tier = v3_added.field_by_name("tier").unwrap();
        assert!(tier.required);
        assert_eq!(tier.initial_default, Some(iceberg::spec::Literal::int(7)));
        assert_eq!(tier.write_default, Some(iceberg::spec::Literal::int(7)));

        // Live v3 Puffin Deletion Vectors (`PositionDeletes` + `Puffin`) must not block schema evolution,
        // while non-Parquet data files (`Orc` / `Avro`) remain blocked.
        let puffin_dv = iceberg::spec::DataFileBuilder::default()
            .content(DataContentType::PositionDeletes)
            .file_path("s3://b/wh/t/data/dv.puffin".to_string())
            .file_format(DataFileFormat::Puffin)
            .partition_spec_id(0)
            .partition(iceberg::spec::Struct::empty())
            .record_count(1)
            .file_size_in_bytes(64)
            .referenced_data_file(Some("s3://b/wh/t/data/f1.parquet".to_string()))
            .content_offset(Some(4))
            .content_size_in_bytes(Some(24))
            .build()
            .unwrap();
        assert!(is_supported_schema_evolution_file(&puffin_dv));

        let orc_data = iceberg::spec::DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("s3://b/wh/t/data/f1.orc".to_string())
            .file_format(DataFileFormat::Orc)
            .partition_spec_id(0)
            .partition(iceberg::spec::Struct::empty())
            .record_count(10)
            .file_size_in_bytes(512)
            .build()
            .unwrap();
        assert!(!is_supported_schema_evolution_file(&orc_data));
    }
}
