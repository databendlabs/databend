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

//! Atomic, non-destructive `CREATE [OR REPLACE] TABLE ... AS SELECT` (CTAS) staging and commit
//! execution for Apache Iceberg tables across REST (including Databricks Unity Catalog), AWS Glue,
//! and S3 Tables catalogs.
//!
//! Guarantees:
//! - `CREATE OR REPLACE TABLE t AS SELECT ...` on an existing table NEVER drops `t` upfront. If
//!   `SELECT` fails mid-flight (e.g. division by zero or cancellation), `t`'s original rows,
//!   schema, UUID, and Unity Catalog grants remain 100% intact. Upon `SELECT` completion, schema,
//!   partition spec, sort order, properties, and the new snapshot are published in a single atomic
//!   catalog CAS commit.
//! - `CREATE TABLE t AS SELECT ...` uses REST `stage-create: true` + `AssertCreate` (`NotExist`)
//!   or deferred Glue table registration so a failed `SELECT` never leaves an empty orphan table.

use std::collections::HashMap;
use std::sync::Arc;

use databend_common_catalog::catalog::StagedExternalCtas;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::schema::CatalogInfo;
use databend_common_meta_app::schema::CatalogOption;
use databend_common_meta_app::schema::CreateOption;
use databend_common_meta_app::schema::CreateTableReq;
use databend_common_meta_app::schema::IcebergCatalogOption;
use databend_common_storage::StorageSecurityRegistry;
use iceberg::NamespaceIdent;
use iceberg::TableIdent;
use iceberg::TableRequirement;
use iceberg::TableUpdate;
use iceberg::spec::DataFile;
use iceberg::spec::ListType;
use iceberg::spec::MAIN_BRANCH;
use iceberg::spec::MapType;
use iceberg::spec::NestedField;
use iceberg::spec::Operation;
use iceberg::spec::PartitionSpec;
use iceberg::spec::Schema as IcebergSchema;
use iceberg::spec::SnapshotReference;
use iceberg::spec::SnapshotRetention;
use iceberg::spec::SortField;
use iceberg::spec::SortOrder;
use iceberg::spec::StructType;
use iceberg::spec::Type as IcebergType;
use iceberg::spec::UnboundPartitionField;
use iceberg::spec::UnboundPartitionSpec;
use serde::Deserialize;
use serde::Serialize;

use super::aws_commit::prepare_glue_table_creation;
use super::aws_commit::publish_glue_created_table;
use super::builder::catalog_props;
use super::builder::ensure_secure_catalog_option;
use super::commit_client::CatalogInfoCommitBackend;
use super::commit_client::IcebergCommitBackend;
use super::commit_client::apply_table_updates;
use super::credential::with_refreshing_credentials;
use super::policy::StoragePolicyCatalog;
use super::rest::stage_create_rest_table;
use crate::IcebergTable;
use crate::meta::lineage::resolve_create_format_version;
use crate::meta::schema::build_table_creation_option;
use crate::meta::schema::convert_table_schema;
use crate::write::rolling_writer::build_parquet_writer_properties;
use crate::write::snapshot_commit::stage_fresh_snapshot_for_ctas;

pub(crate) const ICEBERG_CTAS_PLAN_OPT: &str = "iceberg.ctas_plan";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) enum IcebergCtasPlan {
    /// REST `stage-create: true` table committed via `TableRequirement::NotExist` (`assert-create`).
    RestAssertCreate,
    /// Deferred AWS Glue table registered only after `SELECT` succeeds and initial metadata is written.
    GlueDeferredCreate,
    /// Atomic in-place replacement of an existing Iceberg table (`CREATE OR REPLACE TABLE ... AS SELECT`).
    ReplaceExisting {
        base_snapshot_id: Option<i64>,
        previous_property_keys: Vec<String>,
    },
}

fn shift_iceberg_type_field_ids(ty: &IcebergType, id_offset: i32) -> Result<IcebergType> {
    match ty {
        IcebergType::Primitive(_) => Ok(ty.clone()),
        IcebergType::Struct(st) => {
            let mut fields = Vec::with_capacity(st.fields().len());
            for f in st.fields() {
                fields.push(Arc::new(shift_nested_field_ids(f, id_offset)?));
            }
            Ok(IcebergType::Struct(StructType::new(fields)))
        }
        IcebergType::List(list) => {
            let elem = shift_nested_field_ids(&list.element_field, id_offset)?;
            Ok(IcebergType::List(ListType::new(Arc::new(elem))))
        }
        IcebergType::Map(map) => {
            let key = shift_nested_field_ids(&map.key_field, id_offset)?;
            let val = shift_nested_field_ids(&map.value_field, id_offset)?;
            Ok(IcebergType::Map(MapType::new(Arc::new(key), Arc::new(val))))
        }
    }
}

fn shift_nested_field_ids(field: &NestedField, id_offset: i32) -> Result<NestedField> {
    let new_id = field
        .id
        .checked_add(id_offset)
        .ok_or_else(|| ErrorCode::TableSchemaMismatch("Iceberg CTAS field ID overflow"))?;
    let new_ty = shift_iceberg_type_field_ids(&field.field_type, id_offset)?;
    let mut shifted = NestedField::new(new_id, &field.name, new_ty, field.required);
    if let Some(doc) = &field.doc {
        shifted = shifted.with_doc(doc);
    }
    if let Some(init_def) = &field.initial_default {
        shifted = shifted.with_initial_default(init_def.clone());
    }
    if let Some(write_def) = &field.write_default {
        shifted = shifted.with_write_default(write_def.clone());
    }
    Ok(shifted)
}

fn shift_schema_for_replace(
    schema: &IcebergSchema,
    id_offset: i32,
    new_schema_id: i32,
) -> Result<IcebergSchema> {
    let mut fields = Vec::with_capacity(schema.as_struct().fields().len());
    for f in schema.as_struct().fields() {
        fields.push(Arc::new(shift_nested_field_ids(f, id_offset)?));
    }
    IcebergSchema::builder()
        .with_schema_id(new_schema_id)
        .with_fields(fields)
        .build()
        .map_err(|e| ErrorCode::TableSchemaMismatch(format!("Invalid Iceberg replace schema: {e}")))
}

fn shift_unbound_spec_for_replace(
    spec: Option<&UnboundPartitionSpec>,
    id_offset: i32,
    next_spec_id: i32,
    mut next_part_field_id: i32,
) -> Result<UnboundPartitionSpec> {
    let mut builder = UnboundPartitionSpec::builder().with_spec_id(next_spec_id);
    if let Some(spec) = spec {
        for f in spec.fields() {
            let source_id = f.source_id.checked_add(id_offset).ok_or_else(|| {
                ErrorCode::TableSchemaMismatch("Iceberg CTAS partition source_id overflow")
            })?;
            let part_id = next_part_field_id;
            next_part_field_id = next_part_field_id.checked_add(1).ok_or_else(|| {
                ErrorCode::TableSchemaMismatch("Iceberg CTAS partition field_id overflow")
            })?;
            builder = builder
                .add_partition_fields([UnboundPartitionField::builder()
                    .source_id(source_id)
                    .field_id(part_id)
                    .name(f.name.clone())
                    .transform(f.transform)
                    .build()])
                .map_err(|e| {
                    ErrorCode::Internal(format!("Invalid CTAS replace partition spec: {e:?}"))
                })?;
        }
    }
    Ok(builder.build())
}

fn shift_sort_order_for_replace(
    order: Option<&SortOrder>,
    id_offset: i32,
    next_order_id: i64,
) -> Result<SortOrder> {
    let Some(order) = order.filter(|o| !o.is_unsorted()) else {
        return Ok(SortOrder::unsorted_order());
    };
    let mut fields = Vec::with_capacity(order.fields.len());
    for f in &order.fields {
        let source_id = f.source_id.checked_add(id_offset).ok_or_else(|| {
            ErrorCode::TableSchemaMismatch("Iceberg CTAS sort_order source_id overflow")
        })?;
        fields.push(
            SortField::builder()
                .source_id(source_id)
                .transform(f.transform)
                .direction(f.direction)
                .null_order(f.null_order)
                .build(),
        );
    }
    SortOrder::builder()
        .with_order_id(next_order_id)
        .with_fields(fields)
        .build_unbound()
        .map_err(|e| ErrorCode::Internal(format!("Invalid CTAS replace sort order: {e:?}")))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StagedRestPresence {
    /// Server honored `stage-create: true`; table is not yet published.
    DeferredAssertCreate,
    /// Server ignored `stage-create: true` and published our exact table UUID immediately.
    CreatedImmediatelyByUs,
    /// Another concurrent writer already created a different table with the same name.
    ConcurrentForeignTable,
}

fn classify_staged_rest_presence(
    staged_uuid: uuid::Uuid,
    loaded: Option<&iceberg::table::Table>,
) -> StagedRestPresence {
    match loaded {
        None => StagedRestPresence::DeferredAssertCreate,
        Some(tbl) if tbl.metadata().uuid() == staged_uuid => {
            StagedRestPresence::CreatedImmediatelyByUs
        }
        Some(_) => StagedRestPresence::ConcurrentForeignTable,
    }
}

#[allow(clippy::too_many_arguments)]
fn build_metadata_definition_updates(
    assign_uuid: Option<uuid::Uuid>,
    format_upgrade: Option<iceberg::spec::FormatVersion>,
    schema: IcebergSchema,
    unbound_spec: UnboundPartitionSpec,
    sort_order: SortOrder,
    location: Option<String>,
    removals: Vec<String>,
    mut properties: HashMap<String, String>,
    snapshot: Option<iceberg::spec::Snapshot>,
) -> Vec<TableUpdate> {
    let mut updates = Vec::new();
    if let Some(uuid) = assign_uuid {
        updates.push(TableUpdate::AssignUuid { uuid });
    }
    if let Some(format_version) = format_upgrade {
        updates.push(TableUpdate::UpgradeFormatVersion { format_version });
    }
    updates.push(TableUpdate::AddSchema { schema });
    updates.push(TableUpdate::SetCurrentSchema { schema_id: -1 });
    updates.push(TableUpdate::AddSpec { spec: unbound_spec });
    updates.push(TableUpdate::SetDefaultSpec { spec_id: -1 });
    if sort_order.is_unsorted() {
        updates.push(TableUpdate::SetDefaultSortOrder { sort_order_id: 0 });
    } else {
        updates.push(TableUpdate::AddSortOrder { sort_order });
        updates.push(TableUpdate::SetDefaultSortOrder { sort_order_id: -1 });
    }
    if let Some(location) = location {
        updates.push(TableUpdate::SetLocation { location });
    }
    if !removals.is_empty() {
        updates.push(TableUpdate::RemoveProperties { removals });
    }
    properties.remove("format-version");
    if !properties.is_empty() {
        updates.push(TableUpdate::SetProperties {
            updates: properties,
        });
    }
    if let Some(snapshot) = snapshot {
        let snap_id = snapshot.snapshot_id();
        updates.push(TableUpdate::AddSnapshot { snapshot });
        updates.push(TableUpdate::SetSnapshotRef {
            ref_name: MAIN_BRANCH.to_string(),
            reference: SnapshotReference::new(snap_id, SnapshotRetention::branch(None, None, None)),
        });
    }
    updates
}

fn attach_ctas_plan(table: &mut IcebergTable, plan: &IcebergCtasPlan) -> Result<()> {
    let encoded = serde_json::to_string(plan)?;
    table.insert_engine_option(ICEBERG_CTAS_PLAN_OPT.to_string(), encoded);
    Ok(())
}

pub(crate) fn parse_ctas_plan(
    options: &std::collections::BTreeMap<String, String>,
) -> Result<Option<IcebergCtasPlan>> {
    options
        .get(ICEBERG_CTAS_PLAN_OPT)
        .map(|raw| {
            serde_json::from_str::<IcebergCtasPlan>(raw)
                .map_err(|e| ErrorCode::Internal(format!("Invalid Iceberg CTAS plan wire: {e}")))
        })
        .transpose()
}

/// Stages an Iceberg `CREATE [OR REPLACE] TABLE ... AS SELECT` target without destructively
/// mutating or dropping an existing table before `SELECT` finishes.
pub(crate) async fn stage_iceberg_ctas(
    catalog: Arc<dyn iceberg::Catalog>,
    catalog_info: Arc<CatalogInfo>,
    ns_ident: &NamespaceIdent,
    db_name: &str,
    req: CreateTableReq,
) -> Result<StagedExternalCtas> {
    let table_name_str = req.table_name().to_string();
    let table_ident = TableIdent::new(ns_ident.clone(), table_name_str.clone());
    let existing = catalog.load_table(&table_ident).await.ok();

    match (&req.create_option, &existing) {
        (CreateOption::CreateIfNotExists, Some(_)) => {
            return Ok(StagedExternalCtas::AlreadyExistsSkip);
        }
        (CreateOption::Create, Some(_)) => {
            return Err(ErrorCode::TableAlreadyExists(format!(
                "Table '{db_name}.{table_name_str}' already exists"
            )));
        }
        _ => {}
    }

    let raw_schema =
        convert_table_schema(req.table_meta.schema.as_ref(), db_name, &table_name_str)?;
    let mut properties: HashMap<String, String> = req
        .table_properties
        .as_ref()
        .map(|p| {
            p.iter()
                .map(|(k, v)| {
                    (
                        k.trim().trim_matches(['"', '`', '\'']).to_string(),
                        v.clone(),
                    )
                })
                .collect()
        })
        .unwrap_or_default();

    let is_rest_catalog = matches!(
        &catalog_info.meta.catalog_option,
        CatalogOption::Iceberg(IcebergCatalogOption::Rest(_))
    );
    let requested_format_version =
        resolve_create_format_version(&mut properties, &raw_schema, is_rest_catalog)?;
    let _ = build_parquet_writer_properties(&properties)?;

    // Case A: `CREATE OR REPLACE TABLE` on an ALREADY EXISTING table — stage an in-memory
    // replacement sharing `existing`'s location, UUID, and vended FileIO credentials!
    if let (CreateOption::CreateOrReplace, Some(existing_tbl)) = (&req.create_option, existing) {
        let existing_tbl = with_refreshing_credentials(catalog.clone(), existing_tbl)?;
        let existing_meta = existing_tbl.metadata();
        let target_format = requested_format_version.max(existing_meta.format_version());

        let mut clean_props = properties.clone();
        clean_props.remove("format-version");
        let creation = build_table_creation_option(
            &req,
            clean_props.clone(),
            raw_schema.clone(),
            target_format,
        )?;

        let id_offset = existing_meta.last_column_id().max(0);
        let next_schema_id = existing_meta
            .schemas_iter()
            .map(|s| s.schema_id())
            .max()
            .unwrap_or(0)
            .saturating_add(1);
        let shifted_schema = shift_schema_for_replace(&raw_schema, id_offset, next_schema_id)?;

        let next_spec_id = existing_meta
            .partition_specs_iter()
            .map(|s| s.spec_id())
            .max()
            .unwrap_or(0)
            .saturating_add(1);
        let next_part_field_id = existing_meta.last_partition_id().max(999).saturating_add(1);
        let shifted_unbound_spec = shift_unbound_spec_for_replace(
            creation.partition_spec.as_ref(),
            id_offset,
            next_spec_id,
            next_part_field_id,
        )?;
        let next_order_id = existing_meta
            .sort_orders_iter()
            .map(|o| o.order_id)
            .max()
            .unwrap_or(0)
            .saturating_add(1);
        let shifted_sort_order =
            shift_sort_order_for_replace(creation.sort_order.as_ref(), id_offset, next_order_id)?;

        let previous_property_keys: Vec<String> =
            existing_meta.properties().keys().cloned().collect();
        let removals: Vec<String> = previous_property_keys
            .iter()
            .filter(|k| !clean_props.contains_key(*k))
            .cloned()
            .collect();

        let stage_updates = build_metadata_definition_updates(
            None,
            (target_format > existing_meta.format_version()).then_some(target_format),
            shifted_schema,
            shifted_unbound_spec,
            shifted_sort_order,
            None,
            removals,
            clean_props,
            None,
        );

        let evolved = apply_table_updates(&existing_tbl, &[], stage_updates)?;
        let mut builder = iceberg::table::Table::builder()
            .identifier(table_ident)
            .metadata(evolved.metadata_ref())
            .file_io(existing_tbl.file_io().clone());
        if let Some(loc) = existing_tbl.metadata_location() {
            builder = builder.metadata_location(loc);
        }
        let staged_raw_table = builder
            .build()
            .map_err(|e| ErrorCode::Internal(format!("Failed to build staged table: {e:?}")))?;
        let mut staged_ice_table = IcebergTable::from_iceberg_table(
            catalog,
            catalog_info,
            db_name,
            &table_name_str,
            staged_raw_table,
        )?;
        attach_ctas_plan(&mut staged_ice_table, &IcebergCtasPlan::ReplaceExisting {
            base_snapshot_id: existing_meta.current_snapshot_id(),
            previous_property_keys,
        })?;
        return Ok(StagedExternalCtas::Staged {
            table_info: Box::new(staged_ice_table.get_table_info().clone()),
            rollback_drop_on_error: false,
        });
    }

    // Case B: Brand-new table creation (`Create`, `CreateIfNotExists`, or `CreateOrReplace` when absent).
    let creation =
        build_table_creation_option(&req, properties, raw_schema, requested_format_version)?;
    let allow_insecure = StorageSecurityRegistry::allow_insecure();

    match &catalog_info.meta.catalog_option {
        CatalogOption::Iceberg(opt @ IcebergCatalogOption::Rest(_)) => {
            ensure_secure_catalog_option(opt, allow_insecure)?;
            let rest_props = catalog_props(opt, allow_insecure)?;
            let staged_raw = stage_create_rest_table(&rest_props, ns_ident, creation).await?;
            // Enforce storage policy + refreshing vended credentials on the staged table.
            let policy_ctl = StoragePolicyCatalog::new(catalog.clone(), allow_insecure);
            let checked = policy_ctl.check_staged_table(staged_raw)?;
            let refreshed = with_refreshing_credentials(catalog.clone(), checked)?;

            // Verify whether the REST server honored `stage-create: true`, published our exact
            // table UUID immediately, or raced with a concurrent table creation.
            let loaded_after = catalog.load_table(&table_ident).await.ok();
            let presence =
                classify_staged_rest_presence(refreshed.metadata().uuid(), loaded_after.as_ref());
            if presence == StagedRestPresence::ConcurrentForeignTable {
                return match req.create_option {
                    CreateOption::CreateIfNotExists => Ok(StagedExternalCtas::AlreadyExistsSkip),
                    _ => Err(ErrorCode::TableAlreadyExists(format!(
                        "Table '{db_name}.{table_name_str}' was created concurrently"
                    ))),
                };
            }
            let mut staged_ice_table = IcebergTable::from_iceberg_table(
                catalog,
                catalog_info,
                db_name,
                &table_name_str,
                refreshed,
            )?;
            if presence == StagedRestPresence::DeferredAssertCreate {
                attach_ctas_plan(&mut staged_ice_table, &IcebergCtasPlan::RestAssertCreate)?;
            }
            Ok(StagedExternalCtas::Staged {
                table_info: Box::new(staged_ice_table.get_table_info().clone()),
                rollback_drop_on_error: presence == StagedRestPresence::CreatedImmediatelyByUs,
            })
        }
        CatalogOption::Iceberg(IcebergCatalogOption::Glue(glue)) => {
            let (staged_raw, _) = prepare_glue_table_creation(
                catalog.as_ref(),
                &catalog_info,
                glue,
                ns_ident,
                creation,
            )
            .await?;
            let policy_ctl = StoragePolicyCatalog::new(catalog.clone(), allow_insecure);
            let checked = policy_ctl.check_staged_table(staged_raw)?;
            let refreshed = with_refreshing_credentials(catalog.clone(), checked)?;
            let mut staged_ice_table = IcebergTable::from_iceberg_table(
                catalog,
                catalog_info,
                db_name,
                &table_name_str,
                refreshed,
            )?;
            attach_ctas_plan(&mut staged_ice_table, &IcebergCtasPlan::GlueDeferredCreate)?;
            Ok(StagedExternalCtas::Staged {
                table_info: Box::new(staged_ice_table.get_table_info().clone()),
                rollback_drop_on_error: false,
            })
        }
        _ => {
            // S3Tables / HMS: create empty table and drop automatically on SELECT failure.
            let created = catalog
                .create_table(ns_ident, creation)
                .await
                .map_err(|e| {
                    ErrorCode::Internal(format!(
                        "Iceberg create table {db_name}.{table_name_str} failed: {e:?}"
                    ))
                })?;
            let refreshed = with_refreshing_credentials(catalog.clone(), created)?;
            let committed = if refreshed.metadata().format_version() < requested_format_version {
                let committer = CatalogInfoCommitBackend(catalog_info.clone());
                committer
                    .commit_updates(
                        &refreshed,
                        vec![TableRequirement::UuidMatch {
                            uuid: refreshed.metadata().uuid(),
                        }],
                        vec![TableUpdate::UpgradeFormatVersion {
                            format_version: requested_format_version,
                        }],
                    )
                    .await?
            } else {
                refreshed
            };
            let staged_ice_table = IcebergTable::from_iceberg_table(
                catalog,
                catalog_info,
                db_name,
                &table_name_str,
                committed,
            )?;
            Ok(StagedExternalCtas::Staged {
                table_info: Box::new(staged_ice_table.get_table_info().clone()),
                rollback_drop_on_error: true,
            })
        }
    }
}

/// Atomically publishes a staged CTAS table or replaces an existing table upon `SELECT` success.
pub(crate) async fn commit_staged_ctas(
    staged_table: &iceberg::table::Table,
    catalog: Arc<dyn iceberg::Catalog>,
    catalog_info: &Arc<CatalogInfo>,
    plan: IcebergCtasPlan,
    data_files: Vec<DataFile>,
    extra_summary_props: HashMap<String, String>,
) -> Result<(u64, iceberg::table::Table)> {
    let insert_rows: u64 = data_files.iter().map(DataFile::record_count).sum();
    let committer = CatalogInfoCommitBackend(catalog_info.clone());

    match plan {
        IcebergCtasPlan::RestAssertCreate => {
            let meta = staged_table.metadata();
            let snapshot_opt = stage_fresh_snapshot_for_ctas(
                staged_table,
                data_files,
                Operation::Append,
                false,
                extra_summary_props,
            )
            .await?;

            let updates = build_metadata_definition_updates(
                Some(meta.uuid()),
                Some(meta.format_version()),
                meta.current_schema().as_ref().clone(),
                UnboundPartitionSpec::from(meta.default_partition_spec().as_ref().clone()),
                meta.default_sort_order().as_ref().clone(),
                Some(meta.location().to_string()),
                Vec::new(),
                meta.properties().clone(),
                snapshot_opt,
            );

            let committed = committer
                .commit_updates(staged_table, vec![TableRequirement::NotExist], updates)
                .await?;
            Ok((insert_rows, committed))
        }
        IcebergCtasPlan::GlueDeferredCreate => {
            let CatalogOption::Iceberg(IcebergCatalogOption::Glue(glue)) =
                &catalog_info.meta.catalog_option
            else {
                return Err(ErrorCode::Internal(
                    "Expected Glue catalog option for GlueDeferredCreate CTAS".to_string(),
                ));
            };
            let opt = IcebergCatalogOption::Glue(glue.clone());
            let allow_insecure = StorageSecurityRegistry::allow_insecure();
            ensure_secure_catalog_option(&opt, allow_insecure)?;
            let props = catalog_props(&opt, allow_insecure)?;

            let snapshot_opt = stage_fresh_snapshot_for_ctas(
                staged_table,
                data_files,
                Operation::Append,
                false,
                extra_summary_props,
            )
            .await?;
            let final_staged = if let Some(snapshot) = snapshot_opt {
                let snap_id = snapshot.snapshot_id();
                apply_table_updates(staged_table, &[], vec![
                    TableUpdate::AddSnapshot { snapshot },
                    TableUpdate::SetSnapshotRef {
                        ref_name: MAIN_BRANCH.to_string(),
                        reference: SnapshotReference::new(
                            snap_id,
                            SnapshotRetention::branch(None, None, None),
                        ),
                    },
                ])?
            } else {
                staged_table.clone()
            };
            // Preserve initial v0 metadata location for Glue `create_table`.
            let initial_loc = staged_table
                .metadata_location()
                .ok_or_else(|| ErrorCode::Internal("Staged Glue CTAS missing metadata_location"))?
                .to_string();
            let to_publish = iceberg::table::Table::builder()
                .identifier(final_staged.identifier().clone())
                .metadata(final_staged.metadata_ref())
                .metadata_location(initial_loc)
                .file_io(final_staged.file_io().clone())
                .build()
                .map_err(|e| ErrorCode::Internal(format!("Glue CTAS build failed: {e:?}")))?;
            let published =
                publish_glue_created_table(catalog.as_ref(), glue, &props, &to_publish).await?;
            Ok((insert_rows, published))
        }
        IcebergCtasPlan::ReplaceExisting {
            base_snapshot_id,
            previous_property_keys,
        } => {
            let db_name = staged_table.identifier().namespace().to_url_string();
            let tbl_name = staged_table.identifier().name();
            let latest_existing =
                IcebergTable::load_iceberg_table(catalog, &db_name, tbl_name).await?;
            if latest_existing.metadata().uuid() != staged_table.metadata().uuid() {
                return Err(ErrorCode::Internal(format!(
                    "Iceberg table '{db_name}.{tbl_name}' was dropped and recreated concurrently during CREATE OR REPLACE"
                )));
            }

            let target_meta = staged_table.metadata();
            let snapshot_opt = stage_fresh_snapshot_for_ctas(
                staged_table,
                data_files,
                Operation::Overwrite,
                base_snapshot_id.is_some()
                    || latest_existing.metadata().current_snapshot_id().is_some(),
                extra_summary_props,
            )
            .await?;

            let mut target_props = target_meta.properties().clone();
            target_props.remove("format-version");
            let removals: Vec<String> = previous_property_keys
                .into_iter()
                .chain(latest_existing.metadata().properties().keys().cloned())
                .filter(|k| !target_props.contains_key(k))
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect();
            let target_spec: &PartitionSpec = target_meta.default_partition_spec().as_ref();
            let updates = build_metadata_definition_updates(
                None,
                (target_meta.format_version() > latest_existing.metadata().format_version())
                    .then_some(target_meta.format_version()),
                target_meta.current_schema().as_ref().clone(),
                UnboundPartitionSpec::from(target_spec.clone()),
                target_meta.default_sort_order().as_ref().clone(),
                None,
                removals,
                target_props,
                snapshot_opt,
            );

            let requirements = vec![
                TableRequirement::UuidMatch {
                    uuid: latest_existing.metadata().uuid(),
                },
                TableRequirement::RefSnapshotIdMatch {
                    r#ref: MAIN_BRANCH.to_string(),
                    snapshot_id: latest_existing.metadata().current_snapshot_id(),
                },
            ];
            let committed = committer
                .commit_updates(&latest_existing, requirements, updates)
                .await?;
            Ok((insert_rows, committed))
        }
    }
}

#[cfg(test)]
mod tests {
    use iceberg::spec::FormatVersion;
    use iceberg::spec::PrimitiveType;
    use iceberg::spec::TableMetadataBuilder;
    use iceberg::spec::Transform;

    use super::*;

    #[test]
    fn test_shift_schema_and_spec_for_replace_avoids_field_id_collisions() {
        let raw_schema = IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                NestedField::required(1, "code", IcebergType::Primitive(PrimitiveType::String))
                    .into(),
                NestedField::optional(2, "amount", IcebergType::Primitive(PrimitiveType::Long))
                    .into(),
            ])
            .build()
            .unwrap();
        let shifted = shift_schema_for_replace(&raw_schema, 10, 2).unwrap();
        assert_eq!(shifted.schema_id(), 2);
        assert_eq!(shifted.field_by_name("code").unwrap().id, 11);
        assert_eq!(shifted.field_by_name("amount").unwrap().id, 12);

        let raw_spec = UnboundPartitionSpec::builder()
            .with_spec_id(0)
            .add_partition_field(1, "code", Transform::Identity)
            .unwrap()
            .build();
        let shifted_spec = shift_unbound_spec_for_replace(Some(&raw_spec), 10, 3, 1005).unwrap();
        assert_eq!(shifted_spec.spec_id(), Some(3));
        assert_eq!(shifted_spec.fields()[0].source_id, 11);
        assert_eq!(shifted_spec.fields()[0].field_id, Some(1005));

        let old_fields: Vec<_> = (1..=10)
            .map(|i| {
                NestedField::optional(
                    i,
                    format!("old_c{i}"),
                    IcebergType::Primitive(PrimitiveType::Int),
                )
                .into()
            })
            .collect();
        let old_schema = IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(old_fields)
            .build()
            .unwrap();
        let base_meta = TableMetadataBuilder::new(
            old_schema.clone(),
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "memory:///wh/db/t".to_string(),
            FormatVersion::V3,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let meta = base_meta
            .into_builder(None)
            .add_schema(shifted)
            .unwrap()
            .set_current_schema(-1)
            .unwrap()
            .add_partition_spec(shifted_spec)
            .unwrap()
            .set_default_partition_spec(-1)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        assert_eq!(meta.last_column_id(), 12);
        assert_eq!(meta.default_partition_spec().fields()[0].source_id, 11);

        // Concurrent table with a different UUID must never be classified as owned by this CTAS.
        let other_meta = TableMetadataBuilder::new(
            old_schema,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "memory:///wh/db/t".to_string(),
            FormatVersion::V3,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let other_tbl = iceberg::table::Table::builder()
            .identifier(TableIdent::from_strs(["db", "t"]).unwrap())
            .metadata(Arc::new(other_meta))
            .file_io(iceberg::io::FileIOBuilder::new("memory").build().unwrap())
            .build()
            .unwrap();
        assert_eq!(
            classify_staged_rest_presence(meta.uuid(), None),
            StagedRestPresence::DeferredAssertCreate
        );
        assert_eq!(
            classify_staged_rest_presence(other_tbl.metadata().uuid(), Some(&other_tbl)),
            StagedRestPresence::CreatedImmediatelyByUs
        );
        assert_eq!(
            classify_staged_rest_presence(meta.uuid(), Some(&other_tbl)),
            StagedRestPresence::ConcurrentForeignTable
        );
    }
}
