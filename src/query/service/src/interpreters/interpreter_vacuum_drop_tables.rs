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

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use chrono::Duration;
use databend_common_catalog::catalog::Catalog;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_license::license::Feature::Vacuum;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_meta_api::GarbageCollectionApi;
use databend_common_meta_api::TableApi;
use databend_common_meta_app::schema::DBIdTableName;
use databend_common_meta_app::schema::DroppedId;
use databend_common_meta_app::schema::GcDroppedTableReq;
use databend_common_meta_app::schema::ListDroppedTableReq;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::parse_clone_group_id;
use databend_common_meta_app::storage::StorageParams;
use databend_common_meta_store::MetaStore;
use databend_common_sql::plans::VacuumDropTablePlan;
use databend_common_storages_fuse::FuseTable;
use databend_common_users::UserApiProvider;
use databend_enterprise_vacuum_handler::get_vacuum_handler;
use databend_storages_common_table_meta::meta::parse_storage_prefix;
use databend_storages_common_table_meta::table::is_fuse_backed_engine;
use databend_storages_common_table_meta::table::is_retired_engine;
use log::info;
use log::warn;
use opendal::raw::build_abs_path;
use opendal::raw::normalize_path;
use opendal::raw::normalize_root;

use crate::interpreters::Interpreter;
use crate::interpreters::common::log_lineage_object_deletion;
use crate::pipelines::PipelineBuildResult;
use crate::sessions::QueryContext;
use crate::sessions::TableContextLicense;
use crate::sessions::TableContextQueryState;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTableAccess;

pub struct VacuumDropTablesInterpreter {
    ctx: Arc<QueryContext>,
    plan: VacuumDropTablePlan,
}

impl VacuumDropTablesInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: VacuumDropTablePlan) -> Result<Self> {
        Ok(VacuumDropTablesInterpreter { ctx, plan })
    }

    /// Classify retained tables for diagnostics only. Metadata GC must continue to use the
    /// complete unreclaimed set, including normal clone deferrals, to protect their databases.
    fn classify_unreclaimed_tables(
        unreclaimed_table_ids: &HashSet<u64>,
        deferred_clone_ids: &HashSet<u64>,
    ) -> (Vec<u64>, Vec<u64>) {
        let (mut deferred, mut failed): (Vec<_>, Vec<_>) = unreclaimed_table_ids
            .iter()
            .copied()
            .partition(|id| deferred_clone_ids.contains(id));
        deferred.sort_unstable();
        failed.sort_unstable();
        (deferred, failed)
    }

    /// For each dropped S3 external table, find the table that now has its name in the same
    /// database. If that table uses the same bucket and endpoint, return the dropped table's
    /// storage params with the whole credential group (AK, SK, token, role ARN, external ID)
    /// taken from the current table. Vacuum retries with them when the dropped table's own
    /// credentials are denied access, e.g. after `CREATE OR REPLACE` moved the table from an
    /// AK/SK to an IAM role and the old AK/SK was deleted.
    async fn fallback_storage_params(
        meta_api: &MetaStore,
        fuse_tables: &[TableInfo],
        containing_db: &BTreeMap<u64, u64>,
    ) -> HashMap<u64, StorageParams> {
        let mut fallbacks = HashMap::new();
        for table_info in fuse_tables {
            let table_id = table_info.ident.table_id;
            let Some(StorageParams::S3(dropped)) = &table_info.meta.storage_params else {
                continue;
            };
            let Some(db_id) = containing_db.get(&table_id) else {
                continue;
            };
            let name = DBIdTableName::new(*db_id, &table_info.name);
            let current = match meta_api.get_table_in_db(&name).await {
                Ok(Some(current)) => current,
                Ok(None) => continue,
                Err(err) => {
                    warn!(
                        "failed to get the current table {} for dropped table {}: {}",
                        name, table_id, err
                    );
                    continue;
                }
            };
            let (_, current_id, current_meta) = current.unpack();
            let Some(StorageParams::S3(current)) = &current_meta.data.storage_params else {
                continue;
            };
            if current.bucket != dropped.bucket
                || current.endpoint_url.trim_end_matches('/')
                    != dropped.endpoint_url.trim_end_matches('/')
            {
                continue;
            }
            // The retry removes the dropped table's directory recursively. Do not let it reach
            // the current table's data, e.g. when the current table's location is inside it.
            let dropped_dir = data_dir(&dropped.root, &table_info.meta.options, table_id);
            let current_dir = data_dir(
                &current.root,
                &current_meta.data.options,
                current_id.table_id,
            );
            let (Some(dropped_dir), Some(current_dir)) = (dropped_dir, current_dir) else {
                continue;
            };
            if current_dir.starts_with(&dropped_dir) || dropped_dir.starts_with(&current_dir) {
                warn!(
                    "skip credential fallback for dropped table {}: its directory {} overlaps {} of current table {}",
                    table_id, dropped_dir, current_dir, current_id.table_id
                );
                continue;
            }
            let mut params = dropped.clone();
            params.access_key_id = current.access_key_id.clone();
            params.secret_access_key = current.secret_access_key.clone();
            params.security_token = current.security_token.clone();
            params.role_arn = current.role_arn.clone();
            params.external_id = current.external_id.clone();
            if params == *dropped {
                continue;
            }
            info!(
                "dropped table {} may retry vacuum with the credentials of current table {}",
                table_id, current_id.table_id
            );
            fallbacks.insert(table_id, StorageParams::S3(params));
        }
        fallbacks
    }

    /// Vacuum metadata of dropped tables and databases.
    ///
    /// Returns the approximate number of metadata keys removed.
    async fn gc_drop_tables(
        &self,
        catalog: Arc<dyn Catalog>,
        drop_ids: Vec<DroppedId>,
    ) -> Result<usize> {
        info!(
            "vacuum metadata of dropped table from db {:?}",
            self.plan.database,
        );

        let mut drop_db_ids = vec![];
        let mut drop_db_table_ids = vec![];
        for drop_id in drop_ids {
            match drop_id {
                DroppedId::Db { .. } => {
                    drop_db_ids.push(drop_id);
                }
                DroppedId::Table { .. } => {
                    drop_db_table_ids.push(drop_id);
                }
            }
        }

        info!(
            "found {} database meta data and {} table metadata need to be cleaned",
            drop_db_ids.len(),
            drop_db_table_ids.len()
        );

        let chunk_size = 50;

        let mut num_meta_keys_removed = 0;

        // Tag references cleanup is now handled in meta-service layer:
        // - Table tag refs: cleaned up in remove_data_for_dropped_table (garbage_collection_api.rs)
        // - Database tag refs: cleaned up in drop_database_meta (database_util.rs)

        // first gc drop table ids
        for c in drop_db_table_ids.chunks(chunk_size) {
            info!("vacuum drop {} table ids: {:?}", c.len(), c);
            let req = GcDroppedTableReq {
                tenant: self.ctx.get_tenant(),
                catalog: self.plan.catalog.clone(),
                drop_ids: c.to_vec(),
            };
            num_meta_keys_removed += catalog.gc_drop_tables(req).await?;
            for drop_id in c {
                if let DroppedId::Table { id, .. } = drop_id {
                    log_lineage_object_deletion(&self.ctx, id.table_id);
                }
            }
        }

        // then gc drop db ids
        for c in drop_db_ids.chunks(chunk_size) {
            info!("vacuum drop {} db ids: {:?}", c.len(), c);
            let req = GcDroppedTableReq {
                tenant: self.ctx.get_tenant(),
                catalog: self.plan.catalog.clone(),
                drop_ids: c.to_vec(),
            };
            num_meta_keys_removed += catalog.gc_drop_tables(req).await?;
        }

        Ok(num_meta_keys_removed)
    }
}

#[async_trait::async_trait]
impl Interpreter for VacuumDropTablesInterpreter {
    fn name(&self) -> &str {
        "VacuumDropTablesInterpreter"
    }

    fn is_maintenance(&self) -> bool {
        true
    }

    fn is_ddl(&self) -> bool {
        true
    }

    #[async_backtrace::framed]
    fn execute2(&self) -> futures::future::BoxFuture<'_, Result<PipelineBuildResult>> {
        Box::pin(async move {
            LicenseManagerSwitch::instance()
                .check_enterprise_enabled(self.ctx.get_license_key(), Vacuum)?;

            let ctx = self.ctx.clone();
            let duration =
                Duration::days(ctx.get_settings().get_data_retention_time_in_days()? as i64);

            let retention_time = chrono::Utc::now() - duration;

            // Set the vacuum timestamp before cleanup so later undrop operations are blocked.
            let tenant = ctx.get_tenant();
            let meta_api = UserApiProvider::instance().get_meta_store_client();
            meta_api
            .fetch_set_vacuum_timestamp(&tenant, retention_time)
            .await
            .map_err(|e| {
                ErrorCode::MetaStorageError(format!(
                    "Failed to set vacuum timestamp before vacuum operation: {}. Vacuum aborted to prevent data inconsistency.",
                    e
                ))
            })?;
            let catalog = self.ctx.get_catalog(self.plan.catalog.as_str()).await?;
            info!(
                "=== VACUUM DROP TABLE STARTED === db: {:?}, retention_days: {}, retention_time: {:?}",
                self.plan.database,
                ctx.get_settings().get_data_retention_time_in_days()?,
                retention_time
            );
            // if database if empty, vacuum all tables
            let database_name = if self.plan.database.is_empty() {
                None
            } else {
                Some(self.plan.database.clone())
            };

            let tenant = self.ctx.get_tenant();
            let (tables, drop_ids) = catalog
                .get_drop_table_infos(ListDroppedTableReq::new4(
                    &tenant,
                    database_name,
                    Some(retention_time),
                    None,
                ))
                .await?;

            // map: table id to its belonging db id
            let mut containing_db = BTreeMap::new();
            for drop_id in &drop_ids {
                if let DroppedId::Table { name, id } = drop_id {
                    containing_db.insert(id.table_id, name.db_id);
                }
            }

            info!(
                "vacuum drop table from db {:?}, found {} tables: [{}], drop_ids: {:?}",
                self.plan.database,
                tables.len(),
                tables
                    .iter()
                    .map(|t| format!("{}(id:{})", t.name, t.ident.table_id))
                    .collect::<Vec<_>>()
                    .join(", "),
                drop_ids
            );

            let tables_count = tables.len();
            let mut unreclaimed_table_ids = HashSet::new();
            let mut fuse_tables = Vec::new();
            for table_info in tables {
                if is_fuse_backed_engine(table_info.engine()) {
                    // Physical GC needs storage parameters, not a fully initialized
                    // reader/writer that can reject old or invalid table options.
                    fuse_tables.push(table_info);
                } else if is_retired_engine(table_info.engine()) {
                    // Retired engines are read-only external engines whose implementation
                    // has been removed. Databend owns no data files for them, so metadata GC
                    // is sufficient and the engine does not need to be instantiated.
                    info!(
                        "reclaim metadata only for dropped table {} (id:{}) with retired engine {}",
                        table_info.desc,
                        table_info.ident.table_id,
                        table_info.engine()
                    );
                } else if let Err(err) = catalog.get_table_by_info(&table_info) {
                    // Known non-Fuse engines only need metadata GC. Do not silently
                    // remove metadata for an unknown or uninitializable engine.
                    let msg = format!(
                        "Failed to initialize dropped table {} (id:{}): {}",
                        table_info.desc, table_info.ident.table_id, err
                    );
                    warn!("{}", msg);
                    ctx.push_warning(msg);
                    unreclaimed_table_ids.insert(table_info.ident.table_id);
                }
            }

            // Clone members can reference ancestor-owned files. Only current lineage leaves are
            // authorized for physical directory removal; stale bindings conservatively block it.
            let mut candidate_clone_groups = BTreeMap::<u64, Vec<u64>>::new();
            for table_info in &fuse_tables {
                if let Some(group_id) = parse_clone_group_id(&table_info.meta.options)
                    .ok()
                    .flatten()
                {
                    candidate_clone_groups
                        .entry(group_id)
                        .or_default()
                        .push(table_info.ident.table_id);
                }
            }
            // Bindings track lineage, not actual file references. A descendant binding retains its
            // dropped ancestor's whole directory even after all shared data has been rewritten.
            // Directory removal proceeds from lineage leaves, subject to each table's DROP retention.
            // TODO(zhyass): reclaim ancestor-owned objects once no retained descendant state
            // references them.
            // Only a verified member that still has a clone child is a normal deferral. Tables
            // outside a valid lineage are abnormal and stay in the user-facing warning.
            let mut deferred_clone_ids = HashSet::new();
            let mut safe_clone_table_ids = HashSet::new();
            for (group_id, candidate_ids) in candidate_clone_groups {
                let bindings = catalog.list_clone_group_bindings(group_id).await?;
                let members = match FuseTable::clone_descendant_ids(group_id, group_id, &bindings) {
                    Ok(members) => members,
                    Err(error) => {
                        info!(
                            "defer vacuum of clone group {} with invalid lineage: {}",
                            group_id, error
                        );
                        continue;
                    }
                };
                let direct_sources = bindings
                    .into_iter()
                    .map(|(_, source_id)| source_id)
                    .collect::<HashSet<_>>();
                for table_id in candidate_ids {
                    if table_id != group_id && !members.contains(&table_id) {
                        continue;
                    }
                    if direct_sources.contains(&table_id) {
                        deferred_clone_ids.insert(table_id);
                    } else {
                        safe_clone_table_ids.insert(table_id);
                    }
                }
            }

            let fallback_storage_params =
                Self::fallback_storage_params(&meta_api, &fuse_tables, &containing_db).await;
            let handler = get_vacuum_handler();
            let threads_nums = self.ctx.get_settings().get_max_vacuum_threads()? as usize;
            let unreclaimed_fuse_table_ids = handler
                .do_vacuum_drop_tables(
                    threads_nums,
                    fuse_tables,
                    safe_clone_table_ids,
                    fallback_storage_params,
                )
                .await?;
            // A clone member that still has descendants is deferred, not failed: its metadata is
            // retained until the lineage lets it go, so do not warn about it on every run.
            let mut ids = unreclaimed_fuse_table_ids
                .iter()
                .filter(|id| !deferred_clone_ids.contains(id))
                .copied()
                .collect::<Vec<_>>();
            if !ids.is_empty() {
                ids.sort_unstable();
                ctx.push_warning(format!(
                    "Failed to vacuum dropped tables {:?}; their metadata is retained. See server logs for details.",
                    ids
                ));
            }
            unreclaimed_table_ids.extend(unreclaimed_fuse_table_ids);
            let (deferred_table_ids, failed_table_ids) =
                Self::classify_unreclaimed_tables(&unreclaimed_table_ids, &deferred_clone_ids);

            let unreclaimed_db_ids = unreclaimed_table_ids
                .iter()
                .map(|id| {
                    containing_db.get(id).copied().ok_or_else(|| {
                        ErrorCode::Internal(format!(
                            "unreclaimed table {id} has no containing database"
                        ))
                    })
                })
                .collect::<Result<HashSet<_>>>()?;

            let mut success_dropped_ids = vec![];
            // Since drop_ids contains view IDs, any views (if present) will be added to
            // the success_dropped_id list, with removal from the meta-server attempted later.
            for drop_id in drop_ids {
                match &drop_id {
                    DroppedId::Db { db_id, db_name: _ } => {
                        if !unreclaimed_db_ids.contains(db_id) {
                            success_dropped_ids.push(drop_id);
                        }
                    }
                    DroppedId::Table { name: _, id } => {
                        if !unreclaimed_table_ids.contains(&id.table_id) {
                            success_dropped_ids.push(drop_id);
                        }
                    }
                }
            }
            info!(
                "vacuum drop table summary - retained dbs: {}, deferred by clone: {}, failed tables: {}, metadata items eligible for cleanup: {}",
                unreclaimed_db_ids.len(),
                deferred_table_ids.len(),
                failed_table_ids.len(),
                success_dropped_ids.len()
            );
            if !deferred_table_ids.is_empty() {
                info!("deferred clone table ids: {:?}", deferred_table_ids);
            }
            if !failed_table_ids.is_empty() {
                info!("failed table ids: {:?}", failed_table_ids);
            }

            let num_meta_keys_removed = self.gc_drop_tables(catalog, success_dropped_ids).await?;
            let reclaimed_count = tables_count - unreclaimed_table_ids.len();

            info!(
                "=== VACUUM DROP TABLE COMPLETED === reclaimed: {}, deferred_by_clone: {}, failed: {}, total: {}, num_meta_keys_removed: {}",
                reclaimed_count,
                deferred_table_ids.len(),
                failed_table_ids.len(),
                tables_count,
                num_meta_keys_removed
            );

            Ok(PipelineBuildResult::create())
        })
    }
}

/// The data directory of a Fuse table in its bucket, as `a/b/c/`, normalized the way OpenDAL
/// resolves the path that vacuum removes.
fn data_dir(root: &str, options: &BTreeMap<String, String>, table_id: u64) -> Option<String> {
    let prefix = parse_storage_prefix(options, table_id).ok()?;
    let path = normalize_path(&format!("{prefix}/"));
    Some(build_abs_path(&normalize_root(root), &path))
}
