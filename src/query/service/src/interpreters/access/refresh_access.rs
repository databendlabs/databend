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

use std::future::Future;
use std::sync::Arc;

use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::principal::GrantObject;
use databend_common_meta_app::principal::UserPrivilegeType;
use databend_common_meta_app::schema::is_materialized_view_engine;
use databend_common_sql::plans::MaintenanceAuthPin;
use databend_common_sql::plans::MaintenanceTarget;
use databend_common_sql::plans::PinnedTableTarget;
use databend_common_sql::plans::ReclusterPlan;
use databend_common_sql::plans::RefreshComponentFilter;
use databend_common_sql::plans::RefreshPlan;
use databend_common_sql::plans::RefreshScope;
use databend_common_storages_fuse::FuseTable;

use super::PrivilegeAccess;
use crate::interpreters::refresh::is_pure_location_refresh_selection;
use crate::interpreters::refresh::validate_refresh_data_predicate;
use crate::sessions::QueryContext;
use crate::sessions::TableContextTableAccess;

fn maintenance_target_changed(name: &str) -> ErrorCode {
    ErrorCode::InvalidOperation(format!(
        "Maintenance target changed during authorization: '{name}'"
    ))
}

pub(crate) async fn check_refresh_mv_source_access(
    ctx: Arc<QueryContext>,
    mv_table: &dyn Table,
) -> Result<()> {
    PrivilegeAccess::new(ctx)
        .validate_mv_source_access(mv_table)
        .await
}

pub(crate) async fn check_refresh_select_access(
    ctx: Arc<QueryContext>,
    catalog: &str,
    database: &str,
    table: &str,
) -> Result<()> {
    PrivilegeAccess::new(ctx)
        .validate_table_access(
            catalog,
            database,
            table,
            UserPrivilegeType::Select,
            false,
            false,
        )
        .await
}

pub(crate) async fn check_refresh_virtual_column_access(
    ctx: Arc<QueryContext>,
    catalog: &str,
    database: &str,
    table: &str,
) -> Result<()> {
    let access = PrivilegeAccess::new(ctx.clone());
    access
        .validate_table_access(
            catalog,
            database,
            table,
            UserPrivilegeType::Super,
            false,
            false,
        )
        .await?;
    let resolved = ctx.get_table(catalog, database, table).await?;
    if is_materialized_view_engine(resolved.engine()) {
        access.validate_mv_source_access(resolved.as_ref()).await?;
    }
    Ok(())
}

impl PrivilegeAccess {
    /// Checks a compaction stage (`COMPACT` or `COMPACT SEGMENT`) and pins its resolved target.
    pub(super) async fn validate_compact_access(
        &self,
        catalog: &str,
        database: &str,
        table: &str,
        pinned_target: &MaintenanceAuthPin<PinnedTableTarget>,
    ) -> Result<()> {
        self.validate_and_pin_table_target(catalog, database, table, pinned_target, async {
            self.validate_table_access(
                catalog,
                database,
                table,
                UserPrivilegeType::Super,
                false,
                false,
            )
            .await?;
            if let Ok(resolved) = self.ctx.get_table(catalog, database, table).await
                && is_materialized_view_engine(resolved.engine())
            {
                self.validate_mv_source_access(resolved.as_ref()).await?;
            }
            Ok(())
        })
        .await?;
        Ok(())
    }

    /// Checks a `RECLUSTER` stage and pins its resolved target.
    pub(super) async fn validate_recluster_access(&self, plan: &ReclusterPlan) -> Result<()> {
        self.validate_and_pin_table_target(
            &plan.catalog,
            &plan.database,
            &plan.table,
            &plan.pinned_target,
            async {
                match &plan.target {
                    MaintenanceTarget::Table => {
                        self.validate_table_access(
                            &plan.catalog,
                            &plan.database,
                            &plan.table,
                            UserPrivilegeType::Alter,
                            false,
                            false,
                        )
                        .await?;
                        if let Ok(resolved) = self
                            .ctx
                            .get_table(&plan.catalog, &plan.database, &plan.table)
                            .await
                            && is_materialized_view_engine(resolved.engine())
                        {
                            self.validate_mv_source_access(resolved.as_ref()).await?;
                        }
                        Ok(())
                    }
                    MaintenanceTarget::MaterializedView { table_id } => {
                        let table = self
                            .ctx
                            .get_table(&plan.catalog, &plan.database, &plan.table)
                            .await?;
                        if table.get_id() != *table_id {
                            return Err(maintenance_target_changed(&format!(
                                "{}.{}",
                                plan.database, plan.table
                            )));
                        }
                        self.validate_mv_source_access(table.as_ref()).await
                    }
                }
            },
        )
        .await?;
        Ok(())
    }

    /// Checks a refresh and pins the objects that were checked, for the execution to verify.
    pub(super) async fn validate_refresh_access(
        &self,
        plan: &RefreshPlan,
        check_udfs: bool,
    ) -> Result<()> {
        match &plan.scope {
            // The same privileges as VACUUM TABLES.
            RefreshScope::Tables { database: None, .. } => {
                self.validate_access(&GrantObject::Global, UserPrivilegeType::Super, false, false)
                    .await
            }
            RefreshScope::Tables {
                catalog,
                database: Some(database),
                pinned_db_id,
            } => {
                let before = self.current_database_id(catalog, database).await;
                self.validate_db_access(catalog, database, UserPrivilegeType::Super, false)
                    .await?;
                let after = self.current_database_id(catalog, database).await?;
                if before.ok() != Some(after) {
                    return Err(maintenance_target_changed(database));
                }
                pinned_db_id
                    .pin(after)
                    .map_err(|_| maintenance_target_changed(database))?;
                Ok(())
            }
            RefreshScope::Table {
                catalog,
                database,
                table: name,
                component,
                pinned_target,
            } => {
                let table = self
                    .validate_and_pin_table_target(
                        catalog,
                        database,
                        name,
                        pinned_target,
                        self.validate_refresh_component_access(catalog, database, name, component),
                    )
                    .await?;

                let Some(selection) = &plan.selection else {
                    return Ok(());
                };
                if FuseTable::try_from_table(table.as_ref()).is_err()
                    || is_pure_location_refresh_selection(
                        &self.ctx,
                        table.as_ref(),
                        &plan.location_selection,
                        &plan.selection,
                    )?
                {
                    return Ok(());
                }
                // The number of refreshed blocks tells which rows match the predicate.
                self.validate_table_access(
                    catalog,
                    database,
                    name,
                    UserPrivilegeType::Select,
                    false,
                    false,
                )
                .await?;
                let predicate = validate_refresh_data_predicate(&self.ctx, &table, selection)?;
                let udfs = if check_udfs {
                    predicate.get_udf_names()?
                } else {
                    Default::default()
                };
                if udfs.is_empty() {
                    return Ok(());
                }
                self.validate_udf_access(udfs).await
            }
        }
    }

    /// Captures the target identity before and after `check_access`, rejects concurrent target
    /// swaps (including temporary-table shadowing changes), and pins the verified identity.
    async fn validate_and_pin_table_target<F>(
        &self,
        catalog: &str,
        database: &str,
        table_name: &str,
        pinned_target: &MaintenanceAuthPin<PinnedTableTarget>,
        check_access: F,
    ) -> Result<Arc<dyn Table>>
    where
        F: Future<Output = Result<()>>,
    {
        let is_temp = self
            .is_resolved_temp_table(catalog, database, table_name)
            .await;
        let before = self
            .try_resolve_table_target(catalog, database, table_name, is_temp)
            .await;
        check_access.await?;
        let table = self.ctx.get_table(catalog, database, table_name).await?;
        if table.is_temp() != is_temp {
            return Err(maintenance_target_changed(&format!(
                "{database}.{table_name}"
            )));
        }
        let database_id = if is_temp {
            None
        } else {
            Some(self.current_database_id(catalog, database).await?)
        };
        let after = PinnedTableTarget {
            database_id,
            table_id: table.get_id(),
            is_temp: Some(is_temp),
        };
        if before != Some(after) {
            return Err(maintenance_target_changed(&format!(
                "{database}.{table_name}"
            )));
        }
        pinned_target
            .pin(after)
            .map_err(|_| maintenance_target_changed(&format!("{database}.{table_name}")))?;
        Ok(table)
    }

    /// A refresh of all components takes the privileges of each component the table has.
    async fn validate_refresh_component_access(
        &self,
        catalog: &str,
        database: &str,
        table: &str,
        component: &RefreshComponentFilter,
    ) -> Result<()> {
        let validate = |privilege| {
            self.validate_table_access(catalog, database, table, privilege, false, false)
        };
        match component {
            RefreshComponentFilter::Indexes { .. } => {
                self.validate_table_index_access(catalog, database, table)
                    .await
            }
            RefreshComponentFilter::StoredColumns { .. } => {
                self.access_system_history(
                    Some(catalog),
                    Some(database),
                    None,
                    UserPrivilegeType::Alter,
                )?;
                if let Ok(resolved) = self.ctx.get_table(catalog, database, table).await
                    && is_materialized_view_engine(resolved.engine())
                {
                    return self.validate_mv_source_access(resolved.as_ref()).await;
                }
                validate(UserPrivilegeType::Alter).await
            }
            RefreshComponentFilter::VirtualColumns { .. } => {
                validate(UserPrivilegeType::Super).await?;
                if let Ok(resolved) = self.ctx.get_table(catalog, database, table).await
                    && is_materialized_view_engine(resolved.engine())
                {
                    self.validate_mv_source_access(resolved.as_ref()).await?;
                }
                Ok(())
            }
            RefreshComponentFilter::All => {
                self.validate_table_index_access(catalog, database, table)
                    .await?;
                let resolved = self.ctx.get_table(catalog, database, table).await?;
                let has_virtual_columns = FuseTable::try_from_table(resolved.as_ref())
                    .is_ok_and(|table| table.enable_virtual_column());
                if has_virtual_columns {
                    validate(UserPrivilegeType::Super).await?;
                }
                Ok(())
            }
        }
    }

    async fn current_database_id(&self, catalog: &str, database: &str) -> Result<u64> {
        let catalog = self.ctx.get_catalog(catalog).await?;
        let database = catalog
            .get_database(&self.ctx.get_tenant(), database)
            .await?;
        Ok(database.get_db_info().database_id.db_id)
    }

    async fn try_resolve_table_target(
        &self,
        catalog: &str,
        database: &str,
        table_name: &str,
        is_temp: bool,
    ) -> Option<PinnedTableTarget> {
        let table = self
            .ctx
            .get_table(catalog, database, table_name)
            .await
            .ok()?;
        if table.is_temp() != is_temp {
            return None;
        }
        let database_id = if is_temp {
            None
        } else {
            Some(self.current_database_id(catalog, database).await.ok()?)
        };
        Some(PinnedTableTarget {
            database_id,
            table_id: table.get_id(),
            is_temp: Some(is_temp),
        })
    }
}
