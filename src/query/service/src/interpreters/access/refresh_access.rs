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

use std::sync::Arc;

use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::principal::GrantObject;
use databend_common_meta_app::principal::UserPrivilegeType;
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

pub(crate) async fn check_refresh_virtual_column_access(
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
            UserPrivilegeType::Super,
            false,
            false,
        )
        .await
}

impl PrivilegeAccess {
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
                pinned_db_id.set(after);
                Ok(())
            }
            RefreshScope::Table {
                catalog,
                database,
                table: name,
                component,
                pinned_target,
            } => {
                let is_temp = self.is_resolved_temp_table(catalog, database, name).await;
                let before = if is_temp {
                    None
                } else {
                    self.current_table_ids(catalog, database, name).await.ok()
                };
                self.validate_refresh_component_access(catalog, database, name, component)
                    .await?;
                let table = self.ctx.get_table(catalog, database, name).await?;
                if !is_temp {
                    let after_db_id = self.current_database_id(catalog, database).await?;
                    let after = (after_db_id, table.get_id());
                    if before != Some(after) {
                        return Err(maintenance_target_changed(&format!("{database}.{name}")));
                    }
                    pinned_target.set(after);
                }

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
                validate(UserPrivilegeType::Alter).await
            }
            RefreshComponentFilter::VirtualColumns { .. } => {
                validate(UserPrivilegeType::Super).await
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

    async fn current_table_ids(
        &self,
        catalog: &str,
        database: &str,
        table: &str,
    ) -> Result<(u64, u64)> {
        let database_id = self.current_database_id(catalog, database).await?;
        let table = self.ctx.get_table(catalog, database, table).await?;
        Ok((database_id, table.get_id()))
    }
}
