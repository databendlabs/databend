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

use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContextCachePolicy;
use databend_common_catalog::table_context::TableContextQueryState;
use databend_common_exception::Result;
use databend_common_license::license::Feature::Vacuum;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_sql::plans::VacuumAllPlan;
use databend_common_sql::plans::VacuumDropTablePlan;
use databend_common_sql::plans::VacuumTablesPlan;
use databend_common_sql::plans::VacuumTemporaryFilesPlan;
use databend_common_sql::plans::VacuumVirtualColumnPlan;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::cleanup_unreferenced_virtual_column_v2_files;
use databend_common_storages_fuse::operations::probe_virtual_column_files;
use databend_common_storages_fuse::table_functions::vacuum_dropped_table_indexes;
use futures_util::StreamExt;
use futures_util::stream;
use log::info;
use log::warn;

use crate::interpreters::Interpreter;
use crate::interpreters::VacuumDropTablesInterpreter;
use crate::interpreters::VacuumTablesInterpreter;
use crate::interpreters::VacuumTemporaryFilesInterpreter;
use crate::interpreters::VacuumVirtualColumnInterpreter;
use crate::pipelines::PipelineBuildResult;
use crate::sessions::QueryContext;
use crate::sessions::TableContext;
use crate::sessions::TableContextLicense;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTableAccess;

pub struct VacuumAllInterpreter {
    ctx: Arc<QueryContext>,
    plan: VacuumAllPlan,
}

impl VacuumAllInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: VacuumAllPlan) -> Result<Self> {
        Ok(Self { ctx, plan })
    }

    #[async_backtrace::framed]
    async fn vacuum_virtual_columns(&self, catalog: &Arc<dyn Catalog>) -> Result<()> {
        let tenant = self.ctx.get_tenant();
        let databases = catalog.list_databases(&tenant).await?;
        let mut candidates = Vec::new();

        for database in databases {
            if let Err(err) = self.ctx.check_aborting() {
                return Err(err.with_context("vacuum virtual columns aborted"));
            }
            if database.engine().eq_ignore_ascii_case("SYSTEM") {
                continue;
            }
            let db_name = database.name().to_string();
            let tables = catalog.list_tables(&tenant, &db_name).await?;
            for table in tables {
                let Ok(fuse_table) = FuseTable::try_from_table(table.as_ref()) else {
                    continue;
                };
                if fuse_table.is_read_only_for_maintenance() || fuse_table.is_column_oriented() {
                    continue;
                }
                let table_name = fuse_table.get_table_info().name.clone();
                candidates.push((db_name.clone(), table_name, fuse_table.clone()));
            }
        }

        if candidates.is_empty() {
            return Ok(());
        }

        let probe_concurrency =
            (self.ctx.get_settings().get_max_vacuum_threads()? as usize).clamp(1, 16);
        let mut probes = stream::iter(candidates.into_iter().map(
            |(db_name, table_name, table)| async move {
                let probe = probe_virtual_column_files(&table).await;
                (db_name, table_name, table, probe)
            },
        ))
        .buffer_unordered(probe_concurrency);

        let table_ctx: Arc<dyn TableContext> = self.ctx.clone();
        while let Some((db_name, table_name, table, probe)) = probes.next().await {
            if let Err(err) = self.ctx.check_aborting() {
                return Err(err.with_context("vacuum virtual columns aborted"));
            }
            let (v1_files, v2_files) = match probe {
                Ok(files) => files,
                Err(err) if err.is_abort() => return Err(err),
                Err(err) => {
                    warn!(
                        "probe virtual column files for {}.{} failed: {}",
                        db_name, table_name, err
                    );
                    continue;
                }
            };

            if v1_files.is_empty() && v2_files.is_empty() {
                continue;
            }

            let res = if !v1_files.is_empty() {
                async {
                    VacuumVirtualColumnInterpreter::try_create(
                        self.ctx.clone(),
                        VacuumVirtualColumnPlan {
                            catalog: self.plan.catalog.clone(),
                            database: db_name.clone(),
                            table: table_name.clone(),
                        },
                    )?
                    .execute2()
                    .await
                    .map(|_| ())
                }
                .await
            } else {
                cleanup_unreferenced_virtual_column_v2_files(table_ctx.clone(), &table, v2_files)
                    .await
                    .map(|removed| {
                        if removed > 0 {
                            info!(
                                "vacuum virtual column v2 for {}.{} removed {} files",
                                db_name, table_name, removed
                            );
                        }
                    })
            };

            if let Err(err) = res {
                if err.is_abort() {
                    return Err(err);
                }
                warn!(
                    "vacuum virtual column for {}.{} failed: {}",
                    db_name, table_name, err
                );
            }
        }

        Ok(())
    }
}

#[async_trait::async_trait]
impl Interpreter for VacuumAllInterpreter {
    fn name(&self) -> &str {
        "VacuumAllInterpreter"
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
            self.ctx
                .set_cache_policy(self.ctx.cache_policy().at_most(CachePolicy::MAINTENANCE));

            // Phase 1: base tables (snapshots, segments, blocks, zone maps, table stats, indexes).
            VacuumTablesInterpreter::try_create(self.ctx.clone(), VacuumTablesPlan {
                catalog: self.plan.catalog.clone(),
                database: None,
            })?
            .execute2()
            .await?;

            // Phase 2: dropped tables and databases (data + metadata + clone-group unbinding).
            VacuumDropTablesInterpreter::try_create(self.ctx.clone(), VacuumDropTablePlan {
                catalog: self.plan.catalog.clone(),
                database: String::new(),
            })?
            .execute2()
            .await?;

            // Phase 3: virtual column sidecars (`_vb/` and `_vb_v2/`), after Phase 1 pruned
            // expired owner snapshots and Phase 2 released soft-dropped clone bindings.
            let catalog = self.ctx.get_catalog(&self.plan.catalog).await?;
            self.vacuum_virtual_columns(&catalog).await?;

            // Phase 4: dropped/replaced table indexes across all index types.
            let table_ctx: Arc<dyn TableContext> = self.ctx.clone();
            vacuum_dropped_table_indexes(&table_ctx, catalog, None, false).await?;

            // Phase 5: temporary spill files and inactive temporary tables.
            VacuumTemporaryFilesInterpreter::try_create(
                self.ctx.clone(),
                VacuumTemporaryFilesPlan {
                    limit: None,
                    retain: None,
                },
            )?
            .execute2()
            .await?;

            Ok(PipelineBuildResult::create())
        })
    }
}
