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

use databend_common_ast::ast::FormatTreeNode;
use databend_common_catalog::catalog_kind::CATALOG_DEFAULT;
use databend_common_catalog::database::Database;
use databend_common_catalog::database::is_system_database;
use databend_common_catalog::table::TableExt;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::types::UInt64Type;
use databend_common_meta_app::schema::is_materialized_view_engine;
use databend_common_sql::plans::PinnedTableTarget;
use databend_common_sql::plans::RefreshPlan;
use databend_common_sql::plans::RefreshScope;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::RefreshCleanLedger;
use log::info;

use super::table_refresh::REFRESH;
use super::table_refresh::RefreshRequest;
use super::table_refresh::RefreshTarget;
use super::table_refresh::explain_table_refresh;
use super::table_refresh::is_known_clean;
use super::table_refresh::refresh_table;
use super::table_refresh::refresh_table_for_batch;
use crate::interpreters::Interpreter;
use crate::interpreters::access::check_refresh_mv_source_access;
use crate::interpreters::common::MaintenanceReport;
use crate::interpreters::common::MaintenanceStatus;
use crate::interpreters::common::secondary_index::refresh_secondary_index;
use crate::interpreters::common::segment_claim::SegmentClaimCoordinator;
use crate::interpreters::common::table_maintenance::resolve_database;
use crate::interpreters::common::table_maintenance::verify_pinned_table;
use crate::interpreters::optimize::MaintenanceExplain;
use crate::pipelines::PipelineBuildResult;
use crate::sessions::QueryContext;
use crate::sessions::TableContextQueryState;
use crate::sessions::TableContextTableAccess;

pub struct RefreshInterpreter {
    ctx: Arc<QueryContext>,
    plan: RefreshPlan,
}

impl RefreshInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: RefreshPlan) -> Result<Self> {
        Ok(Self { ctx, plan })
    }
}

#[async_trait::async_trait]
impl Interpreter for RefreshInterpreter {
    fn name(&self) -> &str {
        "RefreshInterpreter"
    }

    fn is_maintenance(&self) -> bool {
        true
    }

    fn is_ddl(&self) -> bool {
        false
    }

    #[async_backtrace::framed]
    fn execute2(&self) -> futures::future::BoxFuture<'_, Result<PipelineBuildResult>> {
        Box::pin(async move {
            let reports = self.refresh().await?;
            let block = if self.plan.legacy_scalar_output {
                let blocks = reports.iter().map(|report| report.refreshed_blocks).sum();
                DataBlock::new_from_columns(vec![UInt64Type::from_data(vec![blocks])])
            } else {
                MaintenanceReport::to_block(&reports)
            };
            PipelineBuildResult::from_blocks(vec![block])
        })
    }
}

impl RefreshInterpreter {
    /// Plans round 1 without acquiring segment claims or mutating state, for `EXPLAIN`.
    pub(crate) async fn explain_plan(&self) -> Result<MaintenanceExplain> {
        match &self.plan.scope {
            RefreshScope::Table { .. } => {
                let (target, request) = self.resolve_table_request().await?;
                if let Some(name) = request.secondary_index() {
                    return Ok(MaintenanceExplain::Tree(FormatTreeNode::new(format!(
                        "RefreshSecondaryIndex {name}"
                    ))));
                }
                match explain_table_refresh(&self.ctx, &target, &request).await? {
                    Some((physical_plan, metadata)) => {
                        Ok(MaintenanceExplain::Physical(physical_plan, metadata))
                    }
                    None => Ok(MaintenanceExplain::Tree(FormatTreeNode::new(
                        "RefreshNoOp".to_string(),
                    ))),
                }
            }
            RefreshScope::Tables { .. } => {
                let claims = SegmentClaimCoordinator::new(&self.ctx, true, false)?;
                let mut children = vec![FormatTreeNode::new(format!(
                    "scope: {}",
                    self.plan.scope.display_target()
                ))];
                if let Some(limit) = self.plan.limit {
                    children.push(FormatTreeNode::new(format!("limit: {limit}")));
                }
                children.push(FormatTreeNode::new(format!(
                    "coordination: {}",
                    claims.explain_coordination()
                )));
                Ok(MaintenanceExplain::Tree(FormatTreeNode::with_children(
                    "RefreshTables".to_string(),
                    children,
                )))
            }
        }
    }

    pub(crate) fn refresh(&self) -> futures::future::BoxFuture<'_, Result<Vec<MaintenanceReport>>> {
        Box::pin(async move {
            match &self.plan.scope {
                RefreshScope::Table { .. } => Ok(vec![self.refresh_one().await?]),
                RefreshScope::Tables { .. } => self.refresh_many().await,
            }
        })
    }

    async fn resolve_table_request(&self) -> Result<(RefreshTarget, RefreshRequest)> {
        let RefreshScope::Table {
            catalog,
            database,
            table: name,
            component,
            pinned_target,
        } = &self.plan.scope
        else {
            return Err(ErrorCode::Internal("refresh_one requires a table scope"));
        };
        let ctx = &self.ctx;
        let pinned = pinned_target.get();
        let table = ctx.get_table(catalog, database, name).await?;
        verify_pinned_table(ctx, catalog, database, table.as_ref(), pinned).await?;
        FuseTable::try_from_table(table.as_ref()).map_err(|_| {
            ErrorCode::TableEngineNotSupported(format!(
                "REFRESH is not supported for the table '{database}.{name}'. Table engine: '{}'",
                table.engine()
            ))
        })?;
        let is_temp = table.is_temp();
        let database_id = if is_temp {
            None
        } else {
            let expected = pinned.and_then(|p| p.database_id);
            let resolved = resolve_database(ctx, catalog, database, expected).await?;
            Some(resolved.get_db_info().database_id.db_id)
        };

        let target = RefreshTarget {
            catalog: catalog.clone(),
            database: database.clone(),
            table: name.clone(),
            pinned: PinnedTableTarget {
                database_id,
                table_id: table.get_id(),
                is_temp: Some(is_temp),
            },
        };
        let request = RefreshRequest {
            component: component.clone(),
            location_selection: self.plan.location_selection.clone(),
            selection: self.plan.selection.clone(),
            limit: self.plan.limit,
            recheck_virtual_column_access: true,
        };
        Ok((target, request))
    }

    async fn refresh_one(&self) -> Result<MaintenanceReport> {
        let (target, request) = self.resolve_table_request().await?;
        if let Some(name) = request.secondary_index() {
            let table = target.load(&self.ctx).await?;
            let count = refresh_secondary_index(&self.ctx, table, name).await?;
            let mut report = target.report(if count.is_some() {
                MaintenanceStatus::Done
            } else {
                MaintenanceStatus::Clean
            });
            report.refreshed_blocks = count.unwrap_or_default();
            return Ok(report);
        }
        refresh_table(&self.ctx, &target, &request).await
    }

    /// Refreshes the tables one after another, the small ones first. A table that fails is
    /// reported and does not keep the others from being refreshed. Tables that miss nothing
    /// are left out of the result.
    async fn refresh_many(&self) -> Result<Vec<MaintenanceReport>> {
        let ctx = &self.ctx;
        let _round_scope = ctx.enter_round_scoped_remote_errors();
        let (targets, mut reports) = self.discover().await?;
        let ledger = RefreshCleanLedger::instance();
        let tenant = ctx.get_tenant().tenant;
        let mut remaining = self.plan.limit;

        let tables = targets.len();
        for (index, target) in targets.into_iter().enumerate() {
            if remaining == Some(0) {
                break;
            }
            let _scope = ctx.enter_status_scope(format!(
                "OPTIMIZE TABLES {}/{tables} REFRESH {}",
                index + 1,
                target.label()
            ));
            let claim = ledger.try_claim_table(&tenant, &target.catalog, target.table_id());
            let report = if claim.is_none() {
                target.report(MaintenanceStatus::SkippedBusy)
            } else {
                match self.refresh_discovered(&target, remaining).await {
                    Ok(report) => report,
                    Err(e) if self.is_canceled(&e) => return Err(e),
                    Err(e) => {
                        let (database, table) = (&target.database, &target.table);
                        let report =
                            MaintenanceReport::failed(database, table, REFRESH, e.message());
                        report.log();
                        report
                    }
                }
            };
            remaining = remaining.map(|limit| limit.saturating_sub(report.refreshed_blocks));
            if report.status != MaintenanceStatus::Clean {
                reports.push(report);
            }
        }
        Ok(reports)
    }

    async fn refresh_discovered(
        &self,
        target: &RefreshTarget,
        limit: Option<u64>,
    ) -> Result<MaintenanceReport> {
        let ctx = &self.ctx;
        let table = ctx
            .get_table(&target.catalog, &target.database, &target.table)
            .await?;
        if is_materialized_view_engine(table.engine()) {
            check_refresh_mv_source_access(ctx.clone(), table.as_ref()).await?;
        }
        refresh_table_for_batch(ctx, target, &RefreshRequest::all(limit), |e| {
            self.is_canceled(e)
        })
        .await
    }

    fn is_canceled(&self, error: &ErrorCode) -> bool {
        self.ctx.check_aborting().is_err()
            || self.ctx.get_abort_notify().has_notified()
            || (error.is_abort() && !error.is_abort_propagation())
    }

    /// The tables that may miss something, and the databases that cannot be listed.
    async fn discover(&self) -> Result<(Vec<RefreshTarget>, Vec<MaintenanceReport>)> {
        let RefreshScope::Tables {
            catalog,
            database,
            pinned_db_id,
        } = &self.plan.scope
        else {
            return Err(ErrorCode::Internal("discover requires a tables scope"));
        };
        let ctx = &self.ctx;
        let databases = match database {
            Some(name) => vec![resolve_database(ctx, catalog, name, pinned_db_id.get()).await?],
            None => list_user_databases(ctx, catalog).await?,
        };

        let (mut found, mut failures, mut clean) = (Vec::new(), Vec::new(), 0);
        for db in databases {
            ctx.check_aborting()
                .map_err(|e| e.with_context("discovering tables to refresh"))?;
            let tables = match db.list_tables().await {
                Ok(tables) => tables,
                Err(e) if database.is_some() || self.is_canceled(&e) => return Err(e),
                Err(e) => {
                    failures.push(MaintenanceReport::failed(
                        db.name(),
                        "*",
                        REFRESH,
                        e.message(),
                    ));
                    continue;
                }
            };
            for table in tables {
                let Ok(fuse_table) = FuseTable::try_from_table(table.as_ref()) else {
                    continue;
                };
                if table.check_mutable_for_maintenance().is_err() {
                    continue;
                }
                if is_known_clean(ctx, catalog, fuse_table)? {
                    clean += 1;
                    continue;
                }
                let info = table.get_table_info();
                let db_id = db.get_db_info().database_id.db_id;
                found.push((info.meta.statistics.compressed_data_bytes, RefreshTarget {
                    catalog: catalog.clone(),
                    database: db.name().to_string(),
                    table: info.name.clone(),
                    pinned: PinnedTableTarget {
                        database_id: Some(db_id),
                        table_id: table.get_id(),
                        is_temp: Some(false),
                    },
                }));
            }
        }
        found.sort_by(|(left_size, left), (right_size, right)| {
            (left_size, &left.database, &left.table).cmp(&(
                right_size,
                &right.database,
                &right.table,
            ))
        });
        info!(
            "[OPTIMIZE] Found {} tables to refresh, {clean} are known to miss nothing",
            found.len()
        );
        Ok((
            found.into_iter().map(|(_, target)| target).collect(),
            failures,
        ))
    }
}

async fn list_user_databases(
    ctx: &Arc<QueryContext>,
    catalog: &str,
) -> Result<Vec<Arc<dyn Database>>> {
    let databases = ctx
        .get_catalog(catalog)
        .await?
        .list_databases(&ctx.get_tenant())
        .await?;
    Ok(databases
        .into_iter()
        .filter(|db| {
            !db.engine().eq_ignore_ascii_case("SYSTEM")
                && !(catalog == CATALOG_DEFAULT && is_system_database(db.name()))
        })
        .collect())
}
