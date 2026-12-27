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

use databend_common_catalog::lock::LockTableOption;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_sql::plans::OptimizePlan;
use databend_common_sql::plans::Plan;
use futures::future::BoxFuture;

use super::OptimizeCompactBlockInterpreter;
use super::OptimizeCompactSegmentInterpreter;
use crate::interpreters::Interpreter;
use crate::interpreters::ReclusterTableInterpreter;
use crate::interpreters::RefreshInterpreter;
use crate::interpreters::common::MaintenanceMeter;
use crate::interpreters::common::MaintenanceReport;
use crate::interpreters::common::MaintenanceStatus;
use crate::interpreters::common::block_count;
use crate::pipelines::PipelineBuildResult;
use crate::sessions::QueryContext;
use crate::sessions::TableContextCluster;
use crate::sessions::TableContextQueryState;
use crate::sessions::TableContextTableAccess;
use crate::sessions::TableContextTableManagement;

/// Runs the stages of an `OPTIMIZE TABLE` in order and reports each. Each commits on its own,
/// so that a conflict or an abort of a later stage keeps what the earlier ones did.
pub struct OptimizeInterpreter {
    ctx: Arc<QueryContext>,
    plan: OptimizePlan,
}

impl OptimizeInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: OptimizePlan) -> Result<Self> {
        Ok(Self { ctx, plan })
    }

    /// Lets the next stage plan on the snapshot that the last one committed.
    fn prepare_stage(&self) -> Result<()> {
        self.ctx.clear_table_meta_timestamps_cache();
        if !self.ctx.get_cluster().is_empty() {
            self.ctx.next_exchange_generation();
        }
        self.ctx
            .check_aborting()
            .map_err(|e| e.with_context("optimizing table"))
    }

    async fn load_table(&self) -> Result<Arc<dyn Table>> {
        let OptimizePlan {
            catalog,
            database,
            table,
            ..
        } = &self.plan;
        self.ctx.evict_table_from_cache(catalog, database, table)?;
        self.ctx.get_table(catalog, database, table).await
    }

    async fn run_stage(
        &self,
        action: &'static str,
        execute: BoxFuture<'_, Result<bool>>,
    ) -> Result<MaintenanceReport> {
        let ctx = &self.ctx;
        let meter = MaintenanceMeter::start(ctx);
        let before = self.load_table().await?;
        let did_work = execute.await?;
        let after = self.load_table().await?;

        let status = if did_work {
            MaintenanceStatus::Done
        } else {
            MaintenanceStatus::Clean
        };
        let mut report =
            MaintenanceReport::new(&self.plan.database, &self.plan.table, action, status);
        report.blocks_before = block_count(&before);
        report.blocks_after = block_count(&after);
        meter.stop(ctx, &mut report);
        report.log();
        Ok(report)
    }
}

#[async_trait::async_trait]
impl Interpreter for OptimizeInterpreter {
    fn name(&self) -> &str {
        "OptimizeInterpreter"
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
            let stages = &self.plan.stages;
            let mut reports = Vec::with_capacity(stages.len());
            for (index, stage) in stages.iter().enumerate() {
                let action = action_name(stage)?;
                let _scope = self.ctx.enter_status_scope(format!(
                    "OPTIMIZE {}/{} {action}",
                    index + 1,
                    stages.len()
                ));
                self.prepare_stage()?;
                // The statement was authorized for all stages before the first one runs.
                match stage {
                    Plan::Refresh(plan) => {
                        let refresh =
                            RefreshInterpreter::try_create(self.ctx.clone(), *plan.clone())?;
                        reports.extend(refresh.refresh().await?);
                    }
                    Plan::OptimizeCompactBlock { s_expr } => {
                        let compact = OptimizeCompactBlockInterpreter::try_create(
                            self.ctx.clone(),
                            *s_expr.clone(),
                            LockTableOption::LockWithRetry,
                        )?;
                        reports.push(self.run_stage(action, compact.run_compact()).await?);
                    }
                    Plan::OptimizeCompactSegment(plan) => {
                        let compact = OptimizeCompactSegmentInterpreter::try_create(
                            self.ctx.clone(),
                            *plan.clone(),
                        )?;
                        reports.push(
                            self.run_stage(action, compact.run_compact_segments())
                                .await?,
                        );
                    }
                    Plan::ReclusterTable(plan) => {
                        let recluster = ReclusterTableInterpreter::try_create(
                            self.ctx.clone(),
                            *plan.clone(),
                            true,
                        )?;
                        reports.push(self.run_stage(action, recluster.run_recluster()).await?);
                    }
                    _ => {
                        return Err(ErrorCode::Internal(format!(
                            "OPTIMIZE has no stage for the plan {stage:?}"
                        )));
                    }
                }
            }
            PipelineBuildResult::from_blocks(vec![MaintenanceReport::to_block(&reports)])
        })
    }
}

fn action_name(stage: &Plan) -> Result<&'static str> {
    match stage {
        Plan::OptimizeCompactBlock { .. } => Ok("COMPACT"),
        Plan::OptimizeCompactSegment(_) => Ok("COMPACT SEGMENT"),
        Plan::ReclusterTable(_) => Ok("RECLUSTER"),
        Plan::Refresh(_) => Ok("REFRESH"),
        _ => Err(ErrorCode::Internal(format!(
            "OPTIMIZE has no stage for the plan {stage:?}"
        ))),
    }
}
