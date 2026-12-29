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

use std::collections::HashSet;
use std::sync::Arc;

use databend_common_ast::ast::FormatTreeNode;
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableExt;
use databend_common_exception::Result;
use databend_common_pipeline::core::LockGuard;
use databend_common_sql::plans::OptimizeCompactSegmentPlan;
use databend_common_sql::plans::PinnedTableTarget;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::CompactSegmentsPlan;
use futures::future::BoxFuture;

use super::compaction::CompactionDriver;
use super::compaction::RoundPlanResult;
use super::compaction::run_compaction_rounds;
use crate::interpreters::Interpreter;
use crate::interpreters::common::MaintenanceStatus;
use crate::interpreters::common::segment_claim::SegmentClaimCoordinator;
use crate::interpreters::common::table_maintenance::execute_pipeline;
use crate::interpreters::common::table_maintenance::load_maintenance_table;
use crate::pipelines::PipelineBuildResult;
use crate::sessions::QueryContext;

pub struct OptimizeCompactSegmentInterpreter {
    ctx: Arc<QueryContext>,
    plan: OptimizeCompactSegmentPlan,
}

impl OptimizeCompactSegmentInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: OptimizeCompactSegmentPlan) -> Result<Self> {
        Ok(Self { ctx, plan })
    }

    /// Plans round 1 without acquiring segment claims or mutating state, for `EXPLAIN`.
    pub(crate) async fn explain_tree(&self) -> Result<FormatTreeNode<String>> {
        let table = load_maintenance_table(
            &self.ctx,
            &self.plan.catalog,
            &self.plan.database,
            &self.plan.table,
            self.plan.pinned_target.get(),
        )
        .await?;
        table.check_mutable_for_maintenance()?;
        let Ok(fuse_table) = FuseTable::try_from_table(table.as_ref()) else {
            return Ok(FormatTreeNode::new(format!(
                "CompactSegment ({})",
                table.engine()
            )));
        };
        let claims = SegmentClaimCoordinator::new(&self.ctx, true, table.is_temp())?;
        let Some(plan) = fuse_table
            .explain_compact_segments(
                self.ctx.clone(),
                self.plan.num_segment_limit,
                claims.max_segments_per_round(),
            )
            .await?
        else {
            return Ok(FormatTreeNode::new("CompactSegmentNoOp".to_string()));
        };
        let details = vec![
            FormatTreeNode::new(format!(
                "table: {}",
                table.get_table_info().desc.replace('\'', "")
            )),
            FormatTreeNode::new(format!(
                "removed_segments: {}, replaced_segments: {}, touched_segments: {}",
                plan.compaction.removed_segment_indexes.len(),
                plan.compaction.replaced_segments.len(),
                plan.touched_segments.len()
            )),
            FormatTreeNode::new(format!(
                "stopped_at_limit: {}",
                plan.compaction.stopped_at_touched_limit
            )),
            FormatTreeNode::new(format!("coordination: {}", claims.explain_coordination())),
        ];
        Ok(FormatTreeNode::with_children(
            "CommitSink".to_string(),
            vec![FormatTreeNode::with_children(
                "CompactSegment".to_string(),
                details,
            )],
        ))
    }

    /// Runs lock-free bounded segment compaction rounds and returns the resulting stage status.
    #[async_backtrace::framed]
    pub(crate) fn run_compact_segments(&self) -> BoxFuture<'_, Result<MaintenanceStatus>> {
        Box::pin(async move {
            let driver = CompactSegmentDriver {
                interpreter: self,
                remaining_limit: self.plan.num_segment_limit,
            };
            run_compaction_rounds(driver).await
        })
    }
}

struct CompactSegmentDriver<'a> {
    interpreter: &'a OptimizeCompactSegmentInterpreter,
    remaining_limit: Option<usize>,
}

#[async_trait::async_trait]
impl CompactionDriver for CompactSegmentDriver<'_> {
    type RoundPlan = CompactSegmentsPlan;

    fn ctx(&self) -> &Arc<QueryContext> {
        &self.interpreter.ctx
    }

    fn target(&self) -> (&str, &str, &str, Option<PinnedTableTarget>) {
        let plan = &self.interpreter.plan;
        (
            &plan.catalog,
            &plan.database,
            &plan.table,
            plan.pinned_target.get(),
        )
    }

    fn abort_context(&self) -> &'static str {
        "compacting table segments"
    }

    fn conflict_label(&self) -> &'static str {
        "segment compact"
    }

    fn has_remaining_budget(&self) -> bool {
        self.remaining_limit != Some(0)
    }

    fn coordinator(&self, table: &dyn Table) -> Result<SegmentClaimCoordinator> {
        SegmentClaimCoordinator::new(&self.interpreter.ctx, true, table.is_temp())
    }

    async fn plan_round(
        &mut self,
        table: &Arc<dyn Table>,
        claims: SegmentClaimCoordinator,
        claimed_segments: &HashSet<String>,
    ) -> Result<RoundPlanResult<Self::RoundPlan>> {
        table.check_mutable_for_maintenance()?;
        let Ok(fuse_table) = FuseTable::try_from_table(table.as_ref()) else {
            let mut build_res = PipelineBuildResult::create();
            table
                .compact_segments(
                    self.interpreter.ctx.clone(),
                    &mut build_res.main_pipeline,
                    self.remaining_limit,
                )
                .await?;
            if !build_res.main_pipeline.is_empty() {
                execute_pipeline(&self.interpreter.ctx, build_res).await?;
                return Ok(RoundPlanResult::Finished(true));
            }
            return Ok(RoundPlanResult::Finished(false));
        };
        Ok(RoundPlanResult::Planned(
            fuse_table
                .plan_compact_segments(
                    self.interpreter.ctx.clone(),
                    self.remaining_limit,
                    claims.max_segments_per_round(),
                    claimed_segments,
                )
                .await?,
        ))
    }

    fn touched_segments(plan: &Self::RoundPlan) -> Vec<String> {
        plan.touched_segments.clone()
    }

    async fn execute_round(
        &mut self,
        table: Arc<dyn Table>,
        plan: Self::RoundPlan,
        claim_guard: Option<Arc<LockGuard>>,
        _round_index: usize,
    ) -> Result<bool> {
        let touched_count = plan.touched_segments.len();
        let stopped_at_limit = plan.compaction.stopped_at_touched_limit;
        let fuse_table = FuseTable::try_from_table(table.as_ref())?;
        let mut build_res = PipelineBuildResult::create();
        fuse_table.build_compact_segment_pipeline(
            self.interpreter.ctx.clone(),
            &mut build_res.main_pipeline,
            plan.compaction,
            plan.base_snapshot,
            plan.table_meta_timestamps,
        )?;
        build_res.main_pipeline.add_lock_guard(claim_guard);
        execute_pipeline(&self.interpreter.ctx, build_res).await?;
        self.remaining_limit = self
            .remaining_limit
            .map(|r| r.saturating_sub(touched_count));
        Ok(stopped_at_limit && touched_count > 0)
    }
}

#[async_trait::async_trait]
impl Interpreter for OptimizeCompactSegmentInterpreter {
    fn name(&self) -> &str {
        "OptimizeCompactSegmentInterpreter"
    }

    fn is_maintenance(&self) -> bool {
        true
    }

    fn is_ddl(&self) -> bool {
        true
    }

    #[async_backtrace::framed]
    fn execute2(&self) -> BoxFuture<'_, Result<PipelineBuildResult>> {
        Box::pin(async move {
            self.run_compact_segments().await?;
            Ok(PipelineBuildResult::create())
        })
    }
}
