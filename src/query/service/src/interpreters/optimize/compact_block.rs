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

use databend_common_base::base::ProgressValues;
use databend_common_catalog::lock::LockTableOption;
use databend_common_catalog::table::CompactionLimits;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::schema::MAX_SEGMENT_LOCATIONS_PER_CLAIM;
use databend_common_pipeline::core::LockGuard;
use databend_common_sql::MetadataRef;
use databend_common_sql::bind_table;
use databend_common_sql::plans::OptimizeCompactBlockPlan;
use databend_common_sql::plans::PinnedTableTarget;
use databend_common_storages_factory::StorageTable;
use databend_common_storages_fuse::operations::CompactBlocksPlan;
use futures::future::BoxFuture;

use super::compaction::CompactionDriver;
use super::compaction::RoundPlanResult;
use super::compaction::run_compaction_rounds;
use crate::interpreters::Interpreter;
use crate::interpreters::common::MaintenanceStatus;
use crate::interpreters::common::segment_claim::SegmentClaimCoordinator;
use crate::interpreters::common::table_maintenance::execute_pipeline;
use crate::interpreters::common::table_maintenance::load_maintenance_table;
use crate::physical_plans::CompactSource;
use crate::physical_plans::PhysicalPlan;
use crate::physical_plans::build_compact_block_plan;
use crate::physical_plans::build_iceberg_compact_plan;
use crate::pipelines::PipelineBuildResult;
use crate::schedulers::build_query_pipeline_without_render_result_set;
use crate::sessions::QueryContext;
use crate::sessions::TableContext;
use crate::sessions::TableContextCluster;
use crate::sessions::TableContextSettings;

/// Half of `MAX_SEGMENT_LOCATIONS_PER_CLAIM` so each non-stable unit can borrow a stable
/// neighbor without exceeding the Meta claim cap.
const COMPACT_ROUND_SEGMENT_CAP: usize = MAX_SEGMENT_LOCATIONS_PER_CLAIM / 2;

pub struct OptimizeCompactBlockInterpreter {
    ctx: Arc<QueryContext>,
    plan: OptimizeCompactBlockPlan,
    lock_opt: LockTableOption,
}

impl OptimizeCompactBlockInterpreter {
    pub fn try_create(
        ctx: Arc<QueryContext>,
        plan: OptimizeCompactBlockPlan,
        lock_opt: LockTableOption,
    ) -> Result<Self> {
        Ok(Self {
            ctx,
            plan,
            lock_opt,
        })
    }

    fn coordinator(&self, table: &dyn Table) -> Result<SegmentClaimCoordinator> {
        let allow_claims = self.lock_opt != LockTableOption::NoLock
            && matches!(StorageTable::from_table(table), StorageTable::Fuse(_));
        Ok(
            SegmentClaimCoordinator::new(&self.ctx, allow_claims, table.is_temp())?
                .with_segment_cap(COMPACT_ROUND_SEGMENT_CAP),
        )
    }

    fn initial_block_limit(&self) -> Result<usize> {
        Ok(self
            .plan
            .limit
            .block_limit
            .unwrap_or(self.ctx.get_settings().get_compact_max_block_selection()? as usize))
    }

    /// Plans round 1 without acquiring segment claims or mutating state, for `EXPLAIN`.
    pub(crate) async fn explain_physical_plan(
        &self,
    ) -> Result<Option<(PhysicalPlan, MetadataRef)>> {
        let table = load_maintenance_table(
            &self.ctx,
            &self.plan.catalog,
            &self.plan.database,
            &self.plan.table,
            self.plan.pinned_target.get(),
        )
        .await?;
        let table_ctx: Arc<dyn TableContext> = self.ctx.clone();
        let physical_plan = match StorageTable::from_table(table.as_ref()) {
            StorageTable::Fuse(_) => {
                let claims = self.coordinator(table.as_ref())?;
                let limit = CompactionLimits {
                    segment_limit: claims.round_segment_limit(self.plan.limit.segment_limit),
                    block_limit: Some(self.initial_block_limit()?),
                };
                build_compact_block_plan(&table_ctx, &table, limit, claims, &HashSet::new())
                    .await?
                    .plan
                    .map(|(plan, _)| plan)
            }
            StorageTable::Iceberg(iceberg_table) => {
                let iceberg_limit = CompactionLimits {
                    segment_limit: self.plan.limit.segment_limit,
                    block_limit: self.plan.limit.block_limit,
                };
                build_iceberg_compact_plan(&table_ctx, &table, iceberg_table, iceberg_limit)
                    .await?
                    .map(|(plan, _)| plan)
            }
            StorageTable::Paimon(_) | StorageTable::Other(_) => {
                return Err(ErrorCode::Unimplemented(format!(
                    "The 'compact_blocks' operation is not supported for the table '{}'. Table engine: '{}'.",
                    table.name(),
                    table.engine(),
                )));
            }
        };
        let Some(physical_plan) = physical_plan else {
            return Ok(None);
        };
        let (_, metadata) = bind_table(table)?;
        Ok(Some((physical_plan, metadata)))
    }

    /// Runs lock-free bounded compaction rounds and returns the resulting stage status.
    #[async_backtrace::framed]
    pub(crate) fn run_compact(&self) -> BoxFuture<'_, Result<MaintenanceStatus>> {
        Box::pin(async move {
            let driver = CompactBlockDriver {
                interpreter: self,
                remaining_blocks: self.initial_block_limit()?,
                remaining_segments: self.plan.limit.segment_limit,
            };
            run_compaction_rounds(driver).await
        })
    }
}

struct CompactBlockDriver<'a> {
    interpreter: &'a OptimizeCompactBlockInterpreter,
    remaining_blocks: usize,
    remaining_segments: Option<usize>,
}

#[async_trait::async_trait]
impl CompactionDriver for CompactBlockDriver<'_> {
    type RoundPlan = (PhysicalPlan, CompactBlocksPlan);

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
        "compacting table blocks"
    }

    fn conflict_label(&self) -> &'static str {
        "block compact"
    }

    fn single_pass(&self) -> bool {
        self.interpreter.lock_opt == LockTableOption::LockNoRetry
    }

    fn has_remaining_budget(&self) -> bool {
        self.remaining_blocks > 0 && self.remaining_segments != Some(0)
    }

    fn coordinator(&self, table: &dyn Table) -> Result<SegmentClaimCoordinator> {
        self.interpreter.coordinator(table)
    }

    async fn plan_round(
        &mut self,
        table: &Arc<dyn Table>,
        claims: SegmentClaimCoordinator,
        claimed_segments: &HashSet<String>,
    ) -> Result<RoundPlanResult<Self::RoundPlan>> {
        let table_ctx: Arc<dyn TableContext> = self.interpreter.ctx.clone();
        match StorageTable::from_table(table.as_ref()) {
            StorageTable::Fuse(_) => {
                let limit = CompactionLimits {
                    segment_limit: claims.round_segment_limit(self.remaining_segments),
                    block_limit: Some(self.remaining_blocks),
                };
                Ok(RoundPlanResult::Planned(
                    build_compact_block_plan(&table_ctx, table, limit, claims, claimed_segments)
                        .await?,
                ))
            }
            StorageTable::Iceberg(iceberg_table) => {
                let iceberg_limit = CompactionLimits {
                    segment_limit: self.remaining_segments,
                    block_limit: self.interpreter.plan.limit.block_limit,
                };
                let Some((physical_plan, compact_plan)) =
                    build_iceberg_compact_plan(&table_ctx, table, iceberg_table, iceberg_limit)
                        .await?
                else {
                    return Ok(RoundPlanResult::Finished(false));
                };
                let ctx = &self.interpreter.ctx;
                let build_res =
                    build_query_pipeline_without_render_result_set(ctx, &physical_plan).await?;
                let _work = ctx.track_work(compact_plan.input_data_files, ProgressValues {
                    rows: compact_plan.input_rows,
                    bytes: compact_plan.input_bytes,
                });
                execute_pipeline(ctx, build_res).await?;
                Ok(RoundPlanResult::Finished(true))
            }
            StorageTable::Paimon(_) | StorageTable::Other(_) => {
                Err(ErrorCode::Unimplemented(format!(
                    "The 'compact_blocks' operation is not supported for the table '{}'. Table engine: '{}'.",
                    table.name(),
                    table.engine(),
                )))
            }
        }
    }

    fn touched_segments(plan: &Self::RoundPlan) -> Vec<String> {
        plan.1.touched_segments.clone()
    }

    async fn execute_round(
        &mut self,
        _table: Arc<dyn Table>,
        (physical_plan, compact_plan): Self::RoundPlan,
        claim_guard: Option<Arc<LockGuard>>,
        round_index: usize,
    ) -> Result<bool> {
        let ctx = &self.interpreter.ctx;
        if round_index > 0 && !ctx.get_cluster().is_empty() {
            ctx.next_exchange_generation();
        }
        let mut build_res =
            build_query_pipeline_without_render_result_set(ctx, &physical_plan).await?;
        build_res.main_pipeline.add_lock_guard(claim_guard);
        let (blocks, total) = CompactSource::workload(&physical_plan);
        let _work = ctx.track_work(blocks, total);
        execute_pipeline(ctx, build_res).await?;
        self.remaining_blocks = self
            .remaining_blocks
            .saturating_sub(compact_plan.stats.taken_imperfect_blocks as usize);
        self.remaining_segments = self
            .remaining_segments
            .map(|r| r.saturating_sub(compact_plan.stats.taken_segments));
        Ok(compact_plan.stats.stopped_at_limit && compact_plan.stats.taken_segments > 0)
    }
}

#[async_trait::async_trait]
impl Interpreter for OptimizeCompactBlockInterpreter {
    fn name(&self) -> &str {
        "OptimizeCompactBlockInterpreter"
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
            self.run_compact().await?;
            Ok(PipelineBuildResult::create())
        })
    }
}
