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

use databend_common_catalog::lock::LockTableOption;
use databend_common_catalog::table::CompactionLimits;
use databend_common_exception::Result;
use databend_common_meta_app::schema::MAX_SEGMENT_LOCATIONS_PER_CLAIM;
use databend_common_sql::MetadataRef;
use databend_common_sql::bind_table;
use databend_common_sql::optimizer::ir::SExpr;
use databend_common_sql::plans::OptimizeCompactBlock;
use log::warn;

use crate::interpreters::Interpreter;
use crate::interpreters::common::check_expected_table_id;
use crate::interpreters::common::segment_claim::MAX_CONFLICT_RETRIES;
use crate::interpreters::common::segment_claim::MAX_SEGMENT_CLAIM_RETRIES;
use crate::interpreters::common::segment_claim::SegmentClaimAttempt;
use crate::interpreters::common::segment_claim::SegmentClaimCoordinator;
use crate::interpreters::common::segment_claim::is_retryable_maintenance_conflict;
use crate::interpreters::common::segment_claim::sleep_claim_backoff;
use crate::interpreters::common::segment_claim::sleep_conflict_backoff;
use crate::interpreters::common::table_maintenance::execute_pipeline;
use crate::physical_plans::CompactSource;
use crate::physical_plans::PhysicalPlan;
use crate::physical_plans::build_compact_block_plan;
use crate::pipelines::PipelineBuildResult;
use crate::schedulers::build_query_pipeline_without_render_result_set;
use crate::sessions::QueryContext;
use crate::sessions::TableContext;
use crate::sessions::TableContextCluster;
use crate::sessions::TableContextQueryState;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTableAccess;
use crate::sessions::TableContextTableManagement;

/// Half of `MAX_SEGMENT_LOCATIONS_PER_CLAIM` so each non-stable unit can borrow a stable
/// neighbor without exceeding the Meta claim cap.
const COMPACT_ROUND_SEGMENT_CAP: usize = MAX_SEGMENT_LOCATIONS_PER_CLAIM / 2;

pub struct OptimizeCompactBlockInterpreter {
    ctx: Arc<QueryContext>,
    s_expr: SExpr,
    lock_opt: LockTableOption,
}

impl OptimizeCompactBlockInterpreter {
    pub fn try_create(
        ctx: Arc<QueryContext>,
        s_expr: SExpr,
        lock_opt: LockTableOption,
    ) -> Result<Self> {
        Ok(OptimizeCompactBlockInterpreter {
            ctx,
            s_expr,
            lock_opt,
        })
    }

    /// Plans round 1 without acquiring segment claims or mutating state, for `EXPLAIN`.
    pub(crate) async fn explain_physical_plan(
        &self,
    ) -> Result<Option<(PhysicalPlan, MetadataRef)>> {
        let base_plan: OptimizeCompactBlock = self.s_expr.plan().clone().try_into()?;
        let compact_max_block_selection =
            self.ctx.get_settings().get_compact_max_block_selection()? as usize;
        let allow_segment_claims = self.lock_opt != LockTableOption::NoLock;

        self.ctx.evict_table_from_cache(
            &base_plan.catalog,
            &base_plan.database,
            &base_plan.table,
        )?;
        self.ctx.clear_table_meta_timestamps_cache();

        let tbl = self
            .ctx
            .get_table(&base_plan.catalog, &base_plan.database, &base_plan.table)
            .await?;
        check_expected_table_id(tbl.get_id(), base_plan.expected_table_id)?;
        let claims = SegmentClaimCoordinator::new(&self.ctx, allow_segment_claims, tbl.is_temp())?;
        let block_limit = base_plan
            .limit
            .block_limit
            .unwrap_or(compact_max_block_selection);
        let segment_limit = if claims.is_enabled() {
            Some(
                base_plan
                    .limit
                    .segment_limit
                    .map_or(COMPACT_ROUND_SEGMENT_CAP, |r| {
                        r.min(COMPACT_ROUND_SEGMENT_CAP)
                    }),
            )
        } else {
            base_plan.limit.segment_limit
        };
        let round_plan = OptimizeCompactBlock {
            limit: CompactionLimits {
                segment_limit,
                block_limit: Some(block_limit),
            },
            ..base_plan
        };
        let table_ctx: Arc<dyn TableContext> = self.ctx.clone();
        let Some((physical_plan, _)) =
            build_compact_block_plan(&table_ctx, &round_plan, &HashSet::new())
                .await?
                .plan
        else {
            return Ok(None);
        };
        let (_, metadata) = bind_table(tbl)?;
        Ok(Some((physical_plan, metadata)))
    }

    /// Runs lock-free bounded compaction rounds and returns whether at least one round committed.
    #[async_backtrace::framed]
    pub(crate) fn run_compact(&self) -> futures::future::BoxFuture<'_, Result<bool>> {
        Box::pin(async move {
            let base_plan: OptimizeCompactBlock = self.s_expr.plan().clone().try_into()?;
            let compact_max_block_selection =
                self.ctx.get_settings().get_compact_max_block_selection()? as usize;
            let allow_segment_claims = self.lock_opt != LockTableOption::NoLock;
            let single_pass_hook = self.lock_opt == LockTableOption::LockNoRetry;

            let mut remaining_blocks = base_plan
                .limit
                .block_limit
                .unwrap_or(compact_max_block_selection);
            let mut remaining_segments = base_plan.limit.segment_limit;
            let mut conflict_retries = 0usize;
            let mut executed_rounds = 0usize;
            let mut committed_rounds = 0usize;

            loop {
                self.ctx
                    .check_aborting()
                    .map_err(|e| e.with_context("compacting table blocks"))?;
                if remaining_blocks == 0 || remaining_segments == Some(0) {
                    break;
                }

                let mut claim_retries = 0usize;
                let planned = loop {
                    self.ctx.evict_table_from_cache(
                        &base_plan.catalog,
                        &base_plan.database,
                        &base_plan.table,
                    )?;
                    self.ctx.clear_table_meta_timestamps_cache();

                    let tbl = self
                        .ctx
                        .get_table(&base_plan.catalog, &base_plan.database, &base_plan.table)
                        .await?;
                    check_expected_table_id(tbl.get_id(), base_plan.expected_table_id)?;
                    let table_id = tbl.get_id();
                    let claims = SegmentClaimCoordinator::new(
                        &self.ctx,
                        allow_segment_claims,
                        tbl.is_temp(),
                    )?;
                    let claimed_segments =
                        claims.claimed_segments(self.ctx.as_ref(), table_id).await?;

                    let round_seg_limit = if claims.is_enabled() {
                        Some(remaining_segments.map_or(COMPACT_ROUND_SEGMENT_CAP, |r| {
                            r.min(COMPACT_ROUND_SEGMENT_CAP)
                        }))
                    } else {
                        remaining_segments
                    };
                    let round_plan = OptimizeCompactBlock {
                        limit: CompactionLimits {
                            segment_limit: round_seg_limit,
                            block_limit: Some(remaining_blocks),
                        },
                        ..base_plan.clone()
                    };

                    let table_ctx: Arc<dyn TableContext> = self.ctx.clone();
                    let outcome =
                        build_compact_block_plan(&table_ctx, &round_plan, &claimed_segments)
                            .await?;
                    let Some((physical_plan, compact_plan)) = outcome.plan else {
                        if outcome.skipped_claimed
                            && !single_pass_hook
                            && claim_retries < MAX_SEGMENT_CLAIM_RETRIES
                        {
                            claim_retries += 1;
                            sleep_claim_backoff().await;
                            continue;
                        }
                        break None;
                    };

                    let claim_guard = match claims
                        .try_claim(
                            self.ctx.clone(),
                            table_id,
                            compact_plan.touched_segments.clone(),
                        )
                        .await?
                    {
                        SegmentClaimAttempt::Acquired(guard) => guard,
                        SegmentClaimAttempt::Contended => {
                            if single_pass_hook || claim_retries >= MAX_SEGMENT_CLAIM_RETRIES {
                                break None;
                            }
                            claim_retries += 1;
                            sleep_claim_backoff().await;
                            continue;
                        }
                    };

                    break Some((table_id, claims, physical_plan, compact_plan, claim_guard));
                };

                let Some((table_id, claims, physical_plan, compact_plan, claim_guard)) = planned
                else {
                    break;
                };

                let had_claim = claim_guard.is_some();
                if executed_rounds > 0 && !self.ctx.get_cluster().is_empty() {
                    self.ctx.next_exchange_generation();
                }
                let mut build_res =
                    build_query_pipeline_without_render_result_set(&self.ctx, &physical_plan)
                        .await?;
                build_res.main_pipeline.add_lock_guard(claim_guard);
                let (blocks, total) = CompactSource::workload(&physical_plan);
                let _work = self.ctx.track_work(blocks, total);
                let exec_res = execute_pipeline(&self.ctx, build_res).await;
                drop(_work);
                executed_rounds += 1;
                if had_claim {
                    claims.wait_released(self.ctx.as_ref(), table_id).await;
                }

                match exec_res {
                    Ok(()) => {
                        committed_rounds += 1;
                        conflict_retries = 0;
                        let _ = self.ctx.evict_table_from_cache(
                            &base_plan.catalog,
                            &base_plan.database,
                            &base_plan.table,
                        );
                        remaining_blocks = remaining_blocks
                            .saturating_sub(compact_plan.stats.taken_imperfect_blocks as usize);
                        remaining_segments = remaining_segments
                            .map(|r| r.saturating_sub(compact_plan.stats.taken_segments));
                        if single_pass_hook
                            || !compact_plan.stats.stopped_at_limit
                            || compact_plan.stats.taken_segments == 0
                        {
                            break;
                        }
                    }
                    Err(err)
                        if !single_pass_hook
                            && is_retryable_maintenance_conflict(&err)
                            && conflict_retries < MAX_CONFLICT_RETRIES =>
                    {
                        conflict_retries += 1;
                        warn!(
                            "block compact round conflicted on table_id={}, retry {}/{}: {}",
                            table_id, conflict_retries, MAX_CONFLICT_RETRIES, err
                        );
                        sleep_conflict_backoff().await;
                    }
                    Err(err) => return Err(err),
                }
            }

            Ok(committed_rounds > 0)
        })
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
    fn execute2(&self) -> futures::future::BoxFuture<'_, Result<PipelineBuildResult>> {
        Box::pin(async move {
            self.run_compact().await?;
            Ok(PipelineBuildResult::create())
        })
    }
}
