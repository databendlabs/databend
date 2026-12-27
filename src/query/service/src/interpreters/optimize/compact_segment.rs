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
use databend_common_catalog::table::TableExt;
use databend_common_exception::Result;
use databend_common_meta_app::schema::MAX_SEGMENT_LOCATIONS_PER_CLAIM;
use databend_common_sql::plans::OptimizeCompactSegmentPlan;
use databend_common_storages_fuse::FuseTable;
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
use crate::pipelines::PipelineBuildResult;
use crate::sessions::QueryContext;
use crate::sessions::TableContextQueryState;
use crate::sessions::TableContextTableAccess;
use crate::sessions::TableContextTableManagement;

pub struct OptimizeCompactSegmentInterpreter {
    ctx: Arc<QueryContext>,
    plan: OptimizeCompactSegmentPlan,
}

impl OptimizeCompactSegmentInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: OptimizeCompactSegmentPlan) -> Result<Self> {
        Ok(OptimizeCompactSegmentInterpreter { ctx, plan })
    }

    /// Plans round 1 without acquiring segment claims or mutating state, for `EXPLAIN`.
    pub(crate) async fn explain_tree(&self) -> Result<FormatTreeNode<String>> {
        self.ctx.evict_table_from_cache(
            &self.plan.catalog,
            &self.plan.database,
            &self.plan.table,
        )?;
        self.ctx.clear_table_meta_timestamps_cache();

        let catalog = self.ctx.get_catalog(&self.plan.catalog).await?;
        let table = catalog
            .get_table(
                &self.ctx.get_tenant(),
                &self.plan.database,
                &self.plan.table,
            )
            .await?;
        check_expected_table_id(table.get_id(), self.plan.expected_table_id)?;
        table.check_mutable_for_maintenance()?;
        let Ok(fuse_table) = FuseTable::try_from_table(table.as_ref()) else {
            return Ok(FormatTreeNode::new(format!(
                "CompactSegment ({})",
                table.engine()
            )));
        };
        let claims = SegmentClaimCoordinator::new(&self.ctx, true, table.is_temp())?;
        let Some(plan) = fuse_table
            .plan_compact_segments(
                self.ctx.clone(),
                self.plan.num_segment_limit,
                claims.max_segments_per_round(),
                &HashSet::new(),
            )
            .await?
            .plan
        else {
            return Ok(FormatTreeNode::new("CompactSegmentNoOp".to_string()));
        };
        let coordination = if claims.is_enabled() {
            format!(
                "segment_claims (max_segments_per_round: {})",
                MAX_SEGMENT_LOCATIONS_PER_CLAIM
            )
        } else {
            "none".to_string()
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
            FormatTreeNode::new(format!("coordination: {coordination}")),
        ];
        Ok(FormatTreeNode::with_children(
            "CommitSink".to_string(),
            vec![FormatTreeNode::with_children(
                "CompactSegment".to_string(),
                details,
            )],
        ))
    }

    /// Runs lock-free bounded segment compaction rounds and returns whether at least one round committed.
    #[async_backtrace::framed]
    pub(crate) fn run_compact_segments(&self) -> futures::future::BoxFuture<'_, Result<bool>> {
        Box::pin(async move {
            let mut remaining_limit = self.plan.num_segment_limit;
            let mut conflict_retries = 0usize;
            let mut committed_rounds = 0usize;

            loop {
                self.ctx
                    .check_aborting()
                    .map_err(|e| e.with_context("compacting table segments"))?;
                if remaining_limit == Some(0) {
                    break;
                }

                let mut claim_retries = 0usize;
                let planned = loop {
                    self.ctx.evict_table_from_cache(
                        &self.plan.catalog,
                        &self.plan.database,
                        &self.plan.table,
                    )?;
                    self.ctx.clear_table_meta_timestamps_cache();

                    let catalog = self.ctx.get_catalog(&self.plan.catalog).await?;
                    let table = catalog
                        .get_table(
                            &self.ctx.get_tenant(),
                            &self.plan.database,
                            &self.plan.table,
                        )
                        .await?;
                    check_expected_table_id(table.get_id(), self.plan.expected_table_id)?;
                    table.check_mutable_for_maintenance()?;
                    let Ok(fuse_table) = FuseTable::try_from_table(table.as_ref()) else {
                        let mut build_res = PipelineBuildResult::create();
                        table
                            .compact_segments(
                                self.ctx.clone(),
                                &mut build_res.main_pipeline,
                                remaining_limit,
                            )
                            .await?;
                        if !build_res.main_pipeline.is_empty() {
                            execute_pipeline(&self.ctx, build_res).await?;
                            return Ok(true);
                        }
                        return Ok(false);
                    };

                    let table_id = table.get_id();
                    let claims = SegmentClaimCoordinator::new(&self.ctx, true, table.is_temp())?;
                    let claimed_segments =
                        claims.claimed_segments(self.ctx.as_ref(), table_id).await?;
                    let outcome = fuse_table
                        .plan_compact_segments(
                            self.ctx.clone(),
                            remaining_limit,
                            claims.max_segments_per_round(),
                            &claimed_segments,
                        )
                        .await?;
                    let Some(plan) = outcome.plan else {
                        if outcome.skipped_claimed && claim_retries < MAX_SEGMENT_CLAIM_RETRIES {
                            claim_retries += 1;
                            sleep_claim_backoff().await;
                            continue;
                        }
                        break None;
                    };

                    let claim_guard = match claims
                        .try_claim(self.ctx.clone(), table_id, plan.touched_segments.clone())
                        .await?
                    {
                        SegmentClaimAttempt::Acquired(guard) => guard,
                        SegmentClaimAttempt::Contended => {
                            if claim_retries >= MAX_SEGMENT_CLAIM_RETRIES {
                                break None;
                            }
                            claim_retries += 1;
                            sleep_claim_backoff().await;
                            continue;
                        }
                    };

                    break Some((table, claims, plan, claim_guard));
                };

                let Some((table, claims, plan, claim_guard)) = planned else {
                    break;
                };

                let had_claim = claim_guard.is_some();
                let table_id = table.get_id();
                let touched_count = plan.touched_segments.len();
                let stopped_at_limit = plan.compaction.stopped_at_touched_limit;
                let fuse_table = FuseTable::try_from_table(table.as_ref())?;
                let mut build_res = PipelineBuildResult::create();
                fuse_table.build_compact_segment_pipeline(
                    self.ctx.clone(),
                    &mut build_res.main_pipeline,
                    plan.compaction,
                    plan.base_snapshot,
                    plan.table_meta_timestamps,
                )?;
                build_res.main_pipeline.add_lock_guard(claim_guard);

                let exec_res = execute_pipeline(&self.ctx, build_res).await;
                if had_claim {
                    claims.wait_released(self.ctx.as_ref(), table_id).await;
                }
                match exec_res {
                    Ok(()) => {
                        committed_rounds += 1;
                        conflict_retries = 0;
                        let _ = self.ctx.evict_table_from_cache(
                            &self.plan.catalog,
                            &self.plan.database,
                            &self.plan.table,
                        );
                        remaining_limit = remaining_limit.map(|r| r.saturating_sub(touched_count));
                        if !stopped_at_limit || touched_count == 0 {
                            break;
                        }
                    }
                    Err(err)
                        if is_retryable_maintenance_conflict(&err)
                            && conflict_retries < MAX_CONFLICT_RETRIES =>
                    {
                        conflict_retries += 1;
                        warn!(
                            "segment compact round conflicted on table_id={}, retry {}/{}: {}",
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
    fn execute2(&self) -> futures::future::BoxFuture<'_, Result<PipelineBuildResult>> {
        Box::pin(async move {
            self.run_compact_segments().await?;
            Ok(PipelineBuildResult::create())
        })
    }
}
