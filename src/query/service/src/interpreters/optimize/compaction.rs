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

use databend_common_catalog::table::Table;
use databend_common_exception::Result;
use databend_common_pipeline::core::LockGuard;
use databend_common_sql::plans::PinnedTableTarget;
use databend_common_storages_fuse::operations::PlanOutcome;
use log::warn;

use crate::interpreters::common::MaintenanceStatus;
use crate::interpreters::common::segment_claim::MAX_CONFLICT_RETRIES;
use crate::interpreters::common::segment_claim::MAX_SEGMENT_CLAIM_RETRIES;
use crate::interpreters::common::segment_claim::SegmentClaimAttempt;
use crate::interpreters::common::segment_claim::SegmentClaimCoordinator;
use crate::interpreters::common::segment_claim::is_retryable_maintenance_conflict;
use crate::interpreters::common::segment_claim::sleep_claim_backoff;
use crate::interpreters::common::segment_claim::sleep_conflict_backoff;
use crate::interpreters::common::table_maintenance::load_maintenance_table;
use crate::sessions::QueryContext;
use crate::sessions::TableContextQueryState;
use crate::sessions::TableContextTableManagement;

pub(super) enum RoundPlanResult<P> {
    Planned(PlanOutcome<P>),
    /// Handled directly without segment-claim orchestration (e.g. non-Fuse table engine).
    Finished(bool),
}

#[async_trait::async_trait]
pub(super) trait CompactionDriver: Send {
    type RoundPlan: Send;

    fn ctx(&self) -> &Arc<QueryContext>;
    fn target(&self) -> (&str, &str, &str, Option<PinnedTableTarget>);
    fn abort_context(&self) -> &'static str;
    fn conflict_label(&self) -> &'static str;
    fn single_pass(&self) -> bool {
        false
    }
    fn has_remaining_budget(&self) -> bool;
    fn coordinator(&self, table: &dyn Table) -> Result<SegmentClaimCoordinator>;

    async fn plan_round(
        &mut self,
        table: &Arc<dyn Table>,
        claims: SegmentClaimCoordinator,
        claimed_segments: &HashSet<String>,
    ) -> Result<RoundPlanResult<Self::RoundPlan>>;

    fn touched_segments(plan: &Self::RoundPlan) -> Vec<String>;

    async fn execute_round(
        &mut self,
        table: Arc<dyn Table>,
        plan: Self::RoundPlan,
        claim_guard: Option<Arc<LockGuard>>,
        round_index: usize,
    ) -> Result<bool>;
}

/// Runs bounded compaction rounds coordinated by segment claims with bounded claim-contention
/// and commit-conflict retries, distinguishing committed work, clean state, and busy contention.
pub(super) async fn run_compaction_rounds<D: CompactionDriver>(
    mut driver: D,
) -> Result<MaintenanceStatus> {
    let mut conflict_retries = 0usize;
    let mut executed_rounds = 0usize;
    let mut committed_rounds = 0usize;
    let mut exhausted_claim_retries = false;

    loop {
        driver
            .ctx()
            .check_aborting()
            .map_err(|e| e.with_context(driver.abort_context()))?;
        if !driver.has_remaining_budget() {
            break;
        }

        let mut claim_retries = 0usize;
        let planned = loop {
            let (catalog, database, table_name, pinned_target) = driver.target();
            let table =
                load_maintenance_table(driver.ctx(), catalog, database, table_name, pinned_target)
                    .await?;
            let table_id = table.get_id();
            let claims = driver.coordinator(table.as_ref())?;
            let claimed_segments = claims
                .claimed_segments(driver.ctx().as_ref(), table_id)
                .await?;

            let outcome = match driver.plan_round(&table, claims, &claimed_segments).await? {
                RoundPlanResult::Planned(outcome) => outcome,
                RoundPlanResult::Finished(did_work) => {
                    return Ok(if did_work || committed_rounds > 0 {
                        MaintenanceStatus::Done
                    } else {
                        MaintenanceStatus::Clean
                    });
                }
            };
            let Some(plan) = outcome.plan else {
                if outcome.skipped_claimed
                    && !driver.single_pass()
                    && claim_retries < MAX_SEGMENT_CLAIM_RETRIES
                {
                    claim_retries += 1;
                    sleep_claim_backoff().await;
                    continue;
                }
                if outcome.skipped_claimed {
                    exhausted_claim_retries = true;
                }
                break None;
            };

            let claim_guard = match claims
                .try_claim(driver.ctx().clone(), table_id, D::touched_segments(&plan))
                .await?
            {
                SegmentClaimAttempt::Acquired(guard) => guard,
                SegmentClaimAttempt::Contended => {
                    if driver.single_pass() || claim_retries >= MAX_SEGMENT_CLAIM_RETRIES {
                        exhausted_claim_retries = true;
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

        let table_id = table.get_id();
        let had_claim = claim_guard.is_some();
        let exec_res = driver
            .execute_round(table, plan, claim_guard, executed_rounds)
            .await;
        executed_rounds += 1;
        if had_claim {
            claims.wait_released(driver.ctx().as_ref(), table_id).await;
        }

        match exec_res {
            Ok(should_continue) => {
                committed_rounds += 1;
                conflict_retries = 0;
                let (catalog, database, table_name, _) = driver.target();
                let _ = driver
                    .ctx()
                    .evict_table_from_cache(catalog, database, table_name);
                if driver.single_pass() || !should_continue {
                    break;
                }
            }
            Err(err)
                if !driver.single_pass()
                    && is_retryable_maintenance_conflict(&err)
                    && conflict_retries < MAX_CONFLICT_RETRIES =>
            {
                conflict_retries += 1;
                warn!(
                    "{} round conflicted on table_id={}, retry {}/{}: {}",
                    driver.conflict_label(),
                    table_id,
                    conflict_retries,
                    MAX_CONFLICT_RETRIES,
                    err
                );
                sleep_conflict_backoff().await;
            }
            Err(err) => return Err(err),
        }
    }

    Ok(if committed_rounds > 0 {
        MaintenanceStatus::Done
    } else if exhausted_claim_retries {
        MaintenanceStatus::SkippedBusy
    } else {
        MaintenanceStatus::Clean
    })
}
