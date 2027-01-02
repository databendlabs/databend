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
use std::time::Duration;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::schema::MAX_SEGMENT_LOCATIONS_PER_CLAIM;
use databend_common_metrics::storage::metrics_inc_segment_claim_conflicts;
use databend_common_pipeline::core::LockGuard;
use rand::Rng;

use crate::locks::CoordinationManager;
use crate::sessions::QueryContext;
use crate::sessions::TableContextSettings;

/// Maximum segment-claim retries before yielding when concurrent maintenance jobs contend.
pub(crate) const MAX_SEGMENT_CLAIM_RETRIES: usize = 3;
/// Maximum commit-conflict retries for a bounded maintenance round before surfacing the error.
pub(crate) const MAX_CONFLICT_RETRIES: usize = 3;

/// Outcome of attempting to claim a maintenance round's target segments.
pub(crate) enum SegmentClaimAttempt {
    /// Claim acquired, or segment claims are disabled / unnecessary for this round.
    Acquired(Option<Arc<LockGuard>>),
    /// Another maintenance job concurrently claimed at least one of the segments.
    Contended,
}

/// Coordinates segment-level claims for lock-free table maintenance stages
/// (`COMPACT`, `COMPACT SEGMENT`, `RECLUSTER`, `REFRESH`).
///
/// Maintenance stages never acquire `LockKey::Table`, so concurrent DML (`INSERT`,
/// `UPDATE`, `DELETE`, `MERGE`, `TRUNCATE`) is never blocked. Each bounded round reads
/// active segment claims, plans only unclaimed segments, claims the touched segments, and
/// releases them before the next round.
#[derive(Clone, Copy)]
pub(crate) struct SegmentClaimCoordinator {
    max_segments_per_round: Option<usize>,
}

impl SegmentClaimCoordinator {
    pub(crate) fn new(ctx: &QueryContext, allow_claims: bool, is_temp_table: bool) -> Result<Self> {
        let enabled =
            allow_claims && !is_temp_table && ctx.get_settings().get_enable_table_lock()?;
        Ok(Self {
            max_segments_per_round: enabled.then_some(MAX_SEGMENT_LOCATIONS_PER_CLAIM),
        })
    }

    pub(crate) fn with_segment_cap(mut self, cap: usize) -> Self {
        self.max_segments_per_round = self.max_segments_per_round.map(|max| max.min(cap));
        self
    }

    pub(crate) fn is_enabled(&self) -> bool {
        self.max_segments_per_round.is_some()
    }

    pub(crate) fn max_segments_per_round(&self) -> Option<usize> {
        self.max_segments_per_round
    }

    pub(crate) fn round_segment_limit(&self, remaining: Option<usize>) -> Option<usize> {
        match (self.max_segments_per_round, remaining) {
            (Some(cap), Some(rem)) => Some(rem.min(cap)),
            (Some(cap), None) => Some(cap),
            (None, rem) => rem,
        }
    }

    pub(crate) fn explain_coordination(&self) -> String {
        match self.max_segments_per_round {
            Some(cap) => format!("segment_claims (max_segments_per_round: {cap})"),
            None => "none".to_string(),
        }
    }

    pub(crate) async fn claimed_segments(
        &self,
        ctx: &QueryContext,
        table_id: u64,
    ) -> Result<HashSet<String>> {
        if !self.is_enabled() {
            return Ok(HashSet::new());
        }
        CoordinationManager::instance()
            .claimed_segments(ctx, table_id)
            .await
    }

    pub(crate) async fn try_claim(
        &self,
        ctx: Arc<QueryContext>,
        table_id: u64,
        segments: Vec<String>,
    ) -> Result<SegmentClaimAttempt> {
        if !self.is_enabled()
            || segments.is_empty()
            || segments.len() > MAX_SEGMENT_LOCATIONS_PER_CLAIM
        {
            return Ok(SegmentClaimAttempt::Acquired(None));
        }
        match CoordinationManager::instance()
            .try_segment_claim(ctx, table_id, segments)
            .await?
        {
            Some(guard) => Ok(SegmentClaimAttempt::Acquired(Some(guard))),
            None => {
                metrics_inc_segment_claim_conflicts();
                Ok(SegmentClaimAttempt::Contended)
            }
        }
    }

    /// Claims all of `segments`, with as many claims as they need, or none of them.
    /// `None` when another maintenance job holds one of them.
    pub(crate) async fn try_claim_all(
        &self,
        ctx: Arc<QueryContext>,
        table_id: u64,
        segments: Vec<String>,
    ) -> Result<Option<Vec<Arc<LockGuard>>>> {
        let mut guards = Vec::new();
        for chunk in segments.chunks(MAX_SEGMENT_LOCATIONS_PER_CLAIM) {
            match self
                .try_claim(ctx.clone(), table_id, chunk.to_vec())
                .await?
            {
                SegmentClaimAttempt::Acquired(guard) => guards.extend(guard),
                SegmentClaimAttempt::Contended => {
                    if !guards.is_empty() {
                        // The next plan must not skip the segments claimed here.
                        drop(guards);
                        self.wait_released(ctx.as_ref(), table_id).await;
                    }
                    return Ok(None);
                }
            }
        }
        Ok(Some(guards))
    }

    pub(crate) async fn wait_released(&self, ctx: &QueryContext, table_id: u64) {
        if self.is_enabled() {
            CoordinationManager::instance()
                .wait_query_segment_claims_released(ctx, table_id)
                .await;
        }
    }
}

pub(crate) fn is_retryable_maintenance_conflict(err: &ErrorCode) -> bool {
    matches!(
        err.code(),
        ErrorCode::UNRESOLVABLE_CONFLICT
            | ErrorCode::TABLE_VERSION_MISMATCHED
            | ErrorCode::SNAPSHOT_TIMESTAMP_CONFLICT
    )
}

pub(crate) async fn sleep_claim_backoff() {
    let delay_ms = rand::thread_rng().gen_range(5..=20);
    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
}

pub(crate) async fn sleep_conflict_backoff() {
    let delay_ms = rand::thread_rng().gen_range(10..=30);
    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
}
