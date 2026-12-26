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

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockThresholds;
use databend_common_metrics::table_maintenance::record_placement;
use databend_common_storages_fuse::operations::ReclusterMemoryBudget;
use databend_common_storages_fuse::operations::ReclusterRoundBudget;

use crate::clusters::ClusterHelper;
use crate::servers::flight::v1::actions::NodeCapacity;
use crate::sessions::QueryContext;
use crate::sessions::TableContextCluster;
use crate::sessions::TableContextSettings;

/// Per-job ceiling across grants. Halve the largest actual executor batch, not
/// the allowance: a small fraction of a grant can already exhaust the worker.
#[derive(Default)]
pub struct InputBackoff(Option<usize>);

impl InputBackoff {
    pub fn on_error(&mut self, error: &ErrorCode, attempted_bytes: usize) {
        if error.code() == ErrorCode::MEMORY_EXCEEDS_LIMIT && attempted_bytes > 0 {
            let limit = attempted_bytes / 2;
            self.0 = Some(limit);
            record_placement("oom_shrink", 1);
            log::warn!(event = "recluster.oom_shrink", attempted_bytes, limit;
                "Reducing background recluster input for the next attempt");
        }
    }

    pub fn exhausted(&self, budget: ReclusterRoundBudget, error: &ErrorCode) -> bool {
        self.0 == Some(budget.input_bytes) && error.code() == ErrorCode::NO_RESOURCES_AVAILABLE
    }
}

/// Use a single budget for the entire round, including Range -> Linear and
/// claim retries. A failed probe is absent from the map, not a smaller cluster.
pub async fn plan_round(
    ctx: &QueryContext,
    thresholds: BlockThresholds,
    backoff: &InputBackoff,
) -> Result<ReclusterRoundBudget> {
    let cluster = ctx.get_cluster();
    let capacities = if cluster.is_empty() {
        Default::default()
    } else {
        cluster.probe_capacities().await
    };
    let peers = cluster
        .nodes
        .iter()
        .filter(|node| !cluster.is_local(node))
        .map(|node| capacities.get(&node.id));
    let minimum = distributed_minimum(thresholds);
    if ctx.is_automatic_maintenance() {
        if !cluster.is_empty() {
            record_placement("probe_answered", capacities.len() as u64);
            record_placement(
                "probe_missed",
                cluster.nodes.len().saturating_sub(1 + capacities.len()) as u64,
            );
        }
        return maintenance_budget(ctx, minimum, peers, backoff);
    }
    let settings = ctx.get_settings();
    Ok(statement_budget(
        ReclusterMemoryBudget::sample(ctx)?,
        settings.get_max_memory_usage()? as usize,
        settings.get_recluster_block_size()? as usize,
        minimum,
        peers,
    ))
}

/// Size two maximum blocks at 25% of available memory. This admission
/// floor does not replace the Linear input limit or the user's block size.
fn distributed_minimum(thresholds: BlockThresholds) -> usize {
    thresholds
        .max_bytes_per_block
        .saturating_mul(8)
        .max(1 << 30)
}

fn statement_budget<'a>(
    local: ReclusterMemoryBudget,
    session: usize,
    block_size: usize,
    minimum: usize,
    peers: impl Iterator<Item = Option<&'a NodeCapacity>>,
) -> ReclusterRoundBudget {
    let mut common = local;
    let mut nodes = 1;
    for peer in peers {
        let Some(peer) = peer else {
            return local.plan(1, block_size);
        };
        common = common.with_peer(
            session,
            peer.memory_limit as usize,
            peer.memory_used as usize,
        );
        if !common.can_distribute(minimum) {
            return local.plan(1, block_size);
        }
        nodes += 1;
    }
    common.plan(nodes, block_size)
}

fn maintenance_budget<'a>(
    ctx: &QueryContext,
    minimum: usize,
    mut peers: impl Iterator<Item = Option<&'a NodeCapacity>>,
    backoff: &InputBackoff,
) -> Result<ReclusterRoundBudget> {
    let settings = ctx.get_session_settings();
    let local = settings.get_max_query_memory_usage()?;
    let (nodes, grant) = peers
        .try_fold((1, local), |(nodes, grant), peer| {
            let peer = peer?;
            let grant = grant.min(peer.maintenance_memory);
            (peer.maintenance_threads > 0 && grant >= minimum as u64).then_some((nodes + 1, grant))
        })
        .unwrap_or((1, local));
    // Each background unit owns a fresh session. Flight forwards this exact
    // envelope to reserve_remote. The coordinator keeps its original reservation.
    if grant < local {
        settings.set_max_query_memory_usage(grant)?;
    }
    let mut budget = ReclusterMemoryBudget::sample(ctx)?.plan(nodes, usize::MAX);
    if let Some(limit) = backoff.0 {
        budget.input_bytes = budget.input_bytes.min(limit);
    }
    Ok(budget)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_kits::TestFixture;

    #[test]
    fn test_distributed_minimum_uses_table_block_limit() {
        let minimum = |max_bytes_per_block| {
            distributed_minimum(BlockThresholds {
                max_bytes_per_block,
                ..BlockThresholds::default()
            })
        };
        assert_eq!(minimum(64 << 20), 1 << 30);
        assert_eq!(minimum(128 << 20), 1 << 30);
        assert_eq!(minimum(250 << 20), 2000 << 20);
        assert_eq!(minimum(512 << 20), 4 << 30);
        assert_eq!(minimum(usize::MAX), usize::MAX);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_maintenance_common_grant_and_backoff() -> Result<()> {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_maintenance_ctx().await?;
        let settings = ctx.get_session_settings();
        let minimum = distributed_minimum(BlockThresholds::default());
        let local = 4 << 30;
        let peer = NodeCapacity {
            maintenance_memory: minimum as u64,
            maintenance_threads: 1,
            ..Default::default()
        };
        let small = NodeCapacity {
            maintenance_memory: peer.maintenance_memory - 1,
            ..peer
        };
        let busy = NodeCapacity {
            maintenance_threads: 0,
            ..peer
        };
        let mut backoff = InputBackoff::default();
        for last in [None, Some(&small), Some(&busy)] {
            settings.set_max_query_memory_usage(local)?;
            let budget =
                maintenance_budget(&ctx, minimum, [Some(&peer), last].into_iter(), &backoff)?;
            assert_eq!(
                (budget.nodes, budget.input_bytes),
                (1, local as usize * 30 / 100)
            );
            assert_eq!(settings.get_max_query_memory_usage()?, local);
        }
        settings.set_max_query_memory_usage(small.maintenance_memory)?;
        let budget = maintenance_budget(&ctx, minimum, [Some(&peer)].into_iter(), &backoff)?;
        assert_eq!(budget.nodes, 1);
        let rejected = ErrorCode::NoResourcesAvailable("peer unavailable");
        let oom = ErrorCode::MemoryExceedsLimit("worker allocation");
        backoff.on_error(&rejected, 500 << 20);
        backoff.on_error(&oom, 0);
        assert_eq!(backoff.0, None);
        for cap in [None, Some(250 << 20)] {
            settings.set_max_query_memory_usage(local)?;
            let common = maintenance_budget(
                &ctx,
                minimum,
                [Some(&peer), Some(&peer)].into_iter(),
                &backoff,
            )?;
            assert_eq!(common.nodes, 3);
            assert_eq!(common.input_bytes, cap.unwrap_or(minimum * 30 / 100));
            assert_eq!(
                ctx.get_settings().get_max_query_memory_usage()?,
                peer.maintenance_memory
            );
            assert_eq!(backoff.exhausted(common, &rejected), cap.is_some());
            backoff.on_error(&oom, 500 << 20);
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_statement_all_peers_or_local() -> Result<()> {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        let local = ReclusterMemoryBudget::sample(ctx.as_ref())?;
        let minimum = distributed_minimum(BlockThresholds::default());
        let peer = NodeCapacity {
            memory_limit: minimum as u64 + 100,
            memory_used: 100,
            ..Default::default()
        };
        let small = NodeCapacity {
            memory_used: peer.memory_used + 1,
            ..peer
        };
        let unlimited = NodeCapacity::default();
        let plan = |peers: [Option<&NodeCapacity>; 2], limit| {
            statement_budget(local, 0, limit, minimum, peers.into_iter())
        };
        let common = plan([Some(&unlimited), Some(&peer)], usize::MAX);
        assert_eq!((common.nodes, common.input_bytes), (3, minimum * 30 / 100));
        let capped = plan([Some(&peer), Some(&unlimited)], 1024);
        assert_eq!((capped.nodes, capped.input_bytes), (3, 1024));
        for last in [None, Some(&small)] {
            let budget = plan([Some(&peer), last], usize::MAX);
            assert_eq!(budget.nodes, 1);
            assert_eq!(budget.input_bytes, local.plan(1, usize::MAX).input_bytes);
        }
        let small_local = local.with_peer(0, 1000, 0);
        let budget = statement_budget(
            small_local,
            0,
            usize::MAX,
            minimum,
            [Some(&peer)].into_iter(),
        );
        assert_eq!((budget.nodes, budget.input_bytes), (1, 300));
        Ok(())
    }
}
