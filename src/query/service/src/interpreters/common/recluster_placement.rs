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

use databend_common_exception::Result;
use databend_common_expression::BlockThresholds;
use databend_common_storages_fuse::operations::ReclusterMemoryBudget;
use databend_common_storages_fuse::operations::ReclusterRoundBudget;

use crate::clusters::ClusterHelper;
use crate::servers::flight::v1::actions::NodeCapacity;
use crate::sessions::QueryContext;
use crate::sessions::TableContextCluster;
use crate::sessions::TableContextSettings;

/// Use a single budget for the entire round, including Range -> Linear and
/// claim retries. A failed probe is absent from the map, not a smaller cluster.
pub async fn plan_round(
    ctx: &QueryContext,
    thresholds: BlockThresholds,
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
    let settings = ctx.get_settings();
    Ok(statement_budget(
        ReclusterMemoryBudget::sample(ctx)?,
        settings.get_max_memory_usage()? as usize,
        settings.get_recluster_block_size()? as usize,
        distributed_minimum(thresholds),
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
    async fn test_statement_all_peers_or_local() -> Result<()> {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        let local = ReclusterMemoryBudget::sample(ctx.as_ref())?;
        let minimum = distributed_minimum(BlockThresholds::default());
        let peer = NodeCapacity {
            memory_limit: minimum as u64 + 100,
            memory_used: 100,
        };
        let small = NodeCapacity {
            memory_used: peer.memory_used + 1,
            ..peer
        };
        let unlimited = NodeCapacity {
            memory_limit: 0,
            memory_used: 0,
        };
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
