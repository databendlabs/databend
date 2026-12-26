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

use databend_common_base::runtime::GLOBAL_MEM_STAT;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;

/// Memory available on one executor. None is unlimited; Some(0) is exhausted.
/// Planning takes the minimum across participants. Workers sample again before
/// building their pipelines: a probe is not a reservation.
#[derive(Clone, Copy, Debug)]
pub struct ReclusterMemoryBudget {
    node_limit: usize,
    remaining: Option<usize>,
    query_limit: Option<usize>,
    automatic: bool,
}

/// A planning input, not part of the persisted table or the execution context.
#[derive(Clone, Copy, Debug)]
pub struct ReclusterRoundBudget {
    pub nodes: usize,
    pub input_bytes: usize,
    pub memory: ReclusterMemoryBudget,
}

fn tighter(a: Option<usize>, b: Option<usize>) -> Option<usize> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        _ => a.or(b),
    }
}

fn percent(bytes: usize, ratio: usize) -> usize {
    (bytes as u128 * ratio as u128 / 100) as usize
}

impl ReclusterMemoryBudget {
    pub fn sample(ctx: &dyn TableContext) -> Result<Self> {
        let settings = ctx.get_settings();
        let session = settings.get_max_memory_usage()? as usize;
        let global = GLOBAL_MEM_STAT.get_limit().max(0) as usize;
        let limit = tighter(
            (session != 0).then_some(session),
            (global != 0).then_some(global),
        );
        let used = GLOBAL_MEM_STAT
            .get_memory_usage()
            .max(ctx.get_max_node_memory_usage());
        let query = settings.get_max_query_memory_usage()? as usize;
        Ok(Self {
            node_limit: limit.unwrap_or(0),
            remaining: limit.map(|limit| limit.saturating_sub(used)),
            query_limit: (query != 0).then_some(query),
            automatic: ctx.is_automatic_maintenance(),
        })
    }

    pub fn node_limit(self) -> usize {
        self.node_limit
    }

    /// Apply the same session limit to a remote process, not the local process's limit.
    pub fn with_peer(mut self, session_limit: usize, process_limit: usize, used: usize) -> Self {
        let limit = tighter(
            (session_limit != 0).then_some(session_limit),
            (process_limit != 0).then_some(process_limit),
        );
        self.remaining = tighter(self.remaining, limit.map(|n| n.saturating_sub(used)));
        self
    }

    /// Apply the distributed floor to free memory, before the input ratio or
    /// user block size. An unlimited node is not an exhausted node.
    pub fn can_distribute(self, minimum: usize) -> bool {
        self.remaining.is_none_or(|bytes| bytes >= minimum)
    }

    /// Linear leaves room for sorting, serialization and indexes. A reserved grant
    /// already accounts for global pressure, so do not subtract live usage twice.
    fn linear_limit(self) -> usize {
        if self.automatic {
            percent(self.query_limit.unwrap_or(0), 30)
        } else {
            self.remaining.map_or(usize::MAX, |n| percent(n, 30))
        }
    }

    pub fn plan(self, nodes: usize, block_size: usize) -> ReclusterRoundBudget {
        let mut input_bytes = self.linear_limit();
        if !self.automatic {
            input_bytes = input_bytes.min(block_size);
        }
        ReclusterRoundBudget {
            nodes: nodes.max(1),
            input_bytes,
            memory: self,
        }
    }

    /// Worker-side guards check live headroom, not the worker's local planning
    /// preference (recluster_block_size). Streaming/spill eligibility stays with the caller.
    pub fn check_input(self, bytes: usize) -> Result<()> {
        let limit = self.linear_limit();
        if bytes <= limit && (!self.automatic || limit != 0) {
            return Ok(());
        }
        let message = format!(
            "Recluster input exceeds node budget: input_bytes = {bytes}, input_limit = {limit}"
        );
        if self.automatic {
            Err(ErrorCode::NoResourcesAvailable(message))
        } else {
            Err(ErrorCode::MemoryExceedsLimit(message))
        }
    }

    /// Range and lineage apply the sort ratio to node headroom, then cap by the
    /// query limit. The unlimited case uses the caller's algorithm-specific model.
    pub fn working_set(self, ratio: usize) -> Option<usize> {
        let ratio = if ratio == 0 { 60 } else { ratio.min(100) };
        tighter(
            self.remaining.map(|bytes| percent(bytes, ratio)),
            self.query_limit,
        )
    }

    pub fn lineage(self, active_tasks: usize) -> usize {
        self.working_set(50).unwrap_or(4 << 30) / active_tasks.max(1)
    }
}

impl ReclusterRoundBudget {
    pub fn input_limit(self) -> Result<usize> {
        if self.input_bytes != 0 {
            Ok(self.input_bytes)
        } else if self.memory.automatic {
            Err(ErrorCode::NoResourcesAvailable(
                "No input budget for automatic Recluster",
            ))
        } else {
            Err(ErrorCode::MemoryExceedsLimit(
                "No input budget for Recluster",
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_statement_range_and_lineage_limits() {
        let local = ReclusterMemoryBudget {
            node_limit: 0,
            remaining: None,
            query_limit: None,
            automatic: false,
        };
        let floor = 1 << 30;
        assert!(local.can_distribute(floor));
        assert!(local.with_peer(0, floor * 2, floor).can_distribute(floor));
        assert!(!local.with_peer(0, floor, 1).can_distribute(floor));
        assert!(!local.with_peer(floor - 1, 0, 0).can_distribute(floor));
        assert!(!local.with_peer(0, floor, floor).can_distribute(floor));
        assert_eq!(local.plan(1, 123).input_bytes, 123);
        assert_eq!(local.lineage(2), 2 << 30);
        let local = ReclusterMemoryBudget {
            query_limit: Some(40),
            ..local
        };
        let peer = local.with_peer(100, 120, 20);
        assert_eq!(peer.plan(2, 100).input_bytes, 24);
        assert_eq!(peer.working_set(60), Some(40));
        assert_eq!(peer.lineage(4), 10);
        let tight = peer.with_peer(100, 80, 60);
        assert_eq!(tight.working_set(60), Some(12));
        let exhausted = tight.with_peer(100, 0, 100);
        assert_eq!(exhausted.working_set(60), Some(0));
        assert_eq!(
            exhausted.check_input(1).unwrap_err().code(),
            ErrorCode::MEMORY_EXCEEDS_LIMIT
        );
        assert!(exhausted.plan(1, 100).input_limit().is_err());
        assert!(peer.check_input(24).is_ok());
        assert!(peer.check_input(25).is_err());
        let grant = ReclusterMemoryBudget {
            automatic: true,
            query_limit: Some(100),
            ..exhausted
        };
        assert_eq!(grant.plan(2, 1).input_bytes, 30);
        assert!(grant.check_input(30).is_ok());
        assert_eq!(
            grant.check_input(31).unwrap_err().code(),
            ErrorCode::NO_RESOURCES_AVAILABLE
        );
    }
}
