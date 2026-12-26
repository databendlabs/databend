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

//! Modular FUSE table reclustering architecture:
//! - [`base`]: shared metadata scanner, unified memory budgets, and overlapped inverted-index merge.
//! - [`range`]: unified 1D scalar `CLUSTER BY` engine (VKR lineage gather + spill-capable bucket sort).
//! - [`hilbert`]: 2D `CLUSTER BY HILBERT(...)` MBR witness planner, range exchange, and spill buffer.
//! - [`vector`]: `CLUSTER BY (..., vec_col)` sphere overlap planner and K-means layout clustering.

pub mod base;
pub mod hilbert;
pub mod range;
pub mod vector;

use std::collections::HashSet;
use std::sync::Arc;

pub use base::*;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_sql::ClusterKeys;
use databend_common_sql::parse_cluster_keys;
pub use hilbert::HilbertRangeExchange;
pub use hilbert::TransformHilbertCluster;
pub use hilbert::build_hilbert_task_pipeline;
pub use hilbert::plan_hilbert_round;
pub use range::LineageKeyRange;
pub use range::NodeTightBlocks;
pub use range::RECLUSTER_LINEAGE_FALLBACK;
pub use range::RangeDeletedRows;
pub use range::RangeLineageMode;
pub use range::RangePartitionRouter;
pub use range::RangeReclusterPlan;
pub use range::ReclusterBucketSortProcessor;
pub use range::ShuffleFrameCodec;
pub use range::build_range_lineage_sink_pipeline;
pub use range::build_range_shuffle_source_pipeline;
pub use range::build_range_sort_sink_pipeline;
pub use range::compute_split_keys;
pub use range::has_unmaterialized_stored_column;
pub use range::mount_recluster_lineage_source;
pub use range::plan_range_round;
pub use range::resolve_lineage_key_fields;
pub use range::route_key_to_bucket;
pub use vector::SharedVectorLayout;
pub use vector::TransformVectorCluster;
pub use vector::VECTOR_LEVEL_MIXED;
pub use vector::VECTOR_LEVEL_NEW;
pub use vector::VectorFinalPlan;
pub use vector::VectorReclusterBlock;
pub use vector::build_vector_task_pipeline;
pub use vector::plan_vector_round;
pub use vector::vector_final_plan;

use crate::FuseTable;
use crate::operations::TtlDrop;

/// Unified round plan dispatched directly by the table's cluster-key layout with zero
/// cross-engine fallback glue.
pub enum ReclusterRoundPlan {
    Range(Box<RangeReclusterPlan>),
    Hilbert(TaskReclusterPlan),
    Vector(TaskReclusterPlan),
}

impl ReclusterRoundPlan {
    pub fn commit_meta(&self) -> &ReclusterCommitMeta {
        match self {
            Self::Range(p) => &p.commit,
            Self::Hilbert(p) | Self::Vector(p) => &p.commit,
        }
    }
}

impl FuseTable {
    /// Plans one recluster round by dispatching directly to `range`, `hilbert`, or `vector`.
    #[async_backtrace::framed]
    pub async fn plan_recluster(
        &self,
        ctx: Arc<dyn TableContext>,
        push_downs: Option<PushDownInfo>,
        limit: Option<usize>,
        mode: ReclusterMode,
        carry: &mut ReclusterCarry,
        claimed_segments: &HashSet<String>,
        ttl: Option<Arc<TtlDrop>>,
    ) -> Result<Option<ReclusterRoundPlan>> {
        if self.cluster_key_id().is_none() || limit == Some(0) {
            return Ok(None);
        }
        let Some(raw_keys) = self.resolve_cluster_keys() else {
            return Err(ErrorCode::Internal(
                "recluster requires cluster key expressions",
            ));
        };
        let parsed = parse_cluster_keys(ctx.clone(), Arc::new(self.clone()), raw_keys)?;
        match parsed {
            ClusterKeys::Linear(keys) => {
                if keys.is_empty() {
                    return Err(ErrorCode::Internal(
                        "recluster requires non-empty cluster key expressions",
                    ));
                }
                Ok(plan_range_round(
                    self,
                    ctx,
                    keys,
                    push_downs,
                    limit,
                    mode,
                    carry,
                    claimed_segments,
                    ttl,
                )
                .await?
                .map(|p| ReclusterRoundPlan::Range(Box::new(p))))
            }
            ClusterKeys::Hilbert(dimensions) => Ok(plan_hilbert_round(
                self,
                ctx,
                dimensions,
                push_downs,
                limit,
                mode,
                carry,
                claimed_segments,
                ttl,
            )
            .await?
            .map(ReclusterRoundPlan::Hilbert)),
            ClusterKeys::Vector { keys, vector_index } => Ok(plan_vector_round(
                self,
                ctx,
                keys,
                vector_index,
                push_downs,
                limit,
                mode,
                carry,
                claimed_segments,
                ttl,
            )
            .await?
            .map(ReclusterRoundPlan::Vector)),
        }
    }
}
