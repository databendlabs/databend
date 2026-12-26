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

databend_common_tracing::register_module_tag!("[FUSE-RECLUSTER]");

mod hilbert_recluster;
mod linear_recluster;
mod memory_budget;
mod range_recluster;
mod recluster_mutator;
mod recluster_strategy;
mod recluster_table;
mod recluster_task_budget;
mod vector_recluster;

pub(crate) use hilbert_recluster::HilbertReclusterStrategy;
pub(crate) use linear_recluster::LinearReclusterStrategy;
pub(crate) use linear_recluster::select_scalar_segments;
pub use memory_budget::ReclusterMemoryBudget;
pub use memory_budget::ReclusterRoundBudget;
pub use range_recluster::DistributedRangeReclusterPlan;
pub use range_recluster::NodeTightBlocks;
pub use range_recluster::compute_split_keys;
pub use range_recluster::route_key_to_bucket;
pub use recluster_mutator::ReclusterCandidateWindow;
pub use recluster_mutator::ReclusterFinalCarry;
pub use recluster_mutator::ReclusterMutator;
pub use recluster_strategy::CandidateScore;
pub(crate) use recluster_strategy::ReclusterBlock;
pub(crate) use recluster_strategy::ReclusterBlockStats;
pub(crate) use recluster_strategy::ReclusterGroup;
pub use recluster_strategy::ReclusterMode;
pub(crate) use recluster_strategy::ReclusterProperties;
pub(crate) use recluster_strategy::ReclusterStrategy;
pub(crate) use recluster_strategy::ReclusterTaskCandidate;
pub(crate) use recluster_strategy::ScalarSlice;
pub use recluster_strategy::SelectedReclusterSegment;
pub(crate) use recluster_strategy::passes_depth_gate;
pub(crate) use recluster_strategy::task_candidate;
pub use recluster_table::ReclusterScan;
pub use recluster_table::VectorFinalPlan;
pub use recluster_table::VectorReclusterBlock;
pub use recluster_table::vector_final_plan;
pub use recluster_task_budget::ReclusterTaskBudget;
pub(crate) use vector_recluster::VECTOR_LEVEL_MIXED;
pub(crate) use vector_recluster::VECTOR_LEVEL_NEW;
pub(crate) use vector_recluster::VectorReclusterStrategy;
