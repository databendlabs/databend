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
//! - [`base`]: shared metadata scanner, unified memory budgets, sort runner trait, and index merge.
//! - [`range`]: unified 1D scalar `CLUSTER BY` engine (VKR lineage gather + in-memory bucket sort).
//! - [`hilbert`]: 2D `CLUSTER BY HILBERT(...)` MBR witness planner, range exchange, and spill buffer.
//! - [`vector`]: `CLUSTER BY (..., vec_col)` sphere overlap planner and K-means layout clustering.
//! - [`table`]: `FuseTable::plan_recluster` entry point and `ReclusterRoundPlan`.

pub mod base;
pub mod hilbert;
pub mod range;
pub mod table;
pub mod vector;

pub use base::*;
pub use hilbert::HilbertRangeExchange;
pub use hilbert::TransformHilbertCluster;
pub use hilbert::build_hilbert_task_pipeline;
pub use hilbert::plan_hilbert_round;
pub use range::LineageKeyRange;
pub use range::NodeTightBlocks;
pub use range::RECLUSTER_LINEAGE_FALLBACK;
pub use range::RECLUSTER_RANGE_BUCKET_OVERFLOW;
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
pub use table::ReclusterRoundPlan;
pub use vector::SharedVectorLayout;
pub use vector::TransformVectorCluster;
pub use vector::VECTOR_LEVEL_MIXED;
pub use vector::VECTOR_LEVEL_NEW;
pub use vector::VectorFinalPlan;
pub use vector::VectorReclusterBlock;
pub use vector::build_vector_task_pipeline;
pub use vector::fits_vector_global;
pub use vector::plan_vector_round;
pub use vector::vector_final_plan;
