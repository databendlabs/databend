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

//! Self-contained vertical module for 1D scalar `CLUSTER BY` (`Range` engine):
//! - [`planner`]: unified single-node & multi-node wave planner covering non-`FINAL` and `FINAL`,
//!   small-block compaction, unordered blocks, metadata-only repacking, TTL drops, Mode 1/2
//!   multi-node lineage partitioning, and Sampled Virtual Key-Range (`[lo, hi)`) partitioning.
//! - [`lineage`]: key-first streaming Parquet page gather with VKR `[lo, hi)` slicing and
//!   100%-dead leading page CPU skipping.
//! - [`shuffle`]: quantile split-key routing, `RangePartitionRouter`, and pure in-memory
//!   Phase-A/B `ReclusterBucketSortProcessor`.

pub mod lineage;
pub mod planner;
pub mod shuffle;

pub use lineage::LineageKeyRange;
pub use lineage::RECLUSTER_LINEAGE_FALLBACK;
pub use lineage::build_recluster_lineage_pipeline;
pub use lineage::has_unmaterialized_stored_column;
pub use lineage::lineage_key_fields;
pub use lineage::mount_recluster_lineage_source;
pub use lineage::resolve_lineage_key_fields;
pub use planner::NodeTightBlocks;
pub use planner::RangeLineageMode;
pub use planner::RangeReclusterPlan;
pub use planner::plan_range_round;
pub use shuffle::NodeBucketSortState;
pub use shuffle::RECLUSTER_RANGE_BUCKET_OVERFLOW;
pub use shuffle::RangeDeletedRows;
pub use shuffle::RangePartitionRouter;
pub use shuffle::ReclusterBucketSortProcessor;
pub use shuffle::ShuffleFrameCodec;
pub use shuffle::SliceWideBlocks;
pub use shuffle::bucket_to_local_channel;
pub use shuffle::build_bucket_to_partition;
pub use shuffle::build_range_lineage_sink_pipeline;
pub use shuffle::build_range_shuffle_source_pipeline;
pub use shuffle::build_range_sort_sink_pipeline;
pub use shuffle::compute_balanced_output_slices;
pub use shuffle::compute_split_keys;
pub use shuffle::route_key_to_bucket;
