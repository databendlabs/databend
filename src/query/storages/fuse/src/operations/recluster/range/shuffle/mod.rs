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

//! Range recluster Phase-A/B execution: scatter routing, pure in-memory bucket sort,
//! and sink pipeline builders.

pub mod bucket_sort;
pub mod pipeline;
pub mod scatter;

pub use bucket_sort::NodeBucketSortState;
pub use bucket_sort::RECLUSTER_RANGE_BUCKET_OVERFLOW;
pub use bucket_sort::ReclusterBucketSortProcessor;
pub use bucket_sort::ShuffleFrameCodec;
pub use bucket_sort::compute_balanced_output_slices;
pub use pipeline::build_range_lineage_sink_pipeline;
pub use pipeline::build_range_sort_sink_pipeline;
pub use scatter::RangeDeletedRows;
pub use scatter::RangePartitionRouter;
pub use scatter::SliceWideBlocks;
pub use scatter::bucket_to_local_channel;
pub use scatter::build_bucket_to_partition;
pub use scatter::build_range_shuffle_source_pipeline;
pub use scatter::compute_split_keys;
pub use scatter::contiguous_bucket_runs;
pub use scatter::encode_bucket_ids;
pub use scatter::route_and_scatter_rows;
pub use scatter::route_key_to_bucket;
pub use scatter::scatter_by_ids;
