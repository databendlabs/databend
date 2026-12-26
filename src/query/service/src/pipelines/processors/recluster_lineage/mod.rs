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

//! Key-first streaming lineage gather for ordered Parquet recluster waves.

databend_common_tracing::register_module_tag!("[FUSE-RECLUSTER]");

mod cutter;
mod pipeline;
mod plan;
mod progress;
mod sizing;
mod source;

pub use pipeline::append_recluster_serialize_and_index_merge;
pub use pipeline::compute_lineage_index_merge_cost;
pub use pipeline::current_lineage_memory_budget;
pub use pipeline::evaluate_lineage_working_set;
pub use pipeline::has_unmaterialized_stored_column;
pub use pipeline::mount_recluster_lineage_source;
pub use pipeline::resolve_lineage_key_fields;
pub use pipeline::resolve_linear_lineage_key_fields;
pub use plan::RECLUSTER_LINEAGE_FALLBACK;
pub use sizing::LineageAdmission;
pub use sizing::LineageIndexMergeCost;
pub use sizing::LineageStructuralShape;
pub use sizing::compute_lineage_memory_budget;
pub use sizing::estimate_lineage_planning_working_bytes;
pub use sizing::evaluate_linear_lineage_admission;
pub use sizing::recommended_lineage_serializers;
pub use source::build_recluster_lineage_pipeline;
pub use source::lineage_key_fields;
