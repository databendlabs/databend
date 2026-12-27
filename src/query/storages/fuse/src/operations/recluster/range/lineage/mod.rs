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

//! Key-first streaming lineage gather for ordered Parquet recluster waves
//! (including Virtual Key-Range `[lo, hi)` multi-node slicing and dead-page skipping).

mod cutter;
pub mod pipeline;
mod plan;
mod progress;
mod source;

pub use pipeline::has_unmaterialized_stored_column;
pub use pipeline::mount_recluster_lineage_source;
pub use pipeline::resolve_lineage_key_fields;
pub use plan::RECLUSTER_LINEAGE_FALLBACK;
pub use source::LineageKeyRange;
pub use source::build_recluster_lineage_pipeline;
pub use source::lineage_key_fields;
