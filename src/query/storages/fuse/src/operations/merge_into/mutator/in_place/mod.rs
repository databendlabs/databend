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

mod block_patch;
mod bloom_splice;
mod cluster_order;
mod col_stats_precheck;
mod parquet_splice;
mod pipeline;
mod turbo_patch;

use block_patch::BlockPatch;
pub(crate) use block_patch::EvaluatedPatchDelta;
pub use block_patch::InPlaceUpdateSpec;
pub(crate) use block_patch::PatchSpec;
use block_patch::PatchedBlock;
pub(crate) use block_patch::PayloadDeletePrecheck;
pub(crate) use block_patch::is_runs_covering_full_block;
pub(crate) use block_patch::multiple_source_rows_matched;
pub(crate) use block_patch::row_ids;
pub(crate) use block_patch::row_offsets;
pub(crate) use block_patch::split_runs;
pub use pipeline::BlockPatchTask;
pub use pipeline::InPlacePatchShared;
pub(crate) use pipeline::InPlacePrefetchedBlock;
pub(crate) use pipeline::InPlacePrefetchedTask;
