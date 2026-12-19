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
mod cow_pipeline;
mod delete_by_expr_mutator;
mod in_place_pipeline;
mod matched_mutator;
mod matched_ops;
mod merge_into_split_mutator;
mod parquet_splice;
mod split_by_expr_mutator;
mod turbo_patch;
mod update_by_expr_mutator;
mod utils;
pub(crate) use block_patch::BlockPatch;
pub(crate) use block_patch::EvaluatedPatchDelta;
pub use block_patch::InPlaceUpdateSpec;
pub(crate) use block_patch::PatchSpec;
pub(crate) use block_patch::PatchedBlock;
pub(crate) use block_patch::PayloadDeletePrecheck;
pub(crate) use block_patch::is_runs_covering_full_block;
pub(crate) use block_patch::multiple_source_rows_matched;
pub(crate) use block_patch::row_ids;
pub(crate) use block_patch::row_offsets;
pub(crate) use block_patch::split_runs;
pub(crate) use cow_pipeline::BatchCompletion;
#[cfg(test)]
pub(crate) use cow_pipeline::ByteBudget;
pub(crate) use cow_pipeline::ByteBudgetPermit;
pub(crate) use cow_pipeline::MatchedBlockMutationTask;
pub(crate) use cow_pipeline::MatchedBlockPrefetchedTask;
pub(crate) use cow_pipeline::MatchedBlockUploadTask;
#[cfg(test)]
pub(crate) use cow_pipeline::MatchedMutationBatch;
pub use cow_pipeline::compute_in_place_prefetch_width;
pub use cow_pipeline::compute_in_place_upload_width;
pub use cow_pipeline::compute_matched_prefetch_width;
pub use cow_pipeline::compute_matched_upload_width;
pub use delete_by_expr_mutator::DeleteByExprMutator;
pub use in_place_pipeline::BlockPatchTask;
pub use in_place_pipeline::InPlacePatchShared;
pub(crate) use in_place_pipeline::InPlacePrefetchedBlock;
pub(crate) use in_place_pipeline::InPlacePrefetchedTask;
pub use matched_mutator::MatchedAggregator;
pub use matched_mutator::MatchedAggregatorConfig;
pub(crate) use matched_ops::MatchedOps;
pub(crate) use matched_ops::MatchedOpsResult;
pub use merge_into_split_mutator::MutationSplitMutator;
pub use split_by_expr_mutator::SplitByExprMutator;
pub use update_by_expr_mutator::UpdateByExprMutator;
pub(crate) use utils::eval_predicate;
