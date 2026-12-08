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
mod delete_by_expr_mutator;
mod matched_mutator;
mod matched_ops;
mod matched_row_grouper;
mod merge_into_split_mutator;
mod split_by_expr_mutator;
mod update_by_expr_mutator;
mod utils;
pub(crate) use block_patch::BlockPatch;
pub use block_patch::InPlaceUpdateSpec;
pub use block_patch::PartialUpdateMode;
pub(crate) use block_patch::PatchSpec;
pub(crate) use block_patch::PatchedBlock;
pub(crate) use block_patch::split_runs;
pub(crate) use block_patch::start_prefix;
pub use delete_by_expr_mutator::DeleteByExprMutator;
pub(crate) use matched_mutator::BatchCompletion;
pub use matched_mutator::MatchedAggregator;
pub use matched_mutator::MatchedAggregatorConfig;
pub(crate) use matched_mutator::MatchedBlockMutationTask;
pub(crate) use matched_mutator::PreparedMatchedMutation;
pub(crate) use matched_mutator::serialize_resorted_block;
pub(crate) use matched_mutator::serialize_rewritten_block;
pub(crate) use matched_mutator::write_rewritten_block;
pub(crate) use matched_ops::MatchedOps;
pub(crate) use matched_ops::MatchedOpsResult;
pub(crate) use matched_row_grouper::GrouperIo;
pub(crate) use matched_row_grouper::GrouperIoResult;
pub(crate) use matched_row_grouper::GrouperStep;
pub(crate) use matched_row_grouper::MatchedRowGrouper;
pub use merge_into_split_mutator::MutationSplitMutator;
pub use split_by_expr_mutator::SplitByExprMutator;
pub use update_by_expr_mutator::UpdateByExprMutator;
