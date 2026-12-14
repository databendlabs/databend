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

mod column_hash;
mod deletion_accumulator;
mod key_range;
mod replace_into_mutator;
mod replace_into_operation_agg;

pub use column_hash::row_hash_of_columns;
pub use deletion_accumulator::BlockDeletionKeys;
pub use deletion_accumulator::DeletionAccumulator;
pub use replace_into_mutator::ReplaceIntoMutator;
pub(crate) use replace_into_operation_agg::KeyColumnsFetched;
pub(crate) use replace_into_operation_agg::KeyFetchOutcome;
pub(crate) use replace_into_operation_agg::KeyFilterOutcome;
pub(crate) use replace_into_operation_agg::PreparedReplaceUpload;
pub(crate) use replace_into_operation_agg::RemainColumnsFetched;
pub(crate) use replace_into_operation_agg::RemainFetchTask;
pub(crate) use replace_into_operation_agg::ReplaceBatchCompletion;
pub(crate) use replace_into_operation_agg::ReplaceBlockMutationTask;
pub use replace_into_operation_agg::ReplaceIntoMutatorParams;
pub use replace_into_operation_agg::ReplaceIntoOperationAggregator;
