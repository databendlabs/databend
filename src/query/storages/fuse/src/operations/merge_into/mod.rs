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

mod mutator;
mod processors;

pub use mutator::InPlaceUpdateSpec;
pub use mutator::MatchedAggregator;
pub use mutator::MatchedAggregatorConfig;
pub use mutator::PartialUpdateMode;
pub(crate) use mutator::PatchSpec;
pub use processors::BlockIdPartitionExchange;
pub(crate) use processors::ColumnGroupWriter;
pub use processors::MatchedSplitProcessor;
pub use processors::MergeIntoNotMatchedProcessor;
pub use processors::MixRowIdKindAndLog;
pub use processors::MutationSplitProcessor;
pub(crate) use processors::PartialPatch;
pub(crate) use processors::PatcherShared;
pub use processors::RowNumberAndLogSplitProcessor;
pub use processors::SourceFullMatched;
pub(crate) use processors::TransformBlockPatcher;
pub use processors::TransformMatchedBlockMutation;
pub use processors::TransformMatchedGrouper;
pub use processors::UnMatchedExprs;
