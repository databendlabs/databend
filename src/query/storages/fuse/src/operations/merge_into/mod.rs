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

pub use mutator::InPlacePatchShared;
pub use mutator::InPlaceUpdateSpec;
pub use mutator::MatchedAggregator;
pub use mutator::MatchedAggregatorConfig;
pub use mutator::compute_in_place_prefetch_width;
pub use mutator::compute_in_place_upload_width;
pub use mutator::compute_matched_prefetch_width;
pub use mutator::compute_matched_upload_width;
pub use processors::BlockIdPartitionExchange;
pub use processors::MatchedSplitProcessor;
pub use processors::MergeIntoNotMatchedProcessor;
pub use processors::MixRowIdKindAndLog;
pub use processors::MutationSplitProcessor;
pub use processors::RowNumberAndLogSplitProcessor;
pub use processors::SourceFullMatched;
pub use processors::TransformBlockTaskPacker;
pub use processors::TransformInPlacePatch;
pub use processors::TransformInPlacePrefetch;
pub use processors::TransformMatchedBlockMutation;
pub use processors::TransformMatchedBlockPrefetch;
pub use processors::TransformMatchedBlockUpload;
pub use processors::UnMatchedExprs;
