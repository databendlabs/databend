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

use std::sync::Arc;

use databend_common_expression::BLOCK_NAME_COL_NAME;
use databend_common_expression::SEGMENT_NAME_COL_NAME;
use databend_storages_common_index::RangeIndex;
use databend_storages_common_pruner::BlockMetaIndex;
use databend_storages_common_pruner::InternalColumnPruneResult;
use databend_storages_common_pruner::InternalColumnPruner;
use databend_storages_common_pruner::RangeIndexInput;
use databend_storages_common_pruner::RangePruner;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::Statistics;

/// Proves from metadata alone that the filter of a DELETE is true for every row of a segment
/// or a block, which is then deleted without reading its rows. Either proof is enough:
/// - the inverted filter is false on the column statistics;
/// - the filter is true for the values of `_segment_name` and `_block_name`.
#[derive(Clone, Default)]
pub struct FullDeletionMatcher {
    inverse_range_index: Option<RangeIndex>,
    internal_column_pruner: Option<Arc<InternalColumnPruner>>,
}

impl FullDeletionMatcher {
    pub fn create(
        inverse_range_index: RangeIndex,
        internal_column_pruner: Option<Arc<InternalColumnPruner>>,
    ) -> Self {
        Self {
            inverse_range_index: Some(inverse_range_index),
            internal_column_pruner,
        }
    }

    pub fn matches_segment(&self, segment_location: &str, summary: &Statistics) -> bool {
        self.internal_columns_match(&[(SEGMENT_NAME_COL_NAME, segment_location)])
            || self.inverse_range_index.as_ref().is_some_and(|index| {
                let input = RangeIndexInput::new(
                    &summary.col_stats,
                    summary.row_count,
                    summary.spatial_stats.as_ref(),
                );
                !index.should_keep(&input, None)
            })
    }

    pub fn matches_block(&self, index: &BlockMetaIndex, block_meta: &BlockMeta) -> bool {
        self.internal_columns_match(&[
            (SEGMENT_NAME_COL_NAME, &index.segment_location),
            (BLOCK_NAME_COL_NAME, &block_meta.location.0),
        ]) || self.inverse_range_index.as_ref().is_some_and(|index| {
            let input = RangeIndexInput::from_block_meta(block_meta, None, None);
            !index.should_keep(&input, None)
        })
    }

    fn internal_columns_match(&self, values: &[(&str, &str)]) -> bool {
        self.internal_column_pruner
            .as_ref()
            .is_some_and(|pruner| pruner.eval(values) == InternalColumnPruneResult::FullMatch)
    }
}
