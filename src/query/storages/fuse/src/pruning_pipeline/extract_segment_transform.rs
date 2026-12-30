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

use std::collections::HashSet;
use std::sync::Arc;

use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline_transforms::processors::BlockMetaAccumulatingTransform;
use databend_common_pipeline_transforms::processors::BlockMetaAccumulatingTransformer;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::CompactSegmentInfo;

use crate::io::FuseCaches;
use crate::pruning::PruningContext;
use crate::pruning::PruningCostController;
use crate::pruning::PruningCostKind;
use crate::pruning_pipeline::block_metas_meta::BlockMetasMeta;
use crate::pruning_pipeline::pruned_segment_meta::PrunedCompactSegmentMeta;

pub struct ExtractSegmentTransform {
    policy: CachePolicy,
    pruning_ctx: Arc<PruningContext>,
    stat_columns: Option<Arc<HashSet<ColumnId>>>,
}

impl ExtractSegmentTransform {
    pub fn create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        policy: CachePolicy,
        pruning_ctx: Arc<PruningContext>,
        stat_columns: Option<Arc<HashSet<ColumnId>>>,
    ) -> Result<ProcessorPtr> {
        Ok(ProcessorPtr::create(
            BlockMetaAccumulatingTransformer::create(input, output, ExtractSegmentTransform {
                policy,
                pruning_ctx,
                stat_columns,
            }),
        ))
    }
}

impl BlockMetaAccumulatingTransform<PrunedCompactSegmentMeta> for ExtractSegmentTransform {
    const NAME: &'static str = "ExtractSegmentTransform";

    fn transform(&mut self, data: PrunedCompactSegmentMeta) -> Result<Option<DataBlock>> {
        let (segment_location, info) = data.segments;

        let block_metas = Self::extract_block_metas(
            &segment_location.location.0,
            &info,
            self.policy,
            &self.pruning_ctx.pruning_cost,
            self.stat_columns.as_deref(),
        )?;

        if block_metas.is_empty() {
            return Ok(None);
        };

        let projected_virtual_schema = self
            .pruning_ctx
            .project_virtual_segment_schema(info.summary.virtual_segment_schema.as_ref());
        Ok(Some(DataBlock::empty_with_meta(BlockMetasMeta::create(
            block_metas,
            segment_location,
            projected_virtual_schema,
        ))))
    }
}

impl ExtractSegmentTransform {
    pub(crate) fn extract_block_metas(
        segment_path: &str,
        segment: &CompactSegmentInfo,
        policy: CachePolicy,
        pruning_cost: &PruningCostController,
        stat_columns: Option<&HashSet<ColumnId>>,
    ) -> Result<Arc<Vec<Arc<BlockMeta>>>> {
        let cache = FuseCaches::instance().segments.with_policy(policy);
        // The decoded cache is keyed solely by segment path and must hold complete blocks.
        if let Some(columns) = stat_columns
            && !cache.caches_block_metas()
        {
            return pruning_cost.measure(PruningCostKind::SegmentsDecompress, || {
                segment.block_metas_with_stats(columns).map(Arc::new)
            });
        }
        cache.block_metas(segment_path, || {
            pruning_cost.measure(PruningCostKind::SegmentsDecompress, || {
                segment.block_metas()
            })
        })
    }
}
