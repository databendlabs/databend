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

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_expression::SEGMENT_NAME_COL_NAME;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline_transforms::AsyncAccumulatingTransform;
use databend_common_pipeline_transforms::AsyncAccumulatingTransformer;
use databend_storages_common_pruner::RuntimeFilterPruneContext;
use databend_storages_common_table_meta::meta::column_oriented_segment::AbstractSegment;

use super::PrunedSegmentMeta;
use crate::pruning::PruningContext;
use crate::pruning::SegmentPruner;
use crate::pruning_pipeline::LazySegmentMeta;
use crate::secondary_index::RuntimeSecondaryIndexes;

pub struct SegmentPruneTransform<T: PrunedSegmentMeta> {
    pub segment_pruner: Arc<SegmentPruner>,
    pub pruning_ctx: Arc<PruningContext>,
    runtime_filter_prune_context: Option<RuntimeFilterPruneContext>,
    runtime_indexes: Option<Arc<RuntimeSecondaryIndexes>>,
    pub _marker: std::marker::PhantomData<T>,
}

impl<T: PrunedSegmentMeta> SegmentPruneTransform<T> {
    pub fn create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        segment_pruner: Arc<SegmentPruner>,
        pruning_context: Arc<PruningContext>,
        runtime_filter_prune_context: Option<RuntimeFilterPruneContext>,
        runtime_indexes: Option<Arc<RuntimeSecondaryIndexes>>,
    ) -> Result<ProcessorPtr> {
        Ok(ProcessorPtr::create(AsyncAccumulatingTransformer::create(
            input,
            output,
            SegmentPruneTransform::<T> {
                segment_pruner,
                pruning_ctx: pruning_context,
                runtime_filter_prune_context,
                runtime_indexes,
                _marker: std::marker::PhantomData,
            },
        )))
    }
}

#[async_trait::async_trait]
impl<T: PrunedSegmentMeta> AsyncAccumulatingTransform for SegmentPruneTransform<T> {
    const NAME: &'static str = "SegmentPruneTransform";

    async fn transform(&mut self, mut data: DataBlock) -> Result<Option<DataBlock>> {
        if let Some(ptr) = data.take_meta() {
            if let Some(meta) = LazySegmentMeta::downcast_from(ptr) {
                let location = meta.segment_location;
                if let Some(pruner) = &self.pruning_ctx.internal_column_pruner {
                    if !pruner.should_keep(SEGMENT_NAME_COL_NAME, &location.location.0) {
                        return Ok(None);
                    }
                }
                let runtime_stats_pruner = match self.runtime_filter_prune_context.as_ref() {
                    Some(context) => context.runtime_stats_pruner().await?,
                    None => None,
                };
                if let Some(pruner) = &runtime_stats_pruner
                    && pruner.is_always_false()
                {
                    return Ok(None);
                }
                if let Some(pruner) = self
                    .runtime_filter_prune_context
                    .as_ref()
                    .filter(|ctx| ctx.filters_ready())
                    .and_then(|_| self.runtime_indexes.as_ref()?.pruner())
                    && !pruner
                        .keep_segment(&self.pruning_ctx, &location.location.0)
                        .await?
                {
                    return Ok(None);
                }
                let mut pruned_segments = self
                    .segment_pruner
                    .pruning_generic::<T>(vec![location])
                    .await?;

                if pruned_segments.is_empty() {
                    return Ok(None);
                }

                debug_assert!(pruned_segments.len() == 1);
                let segment = pruned_segments.pop().unwrap();
                if let Some(pruner) = &runtime_stats_pruner {
                    let summary = segment.1.summary();
                    if pruner.should_prune_with_parts(
                        Some(&summary.col_stats),
                        summary.row_count as usize,
                        summary.block_count as usize,
                    ) {
                        return Ok(None);
                    }
                }

                return Ok(Some(DataBlock::empty_with_meta(T::create(segment))));
            }
        }
        Err(ErrorCode::Internal(
            "Cannot downcast meta to LazySegmentMeta",
        ))
    }
}
