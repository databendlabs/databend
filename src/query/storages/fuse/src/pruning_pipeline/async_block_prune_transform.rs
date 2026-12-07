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

use std::collections::VecDeque;
use std::sync::Arc;

use databend_common_catalog::runtime_filter_info::RuntimeScanFilters;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline_transforms::processors::AsyncBlockingTransform;
use databend_common_pipeline_transforms::processors::AsyncBlockingTransformer;
use databend_storages_common_pruner::BlockMetaIndex;
use databend_storages_common_pruner::ProjectedVirtualSegmentSchema;
use databend_storages_common_table_meta::meta::BlockMeta;

use crate::SegmentLocation;
use crate::operations::read::progressive_limit_gate::reorder_for_progressive_limit;
use crate::pruning::BlockPruner;
use crate::pruning::RuntimeStatsPruner;
use crate::pruning_pipeline::RuntimeFilterPruneContext;
use crate::pruning_pipeline::block_metas_meta::BlockMetasMeta;
use crate::pruning_pipeline::block_prune_result_meta::BlockPruneResult;

/// Initial block-pruning chunk size under low-`LIMIT` progressive pruning.
/// Grows exponentially (`4 -> 8 -> 16 -> 32 -> ... -> 1024`) so high-hit-rate
/// `LIMIT` queries emit their first surviving blocks after only a few Bloom
/// reads instead of pruning all ~1,000 blocks of a segment before emitting any.
const INITIAL_PROGRESSIVE_PRUNE_CHUNK: usize = 4;
const MAX_PROGRESSIVE_PRUNE_CHUNK: usize = 1024;

struct PendingSegmentPrune {
    segment_location: SegmentLocation,
    block_metas: Arc<Vec<Arc<BlockMeta>>>,
    remaining: VecDeque<(usize, Arc<BlockMeta>)>,
    projected_virtual_schema: Option<Arc<ProjectedVirtualSegmentSchema>>,
    runtime_stats_pruner: Option<Arc<RuntimeStatsPruner>>,
    chunk_size: usize,
}

pub struct AsyncBlockPruneTransform {
    pub block_pruner: Arc<BlockPruner>,
    runtime_filter_prune_context: Option<RuntimeFilterPruneContext>,
    runtime_scan_filters: RuntimeScanFilters,
    progressive_chunking: bool,
    pending: Option<PendingSegmentPrune>,
}

impl AsyncBlockPruneTransform {
    pub fn create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        block_pruner: Arc<BlockPruner>,
        runtime_filter_prune_context: Option<RuntimeFilterPruneContext>,
        runtime_scan_filters: RuntimeScanFilters,
        progressive_chunking: bool,
    ) -> Result<ProcessorPtr> {
        Ok(ProcessorPtr::create(AsyncBlockingTransformer::create(
            input,
            output,
            AsyncBlockPruneTransform {
                block_pruner,
                runtime_filter_prune_context,
                runtime_scan_filters,
                progressive_chunking,
                pending: None,
            },
        )))
    }
}

#[async_trait::async_trait]
impl AsyncBlockingTransform for AsyncBlockPruneTransform {
    const NAME: &'static str = "AsyncBlockPruneTransform";

    async fn consume(&mut self, mut data: DataBlock) -> Result<()> {
        self.pending = None;
        if self.runtime_scan_filters.is_finished() {
            return Ok(());
        }

        let Some(ptr) = data.take_meta() else {
            return Err(ErrorCode::Internal(
                "Cannot downcast meta to BlockMetasMeta",
            ));
        };
        let Some(meta) = BlockMetasMeta::downcast_from(ptr) else {
            return Err(ErrorCode::Internal(
                "Cannot downcast meta to BlockMetasMeta",
            ));
        };

        let mut block_meta_indexes = self.block_pruner.internal_column_pruning(&meta.block_metas);
        if block_meta_indexes.is_empty() {
            return Ok(());
        }
        if self.progressive_chunking && block_meta_indexes.len() > INITIAL_PROGRESSIVE_PRUNE_CHUNK {
            reorder_for_progressive_limit(&mut block_meta_indexes);
        }

        let runtime_stats_pruner = match self.runtime_filter_prune_context.as_ref() {
            Some(context) => context.runtime_stats_pruner().await?,
            None => None,
        };

        let chunk_size = if self.progressive_chunking {
            INITIAL_PROGRESSIVE_PRUNE_CHUNK
        } else {
            usize::MAX
        };

        self.pending = Some(PendingSegmentPrune {
            segment_location: meta.segment_location,
            block_metas: meta.block_metas,
            remaining: VecDeque::from(block_meta_indexes),
            projected_virtual_schema: meta.projected_virtual_schema,
            runtime_stats_pruner,
            chunk_size,
        });
        Ok(())
    }

    async fn transform(&mut self) -> Result<Option<DataBlock>> {
        while let Some(pending) = self.pending.as_mut() {
            if self.runtime_scan_filters.is_finished() || pending.remaining.is_empty() {
                self.pending = None;
                return Ok(None);
            }

            let take = pending.chunk_size.min(pending.remaining.len());
            let chunk: Vec<(usize, Arc<BlockMeta>)> = pending.remaining.drain(..take).collect();
            if self.progressive_chunking {
                pending.chunk_size = pending
                    .chunk_size
                    .saturating_mul(2)
                    .min(MAX_PROGRESSIVE_PRUNE_CHUNK);
            }

            let result: Vec<(BlockMetaIndex, Arc<BlockMeta>)> =
                if self.runtime_scan_filters.is_empty() {
                    self.block_pruner
                        .block_pruning_with_filters(
                            pending.segment_location.clone(),
                            pending.block_metas.clone(),
                            chunk,
                            pending.projected_virtual_schema.clone(),
                            pending.runtime_stats_pruner.clone(),
                            None,
                        )
                        .await?
                } else {
                    let prune_fut = self.block_pruner.block_pruning_with_filters(
                        pending.segment_location.clone(),
                        pending.block_metas.clone(),
                        chunk,
                        pending.projected_virtual_schema.clone(),
                        pending.runtime_stats_pruner.clone(),
                        Some(&self.runtime_scan_filters),
                    );
                    tokio::pin!(prune_fut);
                    loop {
                        let rechecks = self.runtime_scan_filters.recheck_notified();
                        if self.runtime_scan_filters.is_finished() {
                            self.pending = None;
                            return Ok(None);
                        }
                        tokio::select! {
                            res = &mut prune_fut => break res?,
                            _ = futures::future::select_all(rechecks) => {}
                        }
                    }
                };

            if pending.remaining.is_empty() {
                // Segment finished; drop the segment wave permit on exit of this chunk
                // if nothing survived, or right before emitting the final chunk.
                self.pending = None;
            }

            if !result.is_empty() {
                return Ok(Some(DataBlock::empty_with_meta(BlockPruneResult::create(
                    result,
                ))));
            }
        }

        Ok(None)
    }
}
