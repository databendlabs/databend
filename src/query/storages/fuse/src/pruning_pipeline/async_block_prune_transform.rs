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
        let meta = (data.take_meta())
            .and_then(BlockMetasMeta::downcast_from)
            .ok_or_else(|| ErrorCode::Internal("Cannot downcast meta to BlockMetasMeta"))?;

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
        self.pending = Some(PendingSegmentPrune {
            segment_location: meta.segment_location,
            block_metas: meta.block_metas,
            remaining: VecDeque::from(block_meta_indexes),
            projected_virtual_schema: meta.projected_virtual_schema,
            runtime_stats_pruner,
            chunk_size: match self.progressive_chunking {
                true => INITIAL_PROGRESSIVE_PRUNE_CHUNK,
                false => usize::MAX,
            },
        });
        Ok(())
    }

    async fn transform(&mut self) -> Result<Option<DataBlock>> {
        while let Some(pending) = self.pending.as_mut() {
            let take = pending.chunk_size.min(pending.remaining.len());
            if take == 0 {
                break;
            }
            let chunk = pending.remaining.drain(..take).collect();
            pending.chunk_size =
                (pending.chunk_size.saturating_mul(2)).min(MAX_PROGRESSIVE_PRUNE_CHUNK);

            let pruning = self.block_pruner.block_pruning(
                pending.segment_location.clone(),
                pending.block_metas.clone(),
                chunk,
                pending.projected_virtual_schema.clone(),
                pending.runtime_stats_pruner.clone(),
                Some(&self.runtime_scan_filters),
            );
            let Some(result) = self.runtime_scan_filters.run_until_finished(pruning).await else {
                break;
            };
            let result = result?;
            if !result.is_empty() {
                return Ok(Some(DataBlock::empty_with_meta(BlockPruneResult::create(
                    result,
                ))));
            }
        }
        self.pending = None;
        Ok(None)
    }
}
