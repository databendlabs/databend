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

use std::future::Future;
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Instant;

use databend_common_catalog::plan::block_id_in_segment;
use databend_common_exception::Result;
use databend_common_expression::BLOCK_NAME_COL_NAME;
use databend_common_expression::ColumnId;
use databend_common_metrics::storage::*;
use databend_storages_common_pruner::BlockMetaIndex;
use databend_storages_common_pruner::IndexMatches;
use databend_storages_common_pruner::ProjectedVirtualSegmentSchema;
use databend_storages_common_pruner::RangeIndexInput;
use databend_storages_common_pruner::RangeResult;
use databend_storages_common_pruner::RuntimeStatsPruner;
use databend_storages_common_pruner::VirtualBlockMetaIndex;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::column_oriented_segment::BlockReadInfo;
use log::debug;
use tokio::sync::OwnedSemaphorePermit;

use super::SegmentLocation;
use crate::pruning::BloomIndexFile;
use crate::pruning::PruningContext;
use crate::pruning::PruningCostKind;
use crate::secondary_index::SecondaryIndexPruner;

pub struct BlockPruner {
    pub pruning_ctx: Arc<PruningContext>,
}

impl BlockPruner {
    pub fn create(pruning_ctx: Arc<PruningContext>) -> Result<BlockPruner> {
        Ok(BlockPruner { pruning_ctx })
    }

    #[async_backtrace::framed]
    pub async fn pruning(
        &self,
        segment_location: SegmentLocation,
        block_metas: Arc<Vec<Arc<BlockMeta>>>,
        projected_virtual_schema: Option<Arc<ProjectedVirtualSegmentSchema>>,
    ) -> Result<Vec<(BlockMetaIndex, Arc<BlockMeta>)>> {
        // Apply internal column pruning.
        let block_meta_indexes = self.internal_column_pruning(&block_metas);

        // Apply block pruning.
        if self.pruning_ctx.bloom_pruner.is_some()
            || self.pruning_ctx.inverted_index_pruner.is_some()
            || self.pruning_ctx.spatial_index_pruner.is_some()
            || self.pruning_ctx.virtual_column_pruner.is_some()
            || self.pruning_ctx.secondary_index_pruner.is_some()
        {
            // async pruning with bloom index, inverted index or virtual columns.
            self.block_pruning(
                segment_location,
                block_metas,
                block_meta_indexes,
                projected_virtual_schema,
                None,
                None,
            )
            .await
        } else {
            // sync pruning without a bloom index, inverted index and virtual columns.
            self.block_pruning_sync(
                segment_location,
                block_metas,
                block_meta_indexes,
                projected_virtual_schema,
                None,
            )
        }
    }

    #[async_backtrace::framed]
    pub async fn refine_pruning(
        &self,
        block_metas: Vec<(BlockMetaIndex, Arc<BlockMeta>)>,
    ) -> Result<Vec<(BlockMetaIndex, Arc<BlockMeta>)>> {
        if self.pruning_ctx.bloom_pruner.is_none()
            && self.pruning_ctx.inverted_index_pruner.is_none()
            && self.pruning_ctx.spatial_index_pruner.is_none()
            && self.pruning_ctx.virtual_column_pruner.is_none()
        {
            return Ok(block_metas);
        }

        let pruning_semaphore = &self.pruning_ctx.pruning_semaphore;
        let pruning_ctx = self.pruning_ctx.clone();

        type BlockPruningFutureReturn =
            Pin<Box<dyn Future<Output = Result<Option<(BlockMetaIndex, Arc<BlockMeta>)>>> + Send>>;
        type BlockPruningFuture =
            Box<dyn FnOnce(OwnedSemaphorePermit) -> BlockPruningFutureReturn + Send + 'static>;

        let pruning_tasks = block_metas
            .into_iter()
            .map(|(mut block_meta_index, block_meta)| {
                let pruning_ctx = pruning_ctx.clone();

                let v: BlockPruningFuture = Box::new(move |permit: OwnedSemaphorePermit| {
                    Box::pin(async move {
                        let _permit = permit;
                        let prune_result =
                            BlockPruneResult::from_block_meta_index(&block_meta_index);
                        let prune_result = Self::prune_after_range(
                            pruning_ctx,
                            prune_result,
                            block_meta.clone(),
                            block_meta.row_count,
                            true,
                            None,
                            Vec::new(),
                        )
                        .await?;

                        let keep = prune_result.keep;
                        block_meta_index = prune_result.apply_to_block_meta_index(block_meta_index);

                        Ok(keep.then_some((block_meta_index, block_meta)))
                    })
                });
                v
            });

        let start = Instant::now();

        let result = self
            .pruning_ctx
            .run_tasks(pruning_semaphore.clone(), pruning_tasks)
            .await?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();

        let elapsed = start.elapsed().as_millis() as u64;
        metrics_inc_pruning_milliseconds(elapsed);
        debug!("[FUSE-PRUNER] refine block prune elapsed: {elapsed}");

        Ok(result)
    }

    /// Apply internal column pruning.
    pub fn internal_column_pruning(
        &self,
        block_metas: &[Arc<BlockMeta>],
    ) -> Vec<(usize, Arc<BlockMeta>)> {
        match &self.pruning_ctx.internal_column_pruner {
            Some(pruner) => block_metas
                .iter()
                .enumerate()
                .filter(|(_, block_meta)| {
                    pruner.should_keep(BLOCK_NAME_COL_NAME, &block_meta.location.0)
                })
                .map(|(index, block_meta)| (index, block_meta.clone()))
                .collect(),
            None => block_metas
                .iter()
                .enumerate()
                .map(|(index, block_meta)| (index, block_meta.clone()))
                .collect(),
        }
    }

    // async pruning with bloom index, inverted index or virtual columns.
    #[async_backtrace::framed]
    pub async fn block_pruning(
        &self,
        segment_location: SegmentLocation,
        block_metas: Arc<Vec<Arc<BlockMeta>>>,
        block_meta_indexes: Vec<(usize, Arc<BlockMeta>)>,
        projected_virtual_schema: Option<Arc<ProjectedVirtualSegmentSchema>>,
        runtime_stats_pruner: Option<Arc<RuntimeStatsPruner>>,
        runtime_index_pruner: Option<Arc<SecondaryIndexPruner>>,
    ) -> Result<Vec<(BlockMetaIndex, Arc<BlockMeta>)>> {
        let static_index = self.pruning_ctx.secondary_index_pruner.as_deref();
        let runtime_index = runtime_index_pruner.as_deref();
        let (block_meta_indexes, bloom_proven) =
            if static_index.is_some() || runtime_index.is_some() {
                SecondaryIndexPruner::prune_blocks(
                    [static_index, runtime_index],
                    &self.pruning_ctx,
                    &segment_location.location.0,
                    block_meta_indexes,
                )
                .await?
                .into_iter()
                .map(|block| {
                    (
                        (block.position, block.meta),
                        (block.bloom_proven, block.runtime_inlist_proven),
                    )
                })
                .unzip()
            } else {
                (block_meta_indexes, Vec::new())
            };
        let pruning_stats = self.pruning_ctx.pruning_stats.clone();
        let pruning_cost = self.pruning_ctx.pruning_cost.clone();
        let pruning_semaphore = &self.pruning_ctx.pruning_semaphore;
        let limit_pruner = self.pruning_ctx.limit_pruner.clone();
        let pruning_ctx = self.pruning_ctx.clone();
        let virtual_predicate_refs = self.pruning_ctx.virtual_predicate_refs.clone();

        let mut block_meta_indexes = block_meta_indexes.into_iter();
        let mut bloom_proven = bloom_proven.into_iter();
        let pruning_tasks = std::iter::from_fn(|| {
            // check limit speculatively
            if limit_pruner.exceeded() || pruning_ctx.check_aborting().is_err() {
                return None;
            }

            type BlockPruningFutureReturn =
                Pin<Box<dyn Future<Output = Result<BlockPruneResult>> + Send>>;
            type BlockPruningFuture =
                Box<dyn FnOnce(OwnedSemaphorePermit) -> BlockPruningFutureReturn + Send + 'static>;

            let pruning_stats = pruning_stats.clone();
            let runtime_stats_pruner = runtime_stats_pruner.clone();
            block_meta_indexes.next().map(|(block_idx, block_meta)| {
                // Perf.
                {
                    metrics_inc_blocks_range_pruning_before(1);
                    metrics_inc_bytes_block_range_pruning_before(block_meta.block_size);

                    pruning_stats.set_blocks_range_pruning_before(1);
                }

                let mut prune_result =
                    BlockPruneResult::new(block_idx, block_meta.location.0.clone());
                let row_count = block_meta.row_count;
                let range_input = RangeIndexInput::from_block_meta(
                    block_meta.as_ref(),
                    projected_virtual_schema.as_deref(),
                    virtual_predicate_refs.as_deref(),
                );
                let range = pruning_cost.measure(PruningCostKind::BlocksRange, || {
                    evaluate_range(&pruning_ctx, &range_input, &block_meta)
                });
                drop(range_input);
                prune_result.keep = range.filters != RangeResult::Drop;
                prune_result.filters_all_true = range.filters == RangeResult::KeepAll;
                prune_result.prewhere_all_true = range.prewhere_all_true;
                if prune_result.keep {
                    // Perf.
                    {
                        metrics_inc_blocks_range_pruning_after(1);
                        metrics_inc_bytes_block_range_pruning_after(block_meta.block_size);

                        pruning_stats.set_blocks_range_pruning_after(1);
                    }

                    if runtime_stats_pruner.as_ref().is_some_and(|pruner| {
                        pruner.should_prune(Some(&block_meta.col_stats), row_count as usize)
                    }) {
                        prune_result.keep = false;
                    }
                }

                let (bloom_proven, runtime_inlist_proven) = bloom_proven.next().unwrap_or_default();
                prune_result.runtime_inlist_proven = runtime_inlist_proven;
                if prune_result.keep {
                    // not pruned by block zone map index,
                    let pruning_ctx = pruning_ctx.clone();
                    let projected_virtual_schema = projected_virtual_schema.clone();
                    let v: BlockPruningFuture = Box::new(move |permit: OwnedSemaphorePermit| {
                        Box::pin(async move {
                            let _permit = permit;
                            Self::prune_after_range(
                                pruning_ctx,
                                prune_result,
                                block_meta,
                                row_count,
                                false,
                                projected_virtual_schema,
                                bloom_proven,
                            )
                            .await
                        })
                    });
                    v
                } else {
                    let v: BlockPruningFuture = Box::new(move |permit: OwnedSemaphorePermit| {
                        Box::pin(async move {
                            let _permit = permit;
                            Ok(prune_result)
                        })
                    });
                    v
                }
            })
        });

        let start = Instant::now();

        let joint = self
            .pruning_ctx
            .run_tasks(pruning_semaphore.clone(), pruning_tasks)
            .await?;

        let mut result = Vec::with_capacity(joint.len());
        let block_num = block_metas.len();
        for prune_result in joint {
            if prune_result.keep {
                let block = block_metas[prune_result.block_idx].clone();

                debug_assert_eq!(prune_result.block_location, block.location.0);

                result.push((
                    BlockMetaIndex {
                        segment_idx: segment_location.segment_idx,
                        block_idx: prune_result.block_idx,
                        range: prune_result.range,
                        block_id: block_id_in_segment(block_num, prune_result.block_idx),
                        block_location: prune_result.block_location.clone(),
                        segment_location: segment_location.location.0.clone(),
                        snapshot_location: segment_location.snapshot_loc.clone(),
                        inverted_index_matches: prune_result.inverted_index_matches,
                        vector_index_matches: None,
                        virtual_block_meta: prune_result.virtual_block_meta.clone(),
                        prewhere_all_true: prune_result.prewhere_all_true,
                        runtime_inlist_proven: prune_result.runtime_inlist_proven,
                    },
                    block,
                ))
            }
        }

        // Perf
        let elapsed = start.elapsed().as_millis() as u64;
        {
            metrics_inc_pruning_milliseconds(elapsed);
        }
        debug!("[FUSE-PRUNER] block prune elapsed: {elapsed}");

        Ok(result)
    }

    /// `bloom_proven`: the columns whose Bloom filters cannot drop the block, which are not
    /// read for it.
    async fn prune_after_range(
        pruning_ctx: Arc<PruningContext>,
        mut prune_result: BlockPruneResult,
        block_meta: Arc<BlockMeta>,
        row_count: u64,
        limit_before_bloom: bool,
        projected_virtual_schema: Option<Arc<ProjectedVirtualSegmentSchema>>,
        bloom_proven: Vec<ColumnId>,
    ) -> Result<BlockPruneResult> {
        if !prune_result.keep {
            return Ok(prune_result);
        }
        pruning_ctx.check_aborting()?;

        let pruning_stats = pruning_ctx.pruning_stats.clone();
        let pruning_cost = pruning_ctx.pruning_cost.clone();
        let limit_pruner = pruning_ctx.limit_pruner.clone();
        let bloom_pruner = pruning_ctx.bloom_pruner.clone();
        let inverted_index_pruner = pruning_ctx.inverted_index_pruner.clone();
        let virtual_column_pruner = pruning_ctx.virtual_column_pruner.clone();
        let spatial_index_pruner = pruning_ctx.spatial_index_pruner.clone();

        if limit_before_bloom {
            prune_result.keep = limit_pruner.within_limit(row_count);
        }

        // The Bloom and spatial indexes keep a block where the statistics show the filters true
        // for every row: they are not read for it.
        let filters_all_true = prune_result.filters_all_true;
        if prune_result.keep {
            if let Some(bloom_pruner) = bloom_pruner {
                metrics_inc_blocks_bloom_pruning_before(1);
                metrics_inc_bytes_block_bloom_pruning_before(block_meta.block_size);
                pruning_stats.set_blocks_bloom_pruning_before(1);

                let keep_by_bloom = filters_all_true || {
                    let mut index_files = BloomIndexFile::of_block(&block_meta);
                    for file in &mut index_files {
                        file.column_ids.retain(|id| !bloom_proven.contains(id));
                    }
                    // The rebuild reads the block as a single data file.
                    let rebuild_from =
                        (!block_meta.is_split()).then(|| BlockReadInfo::from(block_meta.as_ref()));
                    pruning_cost
                        .measure_async(
                            PruningCostKind::BlocksBloom,
                            bloom_pruner.should_keep(
                                &index_files,
                                &block_meta.col_stats,
                                rebuild_from.as_ref(),
                            ),
                        )
                        .await
                };
                prune_result.keep = if limit_before_bloom {
                    keep_by_bloom
                } else {
                    keep_by_bloom && limit_pruner.within_limit(row_count)
                };

                if prune_result.keep {
                    metrics_inc_blocks_bloom_pruning_after(1);
                    metrics_inc_bytes_block_bloom_pruning_after(block_meta.block_size);
                    pruning_stats.set_blocks_bloom_pruning_after(1);
                }
            } else if !limit_before_bloom {
                prune_result.keep = limit_pruner.within_limit(row_count);
            }
        }

        if prune_result.keep {
            if let Some(inverted_index_pruner) = inverted_index_pruner {
                metrics_inc_blocks_inverted_index_pruning_before(1);
                metrics_inc_bytes_block_inverted_index_pruning_before(block_meta.block_size);
                pruning_stats.set_blocks_inverted_index_pruning_before(1);

                prune_result.inverted_index_matches = pruning_cost
                    .measure_async(
                        PruningCostKind::BlocksInverted,
                        inverted_index_pruner.should_keep(
                            &pruning_ctx,
                            &block_meta.location.0,
                            block_meta.inverted_index_metas.as_deref(),
                            row_count,
                            block_meta.block_size,
                            async |reader, settings| {
                                reader
                                    .read_by_meta(
                                        settings,
                                        &block_meta,
                                        &crate::FuseStorageFormat::Parquet,
                                    )
                                    .await
                            },
                        ),
                    )
                    .await?;

                prune_result.keep = prune_result.inverted_index_matches.is_some();

                if prune_result.keep {
                    metrics_inc_blocks_inverted_index_pruning_after(1);
                    metrics_inc_bytes_block_inverted_index_pruning_after(block_meta.block_size);
                    pruning_stats.set_blocks_inverted_index_pruning_after(1);
                }
            }
        }

        if prune_result.keep {
            if let (Some(spatial_index_pruner), Some(_)) = (
                spatial_index_pruner,
                block_meta.spatial_index_location.as_ref(),
            ) {
                metrics_inc_blocks_spatial_index_pruning_before(1);
                metrics_inc_bytes_block_spatial_index_pruning_before(block_meta.block_size);
                pruning_stats.set_blocks_spatial_index_pruning_before(1);

                let should_prune = !filters_all_true
                    && {
                        let start = Instant::now();
                        let should_prune = pruning_cost
                            .measure_async(
                                PruningCostKind::BlocksSpatial,
                                spatial_index_pruner.should_prune(&block_meta),
                            )
                            .await?;
                        let elapsed = start.elapsed();
                        metrics_inc_block_spatial_index_pruning_milliseconds(
                            elapsed.as_millis() as u64
                        );
                        should_prune
                    };
                prune_result.keep = !should_prune;

                if prune_result.keep {
                    metrics_inc_blocks_spatial_index_pruning_after(1);
                    metrics_inc_bytes_block_spatial_index_pruning_after(block_meta.block_size);
                    pruning_stats.set_blocks_spatial_index_pruning_after(1);
                }
            }
        }

        if prune_result.keep {
            if let Some(virtual_column_pruner) = virtual_column_pruner {
                prune_result.virtual_block_meta = virtual_column_pruner
                    .prune_virtual_columns(
                        &block_meta.virtual_block_meta,
                        projected_virtual_schema.as_deref(),
                        Some(&block_meta),
                    )
                    .await?;
            }
        }

        Ok(prune_result)
    }

    pub fn block_pruning_sync(
        &self,
        segment_location: SegmentLocation,
        block_metas: Arc<Vec<Arc<BlockMeta>>>,
        block_meta_indexes: Vec<(usize, Arc<BlockMeta>)>,
        projected_virtual_schema: Option<Arc<ProjectedVirtualSegmentSchema>>,
        runtime_stats_pruner: Option<Arc<RuntimeStatsPruner>>,
    ) -> Result<Vec<(BlockMetaIndex, Arc<BlockMeta>)>> {
        // The SECONDARY index prunes in `block_pruning` only.
        debug_assert!(self.pruning_ctx.secondary_index_pruner.is_none());
        let pruning_stats = self.pruning_ctx.pruning_stats.clone();
        let pruning_cost = self.pruning_ctx.pruning_cost.clone();
        let limit_pruner = self.pruning_ctx.limit_pruner.clone();

        let start = Instant::now();

        let mut result = Vec::with_capacity(block_meta_indexes.len());
        let block_num = block_metas.len();
        for (block_idx, block_meta) in block_meta_indexes {
            // Perf.
            {
                metrics_inc_blocks_range_pruning_before(1);
                metrics_inc_bytes_block_range_pruning_before(block_meta.block_size);

                pruning_stats.set_blocks_range_pruning_before(1);
            }

            // check limit speculatively
            if limit_pruner.exceeded() {
                break;
            }
            let row_count = block_meta.row_count;
            let range_input = RangeIndexInput::from_block_meta(
                block_meta.as_ref(),
                projected_virtual_schema.as_deref(),
                self.pruning_ctx.virtual_predicate_refs.as_deref(),
            );
            let range = pruning_cost.measure(PruningCostKind::BlocksRange, || {
                evaluate_range(&self.pruning_ctx, &range_input, &block_meta)
            });
            drop(range_input);
            if range.filters != RangeResult::Drop && limit_pruner.within_limit(row_count) {
                // Perf.
                {
                    metrics_inc_blocks_range_pruning_after(1);
                    metrics_inc_bytes_block_range_pruning_after(block_meta.block_size);

                    pruning_stats.set_blocks_range_pruning_after(1);
                }

                if runtime_stats_pruner.as_ref().is_some_and(|pruner| {
                    pruner.should_prune(Some(&block_meta.col_stats), row_count as usize)
                }) {
                    continue;
                }

                result.push((
                    BlockMetaIndex {
                        segment_idx: segment_location.segment_idx,
                        block_idx,
                        range: None,
                        block_id: block_id_in_segment(block_num, block_idx),
                        block_location: block_meta.as_ref().location.0.clone(),
                        segment_location: segment_location.location.0.clone(),
                        snapshot_location: segment_location.snapshot_loc.clone(),
                        inverted_index_matches: None,
                        vector_index_matches: None,
                        virtual_block_meta: None,
                        prewhere_all_true: range.prewhere_all_true,
                        runtime_inlist_proven: Vec::new(),
                    },
                    block_meta.clone(),
                ))
            }
        }

        // Perf
        let elapsed = start.elapsed().as_millis() as u64;
        {
            metrics_inc_pruning_milliseconds(elapsed);
        }
        debug!("[FUSE-PRUNER] sync block prune elapsed: {elapsed}");

        Ok(result)
    }
}

// result of block pruning
struct BlockPruneResult {
    // the block index in segment
    block_idx: usize,
    // the location of the block
    block_location: String,
    // whether keep the block after pruning
    keep: bool,
    // the page ranges should be kept in the block
    range: Option<Range<usize>>,
    // the rows matched by the inverted index
    inverted_index_matches: Option<IndexMatches>,
    // the optional block meta of virtual columns
    virtual_block_meta: Option<VirtualBlockMetaIndex>,
    // whether the statistics of the block show the pushed-down filters true for every row
    filters_all_true: bool,
    // see `BlockMetaIndex::prewhere_all_true`
    prewhere_all_true: bool,
    runtime_inlist_proven: Vec<usize>,
}

impl BlockPruneResult {
    fn new(block_idx: usize, block_location: String) -> Self {
        Self {
            block_idx,
            block_location,
            keep: false,
            range: None,
            inverted_index_matches: None,
            virtual_block_meta: None,
            filters_all_true: false,
            prewhere_all_true: false,
            runtime_inlist_proven: Vec::new(),
        }
    }

    fn from_block_meta_index(block_meta_index: &BlockMetaIndex) -> Self {
        Self {
            block_idx: block_meta_index.block_idx,
            block_location: block_meta_index.block_location.clone(),
            keep: true,
            range: block_meta_index.range.clone(),
            inverted_index_matches: block_meta_index.inverted_index_matches.clone(),
            virtual_block_meta: block_meta_index.virtual_block_meta.clone(),
            filters_all_true: false,
            prewhere_all_true: block_meta_index.prewhere_all_true,
            runtime_inlist_proven: block_meta_index.runtime_inlist_proven.clone(),
        }
    }

    fn apply_to_block_meta_index(self, mut block_meta_index: BlockMetaIndex) -> BlockMetaIndex {
        block_meta_index.range = self.range;
        block_meta_index.inverted_index_matches = self.inverted_index_matches;
        block_meta_index.virtual_block_meta = self.virtual_block_meta;
        block_meta_index
    }
}

/// What the statistics of a block show of the pushed-down filters and the prewhere filter.
struct BlockRange {
    filters: RangeResult,
    prewhere_all_true: bool,
}

fn evaluate_range(
    pruning_ctx: &PruningContext,
    input: &RangeIndexInput,
    block_meta: &BlockMeta,
) -> BlockRange {
    let metas = block_meta.column_metas();
    let filters = pruning_ctx.range_pruner.evaluate(input, Some(&metas));
    let prewhere_all_true = pruning_ctx
        .prewhere_all_true
        .as_ref()
        .is_some_and(|prewhere| prewhere.evaluate(filters, input, Some(&metas)));
    BlockRange {
        filters,
        prewhere_all_true,
    }
}
