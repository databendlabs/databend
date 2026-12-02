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
use std::future::Future;
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Instant;

use databend_common_catalog::plan::block_id_in_segment;
use databend_common_exception::Result;
use databend_common_expression::BLOCK_NAME_COL_NAME;
use databend_common_metrics::storage::*;
use databend_storages_common_pruner::BlockMetaIndex;
use databend_storages_common_pruner::IndexMatches;
use databend_storages_common_pruner::ProjectedVirtualSegmentSchema;
use databend_storages_common_pruner::RangeIndexInput;
use databend_storages_common_pruner::RangeResult;
use databend_storages_common_pruner::VirtualBlockMetaIndex;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::column_oriented_segment::BlockReadInfo;
use log::debug;
use tokio::sync::OwnedSemaphorePermit;

use super::SegmentLocation;
use crate::io::GranulePruningReadContext;
use crate::io::granule_index::GRANULE_BLOOM_INDEX_NAME;
use crate::io::num_granules_of;
use crate::pruning::BloomIndexFile;
use crate::pruning::FusePruningStatistics;
use crate::pruning::PruningContext;
use crate::pruning::PruningCostKind;
use crate::pruning::RuntimeStatsPruner;
use crate::pruning::sparse_granule_index_pruner::SparsePrunePrefetch;

/// Upper bound of blocks whose sparse-mins file requests may be in flight
/// at once. The drain side finishes the oldest block while the fill side
/// starts a replacement, so a segment pays O(blocks / window) round trips
/// instead of one round trip per block.
const SPARSE_PRUNE_PREFETCH_BLOCKS: usize = 32;

pub struct BlockPruner {
    pub pruning_ctx: Arc<PruningContext>,
}

pub(crate) struct GranulePrunedBlock {
    pub(crate) block_meta_index: BlockMetaIndex,
    pub(crate) block_meta: Arc<BlockMeta>,
    pub(crate) granule_bloom_applied: bool,
}

#[derive(Default)]
struct RangeGranulePruneDiagnostics {
    blocks_after_internal: usize,
    blocks_after_range: usize,
    blocks_after_runtime: usize,
    blocks_after_granule: usize,
    block_range: std::time::Duration,
    runtime_stats: std::time::Duration,
    sparse_prefetch: std::time::Duration,
    granule_total: std::time::Duration,
    granule: GranulePruneDiagnostics,
}

#[derive(Default)]
struct GranulePruneDiagnostics {
    blocks: usize,
    granules_before: usize,
    granules_after: usize,
    sparse_blocks: usize,
    sparse_load: std::time::Duration,
    sparse_evaluate: std::time::Duration,
    sparse_unaccounted: std::time::Duration,
    marks_loads: usize,
    marks_load: std::time::Duration,
    bloom_prunes: usize,
    bloom_prune: std::time::Duration,
    other_index_prunes: usize,
    other_index_prune: std::time::Duration,
    /// Granules dropped after the granule stage because no inverted index hit fell inside them.
    inverted_granules_pruned: usize,
}

impl GranulePruneDiagnostics {
    fn add(&mut self, other: &Self) {
        self.inverted_granules_pruned += other.inverted_granules_pruned;
        self.blocks += other.blocks;
        self.granules_before += other.granules_before;
        self.granules_after += other.granules_after;
        self.sparse_blocks += other.sparse_blocks;
        self.sparse_load += other.sparse_load;
        self.sparse_evaluate += other.sparse_evaluate;
        self.sparse_unaccounted += other.sparse_unaccounted;
        self.marks_loads += other.marks_loads;
        self.marks_load += other.marks_load;
        self.bloom_prunes += other.bloom_prunes;
        self.bloom_prune += other.bloom_prune;
        self.other_index_prunes += other.other_index_prunes;
        self.other_index_prune += other.other_index_prune;
    }
}

fn duration_us(duration: std::time::Duration) -> u128 {
    duration.as_micros()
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
            || self.pruning_ctx.sparse_granule_index_pruner.is_some()
            || !self.pruning_ctx.granule_index_pruners.is_empty()
            || self.pruning_ctx.inverted_index_pruner.is_some()
            || self.pruning_ctx.spatial_index_pruner.is_some()
            || self.pruning_ctx.virtual_column_pruner.is_some()
        {
            // async pruning with bloom index, inverted index or virtual columns.
            self.block_pruning(
                segment_location,
                block_metas,
                block_meta_indexes,
                projected_virtual_schema,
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
            && self.pruning_ctx.sparse_granule_index_pruner.is_none()
            && self.pruning_ctx.granule_index_pruners.is_empty()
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
    ) -> Result<Vec<(BlockMetaIndex, Arc<BlockMeta>)>> {
        let pruning_stats = self.pruning_ctx.pruning_stats.clone();
        let pruning_cost = self.pruning_ctx.pruning_cost.clone();
        let pruning_semaphore = &self.pruning_ctx.pruning_semaphore;
        let limit_pruner = self.pruning_ctx.limit_pruner.clone();
        let pruning_ctx = self.pruning_ctx.clone();

        let blocks_after_internal = block_meta_indexes.len();
        let block_range_ns = AtomicU64::new(0);
        let runtime_stats_ns = AtomicU64::new(0);
        let blocks_after_range_count = AtomicUsize::new(0);
        let blocks_after_runtime_count = AtomicUsize::new(0);

        let mut block_meta_indexes = block_meta_indexes.into_iter();
        let pruning_tasks = std::iter::from_fn(|| {
            type BlockPruningFutureReturn =
                Pin<Box<dyn Future<Output = Result<BlockPruneResult>> + Send>>;
            type BlockPruningFuture =
                Box<dyn FnOnce(OwnedSemaphorePermit) -> BlockPruningFutureReturn + Send + 'static>;

            // Range pruning runs inline and only blocks that survive it yield
            // a task: pruned blocks contribute nothing downstream, so spawning
            // tasks for them would only pay permit/spawn/join overhead.
            loop {
                // check limit speculatively
                if limit_pruner.exceeded() || pruning_ctx.check_aborting().is_err() {
                    return None;
                }

                let (block_idx, block_meta) = block_meta_indexes.next()?;

                // Perf.
                {
                    metrics_inc_blocks_range_pruning_before(1);
                    metrics_inc_bytes_block_range_pruning_before(block_meta.block_size);

                    pruning_stats.set_blocks_range_pruning_before(1);
                }

                let mut prune_result =
                    BlockPruneResult::new(block_idx, block_meta.location.0.clone());
                let block_meta = block_meta.clone();
                let row_count = block_meta.row_count;
                let range_input = RangeIndexInput::from_block_meta(
                    block_meta.as_ref(),
                    projected_virtual_schema.as_deref(),
                    self.pruning_ctx.virtual_predicate_refs.as_deref(),
                );
                let range_start = Instant::now();
                let range = pruning_cost.measure(PruningCostKind::BlocksRange, || {
                    evaluate_range(&pruning_ctx, &range_input, &block_meta)
                });
                drop(range_input);
                block_range_ns
                    .fetch_add(range_start.elapsed().as_nanos() as u64, Ordering::Relaxed);
                prune_result.keep = range.filters != RangeResult::Drop;
                prune_result.filters_all_true = range.filters == RangeResult::KeepAll;
                prune_result.prewhere_all_true = range.prewhere_all_true;
                if !prune_result.keep {
                    continue;
                }

                // Perf.
                {
                    metrics_inc_blocks_range_pruning_after(1);
                    metrics_inc_bytes_block_range_pruning_after(block_meta.block_size);

                    pruning_stats.set_blocks_range_pruning_after(1);
                }
                blocks_after_range_count.fetch_add(1, Ordering::Relaxed);

                if let Some(pruner) = runtime_stats_pruner.as_ref() {
                    let runtime_start = Instant::now();
                    if pruner.should_prune(Some(&block_meta.col_stats), row_count as usize) {
                        prune_result.keep = false;
                    }
                    runtime_stats_ns
                        .fetch_add(runtime_start.elapsed().as_nanos() as u64, Ordering::Relaxed);
                    if !prune_result.keep {
                        continue;
                    }
                }
                blocks_after_runtime_count.fetch_add(1, Ordering::Relaxed);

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
                        )
                        .await
                    })
                });
                return Some(v);
            }
        });

        let start = Instant::now();

        let joint = self
            .pruning_ctx
            .run_tasks(pruning_semaphore.clone(), pruning_tasks)
            .await?;

        let mut result = Vec::with_capacity(joint.len());
        let block_num = block_metas.len();
        let mut granule_diagnostics = GranulePruneDiagnostics::default();
        let mut granule_total = std::time::Duration::ZERO;
        let mut block_index_total = std::time::Duration::ZERO;
        let mut granule_pruned_blocks = 0usize;
        for prune_result in joint {
            granule_diagnostics.add(&prune_result.granule_diagnostics);
            granule_total += prune_result.granule_elapsed;
            block_index_total += prune_result.block_index_elapsed;
            if !prune_result.keep
                && prune_result
                    .granule_ranges
                    .as_ref()
                    .is_some_and(Vec::is_empty)
            {
                granule_pruned_blocks += 1;
            }
            if prune_result.keep {
                let block = block_metas[prune_result.block_idx].clone();

                debug_assert_eq!(prune_result.block_location, block.location.0);

                result.push((
                    BlockMetaIndex {
                        segment_idx: segment_location.segment_idx,
                        block_idx: prune_result.block_idx,
                        range: prune_result.range,
                        granule_ranges: prune_result.granule_ranges.clone(),
                        page_size: block
                            .granule_index
                            .as_ref()
                            .map_or(block.row_count as usize, |index| {
                                index.granule_rows as usize
                            }),
                        block_id: block_id_in_segment(block_num, prune_result.block_idx),
                        block_location: prune_result.block_location.clone(),
                        segment_location: segment_location.location.0.clone(),
                        snapshot_location: segment_location.snapshot_loc.clone(),
                        inverted_index_matches: prune_result.inverted_index_matches,
                        vector_index_matches: None,
                        virtual_block_meta: prune_result.virtual_block_meta.clone(),
                        prewhere_all_true: prune_result.prewhere_all_true,
                    },
                    block,
                ))
            }
        }

        // Perf
        let elapsed_duration = start.elapsed();
        let elapsed = elapsed_duration.as_millis() as u64;
        {
            metrics_inc_pruning_milliseconds(elapsed);
        }
        debug!("[FUSE-PRUNER] block prune elapsed: {elapsed}");

        let block_range = std::time::Duration::from_nanos(block_range_ns.into_inner());
        let runtime_stats = std::time::Duration::from_nanos(runtime_stats_ns.into_inner());
        let blocks_after_range = blocks_after_range_count.into_inner();
        let blocks_after_runtime = blocks_after_runtime_count.into_inner();
        // Granule/block-index tasks run concurrently, so their summed wall
        // time may exceed the stage total; `unaccounted` saturates to zero.
        let accounted = block_range + runtime_stats + granule_total + block_index_total;
        let unaccounted = elapsed_duration.saturating_sub(accounted);
        debug!(
            "[FUSE-PRUNER-DIAG] stage=prune segment_idx={} total_us={} unaccounted_us={} blocks_total={} blocks_after_internal={} blocks_after_range={} blocks_after_runtime={} blocks_after_granule={} block_range_us={} runtime_stats_us={} sparse_prefetch_us=0 granule_total_us={} granule_blocks={} granules_before={} granules_after={} sparse_blocks={} sparse_load_us={} sparse_eval_us={} sparse_unaccounted_us={} marks_loads={} marks_load_us={} bloom_prunes={} bloom_prune_us={} other_index_prunes={} other_index_prune_us={} inverted_granules_pruned={} block_index_us={}",
            segment_location.segment_idx,
            duration_us(elapsed_duration),
            duration_us(unaccounted),
            block_num,
            blocks_after_internal,
            blocks_after_range,
            blocks_after_runtime,
            blocks_after_runtime.saturating_sub(granule_pruned_blocks),
            duration_us(block_range),
            duration_us(runtime_stats),
            duration_us(granule_total),
            granule_diagnostics.blocks,
            granule_diagnostics.granules_before,
            granule_diagnostics.granules_after,
            granule_diagnostics.sparse_blocks,
            duration_us(granule_diagnostics.sparse_load),
            duration_us(granule_diagnostics.sparse_evaluate),
            duration_us(granule_diagnostics.sparse_unaccounted),
            granule_diagnostics.marks_loads,
            duration_us(granule_diagnostics.marks_load),
            granule_diagnostics.bloom_prunes,
            duration_us(granule_diagnostics.bloom_prune),
            granule_diagnostics.other_index_prunes,
            duration_us(granule_diagnostics.other_index_prune),
            granule_diagnostics.inverted_granules_pruned,
            duration_us(block_index_total),
        );

        Ok(result)
    }

    /// Run range, runtime-statistics, and granule-index pruning synchronously.
    ///
    /// This entry point is used by the pruning pipeline so the CPU work and the
    /// blocking side of granule-index reads run on a pipeline executor thread.
    /// Actual OpenDAL reads are still dispatched by `OperatorRangeReader` to the
    /// global I/O runtime.
    pub(crate) fn range_and_granule_pruning(
        &self,
        segment_location: SegmentLocation,
        block_metas: Arc<Vec<Arc<BlockMeta>>>,
        runtime_stats_pruner: Option<Arc<RuntimeStatsPruner>>,
        projected_virtual_schema: Option<Arc<ProjectedVirtualSegmentSchema>>,
    ) -> Result<Vec<GranulePrunedBlock>> {
        let pruning_stats = self.pruning_ctx.pruning_stats.clone();
        let pruning_cost = self.pruning_ctx.pruning_cost.clone();
        let block_meta_indexes = self.internal_column_pruning(&block_metas);
        let block_num = block_metas.len();
        let start = Instant::now();
        let mut result = Vec::with_capacity(block_meta_indexes.len());
        let mut diagnostics = RangeGranulePruneDiagnostics {
            blocks_after_internal: block_meta_indexes.len(),
            ..Default::default()
        };
        let mut window: VecDeque<WindowedBlock> =
            VecDeque::with_capacity(SPARSE_PRUNE_PREFETCH_BLOCKS);

        for (block_idx, block_meta) in block_meta_indexes {
            metrics_inc_blocks_range_pruning_before(1);
            metrics_inc_bytes_block_range_pruning_before(block_meta.block_size);
            pruning_stats.set_blocks_range_pruning_before(1);

            let row_count = block_meta.row_count;
            let range_input = RangeIndexInput::from_block_meta(
                block_meta.as_ref(),
                projected_virtual_schema.as_deref(),
                self.pruning_ctx.virtual_predicate_refs.as_deref(),
            );
            let range_start = Instant::now();
            let range = pruning_cost.measure(PruningCostKind::BlocksRange, || {
                evaluate_range(&self.pruning_ctx, &range_input, &block_meta)
            });
            drop(range_input);
            diagnostics.block_range += range_start.elapsed();
            if range.filters == RangeResult::Drop {
                continue;
            }
            diagnostics.blocks_after_range += 1;

            metrics_inc_blocks_range_pruning_after(1);
            metrics_inc_bytes_block_range_pruning_after(block_meta.block_size);
            pruning_stats.set_blocks_range_pruning_after(1);

            if let Some(pruner) = runtime_stats_pruner.as_ref() {
                let runtime_start = Instant::now();
                let should_prune =
                    pruner.should_prune(Some(&block_meta.col_stats), row_count as usize);
                diagnostics.runtime_stats += runtime_start.elapsed();
                if should_prune {
                    continue;
                }
            }
            diagnostics.blocks_after_runtime += 1;

            // Fill the prefetch window: the mins file requests of up to
            // `SPARSE_PRUNE_PREFETCH_BLOCKS` blocks stay in flight while the
            // oldest block is finished below.
            let sparse_prefetch = Instant::now();
            let pending = Self::prefetch_sparse_mins(&self.pruning_ctx, &block_meta);
            diagnostics.sparse_prefetch += sparse_prefetch.elapsed();
            window.push_back(WindowedBlock {
                block_idx,
                block_meta,
                pending,
                prewhere_all_true: range.prewhere_all_true,
            });

            if window.len() >= SPARSE_PRUNE_PREFETCH_BLOCKS {
                let entry = window.pop_front().expect("window checked non-empty");
                self.prune_windowed_block(
                    entry,
                    &segment_location,
                    block_num,
                    &mut diagnostics,
                    &mut result,
                );
            }
        }

        while let Some(entry) = window.pop_front() {
            self.prune_windowed_block(
                entry,
                &segment_location,
                block_num,
                &mut diagnostics,
                &mut result,
            );
        }

        let elapsed_duration = start.elapsed();
        let elapsed = elapsed_duration.as_millis() as u64;
        metrics_inc_pruning_milliseconds(elapsed);
        debug!("[FUSE-PRUNER] range and granule prune elapsed: {elapsed}");
        let accounted = diagnostics.block_range
            + diagnostics.runtime_stats
            + diagnostics.sparse_prefetch
            + diagnostics.granule_total;
        let unaccounted = elapsed_duration.saturating_sub(accounted);
        debug!(
            "[FUSE-PRUNER-DIAG] stage=prune segment_idx={} total_us={} unaccounted_us={} blocks_total={} blocks_after_internal={} blocks_after_range={} blocks_after_runtime={} blocks_after_granule={} block_range_us={} runtime_stats_us={} sparse_prefetch_us={} granule_total_us={} granule_blocks={} granules_before={} granules_after={} sparse_blocks={} sparse_load_us={} sparse_eval_us={} sparse_unaccounted_us={} marks_loads={} marks_load_us={} bloom_prunes={} bloom_prune_us={} other_index_prunes={} other_index_prune_us={}",
            segment_location.segment_idx,
            duration_us(elapsed_duration),
            duration_us(unaccounted),
            block_num,
            diagnostics.blocks_after_internal,
            diagnostics.blocks_after_range,
            diagnostics.blocks_after_runtime,
            diagnostics.blocks_after_granule,
            duration_us(diagnostics.block_range),
            duration_us(diagnostics.runtime_stats),
            duration_us(diagnostics.sparse_prefetch),
            duration_us(diagnostics.granule_total),
            diagnostics.granule.blocks,
            diagnostics.granule.granules_before,
            diagnostics.granule.granules_after,
            diagnostics.granule.sparse_blocks,
            duration_us(diagnostics.granule.sparse_load),
            duration_us(diagnostics.granule.sparse_evaluate),
            duration_us(diagnostics.granule.sparse_unaccounted),
            diagnostics.granule.marks_loads,
            duration_us(diagnostics.granule.marks_load),
            diagnostics.granule.bloom_prunes,
            duration_us(diagnostics.granule.bloom_prune),
            diagnostics.granule.other_index_prunes,
            duration_us(diagnostics.granule.other_index_prune),
        );
        Ok(result)
    }

    /// Drain the oldest block of the prefetch window: await its sparse mins,
    /// run the remaining granule indexes and collect the surviving block.
    fn prune_windowed_block(
        &self,
        WindowedBlock {
            block_idx,
            block_meta,
            pending,
            prewhere_all_true,
        }: WindowedBlock,
        segment_location: &SegmentLocation,
        block_num: usize,
        diagnostics: &mut RangeGranulePruneDiagnostics,
        result: &mut Vec<GranulePrunedBlock>,
    ) {
        let granule_start = Instant::now();
        let outcome = Self::prune_granules_with_mins(&self.pruning_ctx, &block_meta, pending, None);
        diagnostics.granule_total += granule_start.elapsed();
        diagnostics.granule.add(&outcome.diagnostics);
        if outcome.granule_ranges.as_ref().is_some_and(Vec::is_empty) {
            return;
        }
        diagnostics.blocks_after_granule += 1;

        result.push(GranulePrunedBlock {
            block_meta_index: BlockMetaIndex {
                segment_idx: segment_location.segment_idx,
                block_idx,
                range: None,
                granule_ranges: outcome.granule_ranges,
                page_size: block_meta
                    .granule_index
                    .as_ref()
                    .map_or(block_meta.row_count as usize, |index| {
                        index.granule_rows as usize
                    }),
                block_id: block_id_in_segment(block_num, block_idx),
                block_location: block_meta.location.0.clone(),
                segment_location: segment_location.location.0.clone(),
                snapshot_location: segment_location.snapshot_loc.clone(),
                inverted_index_matches: None,
                vector_index_matches: None,
                virtual_block_meta: None,
                prewhere_all_true,
            },
            block_meta,
            granule_bloom_applied: outcome.granule_bloom_applied,
        });
    }

    /// Apply the ordinary asynchronous block indexes after pipeline-local
    /// range and granule pruning.
    pub(crate) async fn async_block_index_pruning(
        &self,
        blocks: Vec<GranulePrunedBlock>,
        projected_virtual_schema: Option<Arc<ProjectedVirtualSegmentSchema>>,
    ) -> Result<Vec<(BlockMetaIndex, Arc<BlockMeta>)>> {
        let start = Instant::now();
        let pruning_semaphore = &self.pruning_ctx.pruning_semaphore;
        let pruning_ctx = self.pruning_ctx.clone();

        type PruningFutureReturn =
            Pin<Box<dyn Future<Output = Result<Option<(BlockMetaIndex, Arc<BlockMeta>)>>> + Send>>;
        type PruningFuture =
            Box<dyn FnOnce(OwnedSemaphorePermit) -> PruningFutureReturn + Send + 'static>;

        let tasks = blocks.into_iter().map(|block| {
            let projected_virtual_schema = projected_virtual_schema.clone();
            let pruning_ctx = pruning_ctx.clone();
            let task: PruningFuture = Box::new(move |permit| {
                Box::pin(async move {
                    let _permit = permit;
                    let mut prune_result =
                        BlockPruneResult::from_block_meta_index(&block.block_meta_index);
                    prune_result = Self::prune_after_granule_indexes(
                        prune_result,
                        &block.block_meta,
                        block.block_meta.row_count,
                        false,
                        block.granule_bloom_applied,
                        pruning_ctx,
                        projected_virtual_schema,
                    )
                    .await?;
                    Ok(prune_result.keep.then(|| {
                        (
                            prune_result.apply_to_block_meta_index(block.block_meta_index),
                            block.block_meta,
                        )
                    }))
                })
            });
            task
        });

        let result = self
            .pruning_ctx
            .run_tasks(pruning_semaphore.clone(), tasks)
            .await?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        let elapsed = start.elapsed().as_millis() as u64;
        metrics_inc_pruning_milliseconds(elapsed);
        debug!("[FUSE-PRUNER] async block index prune elapsed: {elapsed}");
        Ok(result)
    }

    async fn prune_after_range(
        pruning_ctx: Arc<PruningContext>,
        mut prune_result: BlockPruneResult,
        block_meta: Arc<BlockMeta>,
        row_count: u64,
        limit_before_bloom: bool,
        projected_virtual_schema: Option<Arc<ProjectedVirtualSegmentSchema>>,
    ) -> Result<BlockPruneResult> {
        if !prune_result.keep {
            return Ok(prune_result);
        }
        pruning_ctx.check_aborting()?;

        let granule_start = Instant::now();
        let outcome = Self::prune_granule_indexes(
            &pruning_ctx,
            &block_meta,
            prune_result.granule_ranges.take(),
        );
        prune_result.granule_elapsed = granule_start.elapsed();
        let granule_bloom_applied = outcome.granule_bloom_applied;
        prune_result.granule_diagnostics = outcome.diagnostics;
        prune_result.granule_ranges = outcome.granule_ranges;
        if prune_result
            .granule_ranges
            .as_ref()
            .is_some_and(Vec::is_empty)
        {
            prune_result.keep = false;
            return Ok(prune_result);
        }

        let block_index_start = Instant::now();
        let mut prune_result = Self::prune_after_granule_indexes(
            prune_result,
            &block_meta,
            row_count,
            limit_before_bloom,
            granule_bloom_applied,
            pruning_ctx,
            projected_virtual_schema,
        )
        .await?;
        prune_result.block_index_elapsed = block_index_start.elapsed();
        Ok(prune_result)
    }

    fn prune_granule_indexes(
        pruning_ctx: &PruningContext,
        block_meta: &BlockMeta,
        input_ranges: Option<Vec<Range<usize>>>,
    ) -> GranulePruneOutcome {
        let pending = Self::prefetch_sparse_mins(pruning_ctx, block_meta);
        Self::prune_granules_with_mins(pruning_ctx, block_meta, pending, input_ranges)
    }

    /// Prefetch the sparse-mins file of one block without waiting.
    /// `None` means sparse pruning does not apply (bypass) or prefetch failed
    /// (fail-open, mirrored on the old inline error handling).
    fn prefetch_sparse_mins(
        pruning_ctx: &PruningContext,
        block_meta: &BlockMeta,
    ) -> Option<SparsePrunePrefetch> {
        let pruner = pruning_ctx.sparse_granule_index_pruner.as_ref()?;
        let granule_index = block_meta.granule_index.as_ref()?;
        match pruner.prefetch_mins(block_meta, granule_index) {
            Ok(pending) => pending,
            Err(e) => {
                log::warn!(
                    "[FUSE-PRUNER] sparse granule mins prefetch failed for {}, preserving input ranges: {e}",
                    block_meta.location.0
                );
                None
            }
        }
    }

    fn prune_granules_with_mins(
        pruning_ctx: &PruningContext,
        block_meta: &BlockMeta,
        pending_sparse: Option<SparsePrunePrefetch>,
        input_ranges: Option<Vec<Range<usize>>>,
    ) -> GranulePruneOutcome {
        let sparse_pruner = pruning_ctx.sparse_granule_index_pruner.as_ref();
        let index_pruners = &pruning_ctx.granule_index_pruners;
        let has_granule_pipeline =
            sparse_pruner.is_some() || !index_pruners.is_empty() || input_ranges.is_some();
        let Some(granule_index) = block_meta
            .granule_index
            .as_ref()
            .filter(|_| has_granule_pipeline)
        else {
            return GranulePruneOutcome {
                granule_ranges: input_ranges,
                granule_bloom_applied: false,
                diagnostics: GranulePruneDiagnostics::default(),
            };
        };

        let num_granules = num_granules_of(
            block_meta.row_count as usize,
            granule_index.granule_rows as usize,
        );
        if num_granules == 0 {
            return GranulePruneOutcome {
                granule_ranges: input_ranges,
                granule_bloom_applied: false,
                diagnostics: GranulePruneDiagnostics::default(),
            };
        }

        #[allow(clippy::single_range_in_vec_init)]
        let mut survivors = input_ranges.unwrap_or_else(|| vec![0..num_granules]);
        let selected_granules = |ranges: &[Range<usize>]| {
            ranges
                .iter()
                .map(|range| range.end - range.start)
                .sum::<usize>()
        };
        let granules_before = selected_granules(&survivors);
        let mut diagnostics = GranulePruneDiagnostics {
            blocks: 1,
            granules_before,
            ..Default::default()
        };
        pruning_ctx
            .pruning_stats
            .add_granules_pruning_before(granules_before as u64);
        let pruning_cost = &pruning_ctx.pruning_cost;

        if let (Some(pruner), Some(pending)) = (sparse_pruner, pending_sparse) {
            diagnostics.sparse_blocks = 1;
            let sparse_prune = Instant::now();
            match pruning_cost.measure(PruningCostKind::BlocksRange, || {
                pruner.prune_with_mins(pending, &survivors)
            }) {
                Ok((ranges, profile)) => {
                    diagnostics.sparse_load += profile.load;
                    diagnostics.sparse_evaluate += profile.evaluate;
                    diagnostics.sparse_unaccounted += sparse_prune
                        .elapsed()
                        .saturating_sub(profile.load + profile.evaluate);
                    survivors = ranges;
                }
                Err(e) => {
                    diagnostics.sparse_unaccounted += sparse_prune.elapsed();
                    log::warn!(
                        "[FUSE-PRUNER] sparse granule pruning failed for {}, preserving input ranges: {e}",
                        block_meta.location.0
                    );
                }
            }
            if survivors.is_empty() {
                diagnostics.granules_after = 0;
                pruning_ctx.pruning_stats.add_granules_pruning_after(0);
                return GranulePruneOutcome {
                    granule_ranges: Some(survivors),
                    granule_bloom_applied: false,
                    diagnostics,
                };
            }
        }

        let mut granule_bloom_applied = false;
        if !index_pruners.is_empty() {
            let mark_names = index_pruners
                .iter()
                .flat_map(|pruner| pruner.required_marks())
                .collect::<Vec<_>>();
            diagnostics.marks_loads = 1;
            let marks_start = Instant::now();
            let read_ctx = match GranulePruningReadContext::load(
                &pruning_ctx.dal,
                &granule_index.offsets,
                &mark_names,
                num_granules,
                pruning_ctx.ctx.cache_policy(),
            ) {
                Ok(ctx) => {
                    diagnostics.marks_load += marks_start.elapsed();
                    ctx
                }
                Err(e) => {
                    diagnostics.marks_load += marks_start.elapsed();
                    log::warn!(
                        "[FUSE-PRUNER] granule marks load failed for {}, preserving input ranges: {e}",
                        block_meta.location.0
                    );
                    let granules_after = selected_granules(&survivors);
                    diagnostics.granules_after = granules_after;
                    pruning_ctx
                        .pruning_stats
                        .add_granules_pruning_after(granules_after as u64);
                    return GranulePruneOutcome {
                        granule_ranges: Some(survivors),
                        granule_bloom_applied: false,
                        diagnostics,
                    };
                }
            };

            for pruner in index_pruners {
                let prune_start = Instant::now();
                let is_bloom = pruner.name() == GRANULE_BLOOM_INDEX_NAME;
                let prune_result = pruning_cost.measure(PruningCostKind::BlocksRange, || {
                    pruner.prune_granules(block_meta, &survivors, &read_ctx)
                });
                let prune_elapsed = prune_start.elapsed();
                if is_bloom {
                    diagnostics.bloom_prunes += 1;
                    diagnostics.bloom_prune += prune_elapsed;
                } else {
                    diagnostics.other_index_prunes += 1;
                    diagnostics.other_index_prune += prune_elapsed;
                }
                match prune_result {
                    Ok(ranges) => {
                        granule_bloom_applied |= is_bloom;
                        survivors = ranges;
                    }
                    Err(e) => log::warn!(
                        "[FUSE-PRUNER] granule index {} failed for {}, preserving input ranges: {e}",
                        pruner.name(),
                        block_meta.location.0
                    ),
                }
                if survivors.is_empty() {
                    break;
                }
            }
        }

        let granules_after = selected_granules(&survivors);
        diagnostics.granules_after = granules_after;
        pruning_ctx
            .pruning_stats
            .add_granules_pruning_after(granules_after as u64);
        GranulePruneOutcome {
            granule_ranges: Some(survivors),
            granule_bloom_applied,
            diagnostics,
        }
    }

    async fn prune_after_granule_indexes(
        mut prune_result: BlockPruneResult,
        block_meta: &BlockMeta,
        row_count: u64,
        limit_before_bloom: bool,
        granule_bloom_applied: bool,
        pruning_ctx: Arc<PruningContext>,
        projected_virtual_schema: Option<Arc<ProjectedVirtualSegmentSchema>>,
    ) -> Result<BlockPruneResult> {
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
            if granule_bloom_applied {
                if !limit_before_bloom {
                    prune_result.keep = limit_pruner.within_limit(row_count);
                }
            } else if let Some(bloom_pruner) = bloom_pruner {
                metrics_inc_blocks_bloom_pruning_before(1);
                metrics_inc_bytes_block_bloom_pruning_before(block_meta.block_size);
                pruning_stats.set_blocks_bloom_pruning_before(1);

                let keep_by_bloom = filters_all_true || {
                    let index_files = BloomIndexFile::of_block(block_meta);
                    // The rebuild reads the block as a single data file.
                    let rebuild_from =
                        (!block_meta.is_split()).then(|| BlockReadInfo::from(block_meta));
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

                let matches = pruning_cost
                    .measure_async(
                        PruningCostKind::BlocksInverted,
                        inverted_index_pruner.should_keep(
                            &block_meta.location.0,
                            block_meta.inverted_index_metas.as_deref(),
                            row_count,
                        ),
                    )
                    .await?;

                match matches {
                    Some(matches) if inverted_index_pruner.match_required() => {
                        prune_result.apply_index_matches(block_meta, matches, &pruning_stats);
                    }
                    // The rows without a match may still be output: read them all.
                    Some(matches) => prune_result.inverted_index_matches = Some(matches),
                    None => prune_result.keep = false,
                }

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
                                spatial_index_pruner.should_prune(block_meta),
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

                if let Some(pruner) = runtime_stats_pruner.as_ref() {
                    if pruner.should_prune(Some(&block_meta.col_stats), row_count as usize) {
                        continue;
                    }
                }

                result.push((
                    BlockMetaIndex {
                        segment_idx: segment_location.segment_idx,
                        block_idx,
                        range: None,
                        granule_ranges: None,
                        page_size: block_meta
                            .granule_index
                            .as_ref()
                            .map_or(block_meta.row_count as usize, |index| {
                                index.granule_rows as usize
                            }),
                        block_id: block_id_in_segment(block_num, block_idx),
                        block_location: block_meta.as_ref().location.0.clone(),
                        segment_location: segment_location.location.0.clone(),
                        snapshot_location: segment_location.snapshot_loc.clone(),
                        inverted_index_matches: None,
                        vector_index_matches: None,
                        virtual_block_meta: None,
                        prewhere_all_true: range.prewhere_all_true,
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

struct GranulePruneOutcome {
    granule_ranges: Option<Vec<Range<usize>>>,
    granule_bloom_applied: bool,
    diagnostics: GranulePruneDiagnostics,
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
    // the surviving sparse-granule-index granule runs (maximally coalesced) for the cluster-key predicate
    granule_ranges: Option<Vec<Range<usize>>>,
    // the rows matched by the inverted index; narrowed to the surviving granules when the
    // filter of the query requires the match
    inverted_index_matches: Option<IndexMatches>,
    // the optional block meta of virtual columns
    virtual_block_meta: Option<VirtualBlockMetaIndex>,
    // wall time of the granule-index stage (sparse-mins prefetch + granule prune)
    granule_elapsed: std::time::Duration,
    // wall time of the ordinary block indexes (bloom/inverted/spatial/virtual)
    block_index_elapsed: std::time::Duration,
    // granule-index pruning diagnostics of this block
    granule_diagnostics: GranulePruneDiagnostics,
    // whether the statistics of the block show the pushed-down filters true for every row
    filters_all_true: bool,
    // see `BlockMetaIndex::prewhere_all_true`
    prewhere_all_true: bool,
}

impl BlockPruneResult {
    fn new(block_idx: usize, block_location: String) -> Self {
        Self {
            block_idx,
            block_location,
            keep: false,
            range: None,
            granule_ranges: None,
            inverted_index_matches: None,
            virtual_block_meta: None,
            granule_elapsed: std::time::Duration::ZERO,
            block_index_elapsed: std::time::Duration::ZERO,
            granule_diagnostics: GranulePruneDiagnostics::default(),
            filters_all_true: false,
            prewhere_all_true: false,
        }
    }

    fn from_block_meta_index(block_meta_index: &BlockMetaIndex) -> Self {
        Self {
            block_idx: block_meta_index.block_idx,
            block_location: block_meta_index.block_location.clone(),
            keep: true,
            range: block_meta_index.range.clone(),
            granule_ranges: block_meta_index.granule_ranges.clone(),
            inverted_index_matches: block_meta_index.inverted_index_matches.clone(),
            virtual_block_meta: block_meta_index.virtual_block_meta.clone(),
            granule_elapsed: std::time::Duration::ZERO,
            block_index_elapsed: std::time::Duration::ZERO,
            granule_diagnostics: GranulePruneDiagnostics::default(),
            filters_all_true: false,
            prewhere_all_true: block_meta_index.prewhere_all_true,
        }
    }

    /// Record inverted index hits and, when the block carries a granule index, keep only the
    /// surviving granules that hold a hit.
    ///
    /// Tantivy documents are appended in row order into a single segment, so a hit's `doc_id` is
    /// the block-relative row and `row / granule_rows` is its granule. The search already covered
    /// the whole block; this only narrows the byte ranges the block read has to fetch.
    ///
    /// The granules without a hit are not read, so this is only valid when the filter of the
    /// query rejects the rows the index did not match (`InvertedIndexPruner::match_required`).
    ///
    /// Keeps the matched rows that fall in the surviving granules, with their scores aligned,
    /// and narrows the granule ranges to the granules that still hold a match.
    fn apply_index_matches(
        &mut self,
        block_meta: &BlockMeta,
        matches: IndexMatches,
        pruning_stats: &FusePruningStatistics,
    ) {
        let granule_rows = match &block_meta.granule_index {
            Some(granule_index) if granule_index.granule_rows > 0 => {
                granule_index.granule_rows as usize
            }
            _ => {
                self.inverted_index_matches = Some(matches);
                return;
            }
        };
        let num_granules = num_granules_of(block_meta.row_count as usize, granule_rows);

        let mut survivors = vec![false; num_granules];
        let mut granules_before = 0;
        match &self.granule_ranges {
            Some(ranges) => {
                for range in ranges {
                    let end = range.end.min(num_granules);
                    if range.start < end {
                        survivors[range.start..end].fill(true);
                        granules_before += end - range.start;
                    }
                }
            }
            None => {
                survivors.fill(true);
                granules_before = num_granules;
            }
        }

        // Drop hits outside the surviving granules (or beyond the block) while keeping scores
        // aligned, and mark the granules that still hold a hit.
        let IndexMatches {
            rows,
            scores,
            rows_only,
        } = matches;
        let mut hit = vec![false; num_granules];
        let mut kept_rows = Vec::with_capacity(rows.len());
        let mut kept_scores = Vec::new();
        for (index, row) in rows.into_iter().enumerate() {
            let granule = row as usize / granule_rows;
            if granule >= num_granules || !survivors[granule] {
                continue;
            }
            hit[granule] = true;
            kept_rows.push(row);
            if let Some(scores) = &scores {
                kept_scores.push(scores[index]);
            }
        }

        let mut ranges: Vec<Range<usize>> = Vec::new();
        let mut granules_after = 0;
        for (granule, hit) in hit.iter().enumerate() {
            if !hit {
                continue;
            }
            granules_after += 1;
            match ranges.last_mut() {
                Some(last) if last.end == granule => last.end = granule + 1,
                _ => ranges.push(granule..granule + 1),
            }
        }

        let pruned = granules_before - granules_after;
        // The granule stage already reported this block's before/after counts when it produced
        // `granule_ranges`; only retract the extra narrowing so the two stay comparable.
        if self.granule_ranges.is_some() {
            pruning_stats.sub_granules_pruning_after(pruned as u64);
        } else {
            pruning_stats.add_granules_pruning_before(granules_before as u64);
            pruning_stats.add_granules_pruning_after(granules_after as u64);
        }
        self.granule_diagnostics.inverted_granules_pruned += pruned;
        self.keep = !ranges.is_empty();
        self.granule_ranges = Some(ranges);
        self.inverted_index_matches = Some(IndexMatches {
            rows: kept_rows,
            scores: if scores.is_some() {
                Some(kept_scores)
            } else {
                None
            },
            rows_only,
        });
    }

    fn apply_to_block_meta_index(self, mut block_meta_index: BlockMetaIndex) -> BlockMetaIndex {
        block_meta_index.range = self.range;
        block_meta_index.granule_ranges = self.granule_ranges;
        block_meta_index.inverted_index_matches = self.inverted_index_matches;
        block_meta_index.virtual_block_meta = self.virtual_block_meta;
        block_meta_index
    }
}

/// A block that passed range pruning, waiting in the sparse mins prefetch window.
struct WindowedBlock {
    block_idx: usize,
    block_meta: Arc<BlockMeta>,
    pending: Option<SparsePrunePrefetch>,
    /// See `BlockMetaIndex::prewhere_all_true`.
    prewhere_all_true: bool,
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

#[cfg(test)]
#[allow(clippy::single_range_in_vec_init)]
mod tests {
    use std::collections::HashMap;

    use databend_common_expression::types::F32;
    use databend_storages_common_table_meta::meta::Compression;
    use databend_storages_common_table_meta::meta::GranuleIndexFileLayout;
    use databend_storages_common_table_meta::meta::GranuleIndexLayout;

    use super::*;

    fn block_meta(row_count: u64, granule_rows: Option<u32>) -> BlockMeta {
        let mut meta = BlockMeta::new(
            row_count,
            0,
            0,
            HashMap::new(),
            HashMap::new(),
            None,
            ("block".to_string(), 0),
            None,
            0,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Compression::None,
            None,
        );
        meta.granule_index = granule_rows.map(|granule_rows| GranuleIndexLayout {
            granule_rows,
            mins: None,
            offsets: GranuleIndexFileLayout {
                location: ("offsets".to_string(), 0),
                size: 0,
                columns: HashMap::new(),
            },
        });
        meta
    }

    fn prune_result(granule_ranges: Option<Vec<Range<usize>>>) -> BlockPruneResult {
        let mut result = BlockPruneResult::new(0, "block".to_string());
        result.keep = true;
        result.granule_ranges = granule_ranges;
        result
    }

    fn matches(rows: Vec<u32>, scores: Option<Vec<F32>>) -> IndexMatches {
        IndexMatches {
            rows,
            scores,
            rows_only: true,
        }
    }

    #[test]
    fn test_matched_rows_without_granule_index_keep_block_unchanged() {
        let mut result = prune_result(None);
        let stats = FusePruningStatistics::default();
        result.apply_index_matches(&block_meta(1000, None), matches(vec![3, 999], None), &stats);
        assert!(result.keep);
        assert!(result.granule_ranges.is_none());
        assert_eq!(
            result.inverted_index_matches,
            Some(matches(vec![3, 999], None))
        );
    }

    #[test]
    fn test_matched_rows_select_coalesced_granules_of_whole_block() {
        // 10 granules of 100 rows; hits in granules 0, 1, 1, 5 and the partial last granule.
        let mut result = prune_result(None);
        let stats = FusePruningStatistics::default();
        result.apply_index_matches(
            &block_meta(950, Some(100)),
            matches(vec![0, 150, 199, 500, 949], None),
            &stats,
        );
        assert!(result.keep);
        assert_eq!(result.granule_ranges, Some(vec![0..2, 5..6, 9..10]));
        assert_eq!(
            result.inverted_index_matches,
            Some(matches(vec![0, 150, 199, 500, 949], None))
        );
        assert_eq!(result.granule_diagnostics.inverted_granules_pruned, 6);
        // No granule stage ran for this block, so both counters are reported here.
        assert_eq!(stats.get_granules_pruning_before(), 10);
        assert_eq!(stats.get_granules_pruning_after(), 4);
    }

    #[test]
    fn test_matched_rows_intersect_survivors_and_keep_scores_aligned() {
        let mut result = prune_result(Some(vec![2..5, 8..10]));
        // The granule stage already reported 10 -> 5 for this block.
        let stats = FusePruningStatistics::default();
        stats.add_granules_pruning_before(10);
        stats.add_granules_pruning_after(5);
        result.apply_index_matches(
            &block_meta(1000, Some(100)),
            matches(
                vec![50, 250, 450, 850],
                Some(vec![
                    F32::from(0.5),
                    F32::from(0.4),
                    F32::from(0.3),
                    F32::from(0.2),
                ]),
            ),
            &stats,
        );
        assert!(result.keep);
        assert_eq!(result.granule_ranges, Some(vec![2..3, 4..5, 8..9]));
        assert_eq!(
            result.inverted_index_matches,
            Some(matches(
                vec![250, 450, 850],
                Some(vec![F32::from(0.4), F32::from(0.3), F32::from(0.2)]),
            ))
        );
        assert_eq!(result.granule_diagnostics.inverted_granules_pruned, 2);
        assert_eq!(stats.get_granules_pruning_before(), 10);
        assert_eq!(stats.get_granules_pruning_after(), 3);
    }

    #[test]
    fn test_matched_rows_outside_survivors_drop_block() {
        let mut result = prune_result(Some(vec![0..2]));
        let stats = FusePruningStatistics::default();
        result.apply_index_matches(
            &block_meta(1000, Some(100)),
            matches(vec![500, 900], None),
            &stats,
        );
        assert!(!result.keep);
        assert_eq!(result.granule_ranges, Some(Vec::new()));
        assert_eq!(
            result.inverted_index_matches,
            Some(matches(Vec::new(), None))
        );
    }

    #[test]
    fn test_matched_rows_beyond_block_and_oversized_survivors_are_clamped() {
        let mut result = prune_result(Some(vec![9..20]));
        let stats = FusePruningStatistics::default();
        result.apply_index_matches(
            &block_meta(1000, Some(100)),
            matches(vec![999, 1000], None),
            &stats,
        );
        assert!(result.keep);
        assert_eq!(result.granule_ranges, Some(vec![9..10]));
        assert_eq!(
            result.inverted_index_matches,
            Some(matches(vec![999], None))
        );
    }
}
