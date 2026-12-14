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

use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Instant;
use std::vec;

use databend_common_base::runtime::GlobalIORuntime;
use databend_common_base::runtime::Runtime;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::plan::RetainedBlockMeta;
use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockThresholds;
use databend_common_expression::Scalar;
use databend_common_metrics::storage::*;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::ClusterKeyInfo;
use databend_storages_common_table_meta::meta::CompactSegmentInfo;
use databend_storages_common_table_meta::meta::SegmentStatistics;
use databend_storages_common_table_meta::meta::Statistics;
use databend_storages_common_table_meta::meta::VirtualSegmentSchema;
use log::info;
use opendal::Operator;
use tokio::sync::Semaphore;

use crate::TableContext;
use crate::io::SegmentsIO;
use crate::io::TableFileOwner;
use crate::io::VirtualColumnLayoutPlanner;
use crate::io::VirtualColumnLayoutPolicy;
use crate::io::read::read_segment_stats;
use crate::operations::CompactOptions;
use crate::operations::TtlDrop;
use crate::operations::acquire_task_permit;
use crate::operations::common::BlockMetaIndex;
use crate::operations::mutation::BlockIndex;
use crate::operations::mutation::CompactBlockPartInfo;
use crate::operations::mutation::CompactExtraInfo;
use crate::operations::mutation::CompactLazyPartInfo;
use crate::operations::mutation::CompactTaskInfo;
use crate::operations::mutation::DeletedSegmentInfo;
use crate::operations::mutation::SegmentIndex;
use crate::statistics::ColumnDefaults;
use crate::statistics::partition_values;
use crate::statistics::reducers::merge_statistics_mut;
use crate::statistics::same_partition;
use crate::statistics::sort_by_cluster_stats;

type CompactTask = (usize, Vec<RetainedBlockMeta>, Option<VirtualColumnLayout>);

#[derive(Clone)]
pub struct BlockCompactMutator {
    pub ctx: Arc<dyn TableContext>,
    pub operator: Operator,

    pub thresholds: BlockThresholds,
    pub compact_params: CompactOptions,
    pub cluster_key_info: Option<ClusterKeyInfo>,
    pub partition_key_count: usize,
    pub partition_key_id: Option<u32>,
    pub virtual_column_layout_policy: VirtualColumnLayoutPolicy,
    /// Named in the error of a missing segment file.
    file_owner: Arc<TableFileOwner>,
    pub ttl: Option<Arc<TtlDrop>>,
}

impl BlockCompactMutator {
    pub fn new(
        ctx: Arc<dyn TableContext>,
        thresholds: BlockThresholds,
        compact_params: CompactOptions,
        operator: Operator,
        cluster_key_info: Option<ClusterKeyInfo>,
        file_owner: Arc<TableFileOwner>,
    ) -> Self {
        Self {
            ctx,
            operator,
            thresholds,
            compact_params,
            cluster_key_info,
            partition_key_count: 0,
            partition_key_id: None,
            virtual_column_layout_policy: Default::default(),
            file_owner,
            ttl: None,
        }
    }

    #[async_backtrace::framed]
    pub async fn target_select(&mut self) -> Result<Partitions> {
        let start = Instant::now();
        let snapshot = self.compact_params.base_snapshot.clone();
        let segment_locations = &snapshot.segments;
        let number_segments = segment_locations.len();

        let settings = self.ctx.get_settings();
        let compact_max_block_selection = settings.get_compact_max_block_selection()? as usize;
        let max_threads = settings.get_max_threads()? as usize;

        let num_segment_limit = self
            .compact_params
            .num_segment_limit
            .unwrap_or(number_segments);
        let num_block_limit = self
            .compact_params
            .num_block_limit
            .unwrap_or(compact_max_block_selection);

        info!(
            "[BLOCK-COMPACT] Compaction limits configured - segments: {}, blocks: {}",
            num_segment_limit, num_block_limit
        );

        // Status.
        self.ctx
            .set_status_info("[BLOCK-COMPACT] Building compact tasks");

        let schema = Arc::new(self.compact_params.base_snapshot.schema.clone());
        let segments_io =
            SegmentsIO::create(self.ctx.clone(), self.operator.clone(), schema.clone());
        let column_defaults = Arc::new(ColumnDefaults::new(self.ctx.clone(), schema));
        let mut checker = SegmentCompactChecker::new(self.thresholds);
        checker.cluster_key_id = self
            .cluster_key_info
            .as_ref()
            .map(ClusterKeyInfo::cluster_key_id);
        checker.partition_key_count = self.partition_key_count;
        checker.partition_key_id = self.partition_key_id;

        let mut segment_idx = 0;
        let mut is_end = false;
        let mut stop_after_next = false;
        let mut lazy_parts = Vec::new();
        let chunk_size = max_threads * 4;
        for chunk in segment_locations.chunks(chunk_size) {
            // Read the segments information in parallel.
            let mut segment_infos = segments_io
                .read_segments::<Arc<CompactSegmentInfo>>(chunk, CachePolicy::READ_ONLY)
                .await?
                .into_iter()
                .map(|sg| {
                    sg.map_err(|err| self.file_owner.missing_file_error("Segment file", err))
                        .map(|v| {
                            let idx = segment_idx;
                            segment_idx += 1;
                            (idx, v)
                        })
                })
                .collect::<Result<Vec<_>>>()?;

            if let Some(cluster_key_info) = self.cluster_key_info.as_ref() {
                let default_cluster_key = cluster_key_info.cluster_key_id();
                // sort descending.
                segment_infos.sort_by(|a, b| {
                    sort_by_cluster_stats(
                        b.1.summary.cluster_stats.as_ref(),
                        a.1.summary.cluster_stats.as_ref(),
                        default_cluster_key,
                    )
                });
            }

            // Check the segment to be compacted.
            // Size of compacted segment should be in range R == [threshold, 2 * threshold]
            for (segment_idx, compact_segment) in segment_infos.into_iter() {
                if let Some(ttl) = &self.ttl
                    && ttl.segment_expiry_candidate(&compact_segment.summary)
                    && let Some(summary) =
                        ttl.verify_expired_segment(&compact_segment, &column_defaults)?
                {
                    checker.add_dropped(&summary);
                    lazy_parts.push(CompactLazyPartInfo {
                        segment_indices: vec![segment_idx],
                        compact_segments: vec![],
                        deleted_segment: Some(DeletedSegmentInfo {
                            index: segment_idx,
                            summary,
                        }),
                    });
                } else {
                    let segments_vec = checker.add(segment_idx, compact_segment);
                    for segments in segments_vec {
                        checker.generate_part(segments, &mut lazy_parts);
                    }
                }

                if stop_after_next {
                    is_end = true;
                    break;
                }

                match checker.is_limit_reached(num_segment_limit, num_block_limit) {
                    CompactLimitState::Continue => {}
                    CompactLimitState::ReachedBlockLimit => {
                        // When the block limit is reached, we allow one more iteration
                        // to include the next segment, compacted or dropped.
                        // This "+1" behavior ensures that previously un-compacted segments
                        // near the boundary are not skipped due to strict block counting.
                        stop_after_next = true;
                    }
                    CompactLimitState::ReachedSegmentLimit => {
                        is_end = true;
                        break;
                    }
                }
            }

            // Status.
            {
                let status = format!(
                    "[BLOCK-COMPACT] Processed segment files: {}/{}, elapsed: {:?}",
                    segment_idx,
                    number_segments,
                    start.elapsed()
                );
                self.ctx.set_status_info(&status);
            }

            if is_end || segment_idx >= num_segment_limit {
                break;
            }
        }

        // finalize the compaction.
        checker.finalize(&mut lazy_parts);

        // Status.
        let elapsed_time = start.elapsed();
        self.ctx.set_status_info(&format!(
            "[BLOCK-COMPACT] Built lazy compact parts: {}, segments to compact or drop: {}, elapsed: {:?}",
            lazy_parts.len(),
            checker.compacted_segment_cnt,
            elapsed_time
        ));
        metrics_inc_compact_block_build_lazy_part_milliseconds(elapsed_time.as_millis() as u64);

        let cluster = self.ctx.get_cluster();
        let partitions =
            if cluster.is_empty() || lazy_parts.len() < cluster.nodes.len() * max_threads {
                Partitions::create(
                    PartitionsShuffleKind::Mod,
                    BlockCompactMutator::build_compact_tasks(
                        self.ctx.clone(),
                        self.operator.clone(),
                        self.cluster_key_info.clone(),
                        self.partition_key_count,
                        self.partition_key_id,
                        self.thresholds,
                        self.virtual_column_layout_policy,
                        lazy_parts,
                        column_defaults,
                        self.ttl.clone(),
                    )
                    .await?,
                )
            } else {
                Partitions::create(
                    PartitionsShuffleKind::Mod,
                    lazy_parts
                        .into_iter()
                        .map(|part| -> PartInfoPtr { Arc::new(Box::new(part)) })
                        .collect(),
                )
            };
        Ok(partitions)
    }

    #[async_backtrace::framed]
    #[allow(clippy::too_many_arguments)]
    pub async fn build_compact_tasks(
        ctx: Arc<dyn TableContext>,
        dal: Operator,
        cluster_key_info: Option<ClusterKeyInfo>,
        partition_key_count: usize,
        partition_key_id: Option<u32>,
        thresholds: BlockThresholds,
        virtual_column_layout_policy: VirtualColumnLayoutPolicy,
        lazy_parts: Vec<CompactLazyPartInfo>,
        column_defaults: Arc<ColumnDefaults>,
        ttl: Option<Arc<TtlDrop>>,
    ) -> Result<Vec<PartInfoPtr>> {
        let start = Instant::now();

        let mut deleted_segments: Vec<PartInfoPtr> = Vec::new();
        let mut groups = Vec::with_capacity(lazy_parts.len());
        for part in lazy_parts {
            match part.deleted_segment {
                Some(segment) => deleted_segments.push(Arc::new(Box::new(
                    CompactBlockPartInfo::DeletedSegment(segment),
                ))),
                None => groups.push((part.segment_indices, part.compact_segments)),
            }
        }

        let max_threads = ctx.get_settings().get_max_threads()? as usize;
        let max_concurrency = std::cmp::max(max_threads * 2, 10);
        let semaphore = Arc::new(Semaphore::new(max_concurrency));
        let cache_policy = ctx.cache_policy();
        let total_segments: usize = groups.iter().map(|(_, segments)| segments.len()).sum();
        let decode_runtime = (total_segments > 1)
            .then(|| {
                Runtime::with_worker_threads(
                    max_threads.max(1).min(total_segments),
                    Some("compact-block-meta".to_owned()),
                )
                .map(Arc::new)
            })
            .transpose()?;

        let total_parts = groups.len();
        let mut remain = total_parts % max_threads;
        let batch_size = total_parts / max_threads;
        let mut works = Vec::with_capacity(max_threads);
        let mut lazy_parts = groups.into_iter();
        let mut remaining_parts = total_parts;
        while remaining_parts > 0 {
            let gap_size = std::cmp::min(1, remain);
            let current_batch_size = batch_size + gap_size;
            remain -= gap_size;
            remaining_parts -= current_batch_size;

            let semaphore = semaphore.clone();
            let decode_runtime = decode_runtime.clone();
            let dal = dal.clone();

            let cluster_key_info = cluster_key_info.clone();
            let column_defaults = column_defaults.clone();
            let ttl = ttl.clone();
            let batch = lazy_parts
                .by_ref()
                .take(current_batch_size)
                .collect::<Vec<_>>();
            works.push(async move {
                let mut res = vec![];
                for (segment_indices, compact_segments) in batch {
                    let mut builder = CompactTaskBuilder::new(
                        dal.clone(),
                        cache_policy,
                        cluster_key_info.clone(),
                        partition_key_count,
                        partition_key_id,
                        thresholds,
                        virtual_column_layout_policy,
                        column_defaults.clone(),
                        ttl.clone(),
                    );
                    let parts = builder
                        .build_tasks(
                            segment_indices,
                            compact_segments,
                            semaphore.clone(),
                            decode_runtime.clone(),
                        )
                        .await?;
                    res.extend(parts);
                }
                Ok::<_, ErrorCode>(res)
            });
        }

        match futures::future::try_join_all(works).await {
            Err(e) => Err(ErrorCode::StorageOther(format!(
                "[BLOCK-COMPACT] Failed to build compact tasks: {}",
                e
            ))),
            Ok(res) => {
                let mut parts = res.into_iter().flatten().collect::<Vec<_>>();
                parts.extend(deleted_segments);
                // Status.
                {
                    let elapsed_time = start.elapsed();
                    ctx.set_status_info(&format!(
                        "[BLOCK-COMPACT] Built compact parts: {}, elapsed: {:?}",
                        parts.len(),
                        elapsed_time,
                    ));
                    metrics_inc_compact_block_build_task_milliseconds(
                        elapsed_time.as_millis() as u64
                    );
                }
                Ok(parts)
            }
        }
    }
}

// CompactLimitState indicates the current compaction progress state.
pub enum CompactLimitState {
    /// Continue collecting more segments and blocks.
    Continue,
    /// Hit the block threshold — take one more segment before stopping.
    ReachedBlockLimit,
    /// Hit the segment threshold — stop immediately.
    ReachedSegmentLimit,
}

pub struct SegmentCompactChecker {
    thresholds: BlockThresholds,
    cluster_key_id: Option<u32>,
    partition_key_count: usize,
    partition_key_id: Option<u32>,
    segments: Vec<(SegmentIndex, Arc<CompactSegmentInfo>)>,
    total_block_count: u64,

    compacted_segment_cnt: usize,
    selected_block_cost: u64,
}

impl SegmentCompactChecker {
    pub fn new(thresholds: BlockThresholds) -> Self {
        Self {
            segments: vec![],
            total_block_count: 0,
            thresholds,
            cluster_key_id: None,
            partition_key_count: 0,
            partition_key_id: None,
            compacted_segment_cnt: 0,
            selected_block_cost: 0,
        }
    }

    fn check_not_need_compact(&self, summary: &Statistics) -> bool {
        if summary.block_count == 1 {
            return true;
        }

        let avg_rows = (summary.row_count / summary.block_count) as usize;
        let avg_uncompressed = (summary.uncompressed_byte_size / summary.block_count) as usize;
        let avg_compressed = (summary.compressed_byte_size / summary.block_count) as usize;

        summary.perfect_block_count == summary.block_count
            && self
                .thresholds
                .check_perfect_block(avg_rows, avg_uncompressed, avg_compressed)
    }

    fn imperfect_blocks(segments: &[(SegmentIndex, Arc<CompactSegmentInfo>)]) -> u64 {
        segments
            .iter()
            .map(|(_, info)| info.summary.block_count - info.summary.perfect_block_count)
            .sum()
    }

    pub fn add(
        &mut self,
        idx: SegmentIndex,
        segment: Arc<CompactSegmentInfo>,
    ) -> Vec<Vec<(SegmentIndex, Arc<CompactSegmentInfo>)>> {
        let block_per_segment = self.thresholds.block_per_segment as u64;

        let mut output = Vec::new();
        if let Some((_, previous)) = self.segments.last()
            && !same_partition(
                previous.summary.partition_stats.as_ref(),
                segment.summary.partition_stats.as_ref(),
                self.partition_key_count,
                self.partition_key_id,
            )
        {
            output.push(std::mem::take(&mut self.segments));
            self.total_block_count = 0;
        }

        self.total_block_count += segment.summary.block_count;
        self.segments.push((idx, segment));

        if self.total_block_count < block_per_segment {
            return output;
        }

        let mut threshold_output = if self.total_block_count >= 2 * block_per_segment {
            let trivial = vec![self.segments.pop().unwrap()];
            if self.segments.is_empty() {
                vec![trivial]
            } else {
                vec![std::mem::take(&mut self.segments), trivial]
            }
        } else {
            vec![std::mem::take(&mut self.segments)]
        };

        self.total_block_count = 0;
        output.append(&mut threshold_output);
        output
    }

    pub fn generate_part(
        &mut self,
        segments: Vec<(SegmentIndex, Arc<CompactSegmentInfo>)>,
        parts: &mut Vec<CompactLazyPartInfo>,
    ) {
        if segments.is_empty()
            || (segments.len() == 1 && self.check_not_need_compact(&segments[0].1.summary))
        {
            return;
        }
        self.compacted_segment_cnt += segments.len();
        self.selected_block_cost += Self::imperfect_blocks(&segments);
        let (segment_indices, compact_segments) = segments.into_iter().unzip();
        parts.push(CompactLazyPartInfo {
            segment_indices,
            compact_segments,
            deleted_segment: None,
        });
    }

    fn add_dropped(&mut self, summary: &Statistics) {
        self.compacted_segment_cnt += 1;
        // A run of expired perfect segments must not bypass the block limit.
        self.selected_block_cost += (summary.block_count - summary.perfect_block_count).max(1);
    }

    pub fn finalize(&mut self, parts: &mut Vec<CompactLazyPartInfo>) {
        let final_segments = std::mem::take(&mut self.segments);
        self.generate_part(final_segments, parts);
    }

    /// Check if compaction limit is reached.
    pub fn is_limit_reached(
        &self,
        num_segment_limit: usize,
        num_block_limit: usize,
    ) -> CompactLimitState {
        // Stop immediately if the number of compacted segments reaches limit
        if self.compacted_segment_cnt + self.segments.len() >= num_segment_limit {
            return CompactLimitState::ReachedSegmentLimit;
        }

        let cost = self.selected_block_cost + Self::imperfect_blocks(&self.segments);
        if cost >= num_block_limit as u64 {
            CompactLimitState::ReachedBlockLimit
        } else {
            CompactLimitState::Continue
        }
    }
}

struct CompactTaskBuilder {
    dal: Operator,
    // How the segment statistics are read: the policy of the compaction.
    cache_policy: CachePolicy,
    cluster_key_info: Option<ClusterKeyInfo>,
    partition_key_count: usize,
    partition_key_id: Option<u32>,
    thresholds: BlockThresholds,
    virtual_column_layout_policy: VirtualColumnLayoutPolicy,

    blocks: Vec<RetainedBlockMeta>,
    total_rows: usize,
    total_size: usize,
    total_compressed: usize,
    virtual_schemas: Vec<Option<Arc<VirtualSegmentSchema>>>,
    column_defaults: Arc<ColumnDefaults>,
    ttl: Option<Arc<TtlDrop>>,
}

enum TailMergeSource {
    None,
    UnchangedBlock(RetainedBlockMeta),
    CompactTask,
}

impl CompactTaskBuilder {
    #[allow(clippy::too_many_arguments)]
    fn new(
        dal: Operator,
        cache_policy: CachePolicy,
        cluster_key_info: Option<ClusterKeyInfo>,
        partition_key_count: usize,
        partition_key_id: Option<u32>,
        thresholds: BlockThresholds,
        virtual_column_layout_policy: VirtualColumnLayoutPolicy,
        column_defaults: Arc<ColumnDefaults>,
        ttl: Option<Arc<TtlDrop>>,
    ) -> Self {
        Self {
            dal,
            cache_policy,
            cluster_key_info,
            partition_key_count,
            partition_key_id,
            thresholds,
            virtual_column_layout_policy,
            blocks: vec![],
            total_rows: 0,
            total_size: 0,
            total_compressed: 0,
            virtual_schemas: Vec::new(),
            column_defaults,
            ttl,
        }
    }

    fn is_empty(&self) -> bool {
        self.blocks.is_empty()
    }

    fn take_blocks(&mut self) -> Vec<RetainedBlockMeta> {
        self.total_rows = 0;
        self.total_size = 0;
        self.total_compressed = 0;
        std::mem::take(&mut self.blocks)
    }

    fn add(&mut self, block: &RetainedBlockMeta) -> (bool, bool) {
        let block_meta = &block.block_meta;
        let total_rows = self.total_rows + block_meta.row_count as usize;
        let total_size = self.total_size + block_meta.block_size as usize;
        let total_compressed = self.total_compressed + block_meta.file_size as usize;
        if !self.check_large_enough(total_rows, total_size, total_compressed) {
            // blocks < N
            self.blocks.push(block.clone());
            self.total_rows = total_rows;
            self.total_size = total_size;
            self.total_compressed = total_compressed;
            (false, false)
        } else if self.check_for_compact(total_rows, total_size, total_compressed) {
            // N <= blocks < 2N
            self.blocks.push(block.clone());
            (false, true)
        } else {
            // blocks >= 2N
            (true, !self.is_empty())
        }
    }

    fn check_large_enough(
        &self,
        total_rows: usize,
        total_size: usize,
        total_compressed: usize,
    ) -> bool {
        self.thresholds.check_large_enough(total_rows, total_size)
            || total_compressed >= self.thresholds.min_compressed_per_block
    }

    fn check_for_compact(
        &self,
        total_rows: usize,
        total_size: usize,
        total_compressed: usize,
    ) -> bool {
        self.thresholds.check_for_compact(total_rows, total_size)
            && total_compressed < 2 * self.thresholds.min_compressed_per_block
    }

    fn build_task(
        &self,
        tasks: &mut VecDeque<CompactTask>,
        unchanged_blocks: &mut Vec<(BlockIndex, RetainedBlockMeta)>,
        block_idx: &mut BlockIndex,
        blocks: Vec<RetainedBlockMeta>,
    ) -> TailMergeSource {
        let index = *block_idx;
        *block_idx += 1;

        if blocks.len() == 1 {
            let block = blocks[0].clone();
            unchanged_blocks.push((index, block.clone()));
            TailMergeSource::UnchangedBlock(block)
        } else {
            let mut planner = VirtualColumnLayoutPlanner::create(self.virtual_column_layout_policy);
            let mut grouped = HashMap::<usize, Vec<&BlockMeta>>::new();
            for block in &blocks {
                grouped
                    .entry(block.virtual_schema_index)
                    .or_default()
                    .push(block.block_meta.as_ref());
            }
            for (schema_index, blocks) in grouped {
                planner.add_blocks(self.virtual_schemas[schema_index].as_deref(), blocks);
            }
            let layout = planner.build();
            tasks.push_back((index, blocks, layout));
            TailMergeSource::CompactTask
        }
    }

    fn can_start_compact(&self, block_meta: &BlockMeta) -> bool {
        let Some(cluster_key_info) = self.cluster_key_info.as_ref() else {
            return true;
        };
        match block_meta.cluster_stats.as_ref() {
            Some(stats) if stats.cluster_key_id == cluster_key_info.cluster_key_id() => {
                stats.level == 0
            }
            _ => true,
        }
    }

    fn flush_pending(
        &mut self,
        tasks: &mut VecDeque<CompactTask>,
        unchanged_blocks: &mut Vec<(BlockIndex, RetainedBlockMeta)>,
        block_idx: &mut BlockIndex,
    ) -> TailMergeSource {
        if self.is_empty() {
            TailMergeSource::None
        } else {
            let blocks = self.take_blocks();
            self.build_task(tasks, unchanged_blocks, block_idx, blocks)
        }
    }

    // Select the row_count >= min_rows_per_block or block_size >= max_bytes_per_block
    // as the perfect_block condition(N for short). Gets a set of segments, iterates
    // through the blocks, and finds the blocks >= N and blocks < 2N as a task.
    async fn build_tasks(
        &mut self,
        segment_indices: Vec<usize>,
        compact_segments: Vec<Arc<CompactSegmentInfo>>,
        semaphore: Arc<Semaphore>,
        decode_runtime: Option<Arc<Runtime>>,
    ) -> Result<Vec<PartInfoPtr>> {
        let mut block_idx = 0;
        // Tracks the last output that can be merged back with the final tail.
        let mut tail_merge_source = TailMergeSource::None;
        let mut unchanged_blocks = Vec::new();
        let mut removed_segment_summary = Statistics::default();

        // Fetch optional segment statistics files concurrently on GlobalIORuntime (pure IO),
        // then decode `block_metas()` and align statistics in parallel on `decode_runtime`.
        let runtime = GlobalIORuntime::instance();
        let segments: Vec<Arc<CompactSegmentInfo>> = compact_segments.into_iter().rev().collect();
        let mut stats_handlers = Vec::new();
        for (idx, segment) in segments.iter().enumerate() {
            if let Some(loc) = segment.summary.additional_stats_loc() {
                let permit = acquire_task_permit(semaphore.clone()).await?;
                let op = self.dal.clone();
                let cache_policy = self.cache_policy;
                stats_handlers.push(runtime.spawn(async move {
                    let _permit = permit;
                    let stats = read_segment_stats(op, loc, cache_policy).await?;
                    Ok::<_, ErrorCode>((idx, stats))
                }));
            }
        }
        let fetched_stats = futures::future::try_join_all(stats_handlers)
            .await
            .map_err(|e| {
                ErrorCode::StorageOther(format!(
                    "[BLOCK-COMPACT] Failed to read segment statistics: {}",
                    e
                ))
            })?;
        let mut stats_by_idx = vec![None; segments.len()];
        for res in fetched_stats {
            let (idx, stats) = res?;
            stats_by_idx[idx] = Some(stats);
        }

        let decoded = if let Some(rt) = decode_runtime {
            let mut decode_handlers = Vec::with_capacity(segments.len());
            for (segment, maybe_stats) in segments.into_iter().zip(stats_by_idx) {
                let permit = acquire_task_permit(semaphore.clone()).await?;
                decode_handlers.push(rt.spawn(async move {
                    let _permit = permit;
                    decode_segment_blocks(segment, maybe_stats)
                }));
            }
            futures::future::try_join_all(decode_handlers)
                .await
                .map_err(|e| {
                    ErrorCode::StorageOther(format!(
                        "[BLOCK-COMPACT] Failed to decode segment block metas: {}",
                        e
                    ))
                })?
                .into_iter()
                .collect::<Result<Vec<_>>>()?
        } else {
            segments
                .into_iter()
                .zip(stats_by_idx)
                .map(|(segment, maybe_stats)| decode_segment_blocks(segment, maybe_stats))
                .collect::<Result<Vec<_>>>()?
        };

        let mut blocks = Vec::new();
        for (segment, seg_blocks, hlls) in decoded {
            merge_statistics_mut(
                &mut removed_segment_summary,
                &self
                    .column_defaults
                    .segment_summary(&segment.summary, &seg_blocks),
                self.cluster_key_info.as_ref(),
            );

            let virtual_schema_index = self.virtual_schemas.len();
            self.virtual_schemas
                .push(segment.summary.virtual_segment_schema.clone().map(Arc::new));
            blocks.extend(seg_blocks.into_iter().enumerate().map(|(idx, block_meta)| {
                RetainedBlockMeta {
                    block_meta,
                    hll: hlls.as_ref().and_then(|v| v.block_hlls.get(idx)).cloned(),
                    top_n: hlls.as_ref().and_then(|v| v.block_top_ns.get(idx)).cloned(),
                    virtual_schema_index,
                }
            }));
        }
        let mut deleted_rows = 0;
        if let Some(ttl) = &self.ttl {
            blocks.retain(|block| {
                let expired = ttl.block_expired(&block.block_meta);
                if expired {
                    deleted_rows += block.block_meta.row_count;
                }
                !expired
            });
        }

        if let Some(cluster_key_info) = self.cluster_key_info.as_ref() {
            let default_cluster_key = cluster_key_info.cluster_key_id();
            // sort ascending.
            blocks.sort_by(|a, b| {
                sort_by_cluster_stats(
                    a.block_meta.cluster_stats.as_ref(),
                    b.block_meta.cluster_stats.as_ref(),
                    default_cluster_key,
                )
            });
        }

        let mut tasks = VecDeque::new();
        let mut previous_partition: Option<Vec<Scalar>> = None;
        let mut seen_block = false;
        for block in blocks.iter() {
            let block_meta = &block.block_meta;
            let current_partition = partition_values(
                block_meta.partition_stats.as_ref(),
                self.partition_key_count,
                self.partition_key_id,
            );
            if seen_block
                && self.partition_key_count != 0
                && (current_partition.is_none()
                    || previous_partition.as_deref() != current_partition)
            {
                self.flush_pending(&mut tasks, &mut unchanged_blocks, &mut block_idx);
                // The tail-merging optimization is local to one partition.
                tail_merge_source = TailMergeSource::None;
            }
            previous_partition = current_partition.map(<[Scalar]>::to_vec);
            seen_block = true;

            if self.is_empty() {
                if !self.can_start_compact(block_meta) {
                    // Reclustered blocks can be carried by an existing compact group,
                    // but they should not start one by themselves.
                    let blocks = vec![block.clone()];
                    tail_merge_source =
                        self.build_task(&mut tasks, &mut unchanged_blocks, &mut block_idx, blocks);
                    continue;
                }
            }

            let (unchanged, need_take) = self.add(block);
            if need_take {
                tail_merge_source =
                    self.flush_pending(&mut tasks, &mut unchanged_blocks, &mut block_idx);
            }
            if unchanged {
                let blocks = vec![block.clone()];
                tail_merge_source =
                    self.build_task(&mut tasks, &mut unchanged_blocks, &mut block_idx, blocks);
            }
        }

        if !self.is_empty() {
            let tail = self.take_blocks();
            let mut blocks = match tail_merge_source {
                TailMergeSource::None => Vec::new(),
                TailMergeSource::UnchangedBlock(block) => {
                    unchanged_blocks.pop();
                    vec![block]
                }
                TailMergeSource::CompactTask => {
                    tasks.pop_back().map_or_else(Vec::new, |(_, v, _)| v)
                }
            };

            let (total_rows, total_size, total_compressed) =
                blocks
                    .iter()
                    .chain(tail.iter())
                    .fold((0, 0, 0), |mut acc, x| {
                        acc.0 += x.block_meta.row_count as usize;
                        acc.1 += x.block_meta.block_size as usize;
                        acc.2 += x.block_meta.file_size as usize;
                        acc
                    });
            if self.check_for_compact(total_rows, total_size, total_compressed) {
                blocks.extend(tail);
                self.build_task(&mut tasks, &mut unchanged_blocks, &mut block_idx, blocks);
            } else {
                // blocks >= 2N
                if !blocks.is_empty() {
                    self.build_task(&mut tasks, &mut unchanged_blocks, &mut block_idx, blocks);
                }
                self.build_task(&mut tasks, &mut unchanged_blocks, &mut block_idx, tail);
            }
        }

        if tasks.is_empty() && deleted_rows == 0 {
            let target_segments =
                (unchanged_blocks.len() / self.thresholds.block_per_segment).max(1);
            if segment_indices.len() <= target_segments {
                // Neither a data rewrite nor metadata reduction.
                return Ok(Vec::new());
            }
        }

        let mut removed_segment_indexes = segment_indices;
        let segment_idx = removed_segment_indexes.pop().unwrap();
        let mut partitions: Vec<PartInfoPtr> = Vec::with_capacity(tasks.len() + 1);
        for (block_idx, blocks, virtual_column_layout) in tasks.into_iter() {
            let blocks = blocks.into_iter().map(|block| block.block_meta).collect();
            partitions.push(Arc::new(Box::new(CompactBlockPartInfo::CompactTaskInfo(
                CompactTaskInfo::create(
                    blocks,
                    BlockMetaIndex {
                        segment_idx,
                        block_idx,
                    },
                    virtual_column_layout,
                ),
            ))));
        }

        if unchanged_blocks.is_empty() {
            self.virtual_schemas.clear();
        }
        partitions.push(Arc::new(Box::new(CompactBlockPartInfo::CompactExtraInfo(
            CompactExtraInfo::create(
                segment_idx,
                unchanged_blocks,
                std::mem::take(&mut self.virtual_schemas),
                removed_segment_indexes,
                removed_segment_summary,
                deleted_rows,
            ),
        ))));
        Ok(partitions)
    }
}

type DecodedCompactSegment = (
    Arc<CompactSegmentInfo>,
    Vec<Arc<BlockMeta>>,
    Option<SegmentStatistics>,
);

fn decode_segment_blocks(
    segment: Arc<CompactSegmentInfo>,
    maybe_stats: Option<Arc<SegmentStatistics>>,
) -> Result<DecodedCompactSegment> {
    let seg_blocks = segment.block_metas()?;
    let hlls = match maybe_stats {
        Some(stats) => {
            let mut stats = Arc::unwrap_or_clone(stats);
            stats.align_to_blocks(seg_blocks.len())?;
            Some(stats)
        }
        None => None,
    };
    Ok((segment, seg_blocks, hlls))
}
