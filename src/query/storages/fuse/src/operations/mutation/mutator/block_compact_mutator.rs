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
use std::sync::Arc;
use std::time::Instant;

use chrono::Utc;
use databend_common_base::runtime::GlobalIORuntime;
use databend_common_base::runtime::Runtime;
use databend_common_catalog::plan::PartInfo;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::plan::RetainedBlockMeta;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockSize;
use databend_common_expression::BlockThresholds;
use databend_common_expression::Scalar;
use databend_common_metrics::storage::*;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::BlockTopN;
use databend_storages_common_table_meta::meta::ClusterKeyInfo;
use databend_storages_common_table_meta::meta::CompactSegmentInfo;
use databend_storages_common_table_meta::meta::PartitionStatistics;
use databend_storages_common_table_meta::meta::RawBlockHLL;
use databend_storages_common_table_meta::meta::SegmentStatistics;
use databend_storages_common_table_meta::meta::Statistics;
use databend_storages_common_table_meta::meta::VirtualSegmentSchema;
use log::info;
use opendal::Operator;
use tokio::sync::Semaphore;

use super::compact_planner::PlanBlock;
use super::compact_planner::PlanSlot;
use super::compact_planner::UnitPlan;
use super::compact_planner::plan_unit;
use crate::TableContext;
use crate::io::SegmentsIO;
use crate::io::TableFileOwner;
use crate::io::VirtualColumnLayoutPlanner;
use crate::io::VirtualColumnLayoutPolicy;
use crate::io::read::read_segment_stats;
use crate::operations::CompactOptions;
use crate::operations::acquire_task_permit;
use crate::operations::common::BlockMetaIndex;
use crate::operations::mutation::CompactBlockPartInfo;
use crate::operations::mutation::CompactExtraInfo;
use crate::operations::mutation::CompactLazyPartInfo;
use crate::operations::mutation::CompactTaskInfo;
use crate::operations::mutation::SegmentIndex;
use crate::statistics::ColumnDefaults;
use crate::statistics::effective_cluster_level;
use crate::statistics::partition_values;
use crate::statistics::reducers::merge_statistics_mut;
use crate::statistics::sort_by_cluster_stats;

/// Selects and plans block compaction.
///
/// The segments of the latest snapshot are taken from the newest, within the segment
/// and imperfect block limits, into units by [`UnitCollector`]: consecutive segments of
/// one partition that are not stable (all blocks perfect and at least
/// `block_per_segment` blocks). Each unit is planned on its own by [`plan_unit`].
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
        self.ctx
            .set_status_info("[BLOCK-COMPACT] Building compact tasks");

        let schema = Arc::new(self.compact_params.base_snapshot.schema.clone());
        let segments_io =
            SegmentsIO::create(self.ctx.clone(), self.operator.clone(), schema.clone());
        let chunk_size = max_threads.max(1) * 4;
        let wait = settings.get_compact_newest_data_wait_secs()?;
        let quiet = wait == 0
            || snapshot.timestamp.is_none_or(|committed| {
                let age = Utc::now().signed_duration_since(committed).num_seconds();
                age >= i64::try_from(wait).unwrap_or(i64::MAX)
            });
        let mut collector = UnitCollector::new(
            self.thresholds,
            self.partition_key_count,
            self.partition_key_id,
            num_segment_limit,
            num_block_limit as u64,
            quiet,
        );

        let mut segment_idx = 0;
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

            for (segment_idx, compact_segment) in segment_infos.into_iter() {
                collector.add(segment_idx, compact_segment);
                if collector.done {
                    break;
                }
            }

            {
                let status = format!(
                    "[BLOCK-COMPACT] Processed segment files: {}/{}, elapsed: {:?}",
                    segment_idx,
                    number_segments,
                    start.elapsed()
                );
                self.ctx.set_status_info(&status);
            }
            if collector.done {
                break;
            }
        }
        let units = collector.finish();

        let elapsed_time = start.elapsed();
        self.ctx.set_status_info(&format!(
            "[BLOCK-COMPACT] Built compact units: {}, elapsed: {:?}",
            units.len(),
            elapsed_time
        ));
        metrics_inc_compact_block_build_lazy_part_milliseconds(elapsed_time.as_millis() as u64);

        let cluster = self.ctx.get_cluster();
        // Distribute planning only when there is at least one unit per worker thread.
        let partitions = if cluster.is_empty() || units.len() < cluster.nodes.len() * max_threads {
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
                    units,
                    Arc::new(ColumnDefaults::new(self.ctx.clone(), schema)),
                )
                .await?,
            )
        } else {
            Partitions::create(
                PartitionsShuffleKind::Mod,
                units
                    .into_iter()
                    .map(|unit| Arc::new(Box::new(unit) as Box<dyn PartInfo>))
                    .collect(),
            )
        };
        Ok(partitions)
    }

    /// Plans `units` into the parts of the compaction: the rewrite tasks, and the layout
    /// of each segment written again.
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
        units: Vec<CompactLazyPartInfo>,
        column_defaults: Arc<ColumnDefaults>,
    ) -> Result<Vec<PartInfoPtr>> {
        let start = Instant::now();

        let max_threads = ctx.get_settings().get_max_threads()? as usize;
        let max_concurrency = std::cmp::max(max_threads * 2, 10);
        let semaphore = Arc::new(Semaphore::new(max_concurrency));
        let total_segments: usize = units.iter().map(|u| u.compact_segments.len()).sum();
        let decode_runtime = Arc::new(Runtime::with_worker_threads(
            max_threads.max(1).min(total_segments.max(1)),
            Some("compact-block-meta".to_owned()),
        )?);
        let planner = UnitPlanner {
            dal,
            cache_policy: ctx.cache_policy(),
            cluster_key_info,
            partition_key_count,
            partition_key_id,
            thresholds,
            virtual_column_layout_policy,
            column_defaults,
            newest_data_wait_secs: ctx.get_settings().get_compact_newest_data_wait_secs()?,
        };

        let handles = units
            .into_iter()
            .map(|unit| planner.plan(unit, semaphore.clone(), decode_runtime.clone()));
        let parts = futures::future::try_join_all(handles)
            .await
            .map_err(|e| {
                ErrorCode::StorageOther(format!(
                    "[BLOCK-COMPACT] Failed to build compact tasks: {}",
                    e
                ))
            })?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();

        let elapsed_time = start.elapsed();
        ctx.set_status_info(&format!(
            "[BLOCK-COMPACT] Built compact parts: {}, elapsed: {:?}",
            parts.len(),
            elapsed_time,
        ));
        metrics_inc_compact_block_build_task_milliseconds(elapsed_time.as_millis() as u64);
        Ok(parts)
    }
}

/// The partition its statistics tell: no values without PARTITION BY, `None` when the
/// statistics do not tell.
fn partition_of(
    stats: Option<&PartitionStatistics>,
    partition_key_count: usize,
    partition_key_id: Option<u32>,
) -> Option<&[Scalar]> {
    if partition_key_count == 0 {
        return Some(&[]);
    }
    partition_values(stats, partition_key_count, partition_key_id)
}

/// Collects units in snapshot scan order, with clustered batches sorted by key.
///
/// A unit is consecutive segments of one partition that are not stable, up to about
/// `block_per_segment` output blocks; a stable segment ends it. A unit that does not
/// make a segment of its own borrows one stable segment next to it, the older if any, so
/// that its blocks can merge into a full block or its segment into a full one; the unit
/// that starts at the first segment of its partition does so only once the table is
/// `quiet`. A stable segment is lent to one unit.
struct UnitCollector {
    thresholds: BlockThresholds,
    partition_key_count: usize,
    partition_key_id: Option<u32>,
    segment_limit: usize,
    block_limit: u64,
    /// No write started within `compact_newest_data_wait_secs`. Known and accepted: the
    /// snapshot time only approximates block ages, so the last blocks of a long write may
    /// still wait in the planner while their segment is laid out with the stable one once.
    quiet: bool,
    /// Keep an entry even after lending a stable segment: the partition has been seen.
    partitions: HashMap<Vec<Scalar>, PartitionState>,
    units: Vec<CompactLazyPartInfo>,
    taken_segments: usize,
    taken_imperfect_blocks: u64,
    /// The imperfect block limit is reached: one more segment is taken, so that the
    /// segments near the limit are not left apart.
    one_more: bool,
    /// A limit is reached: the segments older than the last one are not read.
    done: bool,
}

/// A segment of the snapshot, with its index.
type IndexedSegment = (SegmentIndex, Arc<CompactSegmentInfo>);

#[derive(Default)]
struct PartitionState {
    open: Option<OpenUnit>,
    /// The last stable neighbor, unless already lent.
    newer_stable: Option<IndexedSegment>,
    /// Index in `units` of a size-limited unit that can take a small remainder.
    cut: Option<usize>,
}

struct OpenUnit {
    /// In scan order.
    segments: Vec<IndexedSegment>,
    newest: bool,
    newer_stable: Option<IndexedSegment>,
    /// Size of its segments, and their blocks.
    size: BlockSize,
    block_count: usize,
}

impl UnitCollector {
    fn new(
        thresholds: BlockThresholds,
        partition_key_count: usize,
        partition_key_id: Option<u32>,
        segment_limit: usize,
        block_limit: u64,
        quiet: bool,
    ) -> Self {
        Self {
            thresholds,
            partition_key_count,
            partition_key_id,
            segment_limit,
            block_limit,
            quiet,
            partitions: HashMap::new(),
            units: Vec::new(),
            taken_segments: 0,
            taken_imperfect_blocks: 0,
            one_more: false,
            done: false,
        }
    }

    /// A segment of only perfect blocks and at least `block_per_segment` of them. The
    /// perfect count was taken with the thresholds of the write, so its blocks must also
    /// be full on average under the current ones.
    fn is_stable(&self, segment: &CompactSegmentInfo) -> bool {
        let summary = &segment.summary;
        let blocks = summary.block_count.max(1);
        summary.perfect_block_count == summary.block_count
            && summary.block_count as usize >= self.thresholds.block_per_segment.max(1)
            && self.thresholds.is_full(BlockSize::new(
                (summary.row_count / blocks) as usize,
                (summary.uncompressed_byte_size / blocks) as usize,
                (summary.compressed_byte_size / blocks) as usize,
            ))
    }

    /// Blocks `unit` would hold once compacted, about: as many full blocks as its data
    /// makes, at most its blocks. It may count more than the plan, which keeps full blocks
    /// whole and fills small ones block by block, so a unit may end with fewer than
    /// `block_per_segment` blocks.
    fn blocks_after(&self, unit: &OpenUnit) -> usize {
        let (blocks, _) = self.thresholds.compact_split(unit.size);
        blocks.min(unit.block_count)
    }

    /// The partition of `segment`; `None` when its statistics do not tell, which makes it
    /// a unit alone, planned by the partitions of its blocks.
    fn partition_key(&self, segment: &CompactSegmentInfo) -> Option<Vec<Scalar>> {
        partition_of(
            segment.summary.partition_stats.as_ref(),
            self.partition_key_count,
            self.partition_key_id,
        )
        .map(<[Scalar]>::to_vec)
    }

    fn take(&mut self, segment: &CompactSegmentInfo) {
        self.taken_segments += 1;
        self.taken_imperfect_blocks += segment
            .summary
            .block_count
            .saturating_sub(segment.summary.perfect_block_count);
        if self.taken_segments >= self.segment_limit {
            self.done = true;
        } else if self.taken_imperfect_blocks >= self.block_limit {
            self.one_more = true;
        }
    }

    fn emit(&mut self, segments: Vec<IndexedSegment>, newest: bool) {
        let (segment_indices, compact_segments) = segments.into_iter().unzip();
        self.units.push(CompactLazyPartInfo {
            segment_indices,
            compact_segments,
            newest,
        });
    }

    /// Close a unit at a size limit, stable neighbor or end of scan.
    /// Returns whether the unit borrowed `older`.
    fn close(
        &mut self,
        cut: Option<usize>,
        mut unit: OpenUnit,
        older: Option<IndexedSegment>,
    ) -> bool {
        let small = self.blocks_after(&unit) < self.thresholds.block_per_segment;
        if let Some(position) = cut
            && small
        {
            let newer = &mut self.units[position];
            for (index, segment) in unit.segments {
                newer.segment_indices.push(index);
                newer.compact_segments.push(segment);
            }
            return false;
        }
        let borrows = small && (!unit.newest || self.quiet);
        let mut lent = false;
        if borrows {
            match (older, unit.newer_stable.take()) {
                (Some(older), _) => {
                    unit.segments.push(older);
                    lent = true;
                }
                // The oldest data of the partition: borrow the newer one instead.
                (None, Some(newer)) if !self.done => unit.segments.insert(0, newer),
                _ => {}
            }
        }
        self.emit(unit.segments, unit.newest);
        lent
    }

    fn add(&mut self, index: SegmentIndex, segment: Arc<CompactSegmentInfo>) {
        debug_assert!(!self.done);
        let last = self.one_more;
        self.add_segment(index, segment);
        if last {
            self.done = true;
        }
    }

    fn add_segment(&mut self, index: SegmentIndex, segment: Arc<CompactSegmentInfo>) {
        let stable = self.is_stable(&segment);
        let Some(key) = self.partition_key(&segment) else {
            if !stable {
                self.take(&segment);
                self.emit(vec![(index, segment)], false);
            }
            return;
        };
        let previous = self.partitions.remove(&key);
        let first = previous.is_none();
        let mut state = previous.unwrap_or_default();

        if stable {
            let lent = state.open.take().is_some_and(|unit| {
                self.close(state.cut.take(), unit, Some((index, segment.clone())))
            });
            state.newer_stable = (!lent).then_some((index, segment));
            self.partitions.insert(key, state);
            return;
        }

        // A unit of `block_per_segment` blocks ends before the next segment.
        if state
            .open
            .as_ref()
            .is_some_and(|unit| self.blocks_after(unit) >= self.thresholds.block_per_segment)
        {
            let unit = state.open.take().unwrap();
            self.close(state.cut.take(), unit, None);
            state.cut = Some(self.units.len() - 1);
        }
        let summary = &segment.summary;
        let size = BlockSize::new(
            summary.row_count as usize,
            summary.uncompressed_byte_size as usize,
            summary.compressed_byte_size as usize,
        );
        let block_count = summary.block_count as usize;
        let unit = state.open.get_or_insert_with(|| OpenUnit {
            segments: Vec::new(),
            newest: first,
            newer_stable: state.newer_stable.take(),
            size: BlockSize::default(),
            block_count: 0,
        });
        self.take(&segment);
        unit.segments.push((index, segment));
        unit.size += size;
        unit.block_count += block_count;
        self.partitions.insert(key, state);
    }

    fn finish(mut self) -> Vec<CompactLazyPartInfo> {
        for state in std::mem::take(&mut self.partitions).into_values() {
            if let Some(unit) = state.open {
                self.close(state.cut, unit, None);
            }
        }
        self.units
            .sort_by_key(|unit| unit.segment_indices.first().copied());
        self.units
    }
}

/// Plans one unit into parts.
struct UnitPlanner {
    dal: Operator,
    cache_policy: CachePolicy,
    cluster_key_info: Option<ClusterKeyInfo>,
    partition_key_count: usize,
    partition_key_id: Option<u32>,
    thresholds: BlockThresholds,
    virtual_column_layout_policy: VirtualColumnLayoutPolicy,
    column_defaults: Arc<ColumnDefaults>,
    /// Age window for a trailing run to wait instead of absorbing a full block; 0 disables it.
    newest_data_wait_secs: u64,
}

/// The persisted statistics of a segment, read block by block without copying them. As in
/// `SegmentStatistics::align_to_blocks`, a list without one entry per block counts as empty.
struct SegmentBlockStats {
    stats: Arc<SegmentStatistics>,
    block_count: usize,
}

impl SegmentBlockStats {
    fn try_create(stats: Arc<SegmentStatistics>, block_count: usize) -> Result<Self> {
        stats.check_block_count(block_count)?;
        Ok(Self { stats, block_count })
    }

    fn hll(&self, block: usize) -> RawBlockHLL {
        if self.stats.block_hlls.len() == self.block_count {
            self.stats.block_hlls[block].clone()
        } else {
            RawBlockHLL::default()
        }
    }

    fn top_n(&self, block: usize) -> BlockTopN {
        if self.stats.block_top_ns.len() == self.block_count {
            self.stats.block_top_ns[block].clone()
        } else {
            BlockTopN::default()
        }
    }
}

/// A decoded segment and its snapshot index.
struct UnitSegment {
    index: SegmentIndex,
    info: Arc<CompactSegmentInfo>,
    blocks: Vec<Arc<BlockMeta>>,
}

impl UnitPlanner {
    async fn plan(
        &self,
        unit: CompactLazyPartInfo,
        semaphore: Arc<Semaphore>,
        decode_runtime: Arc<Runtime>,
    ) -> Result<Vec<PartInfoPtr>> {
        let newest = unit.newest;
        let segments = self.decode(unit, &semaphore, decode_runtime).await?;
        let (layout, blocks) = self.plan_blocks(&segments);
        let plan = plan_unit(&blocks, segments.len(), newest, &self.thresholds);
        if plan.is_empty() {
            return Ok(Vec::new());
        }
        let segment_stats = self
            .read_stats(&segments, &layout, &plan, &semaphore)
            .await?;
        self.place(&segments, &layout, &segment_stats, &plan)
    }

    /// Decode block metadata in parallel and return segments in reverse scan order.
    async fn decode(
        &self,
        unit: CompactLazyPartInfo,
        semaphore: &Arc<Semaphore>,
        decode_runtime: Arc<Runtime>,
    ) -> Result<Vec<UnitSegment>> {
        let mut handles = Vec::with_capacity(unit.compact_segments.len());
        for (index, info) in unit
            .segment_indices
            .into_iter()
            .zip(unit.compact_segments)
            .rev()
        {
            let permit = acquire_task_permit(semaphore.clone()).await?;
            handles.push(decode_runtime.spawn(async move {
                let _permit = permit;
                let blocks = info.block_metas()?;
                Ok::<_, ErrorCode>(UnitSegment {
                    index,
                    info,
                    blocks,
                })
            }));
        }
        futures::future::try_join_all(handles)
            .await
            .map_err(|e| {
                ErrorCode::StorageOther(format!(
                    "[BLOCK-COMPACT] Failed to decode segment block metas: {}",
                    e
                ))
            })?
            .into_iter()
            .collect()
    }

    /// Build planner inputs and their source positions in write or cluster key order.
    fn plan_blocks(&self, segments: &[UnitSegment]) -> (Vec<(usize, usize)>, Vec<PlanBlock>) {
        let mut layout: Vec<(usize, usize)> = segments
            .iter()
            .enumerate()
            .flat_map(|(seg, segment)| (0..segment.blocks.len()).map(move |blk| (seg, blk)))
            .collect();
        let cluster_key_id = self
            .cluster_key_info
            .as_ref()
            .map(ClusterKeyInfo::cluster_key_id);
        if let Some(id) = cluster_key_id {
            layout.sort_by(|a, b| {
                sort_by_cluster_stats(
                    segments[a.0].blocks[a.1].cluster_stats.as_ref(),
                    segments[b.0].blocks[b.1].cluster_stats.as_ref(),
                    id,
                )
            });
        }
        // A block is recent when written within the wait, by the time the writer recorded.
        // A block without one was written by an old version, long ago; one written after
        // now, by a node whose clock runs ahead, counts as recent.
        let now = Utc::now();
        let wait = i64::try_from(self.newest_data_wait_secs).unwrap_or(i64::MAX);
        let recent = |meta: &BlockMeta| {
            wait > 0
                && meta
                    .create_on
                    .is_some_and(|written| now.signed_duration_since(written).num_seconds() < wait)
        };
        // A block is of a partition by its own statistics: a segment whose statistics do not
        // tell, as one written before PARTITION BY, may hold rows of several. Consecutive
        // blocks of one partition are planned together; a block of unknown partition is
        // left as it is and separates its neighbors.
        let mut blocks: Vec<PlanBlock> = Vec::with_capacity(layout.len());
        let mut partition = 0;
        let mut previous: Option<&[Scalar]> = None;
        for &(seg, blk) in &layout {
            let meta = &segments[seg].blocks[blk];
            let values = partition_of(
                meta.partition_stats.as_ref(),
                self.partition_key_count,
                self.partition_key_id,
            );
            if values.is_none() || values != previous {
                partition += 1;
            }
            previous = values;
            blocks.push(PlanBlock {
                segment: seg,
                size: meta.size(),
                compactable: values.is_some()
                    && effective_cluster_level(meta.cluster_stats.as_ref(), cluster_key_id) == 0,
                partition,
                recent: recent(meta),
            });
        }
        (layout, blocks)
    }

    /// The block HLLs and top-n of the segments laid out again, for the blocks they keep.
    async fn read_stats(
        &self,
        segments: &[UnitSegment],
        layout: &[(usize, usize)],
        plan: &UnitPlan,
        semaphore: &Arc<Semaphore>,
    ) -> Result<Vec<Option<SegmentBlockStats>>> {
        let mut needed = vec![false; segments.len()];
        for group in &plan.groups {
            for slot in group.outputs.iter().flatten() {
                if let PlanSlot::Kept(pos) = *slot {
                    needed[layout[pos].0] = true;
                }
            }
        }
        let mut stats_handles = Vec::new();
        for (seg, segment) in segments.iter().enumerate() {
            if !needed[seg] {
                continue;
            }
            if let Some(loc) = segment.info.summary.additional_stats_loc() {
                let permit = acquire_task_permit(semaphore.clone()).await?;
                let dal = self.dal.clone();
                let cache_policy = self.cache_policy;
                stats_handles.push(GlobalIORuntime::instance().spawn(async move {
                    let _permit = permit;
                    let stats = read_segment_stats(dal, loc, cache_policy).await?;
                    Ok::<_, ErrorCode>((seg, stats))
                }));
            }
        }
        let mut segment_stats: Vec<Option<SegmentBlockStats>> =
            (0..segments.len()).map(|_| None).collect();
        for res in futures::future::try_join_all(stats_handles)
            .await
            .map_err(|e| {
                ErrorCode::StorageOther(format!(
                    "[BLOCK-COMPACT] Failed to read segment statistics: {}",
                    e
                ))
            })?
        {
            let (seg, stats) = res?;
            segment_stats[seg] = Some(SegmentBlockStats::try_create(
                stats,
                segments[seg].blocks.len(),
            )?);
        }

        Ok(segment_stats)
    }

    /// The parts of `plan`: a task for each rewrite, and the layout of each segment written
    /// again, with the blocks it keeps.
    fn place(
        &self,
        segments: &[UnitSegment],
        layout: &[(usize, usize)],
        segment_stats: &[Option<SegmentBlockStats>],
        plan: &UnitPlan,
    ) -> Result<Vec<PartInfoPtr>> {
        let virtual_schemas: Vec<Option<Arc<VirtualSegmentSchema>>> = segments
            .iter()
            .map(|segment| {
                segment
                    .info
                    .summary
                    .virtual_segment_schema
                    .clone()
                    .map(Arc::new)
            })
            .collect();
        let retained = |pos: usize, virtual_schema_index: usize| {
            let (seg, blk) = layout[pos];
            let stats = segment_stats[seg].as_ref();
            RetainedBlockMeta {
                block_meta: segments[seg].blocks[blk].clone(),
                hll: stats.map(|s| s.hll(blk)),
                top_n: stats.map(|s| s.top_n(blk)),
                virtual_schema_index,
            }
        };

        // Place the outputs and the kept blocks into the segments of each group.
        let mut task_outputs: Vec<Vec<Option<BlockMetaIndex>>> = plan
            .tasks
            .iter()
            .map(|task| vec![None; task.outputs])
            .collect();
        let mut extras = Vec::new();
        let mut removed_segment_indexes = Vec::new();
        let mut removed_segment_summary = Statistics::default();
        for group in &plan.groups {
            let indexes: Vec<SegmentIndex> = group
                .segments
                .iter()
                .map(|&seg| segments[seg].index)
                .collect();
            for (output, slots) in group.outputs.iter().enumerate() {
                let segment_index = indexes[output];
                // The virtual schemas of the segments the kept blocks come from.
                let mut schema_of_segment = HashMap::new();
                let mut local_schemas = Vec::new();
                let mut unchanged_blocks = Vec::new();
                for (block_idx, slot) in slots.iter().enumerate() {
                    match *slot {
                        PlanSlot::Kept(pos) => {
                            let seg = layout[pos].0;
                            let schema_index = *schema_of_segment.entry(seg).or_insert_with(|| {
                                local_schemas.push(virtual_schemas[seg].clone());
                                local_schemas.len() - 1
                            });
                            unchanged_blocks.push((block_idx, retained(pos, schema_index)));
                        }
                        PlanSlot::Output { task, piece } => {
                            task_outputs[task][piece] = Some(BlockMetaIndex {
                                segment_idx: segment_index,
                                block_idx,
                            });
                        }
                    }
                }
                extras.push(CompactExtraInfo::create(
                    segment_index,
                    unchanged_blocks,
                    local_schemas,
                    Vec::new(),
                    Statistics::default(),
                ));
            }
            removed_segment_indexes.extend_from_slice(&indexes[group.outputs.len()..]);
            for &seg in &group.segments {
                let segment = &segments[seg];
                merge_statistics_mut(
                    &mut removed_segment_summary,
                    &self
                        .column_defaults
                        .segment_summary(&segment.info.summary, &segment.blocks),
                    self.cluster_key_info.as_ref(),
                );
            }
        }
        // The first segment written carries what the unit removes; with none, a removal.
        match extras.first_mut() {
            Some(first) => {
                first.removed_segment_indexes = removed_segment_indexes;
                first.removed_segment_summary = removed_segment_summary;
            }
            None => {
                let segment_index = removed_segment_indexes.remove(0);
                extras.push(CompactExtraInfo::create(
                    segment_index,
                    Vec::new(),
                    Vec::new(),
                    removed_segment_indexes,
                    removed_segment_summary,
                ));
            }
        }

        let mut parts: Vec<PartInfoPtr> = Vec::with_capacity(plan.tasks.len() + extras.len());
        for (task, outputs) in plan.tasks.iter().zip(task_outputs) {
            let outputs = outputs
                .into_iter()
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| ErrorCode::Internal("compact task output without a segment"))?;
            let mut blocks = Vec::with_capacity(task.inputs.len());
            // The virtual column layout of the output, from the schemas of its inputs.
            let mut planner = VirtualColumnLayoutPlanner::create(self.virtual_column_layout_policy);
            let mut grouped = HashMap::<usize, Vec<&BlockMeta>>::new();
            for &pos in &task.inputs {
                let (seg, blk) = layout[pos];
                let block = &segments[seg].blocks[blk];
                blocks.push(block.clone());
                grouped.entry(seg).or_default().push(block.as_ref());
            }
            for (seg, blocks) in grouped {
                planner.add_blocks(virtual_schemas[seg].as_deref(), blocks);
            }
            parts.push(Arc::new(Box::new(CompactBlockPartInfo::CompactTaskInfo(
                CompactTaskInfo {
                    blocks,
                    outputs,
                    virtual_column_layout: planner.build(),
                },
            ))));
        }
        for extra in extras {
            parts.push(Arc::new(Box::new(CompactBlockPartInfo::CompactExtraInfo(
                extra,
            ))));
        }
        Ok(parts)
    }
}
