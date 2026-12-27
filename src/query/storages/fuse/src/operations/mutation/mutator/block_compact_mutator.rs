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

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use chrono::DateTime;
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
use databend_storages_common_table_meta::meta::TableSnapshot;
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
use crate::operations::TtlDrop;
use crate::operations::acquire_task_permit;
use crate::operations::common::BlockMetaIndex;
use crate::operations::mutation::CompactBlockPartInfo;
use crate::operations::mutation::CompactExtraInfo;
use crate::operations::mutation::CompactLazyPartInfo;
use crate::operations::mutation::CompactTaskInfo;
use crate::operations::mutation::DeletedSegmentInfo;
use crate::operations::mutation::SegmentIndex;
use crate::statistics::ColumnDefaults;
use crate::statistics::effective_cluster_level;
use crate::statistics::partition_values;
use crate::statistics::reducers::merge_statistics_mut;
use crate::statistics::sort_by_cluster_stats;

/// Selection metadata returned by block compaction planning.
pub struct CompactSelectionStats {
    pub taken_segments: usize,
    pub taken_imperfect_blocks: u64,
    pub stopped_at_limit: bool,
    pub skipped_claimed_segments: bool,
}

/// Unique segment locations in `snapshot` touched by planned compaction `parts`.
pub fn compact_part_segment_locations(parts: &Partitions, snapshot: &TableSnapshot) -> Vec<String> {
    let mut indices = BTreeSet::new();
    for part in &parts.partitions {
        if let Some(lazy) = part.as_any().downcast_ref::<CompactLazyPartInfo>() {
            indices.extend(lazy.segment_indices.iter().copied());
        } else if let Some(block_part) = part.as_any().downcast_ref::<CompactBlockPartInfo>() {
            match block_part {
                CompactBlockPartInfo::CompactExtraInfo(extra) => {
                    indices.insert(extra.segment_index);
                    indices.extend(extra.removed_segment_indexes.iter().copied());
                }
                CompactBlockPartInfo::CompactTaskInfo(task) => {
                    indices.extend(task.outputs.iter().map(|output| output.segment_idx));
                }
            }
        }
    }
    indices
        .into_iter()
        .filter_map(|idx| snapshot.segments.get(idx).map(|loc| loc.0.clone()))
        .collect()
}

/// Collects segments from the latest snapshot and plans each unit independently.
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
    /// Segments actively claimed by concurrent maintenance tasks; skipped without reading.
    pub claimed_segments: HashSet<String>,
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
            claimed_segments: HashSet::new(),
        }
    }

    #[async_backtrace::framed]
    pub async fn target_select(&mut self) -> Result<(Partitions, CompactSelectionStats)> {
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
        let wait_secs = settings.get_compact_newest_data_wait_secs()?;
        let column_defaults = Arc::new(ColumnDefaults::new(self.ctx.clone(), schema));
        let mut collector = UnitCollector::new(
            self,
            num_segment_limit,
            num_block_limit as u64,
            wait_secs,
            column_defaults.clone(),
        );

        let mut segment_idx = 0;
        let mut skipped_claimed_segments = false;
        for chunk in segment_locations.chunks(chunk_size) {
            let mut to_read = Vec::with_capacity(chunk.len());
            let mut to_read_indices = Vec::with_capacity(chunk.len());
            for loc in chunk {
                let idx = segment_idx;
                segment_idx += 1;
                if self.claimed_segments.contains(&loc.0) {
                    skipped_claimed_segments = true;
                    continue;
                }
                to_read.push(loc.clone());
                to_read_indices.push(idx);
            }
            if to_read.is_empty() {
                continue;
            }
            // Read the segments information in parallel.
            let segment_infos = segments_io
                .read_segments::<Arc<CompactSegmentInfo>>(&to_read, CachePolicy::READ_ONLY)
                .await?
                .into_iter()
                .zip(to_read_indices)
                .map(|(sg, idx)| {
                    sg.map_err(|err| self.file_owner.missing_file_error("Segment file", err))
                        .map(|v| (idx, v))
                })
                .collect::<Result<Vec<_>>>()?;
            collector.add_chunk(segment_infos).await?;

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
        let taken_segments = collector.taken_segments;
        let taken_imperfect_blocks = collector.taken_imperfect_blocks;
        let stopped_at_limit = collector.done;
        let stats = CompactSelectionStats {
            taken_segments,
            taken_imperfect_blocks,
            stopped_at_limit,
            skipped_claimed_segments,
        };
        let units = collector.finish().await?;

        let elapsed_time = start.elapsed();
        self.ctx.set_status_info(&format!(
            "[BLOCK-COMPACT] Built compact units: {}, elapsed: {:?}",
            units.len(),
            elapsed_time
        ));
        metrics_inc_compact_block_build_lazy_part_milliseconds(elapsed_time.as_millis() as u64);

        if units.is_empty() {
            // The segments not stable were all units of a single block. A scan stopped at a
            // limit leaves the rest of the segments read unprocessed.
            info!(
                "[BLOCK-COMPACT] Nothing to compact: {} of {} segments read, {} not stable, each a single block alone in its unit; stopped at the limit: {}",
                segment_idx, number_segments, taken_segments, stopped_at_limit
            );
            return Ok((
                Partitions::create(PartitionsShuffleKind::Mod, Vec::new()),
                stats,
            ));
        }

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
                    column_defaults,
                    self.ttl.clone(),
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
        Ok((partitions, stats))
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
        ttl: Option<Arc<TtlDrop>>,
    ) -> Result<Vec<PartInfoPtr>> {
        let start = Instant::now();

        // Segments the TTL drops whole are removed without planning.
        let (deleted, units): (Vec<_>, Vec<_>) = units
            .into_iter()
            .partition(|unit| unit.deleted_segment.is_some());
        let expired = remove_expired_segments(deleted, cluster_key_info.as_ref());
        let max_threads = ctx.get_settings().get_max_threads()? as usize;
        let max_concurrency = std::cmp::max(max_threads * 2, 10);
        let semaphore = Arc::new(Semaphore::new(max_concurrency));
        let total_segments: usize = units.iter().map(|u| u.compact_segments.len()).sum();
        let unit_count = units.len();
        let newest_units = units.iter().filter(|unit| unit.newest).count();
        let newest_data_wait_secs = ctx.get_settings().get_compact_newest_data_wait_secs()?;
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
            newest_data_wait_secs,
            ttl,
        };

        let handles = units
            .into_iter()
            .map(|unit| planner.plan(unit, semaphore.clone(), decode_runtime.clone()));
        let mut parts = futures::future::try_join_all(handles)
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
        if let Some(extra) = expired {
            parts.push(Arc::new(Box::new(CompactBlockPartInfo::CompactExtraInfo(
                extra,
            ))));
        }
        if parts.is_empty() {
            info!(
                "[BLOCK-COMPACT] Planned no task: {} units over {} segments, {} with the newest data of their partition (compact_newest_data_wait_secs = {})",
                unit_count, total_segments, newest_units, newest_data_wait_secs
            );
        }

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

/// The removal of the segments the TTL drops whole. As when the TTL empties a unit (see
/// `UnitPlanner::place`), one of them is written again empty and carries the others: the
/// aggregator gets one entry, however many segments expired.
fn remove_expired_segments(
    units: Vec<CompactLazyPartInfo>,
    cluster_key_info: Option<&ClusterKeyInfo>,
) -> Option<CompactExtraInfo> {
    let mut segments = units.into_iter().filter_map(|unit| unit.deleted_segment);
    let DeletedSegmentInfo { index, summary } = segments.next()?;
    let mut extra = CompactExtraInfo {
        segment_index: index,
        unchanged_blocks: Vec::new(),
        virtual_schemas: Vec::new(),
        removed_segment_indexes: Vec::new(),
        deleted_rows: summary.row_count,
        removed_segment_summary: summary,
    };
    for DeletedSegmentInfo { index, summary } in segments {
        extra.removed_segment_indexes.push(index);
        extra.deleted_rows += summary.row_count;
        merge_statistics_mut(
            &mut extra.removed_segment_summary,
            &summary,
            cluster_key_info,
        );
    }
    Some(extra)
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

/// Missing timestamps predate the wait policy. Future timestamps count as recent.
fn is_recent(written: Option<DateTime<Utc>>, now: DateTime<Utc>, wait_secs: u64) -> bool {
    let wait = i64::try_from(wait_secs).unwrap_or(i64::MAX);
    wait > 0 && written.is_some_and(|t| now.signed_duration_since(t).num_seconds() < wait)
}

/// Groups each partition up to a stable segment or about `block_per_segment` outputs.
/// A short unit may borrow one stable neighbor, preferring the older one. No neighbor is shared.
struct UnitCollector {
    thresholds: BlockThresholds,
    partition_key_count: usize,
    partition_key_id: Option<u32>,
    /// Sorts the segments after the newest unit of each partition, see [`Self::add_chunk`].
    cluster_key_id: Option<u32>,
    segment_limit: usize,
    block_limit: u64,
    /// The latest snapshot predates the wait. It is timed at the start of its write, so a
    /// long write may still leave recent blocks.
    quiet: bool,
    wait_secs: u64,
    /// Decodes block metadata off the IO runtime, to check block ages and TTL expiry.
    meta_runtime: Option<Runtime>,
    /// Drops the segments whose blocks all expired, see [`Self::expired_summary`].
    ttl: Option<Arc<TtlDrop>>,
    column_defaults: Arc<ColumnDefaults>,
    /// Keep an entry even after lending a stable segment: the partition has been seen.
    partitions: HashMap<Vec<Scalar>, PartitionState>,
    units: Vec<CompactLazyPartInfo>,
    taken_segments: usize,
    taken_imperfect_blocks: u64,
    /// The imperfect block limit is reached: one more segment is taken, so that the
    /// segments near the limit are not left apart.
    one_more: bool,
    /// A limit is reached: the segments after the last one taken are left out.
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
    /// Starts at the first segment scanned for its partition.
    newest: bool,
    /// Size of its segments, and their blocks.
    size: BlockSize,
    block_count: usize,
}

impl UnitCollector {
    fn new(
        mutator: &BlockCompactMutator,
        segment_limit: usize,
        block_limit: u64,
        wait_secs: u64,
        column_defaults: Arc<ColumnDefaults>,
    ) -> Self {
        let snapshot = &mutator.compact_params.base_snapshot;
        Self {
            thresholds: mutator.thresholds,
            partition_key_count: mutator.partition_key_count,
            partition_key_id: mutator.partition_key_id,
            cluster_key_id: mutator
                .cluster_key_info
                .as_ref()
                .map(ClusterKeyInfo::cluster_key_id),
            segment_limit,
            block_limit,
            quiet: !is_recent(snapshot.timestamp, Utc::now(), wait_secs),
            wait_secs,
            meta_runtime: None,
            ttl: mutator.ttl.clone(),
            column_defaults,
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

    /// Whether `unit` compacts into `block_per_segment` blocks or more. The estimate splits
    /// its total size, so it may exceed the plan, which keeps full blocks whole and writes
    /// two blocks a task at most.
    fn fills_segment(&self, unit: &OpenUnit) -> bool {
        let target = self.thresholds.block_per_segment;
        unit.block_count >= target && self.thresholds.compact_split(unit.size).0 >= target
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

    /// Whether a segment of partition `key` goes to the newest unit of its partition,
    /// collected in snapshot order: the partition was not seen, or its newest unit is still
    /// open. The stable segment that ends the unit counts too, so that the unit decides
    /// whether to borrow it.
    fn collects_newest(&self, key: Option<&[Scalar]>) -> bool {
        key.is_some_and(|key| match self.partitions.get(key) {
            None => true,
            Some(state) => state.open.as_ref().is_some_and(|unit| unit.newest),
        })
    }

    fn take(&mut self, segment: &CompactSegmentInfo) {
        let summary = &segment.summary;
        self.take_blocks(
            summary
                .block_count
                .saturating_sub(summary.perfect_block_count),
        );
    }

    fn take_blocks(&mut self, imperfect_blocks: u64) {
        self.taken_segments += 1;
        self.taken_imperfect_blocks += imperfect_blocks;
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
            deleted_segment: None,
        });
    }

    /// Whether `unit` may borrow a stable neighbor: any unit but the newest, and the newest
    /// once the table is quiet or no block of its first segment is recent. The planner
    /// still checks the whole trailing run.
    async fn can_borrow(&mut self, unit: &OpenUnit) -> Result<bool> {
        if !unit.newest || self.quiet {
            return Ok(true);
        }

        let segment = unit.segments[0].1.clone();
        let wait_secs = self.wait_secs;
        self.meta_runtime()?
            .spawn(async move {
                let blocks = segment.block_metas()?;
                let now = Utc::now();
                Ok::<_, ErrorCode>(
                    !blocks
                        .iter()
                        .any(|b| is_recent(b.create_on, now, wait_secs)),
                )
            })
            .await
            .map_err(|e| {
                ErrorCode::StorageOther(format!("[BLOCK-COMPACT] Failed to check block age: {e}"))
            })?
    }

    fn meta_runtime(&mut self) -> Result<&Runtime> {
        Ok(match &mut self.meta_runtime {
            Some(runtime) => runtime,
            slot @ None => slot.insert(Runtime::with_worker_threads(
                1,
                Some("compact-segment-meta".to_owned()),
            )?),
        })
    }

    /// The summary of `segment` completed with defaults, when the TTL proves that every
    /// block expired (see `TtlDrop::verify_expired_segment`).
    async fn expired_summary(
        &mut self,
        segment: &Arc<CompactSegmentInfo>,
    ) -> Result<Option<Statistics>> {
        let Some(ttl) = self.ttl.clone() else {
            return Ok(None);
        };
        if !ttl.segment_expiry_candidate(&segment.summary) {
            return Ok(None);
        }
        let segment = segment.clone();
        let column_defaults = self.column_defaults.clone();
        self.meta_runtime()?
            .spawn(async move { ttl.verify_expired_segment(&segment, &column_defaults) })
            .await
            .map_err(|e| {
                ErrorCode::StorageOther(format!("[BLOCK-COMPACT] Failed to check TTL expiry: {e}"))
            })?
    }

    /// Close at a stable segment or end of scan. Return the unused stable segment.
    async fn close(
        &mut self,
        state: PartitionState,
        older: Option<IndexedSegment>,
    ) -> Result<Option<IndexedSegment>> {
        let Some(mut unit) = state.open else {
            return Ok(older);
        };
        if let Some(position) = state.cut {
            let newer = &mut self.units[position];
            for (index, segment) in unit.segments {
                newer.segment_indices.push(index);
                newer.compact_segments.push(segment);
            }
            return Ok(older);
        }
        let unused = match (older, state.newer_stable) {
            (Some(older), _) if self.can_borrow(&unit).await? => {
                unit.segments.push(older);
                None
            }
            (None, Some(newer)) if !self.done => {
                unit.segments.insert(0, newer);
                None
            }
            (older, _) => older,
        };
        self.emit(unit.segments, unit.newest);
        Ok(unused)
    }

    /// Adds the segments of a chunk, read in snapshot order. The newest unit of each
    /// partition is collected in that order, newest first, as on any table. On a cluster
    /// table the other segments follow, sorted by cluster key.
    async fn add_chunk(&mut self, segments: Vec<IndexedSegment>) -> Result<()> {
        let mut by_key = Vec::new();
        for (index, segment) in segments {
            let key = self.partition_key(&segment);
            if self.cluster_key_id.is_some() && !self.collects_newest(key.as_deref()) {
                by_key.push((index, segment, key));
                continue;
            }
            self.add(index, segment, key).await?;
            if self.done {
                return Ok(());
            }
        }
        if let Some(cluster_key_id) = self.cluster_key_id {
            // sort descending.
            by_key.sort_by(|a, b| {
                sort_by_cluster_stats(
                    b.1.summary.cluster_stats.as_ref(),
                    a.1.summary.cluster_stats.as_ref(),
                    cluster_key_id,
                )
            });
        }
        for (index, segment, key) in by_key {
            if self.done {
                break;
            }
            self.add(index, segment, key).await?;
        }
        Ok(())
    }

    /// `key`: the partition of `segment`, see [`Self::partition_key`].
    async fn add(
        &mut self,
        index: SegmentIndex,
        segment: Arc<CompactSegmentInfo>,
        key: Option<Vec<Scalar>>,
    ) -> Result<()> {
        debug_assert!(!self.done);
        self.done = self.one_more;
        if let Some(summary) = self.expired_summary(&segment).await? {
            // At least one block: a run of expired perfect segments must not bypass the
            // block limit.
            let imperfect = summary
                .block_count
                .saturating_sub(summary.perfect_block_count);
            self.take_blocks(imperfect.max(1));
            self.units.push(CompactLazyPartInfo {
                segment_indices: vec![index],
                compact_segments: vec![],
                newest: false,
                deleted_segment: Some(DeletedSegmentInfo { index, summary }),
            });
            return Ok(());
        }
        let stable = self.is_stable(&segment);
        let Some(key) = key else {
            if !stable {
                self.take(&segment);
                self.emit(vec![(index, segment)], false);
            }
            return Ok(());
        };
        let previous = self.partitions.remove(&key);
        let first = previous.is_none();
        let mut state = previous.unwrap_or_default();

        if stable {
            let newer_stable = self.close(state, Some((index, segment))).await?;
            self.partitions.insert(key, PartitionState {
                newer_stable,
                ..Default::default()
            });
            return Ok(());
        }

        self.take(&segment);
        let unit = state.open.get_or_insert_with(|| OpenUnit {
            segments: Vec::new(),
            newest: first,
            size: BlockSize::default(),
            block_count: 0,
        });
        let summary = &segment.summary;
        unit.size += BlockSize::new(
            summary.row_count as usize,
            summary.uncompressed_byte_size as usize,
            summary.compressed_byte_size as usize,
        );
        unit.block_count += summary.block_count as usize;
        unit.segments.push((index, segment));
        if let Some(unit) = state.open.take_if(|unit| self.fills_segment(unit)) {
            state.cut = Some(self.units.len());
            self.emit(unit.segments, unit.newest);
        }
        self.partitions.insert(key, state);
        Ok(())
    }

    async fn finish(mut self) -> Result<Vec<CompactLazyPartInfo>> {
        for state in std::mem::take(&mut self.partitions).into_values() {
            self.close(state, None).await?;
        }
        // A unit of one block has nothing to compact. Filter after all closes: a cut unit
        // may still take a remainder.
        self.units.retain(|unit| {
            unit.compact_segments.len() != 1 || unit.compact_segments[0].summary.block_count != 1
        });
        self.units
            .sort_by_key(|unit| unit.segment_indices.first().copied());
        Ok(self.units)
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
    ttl: Option<Arc<TtlDrop>>,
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

/// The blocks of a unit the TTL proves expired, dropped without reading them.
#[derive(Default)]
struct ExpiredBlocks {
    /// Positions of the segments that lose blocks; they are laid out again.
    segments: Vec<usize>,
    rows: u64,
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
        let (layout, blocks, expired) = self.plan_blocks(&segments);
        let plan = plan_unit(
            &blocks,
            segments.len(),
            newest,
            &self.thresholds,
            &expired.segments,
        );
        if plan.is_empty() {
            return Ok(Vec::new());
        }
        let segment_stats = self
            .read_stats(&segments, &layout, &plan, &semaphore)
            .await?;
        self.place(&segments, &layout, &segment_stats, &plan, expired.rows)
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

    /// Build planner inputs and their source positions in write or cluster key order,
    /// leaving out the blocks the TTL proves expired.
    fn plan_blocks(
        &self,
        segments: &[UnitSegment],
    ) -> (Vec<(usize, usize)>, Vec<PlanBlock>, ExpiredBlocks) {
        let mut layout: Vec<(usize, usize)> = segments
            .iter()
            .enumerate()
            .flat_map(|(seg, segment)| (0..segment.blocks.len()).map(move |blk| (seg, blk)))
            .collect();
        let mut expired = ExpiredBlocks::default();
        if let Some(ttl) = &self.ttl {
            // In segment order: the layout is not sorted yet.
            layout.retain(|&(seg, blk)| {
                let block = &segments[seg].blocks[blk];
                if !ttl.block_expired(block) {
                    return true;
                }
                expired.rows += block.row_count;
                if expired.segments.last() != Some(&seg) {
                    expired.segments.push(seg);
                }
                false
            });
        }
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
        let now = Utc::now();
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
                recent: is_recent(meta.create_on, now, self.newest_data_wait_secs),
            });
        }
        (layout, blocks, expired)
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
        deleted_rows: u64,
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
                extras.push(CompactExtraInfo {
                    segment_index,
                    unchanged_blocks,
                    virtual_schemas: local_schemas,
                    removed_segment_indexes: Vec::new(),
                    removed_segment_summary: Statistics::default(),
                    deleted_rows: 0,
                });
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
        // The first segment written carries what the unit removes. Every plan writes one,
        // unless the TTL dropped every block of the unit: an empty segment then carries it.
        if extras.is_empty()
            && deleted_rows > 0
            && let Some(segment_index) = removed_segment_indexes.pop()
        {
            extras.push(CompactExtraInfo {
                segment_index,
                unchanged_blocks: Vec::new(),
                virtual_schemas: Vec::new(),
                removed_segment_indexes: Vec::new(),
                removed_segment_summary: Statistics::default(),
                deleted_rows: 0,
            });
        }
        let first = extras
            .first_mut()
            .ok_or_else(|| ErrorCode::Internal("compact plan writes no segment"))?;
        first.removed_segment_indexes = removed_segment_indexes;
        first.removed_segment_summary = removed_segment_summary;
        first.deleted_rows = deleted_rows;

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

#[cfg(test)]
mod tests {
    use databend_storages_common_table_meta::meta::Compression;
    use databend_storages_common_table_meta::meta::SegmentInfo;
    use opendal::services::Memory;

    use super::*;

    fn segment(index: SegmentIndex, rows: u64) -> Result<UnitSegment> {
        let block = Arc::new(BlockMeta::new(
            rows,
            rows,
            rows,
            HashMap::new(),
            HashMap::new(),
            None,
            (format!("_b/{index}.parquet"), 0),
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
            Compression::Lz4,
            None,
        ));
        let summary = Statistics {
            row_count: rows,
            block_count: 1,
            ..Default::default()
        };
        let info = SegmentInfo::new(vec![block.clone()], summary);
        Ok(UnitSegment {
            index,
            info: Arc::new(CompactSegmentInfo::try_from(&info)?),
            blocks: vec![block],
        })
    }

    /// A segment whose blocks all expired stays in a unit only when its summary does not
    /// prove what the blocks prove. SQL cannot write such a summary.
    #[test]
    fn test_unit_the_ttl_empties_writes_an_empty_segment() -> Result<()> {
        let planner = UnitPlanner {
            dal: Operator::new(Memory::default())?.finish(),
            cache_policy: CachePolicy::DEFAULT,
            cluster_key_info: None,
            partition_key_count: 0,
            partition_key_id: None,
            thresholds: BlockThresholds::new(100, 1 << 40, 1 << 40, 4),
            virtual_column_layout_policy: Default::default(),
            column_defaults: Arc::new(ColumnDefaults::default()),
            newest_data_wait_secs: 0,
            ttl: None,
        };
        // The TTL dropped the blocks of both segments: no block is left to plan.
        let segments = vec![segment(7, 2)?, segment(3, 5)?];
        let plan = plan_unit(&[], segments.len(), false, &planner.thresholds, &[0, 1]);
        let parts = planner.place(&segments, &[], &[None, None], &plan, 7)?;

        let [part] = parts.as_slice() else {
            panic!("{} parts", parts.len());
        };
        let CompactBlockPartInfo::CompactExtraInfo(extra) = CompactBlockPartInfo::from_part(part)?
        else {
            panic!("the part is not a segment layout");
        };
        assert_eq!(extra.segment_index, 3);
        assert!(extra.unchanged_blocks.is_empty());
        assert_eq!(extra.removed_segment_indexes, vec![7]);
        assert_eq!(extra.removed_segment_summary.row_count, 7);
        assert_eq!(extra.deleted_rows, 7);
        Ok(())
    }
}
