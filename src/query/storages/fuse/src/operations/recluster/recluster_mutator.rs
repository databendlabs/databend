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

use std::cmp;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_base::runtime::GLOBAL_MEM_STAT;
use databend_common_base::runtime::Runtime;
use databend_common_base::runtime::execute_futures_in_parallel;
use databend_common_catalog::plan::ReclusterParts;
use databend_common_catalog::plan::ReclusterTask;
use databend_common_catalog::plan::ReclusterTaskKind;
use databend_common_catalog::plan::RetainedBlockMeta;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockSize;
use databend_common_expression::BlockThresholds;
use databend_common_expression::Expr;
use databend_common_expression::TableSchemaRef;
use databend_common_meta_app::schema::MAX_SEGMENT_LOCATIONS_PER_CLAIM;
use databend_common_sql::parse_cluster_keys;
use databend_common_storage::ColumnNodes;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::ClusterKeyInfo;
use databend_storages_common_table_meta::meta::CompactSegmentInfo;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::SegmentInfo;
use databend_storages_common_table_meta::meta::Statistics;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::table::ClusterType;
use fastrace::Span;
use fastrace::func_path;
use fastrace::future::FutureExt;
use log::debug;
use log::info;
use opendal::Operator;
use tokio::sync::Semaphore;

use super::linear_recluster::ReclusterDepthStats;
use crate::DEFAULT_RECLUSTER_DEPTH;
use crate::FUSE_OPT_KEY_RECLUSTER_DEPTH;
use crate::FuseTable;
use crate::MAX_RECLUSTER_DEPTH;
use crate::MIN_RECLUSTER_DEPTH;
use crate::SegmentLocation;
use crate::io::FuseCaches;
use crate::io::SegmentStatsReader;
use crate::io::VirtualColumnLayoutPlanner;
use crate::io::VirtualColumnLayoutPolicy;
use crate::operations::DeletedSegmentInfo;
use crate::operations::TtlDrop;
use crate::operations::common::BlockMetaIndex as BlockIndex;
use crate::operations::recluster::CandidateScore;
use crate::operations::recluster::LinearReclusterStrategy;
use crate::operations::recluster::ReclusterBlock;
use crate::operations::recluster::ReclusterBlockStats;
use crate::operations::recluster::ReclusterCandidateKind;
use crate::operations::recluster::ReclusterGroup;
use crate::operations::recluster::ReclusterMode;
use crate::operations::recluster::ReclusterProperties;
use crate::operations::recluster::ReclusterStrategy;
use crate::operations::recluster::ReclusterTaskBudget;
use crate::operations::recluster::ReclusterTaskCandidate;
use crate::operations::recluster::ScalarSlice;
use crate::operations::recluster::SelectedReclusterSegment;
use crate::operations::recluster::VECTOR_LEVEL_MIXED;
use crate::operations::recluster::task_candidate;
use crate::statistics::ColumnDefaults;
use crate::statistics::VectorClusterInfo;
use crate::statistics::partition_values;
use crate::statistics::reducers::merge_statistics_mut;
use crate::statistics::sort_by_cluster_stats;

/// Maximum recluster depth allowed when only two blocks remain.
/// For two-block layouts, repeated reclustering beyond this level
/// rarely improves data locality and may cause task churn.
const MAX_RECLUSTER_LEVEL_FOR_TWO_BLOCKS: i32 = 2;
/// Maximum recluster level allowed for candidate selection.
/// Blocks that reach this level have already been rewritten many times, so
/// keep them out of future recluster tasks to avoid unbounded level growth.
const MAX_RECLUSTER_LEVEL: i32 = 32;
const MAX_RECLUSTER_WINDOW_SEGMENTS: usize = MAX_SEGMENT_LOCATIONS_PER_CLAIM;
/// Hilbert MBR overlap is conservative, so execution never uses a threshold below 8.
const MIN_HILBERT_RECLUSTER_DEPTH: u64 = 8;
/// Maximum block count for applying the Linear small-table depth threshold.
const SMALL_TABLE_RECLUSTER_BLOCK_COUNT: u64 = 1000;
const MULTI_PEAK_LIMIT: usize = 4;
/// Bound scoring across singleton, full-run and shared-resource competitors.
const MAX_BATCH_GAIN_CALLS: usize = 11;

#[derive(Clone)]
struct PlannedLinearTask {
    group: ReclusterGroup,
    blocks: Vec<usize>,
    bytes: usize,
    max_depth: usize,
    average_depth: f64,
}

fn batch_identity(batch: &[PlannedLinearTask]) -> Vec<Vec<usize>> {
    let mut identity = batch
        .iter()
        .map(|task| {
            let mut blocks = task.blocks.clone();
            blocks.sort_unstable();
            blocks
        })
        .collect::<Vec<_>>();
    identity.sort_unstable();
    identity
}

fn push_unique_batch(
    batches: &mut Vec<Vec<PlannedLinearTask>>,
    identities: &mut HashSet<Vec<Vec<usize>>>,
    batch: Vec<PlannedLinearTask>,
    task_limit: usize,
) -> bool {
    if batch.is_empty() || batch.len() > task_limit {
        return false;
    }
    let mut used = HashSet::new();
    if !batch
        .iter()
        .flat_map(|task| task.blocks.iter())
        .all(|idx| used.insert(*idx))
    {
        return false;
    }
    if !identities.insert(batch_identity(&batch)) {
        return false;
    }
    batches.push(batch);
    true
}

/// Aggregated block-selection statistics for one scanned window.
#[derive(Clone, Copy, Default)]
pub(crate) struct ReclusterSelectionStats {
    pub(crate) scanned_blocks: usize,
    pub(crate) eligible_blocks: usize,
    pub(crate) skipped_negative_level_blocks: usize,
    pub(crate) skipped_terminal_level_blocks: usize,
    pub(crate) skipped_terminal_level_bytes: u64,
    pub(crate) level_0: usize,
    pub(crate) level_1_3: usize,
    pub(crate) level_4_8: usize,
    pub(crate) level_9_31: usize,
    pub(crate) level_ge_32: usize,
}

impl std::ops::AddAssign for ReclusterSelectionStats {
    fn add_assign(&mut self, other: Self) {
        self.scanned_blocks += other.scanned_blocks;
        self.eligible_blocks += other.eligible_blocks;
        self.skipped_negative_level_blocks += other.skipped_negative_level_blocks;
        self.skipped_terminal_level_blocks += other.skipped_terminal_level_blocks;
        self.skipped_terminal_level_bytes += other.skipped_terminal_level_bytes;
        self.level_0 += other.level_0;
        self.level_1_3 += other.level_1_3;
        self.level_4_8 += other.level_4_8;
        self.level_9_31 += other.level_9_31;
        self.level_ge_32 += other.level_ge_32;
    }
}

/// Rank resource-feasible, non-overlapping prefixes of the singleton seeds.
/// Estimated gains order proposals only; callers must score their actual joint gain.
fn shared_task_combinations(
    seeds: &[(PlannedLinearTask, i64)],
    budget: ReclusterTaskBudget,
    task_limit: usize,
) -> Vec<Vec<usize>> {
    let mut order = (0..seeds.len()).collect::<Vec<_>>();
    order.sort_by(|&left, &right| {
        seeds[right]
            .1
            .cmp(&seeds[left].1)
            .then_with(|| seeds[left].0.bytes.cmp(&seeds[right].0.bytes))
            .then_with(|| left.cmp(&right))
    });
    let mut combinations = Vec::new();
    let mut seen = HashSet::new();
    for start in 0..order.len() {
        let mut selected = Vec::new();
        let mut used = HashSet::new();
        for &idx in order.iter().cycle().skip(start).take(order.len()) {
            let task = &seeds[idx].0;
            if selected.len() >= task_limit {
                break;
            }
            if task.blocks.iter().any(|idx| used.contains(idx)) {
                continue;
            }
            selected.push(idx);
            if budget
                .assign(
                    selected
                        .iter()
                        .map(|&idx| (seeds[idx].0.bytes, ReclusterTaskKind::MergeBlocks)),
                )
                .is_none()
            {
                selected.pop();
                continue;
            }
            used.extend(task.blocks.iter().copied());
            if selected.len() < 2 {
                continue;
            }
            let mut indices = selected.clone();
            indices.sort_unstable();
            if !seen.insert(indices.clone()) {
                continue;
            }
            let Some(bytes) = indices
                .iter()
                .try_fold(0usize, |bytes, &idx| bytes.checked_add(seeds[idx].0.bytes))
            else {
                continue;
            };
            let estimate = indices
                .iter()
                .fold(0i64, |gain, &idx| gain.saturating_add(seeds[idx].1));
            combinations.push((estimate, bytes, indices));
        }
    }
    combinations.sort_by(|left, right| {
        right
            .0
            .cmp(&left.0)
            .then_with(|| left.1.cmp(&right.1))
            .then_with(|| left.2.len().cmp(&right.2.len()))
            .then_with(|| left.2.cmp(&right.2))
    });
    combinations
        .into_iter()
        .map(|(_, _, indices)| indices)
        .collect()
}

/// Candidate tasks plus cached segment metadata for one scanned window.
#[derive(Clone, Default)]
pub struct ReclusterCandidateWindow {
    // Window locations plus cached SegmentInfo for positions touched by candidates.
    pub(crate) segments: Vec<(Location, Option<Arc<SegmentInfo>>)>,
    pub(crate) tasks: Vec<ReclusterTaskCandidate>,
    pub(crate) selection_stats: ReclusterSelectionStats,
    // The tasks are one joint-gain winner and must be selected as a batch.
    pub(crate) atomic_tasks: bool,
    // The window's blocks fit in fewer segments: a selected rewrite task may also
    // repack the untouched segments, whose `SegmentInfo` is then cached as well.
    pub(crate) compact_segments: bool,
}

impl ReclusterCandidateWindow {
    /// Number of task candidates in this window.
    pub fn task_count(&self) -> usize {
        self.tasks.len()
    }

    /// Whether this window contains any rewrite or repack task.
    pub(crate) fn has_tasks(&self) -> bool {
        !self.tasks.is_empty()
    }

    /// Score of one task candidate by index.
    pub fn task_score(&self, task_idx: usize) -> CandidateScore {
        self.tasks[task_idx].score
    }

    /// Unique segment paths removed when the task is materialized.
    pub(crate) fn task_segment_locations(&self, task_idx: usize) -> HashSet<&str> {
        let task = &self.tasks[task_idx];
        if task.is_repack_only() {
            self.segments
                .iter()
                .filter(|(_, segment_info)| segment_info.is_some())
                .map(|(location, _)| location.0.as_str())
                .collect()
        } else {
            task.selected_blocks
                .iter()
                .map(|(window_pos, _)| self.segments[*window_pos].0.0.as_str())
                .collect()
        }
    }
}

/// Carry-over state reused across rounds of one `RECLUSTER FINAL` statement.
#[derive(Clone, Default)]
pub struct ReclusterFinalCarry {
    // State reused across rounds of one RECLUSTER FINAL statement.
    pub(crate) pending: Vec<ReclusterCandidateWindow>,
    // Next scan-range start in the latest snapshot. A successful task resets this to the current
    // range start so the next round can continue reclustering replacement segments.
    pub(crate) scan_cursor: usize,
    // Scan-range start where distributed range planning already confirmed no
    // range-sized wave exists; avoids rescanning the same clean/tail chunk on
    // subsequent fallback rounds until `scan_cursor` advances.
    pub(crate) range_exhausted_cursor: Option<usize>,
    // Disabled for the remainder of this FINAL statement after a runtime
    // lineage-gather fallback (e.g. session-dependent cluster key reordering
    // or page-by-page decode incompatibility), so retries use range shuffle.
    pub(crate) lineage_disabled: bool,
    // Disabled for the remainder of this statement after a source inverted-index
    // schema mismatch (e.g. older bundles written before `ALTER TABLE RENAME COLUMN`),
    // so retries rebuild inverted indexes from the current table schema.
    pub(crate) index_merge_disabled: bool,
    // Cached candidates must match this cluster key.
    pub(crate) cluster_key_id: u32,
    // Reuse block-meta decode workers across rounds of one FINAL statement.
    pub(crate) decode_runtime: Option<Arc<Runtime>>,
    // The full pass of a vector RECLUSTER FINAL (see `vector_final_plan`): the blocks
    // present when it starts, rewritten once together regardless of level, so new
    // data is mixed with older clustered blocks. Blocks written by this pass are not
    // in the set, which ends it.
    pub(crate) vector_full_pass: Option<Arc<HashSet<String>>>,
}

impl ReclusterFinalCarry {
    /// Starts the full pass of a vector RECLUSTER FINAL over `blocks`, scanning the
    /// table again from the start.
    pub fn start_vector_full_pass(&mut self, blocks: HashSet<String>) {
        self.reset();
        self.vector_full_pass = Some(Arc::new(blocks));
    }

    /// Forgets the scan state, keeping a started vector full pass and fallback state.
    pub fn reset(&mut self) {
        let (vector_full_pass, lineage_disabled, index_merge_disabled) = (
            self.vector_full_pass.take(),
            self.lineage_disabled,
            self.index_merge_disabled,
        );
        *self = Self::default();
        self.vector_full_pass = vector_full_pass;
        self.lineage_disabled = lineage_disabled;
        self.index_merge_disabled = index_merge_disabled;
    }

    /// `(windows, segments, blocks)` carried to the next round, for the memory logs: the
    /// windows keep the decoded metas of their segments.
    pub fn footprint(&self) -> (usize, usize, usize) {
        let mut segments = 0;
        let mut blocks = 0;
        for window in &self.pending {
            for (_, info) in &window.segments {
                if let Some(info) = info {
                    segments += 1;
                    blocks += info.blocks.len();
                }
            }
        }
        (self.pending.len(), segments, blocks)
    }

    /// Current segment scan cursor in the snapshot for progress reporting.
    pub fn scan_cursor(&self) -> usize {
        self.scan_cursor
    }

    /// Mark the current scan cursor as exhausted for distributed range planning
    /// so the next round falls back to spill-capable linear recluster.
    pub fn mark_range_exhausted(&mut self) {
        self.range_exhausted_cursor = Some(self.scan_cursor);
    }

    /// Disable key-first lineage gather for subsequent rounds of this FINAL
    /// statement so the planner falls back to range bucket shuffle.
    pub fn disable_lineage_gather(&mut self) {
        self.lineage_disabled = true;
    }

    /// Whether key-first lineage gather has been disabled for this FINAL statement.
    pub fn is_lineage_disabled(&self) -> bool {
        self.lineage_disabled
    }

    /// Disable inverted-index merge reuse for subsequent rounds/retries of this statement
    /// so indexes are rebuilt from the current table schema.
    pub fn disable_index_merge(&mut self) {
        self.index_merge_disabled = true;
    }

    /// Whether inverted-index merge reuse has been disabled for this statement.
    pub fn is_index_merge_disabled(&self) -> bool {
        self.index_merge_disabled
    }

    /// Lazily create or reuse the block-meta decode runtime for FINAL recluster.
    pub(crate) fn decode_runtime(&mut self, workers: usize) -> Result<Arc<Runtime>> {
        if self.decode_runtime.is_none() {
            self.decode_runtime = Some(Arc::new(Runtime::with_worker_threads(
                workers,
                Some("recluster-block-meta-worker".to_owned()),
            )?));
        }

        Ok(self.decode_runtime.as_ref().unwrap().clone())
    }
}

type ProbedSegment = (SegmentLocation, Arc<CompactSegmentInfo>);

/// Builds recluster candidate windows and materializes selected tasks.
#[derive(Clone)]
pub struct ReclusterMutator {
    pub(crate) ctx: Arc<dyn TableContext>,
    pub(crate) operator: Operator,
    pub(crate) schema: TableSchemaRef,
    // Per-executor probe target and task cap for strategies without shared placement.
    pub(crate) max_tasks: usize,
    // Batch placement shares input-byte and task-count limits per executor.
    pub(crate) task_budget: Option<ReclusterTaskBudget>,
    pub(crate) properties: ReclusterProperties,
    pub(super) strategy: Arc<dyn ReclusterStrategy>,
    pub(super) virtual_column_layout_policy: VirtualColumnLayoutPolicy,
    /// Completes the summaries of the removed segments from their blocks.
    pub(super) column_defaults: Arc<ColumnDefaults>,
    // `enable_recluster_compact_window_segments`, off for partitioned tables: the commit
    // groups the repacked blocks by partition after sorting them by the cluster key, so
    // the blocks of several partitions could make more segments, not fewer.
    pub(super) compact_window_segments: bool,
    ttl: Option<Arc<TtlDrop>>,
}

/// Whether `block_count` blocks in `segment_count` segments fit in fewer segments of
/// `block_per_segment` blocks.
pub(crate) fn fits_in_fewer_segments(
    block_count: usize,
    segment_count: usize,
    block_per_segment: usize,
) -> bool {
    block_count > 0
        && segment_count > 1
        && block_count.div_ceil(block_per_segment.max(1)) < segment_count
}

/// Caps the selected block bytes of one recluster task.
///
/// Takes the tighter of the node-global (`GLOBAL_MEM_STAT`) and query-local
/// remaining-memory views; logs when pressure shrinks the task below the
/// nominal `recluster_block_size`.
pub(super) fn recluster_memory_threshold(ctx: &dyn TableContext) -> Result<usize> {
    let settings = ctx.get_settings();
    let recluster_block_size = settings.get_recluster_block_size()? as usize;
    let max_memory_usage = settings.get_max_memory_usage()? as usize;
    // `max_memory_usage == 0` means memory usage is unlimited.
    if max_memory_usage == 0 {
        return Ok(recluster_block_size);
    }
    let global_memory_usage = GLOBAL_MEM_STAT.get_memory_usage();
    let query_memory_usage = ctx.get_max_node_memory_usage();
    // The tighter view wins: the larger of the two per-node usages.
    let memory_usage = global_memory_usage.max(query_memory_usage);
    let memory_budget = max_memory_usage.saturating_sub(memory_usage) * 30 / 100;
    if memory_budget == 0 {
        return Err(ErrorCode::MemoryExceedsLimit(format!(
            "Not enough memory for recluster: max_memory_usage = {}, global_used = {}, query_used = {}.",
            max_memory_usage, global_memory_usage, query_memory_usage
        )));
    }
    // Actual block sizes are checked during task selection.
    let memory_threshold = recluster_block_size.min(memory_budget);
    // Log only when pressure actually shrinks the task.
    if memory_threshold < recluster_block_size {
        info!(
            "recluster: memory pressure shrinks task threshold: max_memory_usage = {}, global_used = {}, query_used = {}, threshold = {}.",
            max_memory_usage, global_memory_usage, query_memory_usage, memory_threshold
        );
    }
    Ok(memory_threshold)
}

impl ReclusterMutator {
    /// Build a recluster mutator from table metadata and current snapshot state.
    pub fn try_create(
        table: &FuseTable,
        ctx: Arc<dyn TableContext>,
        snapshot: &TableSnapshot,
        mode: ReclusterMode,
    ) -> Result<Self> {
        let schema = table.schema_with_stream();
        let cluster_key_info = table
            .cluster_key_info()
            .expect("recluster requires cluster key metadata");
        let block_thresholds = table.get_block_thresholds();

        let configured_depth = table
            .get_table_info()
            .options()
            .get(FUSE_OPT_KEY_RECLUSTER_DEPTH)
            .map(|value| {
                value.parse::<u64>().map_err(|error| {
                    ErrorCode::InvalidArgument(format!(
                        "invalid {FUSE_OPT_KEY_RECLUSTER_DEPTH} value {value}: {error}"
                    ))
                })
            })
            .transpose()?;
        let depth_threshold = match (configured_depth, cluster_key_info.cluster_type) {
            (Some(depth), ClusterType::Hilbert) => depth.max(MIN_HILBERT_RECLUSTER_DEPTH),
            (Some(depth), ClusterType::Linear) => depth,
            (None, ClusterType::Linear)
                if snapshot.summary.block_count <= SMALL_TABLE_RECLUSTER_BLOCK_COUNT =>
            {
                MIN_RECLUSTER_DEPTH
            }
            _ => DEFAULT_RECLUSTER_DEPTH,
        } as f64;

        let memory_threshold = recluster_memory_threshold(ctx.as_ref())?;
        let mut max_tasks = 1;
        let cluster = ctx.get_cluster();
        if !cluster.is_empty() {
            max_tasks = cluster.nodes.len();
        }

        let Some(cluster_keys) = table.resolve_cluster_keys() else {
            return Err(ErrorCode::Internal(
                "recluster requires cluster key expressions",
            ));
        };
        let parsed_cluster_keys =
            parse_cluster_keys(ctx.clone(), Arc::new(table.clone()), cluster_keys)?;
        let (properties, strategy) = ReclusterProperties::try_create(
            table,
            &schema,
            parsed_cluster_keys,
            mode,
            depth_threshold,
            block_thresholds,
            cluster_key_info,
            memory_threshold,
            ctx.get_function_context()?,
        )?;

        let task_budget = if properties.cluster_key_info.cluster_type == ClusterType::Linear
            && strategy.supports_ordered_merge()
            && properties.split_sort_tasks
        {
            Some(ReclusterTaskBudget {
                nodes: max_tasks,
                // Workers serialize a batch when their local threads cannot run it in parallel.
                tasks_per_node: ReclusterTaskBudget::MAX_TASKS_PER_NODE,
                bytes_per_node: memory_threshold,
            })
        } else {
            None
        };
        let compact_window_segments = ctx
            .get_settings()
            .get_enable_recluster_compact_window_segments()?
            && properties.partition_key_count == 0;

        let column_defaults = Arc::new(ColumnDefaults::new(ctx.clone(), table.schema()));
        Ok(Self {
            ctx,
            operator: table.get_operator(),
            schema,
            max_tasks,
            task_budget,
            properties,
            strategy,
            virtual_column_layout_policy: table.virtual_column_layout_policy(),
            compact_window_segments,
            column_defaults,
            ttl: None,
        })
    }

    /// Restricts selection to the full pass of a vector RECLUSTER FINAL over
    /// `blocks`; see `ReclusterFinalCarry`.
    pub fn with_vector_full_pass(mut self, blocks: Option<Arc<HashSet<String>>>) -> Self {
        self.properties.vector_full_pass = blocks;
        self
    }

    /// Whether windows whose blocks fit in fewer segments are repacked as a whole
    /// (`enable_recluster_compact_window_segments`).
    pub(crate) fn compacts_window_segments(&self) -> bool {
        self.compact_window_segments
    }

    /// A window this round did not probe, as a window to repack if its blocks fit in fewer
    /// segments: its segment metas come from the summaries and block metas already read,
    /// without probing for tasks.
    pub(crate) fn compaction_window(
        &self,
        segments: Vec<SelectedReclusterSegment>,
    ) -> Result<Option<ReclusterCandidateWindow>> {
        let block_count = segments
            .iter()
            .map(|segment| segment.info.summary.block_count as usize)
            .sum();
        if !self.compact_window_segments
            || !fits_in_fewer_segments(
                block_count,
                segments.len(),
                self.properties.block_thresholds.block_per_segment,
            )
        {
            return Ok(None);
        }
        let segment_cache = FuseCaches::instance()
            .segments
            .with_policy(self.ctx.cache_policy());
        let segments = segments
            .into_iter()
            .map(|segment| {
                let location = segment.loc.location;
                let blocks =
                    segment_cache.block_metas(&location.0, || segment.info.block_metas())?;
                let info = SegmentInfo {
                    format_version: segment.info.format_version,
                    blocks: blocks.as_ref().clone(),
                    summary: segment.info.summary.clone(),
                };
                Ok((location, Some(Arc::new(info))))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Some(ReclusterCandidateWindow {
            segments,
            tasks: Vec::new(),
            selection_stats: ReclusterSelectionStats {
                scanned_blocks: block_count,
                ..Default::default()
            },
            atomic_tasks: false,
            compact_segments: true,
        }))
    }

    pub fn with_ttl(mut self, ttl: Option<Arc<TtlDrop>>) -> Self {
        self.ttl = ttl;
        self
    }

    #[async_backtrace::framed]
    pub(super) async fn split_expired_segments(
        &self,
        segments: Vec<ProbedSegment>,
        carry: &mut ReclusterFinalCarry,
        max_threads: usize,
    ) -> Result<(Vec<ProbedSegment>, Vec<DeletedSegmentInfo>)> {
        let Some(ttl) = &self.ttl else {
            return Ok((segments, Vec::new()));
        };
        let mut keep: Vec<bool> = segments
            .iter()
            .map(|(_, segment)| !ttl.segment_expiry_candidate(&segment.summary))
            .collect();
        let candidates: Vec<usize> = (0..keep.len()).filter(|&pos| !keep[pos]).collect();
        let mut expired = Vec::new();
        let mut checked = 0;
        // Only confirmed deletions count. FINAL revisits this range after a
        // nonempty round; keep scanning for ordinary tasks behind the backlog.
        while checked < candidates.len() && expired.len() < MAX_SEGMENT_LOCATIONS_PER_CLAIM {
            let end = candidates
                .len()
                .min(checked + MAX_SEGMENT_LOCATIONS_PER_CLAIM - expired.len());
            let batch = &candidates[checked..end];
            checked = end;
            let tasks = batch
                .iter()
                .map(|&pos| {
                    let segment = segments[pos].1.clone();
                    let ttl = ttl.clone();
                    let defaults = self.column_defaults.clone();
                    move |permit| {
                        async move {
                            let _permit = permit;
                            ttl.verify_expired_segment(&segment, &defaults)
                        }
                        .in_span(Span::enter_with_local_parent(func_path!()))
                    }
                })
                .collect::<Vec<_>>();
            let joint = carry
                .decode_runtime(max_threads)?
                .try_spawn_batch_with_owned_semaphore(
                    Arc::new(Semaphore::new(max_threads * 2)),
                    tasks,
                )
                .await?;
            for (&pos, summary) in batch
                .iter()
                .zip(futures::future::try_join_all(joint).await?)
            {
                match summary? {
                    Some(summary) => expired.push(DeletedSegmentInfo {
                        index: segments[pos].0.segment_idx,
                        summary,
                    }),
                    None => keep[pos] = true,
                }
            }
        }
        let live = segments
            .into_iter()
            .zip(keep)
            .filter_map(|(segment, keep)| keep.then_some(segment))
            .collect();
        Ok((live, expired))
    }

    fn block_expired(&self, block: &BlockMeta) -> bool {
        self.ttl
            .as_ref()
            .is_some_and(|ttl| ttl.block_expired(block))
    }

    /// Filter the candidate view, not the segment: block indexes still refer to the
    /// original metadata when we collect the blocks the rewrite leaves in place.
    pub(super) fn candidate_blocks<'a>(
        &self,
        segments: &'a [Vec<ReclusterBlock>],
    ) -> Vec<&'a ReclusterBlock> {
        let mut blocks = Vec::with_capacity(segments.iter().map(Vec::len).sum());
        blocks.extend(
            segments
                .iter()
                .flatten()
                .filter(|b| !self.block_expired(&b.meta)),
        );
        blocks
    }

    pub(super) fn needs_ttl_filter<'a>(
        &self,
        mut blocks: impl Iterator<Item = &'a Arc<BlockMeta>>,
    ) -> bool {
        self.ttl
            .as_ref()
            .is_some_and(|ttl| blocks.any(|block| ttl.block_may_have_expired_rows(block)))
    }

    /// Build a recluster mutator directly for tests.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        ctx: Arc<dyn TableContext>,
        operator: Operator,
        schema: TableSchemaRef,
        cluster_key_exprs: Vec<Expr<usize>>,
        depth_threshold: f64,
        block_thresholds: BlockThresholds,
        cluster_key_info: ClusterKeyInfo,
        partition_key_count: usize,
        max_tasks: usize,
        mode: ReclusterMode,
        vector_cluster_info: Option<VectorClusterInfo>,
    ) -> Self {
        let memory_threshold = ctx
            .get_settings()
            .get_recluster_block_size()
            .expect("get recluster_block_size setting for recluster mutator")
            as usize;
        let (properties, strategy) = ReclusterProperties::for_test(
            &schema,
            cluster_key_exprs,
            mode,
            depth_threshold,
            block_thresholds,
            cluster_key_info,
            partition_key_count,
            memory_threshold,
            vector_cluster_info,
        );
        let compact_window_segments = ctx
            .get_settings()
            .get_enable_recluster_compact_window_segments()
            .expect("get enable_recluster_compact_window_segments setting for recluster mutator")
            && properties.partition_key_count == 0;
        Self {
            ctx,
            operator,
            schema,
            max_tasks,
            task_budget: None,
            properties,
            strategy,
            virtual_column_layout_policy: Default::default(),
            compact_window_segments,
            column_defaults: Default::default(),
            ttl: None,
        }
    }

    /// Decode one selected segment window and build candidate tasks from it.
    #[async_backtrace::framed]
    pub async fn probe_candidate_window(
        &self,
        compact_segments: Vec<SelectedReclusterSegment>,
        task_limit: usize,
        decode_runtime: Arc<Runtime>,
        decode_semaphore: Arc<Semaphore>,
    ) -> Result<ReclusterCandidateWindow> {
        debug_assert!(task_limit > 0);
        // Read blocks once; materialization reuses cached selected SegmentInfo.
        let mut blocks_by_segment = self
            .gather_blocks(&compact_segments, decode_runtime, decode_semaphore)
            .await?;
        let blocks = self.candidate_blocks(&blocks_by_segment);
        let live_block_count = blocks.len();
        let mut candidate_window = ReclusterCandidateWindow {
            segments: compact_segments
                .iter()
                .map(|s| (s.loc.location.clone(), None))
                .collect(),
            tasks: Vec::new(),
            selection_stats: self.selection_stats(&blocks),
            atomic_tasks: false,
            compact_segments: false,
        };
        let mut selected_window_positions = vec![false; compact_segments.len()];

        // Persisted Linear also covers vector clustering. Only scalar inputs use
        // joint-gain selection; other strategies retain their own geometry.
        let scalar_linear = self.properties.cluster_key_info.cluster_type == ClusterType::Linear
            && self.strategy.supports_ordered_merge();
        let tasks = if scalar_linear {
            match self.build_linear_window_tasks(&blocks, task_limit)? {
                Some(tasks) => tasks,
                None => self.build_tasks(
                    &blocks,
                    self.task_budget
                        .map_or(task_limit, |budget| task_limit.min(budget.nodes)),
                )?,
            }
        } else {
            self.build_tasks(&blocks, task_limit)?
        };
        // Prepared scalar groups use the same joint-gain selector. Keep their
        // winners intact across window selection as well.
        candidate_window.atomic_tasks = scalar_linear && !tasks.is_empty();

        for candidate in &tasks {
            for (window_pos, _) in &candidate.selected_blocks {
                selected_window_positions[*window_pos] = true;
            }
        }
        candidate_window.tasks = tasks;

        let selected_segment_count = compact_segments.len();
        let compactable = fits_in_fewer_segments(
            live_block_count,
            selected_segment_count,
            self.properties.block_thresholds.block_per_segment,
        );
        // Repacked as a whole window, whether a task of it is selected or not, instead of
        // as a repack-only candidate, which takes a task slot.
        let compact = compactable && self.compact_window_segments;
        if candidate_window.tasks.is_empty() && !compact {
            let all_original_stats = blocks
                .iter()
                .all(|block| matches!(block.stats, ReclusterBlockStats::Original));
            let unordered = || {
                blocks.windows(2).any(|window| {
                    sort_by_cluster_stats(
                        Some(window[0].stats()),
                        Some(window[1].stats()),
                        self.properties.cluster_key_info.cluster_key_id(),
                    ) == cmp::Ordering::Greater
                })
            };
            let unordered_repack = self.properties.mode == ReclusterMode::Conservative
                && all_original_stats
                && unordered();
            if compactable || unordered_repack {
                // Repack-only candidate removes segments without rewrite tasks.
                selected_window_positions.fill(true);
                candidate_window.tasks.push(ReclusterTaskCandidate {
                    score: CandidateScore {
                        selected_total_bytes: 0,
                        max_depth: 0,
                        average_depth: 0.0,
                    },
                    kind: ReclusterCandidateKind::Repack,
                    selected_blocks: Vec::new(),
                    base_level: 0,
                    input_level_stats: Vec::new(),
                    task_kind: ReclusterTaskKind::SortBlocks,
                });
            } else {
                return Ok(candidate_window);
            }
        }
        if compact {
            // Cache every segment so that the window can be repacked in a later commit.
            selected_window_positions.fill(true);
            candidate_window.compact_segments = true;
        }

        for (window_pos, selected) in selected_window_positions.into_iter().enumerate() {
            if !selected {
                continue;
            }
            let info = &compact_segments[window_pos].info;
            let blocks = blocks_by_segment[window_pos]
                .drain(..)
                .map(|block| block.meta)
                .collect::<Vec<_>>();
            candidate_window.segments[window_pos].1 = Some(Arc::new(SegmentInfo {
                format_version: info.format_version,
                blocks,
                summary: info.summary.clone(),
            }));
        }

        Ok(candidate_window)
    }

    pub(super) fn bin_blocks_into_groups<'a>(
        &self,
        blocks: &[&'a ReclusterBlock],
    ) -> BTreeMap<(ReclusterGroup, ScalarSlice<'a>), Vec<usize>> {
        let mut groups = BTreeMap::new();
        for (idx, block) in blocks.iter().enumerate() {
            let level = block.stats().level;
            if level < 0 {
                continue;
            }
            let group = if let Some(full_pass) = &self.properties.vector_full_pass {
                // The full pass rewrites the blocks present when it started, in one
                // group whose output (the group level + 1) is `VECTOR_LEVEL_MIXED`, so
                // levels stay bounded. A level group, in every mode: the aggressive
                // low-maturity group would take the output level from the levels of
                // the blocks.
                if !full_pass.contains(&block.meta.location.0) {
                    continue;
                }
                ReclusterGroup::Level(VECTOR_LEVEL_MIXED - 1)
            } else if level >= MAX_RECLUSTER_LEVEL {
                // Terminal-level blocks are excluded from further rewrite tasks.
                continue;
            } else {
                ReclusterGroup::assign(level, self.properties.mode)
            };
            let partition = if self.properties.partition_key_count == 0 {
                &[][..]
            } else if let Some(partition) = partition_values(
                block.meta.partition_stats.as_ref(),
                self.properties.partition_key_count,
                self.properties.partition_key_id,
            ) {
                partition
            } else {
                continue;
            };
            groups
                .entry((group, ScalarSlice(partition)))
                .or_insert_with(Vec::new)
                .push(idx);
        }
        groups
    }

    /// Whether recluster rewrites `indices`, blocks of one group, together only because they
    /// are small: two or more blocks that fit one block and the memory budget. A level-0
    /// group must also add up to a full block: compaction merges level-0 blocks that do not,
    /// and recluster writing a block that is still not full would only rewrite it again.
    fn merges_small_blocks(
        &self,
        group: ReclusterGroup,
        indices: &[usize],
        blocks: &[&ReclusterBlock],
    ) -> bool {
        if indices.len() < 2 {
            return false;
        }
        let size: BlockSize = indices.iter().map(|&idx| blocks[idx].meta.size()).sum();
        let thresholds = &self.properties.block_thresholds;
        thresholds.fits(size)
            && size.bytes <= self.properties.memory_threshold
            && (group != ReclusterGroup::Level(0) || thresholds.is_full(size))
    }

    /// Select a bounded joint-gain winner that can be placed on the executors.
    /// Resource-aware batches compete with singleton tasks under shared budgets.
    /// `None` requests compact/sort preparation, not an alternative overlap selector.
    fn build_linear_window_tasks(
        &self,
        blocks: &[&ReclusterBlock],
        task_limit: usize,
    ) -> Result<Option<Vec<ReclusterTaskCandidate>>> {
        if blocks.iter().any(|block| {
            matches!(block.stats, ReclusterBlockStats::Normalized(_))
                || block.stats().min().len() != self.properties.scalar_cluster_key_types.len()
                || block.stats().max().len() != self.properties.scalar_cluster_key_types.len()
        }) {
            return Ok(None);
        }

        let groups = self.bin_blocks_into_groups(blocks);
        if groups.iter().any(|((group, _), indices)| {
            if indices.len() == 2
                && indices
                    .iter()
                    .all(|idx| blocks[*idx].stats().level >= MAX_RECLUSTER_LEVEL_FOR_TWO_BLOCKS)
            {
                return false;
            }
            self.merges_small_blocks(*group, indices, blocks)
        }) {
            return Ok(None);
        }
        Self::plan_linear_tasks(
            &self.properties,
            blocks,
            groups
                .into_iter()
                .map(|((group, _), indices)| (group, indices)),
            self.task_budget,
            task_limit,
        )
        .map(Some)
    }

    /// Joint-gain selection for whole Linear windows and prepared groups.
    pub(super) fn plan_linear_tasks(
        properties: &ReclusterProperties,
        blocks: &[&ReclusterBlock],
        block_groups: impl IntoIterator<Item = (ReclusterGroup, Vec<usize>)>,
        task_budget: Option<ReclusterTaskBudget>,
        task_limit: usize,
    ) -> Result<Vec<ReclusterTaskCandidate>> {
        // Scan closed intervals in the same order used for joint gain.
        let (ranges, points) =
            ReclusterDepthStats::index_blocks(blocks, &properties.scalar_cluster_key_types)?;
        let mut groups = Vec::new();
        let mut peaks = Vec::new();
        for (group, indices) in block_groups {
            if indices.len() < 2
                || indices.len() == 2
                    && indices
                        .iter()
                        .all(|idx| blocks[*idx].stats().level >= MAX_RECLUSTER_LEVEL_FOR_TWO_BLOCKS)
            {
                continue;
            }
            let bounds = indices.iter().map(|&idx| Some(ranges[idx]));
            let Some(scan) = LinearReclusterStrategy::scan_ranges(properties, group, bounds) else {
                continue;
            };
            let group_idx = groups.len();
            for &(peak, height, width) in &scan.peaks {
                peaks.push((group_idx, peak, height, width));
            }
            groups.push((group, indices, scan));
        }
        peaks.sort_by(|left, right| {
            right
                .2
                .cmp(&left.2)
                .then_with(|| right.3.cmp(&left.3))
                .then_with(|| {
                    let left_group = groups[left.0].0;
                    let right_group = groups[right.0].0;
                    (left_group, left.1).cmp(&(right_group, right.1))
                })
        });
        let selected_peaks = &peaks[..peaks.len().min(MULTI_PEAK_LIMIT)];
        let stats = ReclusterDepthStats::create(blocks, ranges, points);
        let make_tasks = |group_idx: usize,
                          peak: usize,
                          height: usize,
                          centered: bool,
                          contiguous: bool,
                          limit: usize| {
            let (group, indices, scan) = &groups[group_idx];
            scan.peak_packs(
                peak,
                centered,
                contiguous,
                limit,
                indices,
                blocks,
                properties.memory_threshold,
            )
            .into_iter()
            .filter(|(selected, bytes)| {
                !stats.only_moves_boundaries(selected, *bytes, &properties.block_thresholds)
            })
            .map(|(selected, bytes)| PlannedLinearTask {
                group: *group,
                blocks: selected,
                bytes,
                max_depth: height,
                average_depth: scan.average_depth,
            })
            .collect::<Vec<_>>()
        };

        let mut spread = Vec::with_capacity(MULTI_PEAK_LIMIT);
        for (rank, &(group_idx, peak, height, _)) in peaks.iter().enumerate() {
            let quota =
                MULTI_PEAK_LIMIT / peaks.len() + usize::from(rank < MULTI_PEAK_LIMIT % peaks.len());
            if quota == 0 {
                break;
            }
            spread.extend(make_tasks(
                group_idx,
                peak,
                height,
                true,
                false,
                quota.div_ceil(2),
            ));
            spread.extend(make_tasks(group_idx, peak, height, false, false, quota / 2));
        }

        let mut batches: Vec<Vec<PlannedLinearTask>> = Vec::new();
        let mut identities = HashSet::new();

        // Shared-node exploration retains singleton seeds. Strategies without
        // shared placement (for example MV aggregation) compare complete runs.
        let focus_limit = if task_budget.is_some() { 1 } else { task_limit };
        let spread_task_count = focus_limit.min(spread.len());
        let mut full_spread = false;
        for mask in 1usize..(1usize << spread.len()) {
            if mask.count_ones() as usize != spread_task_count {
                continue;
            }
            full_spread |= push_unique_batch(
                &mut batches,
                &mut identities,
                spread
                    .iter()
                    .enumerate()
                    .filter(|(idx, _)| mask & (1 << idx) != 0)
                    .map(|(_, task)| task.clone())
                    .collect(),
                task_limit,
            );
        }
        if !full_spread && task_budget.is_none() {
            for task in &spread {
                push_unique_batch(
                    &mut batches,
                    &mut identities,
                    vec![task.clone()],
                    task_limit,
                );
            }
        }

        // Vertical focus: one complete original-order contiguous run per
        // leading peak, plus one centered run at the main peak. Packing is
        // prefix-stable: shared-budget planning reuses each run's first task
        // as its singleton.
        let run_limit = task_budget.map_or(task_limit, |budget| task_limit.min(budget.nodes));
        let mut focus_runs = Vec::new();
        let mut first_groups = Vec::new();
        for &(group_idx, peak, height, _) in selected_peaks {
            let tasks = make_tasks(group_idx, peak, height, false, true, run_limit);
            if task_budget.is_none()
                && let Some(first) = tasks.first()
            {
                first_groups.push(first.clone());
            }
            focus_runs.push(tasks);
        }
        if let Some(&(group_idx, peak, height, _)) = selected_peaks.first() {
            focus_runs.push(make_tasks(group_idx, peak, height, true, false, run_limit));
        }
        if task_budget.is_some() {
            for tasks in &focus_runs {
                if let Some(first) = tasks.first() {
                    push_unique_batch(
                        &mut batches,
                        &mut identities,
                        vec![first.clone()],
                        task_limit,
                    );
                }
            }
        } else {
            for tasks in focus_runs.drain(..) {
                push_unique_batch(&mut batches, &mut identities, tasks, task_limit);
            }
        }

        // Mixed focus/exploration fills only the remaining bounded score slots.
        'cross: for count in 2..=task_limit.min(first_groups.len()) {
            for mask in 1usize..(1usize << first_groups.len()) {
                if mask.count_ones() as usize != count {
                    continue;
                }
                push_unique_batch(
                    &mut batches,
                    &mut identities,
                    first_groups
                        .iter()
                        .enumerate()
                        .filter(|(idx, _)| mask & (1 << idx) != 0)
                        .map(|(_, task)| task.clone())
                        .collect(),
                    task_limit,
                );
                if batches.len() >= MAX_BATCH_GAIN_CALLS {
                    break 'cross;
                }
            }
        }
        let mut extra_singletons = Vec::new();
        if let Some(budget) = task_budget {
            // Reserve scores for every feasible full-run competitor as well as
            // shared-resource proposals before choosing the singleton seeds.
            let mut unique_runs = Vec::new();
            // Register full-run identities only after all singleton identities,
            // preserving the original deduplication and scoring order.
            for tasks in focus_runs {
                push_unique_batch(&mut unique_runs, &mut identities, tasks, task_limit);
            }
            unique_runs.retain(|batch| {
                batch.len() > 1
                    && budget
                        .assign(
                            batch
                                .iter()
                                .map(|task| (task.bytes, ReclusterTaskKind::MergeBlocks)),
                        )
                        .is_some()
            });
            batches.retain(|batch| {
                budget
                    .assign(
                        batch
                            .iter()
                            .map(|task| (task.bytes, ReclusterTaskKind::MergeBlocks)),
                    )
                    .is_some()
            });
            // Up to five full runs leave at least the four spread singletons
            // and two joint-gain probes within the existing eleven-score cap.
            let shared_scores = if task_limit >= 2 { 2 } else { 0 };
            let singleton_scores =
                MAX_BATCH_GAIN_CALLS.saturating_sub(unique_runs.len() + shared_scores);
            if batches.len() > singleton_scores {
                extra_singletons = batches.split_off(singleton_scores);
            }
            batches.extend(unique_runs);
        }
        batches.truncate(MAX_BATCH_GAIN_CALLS);

        let mut best_gain = 0i64;
        let mut best_bytes = usize::MAX;
        let mut best = Vec::new();
        let mut gain_calls = batches.len();
        // Candidate deduplication is complete. Deferred batches must not be
        // treated as scored, so reuse the set only after clearing its entries.
        let mut scored_batches = identities;
        scored_batches.clear();
        let mut seeds = Vec::new();
        for batch in batches {
            let gain = stats.gain(batch.iter().map(|task| task.blocks.as_slice()), properties)?;
            scored_batches.insert(batch_identity(&batch));
            // Non-positive singletons may still improve a batch's joint gain.
            if task_budget.is_some() && batch.len() == 1 {
                seeds.push((batch[0].clone(), gain));
            }
            let bytes = batch.iter().map(|task| task.bytes).sum();
            if gain > best_gain
                || gain == best_gain
                    && gain > 0
                    && (bytes < best_bytes || bytes == best_bytes && batch.len() < best.len())
            {
                best_gain = gain;
                best_bytes = bytes;
                best = batch;
            }
        }

        if let Some(budget) = task_budget.filter(|_| task_limit >= 2) {
            let combinations = shared_task_combinations(&seeds, budget, task_limit);
            // Full runs have already been scored. Try shared-resource proposals
            // first, then recover singleton scores if no unique combinations remain.
            let proposals = combinations
                .into_iter()
                .map(|indices| {
                    indices
                        .into_iter()
                        .map(|idx| seeds[idx].0.clone())
                        .collect::<Vec<_>>()
                })
                .chain(extra_singletons);
            for batch in proposals {
                if gain_calls >= MAX_BATCH_GAIN_CALLS {
                    break;
                }
                let Some(bytes) = batch
                    .iter()
                    .try_fold(0usize, |bytes, task| bytes.checked_add(task.bytes))
                else {
                    continue;
                };
                if !scored_batches.insert(batch_identity(&batch)) {
                    continue;
                }
                let gain =
                    stats.gain(batch.iter().map(|task| task.blocks.as_slice()), properties)?;
                gain_calls += 1;
                if gain <= 0 {
                    continue;
                }
                if gain > best_gain
                    || gain == best_gain
                        && (bytes < best_bytes || bytes == best_bytes && batch.len() < best.len())
                {
                    best_gain = gain;
                    best_bytes = bytes;
                    best = batch;
                }
            }
        }

        // Construct physical candidate metadata only for the winning batch.
        let selected_bytes = if best.is_empty() { 0 } else { best_bytes };
        let tasks = best
            .into_iter()
            .map(|task| {
                task_candidate(
                    properties,
                    ReclusterCandidateKind::Depth,
                    task.group,
                    CandidateScore {
                        selected_total_bytes: task.bytes,
                        max_depth: task.max_depth.min(task.blocks.len()),
                        average_depth: task.average_depth,
                    },
                    &task.blocks,
                    blocks,
                )
            })
            .collect::<Vec<_>>();
        debug!(
            event = "recluster.dynamic_linear_planned",
            peaks = peaks.len(),
            gain_calls = gain_calls,
            task_budget :? = task_budget,
            batch_gain = best_gain,
            tasks = tasks.len(),
            bytes = selected_bytes;
            "Dynamic linear window planned"
        );
        Ok(tasks)
    }

    /// Bin block indices into recluster groups and build rewrite-task
    /// candidates. This reuses the already decoded block metas in this window;
    /// it only builds in-memory groups and runs candidate selection, without
    /// extra pruning or IO.
    fn build_tasks(
        &self,
        blocks: &[&ReclusterBlock],
        task_limit: usize,
    ) -> Result<Vec<ReclusterTaskCandidate>> {
        let blocks_map = self.bin_blocks_into_groups(blocks);
        let mut tasks: Vec<ReclusterTaskCandidate> = Vec::new();
        let mut deferred_candidates = Vec::new();
        let large_task_bytes_threshold = self.large_task_bytes_threshold();
        for ((group, _), indices) in blocks_map {
            if tasks.len() >= task_limit {
                break;
            }
            let remaining_task_limit = task_limit - tasks.len();
            let candidates = self.build_recluster_task_candidates_for_indices(
                group,
                indices,
                blocks,
                remaining_task_limit,
            )?;

            // Defer and backfill each scalar group's joint winner intact.
            // Non-linear strategy candidates remain independent.
            let batches = if self.strategy.supports_ordered_merge() {
                vec![candidates]
            } else {
                candidates.into_iter().map(|task| vec![task]).collect()
            };
            for batch in batches {
                if batch.is_empty() {
                    continue;
                }
                let defer = batch.iter().all(|candidate| {
                    candidate.score.selected_total_bytes < large_task_bytes_threshold
                        && (candidate.score.max_depth as f64)
                            < 4.0 * self.properties.depth_threshold
                });
                if defer {
                    deferred_candidates.push(batch);
                } else {
                    tasks.extend(batch);
                }
            }
        }

        if tasks.len() < task_limit {
            deferred_candidates.sort_by(|left, right| right[0].score.cmp_desc(&left[0].score));
            for batch in deferred_candidates {
                if batch.len() <= task_limit - tasks.len() {
                    tasks.extend(batch);
                }
            }
        }

        Ok(tasks)
    }

    fn selection_stats(&self, blocks: &[&ReclusterBlock]) -> ReclusterSelectionStats {
        let mut stats = ReclusterSelectionStats {
            scanned_blocks: blocks.len(),
            ..Default::default()
        };
        for block in blocks {
            let level = block.stats().level;
            match level {
                i32::MIN..=-1 => stats.skipped_negative_level_blocks += 1,
                0 => stats.level_0 += 1,
                1..=3 => stats.level_1_3 += 1,
                4..=8 => stats.level_4_8 += 1,
                9..=31 => stats.level_9_31 += 1,
                _ => stats.level_ge_32 += 1,
            }
            if level >= MAX_RECLUSTER_LEVEL {
                stats.skipped_terminal_level_blocks += 1;
                stats.skipped_terminal_level_bytes += block.meta.block_size;
            } else if level >= 0 {
                stats.eligible_blocks += 1;
            }
        }
        stats
    }

    /// Size parallel outputs from the winning inputs' closed intervals (starts before ends).
    fn merge_overlap_depth<'a>(
        &self,
        blocks: impl ExactSizeIterator<Item = &'a BlockMeta>,
    ) -> Result<usize> {
        let mut events = Vec::with_capacity(2 * blocks.len());
        for block in blocks {
            let Some(stats) = block.cluster_stats.as_ref().filter(|stats| {
                self.strategy
                    .can_reuse_cluster_stats(&self.properties, stats)
            }) else {
                return Err(ErrorCode::Internal(
                    "MergeBlocks requires sources ordered by the current cluster key",
                ));
            };
            let (min, max) = (ScalarSlice(stats.min()), ScalarSlice(stats.max()));
            if min > max {
                return Err(ErrorCode::Internal("Invalid recluster block range"));
            }
            events.push((min, false));
            events.push((max, true));
        }
        events.sort_unstable();
        let (mut depth, mut peak) = (0usize, 0usize);
        for (_, end) in events {
            if end {
                depth -= 1;
            } else {
                depth += 1;
                peak = peak.max(depth);
            }
        }
        Ok(peak)
    }

    /// Convert selected in-memory candidates into physical recluster parts.
    pub async fn materialize_task_candidates(
        &self,
        live_segments: &HashMap<&Location, usize>,
        selected: Vec<(ReclusterCandidateWindow, Vec<usize>)>,
    ) -> Result<(u64, ReclusterParts)> {
        if selected.is_empty() {
            return Ok((0, ReclusterParts::default()));
        }

        let arrow_schema = self.schema.as_ref().into();
        let column_nodes = ColumnNodes::new_from_schema(&arrow_schema, Some(&self.schema));
        let mut selected_block_keys = HashSet::new();
        let mut removed_segment_infos: HashMap<usize, Arc<SegmentInfo>> = HashMap::new();
        let mut tasks = Vec::new();
        let mut selected_block_count = 0u64;

        for (window, task_indices) in selected {
            for task_idx in task_indices {
                let candidate = &window.tasks[task_idx];

                if candidate.selected_blocks.is_empty() {
                    // Repack-only path: remove cached segments and keep their blocks.
                    for (location, segment_info) in &window.segments {
                        let Some(segment_info) = segment_info else {
                            continue;
                        };
                        let current_segment_idx = live_segments[location];
                        selected_block_count += segment_info.blocks.len() as u64;
                        removed_segment_infos
                            .entry(current_segment_idx)
                            .or_insert_with(|| segment_info.clone());
                    }
                    continue;
                }

                let mut block_metas = Vec::with_capacity(candidate.selected_block_count());
                let mut total_rows = 0usize;
                let mut total_bytes = 0usize;
                let mut total_compressed = 0usize;

                for (window_pos, block_indices) in &candidate.selected_blocks {
                    let (location, segment_info) = &window.segments[*window_pos];
                    let current_segment_idx = live_segments[location];
                    let segment_info = segment_info
                        .as_ref()
                        .expect("selected segment should be cached");
                    removed_segment_infos
                        .entry(current_segment_idx)
                        .or_insert_with(|| segment_info.clone());
                    for &block_idx in block_indices {
                        let block_meta = segment_info.blocks[block_idx].clone();
                        if !selected_block_keys.insert((current_segment_idx, block_idx)) {
                            return Err(ErrorCode::Internal(
                                "Shared input block in recluster task batch",
                            ));
                        }
                        total_rows += block_meta.row_count as usize;
                        total_bytes += block_meta.block_size as usize;
                        total_compressed += block_meta.file_size as usize;
                        block_metas.push((None, block_meta));
                    }
                }

                let overlap_depth = if candidate.task_kind == ReclusterTaskKind::MergeBlocks {
                    self.merge_overlap_depth(block_metas.iter().map(|(_, meta)| meta.as_ref()))?
                } else {
                    candidate.score.max_depth
                };

                let (stats, parts) = FuseTable::to_partitions(
                    Some(&self.schema),
                    &block_metas,
                    &column_nodes,
                    None,
                    None,
                );
                let mut planner =
                    VirtualColumnLayoutPlanner::create(self.virtual_column_layout_policy);
                for (window_pos, block_indices) in &candidate.selected_blocks {
                    let segment_info = window.segments[*window_pos].1.as_ref().unwrap();
                    planner.add_blocks(
                        segment_info.summary.virtual_segment_schema.as_ref(),
                        block_indices
                            .iter()
                            .map(|block_idx| segment_info.blocks[*block_idx].as_ref()),
                    );
                }
                let virtual_column_layout = planner.build();
                // Filter only the tasks whose blocks may hold expired rows.
                let ttl_filter = self.needs_ttl_filter(block_metas.iter().map(|(_, block)| block));
                tasks.push(ReclusterTask {
                    parts,
                    stats,
                    total_rows,
                    total_bytes,
                    total_compressed,
                    level: candidate.base_level,
                    input_level_stats: candidate.input_level_stats.clone(),
                    kind: candidate.task_kind,
                    overlap_depth,
                    virtual_column_layout,
                    ttl_filter,
                    inverted_index_sources: match self
                        .ctx
                        .get_settings()
                        .get_enable_recluster_inverted_index_merge()?
                    {
                        true => block_metas
                            .iter()
                            .map(|(_, block)| {
                                block.inverted_index_metas.clone().unwrap_or_default()
                            })
                            .collect(),
                        false => vec![],
                    },
                });
                selected_block_count += block_metas.len() as u64;
            }
            if window.compact_segments {
                // Repack the untouched segments together with the touched ones: all of
                // their blocks are retained.
                for (location, segment_info) in &window.segments {
                    if let Some(segment_info) = segment_info {
                        removed_segment_infos
                            .entry(live_segments[location])
                            .or_insert_with(|| segment_info.clone());
                    }
                }
            }
        }

        if removed_segment_infos.is_empty() {
            return Ok((0, ReclusterParts::default()));
        }

        let mut removed_segment_indexes = removed_segment_infos.keys().copied().collect::<Vec<_>>();
        removed_segment_indexes.sort_unstable_by(|a, b| b.cmp(a));

        let cluster_key_info = Some(&self.properties.cluster_key_info);
        let mut removed_segment_summary = Statistics::default();
        for segment_info in removed_segment_infos.values() {
            // Summary still comes from SegmentInfo, not normalized cached blocks.
            merge_statistics_mut(
                &mut removed_segment_summary,
                &self
                    .column_defaults
                    .segment_summary(&segment_info.summary, &segment_info.blocks),
                cluster_key_info,
            );
        }

        let mut virtual_schemas = Vec::new();
        let mut retained = Vec::new();
        let mut deleted_rows = 0;
        for (segment_idx, segment) in removed_segment_infos {
            let indices = self.retained_block_indices(
                &segment,
                |idx| selected_block_keys.contains(&(segment_idx, idx)),
                &mut deleted_rows,
            );
            if indices.is_empty() {
                continue;
            }
            // Carry the schema index with its segment instead of deriving it from read order.
            let virtual_schema_index = virtual_schemas.len();
            virtual_schemas.push(segment.summary.virtual_segment_schema.clone().map(Arc::new));
            retained.push((virtual_schema_index, segment, indices));
        }
        let remained_blocks = self.gather_retained_blocks(retained).await?;

        let task_batches = self
            .task_budget
            .filter(|_| !tasks.is_empty())
            .map(|budget| {
                budget
                    .assign(tasks.iter().map(|task| (task.total_bytes, task.kind)))
                    .ok_or_else(|| {
                        ErrorCode::Internal(
                            "Selected recluster tasks have no resource-feasible placement",
                        )
                    })
            })
            .transpose()?;

        Ok((selected_block_count, ReclusterParts {
            tasks,
            task_batches,
            remained_blocks,
            virtual_schemas,
            removed_segment_indexes,
            removed_segment_summary,
            deleted_rows,
        }))
    }

    /// The segment is replaced: its expired blocks go away with it. Selected blocks
    /// report their own row deletions at execution time.
    pub(super) fn retained_block_indices(
        &self,
        segment: &SegmentInfo,
        selected: impl Fn(usize) -> bool,
        deleted_rows: &mut u64,
    ) -> Vec<usize> {
        let mut indices = Vec::with_capacity(segment.blocks.len());
        for (idx, block) in segment.blocks.iter().enumerate() {
            if selected(idx) {
                continue;
            }
            if self.block_expired(block) {
                *deleted_rows += block.row_count;
            } else {
                indices.push(idx);
            }
        }
        indices
    }

    /// Drop whole expired segments within the claim capacity the selected tasks leave.
    pub(super) fn drop_expired_segments(
        &self,
        expired: Vec<DeletedSegmentInfo>,
        removed_indexes: &mut Vec<usize>,
        removed_summary: &mut Statistics,
    ) -> u64 {
        let capacity = MAX_SEGMENT_LOCATIONS_PER_CLAIM.saturating_sub(removed_indexes.len());
        if expired.is_empty() || capacity == 0 {
            return 0;
        }
        let mut deleted_rows = 0;
        let cluster_key_info = Some(&self.properties.cluster_key_info);
        for DeletedSegmentInfo { index, summary } in expired.into_iter().take(capacity) {
            debug_assert!(!removed_indexes.contains(&index));
            removed_indexes.push(index);
            deleted_rows += summary.row_count;
            merge_statistics_mut(removed_summary, &summary, cluster_key_info);
        }
        removed_indexes.sort_unstable_by(|a, b| b.cmp(a));
        deleted_rows
    }

    // Capture group selection time in tracing without duplicating strategy summaries.
    #[fastrace::trace]
    fn build_recluster_task_candidates_for_indices(
        &self,
        group: ReclusterGroup,
        indices: Vec<usize>,
        blocks: &[&ReclusterBlock],
        task_limit: usize,
    ) -> Result<Vec<ReclusterTaskCandidate>> {
        debug_assert!(task_limit > 0);
        let indices = self
            .strategy
            .eligible_blocks(&self.properties, indices, blocks);
        let block_count = indices.len();
        // The full pass of a vector RECLUSTER FINAL rewrites every block it holds
        // once, whatever their level and also alone, so that new data mixes with all
        // of them and none stays unmixed (see `VectorReclusterStrategy`).
        let full_pass = self.properties.vector_full_pass.is_some();
        if block_count < 2 && !self.properties.split_sort_tasks && !full_pass {
            return Ok(Vec::new());
        }
        if block_count == 2
            && !full_pass
            && indices
                .iter()
                .all(|idx| blocks[*idx].stats().level >= MAX_RECLUSTER_LEVEL_FOR_TWO_BLOCKS)
        {
            debug!(
                "recluster: candidate selection group={} block_count={} skip_reason=high_level_two_blocks",
                group, block_count,
            );
            return Ok(Vec::new());
        }

        // Physical small-block compaction intentionally takes precedence over strategy-specific
        // overlap depth gates. A compactable group is rewritten even when its strategy depth
        // is below the recluster threshold, so RECLUSTER also converges fragmented layouts.
        if self.merges_small_blocks(group, &indices, blocks) {
            let total_bytes: u64 = indices.iter().map(|&idx| blocks[idx].meta.block_size).sum();
            let score = CandidateScore {
                selected_total_bytes: total_bytes as usize,
                max_depth: block_count,
                average_depth: block_count as f64,
            };
            return Ok(vec![task_candidate(
                &self.properties,
                ReclusterCandidateKind::Depth,
                group,
                score,
                &indices,
                blocks,
            )]);
        }

        if self.properties.split_sort_tasks
            && indices
                .iter()
                .any(|idx| matches!(blocks[*idx].stats, ReclusterBlockStats::Normalized(_)))
        {
            // Pack unordered blocks from the same partition and base level into
            // sort tasks. Only ordered blocks enter merge selection.
            let (ordered, unordered): (Vec<_>, Vec<_>) = indices
                .into_iter()
                .partition(|idx| matches!(blocks[*idx].stats, ReclusterBlockStats::Original));
            let bins = self.pack_unordered_blocks(unordered, blocks, task_limit);
            let mut candidates = Vec::with_capacity(bins.len());
            for (indices, bytes) in bins {
                candidates.push(task_candidate(
                    &self.properties,
                    ReclusterCandidateKind::Depth,
                    group,
                    CandidateScore {
                        selected_total_bytes: bytes,
                        max_depth: 1,
                        average_depth: 1.0,
                    },
                    &indices,
                    blocks,
                ));
            }
            let remaining = task_limit - candidates.len();
            if ordered.len() >= 2 && remaining > 0 {
                // Reserve sort preparation slots before selecting an indivisible
                // joint winner from the ordered subset. Never truncate it later.
                candidates.extend(self.build_recluster_task_candidates_for_indices(
                    group, ordered, blocks, remaining,
                )?);
            }
            candidates.sort_by(|left, right| right.score.cmp_desc(&left.score));
            return Ok(candidates);
        }

        if block_count < 2 && !full_pass {
            return Ok(Vec::new());
        }
        self.strategy
            .fetch_task_candidates(&self.properties, group, &indices, blocks, task_limit)
    }

    /// Pack unordered blocks into byte-bounded tasks within one candidate group.
    /// Place the largest blocks first on the least loaded task so tasks from
    /// a single large window can still use all executors.
    fn pack_unordered_blocks(
        &self,
        mut indices: Vec<usize>,
        blocks: &[&ReclusterBlock],
        task_limit: usize,
    ) -> Vec<(Vec<usize>, usize)> {
        let block_bytes = |idx: usize| blocks[idx].meta.block_size as usize;
        let memory = self.properties.memory_threshold;
        indices.retain(|&idx| block_bytes(idx) <= memory);
        indices.sort_by_key(|&idx| std::cmp::Reverse(block_bytes(idx)));
        let mut pending = indices.into_iter();
        let mut bins = pending
            .by_ref()
            .take(task_limit)
            .map(|idx| (vec![idx], block_bytes(idx)))
            .collect::<Vec<_>>();
        for idx in pending {
            let bytes = block_bytes(idx);
            let (indices, total_bytes) = bins.iter_mut().min_by_key(|bin| bin.1).unwrap();
            if bytes <= memory.saturating_sub(*total_bytes) {
                indices.push(idx);
                *total_bytes += bytes;
            }
        }
        bins
    }

    /// Fast-path acceptance for very deep, sufficiently large candidates.
    pub(crate) fn passes_early_accept(&self, candidate: &ReclusterTaskCandidate) -> bool {
        let mature_gate = (2.0 * self.properties.depth_threshold).min(MAX_RECLUSTER_DEPTH as f64);
        let early_accept_depth = (mature_gate + 1.0).max(self.properties.depth_threshold * 4.0);
        let min_task_bytes = self.large_task_bytes_threshold();
        candidate.score.max_depth as f64 >= early_accept_depth
            && candidate.score.selected_total_bytes >= min_task_bytes
    }

    fn large_task_bytes_threshold(&self) -> usize {
        self.properties.memory_threshold.saturating_mul(3) / 4
    }

    /// Group segments by partition before selecting strategy-specific windows, then split oversized
    /// windows evenly to bound the metadata decoded by each candidate probe.
    pub fn select_segments(
        &self,
        compact_segments: &[ProbedSegment],
        window_len: usize,
    ) -> Result<Vec<Vec<SelectedReclusterSegment>>> {
        let windows = if self.properties.partition_key_count == 0 {
            self.strategy
                .select_segments(&self.properties, compact_segments, window_len)?
        } else {
            let mut segments_by_partition = BTreeMap::new();
            for (location, segment) in compact_segments {
                let Some(partition) = partition_values(
                    segment.summary.partition_stats.as_ref(),
                    self.properties.partition_key_count,
                    self.properties.partition_key_id,
                ) else {
                    continue;
                };
                segments_by_partition
                    .entry(ScalarSlice(partition))
                    .or_insert_with(Vec::new)
                    .push((location.clone(), segment.clone()));
            }

            let mut windows = Vec::new();
            for segments in segments_by_partition.into_values() {
                windows.extend(self.strategy.select_segments(
                    &self.properties,
                    &segments,
                    window_len,
                )?);
            }
            windows
        };

        // Several segments can start at the same key and overshoot a sweep cut.
        let cap = self
            .properties
            .max_window_segments
            .unwrap_or(MAX_RECLUSTER_WINDOW_SEGMENTS);
        let mut split_windows = Vec::with_capacity(windows.len());
        for window in windows {
            let segment_count = window.len();
            let window_count = segment_count.div_ceil(cap);
            if window_count <= 1 {
                split_windows.push(window);
                continue;
            }

            let base_window_len = segment_count / window_count;
            let larger_windows = segment_count % window_count;
            let mut segments = window.into_iter();
            for window_idx in 0..window_count {
                let window_len = base_window_len + usize::from(window_idx < larger_windows);
                split_windows.push(segments.by_ref().take(window_len).collect());
            }
            debug!(
                "recluster: split oversized candidate window segments={} windows={} max_window_segments={}",
                segment_count, window_count, cap,
            );
        }
        Ok(split_windows)
    }

    #[async_backtrace::framed]
    pub(super) async fn gather_blocks(
        &self,
        segments: &[SelectedReclusterSegment],
        decode_runtime: Arc<Runtime>,
        decode_semaphore: Arc<Semaphore>,
    ) -> Result<Vec<Vec<ReclusterBlock>>> {
        let segment_cache = FuseCaches::instance()
            .segments
            .with_policy(self.ctx.cache_policy());
        let tasks = segments.iter().cloned().map(|segment| {
            let segment_cache = segment_cache.clone();
            move |permit| {
                async move {
                    let _permit = permit;
                    segment_cache
                        .block_metas(&segment.loc.location.0, || segment.info.block_metas())
                }
                .in_span(Span::enter_with_local_parent(func_path!()))
            }
        });

        let joint = decode_runtime
            .try_spawn_batch_with_owned_semaphore(decode_semaphore, tasks)
            .await?;
        let segment_block_metas = futures::future::try_join_all(joint)
            .await?
            .into_iter()
            .collect::<Result<Vec<_>>>()?;
        // try_join_all preserves window order, not the snapshot segment indices.
        let mut blocks_by_segment = Vec::with_capacity(segments.len());
        for (segment_idx, block_metas) in segment_block_metas.into_iter().enumerate() {
            let mut segment_blocks = Vec::with_capacity(block_metas.len());
            for (block_idx, block_meta) in block_metas.iter().enumerate() {
                let stats = if block_meta.cluster_stats.as_ref().is_some_and(|stats| {
                    self.strategy
                        .can_reuse_cluster_stats(&self.properties, stats)
                }) {
                    ReclusterBlockStats::Original
                } else {
                    ReclusterBlockStats::Normalized(self.strategy.build_cluster_stats(
                        &self.properties,
                        block_meta.cluster_stats.as_ref(),
                        &block_meta.col_stats,
                        block_meta.row_count,
                    ))
                };
                segment_blocks.push(ReclusterBlock {
                    index: BlockIndex {
                        segment_idx,
                        block_idx,
                    },
                    meta: block_meta.clone(),
                    stats,
                });
            }
            blocks_by_segment.push(segment_blocks);
        }
        Ok(blocks_by_segment)
    }

    #[async_backtrace::framed]
    pub(super) async fn gather_retained_blocks(
        &self,
        retained: Vec<(usize, Arc<SegmentInfo>, Vec<usize>)>,
    ) -> Result<Vec<RetainedBlockMeta>> {
        if retained.is_empty() {
            return Ok(Vec::new());
        }

        let tasks = retained
            .into_iter()
            .map(|(virtual_schema_index, segment, indices)| {
                let dal = self.operator.clone();
                let policy = self.ctx.cache_policy();
                async move {
                    let stats = if let Some((loc, ver)) = segment.summary.additional_stats_loc() {
                        let reader = SegmentStatsReader::new(dal);
                        let stats = FuseCaches::instance()
                            .segments
                            .with_policy(policy)
                            .get_stats(&reader, (loc, ver))
                            .await?;
                        let mut stats = Arc::unwrap_or_clone(stats);
                        stats.align_to_blocks(segment.blocks.len())?;
                        Some(stats)
                    } else {
                        None
                    };
                    Ok(indices
                        .into_iter()
                        .map(|index| RetainedBlockMeta {
                            block_meta: segment.blocks[index].clone(),
                            hll: stats
                                .as_ref()
                                .and_then(|stats| stats.block_hlls.get(index))
                                .cloned(),
                            top_n: stats
                                .as_ref()
                                .and_then(|stats| stats.block_top_ns.get(index))
                                .cloned(),
                            virtual_schema_index,
                        })
                        .collect::<Vec<_>>())
                }
                .in_span(Span::enter_with_local_parent(func_path!()))
            });

        let thread_nums = self.ctx.get_settings().get_max_threads()? as usize;

        let joint = execute_futures_in_parallel(
            tasks,
            thread_nums,
            thread_nums * 2,
            "convert-segments-worker".to_owned(),
        )
        .await?;
        Ok(joint
            .into_iter()
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect())
    }
}
