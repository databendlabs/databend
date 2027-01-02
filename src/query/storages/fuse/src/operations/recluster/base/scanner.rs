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

//! Shared metadata scanning, partition windowing, TTL segment splitting, retained-block
//! HLL/TopN preservation, and pipeline serialization tail for all recluster layouts.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Instant;

use databend_common_base::runtime::GLOBAL_MEM_STAT;
use databend_common_base::runtime::Runtime;
use databend_common_base::runtime::execute_futures_in_parallel;
use databend_common_catalog::plan::ClusterLevelLogStats;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::RetainedBlockMeta;
use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockSize;
use databend_common_expression::BlockThresholds;
use databend_common_expression::Expr;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::types::DataType;
use databend_common_meta_app::schema::MAX_SEGMENT_LOCATIONS_PER_CLAIM;
use databend_common_metrics::storage::metrics_inc_recluster_build_task_milliseconds;
use databend_common_metrics::storage::metrics_inc_recluster_segment_nums_scheduled;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_sql::BloomIndexColumns;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_storage::ColumnNodes;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::ClusterKeyInfo;
use databend_storages_common_table_meta::meta::ClusterStatistics;
use databend_storages_common_table_meta::meta::CompactSegmentInfo;
use databend_storages_common_table_meta::meta::SegmentInfo;
use databend_storages_common_table_meta::meta::Statistics;
use databend_storages_common_table_meta::meta::StatisticsOfColumns;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::meta::VirtualSegmentSchema;
use databend_storages_common_table_meta::table::ClusterType;
use fastrace::Span;
use fastrace::func_path;
use fastrace::future::FutureExt;
use log::debug;
use log::info;
use log::warn;
use opendal::Operator;
use tokio::sync::Semaphore;

use super::index_merge::ReclusterIndexMergeState;
use super::index_merge::TransformReclusterIndexMerge;
use crate::DEFAULT_RECLUSTER_DEPTH;
use crate::FUSE_OPT_KEY_RECLUSTER_DEPTH;
use crate::FuseTable;
use crate::MAX_RECLUSTER_DEPTH;
use crate::MIN_RECLUSTER_DEPTH;
use crate::SegmentLocation;
use crate::io::FuseCaches;
use crate::io::SegmentStatsReader;
use crate::io::TableFileOwner;
use crate::io::VirtualColumnLayoutPlanner;
use crate::io::VirtualColumnLayoutPolicy;
use crate::operations::DeletedSegmentInfo;
use crate::operations::TransformSerializeBlock;
use crate::operations::TtlDrop;
use crate::operations::common::BlockMetaIndex;
use crate::operations::recluster::vector::VECTOR_LEVEL_MIXED;
use crate::pruning::PruningContext;
use crate::pruning::SegmentPruner;
use crate::statistics::ColumnDefaults;
use crate::statistics::PreparedClusterKeyExpr;
use crate::statistics::cluster_key_types_for_depth;
use crate::statistics::cluster_stats_from_col_stats;
use crate::statistics::effective_cluster_level;
use crate::statistics::partition_values;
use crate::statistics::prepare_cluster_key_exprs;
use crate::statistics::reducers::merge_statistics_mut;
use crate::statistics::sort_by_cluster_stats;

pub const DEFAULT_RECLUSTER_SEGMENT_LIMIT: usize = 1024;
pub const DEFAULT_MIN_RECLUSTER_SEGMENT_WINDOW: usize = 32;
/// Hard upper bound on segments decoded in a single candidate window.
pub const MAX_RECLUSTER_WINDOW_SEGMENTS: usize = MAX_SEGMENT_LOCATIONS_PER_CLAIM;
/// Level 2 and above will not merge only 2 blocks to prevent small-gain churn.
pub const MAX_RECLUSTER_LEVEL_FOR_TWO_BLOCKS: i32 = 2;
pub const MAX_RECLUSTER_LEVEL: i32 = 32;
pub const LOW_MATURITY_MAX_LEVEL: i32 = 3;
/// Hilbert MBR overlap is conservative, so execution never uses a threshold below 8.
pub const MIN_HILBERT_RECLUSTER_DEPTH: u64 = 8;
/// Maximum block count for applying the scalar small-table depth threshold.
pub const SMALL_TABLE_RECLUSTER_BLOCK_COUNT: u64 = 1000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReclusterMode {
    Conservative,
    Aggressive,
}

#[derive(Clone)]
pub struct SelectedReclusterSegment {
    pub loc: SegmentLocation,
    pub info: Arc<CompactSegmentInfo>,
}

pub type ProbedSegment = (SegmentLocation, Arc<CompactSegmentInfo>);

/// Lexicographic NULLS LAST ordering wrapper around `Scalar` slices for partition/cluster bounds.
#[derive(Clone, Copy, Debug)]
pub struct ScalarSlice<'a>(pub &'a [Scalar]);

impl PartialEq for ScalarSlice<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for ScalarSlice<'_> {}

impl PartialOrd for ScalarSlice<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ScalarSlice<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0
            .iter()
            .map(Scalar::as_ref)
            .cmp(other.0.iter().map(Scalar::as_ref))
    }
}

/// Whether `block.meta.cluster_stats` already certifies row order for the current cluster key.
#[derive(Clone, Debug)]
pub enum ReclusterBlockStats {
    Original,
    Normalized(ClusterStatistics),
}

#[derive(Clone)]
pub struct ReclusterBlock {
    pub index: BlockMetaIndex,
    pub meta: Arc<BlockMeta>,
    pub stats: ReclusterBlockStats,
}

impl ReclusterBlock {
    pub fn stats(&self) -> &ClusterStatistics {
        match &self.stats {
            ReclusterBlockStats::Original => self
                .meta
                .cluster_stats
                .as_ref()
                .expect("Original cluster stats requires block cluster_stats"),
            ReclusterBlockStats::Normalized(stats) => stats,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReclusterGroup {
    /// A single level forms its own group.
    Level(i32),
    /// Aggressive mode groups the low mature levels 1 through 3.
    LowMaturity,
}

impl Ord for ReclusterGroup {
    fn cmp(&self, other: &Self) -> Ordering {
        let key = |group: &Self| match group {
            Self::Level(level) => (*level, 0),
            Self::LowMaturity => (1, 1),
        };
        key(self).cmp(&key(other))
    }
}

impl PartialOrd for ReclusterGroup {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl fmt::Display for ReclusterGroup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Level(level) => write!(f, "{level}"),
            Self::LowMaturity => f.write_str("1-3"),
        }
    }
}

impl ReclusterGroup {
    pub fn assign(level: i32, mode: ReclusterMode) -> Self {
        match mode {
            ReclusterMode::Aggressive if (1..=LOW_MATURITY_MAX_LEVEL).contains(&level) => {
                Self::LowMaturity
            }
            _ => Self::Level(level),
        }
    }

    pub fn base_level(self, selected: &[usize], blocks: &[&ReclusterBlock]) -> i32 {
        match self {
            Self::Level(level) => level,
            Self::LowMaturity => {
                let max_level = selected
                    .iter()
                    .map(|idx| blocks[*idx].stats().level)
                    .max()
                    .unwrap_or(0);
                if max_level <= 1 {
                    return max_level;
                }
                let total_size: u64 = selected
                    .iter()
                    .map(|idx| blocks[*idx].meta.block_size)
                    .sum();
                let max_level_size: u64 = selected
                    .iter()
                    .filter(|idx| blocks[**idx].stats().level == max_level)
                    .map(|idx| blocks[*idx].meta.block_size)
                    .sum();
                if max_level_size * 2 >= total_size {
                    max_level
                } else {
                    max_level - 1
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct CandidateScore {
    pub selected_total_bytes: usize,
    pub max_depth: usize,
    pub average_depth: f64,
}

impl CandidateScore {
    pub fn cmp_desc(&self, other: &Self) -> Ordering {
        self.max_depth
            .cmp(&other.max_depth)
            .then_with(|| self.average_depth.total_cmp(&other.average_depth))
            .then_with(|| self.selected_total_bytes.cmp(&other.selected_total_bytes))
    }
}

/// Selected task block group for single-node-per-task layouts (Hilbert and Vector).
#[derive(Clone, Debug)]
pub struct TaskBlockSelection {
    pub group: ReclusterGroup,
    pub score: CandidateScore,
    pub block_indices: Vec<BlockMetaIndex>,
    pub bytes: usize,
    pub level: i32,
    pub input_level_stats: Vec<ClusterLevelLogStats>,
}

impl TaskBlockSelection {
    pub fn is_repack_only(&self) -> bool {
        self.block_indices.is_empty()
    }
}

pub fn build_task_selection(
    group: ReclusterGroup,
    score: CandidateScore,
    selected_positions: &[usize],
    blocks: &[&ReclusterBlock],
) -> TaskBlockSelection {
    let mut block_indices = Vec::with_capacity(selected_positions.len());
    let mut bytes = 0usize;
    let mut level_stats: BTreeMap<Option<i32>, ClusterLevelLogStats> = BTreeMap::new();
    for &pos in selected_positions {
        let block = blocks[pos];
        block_indices.push(block.index.clone());
        bytes = bytes.saturating_add(block.meta.block_size as usize);
        ClusterLevelLogStats::accumulate(&mut level_stats, block.meta.as_ref());
    }
    TaskBlockSelection {
        group,
        score,
        block_indices,
        bytes,
        level: group.base_level(selected_positions, blocks),
        input_level_stats: level_stats.into_values().collect(),
    }
}

pub fn passes_depth_gate(depth_threshold: f64, average_depth: f64, max_depth: usize) -> bool {
    let mature_gate = (2.0 * depth_threshold).min(MAX_RECLUSTER_DEPTH as f64);
    average_depth > depth_threshold || max_depth as f64 >= mature_gate
}

pub const MAX_RANGE_BUDGET_SHIFT: u8 = 4;

/// Statement-scoped carry state across `RECLUSTER FINAL` rounds and retryable fallbacks.
#[derive(Default)]
pub struct ReclusterCarry {
    pub(crate) scan_cursor: usize,
    pub(crate) cluster_key_id: u32,
    decode_runtime: Option<(usize, Arc<Runtime>)>,
    /// Blocks participating in the full pass of a vector `RECLUSTER FINAL`.
    pub(crate) vector_full_pass: Option<Arc<HashSet<String>>>,
    /// The node can rewrite the blocks of the full pass in one round.
    pub(crate) vector_global: bool,
    /// Latched on `INVERTED_INDEX_MERGE_SCHEMA_MISMATCH` to rebuild indexes on retry.
    pub(crate) index_merge_disabled: bool,
    /// Latched on `RECLUSTER_LINEAGE_FALLBACK` to bypass lineage gather on retry.
    pub(crate) lineage_disabled: bool,
    /// In-memory wave halving shift (`0..=4`) applied after `RECLUSTER_RANGE_BUCKET_OVERFLOW`.
    pub(crate) range_budget_shift: u8,
}

impl ReclusterCarry {
    pub fn reset(&mut self) {
        self.scan_cursor = 0;
    }

    /// Copy of the round-spanning carry flags with `scan_cursor` reset to 0, used to
    /// probe whether work remains when `claimed_segments` hid all candidates.
    pub fn clone_for_probe(&self) -> Self {
        Self {
            scan_cursor: 0,
            cluster_key_id: self.cluster_key_id,
            decode_runtime: self.decode_runtime.clone(),
            vector_full_pass: self.vector_full_pass.clone(),
            vector_global: self.vector_global,
            index_merge_disabled: self.index_merge_disabled,
            lineage_disabled: self.lineage_disabled,
            range_budget_shift: self.range_budget_shift,
        }
    }

    pub fn scan_cursor(&self) -> usize {
        self.scan_cursor
    }

    pub fn sync_cluster_key(&mut self, ck_id: u32) {
        if self.cluster_key_id != ck_id {
            self.scan_cursor = 0;
            self.cluster_key_id = ck_id;
        }
    }

    pub fn disable_index_merge(&mut self) {
        self.index_merge_disabled = true;
    }

    pub fn is_index_merge_disabled(&self) -> bool {
        self.index_merge_disabled
    }

    pub fn disable_lineage_gather(&mut self) {
        self.lineage_disabled = true;
    }

    pub fn is_lineage_disabled(&self) -> bool {
        self.lineage_disabled
    }

    pub fn range_budget_shift(&self) -> u8 {
        self.range_budget_shift
    }

    pub fn can_shrink_range_wave(&self) -> bool {
        self.range_budget_shift < MAX_RANGE_BUDGET_SHIFT
    }

    pub fn shrink_range_wave(&mut self) -> bool {
        if self.can_shrink_range_wave() {
            self.range_budget_shift += 1;
            true
        } else {
            false
        }
    }

    pub fn on_round_committed(&mut self) {
        self.range_budget_shift = self.range_budget_shift.saturating_sub(1);
    }

    pub fn start_vector_full_pass(&mut self, blocks: HashSet<String>) {
        self.vector_full_pass = Some(Arc::new(blocks));
    }

    pub fn enable_vector_global(&mut self) {
        self.vector_global = true;
    }

    pub fn vector_full_pass(&self) -> Option<&Arc<HashSet<String>>> {
        self.vector_full_pass.as_ref()
    }

    pub(crate) fn decode_runtime(&mut self, max_threads: usize) -> Result<Arc<Runtime>> {
        let worker_threads = max_threads.max(1);
        if let Some((threads, runtime)) = &self.decode_runtime
            && *threads == worker_threads
        {
            return Ok(runtime.clone());
        }
        let runtime = Arc::new(Runtime::with_worker_threads(
            worker_threads,
            Some("recluster-decode-blocks-worker".to_owned()),
        )?);
        self.decode_runtime = Some((worker_threads, runtime.clone()));
        Ok(runtime)
    }
}

/// Shared commit sidecar metadata produced by every recluster planner (`Range`, `Hilbert`, `Vector`).
#[derive(Clone)]
pub struct ReclusterCommitMeta {
    pub virtual_column_layout: Option<VirtualColumnLayout>,
    pub remained_blocks: Vec<RetainedBlockMeta>,
    pub virtual_schemas: Vec<Option<Arc<VirtualSegmentSchema>>>,
    pub removed_segment_indexes: Vec<usize>,
    pub removed_segment_summary: Statistics,
    pub deleted_rows: u64,
    pub snapshot: Arc<TableSnapshot>,
}

/// Single-executor task payload for Hilbert and Vector recluster rounds.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct NodeTaskPlan {
    pub parts: Partitions,
    pub stats: PartStatistics,
    pub total_rows: usize,
    pub total_bytes: usize,
    pub total_compressed: usize,
    pub level: i32,
    #[serde(default)]
    pub input_level_stats: Vec<ClusterLevelLogStats>,
    pub virtual_column_layout: Option<VirtualColumnLayout>,
    pub ttl_filter: bool,
    /// The task rewrites all blocks of a vector full pass, with regions of the whole table.
    #[serde(default)]
    pub vector_global: bool,
}

/// Plan for a task-sharded recluster round (Hilbert, Vector, or metadata-only repack/TTL drop).
#[derive(Clone)]
pub struct TaskReclusterPlan {
    pub tasks: Vec<NodeTaskPlan>,
    pub commit: ReclusterCommitMeta,
}

impl TaskReclusterPlan {
    pub fn is_empty(&self) -> bool {
        self.tasks.is_empty()
            && self.commit.remained_blocks.is_empty()
            && self.commit.removed_segment_indexes.is_empty()
    }
}

/// Probed window holding decoded blocks and candidate task selections.
pub struct ProbedTaskWindow {
    pub segments: Vec<SelectedReclusterSegment>,
    pub blocks_by_seg: Vec<Vec<ReclusterBlock>>,
    pub tasks: Vec<TaskBlockSelection>,
}

/// Immutable planning properties resolved for one table snapshot and session context.
#[derive(Clone)]
pub struct ReclusterProperties {
    pub block_thresholds: BlockThresholds,
    pub cluster_key_info: ClusterKeyInfo,
    pub is_vector: bool,
    pub scalar_cluster_key_types: Vec<DataType>,
    pub(crate) prepared_cluster_key_exprs: Vec<PreparedClusterKeyExpr>,
    pub func_ctx: FunctionContext,
    pub partition_key_count: usize,
    pub partition_key_id: Option<u32>,
    pub depth_threshold: f64,
    pub memory_threshold: usize,
    pub max_tasks: usize,
    pub mode: ReclusterMode,
    pub max_window_segments: Option<usize>,
    pub vector_full_pass: Option<Arc<HashSet<String>>>,
}

/// Caps the selected block bytes of one recluster task under node/query memory pressure.
pub fn recluster_memory_threshold(ctx: &dyn TableContext) -> Result<usize> {
    let settings = ctx.get_settings();
    let recluster_block_size = settings.get_recluster_block_size()? as usize;
    let max_memory_usage = settings.get_max_memory_usage()? as usize;
    if max_memory_usage == 0 {
        return Ok(recluster_block_size);
    }
    let global_memory_usage = GLOBAL_MEM_STAT.get_memory_usage();
    let query_memory_usage = ctx.get_max_node_memory_usage();
    let memory_usage = global_memory_usage.max(query_memory_usage);
    let memory_budget = max_memory_usage.saturating_sub(memory_usage) * 30 / 100;
    if memory_budget == 0 {
        return Err(ErrorCode::MemoryExceedsLimit(format!(
            "Not enough memory for recluster: max_memory_usage = {}, global_used = {}, query_used = {}.",
            max_memory_usage, global_memory_usage, query_memory_usage
        )));
    }
    let memory_threshold = recluster_block_size.min(memory_budget);
    if memory_threshold < recluster_block_size {
        info!(
            "recluster: memory pressure shrinks task threshold: max_memory_usage = {}, global_used = {}, query_used = {}, threshold = {}.",
            max_memory_usage, global_memory_usage, query_memory_usage, memory_threshold
        );
    }
    Ok(memory_threshold)
}

/// Shared metadata scanner and commit-sidecar builder used by `Range`, `Hilbert`, and `Vector`.
#[derive(Clone)]
pub struct ReclusterScanner {
    pub ctx: Arc<dyn TableContext>,
    pub operator: Operator,
    pub schema: TableSchemaRef,
    pub column_defaults: Arc<ColumnDefaults>,
    pub virtual_column_layout_policy: VirtualColumnLayoutPolicy,
    pub properties: ReclusterProperties,
    pub ttl: Option<Arc<TtlDrop>>,
}

impl ReclusterScanner {
    pub fn try_create(
        table: &FuseTable,
        ctx: Arc<dyn TableContext>,
        snapshot: &TableSnapshot,
        mode: ReclusterMode,
        cluster_key_exprs: Vec<Expr<usize>>,
        is_vector: bool,
    ) -> Result<Self> {
        let cluster_key_info = table.cluster_key_info().ok_or_else(|| {
            ErrorCode::Internal("Unclustered table cannot create ReclusterScanner")
        })?;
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
        let cluster = ctx.get_cluster();
        let max_tasks = if cluster.is_empty() {
            1
        } else {
            cluster.nodes.len().max(1)
        };
        let schema = table.schema_with_stream();
        let column_defaults = Arc::new(ColumnDefaults::new(ctx.clone(), table.schema()));
        let mut s = Self::new_with_threshold(
            ctx,
            table.get_operator(),
            schema,
            cluster_key_exprs,
            is_vector,
            depth_threshold,
            memory_threshold,
            table.get_block_thresholds(),
            cluster_key_info,
            table.partition_key_count(),
            table.partition_key_id(),
            max_tasks,
            mode,
        )?;
        s.column_defaults = column_defaults;
        s.virtual_column_layout_policy = table.virtual_column_layout_policy();
        Ok(s)
    }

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
        partition_key_id: Option<u32>,
        max_tasks: usize,
        mode: ReclusterMode,
    ) -> Result<Self> {
        let is_vector = cluster_key_exprs
            .iter()
            .any(|e| matches!(e.data_type().remove_nullable(), DataType::Vector(_)));
        let memory_threshold = ctx.get_settings().get_recluster_block_size()? as usize;
        Self::new_with_threshold(
            ctx,
            operator,
            schema,
            cluster_key_exprs,
            is_vector,
            depth_threshold,
            memory_threshold,
            block_thresholds,
            cluster_key_info,
            partition_key_count,
            partition_key_id,
            max_tasks,
            mode,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_with_threshold(
        ctx: Arc<dyn TableContext>,
        operator: Operator,
        schema: TableSchemaRef,
        mut cluster_key_exprs: Vec<Expr<usize>>,
        is_vector: bool,
        depth_threshold: f64,
        memory_threshold: usize,
        block_thresholds: BlockThresholds,
        cluster_key_info: ClusterKeyInfo,
        partition_key_count: usize,
        partition_key_id: Option<u32>,
        max_tasks: usize,
        mode: ReclusterMode,
    ) -> Result<Self> {
        if let Some(vec_pos) = cluster_key_exprs
            .iter()
            .position(|e| matches!(e.data_type().remove_nullable(), DataType::Vector(_)))
        {
            cluster_key_exprs.remove(vec_pos);
        }
        let scalar_cluster_key_types = if cluster_key_info.cluster_type == ClusterType::Hilbert {
            Vec::new()
        } else {
            cluster_key_types_for_depth(&cluster_key_exprs)
        };
        let prepared_cluster_key_exprs = prepare_cluster_key_exprs(&cluster_key_exprs, &schema);
        let func_ctx = ctx.get_function_context()?;
        Ok(Self {
            ctx,
            operator,
            column_defaults: Arc::new(ColumnDefaults::default()),
            virtual_column_layout_policy: VirtualColumnLayoutPolicy {
                max_direct_columns: 0,
                max_path_statistics: 0,
            },
            schema,
            properties: ReclusterProperties {
                block_thresholds,
                cluster_key_info,
                is_vector,
                scalar_cluster_key_types,
                prepared_cluster_key_exprs,
                func_ctx,
                partition_key_count,
                partition_key_id,
                depth_threshold,
                memory_threshold,
                max_tasks,
                mode,
                max_window_segments: None,
                vector_full_pass: None,
            },
            ttl: None,
        })
    }

    pub fn with_ttl(mut self, ttl: Option<Arc<TtlDrop>>) -> Self {
        self.ttl = ttl;
        self
    }

    pub fn with_vector_full_pass(mut self, blocks: Option<Arc<HashSet<String>>>) -> Self {
        self.properties.vector_full_pass = blocks;
        self
    }

    pub fn build_cluster_stats(
        &self,
        origin_stats: Option<&ClusterStatistics>,
        col_stats: &StatisticsOfColumns,
        row_count: u64,
    ) -> ClusterStatistics {
        let key_id = self.properties.cluster_key_info.cluster_key_id();
        let level = effective_cluster_level(origin_stats, Some(key_id));
        cluster_stats_from_col_stats(
            &self.properties.func_ctx,
            &self.properties.prepared_cluster_key_exprs,
            col_stats,
            row_count,
            key_id,
            level,
        )
    }

    pub async fn prune_and_split_segments(
        &self,
        table: &FuseTable,
        push_downs: &Option<PushDownInfo>,
        scan_locs: Vec<SegmentLocation>,
        carry: &mut ReclusterCarry,
        max_threads: usize,
    ) -> Result<(Vec<ProbedSegment>, Vec<DeletedSegmentInfo>)> {
        if scan_locs.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let (pctx, pruner, conc) = FuseTable::create_recluster_segment_pruner(
            &self.ctx,
            table.file_owner(),
            table.schema_with_stream(),
            table.get_operator(),
            push_downs,
        )?;
        let probed = FuseTable::segment_pruning(pctx, pruner, conc, scan_locs).await?;
        self.split_expired_segments(probed, carry, max_threads)
            .await
    }

    pub async fn split_expired_segments(
        &self,
        segments: Vec<ProbedSegment>,
        carry: &mut ReclusterCarry,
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
        let mut checked = 0usize;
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
                    Arc::new(Semaphore::new(max_threads.max(1) * 2)),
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

    pub fn drop_expired_segments(
        &self,
        expired: Vec<DeletedSegmentInfo>,
        removed_segment_indexes: &mut Vec<usize>,
        removed_segment_summary: &mut Statistics,
    ) -> u64 {
        let capacity =
            MAX_SEGMENT_LOCATIONS_PER_CLAIM.saturating_sub(removed_segment_indexes.len());
        if expired.is_empty() || capacity == 0 {
            return 0;
        }
        let mut deleted_rows = 0;
        for DeletedSegmentInfo { index, summary } in expired.into_iter().take(capacity) {
            if !removed_segment_indexes.contains(&index) {
                removed_segment_indexes.push(index);
                deleted_rows += summary.row_count;
                merge_statistics_mut(
                    removed_segment_summary,
                    &summary,
                    Some(&self.properties.cluster_key_info),
                );
            }
        }
        removed_segment_indexes.sort_unstable_by(|a, b| b.cmp(a));
        deleted_rows
    }

    pub fn retained_block_indices(
        &self,
        segment: &SegmentInfo,
        mut selected: impl FnMut(usize) -> bool,
        deleted_rows: &mut u64,
    ) -> Vec<usize> {
        let mut retained = Vec::with_capacity(segment.blocks.len());
        for (idx, block) in segment.blocks.iter().enumerate() {
            if selected(idx) {
                continue;
            }
            if let Some(ttl) = &self.ttl
                && ttl.block_expired(block)
            {
                *deleted_rows += block.row_count;
                continue;
            }
            retained.push(idx);
        }
        retained
    }

    pub fn needs_ttl_filter<'a>(
        &self,
        blocks: impl IntoIterator<Item = &'a Arc<BlockMeta>>,
    ) -> bool {
        let Some(ttl) = &self.ttl else {
            return false;
        };
        blocks
            .into_iter()
            .any(|b| ttl.block_may_have_expired_rows(b))
    }

    /// Group segments by partition, invoke `select_fn` per partition, and cap oversized windows.
    pub fn select_partitioned_windows(
        &self,
        compact_segments: &[ProbedSegment],
        window_len: usize,
        mut select_fn: impl FnMut(&[ProbedSegment], usize) -> Result<Vec<Vec<SelectedReclusterSegment>>>,
    ) -> Result<Vec<Vec<SelectedReclusterSegment>>> {
        let windows = if self.properties.partition_key_count == 0 {
            select_fn(compact_segments, window_len)?
        } else {
            let mut by_part = BTreeMap::new();
            for (loc, seg) in compact_segments {
                let Some(part) = partition_values(
                    seg.summary.partition_stats.as_ref(),
                    self.properties.partition_key_count,
                    self.properties.partition_key_id,
                ) else {
                    continue;
                };
                by_part
                    .entry(ScalarSlice(part))
                    .or_insert_with(Vec::new)
                    .push((loc.clone(), seg.clone()));
            }
            let mut windows = Vec::new();
            for segs in by_part.into_values() {
                windows.extend(select_fn(&segs, window_len)?);
            }
            windows
        };

        let cap = self
            .properties
            .max_window_segments
            .unwrap_or(MAX_RECLUSTER_WINDOW_SEGMENTS);
        let mut split_windows = Vec::with_capacity(windows.len());
        for window in windows {
            let n = window.len();
            let count = n.div_ceil(cap);
            if count <= 1 {
                split_windows.push(window);
                continue;
            }
            let base = n / count;
            let rem = n % count;
            let mut iter = window.into_iter();
            for idx in 0..count {
                let len = base + usize::from(idx < rem);
                split_windows.push(iter.by_ref().take(len).collect());
            }
            debug!(
                "recluster: split oversized candidate window segments={} windows={} max_window_segments={}",
                n, count, cap,
            );
        }
        Ok(split_windows)
    }

    #[async_backtrace::framed]
    pub async fn gather_blocks(
        &self,
        segments: &[SelectedReclusterSegment],
        decode_runtime: Arc<Runtime>,
        decode_semaphore: Arc<Semaphore>,
        can_reuse_stats: impl Fn(&ReclusterProperties, &ClusterStatistics) -> bool,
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

        let mut blocks_by_segment = Vec::with_capacity(segments.len());
        for (segment_idx, block_metas) in segment_block_metas.into_iter().enumerate() {
            let mut segment_blocks = Vec::with_capacity(block_metas.len());
            for (block_idx, block_meta) in block_metas.iter().enumerate() {
                let stats = if block_meta
                    .cluster_stats
                    .as_ref()
                    .is_some_and(|s| can_reuse_stats(&self.properties, s))
                {
                    ReclusterBlockStats::Original
                } else {
                    ReclusterBlockStats::Normalized(self.build_cluster_stats(
                        block_meta.cluster_stats.as_ref(),
                        &block_meta.col_stats,
                        block_meta.row_count,
                    ))
                };
                segment_blocks.push(ReclusterBlock {
                    index: BlockMetaIndex {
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

    pub fn candidate_blocks<'a>(
        &self,
        blocks_by_segment: &'a [Vec<ReclusterBlock>],
    ) -> Vec<&'a ReclusterBlock> {
        blocks_by_segment
            .iter()
            .flatten()
            .filter(|block| {
                self.ttl
                    .as_ref()
                    .is_none_or(|ttl| !ttl.block_expired(&block.meta))
            })
            .collect()
    }

    pub fn bin_blocks_into_groups<'a>(
        &self,
        blocks: &[&'a ReclusterBlock],
    ) -> BTreeMap<(ReclusterGroup, ScalarSlice<'a>), Vec<usize>> {
        let mut binned = BTreeMap::new();
        for (pos, block) in blocks.iter().enumerate() {
            let level = block.stats().level;
            if level < 0 {
                continue;
            }
            let group = if let Some(full_pass) = &self.properties.vector_full_pass {
                if !full_pass.contains(&block.meta.location.0) {
                    continue;
                }
                ReclusterGroup::Level(VECTOR_LEVEL_MIXED - 1)
            } else if level >= MAX_RECLUSTER_LEVEL {
                continue;
            } else {
                ReclusterGroup::assign(level, self.properties.mode)
            };
            let partition = if self.properties.partition_key_count == 0 {
                &[][..]
            } else {
                let Some(part) = partition_values(
                    block.meta.partition_stats.as_ref(),
                    self.properties.partition_key_count,
                    self.properties.partition_key_id,
                ) else {
                    continue;
                };
                part
            };
            binned
                .entry((group, ScalarSlice(partition)))
                .or_insert_with(Vec::new)
                .push(pos);
        }
        binned
    }

    /// True if small blocks in `group` should compact together even without deep key overlap.
    pub fn merges_small_blocks(
        &self,
        group: ReclusterGroup,
        indices: &[usize],
        blocks: &[&ReclusterBlock],
    ) -> bool {
        if indices.len() < 2
            || self.properties.is_vector
            || self.properties.vector_full_pass.is_some()
        {
            return false;
        }
        if indices.len() == 2
            && indices
                .iter()
                .all(|&i| blocks[i].stats().level >= MAX_RECLUSTER_LEVEL_FOR_TWO_BLOCKS)
        {
            return false;
        }
        let size: BlockSize = indices.iter().map(|&idx| blocks[idx].meta.size()).sum();
        let thresholds = &self.properties.block_thresholds;
        thresholds.fits(size)
            && size.bytes <= self.properties.memory_threshold
            && (group != ReclusterGroup::Level(0) || thresholds.is_full(size))
    }

    /// Pack unordered blocks into byte-bounded bins (`<= task_limit`).
    pub fn pack_unordered_blocks(
        &self,
        mut indices: Vec<usize>,
        blocks: &[&ReclusterBlock],
        task_limit: usize,
    ) -> Vec<(Vec<usize>, usize)> {
        if task_limit == 0 {
            return Vec::new();
        }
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

    /// Check whether a window without block rewrites needs metadata-only segment repacking.
    pub fn window_needs_repack(
        &self,
        win_segs: &[SelectedReclusterSegment],
        blocks_by_seg: &[Vec<ReclusterBlock>],
    ) -> bool {
        let selected_segment_count = win_segs.len();
        if selected_segment_count == 0 {
            return false;
        }
        let live_blocks = self.candidate_blocks(blocks_by_seg);
        let live_block_count = live_blocks.len();
        let expired_block_count = blocks_by_seg
            .iter()
            .map(Vec::len)
            .sum::<usize>()
            .saturating_sub(live_block_count);
        if expired_block_count > 0 {
            return true;
        }
        if live_block_count == 0 {
            return false;
        }
        let bps = self.properties.block_thresholds.block_per_segment.max(1);
        let target_segment_count = live_block_count.div_ceil(bps);
        if selected_segment_count > 1 && target_segment_count < selected_segment_count {
            return true;
        }
        if self.properties.mode == ReclusterMode::Conservative
            && self.properties.cluster_key_info.cluster_type == ClusterType::Linear
            && !self.properties.is_vector
            && self.properties.vector_full_pass.is_none()
            && live_blocks
                .iter()
                .all(|b| matches!(b.stats, ReclusterBlockStats::Original))
        {
            let ck_id = self.properties.cluster_key_info.cluster_key_id();
            if live_blocks.windows(2).any(|w| {
                sort_by_cluster_stats(Some(w[0].stats()), Some(w[1].stats()), ck_id)
                    == Ordering::Greater
            }) {
                return true;
            }
        }
        false
    }

    #[async_backtrace::framed]
    pub async fn gather_retained_blocks(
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
                                .and_then(|s| s.block_hlls.get(index))
                                .cloned(),
                            top_n: stats
                                .as_ref()
                                .and_then(|s| s.block_top_ns.get(index))
                                .cloned(),
                            virtual_schema_index,
                        })
                        .collect::<Vec<_>>())
                }
                .in_span(Span::enter_with_local_parent(func_path!()))
            });
        let thread_nums = (self.ctx.get_settings().get_max_threads()? as usize).max(1);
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

    /// Unified commit-sidecar assembly for selected blocks (`selected_by_win_seg`) and/or
    /// metadata-only repack segments plus whole-expired TTL segments.
    pub async fn materialize_commit_meta(
        &self,
        snapshot: Arc<TableSnapshot>,
        win_segs: &[SelectedReclusterSegment],
        blocks_by_seg: &[Vec<ReclusterBlock>],
        selected_by_win_seg: &BTreeMap<usize, HashSet<usize>>,
        repack_all_in_window: bool,
        expired_segments: Vec<DeletedSegmentInfo>,
    ) -> Result<ReclusterCommitMeta> {
        let mut vc_planner = VirtualColumnLayoutPlanner::create(self.virtual_column_layout_policy);
        let mut removed_idxs = Vec::new();
        let mut removed_summary = Statistics::default();
        let mut vc_schemas = Vec::new();
        let mut retained = Vec::new();
        let mut deleted_rows = 0u64;

        let touched_positions: Vec<usize> = if repack_all_in_window {
            (0..win_segs.len()).collect()
        } else {
            selected_by_win_seg.keys().copied().collect()
        };

        for wpos in touched_positions {
            let info = &win_segs[wpos].info;
            let seg_info = Arc::new(SegmentInfo {
                format_version: info.format_version,
                blocks: blocks_by_seg[wpos].iter().map(|b| b.meta.clone()).collect(),
                summary: info.summary.clone(),
            });
            if let Some(bidxs) = selected_by_win_seg.get(&wpos) {
                vc_planner.add_blocks(
                    seg_info.summary.virtual_segment_schema.as_ref(),
                    bidxs.iter().map(|&bi| seg_info.blocks[bi].as_ref()),
                );
            }
            merge_statistics_mut(
                &mut removed_summary,
                &self
                    .column_defaults
                    .segment_summary(&seg_info.summary, &seg_info.blocks),
                Some(&self.properties.cluster_key_info),
            );
            removed_idxs.push(win_segs[wpos].loc.segment_idx);
            let sel_set = selected_by_win_seg.get(&wpos);
            let unsel = self.retained_block_indices(
                &seg_info,
                |idx| sel_set.is_some_and(|s| s.contains(&idx)),
                &mut deleted_rows,
            );
            if !unsel.is_empty() {
                vc_schemas.push(
                    seg_info
                        .summary
                        .virtual_segment_schema
                        .clone()
                        .map(Arc::new),
                );
                retained.push((vc_schemas.len() - 1, seg_info, unsel));
            }
        }
        removed_idxs.sort_unstable_by(|a, b| b.cmp(a));
        deleted_rows +=
            self.drop_expired_segments(expired_segments, &mut removed_idxs, &mut removed_summary);
        let remained_blocks = self.gather_retained_blocks(retained).await?;
        Ok(ReclusterCommitMeta {
            virtual_column_layout: vc_planner.build(),
            remained_blocks,
            virtual_schemas: vc_schemas,
            removed_segment_indexes: removed_idxs,
            removed_segment_summary: removed_summary,
            deleted_rows,
            snapshot,
        })
    }

    /// Materialize a `TaskReclusterPlan` across one or more selected `ProbedTaskWindow`s.
    pub async fn materialize_multi_window_task_plan(
        &self,
        table: &FuseTable,
        snapshot: Arc<TableSnapshot>,
        selected_windows: Vec<(ProbedTaskWindow, Vec<usize>)>,
        expired_segments: Vec<DeletedSegmentInfo>,
    ) -> Result<TaskReclusterPlan> {
        let schema = table.schema_with_stream();
        let col_nodes = ColumnNodes::new_from_schema(&schema.as_ref().into(), Some(&schema));
        let mut tasks = Vec::new();
        let mut removed_idxs = Vec::new();
        let mut removed_summary = Statistics::default();
        let mut vc_schemas = Vec::new();
        let mut retained = Vec::new();
        let mut deleted_rows = 0u64;
        let mut seen_segments = HashSet::new();

        for (window, chosen_task_idxs) in selected_windows {
            let repack_window = chosen_task_idxs
                .iter()
                .any(|&ti| window.tasks[ti].is_repack_only());
            let mut selected_by_win: BTreeMap<usize, HashSet<usize>> = BTreeMap::new();
            for &ti in &chosen_task_idxs {
                let sel = &window.tasks[ti];
                if sel.is_repack_only() {
                    continue;
                }
                let mut task_vc =
                    VirtualColumnLayoutPlanner::create(self.virtual_column_layout_policy);
                let mut metas = Vec::with_capacity(sel.block_indices.len());
                let (mut total_rows, mut total_bytes, mut total_compressed) =
                    (0usize, 0usize, 0usize);
                for bi in &sel.block_indices {
                    selected_by_win
                        .entry(bi.segment_idx)
                        .or_default()
                        .insert(bi.block_idx);
                    let meta = window.blocks_by_seg[bi.segment_idx][bi.block_idx]
                        .meta
                        .clone();
                    task_vc.add_blocks(
                        window.segments[bi.segment_idx]
                            .info
                            .summary
                            .virtual_segment_schema
                            .as_ref(),
                        std::iter::once(meta.as_ref()),
                    );
                    total_rows = total_rows.saturating_add(meta.row_count as usize);
                    total_bytes = total_bytes.saturating_add(meta.block_size as usize);
                    total_compressed = total_compressed.saturating_add(meta.file_size as usize);
                    metas.push(meta);
                }
                let ttl_filter = self.needs_ttl_filter(metas.iter());
                let part_metas: Vec<_> = metas.into_iter().map(|m| (None, m)).collect();
                let (stats, parts) =
                    FuseTable::to_partitions(Some(&schema), &part_metas, &col_nodes, None, None);
                tasks.push(NodeTaskPlan {
                    parts,
                    stats,
                    total_rows,
                    total_bytes,
                    total_compressed,
                    level: sel.level,
                    input_level_stats: sel.input_level_stats.clone(),
                    virtual_column_layout: task_vc.build(),
                    ttl_filter,
                    vector_global: false,
                });
            }

            // A selected window consumes all segments in that window (preserving retained blocks
            // from untouched segments or repacking all segments when `repack_window` is true).
            let touched: Vec<usize> = if repack_window {
                (0..window.segments.len()).collect()
            } else {
                selected_by_win.keys().copied().collect()
            };
            for wpos in touched {
                let snap_seg_idx = window.segments[wpos].loc.segment_idx;
                if !seen_segments.insert(snap_seg_idx) {
                    continue;
                }
                let info = &window.segments[wpos].info;
                let seg_info = Arc::new(SegmentInfo {
                    format_version: info.format_version,
                    blocks: window.blocks_by_seg[wpos]
                        .iter()
                        .map(|b| b.meta.clone())
                        .collect(),
                    summary: info.summary.clone(),
                });
                merge_statistics_mut(
                    &mut removed_summary,
                    &self
                        .column_defaults
                        .segment_summary(&seg_info.summary, &seg_info.blocks),
                    Some(&self.properties.cluster_key_info),
                );
                removed_idxs.push(snap_seg_idx);
                let sel_set = selected_by_win.get(&wpos);
                let unsel = self.retained_block_indices(
                    &seg_info,
                    |idx| sel_set.is_some_and(|s| s.contains(&idx)),
                    &mut deleted_rows,
                );
                if !unsel.is_empty() {
                    vc_schemas.push(
                        seg_info
                            .summary
                            .virtual_segment_schema
                            .clone()
                            .map(Arc::new),
                    );
                    retained.push((vc_schemas.len() - 1, seg_info, unsel));
                }
            }
        }

        removed_idxs.sort_unstable_by(|a, b| b.cmp(a));
        deleted_rows +=
            self.drop_expired_segments(expired_segments, &mut removed_idxs, &mut removed_summary);
        let remained_blocks = self.gather_retained_blocks(retained).await?;
        Ok(TaskReclusterPlan {
            tasks,
            commit: ReclusterCommitMeta {
                virtual_column_layout: None,
                remained_blocks,
                virtual_schemas: vc_schemas,
                removed_segment_indexes: removed_idxs,
                removed_segment_summary: removed_summary,
                deleted_rows,
                snapshot,
            },
        })
    }

    /// Shared scan-range driver for single-node-per-task strategies (`Hilbert` and `Vector`).
    #[allow(clippy::too_many_arguments)]
    pub async fn plan_task_strategy_round(
        &self,
        table: &FuseTable,
        snapshot: Arc<TableSnapshot>,
        push_downs: &Option<PushDownInfo>,
        limit: Option<usize>,
        carry: &mut ReclusterCarry,
        claimed_segments: &HashSet<String>,
        can_reuse_stats: impl Fn(&ReclusterProperties, &ClusterStatistics) -> bool + Copy,
        mut select_windows: impl FnMut(
            &[ProbedSegment],
            usize,
        ) -> Result<Vec<Vec<SelectedReclusterSegment>>>,
        mut select_window_tasks: impl FnMut(
            &ProbedWindowContext<'_>,
            usize,
        ) -> Result<Vec<TaskBlockSelection>>,
    ) -> Result<Option<TaskReclusterPlan>> {
        let start = Instant::now();
        carry.sync_cluster_key(self.properties.cluster_key_info.cluster_key_id());
        let max_threads = (self.ctx.get_settings().get_max_threads()? as usize).max(1);
        let segment_limit = limit.unwrap_or(DEFAULT_RECLUSTER_SEGMENT_LIMIT);
        let chunk_size = segment_limit.max(max_threads * 4);
        let max_seg_num =
            segment_limit.min((max_threads * 2).max(DEFAULT_MIN_RECLUSTER_SEGMENT_WINDOW));
        let number_segments = snapshot.segments.len();
        let decode_rt = carry.decode_runtime(max_threads)?;
        let decode_sem = Arc::new(Semaphore::new(max_threads * 2));

        loop {
            let scan_start = carry.scan_cursor.min(number_segments);
            let scan_end = scan_start.saturating_add(chunk_size).min(number_segments);
            let scan_locs: Vec<_> = snapshot.segments[scan_start..scan_end]
                .iter()
                .enumerate()
                .filter(|(_, loc)| !claimed_segments.contains(loc.0.as_str()))
                .map(|(off, loc)| SegmentLocation {
                    segment_idx: scan_start + off,
                    location: loc.clone(),
                    snapshot_loc: None,
                })
                .collect();

            let (probed, expired_segments) = self
                .prune_and_split_segments(table, push_downs, scan_locs, carry, max_threads)
                .await?;
            let scan_had_compact_segments = !probed.is_empty();
            let mut probed_windows = Vec::new();
            if scan_had_compact_segments {
                let windows =
                    self.select_partitioned_windows(&probed, max_seg_num, &mut select_windows)?;
                for win_segs in windows {
                    let blocks_by_seg = self
                        .gather_blocks(
                            &win_segs,
                            decode_rt.clone(),
                            decode_sem.clone(),
                            can_reuse_stats,
                        )
                        .await?;
                    let candidates = self.candidate_blocks(&blocks_by_seg);
                    let wctx = ProbedWindowContext {
                        scanner: self,
                        segments: &win_segs,
                        blocks_by_seg: &blocks_by_seg,
                        candidates: &candidates,
                    };
                    let mut tasks = select_window_tasks(&wctx, self.properties.max_tasks)?;
                    if tasks.is_empty() && self.window_needs_repack(&win_segs, &blocks_by_seg) {
                        tasks.push(TaskBlockSelection {
                            group: ReclusterGroup::Level(0),
                            score: CandidateScore::default(),
                            block_indices: Vec::new(),
                            bytes: 0,
                            level: 0,
                            input_level_stats: Vec::new(),
                        });
                    }
                    if !tasks.is_empty() {
                        probed_windows.push(ProbedTaskWindow {
                            segments: win_segs,
                            blocks_by_seg,
                            tasks,
                        });
                    }
                }
            }

            // Rank candidate tasks across windows in descending score order, respecting max_tasks
            // and MAX_SEGMENT_LOCATIONS_PER_CLAIM (and at most 1 repack-only window per round).
            let mut ranked: Vec<(usize, usize, CandidateScore)> = Vec::new();
            for (wi, w) in probed_windows.iter().enumerate() {
                for (ti, t) in w.tasks.iter().enumerate() {
                    ranked.push((wi, ti, t.score));
                }
            }
            ranked.sort_by(|a, b| b.2.cmp_desc(&a.2));

            let mut chosen_by_win = vec![Vec::new(); probed_windows.len()];
            let mut claim_segs = HashSet::new();
            let mut chosen_count = 0usize;
            let mut has_repack = false;
            for (wi, ti, _) in ranked {
                if chosen_count >= self.properties.max_tasks {
                    break;
                }
                let win = &probed_windows[wi];
                let task = &win.tasks[ti];
                if task.is_repack_only() && has_repack {
                    continue;
                }
                let task_segs: HashSet<usize> = if task.is_repack_only() {
                    win.segments.iter().map(|s| s.loc.segment_idx).collect()
                } else {
                    task.block_indices
                        .iter()
                        .map(|bi| win.segments[bi.segment_idx].loc.segment_idx)
                        .collect()
                };
                let add = task_segs.difference(&claim_segs).count();
                if claim_segs.len() + add > MAX_SEGMENT_LOCATIONS_PER_CLAIM {
                    continue;
                }
                if task.is_repack_only() {
                    has_repack = true;
                }
                claim_segs.extend(task_segs);
                chosen_by_win[wi].push(ti);
                chosen_count += 1;
            }

            let selected_windows: Vec<_> = probed_windows
                .into_iter()
                .zip(chosen_by_win)
                .filter(|(_, idxs)| !idxs.is_empty())
                .collect();

            if !selected_windows.is_empty() || !expired_segments.is_empty() {
                let plan = self
                    .materialize_multi_window_task_plan(
                        table,
                        snapshot.clone(),
                        selected_windows,
                        expired_segments,
                    )
                    .await?;
                if !plan.is_empty() {
                    carry.scan_cursor = if self.properties.mode == ReclusterMode::Aggressive {
                        scan_start
                    } else {
                        0
                    };
                    let seg_num = plan.commit.removed_segment_indexes.len() as u64;
                    metrics_inc_recluster_build_task_milliseconds(
                        start.elapsed().as_millis() as u64
                    );
                    metrics_inc_recluster_segment_nums_scheduled(seg_num);
                    return Ok(Some(plan));
                }
            }

            carry.scan_cursor = scan_end;
            if scan_end >= number_segments || (limit.is_some() && scan_had_compact_segments) {
                if self.properties.mode != ReclusterMode::Aggressive {
                    carry.reset();
                }
                return Ok(None);
            }
        }
    }
}

pub struct ProbedWindowContext<'a> {
    pub scanner: &'a ReclusterScanner,
    pub segments: &'a [SelectedReclusterSegment],
    pub blocks_by_seg: &'a [Vec<ReclusterBlock>],
    pub candidates: &'a [&'a ReclusterBlock],
}

/// Partition-local 1D scalar interval sweep segment windowing (shared by `Range` and `Vector`
/// mixed scalar-prefix clustering).
pub fn select_scalar_segments(
    scanner: &ReclusterScanner,
    compact_segments: &[ProbedSegment],
    window_len: usize,
) -> Result<Vec<Vec<SelectedReclusterSegment>>> {
    let properties = &scanner.properties;
    let block_per_seg = properties.block_thresholds.block_per_segment;
    let arity = properties.scalar_cluster_key_types.len();

    let mut total_blocks = 0usize;
    let mut segment_stats = Vec::with_capacity(compact_segments.len());

    // Full segments of single-key blocks cannot be narrowed by rewriting.
    for (i, (_, compact_segment)) in compact_segments.iter().enumerate() {
        let stats = match compact_segment.summary.cluster_stats.as_ref() {
            Some(s)
                if s.cluster_key_id == properties.cluster_key_info.cluster_key_id()
                    && s.min().len() == arity
                    && s.max().len() == arity =>
            {
                s.clone()
            }
            other => scanner.build_cluster_stats(
                other,
                &compact_segment.summary.col_stats,
                compact_segment.summary.row_count,
            ),
        };
        if stats.level < 0
            && compact_segment.summary.block_count as usize >= block_per_seg
            && properties.vector_full_pass.is_none()
        {
            continue;
        }
        total_blocks += compact_segment.summary.block_count as usize;
        if stats.min().len() != arity || stats.max().len() != arity {
            continue;
        }
        segment_stats.push((i, stats.min, stats.max));
    }

    let mut windows = segment_windows(
        &segment_stats,
        window_len.max(1),
        properties.max_window_segments,
        properties.depth_threshold,
    );
    if properties.mode == ReclusterMode::Conservative
        && !properties.is_vector
        && properties.vector_full_pass.is_none()
    {
        windows.truncate(1);
    }
    debug!(
        "recluster: segment selection windows segments={} blocks={} window_count={}",
        compact_segments.len(),
        total_blocks,
        windows.len(),
    );
    Ok(windows
        .into_iter()
        .map(|(indices, _)| {
            indices
                .into_iter()
                .map(|i| SelectedReclusterSegment {
                    loc: compact_segments[i].0.clone(),
                    info: compact_segments[i].1.clone(),
                })
                .collect()
        })
        .collect())
}

pub fn calc_point_depth(open_interval_count: usize, start: &[usize], end: &[usize]) -> usize {
    // Touching closed intervals [1, 2] and [2, 3] have point depth 1 at boundary 2.
    if open_interval_count == 1
        && !start.is_empty()
        && !end.is_empty()
        && start.len() + end.len() <= 3
    {
        let set: HashSet<usize> = HashSet::from_iter(start.iter().chain(end.iter()).copied());
        if set.len() == 2 {
            return 1;
        }
    }
    open_interval_count + start.len()
}

fn segment_windows(
    segment_stats: &[(usize, Vec<Scalar>, Vec<Scalar>)],
    window_len: usize,
    cap: Option<usize>,
    depth_threshold: f64,
) -> Vec<(Vec<usize>, usize)> {
    use std::cmp::Reverse;
    use std::collections::BTreeSet;

    let mut windows = Vec::new();
    let mut unfinished_intervals = BTreeSet::new();
    let mut current_window = Vec::new();
    let mut current_window_max_depth = 0usize;
    let cut_slack = ((depth_threshold / 2.0) as usize).max(1);
    let mut segment_points = BTreeMap::new();
    for (i, min, max) in segment_stats {
        let point: &mut (Vec<usize>, Vec<usize>) =
            segment_points.entry(ScalarSlice(min)).or_default();
        point.0.push(*i);
        let point = segment_points.entry(ScalarSlice(max)).or_default();
        point.1.push(*i);
    }

    for (_, (start, end)) in segment_points {
        let point_depth = calc_point_depth(unfinished_intervals.len(), &start, &end);
        current_window_max_depth = current_window_max_depth.max(point_depth);
        unfinished_intervals.extend(start.iter().copied());
        current_window.extend(start);
        for idx in end {
            unfinished_intervals.remove(&idx);
        }
        if current_window.len() >= window_len
            && cap.is_none_or(|cap| {
                unfinished_intervals.len() <= cut_slack || current_window.len() >= cap
            })
        {
            windows.push((
                std::mem::take(&mut current_window),
                current_window_max_depth,
            ));
            current_window_max_depth = 0;
        }
    }

    if let Some((last, depth)) = windows.last_mut()
        && cap.is_none_or(|cap| last.len() + current_window.len() <= cap)
    {
        last.extend(current_window);
        *depth = (*depth).max(current_window_max_depth);
    } else if !current_window.is_empty() {
        windows.push((current_window, current_window_max_depth));
    }

    windows.sort_by_key(|(indices, depth)| {
        Reverse(((*depth).min(indices.len()), indices.len(), *depth))
    });
    windows
}

/// Split large segment windows so no single window decodes more than `max_blocks` block metas.
pub fn split_windows_by_block_limit(
    windows: Vec<Vec<SelectedReclusterSegment>>,
    max_blocks: usize,
) -> Vec<Vec<SelectedReclusterSegment>> {
    let max_blocks = max_blocks.max(1);
    let mut out = Vec::with_capacity(windows.len());
    for w in windows {
        if w.len() <= 2
            || w.iter()
                .map(|s| s.info.summary.block_count as usize)
                .sum::<usize>()
                <= max_blocks
        {
            out.push(w);
            continue;
        }
        let start = out.len();
        let (mut cur, mut cnt) = (Vec::new(), 0usize);
        for seg in w {
            let n = seg.info.summary.block_count as usize;
            if cur.len() >= 2 && cnt.saturating_add(n) > max_blocks {
                out.push(std::mem::take(&mut cur));
                cnt = 0;
            }
            cnt = cnt.saturating_add(n);
            cur.push(seg);
        }
        if cur.len() == 1 && out.len() > start {
            out.last_mut().unwrap().extend(cur);
        } else if !cur.is_empty() {
            out.push(cur);
        }
    }
    out
}

/// Appends the shared `TransformSerializeBlock` (with optional `VirtualColumnLayout` and
/// `upstream_deleted_rows`) and optional `TransformReclusterIndexMerge` tail onto `pipeline`.
#[allow(clippy::too_many_arguments)]
pub fn append_recluster_serialize_and_index_merge(
    ctx: Arc<dyn TableContext>,
    pipeline: &mut Pipeline,
    table: &FuseTable,
    stats_gen: crate::statistics::ClusterStatsGenerator,
    virtual_column_layout: Option<VirtualColumnLayout>,
    table_meta_timestamps: TableMetaTimestamps,
    index_merge: Option<Arc<ReclusterIndexMergeState>>,
    upstream_deleted_rows: Option<Arc<AtomicU64>>,
) -> Result<()> {
    pipeline.add_transform(move |inp, out| {
        match &virtual_column_layout {
            Some(layout) => TransformSerializeBlock::try_create_with_virtual_layout(
                ctx.clone(),
                inp,
                out,
                table,
                stats_gen.clone(),
                MutationKind::Recluster,
                Arc::new(layout.clone()),
                table_meta_timestamps,
            )?,
            None => TransformSerializeBlock::try_create(
                ctx.clone(),
                inp,
                out,
                table,
                stats_gen.clone(),
                MutationKind::Recluster,
                table_meta_timestamps,
            )?,
        }
        .with_upstream_deleted_rows(upstream_deleted_rows.clone())
        .into_processor()
    })?;
    if let Some(index_merge) = index_merge {
        pipeline.try_resize(1)?;
        pipeline.add_accumulating_transformer(move || {
            TransformReclusterIndexMerge::new(index_merge.clone())
        });
    }
    Ok(())
}

impl FuseTable {
    pub fn create_recluster_segment_pruner(
        ctx: &Arc<dyn TableContext>,
        file_owner: Arc<TableFileOwner>,
        schema: TableSchemaRef,
        dal: Operator,
        push_down: &Option<PushDownInfo>,
    ) -> Result<(Arc<PruningContext>, Arc<SegmentPruner>, usize)> {
        let max_threads = ctx.get_settings().get_max_threads()? as usize;
        let max_concurrency = std::cmp::max(max_threads, 10);
        if max_concurrency > max_threads {
            warn!(
                "recluster: max_threads setting too low {}, increased to {}",
                max_threads, max_concurrency
            );
        }

        let pruning_ctx = PruningContext::try_create(
            ctx,
            file_owner,
            dal,
            schema.clone(),
            push_down,
            None,
            BloomIndexColumns::None,
            vec![],
            HashSet::new(),
            max_concurrency,
            None,
            None,
        )?;
        let segment_pruner =
            SegmentPruner::create(pruning_ctx.clone(), schema, Default::default())?;

        Ok((pruning_ctx, segment_pruner, max_concurrency))
    }

    pub async fn segment_pruning(
        pruning_ctx: Arc<PruningContext>,
        segment_pruner: Arc<SegmentPruner>,
        max_concurrency: usize,
        segment_locs: Vec<SegmentLocation>,
    ) -> Result<Vec<(SegmentLocation, Arc<CompactSegmentInfo>)>> {
        if segment_locs.is_empty() {
            return Ok(Vec::new());
        }

        let wave_size = max_concurrency.saturating_mul(4).max(1);
        let pruning_runtime = pruning_ctx.pruning_runtime()?;
        let mut metas = Vec::new();
        let mut segment_locs = segment_locs.into_iter();
        loop {
            let wave = segment_locs.by_ref().take(wave_size).collect::<Vec<_>>();
            if wave.is_empty() {
                break;
            }

            let worker_count = max_concurrency.min(wave.len()).max(1);
            let batch_size = wave.len().div_ceil(worker_count);
            let works = wave.chunks(batch_size).map(|batch| {
                pruning_runtime.spawn({
                    let segment_pruner = segment_pruner.clone();
                    let batch = batch.to_vec();
                    async move {
                        let pruned_segments = segment_pruner.pruning(batch).await?;
                        Result::<_>::Ok(pruned_segments)
                    }
                })
            });

            let workers = Runtime::try_join_all(works).await?;
            for worker in workers {
                metas.extend(worker?);
            }
        }

        Ok(metas)
    }
}
