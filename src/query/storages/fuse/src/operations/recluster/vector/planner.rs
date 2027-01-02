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

//! Vector sphere overlap planner and `RECLUSTER FINAL` full-pass scheduling.

use std::collections::HashSet;
use std::sync::Arc;

use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnRef;
use databend_common_expression::Expr;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_meta_app::schema::is_materialized_view_engine;
use databend_common_sql::ClusterKeys;
use databend_common_sql::parse_cluster_keys;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::ClusterStatistics;
use databend_storages_common_table_meta::meta::SegmentInfo;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::meta::VectorColumnStatistics;
use indexmap::IndexSet;
use log::debug;
use tokio::sync::Semaphore;

use crate::FuseStorageFormat;
use crate::FuseTable;
use crate::SegmentLocation;
use crate::io::SegmentsIO;
use crate::operations::TtlDrop;
use crate::operations::recluster::base::CandidateScore;
use crate::operations::recluster::base::ProbedSegment;
use crate::operations::recluster::base::ProbedTaskWindow;
use crate::operations::recluster::base::ProbedWindowContext;
use crate::operations::recluster::base::ReclusterBlock;
use crate::operations::recluster::base::ReclusterCarry;
use crate::operations::recluster::base::ReclusterGroup;
use crate::operations::recluster::base::ReclusterMode;
use crate::operations::recluster::base::ReclusterProperties;
use crate::operations::recluster::base::ReclusterScanner;
use crate::operations::recluster::base::SelectedReclusterSegment;
use crate::operations::recluster::base::TaskBlockSelection;
use crate::operations::recluster::base::TaskReclusterPlan;
use crate::operations::recluster::base::build_task_selection;
use crate::operations::recluster::base::passes_depth_gate;
use crate::operations::recluster::base::select_scalar_segments;
use crate::statistics::VectorClusterInfo;
use crate::statistics::vector_cluster_info_from_column;

pub const VECTOR_LEVEL_NEW: i32 = 0;
pub const VECTOR_LEVEL_MIXED: i32 = 2;
const VECTOR_FULL_PASS_NEW_DATA_PERCENT: u64 = 10;
/// A round over the whole table claims all its segments and decodes all its block metas.
const MAX_GLOBAL_SEGMENTS: usize = 8192;
const MAX_GLOBAL_BLOCKS: u64 = 65_536;

/// A block of a table with a vector cluster key, as a vector `RECLUSTER FINAL` sees it at start.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VectorReclusterBlock {
    pub location: String,
    pub level: i32,
    pub rows: u64,
    pub bytes: u64,
}

/// Execution policy decided at the start of a vector `RECLUSTER FINAL`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VectorFinalPlan {
    Rounds,
    FullPass,
    Skip,
}

pub fn vector_final_plan(blocks: &[VectorReclusterBlock]) -> VectorFinalPlan {
    let rows = |mixed: bool| -> u64 {
        blocks
            .iter()
            .filter(|block| block.level >= VECTOR_LEVEL_NEW)
            .filter(|block| (block.level >= VECTOR_LEVEL_MIXED) == mixed)
            .map(|block| block.rows)
            .sum()
    };
    let (unmixed_rows, mixed_rows) = (rows(false), rows(true));
    if unmixed_rows > 0
        && unmixed_rows.saturating_mul(100)
            >= unmixed_rows
                .saturating_add(mixed_rows)
                .saturating_mul(VECTOR_FULL_PASS_NEW_DATA_PERCENT)
    {
        VectorFinalPlan::FullPass
    } else {
        VectorFinalPlan::Skip
    }
}

impl FuseTable {
    /// Returns block levels and row counts for vector-clustered tables, or `None` for other tables.
    #[async_backtrace::framed]
    pub async fn vector_recluster_blocks(
        &self,
        ctx: Arc<dyn TableContext>,
    ) -> Result<Option<Vec<VectorReclusterBlock>>> {
        let (Some(cluster_key_id), Some(cluster_keys)) =
            (self.cluster_key_id(), self.resolve_cluster_keys())
        else {
            return Ok(None);
        };
        let parsed = parse_cluster_keys(ctx.clone(), Arc::new(self.clone()), cluster_keys)?;
        if !matches!(parsed, ClusterKeys::Vector { .. }) {
            return Ok(None);
        }
        let Some(snapshot) = self.read_table_snapshot().await? else {
            return Ok(Some(Vec::new()));
        };
        let chunk_size = ctx.get_settings().get_max_threads()? as usize * 4;
        let segments_io = SegmentsIO::create(ctx, self.get_operator(), self.schema());
        let mut blocks = Vec::new();
        for chunk in snapshot.segments.chunks(chunk_size.max(1)) {
            for segment in segments_io
                .read_segments::<SegmentInfo>(chunk, CachePolicy::DEFAULT)
                .await?
            {
                for block in segment?.blocks {
                    let level = block
                        .cluster_stats
                        .as_ref()
                        .filter(|stats| stats.cluster_key_id == cluster_key_id)
                        .map_or(0, |stats| stats.level);
                    blocks.push(VectorReclusterBlock {
                        location: block.location.0.clone(),
                        level,
                        rows: block.row_count,
                        bytes: block.block_size,
                    });
                }
            }
        }
        Ok(Some(blocks))
    }
}

pub fn can_reuse_vector_stats(properties: &ReclusterProperties, stats: &ClusterStatistics) -> bool {
    stats.cluster_key_id == properties.cluster_key_info.cluster_key_id()
        && stats.min().len() == properties.prepared_cluster_key_exprs.len()
        && stats.max().len() == properties.prepared_cluster_key_exprs.len()
}

pub struct VectorReclusterPlanner {
    info: VectorClusterInfo,
}

impl VectorReclusterPlanner {
    pub fn try_create(
        table: &FuseTable,
        cluster_key_exprs: &mut Vec<Expr<usize>>,
        vector_index: usize,
    ) -> Result<Self> {
        let expr = &cluster_key_exprs[vector_index];
        let DataType::Vector(vector_ty) = expr.data_type().remove_nullable() else {
            return Err(ErrorCode::InvalidClusterKeys(
                "Vector cluster key must be vector type",
            ));
        };
        let Expr::ColumnRef(ColumnRef { id, .. }) = expr else {
            return Err(ErrorCode::InvalidClusterKeys(
                "Vector cluster key only supports direct column reference",
            ));
        };
        let table_schema = table.schema();
        let field = table_schema.field(*id);
        let dimension: usize = vector_ty.dimension().try_into().map_err(|_| {
            ErrorCode::InvalidClusterKeys("Vector cluster key dimension is too large for kmeans")
        })?;
        if dimension == 0 {
            return Err(ErrorCode::InvalidClusterKeys(
                "Vector cluster key dimension must be greater than zero",
            ));
        }
        let info = vector_cluster_info_from_column(
            &table.table_info.meta.indexes,
            vector_index,
            field.column_id(),
            field.name(),
            dimension,
        )?;
        cluster_key_exprs.remove(vector_index);
        Ok(Self { info })
    }

    pub fn new(info: VectorClusterInfo) -> Self {
        Self { info }
    }

    pub fn select_segments(
        &self,
        scanner: &ReclusterScanner,
        compact_segments: &[ProbedSegment],
        window_len: usize,
    ) -> Result<Vec<Vec<SelectedReclusterSegment>>> {
        if scanner.properties.scalar_cluster_key_types.is_empty() {
            self.select_overlap_only_segments(scanner, compact_segments, window_len)
        } else {
            let scalar_windows = select_scalar_segments(scanner, compact_segments, window_len)?;
            self.refine_scalar_windows(scanner, scalar_windows, window_len)
        }
    }

    pub fn eligible_blocks(
        &self,
        properties: &ReclusterProperties,
        indices: Vec<usize>,
        blocks: &[&ReclusterBlock],
    ) -> Vec<usize> {
        if properties.vector_full_pass.is_some() {
            return indices;
        }
        indices
            .into_iter()
            .filter(|idx| blocks[*idx].stats().level == VECTOR_LEVEL_NEW)
            .collect()
    }

    pub fn select_group_tasks(
        &self,
        scanner: &ReclusterScanner,
        group: ReclusterGroup,
        indices: &[usize],
        blocks: &[&ReclusterBlock],
        task_budget: usize,
    ) -> Result<Vec<TaskBlockSelection>> {
        let properties = &scanner.properties;
        let indices = self.eligible_blocks(properties, indices.to_vec(), blocks);
        let block_count = indices.len();
        let full_pass = properties.vector_full_pass.is_some();
        if block_count == 0 || task_budget == 0 || (block_count < 2 && !full_pass) {
            return Ok(Vec::new());
        }

        let mut overlaps = identity_overlaps(block_count);
        let vector_stats = indices
            .iter()
            .map(|idx| block_meta_vector_stats(blocks[*idx].meta.as_ref(), &self.info))
            .collect::<Vec<_>>();
        let require_scalar_overlap = !properties.scalar_cluster_key_types.is_empty();

        for left in 0..block_count {
            for right in left + 1..block_count {
                if require_scalar_overlap
                    && !scalar_cluster_stats_overlap(
                        blocks[indices[left]].stats(),
                        blocks[indices[right]].stats(),
                    )
                {
                    continue;
                }
                let vector_overlap = match (&vector_stats[left], &vector_stats[right]) {
                    (Some(left_stat), Some(right_stat)) => {
                        left_stat.spheres_overlap(right_stat, self.info.distance_type)?
                    }
                    _ => true,
                };
                if vector_overlap {
                    overlaps[left].insert(right);
                    overlaps[right].insert(left);
                }
            }
        }

        let (max_depth, sum_depth) = overlaps
            .iter()
            .map(IndexSet::len)
            .fold((0, 0), |(max_depth, sum_depth), depth| {
                (max_depth.max(depth), sum_depth + depth)
            });
        let average_depth = (10000.0 * sum_depth as f64 / block_count as f64).round() / 10000.0;
        let depth_threshold = properties.depth_threshold.min(1.0);
        if !full_pass && !passes_depth_gate(depth_threshold, average_depth, max_depth) {
            return Ok(Vec::new());
        }

        let mut selector = VectorOverlapSelector::new(overlaps);
        let mut candidates = Vec::new();
        let mut used = vec![false; block_count];
        while candidates.len() < task_budget {
            let Some((seed, depth)) = selector.next_seed(&used) else {
                break;
            };
            let mut task_bytes = 0usize;
            let mut selected = Vec::new();
            for local_idx in selector.members(seed, &used) {
                let block_size = blocks[indices[local_idx]].meta.block_size as usize;
                if !selected.is_empty()
                    && task_bytes.saturating_add(block_size) > properties.memory_threshold
                {
                    break;
                }
                task_bytes = task_bytes.saturating_add(block_size);
                selected.push(local_idx);
            }
            if selected.len() < 2 {
                continue;
            }
            for &local_idx in &selected {
                used[local_idx] = true;
            }
            let task_depth = depth.min(selected.len());
            let task_indices = selected
                .into_iter()
                .map(|local_idx| indices[local_idx])
                .collect::<Vec<_>>();
            candidates.push(build_task_selection(
                group,
                CandidateScore {
                    selected_total_bytes: task_bytes,
                    max_depth: task_depth,
                    average_depth,
                },
                &task_indices,
                blocks,
            ));
        }
        if full_pass {
            for local_idx in 0..block_count {
                if candidates.len() >= task_budget {
                    break;
                }
                let block_size = blocks[indices[local_idx]].meta.block_size as usize;
                if used[local_idx] || block_size > properties.memory_threshold {
                    continue;
                }
                used[local_idx] = true;
                candidates.push(build_task_selection(
                    group,
                    CandidateScore {
                        selected_total_bytes: block_size,
                        max_depth: 1,
                        average_depth,
                    },
                    &[indices[local_idx]],
                    blocks,
                ));
            }
        }
        Ok(candidates)
    }

    pub fn select_window_tasks(
        &self,
        wctx: &ProbedWindowContext<'_>,
        task_budget: usize,
    ) -> Result<Vec<TaskBlockSelection>> {
        let mut all = Vec::new();
        for ((group, _), idxs) in wctx.scanner.bin_blocks_into_groups(wctx.candidates) {
            let rem = task_budget.saturating_sub(all.len());
            if rem == 0 {
                break;
            }
            all.extend(self.select_group_tasks(
                wctx.scanner,
                group,
                &idxs,
                wctx.candidates,
                rem,
            )?);
        }
        all.sort_by(|a, b| b.score.cmp_desc(&a.score));
        all.truncate(task_budget);
        Ok(all)
    }

    fn collect_segments(
        &self,
        scanner: &ReclusterScanner,
        segments: Vec<SelectedReclusterSegment>,
    ) -> Result<Vec<VectorReclusterSegment>> {
        segments
            .into_iter()
            .map(|segment| {
                let stats = match segment.info.summary.cluster_stats.as_ref() {
                    Some(s) if can_reuse_vector_stats(&scanner.properties, s) => s.clone(),
                    other => scanner.build_cluster_stats(
                        other,
                        &segment.info.summary.col_stats,
                        segment.info.summary.row_count,
                    ),
                };
                VectorReclusterSegment::new(segment, stats)
            })
            .collect()
    }

    fn select_overlap_only_segments(
        &self,
        scanner: &ReclusterScanner,
        compact_segments: &[ProbedSegment],
        window_len: usize,
    ) -> Result<Vec<Vec<SelectedReclusterSegment>>> {
        let window_len = window_len.max(1);
        let block_per_segment = scanner.properties.block_thresholds.block_per_segment;
        let mut total_blocks = 0usize;
        let mut segments = Vec::with_capacity(compact_segments.len());

        for (loc, info) in compact_segments {
            let block_count = info.summary.block_count as usize;
            let stats = match info.summary.cluster_stats.as_ref() {
                Some(s) if can_reuse_vector_stats(&scanner.properties, s) => s.clone(),
                other => scanner.build_cluster_stats(
                    other,
                    &info.summary.col_stats,
                    info.summary.row_count,
                ),
            };
            if stats.level < 0
                && block_count >= block_per_segment
                && scanner.properties.vector_full_pass.is_none()
            {
                continue;
            }
            total_blocks += block_count;
            segments.push(VectorReclusterSegment::new(
                SelectedReclusterSegment {
                    loc: loc.clone(),
                    info: info.clone(),
                },
                stats,
            )?);
        }

        let mut windows = Vec::new();
        let mut seen_windows = HashSet::new();
        let mut covered = vec![false; segments.len()];
        if segments.len() > 1 && total_blocks > block_per_segment {
            let overlaps = build_vector_segment_overlaps(&segments, &self.info, false)?;
            let mut selector = VectorOverlapSelector::new(overlaps);
            while let Some(indices) = selector.next_window(window_len, &mut seen_windows, &covered)
            {
                for &idx in &indices {
                    covered[idx] = true;
                }
                windows.push(indices);
            }
            debug!(
                "recluster: vector segment selection overlap windows segments={} blocks={} window_count={}",
                segments.len(),
                total_blocks,
                windows.len(),
            );
        }

        let mut fallback = Vec::with_capacity(window_len);
        for (idx, is_covered) in covered.iter().enumerate() {
            if *is_covered {
                continue;
            }
            fallback.push(idx);
            if fallback.len() == window_len {
                if seen_windows.insert(fallback.clone()) {
                    windows.push(std::mem::replace(
                        &mut fallback,
                        Vec::with_capacity(window_len),
                    ));
                } else {
                    fallback.clear();
                }
            }
        }
        if !fallback.is_empty() && seen_windows.insert(fallback.clone()) {
            windows.push(fallback);
        }

        Ok(windows
            .into_iter()
            .filter(|window| !window.is_empty())
            .map(|window| {
                window
                    .into_iter()
                    .map(|idx| segments[idx].segment.clone())
                    .collect()
            })
            .collect())
    }

    fn refine_scalar_windows(
        &self,
        scanner: &ReclusterScanner,
        scalar_windows: Vec<Vec<SelectedReclusterSegment>>,
        window_len: usize,
    ) -> Result<Vec<Vec<SelectedReclusterSegment>>> {
        let window_len = window_len.max(1);
        let mut windows = Vec::with_capacity(scalar_windows.len());
        let mut seen_windows = HashSet::new();

        for scalar_window in scalar_windows {
            if scalar_window.len() < 2 {
                let key = scalar_window
                    .iter()
                    .map(|segment| segment.loc.segment_idx)
                    .collect::<Vec<_>>();
                if seen_windows.insert(key) {
                    windows.push(scalar_window);
                }
                continue;
            }

            let segments = self.collect_segments(scanner, scalar_window)?;
            let overlaps = build_vector_segment_overlaps(&segments, &self.info, true)?;
            let mut visited = vec![false; segments.len()];
            for start in 0..segments.len() {
                if visited[start] {
                    continue;
                }
                let mut stack = vec![start];
                let mut component = Vec::new();
                visited[start] = true;
                while let Some(idx) = stack.pop() {
                    component.push(idx);
                    for next in overlaps[idx].iter().copied() {
                        if !visited[next] {
                            visited[next] = true;
                            stack.push(next);
                        }
                    }
                }
                component.sort_unstable_by_key(|idx| segments[*idx].segment.loc.segment_idx);
                for chunk in component.chunks(window_len) {
                    let key = chunk
                        .iter()
                        .map(|idx| segments[*idx].segment.loc.segment_idx)
                        .collect::<Vec<_>>();
                    if seen_windows.insert(key) {
                        windows.push(
                            chunk
                                .iter()
                                .map(|idx| segments[*idx].segment.clone())
                                .collect(),
                        );
                    }
                }
            }
        }
        Ok(windows)
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn plan_vector_round(
    table: &FuseTable,
    ctx: Arc<dyn TableContext>,
    mut keys: Vec<Expr<usize>>,
    vector_index: usize,
    push_downs: Option<PushDownInfo>,
    limit: Option<usize>,
    mode: ReclusterMode,
    carry: &mut ReclusterCarry,
    claimed_segments: &HashSet<String>,
    ttl: Option<Arc<TtlDrop>>,
) -> Result<Option<TaskReclusterPlan>> {
    if table.cluster_key_id().is_none() || limit == Some(0) {
        return Ok(None);
    }
    let Some(snapshot) = table
        .read_table_snapshot_with_policy(ctx.cache_policy())
        .await?
    else {
        return Ok(None);
    };
    // Regions of the whole table lead the row order, so they need a leading vector key.
    let is_global = carry.vector_global
        && vector_index == 0
        && limit.is_none()
        && ttl.is_none()
        && table.partition_key_count() == 0
        && matches!(table.get_storage_format(), FuseStorageFormat::Parquet)
        && !is_materialized_view_engine(table.engine())
        && snapshot.segments.len() <= MAX_GLOBAL_SEGMENTS
        && snapshot.summary.block_count <= MAX_GLOBAL_BLOCKS;
    let planner = VectorReclusterPlanner::try_create(table, &mut keys, vector_index)?;
    let scanner = ReclusterScanner::try_create(table, ctx, snapshot.as_ref(), mode, keys, true)?
        .with_vector_full_pass(carry.vector_full_pass().cloned())
        .with_ttl(ttl);
    if is_global {
        return plan_vector_global(
            &scanner,
            table,
            snapshot,
            &push_downs,
            carry,
            claimed_segments,
        )
        .await;
    }
    scanner
        .plan_task_strategy_round(
            table,
            snapshot,
            &push_downs,
            limit,
            carry,
            claimed_segments,
            can_reuse_vector_stats,
            |segs, win_len| planner.select_segments(&scanner, segs, win_len),
            |wctx, budget| planner.select_window_tasks(wctx, budget),
        )
        .await
}

/// One task with all blocks of the full pass, so that rows of any two source blocks can
/// share an output block. `None` when no block of the full pass is left or when any
/// segment needed by the full pass is currently claimed by another maintenance job.
async fn plan_vector_global(
    scanner: &ReclusterScanner,
    table: &FuseTable,
    snapshot: Arc<TableSnapshot>,
    push_downs: &Option<PushDownInfo>,
    carry: &mut ReclusterCarry,
    claimed_segments: &HashSet<String>,
) -> Result<Option<TaskReclusterPlan>> {
    let max_threads = (scanner.ctx.get_settings().get_max_threads()? as usize).max(1);
    let locations: Vec<_> = snapshot
        .segments
        .iter()
        .enumerate()
        .map(|(segment_idx, location)| SegmentLocation {
            segment_idx,
            location: location.clone(),
            snapshot_loc: None,
        })
        .collect();
    let (probed, _) = scanner
        .prune_and_split_segments(table, push_downs, locations, carry, max_threads)
        .await?;
    let segments: Vec<_> = probed
        .into_iter()
        .map(|(loc, info)| SelectedReclusterSegment { loc, info })
        .collect();
    if segments.is_empty() {
        return Ok(None);
    }
    let blocks_by_seg = scanner
        .gather_blocks(
            &segments,
            carry.decode_runtime(max_threads)?,
            Arc::new(Semaphore::new(max_threads * 2)),
            can_reuse_vector_stats,
        )
        .await?;
    let task = {
        let candidates = scanner.candidate_blocks(&blocks_by_seg);
        let mut groups = scanner.bin_blocks_into_groups(&candidates);
        // The full pass is one group of a table without partitions.
        let Some(((group, _), indices)) = groups.pop_first() else {
            return Ok(None);
        };
        // Never run a partial "global" rewrite when another maintenance job holds a
        // segment needed by the full pass; let the caller back off and retry.
        if !claimed_segments.is_empty()
            && indices.iter().any(|idx| {
                let seg_idx = candidates[*idx].index.segment_idx;
                claimed_segments.contains(segments[seg_idx].loc.location.0.as_str())
            })
        {
            return Ok(None);
        }
        let score = CandidateScore {
            selected_total_bytes: indices
                .iter()
                .map(|idx| candidates[*idx].meta.block_size as usize)
                .sum(),
            max_depth: indices.len(),
            average_depth: indices.len() as f64,
        };
        build_task_selection(group, score, &indices, &candidates)
    };
    let window = ProbedTaskWindow {
        segments,
        blocks_by_seg,
        tasks: vec![task],
    };
    let mut plan = scanner
        .materialize_multi_window_task_plan(table, snapshot, vec![(window, vec![0])], Vec::new())
        .await?;
    for task in &mut plan.tasks {
        task.vector_global = true;
    }
    Ok(Some(plan))
}

struct VectorReclusterSegment {
    segment: SelectedReclusterSegment,
    block_metas: Vec<Arc<BlockMeta>>,
    stats: ClusterStatistics,
}

impl VectorReclusterSegment {
    fn new(segment: SelectedReclusterSegment, stats: ClusterStatistics) -> Result<Self> {
        let block_metas = segment.info.block_metas()?;
        Ok(Self {
            segment,
            block_metas,
            stats,
        })
    }
}

struct VectorOverlapSelector {
    overlaps: Vec<IndexSet<usize>>,
    depth_order: Vec<(usize, usize)>,
    cursor: usize,
}

impl VectorOverlapSelector {
    fn new(overlaps: Vec<IndexSet<usize>>) -> Self {
        let mut depth_order = overlaps
            .iter()
            .enumerate()
            .map(|(idx, overlap)| (idx, overlap.len()))
            .filter(|(_, depth)| *depth > 1)
            .collect::<Vec<_>>();
        depth_order.sort_by(|(left_idx, left_depth), (right_idx, right_depth)| {
            right_depth
                .cmp(left_depth)
                .then_with(|| left_idx.cmp(right_idx))
        });
        Self {
            overlaps,
            depth_order,
            cursor: 0,
        }
    }

    fn next_seed(&mut self, used: &[bool]) -> Option<(usize, usize)> {
        while let Some((seed, _)) = self.depth_order.get(self.cursor).copied() {
            self.cursor += 1;
            let depth = self.overlaps[seed]
                .iter()
                .filter(|idx| !used[**idx])
                .count();
            if depth > 1 {
                return Some((seed, depth));
            }
        }
        None
    }

    fn members(&self, seed: usize, used: &[bool]) -> Vec<usize> {
        let mut members = self.overlaps[seed]
            .iter()
            .copied()
            .filter(|idx| !used[*idx])
            .collect::<Vec<_>>();
        members.sort_by(|left, right| {
            self.overlaps[*right]
                .len()
                .cmp(&self.overlaps[*left].len())
                .then_with(|| left.cmp(right))
        });
        members
    }

    fn next_window(
        &mut self,
        window_len: usize,
        seen_windows: &mut HashSet<Vec<usize>>,
        covered: &[bool],
    ) -> Option<Vec<usize>> {
        while let Some((seed, _)) = self.next_seed(covered) {
            let mut selected = self.members(seed, covered);
            selected.truncate(window_len);
            if selected.len() < 2 {
                continue;
            }
            let mut key = selected.clone();
            key.sort_unstable();
            if seen_windows.insert(key) {
                return Some(selected);
            }
        }
        None
    }
}

fn identity_overlaps(len: usize) -> Vec<IndexSet<usize>> {
    (0..len).map(|idx| IndexSet::from_iter([idx])).collect()
}

fn build_vector_segment_overlaps(
    segments: &[VectorReclusterSegment],
    info: &VectorClusterInfo,
    require_scalar_overlap: bool,
) -> Result<Vec<IndexSet<usize>>> {
    let mut overlaps = identity_overlaps(segments.len());
    let segment_vector_stats = segments
        .iter()
        .map(|segment| {
            let mut stats = Vec::with_capacity(segment.block_metas.len());
            let mut missing = false;
            for block_meta in &segment.block_metas {
                if let Some(vector_stats) = block_meta_vector_stats(block_meta, info) {
                    stats.push(vector_stats);
                } else {
                    missing = true;
                }
            }
            (stats, missing)
        })
        .collect::<Vec<_>>();

    for left in 0..segments.len() {
        for right in left + 1..segments.len() {
            if require_scalar_overlap
                && !scalar_cluster_stats_overlap(&segments[left].stats, &segments[right].stats)
            {
                continue;
            }
            let (left_stats, left_missing) = &segment_vector_stats[left];
            let (right_stats, right_missing) = &segment_vector_stats[right];
            let vector_overlap = if *left_missing
                || *right_missing
                || left_stats.is_empty()
                || right_stats.is_empty()
            {
                true
            } else {
                let mut overlap = false;
                'left_stats: for left_stat in left_stats {
                    for right_stat in right_stats {
                        if left_stat.spheres_overlap(right_stat, info.distance_type)? {
                            overlap = true;
                            break 'left_stats;
                        }
                    }
                }
                overlap
            };
            if vector_overlap {
                overlaps[left].insert(right);
                overlaps[right].insert(left);
            }
        }
    }
    Ok(overlaps)
}

fn scalar_cluster_stats_overlap(left: &ClusterStatistics, right: &ClusterStatistics) -> bool {
    let left_min = left.min();
    let left_max = left.max();
    let right_min = right.min();
    let right_max = right.max();
    if left_min.len() != left_max.len()
        || left_min.len() != right_min.len()
        || left_min.len() != right_max.len()
    {
        return true;
    }
    left_min
        .iter()
        .zip(left_max.iter())
        .zip(right_min.iter().zip(right_max.iter()))
        .all(|((left_min, left_max), (right_min, right_max))| {
            scalar_le(left_min, right_max) && scalar_le(right_min, left_max)
        })
}

fn scalar_le(left: &Scalar, right: &Scalar) -> bool {
    matches!(
        left.partial_cmp(right),
        None | Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
    )
}

fn block_meta_vector_stats(
    block_meta: &BlockMeta,
    info: &VectorClusterInfo,
) -> Option<VectorColumnStatistics> {
    block_meta.vector_column_statistics(info.column_id, info.distance_type)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_vector_final_plan() {
        let plan = |blocks: &[(i32, u64)]| {
            let blocks: Vec<_> = blocks
                .iter()
                .enumerate()
                .map(|(idx, &(level, rows))| VectorReclusterBlock {
                    location: format!("b{idx}"),
                    level,
                    rows,
                    bytes: rows,
                })
                .collect();
            vector_final_plan(&blocks)
        };
        use VectorFinalPlan::*;
        assert_eq!(plan(&[]), Skip);
        assert_eq!(plan(&[(2, 100)]), Skip);
        assert_eq!(plan(&[(3, 100)]), Skip);
        assert_eq!(plan(&[(-1, 1000), (2, 100)]), Skip);
        assert_eq!(plan(&[(0, 9), (2, 91)]), Skip);
        assert_eq!(plan(&[(1, 9), (2, 91)]), Skip);
        assert_eq!(plan(&[(0, 10), (2, 90)]), FullPass);
        assert_eq!(plan(&[(1, 10), (2, 90)]), FullPass);
        assert_eq!(plan(&[(0, 5), (1, 5), (2, 90)]), FullPass);
        assert_eq!(plan(&[(0, 1)]), FullPass);
        assert_eq!(plan(&[(1, 1)]), FullPass);
        assert_eq!(plan(&[(-1, 10_000), (0, 1), (2, 9)]), FullPass);
    }
}
