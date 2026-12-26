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
use std::collections::HashSet;
use std::ops::Range;
use std::sync::Arc;
use std::time::Instant;

use databend_common_base::runtime::Runtime;
use databend_common_base::runtime::execute_futures_in_parallel;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::ReclusterParts;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::TableSchemaRef;
use databend_common_meta_app::schema::MAX_SEGMENT_LOCATIONS_PER_CLAIM;
use databend_common_metrics::storage::metrics_inc_recluster_build_task_milliseconds;
use databend_common_metrics::storage::metrics_inc_recluster_segment_nums_scheduled;
use databend_common_sql::BloomIndexColumns;
use databend_common_sql::ClusterKeys;
use databend_common_sql::parse_cluster_keys;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_table_meta::meta::CompactSegmentInfo;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::SegmentInfo;
use databend_storages_common_table_meta::meta::TableSnapshot;
use log::debug;
use log::info;
use log::warn;
use opendal::Operator;
use tokio::sync::Semaphore;

use crate::FuseTable;
use crate::SegmentLocation;
use crate::io::SegmentsIO;
use crate::io::TableFileOwner;
use crate::operations::TtlDrop;
use crate::operations::recluster::CandidateScore;
use crate::operations::recluster::ReclusterCandidateWindow;
use crate::operations::recluster::ReclusterFinalCarry;
use crate::operations::recluster::ReclusterMode;
use crate::operations::recluster::ReclusterMutator;
use crate::operations::recluster::ReclusterRoundBudget;
use crate::operations::recluster::ReclusterTaskBudget;
use crate::operations::recluster::VECTOR_LEVEL_MIXED;
use crate::operations::recluster::VECTOR_LEVEL_NEW;
use crate::pruning::PruningContext;
use crate::pruning::SegmentPruner;

const DEFAULT_RECLUSTER_SEGMENT_LIMIT: usize = 1024;
const DEFAULT_MIN_RECLUSTER_SEGMENT_WINDOW: usize = 32;

/// A statement scans until it finds work or hits its LIMIT. A background unit
/// also yields after a stable range to let other maintenance use its slot.
#[derive(Clone, Copy)]
pub enum ReclusterScan {
    Statement(Option<usize>),
    YieldAfterRange(Option<usize>),
}

type RankedTaskCandidate = (usize, usize, CandidateScore, bool);

fn index_segment_range(segments: &[Location], range: Range<usize>) -> HashMap<&Location, usize> {
    segments[range.clone()].iter().zip(range).collect()
}

fn sort_task_candidates(tasks: &mut [RankedTaskCandidate]) {
    tasks.sort_by(|left, right| right.3.cmp(&left.3).then_with(|| right.2.cmp_desc(&left.2)));
}

fn select_task_candidates(
    pending_windows: &[ReclusterCandidateWindow],
    sorted_tasks: &[RankedTaskCandidate],
    max_tasks: usize,
) -> Vec<Vec<usize>> {
    let mut selected_task_indices = vec![Vec::new(); pending_windows.len()];
    let mut selected_segment_locations = HashSet::new();
    let mut selected_count = 0;
    let mut selected_repack_only = false;

    for &(window_idx, task_idx, _, _) in sorted_tasks {
        if selected_count >= max_tasks {
            break;
        }
        let window = &pending_windows[window_idx];
        if window.atomic_tasks {
            if !selected_task_indices[window_idx].is_empty()
                || window.tasks.len() > max_tasks - selected_count
            {
                continue;
            }
            let task_segments = (0..window.tasks.len())
                .flat_map(|idx| window.task_segment_locations(idx))
                .collect::<HashSet<_>>();
            let additional = task_segments
                .difference(&selected_segment_locations)
                .count();
            if selected_segment_locations.len() + additional > MAX_SEGMENT_LOCATIONS_PER_CLAIM {
                continue;
            }
            selected_segment_locations.extend(task_segments);
            selected_task_indices[window_idx].extend(0..window.tasks.len());
            selected_count += window.tasks.len();
            continue;
        }

        let task = &window.tasks[task_idx];
        // Repack-only candidates rewrite no blocks, but each one consumes a
        // whole window. Keep one per round so max_tasks does not repack
        // multiple disjoint windows at once.
        if task.is_repack_only() && selected_repack_only {
            continue;
        }

        let task_segment_locations = window.task_segment_locations(task_idx);
        let additional_segment_count = task_segment_locations
            .difference(&selected_segment_locations)
            .count();
        if selected_segment_locations.len() + additional_segment_count
            > MAX_SEGMENT_LOCATIONS_PER_CLAIM
        {
            debug!(
                "recluster: skip task candidate window_idx={} task_idx={} task_segments={} selected_segments={} max_claim_segments={}",
                window_idx,
                task_idx,
                task_segment_locations.len(),
                selected_segment_locations.len(),
                MAX_SEGMENT_LOCATIONS_PER_CLAIM,
            );
            continue;
        }

        if task.is_repack_only() {
            selected_repack_only = true;
        }
        selected_segment_locations.extend(task_segment_locations);
        selected_task_indices[window_idx].push(task_idx);
        selected_count += 1;
    }

    selected_task_indices
}

/// Select complete joint-gain winners only when their union has a resource-feasible
/// executor placement. Never split a winner merely to fill the remaining capacity.
fn select_batched_task_candidates(
    windows: &[ReclusterCandidateWindow],
    ranked: &[RankedTaskCandidate],
    budget: ReclusterTaskBudget,
) -> Vec<Vec<usize>> {
    let mut selected = vec![Vec::new(); windows.len()];
    let mut tasks = Vec::new();
    let mut segments = HashSet::new();
    let mut selected_repack = false;
    for &(window_idx, task_idx, _, _) in ranked {
        let window = &windows[window_idx];
        if window.atomic_tasks && !selected[window_idx].is_empty() {
            continue;
        }
        let indices = if window.atomic_tasks {
            (0..window.tasks.len()).collect::<Vec<_>>()
        } else {
            vec![task_idx]
        };
        let repack = indices
            .iter()
            .any(|&idx| window.tasks[idx].is_repack_only());
        if repack && selected_repack {
            continue;
        }
        let placement = budget.assign(
            tasks
                .iter()
                .copied()
                .chain(indices.iter().map(|&idx| &window.tasks[idx]))
                .filter(|task| !task.is_repack_only())
                .map(|task| (task.score.selected_total_bytes, task.kind)),
        );
        if placement.is_none() {
            continue;
        }
        let task_segments = indices
            .iter()
            .flat_map(|&idx| window.task_segment_locations(idx))
            .collect::<HashSet<_>>();
        if segments.len() + task_segments.difference(&segments).count()
            > MAX_SEGMENT_LOCATIONS_PER_CLAIM
        {
            continue;
        }
        segments.extend(task_segments);
        selected_repack |= repack;
        tasks.extend(indices.iter().map(|&idx| &window.tasks[idx]));
        selected[window_idx].extend(indices);
    }
    selected
}

/// Rows not mixed yet (below `VECTOR_LEVEL_MIXED`), in percent of all rows, from
/// which a vector RECLUSTER FINAL rewrites the whole table once to mix them in.
const VECTOR_FULL_PASS_NEW_DATA_PERCENT: u64 = 10;

/// A block of a table with a vector cluster key, as a vector RECLUSTER FINAL sees it
/// when it starts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VectorReclusterBlock {
    pub location: String,
    /// Recluster level (see `VECTOR_LEVEL_NEW`). Blocks whose cluster statistics are
    /// missing or belong to another cluster key have level 0: recluster normalizes
    /// their statistics to level 0 and rewrites them as new data.
    pub level: i32,
    pub rows: u64,
}

/// What a vector RECLUSTER FINAL does, decided from its blocks when it starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VectorFinalPlan {
    /// Recluster the level-0 blocks round by round, as a recluster without FINAL
    /// does: for a FINAL that may only rewrite part of the table (`WHERE`, `LIMIT`).
    Rounds,
    /// Rewrite every block once, together, so that the rows not mixed yet mix with
    /// the others. This is also the first clustering of a table.
    FullPass,
    /// Rewrite nothing: the rows not mixed yet are fewer than
    /// `VECTOR_FULL_PASS_NEW_DATA_PERCENT` of all rows. They keep their level, so they
    /// add up across statements until they reach the threshold.
    Skip,
}

/// The plan of a vector RECLUSTER FINAL over `blocks`. Rows below
/// `VECTOR_LEVEL_MIXED` are not mixed yet: new data, and data that the recluster after
/// writes clustered on its own. Only the full pass mixes them in; it runs when they
/// are all the data, or at least `VECTOR_FULL_PASS_NEW_DATA_PERCENT` of it. Blocks
/// excluded from recluster (level < 0) count as neither.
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
    /// The blocks in the latest snapshot of a table with a vector cluster key, or
    /// `None` for other tables.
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
                    });
                }
            }
        }
        Ok(Some(blocks))
    }

    #[async_backtrace::framed]
    pub async fn do_recluster(
        &self,
        ctx: Arc<dyn TableContext>,
        push_downs: Option<PushDownInfo>,
        scan: ReclusterScan,
        mode: ReclusterMode,
        budget: ReclusterRoundBudget,
        carry: &mut ReclusterFinalCarry,
        claimed_segments: &HashSet<String>,
        ttl: Option<Arc<TtlDrop>>,
    ) -> Result<Option<(ReclusterParts, Arc<TableSnapshot>)>> {
        let start = Instant::now();
        carry.scan_incomplete = false;
        let (limit, yield_after_scan) = match scan {
            ReclusterScan::Statement(limit) => (limit, false),
            ReclusterScan::YieldAfterRange(limit) => (limit, true),
        };

        if self.cluster_key_id().is_none() {
            return Ok(None);
        }

        // `LIMIT 0` requests no work.
        if limit == Some(0) {
            return Ok(None);
        }

        let Some(snapshot) = self
            .read_table_snapshot_with_policy(ctx.cache_policy())
            .await?
        else {
            // no snapshot, no recluster.
            return Ok(None);
        };

        let mut mutator =
            ReclusterMutator::try_create(self, ctx.clone(), snapshot.as_ref(), mode, budget)?
                .with_vector_full_pass(carry.vector_full_pass.clone())
                .with_ttl(ttl);

        // Cached candidates and scan progress belong to the original cluster key.
        let cluster_key_id = mutator.properties.cluster_key_info.cluster_key_id();
        if (!carry.pending.is_empty() || carry.scan_cursor != 0)
            && carry.cluster_key_id != cluster_key_id
        {
            debug!(
                "recluster: reset carry reason=cluster_key_changed old_cluster_key_id={} new_cluster_key_id={}",
                carry.cluster_key_id, cluster_key_id,
            );
            carry.scan_cursor = 0;
            carry.range_exhausted_cursor = None;
            carry.pending.clear();
        }
        carry.cluster_key_id = cluster_key_id;

        let max_threads = ctx.get_settings().get_max_threads()? as usize;
        let segment_limit = limit.unwrap_or(DEFAULT_RECLUSTER_SEGMENT_LIMIT);
        // LIMIT is applied to scan/window sizing, not task selection. It is a
        // soft scan bound because recluster still keeps a minimum candidate window.
        let chunk_size = if yield_after_scan && limit.is_none() {
            // The queued hook scans one default range per unit even on large nodes.
            DEFAULT_RECLUSTER_SEGMENT_LIMIT
        } else {
            segment_limit.max(max_threads * 4)
        };
        // LIMIT also caps one candidate window; select_segments treats this as
        // a soft upper bound when hotspot blocks are inseparable.
        let max_seg_num =
            segment_limit.min((max_threads * 2).max(DEFAULT_MIN_RECLUSTER_SEGMENT_WINDOW));
        // Only scalar Linear uses shared placement. Range builds a separate mutator
        // and keeps its fixed windows and wave budgets.
        let cap = segment_limit.min(MAX_SEGMENT_LOCATIONS_PER_CLAIM);
        if mutator.task_budget.is_some() && cap > max_seg_num {
            mutator.properties.max_window_segments = Some(cap);
        }
        let mutator = Arc::new(mutator);

        let number_segments = snapshot.segments.len();
        // Only candidates carried from another snapshot need table-wide relocation.
        // Background units retain a cursor, not candidate windows.
        let carry_index = (!carry.pending.is_empty())
            .then(|| index_segment_range(&snapshot.segments, 0..number_segments));
        let mut repack_count = 0;
        let mut recluster_segment_pruner = None;
        let mut decode_semaphore = None;

        let parts = loop {
            // Step 1: validate carried windows against the fresh snapshot.
            let carry_in = carry.pending.len();
            let valid_carry = std::mem::take(&mut carry.pending)
                .into_iter()
                .filter(|window| {
                    let within_budget = window.fits_budget(mutator.task_budget, budget.nodes, budget.input_bytes);
                    let valid = within_budget
                        && window.segments.iter().all(|(location, _)| {
                            carry_index.as_ref().is_some_and(|index| index.contains_key(location))
                                && !claimed_segments.contains(location.0.as_str())
                        });
                    if !valid {
                        debug!(
                            "recluster: carried window invalidated locations={} skip_reason=carried_location_missing_or_over_budget",
                            window.segments.len(),
                        );
                    }
                    valid
                })
                .collect::<Vec<_>>();

            // Count only stable windows inherited from the previous round. Windows found by the
            // verification scan below are not counted until another `do_recluster` call, so
            // clearing this cache can trigger at most one immediate retry of the current range.
            let cached_stable_window_count = valid_carry
                .iter()
                .filter(|window| !window.has_tasks())
                .count();
            let has_cached_stable_windows = cached_stable_window_count > 0;
            let scan_start = carry.scan_cursor.min(number_segments);
            let scan_end = scan_start.saturating_add(chunk_size).min(number_segments);

            debug!(
                "recluster: candidate scan mode={:?} carry_in={} carry_valid={} scan_cursor={} scan_start={} scan_end={} chunk_size={}",
                mode,
                carry_in,
                valid_carry.len(),
                carry.scan_cursor,
                scan_start,
                scan_end,
                chunk_size,
            );

            // Step 2: scan this fixed range, excluding still-carried windows.
            // Carried tasks count toward early accept before new probing.
            let mut early_accept_count = valid_carry
                .iter()
                .flat_map(|window| window.tasks.iter())
                .filter(|task| mutator.passes_early_accept(task))
                .count();
            let scan_locations = if scan_start < scan_end && early_accept_count < mutator.max_tasks
            {
                let scan_range = &snapshot.segments[scan_start..scan_end];
                let carry_locations = (!valid_carry.is_empty()).then(|| {
                    valid_carry
                        .iter()
                        .flat_map(|window| window.segments.iter().map(|(location, _)| location))
                        .collect::<HashSet<_>>()
                });
                let mut scan_locations = Vec::with_capacity(scan_range.len());
                for (offset, location) in scan_range.iter().enumerate() {
                    if claimed_segments.contains(location.0.as_str()) {
                        // Manual FINAL delegates this segment to its owner. Background jobs
                        // revisit only if a claim actually excluded input from their scan.
                        if yield_after_scan {
                            carry.skipped_claimed_ranges = true;
                        }
                        continue;
                    }
                    if carry_locations
                        .as_ref()
                        .is_some_and(|locations| locations.contains(location))
                    {
                        continue;
                    }
                    scan_locations.push(SegmentLocation {
                        segment_idx: scan_start + offset,
                        location: location.clone(),
                        snapshot_loc: None,
                    });
                }
                scan_locations
            } else {
                Vec::new()
            };
            let mut pending_windows = valid_carry;
            // Tracks whether LIMIT has consumed a non-pruned scan range.
            let mut scan_had_compact_segments = false;
            let mut expired_segments = Vec::new();

            if !scan_locations.is_empty() {
                if recluster_segment_pruner.is_none() {
                    recluster_segment_pruner = Some(Self::create_recluster_segment_pruner(
                        &ctx,
                        self.file_owner(),
                        self.schema_with_stream(),
                        self.get_operator(),
                        &push_downs,
                    )?);
                }
                let (pruning_ctx, segment_pruner, max_concurrency) = {
                    let (pruning_ctx, segment_pruner, max_concurrency) =
                        recluster_segment_pruner.as_ref().unwrap();
                    (
                        pruning_ctx.clone(),
                        segment_pruner.clone(),
                        *max_concurrency,
                    )
                };
                let probe_segments = Self::segment_pruning(
                    pruning_ctx,
                    segment_pruner,
                    max_concurrency,
                    scan_locations,
                )
                .await?;
                let (probe_segments, expired) = mutator
                    .split_expired_segments(probe_segments, carry, max_threads)
                    .await?;
                expired_segments = expired;

                let pct = if number_segments > 0 {
                    scan_end as f64 * 100.0 / number_segments as f64
                } else {
                    100.0
                };
                let status = format!(
                    "[FUSE-RECLUSTER] stage=scan | segs={}/{} ({:.1}%) probe={} | elapsed={}s",
                    scan_end,
                    number_segments,
                    pct,
                    probe_segments.len(),
                    start.elapsed().as_secs()
                );
                ctx.set_status_info(&status);

                if probe_segments.is_empty() {
                    debug!(
                        "recluster: build candidates skipped scan_start={} scan_end={} skip_reason=empty_compact_segments",
                        scan_start, scan_end,
                    );
                } else {
                    scan_had_compact_segments = true;
                    let segment_windows = mutator.select_segments(&probe_segments, max_seg_num)?;
                    let windows_num = segment_windows.len();
                    debug!(
                        "recluster: selected segment windows probe_segments={} window_count={} max_segments={}",
                        probe_segments.len(),
                        windows_num,
                        max_seg_num,
                    );

                    let probe_start = Instant::now();
                    let mut probe_windows = 0usize;
                    let mut probe_tasks = 0usize;
                    let probe_parallelism = (max_threads / 4).clamp(1, 8);
                    let decode_runtime = carry.decode_runtime(max_threads)?;
                    let decode_semaphore = decode_semaphore
                        .get_or_insert_with(|| Arc::new(Semaphore::new(max_threads * 2)))
                        .clone();
                    // Bound concurrent decoding when windows grow, always admitting one.
                    let probe_segments = probe_parallelism * max_seg_num * 2;
                    let mut segment_windows = segment_windows.into_iter().peekable();
                    while early_accept_count < mutator.max_tasks {
                        // Early accepts are competitors, not resource reservations.
                        // Each window may propose a complete executor-feasible batch.
                        let window_task_limit = mutator.task_budget.map_or_else(
                            || mutator.max_tasks.saturating_sub(early_accept_count),
                            |budget| budget.max_tasks(),
                        );

                        let mut batch = Vec::with_capacity(probe_parallelism);
                        let mut segments = 0;
                        while let Some(window) = segment_windows.next_if(|window| {
                            batch.is_empty()
                                || batch.len() < probe_parallelism
                                    && (mutator.properties.max_window_segments.is_none()
                                        || segments + window.len() <= probe_segments)
                        }) {
                            segments += window.len();
                            batch.push(window);
                        }
                        if batch.is_empty() {
                            break;
                        }

                        let batch_parallelism = probe_parallelism.min(batch.len());
                        let futures = batch.into_iter().map(|selected_segs| {
                            let mutator = mutator.clone();
                            let decode_runtime = decode_runtime.clone();
                            let decode_semaphore = decode_semaphore.clone();
                            async move {
                                mutator
                                    .probe_candidate_window(
                                        selected_segs,
                                        window_task_limit,
                                        decode_runtime,
                                        decode_semaphore,
                                    )
                                    .await
                            }
                        });

                        let probed = execute_futures_in_parallel(
                            futures,
                            batch_parallelism,
                            batch_parallelism,
                            "recluster-probe-window-worker".to_owned(),
                        )
                        .await?
                        .into_iter()
                        .collect::<Result<Vec<_>>>()?;

                        for window in probed {
                            probe_windows += 1;
                            probe_tasks += window.tasks.len();
                            early_accept_count += window
                                .tasks
                                .iter()
                                .filter(|task| mutator.passes_early_accept(task))
                                .count();
                            pending_windows.push(window);
                        }
                    }
                    debug!(
                        event = "recluster.probed",
                        table_id = self.get_id(),
                        candidate_windows = windows_num,
                        probed_windows = probe_windows,
                        probe_tasks = probe_tasks,
                        pending_windows = pending_windows.len(),
                        elapsed :? = probe_start.elapsed();
                        "Recluster windows probed"
                    );
                }
            }

            let (_, mut parts) = if pending_windows.is_empty() {
                (0, ReclusterParts::default())
            } else {
                // Step 3: choose task candidates. Reaching the early-accept
                // probe target prioritizes deep candidates, but does not reserve shared
                // execution slots. Placement below checks the full shared resources.
                let prioritize_early_accept = early_accept_count >= mutator.max_tasks;
                let mut sorted_tasks = Vec::new();
                for (window_idx, window) in pending_windows.iter().enumerate() {
                    for (task_idx, task) in window.tasks.iter().enumerate() {
                        sorted_tasks.push((
                            window_idx,
                            task_idx,
                            task.score,
                            prioritize_early_accept && mutator.passes_early_accept(task),
                        ));
                    }
                }
                sort_task_candidates(&mut sorted_tasks);

                let mut selected_task_indices = match mutator.task_budget {
                    Some(budget) => {
                        select_batched_task_candidates(&pending_windows, &sorted_tasks, budget)
                    }
                    None => {
                        select_task_candidates(&pending_windows, &sorted_tasks, mutator.max_tasks)
                    }
                };

                let mut selected = Vec::new();
                let mut remaining_windows = Vec::with_capacity(pending_windows.len());
                for (window_idx, window) in pending_windows.into_iter().enumerate() {
                    let task_indices = std::mem::take(&mut selected_task_indices[window_idx]);
                    if task_indices.is_empty() {
                        remaining_windows.push(window);
                    } else {
                        for &task_idx in &task_indices {
                            let task = &window.tasks[task_idx];
                            repack_count += usize::from(task.is_repack_only());
                            info!(
                                event = "recluster.candidate_selected",
                                table_id = self.get_id(),
                                window_idx,
                                task_idx,
                                base_level = task.base_level,
                                task_kind :? = task.kind,
                                repack_only = task.is_repack_only(),
                                max_depth = task.score.max_depth,
                                avg_depth = task.score.average_depth,
                                block_count = task.selected_block_count(),
                                block_size = task.score.selected_total_bytes;
                                "Recluster candidate selected"
                            );
                        }
                        // Any selected task consumes its whole window.
                        selected.push((window, task_indices));
                    }
                }
                pending_windows = remaining_windows;

                // Step 4: build ReclusterParts from selected candidates.
                if selected.is_empty() {
                    (0, ReclusterParts::default())
                } else {
                    let range_index;
                    let index = if let Some(index) = &carry_index {
                        index
                    } else {
                        range_index = index_segment_range(&snapshot.segments, scan_start..scan_end);
                        &range_index
                    };
                    mutator.materialize_task_candidates(index, selected).await?
                }
            };

            parts.deleted_rows += mutator.drop_expired_segments(
                expired_segments,
                &mut parts.removed_segment_indexes,
                &mut parts.removed_segment_summary,
            );

            if parts.removed_segment_indexes.len() > MAX_SEGMENT_LOCATIONS_PER_CLAIM {
                return Err(ErrorCode::Internal(format!(
                    "recluster selected {} segments, exceeding the maximum claim size of {}",
                    parts.removed_segment_indexes.len(),
                    MAX_SEGMENT_LOCATIONS_PER_CLAIM,
                )));
            }
            if !parts.is_empty() {
                // Keep unselected windows as best-effort continuation state for this scan range.
                // Empty windows cache stable probes while other tasks are still being rewritten.
                // Once real tasks are exhausted, the branch below drops this cache and verifies the
                // whole range once against the latest snapshot before declaring it stable.
                carry.pending = pending_windows;
                carry.scan_cursor = scan_start;
                carry.scan_incomplete = true;
                break parts;
            }

            if has_cached_stable_windows {
                debug!(
                    "recluster: verify candidate range without stable-window cache scan_start={} scan_end={} stable_windows={}",
                    scan_start, scan_end, cached_stable_window_count,
                );
                carry.pending.clear();
                continue;
            }

            // Step 5: stable range, advance to the next scan range.
            carry.pending.clear();
            carry.scan_cursor = scan_end;
            carry.range_exhausted_cursor = None;
            debug!(
                "recluster: candidate stable range advanced next_scan_start={} number_segments={}",
                scan_end, number_segments,
            );
            // Manual LIMIT retains its statement semantics. Background jobs use the
            // same window bound, but yield and continue after stable ranges as well.
            carry.scan_incomplete = scan_end < number_segments;
            if scan_end >= number_segments
                || yield_after_scan
                || (limit.is_some() && scan_had_compact_segments)
            {
                break parts;
            }
        };

        // Background units yield after a range. Remember a blocked candidate
        // until the scan ends or a commit resets the scan on the new snapshot.
        let blocked = if yield_after_scan {
            carry.over_budget |= mutator.over_budget();
            !carry.scan_incomplete && carry.over_budget
        } else {
            budget.nodes > 1 && mutator.over_budget()
        };
        if parts.is_empty() && blocked {
            return Err(ErrorCode::NoResourcesAvailable(format!(
                "No Recluster candidate fits the input budget of {} bytes per node",
                budget.input_bytes
            )));
        }

        // Manual Conservative statements reset scan state while keeping a started
        // vector full pass. Background jobs retain scan progress across execution
        // units, validated against the latest snapshot on the next round.
        if !yield_after_scan && mode != ReclusterMode::Aggressive {
            carry.reset();
        }

        let recluster_seg_num = parts.removed_segment_indexes.len() as u64;
        let elapsed_time = start.elapsed();
        info!(
            event = "recluster.planned",
            table_id = self.get_id(),
            strategy = format!("{:?}", mutator.properties.cluster_key_info.cluster_type).as_str(),
            mode = format!("{:?}", mode).as_str(),
            tasks = parts.tasks.len(),
            repack_count,
            segments = recluster_seg_num,
            block_count = parts.tasks.iter().map(|task| task.parts.len()).sum::<usize>();
            "Recluster planned"
        );
        metrics_inc_recluster_build_task_milliseconds(elapsed_time.as_millis() as u64);
        metrics_inc_recluster_segment_nums_scheduled(recluster_seg_num);

        Ok(Some((parts, snapshot)))
    }

    pub fn create_recluster_segment_pruner(
        ctx: &Arc<dyn TableContext>,
        file_owner: Arc<TableFileOwner>,
        schema: TableSchemaRef,
        dal: Operator,
        push_down: &Option<PushDownInfo>,
    ) -> Result<(Arc<PruningContext>, Arc<SegmentPruner>, usize)> {
        let max_threads = ctx.get_settings().get_max_threads()? as usize;
        let mut max_concurrency = std::cmp::max(max_threads, 10);
        if ctx.is_automatic_maintenance() {
            max_concurrency = max_concurrency
                .min(ctx.get_settings().get_max_storage_io_requests()? as usize)
                .max(1);
        }
        if max_concurrency > max_threads {
            warn!(
                "recluster: max_threads setting too low {}, increased to {}",
                max_threads, max_concurrency
            );
        }

        // During re-cluster, we do not rebuild missing bloom index.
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

        // Keep segment metadata pruning bounded for large snapshot ranges. Results are accumulated
        // in input order so strategy tie-breaking remains deterministic across pruning waves.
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

#[cfg(test)]
mod tests {
    use databend_common_catalog::plan::ReclusterTaskKind;
    use databend_storages_common_table_meta::meta::SegmentInfo;
    use databend_storages_common_table_meta::meta::Statistics;

    use super::*;
    use crate::operations::recluster::ReclusterTaskCandidate;

    #[test]
    fn test_vector_final_plan() {
        // (level, rows) of each block.
        let plan = |blocks: &[(i32, u64)]| {
            let blocks: Vec<_> = blocks
                .iter()
                .enumerate()
                .map(|(i, (level, rows))| VectorReclusterBlock {
                    location: format!("b{i}"),
                    level: *level,
                    rows: *rows,
                })
                .collect();
            vector_final_plan(&blocks)
        };
        use VectorFinalPlan::*;
        // First clustering, also of data the recluster after writes clustered on its
        // own, which only the full pass mixes.
        assert_eq!(plan(&[(0, 100), (0, 100)]), FullPass);
        assert_eq!(plan(&[(1, 100), (1, 100), (0, 10)]), FullPass);
        // Nothing to mix.
        assert_eq!(plan(&[]), Skip);
        assert_eq!(plan(&[(2, 100), (3, 100)]), Skip);
        // Rows not mixed yet from 10% of all rows, new or clustered on their own, also
        // in a single block.
        assert_eq!(plan(&[(2, 900), (0, 100)]), FullPass);
        assert_eq!(plan(&[(2, 500), (3, 400), (1, 60), (0, 40)]), FullPass);
        // Below 10%: they stay as they are to add up.
        assert_eq!(plan(&[(2, 901), (0, 99)]), Skip);
        assert_eq!(plan(&[(2, 901), (1, 50), (0, 49)]), Skip);
        // Blocks excluded from recluster (level < 0) count as neither.
        assert_eq!(plan(&[(-1, 1000), (2, 900), (0, 100)]), FullPass);
        assert_eq!(plan(&[(-1, 100)]), Skip);
    }

    fn score(priority: usize) -> CandidateScore {
        CandidateScore {
            selected_total_bytes: priority,
            max_depth: priority,
            average_depth: priority as f64,
        }
    }

    fn candidate(selected_positions: impl IntoIterator<Item = usize>) -> ReclusterTaskCandidate {
        ReclusterTaskCandidate {
            score: score(1),
            selected_blocks: selected_positions
                .into_iter()
                .map(|position| (position, vec![0]))
                .collect(),
            base_level: 0,
            input_level_stats: Vec::new(),
            kind: ReclusterTaskKind::SortBlocks,
        }
    }

    fn window(prefix: &str, segment_count: usize) -> ReclusterCandidateWindow {
        ReclusterCandidateWindow {
            segments: (0..segment_count)
                .map(|index| ((format!("{}-{}", prefix, index), 0), None))
                .collect(),
            tasks: vec![candidate(0..segment_count)],
            atomic_tasks: false,
        }
    }

    fn repack_window(prefix: &str, segment_count: usize) -> ReclusterCandidateWindow {
        let mut window = window(prefix, segment_count);
        let segment_info = Arc::new(SegmentInfo::new(vec![], Statistics::default()));
        for (_, info) in &mut window.segments {
            *info = Some(segment_info.clone());
        }
        window.tasks = vec![candidate(std::iter::empty())];
        window
    }

    #[test]
    fn test_task_ranking_uses_score_without_early_priority() {
        let mut ranked = vec![
            (0, 0, score(1), false),
            (1, 0, score(3), false),
            (2, 0, score(2), false),
        ];

        sort_task_candidates(&mut ranked);

        assert_eq!(
            ranked
                .into_iter()
                .map(|(window_idx, _, _, _)| window_idx)
                .collect::<Vec<_>>(),
            vec![1, 2, 0]
        );
    }

    #[test]
    fn test_task_selection_skips_claim_overflow_and_uses_remaining_budget() {
        let windows = vec![
            window("first", 10),
            window("oversized", 120),
            window("last", 5),
        ];
        let mut ranked = vec![
            (2, 0, score(100), false),
            (1, 0, score(2), true),
            (0, 0, score(3), true),
        ];
        sort_task_candidates(&mut ranked);

        let selected = select_task_candidates(&windows, &ranked, 3);

        assert_eq!(selected, vec![vec![0], vec![], vec![0]]);
        assert_eq!(
            select_batched_task_candidates(&windows, &ranked, ReclusterTaskBudget {
                nodes: 3,
                tasks_per_node: 1,
                bytes_per_node: 100,
            }),
            selected
        );
    }

    #[test]
    fn test_task_selection_accepts_exact_claim_limit() {
        let windows = vec![window("first", 10), window("second", 118)];
        let ranked = vec![(0, 0, score(2), false), (1, 0, score(1), false)];

        let selected = select_task_candidates(&windows, &ranked, 2);

        assert_eq!(selected, vec![vec![0], vec![0]]);
    }

    #[test]
    fn test_task_selection_counts_repack_window_segments() {
        let windows = vec![
            window("first", 10),
            repack_window("repack", 120),
            window("last", 5),
        ];
        let ranked = vec![
            (0, 0, score(3), false),
            (1, 0, score(2), false),
            (2, 0, score(1), false),
        ];

        let selected = select_task_candidates(&windows, &ranked, 3);

        assert_eq!(selected, vec![vec![0], vec![], vec![0]]);
    }

    #[test]
    fn test_carry_resets_preserve_vector_pass() {
        let mut carry = ReclusterFinalCarry::default();
        let blocks = HashSet::from(["block".to_string()]);
        carry.start_vector_full_pass(blocks.clone());
        carry.scan_cursor = 8;
        carry.reset();
        assert_eq!(carry.scan_cursor, 0);
        assert_eq!(carry.vector_full_pass.as_deref(), Some(&blocks));

        carry.scan_cursor = 8;
        carry.scan_incomplete = true;
        carry.skipped_claimed_ranges = true;
        carry.over_budget = true;
        carry.release_round_resources();
        assert!(carry.over_budget);
        assert!(carry.skipped_claimed_ranges());
        carry.reset_candidates();
        assert_eq!(carry.scan_cursor, 0);
        assert!(!carry.skipped_claimed_ranges());
        assert!(!carry.scan_incomplete());
        assert!(!carry.over_budget);
        assert_eq!(carry.vector_full_pass.as_deref(), Some(&blocks));
    }

    #[test]
    fn test_task_selection_counts_segment_union() {
        let mut shared_window = window("shared", MAX_SEGMENT_LOCATIONS_PER_CLAIM);
        shared_window.tasks = vec![candidate(0..120), candidate(110..128)];
        let windows = vec![shared_window];
        let ranked = vec![(0, 0, score(2), false), (0, 1, score(1), false)];

        let selected = select_task_candidates(&windows, &ranked, 2);

        assert_eq!(selected, vec![vec![0, 1]]);
    }

    #[test]
    fn test_carried_window_rechecks_topology_and_bytes() {
        let mut joint = window("joint", 2);
        joint.tasks = vec![candidate([0]), candidate([1])];
        joint.atomic_tasks = true;
        joint.tasks[0].score.selected_total_bytes = 5;
        assert!(joint.fits_budget(None, 2, 5));
        assert!(!joint.fits_budget(None, 1, 5));
        assert!(!joint.fits_budget(None, 2, 4));
        assert!(repack_window("metadata", 1).fits_budget(None, 1, 0));
    }

    #[test]
    fn test_joint_winner_is_selected_atomically() {
        let mut joint = window("joint", 2);
        joint.tasks = vec![candidate([0]), candidate([1])];
        joint.atomic_tasks = true;
        for task in &mut joint.tasks {
            task.kind = ReclusterTaskKind::MergeBlocks;
        }
        let mut other = window("other", 1);
        other.tasks[0].kind = ReclusterTaskKind::MergeBlocks;
        let windows = vec![joint, other];
        let ranked = vec![
            (0, 0, score(3), false),
            (1, 0, score(2), false),
            (0, 1, score(1), false),
        ];

        let selected = select_task_candidates(&windows, &ranked, 2);

        assert_eq!(selected, vec![vec![0, 1], vec![]]);
        assert_eq!(
            select_batched_task_candidates(&windows, &ranked, ReclusterTaskBudget {
                nodes: 1,
                tasks_per_node: 4,
                bytes_per_node: 2,
            }),
            selected
        );
    }

    #[test]
    fn test_batched_selection_keeps_eight_task_winner_within_node_budget() {
        for (task_count, tasks_per_node, bytes, accepted) in [
            (8, 8, 200, true),
            (8, 8, 199, false),
            (8, 7, 200, false),
            (9, 9, 225, false),
        ] {
            let mut joint = window("joint", task_count);
            joint.atomic_tasks = true;
            joint.tasks = (0..task_count)
                .map(|index| {
                    let mut task = candidate([index]);
                    task.kind = ReclusterTaskKind::MergeBlocks;
                    task.score.selected_total_bytes = 25;
                    task
                })
                .collect();
            // A sort task must remain exclusive even when the byte budget has room.
            let other = window("other", 1);
            let windows = vec![joint, other];
            let ranked = vec![(0, 0, score(2), false), (1, 0, score(1), false)];
            let expected = if accepted {
                vec![(0..task_count).collect(), vec![]]
            } else {
                vec![vec![], vec![0]]
            };
            assert_eq!(
                select_batched_task_candidates(&windows, &ranked, ReclusterTaskBudget {
                    nodes: 1,
                    tasks_per_node,
                    bytes_per_node: bytes,
                }),
                expected,
                "tasks={task_count}, tasks_per_node={tasks_per_node}, bytes={bytes}"
            );
        }
    }
}
