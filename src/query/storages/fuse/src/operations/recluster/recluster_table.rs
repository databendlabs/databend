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
use crate::operations::recluster::CandidateScore;
use crate::operations::recluster::ReclusterCandidateKind;
use crate::operations::recluster::ReclusterCandidateWindow;
use crate::operations::recluster::ReclusterFinalCarry;
use crate::operations::recluster::ReclusterMode;
use crate::operations::recluster::ReclusterMutator;
use crate::operations::recluster::ReclusterSelectionStats;
use crate::operations::recluster::ReclusterTaskBudget;
use crate::operations::recluster::VECTOR_LEVEL_MIXED;
use crate::operations::recluster::VECTOR_LEVEL_NEW;
use crate::pruning::PruningContext;
use crate::pruning::SegmentPruner;

const DEFAULT_RECLUSTER_SEGMENT_LIMIT: usize = 1024;
const DEFAULT_MIN_RECLUSTER_SEGMENT_WINDOW: usize = 32;

type RankedTaskCandidate = (usize, usize, CandidateScore, bool);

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
                .map(|task| (task.score.selected_total_bytes, task.task_kind)),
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
        limit: Option<usize>,
        mode: ReclusterMode,
        carry: &mut ReclusterFinalCarry,
        claimed_segments: &HashSet<String>,
    ) -> Result<Option<(ReclusterParts, Arc<TableSnapshot>)>> {
        let start = Instant::now();

        ctx.set_status_info("[FUSE-RECLUSTER] Starting recluster operation");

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

        let mutator = Arc::new(
            ReclusterMutator::try_create(self, ctx.clone(), snapshot.as_ref(), mode)?
                .with_vector_full_pass(carry.vector_full_pass.clone()),
        );

        // Carry is tied to the current cluster key because cached block metas
        // may be normalized during candidate probing.
        let carry_has_state =
            !carry.pending.is_empty() || carry.scan_cursor != 0 || !carry.tail.pending.is_empty();
        if carry_has_state
            && carry.cluster_key_id != mutator.properties.cluster_key_info.cluster_key_id()
        {
            debug!(
                "recluster: reset carry reason=cluster_key_changed old_cluster_key_id={} new_cluster_key_id={}",
                carry.cluster_key_id,
                mutator.properties.cluster_key_info.cluster_key_id(),
            );
            carry.scan_cursor = 0;
            carry.pending.clear();
            carry.tail = Default::default();
        }
        carry.cluster_key_id = mutator.properties.cluster_key_info.cluster_key_id();

        let max_threads = ctx.get_settings().get_max_threads()? as usize;
        let segment_limit = limit.unwrap_or(DEFAULT_RECLUSTER_SEGMENT_LIMIT);
        // LIMIT is applied to scan/window sizing, not task selection. It is a
        // soft scan bound because recluster still keeps a minimum candidate window.
        let chunk_size = segment_limit.max(max_threads * 4);
        // LIMIT also caps one candidate window; select_segments treats this as
        // a soft upper bound when hotspot blocks are inseparable.
        let max_seg_num =
            segment_limit.min((max_threads * 2).max(DEFAULT_MIN_RECLUSTER_SEGMENT_WINDOW));

        // Snapshot index for carry validation and task materialization.
        let live_segments = snapshot
            .segments
            .iter()
            .enumerate()
            .map(|(idx, location)| (location, idx))
            .collect::<HashMap<_, _>>();
        let number_segments = snapshot.segments.len();
        let mut repack_count = 0;
        let mut recluster_segment_pruner = None;
        let mut decode_semaphore = None;
        // Tail rounds keep their progress in the carry, which only an aggressive FINAL keeps
        // across rounds. LIMIT bounds the scan, and a vector full pass rewrites its blocks
        // wherever they are.
        let tail_rounds = mode == ReclusterMode::Aggressive
            && limit.is_none()
            && carry.vector_full_pass.is_none()
            && ctx.get_settings().get_enable_recluster_tail_rounds()?;
        if tail_rounds && carry.tail.finished {
            return Ok(Some((ReclusterParts::default(), snapshot)));
        }
        let mut tail_round = tail_rounds
            && carry
                .tail
                .wants_tail_round(mutator.early_accept_depth(), mutator.shallow_depth());

        let parts = loop {
            // Step 1: pick the scan range: the head range at the scan cursor, or in a tail
            // round the range before the scanned tail, never reaching into the head range.
            let head_start = carry.scan_cursor.min(number_segments);
            let head_end = head_start.saturating_add(chunk_size).min(number_segments);
            let tail_end = carry
                .tail
                .unscanned_end(&live_segments, number_segments)
                .clamp(head_end, number_segments);
            let (scan_start, scan_end) = if tail_round {
                (tail_end.saturating_sub(chunk_size).max(head_end), tail_end)
            } else {
                (head_start, head_end)
            };
            if tail_round && scan_start >= scan_end {
                info!(
                    "recluster: tail rounds scanned the tail head_end={} number_segments={}",
                    head_end, number_segments,
                );
                carry.tail.done = true;
                carry.tail.pending.clear();
                tail_round = false;
                continue;
            }

            // Validate the carried windows of the range against the fresh snapshot.
            let carried = if tail_round {
                std::mem::take(&mut carry.tail.pending)
            } else {
                std::mem::take(&mut carry.pending)
            };
            let carry_in = carried.len();
            let valid_carry = carried
                .into_iter()
                .filter(|window| {
                    let within_budget = mutator.task_budget.is_none_or(|budget| {
                        budget.assign(window.tasks.iter().filter(|task| !task.is_repack_only())
                            .map(|task| (task.score.selected_total_bytes, task.task_kind))).is_some()
                    });
                    let valid = within_budget
                        && window.segments.iter().all(|(location, _)| {
                            live_segments.contains_key(location)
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

            debug!(
                "recluster: candidate scan mode={:?} tail_round={} carry_in={} carry_valid={} scan_cursor={} scan_start={} scan_end={} chunk_size={}",
                mode,
                tail_round,
                carry_in,
                valid_carry.len(),
                carry.scan_cursor,
                scan_start,
                scan_end,
                chunk_size,
            );

            // Step 2: scan this fixed range, excluding still-carried windows of both the head
            // and the tail.
            // Carried tasks count toward early accept before new probing. When they already
            // reach it, the range is still scanned to repack its windows, without probing.
            let mut early_accept_count = valid_carry
                .iter()
                .flat_map(|window| window.tasks.iter())
                .filter(|task| mutator.passes_early_accept(task))
                .count();
            let scan_locations = if scan_start < scan_end
                && (early_accept_count < mutator.max_tasks || mutator.compacts_window_segments())
            {
                let scan_range = &snapshot.segments[scan_start..scan_end];
                let other_carry = if tail_round {
                    &carry.pending
                } else {
                    &carry.tail.pending
                };
                let carry_locations = valid_carry
                    .iter()
                    .chain(other_carry)
                    .flat_map(|window| window.segments.iter().map(|(location, _)| location))
                    .collect::<HashSet<_>>();
                let mut scan_locations = Vec::with_capacity(scan_range.len());
                for (offset, location) in scan_range.iter().enumerate() {
                    // Intentional FINAL semantics: claimed segments are treated as work delegated
                    // to concurrent recluster tasks. This statement does not wait for claim owners;
                    // if every remaining candidate is claimed, it may return success even if an
                    // owner later fails. A subsequent RECLUSTER statement can pick that work up.
                    if claimed_segments.contains(location.0.as_str())
                        || carry_locations.contains(location)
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
            // Windows not probed this round that are repacked as a whole.
            let mut compaction_windows = Vec::new();
            // Tracks whether LIMIT has consumed a non-pruned scan range.
            let mut scan_had_compact_segments = false;

            if !scan_locations.is_empty() {
                let scan_segments = scan_locations.len();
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

                let status = format!(
                    "[FUSE-RECLUSTER] Scanned segment range: tail_round={} scan_start={} scan_end={} scanned_segments={} probe_segments={} segment_progress={}/{} elapsed={:?}",
                    tail_round,
                    scan_start,
                    scan_end,
                    scan_segments,
                    probe_segments.len(),
                    scan_end,
                    number_segments,
                    start.elapsed()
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
                    let mut segment_windows = segment_windows.into_iter();
                    while early_accept_count < mutator.max_tasks {
                        // Early accepts are competitors, not resource reservations.
                        // Each window may propose a complete executor-feasible batch.
                        let window_task_limit = mutator.task_budget.map_or_else(
                            || mutator.max_tasks.saturating_sub(early_accept_count),
                            |budget| budget.max_tasks(),
                        );

                        let batch = segment_windows
                            .by_ref()
                            .take(probe_parallelism)
                            .collect::<Vec<_>>();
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
                    // The windows left unprobed are repacked if their blocks fit in fewer
                    // segments; their tasks are found by a later round.
                    if mutator.compacts_window_segments() {
                        for segments in segment_windows {
                            compaction_windows.extend(mutator.compaction_window(segments)?);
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

            // The maximum depth of the tasks selected by this round.
            let mut selected_depth = 0;
            let (_, parts) = if pending_windows.is_empty() && compaction_windows.is_empty() {
                (0, ReclusterParts::default())
            } else {
                // Step 3: choose task candidates. Reaching the early-accept
                // probe target prioritizes deep candidates, but does not reserve shared
                // execution slots. Placement below checks the full shared resources.
                let prioritize_early_accept = early_accept_count >= mutator.max_tasks;
                let mut depth_candidates = 0usize;
                let mut repack_candidates = 0usize;
                let mut selection_stats = ReclusterSelectionStats::default();
                for window in &pending_windows {
                    selection_stats += window.selection_stats;
                    for task in &window.tasks {
                        match task.kind {
                            ReclusterCandidateKind::Depth => depth_candidates += 1,
                            ReclusterCandidateKind::Repack => repack_candidates += 1,
                        }
                    }
                }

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
                // The head has shallow tasks only, and nothing is left behind it: the statement
                // ends rather than follow the writes, leaving those tasks to a later recluster.
                // This round still repacks its windows.
                let max_selected_depth = selected_task_indices
                    .iter()
                    .zip(&pending_windows)
                    .flat_map(|(indices, window)| {
                        indices.iter().map(|&idx| window.tasks[idx].score.max_depth)
                    })
                    .max()
                    .unwrap_or(0);
                if tail_rounds
                    && !tail_round
                    && (carry.tail.done || tail_end <= head_end)
                    && (max_selected_depth as f64) < mutator.shallow_depth()
                {
                    info!(
                        "recluster: tail rounds end the statement with shallow head tasks max_depth={} shallow_depth={}",
                        max_selected_depth,
                        mutator.shallow_depth(),
                    );
                    selected_task_indices.iter_mut().for_each(Vec::clear);
                    carry.tail.finished = true;
                }
                selected_depth = max_selected_depth;
                let mut selected_count = 0;
                let mut selected_blocks = 0;
                for (window_idx, indices) in selected_task_indices.iter().enumerate() {
                    selected_count += indices.len();
                    for &task_idx in indices {
                        selected_blocks +=
                            pending_windows[window_idx].tasks[task_idx].selected_block_count();
                    }
                }
                // Every window flagged to be repacked is, whether a task of it is selected
                // or not: the segment claims of a round are split to cover them all.
                let compacted = pending_windows
                    .iter()
                    .chain(&compaction_windows)
                    .filter(|window| window.compact_segments);
                let compacted_windows = compacted.clone().count();
                let compacted_segments =
                    compacted.map(|window| window.segments.len()).sum::<usize>();

                info!(
                    "recluster: candidate selection summary scanned_blocks={} eligible_blocks={} depth_candidates={} repack_candidates={} selected_tasks={} selected_blocks={} compacted_windows={} compacted_segments={} max_tasks={} skipped_negative_level_blocks={} skipped_terminal_level_blocks={} skipped_terminal_level_bytes={}",
                    selection_stats.scanned_blocks,
                    selection_stats.eligible_blocks,
                    depth_candidates,
                    repack_candidates,
                    selected_count,
                    selected_blocks,
                    compacted_windows,
                    compacted_segments,
                    mutator.max_tasks,
                    selection_stats.skipped_negative_level_blocks,
                    selection_stats.skipped_terminal_level_blocks,
                    selection_stats.skipped_terminal_level_bytes,
                );
                debug!(
                    "recluster: candidate level distribution level_0={} level_1_3={} level_4_8={} level_9_31={} level_ge_32={}",
                    selection_stats.level_0,
                    selection_stats.level_1_3,
                    selection_stats.level_4_8,
                    selection_stats.level_9_31,
                    selection_stats.level_ge_32,
                );

                let mut selected = Vec::new();
                let mut remaining_windows = Vec::with_capacity(pending_windows.len());
                for (window_idx, window) in pending_windows.into_iter().enumerate() {
                    let task_indices = std::mem::take(&mut selected_task_indices[window_idx]);
                    if task_indices.is_empty() && window.compact_segments {
                        // Repacked without a rewrite task; its tasks are found again by a
                        // later round.
                        selected.push((window, task_indices));
                    } else if task_indices.is_empty() {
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
                                candidate_kind :? = task.kind,
                                task_kind :? = task.task_kind,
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
                selected.extend(
                    std::mem::take(&mut compaction_windows)
                        .into_iter()
                        .map(|window| (window, Vec::new())),
                );

                // Step 4: build ReclusterParts from selected candidates.
                mutator
                    .materialize_task_candidates(&live_segments, selected)
                    .await?
            };

            // Tasks fit in one segment claim. Repacked windows add segments beyond it, which
            // the caller claims in several claims.
            if !mutator.compacts_window_segments()
                && parts.removed_segment_indexes.len() > MAX_SEGMENT_LOCATIONS_PER_CLAIM
            {
                return Err(ErrorCode::Internal(format!(
                    "recluster selected {} segments, exceeding the maximum claim size of {}",
                    parts.removed_segment_indexes.len(),
                    MAX_SEGMENT_LOCATIONS_PER_CLAIM,
                )));
            }
            if !parts.is_empty() && tail_round {
                // Unselected windows stay with the tail range, which the next tail round
                // continues.
                carry.tail.pending = pending_windows;
                carry.tail.head_rounds = 0;
                break parts;
            }
            if !parts.is_empty() {
                // Keep unselected windows as best-effort continuation state for this scan range.
                // Empty windows cache stable probes while other tasks are still being rewritten.
                // Once real tasks are exhausted, the branch below drops this cache and verifies the
                // whole range once against the latest snapshot before declaring it stable.
                carry.pending = pending_windows;
                carry.scan_cursor = scan_start;
                carry.tail.head_rounds += 1;
                carry.tail.head_depth = Some(selected_depth);
                break parts;
            }

            if carry.tail.finished {
                break parts;
            }

            if has_cached_stable_windows {
                // The carried windows of the range were taken above: the range is scanned
                // again in full.
                debug!(
                    "recluster: verify candidate range without stable-window cache tail_round={} scan_start={} scan_end={} stable_windows={}",
                    tail_round, scan_start, scan_end, cached_stable_window_count,
                );
                continue;
            }

            // Step 5: stable range, advance to the next scan range.
            if tail_round {
                // The scanned tail grows toward the head; the next tail range is scanned in
                // this call, until the tail is scanned.
                carry.tail.scanned_from = Some((
                    snapshot.segments[scan_start].clone(),
                    number_segments - scan_start,
                ));
                debug!(
                    "recluster: tail range stable next_tail_end={} number_segments={}",
                    scan_start, number_segments,
                );
                continue;
            }
            carry.scan_cursor = scan_end;
            debug!(
                "recluster: candidate stable range advanced next_scan_start={} number_segments={}",
                scan_end, number_segments,
            );
            // The head reached the scanned tail: the whole table is scanned.
            if tail_rounds && carry.tail.done && scan_end >= tail_end {
                break parts;
            }
            // LIMIT stops after the first non-pruned scan range.
            if scan_end >= number_segments || (limit.is_some() && scan_had_compact_segments) {
                break parts;
            }
        };

        if mode != ReclusterMode::Aggressive {
            // Keeps a started vector full pass.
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
        ctx.set_status_info(&format!(
            "[FUSE-RECLUSTER] Task planning completed: elapsed={:?}",
            elapsed_time,
        ));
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
        let max_concurrency = std::cmp::max(max_threads, 10);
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
            None,
            vec![],
            BloomIndexColumns::None,
            vec![],
            HashSet::new(),
            std::collections::BTreeMap::new(),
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
            kind: ReclusterCandidateKind::Depth,
            task_kind: ReclusterTaskKind::SortBlocks,
        }
    }

    fn window(prefix: &str, segment_count: usize) -> ReclusterCandidateWindow {
        ReclusterCandidateWindow {
            segments: (0..segment_count)
                .map(|index| ((format!("{}-{}", prefix, index), 0), None))
                .collect(),
            tasks: vec![candidate(0..segment_count)],
            selection_stats: ReclusterSelectionStats::default(),
            atomic_tasks: false,
            compact_segments: false,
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
    fn test_task_selection_counts_segment_union() {
        let mut shared_window = window("shared", MAX_SEGMENT_LOCATIONS_PER_CLAIM);
        shared_window.tasks = vec![candidate(0..120), candidate(110..128)];
        let windows = vec![shared_window];
        let ranked = vec![(0, 0, score(2), false), (0, 1, score(1), false)];

        let selected = select_task_candidates(&windows, &ranked, 2);

        assert_eq!(selected, vec![vec![0, 1]]);
    }

    #[test]
    fn test_joint_winner_is_selected_atomically() {
        let mut joint = window("joint", 2);
        joint.tasks = vec![candidate([0]), candidate([1])];
        joint.atomic_tasks = true;
        for task in &mut joint.tasks {
            task.task_kind = ReclusterTaskKind::MergeBlocks;
        }
        let mut other = window("other", 1);
        other.tasks[0].task_kind = ReclusterTaskKind::MergeBlocks;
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
                    task.task_kind = ReclusterTaskKind::MergeBlocks;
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
