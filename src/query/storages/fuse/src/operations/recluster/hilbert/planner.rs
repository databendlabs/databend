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

//! 2D Hilbert space-filling curve MBR window and task planner.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::ops::Range;
use std::sync::Arc;

use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::Expr;
use databend_storages_common_table_meta::meta::ClusterStatistics;
use databend_storages_common_table_meta::meta::valid_cluster_stats_hilbert_minmax;
use databend_storages_common_table_meta::table::HILBERT_CLUSTER_DIMENSIONS;
use log::debug;

use crate::FuseTable;
use crate::operations::TtlDrop;
use crate::operations::recluster::base::CandidateScore;
use crate::operations::recluster::base::ProbedSegment;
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
use crate::statistics::HilbertRect;
use crate::statistics::hilbert_rect_from_stats;
use crate::statistics::rank_hilbert_rects;

pub fn can_reuse_hilbert_stats(
    properties: &ReclusterProperties,
    stats: &ClusterStatistics,
) -> bool {
    stats.cluster_key_id == properties.cluster_key_info.cluster_key_id()
        && stats.min().len() == properties.prepared_cluster_key_exprs.len()
        && stats.max().len() == properties.prepared_cluster_key_exprs.len()
        && valid_cluster_stats_hilbert_minmax(stats, HILBERT_CLUSTER_DIMENSIONS).is_some()
}

pub fn select_hilbert_segments(
    scanner: &ReclusterScanner,
    compact_segments: &[ProbedSegment],
    soft_min_segments: usize,
) -> Result<Vec<Vec<SelectedReclusterSegment>>> {
    let properties = &scanner.properties;
    let block_per_segment = properties.block_thresholds.block_per_segment;
    let mut segments = Vec::with_capacity(compact_segments.len());
    let mut bounds = Vec::with_capacity(compact_segments.len());
    let mut total_blocks = 0usize;

    for (loc, info) in compact_segments {
        let stats = match info.summary.cluster_stats.as_ref() {
            Some(s) if can_reuse_hilbert_stats(properties, s) => s.clone(),
            other => {
                scanner.build_cluster_stats(other, &info.summary.col_stats, info.summary.row_count)
            }
        };
        let block_count = info.summary.block_count as usize;
        if stats.level < 0 && block_count >= block_per_segment {
            continue;
        }
        total_blocks += block_count;
        segments.push(SelectedReclusterSegment {
            loc: loc.clone(),
            info: info.clone(),
        });
        bounds.push(hilbert_rect_from_stats(&stats)?);
    }

    let soft_min_segments = soft_min_segments.max(1).min(segments.len().max(1));
    let mut assigned = vec![false; bounds.len()];
    let mut owners = vec![None; bounds.len()];
    let mut open: Vec<Option<Vec<usize>>> = Vec::new();
    let mut windows = Vec::new();

    let expected_window_count = bounds.len().div_ceil(soft_min_segments);
    let boxes = rank_hilbert_rects(&bounds);
    for witness in top_witnesses(&boxes, witness_budget(expected_window_count)) {
        let members = members_at_witness(&boxes, witness)
            .into_iter()
            .filter(|idx| !assigned[*idx])
            .collect::<Vec<_>>();
        if members.len() < 2 {
            continue;
        }

        let mut matches = members
            .iter()
            .filter_map(|idx| owners[*idx])
            .collect::<Vec<_>>();
        matches.sort_unstable();
        matches.dedup();
        let owner = matches.first().copied().unwrap_or_else(|| {
            open.push(None);
            open.len() - 1
        });
        let mut window = open[owner].take().unwrap_or_default();
        for other in matches.into_iter().skip(1) {
            if let Some(members) = open[other].take() {
                window.extend(members);
            }
        }
        window.extend(members);
        window.sort_unstable();
        window.dedup();

        if window.len() >= soft_min_segments {
            for &idx in &window {
                assigned[idx] = true;
                owners[idx] = None;
            }
            windows.push(window);
        } else {
            for &idx in &window {
                owners[idx] = Some(owner);
            }
            open[owner] = Some(window);
        }
    }

    for window in open.into_iter().flatten() {
        for &idx in &window {
            assigned[idx] = true;
        }
        windows.push(window);
    }
    let leftovers = assigned
        .iter()
        .enumerate()
        .filter_map(|(idx, assigned)| (!assigned).then_some(idx))
        .collect::<Vec<_>>();
    windows.extend(
        leftovers
            .chunks(soft_min_segments)
            .map(|chunk| chunk.to_vec()),
    );

    let selected_windows = windows
        .into_iter()
        .map(|window| {
            window
                .into_iter()
                .map(|idx| segments[idx].clone())
                .collect()
        })
        .collect::<Vec<_>>();

    debug!(
        "recluster: hilbert segment selection segments={} blocks={} windows={} soft_min={}",
        segments.len(),
        total_blocks,
        selected_windows.len(),
        soft_min_segments,
    );
    Ok(selected_windows)
}

pub fn select_hilbert_group_tasks(
    scanner: &ReclusterScanner,
    group: ReclusterGroup,
    indices: &[usize],
    blocks: &[&ReclusterBlock],
    task_budget: usize,
) -> Result<Vec<TaskBlockSelection>> {
    if indices.is_empty() || task_budget == 0 {
        return Ok(Vec::new());
    }
    if indices.len() == 1 {
        // A singleton block with obsolete/missing Hilbert stats must still be rewritten.
        if matches!(
            blocks[indices[0]].stats,
            crate::operations::recluster::base::ReclusterBlockStats::Normalized(_)
        ) && (blocks[indices[0]].meta.block_size as usize) <= scanner.properties.memory_threshold
        {
            let sz = blocks[indices[0]].meta.block_size as usize;
            return Ok(vec![build_task_selection(
                group,
                CandidateScore {
                    selected_total_bytes: sz,
                    max_depth: 1,
                    average_depth: 1.0,
                },
                indices,
                blocks,
            )]);
        }
        return Ok(Vec::new());
    }

    if scanner.merges_small_blocks(group, indices, blocks) {
        let total_bytes: usize = indices
            .iter()
            .map(|&i| blocks[i].meta.block_size as usize)
            .sum();
        return Ok(vec![build_task_selection(
            group,
            CandidateScore {
                selected_total_bytes: total_bytes,
                max_depth: indices.len(),
                average_depth: indices.len() as f64,
            },
            indices,
            blocks,
        )]);
    }

    let properties = &scanner.properties;
    let mut ordered_indices = indices.to_vec();
    ordered_indices.sort_by_key(|idx| (blocks[*idx].meta.block_size, *idx));
    let bounds = ordered_indices
        .iter()
        .map(|idx| hilbert_rect_from_stats(blocks[*idx].stats()))
        .collect::<Result<Vec<_>>>()?;
    let boxes = rank_hilbert_rects(&bounds);
    let witnesses = top_witnesses(&boxes, witness_budget(task_budget));
    let block_size = |local_idx: usize| blocks[ordered_indices[local_idx]].meta.block_size as usize;
    let mut used = vec![false; indices.len()];
    let mut tasks = Vec::new();

    for witness in witnesses {
        if tasks.len() == task_budget {
            break;
        }
        let members = members_at_witness(&boxes, witness)
            .into_iter()
            .filter(|idx| !used[*idx])
            .collect::<Vec<_>>();
        if members.len() as f64 <= properties.depth_threshold {
            continue;
        }

        let mut cursor = 0usize;
        while tasks.len() < task_budget {
            let mut selected = Vec::new();
            let mut task_bytes = 0usize;
            while cursor < members.len() {
                let candidate = members[cursor];
                if used[candidate] {
                    cursor += 1;
                    continue;
                }
                let size = block_size(candidate);
                if selected.len() >= 2
                    && task_bytes.saturating_add(size) > properties.memory_threshold
                {
                    break;
                }
                task_bytes = task_bytes.saturating_add(size);
                selected.push(candidate);
                cursor += 1;
            }
            if selected.len() < 2 {
                break;
            }

            let core_depth = selected.len();
            for &local_idx in &selected {
                used[local_idx] = true;
            }

            if task_bytes < properties.memory_threshold {
                let core = HilbertRect::bounding(&boxes, &selected);
                for local_idx in 0..boxes.len() {
                    if used[local_idx] || !core.intersects(&boxes[local_idx]) {
                        continue;
                    }
                    let size = block_size(local_idx);
                    if task_bytes.saturating_add(size) > properties.memory_threshold {
                        break;
                    }
                    task_bytes = task_bytes.saturating_add(size);
                    selected.push(local_idx);
                    used[local_idx] = true;
                }
            }

            let task_indices = selected
                .into_iter()
                .map(|local_idx| ordered_indices[local_idx])
                .collect::<Vec<_>>();
            tasks.push(build_task_selection(
                group,
                CandidateScore {
                    selected_total_bytes: task_bytes,
                    max_depth: core_depth,
                    average_depth: core_depth as f64,
                },
                &task_indices,
                blocks,
            ));
        }
    }

    debug!(
        "recluster: hilbert task selection group={} blocks={} tasks={}",
        group,
        indices.len(),
        tasks.len(),
    );
    Ok(tasks)
}

pub fn select_hilbert_window_tasks(
    wctx: &ProbedWindowContext<'_>,
    task_budget: usize,
) -> Result<Vec<TaskBlockSelection>> {
    let mut all = Vec::new();
    for ((group, _), idxs) in wctx.scanner.bin_blocks_into_groups(wctx.candidates) {
        let rem = task_budget.saturating_sub(all.len());
        if rem == 0 {
            break;
        }
        all.extend(select_hilbert_group_tasks(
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

#[allow(clippy::too_many_arguments)]
pub async fn plan_hilbert_round(
    table: &FuseTable,
    ctx: Arc<dyn TableContext>,
    dimensions: Vec<Expr<usize>>,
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
    let scanner =
        ReclusterScanner::try_create(table, ctx, snapshot.as_ref(), mode, dimensions, false)?
            .with_ttl(ttl);
    scanner
        .plan_task_strategy_round(
            table,
            snapshot,
            &push_downs,
            limit,
            carry,
            claimed_segments,
            can_reuse_hilbert_stats,
            |segs, win_len| select_hilbert_segments(&scanner, segs, win_len),
            select_hilbert_window_tasks,
        )
        .await
}

fn witness_budget(target_count: usize) -> usize {
    target_count.saturating_mul(2).min(1024)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Witness {
    x: usize,
    y: usize,
    depth: usize,
    signature: [u64; 2],
}

impl Ord for Witness {
    fn cmp(&self, other: &Self) -> Ordering {
        self.depth
            .cmp(&other.depth)
            .then_with(|| other.x.cmp(&self.x))
            .then_with(|| other.y.cmp(&self.y))
            .then_with(|| self.signature.cmp(&other.signature))
    }
}

impl PartialOrd for Witness {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

struct WitnessCollector {
    budget: usize,
    witnesses: BTreeSet<Witness>,
    by_signature: HashMap<[u64; 2], Witness>,
}

impl WitnessCollector {
    fn new(budget: usize) -> Self {
        Self {
            budget,
            witnesses: BTreeSet::new(),
            by_signature: HashMap::with_capacity(budget),
        }
    }

    fn push(&mut self, witness: Witness) {
        if self.budget == 0 || witness.depth < 2 {
            return;
        }
        if let Some(current) = self.by_signature.get(&witness.signature).copied() {
            if witness <= current {
                return;
            }
            self.witnesses.remove(&current);
        }
        self.witnesses.insert(witness);
        self.by_signature.insert(witness.signature, witness);

        if self.witnesses.len() > self.budget {
            let worst = *self
                .witnesses
                .first()
                .expect("collector exceeded a non-zero witness budget");
            self.witnesses.remove(&worst);
            self.by_signature.remove(&worst.signature);
        }
    }
}

fn top_witnesses(boxes: &[HilbertRect<usize>], budget: usize) -> Vec<Witness> {
    if boxes.len() < 2 || budget == 0 {
        return Vec::new();
    }
    let mut collector = WitnessCollector::new(budget);
    sweep_xy(boxes, false, |witness| collector.push(witness));
    sweep_xy(boxes, true, |witness| collector.push(witness));
    collector.witnesses.into_iter().rev().collect()
}

fn members_at_witness(boxes: &[HilbertRect<usize>], witness: Witness) -> Vec<usize> {
    boxes
        .iter()
        .enumerate()
        .filter_map(|(idx, item)| {
            (item.x_min <= witness.x
                && witness.x <= item.x_max
                && item.y_min <= witness.y
                && witness.y <= item.y_max)
                .then_some(idx)
        })
        .collect()
}

fn sweep_xy<F>(boxes: &[HilbertRect<usize>], transpose: bool, mut visit: F)
where F: FnMut(Witness) {
    let projected = boxes
        .iter()
        .enumerate()
        .map(|(idx, item)| {
            let (primary_min, primary_max, secondary_min, secondary_max) = if transpose {
                (item.y_min, item.y_max, item.x_min, item.x_max)
            } else {
                (item.x_min, item.x_max, item.y_min, item.y_max)
            };
            (
                primary_min,
                primary_max,
                secondary_min,
                secondary_max,
                rectangle_signature(idx),
            )
        })
        .collect::<Vec<_>>();
    let primary_count = projected
        .iter()
        .map(|(_, max, _, _, _)| *max)
        .max()
        .unwrap_or(0)
        + 1;
    let secondary_count = projected
        .iter()
        .map(|(_, _, _, max, _)| *max)
        .max()
        .unwrap_or(0)
        + 1;
    let mut starts = projected
        .iter()
        .map(|(min, _, secondary_min, secondary_max, signature)| {
            (*min, *secondary_min, *secondary_max, *signature)
        })
        .collect::<Vec<_>>();
    let mut ends = projected
        .iter()
        .map(|(_, max, secondary_min, secondary_max, signature)| {
            (*max, *secondary_min, *secondary_max, *signature)
        })
        .collect::<Vec<_>>();
    starts.sort_unstable();
    ends.sort_unstable();

    let mut tree = RangeAddMaxTree::new(secondary_count);
    let mut start_pos = 0usize;
    let mut end_pos = 0usize;
    for primary in 0..primary_count {
        while start_pos < starts.len() && starts[start_pos].0 == primary {
            let (_, min, max, signature) = starts[start_pos];
            tree.add_with_signature(min, max + 1, 1, signature);
            start_pos += 1;
        }
        let depth = tree.max();
        if depth >= 2 {
            let (secondary, signature) = tree.argmax();
            let (x, y) = if transpose {
                (secondary, primary)
            } else {
                (primary, secondary)
            };
            visit(Witness {
                x,
                y,
                depth,
                signature,
            });
        }
        while end_pos < ends.len() && ends[end_pos].0 == primary {
            let (_, min, max, signature) = ends[end_pos];
            tree.add_with_signature(min, max + 1, -1, signature);
            end_pos += 1;
        }
    }
}

fn rectangle_signature(index: usize) -> [u64; 2] {
    [
        mix64(index as u64 ^ 0x243f_6a88_85a3_08d3),
        mix64(index as u64 ^ 0x1319_8a2e_0370_7344),
    ]
}

fn mix64(mut value: u64) -> u64 {
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

struct RangeAddMaxTree {
    max: Vec<i32>,
    lazy: Vec<i32>,
    signature: Vec<[u64; 2]>,
    leaf_count: usize,
}

impl RangeAddMaxTree {
    fn new(len: usize) -> Self {
        let leaf_count = len.max(1).next_power_of_two();
        Self {
            max: vec![0; leaf_count * 2],
            lazy: vec![0; leaf_count * 2],
            signature: vec![[0; 2]; leaf_count * 2],
            leaf_count,
        }
    }

    fn add_with_signature(&mut self, left: usize, right: usize, delta: i32, signature: [u64; 2]) {
        self.add_inner(left, right, delta, signature, 1, 0..self.leaf_count);
    }

    fn max(&self) -> usize {
        self.max[1].max(0) as usize
    }

    fn argmax(&self) -> (usize, [u64; 2]) {
        let mut node = 1;
        let mut range = 0..self.leaf_count;
        let mut signature = [0; 2];
        loop {
            signature[0] ^= self.signature[node][0];
            signature[1] ^= self.signature[node][1];
            if node >= self.leaf_count {
                return (range.start, signature);
            }
            let mid = range.start + range.len() / 2;
            if self.max[node * 2] >= self.max[node * 2 + 1] {
                node *= 2;
                range.end = mid;
            } else {
                node = node * 2 + 1;
                range.start = mid;
            }
        }
    }

    fn add_inner(
        &mut self,
        left: usize,
        right: usize,
        delta: i32,
        signature: [u64; 2],
        node: usize,
        node_range: Range<usize>,
    ) {
        if right <= node_range.start || node_range.end <= left {
            return;
        }
        if left <= node_range.start && node_range.end <= right {
            self.max[node] += delta;
            self.lazy[node] += delta;
            self.signature[node][0] ^= signature[0];
            self.signature[node][1] ^= signature[1];
            return;
        }
        let mid = node_range.start + node_range.len() / 2;
        self.add_inner(
            left,
            right,
            delta,
            signature,
            node * 2,
            node_range.start..mid,
        );
        self.add_inner(
            left,
            right,
            delta,
            signature,
            node * 2 + 1,
            mid..node_range.end,
        );
        self.max[node] = self.lazy[node] + self.max[node * 2].max(self.max[node * 2 + 1]);
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::Scalar;
    use databend_common_expression::types::number::NumberScalar;

    use super::*;

    fn scalar(value: i32) -> Scalar {
        Scalar::Number(NumberScalar::Int32(value))
    }

    fn stats(rect: (i32, i32, i32, i32)) -> ClusterStatistics {
        ClusterStatistics::new(
            0,
            vec![scalar(rect.0), scalar(rect.2)],
            vec![scalar(rect.1), scalar(rect.3)],
            0,
        )
    }

    fn bounds(stats: &[ClusterStatistics]) -> Vec<HilbertRect<Scalar>> {
        stats
            .iter()
            .map(hilbert_rect_from_stats)
            .collect::<Result<_>>()
            .unwrap()
    }

    #[test]
    fn test_top_witnesses_respect_mbrs_and_budget() {
        let block_stats = [
            stats((0, 5, 0, 5)),
            stats((1, 4, 1, 4)),
            stats((2, 3, 2, 3)),
            stats((20, 25, 20, 25)),
            stats((21, 24, 21, 24)),
        ];
        let boxes = rank_hilbert_rects(&bounds(&block_stats));
        let witnesses = top_witnesses(&boxes, 8);
        let candidates = witnesses
            .iter()
            .copied()
            .map(|witness| members_at_witness(&boxes, witness))
            .collect::<Vec<_>>();
        assert_eq!(candidates[0], vec![0, 1, 2]);
        assert!(candidates.contains(&vec![3, 4]));
        assert_eq!(top_witnesses(&boxes, 1).len(), 1);
    }

    #[test]
    fn test_sweep_matches_brute_force() {
        let mut seed = 0x9e37_79b9_u32;
        for rectangle_count in 1..=12 {
            for _ in 0..64 {
                let mut boxes = Vec::with_capacity(rectangle_count);
                for _ in 0..rectangle_count {
                    let mut next = || {
                        seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                        (seed % 9) as usize
                    };
                    let (x1, x2) = (next(), next());
                    let (y1, y2) = (next(), next());
                    boxes.push(HilbertRect {
                        x_min: x1.min(x2),
                        x_max: x1.max(x2),
                        y_min: y1.min(y2),
                        y_max: y1.max(y2),
                    });
                }

                let brute_max = (0..=8)
                    .flat_map(|x| (0..=8).map(move |y| (x, y)))
                    .map(|(x, y)| {
                        boxes
                            .iter()
                            .filter(|item| {
                                item.x_min <= x
                                    && x <= item.x_max
                                    && item.y_min <= y
                                    && y <= item.y_max
                            })
                            .count()
                    })
                    .max()
                    .unwrap_or(0);
                let mut sweep_max = usize::from(!boxes.is_empty());
                sweep_xy(&boxes, false, |witness| {
                    sweep_max = sweep_max.max(witness.depth);
                });
                assert_eq!(sweep_max, brute_max);

                for witness in top_witnesses(&boxes, boxes.len() * 4) {
                    let members = members_at_witness(&boxes, witness);
                    assert_eq!(witness.depth, members.len());
                    let signature = members.iter().fold([0; 2], |mut signature, idx| {
                        let item = rectangle_signature(*idx);
                        signature[0] ^= item[0];
                        signature[1] ^= item[1];
                        signature
                    });
                    assert_eq!(witness.signature, signature);
                }
            }
        }
    }

    #[test]
    fn test_witness_equal_depth_prefers_smaller_coords() {
        let lo = Witness {
            x: 1,
            y: 2,
            depth: 4,
            signature: [10, 10],
        };
        let hi = Witness {
            x: 3,
            y: 1,
            depth: 4,
            signature: [1, 1],
        };
        assert!(lo > hi);
    }
}
