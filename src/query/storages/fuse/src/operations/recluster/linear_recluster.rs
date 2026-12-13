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

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockThresholds;
use databend_common_expression::Scalar;
use databend_common_expression::compare_scalars;
use databend_common_expression::types::DataType;
use databend_storages_common_table_meta::meta::ClusterStatistics;
use databend_storages_common_table_meta::meta::CompactSegmentInfo;
use log::debug;

use super::recluster_mutator::cmp_merge_endpoints;
use super::recluster_mutator::merge_bounds;
use crate::SegmentLocation;
use crate::operations::recluster::ReclusterBlock;
use crate::operations::recluster::ReclusterGroup;
use crate::operations::recluster::ReclusterMode;
use crate::operations::recluster::ReclusterMutator;
use crate::operations::recluster::ReclusterProperties;
use crate::operations::recluster::ReclusterStrategy;
use crate::operations::recluster::ReclusterTaskCandidate;
use crate::operations::recluster::ScalarSlice;
use crate::operations::recluster::SelectedReclusterSegment;
use crate::operations::recluster::passes_depth_gate;
use crate::statistics::RangeMaxTree;

/// Linear cluster-key recluster behavior.
pub(crate) struct LinearReclusterStrategy;

/// Window-local depth state shared by the bounded batch evaluations.
pub(super) struct ReclusterDepthStats<'a> {
    blocks: &'a [&'a ReclusterBlock],
    ranges: Vec<(usize, usize)>,
    range_counts: HashMap<(usize, usize), usize>,
    point_changes: Vec<i64>,
    depth_sum: i128,
}

struct ReclusterOutputRun {
    start: usize,
    end: usize,
    blocks: usize,
}

impl<'a> ReclusterDepthStats<'a> {
    pub(super) fn index_blocks(
        blocks: &[&ReclusterBlock],
        key_types: &[DataType],
    ) -> Result<(Vec<(usize, usize)>, usize)> {
        let mut locations = HashSet::with_capacity(blocks.len());
        let mut ranges = Vec::with_capacity(blocks.len());
        for block in blocks {
            let stats = block.stats();
            if stats.min().len() != key_types.len() || stats.max().len() != key_types.len() {
                return Err(ErrorCode::Internal(
                    "Invalid cluster-key arity in recluster window",
                ));
            }
            if !locations.insert(block.meta.location.0.as_str()) {
                return Err(ErrorCode::Internal("Duplicate block in recluster window"));
            }
            ranges.push((stats.min().as_slice(), stats.max().as_slice()));
        }
        index_depth_ranges(&ranges, key_types)
    }

    pub(super) fn create(
        blocks: &'a [&'a ReclusterBlock],
        ranges: Vec<(usize, usize)>,
        points: usize,
    ) -> Self {
        let mut range_counts = HashMap::new();
        for &range in &ranges {
            *range_counts.entry(range).or_insert(0usize) += 1;
        }
        let mut point_changes = vec![0i64; points + 1];
        for (&(start, end), &count) in &range_counts {
            point_changes[start] += count as i64;
            point_changes[end + 1] -= count as i64;
        }
        let depth_sum = if ranges.is_empty() {
            0
        } else {
            let mut depth = 0i64;
            let point_depths = point_changes[..points]
                .iter()
                .map(|change| {
                    depth += change;
                    depth as usize
                })
                .collect::<Vec<_>>();
            let tree = RangeMaxTree::build(&point_depths);
            range_counts
                .iter()
                .map(|(&(start, end), &count)| count as i128 * tree.range_max(start, end) as i128)
                .sum()
        };
        Self {
            blocks,
            ranges,
            range_counts,
            point_changes,
            depth_sum,
        }
    }

    /// Discount shared cuts only when the packed inputs merely touch and the
    /// merge won't reduce the block count. A spanning input makes the peak real.
    pub(super) fn only_moves_boundaries(
        &self,
        task: &[usize],
        bytes: usize,
        thresholds: &BlockThresholds,
    ) -> bool {
        let mut ranges = task.iter().map(|&i| self.ranges[i]).collect::<Vec<_>>();
        ranges.sort_unstable();
        let mut touches = false;
        for &[(start, end), (next, _)] in ranges.array_windows() {
            // Equal starts overlap even when the first block is a single key.
            if end > next || start == next {
                return false;
            }
            touches |= end == next;
        }
        if !touches {
            return false;
        }
        let (mut rows, mut compressed) = (0, 0);
        for &i in task {
            rows += self.blocks[i].meta.row_count as usize;
            compressed += self.blocks[i].meta.file_size as usize;
        }
        estimate_output_block_count(rows, bytes, compressed, thresholds)
            .is_some_and(|count| count >= task.len())
    }

    pub(super) fn gain<'b>(
        &self,
        tasks: impl ExactSizeIterator<Item = &'b [usize]>,
        properties: &ReclusterProperties,
    ) -> Result<i64> {
        let mut selected = HashSet::new();
        let mut outputs = Vec::with_capacity(tasks.len());
        for task in tasks {
            let (mut rows, mut bytes, mut compressed) = (0usize, 0usize, 0usize);
            let (mut start, mut end) = (usize::MAX, 0usize);
            for &block_idx in task {
                let block = self.blocks[block_idx];
                if !selected.insert(block_idx) {
                    return Err(ErrorCode::Internal("Shared input in recluster task batch"));
                }
                start = start.min(self.ranges[block_idx].0);
                end = end.max(self.ranges[block_idx].1);
                rows += block.meta.row_count as usize;
                bytes += block.meta.block_size as usize;
                compressed += block.meta.file_size as usize;
            }
            let blocks =
                estimate_output_block_count(rows, bytes, compressed, &properties.block_thresholds)
                    .ok_or_else(|| ErrorCode::Internal("Empty recluster task candidate"))?;
            outputs.push(ReclusterOutputRun { start, end, blocks });
        }
        if selected.is_empty() {
            return Ok(0);
        }

        let mut removed = HashMap::new();
        for &idx in &selected {
            *removed.entry(self.ranges[idx]).or_insert(0usize) += 1;
        }
        let mut changes = self.point_changes.clone();
        for (&(start, end), &count) in &removed {
            changes[start] -= count as i64;
            changes[end + 1] += count as i64;
        }
        for output in &outputs {
            changes[output.start] += 1;
            changes[output.end + 1] -= 1;
        }
        let mut depth = 0i64;
        let point_depths = changes[..changes.len() - 1]
            .iter()
            .map(|change| {
                depth += change;
                depth as usize
            })
            .collect::<Vec<_>>();
        let tree = RangeMaxTree::build(&point_depths);
        let remaining_depth: i128 = self
            .range_counts
            .iter()
            .map(|(&(start, end), &count)| {
                let count = count - removed.get(&(start, end)).copied().unwrap_or(0);
                count as i128 * tree.range_max(start, end) as i128
            })
            .sum();
        let output_depth: i128 = outputs
            .iter()
            .map(|output| output.blocks as i128 * tree.range_max(output.start, output.end) as i128)
            .sum();
        let blocks_after = self.ranges.len() - selected.len()
            + outputs.iter().map(|output| output.blocks).sum::<usize>();
        let gain = (self.depth_sum * blocks_after as i128
            - (remaining_depth + output_depth) * self.ranges.len() as i128)
            .div_euclid(blocks_after as i128);
        Ok(gain.clamp(i64::MIN as i128, i64::MAX as i128) as i64)
    }
}

fn estimate_output_block_count(
    rows: usize,
    bytes: usize,
    compressed: usize,
    thresholds: &BlockThresholds,
) -> Option<usize> {
    if rows == 0 || bytes == 0 || compressed == 0 {
        return None;
    }
    let (rows_per_block, _) = thresholds.calc_rows_for_recluster(rows, bytes, compressed);
    Some(rows.div_ceil(rows_per_block))
}

fn index_depth_ranges<T: AsRef<[Scalar]>>(
    ranges: &[(T, T)],
    key_types: &[DataType],
) -> Result<(Vec<(usize, usize)>, usize)> {
    // Scalar equality would deduplicate (-0, s) and (+0, s) before sorting.
    if key_types.len() > 1
        && key_types
            .iter()
            .any(|ty| ty.remove_nullable_ref().is_floating())
    {
        let mut indexed = vec![(0, 0); ranges.len()];
        let mut endpoints = Vec::with_capacity(2 * ranges.len());
        for ((min, max), (start, end)) in ranges.iter().zip(&mut indexed) {
            let (min, max) = merge_bounds(min.as_ref(), max.as_ref())?;
            endpoints.push((min, start));
            endpoints.push((max, end));
        }
        endpoints.sort_unstable_by(|a, b| cmp_merge_endpoints(a.0, b.0));
        let mut points = 0;
        for group in endpoints.chunk_by_mut(|a, b| cmp_merge_endpoints(a.0, b.0).is_eq()) {
            for (_, pos) in group {
                **pos = points;
            }
            points += 1;
        }
        return Ok((indexed, points));
    }

    let mut positions = HashMap::new();
    for (min, max) in ranges {
        positions.entry(min.as_ref()).or_insert(0usize);
        positions.entry(max.as_ref()).or_insert(0usize);
    }
    let keys = positions.keys().copied().collect::<Vec<_>>();
    for (pos, idx) in compare_scalars(&keys, key_types)?.into_iter().enumerate() {
        *positions.get_mut(keys[idx as usize]).unwrap() = pos;
    }
    let ranges = ranges
        .iter()
        .map(|(min, max)| (positions[min.as_ref()], positions[max.as_ref()]))
        .collect::<Vec<_>>();
    if ranges.iter().any(|(start, end)| start > end) {
        return Err(ErrorCode::Internal("Invalid recluster block range"));
    }
    Ok((ranges, positions.len()))
}

/// Sweep geometry for bounded multi-peak planning.
pub(super) struct HotspotScan {
    point_depths: Vec<usize>,
    // Only intervals reaching a hotspot remain; an empty interval has open > close.
    ranges: Vec<(usize, usize)>,
    pub(super) average_depth: f64,
    pub(super) peaks: Vec<(usize, usize, usize)>,
}

impl LinearReclusterStrategy {
    pub(super) fn scan_hotspots(
        properties: &ReclusterProperties,
        group: ReclusterGroup,
        indices: &[usize],
        blocks: &[&ReclusterBlock],
    ) -> Option<HotspotScan> {
        let arity = properties.scalar_cluster_key_types.len();
        let bounds = indices.iter().map(|&idx| {
            let stats = blocks[idx].stats();
            (stats.min().len() == arity && stats.max().len() == arity)
                .then(|| (ScalarSlice(stats.min()), ScalarSlice(stats.max())))
        });
        Self::scan_ranges(properties, group, bounds)
    }

    pub(super) fn scan_ranges<K: Ord>(
        properties: &ReclusterProperties,
        group: ReclusterGroup,
        bounds: impl ExactSizeIterator<Item = Option<(K, K)>>,
    ) -> Option<HotspotScan> {
        let mut ranges = vec![(usize::MAX, 0); bounds.len()];
        let mut points_map = BTreeMap::<_, (Vec<usize>, Vec<usize>)>::new();
        for (idx, range) in bounds.enumerate() {
            if let Some((min, max)) = range {
                points_map.entry(min).or_default().0.push(idx);
                points_map.entry(max).or_default().1.push(idx);
            }
        }
        let mut point_depths = Vec::with_capacity(points_map.len());
        let mut live_count = 0usize;
        let mut peaks = Vec::new();
        let mut current_peak: Option<(usize, usize, usize)> = None;
        for (pos, (starts, ends)) in points_map.into_values().enumerate() {
            let depth = calc_point_depth(live_count, &starts, &ends);
            point_depths.push(depth);
            if depth as f64 > properties.depth_threshold {
                match &mut current_peak {
                    Some((peak_pos, peak_depth, width)) => {
                        *width += 1;
                        if depth > *peak_depth {
                            *peak_pos = pos;
                            *peak_depth = depth;
                        }
                    }
                    None => current_peak = Some((pos, depth, 1)),
                }
            } else if let Some(peak) = current_peak.take() {
                peaks.push(peak);
            }
            for &idx in &starts {
                ranges[idx].0 = pos;
            }
            for &idx in &ends {
                if ranges[idx].0 == usize::MAX {
                    debug!("recluster: group={} skip_reason=invalid_depth_range", group);
                    return None;
                }
                ranges[idx].1 = pos;
            }
            live_count += starts.len();
            live_count -= ends.len();
        }
        if let Some(peak) = current_peak {
            peaks.push(peak);
        }

        let max_depth = peaks.iter().map(|peak| peak.1).max()?;
        let tree = RangeMaxTree::build(&point_depths);
        let mut sum_depth = 0usize;
        let mut closed = 0usize;
        for (open, close) in &mut ranges {
            if *open == usize::MAX {
                continue;
            }
            let depth = tree.range_max(*open, *close);
            sum_depth += depth;
            closed += 1;
            if depth as f64 <= properties.depth_threshold {
                *open = usize::MAX;
            }
        }
        let average_depth = (10000.0 * sum_depth as f64 / closed as f64).round() / 10000.0;
        if !passes_depth_gate(properties.depth_threshold, average_depth, max_depth) {
            debug!(
                "recluster: candidate selection detail group={} block_count={} average_depth={} max_depth={} selected_count=0 skip_reason=below_hotspot_depth_gate",
                group,
                ranges.len(),
                average_depth,
                max_depth,
            );
            return None;
        }
        Some(HotspotScan {
            point_depths,
            ranges,
            average_depth,
            peaks,
        })
    }
}

impl HotspotScan {
    /// Build at most `limit` tasks around one peak. Skip-fill preserves the
    /// multi-peak exploration; contiguous runs compete under the same gain score.
    pub(super) fn peak_packs(
        &self,
        peak: usize,
        centered: bool,
        contiguous: bool,
        limit: usize,
        indices: &[usize],
        blocks: &[&ReclusterBlock],
        budget: usize,
    ) -> Vec<(Vec<usize>, usize)> {
        let peak_depth = self.point_depths[peak];
        let mut left = peak;
        while left > 0 && self.point_depths[left - 1] == peak_depth {
            left -= 1;
        }
        let mut right = peak;
        while right + 1 < self.point_depths.len() && self.point_depths[right + 1] == peak_depth {
            right += 1;
        }
        let mut order = (0..indices.len())
            .filter(|&idx| self.ranges[idx].0 <= right && self.ranges[idx].1 >= left)
            .collect::<Vec<_>>();
        if centered {
            order.sort_by_key(|&idx| {
                let (open, close) = self.ranges[idx];
                (open.abs_diff(peak).max(close.abs_diff(peak)), idx)
            });
        }
        let order = order
            .into_iter()
            .map(|local_idx| {
                let idx = indices[local_idx];
                (idx, blocks[idx].meta.block_size as usize)
            })
            .collect();
        pack_peak_order(order, contiguous, limit, budget)
    }

    const PASS2_LEFT_SWEEP_MAX_DEPTH: usize = 64;

    /// Return hotspot-overlapping block indices ordered for one range-recluster wave,
    /// paired with whether each block covers the selected anchor point.
    pub(super) fn range_wave_candidates(
        &self,
        indices: &[usize],
        depth_threshold: f64,
    ) -> Option<(usize, Vec<(usize, bool)>)> {
        // Linear ranks all groups together; Range needs just the best peak here.
        let &(peak_pos, peak_depth, _) = self
            .peaks
            .iter()
            .max_by_key(|&&(pos, depth, width)| (depth, width, Reverse(pos)))?;
        let left_sweep = peak_depth <= Self::PASS2_LEFT_SWEEP_MAX_DEPTH;
        let mut anchor = peak_pos;
        if left_sweep {
            while anchor > 0 && (self.point_depths[anchor - 1] as f64) > depth_threshold {
                anchor -= 1;
            }
        }
        let mut ranked = Vec::new();
        for (li, &idx) in indices.iter().enumerate() {
            let (open, close) = self.ranges[li];
            if open > close {
                continue;
            }
            let covers = open <= anchor && anchor <= close;
            let key = if left_sweep {
                if covers {
                    (0u8, close, open, li)
                } else if open > anchor {
                    (1u8, open, close, li)
                } else {
                    (2u8, anchor - close, open, li)
                }
            } else {
                let dist = if close < anchor {
                    anchor - close
                } else {
                    open.saturating_sub(anchor)
                };
                (
                    u8::from(!covers),
                    dist,
                    open.abs_diff(anchor).max(close.abs_diff(anchor)),
                    li,
                )
            };
            ranked.push((key, idx, covers));
        }
        ranked.sort_unstable_by_key(|&(k, _, _)| k);
        Some((
            peak_depth,
            ranked.into_iter().map(|(_, i, c)| (i, c)).collect(),
        ))
    }
}

fn pack_peak_order(
    mut order: Vec<(usize, usize)>,
    contiguous: bool,
    limit: usize,
    budget: usize,
) -> Vec<(Vec<usize>, usize)> {
    order.retain(|&(_, size)| size <= budget);
    let mut tasks = Vec::with_capacity(limit);
    let mut selected = Vec::new();
    if !contiguous {
        while tasks.len() < limit && !order.is_empty() {
            selected.clear();
            let mut bytes = 0usize;
            order.retain(|&(idx, size)| {
                if size <= budget - bytes {
                    selected.push(idx);
                    bytes += size;
                    false
                } else {
                    true
                }
            });
            if selected.len() >= 2 {
                selected.sort_unstable();
                tasks.push((selected.clone(), bytes));
            }
        }
        return tasks;
    }

    let mut bytes = 0usize;
    for (idx, size) in order {
        if !selected.is_empty() && bytes.saturating_add(size) > budget {
            if selected.len() >= 2 {
                selected.sort_unstable();
                tasks.push((std::mem::take(&mut selected), bytes));
                if tasks.len() >= limit {
                    return tasks;
                }
            } else {
                selected.clear();
            }
            bytes = 0;
        }
        selected.push(idx);
        bytes += size;
    }
    if selected.len() >= 2 && tasks.len() < limit {
        selected.sort_unstable();
        tasks.push((selected, bytes));
    }
    tasks
}

impl ReclusterStrategy for LinearReclusterStrategy {
    fn supports_ordered_merge(&self) -> bool {
        true
    }

    fn select_segments(
        &self,
        properties: &ReclusterProperties,
        compact_segments: &[(SegmentLocation, Arc<CompactSegmentInfo>)],
        window_len: usize,
    ) -> Result<Vec<Vec<SelectedReclusterSegment>>> {
        select_scalar_segments(self, properties, compact_segments, window_len)
    }

    fn fetch_task_candidates(
        &self,
        properties: &ReclusterProperties,
        group: ReclusterGroup,
        indices: &[usize],
        blocks: &[&ReclusterBlock],
        task_budget: usize,
    ) -> Result<Vec<ReclusterTaskCandidate>> {
        // After preparation, score only the ordered subset using group-local indices.
        let group_blocks = indices.iter().map(|&idx| blocks[idx]).collect::<Vec<_>>();
        ReclusterMutator::plan_linear_tasks(
            properties,
            &group_blocks,
            [(group, (0..group_blocks.len()).collect())],
            None,
            task_budget,
        )
    }

    fn can_reuse_cluster_stats(
        &self,
        properties: &ReclusterProperties,
        stats: &ClusterStatistics,
    ) -> bool {
        stats.cluster_key_id == properties.cluster_key_info.cluster_key_id()
            && stats.min().len() == properties.scalar_cluster_key_types.len()
            && stats.max().len() == properties.scalar_cluster_key_types.len()
    }
}

/// Select scalar segment windows with a sweep over segment min/max points.
pub(crate) fn select_scalar_segments(
    strategy: &dyn ReclusterStrategy,
    properties: &ReclusterProperties,
    compact_segments: &[(SegmentLocation, Arc<CompactSegmentInfo>)],
    window_len: usize,
) -> Result<Vec<Vec<SelectedReclusterSegment>>> {
    let block_per_seg = properties.block_thresholds.block_per_segment;

    let mut total_blocks = 0;
    let mut segment_stats = Vec::with_capacity(compact_segments.len());

    // Full segments of single-key blocks cannot be narrowed by rewriting.
    for (i, (_, compact_segment)) in compact_segments.iter().enumerate() {
        let stats = strategy.build_cluster_stats(
            properties,
            compact_segment.summary.cluster_stats.as_ref(),
            &compact_segment.summary.col_stats,
            compact_segment.summary.row_count,
        );
        let level = stats.level;

        if level < 0 && compact_segment.summary.block_count as usize >= block_per_seg {
            continue;
        }

        total_blocks += compact_segment.summary.block_count as usize;
        let (min, max) = (stats.min().as_slice(), stats.max().as_slice());
        if min.len() != properties.scalar_cluster_key_types.len()
            || max.len() != properties.scalar_cluster_key_types.len()
        {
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
    if properties.mode == ReclusterMode::Conservative {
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

fn segment_windows(
    segment_stats: &[(usize, Vec<Scalar>, Vec<Scalar>)],
    window_len: usize,
    cap: Option<usize>,
    depth_threshold: f64,
) -> Vec<(Vec<usize>, usize)> {
    // Each segment enters exactly once, at its start point. Equal starts stay together.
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
        // A fixed cut can hide interleaved hotspots below the depth gate. Wait
        // for a shallow cut, but never grow beyond the scan/claim budget.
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

    // Keep the fixed-window tail fold, but never grow an adaptive window past its cap.
    if let Some((last, depth)) = windows.last_mut()
        && cap.is_none_or(|cap| last.len() + current_window.len() <= cap)
    {
        last.extend(current_window);
        *depth = (*depth).max(current_window_max_depth);
    } else if !current_window.is_empty() {
        windows.push((current_window, current_window_max_depth));
    }

    // A deep overlap spanning a cut cannot give a short tail more usable segments.
    windows.sort_by_key(|(indices, depth)| {
        Reverse(((*depth).min(indices.len()), indices.len(), *depth))
    });

    windows
}

fn calc_point_depth(open_interval_count: usize, start: &[usize], end: &[usize]) -> usize {
    // block1: [1, 2], block2: [2, 3]. The depth of point '2' is 1.
    if open_interval_count == 1
        && !start.is_empty()
        && !end.is_empty()
        && start.len() + end.len() <= 3
    {
        let set: HashSet<usize> = HashSet::from_iter(start.iter().chain(end.iter()).cloned());
        if set.len() == 2 {
            return 1;
        }
    }

    open_interval_count + start.len()
}

#[cfg(test)]
mod tests {
    use databend_common_expression::ColumnRef;
    use databend_common_expression::Expr;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::types::NumberDataType;
    use databend_storages_common_table_meta::meta::ClusterKeyInfo;
    use databend_storages_common_table_meta::table::ClusterType;

    use super::*;

    #[test]
    fn test_string_key_without_upper_bound() -> Result<()> {
        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "s",
            TableDataType::String,
        )]));
        let key = Expr::ColumnRef(ColumnRef {
            span: None,
            data_type: DataType::String,
            id: 0,
            display_name: "s".to_string(),
        });
        let (props, _) = ReclusterProperties::for_test(
            &schema,
            vec![key],
            ReclusterMode::Aggressive,
            1.0,
            BlockThresholds::default(),
            ClusterKeyInfo::new((0, "(s)".to_string()), ClusterType::Linear),
            0,
            1000,
            None,
        );
        // The NULL sentinel belongs to the statistics, never to the Range row key.
        let bounds = [(vec![Scalar::String("a".into())], vec![Scalar::Null])];
        let (ranges, _) = index_depth_ranges(&bounds, &props.scalar_cluster_key_types)?;
        assert_eq!(ranges, [(0, 1)]);
        assert_eq!(
            props.prepared_cluster_key_exprs[0].data_type,
            DataType::String
        );
        Ok(())
    }

    #[test]
    fn test_depth_ranges_with_signed_zero_prefix() -> Result<()> {
        let types = [DataType::Number(NumberDataType::Float64), DataType::String];
        let key = |k: f64, s: &str| vec![Scalar::from(k), Scalar::String(s.into())];
        let bounds = [
            (key(-0.0, "z"), key(0.0, "a")),
            (key(0.0, "a"), key(-0.0, "z")),
            (key(-0.0, "a"), key(-0.0, "z")),
        ];
        let (ranges, _) = index_depth_ranges(&bounds, &types)?;
        assert_eq!(ranges, [(1, 2), (1, 2), (0, 1)]);
        assert!(index_depth_ranges(&[(key(0.0, "z"), key(0.0, "a"))], &types).is_err());
        Ok(())
    }

    #[test]
    fn test_adaptive_segment_cuts_and_ranking() {
        let windows = |n, width, cap| {
            let stats = (0..n)
                .map(|i: usize| {
                    (i, vec![Scalar::from(i as i32)], vec![Scalar::from(
                        i as i32 + width,
                    )])
                })
                .collect::<Vec<_>>();
            segment_windows(&stats, 32, cap, 10.0)
                .into_iter()
                .map(|(indices, _)| (indices[0], indices.len()))
                .collect::<Vec<_>>()
        };
        // Fixed windows still cut the same overlap. An adaptive cut honors the
        // cap and the extra live depth at the last key cannot promote a singleton.
        assert_eq!(windows(64, 200, None), [(32, 32), (0, 32)]);
        assert_eq!(windows(64, 200, Some(128)), [(0, 64)]);
        assert_eq!(windows(129, 200, Some(128)), [(0, 128), (128, 1)]);
        assert_eq!(windows(96, 200, Some(48)), [(48, 48), (0, 48)]);
        // Shallow, tied windows keep their sweep order.
        assert_eq!(windows(64, 1, Some(128)), [(0, 32), (32, 32)]);
    }

    #[test]
    fn test_peak_packing_switches_from_skip_fill_to_contiguous() {
        let order = vec![(0, 6), (1, 6), (2, 4), (3, 4)];

        assert_eq!(pack_peak_order(order.clone(), false, 2, 10), vec![
            (vec![0, 2], 10),
            (vec![1, 3], 10)
        ]);
        assert_eq!(pack_peak_order(order, true, 2, 10), vec![(vec![1, 2], 10)]);
    }

    #[test]
    fn test_range_wave_candidates_sweeps_by_open_without_leaving_stragglers() {
        // After the anchor, [1, 10] must precede [4, 5] despite closing later.
        let scan = HotspotScan {
            point_depths: vec![3; 11],
            ranges: vec![(0, 2), (0, 5), (1, 10), (4, 5)],
            average_depth: 3.0,
            peaks: vec![(5, 3, 11)],
        };
        let (peak_depth, ordered) = scan
            .range_wave_candidates(&[10, 11, 12, 13], 2.0)
            .expect("hotspot should produce wave candidates");
        assert_eq!(peak_depth, 3);
        assert_eq!(ordered, vec![
            (10, true),
            (11, true),
            (12, false),
            (13, false)
        ]);
    }

    #[test]
    fn test_range_wave_prefers_wider_then_earlier_peak() {
        let scan = HotspotScan {
            point_depths: vec![4, 1, 3, 4, 1, 4, 3],
            ranges: vec![(0, 0), (2, 3), (5, 6), (usize::MAX, 4)],
            average_depth: 3.25,
            peaks: vec![(0, 4, 1), (3, 4, 2), (5, 4, 2)],
        };
        // The shallow sweep anchors on the left edge of the winning plateau.
        let (_, ordered) = scan.range_wave_candidates(&[0, 1, 2, 3], 2.0).unwrap();
        assert_eq!(ordered, [(1, true), (2, false), (0, false)]);
    }

    #[test]
    fn test_range_wave_candidates_deep_hotspot_targets_peak_directly() {
        // At a deep peak, prefer the tightest covering interval over the left edge.
        let mut point_depths = vec![10; 11];
        point_depths[5] = 100;
        let scan = HotspotScan {
            point_depths,
            ranges: vec![(0, 2), (4, 6), (0, 10)],
            average_depth: 50.0,
            peaks: vec![(5, 100, 11)],
        };
        let (peak_depth, ordered) = scan
            .range_wave_candidates(&[20, 21, 22], 4.0)
            .expect("deep hotspot should produce wave candidates");
        assert_eq!(peak_depth, 100);
        assert_eq!(ordered, vec![(21, true), (22, true), (20, false)]);
    }
}
