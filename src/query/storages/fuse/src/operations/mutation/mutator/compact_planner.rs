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

//! Block compaction within one unit.
//!
//! The planner sees the blocks of a unit in layout order (write order, or cluster key
//! order), and only rewrites the blocks of level 0, said compactable. Consecutive small
//! compactable blocks form a run; full compactable blocks separate runs. A run that adds
//! up to a full block is cut into full blocks (fill). A run that does not is merged into
//! an adjacent full compactable block (absorb), unless it is the newest data of its
//! partition and was written recently: that run waits for the next writes instead of
//! rewriting a full block each time. A later compaction may absorb it once the wait
//! expires. A run takes an oversized block, one that does not fit one block, only when
//! no other full block is at hand, not even through the task of the run before it.
//!
//! A full block is never rewritten on its own, however large. A merge is cut evenly by
//! [`BlockThresholds::compact_split`], into two blocks at most, each in the place of one
//! of its inputs: an oversized block is halved rather than cut to size, and no segment
//! gains blocks.
//!
//! The rules apply within each stretch of consecutive blocks of one partition: a task
//! never takes the rows of two. The blocks of a unit are usually of one partition; a
//! segment whose statistics do not tell, as one written before PARTITION BY, may hold
//! several, and its blocks of unknown partition are not compactable.
//!
//! Segments follow the same rules by block count: a segment is full with
//! `block_per_segment` blocks and fits below twice that. The segments a rewrite touches,
//! and runs of small segments, are laid out again in place, cut evenly by
//! [`even_pieces`] into segments below twice `block_per_segment` blocks. A group only
//! takes the places of its own segments, so a segment already above that, after
//! `block_per_segment` was lowered, is not split; it does not grow either.

use databend_common_expression::BlockSize;
use databend_common_expression::BlockThresholds;
use databend_common_expression::even_pieces;

/// A block of a unit, in layout order.
#[derive(Clone, Copy, Debug)]
pub struct PlanBlock {
    /// Position of the segment of the block in the unit.
    pub segment: usize,
    pub size: BlockSize,
    /// Of effective level 0 and of a known partition: compaction may rewrite it.
    pub compactable: bool,
    /// The stretch of consecutive blocks of one partition that holds the block. Tasks
    /// take the blocks of one stretch; a block of unknown partition is one of its own.
    pub partition: usize,
    /// Written within the wait for the newest data of a partition.
    pub recent: bool,
}

/// The most blocks a task writes. A task has two inputs at least, so each output takes
/// the place of one input.
const MAX_TASK_OUTPUTS: usize = 2;

/// A rewrite of consecutive compactable blocks into `outputs` blocks, one or two. Output
/// `i` takes the place of input `i`.
#[derive(Clone, Debug)]
pub struct PlanTask {
    /// Positions of the input blocks in the unit, in layout order.
    pub inputs: Vec<usize>,
    pub outputs: usize,
}

/// A position in a segment laid out again.
#[derive(Clone, Copy, Debug)]
pub enum PlanSlot {
    /// A block kept as it is, by position in the unit.
    Kept(usize),
    /// Output `piece` of task `task`.
    Output { task: usize, piece: usize },
}

/// Consecutive segments of a unit laid out again into `outputs`, in order. The first
/// `outputs.len()` segments take the outputs, the others are removed.
#[derive(Clone, Debug)]
pub struct PlanGroup {
    /// Positions of the segments in the unit, consecutive and in order.
    pub segments: Vec<usize>,
    pub outputs: Vec<Vec<PlanSlot>>,
}

#[derive(Clone, Debug)]
pub struct UnitPlan {
    pub tasks: Vec<PlanTask>,
    pub groups: Vec<PlanGroup>,
}

impl UnitPlan {
    pub fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }
}

/// Plans the unit of `segment_count` segments whose blocks, in layout order, are
/// `blocks`. Each segment has at least one block, except the `pruned` ones, which lost
/// blocks to the TTL and are laid out again. `newest` marks a unit that started at the
/// first segment scanned for its partition.
pub fn plan_unit(
    blocks: &[PlanBlock],
    segment_count: usize,
    newest: bool,
    thresholds: &BlockThresholds,
    pruned: &[usize],
) -> UnitPlan {
    let tasks = plan_tasks(blocks, newest, thresholds);
    let groups = plan_groups(
        blocks,
        segment_count,
        &tasks,
        thresholds.block_per_segment,
        pruned,
    );
    let plan = UnitPlan { tasks, groups };
    #[cfg(any(test, debug_assertions))]
    check_plan(blocks, segment_count, &plan, thresholds, pruned);
    plan
}

/// How full `size` is: its largest share of a lower threshold.
fn fullness(thresholds: &BlockThresholds, size: BlockSize) -> f64 {
    let share = |value: usize, threshold: usize| value as f64 / threshold.max(1) as f64;
    share(size.rows, thresholds.min_rows_per_block)
        .max(share(size.bytes, thresholds.min_bytes_per_block))
        .max(share(size.compressed, thresholds.min_compressed_per_block))
}

fn total_size(blocks: &[PlanBlock], positions: &[usize]) -> BlockSize {
    positions.iter().map(|&pos| blocks[pos].size).sum()
}

fn task_of(blocks: &[PlanBlock], inputs: Vec<usize>, thresholds: &BlockThresholds) -> PlanTask {
    let (outputs, _) = thresholds.compact_split(total_size(blocks, &inputs));
    PlanTask {
        inputs,
        outputs: outputs.min(MAX_TASK_OUTPUTS),
    }
}

/// The smaller of `walls`, full blocks and whether each comes after the run; the one
/// before on a tie.
fn smallest_wall(
    blocks: &[PlanBlock],
    thresholds: &BlockThresholds,
    walls: impl Iterator<Item = (usize, bool)>,
) -> Option<(usize, bool)> {
    walls.min_by(|&(a, a_next), &(b, b_next)| {
        fullness(thresholds, blocks[a].size)
            .total_cmp(&fullness(thresholds, blocks[b].size))
            .then(a_next.cmp(&b_next))
    })
}

/// `run` with the full item `wall` it takes, after it or before it.
fn with_wall(run: &[usize], wall: usize, is_next: bool) -> Vec<usize> {
    let mut items = run.to_vec();
    if is_next {
        items.push(wall);
    } else {
        items.insert(0, wall);
    }
    items
}

/// Calls `plan` on each run of consecutive `items` that are not full, with the full item
/// before it and whether the run before took it, and the full item after it. `plan`
/// returns whether the run takes the full item after it.
fn for_each_run(
    items: impl IntoIterator<Item = usize>,
    is_full: impl Fn(usize) -> bool,
    mut plan: impl FnMut(&[usize], Option<(usize, bool)>, Option<usize>) -> bool,
) {
    let mut prev_wall = None;
    let mut run = Vec::new();
    for item in items {
        if !is_full(item) {
            run.push(item);
            continue;
        }
        let taken = !run.is_empty() && plan(&run, prev_wall, Some(item));
        run.clear();
        prev_wall = Some((item, taken));
    }
    if !run.is_empty() {
        plan(&run, prev_wall, None);
    }
}

/// Only a trailing run in the last compactable stretch of a `newest` unit can wait.
/// It waits if any block in the run is recent. On clustered tables the tail follows
/// cluster key order within the unit, not write order.
fn plan_tasks(blocks: &[PlanBlock], newest: bool, thresholds: &BlockThresholds) -> Vec<PlanTask> {
    let compactable: Vec<usize> = (0..blocks.len())
        .filter(|&pos| blocks[pos].compactable)
        .collect();
    let is_full = |pos: usize| thresholds.is_full(blocks[pos].size);

    let mut tasks = Vec::new();
    for stretch in compactable.chunk_by(|&a, &b| blocks[a].partition == blocks[b].partition) {
        for_each_run(
            stretch.iter().copied(),
            is_full,
            |run, prev_wall, next_wall| {
                let wait = newest
                    && run.last() == compactable.last()
                    && run.iter().any(|&pos| blocks[pos].recent);
                // A waiting tail can fill, but cannot take or join the preceding full block.
                let prev_wall = if wait { None } else { prev_wall };
                plan_run(blocks, run, prev_wall, next_wall, thresholds, &mut tasks)
            },
        );
    }
    tasks
}

/// Plan a run of small blocks between two optional full neighbors. `prev_wall` records
/// whether the previous run took that neighbor. Return whether this run takes `next_wall`.
fn plan_run(
    blocks: &[PlanBlock],
    run: &[usize],
    prev_wall: Option<(usize, bool)>,
    next_wall: Option<usize>,
    thresholds: &BlockThresholds,
    tasks: &mut Vec<PlanTask>,
) -> bool {
    let total = total_size(blocks, run);
    if thresholds.is_full(total) {
        // Fill: cut the run into full blocks; the rest goes with the last one.
        let mut groups: Vec<Vec<usize>> = Vec::new();
        let mut current = Vec::new();
        let mut size = BlockSize::default();
        for &pos in run {
            current.push(pos);
            size += blocks[pos].size;
            if thresholds.is_full(size) {
                groups.push(std::mem::take(&mut current));
                size = BlockSize::default();
            }
        }
        if !current.is_empty() {
            // The run is full, so a group closed before the rest.
            groups.last_mut().unwrap().extend(current);
        }
        tasks.extend(
            groups
                .into_iter()
                .map(|inputs| task_of(blocks, inputs, thresholds)),
        );
        return false;
    }

    // The full neighbors the run may take: the one before, unless the run before took it,
    // and the one after.
    let walls = prev_wall
        .filter(|(_, taken)| !taken)
        .map(|(pos, _)| (pos, false))
        .into_iter()
        .chain(next_wall.map(|pos| (pos, true)));
    let joins = prev_wall.is_some_and(|(_, taken)| taken);
    // The smaller neighbor that fits one block. Else the task of the run before, which
    // took the full block before: joining it rewrites less than an oversized neighbor.
    // Else the smaller oversized neighbor, which the merge halves.
    let fitting = walls
        .clone()
        .filter(|&(pos, _)| thresholds.fits(blocks[pos].size));
    let chosen = match smallest_wall(blocks, thresholds, fitting) {
        Some(wall) => Some(wall),
        None if joins => None,
        None => smallest_wall(blocks, thresholds, walls),
    };
    match chosen {
        Some((wall, is_next)) => {
            tasks.push(task_of(blocks, with_wall(run, wall, is_next), thresholds));
            is_next
        }
        None => {
            // Join the task of the run before, rather than leave a small block for the
            // next compaction.
            if joins {
                let task = tasks.pop().unwrap();
                let inputs = task.inputs.into_iter().chain(run.iter().copied()).collect();
                tasks.push(task_of(blocks, inputs, thresholds));
            } else if run.len() >= 2 {
                tasks.push(task_of(blocks, run.to_vec(), thresholds));
            }
            false
        }
    }
}

/// The segments laid out again: those the tasks touch, and runs of small segments.
fn plan_groups(
    blocks: &[PlanBlock],
    segment_count: usize,
    tasks: &[PlanTask],
    block_per_segment: usize,
    pruned: &[usize],
) -> Vec<PlanGroup> {
    let block_per_segment = block_per_segment.max(1);
    // The task of each input block, and its place among the inputs of the task.
    let mut input_of = vec![None; blocks.len()];
    for (task, plan) in tasks.iter().enumerate() {
        for (input, &pos) in plan.inputs.iter().enumerate() {
            input_of[pos] = Some((task, input));
        }
    }
    // The slots of each segment in layout order, with their layout positions. Output `i`
    // of a task takes the place of its input `i`; its other inputs leave theirs, so no
    // segment gains slots.
    let mut touched = vec![false; segment_count];
    for &seg in pruned {
        touched[seg] = true;
    }
    let mut slots: Vec<Vec<(usize, PlanSlot)>> = vec![Vec::new(); segment_count];
    for (pos, block) in blocks.iter().enumerate() {
        match input_of[pos] {
            None => slots[block.segment].push((pos, PlanSlot::Kept(pos))),
            Some((task, piece)) => {
                touched[block.segment] = true;
                if piece < tasks[task].outputs {
                    slots[block.segment].push((pos, PlanSlot::Output { task, piece }));
                }
            }
        }
    }

    // Group segments by the block rules, with segment block counts as sizes.
    let is_full = |seg: usize| slots[seg].len() >= block_per_segment;
    let mut segment_groups: Vec<Vec<usize>> = Vec::new();
    for_each_run(0..segment_count, is_full, |run, prev_wall, next_wall| {
        let total: usize = run.iter().map(|&s| slots[s].len()).sum();
        if total >= block_per_segment {
            segment_groups.push(run.to_vec());
            return false;
        }
        let candidates = prev_wall
            .filter(|&(_, taken)| !taken)
            .map(|(s, _)| (s, false))
            .into_iter()
            .chain(next_wall.map(|s| (s, true)));
        let chosen = candidates.min_by_key(|&(s, is_next)| (slots[s].len(), is_next));
        match chosen {
            Some((wall, is_next)) => {
                segment_groups.push(with_wall(run, wall, is_next));
                is_next
            }
            // The full segment before went to the group before: join that group.
            None if prev_wall.is_some_and(|(_, taken)| taken) => {
                segment_groups.last_mut().unwrap().extend_from_slice(run);
                false
            }
            None => {
                if run.len() >= 2 {
                    segment_groups.push(run.to_vec());
                }
                false
            }
        }
    });
    // A touched segment no group took is laid out again on its own.
    for &seg in segment_groups.iter().flatten() {
        touched[seg] = false;
    }
    for (seg, needs_layout) in touched.into_iter().enumerate() {
        if needs_layout {
            segment_groups.push(vec![seg]);
        }
    }
    segment_groups.sort_by_key(|group| group[0]);

    segment_groups
        .into_iter()
        .map(|segments| {
            let mut group_slots: Vec<(usize, PlanSlot)> = segments
                .iter()
                .flat_map(|&seg| slots[seg].iter().copied())
                .collect();
            // In layout order across the segments of the group.
            group_slots.sort_by_key(|(pos, _)| *pos);
            let total = group_slots.len();
            // Below twice `block_per_segment` each, as long as the group has the places:
            // a group only takes the places of its own segments, to keep the order.
            let outputs = if total == 0 {
                0
            } else {
                even_pieces(total, block_per_segment, block_per_segment).min(segments.len())
            };
            let mut slots = group_slots.into_iter().map(|(_, slot)| slot);
            let outputs = (0..outputs)
                .map(|i| {
                    let len = total / outputs + usize::from(i < total % outputs);
                    slots.by_ref().take(len).collect()
                })
                .collect();
            PlanGroup { segments, outputs }
        })
        .collect()
}

/// Checks the invariants of the plan of `blocks` in `segment_count` segments, in debug
/// builds and in the tests.
#[cfg(any(test, debug_assertions))]
fn check_plan(
    blocks: &[PlanBlock],
    segment_count: usize,
    plan: &UnitPlan,
    thresholds: &BlockThresholds,
    pruned: &[usize],
) {
    use std::collections::HashSet;

    let block_per_segment = thresholds.block_per_segment.max(1);
    let compactable: Vec<usize> = (0..blocks.len())
        .filter(|&pos| blocks[pos].compactable)
        .collect();
    let mut segment_blocks = vec![0usize; segment_count];
    for block in blocks {
        segment_blocks[block.segment] += 1;
    }

    // Tasks: compactable inputs of one partition, consecutive among the compactable
    // blocks, sized right, with an input for each output.
    let mut input_of = vec![None; blocks.len()];
    for (task, plan_task) in plan.tasks.iter().enumerate() {
        assert!(plan_task.inputs.len() >= 2, "{plan_task:?}");
        let start = compactable
            .iter()
            .position(|&pos| pos == plan_task.inputs[0])
            .expect("compactable input");
        assert_eq!(
            &compactable[start..start + plan_task.inputs.len()],
            plan_task.inputs.as_slice()
        );
        let partition = blocks[plan_task.inputs[0]].partition;
        assert!(
            plan_task
                .inputs
                .iter()
                .all(|&pos| blocks[pos].partition == partition),
            "{plan_task:?} takes two partitions"
        );
        for &pos in &plan_task.inputs {
            assert!(input_of[pos].is_none(), "block {pos} in two tasks");
            input_of[pos] = Some(task);
        }
        let size = total_size(blocks, &plan_task.inputs);
        assert_eq!(
            plan_task.outputs,
            thresholds.compact_split(size).0.min(MAX_TASK_OUTPUTS),
            "{plan_task:?}"
        );
    }

    // Groups: disjoint consecutive segments, every block once, slots in layout order,
    // no segment above twice `block_per_segment` blocks unless one of the group was.
    let mut grouped = vec![false; segment_count];
    let mut kept = HashSet::new();
    let mut pieces = HashSet::new();
    for group in &plan.groups {
        assert!(!group.segments.is_empty());
        for pair in group.segments.windows(2) {
            assert_eq!(pair[0] + 1, pair[1]);
        }
        for &seg in &group.segments {
            assert!(!grouped[seg], "segment {seg} in two groups");
            grouped[seg] = true;
        }
        assert!(group.outputs.len() <= group.segments.len());
        let slots: Vec<PlanSlot> = group.outputs.iter().flatten().copied().collect();
        let position = |slot: &PlanSlot| match slot {
            PlanSlot::Kept(pos) => *pos,
            PlanSlot::Output { task, piece } => plan.tasks[*task].inputs[*piece],
        };
        for pair in slots.windows(2) {
            assert!(position(&pair[0]) < position(&pair[1]));
        }
        for slot in &slots {
            match *slot {
                PlanSlot::Kept(pos) => {
                    assert!(input_of[pos].is_none());
                    assert!(group.segments.contains(&blocks[pos].segment));
                    assert!(kept.insert(pos));
                }
                PlanSlot::Output { task, piece } => {
                    assert!(piece < plan.tasks[task].outputs);
                    assert!(pieces.insert((task, piece)));
                }
            }
        }
        let total = slots.len();
        if total >= block_per_segment && total / block_per_segment <= group.segments.len() {
            for output in &group.outputs {
                assert!(output.len() >= block_per_segment, "{group:?}");
                assert!(output.len() < 2 * block_per_segment, "{group:?}");
            }
        }
        let sizes = group.segments.iter().map(|&seg| segment_blocks[seg]);
        assert!(total <= sizes.clone().sum(), "{group:?}");
        let limit = sizes.max().unwrap().max(2 * block_per_segment - 1);
        assert!(
            group.outputs.iter().all(|output| output.len() <= limit),
            "{group:?}"
        );
        assert!(group.outputs.iter().all(|output| !output.is_empty()));
    }
    for (pos, block) in blocks.iter().enumerate() {
        if grouped[block.segment] {
            assert!(
                input_of[pos].is_some() || kept.contains(&pos),
                "block {pos} lost"
            );
        } else {
            assert!(input_of[pos].is_none(), "block {pos} rewritten in place");
        }
    }
    for &seg in pruned {
        assert!(
            grouped[seg],
            "segment {seg} keeps the blocks the TTL dropped"
        );
    }
    for (task, plan_task) in plan.tasks.iter().enumerate() {
        for piece in 0..plan_task.outputs {
            assert!(pieces.contains(&(task, piece)), "piece {task}.{piece} lost");
        }
    }

    // No two adjacent small compactable blocks of one partition stay apart.
    for pair in compactable.windows(2) {
        let (a, b) = (pair[0], pair[1]);
        if blocks[a].partition == blocks[b].partition
            && input_of[a].is_none()
            && input_of[b].is_none()
            && !thresholds.is_full(blocks[a].size)
            && !thresholds.is_full(blocks[b].size)
        {
            panic!("adjacent small blocks {a} and {b} left apart");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Lower thresholds: 80 rows a block, 4 blocks a segment. Bytes never decide.
    fn thresholds() -> BlockThresholds {
        BlockThresholds::new(100, 1 << 40, 1 << 40, 4)
    }

    /// A block written recently.
    fn block(segment: usize, rows: usize) -> PlanBlock {
        PlanBlock {
            segment,
            size: BlockSize::new(rows, rows, rows),
            compactable: true,
            partition: 0,
            recent: true,
        }
    }

    fn inputs(plan: &UnitPlan) -> Vec<Vec<usize>> {
        plan.tasks.iter().map(|task| task.inputs.clone()).collect()
    }

    #[test]
    fn test_the_newest_data_waits_while_written_recently() {
        // The newest run of the partition, written recently, does not absorb a full block.
        let mut blocks: Vec<_> = [100, 10].iter().map(|&r| block(0, r)).collect();
        assert!(plan_unit(&blocks, 1, true, &thresholds(), &[]).is_empty());
        // Not the newest of the partition, or written long ago: it absorbs. Only the run
        // counts: the recent full block before it does not hold it.
        let plan = plan_unit(&blocks, 1, false, &thresholds(), &[]);
        assert_eq!(inputs(&plan), vec![vec![0, 1]]);
        blocks[1].recent = false;
        let plan = plan_unit(&blocks, 1, true, &thresholds(), &[]);
        assert_eq!(inputs(&plan), vec![vec![0, 1]]);

        // [10, 100, 10]: the older run absorbs the full block, the newest waits.
        let blocks: Vec<_> = [10, 100, 10].iter().map(|&r| block(0, r)).collect();
        let plan = plan_unit(&blocks, 1, true, &thresholds(), &[]);
        assert_eq!(inputs(&plan), vec![vec![0, 1]]);

        // While it waits it merges its own blocks, and fills; one recent block of the run
        // is enough.
        let mut blocks: Vec<_> = [100, 10, 20].iter().map(|&r| block(0, r)).collect();
        blocks[1].recent = false;
        let plan = plan_unit(&blocks, 1, true, &thresholds(), &[]);
        assert_eq!(inputs(&plan), vec![vec![1, 2]]);
        blocks[2].recent = false;
        let plan = plan_unit(&blocks, 1, true, &thresholds(), &[]);
        assert_eq!(inputs(&plan), vec![vec![0, 1, 2]]);
        let blocks: Vec<_> = [100, 30, 30, 30].iter().map(|&r| block(0, r)).collect();
        let plan = plan_unit(&blocks, 1, true, &thresholds(), &[]);
        assert_eq!(inputs(&plan), vec![vec![1, 2, 3]]);
    }

    struct Rng(u64);

    impl Rng {
        fn next(&mut self, bound: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % bound as u64) as usize
        }
    }

    /// The blocks `plan` leaves, one segment per output segment: kept blocks as they are,
    /// and the outputs of each task cut evenly by rows, as the assembly does.
    fn apply(
        blocks: &[PlanBlock],
        segment_count: usize,
        plan: &UnitPlan,
    ) -> (Vec<PlanBlock>, usize) {
        let piece_size = |task: &PlanTask, piece: usize| {
            let rows = total_size(blocks, &task.inputs).rows;
            let rows = rows * (piece + 1) / task.outputs - rows * piece / task.outputs;
            BlockSize::new(rows, rows, rows)
        };
        let mut after = Vec::new();
        let mut segment = 0;
        for seg in 0..segment_count {
            match plan
                .groups
                .iter()
                .find(|group| group.segments.contains(&seg))
            {
                Some(group) if group.segments[0] == seg => {
                    for output in &group.outputs {
                        for slot in output {
                            after.push(match *slot {
                                PlanSlot::Kept(pos) => PlanBlock {
                                    segment,
                                    ..blocks[pos]
                                },
                                PlanSlot::Output { task, piece } => PlanBlock {
                                    segment,
                                    size: piece_size(&plan.tasks[task], piece),
                                    compactable: true,
                                    partition: blocks[plan.tasks[task].inputs[0]].partition,
                                    recent: false,
                                },
                            });
                        }
                        segment += 1;
                    }
                }
                Some(_) => {}
                None => {
                    let kept = blocks.iter().filter(|block| block.segment == seg);
                    after.extend(kept.map(|block| PlanBlock { segment, ..*block }));
                    segment += 1;
                }
            }
        }
        (after, segment)
    }

    #[test]
    fn test_random_units_keep_the_invariants() {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
        for _ in 0..20_000 {
            let segment_count = 1 + rng.next(6);
            // Half of the units hold blocks of several partitions, some of them unknown.
            let mixed = rng.next(2) == 0;
            let mut partition = 0;
            let mut blocks = Vec::new();
            for segment in 0..segment_count {
                for _ in 0..1 + rng.next(9) {
                    let rows = match rng.next(4) {
                        0 => 1 + rng.next(40),
                        1 => 1 + rng.next(79),
                        2 => 80 + rng.next(80),
                        _ => 160 + rng.next(300),
                    };
                    let unknown = mixed && rng.next(8) == 0;
                    if unknown || (mixed && rng.next(4) == 0) {
                        partition += 1;
                    }
                    blocks.push(PlanBlock {
                        segment,
                        size: BlockSize::new(rows, rows, rows),
                        compactable: !unknown && rng.next(8) != 0,
                        partition,
                        recent: rng.next(2) == 0,
                    });
                    if unknown {
                        partition += 1;
                    }
                }
            }
            // Half of the units interleave the blocks of their segments, as a cluster key
            // order does. Each segment keeps a block.
            let interleaved = rng.next(2) == 0;
            if interleaved {
                for (pos, block) in blocks.iter_mut().enumerate() {
                    block.segment = if pos < segment_count {
                        pos
                    } else {
                        rng.next(segment_count)
                    };
                }
            }
            // A quarter of the units lose blocks to the TTL, some segments all of theirs.
            let mut pruned = Vec::new();
            if rng.next(4) == 0 {
                blocks.retain(|block| {
                    let expired = rng.next(4) == 0;
                    if expired {
                        pruned.push(block.segment);
                    }
                    !expired
                });
                pruned.sort_unstable();
                pruned.dedup();
            }
            let newest = rng.next(2) == 0;
            let plan = plan_unit(&blocks, segment_count, newest, &thresholds(), &pruned);
            // Data that does not wait is compacted at once: the next compaction has
            // nothing to do. `apply` lays the blocks out in segment order, which only
            // keeps the layout of units that do not interleave.
            if !newest && !interleaved {
                let (after, count) = apply(&blocks, segment_count, &plan);
                let again = plan_unit(&after, count, false, &thresholds(), &[]);
                assert!(again.is_empty(), "{blocks:?}\n{plan:?}\n{again:?}");
            }
        }
    }
}
