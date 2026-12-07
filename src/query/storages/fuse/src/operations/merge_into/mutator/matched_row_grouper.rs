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

//! Groups the matched rows of a pipeline lane by target block, spilling under memory pressure.
//!
//! Without memory pressure the rows stay in an arena and are emitted grouped once the input
//! ends. Under pressure the rows are hash-partitioned into buckets by row id prefix; the
//! largest resident bucket is spilled first. A spilled bucket is restored on its own once the
//! input ends; if restoring it puts the query under pressure again, it is partitioned again
//! with the next seed, and past the last level, or when partitioning would put every row in
//! one bucket, its prefixes are peeled off a batch at a time.
//!
//! Every row of a prefix ends up in exactly one emitted group, so the rows of a target block
//! are consecutive in the output.

use std::collections::HashSet;
use std::collections::VecDeque;

use ahash::AHashMap;
use databend_common_catalog::plan::split_row_id;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::DataBlock;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::MutableBitmap;
use databend_common_hashtable::RowPtr;
use databend_common_pipeline_transforms::MemorySettings;
use databend_common_pipeline_transforms::traits::Location;

use super::block_patch::full_column;

/// The number of buckets of a partitioning, as a power of two.
pub(crate) const BUCKET_BITS: u32 = 4;

/// Seeds of the bucket hash, one per partitioning level. A bucket of level `l` is partitioned
/// again with the seed of level `l + 1`.
const SEEDS: [u64; 3] = [
    0x9e37_79b9_7f4a_7c15,
    0xc2b2_ae3d_27d4_eb4f,
    0x1656_67b1_9e37_79f9,
];

/// The splitmix64 finalizer.
fn mix64(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/// The bucket of `prefix` at `level`: the high bits of a hash, so that it does not follow the
/// `prefix % n` routing of the lanes upstream.
fn bucket_of(prefix: u64, level: usize, bits: u32) -> usize {
    if bits == 0 {
        return 0;
    }
    (mix64(prefix ^ SEEDS[level]) >> (64 - bits)) as usize
}

fn row_prefixes(block: &DataBlock) -> impl Iterator<Item = u64> + '_ {
    let column = block.get_by_offset(0).to_column().remove_nullable();
    let row_ids = column.into_number().unwrap().into_u_int64().unwrap();
    (0..row_ids.len()).map(move |row| split_row_id(row_ids[row]).0)
}

/// `block` with full, decoded columns, so that all the blocks of a column take one layout.
fn normalize(block: DataBlock) -> DataBlock {
    let num_rows = block.num_rows();
    let entries = block
        .columns()
        .iter()
        .map(|entry| BlockEntry::from(full_column(entry)));
    let block = DataBlock::from_iter(entries, num_rows);
    debug_assert!(
        block
            .columns()
            .iter()
            .all(|entry| !entry.value().is_encoded())
    );
    block
}

/// An IO the processor runs for the grouper, then reports with [`MatchedRowGrouper::complete`].
pub(crate) enum GrouperIo {
    Spill(Vec<DataBlock>),
    Restore(Location),
}

pub(crate) enum GrouperIoResult {
    Spilled(Location),
    Restored(DataBlock),
}

pub(crate) enum GrouperStep {
    Output(DataBlock),
    Io(GrouperIo),
    Finished,
}

#[derive(Default)]
struct Bucket {
    /// The rows of a resident bucket, or the rows of a spilled bucket not yet written.
    blocks: Vec<DataBlock>,
    bytes: usize,
    locations: Vec<Location>,
    spilled: bool,
}

/// Rows hash-partitioned by prefix at one level.
struct Partitioner {
    level: usize,
    bits: u32,
    buckets: Vec<Bucket>,
}

impl Partitioner {
    fn new(level: usize, bits: u32) -> Self {
        Self {
            level,
            bits,
            buckets: (0..1 << bits).map(|_| Bucket::default()).collect(),
        }
    }

    fn add(&mut self, block: DataBlock) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }
        let parts = if self.bits == 0 {
            vec![block]
        } else {
            let indices = row_prefixes(&block)
                .map(|prefix| bucket_of(prefix, self.level, self.bits) as u16)
                .collect::<Vec<_>>();
            block.scatter(&indices, self.buckets.len())?
        };
        for (bucket, part) in self.buckets.iter_mut().zip(parts) {
            if !part.is_empty() {
                bucket.bytes += part.memory_size();
                bucket.blocks.push(part);
            }
        }
        Ok(())
    }

    fn non_empty_buckets(&self) -> usize {
        self.buckets
            .iter()
            .filter(|bucket| !bucket.blocks.is_empty())
            .count()
    }

    /// The bucket to write next and its rows to write: a spilled bucket holding a spill unit of
    /// rows, else, under memory pressure, the largest resident bucket.
    fn next_spill(
        &mut self,
        memory: &MemorySettings,
        spill_unit: usize,
    ) -> Option<(usize, Vec<DataBlock>)> {
        let index = self
            .buckets
            .iter()
            .position(|bucket| bucket.spilled && bucket.bytes >= spill_unit)
            .or_else(|| {
                if !memory.check_spill() {
                    return None;
                }
                self.buckets
                    .iter()
                    .enumerate()
                    .filter(|(_, bucket)| !bucket.spilled && bucket.bytes > 0)
                    .max_by_key(|(_, bucket)| bucket.bytes)
                    .map(|(index, _)| index)
            })?;
        // Write at most about a spill unit at a time; the rest is written by the next calls.
        let bucket = &mut self.buckets[index];
        bucket.spilled = true;
        let mut bytes = 0;
        let mut count = 0;
        for block in &bucket.blocks {
            if bytes >= spill_unit {
                break;
            }
            bytes += block.memory_size();
            count += 1;
        }
        bucket.bytes -= bytes;
        Some((index, bucket.blocks.drain(..count).collect()))
    }

    fn finish(self, works: &mut Vec<Work>) {
        for bucket in self.buckets {
            if bucket.spilled {
                works.push(Work::Partition {
                    level: self.level,
                    blocks: bucket.blocks,
                    locations: bucket.locations,
                });
            } else if !bucket.blocks.is_empty() {
                works.push(Work::Group(bucket.blocks));
            }
        }
    }
}

enum Work {
    /// Rows in memory, emitted grouped.
    Group(Vec<DataBlock>),
    /// A spilled bucket: rows in memory and spilled rows.
    Partition {
        level: usize,
        blocks: Vec<DataBlock>,
        locations: Vec<Location>,
    },
    /// Spilled rows whose prefixes are peeled off a batch at a time. `bytes` is the size of the
    /// rows of each prefix.
    Peel {
        blocks: Vec<DataBlock>,
        locations: Vec<Location>,
        bytes: AHashMap<u64, usize>,
    },
}

fn add_prefix_bytes(block: &DataBlock, bytes: &mut AHashMap<u64, usize>) {
    let row_bytes = block.memory_size() / block.num_rows().max(1);
    for prefix in row_prefixes(block) {
        *bytes.entry(prefix).or_default() += row_bytes.max(1);
    }
}

/// One round of peeling: the rows of `selected` are taken out of `locations`, the other rows
/// are written to a remainder.
struct PeelRound {
    locations: Vec<Location>,
    cursor: usize,
    selected: HashSet<u64>,
    /// A single prefix larger than a spill unit: its rows are emitted as they are read.
    streaming: bool,
    selected_blocks: Vec<DataBlock>,
    rest: Vec<DataBlock>,
    rest_bytes: usize,
    rest_locations: Vec<Location>,
    rest_prefix_bytes: AHashMap<u64, usize>,
}

enum Stage {
    Idle,
    Restore {
        level: usize,
        blocks: Vec<DataBlock>,
        bytes: usize,
        locations: VecDeque<Location>,
    },
    Split {
        partitioner: Partitioner,
        locations: VecDeque<Location>,
    },
    /// Counts the bytes of each prefix in `uncounted`, moving them to `counted`.
    PeelCount {
        uncounted: VecDeque<Location>,
        counted: Vec<Location>,
        bytes: AHashMap<u64, usize>,
    },
    PeelSelect(PeelRound),
}

/// Where the result of the running IO goes.
enum Waiting {
    InputSpill(usize),
    SplitSpill(usize),
    Restore,
    PeelEntrySpill,
    PeelRestSpill,
}

/// The rows of a group, taken by prefix in batches of at most `max_block_size` rows. The
/// prefixes are taken in the order of their first row, and a block is released once every
/// prefix with a row in it is taken.
struct GroupedRows {
    blocks: Vec<Option<DataBlock>>,
    /// The rows of each prefix not taken yet.
    groups: VecDeque<Vec<RowPtr>>,
    /// Per prefix in `groups`: the blocks that hold no row of a later prefix.
    releases: VecDeque<Vec<usize>>,
}

impl GroupedRows {
    fn create(blocks: Vec<DataBlock>) -> Option<Self> {
        let blocks = blocks
            .into_iter()
            .filter(|block| !block.is_empty())
            .collect::<Vec<_>>();
        if blocks.is_empty() {
            return None;
        }
        let mut group_of_prefix = AHashMap::<u64, usize>::new();
        let mut groups = Vec::<Vec<RowPtr>>::new();
        let mut releases = Vec::<Vec<usize>>::new();
        for (chunk_index, block) in blocks.iter().enumerate() {
            let mut last_group = 0;
            for (row_index, prefix) in row_prefixes(block).enumerate() {
                let group = *group_of_prefix.entry(prefix).or_insert_with(|| {
                    groups.push(vec![]);
                    releases.push(vec![]);
                    groups.len() - 1
                });
                groups[group].push(RowPtr {
                    chunk_index: chunk_index as u32,
                    row_index: row_index as u32,
                });
                last_group = last_group.max(group);
            }
            releases[last_group].push(chunk_index);
        }
        Some(Self {
            blocks: blocks.into_iter().map(Some).collect(),
            groups: groups.into(),
            releases: releases.into(),
        })
    }

    /// The rows of the next prefixes, at most `max_block_size` of them. A prefix with more
    /// rows takes several blocks.
    fn next_block(&mut self, max_block_size: usize) -> Option<DataBlock> {
        let mut batch = Vec::new();
        let mut released = Vec::new();
        while let Some(group) = self.groups.front_mut() {
            if batch.is_empty() && group.len() > max_block_size {
                let rest = group.split_off(max_block_size);
                batch = std::mem::replace(group, rest);
                break;
            }
            if !batch.is_empty() && batch.len() + group.len() > max_block_size {
                break;
            }
            batch.extend(self.groups.pop_front().unwrap());
            released.extend(self.releases.pop_front().unwrap());
        }
        if batch.is_empty() {
            return None;
        }

        // Take from the blocks the batch reads only.
        let mut chunks = AHashMap::<u32, u32>::new();
        let mut sources = Vec::new();
        let indices = batch
            .iter()
            .map(|row| {
                let chunk = *chunks.entry(row.chunk_index).or_insert_with(|| {
                    sources.push(self.blocks[row.chunk_index as usize].clone().unwrap());
                    sources.len() as u32 - 1
                });
                (chunk, row.row_index)
            })
            .collect::<Vec<_>>();
        let block = DataBlock::take_blocks(&sources, &indices);
        for chunk_index in released {
            self.blocks[chunk_index] = None;
        }
        Some(block)
    }
}

/// See the module documentation. The processor pushes the input blocks, runs the IOs the
/// grouper asks for, and once the input ends pulls the output with [`Self::next_step`].
pub(crate) struct MatchedRowGrouper {
    max_block_size: usize,
    bits: u32,
    max_levels: usize,
    memory: MemorySettings,

    arena: Vec<DataBlock>,
    arena_bytes: usize,
    input: Option<Partitioner>,

    output_started: bool,
    works: Vec<Work>,
    stage: Stage,
    group: Option<GroupedRows>,
    streamed: VecDeque<DataBlock>,
    waiting: Option<Waiting>,
}

impl MatchedRowGrouper {
    pub(crate) fn new(max_block_size: usize, memory: MemorySettings) -> Self {
        Self::with_buckets(max_block_size, memory, BUCKET_BITS, SEEDS.len())
    }

    pub(crate) fn with_buckets(
        max_block_size: usize,
        memory: MemorySettings,
        bits: u32,
        max_levels: usize,
    ) -> Self {
        Self {
            max_block_size: max_block_size.max(1),
            bits,
            max_levels: max_levels.clamp(1, SEEDS.len()),
            memory,
            arena: vec![],
            arena_bytes: 0,
            input: None,
            output_started: false,
            works: vec![],
            stage: Stage::Idle,
            group: None,
            streamed: VecDeque::new(),
            waiting: None,
        }
    }

    fn spill_unit(&self) -> usize {
        self.memory.spill_unit_size.max(1)
    }

    fn pressure(&self, bytes: usize) -> bool {
        bytes >= self.spill_unit() && self.memory.check_spill()
    }

    pub(crate) fn push(&mut self, block: DataBlock) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }
        let block = normalize(block);
        match &mut self.input {
            Some(partitioner) => partitioner.add(block),
            None => {
                self.arena_bytes += block.memory_size();
                self.arena.push(block);
                Ok(())
            }
        }
    }

    /// A spill to run before the next input block, if any.
    pub(crate) fn input_io(&mut self) -> Result<Option<GrouperIo>> {
        if self.input.is_none() {
            if !self.pressure(self.arena_bytes) {
                return Ok(None);
            }
            let mut partitioner = Partitioner::new(0, self.bits);
            for block in std::mem::take(&mut self.arena) {
                partitioner.add(block)?;
            }
            self.arena_bytes = 0;
            self.input = Some(partitioner);
        }
        let spill_unit = self.spill_unit();
        let partitioner = self.input.as_mut().unwrap();
        Ok(partitioner
            .next_spill(&self.memory, spill_unit)
            .map(|(index, blocks)| {
                self.waiting = Some(Waiting::InputSpill(index));
                GrouperIo::Spill(blocks)
            }))
    }

    /// The next output block or IO, once every input block is pushed.
    pub(crate) fn next_step(&mut self) -> Result<GrouperStep> {
        if !self.output_started {
            self.output_started = true;
            match self.input.take() {
                Some(partitioner) => partitioner.finish(&mut self.works),
                None => {
                    let arena = std::mem::take(&mut self.arena);
                    self.works.push(Work::Group(arena));
                }
            }
        }
        let spill_unit = self.spill_unit();
        loop {
            if let Some(block) = self.streamed.pop_front() {
                return Ok(GrouperStep::Output(block));
            }
            if let Some(group) = &mut self.group {
                if let Some(block) = group.next_block(self.max_block_size) {
                    return Ok(GrouperStep::Output(block));
                }
                self.group = None;
            }

            match std::mem::replace(&mut self.stage, Stage::Idle) {
                Stage::Idle => match self.works.pop() {
                    None => return Ok(GrouperStep::Finished),
                    Some(Work::Group(blocks)) => self.group = GroupedRows::create(blocks),
                    Some(Work::Partition {
                        level,
                        blocks,
                        locations,
                    }) => {
                        let bytes = blocks.iter().map(DataBlock::memory_size).sum();
                        self.stage = Stage::Restore {
                            level,
                            blocks,
                            bytes,
                            locations: locations.into(),
                        };
                    }
                    Some(Work::Peel {
                        blocks,
                        locations,
                        bytes,
                    }) => {
                        let mut round = PeelRound::new(locations, &bytes, spill_unit);
                        for block in blocks {
                            round.select(block, self.max_block_size, &mut self.streamed)?;
                        }
                        self.stage = Stage::PeelSelect(round);
                    }
                },
                Stage::Restore {
                    level,
                    mut blocks,
                    bytes,
                    mut locations,
                } => {
                    if self.pressure(bytes) {
                        if level + 1 < self.max_levels {
                            let mut partitioner = Partitioner::new(level + 1, self.bits);
                            for block in blocks {
                                partitioner.add(block)?;
                            }
                            if partitioner.non_empty_buckets() > 1 {
                                self.stage = Stage::Split {
                                    partitioner,
                                    locations,
                                };
                                continue;
                            }
                            // Every row went to one bucket: partitioning makes no progress.
                            blocks = partitioner
                                .buckets
                                .into_iter()
                                .flat_map(|bucket| bucket.blocks)
                                .collect();
                        }
                        if let Some(io) = self.enter_peel(blocks, locations) {
                            return Ok(GrouperStep::Io(io));
                        }
                        continue;
                    }
                    match locations.pop_front() {
                        Some(location) => {
                            self.stage = Stage::Restore {
                                level,
                                blocks,
                                bytes,
                                locations,
                            };
                            return Ok(self.restore(location));
                        }
                        None => self.works.push(Work::Group(blocks)),
                    }
                }
                Stage::Split {
                    mut partitioner,
                    mut locations,
                } => {
                    if let Some((index, blocks)) = partitioner.next_spill(&self.memory, spill_unit)
                    {
                        self.stage = Stage::Split {
                            partitioner,
                            locations,
                        };
                        self.waiting = Some(Waiting::SplitSpill(index));
                        return Ok(GrouperStep::Io(GrouperIo::Spill(blocks)));
                    }
                    match locations.pop_front() {
                        Some(location) => {
                            self.stage = Stage::Split {
                                partitioner,
                                locations,
                            };
                            return Ok(self.restore(location));
                        }
                        None => partitioner.finish(&mut self.works),
                    }
                }
                Stage::PeelCount {
                    uncounted,
                    counted,
                    bytes,
                } => match uncounted.front().cloned() {
                    Some(location) => {
                        self.stage = Stage::PeelCount {
                            uncounted,
                            counted,
                            bytes,
                        };
                        return Ok(self.restore(location));
                    }
                    None => {
                        self.stage = Stage::PeelSelect(PeelRound::new(counted, &bytes, spill_unit))
                    }
                },
                Stage::PeelSelect(mut round) => {
                    if round.rest_bytes >= spill_unit {
                        let rest = std::mem::take(&mut round.rest);
                        round.rest_bytes = 0;
                        self.stage = Stage::PeelSelect(round);
                        self.waiting = Some(Waiting::PeelRestSpill);
                        return Ok(GrouperStep::Io(GrouperIo::Spill(rest)));
                    }
                    if let Some(location) = round.locations.get(round.cursor).cloned() {
                        self.stage = Stage::PeelSelect(round);
                        return Ok(self.restore(location));
                    }
                    // The round has read every row: the remainder is peeled next.
                    if round.rest_locations.is_empty() {
                        self.works.push(Work::Group(round.rest));
                    } else {
                        self.works.push(Work::Peel {
                            blocks: round.rest,
                            locations: round.rest_locations,
                            bytes: round.rest_prefix_bytes,
                        });
                    }
                    self.works.push(Work::Group(round.selected_blocks));
                }
            }
        }
    }

    fn restore(&mut self, location: Location) -> GrouperStep {
        self.waiting = Some(Waiting::Restore);
        GrouperStep::Io(GrouperIo::Restore(location))
    }

    /// Starts peeling `blocks` and `locations`. The blocks are written first, to release them.
    fn enter_peel(
        &mut self,
        blocks: Vec<DataBlock>,
        locations: VecDeque<Location>,
    ) -> Option<GrouperIo> {
        let mut bytes = AHashMap::new();
        for block in &blocks {
            add_prefix_bytes(block, &mut bytes);
        }
        self.stage = Stage::PeelCount {
            uncounted: locations,
            counted: vec![],
            bytes,
        };
        if blocks.is_empty() {
            return None;
        }
        self.waiting = Some(Waiting::PeelEntrySpill);
        Some(GrouperIo::Spill(blocks))
    }

    pub(crate) fn complete(&mut self, result: GrouperIoResult) -> Result<()> {
        let unexpected = || ErrorCode::Internal("matched row grouper: unexpected IO result");
        match (self.waiting.take(), result) {
            (Some(Waiting::InputSpill(index)), GrouperIoResult::Spilled(location)) => {
                let partitioner = self.input.as_mut().ok_or_else(unexpected)?;
                partitioner.buckets[index].locations.push(location);
            }
            (Some(Waiting::SplitSpill(index)), GrouperIoResult::Spilled(location)) => {
                let Stage::Split { partitioner, .. } = &mut self.stage else {
                    return Err(unexpected());
                };
                partitioner.buckets[index].locations.push(location);
            }
            (Some(Waiting::PeelEntrySpill), GrouperIoResult::Spilled(location)) => {
                let Stage::PeelCount { counted, .. } = &mut self.stage else {
                    return Err(unexpected());
                };
                counted.push(location);
            }
            (Some(Waiting::PeelRestSpill), GrouperIoResult::Spilled(location)) => {
                let Stage::PeelSelect(round) = &mut self.stage else {
                    return Err(unexpected());
                };
                round.rest_locations.push(location);
            }
            (Some(Waiting::Restore), GrouperIoResult::Restored(block)) => {
                let block = normalize(block);
                match &mut self.stage {
                    Stage::Restore { blocks, bytes, .. } => {
                        *bytes += block.memory_size();
                        blocks.push(block);
                    }
                    Stage::Split { partitioner, .. } => partitioner.add(block)?,
                    Stage::PeelCount {
                        uncounted,
                        counted,
                        bytes,
                    } => {
                        add_prefix_bytes(&block, bytes);
                        counted.extend(uncounted.pop_front());
                    }
                    Stage::PeelSelect(round) => {
                        round.cursor += 1;
                        round.select(block, self.max_block_size, &mut self.streamed)?;
                    }
                    Stage::Idle => return Err(unexpected()),
                }
            }
            _ => return Err(unexpected()),
        }
        Ok(())
    }
}

impl PeelRound {
    /// Selects the smallest prefixes, in prefix order, up to a spill unit of rows; at least one.
    fn new(locations: Vec<Location>, bytes: &AHashMap<u64, usize>, spill_unit: usize) -> Self {
        let mut prefixes = bytes.iter().collect::<Vec<_>>();
        prefixes.sort_unstable();
        let mut selected = HashSet::new();
        let mut total = 0;
        for (prefix, bytes) in prefixes {
            if !selected.is_empty() && total + bytes > spill_unit {
                break;
            }
            selected.insert(*prefix);
            total += bytes;
        }
        Self {
            locations,
            cursor: 0,
            streaming: selected.len() == 1 && total > spill_unit,
            selected,
            selected_blocks: vec![],
            rest: vec![],
            rest_bytes: 0,
            rest_locations: vec![],
            rest_prefix_bytes: AHashMap::new(),
        }
    }

    fn select(
        &mut self,
        block: DataBlock,
        max_block_size: usize,
        streamed: &mut VecDeque<DataBlock>,
    ) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }
        let mut mask = MutableBitmap::with_capacity(block.num_rows());
        for prefix in row_prefixes(&block) {
            mask.push(self.selected.contains(&prefix));
        }
        let mask: Bitmap = mask.into();
        let (selected, rest) = match mask.null_count() {
            0 => (block, None),
            n if n == block.num_rows() => (DataBlock::empty(), Some(block)),
            _ => (
                block.clone().filter_with_bitmap(&mask)?,
                Some(block.filter_with_bitmap(&!&mask)?),
            ),
        };
        if !selected.is_empty() {
            if self.streaming {
                let num_rows = selected.num_rows();
                for start in (0..num_rows).step_by(max_block_size) {
                    streamed
                        .push_back(selected.slice(start..(start + max_block_size).min(num_rows)));
                }
            } else {
                self.selected_blocks.push(selected);
            }
        }
        if let Some(rest) = rest {
            add_prefix_bytes(&rest, &mut self.rest_prefix_bytes);
            self.rest_bytes += rest.memory_size();
            self.rest.push(rest);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::Mutex;

    use databend_common_catalog::plan::compute_row_id;
    use databend_common_expression::Column;
    use databend_common_expression::FromData;
    use databend_common_expression::types::AccessType;
    use databend_common_expression::types::DictColumn;
    use databend_common_expression::types::EncodedColumn;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::NarrowBuffer;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::UInt64Type;
    use databend_common_pipeline_transforms::traits::DataBlockSpill;
    use rand::SeedableRng;
    use rand::rngs::SmallRng;
    use rand::seq::SliceRandom;

    use super::*;

    #[derive(Clone, Default)]
    struct MockSpiller {
        files: Arc<Mutex<HashMap<String, DataBlock>>>,
    }

    impl MockSpiller {
        fn spilled_count(&self) -> usize {
            self.files.lock().unwrap().len()
        }
    }

    #[async_trait::async_trait]
    impl DataBlockSpill for MockSpiller {
        async fn merge_and_spill(&self, blocks: Vec<DataBlock>) -> Result<Location> {
            let path = format!("mock/{}", self.spilled_count());
            self.files
                .lock()
                .unwrap()
                .insert(path.clone(), DataBlock::concat(&blocks)?);
            Ok(Location::Remote(path))
        }

        async fn restore(&self, location: &Location) -> Result<DataBlock> {
            let Location::Remote(path) = location else {
                return Err(ErrorCode::Internal("unexpected local mock spill"));
            };
            self.files
                .lock()
                .unwrap()
                .get(path)
                .cloned()
                .ok_or_else(|| ErrorCode::Internal("missing mock spill"))
        }
    }

    #[derive(Clone)]
    struct FailingSpiller;

    #[async_trait::async_trait]
    impl DataBlockSpill for FailingSpiller {
        async fn merge_and_spill(&self, _blocks: Vec<DataBlock>) -> Result<Location> {
            Err(ErrorCode::Internal("forced spill failure"))
        }

        async fn restore(&self, _location: &Location) -> Result<DataBlock> {
            Err(ErrorCode::Internal("forced restore failure"))
        }
    }

    /// Memory pressure all the time, so that every chance to spill is taken.
    fn always_spill(spill_unit: usize) -> MemorySettings {
        MemorySettings::builder()
            .with_max_memory_usage(0)
            .with_spill_unit_size(spill_unit)
            .build()
    }

    fn never_spill() -> MemorySettings {
        MemorySettings::builder().with_workload_group(false).build()
    }

    /// Payload rows `(_row_id, value, padding)`: `rows` rows spread over `prefixes` blocks.
    fn rows(prefixes: u64, rows: u64) -> Vec<(u64, Option<i32>)> {
        (0..rows)
            .map(|row| {
                let row_id = compute_row_id(row % prefixes, row / prefixes);
                (row_id, (row % 3 != 0).then_some(row as i32))
            })
            .collect()
    }

    fn payload(rows: &[(u64, Option<i32>)]) -> DataBlock {
        DataBlock::new(
            vec![
                UInt64Type::from_data(rows.iter().map(|row| row.0).collect::<Vec<_>>()).into(),
                Int32Type::from_opt_data(rows.iter().map(|row| row.1).collect::<Vec<_>>()).into(),
                StringType::from_data(vec!["padding-padding-padding"; rows.len()]).into(),
            ],
            rows.len(),
        )
    }

    fn read_rows(block: &DataBlock) -> Vec<(u64, Option<i32>)> {
        let ids = block.get_by_offset(0).to_column();
        let ids = UInt64Type::try_downcast_column(&ids).unwrap();
        let values = block.get_by_offset(1).to_column();
        let validity = values.validity().1.cloned();
        let values = Int32Type::try_downcast_column(&values.remove_nullable()).unwrap();
        (0..block.num_rows())
            .map(|row| {
                let valid = validity
                    .as_ref()
                    .is_none_or(|validity| validity.get_bit(row));
                (ids[row], valid.then(|| values[row]))
            })
            .collect()
    }

    /// Runs the grouper over `blocks`, with the IO it asks for, and returns its output.
    async fn run<S: DataBlockSpill>(
        mut grouper: MatchedRowGrouper,
        spiller: &S,
        blocks: Vec<DataBlock>,
    ) -> Result<Vec<DataBlock>> {
        async fn io<S: DataBlockSpill>(spiller: &S, io: GrouperIo) -> Result<GrouperIoResult> {
            Ok(match io {
                GrouperIo::Spill(blocks) => {
                    GrouperIoResult::Spilled(spiller.merge_and_spill(blocks).await?)
                }
                GrouperIo::Restore(location) => {
                    GrouperIoResult::Restored(spiller.restore(&location).await?)
                }
            })
        }
        for block in blocks {
            grouper.push(block)?;
            while let Some(task) = grouper.input_io()? {
                grouper.complete(io(spiller, task).await?)?;
            }
        }
        let mut output = vec![];
        loop {
            match grouper.next_step()? {
                GrouperStep::Output(block) => output.push(block),
                GrouperStep::Io(task) => grouper.complete(io(spiller, task).await?)?,
                GrouperStep::Finished => return Ok(output),
            }
        }
    }

    /// Checks that `output` holds the rows of `input`, with the rows of each prefix
    /// consecutive and at most `max_block_size` rows per block.
    fn check_grouped(input: &[(u64, Option<i32>)], output: &[DataBlock], max_block_size: usize) {
        assert!(
            output
                .iter()
                .all(|block| block.num_rows() <= max_block_size)
        );
        let rows = output.iter().flat_map(read_rows).collect::<Vec<_>>();
        let mut finished = HashSet::new();
        let mut current = None;
        for (row_id, _) in &rows {
            let prefix = split_row_id(*row_id).0;
            if current != Some(prefix) {
                assert!(
                    finished.insert(prefix),
                    "prefix {prefix} is not consecutive"
                );
                current = Some(prefix);
            }
        }
        let mut expected = input.to_vec();
        let mut actual = rows;
        expected.sort_unstable();
        actual.sort_unstable();
        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn test_spill_partitions_restores_and_peels() -> Result<()> {
        let input = rows(97, 3000);
        let blocks = input.chunks(100).map(payload).collect::<Vec<_>>();
        for (bits, max_levels) in [(BUCKET_BITS, SEEDS.len()), (2, 2), (0, 1), (0, 3)] {
            for spill_unit in [1, 4096, 64 * 1024] {
                let spiller = MockSpiller::default();
                let grouper = MatchedRowGrouper::with_buckets(
                    128,
                    always_spill(spill_unit),
                    bits,
                    max_levels,
                );
                let output = run(grouper, &spiller, blocks.clone()).await?;
                assert!(spiller.spilled_count() > 0);
                check_grouped(&input, &output, 128);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_spill_with_one_bucket_peels_off() -> Result<()> {
        // One bucket: partitioning never makes progress, so every spilled row is peeled.
        let input = rows(10, 2000);
        let blocks = input.chunks(50).map(payload).collect::<Vec<_>>();
        let spiller = MockSpiller::default();
        let grouper = MatchedRowGrouper::with_buckets(64, always_spill(2048), 0, 3);
        let output = run(grouper, &spiller, blocks).await?;
        check_grouped(&input, &output, 64);

        // A single prefix larger than a spill unit is streamed.
        let input = rows(1, 1000);
        let blocks = input.chunks(50).map(payload).collect::<Vec<_>>();
        let grouper = MatchedRowGrouper::with_buckets(64, always_spill(1024), 0, 1);
        let output = run(grouper, &MockSpiller::default(), blocks).await?;
        check_grouped(&input, &output, 64);
        Ok(())
    }

    #[tokio::test]
    async fn test_output_does_not_depend_on_input_order() -> Result<()> {
        let input = rows(31, 1500);
        let mut rng = SmallRng::seed_from_u64(7);
        for memory in [never_spill(), always_spill(2048)] {
            for _ in 0..4 {
                let mut shuffled = input.clone();
                shuffled.shuffle(&mut rng);
                let blocks = shuffled.chunks(70).map(payload).collect::<Vec<_>>();
                let grouper = MatchedRowGrouper::with_buckets(100, memory.clone(), 1, 2);
                let output = run(grouper, &MockSpiller::default(), blocks).await?;
                check_grouped(&input, &output, 100);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_mixed_dictionary_and_plain_columns() -> Result<()> {
        // A dictionary-encoded nullable column in one block and a plain nullable column in
        // the others, with and without spilling.
        let dict = Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn::new(
            NarrowBuffer::pack([0_u64, 1, 0].into_iter(), 1),
            Int32Type::from_data(vec![10, 20]),
        ))))
        .wrap_nullable(Some(vec![true, true, false].into()));
        let first_rows = [(2, 0), (1, 0), (2, 1)];
        let first = DataBlock::new(
            vec![
                UInt64Type::from_data(
                    first_rows
                        .iter()
                        .map(|(p, o)| compute_row_id(*p, *o))
                        .collect::<Vec<_>>(),
                )
                .into(),
                dict.into(),
            ],
            3,
        );
        let second = DataBlock::new(
            vec![
                UInt64Type::from_data(vec![
                    compute_row_id(1, 1),
                    compute_row_id(3, 0),
                    compute_row_id(2, 2),
                ])
                .into(),
                Int32Type::from_opt_data(vec![Some(30), None, Some(40)]).into(),
            ],
            3,
        );
        let expected = vec![
            (compute_row_id(2, 0), Some(10)),
            (compute_row_id(1, 0), Some(20)),
            (compute_row_id(2, 1), None),
            (compute_row_id(1, 1), Some(30)),
            (compute_row_id(3, 0), None),
            (compute_row_id(2, 2), Some(40)),
        ];
        for memory in [never_spill(), always_spill(1)] {
            for max_block_size in [1, 2, 100] {
                let grouper = MatchedRowGrouper::with_buckets(max_block_size, memory.clone(), 1, 2);
                let blocks = vec![first.clone(), DataBlock::empty(), second.clone()];
                let output = run(grouper, &MockSpiller::default(), blocks).await?;
                check_grouped(&expected, &output, max_block_size);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_spill_and_restore_errors() -> Result<()> {
        let blocks = rows(5, 200).chunks(20).map(payload).collect::<Vec<_>>();
        let grouper = MatchedRowGrouper::with_buckets(64, always_spill(1), 1, 2);
        let err = run(grouper, &FailingSpiller, blocks.clone())
            .await
            .unwrap_err();
        assert!(err.message().contains("forced spill failure"));

        // Spill through a working spiller, then restore through a failing one.
        let mut grouper = MatchedRowGrouper::with_buckets(64, always_spill(1), 1, 2);
        let spiller = MockSpiller::default();
        for block in blocks {
            grouper.push(block)?;
            while let Some(GrouperIo::Spill(blocks)) = grouper.input_io()? {
                let location = spiller.merge_and_spill(blocks).await?;
                grouper.complete(GrouperIoResult::Spilled(location))?;
            }
        }
        let err = loop {
            match grouper.next_step()? {
                GrouperStep::Io(GrouperIo::Restore(location)) => {
                    break FailingSpiller.restore(&location).await.unwrap_err();
                }
                GrouperStep::Io(GrouperIo::Spill(blocks)) => {
                    let location = spiller.merge_and_spill(blocks).await?;
                    grouper.complete(GrouperIoResult::Spilled(location))?;
                }
                GrouperStep::Output(_) => {}
                GrouperStep::Finished => panic!("a spilled bucket must be restored"),
            }
        };
        assert!(err.message().contains("forced restore failure"));
        Ok(())
    }

    #[test]
    fn test_grouped_rows_release_taken_blocks() {
        // Block 0 holds prefixes 0 and 1, block 1 prefixes 1 and 2, block 2 prefix 3.
        let ids = |rows: &[(u64, u64)]| {
            let ids = rows.iter().map(|(p, o)| (compute_row_id(*p, *o), None));
            payload(&ids.collect::<Vec<_>>())
        };
        let blocks = vec![
            ids(&[(0, 0), (1, 0)]),
            ids(&[(1, 1), (2, 0)]),
            ids(&[(3, 0)]),
        ];
        let mut grouped = GroupedRows::create(blocks).unwrap();
        let live = |grouped: &GroupedRows| {
            grouped
                .blocks
                .iter()
                .map(Option::is_some)
                .collect::<Vec<_>>()
        };
        let mut taken = vec![];
        let mut expected_live = [vec![true, true, true], vec![false, true, true], vec![
            false, false, false,
        ]]
        .into_iter();
        while let Some(block) = grouped.next_block(2) {
            taken.extend(
                read_rows(&block)
                    .into_iter()
                    .map(|(id, _)| split_row_id(id)),
            );
            assert_eq!(live(&grouped), expected_live.next().unwrap());
        }
        assert_eq!(taken, vec![(0, 0), (1, 0), (1, 1), (2, 0), (3, 0)]);
    }

    #[test]
    fn test_bucket_does_not_follow_lane_routing() {
        // Prefixes that one upstream lane of 16 receives still spread over the buckets.
        let buckets = (0..1000_u64)
            .map(|i| i * 16)
            .map(|prefix| bucket_of(prefix, 0, BUCKET_BITS))
            .collect::<HashSet<_>>();
        assert_eq!(buckets.len(), 1 << BUCKET_BITS);
        assert_eq!(bucket_of(12345, 0, 0), 0);
    }
}
