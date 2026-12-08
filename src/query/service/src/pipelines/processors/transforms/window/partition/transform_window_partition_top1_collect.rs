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

use std::any::Any;
use std::cmp::Ordering;
use std::collections::VecDeque;
use std::sync::Arc;

use databend_common_exception::Result;
use databend_common_expression::BlockConcatStream;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_expression::ProjectedBlock;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::group_hash_entries;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::check_interrupt;
use databend_common_pipeline_transforms::MemorySettings;
use databend_common_pipeline_transforms::sorts::SortedBlockIterator;
use databend_common_settings::Settings;

use super::WindowPartitionMeta;
use super::window_partition_buffer::WindowPartitionBuffer;
use super::window_top1_compare::filter_non_partition_order_by;
use super::window_top1_compare::mix_hash;
use super::window_top1_compare::order_keys_cmp;
use super::window_top1_compare::partition_keys_equal;
use crate::pipelines::processors::transforms::DataProcessorStrategy;
use crate::sessions::QueryContext;

const EMPTY_ENTRY: u32 = u32::MAX;
const DEFAULT_MIN_SPILL_BYTES: usize = 10 * 1024 * 1024;
const MIN_OUTPUT_BATCH_ROWS: usize = 1024;
const MIN_OUTPUT_BATCH_BYTES: usize = 1024 * 1024;

#[derive(Clone, Copy)]
struct WinnerEntry {
    hash: u64,
    block_idx: u32,
    row_idx: u32,
}

#[derive(Clone, Copy)]
struct Bucket {
    hash_hi: u32,
    entry_idx: u32,
}

impl Bucket {
    const EMPTY: Self = Self {
        hash_hi: 0,
        entry_idx: EMPTY_ENTRY,
    };
}

/// Streaming per-partition Hash Top-1 state for `ROW_NUMBER() = 1`.
///
/// Retains only the current winning `(block_idx, row_idx)` for each distinct
/// `partition_by` key in O(N) time with zero sorting:
/// - Incoming blocks with 0 surviving winners are dropped immediately.
/// - Incoming blocks with <=50% surviving winners are compacted immediately so
///   loser wide columns (e.g. `VARIANT`) are freed right away.
/// - Incoming blocks with >50% surviving winners are kept zero-copy.
/// - Earlier blocks whose live winner count reaches 0 are freed immediately.
pub(super) struct Top1HashTable {
    blocks: Vec<DataBlock>,
    live_counts: Vec<usize>,
    buffered_bytes: usize,
    entries: Vec<WinnerEntry>,
    buckets: Vec<Bucket>,
}

impl Default for Top1HashTable {
    fn default() -> Self {
        Self::new()
    }
}

impl Top1HashTable {
    pub(super) fn new() -> Self {
        Self {
            blocks: Vec::new(),
            live_counts: Vec::new(),
            buffered_bytes: 0,
            entries: Vec::new(),
            buckets: Vec::new(),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(super) fn buffered_bytes(&self) -> usize {
        self.buffered_bytes
    }

    fn rehash(&mut self, min_capacity: usize) {
        let new_cap = min_capacity.next_power_of_two().max(64);
        let mask = new_cap - 1;
        let mut new_buckets = vec![Bucket::EMPTY; new_cap];
        for (idx, entry) in self.entries.iter().enumerate() {
            let mixed = mix_hash(entry.hash);
            let hash_hi = (mixed >> 32) as u32;
            let mut slot = (mixed as usize) & mask;
            while new_buckets[slot].entry_idx != EMPTY_ENTRY {
                slot = (slot + 1) & mask;
            }
            new_buckets[slot] = Bucket {
                hash_hi,
                entry_idx: idx as u32,
            };
        }
        self.buckets = new_buckets;
    }

    pub(super) fn add_block(
        &mut self,
        block: DataBlock,
        precomputed_hashes: Option<Vec<u64>>,
        partition_indices: &[usize],
        order_by: &[SortColumnDescription],
    ) -> Result<()> {
        let rows = block.num_rows();
        if rows == 0 {
            return Ok(());
        }

        let hashes = match precomputed_hashes {
            Some(h) if h.len() == rows => h,
            _ => {
                let mut h = vec![0u64; rows];
                group_hash_entries(ProjectedBlock::project(partition_indices, &block), &mut h);
                h
            }
        };

        if self.buckets.is_empty() {
            self.rehash(rows * 2);
        }

        let new_block_idx = self.blocks.len() as u32;
        let mut new_live = 0usize;
        let mut new_block_entries: Vec<u32> = Vec::with_capacity(rows);

        for (row, &hash) in hashes.iter().enumerate() {
            if (self.entries.len() + 1) * 10 > self.buckets.len() * 6 {
                self.rehash(self.buckets.len() * 2);
            }
            let mask = self.buckets.len() - 1;
            let mixed = mix_hash(hash);
            let hash_hi = (mixed >> 32) as u32;
            let mut slot = (mixed as usize) & mask;

            loop {
                let bucket = self.buckets[slot];
                if bucket.entry_idx == EMPTY_ENTRY {
                    let entry_idx = self.entries.len() as u32;
                    self.entries.push(WinnerEntry {
                        hash,
                        block_idx: new_block_idx,
                        row_idx: row as u32,
                    });
                    self.buckets[slot] = Bucket { hash_hi, entry_idx };
                    new_block_entries.push(entry_idx);
                    new_live += 1;
                    break;
                }

                if bucket.hash_hi == hash_hi {
                    let entry_idx = bucket.entry_idx as usize;
                    let entry = self.entries[entry_idx];
                    if entry.hash == hash {
                        let existing_block = if entry.block_idx == new_block_idx {
                            &block
                        } else {
                            &self.blocks[entry.block_idx as usize]
                        };
                        if partition_keys_equal(
                            existing_block,
                            entry.row_idx as usize,
                            &block,
                            row,
                            partition_indices,
                        ) {
                            if !order_by.is_empty()
                                && order_keys_cmp(
                                    &block,
                                    row,
                                    existing_block,
                                    entry.row_idx as usize,
                                    order_by,
                                ) == Ordering::Less
                            {
                                if entry.block_idx != new_block_idx {
                                    let old_b = entry.block_idx as usize;
                                    self.live_counts[old_b] -= 1;
                                    if self.live_counts[old_b] == 0 {
                                        let freed = self.blocks[old_b].memory_size();
                                        self.buffered_bytes =
                                            self.buffered_bytes.saturating_sub(freed);
                                        self.blocks[old_b] = DataBlock::empty();
                                    }
                                    new_live += 1;
                                    new_block_entries.push(entry_idx as u32);
                                }
                                self.entries[entry_idx].block_idx = new_block_idx;
                                self.entries[entry_idx].row_idx = row as u32;
                            }
                            break;
                        }
                    }
                }
                slot = (slot + 1) & mask;
            }
        }

        if new_live == 0 {
            return Ok(());
        }

        debug_assert_eq!(new_block_entries.len(), new_live);

        if new_live * 2 <= rows {
            // More than half of the incoming block are dead losers: compact
            // immediately to release loser wide columns before storing.
            new_block_entries.sort_unstable_by_key(|&e| self.entries[e as usize].row_idx);
            let mut take_rows = Vec::with_capacity(new_live);
            for (new_row_idx, &entry_idx) in new_block_entries.iter().enumerate() {
                let entry = &mut self.entries[entry_idx as usize];
                take_rows.push(entry.row_idx);
                entry.row_idx = new_row_idx as u32;
            }
            let compacted = block.take(take_rows.as_slice())?;
            self.buffered_bytes += compacted.memory_size();
            self.blocks.push(compacted);
            self.live_counts.push(new_live);
        } else {
            self.buffered_bytes += block.memory_size();
            self.blocks.push(block);
            self.live_counts.push(new_live);
        }

        Ok(())
    }

    /// Compact stored blocks with >=25% dead rows to reclaim memory before
    /// considering spilling to disk.
    pub(super) fn compact_dead_blocks(&mut self) -> Result<bool> {
        let mut to_compact = vec![false; self.blocks.len()];
        let mut any = false;
        for (b, (block, &live)) in self.blocks.iter().zip(self.live_counts.iter()).enumerate() {
            let total = block.num_rows();
            if live > 0 && live * 4 < total * 3 {
                to_compact[b] = true;
                any = true;
            }
        }
        if !any {
            return Ok(false);
        }

        let mut per_block_entries: Vec<Vec<u32>> = self
            .live_counts
            .iter()
            .enumerate()
            .map(|(b, &live)| {
                if to_compact[b] {
                    Vec::with_capacity(live)
                } else {
                    Vec::new()
                }
            })
            .collect();

        for (entry_idx, entry) in self.entries.iter().enumerate() {
            let b = entry.block_idx as usize;
            if to_compact[b] {
                per_block_entries[b].push(entry_idx as u32);
            }
        }

        for (b, mut entry_indices) in per_block_entries.into_iter().enumerate() {
            if !to_compact[b] {
                continue;
            }
            check_interrupt()?;
            entry_indices.sort_unstable_by_key(|&e| self.entries[e as usize].row_idx);
            let mut take_rows = Vec::with_capacity(entry_indices.len());
            for (new_row_idx, &entry_idx) in entry_indices.iter().enumerate() {
                let entry = &mut self.entries[entry_idx as usize];
                take_rows.push(entry.row_idx);
                entry.row_idx = new_row_idx as u32;
            }
            let old_block = std::mem::replace(&mut self.blocks[b], DataBlock::empty());
            let old_bytes = old_block.memory_size();
            let compacted = old_block.take(take_rows.as_slice())?;
            drop(old_block);
            let new_bytes = compacted.memory_size();
            self.buffered_bytes = self.buffered_bytes.saturating_sub(old_bytes) + new_bytes;
            self.blocks[b] = compacted;
        }

        Ok(true)
    }

    /// Consume the hash table and return compacted winning `DataBlock`s (used
    /// when spilling a partition slot under memory pressure).
    pub(super) fn into_winner_blocks(self) -> Result<Vec<DataBlock>> {
        let mut emitter = self.into_emitter(usize::MAX, usize::MAX);
        let mut out = Vec::new();
        while let Some(block) = emitter.next_raw_block()? {
            out.push(block);
        }
        Ok(out)
    }

    /// Convert into a streaming emitter that yields winning blocks lazily while
    /// freeing the hash index up front.
    pub(super) fn into_emitter(self, min_rows: usize, min_bytes: usize) -> Top1BlockEmitter {
        let Self {
            blocks,
            live_counts,
            entries,
            buckets,
            ..
        } = self;
        drop(buckets);

        let mut per_block_rows: Vec<Vec<u32>> =
            live_counts.into_iter().map(Vec::with_capacity).collect();
        for entry in entries {
            per_block_rows[entry.block_idx as usize].push(entry.row_idx);
        }

        Top1BlockEmitter {
            blocks,
            per_block_rows,
            next_block: 0,
            min_rows,
            min_bytes,
            concat_stream: None,
        }
    }
}

pub(super) struct Top1BlockEmitter {
    blocks: Vec<DataBlock>,
    per_block_rows: Vec<Vec<u32>>,
    next_block: usize,
    min_rows: usize,
    min_bytes: usize,
    concat_stream: Option<BlockConcatStream>,
}

impl Top1BlockEmitter {
    fn next_raw_block(&mut self) -> Result<Option<DataBlock>> {
        while self.next_block < self.blocks.len() {
            check_interrupt()?;
            let b = self.next_block;
            self.next_block += 1;

            let block = std::mem::replace(&mut self.blocks[b], DataBlock::empty());
            let mut rows = std::mem::take(&mut self.per_block_rows[b]);
            if rows.is_empty() || block.is_empty() {
                continue;
            }
            if rows.len() == block.num_rows() {
                return Ok(Some(block));
            }
            rows.sort_unstable();
            return Ok(Some(block.take(rows.as_slice())?));
        }
        Ok(None)
    }

    pub(super) fn next_block(&mut self) -> Result<Option<DataBlock>> {
        while let Some(block) = self.next_raw_block()? {
            let rows = block.num_rows();
            let bytes = block.estimate_block_size(block.num_columns());
            if rows >= self.min_rows || bytes >= self.min_bytes {
                return Ok(Some(block));
            }
            let stream = self
                .concat_stream
                .get_or_insert_with(|| BlockConcatStream::create(self.min_rows, self.min_bytes));
            if let Some(batched) = stream.push(block) {
                return Ok(Some(batched));
            }
        }
        Ok(self
            .concat_stream
            .as_mut()
            .and_then(BlockConcatStream::finish))
    }
}

enum Top1Slot {
    Hash(Top1HashTable),
    Spilled,
    Emitted,
}

enum ActiveOutput {
    Hash(Top1BlockEmitter),
    Spilled(SortedBlockIterator),
}

#[derive(Debug, Clone, Copy)]
enum Step {
    Collect,
    Output,
}

/// Streaming Hash Top-1 collector for `ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...) = 1`.
///
/// Replaces full buffering + per-block sort + k-way merge sort with an O(N)
/// streaming hash table per owned partition, falling back transparently to
/// `WindowPartitionBuffer` + `SortStrategy` only if memory pressure remains
/// high after reclaiming dead duplicate rows.
pub struct TransformWindowPartitionTop1Collect<S: DataProcessorStrategy> {
    ctx: Arc<QueryContext>,
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    output_data_blocks: VecDeque<DataBlock>,

    partition_indices: Vec<usize>,
    order_by: Vec<SortColumnDescription>,
    index_map: Vec<usize>,
    slots: Vec<Top1Slot>,
    next_slot_to_emit: usize,

    // Lazy spill fallback state (only created if memory pressure forces a spill).
    prefix: String,
    writer_pool_bytes: usize,
    sort_block_size: usize,
    max_block_size: usize,
    memory_settings: MemorySettings,
    min_spill_bytes: usize,
    spill_buffer: Option<WindowPartitionBuffer>,
    strategy: S,

    current: Option<ActiveOutput>,
    step: Step,
}

impl<S: DataProcessorStrategy> TransformWindowPartitionTop1Collect<S> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        ctx: Arc<QueryContext>,
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        settings: &Settings,
        processor_id: usize,
        num_processors: usize,
        num_partitions: usize,
        partition_indices: Vec<usize>,
        order_by: Vec<SortColumnDescription>,
        memory_settings: MemorySettings,
        strategy: S,
    ) -> Result<Self> {
        let owned_partitions: Vec<usize> = (0..num_partitions)
            .filter(|&partition| partition % num_processors == processor_id)
            .collect();

        let mut index_map = vec![0; num_partitions];
        for (slot_idx, partition) in owned_partitions.iter().enumerate() {
            index_map[*partition] = slot_idx;
        }

        let slots = (0..owned_partitions.len())
            .map(|_| Top1Slot::Hash(Top1HashTable::new()))
            .collect();

        let prefix = ctx.query_id_spill_prefix();
        let writer_pool_bytes = settings
            .get_spill_writer_memory_pool_size_mb()?
            .saturating_mul(1024 * 1024);
        let sort_block_size = settings.get_window_partition_sort_block_size()? as usize;
        let max_block_size = settings.get_max_block_size()? as usize;
        let order_by = filter_non_partition_order_by(&partition_indices, &order_by);

        Ok(Self {
            ctx,
            input,
            output,
            output_data_blocks: VecDeque::new(),
            partition_indices,
            order_by,
            index_map,
            slots,
            next_slot_to_emit: 0,
            prefix,
            writer_pool_bytes,
            sort_block_size,
            max_block_size,
            memory_settings,
            min_spill_bytes: DEFAULT_MIN_SPILL_BYTES,
            spill_buffer: None,
            strategy,
            current: None,
            step: Step::Collect,
        })
    }

    fn ensure_spill_buffer(&mut self) -> Result<&mut WindowPartitionBuffer> {
        if self.spill_buffer.is_none() {
            self.spill_buffer = Some(WindowPartitionBuffer::new(
                self.ctx.clone(),
                self.prefix.clone(),
                self.writer_pool_bytes,
                self.slots.len(),
                self.sort_block_size,
                self.memory_settings.clone(),
            )?);
        }
        Ok(self.spill_buffer.as_mut().unwrap())
    }

    fn collect_data_block(&mut self, data_block: DataBlock) -> Result<()> {
        if let Some(meta) = data_block
            .get_owned_meta()
            .and_then(WindowPartitionMeta::downcast_from)
        {
            let mut hashes_iter = meta.partitioned_hashes.map(Vec::into_iter);
            for (partition_id, block) in meta.partitioned_data {
                let hashes = hashes_iter.as_mut().and_then(Iterator::next);
                if block.is_empty() {
                    continue;
                }
                let slot_idx = self.index_map[partition_id];
                match &mut self.slots[slot_idx] {
                    Top1Slot::Hash(table) => {
                        table.add_block(block, hashes, &self.partition_indices, &self.order_by)?;
                    }
                    Top1Slot::Spilled => {
                        let buffer = self.ensure_spill_buffer()?;
                        buffer.add_data_block(slot_idx, block);
                    }
                    Top1Slot::Emitted => unreachable!("received block after output started"),
                }
            }
        }
        Ok(())
    }

    fn maybe_reclaim_or_spill(&mut self) -> Result<()> {
        if let Some(buffer) = self.spill_buffer.as_mut()
            && buffer.need_spill()
        {
            buffer.spill(&self.strategy)?;
            return Ok(());
        }

        if !self.memory_settings.check_spill() {
            return Ok(());
        }

        // Relieve pressure one partition slot at a time (mirroring
        // `WindowPartitionBuffer::spill`) so all lanes do not copy or spill
        // every partition simultaneously and spike memory.
        let largest = self
            .slots
            .iter()
            .enumerate()
            .filter_map(|(idx, slot)| match slot {
                Top1Slot::Hash(table) if table.buffered_bytes() >= self.min_spill_bytes => {
                    Some((idx, table.buffered_bytes()))
                }
                _ => None,
            })
            .max_by_key(|&(_, bytes)| bytes);

        let Some((slot_idx, _)) = largest else {
            return Ok(());
        };

        // Reclaim dead rows in this single slot block-by-block before spilling.
        if let Top1Slot::Hash(table) = &mut self.slots[slot_idx]
            && table.compact_dead_blocks()?
        {
            return Ok(());
        }

        let Top1Slot::Hash(table) = std::mem::replace(&mut self.slots[slot_idx], Top1Slot::Spilled)
        else {
            unreachable!();
        };
        let winner_blocks = table.into_winner_blocks()?;
        if self.spill_buffer.is_none() {
            self.spill_buffer = Some(WindowPartitionBuffer::new(
                self.ctx.clone(),
                self.prefix.clone(),
                self.writer_pool_bytes,
                self.slots.len(),
                self.sort_block_size,
                self.memory_settings.clone(),
            )?);
        }
        self.spill_buffer.as_mut().unwrap().spill_partition_blocks(
            slot_idx,
            winner_blocks,
            &self.strategy,
        )?;

        Ok(())
    }

    fn open_next_slot(&mut self) -> Result<Option<ActiveOutput>> {
        let min_rows = MIN_OUTPUT_BATCH_ROWS.min(self.max_block_size.max(1));
        while self.next_slot_to_emit < self.slots.len() {
            check_interrupt()?;
            let slot_idx = self.next_slot_to_emit;
            self.next_slot_to_emit += 1;

            match std::mem::replace(&mut self.slots[slot_idx], Top1Slot::Emitted) {
                Top1Slot::Hash(table) => {
                    if !table.is_empty() {
                        return Ok(Some(ActiveOutput::Hash(
                            table.into_emitter(min_rows, MIN_OUTPUT_BATCH_BYTES),
                        )));
                    }
                }
                Top1Slot::Spilled => {
                    if let Some(buffer) = self.spill_buffer.as_mut()
                        && let Some(iter) = buffer.restore_partition(slot_idx, &self.strategy)?
                    {
                        return Ok(Some(ActiveOutput::Spilled(iter)));
                    }
                }
                Top1Slot::Emitted => {}
            }
        }
        Ok(None)
    }
}

impl<S: DataProcessorStrategy> Processor for TransformWindowPartitionTop1Collect<S> {
    fn name(&self) -> String {
        "TransformWindowPartitionTop1Collect".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.input.finish();
            return Ok(Event::Finished);
        }

        match self.step {
            Step::Collect => {
                if self.input.has_data() {
                    return Ok(Event::Sync);
                }

                if self.input.is_finished() {
                    self.step = Step::Output;
                    return Ok(Event::Sync);
                }

                self.input.set_need_data();
                Ok(Event::NeedData)
            }
            Step::Output => {
                if self
                    .spill_buffer
                    .as_mut()
                    .is_some_and(WindowPartitionBuffer::need_spill)
                {
                    return Ok(Event::Sync);
                }

                if !self.output.can_push() {
                    return Ok(Event::NeedConsume);
                }

                if let Some(block) = self.output_data_blocks.pop_front() {
                    self.output.push_data(Ok(block));
                    return Ok(Event::NeedConsume);
                }

                if self.current.is_none() && self.next_slot_to_emit >= self.slots.len() {
                    self.output.finish();
                    return Ok(Event::Finished);
                }

                Ok(Event::Sync)
            }
        }
    }

    fn process(&mut self) -> Result<()> {
        match self.step {
            Step::Collect => {
                let data_block = self.input.pull_data().unwrap()?;
                self.collect_data_block(data_block)?;
                self.maybe_reclaim_or_spill()?;
                Ok(())
            }
            Step::Output => {
                if self
                    .spill_buffer
                    .as_mut()
                    .is_some_and(WindowPartitionBuffer::need_spill)
                {
                    self.spill_buffer.as_mut().unwrap().spill(&self.strategy)?;
                    return Ok(());
                }

                if let Some(current) = self.current.as_mut() {
                    let next = match current {
                        ActiveOutput::Hash(emitter) => emitter.next_block()?,
                        ActiveOutput::Spilled(iter) => iter.next().transpose()?,
                    };
                    match next {
                        Some(block) => self.output_data_blocks.push_back(block),
                        None => self.current = None,
                    }
                    return Ok(());
                }

                self.current = self.open_next_slot()?;
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::FromData;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::StringType;
    use databend_common_pipeline::basic::Exchange;
    use databend_common_pipeline::core::port::connect;
    use databend_common_pipeline_transforms::AccumulatingTransform;
    use databend_common_pipeline_transforms::window::FrameBound;
    use databend_common_pipeline_transforms::window::TransformWindow;
    use databend_common_pipeline_transforms::window::WindowFunctionInfo;
    use databend_common_pipeline_transforms::window::WindowSortDesc;

    use super::*;
    use crate::physical_plans::WindowPartitionTopNFunc;
    use crate::pipelines::processors::transforms::SortStrategy;
    use crate::pipelines::processors::transforms::TransformWindowPartitionBatch;
    use crate::pipelines::processors::transforms::TransformWindowPartitionCollect;
    use crate::pipelines::processors::transforms::WindowPartitionExchange;
    use crate::sessions::TableContextSettings;
    use crate::test_kits::TestFixture;

    fn extract_sorted_rows(blocks: &[DataBlock], cols: &[usize]) -> Vec<Vec<String>> {
        let mut rows = Vec::new();
        for block in blocks {
            for r in 0..block.num_rows() {
                let row = cols
                    .iter()
                    .map(|&c| format!("{:?}", block.get_by_offset(c).index(r)))
                    .collect();
                rows.push(row);
            }
        }
        rows.sort();
        rows
    }

    fn drain_processor(
        proc: &mut dyn Processor,
        inputs: Vec<DataBlock>,
        in_port: &Arc<InputPort>,
        out_port: &Arc<OutputPort>,
    ) -> Result<Vec<DataBlock>> {
        let upstream_out = OutputPort::create();
        let downstream_in = InputPort::create();
        unsafe {
            connect(in_port, &upstream_out);
            connect(&downstream_in, out_port);
        }
        downstream_in.set_need_data();

        let mut input_iter = inputs.into_iter();
        let mut outputs = Vec::new();
        let mut input_closed = false;

        loop {
            match proc.event()? {
                Event::NeedData => {
                    if let Some(block) = input_iter.next() {
                        upstream_out.push_data(Ok(block));
                    } else if !input_closed {
                        upstream_out.finish();
                        input_closed = true;
                    }
                }
                Event::NeedConsume => {
                    if downstream_in.has_data() {
                        outputs.push(downstream_in.pull_data().unwrap()?);
                        downstream_in.set_need_data();
                    }
                }
                Event::Sync => {
                    proc.process()?;
                }
                Event::Finished => {
                    while downstream_in.has_data() {
                        outputs.push(downstream_in.pull_data().unwrap()?);
                    }
                    break;
                }
                Event::Async => unreachable!("top1 collect is synchronous"),
            }
        }
        Ok(outputs)
    }

    #[test]
    fn test_top1_hash_table_multi_block_dedup_and_reclamation() -> Result<()> {
        let mut table = Top1HashTable::new();
        let order_by = vec![SortColumnDescription {
            offset: 1,
            asc: false,
            nulls_first: false,
        }];

        // Block 0: keys a(10), b(20), c(30) with wide payload.
        let b0 = DataBlock::new_from_columns(vec![
            StringType::from_data(vec!["a", "b", "c"]),
            Int64Type::from_data(vec![10, 20, 30]),
            StringType::from_data(vec!["A".repeat(4096), "B".repeat(4096), "C".repeat(4096)]),
        ]);
        table.add_block(b0, None, &[0], &order_by)?;
        assert_eq!(table.blocks.len(), 1);
        assert_eq!(table.live_counts, vec![3]);

        // Block 1: overwrites ALL 3 keys with higher order_by values -> block 0 freed immediately!
        let b1 = DataBlock::new_from_columns(vec![
            StringType::from_data(vec!["a", "b", "c"]),
            Int64Type::from_data(vec![100, 200, 300]),
            StringType::from_data(vec![
                "A2".repeat(2048),
                "B2".repeat(2048),
                "C2".repeat(2048),
            ]),
        ]);
        table.add_block(b1, None, &[0], &order_by)?;
        assert!(
            table.blocks[0].is_empty(),
            "fully dead block 0 must be freed immediately"
        );
        assert_eq!(table.live_counts[0], 0);
        assert_eq!(table.live_counts[1], 3);

        // Block 2: all losers -> dropped immediately without pushing to `blocks`.
        let b2 = DataBlock::new_from_columns(vec![
            StringType::from_data(vec!["a", "b"]),
            Int64Type::from_data(vec![5, 10]),
            StringType::from_data(vec!["X".repeat(4096), "Y".repeat(4096)]),
        ]);
        table.add_block(b2, None, &[0], &order_by)?;
        assert_eq!(table.blocks.len(), 2);

        // Block 3: 1 winner out of 4 rows (<=50% live) -> compacted immediately to 1 row.
        let b3 = DataBlock::new_from_columns(vec![
            StringType::from_data(vec!["a", "b", "c", "d"]),
            Int64Type::from_data(vec![1, 2, 3, 999]),
            StringType::from_data(vec![
                "x".repeat(2048),
                "y".repeat(2048),
                "z".repeat(2048),
                "D_WIN".to_string(),
            ]),
        ]);
        table.add_block(b3, None, &[0], &order_by)?;
        assert_eq!(table.blocks.len(), 3);
        assert_eq!(table.blocks[2].num_rows(), 1);

        // Overwrite 1 of 3 rows in block 1 so it has 33% dead rows, then compact_dead_blocks().
        let b4 = DataBlock::new_from_columns(vec![
            StringType::from_data(vec!["a", "e"]),
            Int64Type::from_data(vec![500, 1]),
            StringType::from_data(vec!["A3".to_string(), "E1".to_string()]),
        ]);
        table.add_block(b4, None, &[0], &order_by)?;
        assert_eq!(table.live_counts[1], 2);
        assert!(table.compact_dead_blocks()?);
        assert_eq!(table.blocks[1].num_rows(), 2);

        let winners = table.into_winner_blocks()?;
        let rows = extract_sorted_rows(&winners, &[0, 1]);
        assert_eq!(rows, vec![
            vec!["Some(\"a\")", "Some(500_i64)"],
            vec!["Some(\"b\")", "Some(200_i64)"],
            vec!["Some(\"c\")", "Some(300_i64)"],
            vec!["Some(\"d\")", "Some(999_i64)"],
            vec!["Some(\"e\")", "Some(1_i64)"],
        ]);
        Ok(())
    }

    #[test]
    fn test_top1_hash_table_empty_and_single_row_and_null_keys() -> Result<()> {
        let mut table = Top1HashTable::new();
        let order_by = vec![
            SortColumnDescription {
                offset: 1,
                asc: true,
                nulls_first: true,
            },
            SortColumnDescription {
                offset: 2,
                asc: false,
                nulls_first: false,
            },
        ];

        table.add_block(DataBlock::empty(), None, &[0], &order_by)?;
        assert!(table.is_empty());

        let b1 = DataBlock::new_from_columns(vec![
            StringType::from_opt_data(vec![None::<&str>]),
            Int32Type::from_opt_data(vec![Some(5)]),
            Int32Type::from_data(vec![1]),
        ]);
        let b2 = DataBlock::new_from_columns(vec![
            StringType::from_opt_data(vec![None, Some("k")]),
            Int32Type::from_opt_data(vec![None, Some(10)]),
            Int32Type::from_data(vec![2, 1]),
        ]);
        let b3 = DataBlock::new_from_columns(vec![
            StringType::from_opt_data(vec![Some("k")]),
            Int32Type::from_opt_data(vec![Some(10)]),
            Int32Type::from_data(vec![9]),
        ]);

        table.add_block(b1, None, &[0], &order_by)?;
        table.add_block(b2, None, &[0], &order_by)?;
        table.add_block(b3, None, &[0], &order_by)?;

        let out = table.into_winner_blocks()?;
        let rows = extract_sorted_rows(&out, &[0, 1, 2]);
        assert_eq!(rows, vec![
            vec!["Some(\"k\")", "Some(10_i32)", "Some(9_i32)"],
            vec!["Some(NULL)", "Some(NULL)", "Some(2_i32)"],
        ]);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_top1_collect_equivalence_and_spill_fallback() -> Result<()> {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        let settings = ctx.get_settings();
        settings.set_setting("max_block_size".to_string(), "128".to_string())?;

        // Multi-block input with 200 distinct partition keys (including NULLs),
        // 5 versions per key across 10 blocks, and wide string payloads.
        let mut blocks = Vec::new();
        for batch in 0..10i64 {
            let mut keys = Vec::new();
            let mut order1 = Vec::new();
            let mut order2 = Vec::new();
            let mut payload = Vec::new();
            for i in 0..100i64 {
                let key_id = (batch * 37 + i * 13) % 200;
                if key_id == 0 {
                    keys.push(None);
                } else {
                    keys.push(Some(format!("item-{key_id:04}")));
                }
                let tx = if (batch + i) % 17 == 0 {
                    None
                } else {
                    Some((batch * 1000 + i * 7) % 500)
                };
                order1.push(tx);
                order2.push(batch * 100 + i);
                payload.push(format!("payload-{batch}-{i}-{}", "x".repeat(128)));
            }
            blocks.push(DataBlock::new_from_columns(vec![
                StringType::from_opt_data(keys),
                Int64Type::from_opt_data(order1),
                Int64Type::from_data(order2),
                StringType::from_data(payload),
            ]));
        }

        let schema = Arc::new(blocks[0].infer_schema());
        let sort_desc = vec![
            SortColumnDescription {
                offset: 0,
                asc: true,
                nulls_first: false,
            },
            SortColumnDescription {
                offset: 1,
                asc: false,
                nulls_first: false,
            },
            SortColumnDescription {
                offset: 2,
                asc: false,
                nulls_first: false,
            },
        ];

        // 1. Reference: legacy TransformWindowPartitionCollect<SortStrategy> + take first row per key.
        let exchange_ref = WindowPartitionExchange::create(vec![0], 4);
        let mut ref_inputs = Vec::new();
        for b in &blocks {
            ref_inputs.extend(exchange_ref.partition(b.clone(), 1)?);
        }
        let in_port = InputPort::create();
        let out_port = OutputPort::create();
        let mut ref_proc = TransformWindowPartitionCollect::new(
            ctx.clone(),
            in_port.clone(),
            out_port.clone(),
            &settings,
            0,
            1,
            4,
            MemorySettings::builder().with_workload_group(false).build(),
            SortStrategy::try_create(&settings, sort_desc.clone(), schema.clone())?,
        )?;
        let ref_sorted_blocks = drain_processor(&mut ref_proc, ref_inputs, &in_port, &out_port)?;
        // Deduplicate reference sorted output by keeping first row of each contiguous partition.
        let ref_concat = DataBlock::concat(&ref_sorted_blocks)?;
        let mut ref_keep = Vec::new();
        for r in 0..ref_concat.num_rows() {
            if r == 0 || !partition_keys_equal(&ref_concat, r - 1, &ref_concat, r, &[0]) {
                ref_keep.push(r as u32);
            }
        }
        let ref_top1 = ref_concat.take(ref_keep.as_slice())?;
        let expected = extract_sorted_rows(&[ref_top1], &[0, 1, 2, 3]);

        // 2. Hash Top-1 in-memory path (1-partition passthrough AND 4-partition with hashes).
        for num_parts in [1usize, 4usize] {
            let mut batch_tx = TransformWindowPartitionBatch::create(num_parts).with_top_n(
                vec![0],
                sort_desc.clone(),
                1,
                WindowPartitionTopNFunc::RowNumber,
            );
            let exchange = WindowPartitionExchange::create_with_hashes(vec![0], num_parts);
            let mut top1_inputs = Vec::new();
            for b in &blocks {
                for out_b in batch_tx.transform(b.clone())? {
                    top1_inputs.extend(exchange.partition(out_b, 1)?);
                }
            }
            for out_b in batch_tx.on_finish(true)? {
                top1_inputs.extend(exchange.partition(out_b, 1)?);
            }

            let in_p = InputPort::create();
            let out_p = OutputPort::create();
            let mut proc = TransformWindowPartitionTop1Collect::new(
                ctx.clone(),
                in_p.clone(),
                out_p.clone(),
                &settings,
                0,
                1,
                num_parts,
                vec![0],
                sort_desc.clone(),
                MemorySettings::builder().with_workload_group(false).build(),
                SortStrategy::try_create(&settings, sort_desc.clone(), schema.clone())?,
            )?;
            let out_blocks = drain_processor(&mut proc, top1_inputs, &in_p, &out_p)?;
            assert_eq!(
                extract_sorted_rows(&out_blocks, &[0, 1, 2, 3]),
                expected,
                "in-memory mismatch for num_parts={num_parts}"
            );
        }

        // 2b. Multi-processor (4 parallel processors, 4 partitions -> 1 partition per processor).
        {
            let num_procs = 4usize;
            let exchange = WindowPartitionExchange::create_with_hashes(vec![0], num_procs);
            let mut per_proc_inputs: Vec<Vec<DataBlock>> = vec![vec![]; num_procs];
            for b in &blocks {
                let parts = exchange.partition(b.clone(), num_procs)?;
                for (pid, part_block) in parts.into_iter().enumerate() {
                    per_proc_inputs[pid].push(part_block);
                }
            }
            let mut all_parallel_out = Vec::new();
            for (pid, proc_inputs) in per_proc_inputs.into_iter().enumerate() {
                let in_p = InputPort::create();
                let out_p = OutputPort::create();
                let mut proc = TransformWindowPartitionTop1Collect::new(
                    ctx.clone(),
                    in_p.clone(),
                    out_p.clone(),
                    &settings,
                    pid,
                    num_procs,
                    num_procs,
                    vec![0],
                    sort_desc.clone(),
                    MemorySettings::builder().with_workload_group(false).build(),
                    SortStrategy::try_create(&settings, sort_desc.clone(), schema.clone())?,
                )?;
                let lane_blocks = drain_processor(&mut proc, proc_inputs, &in_p, &out_p)?;
                // Verify TransformWindow assigns row_number == 1 to EVERY row on this lane.
                let win_in = InputPort::create();
                let win_out = OutputPort::create();
                let mut win_proc = TransformWindow::try_create_rows(
                    win_in.clone(),
                    win_out.clone(),
                    WindowFunctionInfo::RowNumber,
                    vec![0],
                    vec![
                        WindowSortDesc {
                            offset: 1,
                            asc: false,
                            nulls_first: false,
                            is_nullable: true,
                        },
                        WindowSortDesc {
                            offset: 2,
                            asc: false,
                            nulls_first: false,
                            is_nullable: false,
                        },
                    ],
                    (FrameBound::Preceding(None), FrameBound::CurrentRow),
                    ctx.get_function_context()?,
                )?;
                let win_blocks = drain_processor(&mut win_proc, lane_blocks, &win_in, &win_out)?;
                for wb in &win_blocks {
                    let rn_col = wb.get_by_offset(4).to_column();
                    let rn_vals = rn_col.as_number().unwrap().as_u_int64().unwrap();
                    assert!(
                        rn_vals.iter().all(|&rn| rn == 1),
                        "expected every row from Top1Collect to have rn == 1"
                    );
                }
                all_parallel_out.extend(win_blocks);
            }
            assert_eq!(
                extract_sorted_rows(&all_parallel_out, &[0, 1, 2, 3]),
                expected,
                "4-processor parallel hash top-1 mismatch"
            );
        }

        // 3. Spill fallback path: force spill pressure on every check.
        let exchange_spill = WindowPartitionExchange::create_with_hashes(vec![0], 4);
        let mut spill_inputs = Vec::new();
        for b in &blocks {
            spill_inputs.extend(exchange_spill.partition(b.clone(), 1)?);
        }
        let in_p = InputPort::create();
        let out_p = OutputPort::create();
        let mut spill_proc = TransformWindowPartitionTop1Collect::new(
            ctx.clone(),
            in_p.clone(),
            out_p.clone(),
            &settings,
            0,
            1,
            4,
            vec![0],
            sort_desc.clone(),
            MemorySettings::builder()
                .with_workload_group(false)
                .with_max_memory_usage(0)
                .with_spill_unit_size(16 * 1024)
                .build(),
            SortStrategy::try_create(&settings, sort_desc.clone(), schema.clone())?,
        )?;
        spill_proc.min_spill_bytes = 1;
        let spilled_out = drain_processor(&mut spill_proc, spill_inputs, &in_p, &out_p)?;
        assert!(
            spill_proc
                .slots
                .iter()
                .all(|s| matches!(s, Top1Slot::Emitted))
        );
        // Spilled output is sorted per partition and may contain multiple rows per partition
        // (resolved by downstream TransformWindow + Filter(rn=1)). Verify exact equivalence
        // after running through TransformWindow(RowNumber) and filtering rn == 1.
        let func_ctx = ctx.get_function_context()?;
        let win_in = InputPort::create();
        let win_out = OutputPort::create();
        let mut win_proc = TransformWindow::try_create_rows(
            win_in.clone(),
            win_out.clone(),
            WindowFunctionInfo::RowNumber,
            vec![0],
            vec![
                WindowSortDesc {
                    offset: 1,
                    asc: false,
                    nulls_first: false,
                    is_nullable: true,
                },
                WindowSortDesc {
                    offset: 2,
                    asc: false,
                    nulls_first: false,
                    is_nullable: false,
                },
            ],
            (FrameBound::Preceding(None), FrameBound::CurrentRow),
            func_ctx,
        )?;
        let win_blocks = drain_processor(&mut win_proc, spilled_out, &win_in, &win_out)?;
        let mut spilled_top1 = Vec::new();
        for wb in win_blocks {
            let rn_col = wb.get_by_offset(4).to_column();
            let rn_vals = rn_col.as_number().unwrap().as_u_int64().unwrap();
            let keep: Vec<u32> = rn_vals
                .iter()
                .enumerate()
                .filter_map(|(i, &rn)| (rn == 1).then_some(i as u32))
                .collect();
            if !keep.is_empty() {
                spilled_top1.push(wb.take(keep.as_slice())?);
            }
        }
        assert_eq!(
            extract_sorted_rows(&spilled_top1, &[0, 1, 2, 3]),
            expected,
            "spill fallback mismatch"
        );

        Ok(())
    }
}
