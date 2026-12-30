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
use std::array::from_fn;
use std::collections::VecDeque;
use std::sync::Arc;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::Scalar;
use databend_common_expression::sampler::FixedSizeSampler;
use databend_common_expression::types::UInt64Type;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline_transforms::MemorySettings;
use databend_common_spill::SpilledBlock;
use databend_common_spill::Spiller;
use databend_storages_common_table_meta::table::HILBERT_CLUSTER_DIMENSIONS;
use rand::SeedableRng;
use rand::rngs::SmallRng;

use super::exchange::HilbertRangeExchange;
use super::exchange::HilbertSample;
use super::exchange::mix64;

enum HilbertWorkerPhase {
    Sampling(FixedSizeSampler<HilbertSample, SmallRng>),
    WaitSketches,
    Resample {
        cursor: usize,
        sampler: FixedSizeSampler<HilbertSample, SmallRng>,
    },
    WaitPlan,
    Replay {
        next_salt_row: Option<u64>,
        output_data: Option<DataBlock>,
    },
}

impl HilbertWorkerPhase {
    fn take_sampler(&mut self, next: Self) -> Result<FixedSizeSampler<HilbertSample, SmallRng>> {
        let previous = std::mem::replace(self, next);
        match previous {
            Self::Sampling(sampler) | Self::Resample { sampler, .. } => Ok(sampler),
            previous => {
                *self = previous;
                Err(ErrorCode::Internal(
                    "Hilbert processor tried to take a sampler outside a sampling phase",
                ))
            }
        }
    }
}

/// One buffered input chunk, either resident in memory or spilled to storage.
enum PendingChunk {
    Memory(DataBlock),
    Spilled(SpilledBlock),
}

/// Maintains the original block order across in-memory and spilled chunks.
///
/// Chunks are spilled oldest-first when the standard query/global/workload memory policy requests
/// spilling and enough resident input has accumulated to form one spill unit. Each batch merges
/// consecutive leading memory chunks until their uncompressed size reaches that unit; a single
/// input block may exceed the target.
struct SequentialSpillBuffer {
    spiller: Spiller,
    memory_settings: MemorySettings,
    chunks: VecDeque<PendingChunk>,
    memory_bytes: usize,
}

impl SequentialSpillBuffer {
    fn new(spiller: Spiller, memory_settings: MemorySettings) -> Self {
        Self {
            spiller,
            memory_settings,
            chunks: VecDeque::new(),
            memory_bytes: 0,
        }
    }

    fn push(&mut self, block: DataBlock) {
        self.memory_bytes += block.memory_size();
        self.chunks.push_back(PendingChunk::Memory(block));
    }

    /// Gather consecutive resident chunks into one spill batch. Chunks spill oldest-first, and
    /// every spilled chunk is recorded at the position its memory chunks occupied, so the chunk
    /// sequence always reflects the original input order.
    fn take_spill_batch(&mut self) -> Option<(usize, Vec<DataBlock>)> {
        let spill_unit_size = self.memory_settings.spill_unit_size.max(1);
        if self.memory_bytes < spill_unit_size || !self.memory_settings.check_spill() {
            return None;
        }
        let start = self
            .chunks
            .iter()
            .position(|chunk| matches!(chunk, PendingChunk::Memory(_)))?;
        let mut batch = Vec::new();
        let mut bytes = 0usize;
        while self
            .chunks
            .get(start)
            .is_some_and(|chunk| matches!(chunk, PendingChunk::Memory(_)))
        {
            let Some(PendingChunk::Memory(block)) = self.chunks.remove(start) else {
                break;
            };
            bytes += block.memory_size();
            batch.push(block);
            if bytes >= spill_unit_size {
                break;
            }
        }
        Some((start, batch))
    }

    /// Remove the next chunk for replay. Resident bytes stop counting as buffered input once
    /// ownership moves to the downstream output slot.
    fn pop_replay_chunk(&mut self) -> Option<PendingChunk> {
        let chunk = self.chunks.pop_front()?;
        if let PendingChunk::Memory(block) = &chunk {
            self.memory_bytes = self.memory_bytes.saturating_sub(block.memory_size());
        }
        Some(chunk)
    }

    /// Merges a batch into one block, so that it is read back in one step instead of one request
    /// per small block.
    fn write(&self, blocks: Vec<DataBlock>) -> Result<SpilledBlock> {
        let block = DataBlock::concat(&blocks)?;
        drop(blocks);
        let spilled = self.spiller.write([Ok(block)])?.pop();
        spilled.ok_or_else(|| ErrorCode::Internal("Spilled an empty Hilbert batch"))
    }

    fn read(&self, spilled: SpilledBlock) -> Result<DataBlock> {
        let block = self.spiller.read(vec![spilled])?.read()?;
        block.ok_or_else(|| ErrorCode::Internal("Restored an empty Hilbert batch"))
    }
}

/// A spill/restore to run next.
enum PendingIo {
    Spill(usize, Vec<DataBlock>),
    Restore(SpilledBlock),
}

/// Samples one input stream, waits for all streams, then replays its buffered blocks.
/// Buffered blocks follow the standard memory-pressure spill policy; sampling is value-based so
/// spilling never changes the resulting sketch, and replay always follows the original input
/// order so routing salts stay deterministic.
pub struct TransformHilbertCluster {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    exchange: Arc<HilbertRangeExchange>,
    worker_id: usize,
    buffer: SequentialSpillBuffer,
    io: Option<PendingIo>,
    phase: HilbertWorkerPhase,
}

impl TransformHilbertCluster {
    pub fn create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        exchange: Arc<HilbertRangeExchange>,
        worker_id: usize,
        spiller: Spiller,
        memory_settings: MemorySettings,
    ) -> Box<dyn Processor> {
        Box::new(Self {
            input,
            output,
            buffer: SequentialSpillBuffer::new(spiller, memory_settings),
            io: None,
            phase: HilbertWorkerPhase::Sampling(FixedSizeSampler::new(
                exchange.local_sample_size(),
                SmallRng::seed_from_u64(mix64(worker_id as u64)),
            )),
            worker_id,
            exchange,
        })
    }
}

/// Attach deterministic routing salt when the plan contains hot keys.
fn prepare_replay_block(
    mut block: DataBlock,
    worker_id: usize,
    next_salt_row: &mut Option<u64>,
) -> DataBlock {
    if let Some(next_row) = next_salt_row {
        let worker = (worker_id as u64) << 48;
        block.add_column(UInt64Type::from_data(
            (0..block.num_rows()).map(|row| mix64(worker ^ (*next_row + row as u64))),
        ));
        *next_row += block.num_rows() as u64;
    }
    block
}

fn sample_block(
    sampler: &mut FixedSizeSampler<HilbertSample, SmallRng>,
    dimension_offsets: [usize; HILBERT_CLUSTER_DIMENSIONS],
    block: &DataBlock,
) -> Result<()> {
    let dimensions = dimension_offsets.map(|offset| {
        block.columns().get(offset).ok_or_else(|| {
            ErrorCode::Internal(format!(
                "Hilbert dimension offset {offset} is outside the input block"
            ))
        })
    });
    let [x, y] = dimensions;
    let dimensions = [x?, y?];
    if dimensions
        .iter()
        .any(|dimension| dimension.len() != block.num_rows())
    {
        return Err(ErrorCode::Internal(
            "Hilbert dimension column length does not match the input block",
        ));
    }
    if sampler.rows_seen().checked_add(block.num_rows()).is_none() {
        return Err(ErrorCode::Internal("Hilbert sampled row count overflowed"));
    }

    let mut missing_row = false;
    sampler.add_block(block.num_rows(), |row| {
        from_fn(|dimension| match dimensions[dimension].index(row) {
            Some(value) => value.to_owned(),
            None => {
                missing_row = true;
                Scalar::Null
            }
        })
    });
    if missing_row {
        return Err(ErrorCode::Internal(
            "Hilbert sample row exceeded the input column length",
        ));
    }
    Ok(())
}

#[async_trait::async_trait]
impl Processor for TransformHilbertCluster {
    fn name(&self) -> String {
        "TransformHilbertCluster".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.exchange.cancel_before_plan();
            self.input.finish();
            return Ok(Event::Finished);
        }
        // A peer can fail between any two local events, including after this worker completed I/O
        // or prepared replay output. Observe the shared terminal state before exposing more data.
        self.exchange.check_error()?;
        if !self.output.can_push() {
            self.input.set_not_need_data();
            return Ok(Event::NeedConsume);
        }
        // Run the pending spill/restore before advancing the phase.
        if self.io.is_some() {
            self.input.set_not_need_data();
            return Ok(Event::Sync);
        }
        match &mut self.phase {
            HilbertWorkerPhase::Sampling(sampler) => {
                // Finish reducing an oversized resident buffer before accepting more input.
                if let Some((index, blocks)) = self.buffer.take_spill_batch() {
                    self.io = Some(PendingIo::Spill(index, blocks));
                    return Ok(Event::Sync);
                }
                if self.input.has_data() {
                    let Some(block) = self.input.pull_data() else {
                        return Err(self.exchange.fail(ErrorCode::Internal(
                            "Hilbert input reported data but no block was available",
                        )));
                    };
                    let block = block.inspect_err(|error| {
                        self.exchange.fail(error.clone());
                    })?;
                    if !block.is_empty() {
                        sample_block(sampler, self.exchange.dimension_offsets(), &block)
                            .map_err(|error| self.exchange.fail(error))?;
                        self.buffer.push(block);
                    }
                    // `pull_data` clears the port's NEED_DATA flag. Re-arm it before returning
                    // `NeedData`, otherwise both this processor and its upstream become idle.
                    self.input.set_need_data();
                    return Ok(Event::NeedData);
                }
                if self.input.is_finished() {
                    let sampler = self
                        .phase
                        .take_sampler(HilbertWorkerPhase::WaitSketches)
                        .map_err(|error| self.exchange.fail(error))?;
                    let rows = sampler.rows_seen();
                    self.exchange
                        .submit_initial(self.worker_id, rows, sampler.into_samples());
                    return Ok(Event::Async);
                }
                self.input.set_need_data();
                Ok(Event::NeedData)
            }
            HilbertWorkerPhase::WaitSketches => Ok(Event::Async),
            HilbertWorkerPhase::WaitPlan => {
                if self.exchange.should_build_plan() {
                    Ok(Event::Sync)
                } else {
                    Ok(Event::Async)
                }
            }
            HilbertWorkerPhase::Resample { cursor, sampler } => {
                // Walk chunks in order; spilled chunks are restored one by one.
                loop {
                    let next = match self.buffer.chunks.get(*cursor) {
                        Some(PendingChunk::Memory(block)) => {
                            sample_block(sampler, self.exchange.dimension_offsets(), block)
                                .map_err(|error| self.exchange.fail(error))?;
                            *cursor += 1;
                            continue;
                        }
                        Some(PendingChunk::Spilled(spilled)) => Some(spilled.clone()),
                        None => None,
                    };
                    if let Some(spilled) = next {
                        self.io = Some(PendingIo::Restore(spilled));
                        return Ok(Event::Sync);
                    }
                    break;
                }
                let sampler = self
                    .phase
                    .take_sampler(HilbertWorkerPhase::WaitPlan)
                    .map_err(|error| self.exchange.fail(error))?;
                let rows = sampler.rows_seen();
                self.exchange
                    .complete_resample(self.worker_id, rows, sampler.into_samples())
                    .map_err(|error| self.exchange.fail(error))?;
                if self.exchange.should_build_plan() {
                    Ok(Event::Sync)
                } else {
                    Ok(Event::Async)
                }
            }
            HilbertWorkerPhase::Replay {
                next_salt_row,
                output_data,
            } => {
                if let Some(block) = output_data.take() {
                    self.output.push_data(Ok(block));
                    return Ok(Event::NeedConsume);
                }
                if let Some(next) = self.buffer.pop_replay_chunk() {
                    match next {
                        PendingChunk::Memory(block) => {
                            let block = prepare_replay_block(block, self.worker_id, next_salt_row);
                            self.output.push_data(Ok(block));
                            return Ok(Event::NeedConsume);
                        }
                        PendingChunk::Spilled(spilled) => {
                            self.io = Some(PendingIo::Restore(spilled));
                            return Ok(Event::Sync);
                        }
                    }
                }
                self.output.finish();
                Ok(Event::Finished)
            }
        }
    }

    fn process(&mut self) -> Result<()> {
        if let Some(io) = self.io.take() {
            match io {
                PendingIo::Spill(index, blocks) => {
                    let bytes = blocks.iter().map(DataBlock::memory_size).sum();
                    let spilled = self.buffer.write(blocks).map_err(|error| {
                        self.exchange.fail(ErrorCode::from_string(format!(
                            "Hilbert recluster failed to spill buffered input: {error}"
                        )))
                    })?;
                    // Another worker may have failed while this I/O was in flight. Do not advance
                    // local state after the task has entered its terminal failure state.
                    self.exchange.check_error()?;
                    // Resident memory drops once the batch is durable. The merged spill occupies
                    // the original batch position, preserving input order for resample and replay.
                    self.buffer.memory_bytes = self.buffer.memory_bytes.saturating_sub(bytes);
                    self.buffer
                        .chunks
                        .insert(index, PendingChunk::Spilled(spilled));
                }
                PendingIo::Restore(spilled) => {
                    let block = self
                        .buffer
                        .read(spilled)
                        .map_err(|error| self.exchange.fail(error))?;
                    // A peer may fail while restore is in flight. In particular, replay must not
                    // expose a restored block after the shared task has already failed.
                    self.exchange.check_error()?;
                    match &mut self.phase {
                        HilbertWorkerPhase::Resample { cursor, sampler } => {
                            sample_block(sampler, self.exchange.dimension_offsets(), &block)
                                .map_err(|error| self.exchange.fail(error))?;
                            *cursor += 1;
                        }
                        HilbertWorkerPhase::Replay {
                            next_salt_row,
                            output_data,
                        } => {
                            *output_data =
                                Some(prepare_replay_block(block, self.worker_id, next_salt_row));
                        }
                        _ => {
                            return Err(self.exchange.fail(ErrorCode::Internal(
                                "Hilbert restore completed outside restore phase",
                            )));
                        }
                    }
                }
            }
            return Ok(());
        }
        if matches!(&self.phase, HilbertWorkerPhase::WaitPlan) {
            self.exchange.publish_plan();
        }
        Ok(())
    }

    async fn async_process(&mut self) -> Result<()> {
        // A task-wide failure (e.g. another worker's spill error) wakes every waiter.
        self.exchange.check_error()?;
        match &self.phase {
            HilbertWorkerPhase::WaitSketches => {
                self.exchange.wait_sketches().await?;
                let resample_request = self
                    .exchange
                    .resample_request(self.worker_id)
                    .map_err(|error| self.exchange.fail(error))?;
                self.phase = if let Some(sample_size) = resample_request {
                    HilbertWorkerPhase::Resample {
                        cursor: 0,
                        sampler: FixedSizeSampler::new(
                            sample_size,
                            SmallRng::seed_from_u64(mix64(self.worker_id as u64 ^ 0x9e37_79b9)),
                        ),
                    }
                } else {
                    HilbertWorkerPhase::WaitPlan
                };
            }
            HilbertWorkerPhase::WaitPlan => {
                self.phase = HilbertWorkerPhase::Replay {
                    next_salt_row: self.exchange.wait_plan().await?.then_some(0),
                    output_data: None,
                };
            }
            HilbertWorkerPhase::Sampling(_)
            | HilbertWorkerPhase::Resample { .. }
            | HilbertWorkerPhase::Replay { .. } => {
                return Err(self.exchange.fail(ErrorCode::Internal(
                    "Hilbert processor received an async event outside a barrier phase",
                )));
            }
        }
        Ok(())
    }
}
