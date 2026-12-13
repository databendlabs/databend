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

//! A worker takes any work of the task: decodes the keys of a run or pages of a field into the
//! shared component, or gathers an output block and pushes it to its own output port.

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use databend_common_base::runtime::MemorySnapshot;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::BlockIndex;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;

use super::stream::GatherField;
use super::stream::GatherWork;
use super::stream::LineageStream;
use super::stream::Slot;
use super::stream::StreamMetrics;
use super::stream::Work;

pub(super) struct LineageWorker {
    output: Arc<OutputPort>,
    stream: Arc<LineageStream>,
    work: Option<Work>,
    block: Option<DataBlock>,
    /// Since when `block` waits for the serializer.
    block_since: Option<Instant>,
    /// Bytes of `block`, counted in the stream's held bytes until it is pushed.
    block_bytes: u64,
    finished: bool,
}

impl LineageWorker {
    pub(super) fn create(
        output: Arc<OutputPort>,
        stream: Arc<LineageStream>,
    ) -> Box<dyn Processor> {
        Box::new(Self {
            output,
            stream,
            work: None,
            block: None,
            block_since: None,
            block_bytes: 0,
            finished: false,
        })
    }

    fn run(&mut self, work: Work) -> Result<()> {
        let stream = &self.stream;
        match work {
            Work::Key(work) => {
                let start = Instant::now();
                let (block, columns) = stream.decode_keys(&work)?;
                StreamMetrics::add_elapsed(&stream.metrics.key_nanos, start);
                if stream.commit_key(work.run, block, columns)? {
                    stream.build_plan()?;
                }
            }
            Work::Decode(work) => {
                let start = Instant::now();
                let column = stream
                    .reader
                    .decode_field_pages(work.field, work.max_rows, &work.chunks)
                    .map_err(|error| stream.misaligned(work.run, work.field, error.message()))?;
                let nanos = start.elapsed().as_nanos() as u64;
                StreamMetrics::add(&stream.metrics.decode_nanos, nanos);
                StreamMetrics::add(&stream.metrics.decode_works, 1);
                StreamMetrics::add(&stream.metrics.field_decodes[work.field], 1);
                StreamMetrics::add(&stream.metrics.field_decode_nanos[work.field], nanos);
                StreamMetrics::add(
                    &stream.metrics.field_decode_bytes[work.field],
                    work.bytes as u64,
                );
                stream.commit_decoded(
                    work.run, work.field, work.seq, work.last, work.rows, work.bytes, column,
                )?;
            }
            Work::Gather(work) => {
                let start = Instant::now();
                let output = work.output;
                let mut block = gather(stream, work)?;
                if let Some(merge) = &stream.index_merge {
                    let plan = stream
                        .plan()
                        .ok_or_else(|| ErrorCode::Internal("recluster gather before the plan"))?;
                    let input = merge.output_input(output, plan.ranges[output].start as u64)?;
                    block = block.add_meta(Some(Box::new(input)))?;
                }
                StreamMetrics::add_elapsed(&stream.metrics.gather_nanos, start);
                // The block owns its rows: commit before pushing, so that the slots it read
                // are freed while it waits for the serializer.
                let ready_at = stream.commit_gathered(output);
                let bytes = block.memory_size();
                let held = stream
                    .metrics
                    .held_bytes
                    .fetch_add(bytes as u64, Ordering::Relaxed)
                    + bytes as u64;
                stream
                    .metrics
                    .peak_held_bytes
                    .fetch_max(held, Ordering::Relaxed);
                log::info!(
                    event = "recluster.lineage_output_gathered",
                    output,
                    rows = block.num_rows(),
                    bytes,
                    ready_at :? = ready_at,
                    gathered_at :? = stream.started.elapsed(),
                    gather_elapsed :? = start.elapsed(),
                    decoded_bytes = stream.decoded_bytes(),
                    held_bytes = held,
                    workers_holding = StreamMetrics::get(&stream.metrics.workers_holding) + 1,
                    memory_mib = MemorySnapshot::current().to_string();
                    "Recluster lineage output gathered"
                );
                StreamMetrics::add(&stream.metrics.workers_holding, 1);
                self.block_since = Some(Instant::now());
                self.block_bytes = bytes as u64;
                self.block = Some(block);
            }
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl Processor for LineageWorker {
    fn name(&self) -> String {
        "ReclusterLineageWorker".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            return Ok(Event::Finished);
        }
        if let Some(block) = self.block.take() {
            if !self.output.can_push() {
                self.block = Some(block);
                return Ok(Event::NeedConsume);
            }
            self.output.push_data(Ok(block));
            if let Some(since) = self.block_since.take() {
                StreamMetrics::sub(&self.stream.metrics.workers_holding, 1);
                StreamMetrics::sub(
                    &self.stream.metrics.held_bytes,
                    std::mem::take(&mut self.block_bytes),
                );
                StreamMetrics::add_elapsed(&self.stream.metrics.push_wait_nanos, since);
            }
        }
        if self.work.is_some() {
            return Ok(Event::Sync);
        }
        if self.finished {
            self.output.finish();
            return Ok(Event::Finished);
        }
        // Take work only when the serializer can take a block: a slow serializer holds its
        // worker back, and with all of them held, nothing more is read.
        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }
        Ok(Event::Async)
    }

    fn process(&mut self) -> Result<()> {
        let Some(work) = self.work.take() else {
            return Ok(());
        };
        let result = self.run(work);
        if let Err(error) = &result {
            self.stream.fail(&error.message());
        }
        result
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        match self.stream.next_work().await {
            Ok(Some(work)) => self.work = Some(work),
            Ok(None) => self.finished = true,
            Err(error) => {
                self.stream.fail(&error.message());
                return Err(error);
            }
        }
        Ok(())
    }
}

/// Copies the rows of an output block out of the slots its runs decoded, then adds the extra
/// cluster key columns.
fn gather(stream: &LineageStream, work: GatherWork) -> Result<DataBlock> {
    let plan = stream
        .plan()
        .ok_or_else(|| ErrorCode::Internal("recluster gather before the plan"))?;
    let lineage = &plan.lineage[plan.ranges[work.output].clone()];
    let rows = lineage.len();
    let mut entries = Vec::with_capacity(work.fields.len());
    for (field, sources) in work.fields.into_iter().enumerate() {
        let data_type = stream.spec.data_types[field].clone();
        entries.push(match sources {
            GatherField::Const(scalar) => BlockEntry::new_const_column(data_type, scalar, rows),
            GatherField::Slots(slots, ranges) => gather_column(lineage, &slots, &ranges)?.into(),
        });
    }
    stream.complete_block(DataBlock::new(entries, rows))
}

/// The rows `lineage` names, taken from `slots`; `ranges` gives the slots of every run.
fn gather_column(lineage: &[BlockIndex], slots: &[Slot], ranges: &[(u32, u32)]) -> Result<Column> {
    let mut cursor = ranges.iter().map(|range| range.0).collect::<Vec<_>>();
    let mut indices = Vec::with_capacity(lineage.len());
    for (run, row) in lineage {
        let run = *run as usize;
        let row = *row as usize;
        let mut index = cursor[run] as usize;
        // Rows of a run come in order, so its cursor only moves forward over its slots.
        loop {
            let Some(slot) = slots.get(index).filter(|_| index < ranges[run].1 as usize) else {
                return Err(ErrorCode::Internal(format!(
                    "recluster gather misses row {row} of run {run}"
                )));
            };
            if slot.default {
                indices.push((index as u32, 0));
                break;
            }
            if row < slot.start {
                return Err(ErrorCode::Internal(format!(
                    "recluster gather misses row {row} of run {run}"
                )));
            }
            if row < slot.start + slot.column.len() {
                indices.push((index as u32, (row - slot.start) as u32));
                break;
            }
            index += 1;
        }
        cursor[run] = index as u32;
    }
    let columns = slots
        .iter()
        .map(|slot| slot.column.clone())
        .collect::<Vec<_>>();
    Ok(Column::take_column_indices(&columns, &indices))
}

#[cfg(test)]
mod tests {
    use databend_common_expression::FromData;
    use databend_common_expression::types::Int32Type;

    use super::*;

    fn slot(start: usize, values: Vec<i32>) -> Slot {
        Slot {
            start,
            column: Int32Type::from_data(values),
            default: false,
        }
    }

    #[test]
    fn test_gather_column_across_slots() -> Result<()> {
        // Run 0 decoded rows 2..5 in two slots, run 1 reads its default value.
        let slots = vec![slot(2, vec![20, 30]), slot(4, vec![40]), Slot {
            start: 0,
            column: Int32Type::from_data(vec![-1]),
            default: true,
        }];
        let lineage = vec![(0, 2), (1, 7), (0, 3), (0, 4), (1, 8)];
        let ranges = [(0, 2), (2, 3)];
        let column = gather_column(&lineage, &slots, &ranges)?;
        assert_eq!(column, Int32Type::from_data(vec![20, -1, 30, 40, -1]));

        // Rows before or after the slots of their run are not decoded.
        for (row, message) in [(1, "misses row 1"), (5, "misses row 5")] {
            let error = gather_column(&[(0, row)], &slots, &ranges).unwrap_err();
            assert!(error.message().contains(message));
        }
        Ok(())
    }
}
