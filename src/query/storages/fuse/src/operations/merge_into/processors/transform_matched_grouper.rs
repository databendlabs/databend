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
use std::collections::VecDeque;
use std::sync::Arc;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::PipeItem;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline_transforms::MemorySettings;
use databend_common_pipeline_transforms::traits::DataBlockSpill;

use crate::operations::merge_into::mutator::GrouperIo;
use crate::operations::merge_into::mutator::GrouperIoResult;
use crate::operations::merge_into::mutator::GrouperStep;
use crate::operations::merge_into::mutator::MatchedRowGrouper;
use crate::operations::merge_into::mutator::split_runs;
use crate::operations::merge_into::processors::BlockPatchTask;

/// Collects the matched rows of its lane and, once the input ends, emits them grouped by
/// target block: one [`BlockPatchTask`] per target block. The input blocks are payload blocks,
/// with `_row_id` at position 0. Under memory pressure the rows are spilled through `S`, see
/// [`MatchedRowGrouper`].
pub struct TransformMatchedGrouper<S: DataBlockSpill> {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    grouper: MatchedRowGrouper,
    spiller: S,
    input_data: Option<DataBlock>,
    /// The rows of the target block the grouper is emitting.
    task: Option<BlockPatchTask>,
    output_data: VecDeque<DataBlock>,
    io: Option<GrouperIo>,
    /// Set after an IO of the input phase, to look for the next one before more input.
    check_input_io: bool,
    finished: bool,
}

impl<S: DataBlockSpill> TransformMatchedGrouper<S> {
    pub fn into_pipe_item(
        max_block_size: usize,
        spiller: S,
        memory_settings: MemorySettings,
    ) -> PipeItem {
        let input = InputPort::create();
        let output = OutputPort::create();
        let processor = Box::new(Self::create(
            input.clone(),
            output.clone(),
            MatchedRowGrouper::new(max_block_size, memory_settings),
            spiller,
        ));
        PipeItem::create(ProcessorPtr::create(processor), vec![input], vec![output])
    }

    pub(crate) fn create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        grouper: MatchedRowGrouper,
        spiller: S,
    ) -> Self {
        Self {
            input,
            output,
            grouper,
            spiller,
            input_data: None,
            task: None,
            output_data: VecDeque::new(),
            io: None,
            check_input_io: false,
            finished: false,
        }
    }
}

#[async_trait::async_trait]
impl<S: DataBlockSpill> Processor for TransformMatchedGrouper<S> {
    fn name(&self) -> String {
        "MatchedGrouper".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.input.finish();
            return Ok(Event::Finished);
        }
        if let Some(data) = self.output_data.pop_front() {
            if self.output.can_push() {
                self.output.push_data(Ok(data));
            } else {
                self.output_data.push_front(data);
            }
            return Ok(Event::NeedConsume);
        }
        if self.io.is_some() {
            return Ok(Event::Async);
        }
        if self.input_data.is_some() || self.check_input_io {
            return Ok(Event::Sync);
        }
        if self.input.has_data() {
            self.input_data = Some(self.input.pull_data().unwrap()?);
            return Ok(Event::Sync);
        }
        if self.input.is_finished() {
            if self.finished {
                self.output.finish();
                return Ok(Event::Finished);
            }
            return Ok(Event::Sync);
        }
        self.input.set_need_data();
        Ok(Event::NeedData)
    }

    fn process(&mut self) -> Result<()> {
        if let Some(data) = self.input_data.take() {
            self.grouper.push(data)?;
            self.io = self.grouper.input_io()?;
            self.check_input_io = self.io.is_some();
        } else if self.check_input_io {
            self.io = self.grouper.input_io()?;
            self.check_input_io = self.io.is_some();
        } else {
            match self.grouper.next_step()? {
                GrouperStep::Output(block) => {
                    // The rows of a target block are consecutive, in one or more blocks.
                    for (prefix, run) in split_runs(&block) {
                        match &mut self.task {
                            Some(task) if task.prefix == prefix => task.runs.push(run),
                            task => {
                                let next = BlockPatchTask {
                                    prefix,
                                    runs: vec![run],
                                };
                                if let Some(task) = task.replace(next) {
                                    self.output_data.push_back(task.into_block());
                                }
                            }
                        }
                    }
                }
                GrouperStep::Io(io) => self.io = Some(io),
                GrouperStep::Finished => {
                    self.output_data
                        .extend(self.task.take().map(BlockPatchTask::into_block));
                    self.finished = true;
                }
            }
        }
        Ok(())
    }

    async fn async_process(&mut self) -> Result<()> {
        let result = match self.io.take() {
            Some(GrouperIo::Spill(blocks)) => {
                GrouperIoResult::Spilled(self.spiller.merge_and_spill(blocks).await?)
            }
            Some(GrouperIo::Restore(location)) => {
                GrouperIoResult::Restored(self.spiller.restore(&location).await?)
            }
            None => return Err(ErrorCode::Internal("matched grouper has no async work")),
        };
        self.grouper.complete(result)
    }
}

#[cfg(test)]
mod tests {
    use databend_common_catalog::plan::compute_row_id;
    use databend_common_expression::FromData;
    use databend_common_expression::types::UInt64Type;
    use databend_common_pipeline::core::port::connect;
    use databend_common_pipeline_transforms::traits::Location;

    use super::*;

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

    #[tokio::test]
    async fn test_spill_error_fails_the_processor() -> Result<()> {
        let input = InputPort::create();
        let upstream = OutputPort::create();
        let output = OutputPort::create();
        let downstream = InputPort::create();
        // SAFETY: each pair is connected exactly once before either port is used.
        unsafe {
            connect(&input, &upstream);
            connect(&downstream, &output);
        }
        downstream.set_need_data();
        let memory = MemorySettings::builder()
            .with_max_memory_usage(0)
            .with_spill_unit_size(1)
            .build();
        let mut processor = TransformMatchedGrouper::create(
            input,
            output,
            MatchedRowGrouper::new(16, memory),
            FailingSpiller,
        );
        upstream.push_data(Ok(DataBlock::new_from_columns(vec![
            UInt64Type::from_data(vec![compute_row_id(1, 0), compute_row_id(2, 0)]),
        ])));
        let err = loop {
            match processor.event()? {
                Event::Sync => processor.process()?,
                Event::Async => break processor.async_process().await.unwrap_err(),
                event => panic!("unexpected event {event:?}"),
            }
        };
        assert!(err.message().contains("forced spill failure"));
        Ok(())
    }
}
