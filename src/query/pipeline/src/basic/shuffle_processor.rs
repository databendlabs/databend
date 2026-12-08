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

use databend_common_exception::Result;
use databend_common_expression::DataBlock;

use crate::core::port::InputPort;
use crate::core::port::OutputPort;
use crate::core::processor::Event;
use crate::core::processor::EventCause;
use crate::core::processor::Processor;
use crate::core::processor::ProcessorPtr;

pub enum MultiwayStrategy {
    Random,
    Custom,
}

pub trait Exchange: Send + Sync + 'static {
    const NAME: &'static str;
    const SKIP_EMPTY_DATA_BLOCK: bool = false;
    const STRATEGY: MultiwayStrategy = MultiwayStrategy::Random;
    /// Maximum bytes buffered per stalled output lane before backpressuring input.
    /// `0` keeps strict single-slot behavior (wait until every output drains).
    const MAX_LANE_BUFFER_BYTES: usize = 0;
    /// Maximum total buffered bytes across all output lanes of one `PartitionProcessor`.
    /// `0` means no separate cross-lane cap beyond `MAX_LANE_BUFFER_BYTES`.
    const MAX_TOTAL_BUFFER_BYTES: usize = 0;

    fn partition(&self, data_block: DataBlock, n: usize) -> Result<Vec<DataBlock>>;

    fn multiway_pick(&self, _partitions: &[Option<DataBlock>]) -> Result<usize> {
        unimplemented!()
    }
}

pub struct ShuffleProcessor {
    input2output: Vec<usize>,
    output2input: Vec<usize>,

    finished_port: usize,
    inputs: Vec<(bool, Arc<InputPort>)>,
    outputs: Vec<(bool, Arc<OutputPort>)>,
}

impl ShuffleProcessor {
    pub fn create(
        inputs: Vec<Arc<InputPort>>,
        outputs: Vec<Arc<OutputPort>>,
        edges: Vec<usize>,
    ) -> Self {
        let len = edges.len();
        debug_assert!({
            let mut sorted = edges.clone();
            sorted.sort();
            let expected = (0..len).collect::<Vec<_>>();
            sorted == expected
        });

        let mut input2output = vec![0_usize; edges.len()];
        let mut output2input = vec![0_usize; edges.len()];

        for (input, output) in edges.into_iter().enumerate() {
            input2output[input] = output;
            output2input[output] = input;
        }

        ShuffleProcessor {
            input2output,
            output2input,
            finished_port: 0,
            inputs: inputs.into_iter().map(|x| (false, x)).collect(),
            outputs: outputs.into_iter().map(|x| (false, x)).collect(),
        }
    }
}

#[async_trait::async_trait]
impl Processor for ShuffleProcessor {
    fn name(&self) -> String {
        "Shuffle".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event_with_cause(&mut self, cause: EventCause) -> Result<Event> {
        let ((input_finished, input), (output_finished, output)) = match cause {
            EventCause::Other => unreachable!(),
            EventCause::Input(index) => (
                &mut self.inputs[index],
                &mut self.outputs[self.input2output[index]],
            ),
            EventCause::Output(index) => (
                &mut self.inputs[self.output2input[index]],
                &mut self.outputs[index],
            ),
        };

        if output.is_finished() {
            input.finish();

            if !*input_finished {
                *input_finished = true;
                self.finished_port += 1;
            }

            if !*output_finished {
                *output_finished = true;
                self.finished_port += 1;
            }

            return match self.finished_port == (self.inputs.len() + self.outputs.len()) {
                true => Ok(Event::Finished),
                false => Ok(Event::NeedConsume),
            };
        }

        if !output.can_push() {
            input.set_not_need_data();
            return Ok(Event::NeedConsume);
        }

        if input.has_data() {
            let data = input.pull_data().ok_or_else(|| {
                databend_common_exception::ErrorCode::Internal(
                    "Failed to pull data from input port in shuffle processor",
                )
            })?;
            output.push_data(data);
            return Ok(Event::NeedConsume);
        }

        if input.is_finished() {
            output.finish();

            if !*input_finished {
                *input_finished = true;
                self.finished_port += 1;
            }

            if !*output_finished {
                *output_finished = true;
                self.finished_port += 1;
            }

            return match self.finished_port == (self.inputs.len() + self.outputs.len()) {
                true => Ok(Event::Finished),
                false => Ok(Event::NeedConsume),
            };
        }

        input.set_need_data();
        Ok(Event::NeedData)
    }
}

/// Minimum bytes charged per queued block so tiny or empty-column blocks still
/// count toward the bounded per-lane and total buffer caps.
const MIN_BUFFERED_BLOCK_BYTES: usize = 4096;

#[inline]
fn buffered_block_bytes(block: &DataBlock) -> usize {
    block.memory_size().max(MIN_BUFFERED_BLOCK_BYTES)
}

pub struct PartitionProcessor<T: Exchange> {
    input: Arc<InputPort>,
    outputs: Vec<Arc<OutputPort>>,

    exchange: Arc<T>,
    input_data: Option<DataBlock>,
    partitioned_data: Vec<VecDeque<(DataBlock, usize)>>,
    lane_buffered_bytes: Vec<usize>,
    total_buffered_bytes: usize,
}

impl<T: Exchange> PartitionProcessor<T> {
    pub fn create(
        input: Arc<InputPort>,
        outputs: Vec<Arc<OutputPort>>,
        exchange: Arc<T>,
    ) -> ProcessorPtr {
        ProcessorPtr::create(Box::new(Self::create_inner(input, outputs, exchange)))
    }

    fn create_inner(
        input: Arc<InputPort>,
        outputs: Vec<Arc<OutputPort>>,
        exchange: Arc<T>,
    ) -> Self {
        let len = outputs.len();
        PartitionProcessor {
            input,
            outputs,
            exchange,
            partitioned_data: vec![VecDeque::new(); len],
            lane_buffered_bytes: vec![0; len],
            total_buffered_bytes: 0,
            input_data: None,
        }
    }

    fn push_lane(&mut self, index: usize, block: DataBlock) {
        let bytes = buffered_block_bytes(&block);
        self.partitioned_data[index].push_back((block, bytes));
        self.lane_buffered_bytes[index] += bytes;
        self.total_buffered_bytes += bytes;
    }

    fn pop_lane(&mut self, index: usize) -> Option<DataBlock> {
        let (block, bytes) = self.partitioned_data[index].pop_front()?;
        self.lane_buffered_bytes[index] -= bytes;
        self.total_buffered_bytes -= bytes;
        Some(block)
    }

    fn clear_lane(&mut self, index: usize) {
        if !self.partitioned_data[index].is_empty() {
            self.partitioned_data[index].clear();
            let bytes = std::mem::take(&mut self.lane_buffered_bytes[index]);
            self.total_buffered_bytes -= bytes;
        }
    }
}

impl<T: Exchange> Processor for PartitionProcessor<T> {
    fn name(&self) -> String {
        format!("ShufflePartition({})", T::NAME)
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        let mut all_output_finished = true;
        let mut can_accept_input = true;

        for index in 0..self.outputs.len() {
            if self.outputs[index].is_finished() {
                self.clear_lane(index);
                continue;
            }

            all_output_finished = false;

            if self.outputs[index].can_push() {
                if let Some(block) = self.pop_lane(index) {
                    self.outputs[index].push_data(Ok(block));
                }
            }

            if !self.partitioned_data[index].is_empty()
                && (T::MAX_LANE_BUFFER_BYTES == 0
                    || self.lane_buffered_bytes[index] >= T::MAX_LANE_BUFFER_BYTES)
            {
                can_accept_input = false;
            }
        }

        if all_output_finished {
            self.input.finish();
            return Ok(Event::Finished);
        }

        if self.input.is_finished() {
            let mut remaining = false;
            for (index, output) in self.outputs.iter().enumerate() {
                if output.is_finished() {
                    continue;
                }
                if self.partitioned_data[index].is_empty() && !output.has_data() {
                    output.finish();
                } else {
                    remaining = true;
                }
            }

            return if remaining {
                Ok(Event::NeedConsume)
            } else {
                Ok(Event::Finished)
            };
        }

        if T::MAX_TOTAL_BUFFER_BYTES > 0 && self.total_buffered_bytes >= T::MAX_TOTAL_BUFFER_BYTES {
            can_accept_input = false;
        }

        if !can_accept_input {
            self.input.set_not_need_data();
            return Ok(Event::NeedConsume);
        }

        if self.input.has_data() {
            let data = self.input.pull_data().ok_or_else(|| {
                databend_common_exception::ErrorCode::Internal(
                    "Failed to pull data from input port in partition processor",
                )
            })??;
            self.input_data = Some(data);
            return Ok(Event::Sync);
        }

        self.input.set_need_data();
        Ok(Event::NeedData)
    }

    fn process(&mut self) -> Result<()> {
        if let Some(block) = self.input_data.take() {
            if T::SKIP_EMPTY_DATA_BLOCK && block.is_empty() {
                return Ok(());
            }

            let partitioned = self.exchange.partition(block, self.outputs.len())?;

            for (index, block) in partitioned.into_iter().enumerate() {
                if self.outputs[index].is_finished() {
                    continue;
                }
                if block.is_empty() && block.get_meta().is_none() {
                    continue;
                }

                self.push_lane(index, block);
            }
        }

        Ok(())
    }
}

pub struct MergePartitionProcessor<T: Exchange> {
    exchange: Arc<T>,

    output: Arc<OutputPort>,
    inputs: Vec<Arc<InputPort>>,
    inputs_data: Vec<Option<DataBlock>>,
}

impl<T: Exchange> MergePartitionProcessor<T> {
    pub fn create(
        inputs: Vec<Arc<InputPort>>,
        output: Arc<OutputPort>,
        exchange: Arc<T>,
    ) -> ProcessorPtr {
        let inputs_data = vec![None; inputs.len()];
        ProcessorPtr::create(Box::new(MergePartitionProcessor {
            output,
            inputs,
            exchange,
            inputs_data,
        }))
    }
}

impl<T: Exchange> Processor for MergePartitionProcessor<T> {
    fn name(&self) -> String {
        format!("ShuffleMergePartition({})", T::NAME)
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            for input in &self.inputs {
                input.finish();
            }

            return Ok(Event::Finished);
        }

        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }

        let mut all_inputs_finished = true;
        let mut need_pick_block_to_push = matches!(T::STRATEGY, MultiwayStrategy::Custom);

        for (index, input) in self.inputs.iter().enumerate() {
            if input.is_finished() {
                continue;
            }

            all_inputs_finished = false;

            if input.has_data() {
                match T::STRATEGY {
                    MultiwayStrategy::Random => {
                        if self.output.can_push() {
                            let data = input.pull_data().ok_or_else(|| {
                                databend_common_exception::ErrorCode::Internal(
                                    "Failed to pull data from input port in multiway random strategy"
                                )
                            })??;
                            self.output.push_data(Ok(data));
                        }
                    }
                    MultiwayStrategy::Custom => {
                        if self.inputs_data[index].is_none() {
                            let data = input.pull_data().ok_or_else(|| {
                                databend_common_exception::ErrorCode::Internal(
                                    "Failed to pull data from input port in multiway custom strategy"
                                )
                            })??;
                            self.inputs_data[index] = Some(data);
                        }
                    }
                }
            }

            if self.inputs_data[index].is_none() {
                need_pick_block_to_push = false;
            }

            input.set_need_data();
        }

        if all_inputs_finished {
            self.output.finish();
            return Ok(Event::Finished);
        }

        if need_pick_block_to_push {
            let pick_index = self.exchange.multiway_pick(&self.inputs_data)?;

            if let Some(block) = self.inputs_data[pick_index].take() {
                self.output.push_data(Ok(block));
                return Ok(Event::NeedConsume);
            }
        }

        Ok(Event::NeedData)
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::DataBlock;
    use databend_common_expression::FromData;
    use databend_common_expression::types::Int32Type;

    use crate::basic::shuffle_processor::ShuffleProcessor;
    use crate::core::Event;
    use crate::core::EventCause;
    use crate::core::InputPort;
    use crate::core::OutputPort;
    use crate::core::Processor;
    use crate::core::port::connect;

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_shuffle_output_finish() -> databend_common_exception::Result<()> {
        let input1 = InputPort::create();
        let input2 = InputPort::create();
        let output1 = OutputPort::create();
        let output2 = OutputPort::create();

        let mut processor = ShuffleProcessor::create(
            vec![input1.clone(), input2.clone()],
            vec![output1.clone(), output2.clone()],
            vec![0, 1],
        );

        let upstream_output1 = OutputPort::create();
        let upstream_output2 = OutputPort::create();
        let downstream_input1 = InputPort::create();
        let downstream_input2 = InputPort::create();

        unsafe {
            connect(&input1, &upstream_output1);
            connect(&input2, &upstream_output2);
            connect(&downstream_input1, &output1);
            connect(&downstream_input2, &output2);
        }

        downstream_input1.finish();
        downstream_input2.finish();

        assert!(matches!(
            processor.event_with_cause(EventCause::Output(0))?,
            Event::NeedConsume
        ));
        assert!(input1.is_finished());
        assert!(!input2.is_finished());

        assert!(matches!(
            processor.event_with_cause(EventCause::Output(1))?,
            Event::Finished
        ));
        assert!(input1.is_finished());
        assert!(input2.is_finished());

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_shuffle_processor() -> databend_common_exception::Result<()> {
        let input1 = InputPort::create();
        let input2 = InputPort::create();
        let input3 = InputPort::create();
        let input4 = InputPort::create();
        let output1 = OutputPort::create();
        let output2 = OutputPort::create();
        let output3 = OutputPort::create();
        let output4 = OutputPort::create();

        let mut processor = ShuffleProcessor::create(
            vec![
                input1.clone(),
                input2.clone(),
                input3.clone(),
                input4.clone(),
            ],
            vec![
                output1.clone(),
                output2.clone(),
                output3.clone(),
                output4.clone(),
            ],
            vec![0, 2, 1, 3],
        );

        let upstream_output1 = OutputPort::create();
        let upstream_output2 = OutputPort::create();
        let upstream_output3 = OutputPort::create();
        let upstream_output4 = OutputPort::create();
        let downstream_input1 = InputPort::create();
        let downstream_input2 = InputPort::create();
        let downstream_input3 = InputPort::create();
        let downstream_input4 = InputPort::create();

        unsafe {
            connect(&input1, &upstream_output1);
            connect(&input2, &upstream_output2);
            connect(&input3, &upstream_output3);
            connect(&input4, &upstream_output4);
            connect(&downstream_input1, &output1);
            connect(&downstream_input2, &output2);
            connect(&downstream_input3, &output3);
            connect(&downstream_input4, &output4);
        }

        let col1 = Int32Type::from_data(vec![1]);
        let col2 = Int32Type::from_data(vec![2]);
        let col3 = Int32Type::from_data(vec![3]);
        let col4 = Int32Type::from_data(vec![4]);
        let block1 = DataBlock::new_from_columns(vec![col1.clone()]);
        let block2 = DataBlock::new_from_columns(vec![col2.clone()]);
        let block3 = DataBlock::new_from_columns(vec![col3.clone()]);
        let block4 = DataBlock::new_from_columns(vec![col4.clone()]);

        downstream_input1.set_need_data();
        downstream_input2.set_need_data();
        downstream_input3.set_need_data();
        downstream_input4.set_need_data();
        upstream_output1.push_data(Ok(block1));
        upstream_output2.push_data(Ok(block2));
        upstream_output3.push_data(Ok(block3));
        upstream_output4.push_data(Ok(block4));

        // 0 input and 0 output
        assert!(matches!(
            processor.event_with_cause(EventCause::Output(0))?,
            Event::NeedConsume
        ));

        assert!(downstream_input1.has_data());
        assert!(
            !downstream_input2.has_data()
                && !downstream_input3.has_data()
                && !downstream_input4.has_data()
        );
        assert!(
            !upstream_output1.can_push()
                && !upstream_output2.can_push()
                && !upstream_output3.can_push()
                && !upstream_output4.can_push()
        );

        let block = downstream_input1.pull_data().unwrap()?;
        downstream_input1.set_need_data();
        assert!(block.columns()[0].as_column().unwrap().eq(&col1));
        assert!(matches!(
            processor.event_with_cause(EventCause::Output(0))?,
            Event::NeedData
        ));

        assert!(upstream_output1.can_push());
        assert!(
            !upstream_output2.can_push()
                && !upstream_output3.can_push()
                && !upstream_output4.can_push()
        );
        assert!(
            !downstream_input1.has_data()
                && !downstream_input2.has_data()
                && !downstream_input3.has_data()
                && !downstream_input4.has_data()
        );

        // 2 input and 1 output
        assert!(matches!(
            processor.event_with_cause(EventCause::Output(1))?,
            Event::NeedConsume
        ));

        assert!(downstream_input2.has_data());
        assert!(
            !downstream_input1.has_data()
                && !downstream_input3.has_data()
                && !downstream_input4.has_data()
        );
        assert!(
            upstream_output1.can_push()
                && !upstream_output2.can_push()
                && !upstream_output3.can_push()
                && !upstream_output4.can_push()
        );

        let block = downstream_input2.pull_data().unwrap()?;
        downstream_input2.set_need_data();
        assert!(block.columns()[0].as_column().unwrap().eq(&col3));
        assert!(matches!(
            processor.event_with_cause(EventCause::Output(1))?,
            Event::NeedData
        ));

        assert!(upstream_output3.can_push());
        assert!(
            upstream_output1.can_push()
                && !upstream_output2.can_push()
                && !upstream_output4.can_push()
        );
        assert!(
            !downstream_input1.has_data()
                && !downstream_input2.has_data()
                && !downstream_input3.has_data()
                && !downstream_input4.has_data()
        );

        // 1 input and 2 output
        assert!(matches!(
            processor.event_with_cause(EventCause::Output(2))?,
            Event::NeedConsume
        ));

        assert!(downstream_input3.has_data());
        assert!(
            !downstream_input1.has_data()
                && !downstream_input2.has_data()
                && !downstream_input4.has_data()
        );
        assert!(
            upstream_output1.can_push()
                && !upstream_output2.can_push()
                && upstream_output3.can_push()
                && !upstream_output4.can_push()
        );

        let block = downstream_input3.pull_data().unwrap()?;
        downstream_input3.set_need_data();
        assert!(block.columns()[0].as_column().unwrap().eq(&col2));
        assert!(matches!(
            processor.event_with_cause(EventCause::Output(2))?,
            Event::NeedData
        ));

        assert!(upstream_output2.can_push());
        assert!(
            upstream_output1.can_push()
                && upstream_output3.can_push()
                && !upstream_output4.can_push()
        );
        assert!(
            !downstream_input1.has_data()
                && !downstream_input2.has_data()
                && !downstream_input3.has_data()
                && !downstream_input4.has_data()
        );

        // 3 input and 3 output
        assert!(matches!(
            processor.event_with_cause(EventCause::Output(3))?,
            Event::NeedConsume
        ));

        assert!(downstream_input4.has_data());
        assert!(
            !downstream_input1.has_data()
                && !downstream_input2.has_data()
                && !downstream_input3.has_data()
        );
        assert!(
            upstream_output1.can_push()
                && upstream_output2.can_push()
                && upstream_output3.can_push()
                && !upstream_output4.can_push()
        );

        let block = downstream_input4.pull_data().unwrap()?;
        downstream_input4.set_need_data();
        assert!(block.columns()[0].as_column().unwrap().eq(&col4));
        assert!(matches!(
            processor.event_with_cause(EventCause::Output(3))?,
            Event::NeedData
        ));

        assert!(upstream_output4.can_push());
        assert!(
            upstream_output1.can_push()
                && upstream_output3.can_push()
                && upstream_output2.can_push()
        );
        assert!(
            !downstream_input1.has_data()
                && !downstream_input2.has_data()
                && !downstream_input3.has_data()
                && !downstream_input4.has_data()
        );

        Ok(())
    }

    struct TestTwoLaneExchange<const LANE_CAP: usize, const TOTAL_CAP: usize>;

    impl<const LANE_CAP: usize, const TOTAL_CAP: usize> super::Exchange
        for TestTwoLaneExchange<LANE_CAP, TOTAL_CAP>
    {
        const NAME: &'static str = "TestTwoLane";
        const MAX_LANE_BUFFER_BYTES: usize = LANE_CAP;
        const MAX_TOTAL_BUFFER_BYTES: usize = TOTAL_CAP;

        fn partition(
            &self,
            data_block: DataBlock,
            n: usize,
        ) -> databend_common_exception::Result<Vec<DataBlock>> {
            assert_eq!(n, 2);
            Ok(vec![data_block.clone(), data_block])
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_partition_processor_no_hol_blocking_and_backpressure()
    -> databend_common_exception::Result<()> {
        use std::sync::Arc;

        use super::MIN_BUFFERED_BLOCK_BYTES;
        use super::PartitionProcessor;

        // Allow 2 blocks to buffer on a stalled lane before backpressuring input.
        const LANE_CAP: usize = MIN_BUFFERED_BLOCK_BYTES * 2;
        const TOTAL_CAP: usize = MIN_BUFFERED_BLOCK_BYTES * 3;

        let input = InputPort::create();
        let output0 = OutputPort::create();
        let output1 = OutputPort::create();
        let upstream = OutputPort::create();
        let downstream0 = InputPort::create();
        let downstream1 = InputPort::create();

        unsafe {
            connect(&input, &upstream);
            connect(&downstream0, &output0);
            connect(&downstream1, &output1);
        }

        let mut processor = PartitionProcessor::create_inner(
            input,
            vec![output0, output1],
            Arc::new(TestTwoLaneExchange::<LANE_CAP, TOTAL_CAP>),
        );

        // Lane 0 is busy (does not request data); lane 1 is ready.
        downstream1.set_need_data();
        assert!(matches!(processor.event()?, Event::NeedData));
        assert!(upstream.can_push());

        // Block 1: lane 1 receives immediately, lane 0 buffers (1 * MIN_BUFFERED_BLOCK_BYTES < LANE_CAP).
        upstream.push_data(Ok(DataBlock::new_from_columns(vec![Int32Type::from_data(
            vec![1],
        )])));
        assert!(matches!(processor.event()?, Event::Sync));
        processor.process()?;
        assert!(matches!(processor.event()?, Event::NeedData));
        assert!(upstream.can_push());
        assert!(!downstream0.has_data());
        assert!(downstream1.has_data());
        let b1 = downstream1.pull_data().unwrap()?;
        assert_eq!(
            b1.columns()[0].as_column().unwrap(),
            &Int32Type::from_data(vec![1])
        );
        downstream1.set_need_data();

        // Block 2: lane 1 keeps making progress while lane 0 is still busy; now lane 0 hits LANE_CAP.
        upstream.push_data(Ok(DataBlock::new_from_columns(vec![Int32Type::from_data(
            vec![2],
        )])));
        assert!(matches!(processor.event()?, Event::Sync));
        processor.process()?;
        assert!(matches!(processor.event()?, Event::NeedConsume));
        assert!(!upstream.can_push());
        assert!(downstream1.has_data());
        let b2 = downstream1.pull_data().unwrap()?;
        assert_eq!(
            b2.columns()[0].as_column().unwrap(),
            &Int32Type::from_data(vec![2])
        );
        downstream1.set_need_data();

        // Still backpressured until lane 0 drains.
        assert!(matches!(processor.event()?, Event::NeedConsume));
        assert!(!upstream.can_push());

        // Lane 0 resumes: drains buffered block 1 in FIFO order, lifting backpressure.
        downstream0.set_need_data();
        assert!(matches!(processor.event()?, Event::NeedData));
        assert!(upstream.can_push());
        let l0_b1 = downstream0.pull_data().unwrap()?;
        assert_eq!(
            l0_b1.columns()[0].as_column().unwrap(),
            &Int32Type::from_data(vec![1])
        );

        // Upstream finishes while lane 0 still has buffered block 2.
        upstream.finish();
        // Lane 1 has empty queue and no unread port data -> finishes immediately without waiting for lane 0.
        assert!(matches!(processor.event()?, Event::NeedConsume));
        assert!(downstream1.is_finished());
        assert!(!downstream0.is_finished());

        // Lane 0 pulls its final buffered block 2 and then observes EOF cleanly.
        downstream0.set_need_data();
        assert!(matches!(processor.event()?, Event::NeedConsume));
        let l0_b2 = downstream0.pull_data().unwrap()?;
        assert_eq!(
            l0_b2.columns()[0].as_column().unwrap(),
            &Int32Type::from_data(vec![2])
        );
        assert!(matches!(processor.event()?, Event::Finished));
        assert!(downstream0.is_finished());

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_partition_processor_zero_buffer_backpressures_immediately()
    -> databend_common_exception::Result<()> {
        use std::sync::Arc;

        use super::PartitionProcessor;

        let input = InputPort::create();
        let output0 = OutputPort::create();
        let output1 = OutputPort::create();
        let upstream = OutputPort::create();
        let downstream0 = InputPort::create();
        let downstream1 = InputPort::create();

        unsafe {
            connect(&input, &upstream);
            connect(&downstream0, &output0);
            connect(&downstream1, &output1);
        }

        let mut processor = PartitionProcessor::create_inner(
            input,
            vec![output0, output1],
            Arc::new(TestTwoLaneExchange::<0, 0>),
        );

        downstream1.set_need_data();
        assert!(matches!(processor.event()?, Event::NeedData));

        upstream.push_data(Ok(DataBlock::new_from_columns(vec![Int32Type::from_data(
            vec![7],
        )])));
        assert!(matches!(processor.event()?, Event::Sync));
        processor.process()?;
        assert!(matches!(processor.event()?, Event::NeedConsume));
        assert!(!upstream.can_push());

        Ok(())
    }
}
