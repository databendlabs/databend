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
use std::sync::Arc;

use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::PipeItem;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;

use crate::operations::merge_into::mutator::MatchedRowGrouper;

/// Collects the matched rows of its lane and, once the input ends, emits them grouped by
/// target block. The input blocks are payload blocks, with `_row_id` at position 0.
///
/// The rows are held in memory until the input ends; a query over its memory limit fails.
pub struct TransformMatchedGrouper {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    grouper: MatchedRowGrouper,
    input_data: Option<DataBlock>,
    output_data: Option<DataBlock>,
    drained: bool,
}

impl TransformMatchedGrouper {
    pub fn into_pipe_item(max_block_size: usize) -> PipeItem {
        let input = InputPort::create();
        let output = OutputPort::create();
        let processor = Box::new(Self {
            input: input.clone(),
            output: output.clone(),
            grouper: MatchedRowGrouper::new(max_block_size),
            input_data: None,
            output_data: None,
            drained: false,
        });
        PipeItem::create(ProcessorPtr::create(processor), vec![input], vec![output])
    }
}

impl Processor for TransformMatchedGrouper {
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
        if let Some(data) = self.output_data.take() {
            if !self.output.can_push() {
                self.output_data = Some(data);
                return Ok(Event::NeedConsume);
            }
            self.output.push_data(Ok(data));
            return Ok(Event::NeedConsume);
        }
        if self.input_data.is_some() {
            return Ok(Event::Sync);
        }
        if self.input.has_data() {
            self.input_data = Some(self.input.pull_data().unwrap()?);
            return Ok(Event::Sync);
        }
        if self.input.is_finished() {
            if self.drained {
                self.output.finish();
                return Ok(Event::Finished);
            }
            if !self.output.can_push() {
                return Ok(Event::NeedConsume);
            }
            return Ok(Event::Sync);
        }
        self.input.set_need_data();
        Ok(Event::NeedData)
    }

    fn process(&mut self) -> Result<()> {
        if let Some(data) = self.input_data.take() {
            self.grouper.push(data);
        } else {
            self.output_data = self.grouper.next_block();
            self.drained = self.output_data.is_none();
        }
        Ok(())
    }
}
