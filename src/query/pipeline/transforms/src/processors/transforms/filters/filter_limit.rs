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

use databend_common_catalog::runtime_filter_info::RuntimeLimitFilter;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;

pub struct TransformLimit;

impl TransformLimit {
    pub fn try_create(
        limit: Option<usize>,
        offset: usize,
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        runtime_limit_filter: Option<Arc<RuntimeLimitFilter>>,
    ) -> Result<Box<dyn Processor>> {
        match (limit, offset) {
            (Some(_), 0) => {
                OnlyLimitTransform::create(input, output, limit, offset, runtime_limit_filter)
            }
            (None, _) => OnlyOffsetTransform::create(input, output, limit, offset, None),
            (Some(_), _) => {
                OffsetAndLimitTransform::create(input, output, limit, offset, runtime_limit_filter)
            }
        }
    }
}

const ONLY_LIMIT: usize = 0;
const ONLY_OFFSET: usize = 1;
const OFFSET_AND_LIMIT: usize = 2;

type OnlyLimitTransform = TransformLimitImpl<ONLY_LIMIT>;
type OnlyOffsetTransform = TransformLimitImpl<ONLY_OFFSET>;
type OffsetAndLimitTransform = TransformLimitImpl<OFFSET_AND_LIMIT>;

struct TransformLimitImpl<const MODE: usize> {
    take_remaining: usize,
    skip_remaining: usize,

    input: Arc<InputPort>,
    output: Arc<OutputPort>,

    input_data_block: Option<DataBlock>,
    output_data_block: Option<DataBlock>,
    runtime_limit_filter: Option<Arc<RuntimeLimitFilter>>,
}

impl<const MODE: usize> TransformLimitImpl<MODE> {
    pub fn create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        limit: Option<usize>,
        offset: usize,
        runtime_limit_filter: Option<Arc<RuntimeLimitFilter>>,
    ) -> Result<Box<dyn Processor>> {
        Ok(Box::new(Self {
            input,
            output,
            input_data_block: None,
            output_data_block: None,
            skip_remaining: offset,
            take_remaining: limit.unwrap_or(0),
            runtime_limit_filter,
        }))
    }

    fn finish_scan(&self) {
        if let Some(filter) = &self.runtime_limit_filter {
            filter.finish();
        }
    }

    pub fn take_rows(&mut self, data_block: DataBlock) -> DataBlock {
        let rows = data_block.num_rows();
        debug_assert_ne!(self.take_remaining, 0);

        if self.take_remaining >= rows {
            self.take_remaining -= rows;
            if self.take_remaining == 0 {
                self.finish_scan();
            }
            return data_block;
        }

        let remaining = self.take_remaining;
        self.take_remaining = 0;
        self.finish_scan();
        data_block.slice(0..remaining)
    }

    pub fn skip_rows(&mut self, data_block: DataBlock) -> Option<DataBlock> {
        let rows = data_block.num_rows();

        if self.skip_remaining >= rows {
            self.skip_remaining -= rows;
            return None;
        }

        match MODE {
            OFFSET_AND_LIMIT => {
                let offset = self.skip_remaining;
                self.skip_remaining = 0;
                let length = std::cmp::min(self.take_remaining, rows - offset);
                self.take_remaining -= length;
                if self.take_remaining == 0 {
                    self.finish_scan();
                }
                Some(data_block.slice(offset..(offset + length)))
            }
            _ => {
                let offset = self.skip_remaining;
                self.skip_remaining = 0;
                Some(data_block.slice(offset..rows))
            }
        }
    }
}

#[async_trait::async_trait]
impl<const MODE: usize> Processor for TransformLimitImpl<MODE> {
    fn name(&self) -> String {
        match MODE {
            ONLY_LIMIT => "LimitTransform",
            ONLY_OFFSET => "OffsetTransform",
            OFFSET_AND_LIMIT => "OffsetAndLimitTransform",
            _ => unreachable!(),
        }
        .to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.finish_scan();
            self.input.finish();
            return Ok(Event::Finished);
        }

        if !self.output.can_push() {
            self.input.set_not_need_data();
            return Ok(Event::NeedConsume);
        }

        if let Some(data_block) = self.output_data_block.take() {
            if self.take_remaining == 0 && (MODE == ONLY_LIMIT || MODE == OFFSET_AND_LIMIT) {
                self.finish_scan();
                self.input.finish();
            }
            self.output.push_data(Ok(data_block));
            return Ok(Event::NeedConsume);
        }

        if self.take_remaining == 0 && (MODE == ONLY_LIMIT || MODE == OFFSET_AND_LIMIT) {
            self.finish_scan();
            self.input.finish();
            self.output.finish();
            return Ok(Event::Finished);
        }

        if self.skip_remaining == 0 && MODE == ONLY_OFFSET {
            if self.input.is_finished() {
                self.output.finish();
                return Ok(Event::Finished);
            }

            if !self.input.has_data() {
                self.input.set_need_data();
                return Ok(Event::NeedData);
            }

            self.output.push_data(self.input.pull_data().unwrap());
            return Ok(Event::NeedConsume);
        }

        if self.input_data_block.is_some() {
            return Ok(Event::Sync);
        }

        if self.input.is_finished() {
            self.output.finish();
            return Ok(Event::Finished);
        }

        if !self.input.has_data() {
            self.input.set_need_data();
            return Ok(Event::NeedData);
        }

        self.input_data_block = Some(self.input.pull_data().unwrap()?);
        Ok(Event::Sync)
    }

    fn process(&mut self) -> Result<()> {
        if let Some(data_block) = self.input_data_block.take() {
            self.output_data_block = match MODE {
                ONLY_OFFSET => self.skip_rows(data_block),
                ONLY_LIMIT => Some(self.take_rows(data_block)),
                OFFSET_AND_LIMIT if self.skip_remaining != 0 => self.skip_rows(data_block),
                OFFSET_AND_LIMIT => Some(self.take_rows(data_block)),
                _ => unreachable!(),
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use databend_common_catalog::runtime_filter_info::RuntimeScanFilter;
    use databend_common_pipeline::core::Event;
    use databend_common_pipeline::core::InputPort;
    use databend_common_pipeline::core::OutputPort;
    use databend_common_pipeline::core::port::connect;

    use super::*;

    #[test]
    fn limit_zero_finishes_runtime_scan_filter() {
        for offset in [0, 10] {
            let input = InputPort::create();
            let output = OutputPort::create();
            let downstream = InputPort::create();
            unsafe { connect(&downstream, &output) };
            downstream.set_need_data();

            let filter = Arc::new(RuntimeLimitFilter::new());
            let processor =
                TransformLimit::try_create(Some(0), offset, input, output, Some(filter.clone()));
            let mut processor = processor.unwrap();

            assert!(matches!(processor.event().unwrap(), Event::Finished));
            assert!(filter.finished());
        }
    }

    #[test]
    fn limit_finishes_runtime_scan_filter_immediately_on_reaching_zero() {
        let upstream = OutputPort::create();
        let input = InputPort::create();
        let output = OutputPort::create();
        let downstream = InputPort::create();
        unsafe {
            connect(&input, &upstream);
            connect(&downstream, &output);
        }
        downstream.set_need_data();

        let filter = Arc::new(RuntimeLimitFilter::with_limit(2));
        let mut processor =
            TransformLimit::try_create(Some(2), 0, input, output, Some(filter.clone())).unwrap();

        upstream.push_data(Ok(DataBlock::empty_with_rows(5)));
        assert!(matches!(processor.event().unwrap(), Event::Sync));
        processor.process().unwrap();

        // Filter must fire as soon as process() satisfies the limit, before downstream consumes.
        assert!(filter.finished());
        assert!(matches!(processor.event().unwrap(), Event::NeedConsume));
        assert!(upstream.is_finished());
        let block = downstream.pull_data().unwrap().unwrap();
        assert_eq!(block.num_rows(), 2);
    }
}
