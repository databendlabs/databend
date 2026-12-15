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

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::PipeItem;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;

use crate::operations::replace_into::mutator::ReplaceBlockMutationTask;

enum State {
    Consume,
    Running(ReplaceBlockMutationTask),
    Output(DataBlock),
}

pub struct TransformReplaceBlockMutation {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    state: State,
}

impl TransformReplaceBlockMutation {
    pub fn into_pipe_item() -> PipeItem {
        let input = InputPort::create();
        let output = OutputPort::create();
        let processor = Box::new(Self {
            input: input.clone(),
            output: output.clone(),
            state: State::Consume,
        });
        PipeItem::create(ProcessorPtr::create(processor), vec![input], vec![output])
    }
}

#[async_trait::async_trait]
impl Processor for TransformReplaceBlockMutation {
    fn name(&self) -> String {
        "ReplaceBlockMutationWorker".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.input.finish();
            return Ok(Event::Finished);
        }
        match &self.state {
            State::Running(task) if task.is_sync() => return Ok(Event::Sync),
            State::Running(task) if !task.is_done() => return Ok(Event::Async),
            State::Running(_) => self.state = State::Consume,
            State::Output(_) => {
                if !self.output.can_push() {
                    return Ok(Event::NeedConsume);
                }
                let State::Output(data) = std::mem::replace(&mut self.state, State::Consume) else {
                    unreachable!()
                };
                self.output.push_data(Ok(data));
                return Ok(Event::NeedConsume);
            }
            State::Consume => {}
        }

        if self.input.has_data() {
            let data = self.input.pull_data().ok_or_else(|| {
                ErrorCode::Internal("replace block worker input reported data but returned none")
            })??;
            self.state = State::Running(ReplaceBlockMutationTask::try_from(data)?);
            return Ok(Event::Async);
        }
        if self.input.is_finished() {
            self.output.finish();
            return Ok(Event::Finished);
        }
        self.input.set_need_data();
        Ok(Event::NeedData)
    }

    fn process(&mut self) -> Result<()> {
        let State::Running(task) = &mut self.state else {
            return Err(ErrorCode::Internal(
                "replace block worker has no synchronous work",
            ));
        };
        if let Some(logs) = task.step_sync()? {
            self.state = State::Output(DataBlock::empty_with_meta(Box::new(logs)));
        } else if task.is_done() {
            self.state = State::Consume;
        }
        Ok(())
    }

    async fn async_process(&mut self) -> Result<()> {
        let State::Running(task) = &mut self.state else {
            return Err(ErrorCode::Internal(
                "replace block worker has no async work",
            ));
        };
        if let Some(logs) = task.step_async().await? {
            self.state = State::Output(DataBlock::empty_with_meta(Box::new(logs)));
        } else if task.is_done() {
            self.state = State::Consume;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use databend_common_pipeline::core::port::connect;

    use super::*;

    fn create_worker() -> (
        TransformReplaceBlockMutation,
        Arc<OutputPort>,
        Arc<InputPort>,
    ) {
        let (input, output) = (InputPort::create(), OutputPort::create());
        let (up, down) = (OutputPort::create(), InputPort::create());
        unsafe {
            connect(&input, &up);
            connect(&down, &output);
        }
        (
            TransformReplaceBlockMutation {
                input,
                output,
                state: State::Consume,
            },
            up,
            down,
        )
    }

    #[tokio::test]
    async fn test_replace_worker_boundaries_empty_early_finish_and_invalid_state() -> Result<()> {
        let (mut worker, up, down) = create_worker();
        down.set_need_data();
        assert!(matches!(worker.event()?, Event::NeedData));
        assert!(worker.process().is_err());
        assert!(worker.async_process().await.is_err());
        up.finish();
        assert!(matches!(worker.event()?, Event::Finished));
        assert!(down.is_finished());

        let (mut worker, up, down) = create_worker();
        down.finish();
        assert!(matches!(worker.event()?, Event::Finished));
        assert!(up.is_finished());

        let (mut worker, up, down) = create_worker();
        down.set_need_data();
        up.push_data(Ok(DataBlock::empty()));
        assert!(worker.event().is_err());
        Ok(())
    }
}
