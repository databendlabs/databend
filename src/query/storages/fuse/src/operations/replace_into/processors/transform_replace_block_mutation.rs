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

use crate::operations::replace_into::mutator::KeyColumnsFetched;
use crate::operations::replace_into::mutator::KeyFetchOutcome;
use crate::operations::replace_into::mutator::KeyFilterOutcome;
use crate::operations::replace_into::mutator::PreparedReplaceUpload;
use crate::operations::replace_into::mutator::RemainColumnsFetched;
use crate::operations::replace_into::mutator::RemainFetchTask;
use crate::operations::replace_into::mutator::ReplaceBatchCompletion;
use crate::operations::replace_into::mutator::ReplaceBlockMutationTask;

enum State {
    Consume,
    /// Pure async I/O: bloom pruning + reading key column chunks.
    FetchKeys(ReplaceBlockMutationTask),
    /// Synchronous CPU on pipeline worker: decode key columns, hash & filter.
    FilterKeys(KeyColumnsFetched),
    /// Pure async I/O: reading remaining non-key column chunks.
    FetchRemain(RemainFetchTask),
    /// Synchronous CPU on pipeline worker: decode remain columns, merge, serialize block & indexes.
    BuildBlock(RemainColumnsFetched),
    /// Pure async I/O: upload serialized block & indexes.
    Upload(PreparedReplaceUpload),
    Output(DataBlock, ReplaceBatchCompletion),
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
            State::FetchKeys(_) | State::FetchRemain(_) | State::Upload(_) => {
                return Ok(Event::Async);
            }
            State::FilterKeys(_) | State::BuildBlock(_) => return Ok(Event::Sync),
            State::Output(_, _) => {
                if !self.output.can_push() {
                    return Ok(Event::NeedConsume);
                }
                let State::Output(data, completion) =
                    std::mem::replace(&mut self.state, State::Consume)
                else {
                    unreachable!()
                };
                self.output.push_data(Ok(data));
                completion.complete();
                return Ok(Event::NeedConsume);
            }
            State::Consume => {}
        }

        if self.input.has_data() {
            let data = self.input.pull_data().ok_or_else(|| {
                ErrorCode::Internal("replace block worker input reported data but returned none")
            })??;
            self.state = State::FetchKeys(ReplaceBlockMutationTask::try_from(data)?);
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
        match std::mem::replace(&mut self.state, State::Consume) {
            State::FilterKeys(fetched) => match fetched.filter_key_columns()? {
                KeyFilterOutcome::Skip(completion) => completion.complete(),
                KeyFilterOutcome::Log(logs, completion) => {
                    self.state =
                        State::Output(DataBlock::empty_with_meta(Box::new(logs)), completion);
                }
                KeyFilterOutcome::NeedRemain(task) => {
                    self.state = State::FetchRemain(task);
                }
                KeyFilterOutcome::Upload(upload) => {
                    self.state = State::Upload(upload);
                }
            },
            State::BuildBlock(fetched) => {
                let upload = fetched.merge_and_build()?;
                self.state = State::Upload(upload);
            }
            _ => {
                return Err(ErrorCode::Internal(
                    "replace block worker has no synchronous work",
                ));
            }
        }
        Ok(())
    }

    async fn async_process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.state, State::Consume) {
            State::FetchKeys(task) => match task.fetch_key_columns().await? {
                KeyFetchOutcome::Skip(completion) => completion.complete(),
                KeyFetchOutcome::DecodeKeys(fetched) => {
                    self.state = State::FilterKeys(fetched);
                }
            },
            State::FetchRemain(task) => {
                let fetched = task.fetch_remain_columns().await?;
                self.state = State::BuildBlock(fetched);
            }
            State::Upload(upload) => {
                let (logs, completion) = upload.write_down().await?;
                self.state = State::Output(DataBlock::empty_with_meta(Box::new(logs)), completion);
            }
            _ => {
                return Err(ErrorCode::Internal(
                    "replace block worker has no async work",
                ));
            }
        }
        Ok(())
    }
}
