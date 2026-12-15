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

use crate::operations::merge_into::mutator::BatchCompletion;
use crate::operations::merge_into::mutator::ByteBudgetPermit;
use crate::operations::merge_into::mutator::MatchedBlockMutationTask;
use crate::operations::merge_into::mutator::MatchedBlockPrefetchedTask;
use crate::operations::merge_into::mutator::MatchedBlockUploadTask;

fn pull_input(input: &InputPort) -> Result<DataBlock> {
    input.pull_data().ok_or_else(|| {
        ErrorCode::Internal("matched block worker input reported data but returned none")
    })?
}

fn wrap_pipe_item<P: Processor + 'static>(
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    processor: P,
) -> PipeItem {
    PipeItem::create(
        ProcessorPtr::create(Box::new(processor)),
        vec![input],
        vec![output],
    )
}

enum PrefetchState {
    Consume,
    Prefetch(MatchedBlockMutationTask),
    Output(DataBlock),
}

pub struct TransformMatchedBlockPrefetch {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    state: PrefetchState,
}

impl TransformMatchedBlockPrefetch {
    pub fn into_pipe_item() -> PipeItem {
        let input = InputPort::create();
        let output = OutputPort::create();
        let proc = Self {
            input: input.clone(),
            output: output.clone(),
            state: PrefetchState::Consume,
        };
        wrap_pipe_item(input, output, proc)
    }

    fn emit(&mut self, data: DataBlock) -> Event {
        if self.output.can_push() {
            self.output.push_data(Ok(data));
        } else {
            self.state = PrefetchState::Output(data);
        }
        Event::NeedConsume
    }
}

#[async_trait::async_trait]
impl Processor for TransformMatchedBlockPrefetch {
    fn name(&self) -> String {
        "MatchedBlockPrefetchWorker".to_string()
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
            PrefetchState::Prefetch(_) => return Ok(Event::Async),
            PrefetchState::Output(_) => {
                if !self.output.can_push() {
                    return Ok(Event::NeedConsume);
                }
                let PrefetchState::Output(data) =
                    std::mem::replace(&mut self.state, PrefetchState::Consume)
                else {
                    unreachable!()
                };
                self.output.push_data(Ok(data));
                return Ok(Event::NeedConsume);
            }
            PrefetchState::Consume => {}
        }

        if self.input.has_data() {
            let data = pull_input(&self.input)?;
            return match MatchedBlockMutationTask::try_from(data)?.try_take_without_io() {
                Ok(prefetched) => Ok(self.emit(DataBlock::empty_with_meta(Box::new(prefetched)))),
                Err(task) => {
                    self.state = PrefetchState::Prefetch(task);
                    Ok(Event::Async)
                }
            };
        }
        if self.input.is_finished() {
            self.output.finish();
            return Ok(Event::Finished);
        }
        self.input.set_need_data();
        Ok(Event::NeedData)
    }

    async fn async_process(&mut self) -> Result<()> {
        let PrefetchState::Prefetch(task) =
            std::mem::replace(&mut self.state, PrefetchState::Consume)
        else {
            return Err(ErrorCode::Internal(
                "matched block prefetch worker has no async work",
            ));
        };
        let prefetched = task.prefetch().await?;
        self.state = PrefetchState::Output(DataBlock::empty_with_meta(Box::new(prefetched)));
        Ok(())
    }
}

enum MutationState {
    Consume,
    WaitUploadBudget(MatchedBlockPrefetchedTask),
    Build(MatchedBlockPrefetchedTask, Option<ByteBudgetPermit>),
    Output(DataBlock),
}

pub struct TransformMatchedBlockMutation {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    state: MutationState,
}

impl TransformMatchedBlockMutation {
    pub fn into_pipe_item() -> PipeItem {
        let input = InputPort::create();
        let output = OutputPort::create();
        let proc = Self {
            input: input.clone(),
            output: output.clone(),
            state: MutationState::Consume,
        };
        wrap_pipe_item(input, output, proc)
    }

    fn emit(&mut self, data: DataBlock) -> Event {
        if self.output.can_push() {
            self.output.push_data(Ok(data));
        } else {
            self.state = MutationState::Output(data);
        }
        Event::NeedConsume
    }
}

#[async_trait::async_trait]
impl Processor for TransformMatchedBlockMutation {
    fn name(&self) -> String {
        "MatchedBlockMutationWorker".to_string()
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
            MutationState::WaitUploadBudget(_) => return Ok(Event::Async),
            MutationState::Build(_, _) => return Ok(Event::Sync),
            MutationState::Output(_) => {
                if !self.output.can_push() {
                    return Ok(Event::NeedConsume);
                }
                let MutationState::Output(data) =
                    std::mem::replace(&mut self.state, MutationState::Consume)
                else {
                    unreachable!()
                };
                self.output.push_data(Ok(data));
                return Ok(Event::NeedConsume);
            }
            MutationState::Consume => {}
        }

        if self.input.has_data() {
            let data = pull_input(&self.input)?;
            return match MatchedBlockPrefetchedTask::try_from(data)? {
                MatchedBlockPrefetchedTask::Log(logs, completion) => {
                    Ok(self.emit(DataBlock::empty_with_meta(Box::new(
                        MatchedBlockUploadTask::Log(logs, completion),
                    ))))
                }
                task => {
                    if let Some((budget, bytes)) = task.upload_budget_req()
                        && let Some(permit) = budget.try_acquire(bytes)
                    {
                        self.state = MutationState::Build(task, Some(permit));
                        return Ok(Event::Sync);
                    }
                    self.state = MutationState::WaitUploadBudget(task);
                    Ok(Event::Async)
                }
            };
        }
        if self.input.is_finished() {
            self.output.finish();
            return Ok(Event::Finished);
        }
        self.input.set_need_data();
        Ok(Event::NeedData)
    }

    fn process(&mut self) -> Result<()> {
        let MutationState::Build(task, permit) =
            std::mem::replace(&mut self.state, MutationState::Consume)
        else {
            return Err(ErrorCode::Internal(
                "matched block mutation worker has no synchronous work",
            ));
        };
        let upload = task.build_upload_task(permit)?;
        self.state = MutationState::Output(DataBlock::empty_with_meta(Box::new(upload)));
        Ok(())
    }

    async fn async_process(&mut self) -> Result<()> {
        let MutationState::WaitUploadBudget(task) =
            std::mem::replace(&mut self.state, MutationState::Consume)
        else {
            return Err(ErrorCode::Internal(
                "matched block mutation worker has no async work",
            ));
        };
        let permit = match task.upload_budget_req() {
            Some((budget, bytes)) => Some(budget.acquire(bytes).await?),
            None => None,
        };
        self.state = MutationState::Build(task, permit);
        Ok(())
    }
}

enum UploadState {
    Consume,
    Upload(MatchedBlockUploadTask),
    Output(DataBlock, BatchCompletion),
}

pub struct TransformMatchedBlockUpload {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    state: UploadState,
}

impl TransformMatchedBlockUpload {
    pub fn into_pipe_item() -> PipeItem {
        let input = InputPort::create();
        let output = OutputPort::create();
        let proc = Self {
            input: input.clone(),
            output: output.clone(),
            state: UploadState::Consume,
        };
        wrap_pipe_item(input, output, proc)
    }

    fn emit(&mut self, data: DataBlock, completion: BatchCompletion) -> Event {
        if self.output.can_push() {
            self.output.push_data(Ok(data));
            completion.complete();
        } else {
            self.state = UploadState::Output(data, completion);
        }
        Event::NeedConsume
    }
}

#[async_trait::async_trait]
impl Processor for TransformMatchedBlockUpload {
    fn name(&self) -> String {
        "MatchedBlockUploadWorker".to_string()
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
            UploadState::Upload(_) => return Ok(Event::Async),
            UploadState::Output(_, _) => {
                if !self.output.can_push() {
                    return Ok(Event::NeedConsume);
                }
                let UploadState::Output(data, completion) =
                    std::mem::replace(&mut self.state, UploadState::Consume)
                else {
                    unreachable!()
                };
                self.output.push_data(Ok(data));
                completion.complete();
                return Ok(Event::NeedConsume);
            }
            UploadState::Consume => {}
        }

        if self.input.has_data() {
            let data = pull_input(&self.input)?;
            return match MatchedBlockUploadTask::try_from(data)? {
                MatchedBlockUploadTask::Log(logs, completion) => {
                    Ok(self.emit(DataBlock::empty_with_meta(Box::new(logs)), completion))
                }
                task => {
                    self.state = UploadState::Upload(task);
                    Ok(Event::Async)
                }
            };
        }
        if self.input.is_finished() {
            self.output.finish();
            return Ok(Event::Finished);
        }
        self.input.set_need_data();
        Ok(Event::NeedData)
    }

    async fn async_process(&mut self) -> Result<()> {
        let UploadState::Upload(task) = std::mem::replace(&mut self.state, UploadState::Consume)
        else {
            return Err(ErrorCode::Internal(
                "matched block upload worker has no async work",
            ));
        };
        let (logs, completion) = task.write_down().await?;
        self.state = UploadState::Output(DataBlock::empty_with_meta(Box::new(logs)), completion);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;
    use std::time::Instant;

    use databend_common_pipeline::core::port::connect;
    use opendal::Operator;

    use super::*;
    use crate::operations::BlockMetaIndex;
    use crate::operations::common::MutationLogEntry;
    use crate::operations::common::MutationLogs;
    use crate::operations::merge_into::mutator::ByteBudget;
    use crate::operations::merge_into::mutator::MatchedMutationBatch;

    fn wire<P>(
        make: impl FnOnce(Arc<InputPort>, Arc<OutputPort>) -> P,
    ) -> (P, Arc<OutputPort>, Arc<InputPort>) {
        let (input, output) = (InputPort::create(), OutputPort::create());
        let (up, down) = (OutputPort::create(), InputPort::create());
        unsafe {
            connect(&input, &up);
            connect(&down, &output);
        }
        (make(input, output), up, down)
    }

    #[tokio::test]
    async fn test_three_stage_workers_upload_passthrough_and_errors() -> Result<()> {
        let op = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        let b = ByteBudget::new(8 * 1024);
        let batch = MatchedMutationBatch::new(1, Instant::now());
        let (mut p, up, down) = wire(|input, output| TransformMatchedBlockUpload {
            input,
            output,
            state: UploadState::Consume,
        });
        let t = MatchedBlockUploadTask::new_test_upload(
            op.clone(),
            "b.pq",
            "b.bf",
            b.try_acquire(4 * 1024),
            batch.clone(),
        );
        up.push_data(Ok(DataBlock::empty_with_meta(Box::new(t))));
        up.finish();
        down.set_need_data();
        assert!(matches!(p.event()?, Event::Async));
        p.async_process().await?;
        assert_eq!(b.0.available_permits(), 8);
        assert!(matches!(p.event()?, Event::NeedConsume));
        assert_eq!(batch.remaining.load(Ordering::Acquire), 0);
        assert!(down.pull_data().unwrap()?.get_owned_meta().is_some());
        assert!(matches!(p.event()?, Event::Finished));

        let (mut p2, up2, down2) = wire(|input, output| TransformMatchedBlockUpload {
            input,
            output,
            state: UploadState::Consume,
        });
        let b_err = MatchedMutationBatch::new(1, Instant::now());
        let et = MatchedBlockUploadTask::new_test_upload(
            op,
            "ok.pq",
            "d/",
            b.try_acquire(6 * 1024),
            b_err,
        );
        up2.push_data(Ok(DataBlock::empty_with_meta(Box::new(et))));
        down2.set_need_data();
        assert!(matches!(p2.event()?, Event::Async) && p2.async_process().await.is_err());
        assert_eq!(b.0.available_permits(), 8);

        let b_log = MatchedMutationBatch::new(1, Instant::now());
        let (mut pm, src, md) = wire(|input, output| TransformMatchedBlockMutation {
            input,
            output,
            state: MutationState::Consume,
        });
        let (mut pu, mu, sink) = wire(|input, output| TransformMatchedBlockUpload {
            input,
            output,
            state: UploadState::Consume,
        });
        let index = BlockMetaIndex {
            segment_idx: 1,
            block_idx: 2,
        };
        let logs = MutationLogs {
            entries: vec![MutationLogEntry::DeletedBlock { index }],
            logical_updated_rows: 4,
            logical_deleted_rows: 2,
        };
        let log = MatchedBlockPrefetchedTask::Log(logs, BatchCompletion(Some(b_log.clone())));
        src.push_data(Ok(DataBlock::empty_with_meta(Box::new(log))));
        src.finish();
        md.set_need_data();
        sink.set_need_data();
        assert!(matches!(pm.event()?, Event::NeedConsume));
        mu.push_data(md.pull_data().unwrap());
        mu.finish();
        assert!(matches!(pu.event()?, Event::NeedConsume));
        assert_eq!(b_log.remaining.load(Ordering::Acquire), 0);
        assert!(matches!(pm.event()?, Event::Finished) && matches!(pu.event()?, Event::Finished));

        let check_worker = |mut pw: Box<dyn Processor>,
                            expected_name: &str,
                            up: Arc<OutputPort>,
                            down: Arc<InputPort>| {
            assert_eq!(pw.name(), expected_name);
            down.set_need_data();
            up.push_data(Err(ErrorCode::StorageOther("s3 err")));
            assert_eq!(pw.event().unwrap_err().code(), ErrorCode::STORAGE_OTHER);
            up.push_data(Ok(DataBlock::empty()));
            assert_eq!(pw.event().unwrap_err().code(), ErrorCode::INTERNAL);
        };
        let (pw, up, down) = wire(|input, output| {
            Box::new(TransformMatchedBlockPrefetch {
                input,
                output,
                state: PrefetchState::Consume,
            }) as Box<dyn Processor>
        });
        check_worker(pw, "MatchedBlockPrefetchWorker", up, down);
        let (pw, up, down) = wire(|input, output| {
            Box::new(TransformMatchedBlockMutation {
                input,
                output,
                state: MutationState::Consume,
            }) as Box<dyn Processor>
        });
        check_worker(pw, "MatchedBlockMutationWorker", up, down);
        let (pw, up, down) = wire(|input, output| {
            Box::new(TransformMatchedBlockUpload {
                input,
                output,
                state: UploadState::Consume,
            }) as Box<dyn Processor>
        });
        check_worker(pw, "MatchedBlockUploadWorker", up, down);
        Ok(())
    }
}
