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

#[derive(Copy, Clone)]
enum StageKind {
    Prefetch,
    Mutation,
    Upload,
}

enum State {
    Consume,
    Prefetch(MatchedBlockMutationTask),
    WaitUploadBudget(MatchedBlockPrefetchedTask),
    Build(MatchedBlockPrefetchedTask, Option<ByteBudgetPermit>),
    Upload(MatchedBlockUploadTask),
    Output(DataBlock, Option<BatchCompletion>),
}

pub struct TransformMatchedBlockPrefetch;
pub struct TransformMatchedBlockUpload;

impl TransformMatchedBlockPrefetch {
    pub fn into_pipe_item() -> PipeItem {
        TransformMatchedBlockMutation::into_pipe_item_with(StageKind::Prefetch)
    }
}
impl TransformMatchedBlockUpload {
    pub fn into_pipe_item() -> PipeItem {
        TransformMatchedBlockMutation::into_pipe_item_with(StageKind::Upload)
    }
}

pub struct TransformMatchedBlockMutation {
    kind: StageKind,
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    state: State,
}

impl TransformMatchedBlockMutation {
    pub fn into_pipe_item() -> PipeItem {
        Self::into_pipe_item_with(StageKind::Mutation)
    }

    fn into_pipe_item_with(kind: StageKind) -> PipeItem {
        let input = InputPort::create();
        let output = OutputPort::create();
        let processor = Box::new(Self {
            kind,
            input: input.clone(),
            output: output.clone(),
            state: State::Consume,
        });
        PipeItem::create(ProcessorPtr::create(processor), vec![input], vec![output])
    }

    fn emit(&mut self, data: DataBlock, completion: Option<BatchCompletion>) -> Event {
        if self.output.can_push() {
            self.output.push_data(Ok(data));
            if let Some(c) = completion {
                c.complete();
            }
        } else {
            self.state = State::Output(data, completion);
        }
        Event::NeedConsume
    }
}

#[async_trait::async_trait]
impl Processor for TransformMatchedBlockMutation {
    fn name(&self) -> String {
        match self.kind {
            StageKind::Prefetch => "MatchedBlockPrefetchWorker",
            StageKind::Mutation => "MatchedBlockMutationWorker",
            StageKind::Upload => "MatchedBlockUploadWorker",
        }
        .to_string()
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
            State::Prefetch(_) | State::WaitUploadBudget(_) | State::Upload(_) => {
                return Ok(Event::Async);
            }
            State::Build(_, _) => return Ok(Event::Sync),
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
                if let Some(completion) = completion {
                    completion.complete();
                }
                return Ok(Event::NeedConsume);
            }
            State::Consume => {}
        }

        if self.input.has_data() {
            let data = self.input.pull_data().ok_or_else(|| {
                ErrorCode::Internal("matched block worker input reported data but returned none")
            })??;
            return match self.kind {
                StageKind::Prefetch => {
                    match MatchedBlockMutationTask::try_from(data)?.try_take_without_io() {
                        Ok(p) => Ok(self.emit(DataBlock::empty_with_meta(Box::new(p)), None)),
                        Err(t) => {
                            self.state = State::Prefetch(t);
                            Ok(Event::Async)
                        }
                    }
                }
                StageKind::Mutation => match MatchedBlockPrefetchedTask::try_from(data)? {
                    MatchedBlockPrefetchedTask::Log(l, c) => Ok(self.emit(
                        DataBlock::empty_with_meta(Box::new(MatchedBlockUploadTask::Log(l, c))),
                        None,
                    )),
                    t => {
                        if let Some((b, bytes)) = t.upload_budget_req()
                            && let Some(p) = b.try_acquire(bytes)
                        {
                            self.state = State::Build(t, Some(p));
                            return Ok(Event::Sync);
                        }
                        self.state = State::WaitUploadBudget(t);
                        Ok(Event::Async)
                    }
                },
                StageKind::Upload => match MatchedBlockUploadTask::try_from(data)? {
                    MatchedBlockUploadTask::Log(l, c) => {
                        Ok(self.emit(DataBlock::empty_with_meta(Box::new(l)), Some(c)))
                    }
                    t => {
                        self.state = State::Upload(t);
                        Ok(Event::Async)
                    }
                },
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
        match std::mem::replace(&mut self.state, State::Consume) {
            State::Build(task, permit) => {
                let upload = task.build_upload_task(permit)?;
                self.state = State::Output(DataBlock::empty_with_meta(Box::new(upload)), None);
                Ok(())
            }
            _ => Err(ErrorCode::Internal(
                "matched block worker has no synchronous work",
            )),
        }
    }

    async fn async_process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.state, State::Consume) {
            State::Prefetch(task) => {
                let p = task.prefetch().await?;
                self.state = State::Output(DataBlock::empty_with_meta(Box::new(p)), None);
            }
            State::WaitUploadBudget(task) => {
                let permit = match task.upload_budget_req() {
                    Some((b, bytes)) => Some(b.acquire(bytes).await?),
                    None => None,
                };
                self.state = State::Build(task, permit);
            }
            State::Upload(task) => {
                let (logs, completion) = task.write_down().await?;
                self.state =
                    State::Output(DataBlock::empty_with_meta(Box::new(logs)), Some(completion));
            }
            _ => {
                return Err(ErrorCode::Internal(
                    "matched block worker has no async work",
                ));
            }
        }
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

    fn wired(
        kind: StageKind,
    ) -> (
        TransformMatchedBlockMutation,
        Arc<OutputPort>,
        Arc<InputPort>,
    ) {
        let (input, output) = (InputPort::create(), OutputPort::create());
        let (up, down) = (OutputPort::create(), InputPort::create());
        unsafe {
            connect(&input, &up);
            connect(&down, &output);
        }
        let state = State::Consume;
        (
            TransformMatchedBlockMutation {
                kind,
                input,
                output,
                state,
            },
            up,
            down,
        )
    }

    #[tokio::test]
    async fn test_three_stage_workers_upload_passthrough_and_errors() -> Result<()> {
        let op = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        let b = ByteBudget::new(8 * 1024);
        let batch = MatchedMutationBatch::new(1, Instant::now());
        let (mut p, up, down) = wired(StageKind::Upload);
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

        let (mut p2, up2, down2) = wired(StageKind::Upload);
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
        let (mut pm, src, md) = wired(StageKind::Mutation);
        let (mut pu, mu, sink) = wired(StageKind::Upload);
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

        for kind in [StageKind::Prefetch, StageKind::Mutation, StageKind::Upload] {
            let (mut pw, up, down) = wired(kind);
            down.set_need_data();
            up.push_data(Err(ErrorCode::StorageOther("s3 err")));
            assert_eq!(pw.event().unwrap_err().code(), ErrorCode::STORAGE_OTHER);
            up.push_data(Ok(DataBlock::empty()));
            assert_eq!(pw.event().unwrap_err().code(), ErrorCode::INTERNAL);
        }
        Ok(())
    }
}
