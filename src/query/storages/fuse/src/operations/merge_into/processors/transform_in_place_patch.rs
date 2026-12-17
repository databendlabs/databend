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
use databend_common_expression::FunctionContext;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::PipeItem;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;

use crate::io::FieldLevelsCache;
use crate::operations::merge_into::mutator::BlockPatchTask;
use crate::operations::merge_into::mutator::ByteBudgetPermit;
use crate::operations::merge_into::mutator::InPlacePatchShared;
use crate::operations::merge_into::mutator::InPlacePrefetchedTask;
use crate::operations::merge_into::mutator::InPlaceUpdateSpec;
use crate::operations::merge_into::mutator::PatchSpec;

/// Pushes `data`, or keeps it in `pending` until the output takes it.
fn push_or_keep(output: &OutputPort, pending: &mut Option<DataBlock>, data: DataBlock) {
    if output.can_push() {
        output.push_data(Ok(data));
    } else {
        *pending = Some(data);
    }
}

/// Stage 1 of the in-place matched path: reads the files of the target block of each
/// [`BlockPatchTask`], within the prefetch budget, as `TransformMatchedBlockPrefetch` does.
pub struct TransformInPlacePrefetch {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    shared: Arc<InPlacePatchShared>,
    task: Option<BlockPatchTask>,
    output_data: Option<DataBlock>,
}

impl TransformInPlacePrefetch {
    pub fn into_pipe_item(shared: Arc<InPlacePatchShared>) -> PipeItem {
        let input = InputPort::create();
        let output = OutputPort::create();
        let processor = Self {
            input: input.clone(),
            output: output.clone(),
            shared,
            task: None,
            output_data: None,
        };
        PipeItem::create(
            ProcessorPtr::create(Box::new(processor)),
            vec![input],
            vec![output],
        )
    }
}

#[async_trait::async_trait]
impl Processor for TransformInPlacePrefetch {
    fn name(&self) -> String {
        "InPlacePrefetchWorker".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            // A prefetched task holds prefetch budget.
            self.task = None;
            self.output_data = None;
            self.input.finish();
            return Ok(Event::Finished);
        }
        if let Some(data) = self.output_data.take() {
            push_or_keep(&self.output, &mut self.output_data, data);
            return Ok(Event::NeedConsume);
        }
        if self.task.is_some() {
            return Ok(Event::Async);
        }
        if let Some(data) = self.input.pull_data() {
            self.task = Some(BlockPatchTask::try_from(data?)?);
            return Ok(Event::Async);
        }
        if self.input.is_finished() {
            self.output.finish();
            return Ok(Event::Finished);
        }
        self.input.set_need_data();
        Ok(Event::NeedData)
    }

    async fn async_process(&mut self) -> Result<()> {
        let task = self
            .task
            .take()
            .ok_or_else(|| ErrorCode::Internal("in-place prefetch worker has no async work"))?;
        let prefetched = self.shared.prefetch(task).await?;
        self.output_data = Some(DataBlock::empty_with_meta(Box::new(prefetched)));
        Ok(())
    }
}

enum PatchState {
    Consume,
    WaitUploadBudget(InPlacePrefetchedTask),
    Patch(InPlacePrefetchedTask, ByteBudgetPermit),
    Output(DataBlock),
}

/// Stage 2 of the in-place matched path: patches the target block of each
/// [`InPlacePrefetchedTask`] and hands the patched block to `TransformMatchedBlockUpload`, as
/// `TransformMatchedBlockMutation` does. The upload budget is taken before the patch, so the
/// upload stage always has the budget to drain. A block no row of which changes is not
/// uploaded.
pub struct TransformInPlacePatch {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    shared: Arc<InPlacePatchShared>,
    spec: PatchSpec,
    /// The field levels of the stored columns, computed once for all the blocks.
    field_levels: FieldLevelsCache,
    state: PatchState,
}

impl TransformInPlacePatch {
    pub fn try_into_pipe_item(
        shared: Arc<InPlacePatchShared>,
        spec: &InPlaceUpdateSpec,
        func_ctx: FunctionContext,
    ) -> Result<PipeItem> {
        let input = InputPort::create();
        let output = OutputPort::create();
        let processor = Self {
            input: input.clone(),
            output: output.clone(),
            spec: PatchSpec::try_create(spec, &shared.stored_types, func_ctx)?,
            field_levels: shared.field_levels_cache(),
            shared,
            state: PatchState::Consume,
        };
        Ok(PipeItem::create(
            ProcessorPtr::create(Box::new(processor)),
            vec![input],
            vec![output],
        ))
    }
}

#[async_trait::async_trait]
impl Processor for TransformInPlacePatch {
    fn name(&self) -> String {
        "InPlacePatchWorker".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            // Releases the budgets the task holds.
            self.state = PatchState::Consume;
            self.input.finish();
            return Ok(Event::Finished);
        }
        match std::mem::replace(&mut self.state, PatchState::Consume) {
            PatchState::Consume => {}
            state @ PatchState::WaitUploadBudget(_) => {
                self.state = state;
                return Ok(Event::Async);
            }
            state @ PatchState::Patch(..) => {
                self.state = state;
                return Ok(Event::Sync);
            }
            PatchState::Output(data) => {
                let mut pending = None;
                push_or_keep(&self.output, &mut pending, data);
                if let Some(data) = pending {
                    self.state = PatchState::Output(data);
                }
                return Ok(Event::NeedConsume);
            }
        }
        if let Some(data) = self.input.pull_data() {
            let task = InPlacePrefetchedTask::try_from(data?)?;
            let (budget, bytes) = self.shared.upload_budget_req(&task);
            self.state = match budget.try_acquire(bytes) {
                Some(permit) => PatchState::Patch(task, permit),
                None => PatchState::WaitUploadBudget(task),
            };
            return self.event();
        }
        if self.input.is_finished() {
            self.output.finish();
            return Ok(Event::Finished);
        }
        self.input.set_need_data();
        Ok(Event::NeedData)
    }

    fn process(&mut self) -> Result<()> {
        let PatchState::Patch(task, permit) =
            std::mem::replace(&mut self.state, PatchState::Consume)
        else {
            return Err(ErrorCode::Internal(
                "in-place patch worker has no synchronous work",
            ));
        };
        let upload = self
            .shared
            .patch(task, &self.spec, &mut self.field_levels, permit)?;
        if let Some(upload) = upload {
            self.state = PatchState::Output(DataBlock::empty_with_meta(Box::new(upload)));
        }
        Ok(())
    }

    async fn async_process(&mut self) -> Result<()> {
        let PatchState::WaitUploadBudget(task) =
            std::mem::replace(&mut self.state, PatchState::Consume)
        else {
            return Err(ErrorCode::Internal(
                "in-place patch worker has no async work",
            ));
        };
        let (budget, bytes) = self.shared.upload_budget_req(&task);
        let permit = budget.acquire(bytes).await?;
        self.state = PatchState::Patch(task, permit);
        Ok(())
    }
}
