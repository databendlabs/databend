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
use databend_storages_common_table_meta::meta::BlockMeta;

use crate::io::FieldLevelsCache;
use crate::operations::BlockMetaIndex;
use crate::operations::merge_into::mutator::BatchCompletion;
use crate::operations::merge_into::mutator::BlockPatchTask;
use crate::operations::merge_into::mutator::ByteBudgetPermit;
use crate::operations::merge_into::mutator::EvaluatedPatchDelta;
use crate::operations::merge_into::mutator::InPlacePatchShared;
use crate::operations::merge_into::mutator::InPlacePrefetchedBlock;
use crate::operations::merge_into::mutator::InPlacePrefetchedTask;
use crate::operations::merge_into::mutator::InPlaceUpdateSpec;
use crate::operations::merge_into::mutator::MatchedBlockUploadTask;
use crate::operations::merge_into::mutator::PatchSpec;
use crate::operations::merge_into::mutator::PayloadDeletePrecheck;
use crate::operations::merge_into::mutator::is_runs_covering_full_block;

/// Pushes `data`, or keeps it in `pending` until the output takes it.
fn push_or_keep(output: &OutputPort, pending: &mut Option<DataBlock>, data: DataBlock) {
    if output.can_push() {
        output.push_data(Ok(data));
    } else {
        *pending = Some(data);
    }
}

enum PrefetchState {
    Consume,
    ResolveAndFetch(BlockPatchTask),
    EvalPayloadDelete {
        index: BlockMetaIndex,
        block_meta: Arc<BlockMeta>,
        runs: Vec<DataBlock>,
    },
    FetchFiles {
        index: BlockMetaIndex,
        block_meta: Arc<BlockMeta>,
        runs: Vec<DataBlock>,
        pre_evaluated_delta: Option<EvaluatedPatchDelta>,
    },
    Output(DataBlock),
}

/// Stage 1 of the in-place matched path: resolves the target [`BlockMeta`] of each
/// [`BlockPatchTask`], short-circuits zero-IO full-block `DELETE`s (running any payload-only
/// predicate evaluation strictly on `Event::Sync` / `QueryWorkerPool`), and otherwise reads the
/// block files within the prefetch budget.
pub struct TransformInPlacePrefetch {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    shared: Arc<InPlacePatchShared>,
    delete_precheck: Option<PayloadDeletePrecheck>,
    state: PrefetchState,
}

impl TransformInPlacePrefetch {
    pub fn try_into_pipe_item(
        shared: Arc<InPlacePatchShared>,
        spec: &InPlaceUpdateSpec,
        func_ctx: FunctionContext,
    ) -> Result<PipeItem> {
        let input = InputPort::create();
        let output = OutputPort::create();
        let delete_precheck =
            PayloadDeletePrecheck::try_create(spec, &shared.stored_types, func_ctx)?;
        let processor = Self {
            input: input.clone(),
            output: output.clone(),
            shared,
            delete_precheck,
            state: PrefetchState::Consume,
        };
        Ok(PipeItem::create(
            ProcessorPtr::create(Box::new(processor)),
            vec![input],
            vec![output],
        ))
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
            // Releases any prefetched task budget.
            self.state = PrefetchState::Consume;
            self.input.finish();
            return Ok(Event::Finished);
        }
        match std::mem::replace(&mut self.state, PrefetchState::Consume) {
            PrefetchState::Consume => {}
            state @ (PrefetchState::ResolveAndFetch(_) | PrefetchState::FetchFiles { .. }) => {
                self.state = state;
                return Ok(Event::Async);
            }
            state @ PrefetchState::EvalPayloadDelete { .. } => {
                self.state = state;
                return Ok(Event::Sync);
            }
            PrefetchState::Output(data) => {
                let mut pending = None;
                push_or_keep(&self.output, &mut pending, data);
                if let Some(data) = pending {
                    self.state = PrefetchState::Output(data);
                }
                return Ok(Event::NeedConsume);
            }
        }
        if let Some(data) = self.input.pull_data() {
            self.state = PrefetchState::ResolveAndFetch(BlockPatchTask::try_from(data?)?);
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
        let PrefetchState::EvalPayloadDelete {
            index,
            block_meta,
            runs,
        } = std::mem::replace(&mut self.state, PrefetchState::Consume)
        else {
            return Err(ErrorCode::Internal(
                "in-place prefetch worker has no synchronous work",
            ));
        };
        let row_count = block_meta.row_count;
        match self.delete_precheck.as_ref() {
            Some(PayloadDeletePrecheck::AllPayloadDeletes(spec)) => {
                let capacity_hint = runs
                    .iter()
                    .map(DataBlock::num_rows)
                    .sum::<usize>()
                    .min(row_count as usize);
                let delta = EvaluatedPatchDelta::evaluate_runs(
                    row_count as usize,
                    capacity_hint,
                    spec,
                    runs,
                    |_, _| {
                        Err(ErrorCode::Internal(
                            "payload-only delete unexpectedly requested target column",
                        ))
                    },
                )?;
                if delta.deleted_count() as u64 == row_count {
                    let logs = self.shared.record_full_block_deleted_logs(index, row_count);
                    self.state = PrefetchState::Output(DataBlock::empty_with_meta(Box::new(
                        InPlacePrefetchedTask::Log(logs),
                    )));
                } else if !delta.is_empty() {
                    self.state = PrefetchState::FetchFiles {
                        index,
                        block_meta,
                        runs: Vec::new(),
                        pre_evaluated_delta: Some(delta),
                    };
                }
            }
            Some(PayloadDeletePrecheck::LeadingPayloadDeletes {
                wrap_row_id,
                payload_num_columns,
                mutators,
            }) => {
                if PayloadDeletePrecheck::leading_consumes_all_runs(
                    *wrap_row_id,
                    *payload_num_columns,
                    mutators,
                    &runs,
                )? {
                    let logs = self.shared.record_full_block_deleted_logs(index, row_count);
                    self.state = PrefetchState::Output(DataBlock::empty_with_meta(Box::new(
                        InPlacePrefetchedTask::Log(logs),
                    )));
                } else {
                    self.state = PrefetchState::FetchFiles {
                        index,
                        block_meta,
                        runs,
                        pre_evaluated_delta: None,
                    };
                }
            }
            _ => {
                return Err(ErrorCode::Internal(
                    "unexpected payload delete precheck state",
                ));
            }
        }
        Ok(())
    }

    async fn async_process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.state, PrefetchState::Consume) {
            PrefetchState::ResolveAndFetch(task) => {
                let (index, block_meta) = self.shared.resolve_target_block(task.prefix).await?;
                match self.delete_precheck.as_ref() {
                    Some(PayloadDeletePrecheck::Unconditional)
                        if is_runs_covering_full_block(block_meta.row_count, &task.runs) =>
                    {
                        let logs = self
                            .shared
                            .record_full_block_deleted_logs(index, block_meta.row_count);
                        self.state = PrefetchState::Output(DataBlock::empty_with_meta(Box::new(
                            InPlacePrefetchedTask::Log(logs),
                        )));
                        return Ok(());
                    }
                    Some(PayloadDeletePrecheck::AllPayloadDeletes(_))
                        if block_meta.row_count > 0
                            && task.runs.iter().map(DataBlock::num_rows).sum::<usize>() as u64
                                >= block_meta.row_count =>
                    {
                        self.state = PrefetchState::EvalPayloadDelete {
                            index,
                            block_meta,
                            runs: task.runs,
                        };
                        return Ok(());
                    }
                    Some(PayloadDeletePrecheck::LeadingPayloadDeletes { .. })
                        if is_runs_covering_full_block(block_meta.row_count, &task.runs) =>
                    {
                        self.state = PrefetchState::EvalPayloadDelete {
                            index,
                            block_meta,
                            runs: task.runs,
                        };
                        return Ok(());
                    }
                    _ => {}
                }
                let prefetched = self
                    .shared
                    .fetch_block_files(index, block_meta, task.runs, None)
                    .await?;
                self.state =
                    PrefetchState::Output(DataBlock::empty_with_meta(Box::new(prefetched)));
                Ok(())
            }
            PrefetchState::FetchFiles {
                index,
                block_meta,
                runs,
                pre_evaluated_delta,
            } => {
                let prefetched = self
                    .shared
                    .fetch_block_files(index, block_meta, runs, pre_evaluated_delta)
                    .await?;
                self.state =
                    PrefetchState::Output(DataBlock::empty_with_meta(Box::new(prefetched)));
                Ok(())
            }
            _ => Err(ErrorCode::Internal(
                "in-place prefetch worker has no async work",
            )),
        }
    }
}

enum PatchState {
    Consume,
    WaitUploadBudget(Box<InPlacePrefetchedBlock>),
    Patch(Box<InPlacePrefetchedBlock>, ByteBudgetPermit),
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
            match InPlacePrefetchedTask::try_from(data?)? {
                InPlacePrefetchedTask::Log(logs) => {
                    let upload = MatchedBlockUploadTask::Log(logs, BatchCompletion(None));
                    self.state = PatchState::Output(DataBlock::empty_with_meta(Box::new(upload)));
                }
                InPlacePrefetchedTask::Patch(block) => {
                    let (budget, bytes) = self.shared.upload_budget_req(&block);
                    self.state = match budget.try_acquire(bytes) {
                        Some(permit) => PatchState::Patch(block, permit),
                        None => PatchState::WaitUploadBudget(block),
                    };
                }
            }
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
            .patch(*task, &self.spec, &mut self.field_levels, permit)?;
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
