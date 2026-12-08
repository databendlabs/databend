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

enum PrefetchState {
    Consume,
    Prefetch(MatchedBlockMutationTask),
    Output(DataBlock),
}

/// Stage 1: Bounded async read-ahead worker for CoW block rewrites.
/// Overlaps coalesced full-block S3 GETs with downstream CPU decode/filter/encode while
/// enforcing a shared compressed-byte budget so wide blocks cannot exhaust memory.
pub struct TransformMatchedBlockPrefetch {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    state: PrefetchState,
}

impl TransformMatchedBlockPrefetch {
    pub fn into_pipe_item() -> PipeItem {
        let input = InputPort::create();
        let output = OutputPort::create();
        let processor = Box::new(Self {
            input: input.clone(),
            output: output.clone(),
            state: PrefetchState::Consume,
        });
        PipeItem::create(ProcessorPtr::create(processor), vec![input], vec![output])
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
            let data = self.input.pull_data().ok_or_else(|| {
                ErrorCode::Internal("matched block prefetch input reported data but returned none")
            })??;
            let task = MatchedBlockMutationTask::try_from(data)?;
            match task.try_take_without_io() {
                Ok(prefetched) => {
                    let out = DataBlock::empty_with_meta(Box::new(prefetched));
                    if self.output.can_push() {
                        self.output.push_data(Ok(out));
                    } else {
                        self.state = PrefetchState::Output(out);
                    }
                    return Ok(Event::NeedConsume);
                }
                Err(task) => {
                    self.state = PrefetchState::Prefetch(task);
                    return Ok(Event::Async);
                }
            }
        }
        if self.input.is_finished() {
            self.output.finish();
            return Ok(Event::Finished);
        }
        self.input.set_need_data();
        Ok(Event::NeedData)
    }

    fn process(&mut self) -> Result<()> {
        Err(ErrorCode::Internal(
            "matched block prefetch worker has no synchronous work",
        ))
    }

    async fn async_process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.state, PrefetchState::Consume) {
            PrefetchState::Prefetch(task) => {
                let prefetched = task.prefetch().await?;
                self.state =
                    PrefetchState::Output(DataBlock::empty_with_meta(Box::new(prefetched)));
                Ok(())
            }
            _ => Err(ErrorCode::Internal(
                "matched block prefetch worker has no async work",
            )),
        }
    }
}

enum State {
    Consume,
    WaitUploadBudget(MatchedBlockPrefetchedTask),
    Build(MatchedBlockPrefetchedTask, Option<ByteBudgetPermit>),
    Output(DataBlock),
}

/// Stage 2: CPU worker for CoW block rewrites.
/// Decodes prefetched column chunks synchronously on the pipeline CPU pool (immediately
/// releasing the compressed read buffer and prefetch permit), filters surviving rows, and
/// encodes the replacement Parquet + Bloom index buffers before handing off to Stage 3.
pub struct TransformMatchedBlockMutation {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    state: State,
}

impl TransformMatchedBlockMutation {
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
            State::WaitUploadBudget(_) => return Ok(Event::Async),
            State::Build(_, _) => return Ok(Event::Sync),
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
                ErrorCode::Internal("matched block worker input reported data but returned none")
            })??;
            let task = MatchedBlockPrefetchedTask::try_from(data)?;
            match task.try_into_log_upload_task() {
                Ok(upload_task) => {
                    let out = DataBlock::empty_with_meta(Box::new(upload_task));
                    if self.output.can_push() {
                        self.output.push_data(Ok(out));
                    } else {
                        self.state = State::Output(out);
                    }
                    return Ok(Event::NeedConsume);
                }
                Err(task) => {
                    if let Some(permit) = task.try_acquire_upload_budget() {
                        self.state = State::Build(task, Some(permit));
                        return Ok(Event::Sync);
                    }
                    self.state = State::WaitUploadBudget(task);
                    return Ok(Event::Async);
                }
            }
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
            State::Build(task, upload_permit) => {
                let upload_task = task.build_upload_task(upload_permit)?;
                self.state = State::Output(DataBlock::empty_with_meta(Box::new(upload_task)));
                Ok(())
            }
            _ => Err(ErrorCode::Internal(
                "matched block worker has no synchronous work",
            )),
        }
    }

    async fn async_process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.state, State::Consume) {
            State::WaitUploadBudget(task) => {
                let permit = task.acquire_upload_budget().await?;
                self.state = State::Build(task, permit);
                Ok(())
            }
            _ => Err(ErrorCode::Internal(
                "matched block worker has no async work",
            )),
        }
    }
}

enum UploadState {
    Consume,
    Upload(MatchedBlockUploadTask),
    Output(DataBlock, BatchCompletion),
}

/// Stage 3: High-concurrency async upload worker for pre-serialized CoW replacement blocks.
/// Decoupling S3 PUT latency (both `.parquet` and `.bf` Bloom index uploads) from CPU block
/// decode/re-encode keeps all `max_threads` CPU workers saturated while capping in-flight
/// memory via `upload_budget`.
pub struct TransformMatchedBlockUpload {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    state: UploadState,
}

impl TransformMatchedBlockUpload {
    pub fn into_pipe_item() -> PipeItem {
        let input = InputPort::create();
        let output = OutputPort::create();
        let processor = Box::new(Self {
            input: input.clone(),
            output: output.clone(),
            state: UploadState::Consume,
        });
        PipeItem::create(ProcessorPtr::create(processor), vec![input], vec![output])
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
            let data = self.input.pull_data().ok_or_else(|| {
                ErrorCode::Internal("matched block upload input reported data but returned none")
            })??;
            let task = MatchedBlockUploadTask::try_from(data)?;
            match task.try_take_log() {
                Ok((logs, completion)) => {
                    let out = DataBlock::empty_with_meta(Box::new(logs));
                    if self.output.can_push() {
                        self.output.push_data(Ok(out));
                        completion.complete();
                    } else {
                        self.state = UploadState::Output(out, completion);
                    }
                    return Ok(Event::NeedConsume);
                }
                Err(task) => {
                    self.state = UploadState::Upload(task);
                    return Ok(Event::Async);
                }
            }
        }
        if self.input.is_finished() {
            self.output.finish();
            return Ok(Event::Finished);
        }
        self.input.set_need_data();
        Ok(Event::NeedData)
    }

    fn process(&mut self) -> Result<()> {
        Err(ErrorCode::Internal(
            "matched block upload worker has no synchronous work",
        ))
    }

    async fn async_process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.state, UploadState::Consume) {
            UploadState::Upload(task) => {
                let (logs, completion) = task.write_down().await?;
                self.state =
                    UploadState::Output(DataBlock::empty_with_meta(Box::new(logs)), completion);
                Ok(())
            }
            _ => Err(ErrorCode::Internal(
                "matched block upload worker has no async work",
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use databend_common_expression::BlockMetaInfoDowncast;
    use databend_common_pipeline::core::port::connect;
    use databend_storages_common_table_meta::meta::BlockMeta;
    use databend_storages_common_table_meta::meta::Compression;
    use opendal::Buffer;
    use opendal::Operator;
    use opendal::services::Fs;
    use opendal::services::Memory;

    use super::*;
    use crate::io::BlockSerialization;
    use crate::io::block_index::PendingBlockIndexOutput;
    use crate::io::block_index::PendingBloomIndex;
    use crate::io::block_index::PendingIndexFile;
    use crate::operations::BlockMetaIndex;
    use crate::operations::common::MutationLogEntry;
    use crate::operations::common::MutationLogs;
    use crate::operations::merge_into::mutator::ByteBudget;
    use crate::operations::merge_into::mutator::MatchedMutationBatch;

    fn make_serialized(
        block_path: &str,
        block_bytes: &[u8],
        bloom_path: &str,
        bloom_bytes: &[u8],
    ) -> BlockSerialization {
        let block_meta = BlockMeta::new(
            8,
            128,
            block_bytes.len() as u64,
            HashMap::new(),
            HashMap::new(),
            None,
            (block_path.to_string(), 1),
            Some((bloom_path.to_string(), 1)),
            bloom_bytes.len() as u64,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Compression::Zstd,
            None,
        );
        BlockSerialization {
            block_raw_data: Buffer::from(block_bytes.to_vec()),
            block_meta,
            block_indexes: PendingBlockIndexOutput {
                bloom: Some(PendingBloomIndex {
                    file: PendingIndexFile {
                        location: (bloom_path.to_string(), 1),
                        data: Buffer::from(bloom_bytes.to_vec()),
                    },
                    ngram_size: None,
                    column_distinct_count: HashMap::new(),
                }),
                ..Default::default()
            },
            virtual_column_state: None,
            path_statistics: None,
            column_hlls: None,
            column_top_n: None,
        }
    }

    #[tokio::test]
    async fn test_upload_worker_async_parquet_bloom_and_permit_release() -> Result<()> {
        let op = Operator::new(Memory::default()).unwrap().finish();
        let budget = ByteBudget::new(8 * 1024);
        let permit = budget.try_acquire(4 * 1024).unwrap();
        assert_eq!(budget.available_units(), 4);

        let batch = MatchedMutationBatch::new_for_test(1);
        let task = MatchedBlockUploadTask::new_test_upload(
            op.clone(),
            BlockMetaIndex {
                segment_idx: 2,
                block_idx: 5,
            },
            make_serialized("b.parquet", b"parquet-data", "b.bf", b"bloom-data"),
            8,
            3,
            1,
            Some(permit),
            batch.clone(),
        );

        let upstream = OutputPort::create();
        let downstream = InputPort::create();
        let input = InputPort::create();
        let output = OutputPort::create();
        unsafe {
            connect(&input, &upstream);
            connect(&downstream, &output);
        }
        let mut worker = TransformMatchedBlockUpload {
            input,
            output,
            state: UploadState::Consume,
        };

        upstream.push_data(Ok(DataBlock::empty_with_meta(Box::new(task))));
        upstream.finish();
        downstream.set_need_data();

        assert!(matches!(worker.event()?, Event::Async));
        worker.async_process().await?;
        // Upload permit is released as soon as the async upload completes.
        assert_eq!(budget.available_units(), 8);

        assert!(matches!(worker.event()?, Event::NeedConsume));
        assert_eq!(batch.remaining_for_test(), 0);
        let out = downstream.pull_data().unwrap()?;
        let logs = MutationLogs::downcast_from(out.get_owned_meta().unwrap()).unwrap();
        assert_eq!(logs.logical_updated_rows, 3);
        assert_eq!(logs.logical_deleted_rows, 1);
        assert_eq!(logs.entries.len(), 1);
        assert!(matches!(logs.entries[0], MutationLogEntry::ReplacedBlock {
            index: BlockMetaIndex {
                segment_idx: 2,
                block_idx: 5
            },
            ..
        }));
        assert_eq!(
            op.read("b.parquet").await.unwrap().to_vec(),
            b"parquet-data"
        );
        assert_eq!(op.read("b.bf").await.unwrap().to_vec(), b"bloom-data");
        assert!(matches!(worker.event()?, Event::Finished));
        Ok(())
    }

    #[tokio::test]
    async fn test_upload_worker_error_propagates_and_releases_permit() -> Result<()> {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir(tmp.path().join("conflict_bloom")).unwrap();
        let op = Operator::new(Fs::default().root(tmp.path().to_str().unwrap()))
            .unwrap()
            .finish();

        let budget = ByteBudget::new(8 * 1024);
        let permit = budget.try_acquire(6 * 1024).unwrap();
        assert_eq!(budget.available_units(), 2);

        let batch = MatchedMutationBatch::new_for_test(1);
        let task = MatchedBlockUploadTask::new_test_upload(
            op,
            BlockMetaIndex {
                segment_idx: 0,
                block_idx: 0,
            },
            make_serialized("ok.parquet", b"parquet", "conflict_bloom", b"bloom"),
            8,
            1,
            0,
            Some(permit),
            batch,
        );

        let upstream = OutputPort::create();
        let downstream = InputPort::create();
        let input = InputPort::create();
        let output = OutputPort::create();
        unsafe {
            connect(&input, &upstream);
            connect(&downstream, &output);
        }
        let mut worker = TransformMatchedBlockUpload {
            input,
            output,
            state: UploadState::Consume,
        };

        upstream.push_data(Ok(DataBlock::empty_with_meta(Box::new(task))));
        downstream.set_need_data();

        assert!(matches!(worker.event()?, Event::Async));
        assert!(worker.async_process().await.is_err());
        // Failed upload must never leak its memory-budget permit.
        assert_eq!(budget.available_units(), 8);
        Ok(())
    }

    #[test]
    fn test_mutation_and_upload_log_passthrough_without_async() -> Result<()> {
        let batch = MatchedMutationBatch::new_for_test(1);
        let prefetched = MatchedBlockPrefetchedTask::new_test_log(
            MutationLogEntry::DeletedBlock {
                index: BlockMetaIndex {
                    segment_idx: 1,
                    block_idx: 2,
                },
            },
            4,
            2,
            batch.clone(),
        );

        let src = OutputPort::create();
        let mut_in = InputPort::create();
        let mut_out = OutputPort::create();
        let up_in = InputPort::create();
        let up_out = OutputPort::create();
        let sink = InputPort::create();
        unsafe {
            connect(&mut_in, &src);
            connect(&up_in, &mut_out);
            connect(&sink, &up_out);
        }

        let mut mutation_worker = TransformMatchedBlockMutation {
            input: mut_in,
            output: mut_out,
            state: State::Consume,
        };
        let mut upload_worker = TransformMatchedBlockUpload {
            input: up_in,
            output: up_out,
            state: UploadState::Consume,
        };

        src.push_data(Ok(DataBlock::empty_with_meta(Box::new(prefetched))));
        src.finish();
        sink.set_need_data();
        assert!(matches!(upload_worker.event()?, Event::NeedData));

        // Log task passes through Stage 2 and Stage 3 without scheduling Sync/Async work.
        assert!(matches!(mutation_worker.event()?, Event::NeedConsume));
        assert!(matches!(upload_worker.event()?, Event::NeedConsume));
        assert_eq!(batch.remaining_for_test(), 0);

        let out = sink.pull_data().unwrap()?;
        let logs = MutationLogs::downcast_from(out.get_owned_meta().unwrap()).unwrap();
        assert_eq!(logs.logical_updated_rows, 4);
        assert_eq!(logs.logical_deleted_rows, 2);
        assert!(matches!(logs.entries.as_slice(), [
            MutationLogEntry::DeletedBlock {
                index: BlockMetaIndex {
                    segment_idx: 1,
                    block_idx: 2
                }
            }
        ]));
        assert!(matches!(mutation_worker.event()?, Event::Finished));
        assert!(matches!(upload_worker.event()?, Event::Finished));
        Ok(())
    }

    #[test]
    fn test_processors_propagate_upstream_and_metadata_errors() {
        for stage in 0..3 {
            let src = OutputPort::create();
            let input = InputPort::create();
            let output = OutputPort::create();
            let sink = InputPort::create();
            unsafe {
                connect(&input, &src);
                connect(&sink, &output);
            }
            sink.set_need_data();
            let mut proc: Box<dyn Processor> = match stage {
                0 => Box::new(TransformMatchedBlockPrefetch {
                    input,
                    output,
                    state: PrefetchState::Consume,
                }),
                1 => Box::new(TransformMatchedBlockMutation {
                    input,
                    output,
                    state: State::Consume,
                }),
                _ => Box::new(TransformMatchedBlockUpload {
                    input,
                    output,
                    state: UploadState::Consume,
                }),
            };

            // Upstream error propagates directly.
            src.push_data(Err(ErrorCode::StorageOther("injected s3 error")));
            let err = proc.event().unwrap_err();
            assert_eq!(err.code(), ErrorCode::STORAGE_OTHER);

            // Missing metadata returns an internal error cleanly.
            src.push_data(Ok(DataBlock::empty()));
            let err = proc.event().unwrap_err();
            assert_eq!(err.code(), ErrorCode::INTERNAL);
        }
    }
}
