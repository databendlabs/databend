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
use std::collections::HashSet;
use std::collections::VecDeque;
use std::fmt::Debug;
use std::fmt::Formatter;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;

use ahash::AHashMap;
use databend_common_base::runtime::GlobalIORuntime;
use databend_common_catalog::plan::build_origin_block_row_num;
use databend_common_catalog::plan::gen_mutation_stream_meta;
use databend_common_catalog::plan::split_prefix;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_expression::local_block_meta_serde;
use databend_common_metrics::storage::*;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::PipeItem;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_storage::MutationStatus;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::SegmentInfo;
use futures::FutureExt;
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use parking_lot::Mutex;
use tokio::sync::OnceCell;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use crate::io::BlockReadResult;
use crate::operations::BlockMetaIndex;
use crate::operations::common::MutationLogEntry;
use crate::operations::common::MutationLogs;
use crate::operations::merge_into::mutator::BlockPatch;
use crate::operations::merge_into::mutator::MatchedAggregatorConfig;
use crate::operations::merge_into::mutator::PatchSpec;
use crate::operations::merge_into::mutator::PatchedBlock;
use crate::operations::merge_into::mutator::serialize_resorted_block;
use crate::operations::merge_into::mutator::serialize_rewritten_block;
use crate::operations::merge_into::mutator::start_prefix;
use crate::operations::merge_into::mutator::write_rewritten_block;
use crate::operations::mutation::SegmentIndex;

/// The target blocks a patcher reads ahead of the one it patches.
const READS_PER_PATCHER: usize = 4;
/// The patched blocks a patcher writes while it patches the next one.
const WRITES_PER_PATCHER: usize = 4;
/// The bytes of target block files the patchers of a query hold, per patcher, from the start
/// of the read of a block to the end of the write of its patched block. A block counts with at
/// most this size, so that each patcher can hold a block of any size.
const IO_BYTES_PER_PATCHER: usize = 32 * 1024 * 1024;

/// The matched rows of one target block, as payload blocks with `_row_id` at position 0.
pub struct BlockPatchTask {
    pub prefix: u64,
    pub runs: Vec<DataBlock>,
}

impl BlockPatchTask {
    pub(crate) fn into_block(self) -> DataBlock {
        DataBlock::empty_with_meta(Box::new(self))
    }

    fn try_from(data: DataBlock) -> Result<Self> {
        data.get_owned_meta()
            .and_then(Self::downcast_from)
            .ok_or_else(|| ErrorCode::Internal("in-place update: expected a block patch task"))
    }
}

impl Debug for BlockPatchTask {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockPatchTask")
            .field("prefix", &self.prefix)
            .finish()
    }
}

local_block_meta_serde!(BlockPatchTask);

#[typetag::serde(name = "block_patch_task")]
impl BlockMetaInfo for BlockPatchTask {}

/// What the patchers of a query share: the segments they read, the target blocks they patch,
/// and the bytes of the blocks they hold.
pub struct PatcherShared {
    config: MatchedAggregatorConfig,
    segment_locations: AHashMap<SegmentIndex, Location>,
    segments: Mutex<AHashMap<SegmentIndex, Arc<OnceCell<Arc<SegmentInfo>>>>>,
    started_prefixes: Mutex<HashSet<u64>>,
    io_bytes: Arc<Semaphore>,
}

impl PatcherShared {
    pub(crate) fn create(
        config: MatchedAggregatorConfig,
        segment_locations: Vec<(SegmentIndex, Location)>,
        num_patchers: usize,
    ) -> Arc<Self> {
        Arc::new(Self {
            config,
            segment_locations: AHashMap::from_iter(segment_locations),
            segments: Mutex::new(AHashMap::new()),
            started_prefixes: Mutex::new(HashSet::new()),
            io_bytes: Arc::new(Semaphore::new(IO_BYTES_PER_PATCHER * num_patchers.max(1))),
        })
    }

    /// Each segment is read once for all the patchers.
    async fn segment(&self, segment_idx: SegmentIndex) -> Result<Arc<SegmentInfo>> {
        let cell = self.segments.lock().entry(segment_idx).or_default().clone();
        let segment = cell
            .get_or_try_init(|| async {
                let location = self.segment_locations.get(&segment_idx).ok_or_else(|| {
                    ErrorCode::Internal(format!(
                        "unexpected, segment (idx {}) not found, during applying mutation log",
                        segment_idx
                    ))
                })?;
                Ok::<_, ErrorCode>(Arc::new(self.config.read_segment(location).await?))
            })
            .await?;
        Ok(segment.clone())
    }

    async fn read(self: Arc<Self>, task: BlockPatchTask) -> Result<ReadBlock> {
        let (segment_idx, reverse_block_idx) = split_prefix(task.prefix);
        let segment_idx = segment_idx as usize;
        let segment = self.segment(segment_idx).await?;
        let block_idx = segment.blocks.len() - reverse_block_idx as usize - 1;
        let block_meta = segment.blocks[block_idx].clone();

        let permits = block_meta.file_size.clamp(1, IO_BYTES_PER_PATCHER as u64) as u32;
        let permit = self
            .io_bytes
            .clone()
            .acquire_many_owned(permits)
            .await
            .map_err(|_| ErrorCode::Internal("in-place update: IO budget closed"))?;
        let context = &self.config.aggregation_ctx;
        let data = context
            .block_reader
            .read_block_files(&context.read_settings, &block_meta)
            .await?;
        Ok(ReadBlock {
            task,
            index: BlockMetaIndex {
                segment_idx,
                block_idx,
            },
            block_meta,
            data,
            permit,
        })
    }
}

/// The bytes of a target block, read and not decoded yet.
struct ReadBlock {
    task: BlockPatchTask,
    index: BlockMetaIndex,
    block_meta: Arc<BlockMeta>,
    data: BlockReadResult,
    permit: OwnedSemaphorePermit,
}

/// A task on the IO runtime, aborted when dropped: a failed or cancelled patcher leaves no
/// read or write running.
struct IoTask<T>(JoinHandle<Result<T>>);

impl<T: Send + 'static> IoTask<T> {
    fn spawn(future: impl Future<Output = Result<T>> + Send + 'static) -> Self {
        Self(GlobalIORuntime::instance().spawn(future))
    }
}

impl<T> Future for IoTask<T> {
    type Output = Result<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.0.poll_unpin(cx).map(|result| {
            result.unwrap_or_else(|err| {
                Err(ErrorCode::Internal(format!(
                    "in-place update: block IO task failed: {err}"
                )))
            })
        })
    }
}

impl<T> Drop for IoTask<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The IO of one patcher: the blocks it reads, the blocks read and not patched yet, and the
/// patched blocks it writes. Reads and writes complete in any order.
struct PatcherIo<R, W> {
    reads: FuturesUnordered<IoTask<R>>,
    ready: VecDeque<R>,
    writes: FuturesUnordered<IoTask<W>>,
}

impl<R, W> PatcherIo<R, W> {
    fn new() -> Self {
        Self {
            reads: FuturesUnordered::new(),
            ready: VecDeque::new(),
            writes: FuturesUnordered::new(),
        }
    }

    fn can_read(&self) -> bool {
        self.reads.len() + self.ready.len() < READS_PER_PATCHER
    }

    fn can_patch(&self) -> bool {
        !self.ready.is_empty() && self.writes.len() < WRITES_PER_PATCHER
    }

    /// Waits for a read or a write to complete, then takes the results of all the completed
    /// ones: the reads to `ready`, the writes to `written`. With every write slot taken, waits
    /// for a write. Call only with a read or a write running.
    async fn wait(&mut self, written: &mut VecDeque<W>) -> Result<()> {
        let wait_reads = self.writes.len() < WRITES_PER_PATCHER;
        let (reads, writes) = (&mut self.reads, &mut self.writes);
        let first = std::future::poll_fn(|cx| {
            if wait_reads && let Poll::Ready(Some(read)) = reads.poll_next_unpin(cx) {
                return Poll::Ready(Ok(read));
            }
            if let Poll::Ready(Some(write)) = writes.poll_next_unpin(cx) {
                return Poll::Ready(Err(write));
            }
            Poll::Pending
        })
        .await;
        match first {
            Ok(read) => self.ready.push_back(read?),
            Err(write) => written.push_back(write?),
        }
        while let Some(Some(read)) = self.reads.next().now_or_never() {
            self.ready.push_back(read?);
        }
        while let Some(Some(write)) = self.writes.next().now_or_never() {
            written.push_back(write?);
        }
        Ok(())
    }
}

/// Patches the target blocks of the matched rows, a [`BlockPatchTask`] at a time: reads the
/// block once, applies the matched clauses to it, and writes it back. Emits a [`MutationLogs`]
/// per changed block.
///
/// The patchers of a query take the tasks from one queue, so that a patcher that finishes a
/// block takes the next one. Each reads up to [`READS_PER_PATCHER`] blocks ahead and writes up
/// to [`WRITES_PER_PATCHER`] blocks while it patches the next one on the pipeline thread, within
/// the IO bytes the patchers share.
pub struct TransformBlockPatcher {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    shared: Arc<PatcherShared>,
    spec: PatchSpec,
    io: PatcherIo<ReadBlock, DataBlock>,
    output_data: VecDeque<DataBlock>,
}

impl TransformBlockPatcher {
    pub(crate) fn into_pipe_item(shared: Arc<PatcherShared>, spec: PatchSpec) -> PipeItem {
        let input = InputPort::create();
        let output = OutputPort::create();
        let processor = Box::new(Self {
            input: input.clone(),
            output: output.clone(),
            shared,
            spec,
            io: PatcherIo::new(),
            output_data: VecDeque::new(),
        });
        PipeItem::create(ProcessorPtr::create(processor), vec![input], vec![output])
    }

    fn start_read(&mut self, data: DataBlock) -> Result<()> {
        let task = BlockPatchTask::try_from(data)?;
        start_prefix(&mut self.shared.started_prefixes.lock(), task.prefix)?;
        let shared = self.shared.clone();
        self.io.reads.push(IoTask::spawn(shared.read(task)));
        Ok(())
    }

    /// Decodes, patches and encodes a block, then starts its write.
    fn patch(&mut self, read: ReadBlock) -> Result<()> {
        let ReadBlock {
            task,
            index,
            block_meta,
            data,
            permit,
        } = read;
        let context = self.shared.config.aggregation_ctx.clone();
        let mut stored = context.block_reader.deserialize_files(
            block_meta.row_count as usize,
            &block_meta.data_files(),
            data.columns_chunks()?,
            &context.write_settings.storage_format,
        )?;
        drop(data);
        if context.stream_ctx.is_some() {
            stored.add_entry(build_origin_block_row_num(stored.num_rows()));
        }
        let mut patch = BlockPatch::new(stored);
        for run in task.runs {
            patch.apply(&self.spec, run)?;
        }
        let Some(PatchedBlock {
            block,
            updated_rows,
            deleted_rows,
            cluster_key_changed,
            changed_columns,
        }) = patch.finish(&self.spec)?
        else {
            return Ok(());
        };
        self.shared
            .config
            .ctx
            .mutation_state()
            .add_mutation_status(MutationStatus {
                insert_rows: 0,
                update_rows: updated_rows,
                deleted_rows,
            });

        let origin_num_rows = block_meta.row_count as usize;
        let Some(mut block) = block else {
            metrics_inc_merge_into_deleted_blocks_counter(1);
            metrics_inc_merge_into_deleted_blocks_rows_counter(origin_num_rows as u32);
            self.output_data.push_back(mutation_logs(
                MutationLogEntry::DeletedBlock { index },
                updated_rows,
                deleted_rows,
            ));
            return Ok(());
        };
        if deleted_rows == 0 && changed_columns.is_empty() && context.stream_ctx.is_none() {
            // Every updated row keeps its stored values.
            return Ok(());
        }
        // The stream columns keep the position of each row in the stored block.
        if let Some(stream_ctx) = &context.stream_ctx {
            let stream_meta = gen_mutation_stream_meta(None, &block_meta.location.0)?;
            block = stream_ctx.apply(block, &stream_meta)?;
        }
        let serialized = if cluster_key_changed {
            serialize_resorted_block(&context, block)?
        } else {
            serialize_rewritten_block(&context, block, block_meta.cluster_stats.clone())?
        };
        self.io.writes.push(IoTask::spawn(async move {
            let _permit = permit;
            let entry = write_rewritten_block(&context, index, serialized, origin_num_rows).await?;
            Ok(mutation_logs(entry, updated_rows, deleted_rows))
        }));
        Ok(())
    }
}

fn mutation_logs(
    entry: MutationLogEntry,
    logical_updated_rows: u64,
    logical_deleted_rows: u64,
) -> DataBlock {
    DataBlock::empty_with_meta(Box::new(MutationLogs {
        entries: vec![entry],
        logical_updated_rows,
        logical_deleted_rows,
    }))
}

#[async_trait::async_trait]
impl Processor for TransformBlockPatcher {
    fn name(&self) -> String {
        "BlockPatcher".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.input.finish();
            return Ok(Event::Finished);
        }
        if let Some(data) = self.output_data.pop_front() {
            if self.output.can_push() {
                self.output.push_data(Ok(data));
            } else {
                self.output_data.push_front(data);
            }
            return Ok(Event::NeedConsume);
        }
        if self.io.can_read() && self.input.has_data() {
            self.start_read(self.input.pull_data().unwrap()?)?;
        }
        if self.io.can_patch() {
            return Ok(Event::Sync);
        }
        let wants_input = self.io.can_read() && !self.input.is_finished();
        if wants_input {
            self.input.set_need_data();
        }
        // Wait for a read, or for a write slot. A task that arrives meanwhile waits in the
        // port. The writes complete without being waited for, so they are waited for only
        // once no more input comes.
        if !self.io.reads.is_empty()
            || !self.io.ready.is_empty()
            || (!self.io.writes.is_empty() && !wants_input)
        {
            return Ok(Event::Async);
        }
        if self.input.is_finished() {
            self.output.finish();
            return Ok(Event::Finished);
        }
        Ok(Event::NeedData)
    }

    fn process(&mut self) -> Result<()> {
        let read = self
            .io
            .ready
            .pop_front()
            .ok_or_else(|| ErrorCode::Internal("block patcher has no read block"))?;
        self.patch(read)
    }

    async fn async_process(&mut self) -> Result<()> {
        self.io.wait(&mut self.output_data).await
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn spawn<T: Send + 'static>(
        delay_ms: u64,
        result: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> IoTask<T> {
        IoTask::spawn(async move {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            result()
        })
    }

    #[tokio::test]
    async fn test_patcher_io_takes_completed_reads_and_writes() -> Result<()> {
        crate::test_utils::init_test_globals()?;
        let mut io = PatcherIo::<u32, u32>::new();
        io.reads.push(spawn(30, || Ok(1)));
        io.reads.push(spawn(0, || Ok(2)));
        io.writes.push(spawn(10, || Ok(3)));
        assert!(!io.can_patch());
        let mut written = VecDeque::new();
        while !io.reads.is_empty() || !io.writes.is_empty() {
            io.wait(&mut written).await?;
        }
        let mut ready = io.ready.iter().copied().collect::<Vec<_>>();
        ready.sort();
        assert_eq!(ready, vec![1, 2]);
        assert_eq!(written, vec![3]);
        assert!(io.can_patch());
        Ok(())
    }

    #[tokio::test]
    async fn test_patcher_io_waits_for_writes_when_write_slots_are_taken() -> Result<()> {
        crate::test_utils::init_test_globals()?;
        let mut io = PatcherIo::<u32, u32>::new();
        io.reads.push(spawn(0, || Ok(1)));
        for write in 0..WRITES_PER_PATCHER as u32 {
            io.writes.push(spawn(20, move || Ok(write)));
        }
        let mut written = VecDeque::new();
        io.wait(&mut written).await?;
        // The read completes first but a write is waited for; then both are taken.
        assert!(!written.is_empty());
        assert!(io.can_patch());
        Ok(())
    }

    #[tokio::test]
    async fn test_patcher_io_fails_with_the_first_failed_io() -> Result<()> {
        crate::test_utils::init_test_globals()?;
        let mut io = PatcherIo::<u32, u32>::new();
        io.reads
            .push(spawn(0, || Err(ErrorCode::StorageOther("read failed"))));
        io.writes.push(spawn(1000, || Ok(1)));
        let err = io.wait(&mut VecDeque::new()).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::STORAGE_OTHER);

        let mut io = PatcherIo::<u32, u32>::new();
        io.writes
            .push(spawn(0, || Err(ErrorCode::StorageOther("write failed"))));
        let err = io.wait(&mut VecDeque::new()).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::STORAGE_OTHER);

        // A panicking task fails the wait, too.
        let mut io = PatcherIo::<u32, u32>::new();
        io.reads
            .push(IoTask::spawn(async { panic!("forced panic") }));
        let err = io.wait(&mut VecDeque::new()).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::INTERNAL);
        Ok(())
    }

    #[tokio::test]
    async fn test_io_task_aborts_when_dropped() -> Result<()> {
        crate::test_utils::init_test_globals()?;
        let (sender, receiver) = tokio::sync::oneshot::channel::<()>();
        let task = IoTask::spawn(async move {
            tokio::time::sleep(Duration::from_secs(60)).await;
            drop(sender);
            Ok(())
        });
        drop(task);
        // The sender is dropped by the abort, not after 60 s.
        tokio::time::timeout(Duration::from_secs(5), receiver)
            .await
            .expect("aborted task drops its future")
            .unwrap_err();
        Ok(())
    }
}
