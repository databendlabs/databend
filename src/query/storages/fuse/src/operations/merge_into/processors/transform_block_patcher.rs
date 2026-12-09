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
use std::collections::BTreeSet;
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
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::TableSchema;
use databend_common_expression::local_block_meta_serde;
use databend_common_expression::types::Bitmap;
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

use crate::FuseTable;
use crate::io::BlockBuilder;
use crate::io::BlockReadResult;
use crate::io::BlockSerialization;
use crate::io::BlockWriter;
use crate::io::FieldLevelsCache;
use crate::operations::BlockMetaIndex;
use crate::operations::common::MutationLogEntry;
use crate::operations::common::MutationLogs;
use crate::operations::common::column_group_builder_of_columns;
use crate::operations::common::rewritten_column_group;
use crate::operations::merge_into::mutator::BlockPatch;
use crate::operations::merge_into::mutator::MatchedAggregatorConfig;
use crate::operations::merge_into::mutator::PartialUpdateMode;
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

/// How the patchers write the patched blocks of a table that takes partial updates. See
/// [`PartialUpdateMode`].
pub(crate) struct PartialPatch {
    pub mode: PartialUpdateMode,
    /// The positions in the stored block of the columns read: with `ColumnGroup`, the columns
    /// the patch reads or writes and the stream columns; with `DualWrite`, every column.
    pub columns: BTreeSet<usize>,
    /// The leaf columns of `columns`.
    pub leaf_columns: HashSet<ColumnId>,
    /// The leaf columns of the other columns, if any. A block written whole reads them after
    /// its patch.
    pub unread_columns: Option<HashSet<ColumnId>>,
    pub groups: ColumnGroupWriter,
}

/// Builds the column group files of a table.
pub(crate) struct ColumnGroupWriter {
    pub table: FuseTable,
    /// The block builder of the table, with no cluster statistics.
    pub builder: BlockBuilder,
}

impl ColumnGroupWriter {
    /// A column group file of `block`, a block of the stored schema, with its `columns`.
    fn build(
        &self,
        stored_schema: &TableSchema,
        block: DataBlock,
        columns: &BTreeSet<usize>,
    ) -> Result<BlockSerialization> {
        let column_ids = columns
            .iter()
            .map(|position| stored_schema.field(*position).column_id())
            .collect::<HashSet<_>>();
        let builder =
            column_group_builder_of_columns(self.builder.clone(), &self.table, &column_ids)?;
        builder.build(block.project(columns), |block, generator| {
            generator.gen_with_origin_stats(block, None)
        })
    }
}

/// What the patchers of a query share: the segments they read, the target blocks they patch,
/// and the bytes of the blocks they hold.
pub struct PatcherShared {
    config: MatchedAggregatorConfig,
    segment_locations: AHashMap<SegmentIndex, Location>,
    segments: Mutex<AHashMap<SegmentIndex, Arc<OnceCell<Arc<SegmentInfo>>>>>,
    started_prefixes: Mutex<HashSet<u64>>,
    io_bytes: Arc<Semaphore>,
    /// The positions in the stored block of the stream columns, which each patched block
    /// writes anew.
    stream_columns: Vec<usize>,
    partial: Option<PartialPatch>,
}

impl PatcherShared {
    pub(crate) fn create(
        config: MatchedAggregatorConfig,
        segment_locations: Vec<(SegmentIndex, Location)>,
        num_patchers: usize,
        stream_columns: Vec<usize>,
        partial: Option<PartialPatch>,
    ) -> Arc<Self> {
        Arc::new(Self {
            config,
            segment_locations: AHashMap::from_iter(segment_locations),
            segments: Mutex::new(AHashMap::new()),
            started_prefixes: Mutex::new(HashSet::new()),
            io_bytes: Arc::new(Semaphore::new(IO_BYTES_PER_PATCHER * num_patchers.max(1))),
            stream_columns,
            partial,
        })
    }

    /// The leaf columns a patcher does not read before the patch.
    fn unread_columns(&self) -> &Option<HashSet<ColumnId>> {
        static NONE: Option<HashSet<ColumnId>> = None;
        self.partial
            .as_ref()
            .map_or(&NONE, |partial| &partial.unread_columns)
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

        let context = &self.config.aggregation_ctx;
        let unread = self.unread_columns();
        let bytes =
            context
                .block_reader
                .block_files_read_size(&context.read_settings, &block_meta, unread);
        let permits = bytes.clamp(1, IO_BYTES_PER_PATCHER as u64) as u32;
        let permit = self
            .io_bytes
            .clone()
            .acquire_many_owned(permits)
            .await
            .map_err(|_| ErrorCode::Internal("in-place update: IO budget closed"))?;
        let data = context
            .block_reader
            .read_block_files(&context.read_settings, &block_meta, unread)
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

/// A read whose result a patcher decodes on the pipeline thread.
enum Ready {
    Block(ReadBlock),
    /// The bytes of the columns a patch did not read, of a block written whole.
    UnreadColumns {
        patched: Patched,
        data: BlockReadResult,
    },
}

/// The files a patched block is written as.
enum PatchedFiles {
    /// A whole block that replaces the stored block.
    Block(BlockSerialization),
    /// A column group file of the stored block, of its changed columns.
    ColumnGroup(BlockSerialization),
    /// A whole block that replaces the stored block, and its changed columns also as a column
    /// group file of it.
    DualWrite {
        block: BlockSerialization,
        group: BlockSerialization,
    },
}

/// A patched block to write, with the rows of the stored block in their stored order.
struct Patched {
    index: BlockMetaIndex,
    block_meta: Arc<BlockMeta>,
    block: DataBlock,
    /// The positions of the columns that hold other values than the stored block: the
    /// changed columns and the stream columns.
    rewritten: BTreeSet<usize>,
    cluster_key_changed: bool,
    updated_rows: u64,
    deleted_rows: u64,
    /// Per row of the stored block, whether `block` keeps it; `None` if no row was deleted.
    kept_rows: Option<Bitmap>,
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
    io: PatcherIo<Ready, DataBlock>,
    output_data: VecDeque<DataBlock>,
    /// The field levels of the column sets this patcher decodes, of the block reader of the
    /// target. A patcher decodes the same columns of every block.
    field_levels: FieldLevelsCache,
}

impl TransformBlockPatcher {
    pub(crate) fn into_pipe_item(shared: Arc<PatcherShared>, spec: PatchSpec) -> PipeItem {
        let input = InputPort::create();
        let output = OutputPort::create();
        let field_levels = shared
            .config
            .aggregation_ctx
            .block_reader
            .field_levels_cache();
        let processor = Box::new(Self {
            input: input.clone(),
            output: output.clone(),
            shared,
            spec,
            io: PatcherIo::new(),
            output_data: VecDeque::new(),
            field_levels,
        });
        PipeItem::create(ProcessorPtr::create(processor), vec![input], vec![output])
    }

    fn start_read(&mut self, data: DataBlock) -> Result<()> {
        let task = BlockPatchTask::try_from(data)?;
        start_prefix(&mut self.shared.started_prefixes.lock(), task.prefix)?;
        let shared = self.shared.clone();
        self.io.reads.push(IoTask::spawn(async move {
            shared.read(task).await.map(Ready::Block)
        }));
        Ok(())
    }

    /// Decodes and patches a block, then starts its write.
    fn patch(&mut self, read: ReadBlock) -> Result<()> {
        let ReadBlock {
            task,
            index,
            block_meta,
            data,
            permit,
        } = read;
        let context = self.shared.config.aggregation_ctx.clone();
        let mut stored = context.block_reader.deserialize_files_with_field_levels(
            block_meta.row_count as usize,
            &block_meta.data_files(),
            data.columns_chunks()?,
            &context.write_settings.storage_format,
            Some(&mut self.field_levels),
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
            kept_rows,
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

        let Some(block) = block else {
            metrics_inc_merge_into_deleted_blocks_counter(1);
            metrics_inc_merge_into_deleted_blocks_rows_counter(block_meta.row_count as u32);
            self.output_data.push_back(mutation_logs(
                MutationLogEntry::DeletedBlock { index },
                updated_rows,
                deleted_rows,
            ));
            return Ok(());
        };
        let mut rewritten = changed_columns;
        rewritten.extend(self.shared.stream_columns.iter().copied());
        if deleted_rows == 0 && rewritten.is_empty() {
            // Every updated row keeps its stored values.
            return Ok(());
        }
        let patched = Patched {
            index,
            block_meta,
            block,
            rewritten,
            cluster_key_changed,
            updated_rows,
            deleted_rows,
            kept_rows,
            permit,
        };
        if self.writes_whole_block(&patched)
            && let Some(partial) = &self.shared.partial
            && partial.unread_columns.is_some()
        {
            // The block is written whole, with the columns not read yet: its cluster key values
            // changed, or rows were deleted from it.
            let read = Some(partial.leaf_columns.clone());
            let context = self.shared.config.aggregation_ctx.clone();
            self.io.reads.push(IoTask::spawn(async move {
                let data = context
                    .block_reader
                    .read_files_by_merge_io(
                        &context.read_settings,
                        &patched.block_meta.data_files(),
                        &read,
                    )
                    .await?;
                Ok(Ready::UnreadColumns { patched, data })
            }));
            return Ok(());
        }
        self.write(patched)
    }

    /// Whether `patched` is written as a whole block, not as a column group file of the stored
    /// block or with one.
    fn writes_whole_block(&self, patched: &Patched) -> bool {
        let num_fields = self
            .shared
            .config
            .aggregation_ctx
            .block_builder
            .source_schema
            .num_fields();
        self.shared.partial.is_none()
            || patched.cluster_key_changed
            || patched.deleted_rows > 0
            || patched.rewritten.len() == num_fields
            || self.overlays_too_deep(patched)
    }

    /// Whether the column group file of `patched` would leave its block with more column
    /// groups or more dead bytes than [`OverlayLimit`] allows. Known from the block meta alone.
    fn overlays_too_deep(&self, patched: &Patched) -> bool {
        // A dual write writes the whole block each time: its blocks pile up no groups.
        if !self
            .shared
            .partial
            .as_ref()
            .is_some_and(|partial| matches!(partial.mode, PartialUpdateMode::ColumnGroup))
        {
            return false;
        }
        let schema = &self
            .shared
            .config
            .aggregation_ctx
            .block_builder
            .source_schema;
        let rewritten = patched
            .rewritten
            .iter()
            .flat_map(|position| schema.field(*position).leaf_column_ids())
            .collect::<HashSet<_>>();
        OVERLAY_LIMIT.exceeded(&patched.block_meta, &rewritten)
    }

    /// Decodes the columns `patched` did not read, from `data`, into it, then starts its write.
    /// They are decoded for every stored row, then the deleted rows are removed from them.
    fn patch_unread_columns(&mut self, mut patched: Patched, data: BlockReadResult) -> Result<()> {
        let context = &self.shared.config.aggregation_ctx;
        let partial = self.shared.partial.as_ref().ok_or_else(|| {
            ErrorCode::Internal("in-place update: unread columns of a full patch")
        })?;
        let unread = context.block_reader.deserialize_files_with_field_levels(
            patched.block_meta.row_count as usize,
            &patched.block_meta.data_files(),
            data.columns_chunks()?,
            &context.write_settings.storage_format,
            Some(&mut self.field_levels),
        )?;
        let block = std::mem::replace(&mut patched.block, DataBlock::empty());
        patched.block =
            stitch_unread_columns(block, unread, patched.kept_rows.as_ref(), &partial.columns)?;
        self.write(patched)
    }

    /// Encodes a patched block, then starts its write.
    fn write(&mut self, patched: Patched) -> Result<()> {
        let whole_block = self.writes_whole_block(&patched);
        let Patched {
            index,
            block_meta,
            mut block,
            rewritten,
            cluster_key_changed,
            updated_rows,
            deleted_rows,
            permit,
            ..
        } = patched;
        let context = self.shared.config.aggregation_ctx.clone();
        let origin_num_rows = block_meta.row_count as usize;
        // The stream columns keep the position of each row in the stored block.
        if let Some(stream_ctx) = &context.stream_ctx {
            let stream_meta = gen_mutation_stream_meta(None, &block_meta.location.0)?;
            block = stream_ctx.apply(block, &stream_meta)?;
        }
        let stored_schema = &context.block_builder.source_schema;
        let files =
            match self.shared.partial.as_ref().filter(|_| !whole_block) {
                None if cluster_key_changed => {
                    PatchedFiles::Block(serialize_resorted_block(&context, block)?)
                }
                None => PatchedFiles::Block(serialize_rewritten_block(
                    &context,
                    block,
                    block_meta.cluster_stats.clone(),
                )?),
                Some(partial) => match partial.mode {
                    PartialUpdateMode::ColumnGroup => PatchedFiles::ColumnGroup(
                        partial.groups.build(stored_schema, block, &rewritten)?,
                    ),
                    PartialUpdateMode::DualWrite => PatchedFiles::DualWrite {
                        group: partial
                            .groups
                            .build(stored_schema, block.clone(), &rewritten)?,
                        block: serialize_rewritten_block(
                            &context,
                            block,
                            block_meta.cluster_stats.clone(),
                        )?,
                    },
                },
            };
        self.io.writes.push(IoTask::spawn(async move {
            let _permit = permit;
            let operator = context.block_reader.operator();
            let entry = match files {
                PatchedFiles::Block(block) => {
                    write_rewritten_block(&context, index, block, origin_num_rows).await?
                }
                PatchedFiles::ColumnGroup(group) => {
                    let written = BlockWriter::write_down(&operator, group).await?;
                    MutationLogEntry::AppendColumnGroup {
                        index,
                        column_group: Box::new(rewritten_column_group(written)),
                    }
                }
                PatchedFiles::DualWrite { block, group } => {
                    let (mut whole_block, group) = futures::try_join!(
                        BlockWriter::write_down(&operator, block),
                        BlockWriter::write_down(&operator, group),
                    )?;
                    whole_block.block_meta = whole_block
                        .block_meta
                        .into_dual_write(rewritten_column_group(group).group)?;
                    metrics_inc_merge_into_replace_blocks_counter(1);
                    metrics_inc_merge_into_replace_blocks_rows_counter(origin_num_rows as u32);
                    MutationLogEntry::ReplacedBlock {
                        index,
                        block_meta: Arc::new(whole_block),
                    }
                }
            };
            Ok(mutation_logs(entry, updated_rows, deleted_rows))
        }));
        Ok(())
    }
}

/// When a block that takes column group files is written whole instead: a column group file
/// that would leave it with more than `max_groups` files, or with more than `min_dead_bytes`
/// dead bytes that are also over `max_dead_permille` thousandths of its live bytes. Dead bytes
/// are the bytes of its files that no column of the block is read from: superseded chunks and
/// file footers.
struct OverlayLimit {
    max_groups: usize,
    max_dead_permille: u64,
    /// Below it, the dead bytes of a block are mostly the footers of its small files.
    min_dead_bytes: u64,
}

/// A block keeps at most 8 data files and at most as many dead bytes as live ones, so that a
/// read of all its columns reads at most twice its live bytes, from at most 8 files.
const OVERLAY_LIMIT: OverlayLimit = OverlayLimit {
    max_groups: 8,
    max_dead_permille: 1000,
    min_dead_bytes: 1024 * 1024,
};

impl OverlayLimit {
    /// Whether a column group file of the leaf columns `rewritten` exceeds the limit on `block`.
    /// The new file is counted with the bytes the chunks of `rewritten` have now.
    fn exceeded(&self, block: &BlockMeta, rewritten: &HashSet<ColumnId>) -> bool {
        let mut groups = 1;
        let mut file_bytes = 0;
        let mut live_bytes = 0;
        for file in block.data_files() {
            let mut serves = false;
            for (column_id, meta) in file.col_metas {
                let len = meta.offset_length().1;
                live_bytes += len;
                if rewritten.contains(column_id) {
                    // Its new chunk is in the new file, which holds no other bytes.
                    file_bytes += len;
                } else {
                    serves = true;
                }
            }
            if serves {
                groups += 1;
                file_bytes += file_size_of(block, file.location);
            }
        }
        let dead_bytes = file_bytes.saturating_sub(live_bytes);
        groups > self.max_groups
            || (dead_bytes > self.min_dead_bytes
                && dead_bytes.saturating_mul(1000)
                    > live_bytes.saturating_mul(self.max_dead_permille))
    }
}

/// The size of the data file of `block` at `location`.
fn file_size_of(block: &BlockMeta, location: &str) -> u64 {
    if !block.is_split() {
        return block.file_size;
    }
    block
        .column_groups
        .iter()
        .find(|group| group.location.0 == location)
        .map_or(0, |group| group.file_size)
}

/// `patched`, a patched block of the stored schema, with its columns at the positions not in
/// `read` taken from `unread`, those columns decoded for every row of the stored block.
/// `kept_rows` are the stored rows `patched` keeps, `None` for all of them. The columns of
/// `patched` after the stored ones, the origin row numbers of a table with change tracking,
/// stay.
fn stitch_unread_columns(
    patched: DataBlock,
    unread: DataBlock,
    kept_rows: Option<&Bitmap>,
    read: &BTreeSet<usize>,
) -> Result<DataBlock> {
    let num_rows = patched.num_rows();
    let stored_rows = unread.num_rows();
    let num_stored_columns = unread.num_columns();
    let (positions, entries): (Vec<_>, Vec<_>) = unread
        .take_columns()
        .into_iter()
        .enumerate()
        .filter(|(position, _)| !read.contains(position))
        .unzip();
    let mut unread = DataBlock::new(entries, stored_rows);
    if let Some(kept_rows) = kept_rows {
        unread = unread.filter_with_bitmap(kept_rows)?;
    }
    if unread.num_rows() != num_rows || patched.num_columns() < num_stored_columns {
        return Err(ErrorCode::Internal(format!(
            "in-place update: {} rows of {num_stored_columns} unread columns for a patched block of \
             {num_rows} rows and {} columns",
            unread.num_rows(),
            patched.num_columns()
        )));
    }
    let mut entries = patched.take_columns();
    for (position, entry) in positions.into_iter().zip(unread.take_columns()) {
        entries[position] = entry;
    }
    Ok(DataBlock::new(entries, num_rows))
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
        match read {
            Ready::Block(read) => self.patch(read),
            Ready::UnreadColumns { patched, data } => self.patch_unread_columns(patched, data),
        }
    }

    async fn async_process(&mut self) -> Result<()> {
        self.io.wait(&mut self.output_data).await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::time::Duration;

    use databend_common_expression::FromData;
    use databend_common_expression::types::AccessType;
    use databend_common_expression::types::Int32Type;
    use databend_storages_common_table_meta::meta::ColumnGroupFileMeta;
    use databend_storages_common_table_meta::meta::ColumnMeta;
    use databend_storages_common_table_meta::meta::Compression;
    use databend_storages_common_table_meta::meta::SingleColumnMeta;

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

    fn ints(values: &[i32]) -> databend_common_expression::BlockEntry {
        Int32Type::from_data(values.to_vec()).into()
    }

    fn int_columns(block: &DataBlock) -> Vec<Vec<i32>> {
        block
            .columns()
            .iter()
            .map(|entry| {
                Int32Type::try_downcast_column(&entry.to_column())
                    .unwrap()
                    .to_vec()
            })
            .collect()
    }

    #[test]
    fn test_stitch_unread_columns_of_a_block_with_deleted_rows() -> Result<()> {
        let read = BTreeSet::from([0, 2]);
        // A stored block of 4 rows and 3 columns; b was not read. The patched block keeps
        // rows 1 and 3, with the origin row numbers of change tracking after the columns.
        let patched = DataBlock::new(
            vec![ints(&[1, 3]), ints(&[0, 0]), ints(&[-1, -3]), ints(&[1, 3])],
            2,
        );
        let unread = DataBlock::new(
            vec![ints(&[0; 4]), ints(&[10, 11, 12, 13]), ints(&[0; 4])],
            4,
        );
        let kept = Bitmap::from([false, true, false, true]);
        let block = stitch_unread_columns(patched.clone(), unread.clone(), Some(&kept), &read)?;
        assert_eq!(block.num_rows(), 2);
        assert_eq!(int_columns(&block), vec![
            vec![1, 3],
            vec![11, 13],
            vec![-1, -3],
            vec![1, 3]
        ]);

        // Without the deleted rows, the stored rows do not line up with the patched ones.
        let err = stitch_unread_columns(patched, unread, None, &read).unwrap_err();
        assert_eq!(err.code(), ErrorCode::INTERNAL);
        Ok(())
    }

    #[test]
    fn test_stitch_unread_columns_of_a_block_with_all_its_rows() -> Result<()> {
        let read = BTreeSet::from([1]);
        let patched = DataBlock::new(vec![ints(&[0; 3]), ints(&[7, 8, 9]), ints(&[0; 3])], 3);
        let unread = DataBlock::new(vec![ints(&[1, 2, 3]), ints(&[0; 3]), ints(&[4, 5, 6])], 3);
        let block = stitch_unread_columns(patched, unread, None, &read)?;
        assert_eq!(int_columns(&block), vec![
            vec![1, 2, 3],
            vec![7, 8, 9],
            vec![4, 5, 6]
        ]);
        Ok(())
    }

    fn col_metas(
        ids: impl IntoIterator<Item = ColumnId>,
        len: u64,
    ) -> HashMap<ColumnId, ColumnMeta> {
        ids.into_iter()
            .enumerate()
            .map(|(i, id)| {
                let meta = SingleColumnMeta {
                    offset: i as u64 * len,
                    len,
                    num_values: 10,
                };
                (id, ColumnMeta::Parquet(meta))
            })
            .collect()
    }

    /// A block of `columns` columns of 100 bytes each in one file of 100 bytes per column
    /// and 50 bytes of footer.
    fn block(columns: ColumnId) -> BlockMeta {
        BlockMeta::new(
            10,
            1000,
            100 * columns as u64 + 50,
            HashMap::new(),
            col_metas(0..columns, 100),
            None,
            ("b0".to_string(), 2),
            None,
            0,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Compression::Lz4,
            None,
        )
    }

    /// Appends the column group file of `ids` that a patch writes, as the mutation aggregator
    /// does.
    fn append(block: &mut BlockMeta, round: usize, ids: &[ColumnId]) {
        let group = ColumnGroupFileMeta {
            location: (format!("g{round}"), 2),
            file_size: 100 * ids.len() as u64 + 50,
            leaf_column_metas: col_metas(ids.iter().copied(), 100),
            bloom: None,
            compression: Compression::Zstd,
        };
        block.append_column_group(group).unwrap();
    }

    /// [`OVERLAY_LIMIT`] for the blocks of these tests, a few KiB.
    const LIMIT: OverlayLimit = OverlayLimit {
        min_dead_bytes: 0,
        ..OVERLAY_LIMIT
    };

    #[test]
    fn test_overlay_limit_lets_the_same_columns_be_rewritten_forever() {
        let mut block = block(30);
        let ids = [3, 4, 5, 6];
        // The group the new one supersedes whole counts neither as a file nor as dead bytes.
        let two_files = OverlayLimit {
            max_groups: 2,
            max_dead_permille: 200,
            min_dead_bytes: 0,
        };
        for round in 1..=15 {
            let rewritten = ids.into_iter().collect();
            assert!(!LIMIT.exceeded(&block, &rewritten), "round {round}");
            assert!(!two_files.exceeded(&block, &rewritten), "round {round}");
            append(&mut block, round, &ids);
            // A group of the same columns supersedes the previous one whole.
            assert_eq!(block.column_groups.len(), 2);
        }
    }

    /// The first round of a rolling update of 4 columns, shifted by one column per round,
    /// whose column group file `limit` refuses.
    fn rolling_update(limit: &OverlayLimit) -> (Option<usize>, BlockMeta) {
        let mut block = block(30);
        for round in 1..=15 {
            let first = ColumnId::try_from(round).unwrap();
            let ids = (first..first + 4).collect::<Vec<_>>();
            if limit.exceeded(&block, &ids.iter().copied().collect()) {
                return (Some(round), block);
            }
            append(&mut block, round, &ids);
        }
        (None, block)
    }

    #[test]
    fn test_overlay_limit_caps_the_column_groups_of_a_rolling_update() {
        // Each round leaves one column in the previous group: the base file and 7 groups
        // remain after round 7, so round 8 would make 9 files.
        let groups_only = OverlayLimit {
            max_groups: 8,
            max_dead_permille: 100_000,
            min_dead_bytes: 0,
        };
        let (round, block) = rolling_update(&groups_only);
        assert_eq!(round, Some(8));
        assert_eq!(block.column_groups.len(), 8);

        // Each superseded group keeps 350 dead bytes of its 450: round 7 would leave 3,150
        // dead bytes for 3,000 live ones.
        let (round, block) = rolling_update(&LIMIT);
        assert_eq!(round, Some(7));
        assert_eq!(block.column_groups.len(), 7);
    }

    #[test]
    fn test_overlay_limit_caps_dead_bytes() {
        let mut block = block(10);
        // 6 of 10 columns rewritten: the base file keeps 650 dead bytes, its footer included,
        // for 1,000 live ones.
        let ids: Vec<ColumnId> = (0..6).collect();
        assert!(!LIMIT.exceeded(&block, &ids.iter().copied().collect()));
        append(&mut block, 1, &ids);
        // Then 4 more, one of them from the first group: 1,100 dead bytes.
        let ids: HashSet<ColumnId> = [5, 6, 7, 8].into_iter().collect();
        assert!(LIMIT.exceeded(&block, &ids));
        let lenient = OverlayLimit {
            max_groups: 8,
            max_dead_permille: 2000,
            min_dead_bytes: 0,
        };
        assert!(!lenient.exceeded(&block, &ids));
        // The footers of small files are no reason to write a block whole.
        assert!(!OVERLAY_LIMIT.exceeded(&block, &ids));
    }
}
