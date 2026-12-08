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

//! Groups the rows of a window with PARTITION BY into buckets of whole partitions.
//!
//! Each row belongs to one of [`WINDOW_BUCKETS`] buckets by a hash of its partition key.
//! An input stream keeps its blocks as they arrive and records, for each bucket, only
//! the positions of its rows. Every [`FLUSH_BYTES`] of input, it gathers each bucket's
//! rows into one block, a chunk, and drops the input blocks: no block is ever split into
//! a piece per bucket. Under memory pressure it spills its chunks instead.
//!
//! Once all input has arrived, the workers take the buckets one at a time. A bucket
//! holds whole partitions, so it is sorted on its own: its sort key is gathered next to
//! each other and sorted in cache, then the other columns are gathered once in order,
//! a batch at a time, and the bucket's chunks are dropped.

use std::any::Any;
use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_column::bitmap::Bitmap;
use databend_common_column::bitmap::MutableBitmap;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::Column;
use databend_common_expression::ColumnVec;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::FromData;
use databend_common_expression::LimitType;
use databend_common_expression::ProjectedBlock;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::SortCompare;
use databend_common_expression::group_hash_entries;
use databend_common_expression::local_block_meta_serde;
use databend_common_expression::types::DataType;
use databend_common_expression::types::UInt64Type;
use databend_common_expression::visitor::ValueVisitor;
use databend_common_hashtable::RowPtr;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline_transforms::AccumulatingTransform;
use databend_common_pipeline_transforms::sorts::SortedBlockIterator;
use databend_common_pipeline_transforms::sorts::core::RowConverter;
use databend_common_pipeline_transforms::sorts::core::SortKeyDescription;
use databend_common_pipeline_transforms::sorts::core::VariableRowConverter;
use databend_common_pipeline_transforms::sorts::sort_merge_sources;
use databend_common_pipeline_transforms::traits::SortSpiller;
use databend_common_pipeline_transforms::traits::SpillReader;

use super::KeyColumn;
use super::PartitionTopN;
use super::group_order;
use crate::physical_plans::WindowPartitionTopNFunc;

/// The number of buckets the rows of a window are grouped into. Each worker takes one
/// bucket at a time, so there are many more buckets than workers, and a bucket of a
/// large input stays small enough to sort in cache.
pub const WINDOW_BUCKETS: usize = 256;

/// A stream gathers its buckets into chunks every this many bytes of input. A chunk of
/// a bucket then has about `FLUSH_BYTES / WINDOW_BUCKETS` bytes.
pub const FLUSH_BYTES: usize = 16 * 1024 * 1024;

/// A spilled run is written in pages of about `1 / PAGES_PER_RUN` of it, within
/// [`PAGE_MIN_BYTES`, `PAGE_MAX_BYTES`], and read back a page at a time.
const PAGES_PER_RUN: usize = 16;
const PAGE_MIN_BYTES: usize = 1024 * 1024;
const PAGE_MAX_BYTES: usize = 8 * 1024 * 1024;

/// Restoring a bucket merges at most this many runs at once, its rows in memory counting
/// as one, so it holds at most this many pages: runs past it are first merged into
/// longer runs, spilled again.
const MAX_MERGE_RUNS: usize = 16;

/// The positions of the rows of one bucket in the input blocks a stream holds.
#[derive(Default)]
struct BucketRows {
    rows: Vec<u32>,
    /// `(block, end)`: the rows of `block` are `rows[previous end..end]`.
    segments: Vec<(u32, u32)>,
}

impl BucketRows {
    fn len(&self) -> usize {
        self.rows.len()
    }

    /// The block and row of every row.
    fn indices(&self) -> Vec<RowPtr> {
        let mut out = Vec::with_capacity(self.rows.len());
        let mut start = 0;
        for &(chunk_index, end) in &self.segments {
            out.extend(
                self.rows[start as usize..end as usize]
                    .iter()
                    .map(|&row_index| RowPtr {
                        chunk_index,
                        row_index,
                    }),
            );
            start = end;
        }
        out
    }
}

/// The rows of one bucket: chunks in memory, and spilled runs, each the pages of one
/// spilled chunk in order.
#[derive(Default)]
pub(super) struct BucketData {
    pub(super) chunks: Vec<DataBlock>,
    pub(super) spilled: Vec<Vec<String>>,
}

impl BucketData {
    pub(super) fn append(&mut self, other: BucketData) {
        self.chunks.extend(other.chunks);
        self.spilled.extend(other.spilled);
    }

    pub(super) fn is_empty(&self) -> bool {
        self.chunks.is_empty() && self.spilled.is_empty()
    }
}

/// The buckets of one stream, carried to the fan-out.
pub struct StreamBucketsMeta {
    buckets: Vec<BucketData>,
}

impl fmt::Debug for StreamBucketsMeta {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamBucketsMeta").finish()
    }
}

local_block_meta_serde!(StreamBucketsMeta);

#[typetag::serde(name = "window_stream_buckets")]
impl BlockMetaInfo for StreamBucketsMeta {}

/// The buckets of all streams, which the workers take one at a time.
pub struct WindowBuckets {
    buckets: Vec<Mutex<BucketData>>,
    next: AtomicUsize,
}

impl WindowBuckets {
    /// Takes the rows of the next bucket, or `None` when all are taken.
    fn take_next(&self) -> Option<BucketData> {
        let bucket = self.next.fetch_add(1, Ordering::Relaxed);
        let data = self.buckets.get(bucket)?;
        Some(std::mem::take(&mut *data.lock().unwrap()))
    }
}

impl fmt::Debug for WindowBuckets {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WindowBuckets").finish()
    }
}

/// Carries the buckets of all streams to every worker.
#[derive(Debug)]
pub struct WindowBucketsMeta(Arc<WindowBuckets>);

local_block_meta_serde!(WindowBucketsMeta);

#[typetag::serde(name = "window_buckets")]
impl BlockMetaInfo for WindowBucketsMeta {}

/// Assigns rows to buckets by a hash of their partition key.
///
/// Two keys must fall in one bucket when the window puts them in one partition, that
/// is when they compare equal. Values are hashed as they compare for every type but
/// variants: the variants `1` and `1.0` are equal but hash apart. So a variant column
/// is hashed in its sort encoding, in which equal values encode alike, and a nested
/// column holding variants is left out of the hash.
pub struct PartitionHasher {
    columns: Vec<HashedColumn>,
}

/// A column of the partition key in its hash.
struct HashedColumn {
    offset: usize,
    /// The sort encoding the column is hashed in, if not by its values.
    encoder: Option<VariableRowConverter>,
}

impl PartitionHasher {
    pub fn create(schema: DataSchemaRef, partition_by: &[usize]) -> Result<Self> {
        let mut columns = Vec::with_capacity(partition_by.len());
        for &offset in partition_by {
            let data_type = schema.field(offset).data_type();
            let encoder = match data_type.remove_nullable() {
                DataType::Variant => {
                    let field = DataField::new("key", data_type.clone());
                    let desc = SortColumnDescription {
                        offset: 0,
                        asc: true,
                        nulls_first: false,
                    };
                    let key_desc = SortKeyDescription::new(
                        vec![desc].into(),
                        DataSchemaRefExt::create(vec![field]),
                        false,
                    )?;
                    Some(VariableRowConverter::new(key_desc)?)
                }
                nested if Self::holds_variant(&nested) => continue,
                _ => None,
            };
            columns.push(HashedColumn { offset, encoder });
        }
        Ok(Self { columns })
    }

    fn holds_variant(data_type: &DataType) -> bool {
        match data_type {
            DataType::Variant => true,
            DataType::Nullable(inner) | DataType::Array(inner) | DataType::Map(inner) => {
                Self::holds_variant(inner)
            }
            DataType::Tuple(fields) => fields.iter().any(Self::holds_variant),
            _ => false,
        }
    }

    /// The bucket of each row of `block`.
    pub fn buckets(&self, block: &DataBlock) -> Result<Vec<u16>> {
        let rows = block.num_rows();
        let entries = self
            .columns
            .iter()
            .map(|column| {
                let entry = block.get_by_offset(column.offset).clone();
                Ok(match &column.encoder {
                    Some(encoder) => {
                        Column::Binary(encoder.convert(&DataBlock::new(vec![entry], rows))?).into()
                    }
                    None => entry,
                })
            })
            .collect::<Result<Vec<BlockEntry>>>()?;
        let mut hashes = vec![0u64; rows];
        if !entries.is_empty() {
            group_hash_entries(ProjectedBlock::from(entries.as_slice()), &mut hashes);
        }
        // Mix the hash, so its high bits pick the bucket evenly.
        Ok(hashes
            .into_iter()
            .map(|hash| {
                (hash.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> (64 - WINDOW_BUCKETS.ilog2())) as u16
            })
            .collect())
    }
}

/// Gathers rows of many blocks by `RowPtr`, the columns of the blocks downcast once.
struct Gather {
    columns: Vec<GatherColumn>,
}

struct GatherColumn {
    data_type: DataType,
    column: ColumnVec,
    /// A nullable column without NULLs: gather its values and mark all of them valid.
    all_valid: bool,
}

impl Gather {
    fn create(blocks: &[DataBlock], num_columns: usize) -> Self {
        let columns = (0..num_columns)
            .map(|offset| {
                let columns = blocks
                    .iter()
                    .map(|block| block.get_by_offset(offset).to_column())
                    .collect::<Vec<_>>();
                let data_type = columns
                    .first()
                    .map(Column::data_type)
                    .unwrap_or(DataType::Null);
                let all_valid = data_type.is_nullable()
                    && columns.iter().all(|column| {
                        column
                            .as_nullable()
                            .is_some_and(|column| column.validity().null_count() == 0)
                    });
                GatherColumn {
                    column: Column::take_downcast_column_vec(&columns),
                    data_type,
                    all_valid,
                }
            })
            .collect();
        Self { columns }
    }

    fn take(&self, indices: &[RowPtr]) -> Vec<BlockEntry> {
        let rows = indices.len();
        self.columns
            .iter()
            .map(|column| {
                if column.all_valid
                    && let ColumnVec::Nullable(nullable) = &column.column
                {
                    let inner = column.data_type.as_nullable().unwrap();
                    let values =
                        Column::take_column_vec_indices(&nullable.column, *inner.clone(), indices);
                    return values
                        .wrap_nullable(Some(Bitmap::new_constant(true, rows)))
                        .into();
                }
                Column::take_column_vec_indices(&column.column, column.data_type.clone(), indices)
                    .into()
            })
            .collect()
    }
}

/// Keeps the input blocks of one stream, with the bucket of each of their rows, and
/// gathers each bucket into a chunk every [`FLUSH_BYTES`].
pub(super) struct BucketScatter<S: SortSpiller> {
    spiller: S,
    /// The order a spilled chunk is sorted in, if any.
    sort_desc: Option<Vec<SortColumnDescription>>,
    /// Input blocks, and the positions of their rows in each bucket.
    pending: Vec<DataBlock>,
    pending_rows: Vec<BucketRows>,
    pending_bytes: usize,
    buckets: Vec<BucketData>,
    /// The bytes of the chunks in memory.
    chunk_bytes: usize,
}

impl<S: SortSpiller> BucketScatter<S> {
    pub(super) fn new(spiller: S, sort_desc: Option<Vec<SortColumnDescription>>) -> Self {
        Self {
            spiller,
            sort_desc,
            pending: Vec::new(),
            pending_rows: (0..WINDOW_BUCKETS).map(|_| BucketRows::default()).collect(),
            pending_bytes: 0,
            buckets: (0..WINDOW_BUCKETS).map(|_| BucketData::default()).collect(),
            chunk_bytes: 0,
        }
    }

    /// Adds `block`, whose row `i` is in bucket `ids[i]`, and flushes or spills when
    /// the stream holds enough.
    pub(super) fn add(&mut self, block: DataBlock, ids: &[u16]) -> Result<()> {
        let block_id = self.pending.len() as u32;
        // The block, with its constant columns as they are once gathered, and the
        // position of each row.
        self.pending_bytes += block
            .memory_size()
            .max(block.estimate_block_size(block.num_columns()))
            + ids.len() * std::mem::size_of::<u32>();
        self.pending.push(block);

        let mut counts = [0u32; WINDOW_BUCKETS];
        for &id in ids {
            counts[id as usize] += 1;
        }
        for (bucket, &count) in self.pending_rows.iter_mut().zip(&counts) {
            bucket.rows.reserve(count as usize);
        }
        for (row, &id) in ids.iter().enumerate() {
            self.pending_rows[id as usize].rows.push(row as u32);
        }
        for (bucket, &count) in self.pending_rows.iter_mut().zip(&counts) {
            if count > 0 {
                bucket.segments.push((block_id, bucket.rows.len() as u32));
            }
        }
        if self.pending_bytes >= FLUSH_BYTES {
            self.flush();
        }
        if self.should_spill() {
            self.spill()?;
        }
        Ok(())
    }

    /// Gathers the rows of each bucket in the input blocks into a chunk, and drops the
    /// input blocks.
    fn flush(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        let pending = std::mem::take(&mut self.pending);
        // The columns of the input blocks are downcast once for all buckets.
        let gather = Gather::create(&pending, pending[0].num_columns());
        drop(pending);
        for (rows, bucket) in self.pending_rows.iter_mut().zip(self.buckets.iter_mut()) {
            if rows.len() == 0 {
                continue;
            }
            let indices = rows.indices();
            let chunk = DataBlock::new(gather.take(&indices), indices.len());
            self.chunk_bytes += chunk.memory_size();
            bucket.chunks.push(chunk);
            *rows = BucketRows::default();
        }
        self.pending_bytes = 0;
    }

    fn should_spill(&self) -> bool {
        let settings = self.spiller.memory_settings();
        settings.check_spill()
            && self.chunk_bytes + self.pending_bytes >= settings.spill_unit_size * 2
    }

    /// Spills the chunks of each bucket as one run, sorted if the stream sorts them,
    /// and drops them.
    fn spill(&mut self) -> Result<()> {
        self.flush();
        for bucket in &mut self.buckets {
            if bucket.chunks.is_empty() {
                continue;
            }
            let chunks = std::mem::take(&mut bucket.chunks);
            let mut block = DataBlock::concat(&chunks)?;
            drop(chunks);
            if let Some(sort_desc) = &self.sort_desc {
                block = DataBlock::sort(&block, sort_desc, None)?;
            }
            bucket.spilled.push(spill_run(&self.spiller, &block)?);
        }
        self.chunk_bytes = 0;
        Ok(())
    }

    /// The rows of each bucket.
    pub(super) fn finish(&mut self) -> Vec<BucketData> {
        self.flush();
        self.chunk_bytes = 0;
        std::mem::take(&mut self.buckets)
    }
}

/// Spills a sorted run in pages, see [`PAGES_PER_RUN`], and returns where they are, in
/// order.
fn spill_run<S: SortSpiller>(spiller: &S, block: &DataBlock) -> Result<Vec<String>> {
    let page_bytes = (payload_bytes(block) / PAGES_PER_RUN).clamp(PAGE_MIN_BYTES, PAGE_MAX_BYTES);
    spill_pages(spiller, block, page_bytes)
}

/// The bytes of the values of `block`, without buffers its columns share with others.
fn payload_bytes(block: &DataBlock) -> usize {
    block
        .columns()
        .iter()
        .map(|entry| entry.memory_size_with_options(true))
        .sum()
}

/// Spills `block` in pages of about `page_bytes`, and returns where they are, in order.
/// A page of rows wider than the others is halved until it is at most twice that, or
/// one row.
fn spill_pages<S: SortSpiller>(
    spiller: &S,
    block: &DataBlock,
    page_bytes: usize,
) -> Result<Vec<String>> {
    let rows = block.num_rows();
    let page_rows = (rows * page_bytes / payload_bytes(block).max(1)).max(1);
    let mut pages = Vec::new();
    for start in (0..rows).step_by(page_rows) {
        let mut slices = vec![block.slice(start..(start + page_rows).min(rows))];
        while let Some(slice) = slices.pop() {
            let len = slice.num_rows();
            if len > 1 && payload_bytes(&slice) > page_bytes * 2 {
                slices.push(slice.slice(len / 2..len));
                slices.push(slice.slice(0..len / 2));
                continue;
            }
            pages.push(spiller.spill(slice)?);
        }
    }
    Ok(pages)
}

/// Reads spilled pages back one at a time, in order.
pub(super) fn read_pages<S: SortSpiller>(spiller: S, pages: Vec<String>) -> SortedBlockIterator {
    Box::new(
        pages
            .into_iter()
            .map(move |location| spiller.reader(&location)?.read()),
    )
}

/// Keeps the input blocks of one stream, assigns their rows to buckets, and gathers
/// each bucket into a chunk every [`FLUSH_BYTES`].
pub struct TransformWindowBucketCollect<S: SortSpiller> {
    hasher: PartitionHasher,
    scatter: BucketScatter<S>,
}

impl<S: SortSpiller> TransformWindowBucketCollect<S> {
    /// A spilled chunk is sorted by `sort_desc`, the order of the window.
    pub fn new(hasher: PartitionHasher, spiller: S, sort_desc: Vec<SortColumnDescription>) -> Self {
        Self {
            hasher,
            scatter: BucketScatter::new(spiller, Some(sort_desc)),
        }
    }
}

impl<S: SortSpiller> AccumulatingTransform for TransformWindowBucketCollect<S> {
    const NAME: &'static str = "TransformWindowBucketCollect";

    fn transform(&mut self, block: DataBlock) -> Result<Vec<DataBlock>> {
        if block.is_empty() {
            return Ok(vec![]);
        }
        let ids = self.hasher.buckets(&block)?;
        self.scatter.add(block, &ids)?;
        Ok(vec![])
    }

    fn on_finish(&mut self, output: bool) -> Result<Vec<DataBlock>> {
        if !output {
            return Ok(vec![]);
        }
        let buckets = self.scatter.finish();
        Ok(vec![DataBlock::empty_with_meta(Box::new(
            StreamBucketsMeta { buckets },
        ))])
    }
}

/// Waits for the buckets of every stream, then gives all of them to every worker.
pub struct WindowBucketFanout {
    inputs: Vec<Arc<InputPort>>,
    outputs: Vec<Arc<OutputPort>>,
    buckets: Vec<BucketData>,
    sent: bool,
}

impl WindowBucketFanout {
    pub fn create(
        inputs: Vec<Arc<InputPort>>,
        outputs: Vec<Arc<OutputPort>>,
    ) -> Box<dyn Processor> {
        Box::new(Self {
            inputs,
            outputs,
            buckets: (0..WINDOW_BUCKETS).map(|_| BucketData::default()).collect(),
            sent: false,
        })
    }
}

impl Processor for WindowBucketFanout {
    fn name(&self) -> String {
        "WindowBucketFanout".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.outputs.iter().all(|output| output.is_finished()) {
            self.inputs.iter().for_each(|input| input.finish());
            return Ok(Event::Finished);
        }
        if self.sent {
            self.outputs.iter().for_each(|output| output.finish());
            return Ok(Event::Finished);
        }

        let mut all_finished = true;
        for input in &self.inputs {
            if input.has_data() {
                let mut block = input.pull_data().unwrap()?;
                if let Some(meta) = block.take_meta().and_then(StreamBucketsMeta::downcast_from) {
                    for (all, stream) in self.buckets.iter_mut().zip(meta.buckets) {
                        all.append(stream);
                    }
                }
            }
            if !input.is_finished() {
                input.set_need_data();
                all_finished = false;
            }
        }
        if !all_finished {
            return Ok(Event::NeedData);
        }

        let live = self
            .outputs
            .iter()
            .filter(|output| !output.is_finished())
            .collect::<Vec<_>>();
        if live.iter().any(|output| !output.can_push()) {
            return Ok(Event::NeedConsume);
        }
        let buckets = Arc::new(WindowBuckets {
            buckets: std::mem::take(&mut self.buckets)
                .into_iter()
                .map(Mutex::new)
                .collect(),
            next: AtomicUsize::new(0),
        });
        for output in live {
            output.push_data(Ok(DataBlock::empty_with_meta(Box::new(WindowBucketsMeta(
                buckets.clone(),
            )))));
        }
        self.sent = true;
        Ok(Event::NeedConsume)
    }
}

/// How a bucket with spilled runs is merged back, a page of each run at a time.
#[derive(Clone)]
pub struct SpillMerge {
    pub schema: DataSchemaRef,
    pub enable_fixed_rows: bool,
    pub enable_loser_tree: bool,
}

/// Takes buckets one at a time, sorts each by the sort key, and gives its rows out in
/// blocks of up to `batch_rows`. A bucket holds whole partitions, so the window gets
/// each partition whole and in order.
///
/// A bucket with spilled runs, which are sorted, is merged back a page of each run at a
/// time, so a bucket larger than memory, as of one large partition, need not fit in it.
/// Sort keys the merge cannot encode, nested ones, are read back whole.
pub struct TransformWindowBucketSort<S: SortSpiller> {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    spiller: S,
    /// How a bucket with spilled runs is merged back, if its sort key can be merged.
    merge: Option<SpillMerge>,
    sort_desc: Vec<SortColumnDescription>,

    /// The distinct columns of the sort key, in their first place in it.
    key_columns: Vec<usize>,
    /// The sort key over the key columns.
    key_desc: Vec<SortColumnDescription>,
    /// The other columns.
    other_columns: Vec<usize>,
    num_columns: usize,
    num_partition_by: usize,
    top_n: Option<(usize, WindowPartitionTopNFunc)>,
    /// Also give out the rank of each row, as the last column, in place of a window.
    rank: Option<WindowPartitionTopNFunc>,
    batch_rows: usize,

    buckets: Option<Arc<WindowBuckets>>,
    /// The bucket being given out, a batch at a time.
    active: Option<ActiveBucket>,
    finished: bool,
    output_data: VecDeque<DataBlock>,
}

/// A bucket being given out a batch at a time, so only one batch of it is gathered at
/// once and the window releases the batches it is done with.
enum ActiveBucket {
    /// Chunks that are in order as they are, given out as they are.
    Chunks(VecDeque<DataBlock>),
    /// A grouped bucket: its rows in window order, gathered a batch at a time.
    Grouped {
        gather: Gather,
        ptrs: Vec<RowPtr>,
        order: Vec<u32>,
        ranks: Option<Vec<u64>>,
        start: usize,
    },
    /// A sorted bucket: its sorted key, and where to gather the other columns from.
    Sorted {
        keys: DataBlock,
        order: Vec<u32>,
        others: Option<(Gather, Vec<RowPtr>)>,
        /// The zero-based rank of each row, when ranks are given out.
        ranks: Option<Vec<u64>>,
        start: usize,
    },
    /// A bucket with spilled runs, merged a page at a time, and ranked as it goes when
    /// ranks are given out or cut.
    Merged {
        pages: SortedBlockIterator,
        /// The rows of the last page past a batch, given out next.
        rest: Option<DataBlock>,
        ranker: Option<PartitionTopN>,
    },
}

impl<S: SortSpiller> TransformWindowBucketSort<S> {
    #[allow(clippy::too_many_arguments)]
    pub fn create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        spiller: S,
        merge: SpillMerge,
        num_partition_keys: usize,
        sort_desc: &[SortColumnDescription],
        top_n: Option<(usize, WindowPartitionTopNFunc)>,
        rank: Option<WindowPartitionTopNFunc>,
        batch_rows: usize,
    ) -> Result<Box<dyn Processor>> {
        let num_columns = merge.schema.num_fields();
        let mergeable = sort_desc.iter().all(|desc| {
            VariableRowConverter::support_data_type(merge.schema.field(desc.offset).data_type())
        });
        let mut key_columns: Vec<usize> = Vec::new();
        let key_desc = sort_desc
            .iter()
            .map(|desc| {
                let position = match key_columns.iter().position(|&c| c == desc.offset) {
                    Some(position) => position,
                    None => {
                        key_columns.push(desc.offset);
                        key_columns.len() - 1
                    }
                };
                SortColumnDescription {
                    offset: position,
                    ..desc.clone()
                }
            })
            .collect::<Vec<_>>();
        let other_columns = (0..num_columns)
            .filter(|c| !key_columns.contains(c))
            .collect();
        Ok(Box::new(Self {
            input,
            output,
            spiller,
            merge: mergeable.then_some(merge),
            sort_desc: sort_desc.to_vec(),
            key_columns,
            key_desc,
            other_columns,
            num_columns,
            num_partition_by: num_partition_keys,
            top_n,
            rank,
            batch_rows: batch_rows.max(1),
            buckets: None,
            active: None,
            finished: false,
            output_data: VecDeque::new(),
        }))
    }

    fn project(block: &DataBlock, columns: &[usize]) -> DataBlock {
        DataBlock::new(
            columns
                .iter()
                .map(|&c| block.get_by_offset(c).clone())
                .collect(),
            block.num_rows(),
        )
    }

    /// The single value of each key column in all `chunks`, if every key column has
    /// one value.
    fn one_key(&self, chunks: &[DataBlock]) -> bool {
        self.key_columns.iter().all(|&column| {
            let mut value = None;
            chunks.iter().all(|chunk| {
                match chunk
                    .get_by_offset(column)
                    .to_column()
                    .domain()
                    .as_singleton()
                {
                    Some(scalar) => *value.get_or_insert_with(|| scalar.clone()) == scalar,
                    None => false,
                }
            })
        })
    }

    /// Sorts the rows of one bucket for output, or `None` when it has no rows.
    fn sort_bucket(&self, data: BucketData) -> Result<Option<ActiveBucket>> {
        if !data.spilled.is_empty()
            && let Some(merge) = &self.merge
        {
            return self.merge_bucket(data, merge).map(Some);
        }
        let mut chunks = data.chunks;
        for location in data.spilled.into_iter().flatten() {
            chunks.push(self.spiller.reader(&location)?.read()?);
        }
        chunks.retain(|chunk| !chunk.is_empty());
        if chunks.is_empty() {
            return Ok(None);
        }

        // Without ORDER BY, a bucket of one partition key is in order as it is: its
        // chunks go to the window as they are. Hashed buckets of few keys are often so.
        if self.key_desc.len() == self.num_partition_by
            && self.top_n.is_none()
            && self.rank.is_none()
            && self.one_key(&chunks)
        {
            return Ok(Some(ActiveBucket::Chunks(chunks.into())));
        }

        // The sort key of the bucket, next to each other.
        let keys = DataBlock::concat(
            &chunks
                .iter()
                .map(|chunk| Self::project(chunk, &self.key_columns))
                .collect::<Vec<_>>(),
        )?;
        let rows = keys.num_rows();
        if let Some(grouped) = self.group_bucket(&keys, &chunks) {
            return Ok(grouped);
        }
        let mut sort = SortCompare::new(self.key_desc.clone(), rows, LimitType::None);
        for desc in &self.key_desc {
            sort.visit_value(keys.get_by_offset(desc.offset).value())?;
            sort.increment_column_index();
        }
        let mut order = sort.take_permutation();
        let mut sorted_keys = keys.take(order.as_slice())?;
        drop(keys);

        // The bucket holds whole partitions: rank them as the window does.
        let func = self.rank.or(self.top_n.map(|(_, func)| func));
        let mut ranks = func.map(|func| {
            let positions = |range: std::ops::Range<usize>| {
                self.key_desc[range]
                    .iter()
                    .map(|desc| desc.offset)
                    .collect::<Vec<_>>()
            };
            PartitionTopN::new(
                positions(0..self.num_partition_by),
                positions(self.num_partition_by..self.key_desc.len()),
                1,
                func,
            )
            .ranks(&sorted_keys)
        });
        if let (Some((top, _)), Some(all)) = (self.top_n, &ranks) {
            // Keep only the rows within `top`, before the other columns are gathered.
            // Every row before a kept row in its partition is kept, so the ranks of the
            // kept rows stay as they are.
            let top = top as u64;
            if all.iter().any(|&rank| rank >= top) {
                let keep: Bitmap = all
                    .iter()
                    .map(|&rank| rank < top)
                    .collect::<MutableBitmap>()
                    .into();
                order = order
                    .iter()
                    .zip(keep.iter())
                    .filter_map(|(&p, k)| k.then_some(p))
                    .collect();
                sorted_keys = sorted_keys.filter_with_bitmap(&keep)?;
                ranks = Some(all.iter().copied().filter(|&rank| rank < top).collect());
            }
        }
        if self.rank.is_none() {
            ranks = None;
        }
        if sorted_keys.is_empty() {
            return Ok(None);
        }

        // The other columns are gathered a batch at a time, in order.
        let others = (!self.other_columns.is_empty()).then(|| {
            let blocks = chunks
                .iter()
                .map(|chunk| Self::project(chunk, &self.other_columns))
                .collect::<Vec<_>>();
            let gather = Gather::create(&blocks, self.other_columns.len());
            let mut ptrs = Vec::with_capacity(rows);
            for (chunk_index, chunk) in chunks.iter().enumerate() {
                ptrs.extend((0..chunk.num_rows() as u32).map(|row_index| RowPtr {
                    chunk_index: chunk_index as u32,
                    row_index,
                }));
            }
            (gather, ptrs)
        });
        Ok(Some(ActiveBucket::Sorted {
            keys: sorted_keys,
            order,
            others,
            ranks,
            start: 0,
        }))
    }

    /// Merges the spilled runs of a bucket and its chunks in memory, sorted as one more
    /// run, a page at a time. Past [`MAX_MERGE_RUNS`] runs, the shortest are merged
    /// into longer runs first.
    fn merge_bucket(&self, data: BucketData, merge: &SpillMerge) -> Result<ActiveBucket> {
        let chunks = data
            .chunks
            .into_iter()
            .filter(|chunk| !chunk.is_empty())
            .collect::<Vec<_>>();
        let tail = match chunks.is_empty() {
            true => None,
            false => {
                let block = DataBlock::concat(&chunks)?;
                drop(chunks);
                Some(DataBlock::sort(&block, &self.sort_desc, None)?)
            }
        };

        let mut spilled = data.spilled;
        spilled.sort_by_key(Vec::len);
        let mut spilled = VecDeque::from(spilled);
        while spilled.len() + usize::from(tail.is_some()) > MAX_MERGE_RUNS {
            // Each merge takes the place of `count` runs with one, so this many leave
            // `MAX_MERGE_RUNS` in all when there are few more.
            let count = (spilled.len() + usize::from(tail.is_some()) + 1 - MAX_MERGE_RUNS)
                .min(MAX_MERGE_RUNS);
            let runs = spilled.drain(..count).collect();
            spilled.push_back(self.merge_runs(runs, merge)?);
        }

        let mut runs = spilled
            .into_iter()
            .map(|pages| read_pages(self.spiller.clone(), pages))
            .collect::<Vec<_>>();
        if let Some(block) = tail {
            let (rows, batch_rows) = (block.num_rows(), self.batch_rows);
            runs.push(Box::new((0..rows).step_by(batch_rows).map(move |start| {
                Ok(block.slice(start..(start + batch_rows).min(rows)))
            })));
        }
        let pages = sort_merge_sources(
            merge.schema.clone(),
            self.batch_rows,
            self.sort_desc.clone(),
            runs,
            merge.enable_fixed_rows,
            merge.enable_loser_tree,
        )?;
        let func = self.rank.or(self.top_n.map(|(_, func)| func));
        let ranker = func.map(|func| {
            let offsets = |descs: &[SortColumnDescription]| {
                descs.iter().map(|desc| desc.offset).collect::<Vec<_>>()
            };
            PartitionTopN::new(
                offsets(&self.sort_desc[..self.num_partition_by]),
                offsets(&self.sort_desc[self.num_partition_by..]),
                1,
                func,
            )
        });
        Ok(ActiveBucket::Merged {
            pages,
            rest: None,
            ranker,
        })
    }

    /// Merges spilled runs into one, spilled again in pages of at most
    /// [`PAGE_MAX_BYTES`], and returns where its pages are.
    fn merge_runs(&self, runs: Vec<Vec<String>>, merge: &SpillMerge) -> Result<Vec<String>> {
        let runs = runs
            .into_iter()
            .map(|pages| read_pages(self.spiller.clone(), pages))
            .collect();
        let mut pages = Vec::new();
        for block in sort_merge_sources(
            merge.schema.clone(),
            self.batch_rows,
            self.sort_desc.clone(),
            runs,
            merge.enable_fixed_rows,
            merge.enable_loser_tree,
        )? {
            pages.extend(spill_pages(&self.spiller, &block?, PAGE_MAX_BYTES)?);
        }
        Ok(pages)
    }

    /// Puts the rows of a bucket in window order by grouping them by partition and
    /// sorting each partition, see `bucket_group`, when its key columns have typed views.
    /// The sort key and the other columns are then gathered together, once.
    fn group_bucket(&self, keys: &DataBlock, chunks: &[DataBlock]) -> Option<Option<ActiveBucket>> {
        let columns = (0..keys.num_columns())
            .map(|c| KeyColumn::create(keys.get_by_offset(c)))
            .collect::<Option<Vec<_>>>()?;
        let mut columns = columns.into_iter().map(Some).collect::<Vec<_>>();
        let mut take = |position: usize| columns[position].take();
        let partition = self.key_desc[..self.num_partition_by]
            .iter()
            .map(|desc| take(desc.offset))
            .collect::<Option<Vec<_>>>()?;
        let order_by = self.key_desc[self.num_partition_by..]
            .iter()
            .map(|desc| Some((take(desc.offset)?, desc.clone())))
            .collect::<Option<Vec<_>>>()?;

        let func = self.rank.or(self.top_n.map(|(_, func)| func));
        let grouped = group_order(
            keys.num_rows(),
            &partition,
            &order_by,
            func,
            self.top_n.map(|(top, _)| top),
        );
        if grouped.order.is_empty() {
            return Some(None);
        }
        let gather = Gather::create(chunks, self.num_columns);
        let mut ptrs = Vec::with_capacity(keys.num_rows());
        for (chunk_index, chunk) in chunks.iter().enumerate() {
            ptrs.extend((0..chunk.num_rows() as u32).map(|row_index| RowPtr {
                chunk_index: chunk_index as u32,
                row_index,
            }));
        }
        Some(Some(ActiveBucket::Grouped {
            gather,
            ptrs,
            order: grouped.order,
            ranks: if self.rank.is_some() {
                grouped.ranks
            } else {
                None
            },
            start: 0,
        }))
    }

    /// The next batch of the active bucket, or `None` when it is done.
    fn next_batch(&mut self) -> Result<Option<DataBlock>> {
        let (top_n, rank) = (self.top_n, self.rank);
        let Some(active) = self.active.as_mut() else {
            return Ok(None);
        };
        Ok(match active {
            ActiveBucket::Chunks(chunks) => {
                let Some(chunk) = chunks.pop_front() else {
                    return Ok(None);
                };
                let rows = chunk.num_rows();
                if rows > self.batch_rows {
                    chunks.push_front(chunk.slice(self.batch_rows..rows));
                    return Ok(Some(chunk.slice(0..self.batch_rows)));
                }
                Some(chunk)
            }
            ActiveBucket::Grouped {
                gather,
                ptrs,
                order,
                ranks,
                start,
            } => {
                let rows = order.len();
                if *start >= rows {
                    return Ok(None);
                }
                let end = (*start + self.batch_rows).min(rows);
                let batch = order[*start..end]
                    .iter()
                    .map(|&p| ptrs[p as usize])
                    .collect::<Vec<_>>();
                let mut entries = gather.take(&batch);
                if let Some(ranks) = ranks {
                    // Ranks start at one.
                    let ranks = ranks[*start..end].iter().map(|&rank| rank + 1).collect();
                    entries.push(UInt64Type::from_data(ranks).into());
                }
                *start = end;
                Some(DataBlock::new(entries, batch.len()))
            }
            ActiveBucket::Sorted {
                keys,
                order,
                others,
                ranks,
                start,
            } => {
                let rows = keys.num_rows();
                if *start >= rows {
                    return Ok(None);
                }
                let end = (*start + self.batch_rows).min(rows);
                let batch_keys = keys.slice(*start..end);
                let mut columns = vec![None; self.num_columns];
                for (position, &column) in self.key_columns.iter().enumerate() {
                    columns[column] = Some(batch_keys.get_by_offset(position).clone());
                }
                if let Some((gather, ptrs)) = others {
                    let batch = order[*start..end]
                        .iter()
                        .map(|&p| ptrs[p as usize])
                        .collect::<Vec<_>>();
                    for (entry, &column) in gather.take(&batch).into_iter().zip(&self.other_columns)
                    {
                        columns[column] = Some(entry);
                    }
                }
                let mut entries = columns.into_iter().map(Option::unwrap).collect::<Vec<_>>();
                if let Some(ranks) = ranks {
                    // Ranks start at one.
                    let ranks = ranks[*start..end].iter().map(|&rank| rank + 1).collect();
                    entries.push(UInt64Type::from_data(ranks).into());
                }
                let batch_rows = end - *start;
                *start = end;
                Some(DataBlock::new(entries, batch_rows))
            }
            ActiveBucket::Merged {
                pages,
                rest,
                ranker,
            } => loop {
                let page = match rest.take() {
                    Some(page) => page,
                    None => match pages.next().transpose()? {
                        Some(page) => page,
                        None => break None,
                    },
                };
                let rows = page.num_rows();
                let page = if rows > self.batch_rows {
                    *rest = Some(page.slice(self.batch_rows..rows));
                    page.slice(0..self.batch_rows)
                } else {
                    page
                };
                let Some(ranker) = ranker else {
                    break Some(page);
                };
                let mut ranks = ranker.ranks(&page);
                let mut page = page;
                if let Some((top, _)) = top_n
                    && ranks.iter().any(|&r| r >= top as u64)
                {
                    let keep: Bitmap = ranks
                        .iter()
                        .map(|&r| r < top as u64)
                        .collect::<MutableBitmap>()
                        .into();
                    page = page.filter_with_bitmap(&keep)?;
                    ranks.retain(|&r| r < top as u64);
                }
                if page.is_empty() {
                    continue;
                }
                if rank.is_some() {
                    // Ranks start at one.
                    let ranks = ranks.into_iter().map(|rank| rank + 1).collect();
                    page.add_entry(UInt64Type::from_data(ranks).into());
                }
                break Some(page);
            },
        })
    }
}

impl<S: SortSpiller> Processor for TransformWindowBucketSort<S> {
    fn name(&self) -> String {
        "TransformWindowBucketSort".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.input.finish();
            return Ok(Event::Finished);
        }
        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }
        if let Some(block) = self.output_data.pop_front() {
            self.output.push_data(Ok(block));
            return Ok(Event::NeedConsume);
        }
        if self.buckets.is_none() {
            if self.input.has_data() {
                let mut block = self.input.pull_data().unwrap()?;
                if let Some(meta) = block.take_meta().and_then(WindowBucketsMeta::downcast_from) {
                    self.buckets = Some(meta.0);
                }
            } else if self.input.is_finished() {
                self.output.finish();
                return Ok(Event::Finished);
            }
            if self.buckets.is_none() {
                self.input.set_need_data();
                return Ok(Event::NeedData);
            }
        }
        if self.finished {
            self.input.finish();
            self.output.finish();
            return Ok(Event::Finished);
        }
        Ok(Event::Sync)
    }

    fn process(&mut self) -> Result<()> {
        let buckets = self.buckets.clone().unwrap();
        // Give out one batch, taking buckets until one has rows.
        loop {
            if let Some(batch) = self.next_batch()? {
                self.output_data.push_back(batch);
                return Ok(());
            }
            // The bucket is done: drop its rows before taking the next.
            self.active = None;
            match buckets.take_next() {
                Some(data) => self.active = self.sort_bucket(data)?,
                None => {
                    self.finished = true;
                    return Ok(());
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::ColumnBuilder;
    use databend_common_expression::FromData;
    use databend_common_expression::Scalar;
    use databend_common_expression::types::ArgType;
    use databend_common_expression::types::F64;
    use databend_common_expression::types::Float64Type;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::VariantType;
    use databend_common_pipeline_transforms::MemorySettings;

    use super::*;

    /// Spills to memory, and counts the pages read back.
    #[derive(Clone)]
    struct MemSpill {
        settings: MemorySettings,
        pages: Arc<Mutex<Vec<DataBlock>>>,
        reads: Arc<AtomicUsize>,
        /// The pages read back before the last page spilled.
        reads_at_spill: Arc<AtomicUsize>,
    }

    impl MemSpill {
        fn new() -> Self {
            Self {
                settings: MemorySettings::builder().build(),
                pages: Arc::default(),
                reads: Arc::default(),
                reads_at_spill: Arc::default(),
            }
        }
    }

    struct MemReader(DataBlock);

    impl SpillReader for MemReader {
        fn read(self) -> Result<DataBlock> {
            Ok(self.0)
        }
    }

    impl SortSpiller for MemSpill {
        type Reader = MemReader;

        fn spill(&self, block: DataBlock) -> Result<String> {
            let mut pages = self.pages.lock().unwrap();
            self.reads_at_spill
                .store(self.reads.load(Ordering::Relaxed), Ordering::Relaxed);
            pages.push(block);
            Ok((pages.len() - 1).to_string())
        }

        fn reader(&self, location: &str) -> Result<MemReader> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            let page = location.parse::<usize>().unwrap();
            Ok(MemReader(self.pages.lock().unwrap()[page].clone()))
        }

        fn memory_settings(&self) -> &MemorySettings {
            &self.settings
        }
    }

    fn hasher(block: &DataBlock) -> PartitionHasher {
        key_hasher(block, &[0])
    }

    fn key_hasher(block: &DataBlock, partition_by: &[usize]) -> PartitionHasher {
        PartitionHasher::create(schema_of(block), partition_by).unwrap()
    }

    /// Keys the window puts in one partition fall in one bucket.
    #[test]
    fn test_equal_keys_share_a_bucket() -> Result<()> {
        let floats = DataBlock::new_from_columns(vec![Float64Type::from_opt_data(vec![
            Some(F64::from(-0.0)),
            Some(F64::from(0.0)),
            Some(F64::from(f64::NAN)),
            Some(F64::from(-f64::NAN)),
            None,
            None,
        ])]);
        let buckets = hasher(&floats).buckets(&floats)?;
        assert_eq!(buckets[0], buckets[1]);
        assert_eq!(buckets[2], buckets[3]);
        assert_eq!(buckets[4], buckets[5]);

        let key = |text: &str| {
            jsonb::parse_value(text.as_bytes())
                .unwrap()
                .to_vec()
                .unwrap()
        };
        let variants = DataBlock::new_from_columns(vec![VariantType::from_data(vec![
            key("1"),
            key("1.0"),
            key("1e0"),
        ])]);
        let buckets = hasher(&variants).buckets(&variants)?;
        assert_eq!(buckets[0], buckets[1]);
        assert_eq!(buckets[0], buckets[2]);

        // A key of many columns, one of them nested with variants in it.
        let array_type = DataType::Array(Box::new(DataType::Variant));
        let mut arrays = ColumnBuilder::with_capacity(&array_type, 2);
        for text in ["1", "1.0"] {
            arrays.push(Scalar::Array(VariantType::from_data(vec![key(text)])).as_ref());
        }
        let composite = DataBlock::new_from_columns(vec![
            Int32Type::from_data(vec![5, 5]),
            arrays.build(),
            VariantType::from_data(vec![key("2"), key("2.0")]),
            Float64Type::from_data(vec![F64::from(-0.0), F64::from(0.0)]),
        ]);
        let buckets = key_hasher(&composite, &[0, 1, 2, 3]).buckets(&composite)?;
        assert_eq!(buckets[0], buckets[1]);
        Ok(())
    }

    fn collect(blocks: Vec<DataBlock>) -> Result<Vec<BucketData>> {
        let mut collect =
            TransformWindowBucketCollect::new(hasher(&blocks[0]), MemSpill::new(), vec![]);
        for block in blocks {
            assert!(collect.transform(block)?.is_empty());
        }
        let mut out = collect.on_finish(true)?;
        let meta = out.pop().unwrap().take_meta().unwrap();
        Ok(StreamBucketsMeta::downcast_from(meta).unwrap().buckets)
    }

    fn ints(block: &DataBlock, offset: usize) -> Vec<i32> {
        (0..block.num_rows())
            .map(|i| {
                *block
                    .get_by_offset(offset)
                    .index(i)
                    .unwrap()
                    .as_number()
                    .unwrap()
                    .as_int32()
                    .unwrap()
            })
            .collect()
    }

    /// Input is gathered into one chunk per bucket every `FLUSH_BYTES`: no row is lost,
    /// every chunk holds one bucket, and no chunk is a tiny piece of one block.
    #[test]
    fn test_input_flushes_into_bucket_chunks() -> Result<()> {
        let rows = 64 * 1024;
        let blocks = (0..40)
            .map(|b| {
                DataBlock::new_from_columns(vec![
                    Int32Type::from_data(
                        (0..rows).map(|i| (i * 7 + b) % 100_000).collect::<Vec<_>>(),
                    ),
                    Int32Type::from_data((0..rows).map(|i| b * rows + i).collect::<Vec<_>>()),
                ])
            })
            .collect::<Vec<_>>();
        let total = blocks.iter().map(DataBlock::num_rows).sum::<usize>();
        let hasher = hasher(&blocks[0]);
        let buckets = collect(blocks)?;

        let mut seen = 0;
        let mut chunks = 0;
        for (bucket, data) in buckets.iter().enumerate() {
            assert!(data.spilled.is_empty());
            for chunk in &data.chunks {
                assert!(hasher.buckets(chunk)?.iter().all(|&b| b as usize == bucket));
                assert!(
                    chunk.num_rows() >= 1024,
                    "chunk of {} rows",
                    chunk.num_rows()
                );
                seen += chunk.num_rows();
                chunks += 1;
            }
        }
        assert_eq!(seen, total);
        // 40 blocks of 512 KiB flush about every 32 blocks: far fewer chunks than
        // a piece per block and bucket.
        assert!(chunks <= 3 * WINDOW_BUCKETS, "{chunks} chunks");
        Ok(())
    }

    /// The sort of the tests: by column 0, then by column 1 descending.
    fn sort_desc() -> Vec<SortColumnDescription> {
        let desc = |offset, asc| SortColumnDescription {
            offset,
            asc,
            nulls_first: false,
        };
        vec![desc(0, true), desc(1, false)]
    }

    /// Gives the buckets out the way a worker does, and the batches to `on_batch`.
    fn sort_with(
        buckets: Vec<BucketData>,
        spiller: MemSpill,
        schema: DataSchemaRef,
        top_n: Option<(usize, WindowPartitionTopNFunc)>,
        rank: Option<WindowPartitionTopNFunc>,
        enable_loser_tree: bool,
        mut on_batch: impl FnMut(&DataBlock),
    ) -> Result<Vec<DataBlock>> {
        let shared = Arc::new(WindowBuckets {
            buckets: buckets.into_iter().map(Mutex::new).collect(),
            next: AtomicUsize::new(0),
        });
        let merge = SpillMerge {
            schema,
            enable_fixed_rows: false,
            enable_loser_tree,
        };
        let mut sort = TransformWindowBucketSort::<MemSpill>::create(
            InputPort::create(),
            OutputPort::create(),
            spiller,
            merge,
            1,
            &sort_desc(),
            top_n,
            rank,
            1000,
        )?;
        let sort = sort
            .as_any()
            .downcast_mut::<TransformWindowBucketSort<MemSpill>>()
            .unwrap();
        sort.buckets = Some(shared);
        let mut out = Vec::new();
        while !sort.finished {
            sort.process()?;
            for batch in sort.output_data.drain(..) {
                on_batch(&batch);
                out.push(batch);
            }
        }
        Ok(out)
    }

    fn schema_of(block: &DataBlock) -> DataSchemaRef {
        DataSchemaRefExt::create(
            block
                .columns()
                .iter()
                .enumerate()
                .map(|(i, entry)| DataField::new(&format!("c{i}"), entry.data_type()))
                .collect(),
        )
    }

    /// Takes all buckets the way the workers do and sorts them.
    fn sort_all(
        buckets: Vec<BucketData>,
        top_n: Option<(usize, WindowPartitionTopNFunc)>,
    ) -> Result<Vec<DataBlock>> {
        let schema = DataSchemaRefExt::create(vec![
            DataField::new("k", Int32Type::data_type()),
            DataField::new("o", Int32Type::data_type()),
        ]);
        sort_with(buckets, MemSpill::new(), schema, top_n, None, true, |_| {})
    }

    /// Every partition comes out whole, in one run, sorted by the order column, and a
    /// top-n cut keeps exactly its first rows.
    #[test]
    fn test_buckets_give_whole_sorted_partitions() -> Result<()> {
        let blocks = (0..6)
            .map(|b| {
                DataBlock::new_from_columns(vec![
                    Int32Type::from_data((0..5000).map(|i| (i * 13 + b) % 700).collect::<Vec<_>>()),
                    Int32Type::from_data((0..5000).map(|i| b * 5000 + i).collect::<Vec<_>>()),
                ])
            })
            .collect::<Vec<_>>();
        for top_n in [None, Some((3, WindowPartitionTopNFunc::RowNumber))] {
            let out = sort_all(collect(blocks.clone())?, top_n)?;
            assert!(out.iter().all(|block| block.num_rows() <= 1000));
            let keys = out.iter().flat_map(|b| ints(b, 0)).collect::<Vec<_>>();
            let orders = out.iter().flat_map(|b| ints(b, 1)).collect::<Vec<_>>();
            let mut runs = std::collections::HashMap::new();
            for i in 0..keys.len() {
                if i == 0 || keys[i] != keys[i - 1] {
                    assert!(
                        runs.insert(keys[i], i).is_none(),
                        "partition {} split",
                        keys[i]
                    );
                } else {
                    assert!(orders[i - 1] > orders[i], "partition {} unsorted", keys[i]);
                }
            }
            assert_eq!(runs.len(), 700);
            let expected_rows = match top_n {
                None => 30000,
                Some((top, _)) => 700 * top,
            };
            assert_eq!(keys.len(), expected_rows);
        }
        Ok(())
    }

    /// A bucket of spilled runs of one partition is merged back a page of each run at a
    /// time, and is ranked and cut across pages as a whole.
    #[test]
    fn test_spilled_runs_merge_a_page_at_a_time() -> Result<()> {
        let spiller = MemSpill::new();
        let (runs, rows_per_run) = (4, 20000);
        // One partition, its orders dealt to the runs and the rows in memory in turn.
        let run = |r: i32, parts: i32| {
            let orders = (0..rows_per_run).map(|i| i * parts + r).collect::<Vec<_>>();
            let block = DataBlock::new_from_columns(vec![
                Int32Type::from_data(vec![7; orders.len()]),
                Int32Type::from_data(orders.clone()),
                StringType::from_data(
                    orders
                        .iter()
                        .map(|o| format!("{o:0>200}"))
                        .collect::<Vec<_>>(),
                ),
            ]);
            DataBlock::sort(&block, &sort_desc(), None)
        };
        let mut data = BucketData::default();
        for r in 0..runs {
            data.spilled.push(spill_run(&spiller, &run(r, runs + 1)?)?);
        }
        data.chunks.push(run(runs, runs + 1)?);
        let schema = schema_of(&data.chunks[0]);
        let pages = spiller.pages.lock().unwrap().len();
        assert!(pages >= 4 * runs as usize, "{pages} pages");
        let total = (runs + 1) * rows_per_run;

        for (top_n, rank) in [
            (None, Some(WindowPartitionTopNFunc::RowNumber)),
            (Some((2500, WindowPartitionTopNFunc::RowNumber)), None),
        ] {
            let data = BucketData {
                chunks: data.chunks.clone(),
                spilled: data.spilled.clone(),
            };
            spiller.reads.store(0, Ordering::Relaxed);
            let mut first_reads = None;
            let out = sort_with(
                vec![data],
                spiller.clone(),
                schema.clone(),
                top_n,
                rank,
                true,
                |_| {
                    first_reads.get_or_insert(spiller.reads.load(Ordering::Relaxed));
                },
            )?;
            // The first batch needs the first page of each run only.
            assert_eq!(first_reads, Some(runs as usize));
            assert_eq!(spiller.reads.load(Ordering::Relaxed), pages);

            let orders = out.iter().flat_map(|b| ints(b, 1)).collect::<Vec<_>>();
            let kept = top_n.map_or(total, |(top, _)| top as i32);
            assert_eq!(
                orders,
                (0..total).rev().take(kept as usize).collect::<Vec<_>>()
            );
            if rank.is_some() {
                let ranks = out
                    .iter()
                    .flat_map(|b| {
                        (0..b.num_rows()).map(move |i| {
                            *b.get_by_offset(3)
                                .index(i)
                                .unwrap()
                                .as_number()
                                .unwrap()
                                .as_u_int64()
                                .unwrap()
                        })
                    })
                    .collect::<Vec<_>>();
                assert_eq!(ranks, (1..=total as u64).collect::<Vec<_>>());
            }
        }
        Ok(())
    }

    fn ranks(block: &DataBlock, offset: usize) -> Vec<u64> {
        (0..block.num_rows())
            .map(|i| {
                *block
                    .get_by_offset(offset)
                    .index(i)
                    .unwrap()
                    .as_number()
                    .unwrap()
                    .as_u_int64()
                    .unwrap()
            })
            .collect()
    }

    /// A bucket of many spilled runs is merged in passes of at most `MAX_MERGE_RUNS`
    /// runs, the last one too, and keeps its rows, ranks and top-n cut whole, with ties
    /// across runs and passes.
    #[test]
    fn test_many_spilled_runs_merge_in_bounded_passes() -> Result<()> {
        use WindowPartitionTopNFunc::*;
        let rows_per_run = 20;
        // Row `g` is in partition `g % 2`, with order `g / 8`: ties of four rows, each
        // from another run.
        let block = |rows: std::ops::Range<i32>| {
            let rows = rows.collect::<Vec<_>>();
            let block = DataBlock::new_from_columns(vec![
                Int32Type::from_data(rows.iter().map(|g| g % 2).collect::<Vec<_>>()),
                Int32Type::from_data(rows.iter().map(|g| g / 8).collect::<Vec<_>>()),
                Int32Type::from_data(rows.clone()),
            ]);
            DataBlock::sort(&block, &sort_desc(), None)
        };
        for (runs, tail) in [
            (16, false),
            (17, false),
            (15, true),
            (16, true),
            (300, true),
        ] {
            let spiller = MemSpill::new();
            let mut data = BucketData::default();
            for r in 0..runs {
                // Rows dealt to the runs in turn.
                let rows = (0..rows_per_run).map(|i| i * runs + r).collect::<Vec<_>>();
                let block = DataBlock::new_from_columns(vec![
                    Int32Type::from_data(rows.iter().map(|g| g % 2).collect::<Vec<_>>()),
                    Int32Type::from_data(rows.iter().map(|g| g / 8).collect::<Vec<_>>()),
                    Int32Type::from_data(rows.clone()),
                ]);
                let block = DataBlock::sort(&block, &sort_desc(), None)?;
                data.spilled.push(spill_run(&spiller, &block)?);
            }
            let total = rows_per_run * runs + if tail { 100 } else { 0 };
            if tail {
                data.chunks.push(block(rows_per_run * runs..total)?);
            }
            let schema = DataSchemaRefExt::create(vec![
                DataField::new("k", Int32Type::data_type()),
                DataField::new("o", Int32Type::data_type()),
                DataField::new("g", Int32Type::data_type()),
            ]);

            for func in [RowNumber, Rank, DenseRank] {
                for (top, enable_loser_tree) in [(None, true), (Some(40), false), (Some(40), true)]
                {
                    let data = BucketData {
                        chunks: data.chunks.clone(),
                        spilled: data.spilled.clone(),
                    };
                    spiller.reads.store(0, Ordering::Relaxed);
                    spiller.reads_at_spill.store(0, Ordering::Relaxed);
                    let mut final_reads = None;
                    let out = sort_with(
                        vec![data],
                        spiller.clone(),
                        schema.clone(),
                        top.map(|top| (top, func)),
                        Some(func),
                        enable_loser_tree,
                        |batch| {
                            assert!(batch.num_rows() <= 1000);
                            final_reads.get_or_insert_with(|| {
                                spiller.reads.load(Ordering::Relaxed)
                                    - spiller.reads_at_spill.load(Ordering::Relaxed)
                            });
                        },
                    )?;
                    // The last merge reads at most one page of each of its runs before
                    // its first batch.
                    assert!(final_reads.unwrap() <= MAX_MERGE_RUNS, "{final_reads:?}");

                    for k in 0..2 {
                        let mut orders = Vec::new();
                        let mut got = Vec::new();
                        let mut rows = Vec::new();
                        for b in &out {
                            for (i, key) in ints(b, 0).into_iter().enumerate() {
                                if key == k {
                                    orders.push(ints(b, 1)[i]);
                                    rows.push(ints(b, 2)[i]);
                                    got.push(ranks(b, 3)[i]);
                                }
                            }
                        }
                        let mut expected_orders = (0..total)
                            .filter(|g| g % 2 == k)
                            .map(|g| g / 8)
                            .collect::<Vec<_>>();
                        expected_orders.sort_unstable_by(|a, b| b.cmp(a));
                        let expected = expected_orders
                            .iter()
                            .enumerate()
                            .map(|(i, &o)| match func {
                                RowNumber => i as u64 + 1,
                                Rank => {
                                    expected_orders.iter().filter(|&&p| p > o).count() as u64 + 1
                                }
                                DenseRank => (expected_orders[0] - o) as u64 + 1,
                            })
                            .filter(|&rank| top.is_none_or(|top| rank <= top as u64))
                            .collect::<Vec<_>>();
                        assert_eq!(got, expected, "runs {runs}, tail {tail}, {func:?}, {top:?}");
                        assert_eq!(&orders[..], &expected_orders[..orders.len()]);
                        rows.sort_unstable();
                        rows.dedup();
                        assert_eq!(rows.len(), got.len());
                    }
                }
            }
        }
        Ok(())
    }

    /// Wide rows next to each other are spilled in pages of their own, not in a page of
    /// the average width.
    #[test]
    fn test_clustered_wide_rows_split_pages() -> Result<()> {
        let spiller = MemSpill::new();
        let wide = 1024 * 1024;
        let values = (0..1024)
            .map(|i| match i {
                500..524 => "w".repeat(wide),
                _ => "n".to_string(),
            })
            .collect::<Vec<_>>();
        let block = DataBlock::new_from_columns(vec![StringType::from_data(values.clone())]);
        let pages = spill_pages(&spiller, &block, PAGE_MAX_BYTES)?;
        let pages = spiller.pages.lock().unwrap()[..pages.len()].to_vec();
        assert!(pages.len() > 2, "{} pages", pages.len());
        for page in &pages {
            assert!(page.num_rows() == 1 || payload_bytes(page) <= PAGE_MAX_BYTES * 2);
        }
        let back = pages
            .iter()
            .flat_map(|page| {
                let column = page.get_by_offset(0).to_column();
                (0..page.num_rows())
                    .map(move |i| column.index(i).unwrap().into_string().unwrap().to_string())
            })
            .collect::<Vec<_>>();
        assert_eq!(back, values);
        Ok(())
    }

    /// A bucket of one spilled run of large pages is given out in batches of the batch
    /// rows at most.
    #[test]
    fn test_one_spilled_run_keeps_the_batch_rows() -> Result<()> {
        let spiller = MemSpill::new();
        let rows = 20000;
        let block = DataBlock::new_from_columns(vec![
            Int32Type::from_data(vec![7; rows]),
            Int32Type::from_data((0..rows as i32).collect::<Vec<_>>()),
            StringType::from_data((0..rows).map(|o| format!("{o:0>200}")).collect::<Vec<_>>()),
        ]);
        let block = DataBlock::sort(&block, &sort_desc(), None)?;
        let schema = schema_of(&block);
        let mut data = BucketData::default();
        data.spilled.push(spill_run(&spiller, &block)?);
        let pages = spiller.pages.lock().unwrap().clone();
        assert!(pages.iter().all(|page| page.num_rows() > 1000));
        for rank in [None, Some(WindowPartitionTopNFunc::RowNumber)] {
            let data = BucketData {
                chunks: vec![],
                spilled: data.spilled.clone(),
            };
            let out = sort_with(
                vec![data],
                spiller.clone(),
                schema.clone(),
                None,
                rank,
                true,
                |batch| {
                    assert!(batch.num_rows() <= 1000, "{} rows", batch.num_rows());
                },
            )?;
            let orders = out.iter().flat_map(|b| ints(b, 1)).collect::<Vec<_>>();
            assert_eq!(orders, (0..rows as i32).rev().collect::<Vec<_>>());
        }
        Ok(())
    }
}
