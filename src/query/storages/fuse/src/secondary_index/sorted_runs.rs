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

//! Lays out the index rows of a refresh in sorted runs: blocks whose `index_key` ranges do
//! not overlap within a run.
//!
//! The index rows of each base block arrive sorted by `index_key`, NULL last, an order of the
//! cluster key of the hidden table, which keeps only a prefix of a string key, too.
//! [`SortedRunWriter`] buffers them up to a memory budget, a run, then cuts the run by key
//! into partitions of whole output blocks, one for each [`SortedRunMerger`]. Each merger
//! merges its partition, K-way, into blocks, one at a time, for the serializer after it:
//! partitions hold disjoint key ranges, so the blocks of a run do not overlap. A merge never
//! holds a second copy of the run: it gathers each output block from the buffered blocks,
//! and only the keys of the head slice of each block are encoded at once. The writer reads
//! the next run once the mergers are done with the last one. Runs overlap each other; the
//! recluster after the refresh merges them.
//!
//! A run holds the block ID of each row as the position of the base block in a table of the
//! run, 4 bytes instead of the 24 of a binary UUID, and the mergers write the UUIDs back
//! into each block they emit.

use std::any::Any;
use std::collections::VecDeque;
use std::fmt::Debug;
use std::fmt::Formatter;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::BlockSize;
use databend_common_expression::BlockThresholds;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::FromData;
use databend_common_expression::Scalar;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::local_block_meta_serde;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::UInt32Type;
use databend_common_expression::types::binary::BinaryColumnBuilder;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline_transforms::sorts::SortedBlockIterator;
use databend_common_pipeline_transforms::sorts::core::RowConverter;
use databend_common_pipeline_transforms::sorts::core::SortKeyDescription;
use databend_common_pipeline_transforms::sorts::core::VariableRowConverter;
use databend_common_pipeline_transforms::sorts::sort_merge_sources;
use log::info;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
use uuid::Uuid;

/// Rows of a buffered block whose keys the merge encodes at once.
const MERGE_SLICE_ROWS: usize = 1024;
/// Keys sampled from each buffered block to cut a run into partitions.
const SAMPLES_PER_BLOCK: usize = 64;
/// The smallest run budget, for nodes with little memory.
const MIN_RUN_BYTES: usize = 256 << 20;
/// The run budget when the memory of queries is not limited.
const UNLIMITED_RUN_BYTES: usize = 4 << 30;
/// The offset of the block ID in the index rows, a binary UUID in those the build emits and
/// the mergers write, its position in the table of the run in a run.
const BLOCK_ID_OFFSET: usize = 1;
/// Bytes a row of a binary UUID column takes: the UUID and its offset.
const BINARY_UUID_ROW_BYTES: usize = 16 + size_of::<u64>();

/// Bytes of index rows a run buffers, given `max_memory_usage` and `max_query_memory_usage`:
/// half the memory a query may use on a node, at least [`MIN_RUN_BYTES`]. The merge of a run
/// holds the run, the encoded keys of one slice of each buffered block, and the blocks on
/// their way to the serializers, about two per thread; the other half is left to them and to
/// the reads before.
pub fn run_memory_budget(max_memory_usage: u64, max_query_memory_usage: u64) -> usize {
    let limit = match (max_memory_usage as usize, max_query_memory_usage as usize) {
        (0, 0) => return UNLIMITED_RUN_BYTES,
        (0, limit) | (limit, 0) => limit,
        (node, query) => node.min(query),
    };
    (limit / 2).max(MIN_RUN_BYTES)
}

/// How the index rows are sorted and cut.
#[derive(Clone)]
pub struct SortedRunLayout {
    /// The index rows in a run, see [`SortedRunLayout::run_schema`].
    pub schema: DataSchemaRef,
    /// The order of `index_key`.
    pub sort_desc: Arc<[SortColumnDescription]>,
    pub thresholds: BlockThresholds,
    pub budget: usize,
    /// The mergers, which a run is cut into as many partitions as.
    pub partitions: usize,
    pub enable_fixed_rows: bool,
    pub enable_loser_tree: bool,
    /// Counts the runs written.
    pub runs: Arc<AtomicUsize>,
}

/// Index rows of one key range of a run, each block sorted, to merge into blocks of
/// `block_rows` rows.
pub struct RunPartition {
    blocks: Vec<DataBlock>,
    block_rows: usize,
    /// The block IDs of the run, by position.
    block_ids: Arc<[Uuid]>,
}

/// The index rows of a run: blocks of `(index_key, position of the block ID)`, and the
/// block IDs by position.
pub struct Run {
    blocks: Vec<DataBlock>,
    block_ids: Arc<[Uuid]>,
}

impl Run {
    /// Takes the blocks of index rows the build emits, each of one base block, its ID a
    /// constant, and keeps each ID once.
    pub fn try_new(blocks: Vec<DataBlock>) -> Result<Self> {
        let mut block_ids = Vec::with_capacity(blocks.len());
        let blocks = blocks
            .into_iter()
            .map(|block| {
                let rows = block.num_rows();
                let id = match block.get_by_offset(BLOCK_ID_OFFSET).as_scalar() {
                    Some(Scalar::Binary(id)) => Uuid::from_slice(id).map_err(|e| {
                        ErrorCode::Internal(format!("invalid block ID of index rows: {e}"))
                    })?,
                    _ => {
                        return Err(ErrorCode::Internal(
                            "the index rows of a base block do not hold one block ID",
                        ));
                    }
                };
                let position = u32::try_from(block_ids.len())?;
                block_ids.push(id);
                let mut entries = block.take_columns();
                entries[BLOCK_ID_OFFSET] = UInt32Type::from_data(vec![position; rows]).into();
                Ok(DataBlock::new(entries, rows))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Run {
            blocks,
            block_ids: block_ids.into(),
        })
    }

    /// Bytes the index rows of `block`, as the build emits them, take in a run.
    pub fn row_bytes(block: &DataBlock) -> usize {
        let keys = block.get_by_offset(0).memory_size();
        keys + block.num_rows() * size_of::<u32>()
    }
}

/// `block` of a run, with the block IDs it points at written back as binary UUIDs.
fn write_block_ids(block: DataBlock, block_ids: &[Uuid]) -> Result<DataBlock> {
    let rows = block.num_rows();
    let positions = block
        .get_by_offset(BLOCK_ID_OFFSET)
        .downcast::<UInt32Type>()?;
    let mut builder = BinaryColumnBuilder::with_capacity(rows, rows * 16);
    for position in positions.iter() {
        let id = block_ids.get(position as usize).ok_or_else(|| {
            ErrorCode::Internal(format!("index rows point at block {position} of a run"))
        })?;
        builder.put_slice(id.as_bytes());
        builder.commit_row();
    }
    let mut entries = block.take_columns();
    entries[BLOCK_ID_OFFSET] = Column::Binary(builder.build()).into();
    Ok(DataBlock::new(entries, rows))
}

impl SortedRunLayout {
    /// The index rows in a run, of `schema`, those of the hidden table: the block ID is the
    /// position in the table of the run.
    pub fn run_schema(schema: &DataSchema) -> DataSchemaRef {
        DataSchemaRefExt::create(vec![
            schema.field(0).clone(),
            DataField::new(
                schema.field(BLOCK_ID_OFFSET).name(),
                DataType::Number(NumberDataType::UInt32),
            ),
        ])
    }

    /// Cuts `run`, blocks each sorted by the layout, into partitions of disjoint key ranges,
    /// in key order, of whole blocks: the blocks a compaction of the run would cut, evenly,
    /// so each is full once the run is.
    pub fn partition(&self, run: Run) -> Result<Vec<RunPartition>> {
        let Run {
            blocks: run,
            block_ids,
        } = run;
        // The size of the blocks the mergers emit, with binary block IDs.
        let size = run
            .iter()
            .map(|block| {
                let rows = block.num_rows();
                let keys = block.estimate_block_size(1);
                BlockSize::new(rows, keys + rows * BINARY_UUID_ROW_BYTES, 0)
            })
            .sum::<BlockSize>();
        let (pieces, _) = self.thresholds.compact_split(size);
        let pieces = pieces.max(1);
        let block_rows = size.rows.div_ceil(pieces).max(1);
        let partitions = self.partitions.min(pieces);
        let key_type = self.schema.field(self.sort_desc[0].offset).data_type();
        if partitions <= 1 || run.len() <= 1 || !VariableRowConverter::support_data_type(key_type) {
            return Ok(vec![RunPartition {
                blocks: run,
                block_rows,
                block_ids,
            }]);
        }

        // Keys comparable as bytes in the order of the layout.
        let desc = SortKeyDescription::new(self.sort_desc.clone(), self.schema.clone(), false)?;
        let converter = VariableRowConverter::new(desc)?;
        // Blocks of the same distribution are sampled at staggered positions, so that the
        // samples together tell apart as many shares of the rows as there are samples.
        let mut samples = Vec::with_capacity(run.len());
        let steps = SAMPLES_PER_BLOCK * run.len();
        for (offset, block) in run.iter().enumerate() {
            let rows = block.num_rows();
            let mut positions = (0..SAMPLES_PER_BLOCK)
                .map(|i| ((i * run.len() + offset) * rows / steps) as u32)
                .collect::<Vec<_>>();
            positions.dedup();
            samples.push(block.take(positions.as_slice())?);
        }
        let samples = converter.convert(&DataBlock::concat(&samples)?)?;
        let mut samples = samples.iter().collect::<Vec<_>>();
        samples.sort_unstable();
        // The upper bound of each partition but the last, by the share of the rows it ends
        // at: a whole number of blocks.
        let mut bounds: Vec<Vec<u8>> = Vec::with_capacity(partitions - 1);
        for i in 1..partitions {
            let rank = (i * pieces / partitions * block_rows).min(size.rows);
            // The last key of the partition, the `rank`-th, at the same share of the samples.
            let position = (rank * samples.len() / size.rows).saturating_sub(1);
            let sample = samples[position.min(samples.len() - 1)];
            if bounds.last().is_none_or(|last| last.as_slice() < sample) {
                bounds.push(sample.to_vec());
            }
        }

        let mut parts = (0..=bounds.len()).map(|_| Vec::new()).collect::<Vec<_>>();
        for block in run {
            let rows = block.num_rows();
            let mut start = 0;
            for (part, bound) in bounds.iter().enumerate() {
                let end = upper_bound(&converter, &block, start, bound)?;
                if end > start {
                    parts[part].push(block.slice(start..end));
                }
                start = end;
            }
            if rows > start {
                parts[bounds.len()].push(block.slice(start..rows));
            }
        }
        Ok(parts
            .into_iter()
            .filter(|blocks| !blocks.is_empty())
            .map(|blocks| {
                let rows = blocks.iter().map(DataBlock::num_rows).sum::<usize>();
                let pieces = ((rows + block_rows / 2) / block_rows).max(1);
                RunPartition {
                    blocks,
                    block_rows: rows.div_ceil(pieces),
                    block_ids: block_ids.clone(),
                }
            })
            .collect())
    }

    /// Merges `partition` into blocks of index rows, with binary block IDs, in the order of
    /// the layout.
    pub fn merge(&self, partition: RunPartition) -> Result<SortedBlockIterator> {
        let RunPartition {
            mut blocks,
            block_rows,
            block_ids,
        } = partition;
        let merged = if blocks.len() == 1 {
            slices(blocks.pop().unwrap(), block_rows)
        } else {
            let sources = blocks
                .into_iter()
                .map(|block| slices(block, MERGE_SLICE_ROWS))
                .collect();
            sort_merge_sources(
                self.schema.clone(),
                block_rows,
                self.sort_desc.to_vec(),
                sources,
                self.enable_fixed_rows,
                self.enable_loser_tree,
            )?
        };
        Ok(Box::new(
            merged.map(move |block| write_block_ids(block?, &block_ids)),
        ))
    }
}

/// The rows of `block`, sorted, before the first row from `start` on whose key is above
/// `bound`.
fn upper_bound(
    converter: &VariableRowConverter,
    block: &DataBlock,
    start: usize,
    bound: &[u8],
) -> Result<usize> {
    let (mut low, mut high) = (start, block.num_rows());
    while low < high {
        let mid = (low + high) / 2;
        let key = converter.convert(&block.slice(mid..mid + 1))?;
        if key.index(0).unwrap() <= bound {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    Ok(low)
}

/// `block` in slices of at most `rows` rows.
fn slices(block: DataBlock, rows: usize) -> SortedBlockIterator {
    let num_rows = block.num_rows();
    Box::new(
        (0..num_rows)
            .step_by(rows)
            .map(move |start| Ok(block.slice(start..(start + rows).min(num_rows)))),
    )
}

/// A partition of a run on its way to a merger, with the permit the writer waits for.
struct RunPartitionMeta {
    partition: RunPartition,
    permit: OwnedSemaphorePermit,
}

impl Debug for RunPartitionMeta {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(
            f,
            "RunPartitionMeta({} blocks)",
            self.partition.blocks.len()
        )
    }
}

local_block_meta_serde!(RunPartitionMeta);
#[typetag::serde(name = "secondary_index_run_partition")]
impl BlockMetaInfo for RunPartitionMeta {}

/// Buffers sorted blocks of index rows into runs, and hands each run on in partitions.
pub struct SortedRunWriter {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    layout: SortedRunLayout,
    run: Vec<DataBlock>,
    run_bytes: usize,
    flush: bool,
    partitions: VecDeque<DataBlock>,
    /// A permit for each merger; a partition holds one until it is merged.
    mergers: Arc<Semaphore>,
    /// Whether to wait for the mergers to be done with the last run.
    draining: bool,
}

impl SortedRunWriter {
    pub fn create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        layout: SortedRunLayout,
    ) -> Box<dyn Processor> {
        let mergers = Arc::new(Semaphore::new(layout.partitions));
        Box::new(SortedRunWriter {
            input,
            output,
            layout,
            run: Vec::new(),
            run_bytes: 0,
            flush: false,
            partitions: VecDeque::new(),
            mergers,
            draining: false,
        })
    }
}

#[async_trait::async_trait]
impl Processor for SortedRunWriter {
    fn name(&self) -> String {
        "SecondaryIndexSortedRunWriter".to_string()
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
        if let Some(partition) = self.partitions.pop_front() {
            self.output.push_data(Ok(partition));
            return Ok(Event::NeedConsume);
        }
        if self.draining {
            return Ok(Event::Async);
        }
        if self.flush {
            return Ok(Event::Sync);
        }
        if self.input.has_data() {
            let block = self.input.pull_data().unwrap()?;
            if !block.is_empty() {
                self.run_bytes += Run::row_bytes(&block);
                self.run.push(block);
            }
            if self.run_bytes >= self.layout.budget {
                self.flush = true;
                return Ok(Event::Sync);
            }
        }
        if self.input.is_finished() {
            if !self.run.is_empty() {
                self.flush = true;
                return Ok(Event::Sync);
            }
            self.output.finish();
            return Ok(Event::Finished);
        }
        self.input.set_need_data();
        Ok(Event::NeedData)
    }

    fn process(&mut self) -> Result<()> {
        self.flush = false;
        let run = std::mem::take(&mut self.run);
        let runs = self.layout.runs.fetch_add(1, Ordering::Relaxed) + 1;
        let rows = run.iter().map(DataBlock::num_rows).sum::<usize>();
        let blocks = run.len();
        let partitions = self.layout.partition(Run::try_new(run)?)?;
        info!(
            "sorted run {runs} of index rows: {rows} rows, {} bytes, of {blocks} blocks, in {} partitions",
            self.run_bytes,
            partitions.len()
        );
        self.run_bytes = 0;
        for partition in partitions {
            let permit = self.mergers.clone().try_acquire_owned().map_err(|_| {
                ErrorCode::Internal("a run has more partitions than index row mergers")
            })?;
            let meta = RunPartitionMeta { partition, permit };
            self.partitions
                .push_back(DataBlock::empty_with_meta(Box::new(meta)));
        }
        self.draining = true;
        Ok(())
    }

    async fn async_process(&mut self) -> Result<()> {
        let permits = self.layout.partitions as u32;
        let _all = self
            .mergers
            .acquire_many(permits)
            .await
            .map_err(|_| ErrorCode::Internal("index row mergers are gone"))?;
        self.draining = false;
        Ok(())
    }
}

/// Merges partitions of runs into blocks, one block at a time.
pub struct SortedRunMerger {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    layout: SortedRunLayout,
    partition: Option<RunPartitionMeta>,
    merging: Option<(SortedBlockIterator, OwnedSemaphorePermit)>,
    output_data: Option<DataBlock>,
}

impl SortedRunMerger {
    pub fn create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        layout: SortedRunLayout,
    ) -> Box<dyn Processor> {
        Box::new(SortedRunMerger {
            input,
            output,
            layout,
            partition: None,
            merging: None,
            output_data: None,
        })
    }
}

impl Processor for SortedRunMerger {
    fn name(&self) -> String {
        "SecondaryIndexSortedRunMerger".to_string()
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
        if let Some(block) = self.output_data.take() {
            self.output.push_data(Ok(block));
            return Ok(Event::NeedConsume);
        }
        if self.partition.is_some() || self.merging.is_some() {
            return Ok(Event::Sync);
        }
        if self.input.has_data() {
            let mut block = self.input.pull_data().unwrap()?;
            let meta = block
                .take_meta()
                .and_then(RunPartitionMeta::downcast_from)
                .ok_or_else(|| ErrorCode::Internal("expected a partition of index rows"))?;
            self.partition = Some(meta);
            return Ok(Event::Sync);
        }
        if self.input.is_finished() {
            self.output.finish();
            return Ok(Event::Finished);
        }
        self.input.set_need_data();
        Ok(Event::NeedData)
    }

    fn process(&mut self) -> Result<()> {
        if let Some(RunPartitionMeta { partition, permit }) = self.partition.take() {
            self.merging = Some((self.layout.merge(partition)?, permit));
        }
        if let Some((merging, _)) = &mut self.merging {
            match merging.next() {
                Some(block) => self.output_data = Some(block?),
                // Frees the partition, then lets the writer read the next run.
                None => self.merging = None,
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::BlockEntry;
    use databend_common_expression::types::BinaryType;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::NullableType;

    use super::*;

    fn layout(max_rows_per_block: usize, partitions: usize) -> SortedRunLayout {
        let key_type = DataType::Nullable(Box::new(DataType::Number(NumberDataType::Int32)));
        let schema = DataSchema::new(vec![
            DataField::new("index_key", key_type),
            DataField::new("block_id", DataType::Binary),
        ]);
        SortedRunLayout {
            schema: SortedRunLayout::run_schema(&schema),
            sort_desc: Arc::new([SortColumnDescription {
                offset: 0,
                asc: true,
                nulls_first: false,
            }]),
            thresholds: BlockThresholds::default().set_rows_per_block(max_rows_per_block),
            budget: usize::MAX,
            partitions,
            enable_fixed_rows: true,
            enable_loser_tree: true,
            runs: Default::default(),
        }
    }

    fn uuid(id: u8) -> Uuid {
        Uuid::from_u128(id as u128)
    }

    /// The index rows of base block `id` as the build emits them: `keys`, sorted with NULL
    /// last.
    fn index_rows(id: u8, keys: Vec<Option<i32>>) -> DataBlock {
        let rows = keys.len();
        let block_id = Scalar::Binary(uuid(id).as_bytes().to_vec());
        DataBlock::new(
            vec![
                Int32Type::from_opt_data(keys).into(),
                BlockEntry::new_const_column(DataType::Binary, block_id, rows),
            ],
            rows,
        )
    }

    /// The blocks the partitions of `run` merge into, partition by partition.
    fn write(layout: &SortedRunLayout, run: Vec<DataBlock>) -> Result<Vec<DataBlock>> {
        let mut blocks = Vec::new();
        for partition in layout.partition(Run::try_new(run)?)? {
            for block in layout.merge(partition)? {
                blocks.push(block?);
            }
        }
        Ok(blocks)
    }

    /// Every base block spans the whole key range, and holds key 7 and NULL: the blocks of
    /// the run, of any number of partitions, keep the order of the keys, and NULL last, as the
    /// cluster statistics of a block assume. One partition is cut evenly.
    #[test]
    fn test_run_is_cut_into_ordered_blocks() -> Result<()> {
        let run = (0..4)
            .map(|id| {
                let mut keys = (0..10).map(|k| Some(k * 4 + id)).collect::<Vec<_>>();
                keys.push(Some(7));
                keys.sort();
                keys.push(None);
                index_rows(id as u8, keys)
            })
            .collect::<Vec<_>>();
        let mut expected = (0..40).map(Some).collect::<Vec<_>>();
        expected.extend([Some(7); 4]);
        expected.sort();
        expected.extend([None; 4]);
        for partitions in [1, 2, 3, 8] {
            let blocks = write(&layout(10, partitions), run.clone())?;
            let rows = blocks.iter().map(DataBlock::num_rows).collect::<Vec<_>>();
            if partitions == 1 {
                assert_eq!(rows, vec![10, 10, 10, 10, 8]);
            }
            assert_eq!(rows.iter().sum::<usize>(), 48);
            let all = DataBlock::concat(&blocks)?;
            assert_eq!(
                all.get_by_offset(0).to_column(),
                Int32Type::from_opt_data(expected.clone()),
                "{partitions} partitions"
            );
            // Each row keeps the binary ID of its base block: key `k * 4 + id`.
            let keys = all.get_by_offset(0).downcast::<NullableType<Int32Type>>()?;
            let ids = all.get_by_offset(1).downcast::<BinaryType>()?;
            for (key, id) in keys.iter().zip(ids.iter()) {
                if let Some(key) = key.filter(|key| *key != 7) {
                    assert_eq!(id, uuid(key as u8 % 4).as_bytes());
                }
            }
        }
        Ok(())
    }

    #[test]
    fn test_partitions_hold_whole_blocks() -> Result<()> {
        let run = (0..8)
            .map(|id| index_rows(id, (0..1000).map(|k| Some(k * 8 + id as i32)).collect()))
            .collect::<Vec<_>>();
        let layout = layout(1000, 4);
        let partitions = layout.partition(Run::try_new(run)?)?;
        assert_eq!(partitions.len(), 4);
        for partition in &partitions {
            let rows = partition
                .blocks
                .iter()
                .map(DataBlock::num_rows)
                .sum::<usize>();
            assert!((1980..=2020).contains(&rows), "{rows} rows");
            assert!(partition.block_rows <= 1100);
        }
        Ok(())
    }

    #[test]
    fn test_one_block_is_sliced() -> Result<()> {
        let block = index_rows(1, (0..9).map(Some).collect());
        let blocks = write(&layout(4, 4), vec![block])?;
        let rows = blocks.iter().map(DataBlock::num_rows).collect::<Vec<_>>();
        assert_eq!(rows, vec![5, 4]);
        Ok(())
    }

    #[test]
    fn test_run_budget_follows_query_limit() {
        let gib = 1u64 << 30;
        assert_eq!(run_memory_budget(24 * gib, 12 * gib), 6 << 30);
        assert_eq!(run_memory_budget(24 * gib, 0), 12 << 30);
        assert_eq!(run_memory_budget(1 << 20, 0), MIN_RUN_BYTES);
        assert_eq!(run_memory_budget(0, 0), UNLIMITED_RUN_BYTES);
    }
}
