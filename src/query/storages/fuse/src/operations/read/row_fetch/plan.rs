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
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::time::Instant;

use databend_common_catalog::plan::split_row_id;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::Buffer;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberScalar;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;

use super::fetch::ParquetRowsFetcher;
use super::fetch::RowsFetchMetadata;
use super::meta::RowFetchBatch;
use super::meta::RowFetchBlockTask;
use super::meta::RowFetchTask;

const DEFAULT_METADATA_CACHE_CAPACITY: usize = 8192;
const INITIAL_DISCOVERY_WINDOW: usize = 256;
const MAX_DISCOVERY_WINDOW: usize = 1024;

/// Looks up the metadata of the blocks that row ids point to.
#[async_trait::async_trait]
pub(super) trait BlockMetadataFetcher: Send + Sync {
    async fn initialize(&mut self) -> Result<()>;

    async fn fetch_metadata_batch(
        &self,
        block_ids: &[u64],
    ) -> Result<Vec<(u64, Arc<RowsFetchMetadata>)>>;
}

#[async_trait::async_trait]
impl BlockMetadataFetcher for ParquetRowsFetcher {
    async fn initialize(&mut self) -> Result<()> {
        ParquetRowsFetcher::initialize(self).await
    }

    async fn fetch_metadata_batch(
        &self,
        block_ids: &[u64],
    ) -> Result<Vec<(u64, Arc<RowsFetchMetadata>)>> {
        ParquetRowsFetcher::fetch_metadata_batch(self, block_ids).await
    }
}

#[derive(Clone, Copy)]
pub struct BlockThreshold {
    max_rows: usize,
    max_bytes: usize,
    cur_rows: usize,
    cur_bytes: usize,
}

impl BlockThreshold {
    pub(super) fn new(max_rows: usize, max_bytes: usize) -> Self {
        BlockThreshold {
            max_rows,
            max_bytes,
            cur_rows: 0,
            cur_bytes: 0,
        }
    }

    pub fn acc(&mut self, rows: usize, bytes: usize) -> bool {
        self.cur_rows += rows;
        self.cur_bytes += bytes;
        self.check_threshold()
    }

    fn check_threshold(&self) -> bool {
        self.cur_rows >= self.max_rows || self.cur_bytes >= self.max_bytes
    }

    fn reset(&mut self) {
        self.cur_rows = 0;
        self.cur_bytes = 0;
    }
}

/// Batches the input rows by their size with the fetched columns, and splits each
/// batch into a task per block its row ids are in. Async for the block metadata.
pub struct TransformRowFetchPlan<F: BlockMetadataFetcher> {
    fetcher: F,

    initialize: bool,
    finished: bool,
    row_id_col_offset: usize,
    fetch_row_ids: Vec<u64>,
    blocks: Vec<DataBlock>,
    next_batch_id: u64,

    input_port: Arc<InputPort>,
    output_port: Arc<OutputPort>,

    input_data: Option<DataBlock>,
    input_cursor: usize,
    discovered_cursor: usize,
    discovery_window: usize,
    messages: VecDeque<DataBlock>,

    block_threshold: BlockThreshold,
    metadata: HashMap<u64, Arc<RowsFetchMetadata>>,
    metadata_order: VecDeque<u64>,
    max_metadata_cache_entries: usize,
    #[cfg(test)]
    discovery_rows_examined: usize,
}

#[async_trait::async_trait]
impl<F: BlockMetadataFetcher + 'static> Processor for TransformRowFetchPlan<F> {
    fn name(&self) -> String {
        String::from("TransformRowFetchPlan")
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output_port.is_finished() {
            self.input_port.finish();
            return Ok(Event::Finished);
        }

        if !self.output_port.can_push() {
            self.input_port.set_not_need_data();
            return Ok(Event::NeedConsume);
        }

        if let Some(message) = self.messages.pop_front() {
            self.output_port.push_data(Ok(message));
            return Ok(Event::NeedConsume);
        }

        if self.input_data.is_some() {
            return Ok(Event::Async);
        }

        if self.input_port.has_data() {
            self.input_data = Some(self.input_port.pull_data().unwrap()?);
            self.input_cursor = 0;
            self.discovered_cursor = 0;
            return Ok(Event::Async);
        }

        if self.input_port.is_finished() {
            if !self.finished {
                self.finished = true;
                return Ok(Event::Async);
            }

            self.output_port.finish();
            return Ok(Event::Finished);
        }

        self.input_port.set_need_data();
        Ok(Event::NeedData)
    }

    async fn async_process(&mut self) -> Result<()> {
        if !self.initialize {
            self.initialize = true;
            self.fetcher.initialize().await?;
        }

        if let Some(data) = self.input_data.take() {
            let num_rows = data.num_rows();
            if self.input_cursor < num_rows {
                let start_cursor = self.input_cursor;
                let fetched_columns_bytes = data.memory_size() / num_rows;

                while self.input_cursor < num_rows {
                    if self.input_cursor == self.discovered_cursor {
                        let win = self
                            .discovery_window
                            .min(self.max_metadata_cache_entries.max(1));
                        let window_end = (self.input_cursor + win).min(num_rows);
                        let missing_block_ids = self.collect_missing_block_ids_range(
                            &data,
                            self.input_cursor,
                            window_end,
                        );
                        if !missing_block_ids.is_empty() {
                            for (id, meta) in self
                                .fetcher
                                .fetch_metadata_batch(&missing_block_ids)
                                .await?
                            {
                                if let Entry::Vacant(e) = self.metadata.entry(id) {
                                    e.insert(meta);
                                    self.metadata_order.push_back(id);
                                }
                            }
                        }
                        self.discovered_cursor = window_end;
                    }

                    let row_ids = RowIdView::from_block(
                        &data,
                        self.row_id_col_offset,
                        self.input_cursor,
                        self.discovered_cursor,
                    );
                    let mut reached = false;
                    for idx in self.input_cursor..self.discovered_cursor {
                        let bytes = match row_ids.get(idx) {
                            Some(row_id) => {
                                let (prefix, _) = split_row_id(row_id);
                                self.fetch_row_ids.push(row_id);
                                fetched_columns_bytes + self.metadata[&prefix].row_bytes
                            }
                            None => fetched_columns_bytes,
                        };
                        if self.block_threshold.acc(1, bytes) {
                            self.input_cursor = idx + 1;
                            reached = true;
                            break;
                        }
                    }

                    if reached {
                        self.discovery_window =
                            (self.input_cursor - start_cursor).clamp(1, MAX_DISCOVERY_WINDOW);
                        break;
                    }
                    self.input_cursor = self.discovered_cursor;
                    if self.input_cursor < num_rows {
                        self.discovery_window =
                            (self.discovery_window * 2).min(MAX_DISCOVERY_WINDOW);
                    }
                }

                self.blocks
                    .push(data.slice(start_cursor..self.input_cursor));
                if self.input_cursor < num_rows {
                    self.input_data = Some(data);
                } else {
                    self.input_cursor = 0;
                    self.discovered_cursor = 0;
                }
            } else {
                self.input_cursor = 0;
                self.discovered_cursor = 0;
            }
        }

        if !self.finished && !self.block_threshold.check_threshold() {
            return Ok(());
        }

        self.block_threshold.reset();
        self.plan_batch();
        let mut evicted = false;
        while self.metadata.len() > self.max_metadata_cache_entries {
            let Some(oldest) = self.metadata_order.pop_front() else {
                break;
            };
            self.metadata.remove(&oldest);
            evicted = true;
        }
        if evicted && self.discovered_cursor > self.input_cursor {
            self.discovered_cursor = self.input_cursor;
        }

        assert!(self.blocks.is_empty());

        Ok(())
    }
}

impl<F: BlockMetadataFetcher + 'static> TransformRowFetchPlan<F> {
    pub(super) fn create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        row_id_col_offset: usize,
        fetcher: F,
        block_threshold: BlockThreshold,
    ) -> Box<dyn Processor> {
        Box::new(TransformRowFetchPlan {
            fetcher,
            block_threshold,
            row_id_col_offset,

            input_port: input,
            output_port: output,
            blocks: vec![],
            input_data: None,
            input_cursor: 0,
            discovered_cursor: 0,
            discovery_window: INITIAL_DISCOVERY_WINDOW,
            messages: VecDeque::new(),
            fetch_row_ids: vec![],
            metadata: HashMap::new(),
            metadata_order: VecDeque::new(),
            max_metadata_cache_entries: DEFAULT_METADATA_CACHE_CAPACITY,
            #[cfg(test)]
            discovery_rows_examined: 0,
            next_batch_id: 0,
            finished: false,
            initialize: false,
        })
    }

    fn collect_missing_block_ids_range(
        &mut self,
        data: &DataBlock,
        start: usize,
        end: usize,
    ) -> Vec<u64> {
        #[cfg(test)]
        {
            self.discovery_rows_examined += end - start;
        }
        let row_ids = RowIdView::from_block(data, self.row_id_col_offset, start, end);
        let (mut seen, mut missing) = (HashSet::new(), Vec::new());
        for idx in start..end {
            if let Some(row_id) = row_ids.get(idx) {
                let prefix = split_row_id(row_id).0;
                if !self.metadata.contains_key(&prefix) && seen.insert(prefix) {
                    missing.push(prefix);
                }
            }
        }
        missing
    }

    /// Queues the batch accumulated so far, and a task per block of its row ids.
    fn plan_batch(&mut self) {
        let inputs = std::mem::take(&mut self.blocks);
        let row_ids = std::mem::take(&mut self.fetch_row_ids);

        if inputs.iter().all(|block| block.num_rows() == 0) {
            return;
        }

        // The rows to take from each block, with the part of the batch the block is
        // fetched into, and where each row of the batch is.
        let mut take_indices: HashMap<u64, (u32, Vec<u32>)> = HashMap::new();
        let mut indices = Vec::with_capacity(row_ids.len());
        for row_id in row_ids {
            let (block_id, row) = split_row_id(row_id);
            let next_part = take_indices.len() as u32;
            match take_indices.entry(block_id) {
                Entry::Occupied(mut rows) => {
                    let (part, rows) = rows.get_mut();
                    indices.push((*part, rows.len() as u32));
                    rows.push(row as u32);
                }
                Entry::Vacant(rows) => {
                    indices.push((next_part, 0));
                    rows.insert((next_part, vec![row as u32]));
                }
            }
        }

        let batch = Arc::new(RowFetchBatch {
            id: self.next_batch_id,
            inputs,
            indices,
            parts: take_indices.len(),
            start: Instant::now(),
        });
        self.next_batch_id += 1;

        if take_indices.is_empty() {
            self.messages
                .push_back(DataBlock::empty_with_meta(Box::new(RowFetchTask {
                    batch,
                    block: None,
                })));
            return;
        }
        for (block_id, (part, take_indices)) in take_indices {
            self.messages
                .push_back(DataBlock::empty_with_meta(Box::new(RowFetchTask {
                    batch: batch.clone(),
                    block: Some(RowFetchBlockTask {
                        part,
                        metadata: self.metadata[&block_id].clone(),
                        take_indices,
                    }),
                })));
        }
    }
}

enum RowIdView<'a> {
    Dense(&'a [u64]),
    Nullable(&'a [u64], &'a Bitmap),
    Const(Option<u64>),
    Materialized(Buffer<u64>, Option<Bitmap>, usize),
}

impl<'a> RowIdView<'a> {
    fn from_block(data: &'a DataBlock, col_offset: usize, start: usize, end: usize) -> Self {
        match &data.columns()[col_offset] {
            BlockEntry::Column(Column::Number(NumberColumn::UInt64(buf))) => {
                Self::Dense(buf.as_slice())
            }
            BlockEntry::Column(Column::Nullable(n))
                if matches!(n.column(), Column::Number(NumberColumn::UInt64(_))) =>
            {
                let Column::Number(NumberColumn::UInt64(buf)) = n.column() else {
                    unreachable!()
                };
                Self::Nullable(buf.as_slice(), n.validity())
            }
            BlockEntry::Const(scalar, _, _) => match scalar {
                Scalar::Number(NumberScalar::UInt64(v)) => Self::Const(Some(*v)),
                Scalar::Null => Self::Const(None),
                _ => unreachable!("Row id column should be UInt64 or Nullable(UInt64)"),
            },
            _ => {
                let sliced = data.slice(start..end);
                let col = sliced.columns()[col_offset].to_column();
                match col {
                    Column::Number(NumberColumn::UInt64(buf)) => {
                        Self::Materialized(buf, None, start)
                    }
                    Column::Nullable(n) => {
                        let (inner, val) = n.destructure();
                        let buf = inner.into_number().unwrap().into_u_int64().unwrap();
                        Self::Materialized(buf, Some(val), start)
                    }
                    _ => unreachable!("Row id column should be UInt64 or Nullable(UInt64)"),
                }
            }
        }
    }

    #[inline]
    fn get(&self, idx: usize) -> Option<u64> {
        match self {
            Self::Dense(buf) => Some(buf[idx]),
            Self::Nullable(buf, val) => val.get_bit(idx).then(|| buf[idx]),
            Self::Const(v) => *v,
            Self::Materialized(buf, val, base) => {
                let local = idx - *base;
                val.as_ref()
                    .is_none_or(|v| v.get_bit(local))
                    .then(|| buf[local])
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use databend_common_catalog::plan::compute_row_id;
    use databend_common_expression::FromData;
    use databend_common_expression::types::UInt64Type;
    use databend_common_pipeline::core::port::connect;
    use databend_storages_common_table_meta::meta::Compression;

    use super::super::meta::take_row_fetch_meta;
    use super::*;

    fn metadata(row_bytes: usize) -> Arc<RowsFetchMetadata> {
        Arc::new(RowsFetchMetadata {
            row_bytes,
            location: String::new(),
            nums_rows: 1,
            compression: Compression::Lz4Raw,
            columns_meta: HashMap::new(),
            column_groups: vec![],
        })
    }

    /// Counts the blocks it looks up, each with `row_bytes` per row.
    struct MockFetcher {
        calls: Arc<AtomicUsize>,
        row_bytes: usize,
    }

    #[async_trait::async_trait]
    impl BlockMetadataFetcher for MockFetcher {
        async fn initialize(&mut self) -> Result<()> {
            Ok(())
        }

        async fn fetch_metadata_batch(
            &self,
            block_ids: &[u64],
        ) -> Result<Vec<(u64, Arc<RowsFetchMetadata>)>> {
            self.calls.fetch_add(block_ids.len(), Ordering::SeqCst);
            Ok(block_ids
                .iter()
                .map(|id| (*id, metadata(self.row_bytes)))
                .collect())
        }
    }

    struct Harness {
        processor: Box<dyn Processor>,
        up: Arc<OutputPort>,
        down: Arc<InputPort>,
        calls: Arc<AtomicUsize>,
    }

    impl Harness {
        fn new(max_rows: usize, max_bytes: usize, row_bytes: usize, cap: usize) -> Self {
            let (input, output) = (InputPort::create(), OutputPort::create());
            let (up, down) = (OutputPort::create(), InputPort::create());
            unsafe {
                connect(&input, &up);
                connect(&down, &output);
            }
            let calls = Arc::new(AtomicUsize::new(0));
            let fetcher = MockFetcher {
                calls: calls.clone(),
                row_bytes,
            };
            let threshold = BlockThreshold::new(max_rows, max_bytes);
            let mut processor = TransformRowFetchPlan::create(input, output, 0, fetcher, threshold);
            processor_mut(&mut processor).max_metadata_cache_entries = cap;
            Harness {
                processor,
                up,
                down,
                calls,
            }
        }

        fn plan(&mut self) -> &mut TransformRowFetchPlan<MockFetcher> {
            processor_mut(&mut self.processor)
        }

        /// Runs until the processor waits for input or finishes, and returns the
        /// tasks it sent.
        async fn run(&mut self) -> Result<Vec<RowFetchTask>> {
            let mut tasks = vec![];
            loop {
                self.down.set_need_data();
                match self.processor.event()? {
                    Event::Async => self.processor.async_process().await?,
                    Event::NeedConsume => {
                        tasks.push(take_row_fetch_meta(self.down.pull_data().unwrap()?)?)
                    }
                    Event::NeedData | Event::Finished => return Ok(tasks),
                    other => panic!("unexpected event: {other:?}"),
                }
            }
        }
    }

    fn processor_mut(
        processor: &mut Box<dyn Processor>,
    ) -> &mut TransformRowFetchPlan<MockFetcher> {
        processor
            .as_any()
            .downcast_mut::<TransformRowFetchPlan<MockFetcher>>()
            .unwrap()
    }

    /// The rows of the distinct batches of `tasks`.
    fn batch_rows(tasks: &[RowFetchTask]) -> Vec<usize> {
        let mut seen = HashSet::new();
        tasks
            .iter()
            .filter(|task| seen.insert(task.batch.id))
            .map(|task| task.batch.inputs.iter().map(DataBlock::num_rows).sum())
            .collect()
    }

    fn row_ids(prefixes: &[u64]) -> DataBlock {
        let ids = prefixes
            .iter()
            .enumerate()
            .map(|(row, prefix)| compute_row_id(*prefix, row as u64))
            .collect::<Vec<_>>();
        DataBlock::new_from_columns(vec![UInt64Type::from_data(ids)])
    }

    #[tokio::test]
    async fn test_metadata_cache_bounded() -> Result<()> {
        let mut harness = Harness::new(2, usize::MAX, 8, 2);
        for prefixes in [[1, 2], [1, 2], [3, 4], [3, 4]] {
            harness.up.push_data(Ok(row_ids(&prefixes)));
            let tasks = harness.run().await?;
            assert_eq!(batch_rows(&tasks), vec![2]);
            assert_eq!(tasks.len(), 2);
        }
        let mut keys = harness.plan().metadata.keys().copied().collect::<Vec<_>>();
        keys.sort_unstable();
        assert_eq!(harness.calls.load(Ordering::SeqCst), 4);
        assert_eq!(keys, vec![3, 4]);
        Ok(())
    }

    #[tokio::test]
    async fn test_wide_rows_examine_row_ids_linearly() -> Result<()> {
        // One 600-row input block (> INITIAL_DISCOVERY_WINDOW) where every single row
        // exceeds `max_bytes` (1024 B > 512 B) and all rows point to block 7. Rescanning
        // from the start of the block for each batch would examine `600 * 601 / 2` row
        // ids; keeping the cursor examines every row id once.
        let n = 600usize;
        let mut harness = Harness::new(65_536, 512, 1024, DEFAULT_METADATA_CACHE_CAPACITY);
        harness.up.push_data(Ok(row_ids(&vec![7; n])));
        harness.up.finish();

        let tasks = harness.run().await?;

        assert_eq!(batch_rows(&tasks), vec![1; n]);
        assert_eq!(harness.calls.load(Ordering::SeqCst), 1);
        assert_eq!(harness.plan().discovery_rows_examined, n);
        Ok(())
    }

    #[tokio::test]
    async fn test_plan_splits_batch_by_block() -> Result<()> {
        let mut harness = Harness::new(4, usize::MAX, 8, DEFAULT_METADATA_CACHE_CAPACITY);
        harness.up.push_data(Ok(row_ids(&[5, 6, 5, 7])));

        let tasks = harness.run().await?;

        assert_eq!(batch_rows(&tasks), vec![4]);
        assert_eq!(tasks.len(), 3);
        let batch = &tasks[0].batch;
        assert_eq!(batch.parts, 3);
        // Rows 0 and 2 are in the same block, which is the first part.
        assert_eq!(batch.indices, vec![(0, 0), (1, 0), (0, 1), (2, 0)]);
        let mut parts = tasks
            .iter()
            .map(|task| {
                let block = task.block.as_ref().unwrap();
                (block.part, block.take_indices.clone())
            })
            .collect::<Vec<_>>();
        parts.sort_unstable();
        assert_eq!(parts, vec![(0, vec![0, 2]), (1, vec![1]), (2, vec![3])]);
        Ok(())
    }
}
