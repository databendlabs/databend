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

use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::split_row_id;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::Buffer;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberScalar;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_io::ReadSettings;
use tokio::sync::Semaphore;

use super::parquet_rows_fetcher::ParquetRowsFetcher;
use super::parquet_rows_fetcher::RowFetchSegmentCache;
use super::parquet_rows_fetcher::segment_cache_bytes_for_memory_limit;
use crate::FuseStorageFormat;
use crate::FuseTable;

type RowFetcher = Box<dyn Fn(Arc<InputPort>, Arc<OutputPort>) -> Result<ProcessorPtr>>;

/// Query-wide concurrency budgets shared across all physical RowFetch operators and lanes
/// executing within one query on a node.
#[derive(Clone)]
pub struct RowFetchSemaphores {
    pub in_flight: Arc<Semaphore>,
    pub io: Arc<Semaphore>,
}

impl RowFetchSemaphores {
    pub fn new(max_io_requests: usize, max_threads: usize) -> Self {
        let io = max_io_requests.max(1);
        let decode = max_threads.max(1);
        Self {
            in_flight: Arc::new(Semaphore::new(io + decode)),
            io: Arc::new(Semaphore::new(io)),
        }
    }
}

pub fn row_fetch_processor(
    ctx: Arc<dyn TableContext>,
    row_id_col_offset: usize,
    source: &DataSourcePlan,
    projection: Projection,
    need_wrap_nullable: bool,
    cache_policy: CachePolicy,
    semaphores: RowFetchSemaphores,
) -> Result<RowFetcher> {
    let table = ctx.build_table_from_source_plan(source)?;
    let fuse_table = table
        .as_any()
        .downcast_ref::<FuseTable>()
        .ok_or_else(|| ErrorCode::Internal("Row fetcher is only supported by Fuse engine"))?
        .to_owned();
    let fuse_table = Arc::new(fuse_table);
    let table_schema = source.source_info.schema();
    let projected_schema = projection.project_schema(table_schema.as_ref());
    let fetched_data_types = projected_schema
        .fields()
        .iter()
        .map(|field| DataType::from(field.data_type()))
        .collect::<Vec<_>>();
    let block_reader =
        fuse_table.create_block_reader(ctx.clone(), projection.clone(), cache_policy)?;

    match &fuse_table.storage_format {
        FuseStorageFormat::Parquet => {
            let read_settings = ReadSettings::from_ctx(&ctx)?;
            let max_io_requests =
                (ctx.get_settings().get_max_storage_io_requests()? as usize).max(1);
            let block_threshold = BlockThreshold {
                max_rows: ctx.get_settings().get_max_block_size()? as usize,
                max_bytes: ctx.get_settings().get_max_block_bytes()? as usize,
                cur_rows: 0,
                cur_bytes: 0,
            };
            let segment_cache_bytes = segment_cache_bytes_for_memory_limit(
                ctx.get_settings().get_max_memory_usage()? as usize,
            );
            let fetched_segments = Arc::new(RowFetchSegmentCache::new(segment_cache_bytes));

            Ok(Box::new(move |input, output| {
                Ok(TransformRowsFetcher::create(
                    input,
                    output,
                    row_id_col_offset,
                    ParquetRowsFetcher::create(
                        fuse_table.clone(),
                        projection.clone(),
                        block_reader.clone(),
                        read_settings,
                        max_io_requests,
                        semaphores.in_flight.clone(),
                        semaphores.io.clone(),
                        fetched_segments.clone(),
                    ),
                    need_wrap_nullable,
                    fetched_data_types.clone(),
                    block_threshold,
                ))
            }))
        }
        FuseStorageFormat::Unsupported => Err(crate::unsupported_storage_format_error()),
    }
}

pub trait RowsFetchMetadata: Send + Sync + 'static {
    fn row_bytes(&self) -> usize;
}

impl<T: RowsFetchMetadata> RowsFetchMetadata for Arc<T> {
    fn row_bytes(&self) -> usize {
        self.as_ref().row_bytes()
    }
}

const DEFAULT_METADATA_CACHE_CAPACITY: usize = 8192;
const INITIAL_DISCOVERY_WINDOW: usize = 256;
const MAX_DISCOVERY_WINDOW: usize = 1024;

#[async_trait::async_trait]
pub trait RowsFetcher: Send + Sync {
    type Metadata: RowsFetchMetadata;
    /// Raw metadata fetched asynchronously (pure IO), awaiting CPU decode in `Event::Sync`.
    type RawMetaBatch: Send + 'static;
    /// Per-batch fetch state alternating `poll_fetch_io` (`Event::Async`) and
    /// `decode_ready_or_finish` (`Event::Sync`).
    type FetchState: Send + 'static;

    async fn initialize(&mut self) -> Result<()>;

    /// Async IO step (runs on `GlobalIORuntime`): fetch raw metadata without CPU decoding.
    async fn fetch_raw_metadata_batch(&self, block_ids: &[u64]) -> Result<Self::RawMetaBatch>;

    /// Sync CPU step (runs on `QueryWorkerPool`): decode raw metadata into `Self::Metadata`.
    fn decode_metadata_batch(&self, raw: Self::RawMetaBatch) -> Result<Vec<(u64, Self::Metadata)>>;

    /// Sync CPU step (runs on `QueryWorkerPool`): plan block-fetch tasks for `row_ids`.
    fn prepare_fetch(
        &self,
        row_ids: &[u64],
        metadata: &HashMap<u64, Self::Metadata>,
    ) -> Self::FetchState;

    /// Async IO step (runs on `GlobalIORuntime`): advance concurrent storage reads until at
    /// least one raw block is ready to decode (or all blocks are fetched).
    async fn poll_fetch_io(&self, state: &mut Self::FetchState) -> Result<()>;

    /// Sync CPU step (runs on `QueryWorkerPool`): decode ready raw blocks and, once all
    /// blocks are decoded, assemble the final `DataBlock`.
    fn decode_ready_or_finish(&self, state: &mut Self::FetchState) -> Result<Option<DataBlock>>;
}

#[derive(Clone, Copy)]
pub struct BlockThreshold {
    max_rows: usize,
    max_bytes: usize,

    cur_rows: usize,
    cur_bytes: usize,
}

impl BlockThreshold {
    pub fn acc(&mut self, rows: usize, bytes: usize) -> bool {
        self.cur_bytes += bytes;
        self.cur_rows += rows;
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

struct ActiveBatch<S> {
    data: DataBlock,
    row_id_validity: Option<Bitmap>,
    non_null_count: usize,
    num_blocks: usize,
    start_time: std::time::Instant,
    fetch_state: S,
}

enum FetchStage<F: RowsFetcher> {
    Idle,
    Init,
    ScanInput,
    FetchMetaIo(Vec<u64>),
    DecodeMeta(F::RawMetaBatch),
    PrepareBatch,
    FetchBlocksIo(ActiveBatch<F::FetchState>),
    DecodeBlocks(ActiveBatch<F::FetchState>),
    Finished,
}

pub struct TransformRowsFetcher<F: RowsFetcher> {
    fetcher: F,

    initialize: bool,
    finished: bool,
    stage: FetchStage<F>,
    row_id_col_offset: usize,
    need_wrap_nullable: bool,
    fetched_data_types: Vec<DataType>,
    fetch_row_ids: Vec<u64>,
    blocks: Vec<DataBlock>,

    input_port: Arc<InputPort>,
    output_port: Arc<OutputPort>,

    input_data: Option<DataBlock>,
    input_cursor: usize,
    scan_start_cursor: usize,
    discovered_cursor: usize,
    pending_window_end: usize,
    discovery_window: usize,
    output_data: Option<DataBlock>,

    block_threshold: BlockThreshold,
    metadata: HashMap<u64, F::Metadata>,
    metadata_order: VecDeque<u64>,
    max_metadata_cache_entries: usize,
    #[cfg(test)]
    discovery_rows_examined: usize,
}

#[async_trait::async_trait]
impl<F: RowsFetcher + Send + Sync + 'static> Processor for TransformRowsFetcher<F> {
    fn name(&self) -> String {
        String::from("TransformRowsFetcher")
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output_port.is_finished() {
            self.input_port.finish();
            self.stage = FetchStage::Finished;
            self.input_data = None;
            self.output_data = None;
            self.blocks.clear();
            self.fetch_row_ids.clear();
            return Ok(Event::Finished);
        }

        if !self.output_port.can_push() {
            self.input_port.set_not_need_data();
            return Ok(Event::NeedConsume);
        }

        if let Some(output_data) = self.output_data.take() {
            self.output_port.push_data(Ok(output_data));
            return Ok(Event::NeedConsume);
        }

        match &self.stage {
            FetchStage::Init | FetchStage::FetchMetaIo(_) | FetchStage::FetchBlocksIo(_) => {
                return Ok(Event::Async);
            }
            FetchStage::ScanInput
            | FetchStage::DecodeMeta(_)
            | FetchStage::PrepareBatch
            | FetchStage::DecodeBlocks(_) => {
                return Ok(Event::Sync);
            }
            FetchStage::Finished => {
                self.output_port.finish();
                return Ok(Event::Finished);
            }
            FetchStage::Idle => {}
        }

        if self.input_data.is_some() {
            self.stage = if !self.initialize {
                FetchStage::Init
            } else {
                FetchStage::ScanInput
            };
            return Ok(if matches!(self.stage, FetchStage::Init) {
                Event::Async
            } else {
                Event::Sync
            });
        }

        if self.input_port.has_data() {
            self.input_data = Some(self.input_port.pull_data().unwrap()?);
            self.input_cursor = 0;
            self.scan_start_cursor = 0;
            self.discovered_cursor = 0;
            self.stage = if !self.initialize {
                FetchStage::Init
            } else {
                FetchStage::ScanInput
            };
            return Ok(if matches!(self.stage, FetchStage::Init) {
                Event::Async
            } else {
                Event::Sync
            });
        }

        if self.input_port.is_finished() {
            if !self.finished {
                self.finished = true;
                if !self.blocks.is_empty() {
                    self.stage = if !self.initialize {
                        FetchStage::Init
                    } else {
                        FetchStage::PrepareBatch
                    };
                    return Ok(if matches!(self.stage, FetchStage::Init) {
                        Event::Async
                    } else {
                        Event::Sync
                    });
                }
            }

            self.stage = FetchStage::Finished;
            self.output_port.finish();
            return Ok(Event::Finished);
        }

        self.input_port.set_need_data();
        Ok(Event::NeedData)
    }

    fn process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.stage, FetchStage::Idle) {
            FetchStage::DecodeMeta(raw) => {
                for (id, meta) in self.fetcher.decode_metadata_batch(raw)? {
                    if let Entry::Vacant(e) = self.metadata.entry(id) {
                        e.insert(meta);
                        self.metadata_order.push_back(id);
                    }
                }
                self.discovered_cursor = self.pending_window_end;
                self.process_scan_input()
            }
            FetchStage::ScanInput => self.process_scan_input(),
            FetchStage::PrepareBatch => self.prepare_batch(),
            FetchStage::DecodeBlocks(mut active) => {
                match self
                    .fetcher
                    .decode_ready_or_finish(&mut active.fetch_state)?
                {
                    Some(fetched_block) => {
                        self.finish_batch(active, fetched_block)?;
                        Ok(())
                    }
                    None => {
                        self.stage = FetchStage::FetchBlocksIo(active);
                        Ok(())
                    }
                }
            }
            other => {
                self.stage = other;
                Err(ErrorCode::Internal(
                    "TransformRowsFetcher invalid sync state",
                ))
            }
        }
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.stage, FetchStage::Idle) {
            FetchStage::Init => {
                self.initialize = true;
                self.fetcher.initialize().await?;
                self.stage = if self.input_data.is_some() {
                    FetchStage::ScanInput
                } else if self.finished && !self.blocks.is_empty() {
                    FetchStage::PrepareBatch
                } else {
                    FetchStage::Idle
                };
                Ok(())
            }
            FetchStage::FetchMetaIo(missing_block_ids) => {
                let raw = self
                    .fetcher
                    .fetch_raw_metadata_batch(&missing_block_ids)
                    .await?;
                self.stage = FetchStage::DecodeMeta(raw);
                Ok(())
            }
            FetchStage::FetchBlocksIo(mut active) => {
                self.fetcher.poll_fetch_io(&mut active.fetch_state).await?;
                self.stage = FetchStage::DecodeBlocks(active);
                Ok(())
            }
            other => {
                self.stage = other;
                Err(ErrorCode::Internal(
                    "TransformRowsFetcher invalid async state",
                ))
            }
        }
    }
}

impl<F: RowsFetcher + Send + Sync + 'static> TransformRowsFetcher<F> {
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

    fn create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        row_id_col_offset: usize,
        fetcher: F,
        need_wrap_nullable: bool,
        fetched_data_types: Vec<DataType>,
        block_threshold: BlockThreshold,
    ) -> ProcessorPtr {
        ProcessorPtr::create(Box::new(TransformRowsFetcher {
            fetcher,
            block_threshold,
            row_id_col_offset,
            need_wrap_nullable,
            fetched_data_types,

            input_port: input,
            output_port: output,
            blocks: vec![],
            input_data: None,
            input_cursor: 0,
            scan_start_cursor: 0,
            discovered_cursor: 0,
            pending_window_end: 0,
            discovery_window: INITIAL_DISCOVERY_WINDOW,
            output_data: None,
            fetch_row_ids: vec![],
            metadata: HashMap::new(),
            metadata_order: VecDeque::new(),
            max_metadata_cache_entries: DEFAULT_METADATA_CACHE_CAPACITY,
            #[cfg(test)]
            discovery_rows_examined: 0,
            finished: false,
            initialize: false,
            stage: FetchStage::Idle,
        }))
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

impl<F: RowsFetcher + Sync + Send + 'static> TransformRowsFetcher<F> {
    fn process_scan_input(&mut self) -> Result<()> {
        if let Some(data) = self.input_data.take() {
            let num_rows = data.num_rows();
            if self.input_cursor < num_rows {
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
                            self.pending_window_end = window_end;
                            self.input_data = Some(data);
                            self.stage = FetchStage::FetchMetaIo(missing_block_ids);
                            return Ok(());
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
                                fetched_columns_bytes + self.metadata[&prefix].row_bytes()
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
                        self.discovery_window = (self.input_cursor - self.scan_start_cursor)
                            .clamp(1, MAX_DISCOVERY_WINDOW);
                        break;
                    }
                    self.input_cursor = self.discovered_cursor;
                    if self.input_cursor < num_rows {
                        self.discovery_window =
                            (self.discovery_window * 2).min(MAX_DISCOVERY_WINDOW);
                    }
                }

                self.blocks
                    .push(data.slice(self.scan_start_cursor..self.input_cursor));
                if self.input_cursor < num_rows {
                    self.scan_start_cursor = self.input_cursor;
                    self.input_data = Some(data);
                } else {
                    self.input_cursor = 0;
                    self.scan_start_cursor = 0;
                    self.discovered_cursor = 0;
                }
            } else {
                self.input_cursor = 0;
                self.scan_start_cursor = 0;
                self.discovered_cursor = 0;
            }
        }

        if !self.finished && !self.block_threshold.check_threshold() {
            self.stage = FetchStage::Idle;
            return Ok(());
        }

        self.prepare_batch()
    }

    fn prepare_batch(&mut self) -> Result<()> {
        self.block_threshold.reset();
        let blocks = std::mem::take(&mut self.blocks);
        let row_ids = std::mem::take(&mut self.fetch_row_ids);

        if blocks.is_empty() {
            self.evict_metadata_cache();
            self.stage = FetchStage::Idle;
            return Ok(());
        }

        let start_time = std::time::Instant::now();
        let num_blocks = blocks.len();
        let mut data = DataBlock::concat(&blocks)?;
        let num_rows = data.num_rows();

        if num_rows == 0 {
            self.evict_metadata_cache();
            self.stage = FetchStage::Idle;
            return Ok(());
        }

        let entry = &data.columns()[self.row_id_col_offset];
        let row_id_validity = match entry.data_type() {
            DataType::Nullable(inner)
                if matches!(inner.as_ref(), DataType::Number(NumberDataType::UInt64)) =>
            {
                let column = entry.to_column();
                let value = column.into_nullable().unwrap();
                Some(value.destructure().1)
            }
            _ => None,
        };
        let non_null_count = row_ids.len();

        if non_null_count == 0 {
            for data_type in &self.fetched_data_types {
                let nullable_type = data_type.wrap_nullable();
                let mut builder = ColumnBuilder::with_capacity(&nullable_type, num_rows);
                for _ in 0..num_rows {
                    builder.push_default();
                }
                data.add_entry(builder.build().into());
            }
            log::info!(
                "TransformRowsFetcher flush: num_rows: {}, num_bytes: {}, input blocks: {} in {} milliseconds.",
                num_rows,
                data.memory_size(),
                num_blocks,
                start_time.elapsed().as_millis()
            );
            self.output_data = Some(data);
            self.evict_metadata_cache();
            self.stage = FetchStage::Idle;
            return Ok(());
        }

        let fetch_state = self.fetcher.prepare_fetch(&row_ids, &self.metadata);
        self.stage = FetchStage::FetchBlocksIo(ActiveBatch {
            data,
            row_id_validity,
            non_null_count,
            num_blocks,
            start_time,
            fetch_state,
        });
        Ok(())
    }

    fn finish_batch(
        &mut self,
        active: ActiveBatch<F::FetchState>,
        fetched_block: DataBlock,
    ) -> Result<()> {
        let mut data = active.data;
        let num_rows = data.num_rows();

        if active.non_null_count == num_rows {
            for mut entry in fetched_block.take_columns() {
                if self.need_wrap_nullable {
                    entry = wrap_true_validity(&entry, num_rows);
                }

                data.add_entry(entry);
            }
        } else {
            let validity = active
                .row_id_validity
                .expect("Row id validity should be available for null handling");
            for entry in fetched_block.take_columns() {
                let column = entry.to_column();
                let mut fetched_iter = column.iter();
                let nullable_type = entry.data_type().wrap_nullable();
                let mut builder = ColumnBuilder::with_capacity(&nullable_type, num_rows);
                for is_valid in validity.iter() {
                    if is_valid {
                        let scalar = fetched_iter.next().unwrap();
                        builder.push(scalar);
                    } else {
                        builder.push_default();
                    }
                }
                data.add_entry(builder.build().into());
            }
        }

        log::info!(
            "TransformRowsFetcher flush: num_rows: {}, num_bytes: {}, input blocks: {} in {} milliseconds.",
            num_rows,
            data.memory_size(),
            active.num_blocks,
            active.start_time.elapsed().as_millis()
        );

        self.output_data = Some(data);
        self.evict_metadata_cache();
        assert!(self.blocks.is_empty());
        self.stage = FetchStage::Idle;
        Ok(())
    }

    fn evict_metadata_cache(&mut self) {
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
    }
}

fn wrap_true_validity(column: &BlockEntry, num_rows: usize) -> BlockEntry {
    let (value, data_type) = (&column.value(), &column.data_type());
    let col = value.convert_to_full_column(data_type, num_rows);
    if matches!(col, Column::Null { .. }) || col.as_nullable().is_some() {
        column.clone()
    } else {
        col.wrap_nullable(Some(Bitmap::new_trued(num_rows))).into()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use databend_common_catalog::plan::compute_row_id;
    use databend_common_expression::FromData;
    use databend_common_expression::types::UInt64Type;
    use databend_common_pipeline::core::port::connect;
    use tokio::sync::Barrier;

    use super::*;

    struct MockMeta;
    impl RowsFetchMetadata for MockMeta {
        fn row_bytes(&self) -> usize {
            8
        }
    }

    struct MockFetcher(Arc<AtomicUsize>, Option<Arc<Barrier>>, Arc<AtomicUsize>);
    #[async_trait::async_trait]
    impl RowsFetcher for MockFetcher {
        type Metadata = MockMeta;
        type RawMetaBatch = Vec<u64>;
        type FetchState = Vec<u64>;

        async fn initialize(&mut self) -> Result<()> {
            Ok(())
        }
        async fn fetch_raw_metadata_batch(&self, block_ids: &[u64]) -> Result<Self::RawMetaBatch> {
            use futures::StreamExt;
            use futures::TryStreamExt;
            futures::stream::iter(block_ids.iter().copied())
                .map(|id| async move {
                    self.0.fetch_add(1, Ordering::SeqCst);
                    if let Some(b) = &self.1 {
                        tokio::time::timeout(Duration::from_secs(2), b.wait())
                            .await
                            .unwrap();
                    }
                    Ok::<_, ErrorCode>(id)
                })
                .buffer_unordered(16)
                .try_collect()
                .await
        }
        fn decode_metadata_batch(
            &self,
            raw: Self::RawMetaBatch,
        ) -> Result<Vec<(u64, Self::Metadata)>> {
            self.2.fetch_add(1, Ordering::SeqCst);
            Ok(raw.into_iter().map(|id| (id, MockMeta)).collect())
        }
        fn prepare_fetch(&self, ids: &[u64], meta: &HashMap<u64, MockMeta>) -> Self::FetchState {
            let p: Vec<u64> = ids.iter().map(|id| split_row_id(*id).0).collect();
            assert!(p.iter().all(|k| meta.contains_key(k)));
            p
        }
        async fn poll_fetch_io(&self, _state: &mut Self::FetchState) -> Result<()> {
            Ok(())
        }
        fn decode_ready_or_finish(
            &self,
            state: &mut Self::FetchState,
        ) -> Result<Option<DataBlock>> {
            self.2.fetch_add(1, Ordering::SeqCst);
            let p = std::mem::take(state);
            Ok(Some(DataBlock::new_from_columns(vec![
                UInt64Type::from_data(p),
            ])))
        }
    }

    async fn run_case(
        max_rows: usize,
        cap: usize,
        bar: Option<Arc<Barrier>>,
        bs: &[&[u64]],
    ) -> Result<(usize, Vec<u64>)> {
        let (i, o) = (InputPort::create(), OutputPort::create());
        let (up, down) = (OutputPort::create(), InputPort::create());
        unsafe {
            connect(&i, &up);
            connect(&down, &o);
        }
        let calls = Arc::new(AtomicUsize::new(0));
        let sync_decodes = Arc::new(AtomicUsize::new(0));
        let lim = BlockThreshold {
            max_rows,
            max_bytes: usize::MAX,
            cur_rows: 0,
            cur_bytes: 0,
        };
        let dt = vec![DataType::Number(NumberDataType::UInt64)];
        let mut ptr = TransformRowsFetcher::create(
            i,
            o,
            0,
            MockFetcher(calls.clone(), bar, sync_decodes.clone()),
            false,
            dt,
            lim,
        );
        let p = unsafe { ptr.as_any() }
            .downcast_mut::<TransformRowsFetcher<MockFetcher>>()
            .unwrap();
        p.max_metadata_cache_entries = cap;
        for ps in bs {
            let ids: Vec<u64> = ps
                .iter()
                .enumerate()
                .map(|(k, pr)| compute_row_id(*pr, k as u64))
                .collect();
            down.set_need_data();
            up.push_data(Ok(DataBlock::new_from_columns(vec![
                UInt64Type::from_data(ids),
            ])));
            loop {
                match p.event()? {
                    Event::Async => p.async_process().await?,
                    Event::Sync => p.process()?,
                    Event::NeedConsume => {
                        assert_eq!(down.pull_data().unwrap()?.num_rows(), ps.len());
                        break;
                    }
                    other => panic!("unexpected event: {other:?}"),
                }
            }
        }
        assert!(sync_decodes.load(Ordering::SeqCst) > 0);
        let mut keys: Vec<u64> = p.metadata.keys().copied().collect();
        keys.sort_unstable();
        Ok((calls.load(Ordering::SeqCst), keys))
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_metadata_cache_bounded_and_batched_concurrent() -> Result<()> {
        assert_eq!(
            run_case(2, 2, None, &[&[1, 2], &[1, 2], &[3, 4], &[3, 4]]).await?,
            (4, vec![3, 4])
        );
        assert_eq!(
            run_case(4, 16, Some(Arc::new(Barrier::new(4))), &[&[10, 20, 30, 40]])
                .await?
                .0,
            4
        );
        Ok(())
    }

    #[tokio::test]
    async fn wide_row_small_batches_examine_row_ids_linearly() -> Result<()> {
        struct CountingMeta {
            bytes: usize,
            row_bytes_calls: Arc<AtomicUsize>,
        }
        impl RowsFetchMetadata for CountingMeta {
            fn row_bytes(&self) -> usize {
                self.row_bytes_calls.fetch_add(1, Ordering::Relaxed);
                self.bytes
            }
        }
        struct CountingWideFetcher {
            meta_calls: Arc<AtomicUsize>,
            row_bytes_calls: Arc<AtomicUsize>,
            fetched_rows: Arc<AtomicUsize>,
        }
        #[async_trait::async_trait]
        impl RowsFetcher for CountingWideFetcher {
            type Metadata = CountingMeta;
            type RawMetaBatch = Vec<u64>;
            type FetchState = Vec<u64>;

            async fn initialize(&mut self) -> Result<()> {
                Ok(())
            }
            async fn fetch_raw_metadata_batch(
                &self,
                block_ids: &[u64],
            ) -> Result<Self::RawMetaBatch> {
                self.meta_calls
                    .fetch_add(block_ids.len(), Ordering::Relaxed);
                Ok(block_ids.to_vec())
            }
            fn decode_metadata_batch(
                &self,
                raw: Self::RawMetaBatch,
            ) -> Result<Vec<(u64, Self::Metadata)>> {
                Ok(raw
                    .into_iter()
                    .map(|id| {
                        (id, CountingMeta {
                            bytes: 1024,
                            row_bytes_calls: self.row_bytes_calls.clone(),
                        })
                    })
                    .collect())
            }
            fn prepare_fetch(
                &self,
                ids: &[u64],
                meta: &HashMap<u64, CountingMeta>,
            ) -> Self::FetchState {
                self.fetched_rows.fetch_add(ids.len(), Ordering::Relaxed);
                let p: Vec<u64> = ids.iter().map(|id| split_row_id(*id).0).collect();
                assert!(p.iter().all(|k| meta.contains_key(k)));
                p
            }
            async fn poll_fetch_io(&self, _state: &mut Self::FetchState) -> Result<()> {
                Ok(())
            }
            fn decode_ready_or_finish(
                &self,
                state: &mut Self::FetchState,
            ) -> Result<Option<DataBlock>> {
                let p = std::mem::take(state);
                Ok(Some(DataBlock::new_from_columns(vec![
                    UInt64Type::from_data(p),
                ])))
            }
        }

        // One 600-row input block (> INITIAL_DISCOVERY_WINDOW) where every single row exceeds
        // `max_bytes` (1024 B > 512 B) and all rows point to block 7 (100% cache hit after row 0).
        // Quadratic rescanning would examine `600 * 601 / 2 = 180,300` row IDs; linear cursor
        // preservation must examine every row ID once (`600`).
        let n = 600usize;
        let (i, o) = (InputPort::create(), OutputPort::create());
        let (up, down) = (OutputPort::create(), InputPort::create());
        unsafe {
            connect(&i, &up);
            connect(&down, &o);
        }
        let meta_calls = Arc::new(AtomicUsize::new(0));
        let row_bytes_calls = Arc::new(AtomicUsize::new(0));
        let fetched_rows = Arc::new(AtomicUsize::new(0));
        let lim = BlockThreshold {
            max_rows: 65_536,
            max_bytes: 512,
            cur_rows: 0,
            cur_bytes: 0,
        };
        let dt = vec![DataType::Number(NumberDataType::UInt64)];
        let mut ptr = TransformRowsFetcher::create(
            i,
            o,
            0,
            CountingWideFetcher {
                meta_calls: meta_calls.clone(),
                row_bytes_calls: row_bytes_calls.clone(),
                fetched_rows: fetched_rows.clone(),
            },
            false,
            dt,
            lim,
        );
        let p = unsafe { ptr.as_any() }
            .downcast_mut::<TransformRowsFetcher<CountingWideFetcher>>()
            .unwrap();

        let ids: Vec<u64> = (0..n as u64).map(|k| compute_row_id(7, k)).collect();
        down.set_need_data();
        up.push_data(Ok(DataBlock::new_from_columns(vec![
            UInt64Type::from_data(ids),
        ])));
        up.finish();

        let mut output_batches = 0usize;
        let mut output_rows = 0usize;
        loop {
            match p.event()? {
                Event::Async => p.async_process().await?,
                Event::Sync => p.process()?,
                Event::NeedConsume => {
                    let blk = down.pull_data().unwrap()?;
                    assert_eq!(blk.num_rows(), 1);
                    output_batches += 1;
                    output_rows += blk.num_rows();
                    down.set_need_data();
                }
                Event::Finished => break,
                other => panic!("unexpected event: {other:?}"),
            }
        }

        assert_eq!(output_batches, n);
        assert_eq!(output_rows, n);
        assert_eq!(meta_calls.load(Ordering::Relaxed), 1);
        assert_eq!(p.discovery_rows_examined, n);
        assert_eq!(row_bytes_calls.load(Ordering::Relaxed), n);
        assert_eq!(fetched_rows.load(Ordering::Relaxed), n);
        Ok(())
    }

    #[tokio::test]
    async fn decode_runs_strictly_in_sync_event_and_early_finish_cleans_up() -> Result<()> {
        use std::sync::atomic::AtomicBool;

        struct PhaseCheckedFetcher {
            in_async: Arc<AtomicBool>,
            sync_meta_decodes: Arc<AtomicUsize>,
            sync_block_decodes: Arc<AtomicUsize>,
        }

        #[async_trait::async_trait]
        impl RowsFetcher for PhaseCheckedFetcher {
            type Metadata = MockMeta;
            type RawMetaBatch = Vec<u64>;
            type FetchState = Vec<u64>;

            async fn initialize(&mut self) -> Result<()> {
                assert!(self.in_async.load(Ordering::SeqCst));
                Ok(())
            }

            async fn fetch_raw_metadata_batch(
                &self,
                block_ids: &[u64],
            ) -> Result<Self::RawMetaBatch> {
                assert!(self.in_async.load(Ordering::SeqCst));
                Ok(block_ids.to_vec())
            }

            fn decode_metadata_batch(
                &self,
                raw: Self::RawMetaBatch,
            ) -> Result<Vec<(u64, Self::Metadata)>> {
                assert!(
                    !self.in_async.load(Ordering::SeqCst),
                    "decode_metadata_batch must run in Event::Sync, not Event::Async"
                );
                self.sync_meta_decodes.fetch_add(1, Ordering::SeqCst);
                Ok(raw.into_iter().map(|id| (id, MockMeta)).collect())
            }

            fn prepare_fetch(
                &self,
                ids: &[u64],
                _meta: &HashMap<u64, MockMeta>,
            ) -> Self::FetchState {
                assert!(!self.in_async.load(Ordering::SeqCst));
                ids.iter().map(|id| split_row_id(*id).0).collect()
            }

            async fn poll_fetch_io(&self, _state: &mut Self::FetchState) -> Result<()> {
                assert!(self.in_async.load(Ordering::SeqCst));
                Ok(())
            }

            fn decode_ready_or_finish(
                &self,
                state: &mut Self::FetchState,
            ) -> Result<Option<DataBlock>> {
                assert!(
                    !self.in_async.load(Ordering::SeqCst),
                    "decode_ready_or_finish must run in Event::Sync, not Event::Async"
                );
                self.sync_block_decodes.fetch_add(1, Ordering::SeqCst);
                let p = std::mem::take(state);
                Ok(Some(DataBlock::new_from_columns(vec![
                    UInt64Type::from_data(p),
                ])))
            }
        }

        let (i, o) = (InputPort::create(), OutputPort::create());
        let (up, down) = (OutputPort::create(), InputPort::create());
        unsafe {
            connect(&i, &up);
            connect(&down, &o);
        }
        let in_async = Arc::new(AtomicBool::new(false));
        let sync_meta_decodes = Arc::new(AtomicUsize::new(0));
        let sync_block_decodes = Arc::new(AtomicUsize::new(0));
        let lim = BlockThreshold {
            max_rows: 2,
            max_bytes: usize::MAX,
            cur_rows: 0,
            cur_bytes: 0,
        };
        let dt = vec![DataType::Number(NumberDataType::UInt64)];
        let mut ptr = TransformRowsFetcher::create(
            i,
            o,
            0,
            PhaseCheckedFetcher {
                in_async: in_async.clone(),
                sync_meta_decodes: sync_meta_decodes.clone(),
                sync_block_decodes: sync_block_decodes.clone(),
            },
            false,
            dt,
            lim,
        );
        let p = unsafe { ptr.as_any() }
            .downcast_mut::<TransformRowsFetcher<PhaseCheckedFetcher>>()
            .unwrap();

        let ids = vec![compute_row_id(1, 0), compute_row_id(2, 1)];
        down.set_need_data();
        up.push_data(Ok(DataBlock::new_from_columns(vec![
            UInt64Type::from_data(ids),
        ])));

        loop {
            match p.event()? {
                Event::Async => {
                    in_async.store(true, Ordering::SeqCst);
                    p.async_process().await?;
                    in_async.store(false, Ordering::SeqCst);
                }
                Event::Sync => p.process()?,
                Event::NeedConsume => {
                    assert_eq!(down.pull_data().unwrap()?.num_rows(), 2);
                    break;
                }
                other => panic!("unexpected event: {other:?}"),
            }
        }
        assert_eq!(sync_meta_decodes.load(Ordering::SeqCst), 1);
        assert_eq!(sync_block_decodes.load(Ordering::SeqCst), 1);

        // Downstream early finish cleanly cancels processor and closes upstream port.
        down.finish();
        assert!(matches!(p.event()?, Event::Finished));
        assert!(up.is_finished());
        Ok(())
    }
}
