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
use std::sync::OnceLock;

use databend_common_base::runtime::ThreadTracker;
use databend_common_base::runtime::catch_unwind;
use databend_common_base::runtime::take_alloc_error_panic;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::split_prefix;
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
use rayon::prelude::*;
use tokio::sync::Semaphore;

use super::parquet_rows_fetcher::ParquetRowsFetcher;
use super::parquet_rows_fetcher::RowFetchDecodedBlockCache;
use super::parquet_rows_fetcher::RowFetchSegmentCache;
use super::parquet_rows_fetcher::decoded_block_cache_bytes_for_memory_limit;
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
    decode_threads: usize,
    decode_pool: Arc<OnceLock<rayon::ThreadPool>>,
    decode_pool_init: Arc<parking_lot::Mutex<()>>,
}

impl RowFetchSemaphores {
    pub fn new(max_io_requests: usize, max_threads: usize) -> Self {
        let io = max_io_requests.max(1);
        let decode = max_threads.max(1);
        Self {
            in_flight: Arc::new(Semaphore::new(io + decode)),
            io: Arc::new(Semaphore::new(io)),
            decode_threads: decode,
            decode_pool: Arc::new(OnceLock::new()),
            decode_pool_init: Arc::new(parking_lot::Mutex::new(())),
        }
    }

    fn get_or_init_decode_pool(&self) -> Result<&rayon::ThreadPool> {
        if let Some(pool) = self.decode_pool.get() {
            return Ok(pool);
        }
        // Serialize fallible pool creation so racing RowFetch lanes do not each spawn a
        // full `max_threads` thread pool before installing into `OnceLock`.
        let _init_guard = self.decode_pool_init.lock();
        if let Some(pool) = self.decode_pool.get() {
            return Ok(pool);
        }
        let threads = self.decode_threads;
        #[cfg(debug_assertions)]
        let unit_test_thread_name = matches!(std::env::var("UNIT_TEST").as_deref(), Ok("TRUE"))
            .then(|| std::thread::current().name().map(str::to_owned))
            .flatten();
        let mut builder = rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .start_handler(|_| ThreadTracker::init())
            .thread_name(move |idx| {
                #[cfg(debug_assertions)]
                if let Some(ref name) = unit_test_thread_name {
                    return name.clone();
                }
                format!("row-fetch-decode-{idx}")
            });
        if cfg!(debug_assertions) {
            builder = builder.stack_size(5 * 1024 * 1024);
        }
        let pool = builder.build().map_err(|err| {
            ErrorCode::Internal(format!("failed to build row-fetch decode pool: {err}"))
        })?;
        Ok(self.decode_pool.get_or_init(|| pool))
    }

    /// Fans out synchronous block decodes across up to `max_threads` query-scoped workers
    /// when multiple blocks are ready, preserving the caller's `ThreadTracker` context.
    pub(super) fn decode_parallel<T, R, F>(&self, items: Vec<T>, op: F) -> Result<Vec<R>>
    where
        T: Send,
        R: Send,
        F: Fn(T) -> Result<R> + Sync + Send,
    {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        if items.len() == 1 || self.decode_threads <= 1 {
            return items.into_iter().map(op).collect();
        }
        let pool = self.get_or_init_decode_pool()?;
        let payload = Arc::new(ThreadTracker::new_tracking_payload());
        pool.install(|| {
            items
                .into_par_iter()
                .with_max_len(1)
                .map(|item| {
                    let guard = ThreadTracker::tracking_inner(payload.clone());
                    if ThreadTracker::is_interrupted() {
                        drop(guard);
                        ThreadTracker::flush_worker_memory();
                        return Err(ErrorCode::AbortedQuery(
                            "Aborted query, because the processor is interrupted",
                        ));
                    }
                    let res = catch_unwind(|| op(item)).flatten();
                    let flush_res = guard.flush();
                    ThreadTracker::replace_error_message(None);
                    take_alloc_error_panic();
                    drop(guard);
                    ThreadTracker::flush_worker_memory();
                    let out = res?;
                    if let Err(out_of_limit) = flush_res {
                        return Err(ErrorCode::MemoryExceedsLimit(format!("{out_of_limit:?}")));
                    }
                    Ok(out)
                })
                .collect()
        })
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
    reorder_by_block_id: bool,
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
            let max_memory_usage = ctx.get_settings().get_max_memory_usage()? as usize;
            let segment_cache_bytes = segment_cache_bytes_for_memory_limit(max_memory_usage);
            let fetched_segments = Arc::new(RowFetchSegmentCache::new(segment_cache_bytes));
            let decoded_block_cache_bytes =
                decoded_block_cache_bytes_for_memory_limit(max_memory_usage);
            let decoded_blocks =
                Arc::new(RowFetchDecodedBlockCache::new(decoded_block_cache_bytes));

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
                        semaphores.clone(),
                        fetched_segments.clone(),
                        decoded_blocks.clone(),
                    ),
                    need_wrap_nullable,
                    fetched_data_types.clone(),
                    block_threshold,
                    reorder_by_block_id,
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
    type RawMetaBatch: Send + 'static;
    type FetchState: Send + 'static;

    /// Maximum distinct segments fetched per `fetch_raw_metadata_batch` -> `decode_metadata_batch`
    /// round so unprojected raw segment metadata stays bounded by `max_io_requests`.
    fn max_meta_segments(&self) -> usize {
        usize::MAX
    }

    async fn initialize(&mut self) -> Result<()>;

    /// Async IO (`GlobalIORuntime`): fetch raw metadata without CPU decoding.
    async fn fetch_raw_metadata_batch(&self, block_ids: &[u64]) -> Result<Self::RawMetaBatch>;

    /// Sync CPU (`QueryWorkerPool`): decode raw metadata into `Self::Metadata`.
    fn decode_metadata_batch(&self, raw: Self::RawMetaBatch) -> Result<Vec<(u64, Self::Metadata)>>;

    /// Sync CPU (`QueryWorkerPool`): plan block-fetch tasks for `row_ids`.
    fn prepare_fetch(
        &self,
        row_ids: &[u64],
        metadata: &HashMap<u64, Self::Metadata>,
    ) -> Self::FetchState;

    /// Async IO (`GlobalIORuntime`): advance concurrent storage reads until raw blocks are ready.
    async fn poll_fetch_io(&self, state: &mut Self::FetchState) -> Result<()>;

    /// Sync CPU (`QueryWorkerPool`): decode ready raw blocks and assemble the output `DataBlock`.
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
    FetchMetaIo {
        batch: Vec<u64>,
        rest: Vec<u64>,
    },
    DecodeMeta {
        raw: F::RawMetaBatch,
        rest: Vec<u64>,
    },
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
    reorder_by_block_id: bool,
    input_grouped: bool,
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
            FetchStage::Init | FetchStage::FetchMetaIo { .. } | FetchStage::FetchBlocksIo(_) => {
                return Ok(Event::Async);
            }
            FetchStage::ScanInput | FetchStage::DecodeMeta { .. } | FetchStage::DecodeBlocks(_) => {
                return Ok(Event::Sync);
            }
            FetchStage::Finished => {
                self.output_port.finish();
                return Ok(Event::Finished);
            }
            FetchStage::Idle => {}
        }

        if self.input_data.is_some() {
            return self.start_scan_or_init();
        }
        if self.input_port.has_data() {
            self.input_data = Some(self.input_port.pull_data().unwrap()?);
            self.input_grouped = false;
            self.input_cursor = 0;
            self.scan_start_cursor = 0;
            self.discovered_cursor = 0;
            return self.start_scan_or_init();
        }
        if self.input_port.is_finished() {
            if !self.finished {
                self.finished = true;
                if !self.blocks.is_empty() {
                    return self.start_scan_or_init();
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
            FetchStage::DecodeMeta { raw, mut rest } => {
                for (id, meta) in self.fetcher.decode_metadata_batch(raw)? {
                    if let Entry::Vacant(e) = self.metadata.entry(id) {
                        e.insert(meta);
                        self.metadata_order.push_back(id);
                    }
                }
                if !rest.is_empty() {
                    let batch = pop_meta_segment_batch(&mut rest, self.fetcher.max_meta_segments());
                    self.stage = FetchStage::FetchMetaIo { batch, rest };
                    return Ok(());
                }
                self.discovered_cursor = self.pending_window_end;
                self.process_scan_input()
            }
            FetchStage::ScanInput => self.process_scan_input(),
            FetchStage::DecodeBlocks(mut active) => {
                match self
                    .fetcher
                    .decode_ready_or_finish(&mut active.fetch_state)?
                {
                    Some(fetched_block) => self.finish_batch(active, fetched_block),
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
                self.stage =
                    if self.input_data.is_some() || (self.finished && !self.blocks.is_empty()) {
                        FetchStage::ScanInput
                    } else {
                        FetchStage::Idle
                    };
                Ok(())
            }
            FetchStage::FetchMetaIo { batch, rest } => {
                let raw = self.fetcher.fetch_raw_metadata_batch(&batch).await?;
                self.stage = FetchStage::DecodeMeta { raw, rest };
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
    fn start_scan_or_init(&mut self) -> Result<Event> {
        if !self.initialize {
            self.stage = FetchStage::Init;
            Ok(Event::Async)
        } else {
            self.stage = FetchStage::ScanInput;
            Ok(Event::Sync)
        }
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

    fn create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        row_id_col_offset: usize,
        fetcher: F,
        need_wrap_nullable: bool,
        fetched_data_types: Vec<DataType>,
        block_threshold: BlockThreshold,
        reorder_by_block_id: bool,
    ) -> ProcessorPtr {
        ProcessorPtr::create(Box::new(TransformRowsFetcher {
            fetcher,
            block_threshold,
            row_id_col_offset,
            need_wrap_nullable,
            reorder_by_block_id,
            input_grouped: false,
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

/// Stably groups rows of an incoming narrow pre-fetch `DataBlock` by `_row_id` block prefix when
/// non-contiguous block prefixes are interleaved (common after `HashJoin`), so subsequent `10 MiB`
/// output slices stream sequentially block-by-block instead of touching every block on every slice.
fn group_input_by_block_id(data: DataBlock, col_offset: usize) -> Result<DataBlock> {
    let n = data.num_rows();
    if n <= 64 {
        return Ok(data);
    }
    let fragmented = {
        let row_ids = RowIdView::from_block(&data, col_offset, 0, n);
        let mut seen = HashSet::new();
        let mut prev = None;
        let mut fragmented = false;
        for idx in 0..n {
            let key = row_ids.get(idx).map_or(u64::MAX, |rid| split_row_id(rid).0);
            if Some(key) != prev {
                if !seen.insert(key) {
                    fragmented = true;
                    break;
                }
                prev = Some(key);
            }
        }
        fragmented
    };
    if !fragmented {
        return Ok(data);
    }
    let perm = {
        let row_ids = RowIdView::from_block(&data, col_offset, 0, n);
        let mut perm: Vec<u32> = (0..n as u32).collect();
        perm.sort_by_key(|&i| {
            row_ids
                .get(i as usize)
                .map_or(u64::MAX, |rid| split_row_id(rid).0)
        });
        perm
    };
    data.take(perm.as_slice())
}

impl<F: RowsFetcher + Sync + Send + 'static> TransformRowsFetcher<F> {
    fn process_scan_input(&mut self) -> Result<()> {
        if let Some(mut data) = self.input_data.take() {
            if self.reorder_by_block_id && !self.input_grouped && self.input_cursor == 0 {
                data = group_input_by_block_id(data, self.row_id_col_offset)?;
                self.input_grouped = true;
            }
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
                            let mut rest = missing_block_ids;
                            let batch =
                                pop_meta_segment_batch(&mut rest, self.fetcher.max_meta_segments());
                            self.pending_window_end = window_end;
                            self.input_data = Some(data);
                            self.stage = FetchStage::FetchMetaIo { batch, rest };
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
                Some(entry.to_column().into_nullable().unwrap().destructure().1)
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
                        builder.push(fetched_iter.next().unwrap());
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

fn pop_meta_segment_batch(missing: &mut Vec<u64>, max_segments: usize) -> Vec<u64> {
    let cap = max_segments.max(1);
    if missing.len() <= cap {
        return std::mem::take(missing);
    }
    let mut segs = HashSet::with_capacity(cap);
    let mut batch = Vec::new();
    let mut rest = Vec::new();
    for id in missing.drain(..) {
        let seg = split_prefix(id).0;
        if segs.contains(&seg) || segs.len() < cap {
            segs.insert(seg);
            batch.push(id);
        } else {
            rest.push(id);
        }
    }
    *missing = rest;
    batch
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
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use databend_common_catalog::plan::compute_row_id;
    use databend_common_expression::FromData;
    use databend_common_expression::types::UInt64Type;
    use databend_common_pipeline::core::port::connect;
    use futures::StreamExt;
    use futures::TryStreamExt;
    use tokio::sync::Barrier;

    use super::*;

    struct TestMeta {
        bytes: usize,
        counters: Arc<TestCounters>,
    }

    impl RowsFetchMetadata for TestMeta {
        fn row_bytes(&self) -> usize {
            self.counters
                .row_bytes_calls
                .fetch_add(1, Ordering::Relaxed);
            self.bytes
        }
    }

    #[derive(Default)]
    struct TestCounters {
        in_async: AtomicBool,
        meta_ids: AtomicUsize,
        meta_fetches: AtomicUsize,
        max_meta_batch_segs: AtomicUsize,
        meta_decodes: AtomicUsize,
        row_bytes_calls: AtomicUsize,
        fetched_rows: AtomicUsize,
        poll_io_calls: AtomicUsize,
        block_decodes: AtomicUsize,
    }

    struct TestFetcher {
        row_bytes: usize,
        io_rounds: usize,
        max_meta_segs: usize,
        barrier: Option<Arc<Barrier>>,
        counters: Arc<TestCounters>,
    }

    struct TestState {
        prefixes: Vec<u64>,
        remaining_rounds: usize,
    }

    #[async_trait::async_trait]
    impl RowsFetcher for TestFetcher {
        type Metadata = TestMeta;
        type RawMetaBatch = Vec<u64>;
        type FetchState = TestState;

        fn max_meta_segments(&self) -> usize {
            self.max_meta_segs
        }

        async fn initialize(&mut self) -> Result<()> {
            assert!(self.counters.in_async.load(Ordering::SeqCst));
            Ok(())
        }

        async fn fetch_raw_metadata_batch(&self, block_ids: &[u64]) -> Result<Self::RawMetaBatch> {
            assert!(self.counters.in_async.load(Ordering::SeqCst));
            let segs: HashSet<u64> = block_ids.iter().map(|id| split_prefix(*id).0).collect();
            self.counters
                .max_meta_batch_segs
                .fetch_max(segs.len(), Ordering::SeqCst);
            self.counters.meta_fetches.fetch_add(1, Ordering::SeqCst);
            futures::stream::iter(block_ids.iter().copied())
                .map(|id| async move {
                    self.counters.meta_ids.fetch_add(1, Ordering::SeqCst);
                    if let Some(b) = &self.barrier {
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
            assert!(!self.counters.in_async.load(Ordering::SeqCst));
            self.counters.meta_decodes.fetch_add(1, Ordering::SeqCst);
            Ok(raw
                .into_iter()
                .map(|id| {
                    (id, TestMeta {
                        bytes: self.row_bytes,
                        counters: self.counters.clone(),
                    })
                })
                .collect())
        }

        fn prepare_fetch(
            &self,
            ids: &[u64],
            meta: &HashMap<u64, Self::Metadata>,
        ) -> Self::FetchState {
            assert!(!self.counters.in_async.load(Ordering::SeqCst));
            self.counters
                .fetched_rows
                .fetch_add(ids.len(), Ordering::SeqCst);
            let prefixes: Vec<u64> = ids.iter().map(|id| split_row_id(*id).0).collect();
            assert!(prefixes.iter().all(|k| meta.contains_key(k)));
            TestState {
                prefixes,
                remaining_rounds: self.io_rounds,
            }
        }

        async fn poll_fetch_io(&self, state: &mut Self::FetchState) -> Result<()> {
            assert!(self.counters.in_async.load(Ordering::SeqCst));
            self.counters.poll_io_calls.fetch_add(1, Ordering::SeqCst);
            state.remaining_rounds = state.remaining_rounds.saturating_sub(1);
            Ok(())
        }

        fn decode_ready_or_finish(
            &self,
            state: &mut Self::FetchState,
        ) -> Result<Option<DataBlock>> {
            assert!(!self.counters.in_async.load(Ordering::SeqCst));
            self.counters.block_decodes.fetch_add(1, Ordering::SeqCst);
            if state.remaining_rounds > 0 {
                return Ok(None);
            }
            Ok(Some(DataBlock::new_from_columns(vec![
                UInt64Type::from_data(std::mem::take(&mut state.prefixes)),
            ])))
        }
    }

    struct Harness {
        ptr: ProcessorPtr,
        up: Arc<OutputPort>,
        down: Arc<InputPort>,
        counters: Arc<TestCounters>,
    }

    impl Harness {
        fn new(
            max_rows: usize,
            max_bytes: usize,
            cap: usize,
            row_bytes: usize,
            io_rounds: usize,
            barrier: Option<Arc<Barrier>>,
        ) -> Self {
            let (i, o) = (InputPort::create(), OutputPort::create());
            let (up, down) = (OutputPort::create(), InputPort::create());
            unsafe {
                connect(&i, &up);
                connect(&down, &o);
            }
            let counters = Arc::new(TestCounters::default());
            let mut ptr = TransformRowsFetcher::create(
                i,
                o,
                0,
                TestFetcher {
                    row_bytes,
                    io_rounds,
                    max_meta_segs: usize::MAX,
                    barrier,
                    counters: counters.clone(),
                },
                false,
                vec![DataType::Number(NumberDataType::UInt64)],
                BlockThreshold {
                    max_rows,
                    max_bytes,
                    cur_rows: 0,
                    cur_bytes: 0,
                },
                false,
            );
            unsafe { ptr.as_any() }
                .downcast_mut::<TransformRowsFetcher<TestFetcher>>()
                .unwrap()
                .max_metadata_cache_entries = cap;
            Self {
                ptr,
                up,
                down,
                counters,
            }
        }

        fn proc(&mut self) -> &mut TransformRowsFetcher<TestFetcher> {
            unsafe { self.ptr.as_any() }
                .downcast_mut::<TransformRowsFetcher<TestFetcher>>()
                .unwrap()
        }

        async fn drive(&mut self, stop_on_output: bool) -> Result<Vec<DataBlock>> {
            let mut out = Vec::new();
            let counters = self.counters.clone();
            let down = self.down.clone();
            let p = self.proc();
            loop {
                match p.event()? {
                    Event::Async => {
                        counters.in_async.store(true, Ordering::SeqCst);
                        p.async_process().await?;
                        counters.in_async.store(false, Ordering::SeqCst);
                    }
                    Event::Sync => p.process()?,
                    Event::NeedConsume => {
                        out.push(down.pull_data().unwrap()?);
                        if stop_on_output {
                            return Ok(out);
                        }
                        down.set_need_data();
                    }
                    Event::Finished => return Ok(out),
                    other => panic!("unexpected event: {other:?}"),
                }
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_metadata_cache_bounded_batched_and_strict_phases() -> Result<()> {
        let mut h = Harness::new(2, usize::MAX, 2, 8, 1, None);
        for ps in [&[1u64, 2][..], &[1, 2], &[3, 4], &[3, 4]] {
            let ids: Vec<u64> = ps
                .iter()
                .enumerate()
                .map(|(k, pr)| compute_row_id(*pr, k as u64))
                .collect();
            h.down.set_need_data();
            h.up.push_data(Ok(DataBlock::new_from_columns(vec![
                UInt64Type::from_data(ids),
            ])));
            assert_eq!(h.drive(true).await?[0].num_rows(), ps.len());
        }
        let mut keys: Vec<u64> = h.proc().metadata.keys().copied().collect();
        keys.sort_unstable();
        assert_eq!(
            (h.counters.meta_ids.load(Ordering::SeqCst), keys),
            (4, vec![3, 4])
        );
        assert!(h.counters.meta_decodes.load(Ordering::SeqCst) > 0);
        assert!(h.counters.block_decodes.load(Ordering::SeqCst) > 0);

        // Downstream early finish cleanly cancels processor and closes upstream port.
        h.down.finish();
        assert!(matches!(h.proc().event()?, Event::Finished));
        assert!(h.up.is_finished());

        // Concurrent metadata batch fetch runs all 4 missing block IDs concurrently.
        let mut h2 = Harness::new(4, usize::MAX, 16, 8, 1, Some(Arc::new(Barrier::new(4))));
        let ids: Vec<u64> = [10u64, 20, 30, 40]
            .iter()
            .enumerate()
            .map(|(k, pr)| compute_row_id(*pr, k as u64))
            .collect();
        h2.down.set_need_data();
        h2.up.push_data(Ok(DataBlock::new_from_columns(vec![
            UInt64Type::from_data(ids),
        ])));
        assert_eq!(h2.drive(true).await?[0].num_rows(), 4);
        assert_eq!(h2.counters.meta_ids.load(Ordering::SeqCst), 4);
        Ok(())
    }

    #[tokio::test]
    async fn wide_row_small_batches_examine_row_ids_linearly() -> Result<()> {
        let n = 600usize;
        let mut h = Harness::new(65_536, 512, DEFAULT_METADATA_CACHE_CAPACITY, 1024, 1, None);
        let ids: Vec<u64> = (0..n as u64).map(|k| compute_row_id(7, k)).collect();
        h.down.set_need_data();
        h.up.push_data(Ok(DataBlock::new_from_columns(vec![
            UInt64Type::from_data(ids),
        ])));
        h.up.finish();
        let outs = h.drive(false).await?;
        assert_eq!(outs.len(), n);
        assert!(outs.iter().all(|b| b.num_rows() == 1));
        assert_eq!(h.counters.meta_ids.load(Ordering::SeqCst), 1);
        assert_eq!(h.proc().discovery_rows_examined, n);
        assert_eq!(h.counters.row_bytes_calls.load(Ordering::Relaxed), n);
        assert_eq!(h.counters.fetched_rows.load(Ordering::SeqCst), n);
        Ok(())
    }

    #[tokio::test]
    async fn multistep_streaming_nullable_midblock_meta_miss_and_eof_boundaries() -> Result<()> {
        // Case 1: Empty input finishes immediately with zero IO.
        let mut empty = Harness::new(10, usize::MAX, 16, 8, 3, None);
        empty.down.set_need_data();
        empty.up.finish();
        assert!(matches!(empty.proc().event()?, Event::Finished));
        assert!(empty.down.is_finished());
        assert_eq!(empty.counters.poll_io_calls.load(Ordering::SeqCst), 0);
        assert_eq!(empty.counters.meta_fetches.load(Ordering::SeqCst), 0);

        // Case 2: All-NULL block bypasses FetchBlocksIo; mixed NULL + non-NULL block across
        // capped 2-row discovery window runs 3 IO<->decode rounds per batch and flushes on EOF.
        let mut h = Harness::new(3, usize::MAX, 2, 8, 3, None);
        let null_col = UInt64Type::from_data(vec![0u64, 0, 0])
            .wrap_nullable(Some(Bitmap::from([false, false, false])));
        h.down.set_need_data();
        h.up.push_data(Ok(DataBlock::new_from_columns(vec![null_col])));
        let out1 = h.drive(true).await?;
        assert_eq!((out1[0].num_rows(), out1[0].num_columns()), (3, 2));
        assert_eq!(h.counters.poll_io_calls.load(Ordering::SeqCst), 0);

        let mixed_col = UInt64Type::from_data(vec![
            compute_row_id(10, 0),
            0,
            compute_row_id(20, 1),
            compute_row_id(30, 2),
            0,
        ])
        .wrap_nullable(Some(Bitmap::from([true, false, true, true, false])));
        h.down.set_need_data();
        h.up.push_data(Ok(DataBlock::new_from_columns(vec![mixed_col])));
        h.up.finish();
        let outs = h.drive(false).await?;
        assert_eq!(
            outs.iter().map(DataBlock::num_rows).collect::<Vec<_>>(),
            vec![3, 2]
        );
        assert_eq!(h.counters.poll_io_calls.load(Ordering::SeqCst), 6);
        assert!(h.counters.meta_fetches.load(Ordering::SeqCst) >= 2);
        Ok(())
    }

    #[tokio::test]
    async fn meta_batches_cap_distinct_segments_retained_per_round() -> Result<()> {
        use databend_common_catalog::plan::compute_row_id_prefix;

        let mut h = Harness::new(64, usize::MAX, 256, 8, 1, None);
        h.proc().fetcher.max_meta_segs = 4;
        // 20 distinct segments × 2 blocks each = 40 rows in one discovery window.
        let mut ids = Vec::with_capacity(40);
        for seg in 0..20u64 {
            for blk in 0..2u64 {
                ids.push(compute_row_id(compute_row_id_prefix(seg, blk), 0));
            }
        }
        h.down.set_need_data();
        h.up.push_data(Ok(DataBlock::new_from_columns(vec![
            UInt64Type::from_data(ids),
        ])));
        h.up.finish();
        let outs = h.drive(false).await?;
        assert_eq!(outs.iter().map(DataBlock::num_rows).sum::<usize>(), 40);
        assert_eq!(h.counters.max_meta_batch_segs.load(Ordering::SeqCst), 4);
        assert_eq!(h.counters.meta_fetches.load(Ordering::SeqCst), 5);
        assert_eq!(h.counters.meta_decodes.load(Ordering::SeqCst), 5);
        assert_eq!(h.proc().discovery_rows_examined, 40);
        Ok(())
    }

    #[test]
    fn decode_parallel_fans_out_within_thread_bound_and_preserves_order() -> Result<()> {
        let sem = RowFetchSemaphores::new(16, 4);

        // Single-item batches run inline without initializing the query decode pool.
        let single = sem.decode_parallel(vec![42_u64], |v| Ok(v * 2))?;
        assert_eq!(single, vec![84]);
        assert!(sem.decode_pool.get().is_none());

        // Shuffled multi-block batch fans out across 4 workers concurrently and reassembles
        // by final_index in exact output row order.
        let rendezvous = Arc::new((std::sync::Mutex::new(0usize), std::sync::Condvar::new()));
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(AtomicUsize::new(0));
        let shuffled: Vec<(u32, u64)> = vec![
            (7, 700),
            (0, 0),
            (11, 1100),
            (3, 300),
            (9, 900),
            (1, 100),
            (5, 500),
            (10, 1000),
            (2, 200),
            (8, 800),
            (4, 400),
            (6, 600),
        ];

        let decoded = sem.decode_parallel(shuffled, |(final_index, val)| {
            let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
            peak.fetch_max(cur, Ordering::SeqCst);
            if entered.fetch_add(1, Ordering::SeqCst) < 4 {
                let (lock, cv) = &*rendezvous;
                let mut arrived = lock.lock().unwrap();
                *arrived += 1;
                if *arrived >= 4 {
                    cv.notify_all();
                } else {
                    let deadline = std::time::Instant::now() + Duration::from_secs(10);
                    while *arrived < 4 {
                        let rem = deadline.saturating_duration_since(std::time::Instant::now());
                        if rem.is_zero() {
                            active.fetch_sub(1, Ordering::SeqCst);
                            return Err(ErrorCode::Internal(
                                "row-fetch decode_parallel did not reach 4 concurrent workers",
                            ));
                        }
                        let (g, _) = cv.wait_timeout(arrived, rem).unwrap();
                        arrived = g;
                    }
                }
            }
            let block = DataBlock::new_from_columns(vec![UInt64Type::from_data(vec![val])]);
            active.fetch_sub(1, Ordering::SeqCst);
            Ok((final_index, block))
        })?;
        assert!(sem.decode_pool.get().is_some());
        assert_eq!(active.load(Ordering::SeqCst), 0);
        assert_eq!(peak.load(Ordering::SeqCst), 4);

        let mut final_blocks: Vec<Option<DataBlock>> = vec![None; 12];
        for (final_index, block) in decoded {
            final_blocks[final_index as usize] = Some(block);
        }
        let final_blocks: Vec<DataBlock> = final_blocks.into_iter().map(Option::unwrap).collect();
        let final_indices: Vec<(u32, u32)> = (0..12_u32).map(|i| (i, 0)).collect();
        let assembled = DataBlock::take_blocks(&final_blocks, &final_indices);
        let Column::Number(NumberColumn::UInt64(vals)) = assembled.get_by_offset(0).to_column()
        else {
            panic!("expected UInt64 column");
        };
        let expected: Vec<u64> = (0..12_u64).map(|i| i * 100).collect();
        assert_eq!(vals.as_slice(), expected.as_slice());

        // Worker errors propagate cleanly.
        let err = sem
            .decode_parallel(vec![0_u32, 1, 2, 3], |idx| {
                if idx == 2 {
                    Err(ErrorCode::Internal("decode boom"))
                } else {
                    Ok(idx)
                }
            })
            .unwrap_err();
        assert!(err.message().contains("decode boom"));
        Ok(())
    }

    #[test]
    fn get_or_init_decode_pool_serializes_concurrent_init() -> Result<()> {
        let sem = RowFetchSemaphores::new(16, 2);
        let barrier = std::sync::Barrier::new(8);
        let ptrs: Vec<usize> = std::thread::scope(|s| {
            let handles: Vec<_> = (0..8)
                .map(|_| {
                    let sem = sem.clone();
                    let barrier = &barrier;
                    s.spawn(move || {
                        barrier.wait();
                        let pool = sem.get_or_init_decode_pool()?;
                        Ok::<usize, ErrorCode>(pool as *const rayon::ThreadPool as usize)
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|h| h.join().unwrap())
                .collect::<Result<Vec<_>>>()
        })?;
        assert!(ptrs.iter().all(|&p| p == ptrs[0] && p != 0));
        Ok(())
    }

    #[test]
    fn test_group_input_by_block_id_clusters_interleaved_prefixes() -> Result<()> {
        // 80 interleaved rows cycling across 4 distinct block prefixes (0..4):
        // grouping must cluster each block's 20 rows contiguously while preserving
        // intra-block relative payload order.
        let mut rids = Vec::with_capacity(80);
        let mut seqs = Vec::with_capacity(80);
        for i in 0..80_u64 {
            let prefix = databend_common_catalog::plan::compute_row_id_prefix(i % 4, 0);
            rids.push(compute_row_id(prefix, i / 4));
            seqs.push(i);
        }
        let block = DataBlock::new_from_columns(vec![
            UInt64Type::from_data(rids),
            UInt64Type::from_data(seqs),
        ]);
        let grouped = group_input_by_block_id(block, 0)?;
        assert_eq!(grouped.num_rows(), 80);
        let out_rids = RowIdView::from_block(&grouped, 0, 0, 80);
        let out_seqs = RowIdView::from_block(&grouped, 1, 0, 80);
        let mut seen = HashSet::new();
        let mut prev_prefix = None;
        let mut prev_seq_in_run = None;
        for idx in 0..80 {
            let prefix = split_row_id(out_rids.get(idx).unwrap()).0;
            let seq = out_seqs.get(idx).unwrap();
            if Some(prefix) != prev_prefix {
                assert!(
                    seen.insert(prefix),
                    "prefix {prefix} must form a single run"
                );
                prev_prefix = Some(prefix);
                prev_seq_in_run = Some(seq);
            } else {
                assert!(seq > prev_seq_in_run.unwrap(), "stable intra-block order");
                prev_seq_in_run = Some(seq);
            }
        }
        assert_eq!(seen.len(), 4);
        Ok(())
    }
}
