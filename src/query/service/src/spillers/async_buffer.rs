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

use std::collections::BTreeMap;
use std::io;
use std::io::Write;
use std::ops::Range;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::time::Duration;
use std::time::Instant;

use arrow_array::RecordBatch;
use arrow_schema::Fields;
use arrow_schema::Schema;
use bytes::Bytes;
use bytes::BytesMut;
use databend_common_base::base::GlobalInstance;
use databend_common_base::runtime::CatchUnwindFuture;
use databend_common_base::runtime::Runtime;
use databend_common_base::runtime::ThreadTracker;
use databend_common_base::runtime::TrackingPayload;
use databend_common_base::runtime::UnlimitedFuture;
use databend_common_base::runtime::spawn;
use databend_common_config::SpillConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::infer_table_schema;
use databend_common_meta_app::storage::StorageParams;
use databend_common_storages_parquet::ReadSettings;
use databend_common_storages_parquet::parquet_reader::RowGroupCore;
use databend_common_storages_parquet::parquet_reader::row_group::get_ranges;
use databend_storages_common_blocks::trusted_utf8_schema;
use fastrace::Span;
use fastrace::future::FutureExt;
use futures::StreamExt;
use futures::future::try_join_all;
use futures::stream::FuturesUnordered;
use opendal::Buffer;
use opendal::Operator;
use parquet::arrow::ArrowWriter;
use parquet::arrow::FieldLevels;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReader;
use parquet::arrow::arrow_reader::RowGroups;
use parquet::arrow::parquet_to_arrow_field_levels;
use parquet::basic::Compression;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::properties::EnabledStatistics;
use parquet::file::properties::WriterProperties;

use super::record_read_profile;
use super::record_write_profile;
/// The size of a write buffer, and of the objects a spill file is split into.
const CHUNK_SIZE: usize = 4 * 1024 * 1024;

/// The object that stores chunk `index` of the spill file `path`.
///
/// Every object but the last one holds `CHUNK_SIZE` bytes, so a file offset maps to its object
/// without extra metadata. A multipart upload would keep the latest chunks in memory until more
/// data arrives, while an object of its own releases its chunk as soon as it is uploaded.
pub(super) fn spill_object_path(path: &str, index: usize) -> String {
    match index {
        0 => path.to_string(),
        _ => format!("{path}.{index}"),
    }
}

/// The objects of the spill file `path` of `size` bytes.
pub fn spill_object_paths(path: &str, size: usize) -> impl Iterator<Item = String> + '_ {
    (0..size.div_ceil(CHUNK_SIZE)).map(move |index| spill_object_path(path, index))
}

#[derive(Clone, Copy)]
pub enum SpillTarget {
    Local,
    Remote,
}

impl SpillTarget {
    pub fn is_local(&self) -> bool {
        matches!(self, SpillTarget::Local)
    }

    pub fn from_storage_params(params: Option<&StorageParams>) -> Self {
        match params {
            Some(StorageParams::Fs(_)) => SpillTarget::Local,
            _ => SpillTarget::Remote,
        }
    }
}

pub struct SpillsBufferPool {
    _runtime: Arc<Runtime>,
    working_queue: async_channel::Sender<QueryOperator>,
    upload_slots: Arc<UploadSlots>,
}

/// The chunks that may be uploading at the same time, shared by all spill writers of the process.
///
/// A writer also owns the chunk it is filling. That chunk is not limited here: operators keep many
/// files open, and they would wait for each other forever if their partial chunks used up the limit.
/// Chunks that are uploading always finish, so waiting for one of them is safe.
struct UploadSlots {
    free_tx: async_channel::Sender<()>,
    free_rx: async_channel::Receiver<()>,
}

impl UploadSlots {
    fn create(upload_bytes: usize) -> Arc<Self> {
        let (free_tx, free_rx) = async_channel::unbounded();
        let slots = Arc::new(Self { free_tx, free_rx });
        for _ in 0..(upload_bytes / CHUNK_SIZE).max(1) {
            slots.release();
        }
        slots
    }

    fn acquire(self: &Arc<Self>) -> UploadSlot {
        self.free_rx.recv_blocking().expect("slots own the sender");
        UploadSlot(self.clone())
    }

    fn release(&self) {
        self.free_tx.try_send(()).expect("slots are unbounded");
    }
}

struct UploadSlot(Arc<UploadSlots>);

impl Drop for UploadSlot {
    fn drop(&mut self) {
        self.0.release();
    }
}

/// A chunk on its way to the storage. Dropping it frees its memory, then its slot.
struct UploadChunk {
    data: Bytes,
    _slot: UploadSlot,
}

/// Memory for uploading chunks. It has to hold what the network sends during one upload: about
/// 100 ms for a chunk of 4 MiB on S3. Nodes with more CPUs have more bandwidth, and more threads
/// that spill.
fn upload_memory(num_cpus: usize) -> usize {
    const MIN_BYTES: usize = 200 * 1024 * 1024;
    const BYTES_PER_CPU: usize = 25 * 1024 * 1024;

    num_cpus.saturating_mul(BYTES_PER_CPU).max(MIN_BYTES)
}

impl SpillsBufferPool {
    pub fn init(config: &SpillConfig, num_cpus: usize) -> Result<()> {
        GlobalInstance::set(SpillsBufferPool::create(
            config.buffer_pool_workers,
            upload_memory(num_cpus),
        )?);
        Ok(())
    }

    pub fn instance() -> Arc<SpillsBufferPool> {
        GlobalInstance::get()
    }

    pub fn create(workers: usize, upload_bytes: usize) -> Result<Arc<SpillsBufferPool>> {
        let runtime = Arc::new(Runtime::with_worker_threads(
            workers,
            Some("spill-worker".to_owned()),
        )?);

        let (working_tx, working_rx) = async_channel::unbounded();

        for _ in 0..workers {
            let working_queue: async_channel::Receiver<QueryOperator> = working_rx.clone();
            runtime.spawn(
                async_backtrace::location!(String::from("async_buffer")).frame(async move {
                    let mut background = Background::create();
                    while let Ok(QueryOperator { op, payload }) = working_queue.recv().await {
                        let span = Span::enter_with_parent("Background::recv", op.span());
                        // The spawned task inherits the payload.
                        ThreadTracker::tracking_future_with_payload(
                            background.recv(op).in_span(span),
                            Some(payload),
                        )
                        .await;
                    }
                }),
            );
        }

        Ok(Arc::new(SpillsBufferPool {
            _runtime: runtime,
            working_queue: working_tx,
            upload_slots: UploadSlots::create(upload_bytes),
        }))
    }

    /// Run `op` in the background, and charge its memory to the query of the current thread.
    pub(crate) fn operator(&self, op: BufferOperator) {
        let payload = Arc::new(TrackingPayload {
            // These become the scan and write bytes of the query log, which do not include spills.
            io_stats: None,
            ..ThreadTracker::new_tracking_payload()
        });
        self.working_queue
            .try_send(QueryOperator { op, payload })
            .expect("Buffer pool working queue need unbounded.");
    }

    pub fn writer(
        self: &Arc<Self>,
        op: Operator,
        path: String,
        target: SpillTarget,
    ) -> Result<SpillsDataWriter> {
        let writer = self.buffer_writer(op, path);
        Ok(SpillsDataWriter::create(writer, target))
    }

    pub(super) fn buffer_writer(&self, op: Operator, path: String) -> BufferWriter {
        let (buffer_tx, buffer_rx) = async_channel::unbounded();
        let response = BufferOperatorResp::pending();

        self.operator(BufferOperator::WriterTask(BufferWriterTaskOperator {
            op,
            path,
            buffer_rx,
            response: response.clone(),
            span: Span::enter_with_local_parent("BufferWriterTask"),
        }));

        BufferWriter {
            buffer_tx,
            current_bytes: None,
            upload_slots: self.upload_slots.clone(),
            response,
        }
    }

    pub fn reader(
        self: &Arc<Self>,
        op: Operator,
        path: String,
        data_schema: DataSchemaRef,
        row_groups: Vec<RowGroupMetaData>,
        target: SpillTarget,
        settings: ReadSettings,
    ) -> Result<SpillsDataReader> {
        SpillsDataReader::create(
            path,
            op,
            data_schema,
            row_groups,
            self.clone(),
            target,
            settings,
        )
    }

    /// Read the whole spill file stored in the objects `paths`.
    pub(super) fn read_buffer(
        &self,
        op: Operator,
        paths: Vec<String>,
    ) -> async_channel::Receiver<Result<Buffer>> {
        let (sender, receiver) = async_channel::bounded(1);
        self.operator(BufferOperator::ReadBuffer(ReadBufferOperator {
            span: Span::enter_with_local_parent("ReadBuffer"),
            op,
            paths,
            sender,
        }));
        receiver
    }

    pub fn fetch_ranges(
        &self,
        op: Operator,
        location: String,
        fetch_ranges: Vec<Range<u64>>,
        settings: ReadSettings,
    ) -> Result<Vec<Bytes>> {
        let response = BufferOperatorResp::pending();
        let operator = BufferOperator::Fetch(FetchOperator {
            span: Span::enter_with_local_parent("FetchOperator"),
            op,
            location,
            response: response.clone(),
            fetch_ranges,
            settings,
        });
        self.operator(operator);

        response.wait_and_take()
    }
}

pub struct BufferWriter {
    current_bytes: Option<BytesMut>,
    upload_slots: Arc<UploadSlots>,
    buffer_tx: async_channel::Sender<UploadChunk>,
    response: Arc<BufferOperatorResp<io::Result<usize>>>,
}

impl BufferWriter {
    fn upload(&self, chunk: BytesMut) -> io::Result<()> {
        let chunk = UploadChunk {
            data: chunk.freeze(),
            _slot: self.upload_slots.acquire(),
        };
        self.buffer_tx
            .try_send(chunk)
            .map_err(|_| io::ErrorKind::BrokenPipe.into())
    }

    /// Wait until all objects are written, and return the file size.
    pub fn close(mut self) -> io::Result<usize> {
        if let Some(b) = self.current_bytes.take() {
            self.upload(b)?;
        }

        self.buffer_tx.close();
        self.response.wait_and_take()
    }

    fn last_error(&mut self) -> io::Result<()> {
        let locked = self.response.mutex.lock();
        let mut locked = locked.unwrap_or_else(PoisonError::into_inner);

        match locked.take_if(|x| x.is_err()) {
            Some(Err(err)) => Err(err),
            _ => Ok(()),
        }
    }
}

impl io::Write for BufferWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }

        {
            let locked = self.response.mutex.lock();
            let mut locked = locked.unwrap_or_else(PoisonError::into_inner);

            if let Some(Err(cause)) = locked.take_if(|x| x.is_err()) {
                return Err(cause);
            }
        }

        let mut current_bytes = match self.current_bytes.take() {
            Some(bytes) => bytes,
            None => BytesMut::with_capacity(CHUNK_SIZE),
        };

        let mut written = 0;
        let mut remaining = buf;
        while !remaining.is_empty() {
            if current_bytes.len() == CHUNK_SIZE {
                self.upload(current_bytes)?;
                current_bytes = BytesMut::with_capacity(CHUNK_SIZE);
            }

            let to_write = remaining.len().min(CHUNK_SIZE - current_bytes.len());
            current_bytes.extend_from_slice(&remaining[..to_write]);
            written += to_write;
            remaining = &remaining[to_write..];
        }

        if current_bytes.len() == CHUNK_SIZE {
            self.upload(current_bytes)?;
        } else {
            self.current_bytes = Some(current_bytes);
        }

        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.last_error()
    }
}

pub struct InitializedBlocksStreamWriter {
    table_schema: TableSchemaRef,
    writer: ArrowWriter<BufferWriter>,
}

pub enum SpillsDataWriter {
    Uninitialize {
        writer: Option<BufferWriter>,
        target: SpillTarget,
        write_duration: Duration,
    },
    Initialized {
        writer: InitializedBlocksStreamWriter,
        target: SpillTarget,
        write_duration: Duration,
    },
}

impl SpillsDataWriter {
    pub fn create(writer: BufferWriter, target: SpillTarget) -> Self {
        Self::Uninitialize {
            writer: Some(writer),
            target,
            write_duration: Duration::default(),
        }
    }

    pub fn write(&mut self, block: DataBlock) -> Result<()> {
        // Parquet takes a row group's row count from its column writers, so a block
        // without columns would be written as an empty row group and lose its rows.
        if block.num_columns() == 0 {
            return Err(ErrorCode::Internal(format!(
                "Cannot spill a block without columns ({} rows)",
                block.num_rows()
            )));
        }

        match self {
            SpillsDataWriter::Uninitialize {
                writer,
                target,
                write_duration,
            } => {
                let start = Instant::now();
                let data_schema = block.infer_schema();
                let table_schema = infer_table_schema(&data_schema)?;

                let props = WriterProperties::builder()
                    .set_compression(Compression::LZ4_RAW)
                    .set_statistics_enabled(EnabledStatistics::None)
                    .set_bloom_filter_enabled(false)
                    .set_dictionary_enabled(false)
                    .build();

                let arrow_schema = Arc::new(Schema::from(table_schema.as_ref()));
                let buffer_writer = writer.take().unwrap();
                let mut writer = ArrowWriter::try_new(buffer_writer, arrow_schema, Some(props))?;
                let record_batch = block.to_record_batch(&table_schema)?;
                writer.write(&record_batch)?;
                let write_duration = *write_duration + start.elapsed();
                *self = SpillsDataWriter::Initialized {
                    writer: InitializedBlocksStreamWriter {
                        writer,
                        table_schema,
                    },
                    target: *target,
                    write_duration,
                };

                Ok(())
            }
            SpillsDataWriter::Initialized {
                writer,
                write_duration,
                ..
            } => {
                let start = Instant::now();
                let record_batch = block.to_record_batch(&writer.table_schema)?;
                writer.writer.write(&record_batch)?;
                *write_duration += start.elapsed();
                Ok(())
            }
        }
    }

    pub fn flush(&mut self) -> Result<()> {
        match self {
            SpillsDataWriter::Uninitialize { .. } => Err(ErrorCode::Internal(
                "Bad state, BlockStreamWriter is uninitialized",
            )),
            SpillsDataWriter::Initialized {
                writer,
                write_duration,
                ..
            } => {
                let start = Instant::now();
                writer.writer.flush()?;
                writer.writer.inner_mut().flush()?;
                *write_duration += start.elapsed();
                Ok(())
            }
        }
    }

    /// Flush current buffered data as complete row groups and return the total flushed row group count.
    pub fn flush_row_groups(&mut self) -> Result<usize> {
        match self {
            SpillsDataWriter::Uninitialize { .. } => Err(ErrorCode::Internal(
                "Bad state, BlockStreamWriter is uninitialized",
            )),
            SpillsDataWriter::Initialized {
                writer,
                write_duration,
                ..
            } => {
                let start = Instant::now();
                writer.writer.flush()?;
                writer.writer.inner_mut().flush()?;
                *write_duration += start.elapsed();
                Ok(writer.writer.flushed_row_groups().len())
            }
        }
    }

    pub fn close(self) -> Result<(usize, Vec<RowGroupMetaData>)> {
        match self {
            SpillsDataWriter::Uninitialize { mut writer, .. } => {
                if let Some(writer) = writer.take() {
                    writer.close()?;
                }

                Ok((0, vec![]))
            }
            SpillsDataWriter::Initialized {
                mut writer,
                target,
                mut write_duration,
            } => {
                let start = Instant::now();
                writer.writer.flush()?;
                let row_groups = writer.writer.flushed_row_groups().to_vec();
                // The size of all objects, with the parquet footer that `into_inner` writes.
                let bytes_written = writer.writer.into_inner()?.close()?;
                write_duration += start.elapsed();
                record_write_profile(target, write_duration, bytes_written);
                Ok((bytes_written, row_groups))
            }
        }
    }
}

pub struct SpillsDataReader {
    receiver: async_channel::Receiver<Result<FetchedRowGroup>>,
    data_schema: DataSchemaRef,
    field_levels: FieldLevels,
    read_bytes: usize,
    target: SpillTarget,
}

impl SpillsDataReader {
    pub fn create(
        location: String,
        operator: Operator,
        data_schema: DataSchemaRef,
        row_groups: Vec<RowGroupMetaData>,
        spills_buffer_pool: Arc<SpillsBufferPool>,
        target: SpillTarget,
        settings: ReadSettings,
    ) -> Result<Self> {
        if row_groups.is_empty() {
            return Err(ErrorCode::Internal(
                "Parquet reader cannot read empty row groups.",
            ));
        }

        // Read back the arrow types the writer used. Without them, byte columns are
        // inferred as Binary/Utf8, whose i32 offsets overflow once a column of the
        // row group, which is decoded as one batch, holds more than 2 GiB.
        // Hint fields must carry the names in the file, which the writer takes
        // from the block rather than from `data_schema`.
        let schema_descr = row_groups[0].schema_descr();
        let arrow_schema = Schema::from(infer_table_schema(&data_schema)?.as_ref());
        let hint = arrow_schema
            .fields()
            .iter()
            .zip(schema_descr.root_schema().get_fields())
            .map(|(field, column)| field.as_ref().clone().with_name(column.name()))
            .collect::<Vec<_>>();
        // Spill files are written by Databend: their strings are read without UTF-8 validation.
        let field_levels = parquet_to_arrow_field_levels(
            &trusted_utf8_schema(schema_descr)?,
            ProjectionMask::all(),
            Some(&Fields::from(hint)),
        )?;

        let (tx, rx) = async_channel::bounded(1);
        spills_buffer_pool.operator(BufferOperator::ReaderTask(ReaderTaskOperator {
            span: Span::enter_with_local_parent("ReaderTask"),
            op: operator,
            location,
            row_groups,
            settings,
            sender: tx,
        }));

        Ok(SpillsDataReader {
            receiver: rx,
            data_schema,
            field_levels,
            read_bytes: 0,
            target,
        })
    }

    pub fn read_bytes(&self) -> usize {
        self.read_bytes
    }

    pub fn read(&mut self) -> Result<Option<DataBlock>> {
        let Some(batch) = self.read_record_batch()? else {
            return Ok(None);
        };
        Ok(Some(DataBlock::from_record_batch_keep_null_const(
            &self.data_schema,
            &batch,
        )?))
    }

    fn read_record_batch(&mut self) -> Result<Option<RecordBatch>> {
        let start = Instant::now();

        let fetched = match self.receiver.recv_blocking() {
            Ok(Ok(v)) => v,
            Ok(Err(e)) => return Err(e),
            Err(_) => return Ok(None),
        };

        self.read_bytes += fetched.read_bytes;

        let mut rg_core = RowGroupCore::new(fetched.metadata, None);
        rg_core.fetch(&ProjectionMask::all(), None, |_| Ok(fetched.chunks))?;

        let num_rows = rg_core.num_rows();
        let mut reader = ParquetRecordBatchReader::try_new_with_row_groups(
            &self.field_levels,
            &rg_core,
            num_rows,
            None,
        )?;
        let Some(batch) = reader.next().transpose()? else {
            return Err(ErrorCode::Internal(format!(
                "Spilled row group with {} rows returned no record batch",
                num_rows
            )));
        };
        debug_assert!(reader.next().is_none());
        record_read_profile(self.target, start.elapsed(), fetched.read_bytes);
        Ok(Some(batch))
    }
}

pub struct ReadBufferOperator {
    span: Span,
    op: Operator,
    paths: Vec<String>,
    sender: async_channel::Sender<Result<Buffer>>,
}

pub struct FetchOperator {
    span: Span,
    location: String,
    op: Operator,
    fetch_ranges: Vec<Range<u64>>,
    settings: ReadSettings,
    response: Arc<BufferOperatorResp<Result<Vec<Bytes>>>>,
}

pub struct BufferWriterTaskOperator {
    span: Span,
    op: Operator,
    path: String,
    buffer_rx: async_channel::Receiver<UploadChunk>,
    response: Arc<BufferOperatorResp<io::Result<usize>>>,
}

pub struct FetchedRowGroup {
    pub metadata: RowGroupMetaData,
    pub chunks: Vec<Bytes>,
    pub read_bytes: usize,
}

pub struct ReaderTaskOperator {
    span: Span,
    op: Operator,
    location: String,
    row_groups: Vec<RowGroupMetaData>,
    settings: ReadSettings,
    sender: async_channel::Sender<Result<FetchedRowGroup>>,
}

#[derive(Default)]
pub struct BufferOperatorResp<T> {
    condvar: Condvar,
    mutex: Mutex<Option<T>>,
}

impl<T> BufferOperatorResp<T> {
    fn pending() -> Arc<BufferOperatorResp<T>> {
        Arc::new(BufferOperatorResp {
            condvar: Default::default(),
            mutex: Mutex::new(None),
        })
    }

    fn done(&self, res: T) {
        *self.mutex.lock().unwrap_or_else(PoisonError::into_inner) = Some(res);
        self.condvar.notify_one();
    }

    fn wait_and_take(&self) -> T {
        let locked = self.mutex.lock();
        let mut locked = locked.unwrap_or_else(PoisonError::into_inner);

        while locked.is_none() {
            let waited = self.condvar.wait(locked);
            locked = waited.unwrap_or_else(PoisonError::into_inner);
        }

        locked.take().unwrap()
    }
}

pub enum BufferOperator {
    WriterTask(BufferWriterTaskOperator),
    Fetch(FetchOperator),
    ReadBuffer(ReadBufferOperator),
    ReaderTask(ReaderTaskOperator),
}

impl BufferOperator {
    fn span(&self) -> &Span {
        match self {
            BufferOperator::WriterTask(op) => &op.span,
            BufferOperator::Fetch(op) => &op.span,
            BufferOperator::ReadBuffer(op) => &op.span,
            BufferOperator::ReaderTask(op) => &op.span,
        }
    }
}

struct QueryOperator {
    op: BufferOperator,
    payload: Arc<TrackingPayload>,
}

/// Run a background task of a query.
///
/// Its memory is charged to the query, but it neither waits nor fails at a memory limit: it would
/// block a worker that all queries share, and the memory it holds is only freed when it goes on.
/// The query hits the limit on its own threads.
fn spawn_task<F>(task: F)
where F: Future<Output = ()> + Send + 'static {
    spawn(UnlimitedFuture::create(task));
}

/// Return a panic as an error. The query would wait forever for the result of a task that is gone,
/// or take the end of its channel for the end of the file.
async fn catch_panic<T>(task: impl Future<Output = Result<T>>) -> Result<T> {
    match CatchUnwindFuture::create(task).await {
        Ok(result) => result,
        Err(cause) => Err(cause.with_context("spill task panicked")),
    }
}

pub struct Background;

impl Background {
    pub fn create() -> Background {
        Background
    }

    pub async fn recv(&mut self, op: BufferOperator) {
        match op {
            BufferOperator::WriterTask(op) => {
                spawn_task(
                    async_backtrace::location!(String::from("writer_task"))
                        .frame(async move { writer_task_loop(op).await }),
                );
            }
            BufferOperator::ReadBuffer(op) => {
                spawn_task(
                    async_backtrace::location!(String::from("read_buffer")).frame(async move {
                        if !op.sender.is_closed() {
                            let reads = op.paths.iter().map(|path| read_object(&op.op, path));
                            let result = catch_panic(try_join_all(reads))
                                .await
                                .map(|objects| objects.into_iter().collect());
                            let _ = op.sender.send(result).await;
                        }
                    }),
                );
            }
            BufferOperator::Fetch(op) => {
                spawn_task(
                    async_backtrace::location!(String::from("fetch_task")).frame(async move {
                        let res = catch_panic(read_ranges(
                            &op.fetch_ranges,
                            &op.settings,
                            &op.location,
                            &op.op,
                        ))
                        .await;
                        op.response.done(res);
                    }),
                );
            }
            BufferOperator::ReaderTask(op) => {
                spawn_task(
                    async_backtrace::location!(String::from("reader_task"))
                        .frame(async move { reader_task_loop(op).await }),
                );
            }
        }
    }
}

async fn writer_task_loop(op: BufferWriterTaskOperator) {
    let result = catch_panic(async { Ok(write_objects(&op).await) })
        .await
        .map_err(io::Error::other)
        .and_then(|result| result.map_err(io::Error::from));

    if result.is_err() {
        op.buffer_rx.close();
    }
    op.response.done(result);

    // The writer keeps the channel alive, so free the chunks left behind by an error here.
    while op.buffer_rx.try_recv().is_ok() {}
}

/// Write each chunk to an object of its own. Uploads run concurrently, limited by the upload slots
/// that the chunks hold.
async fn write_objects(op: &BufferWriterTaskOperator) -> opendal::Result<usize> {
    let mut size = 0;
    let mut objects = 0;
    let mut finished = false;
    let mut uploads = FuturesUnordered::new();

    while !finished || !uploads.is_empty() {
        tokio::select! {
            Some(uploaded) = uploads.next() => uploaded?,
            chunk = op.buffer_rx.recv(), if !finished => match chunk {
                Ok(chunk) => {
                    size += chunk.data.len();
                    let path = spill_object_path(&op.path, objects);
                    objects += 1;
                    uploads.push(async move {
                        let result = op.op.write(&path, chunk.data.clone()).await;
                        // Keep the slot until the upload ends.
                        drop(chunk);
                        result.map(|_| ())
                    });
                }
                Err(_) => finished = true,
            },
        }
    }

    Ok(size)
}

/// Read an object into one buffer.
///
/// The buffers of the HTTP response are allocated by the task of the connection, which belongs to
/// no query, and they can be larger than the data in them. So they are not kept.
async fn read_object(op: &Operator, path: &str) -> Result<Bytes> {
    let mut data = Vec::with_capacity(CHUNK_SIZE);
    op.reader(path).await?.read_into(&mut data, ..).await?;
    data.shrink_to_fit();
    Ok(data.into())
}

/// Read ranges of a spill file from the objects that store them.
async fn read_ranges(
    ranges: &[Range<u64>],
    settings: &ReadSettings,
    location: &str,
    op: &Operator,
) -> Result<Vec<Bytes>> {
    let mut objects = BTreeMap::<usize, Vec<Range<u64>>>::new();
    for range in ranges {
        for (index, part) in split_range(range) {
            objects.entry(index).or_default().push(part);
        }
    }

    let reads = objects.into_iter().map(|(index, parts)| async move {
        let path = spill_object_path(location, index);
        let (parts, _) = get_ranges(&parts, settings, &path, op).await?;
        Result::Ok((index, parts.into_iter()))
    });
    let mut objects = try_join_all(reads)
        .await?
        .into_iter()
        .collect::<BTreeMap<_, _>>();

    // The parts of an object are in the order of `ranges`.
    let mut next_part = |index| objects.get_mut(&index).and_then(Iterator::next).unwrap();
    Ok(ranges
        .iter()
        .map(|range| {
            let mut parts = split_range(range);
            match (parts.next(), parts.next()) {
                (None, _) => Bytes::new(),
                (Some((index, _)), None) => next_part(index),
                _ => {
                    let mut buf = BytesMut::with_capacity((range.end - range.start) as usize);
                    for (index, _) in split_range(range) {
                        buf.extend_from_slice(&next_part(index));
                    }
                    buf.freeze()
                }
            }
        })
        .collect())
}

/// Split a range of a spill file into the ranges of its objects.
fn split_range(range: &Range<u64>) -> impl Iterator<Item = (usize, Range<u64>)> + use<> {
    const OBJECT_SIZE: u64 = CHUNK_SIZE as u64;

    let Range { start, end } = *range;
    (start / OBJECT_SIZE..end.div_ceil(OBJECT_SIZE)).map(move |index| {
        let offset = index * OBJECT_SIZE;
        let part = start.max(offset) - offset..end.min(offset + OBJECT_SIZE) - offset;
        (index as usize, part)
    })
}

async fn reader_task_loop(op: ReaderTaskOperator) {
    for row_group_meta in op.row_groups {
        let result = async {
            let rg_core = RowGroupCore::new(row_group_meta.clone(), None);
            let ranges = rg_core.fetch_ranges(&ProjectionMask::all());
            let chunks =
                catch_panic(read_ranges(&ranges, &op.settings, &op.location, &op.op)).await?;
            let read_bytes = chunks.iter().map(|c| c.len()).sum::<usize>();
            Ok(FetchedRowGroup {
                metadata: row_group_meta,
                chunks,
                read_bytes,
            })
        };

        if op.sender.send(result.await).await.is_err() {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use arrow_schema::DataType as ArrowDataType;
    use databend_common_base::runtime::MemStat;
    use databend_common_base::runtime::spawn;
    use databend_common_expression::Column;
    use databend_common_expression::DataField;
    use databend_common_expression::DataSchema;
    use databend_common_expression::FromData;
    use databend_common_expression::block_debug::pretty_format_blocks;
    use databend_common_expression::types::BinaryType;
    use databend_common_expression::types::BooleanType;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::DecimalSize;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::VariantType;
    use opendal::Operator;
    use opendal::layers::HttpClientLayer;
    use opendal::raw::HttpBody;
    use opendal::raw::HttpClient;
    use opendal::raw::HttpFetch;

    use super::*;

    fn create_test_operator() -> std::io::Result<Operator> {
        let builder = opendal::services::Fs::default().root("/tmp");
        Ok(Operator::new(builder)?.finish())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_buffer_writer_basic_write() {
        let pool = SpillsBufferPool::create(1, 4 * CHUNK_SIZE).unwrap();
        let operator = create_test_operator().unwrap();

        let mut buffer_writer = pool.buffer_writer(operator, "test_file".to_string());

        let data = b"Hello, World!";
        let written = buffer_writer.write(data).unwrap();
        assert_eq!(written, data.len());

        buffer_writer.flush().unwrap();
        let size = buffer_writer.close().unwrap();
        assert!(size > 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_buffer_writer_large_write() {
        let pool = SpillsBufferPool::create(2, 4 * CHUNK_SIZE).unwrap();
        let operator = create_test_operator().unwrap();

        let mut buffer_writer = pool.buffer_writer(operator, "large_file".to_string());

        let large_data = vec![0u8; 8 * 1024 * 1024];
        let written = buffer_writer.write(&large_data).unwrap();
        assert_eq!(written, large_data.len());

        buffer_writer.flush().unwrap();
        let size = buffer_writer.close().unwrap();
        assert_eq!(size, large_data.len());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_buffer_writer_multiple_writes() {
        let pool = SpillsBufferPool::create(1, 4 * CHUNK_SIZE).unwrap();
        let operator = create_test_operator().unwrap();

        let mut buffer_writer = pool.buffer_writer(operator, "multi_write_file".to_string());

        let mut total_written = 0;
        for i in 0..100 {
            let data = format!("Line {}: Hello World!\n", i);
            let written = buffer_writer.write(data.as_bytes()).unwrap();
            total_written += written;
        }

        buffer_writer.flush().unwrap();
        let size = buffer_writer.close().unwrap();
        assert_eq!(size, total_written);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_spill_file_is_split_into_objects() {
        let pool = SpillsBufferPool::create(2, 4 * CHUNK_SIZE).unwrap();
        let operator = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();

        let data = (0..4 * CHUNK_SIZE + 10)
            .map(|i| (i / 1000) as u8)
            .collect::<Vec<_>>();
        let path = "split_file";
        let mut writer = pool.buffer_writer(operator.clone(), path.to_string());
        writer.write_all(&data).unwrap();
        assert_eq!(writer.close().unwrap(), data.len());

        let objects = spill_object_paths(path, data.len()).collect::<Vec<_>>();
        assert_eq!(objects, [
            "split_file",
            "split_file.1",
            "split_file.2",
            "split_file.3",
            "split_file.4"
        ]);
        let buffer = pool.read_buffer(operator.clone(), objects).recv().await;
        assert!(buffer.unwrap().unwrap().to_bytes() == data);

        // Ranges within an object, across objects, at their boundaries, and out of order.
        let chunk = CHUNK_SIZE as u64;
        let ranges = [
            chunk - 5..chunk + 5,
            0..10,
            10..chunk,
            chunk..2 * chunk,
            2 * chunk - 1..4 * chunk + 10,
            7..7,
        ];
        let parts = read_ranges(&ranges, &ReadSettings::default(), path, &operator)
            .await
            .unwrap();
        for (range, part) in ranges.iter().zip(parts) {
            assert!(part == data[range.start as usize..range.end as usize]);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_write_error_wakes_up_writer() {
        let pool = SpillsBufferPool::create(1, 4 * CHUNK_SIZE).unwrap();
        // An HTTP storage does not support writes.
        let builder = opendal::services::Http::default().endpoint("http://127.0.0.1:1");
        let operator = Operator::new(builder).unwrap().finish();

        let mut writer = pool.buffer_writer(operator, "failed_file".to_string());
        assert!(writer.write_all(&vec![0; 8 * CHUNK_SIZE]).is_err());
        drop(writer);

        // The failed file has given all upload slots back.
        let operator = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        let mut writer = pool.buffer_writer(operator, "next_file".to_string());
        writer.write_all(&vec![0; 8 * CHUNK_SIZE]).unwrap();
        assert_eq!(writer.close().unwrap(), 8 * CHUNK_SIZE);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_background_memory_is_charged_to_query() {
        const SIZE: usize = 8 * CHUNK_SIZE;

        async fn wait_for(mem_stat: &MemStat, expected: i64) {
            // A worker records the last allocations of a task after it has sent the result.
            for _ in 0..1000 {
                if (mem_stat.get_memory_usage() as i64 - expected).abs() < 64 * 1024 {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("{} != {expected}", mem_stat.get_memory_usage());
        }

        let pool = SpillsBufferPool::create(2, 4 * CHUNK_SIZE).unwrap();
        let operator = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        let mut writer = pool.buffer_writer(operator.clone(), "charged".to_string());
        writer.write_all(&vec![1; SIZE]).unwrap();
        writer.close().unwrap();

        // The query is over its memory limit, which must not stop the background task.
        let mem_stat = MemStat::create("charged_query".to_string());
        let limit = 256 * 1024 * 1024;
        mem_stat.set_limit(limit, false);
        let _ = mem_stat.record_memory::<false>(2 * limit, 0);

        let receiver = {
            let mut payload = ThreadTracker::new_tracking_payload();
            payload.mem_stat = Some(mem_stat.clone());
            let _guard = ThreadTracker::tracking(payload);
            let objects = spill_object_paths("charged", SIZE).collect();
            pool.read_buffer(operator, objects)
        };
        let buffer = receiver.recv().await.unwrap().unwrap();
        wait_for(&mem_stat, 2 * limit + SIZE as i64).await;
        drop(buffer);
        wait_for(&mem_stat, 2 * limit).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_background_panic_is_returned() {
        struct PanicClient;

        impl HttpFetch for PanicClient {
            async fn fetch(
                &self,
                _: http::Request<Buffer>,
            ) -> opendal::Result<http::Response<HttpBody>> {
                panic!("http client panic")
            }
        }

        let pool = SpillsBufferPool::create(1, CHUNK_SIZE).unwrap();
        let builder = opendal::services::S3::default()
            .bucket("bucket")
            .region("region")
            .access_key_id("id")
            .secret_access_key("key")
            .disable_config_load();
        let operator = Operator::new(builder)
            .unwrap()
            .layer(HttpClientLayer::new(HttpClient::with(PanicClient)))
            .finish();

        let mut writer = pool.buffer_writer(operator.clone(), "panic".to_string());
        let written = writer.write_all(&vec![0; 2 * CHUNK_SIZE]);
        assert!(written.and_then(|_| writer.close().map(|_| ())).is_err());
        // The only slot comes back.
        drop(pool.upload_slots.acquire());

        let paths = vec!["panic".to_string()];
        let read = pool.read_buffer(operator.clone(), paths).recv().await;
        assert!(read.unwrap().is_err());

        let ranges = vec![0..10, 10..20];
        let settings = ReadSettings::default();
        let fetched = pool.fetch_ranges(operator, "panic".to_string(), ranges, settings);
        assert!(fetched.is_err());
    }

    #[test]
    fn test_upload_memory_grows_with_cpus() {
        const MIB: usize = 1024 * 1024;
        assert_eq!(upload_memory(1), 200 * MIB);
        assert_eq!(upload_memory(8), 200 * MIB);
        assert_eq!(upload_memory(16), 400 * MIB);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_writers_share_upload_slots() {
        let pool = SpillsBufferPool::create(2, CHUNK_SIZE).unwrap();
        let operator = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();

        // All files stay open with a partial chunk, and one slot is enough for all of them.
        let mut writers = (0..8)
            .map(|i| pool.buffer_writer(operator.clone(), format!("shared_{i}")))
            .collect::<Vec<_>>();
        let part = vec![1; CHUNK_SIZE / 2 + 1];
        for _ in 0..4 {
            for writer in &mut writers {
                writer.write_all(&part).unwrap();
                assert!(pool.upload_slots.free_rx.len() <= 1);
            }
        }
        for writer in writers {
            assert_eq!(writer.close().unwrap(), 4 * part.len());
        }
        assert_eq!(pool.upload_slots.free_rx.len(), 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_flush_keeps_partial_chunk_buffered() {
        let pool = SpillsBufferPool::create(1, 4 * CHUNK_SIZE).unwrap();
        let operator = create_test_operator().unwrap();

        let mut buffer_writer = pool.buffer_writer(operator, "flush_partial_test".to_string());
        buffer_writer.write_all(b"partial chunk").unwrap();

        buffer_writer.flush().unwrap();

        let current = buffer_writer.current_bytes.as_ref().unwrap();
        assert_eq!(current.len(), b"partial chunk".len());

        let size = buffer_writer.close().unwrap();
        assert_eq!(size, b"partial chunk".len());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_empty_write() {
        let pool = SpillsBufferPool::create(1, 4 * CHUNK_SIZE).unwrap();
        let operator = create_test_operator().unwrap();

        let mut buffer_writer = pool.buffer_writer(operator, "empty_test".to_string());

        let written = buffer_writer.write(b"").unwrap();
        assert_eq!(written, 0);

        buffer_writer.flush().unwrap();
        let size = buffer_writer.close().unwrap();
        assert_eq!(size, 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_close_without_writes() {
        let pool = SpillsBufferPool::create(1, 4 * CHUNK_SIZE).unwrap();
        let operator = create_test_operator().unwrap();

        let buffer_writer = pool.buffer_writer(operator, "no_write_test".to_string());
        let size = buffer_writer.close().unwrap();
        assert_eq!(size, 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_spill_rejects_blocks_without_columns() {
        let pool = SpillsBufferPool::create(1, 4 * CHUNK_SIZE).unwrap();
        let operator = create_test_operator().unwrap();

        // Rejected as the first block, before the parquet schema is inferred.
        let mut writer = pool
            .writer(
                operator.clone(),
                "zero_column_first_block".to_string(),
                SpillTarget::Local,
            )
            .unwrap();
        assert!(writer.write(DataBlock::new(vec![], 5)).is_err());
        writer.close().unwrap();

        // Rejected after the writer is initialized by a block with columns.
        let mut writer = pool
            .writer(
                operator,
                "zero_column_later_block".to_string(),
                SpillTarget::Local,
            )
            .unwrap();
        writer
            .write(DataBlock::new_from_columns(vec![Int32Type::from_data(
                vec![1, 2, 3],
            )]))
            .unwrap();
        assert!(writer.write(DataBlock::new(vec![], 5)).is_err());
        let (_, row_groups) = writer.close().unwrap();
        assert_eq!(
            row_groups
                .iter()
                .map(|rg| rg.num_rows())
                .collect::<Vec<_>>(),
            vec![3]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_spill_reads_byte_columns_with_writer_types() {
        let pool = SpillsBufferPool::create(1, 4 * CHUNK_SIZE).unwrap();
        let operator = create_test_operator().unwrap();
        let path = "spill_byte_column_types".to_string();

        let variants = || {
            ["[1,\"a\"]", "{\"k\":null}"]
                .iter()
                .map(|json| {
                    jsonb::parse_value(json.as_bytes())
                        .unwrap()
                        .to_vec()
                        .unwrap()
                })
                .collect::<Vec<_>>()
        };
        // The last column has the shape of an arg_max state: (has_value, key, value).
        let block = DataBlock::new_from_columns(vec![
            StringType::from_data(vec!["a", "bc"]),
            StringType::from_opt_data(vec![Some("d"), None]),
            BinaryType::from_data(vec![b"ef".as_slice(), b"".as_slice()]),
            VariantType::from_data(variants()),
            Column::Tuple(vec![
                BooleanType::from_data(vec![true, false]),
                Int64Type::from_data(vec![1, 2]),
                VariantType::from_data(variants()),
            ]),
            // Types whose hinted arrow type also differs from the parquet default.
            Column::random(
                &DataType::Decimal(DecimalSize::new(10, 2).unwrap()),
                2,
                None,
            ),
            Column::random(
                &DataType::Array(Box::new(DataType::Number(NumberDataType::Int32))),
                2,
                None,
            ),
            Column::random(
                &DataType::Nullable(Box::new(DataType::Tuple(vec![
                    DataType::String,
                    DataType::Variant,
                ]))),
                2,
                None,
            ),
        ]);
        // Callers name the fields on their own, unlike the writer, which takes
        // the names from the block.
        let data_schema = Arc::new(DataSchema::new(
            block
                .columns()
                .iter()
                .enumerate()
                .map(|(i, entry)| DataField::new(&format!("field_{i}"), entry.data_type()))
                .collect(),
        ));

        let mut writer = pool
            .writer(operator.clone(), path.clone(), SpillTarget::Local)
            .unwrap();
        writer.write(block.clone()).unwrap();
        let (_, row_groups) = writer.close().unwrap();

        let mut reader = pool
            .reader(
                operator,
                path,
                data_schema.clone(),
                row_groups,
                SpillTarget::Local,
                ReadSettings::default(),
            )
            .unwrap();
        let batch = reader.read_record_batch().unwrap().unwrap();

        // Binary/Utf8 would be decoded with i32 offsets and overflow at 2 GiB.
        let types = batch
            .schema()
            .fields()
            .iter()
            .map(|field| field.data_type().clone())
            .collect::<Vec<_>>();
        assert_eq!(&types[..4], &[
            ArrowDataType::Utf8View,
            ArrowDataType::Utf8View,
            ArrowDataType::LargeBinary,
            ArrowDataType::LargeBinary,
        ]);
        let ArrowDataType::Struct(state_fields) = &types[4] else {
            panic!("expected a struct column, got {:?}", types[4]);
        };
        assert_eq!(state_fields[2].data_type(), &ArrowDataType::LargeBinary);

        let restored = DataBlock::from_record_batch_keep_null_const(&data_schema, &batch).unwrap();
        assert_eq!(
            pretty_format_blocks(&[restored]).unwrap(),
            pretty_format_blocks(&[block]).unwrap()
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "decodes a byte column of more than 2 GiB in memory"]
    async fn test_spill_reads_byte_column_over_2gib() {
        // A leaf of one row group with more than i32::MAX bytes. The row count stays
        // far below the writer's row group limit, so it is not split. Values stay
        // small because the writer checks the page size only every 1024 values.
        const ROWS: usize = 33_000;
        const VALUE_BYTES: usize = 64 << 10;
        assert!(ROWS * VALUE_BYTES > i32::MAX as usize);

        let pool = SpillsBufferPool::create(1, 4 * CHUNK_SIZE).unwrap();
        let operator = create_test_operator().unwrap();
        let path = "spill_byte_column_over_2gib".to_string();

        let value = vec![0u8; VALUE_BYTES];
        let block = DataBlock::new_from_columns(vec![Column::Tuple(vec![
            Int64Type::from_data((0..ROWS as i64).collect::<Vec<_>>()),
            BinaryType::from_data(vec![value.as_slice(); ROWS]),
        ])]);
        let data_schema = Arc::new(block.infer_schema());

        let mut writer = pool
            .writer(operator.clone(), path.clone(), SpillTarget::Local)
            .unwrap();
        writer.write(block).unwrap();
        let (_, row_groups) = writer.close().unwrap();
        assert_eq!(row_groups.len(), 1);

        let reader = |row_groups: Vec<RowGroupMetaData>| {
            pool.reader(
                operator.clone(),
                path.clone(),
                data_schema.clone(),
                row_groups,
                SpillTarget::Local,
                ReadSettings::default(),
            )
            .unwrap()
        };

        // Without the writer's types, the bytes are decoded with i32 offsets.
        let mut unhinted = reader(row_groups.clone());
        unhinted.field_levels = parquet_to_arrow_field_levels(
            row_groups[0].schema_descr(),
            ProjectionMask::all(),
            None,
        )
        .unwrap();
        let err = unhinted.read().unwrap_err();
        assert!(
            err.message().contains("index overflow decoding byte array"),
            "{err}"
        );

        let restored = reader(row_groups).read().unwrap().unwrap();
        assert_eq!(restored.num_rows(), ROWS);
        let Column::Tuple(fields) = restored.columns()[0].to_column() else {
            panic!("expected a tuple column");
        };
        let values = fields[1].as_binary().unwrap();
        assert_eq!(values.total_bytes_len(), ROWS * VALUE_BYTES);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_concurrent_writers() {
        let pool = SpillsBufferPool::create(4, 4 * CHUNK_SIZE).unwrap();
        let operator = create_test_operator().unwrap();

        let write_count = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();

        for i in 0..4 {
            let pool_clone = pool.clone();
            let operator_clone = operator.clone();
            let write_count_clone = write_count.clone();

            let handle = spawn(async move {
                let mut buffer_writer =
                    pool_clone.buffer_writer(operator_clone, format!("concurrent_{i}"));

                let data = vec![i as u8; CHUNK_SIZE];

                for _ in 0..2 {
                    buffer_writer.write_all(&data).unwrap();
                    write_count_clone.fetch_add(1, Ordering::Relaxed);
                }

                buffer_writer.write_all(b"done").unwrap();
                write_count_clone.fetch_add(1, Ordering::Relaxed);

                buffer_writer.flush().unwrap();
                buffer_writer.close().unwrap()
            });

            handles.push(handle);
        }

        for handle in handles {
            let _size = handle.await.unwrap();
        }

        assert_eq!(write_count.load(Ordering::Relaxed), 12);
    }
}
