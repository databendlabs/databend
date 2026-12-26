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

use std::io;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use arrow_array::RecordBatch;
use arrow_schema::Fields;
use arrow_schema::Schema;
use async_channel::TryRecvError;
use bytes::Bytes;
use bytes::BytesMut;
use databend_common_base::base::GlobalInstance;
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
use opendal::Buffer;
use opendal::Metadata;
use opendal::Operator;
use opendal::Writer;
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
const CHUNK_SIZE: usize = 4 * 1024 * 1024;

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
}

struct MemoryPool {
    available_buffers: async_channel::Receiver<BytesMut>,
    available_buffers_tx: async_channel::Sender<BytesMut>,
    allocated_chunks: AtomicUsize,
    max_chunks: usize,
    blocking_nanos: AtomicU64,
    blocking_count: AtomicU64,
}

impl MemoryPool {
    fn create(pool_bytes: usize) -> Arc<Self> {
        let (available_buffers_tx, available_buffers) = async_channel::unbounded();
        let max_chunks = (pool_bytes / CHUNK_SIZE).max(1);

        Arc::new(Self {
            available_buffers,
            available_buffers_tx,
            allocated_chunks: AtomicUsize::new(0),
            max_chunks,
            blocking_nanos: AtomicU64::new(0),
            blocking_count: AtomicU64::new(0),
        })
    }

    fn alloc_buffer(&self) -> io::Result<BytesMut> {
        if let Ok(buf) = self.available_buffers.try_recv() {
            return Ok(buf);
        }

        let allocated = self.allocated_chunks.fetch_add(1, Ordering::AcqRel);
        if allocated < self.max_chunks {
            return Ok(BytesMut::with_capacity(CHUNK_SIZE));
        }

        self.allocated_chunks.fetch_sub(1, Ordering::AcqRel);

        let start = Instant::now();
        let result = match self.available_buffers.recv_blocking() {
            Ok(buf) => Ok(buf),
            Err(_) => Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "memory pool is closed",
            )),
        };
        self.blocking_nanos
            .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
        self.blocking_count.fetch_add(1, Ordering::Relaxed);
        result
    }

    fn release_buffer(&self, buffer: BytesMut) {
        // Fails only after the pool is closed, when nobody needs the buffer.
        let _ = self.available_buffers_tx.try_send(buffer);
    }
}

impl Drop for MemoryPool {
    fn drop(&mut self) {
        let blocking_count = self.blocking_count.load(Ordering::Relaxed);
        if blocking_count > 0 {
            let blocking_nanos = self.blocking_nanos.load(Ordering::Relaxed);
            log::debug!(
                "spill writer memory pool alloc blocked {} times, total {:.2}ms",
                blocking_count,
                blocking_nanos as f64 / 1_000_000.0,
            );
        }
    }
}

impl SpillsBufferPool {
    pub fn init(config: &SpillConfig) -> Result<()> {
        GlobalInstance::set(SpillsBufferPool::create(config.buffer_pool_workers)?);
        Ok(())
    }

    pub fn instance() -> Arc<SpillsBufferPool> {
        GlobalInstance::get()
    }

    pub fn create(workers: usize) -> Result<Arc<SpillsBufferPool>> {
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
                        // The task spawned for `op` inherits the payload. A query at its memory
                        // limit must not end this loop, which serves all queries.
                        UnlimitedFuture::create(ThreadTracker::tracking_future_with_payload(
                            background.recv(op).in_span(span),
                            Some(payload),
                        ))
                        .await;
                    }
                }),
            );
        }

        Ok(Arc::new(SpillsBufferPool {
            _runtime: runtime,
            working_queue: working_tx,
        }))
    }

    /// Runs `op` in the background, charging its memory to the query of the current thread.
    pub(crate) fn operator(&self, op: BufferOperator) {
        let payload = Arc::new(TrackingPayload {
            // Reported as the scan and write bytes of the query, which do not include spills.
            io_stats: None,
            ..ThreadTracker::new_tracking_payload()
        });
        self.working_queue
            .try_send(QueryOperator { op, payload })
            .expect("Buffer pool working queue need unbounded.");
    }

    pub fn buffer_write(self: &Arc<Self>, writer: Writer, pool_bytes: usize) -> BufferWriter {
        let (buffer_tx, buffer_rx) = async_channel::unbounded::<Bytes>();
        let memory_pool = MemoryPool::create(pool_bytes);

        let (response_tx, response) = async_channel::bounded(1);

        self.operator(BufferOperator::WriterTask(BufferWriterTaskOperator {
            writer,
            buffer_rx,
            response: response_tx,
            memory_pool: memory_pool.clone(),
            span: Span::enter_with_local_parent("BufferWriterTask"),
        }));

        BufferWriter {
            buffer_tx,
            current_bytes: None,
            memory_pool,
            response,
        }
    }

    pub fn writer(
        self: &Arc<Self>,
        op: Operator,
        path: String,
        pool_bytes: usize,
        target: SpillTarget,
    ) -> Result<SpillsDataWriter> {
        let writer = self.buffer_writer(op, path, pool_bytes)?;
        Ok(SpillsDataWriter::create(writer, target))
    }

    pub(super) fn buffer_writer(
        self: &Arc<Self>,
        op: Operator,
        path: String,
        pool_bytes: usize,
    ) -> Result<BufferWriter> {
        let (response_tx, response) = async_channel::bounded(1);

        self.operator(BufferOperator::CreateWriter(CreateWriterOperator {
            span: Span::enter_with_local_parent("CreateWriterOperator"),
            op,
            path,
            response: response_tx,
        }));

        let writer = response.recv_blocking().map_err(|_| task_lost())??;
        Ok(self.buffer_write(writer, pool_bytes))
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

    pub(super) fn read_buffer(
        &self,
        op: Operator,
        path: String,
    ) -> async_channel::Receiver<Result<Buffer>> {
        let (sender, receiver) = async_channel::bounded(1);
        self.operator(BufferOperator::ReadBuffer(ReadBufferOperator {
            span: Span::enter_with_local_parent("ReadBuffer"),
            op,
            path,
            sender,
        }));
        receiver
    }
}

pub struct BufferWriter {
    current_bytes: Option<BytesMut>,
    memory_pool: Arc<MemoryPool>,
    buffer_tx: async_channel::Sender<Bytes>,
    response: async_channel::Receiver<io::Result<Metadata>>,
}

impl BufferWriter {
    pub fn close(mut self) -> io::Result<Metadata> {
        if let Some(b) = self.current_bytes.take() {
            if self.buffer_tx.try_send(b.freeze()).is_err() {
                return Err(io::ErrorKind::BrokenPipe.into());
            }
        }

        self.buffer_tx.close();
        self.response.recv_blocking().map_err(|_| task_lost())?
    }

    fn last_error(&mut self) -> io::Result<()> {
        // The task only responds before `close` when it failed.
        match self.response.try_recv() {
            Ok(result) => result.map(|_| ()),
            Err(TryRecvError::Empty) => Ok(()),
            Err(TryRecvError::Closed) => Err(task_lost()),
        }
    }
}

impl io::Write for BufferWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }

        self.last_error()?;

        let mut current_bytes = match self.current_bytes.take() {
            Some(bytes) => bytes,
            None => self.memory_pool.alloc_buffer()?,
        };

        let mut written = 0;
        let mut remaining = buf;
        while !remaining.is_empty() {
            let mut available_space = current_bytes.capacity() - current_bytes.len();

            if available_space == 0 {
                if self.buffer_tx.try_send(current_bytes.freeze()).is_err() {
                    return Err(io::ErrorKind::BrokenPipe.into());
                }

                current_bytes = self.memory_pool.alloc_buffer()?;
                available_space = current_bytes.capacity() - current_bytes.len();
            }

            let to_write = std::cmp::min(remaining.len(), available_space);
            current_bytes.extend_from_slice(&remaining[..to_write]);
            written += to_write;
            remaining = &remaining[to_write..];
        }

        if current_bytes.capacity() - current_bytes.len() == 0 {
            if self.buffer_tx.try_send(current_bytes.freeze()).is_err() {
                return Err(io::ErrorKind::BrokenPipe.into());
            }
        } else {
            self.current_bytes = Some(current_bytes);
        }

        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.last_error()
    }
}

impl Drop for BufferWriter {
    fn drop(&mut self) {
        if let Some(mut b) = self.current_bytes.take() {
            b.clear();
            self.memory_pool.release_buffer(b);
        }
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
                let bytes_written = writer.writer.bytes_written();
                writer.writer.into_inner()?.close()?;
                write_duration += start.elapsed();
                record_write_profile(target, write_duration, bytes_written);
                Ok((bytes_written, row_groups))
            }
        }
    }
}

pub struct SpillsDataReader {
    receiver: async_channel::Receiver<Result<FetchedRowGroup>>,
    remaining_row_groups: usize,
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

        let remaining_row_groups = row_groups.len();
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
            remaining_row_groups,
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
        if self.remaining_row_groups == 0 {
            return Ok(None);
        }

        let start = Instant::now();
        let fetched = self.receiver.recv_blocking().map_err(|_| task_lost())??;
        self.remaining_row_groups -= 1;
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

pub struct CreateWriterOperator {
    span: Span,
    op: Operator,
    path: String,
    response: async_channel::Sender<opendal::Result<Writer>>,
}

pub struct ReadBufferOperator {
    span: Span,
    op: Operator,
    path: String,
    sender: async_channel::Sender<Result<Buffer>>,
}

pub struct BufferWriterTaskOperator {
    span: Span,
    writer: Writer,
    buffer_rx: async_channel::Receiver<Bytes>,
    memory_pool: Arc<MemoryPool>,
    response: async_channel::Sender<io::Result<Metadata>>,
}

impl Drop for BufferWriterTaskOperator {
    fn drop(&mut self) {
        // Wakes a writer that waits for a buffer of a lost task.
        self.memory_pool.available_buffers_tx.close();
    }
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

/// A task that panicked drops its channels without a response.
fn task_lost() -> io::Error {
    io::Error::other("spill task exited without a response")
}

pub enum BufferOperator {
    WriterTask(BufferWriterTaskOperator),
    CreateWriter(CreateWriterOperator),
    ReadBuffer(ReadBufferOperator),
    ReaderTask(ReaderTaskOperator),
}

impl BufferOperator {
    fn span(&self) -> &Span {
        match self {
            BufferOperator::WriterTask(op) => &op.span,
            BufferOperator::CreateWriter(op) => &op.span,
            BufferOperator::ReadBuffer(op) => &op.span,
            BufferOperator::ReaderTask(op) => &op.span,
        }
    }
}

struct QueryOperator {
    op: BufferOperator,
    payload: Arc<TrackingPayload>,
}

/// Spawns a background task that neither waits nor fails at the memory limit of its query: that
/// would block a worker shared by all queries, and the task has to go on to free its memory. The
/// query hits the limit on its own threads.
fn spawn_task<F>(task: F)
where F: Future<Output = ()> + Send + 'static {
    spawn(UnlimitedFuture::create(task));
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
            BufferOperator::CreateWriter(op) => {
                spawn_task(
                    async_backtrace::location!(String::from("create_writer_task")).frame(
                        async move {
                            let writer = op.op.writer(&op.path).await;
                            let _ = op.response.try_send(writer);
                        },
                    ),
                );
            }
            BufferOperator::ReadBuffer(op) => {
                spawn_task(
                    async_backtrace::location!(String::from("read_buffer")).frame(async move {
                        if !op.sender.is_closed() {
                            let result = read_file(&op.op, &op.path).await;
                            let _ = op.sender.send(result).await;
                        }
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

async fn writer_task_loop(mut op: BufferWriterTaskOperator) {
    let mut has_error = false;
    while let Ok(buf) = op.buffer_rx.recv().await {
        if !buf.is_empty()
            && let Err(e) = op.writer.write(buf.clone()).await
        {
            has_error = true;
            op.buffer_rx.close();
            let _ = op.response.try_send(Err(io::Error::from(e)));
        }

        let mut release_buf = Some(buf);

        while let Some(buf) = release_buf.take() {
            let buf = match buf.try_into_mut() {
                Ok(mut b) if b.capacity() == CHUNK_SIZE => {
                    b.clear();
                    b
                }
                _ => {
                    log::warn!("Failed to recycle buffer, creating new one");
                    BytesMut::with_capacity(CHUNK_SIZE)
                }
            };

            op.memory_pool.release_buffer(buf);

            if has_error {
                release_buf = op.buffer_rx.try_recv().ok();
            }
        }

        if has_error {
            return;
        }
    }

    let result = op.writer.close().await.map_err(io::Error::from);
    let _ = op.response.try_send(result);
}

/// Reads a file into one buffer charged to the query. The chunks of the HTTP response are not kept:
/// the connection task allocates them charged to no query.
async fn read_file(op: &Operator, path: &str) -> Result<Buffer> {
    let mut data = Vec::with_capacity(CHUNK_SIZE);
    op.reader(path).await?.read_into(&mut data, ..).await?;
    data.shrink_to_fit();
    Ok(Buffer::from(data))
}

async fn reader_task_loop(op: ReaderTaskOperator) {
    for row_group_meta in op.row_groups {
        let result = async {
            let rg_core = RowGroupCore::new(row_group_meta.clone(), None);
            let ranges = rg_core.fetch_ranges(&ProjectionMask::all());
            let (chunks, _) = get_ranges(&ranges, &op.settings, &op.location, &op.op).await?;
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
    async fn test_buffer_writer_lazy_init() {
        let pool = SpillsBufferPool::create(2).unwrap();
        let operator = create_test_operator().unwrap();
        let writer = operator.writer("lazy_init_file").await.unwrap();

        let mut buffer_writer = pool.buffer_write(writer, 2 * CHUNK_SIZE);
        assert_eq!(
            buffer_writer
                .memory_pool
                .allocated_chunks
                .load(Ordering::Relaxed),
            0
        );

        buffer_writer.write_all(b"lazy init").unwrap();
        assert_eq!(
            buffer_writer
                .memory_pool
                .allocated_chunks
                .load(Ordering::Relaxed),
            1
        );

        buffer_writer.close().unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_buffer_writer_basic_write() {
        let pool = SpillsBufferPool::create(1).unwrap();
        let operator = create_test_operator().unwrap();
        let writer = operator.writer("test_file").await.unwrap();

        let mut buffer_writer = pool.buffer_write(writer, 2 * CHUNK_SIZE);

        let data = b"Hello, World!";
        let written = buffer_writer.write(data).unwrap();
        assert_eq!(written, data.len());

        buffer_writer.flush().unwrap();
        let metadata = buffer_writer.close().unwrap();
        assert!(metadata.content_length() > 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_buffer_writer_large_write() {
        let pool = SpillsBufferPool::create(2).unwrap();
        let operator = create_test_operator().unwrap();
        let writer = operator.writer("large_file").await.unwrap();

        let mut buffer_writer = pool.buffer_write(writer, 4 * CHUNK_SIZE);

        let large_data = vec![0u8; 8 * 1024 * 1024];
        let written = buffer_writer.write(&large_data).unwrap();
        assert_eq!(written, large_data.len());

        buffer_writer.flush().unwrap();
        let metadata = buffer_writer.close().unwrap();
        assert_eq!(metadata.content_length(), large_data.len() as u64);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_buffer_writer_multiple_writes() {
        let pool = SpillsBufferPool::create(1).unwrap();
        let operator = create_test_operator().unwrap();
        let writer = operator.writer("multi_write_file").await.unwrap();

        let mut buffer_writer = pool.buffer_write(writer, 2 * CHUNK_SIZE);

        let mut total_written = 0;
        for i in 0..100 {
            let data = format!("Line {}: Hello World!\n", i);
            let written = buffer_writer.write(data.as_bytes()).unwrap();
            total_written += written;
        }

        buffer_writer.flush().unwrap();
        let metadata = buffer_writer.close().unwrap();
        assert_eq!(metadata.content_length(), total_written as u64);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_buffer_pool_exhaustion_and_backpressure() {
        let pool = SpillsBufferPool::create(1).unwrap();
        let operator = create_test_operator().unwrap();
        let writer = operator.writer("backpressure_test").await.unwrap();

        let mut buffer_writer = pool.buffer_write(writer, CHUNK_SIZE);

        let data = vec![0u8; CHUNK_SIZE];
        let written = buffer_writer.write(&data).unwrap();
        assert_eq!(written, data.len());

        let written2 = buffer_writer.write(b"extra data").unwrap();
        assert_eq!(written2, 10);

        buffer_writer.flush().unwrap();
        let _metadata = buffer_writer.close().unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_flush_keeps_partial_chunk_buffered() {
        let pool = SpillsBufferPool::create(1).unwrap();
        let operator = create_test_operator().unwrap();
        let writer = operator.writer("flush_partial_test").await.unwrap();

        let mut buffer_writer = pool.buffer_write(writer, CHUNK_SIZE);
        buffer_writer.write_all(b"partial chunk").unwrap();

        buffer_writer.flush().unwrap();

        let current = buffer_writer.current_bytes.as_ref().unwrap();
        assert_eq!(current.len(), b"partial chunk".len());

        let metadata = buffer_writer.close().unwrap();
        assert_eq!(metadata.content_length(), b"partial chunk".len() as u64);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_empty_write() {
        let pool = SpillsBufferPool::create(1).unwrap();
        let operator = create_test_operator().unwrap();
        let writer = operator.writer("empty_test").await.unwrap();

        let mut buffer_writer = pool.buffer_write(writer, 2 * CHUNK_SIZE);

        let written = buffer_writer.write(b"").unwrap();
        assert_eq!(written, 0);

        buffer_writer.flush().unwrap();
        let metadata = buffer_writer.close().unwrap();
        assert_eq!(metadata.content_length(), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_close_without_writes() {
        let pool = SpillsBufferPool::create(1).unwrap();
        let operator = create_test_operator().unwrap();
        let writer = operator.writer("no_write_test").await.unwrap();

        let buffer_writer = pool.buffer_write(writer, 2 * CHUNK_SIZE);
        let metadata = buffer_writer.close().unwrap();
        assert_eq!(metadata.content_length(), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_memory_pool_minimum_one_chunk() {
        let pool = SpillsBufferPool::create(1).unwrap();
        let operator = create_test_operator().unwrap();
        let writer = operator.writer("minimum_chunk_test").await.unwrap();

        let mut buffer_writer = pool.buffer_write(writer, 1);
        assert_eq!(buffer_writer.memory_pool.max_chunks, 1);

        buffer_writer.write_all(b"minimum chunk").unwrap();
        let metadata = buffer_writer.close().unwrap();
        assert!(metadata.content_length() > 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_spill_rejects_blocks_without_columns() {
        let pool = SpillsBufferPool::create(1).unwrap();
        let operator = create_test_operator().unwrap();

        // Rejected as the first block, before the parquet schema is inferred.
        let mut writer = pool
            .writer(
                operator.clone(),
                "zero_column_first_block".to_string(),
                CHUNK_SIZE,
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
                CHUNK_SIZE,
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
        let pool = SpillsBufferPool::create(1).unwrap();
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
            .writer(
                operator.clone(),
                path.clone(),
                CHUNK_SIZE,
                SpillTarget::Local,
            )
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

        let pool = SpillsBufferPool::create(1).unwrap();
        let operator = create_test_operator().unwrap();
        let path = "spill_byte_column_over_2gib".to_string();

        let value = vec![0u8; VALUE_BYTES];
        let block = DataBlock::new_from_columns(vec![Column::Tuple(vec![
            Int64Type::from_data((0..ROWS as i64).collect::<Vec<_>>()),
            BinaryType::from_data(vec![value.as_slice(); ROWS]),
        ])]);
        let data_schema = Arc::new(block.infer_schema());

        let mut writer = pool
            .writer(
                operator.clone(),
                path.clone(),
                CHUNK_SIZE,
                SpillTarget::Local,
            )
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
    async fn test_read_back_is_charged_to_query() {
        async fn wait_for(mem_stat: &MemStat, expected: i64) {
            // A worker records the last allocations of a task after it sent the result.
            for _ in 0..1000 {
                if (mem_stat.get_memory_usage() as i64 - expected).abs() < 256 * 1024 {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("{} != {expected}", mem_stat.get_memory_usage());
        }

        let pool = SpillsBufferPool::create(2).unwrap();
        let operator = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        // Multiplied so that LZ4 finds nothing to compress.
        let values = (0..1i64 << 20).map(|i| i.wrapping_mul(0x9E3779B97F4A7C15u64 as i64));
        let block = DataBlock::new_from_columns(vec![Int64Type::from_data(values)]);
        let schema = Arc::new(block.infer_schema());
        let mut writer = pool
            .writer(
                operator.clone(),
                "charged".to_string(),
                4 * CHUNK_SIZE,
                SpillTarget::Remote,
            )
            .unwrap();
        writer.write(block).unwrap();
        let (_, row_groups) = writer.close().unwrap();
        assert_eq!(row_groups.len(), 1);
        let file_size = operator.stat("charged").await.unwrap().content_length() as i64;
        assert!(file_size > CHUNK_SIZE as i64);

        // The query is over its memory limit, which must not stop the background tasks.
        let limit = 256 * 1024 * 1024;
        let mem_stat = MemStat::create("charged_query".to_string());
        mem_stat.set_limit(limit, false);
        let _ = mem_stat.record_memory::<false>(2 * limit, 0);
        let as_query = || {
            let mut payload = ThreadTracker::new_tracking_payload();
            payload.mem_stat = Some(mem_stat.clone());
            ThreadTracker::tracking(payload)
        };

        let receiver = {
            let _guard = as_query();
            pool.read_buffer(operator.clone(), "charged".to_string())
        };
        let buffer = receiver.recv().await.unwrap().unwrap();
        assert_eq!(buffer.len() as i64, file_size);
        wait_for(&mem_stat, 2 * limit + file_size).await;
        drop(buffer);
        wait_for(&mem_stat, 2 * limit).await;

        let reader = {
            let _guard = as_query();
            pool.reader(
                operator,
                "charged".to_string(),
                schema,
                row_groups.clone(),
                SpillTarget::Remote,
                ReadSettings::default(),
            )
        };
        wait_for(&mem_stat, 2 * limit + row_groups[0].compressed_size()).await;
        drop(reader);
        wait_for(&mem_stat, 2 * limit).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_lost_task_is_an_error() {
        struct PanicClient;

        impl HttpFetch for PanicClient {
            async fn fetch(
                &self,
                _: http::Request<Buffer>,
            ) -> opendal::Result<http::Response<HttpBody>> {
                panic!("http client panic")
            }
        }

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
        let pool = SpillsBufferPool::create(1).unwrap();

        // The first writer waits for the response of `close`, the second one for a free buffer.
        for size in [CHUNK_SIZE / 2, 16 * CHUNK_SIZE] {
            let mut writer = pool
                .buffer_writer(operator.clone(), "lost".to_string(), CHUNK_SIZE)
                .unwrap();
            let written = writer.write_all(&vec![0; size]);
            assert!(written.and_then(|_| writer.close()).is_err());
        }

        let read = pool.read_buffer(operator.clone(), "lost".to_string());
        assert!(read.recv().await.is_err());

        // The only worker still serves other files.
        let block = DataBlock::new_from_columns(vec![Int64Type::from_data(vec![1, 2, 3])]);
        let schema = Arc::new(block.infer_schema());
        let memory = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        let mut writer = pool
            .writer(memory, "lost".to_string(), CHUNK_SIZE, SpillTarget::Remote)
            .unwrap();
        writer.write(block).unwrap();
        let (_, row_groups) = writer.close().unwrap();
        let mut reader = pool
            .reader(
                operator,
                "lost".to_string(),
                schema,
                row_groups,
                SpillTarget::Remote,
                ReadSettings::default(),
            )
            .unwrap();
        // Not `None`, which is the end of the file.
        assert!(reader.read().is_err());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_concurrent_writers() {
        let pool = SpillsBufferPool::create(4).unwrap();
        let operator = create_test_operator().unwrap();

        let write_count = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();

        for i in 0..4 {
            let pool_clone = pool.clone();
            let operator_clone = operator.clone();
            let write_count_clone = write_count.clone();

            let handle = spawn(async move {
                let writer = operator_clone
                    .writer(&format!("concurrent_{}", i))
                    .await
                    .unwrap();
                let mut buffer_writer = pool_clone.buffer_write(writer, CHUNK_SIZE);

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
            let _metadata = handle.await.unwrap();
        }

        assert_eq!(write_count.load(Ordering::Relaxed), 12);
    }
}
