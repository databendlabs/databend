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
use std::mem;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use arrow_array::RecordBatch;
use arrow_schema::Fields;
use arrow_schema::Schema;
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
use databend_storages_common_blocks::trusted_utf8_schema;
use fastrace::Span;
use fastrace::future::FutureExt;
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
use super::upload::SpillFile;
use super::upload::Upload;
use super::upload::UploadMemory;

/// Size of the buffers a file is encoded into, whose last one is partly unused.
const CHUNK_SIZE: usize = 1024 * 1024;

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
    upload_memory: Arc<UploadMemory>,
}

/// Memory for the uploads of all queries: enough to keep the network busy.
fn upload_memory_limit(num_cpus: usize) -> usize {
    (200 << 20).max(num_cpus * (50 << 20))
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
            upload_memory: UploadMemory::create(upload_memory_limit(num_cpus::get())),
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

    pub fn writer(
        self: &Arc<Self>,
        op: Operator,
        path: String,
        target: SpillTarget,
    ) -> SpillsDataWriter {
        SpillsDataWriter::create(self.buffer_writer(op, path), target)
    }

    pub(super) fn buffer_writer(self: &Arc<Self>, op: Operator, path: String) -> BufferWriter {
        BufferWriter {
            pool: self.clone(),
            op,
            path,
            chunks: vec![],
            current: BytesMut::new(),
        }
    }

    pub fn reader(
        self: &Arc<Self>,
        op: Operator,
        data_schema: DataSchemaRef,
        row_groups: Vec<SpilledRowGroup>,
        target: SpillTarget,
        settings: ReadSettings,
    ) -> Result<SpillsDataReader> {
        SpillsDataReader::create(op, data_schema, row_groups, self.clone(), target, settings)
    }

    pub(super) fn read_buffer(
        &self,
        op: Operator,
        file: SpillFile,
    ) -> async_channel::Receiver<Result<Buffer>> {
        let (sender, receiver) = async_channel::bounded(1);
        self.operator(BufferOperator::ReadBuffer(ReadBufferOperator {
            span: Span::enter_with_local_parent("ReadBuffer"),
            op,
            file,
            sender,
        }));
        receiver
    }
}

/// Holds a file in memory until it is complete, and then hands it to the background.
pub struct BufferWriter {
    pool: Arc<SpillsBufferPool>,
    op: Operator,
    path: String,
    chunks: Vec<Bytes>,
    current: BytesMut,
}

impl BufferWriter {
    /// Starts the upload without waiting for it. Blocks only while the uploads of all queries
    /// hold too much memory.
    pub(super) fn finish(mut self) -> SpillFile {
        if !self.current.is_empty() {
            self.chunks.push(self.current.freeze());
        }
        Upload::create(
            self.op,
            self.path,
            self.chunks.into(),
            &self.pool.upload_memory,
            |upload| {
                self.pool.operator(BufferOperator::Upload(UploadOperator {
                    span: Span::enter_with_local_parent("SpillUpload"),
                    upload,
                }))
            },
        )
    }
}

impl io::Write for BufferWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut remaining = buf;
        while !remaining.is_empty() {
            if self.current.capacity() == 0 {
                self.current.reserve(CHUNK_SIZE);
            }
            let space = self.current.capacity() - self.current.len();
            let (now, later) = remaining.split_at(space.min(remaining.len()));
            self.current.extend_from_slice(now);
            if now.len() == space {
                self.chunks.push(mem::take(&mut self.current).freeze());
            }
            remaining = later;
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A row group and the file that holds it.
#[derive(Clone, Debug)]
pub struct SpilledRowGroup {
    pub file: SpillFile,
    pub metadata: RowGroupMetaData,
}

impl SpilledRowGroup {
    pub fn num_rows(&self) -> usize {
        self.metadata.num_rows() as usize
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
                *write_duration += start.elapsed();
                Ok(writer.writer.flushed_row_groups().len())
            }
        }
    }

    /// Finishes the file and uploads it in the background. Returns its size and row groups. No
    /// file is created if nothing was written.
    pub fn close(self) -> Result<(usize, Vec<SpilledRowGroup>)> {
        match self {
            SpillsDataWriter::Uninitialize { .. } => Ok((0, vec![])),
            SpillsDataWriter::Initialized {
                mut writer,
                target,
                mut write_duration,
            } => {
                let start = Instant::now();
                writer.writer.flush()?;
                let row_groups = writer.writer.flushed_row_groups().to_vec();
                let bytes_written = writer.writer.bytes_written();
                let file = writer.writer.into_inner()?.finish();
                write_duration += start.elapsed();
                record_write_profile(target, write_duration, bytes_written);
                let row_groups = row_groups
                    .into_iter()
                    .map(|metadata| SpilledRowGroup {
                        file: file.clone(),
                        metadata,
                    })
                    .collect();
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
        operator: Operator,
        data_schema: DataSchemaRef,
        row_groups: Vec<SpilledRowGroup>,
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
        let schema_descr = row_groups[0].metadata.schema_descr();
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

pub struct ReadBufferOperator {
    span: Span,
    op: Operator,
    file: SpillFile,
    sender: async_channel::Sender<Result<Buffer>>,
}

pub struct UploadOperator {
    span: Span,
    upload: Upload,
}

pub struct FetchedRowGroup {
    pub metadata: RowGroupMetaData,
    pub chunks: Vec<Bytes>,
    pub read_bytes: usize,
}

pub struct ReaderTaskOperator {
    span: Span,
    op: Operator,
    row_groups: Vec<SpilledRowGroup>,
    settings: ReadSettings,
    sender: async_channel::Sender<Result<FetchedRowGroup>>,
}

/// A task that panicked drops its channels without a response.
pub(super) fn task_lost() -> ErrorCode {
    ErrorCode::Internal("The spill task exited without a response")
}

pub enum BufferOperator {
    Upload(UploadOperator),
    ReadBuffer(ReadBufferOperator),
    ReaderTask(ReaderTaskOperator),
}

impl BufferOperator {
    fn span(&self) -> &Span {
        match self {
            BufferOperator::Upload(op) => &op.span,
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
            BufferOperator::Upload(op) => {
                spawn_task(
                    async_backtrace::location!(String::from("spill_upload")).frame(op.upload.run()),
                );
            }
            BufferOperator::ReadBuffer(op) => {
                spawn_task(
                    async_backtrace::location!(String::from("read_buffer")).frame(async move {
                        if !op.sender.is_closed() {
                            let result = op.file.read(&op.op).await;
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

async fn reader_task_loop(op: ReaderTaskOperator) {
    for row_group in op.row_groups {
        let result = async {
            let SpilledRowGroup { file, metadata } = row_group;
            let rg_core = RowGroupCore::new(metadata.clone(), None);
            let ranges = rg_core.fetch_ranges(&ProjectionMask::all());
            let chunks = file.read_ranges(&op.op, &ranges, &op.settings).await?;
            let read_bytes = chunks.iter().map(|c| c.len()).sum::<usize>();
            Ok(FetchedRowGroup {
                metadata,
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
    use std::sync::Arc;

    use arrow_schema::DataType as ArrowDataType;
    use databend_common_base::runtime::MemStat;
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
    async fn test_spill_rejects_blocks_without_columns() {
        let pool = SpillsBufferPool::create(1).unwrap();
        let operator = create_test_operator().unwrap();

        // Rejected as the first block, before the parquet schema is inferred.
        let mut writer = pool.writer(
            operator.clone(),
            "zero_column_first_block".to_string(),
            SpillTarget::Local,
        );
        assert!(writer.write(DataBlock::new(vec![], 5)).is_err());
        writer.close().unwrap();

        // Rejected after the writer is initialized by a block with columns.
        let mut writer = pool.writer(
            operator,
            "zero_column_later_block".to_string(),
            SpillTarget::Local,
        );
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

        let mut writer = pool.writer(operator.clone(), path.clone(), SpillTarget::Local);
        writer.write(block.clone()).unwrap();
        let (_, row_groups) = writer.close().unwrap();

        let mut reader = pool
            .reader(
                operator,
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

        let mut writer = pool.writer(operator.clone(), path.clone(), SpillTarget::Local);
        writer.write(block).unwrap();
        let (_, row_groups) = writer.close().unwrap();
        assert_eq!(row_groups.len(), 1);

        let reader = |row_groups: Vec<SpilledRowGroup>| {
            pool.reader(
                operator.clone(),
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
            row_groups[0].metadata.schema_descr(),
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
        let mut writer = pool.writer(operator.clone(), "charged".to_string(), SpillTarget::Remote);
        writer.write(block).unwrap();
        let (_, row_groups) = writer.close().unwrap();
        assert_eq!(row_groups.len(), 1);
        let file = row_groups[0].file.clone();
        let file_size = file.read(&operator).await.unwrap().len() as i64;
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
            pool.read_buffer(operator.clone(), file)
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
                schema,
                row_groups.clone(),
                SpillTarget::Remote,
                ReadSettings::default(),
            )
        };
        wait_for(
            &mem_stat,
            2 * limit + row_groups[0].metadata.compressed_size(),
        )
        .await;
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

        let block = DataBlock::new_from_columns(vec![Int64Type::from_data(vec![1, 2, 3])]);
        let schema = Arc::new(block.infer_schema());
        let write = |operator| {
            let mut writer = pool.writer(operator, "lost".to_string(), SpillTarget::Remote);
            writer.write(block.clone()).unwrap();
            writer.close().unwrap().1
        };
        let read = |row_groups| {
            pool.reader(
                operator.clone(),
                schema.clone(),
                row_groups,
                SpillTarget::Remote,
                ReadSettings::default(),
            )
            .unwrap()
            .read()
        };

        // The upload is lost.
        let row_groups = write(operator.clone());
        let file = row_groups[0].file.clone();
        assert!(read(row_groups).is_err());
        let buffer = pool.read_buffer(operator.clone(), file);
        assert!(buffer.recv().await.unwrap().is_err());

        // The only worker still serves other files. Then the read is lost.
        let memory = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        let row_groups = write(memory.clone());
        let file = row_groups[0].file.clone();
        file.read(&memory).await.unwrap();
        // Not `None`, which is the end of the file.
        assert!(read(row_groups).is_err());
        let buffer = pool.read_buffer(operator.clone(), file);
        assert!(buffer.recv().await.is_err());
    }
}
