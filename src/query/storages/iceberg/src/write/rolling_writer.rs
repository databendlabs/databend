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

//! Cross-block LRU `RollingFileWriter` pool with Iceberg table-property compression (`ZSTD`
//! default) and target file size (`512 MiB` default), keeping open writers across incoming
//! `DataBlock`s so MPP writes produce large, compressed Parquet files instead of per-block
//! uncompressed small files.

use std::any::Any;
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use arrow_schema::Schema as ArrowSchema;
use async_trait::async_trait;
use databend_common_base::base::ProgressValues;
use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::core::check_interrupt;
use iceberg::spec::DataFile;
use iceberg::spec::DataFileFormat;
use iceberg::spec::PartitionKey;
use iceberg::spec::Struct as IcebergStruct;
use iceberg::spec::TableProperties;
use iceberg::writer::IcebergWriter;
use iceberg::writer::IcebergWriterBuilder;
use iceberg::writer::base_writer::data_file_writer::DataFileWriter;
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::location_generator::DefaultFileNameGenerator;
use iceberg::writer::file_writer::location_generator::DefaultLocationGenerator;
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use lru::LruCache;
use parquet::basic::BrotliLevel;
use parquet::basic::Compression;
use parquet::basic::GzipLevel;
use parquet::basic::ZstdLevel;
use parquet::file::properties::WriterProperties;
use tokio::sync::Mutex;

use super::parquet_file_writer::IcebergParquetWriterBuilder;
use super::partition_batch::PreparedPartitionBatch;
use super::partition_batch::prepare_partition_batches;
use crate::IcebergTable;
use crate::meta::v3::iceberg_schema_to_parquet_arrow_schema_with_lineage;

pub(crate) const PROPERTY_PARQUET_COMPRESSION_CODEC: &str = "write.parquet.compression-codec";
pub(crate) const PROPERTY_PARQUET_COMPRESSION_LEVEL: &str = "write.parquet.compression-level";
const DEFAULT_ZSTD_COMPRESSION_LEVEL: i32 = 3;

/// Bound concurrent open `ParquetWriter`s per processor lane so high-cardinality partitioned
/// writes evict and close LRU writers within a bounded memory budget while keeping active
/// partitions open across consecutive `DataBlock`s.
pub(crate) const MAX_CONCURRENT_PARTITION_WRITERS: usize = 8;

/// Metadata for iceberg data files that flows from `IcebergDataFileWriter` to `IcebergCommitSink`.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
pub(crate) struct IcebergDataFileMeta {
    pub data_files_json: Vec<String>,
}

#[typetag::serde(name = "iceberg_data_file_meta")]
impl BlockMetaInfo for IcebergDataFileMeta {
    fn equals(&self, info: &Box<dyn BlockMetaInfo>) -> bool {
        IcebergDataFileMeta::downcast_ref_from(info).is_some_and(|other| self == other)
    }

    fn clone_self(&self) -> Box<dyn BlockMetaInfo> {
        Box::new(self.clone())
    }
}

pub(crate) fn parse_target_file_size_bytes(props: &HashMap<String, String>) -> usize {
    props
        .get(TableProperties::PROPERTY_WRITE_TARGET_FILE_SIZE_BYTES)
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|&v| v > 0)
        .unwrap_or(TableProperties::PROPERTY_WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT)
}

pub(crate) fn build_parquet_writer_properties(
    props: &HashMap<String, String>,
) -> Result<WriterProperties> {
    let codec = props
        .get(PROPERTY_PARQUET_COMPRESSION_CODEC)
        .map(|s| s.trim().to_ascii_lowercase())
        .unwrap_or_else(|| "zstd".to_string());
    let explicit_level = props
        .get(PROPERTY_PARQUET_COMPRESSION_LEVEL)
        .map(|v| {
            v.trim().parse::<i32>().map_err(|err| {
                ErrorCode::BadArguments(format!(
                    "Invalid Iceberg property `{PROPERTY_PARQUET_COMPRESSION_LEVEL}`={v:?}: {err}"
                ))
            })
        })
        .transpose()?;

    let compression = match codec.as_str() {
        "zstd" => {
            let level = explicit_level.unwrap_or(DEFAULT_ZSTD_COMPRESSION_LEVEL);
            let zstd = ZstdLevel::try_new(level).map_err(|err| {
                ErrorCode::BadArguments(format!("Invalid ZSTD compression level {level}: {err}"))
            })?;
            Compression::ZSTD(zstd)
        }
        "snappy" => Compression::SNAPPY,
        "gzip" => {
            let level = u32::try_from(explicit_level.unwrap_or(6)).map_err(|_| {
                ErrorCode::BadArguments("GZIP compression level must be non-negative".to_string())
            })?;
            let gzip = GzipLevel::try_new(level).map_err(|err| {
                ErrorCode::BadArguments(format!("Invalid GZIP compression level {level}: {err}"))
            })?;
            Compression::GZIP(gzip)
        }
        "brotli" => {
            let level = u32::try_from(explicit_level.unwrap_or(1)).map_err(|_| {
                ErrorCode::BadArguments("Brotli compression level must be non-negative".to_string())
            })?;
            let brotli = BrotliLevel::try_new(level).map_err(|err| {
                ErrorCode::BadArguments(format!("Invalid Brotli compression level {level}: {err}"))
            })?;
            Compression::BROTLI(brotli)
        }
        "lz4" | "lz4_raw" => Compression::LZ4_RAW,
        "uncompressed" | "none" => Compression::UNCOMPRESSED,
        other => {
            return Err(ErrorCode::BadArguments(format!(
                "Unsupported Iceberg Parquet compression codec `{other}`"
            )));
        }
    };

    Ok(WriterProperties::builder()
        .set_compression(compression)
        .build())
}

type ActiveDataWriter =
    DataFileWriter<IcebergParquetWriterBuilder, DefaultLocationGenerator, DefaultFileNameGenerator>;

struct PartitionWriterPool {
    table: iceberg::table::Table,
    writer_props: WriterProperties,
    target_file_size: usize,
    preserve_row_id: bool,
    unpartitioned_writer: Option<ActiveDataWriter>,
    partition_writers: LruCache<IcebergStruct, ActiveDataWriter>,
    closed_files_json: Vec<String>,
}

async fn open_data_writer(
    table: iceberg::table::Table,
    writer_props: WriterProperties,
    target_file_size: usize,
    preserve_row_id: bool,
    partition_key: Option<PartitionKey>,
) -> Result<ActiveDataWriter> {
    let metadata = table.metadata().clone();
    let location_generator = DefaultLocationGenerator::new(metadata)
        .map_err(|e| ErrorCode::Internal(format!("Failed to create location generator: {e:?}")))?;
    let file_name_generator = DefaultFileNameGenerator::new(
        "data".to_string(),
        Some(uuid::Uuid::new_v4().to_string()),
        DataFileFormat::Parquet,
    );
    let parquet_writer_builder = IcebergParquetWriterBuilder::try_new_with_lineage(
        writer_props,
        table.metadata().current_schema().clone(),
        preserve_row_id,
    )?;
    let rolling_writer_builder = RollingFileWriterBuilder::new(
        parquet_writer_builder,
        target_file_size,
        table.file_io().clone(),
        location_generator,
        file_name_generator,
    );
    DataFileWriterBuilder::new(rolling_writer_builder)
        .build(partition_key)
        .await
        .map_err(|e| ErrorCode::Internal(format!("Failed to create data file writer: {e:?}")))
}

impl PartitionWriterPool {
    fn new(
        table: iceberg::table::Table,
        writer_props: WriterProperties,
        target_file_size: usize,
        preserve_row_id: bool,
    ) -> Self {
        Self {
            table,
            writer_props,
            target_file_size,
            preserve_row_id,
            unpartitioned_writer: None,
            partition_writers: LruCache::new(
                NonZeroUsize::new(MAX_CONCURRENT_PARTITION_WRITERS).expect("non-zero capacity"),
            ),
            closed_files_json: Vec::new(),
        }
    }

    fn record_closed_files(&mut self, files: Vec<DataFile>) -> Result<(usize, usize)> {
        let metadata = self.table.metadata();
        let partition_type = metadata.default_partition_type();
        let format_version = metadata.format_version();

        let mut rows = 0usize;
        let mut bytes = 0usize;
        for file in files {
            rows += file.record_count() as usize;
            bytes += file.file_size_in_bytes() as usize;
            let json =
                iceberg::spec::serialize_data_file_to_json(file, partition_type, format_version)
                    .map_err(|e| {
                        ErrorCode::Internal(format!("Failed to serialize data file: {e:?}"))
                    })?;
            self.closed_files_json.push(json);
        }
        Ok((rows, bytes))
    }

    async fn write_batches(
        &mut self,
        batches: Vec<PreparedPartitionBatch>,
    ) -> Result<(usize, usize)> {
        let mut closed_rows = 0usize;
        let mut closed_bytes = 0usize;

        for batch in batches {
            match batch.partition_key {
                None => {
                    if self.unpartitioned_writer.is_none() {
                        let writer = open_data_writer(
                            self.table.clone(),
                            self.writer_props.clone(),
                            self.target_file_size,
                            self.preserve_row_id,
                            None,
                        )
                        .await?;
                        self.unpartitioned_writer = Some(writer);
                    }
                    self.unpartitioned_writer
                        .as_mut()
                        .expect("initialized above")
                        .write(batch.record_batch)
                        .await
                        .map_err(|e| {
                            ErrorCode::Internal(format!("Failed to write record batch: {e:?}"))
                        })?;
                }
                Some(pk) => {
                    let key = pk.data().clone();
                    if let Some(writer) = self.partition_writers.get_mut(&key) {
                        writer.write(batch.record_batch).await.map_err(|e| {
                            ErrorCode::Internal(format!("Failed to write record batch: {e:?}"))
                        })?;
                        continue;
                    }

                    if self.partition_writers.len() >= MAX_CONCURRENT_PARTITION_WRITERS
                        && let Some((_, mut evicted)) = self.partition_writers.pop_lru()
                    {
                        let files = evicted.close().await.map_err(|e| {
                            ErrorCode::Internal(format!(
                                "Failed to close evicted partition writer: {e:?}"
                            ))
                        })?;
                        let (r, b) = self.record_closed_files(files)?;
                        closed_rows += r;
                        closed_bytes += b;
                    }

                    let mut writer = open_data_writer(
                        self.table.clone(),
                        self.writer_props.clone(),
                        self.target_file_size,
                        self.preserve_row_id,
                        Some(pk),
                    )
                    .await?;
                    writer.write(batch.record_batch).await.map_err(|e| {
                        ErrorCode::Internal(format!("Failed to write record batch: {e:?}"))
                    })?;
                    self.partition_writers.put(key, writer);
                }
            }
        }

        Ok((closed_rows, closed_bytes))
    }

    async fn finish(&mut self) -> Result<(usize, usize, Vec<String>)> {
        let mut rows = 0usize;
        let mut bytes = 0usize;

        if let Some(mut writer) = self.unpartitioned_writer.take() {
            let files = writer.close().await.map_err(|e| {
                ErrorCode::Internal(format!("Failed to close data file writer: {e:?}"))
            })?;
            let (r, b) = self.record_closed_files(files)?;
            rows += r;
            bytes += b;
        }

        while let Some((_, mut writer)) = self.partition_writers.pop_lru() {
            let files = writer.close().await.map_err(|e| {
                ErrorCode::Internal(format!("Failed to close partition writer: {e:?}"))
            })?;
            let (r, b) = self.record_closed_files(files)?;
            rows += r;
            bytes += b;
        }

        Ok((rows, bytes, std::mem::take(&mut self.closed_files_json)))
    }

    fn abort(&mut self) {
        self.unpartitioned_writer = None;
        self.partition_writers.clear();
        self.closed_files_json.clear();
    }
}

enum WriterState {
    ConsumeInput,
    PrepareSync(DataBlock),
    WriteAsync(Vec<PreparedPartitionBatch>),
    FlushFinishAsync,
    PushFinish(DataBlock),
    Finished,
}

/// Processor that prepares partitioned Arrow `RecordBatch`es synchronously on `QueryWorkerPool`
/// (`Event::Sync`) and streams them into a persistent cross-block `PartitionWriterPool` on
/// `GlobalQueryRuntime`, keeping `GlobalIORuntime` (`IO-worker`) free of synchronous CPU work.
pub(crate) struct IcebergDataFileWriter {
    ctx: Arc<dyn TableContext>,
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    iceberg_table: iceberg::table::Table,
    arrow_schema: Arc<ArrowSchema>,
    pool: Arc<Mutex<PartitionWriterPool>>,
    state: WriterState,
}

impl IcebergDataFileWriter {
    pub fn try_create_with_lineage(
        ctx: Arc<dyn TableContext>,
        table: &IcebergTable,
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        preserve_row_id: bool,
    ) -> Result<ProcessorPtr> {
        let iceberg_table = table.iceberg_table().clone();
        let props = iceberg_table.metadata().properties();
        let writer_props = build_parquet_writer_properties(props)?;
        let target_file_size = parse_target_file_size_bytes(props);
        let arrow_schema = iceberg_schema_to_parquet_arrow_schema_with_lineage(
            iceberg_table.metadata().current_schema().as_ref(),
            preserve_row_id,
        )?;
        let pool = Arc::new(Mutex::new(PartitionWriterPool::new(
            iceberg_table.clone(),
            writer_props,
            target_file_size,
            preserve_row_id,
        )));

        Ok(ProcessorPtr::create(Box::new(Self {
            ctx,
            input,
            output,
            iceberg_table,
            arrow_schema: Arc::new(arrow_schema),
            pool,
            state: WriterState::ConsumeInput,
        })))
    }
}

#[async_trait]
impl Processor for IcebergDataFileWriter {
    fn name(&self) -> String {
        "IcebergDataFileWriter".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.input.finish();
            if let Ok(mut guard) = self.pool.try_lock() {
                guard.abort();
            }
            self.state = WriterState::Finished;
            return Ok(Event::Finished);
        }

        loop {
            match &self.state {
                WriterState::Finished => {
                    self.input.finish();
                    self.output.finish();
                    return Ok(Event::Finished);
                }
                WriterState::PushFinish(_) => {
                    if !self.output.can_push() {
                        return Ok(Event::NeedConsume);
                    }
                    let WriterState::PushFinish(meta_block) =
                        std::mem::replace(&mut self.state, WriterState::Finished)
                    else {
                        unreachable!()
                    };
                    self.output.push_data(Ok(meta_block));
                    return Ok(Event::NeedConsume);
                }
                WriterState::PrepareSync(_) => return Ok(Event::Sync),
                WriterState::WriteAsync(_) | WriterState::FlushFinishAsync => {
                    return Ok(Event::Async);
                }
                WriterState::ConsumeInput => {
                    if self.input.has_data() {
                        let block = self.input.pull_data().expect("checked has_data")?;
                        if block.is_empty() {
                            continue;
                        }
                        self.state = WriterState::PrepareSync(block);
                        return Ok(Event::Sync);
                    }
                    if self.input.is_finished() {
                        self.state = WriterState::FlushFinishAsync;
                        return Ok(Event::Async);
                    }
                    self.input.set_need_data();
                    return Ok(Event::NeedData);
                }
            }
        }
    }

    fn process(&mut self) -> Result<()> {
        check_interrupt()?;
        let WriterState::PrepareSync(block) =
            std::mem::replace(&mut self.state, WriterState::ConsumeInput)
        else {
            return Ok(());
        };

        let metadata = self.iceberg_table.metadata();
        let batches = prepare_partition_batches(
            block,
            metadata.current_schema(),
            metadata.default_partition_spec(),
            &self.arrow_schema,
        )?;
        if !batches.is_empty() {
            self.state = WriterState::WriteAsync(batches);
        }
        Ok(())
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        check_interrupt()?;
        match std::mem::replace(&mut self.state, WriterState::ConsumeInput) {
            WriterState::WriteAsync(batches) => {
                let pool = self.pool.clone();
                let (rows, bytes) =
                    GlobalQueryRuntime::run("IcebergDataFileWriter::write", async move {
                        let mut guard = pool.lock().await;
                        guard.write_batches(batches).await
                    })
                    .await?;
                if rows > 0 || bytes > 0 {
                    self.ctx
                        .get_write_progress()
                        .incr(&ProgressValues { rows, bytes });
                }
                Ok(())
            }
            WriterState::FlushFinishAsync => {
                let pool = self.pool.clone();
                let (rows, bytes, data_files_json) =
                    GlobalQueryRuntime::run("IcebergDataFileWriter::finish", async move {
                        let mut guard = pool.lock().await;
                        guard.finish().await
                    })
                    .await?;
                if rows > 0 || bytes > 0 {
                    self.ctx
                        .get_write_progress()
                        .incr(&ProgressValues { rows, bytes });
                }
                if data_files_json.is_empty() {
                    self.state = WriterState::Finished;
                } else {
                    let meta = IcebergDataFileMeta { data_files_json };
                    self.state =
                        WriterState::PushFinish(DataBlock::empty_with_meta(Box::new(meta)));
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parquet_writer_properties_defaults_to_zstd_and_parses_codecs() {
        let default_props = build_parquet_writer_properties(&HashMap::new()).unwrap();
        assert!(matches!(
            default_props.compression(&parquet::schema::types::ColumnPath::from("c")),
            Compression::ZSTD(_)
        ));

        for (codec, level) in [
            ("zstd", Some("6")),
            ("SNAPPY", None),
            ("gzip", Some("4")),
            ("brotli", Some("2")),
            ("lz4_raw", None),
            ("uncompressed", None),
        ] {
            let mut map = HashMap::from([(
                PROPERTY_PARQUET_COMPRESSION_CODEC.to_string(),
                codec.to_string(),
            )]);
            if let Some(level) = level {
                map.insert(
                    PROPERTY_PARQUET_COMPRESSION_LEVEL.to_string(),
                    level.to_string(),
                );
            }
            assert!(
                build_parquet_writer_properties(&map).is_ok(),
                "codec={codec}"
            );
        }

        let bad = HashMap::from([(
            PROPERTY_PARQUET_COMPRESSION_CODEC.to_string(),
            "unknown_codec".to_string(),
        )]);
        assert!(build_parquet_writer_properties(&bad).is_err());

        assert_eq!(parse_target_file_size_bytes(&HashMap::new()), 512 << 20);
        assert_eq!(
            parse_target_file_size_bytes(&HashMap::from([(
                TableProperties::PROPERTY_WRITE_TARGET_FILE_SIZE_BYTES.to_string(),
                "67108864".to_string(),
            )])),
            64 << 20
        );
    }
}
