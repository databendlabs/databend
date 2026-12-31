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
use futures::StreamExt;
use futures::TryStreamExt;
use futures::stream;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::spec::DataFileFormat;
use iceberg::writer::IcebergWriter;
use iceberg::writer::IcebergWriterBuilder;
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::DefaultFileNameGenerator;
use iceberg::writer::file_writer::location_generator::DefaultLocationGenerator;
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use parquet::file::properties::WriterProperties;

use super::partition_batch::PreparedPartitionBatch;
use super::partition_batch::prepare_partition_batches;
use crate::IcebergTable;

/// Metadata for iceberg data files that flows from `IcebergDataFileWriter` to `IcebergCommitSink`.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
pub(super) struct IcebergDataFileMeta {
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

/// Bound concurrent open `ParquetWriter`s per processor so wide partitioned tables close and free
/// each partition's Parquet page buffers immediately instead of keeping hundreds of writers alive.
pub(super) const MAX_CONCURRENT_PARTITION_WRITERS: usize = 8;

enum WriterState {
    ConsumeInput,
    PrepareSync(DataBlock),
    WriteAsync(Vec<PreparedPartitionBatch>),
    PushFinish(DataBlock),
    Finished,
}

/// Processor that prepares partitioned Arrow `RecordBatch`es synchronously on `QueryWorkerPool`
/// (`Event::Sync`) and offloads Parquet encoding + S3 file uploads onto `GlobalQueryRuntime`,
/// keeping `GlobalIORuntime` (`IO-worker`) free of synchronous CPU work and bounding writer RSS.
pub(crate) struct IcebergDataFileWriter {
    ctx: Arc<dyn TableContext>,
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    iceberg_table: iceberg::table::Table,
    arrow_schema: Arc<ArrowSchema>,
    data_files_json: Vec<String>,
    state: WriterState,
}

impl IcebergDataFileWriter {
    pub fn try_create(
        ctx: Arc<dyn TableContext>,
        table: &IcebergTable,
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
    ) -> Result<ProcessorPtr> {
        let iceberg_table = table.iceberg_table().clone();
        let arrow_schema = schema_to_arrow_schema(
            iceberg_table.metadata().current_schema().as_ref(),
        )
        .map_err(|e| {
            ErrorCode::Internal(format!("Failed to convert iceberg schema to arrow: {e:?}"))
        })?;
        Ok(ProcessorPtr::create(Box::new(Self {
            ctx,
            input,
            output,
            iceberg_table,
            arrow_schema: Arc::new(arrow_schema),
            data_files_json: Vec::new(),
            state: WriterState::ConsumeInput,
        })))
    }

    async fn write_prepared_batches_off_io(
        &mut self,
        batches: Vec<PreparedPartitionBatch>,
    ) -> Result<()> {
        if batches.is_empty() {
            return Ok(());
        }

        let table = self.iceberg_table.clone();
        let concurrency = MAX_CONCURRENT_PARTITION_WRITERS.min(batches.len()).max(1);

        let (rows, bytes, jsons) = GlobalQueryRuntime::run("IcebergDataFileWriter", async move {
            let metadata = table.metadata().clone();
            let iceberg_schema = metadata.current_schema().clone();
            let file_io = table.file_io().clone();
            let partition_type = metadata.default_partition_type().clone();
            let format_version = metadata.format_version();

            let mut rows = 0usize;
            let mut bytes = 0usize;
            let mut jsons = Vec::with_capacity(batches.len());

            let mut batch_stream = stream::iter(batches)
                .map(|batch| {
                    let metadata = metadata.clone();
                    let iceberg_schema = iceberg_schema.clone();
                    let file_io = file_io.clone();
                    async move {
                        let location_generator =
                            DefaultLocationGenerator::new(metadata).map_err(|e| {
                                ErrorCode::Internal(format!(
                                    "Failed to create location generator: {e:?}"
                                ))
                            })?;
                        let file_name_generator = DefaultFileNameGenerator::new(
                            "data".to_string(),
                            Some(uuid::Uuid::new_v4().to_string()),
                            DataFileFormat::Parquet,
                        );
                        let parquet_writer_builder =
                            ParquetWriterBuilder::new(WriterProperties::default(), iceberg_schema);
                        let rolling_writer_builder =
                            RollingFileWriterBuilder::new_with_default_file_size(
                                parquet_writer_builder,
                                file_io,
                                location_generator,
                                file_name_generator,
                            );
                        let data_file_writer_builder =
                            DataFileWriterBuilder::new(rolling_writer_builder);

                        let mut writer = data_file_writer_builder
                            .build(batch.partition_key)
                            .await
                            .map_err(|e| {
                                ErrorCode::Internal(format!(
                                    "Failed to create data file writer: {e:?}"
                                ))
                            })?;
                        writer.write(batch.record_batch).await.map_err(|e| {
                            ErrorCode::Internal(format!("Failed to write record batch: {e:?}"))
                        })?;
                        writer.close().await.map_err(|e| {
                            ErrorCode::Internal(format!("Failed to close data file writer: {e:?}"))
                        })
                    }
                })
                .buffer_unordered(concurrency);

            while let Some(files) = batch_stream.try_next().await? {
                for file in files {
                    rows += file.record_count() as usize;
                    bytes += file.file_size_in_bytes() as usize;
                    let json = iceberg::spec::serialize_data_file_to_json(
                        file,
                        &partition_type,
                        format_version,
                    )
                    .map_err(|e| {
                        ErrorCode::Internal(format!("Failed to serialize data file: {e:?}"))
                    })?;
                    jsons.push(json);
                }
            }
            Ok((rows, bytes, jsons))
        })
        .await?;

        self.ctx
            .get_write_progress()
            .incr(&ProgressValues { rows, bytes });
        self.data_files_json.extend(jsons);
        Ok(())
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
            self.data_files_json.clear();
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
                WriterState::WriteAsync(_) => return Ok(Event::Async),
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
                        if self.data_files_json.is_empty() {
                            self.state = WriterState::Finished;
                            self.output.finish();
                            return Ok(Event::Finished);
                        }
                        let meta = IcebergDataFileMeta {
                            data_files_json: std::mem::take(&mut self.data_files_json),
                        };
                        self.state =
                            WriterState::PushFinish(DataBlock::empty_with_meta(Box::new(meta)));
                        continue;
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
        let WriterState::WriteAsync(batches) =
            std::mem::replace(&mut self.state, WriterState::ConsumeInput)
        else {
            return Ok(());
        };

        self.write_prepared_batches_off_io(batches).await
    }
}
