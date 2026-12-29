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
use databend_base::uniq_id::GlobalUniq;
use databend_common_base::base::Progress;
use databend_common_base::base::ProgressValues;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::infer_table_schema;
use databend_common_pipeline::core::check_interrupt;
use databend_common_storages_parquet::parquet_reader::RowGroupCore;
use databend_storages_common_blocks::trusted_utf8_schema;
use opendal::Buffer;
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

use super::SpillTarget;
use super::record_read_profile;
use super::record_write_profile;
use super::store::SpillFile;
use super::store::SpillStore;
use super::store::task_lost;
use crate::sessions::QueryContext;

/// Size of the buffers a file is encoded into, whose last one is partly unused.
const CHUNK_SIZE: usize = 1024 * 1024;

/// What an operator spills with. The operator decides which blocks to write and when; paths,
/// encoding, upload, statistics and cleanup are up to the spiller.
#[derive(Clone)]
pub struct Spiller {
    ctx: Arc<QueryContext>,
    store: Arc<SpillStore>,
    progress: Option<Arc<Progress>>,
}

impl Spiller {
    pub fn create(ctx: Arc<QueryContext>) -> Spiller {
        Spiller {
            ctx,
            store: SpillStore::instance(),
            progress: None,
        }
    }

    /// Also counts the spilled rows and bytes in `progress`.
    pub fn with_progress(self, progress: Arc<Progress>) -> Spiller {
        Spiller {
            progress: Some(progress),
            ..self
        }
    }

    /// Writes the blocks to one file, and returns each block that has rows as written. The blocks
    /// are taken one by one, and the upload is not waited for.
    pub fn write(
        &self,
        blocks: impl IntoIterator<Item = Result<DataBlock>>,
    ) -> Result<Vec<SpilledBlock>> {
        let Some(encoded) = encode_blocks(blocks)? else {
            return Ok(vec![]);
        };
        if let Some(progress) = &self.progress {
            progress.incr(&ProgressValues {
                rows: encoded.blocks.iter().map(|b| b.num_rows() as usize).sum(),
                bytes: encoded.data.len(),
            });
        }
        let file = self.write_file(encoded.data, encoded.elapsed);
        Ok(encoded
            .blocks
            .into_iter()
            .map(|metadata| SpilledBlock {
                file: file.clone(),
                metadata,
            })
            .collect())
    }

    /// Reads the blocks back in order.
    pub fn read(
        &self,
        schema: DataSchemaRef,
        blocks: Vec<SpilledBlock>,
    ) -> Result<SpillsDataReader> {
        SpillsDataReader::create(&self.store, schema, blocks)
    }

    /// Writes a file that took `encoding` to encode. The query deletes it when it ends.
    pub(super) fn write_file(&self, data: Buffer, encoding: Duration) -> SpillFile {
        let start = Instant::now();
        let path = format!(
            "{}/{}",
            self.ctx.query_id_spill_prefix(),
            GlobalUniq::unique()
        );
        let file = self.store.write(path, data);
        let objects = file.object_paths().map(str::to_owned);
        self.ctx.add_spill_file(objects, file.size());
        record_write_profile(self.store.target(), encoding + start.elapsed(), file.size());
        file
    }

    pub(super) fn store(&self) -> &SpillStore {
        &self.store
    }
}

/// A block in a spill file.
#[derive(Clone, Debug)]
pub struct SpilledBlock {
    file: SpillFile,
    metadata: RowGroupMetaData,
}

impl SpilledBlock {
    pub fn num_rows(&self) -> usize {
        self.metadata.num_rows() as usize
    }

    /// The size of the block in the file.
    pub fn bytes(&self) -> usize {
        self.metadata.compressed_size() as usize
    }
}

/// The memory a file is encoded into.
#[derive(Default)]
pub(super) struct SpillBuffer {
    chunks: Vec<Bytes>,
    current: BytesMut,
}

impl SpillBuffer {
    pub(super) fn into_data(mut self) -> Buffer {
        if !self.current.is_empty() {
            self.chunks.push(self.current.freeze());
        }
        self.chunks.into()
    }
}

impl io::Write for SpillBuffer {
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

struct EncodedBlocks {
    data: Buffer,
    /// One row group per block.
    blocks: Vec<RowGroupMetaData>,
    /// Without the time to produce the blocks.
    elapsed: Duration,
}

/// Encodes the blocks as one Parquet file. `None` if they have no rows.
fn encode_blocks(
    blocks: impl IntoIterator<Item = Result<DataBlock>>,
) -> Result<Option<EncodedBlocks>> {
    let mut encoder: Option<(TableSchemaRef, ArrowWriter<SpillBuffer>)> = None;
    let mut elapsed = Duration::ZERO;
    for block in blocks {
        check_interrupt()?;
        let block = block?;
        if block.is_empty() {
            continue;
        }
        // Parquet takes a row group's row count from its column writers, so a block
        // without columns would be written as an empty row group and lose its rows.
        if block.num_columns() == 0 {
            return Err(ErrorCode::Internal(format!(
                "Cannot spill a block without columns ({} rows)",
                block.num_rows()
            )));
        }

        let start = Instant::now();
        let (schema, writer) = match &mut encoder {
            Some(encoder) => encoder,
            None => encoder.insert(create_encoder(&block)?),
        };
        writer.write(&block.to_record_batch(schema)?)?;
        writer.flush()?;
        elapsed += start.elapsed();
    }

    let Some((_, writer)) = encoder else {
        return Ok(None);
    };
    let start = Instant::now();
    let blocks = writer.flushed_row_groups().to_vec();
    let data = writer.into_inner()?.into_data();
    Ok(Some(EncodedBlocks {
        data,
        blocks,
        elapsed: elapsed + start.elapsed(),
    }))
}

fn create_encoder(block: &DataBlock) -> Result<(TableSchemaRef, ArrowWriter<SpillBuffer>)> {
    let schema = infer_table_schema(&block.infer_schema())?;
    let props = WriterProperties::builder()
        .set_compression(Compression::LZ4_RAW)
        .set_statistics_enabled(EnabledStatistics::None)
        .set_bloom_filter_enabled(false)
        .set_dictionary_enabled(false)
        // A block is never split.
        .set_max_row_group_row_count(None)
        .build();
    let arrow_schema = Arc::new(Schema::from(schema.as_ref()));
    let writer = ArrowWriter::try_new(SpillBuffer::default(), arrow_schema, Some(props))?;
    Ok((schema, writer))
}

/// Reads spilled blocks back in order.
pub struct SpillsDataReader {
    receiver: async_channel::Receiver<Result<FetchedBlock>>,
    remaining_blocks: usize,
    data_schema: DataSchemaRef,
    field_levels: FieldLevels,
    target: SpillTarget,
}

impl SpillsDataReader {
    fn create(
        store: &SpillStore,
        data_schema: DataSchemaRef,
        blocks: Vec<SpilledBlock>,
    ) -> Result<Self> {
        if blocks.is_empty() {
            return Err(ErrorCode::Internal("No spilled blocks to read"));
        }

        // Read back the arrow types the writer used. Without them, byte columns are
        // inferred as Binary/Utf8, whose i32 offsets overflow once a column of the
        // row group, which is decoded as one batch, holds more than 2 GiB.
        // Hint fields must carry the names in the file, which the writer takes
        // from the block rather than from `data_schema`.
        let schema_descr = blocks[0].metadata.schema_descr();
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

        let remaining_blocks = blocks.len();
        let (sender, receiver) = async_channel::bounded(1);
        store.spawn("spill_read", async move {
            for block in blocks {
                if sender.send(fetch_block(block).await).await.is_err() {
                    break;
                }
            }
        });

        Ok(SpillsDataReader {
            receiver,
            remaining_blocks,
            data_schema,
            field_levels,
            target: store.target(),
        })
    }

    /// `None` after the last block.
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
        if self.remaining_blocks == 0 {
            return Ok(None);
        }

        let start = Instant::now();
        let fetched = self.receiver.recv_blocking().map_err(|_| task_lost())??;
        self.remaining_blocks -= 1;
        let read_bytes = fetched.chunks.iter().map(|chunk| chunk.len()).sum();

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
        record_read_profile(self.target, start.elapsed(), read_bytes);
        Ok(Some(batch))
    }
}

struct FetchedBlock {
    metadata: RowGroupMetaData,
    chunks: Vec<Bytes>,
}

async fn fetch_block(block: SpilledBlock) -> Result<FetchedBlock> {
    let SpilledBlock { file, metadata } = block;
    let ranges = RowGroupCore::new(metadata.clone(), None).fetch_ranges(&ProjectionMask::all());
    let chunks = file.read_ranges(&ranges).await?;
    Ok(FetchedBlock { metadata, chunks })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::DataType as ArrowDataType;
    use databend_common_base::runtime::MemStat;
    use databend_common_base::runtime::ThreadTracker;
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

    use super::super::sort::read_file;
    use super::*;

    fn memory_store(workers: usize) -> Arc<SpillStore> {
        let operator = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        SpillStore::create(operator, SpillTarget::Remote, workers).unwrap()
    }

    fn write_block(store: &SpillStore, block: DataBlock) -> SpilledBlock {
        let mut encoded = encode_blocks([Ok(block)]).unwrap().unwrap();
        assert_eq!(encoded.blocks.len(), 1);
        SpilledBlock {
            file: store.write("file".to_string(), encoded.data),
            metadata: encoded.blocks.remove(0),
        }
    }

    #[test]
    fn test_one_row_group_per_block() {
        let block = |rows: i32| {
            Ok(DataBlock::new_from_columns(vec![Int32Type::from_data(
                (0..rows).collect::<Vec<_>>(),
            )]))
        };
        // More rows than a row group has by default.
        let rows = (1 << 20) + 1;
        let encoded = encode_blocks([block(3), block(0), block(rows)])
            .unwrap()
            .unwrap();
        assert_eq!(
            encoded
                .blocks
                .iter()
                .map(|block| block.num_rows())
                .collect::<Vec<_>>(),
            vec![3, rows as i64]
        );

        let without_columns = || Ok(DataBlock::new(vec![], 5));
        assert!(encode_blocks([without_columns()]).is_err());
        assert!(encode_blocks([block(3), without_columns()]).is_err());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_spill_reads_byte_columns_with_writer_types() {
        let store = memory_store(1);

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

        let spilled = write_block(&store, block.clone());
        let mut reader =
            SpillsDataReader::create(&store, data_schema.clone(), vec![spilled]).unwrap();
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
        // A leaf of one row group with more than i32::MAX bytes. Values stay small because
        // the writer checks the page size only every 1024 values.
        const ROWS: usize = 33_000;
        const VALUE_BYTES: usize = 64 << 10;
        assert!(ROWS * VALUE_BYTES > i32::MAX as usize);

        let store = memory_store(1);

        let value = vec![0u8; VALUE_BYTES];
        let block = DataBlock::new_from_columns(vec![Column::Tuple(vec![
            Int64Type::from_data((0..ROWS as i64).collect::<Vec<_>>()),
            BinaryType::from_data(vec![value.as_slice(); ROWS]),
        ])]);
        let data_schema = Arc::new(block.infer_schema());

        let spilled = write_block(&store, block);
        let reader = || {
            SpillsDataReader::create(&store, data_schema.clone(), vec![spilled.clone()]).unwrap()
        };

        // Without the writer's types, the bytes are decoded with i32 offsets.
        let mut unhinted = reader();
        unhinted.field_levels = parquet_to_arrow_field_levels(
            spilled.metadata.schema_descr(),
            ProjectionMask::all(),
            None,
        )
        .unwrap();
        let err = unhinted.read().unwrap_err();
        assert!(
            err.message().contains("index overflow decoding byte array"),
            "{err}"
        );

        let restored = reader().read().unwrap().unwrap();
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

        let store = memory_store(2);
        // Multiplied so that LZ4 finds nothing to compress.
        let values = (0..1i64 << 20).map(|i| i.wrapping_mul(0x9E3779B97F4A7C15u64 as i64));
        let block = DataBlock::new_from_columns(vec![Int64Type::from_data(values)]);
        let schema = Arc::new(block.infer_schema());
        let spilled = write_block(&store, block);
        let file = spilled.file.clone();
        let file_size = file.read().await.unwrap().len() as i64;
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
            read_file(&store, file)
        };
        let buffer = receiver.recv().await.unwrap().unwrap();
        assert_eq!(buffer.len() as i64, file_size);
        wait_for(&mem_stat, 2 * limit + file_size).await;
        drop(buffer);
        wait_for(&mem_stat, 2 * limit).await;

        let reader = {
            let _guard = as_query();
            SpillsDataReader::create(&store, schema, vec![spilled.clone()]).unwrap()
        };
        wait_for(&mem_stat, 2 * limit + spilled.bytes() as i64).await;
        drop(reader);
        wait_for(&mem_stat, 2 * limit).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_lost_task_is_an_error() {
        struct PanicClient {
            stores: bool,
        }

        impl HttpFetch for PanicClient {
            async fn fetch(
                &self,
                request: http::Request<Buffer>,
            ) -> opendal::Result<http::Response<HttpBody>> {
                if self.stores && request.method() == http::Method::PUT {
                    let body = HttpBody::new(futures::stream::empty(), Some(0));
                    return Ok(http::Response::new(body));
                }
                panic!("http client panic")
            }
        }

        let block = DataBlock::new_from_columns(vec![Int64Type::from_data(vec![1, 2, 3])]);
        let schema = Arc::new(block.infer_schema());
        // The upload is lost, or only the read.
        for stores in [false, true] {
            let builder = opendal::services::S3::default()
                .bucket("bucket")
                .region("region")
                .access_key_id("id")
                .secret_access_key("key")
                .disable_config_load();
            let client = HttpClient::with(PanicClient { stores });
            let operator = Operator::new(builder)
                .unwrap()
                .layer(HttpClientLayer::new(client))
                .finish();
            let store = SpillStore::create(operator, SpillTarget::Remote, 1).unwrap();

            let spilled = write_block(&store, block.clone());
            let buffer = read_file(&store, spilled.file.clone()).recv().await;
            assert_eq!(buffer.is_err(), stores);
            assert!(!matches!(buffer, Ok(Ok(_))));
            // Not `None`, which is the end of the blocks.
            let mut reader =
                SpillsDataReader::create(&store, schema.clone(), vec![spilled]).unwrap();
            assert!(reader.read().is_err());
        }
    }
}
