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
use std::vec::IntoIter;

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use async_channel::Receiver;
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

use crate::SpillTarget;
use crate::record_read_profile;
use crate::record_write_profile;
use crate::store::OBJECT_SIZE;
use crate::store::SpillStore;
use crate::store::SpilledObject;
use crate::store::task_lost;

/// Size of the chunks of a [`ChunkedBuffer`], whose last one is partly unused.
const CHUNK_SIZE: usize = 1024 * 1024;

/// The query that spills.
pub trait SpillQuery: Send + Sync {
    /// The directory of its spilled objects.
    fn spill_prefix(&self) -> String;

    /// Counts objects, `bytes` large together, in the statistics of the query, which deletes them
    /// when it ends.
    fn add_spilled_objects(&self, paths: Vec<String>, bytes: usize);
}

/// What an operator spills with. The operator decides which blocks to write and when; paths,
/// encoding, upload, statistics and cleanup are up to the spiller.
#[derive(Clone)]
pub struct Spiller {
    query: Arc<dyn SpillQuery>,
    store: Arc<SpillStore>,
    progress: Option<Arc<Progress>>,
}

impl Spiller {
    pub fn create(query: Arc<dyn SpillQuery>) -> Spiller {
        Self::with_store(query, SpillStore::instance())
    }

    pub fn with_store(query: Arc<dyn SpillQuery>, store: Arc<SpillStore>) -> Spiller {
        Spiller {
            query,
            store,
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

    /// Writes the blocks, and returns each block that has rows as written. The blocks are taken
    /// one by one. Their upload is not waited for, and starts before the last one is taken.
    pub fn write(
        &self,
        blocks: impl IntoIterator<Item = Result<DataBlock>>,
    ) -> Result<Vec<SpilledBlock>> {
        let mut blocks = blocks.into_iter();
        let mut spilled = vec![];
        while let Some(encoded) = encode_blocks(&mut blocks)? {
            if let Some(progress) = &self.progress {
                progress.incr(&ProgressValues {
                    rows: encoded.blocks.iter().map(|b| b.num_rows() as usize).sum(),
                    bytes: encoded.data.len(),
                });
            }
            let objects = self.write_encoded(encoded.data, encoded.elapsed);
            spilled.extend(encoded.blocks.into_iter().map(|metadata| SpilledBlock {
                objects: objects.clone(),
                schema: encoded.schema.clone(),
                metadata,
            }));
        }
        Ok(spilled)
    }

    /// Reads the blocks back in order. All of them have the same column types.
    pub fn read(&self, blocks: Vec<SpilledBlock>) -> Result<SpilledBlockReader> {
        SpilledBlockReader::create(&self.store, blocks)
    }

    /// Stores encoded blocks, which took `encoding` to encode.
    fn write_encoded(&self, data: Buffer, encoding: Duration) -> Arc<[SpilledObject]> {
        let start = Instant::now();
        let bytes = data.len();
        let path = format!("{}/{}", self.query.spill_prefix(), GlobalUniq::unique());
        let objects = self.store.write(&path, data);
        let paths = objects.iter().map(|o| o.path().to_string()).collect();
        self.query.add_spilled_objects(paths, bytes);
        record_write_profile(self.store.target(), encoding + start.elapsed(), bytes);
        objects
    }
}

/// What an operator holds of a block it spilled, to read it back.
#[derive(Clone, Debug)]
pub struct SpilledBlock {
    /// Where the block is stored, with the blocks encoded together with it.
    objects: Arc<[SpilledObject]>,
    schema: DataSchemaRef,
    /// The place of the block in the bytes of `objects`.
    metadata: RowGroupMetaData,
}

impl SpilledBlock {
    pub fn num_rows(&self) -> usize {
        self.metadata.num_rows() as usize
    }

    /// The size of the block as stored.
    pub fn bytes(&self) -> usize {
        self.metadata.compressed_size() as usize
    }
}

/// Collects written bytes in chunks, so that it grows without copying them.
#[derive(Default)]
struct ChunkedBuffer {
    chunks: Vec<Bytes>,
    current: BytesMut,
}

impl ChunkedBuffer {
    fn into_data(mut self) -> Buffer {
        if !self.current.is_empty() {
            self.chunks.push(self.current.freeze());
        }
        self.chunks.into()
    }
}

impl io::Write for ChunkedBuffer {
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

/// Blocks encoded together, as Parquet.
struct EncodedBlocks {
    data: Buffer,
    schema: DataSchemaRef,
    /// One row group per block.
    blocks: Vec<RowGroupMetaData>,
    /// Without the time to produce the blocks.
    elapsed: Duration,
}

struct Encoder {
    schema: DataSchemaRef,
    table_schema: TableSchemaRef,
    writer: ArrowWriter<ChunkedBuffer>,
}

/// Encodes the next blocks together, as many as fit in one object and at least one: they stay in
/// memory until their upload starts. `None` if no block with rows is left.
fn encode_blocks(
    blocks: &mut impl Iterator<Item = Result<DataBlock>>,
) -> Result<Option<EncodedBlocks>> {
    let mut encoder: Option<Encoder> = None;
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
        let encoder = match &mut encoder {
            Some(encoder) => encoder,
            None => encoder.insert(create_encoder(&block)?),
        };
        let writer = &mut encoder.writer;
        writer.write(&block.to_record_batch(&encoder.table_schema)?)?;
        writer.flush()?;
        elapsed += start.elapsed();

        // The next block is likely as large as this one.
        let block_bytes = writer
            .flushed_row_groups()
            .last()
            .map_or(0, |block| block.compressed_size() as usize);
        if writer.bytes_written() + block_bytes > OBJECT_SIZE {
            break;
        }
    }

    let Some(Encoder { schema, writer, .. }) = encoder else {
        return Ok(None);
    };
    let start = Instant::now();
    let blocks = writer.flushed_row_groups().to_vec();
    let data = writer.into_inner()?.into_data();
    Ok(Some(EncodedBlocks {
        data,
        schema,
        blocks,
        elapsed: elapsed + start.elapsed(),
    }))
}

fn create_encoder(block: &DataBlock) -> Result<Encoder> {
    let schema = Arc::new(block.infer_schema());
    let table_schema = infer_table_schema(&schema)?;
    let props = WriterProperties::builder()
        .set_compression(Compression::LZ4_RAW)
        .set_statistics_enabled(EnabledStatistics::None)
        .set_bloom_filter_enabled(false)
        .set_dictionary_enabled(false)
        // A block is never split.
        .set_max_row_group_row_count(None)
        .build();
    let arrow_schema = Arc::new(Schema::from(table_schema.as_ref()));
    let writer = ArrowWriter::try_new(ChunkedBuffer::default(), arrow_schema, Some(props))?;
    Ok(Encoder {
        schema,
        table_schema,
        writer,
    })
}

/// Reads spilled blocks back in order.
pub struct SpilledBlockReader {
    /// The blocks left to read.
    blocks: IntoIter<RowGroupMetaData>,
    /// The bytes of the columns of each block.
    chunks: Receiver<Result<Vec<Bytes>>>,
    schema: DataSchemaRef,
    field_levels: FieldLevels,
    target: SpillTarget,
}

impl SpilledBlockReader {
    fn create(store: &SpillStore, blocks: Vec<SpilledBlock>) -> Result<Self> {
        let Some(SpilledBlock {
            schema, metadata, ..
        }) = blocks.first()
        else {
            return Err(ErrorCode::Internal("No spilled blocks to read"));
        };
        let schema = schema.clone();

        // Read back the arrow types the writer used. Without them, byte columns are
        // inferred as Binary/Utf8, whose i32 offsets overflow once a column of the
        // row group, which is decoded as one batch, holds more than 2 GiB.
        let schema_descr = metadata.schema_descr();
        let hint = Schema::from(infer_table_schema(&schema)?.as_ref());
        // Spilled blocks are written by Databend: their strings are read without UTF-8 validation.
        let field_levels = parquet_to_arrow_field_levels(
            &trusted_utf8_schema(schema_descr)?,
            ProjectionMask::all(),
            Some(hint.fields()),
        )?;

        let (blocks, reads): (Vec<_>, Vec<_>) = blocks
            .into_iter()
            .map(|block| {
                let ranges = RowGroupCore::new(block.metadata.clone(), None)
                    .fetch_ranges(&ProjectionMask::all());
                (block.metadata, (block.objects, ranges))
            })
            .unzip();

        Ok(SpilledBlockReader {
            blocks: blocks.into_iter(),
            chunks: store.read(reads),
            schema,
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
            &self.schema,
            &batch,
        )?))
    }

    fn read_record_batch(&mut self) -> Result<Option<RecordBatch>> {
        let Some(metadata) = self.blocks.next() else {
            return Ok(None);
        };

        let start = Instant::now();
        let chunks = self.chunks.recv_blocking().map_err(|_| task_lost())??;
        let read_bytes = chunks.iter().map(|chunk| chunk.len()).sum();

        let mut rg_core = RowGroupCore::new(metadata, None);
        rg_core.fetch(&ProjectionMask::all(), None, |_| Ok(chunks))?;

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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::DataType as ArrowDataType;
    use databend_common_base::mem_allocator::TrackingGlobalAllocator;
    use databend_common_base::runtime::MemStat;
    use databend_common_base::runtime::ThreadTracker;
    use databend_common_expression::Column;
    use databend_common_expression::FromData;
    use databend_common_expression::block_debug::pretty_format_blocks;
    use databend_common_expression::types::BinaryType;
    use databend_common_expression::types::BooleanType;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::DecimalSize;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::VariantType;
    use opendal::Operator;

    use super::*;

    #[global_allocator]
    static GLOBAL_ALLOCATOR: TrackingGlobalAllocator = TrackingGlobalAllocator::create();

    fn memory_store(workers: usize) -> Arc<SpillStore> {
        let operator = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        SpillStore::create(operator, SpillTarget::Remote, workers).unwrap()
    }

    struct TestQuery;

    impl SpillQuery for TestQuery {
        fn spill_prefix(&self) -> String {
            "query".to_string()
        }

        fn add_spilled_objects(&self, _paths: Vec<String>, _bytes: usize) {}
    }

    fn write_block(store: &Arc<SpillStore>, block: DataBlock) -> SpilledBlock {
        let mut blocks = Spiller::with_store(Arc::new(TestQuery), store.clone())
            .write([Ok(block)])
            .unwrap();
        assert_eq!(blocks.len(), 1);
        blocks.remove(0)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_write_blocks() {
        let spiller = Spiller::with_store(Arc::new(TestQuery), memory_store(1));
        // Multiplied so that LZ4 finds nothing to compress.
        let block = |rows: i64| {
            DataBlock::new_from_columns(vec![Int64Type::from_data(
                (0..rows)
                    .map(|i| (i + rows).wrapping_mul(0x9E3779B97F4A7C15u64 as i64))
                    .collect::<Vec<_>>(),
            )])
        };

        // The third block has more rows than a row group has by default, and fills an object.
        let rows = [3, 0, (1 << 20) + 1, 5, 6];
        let blocks = spiller.write(rows.map(|rows| Ok(block(rows)))).unwrap();
        let rows = [3, (1 << 20) + 1, 5, 6];
        assert_eq!(
            blocks
                .iter()
                .map(|b| b.num_rows() as i64)
                .collect::<Vec<_>>(),
            rows
        );
        let paths = blocks
            .iter()
            .map(|block| block.objects[0].path())
            .collect::<Vec<_>>();
        assert_eq!(paths[0], paths[1]);
        assert_ne!(paths[1], paths[2]);
        assert_eq!(paths[2], paths[3]);

        let mut reader = spiller.read(blocks).unwrap();
        for rows in rows {
            let restored = reader.read().unwrap().unwrap();
            assert_eq!(
                restored.columns()[0].to_column(),
                block(rows).columns()[0].to_column()
            );
        }
        assert!(reader.read().unwrap().is_none());

        let without_columns = || Ok(DataBlock::new(vec![], 5));
        assert!(spiller.write([without_columns()]).is_err());
        assert!(spiller.write([Ok(block(3)), without_columns()]).is_err());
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
        let spilled = write_block(&store, block.clone());
        let schema = spilled.schema.clone();
        let mut reader = SpilledBlockReader::create(&store, vec![spilled]).unwrap();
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

        let restored = DataBlock::from_record_batch_keep_null_const(&schema, &batch).unwrap();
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

        let spilled = write_block(&store, block);
        let reader = || SpilledBlockReader::create(&store, vec![spilled.clone()]).unwrap();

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
        let spilled = write_block(&store, block);
        assert!(spilled.bytes() > CHUNK_SIZE);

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

        let reader = {
            let _guard = as_query();
            SpilledBlockReader::create(&store, vec![spilled.clone()]).unwrap()
        };
        wait_for(&mem_stat, 2 * limit + spilled.bytes() as i64).await;
        drop(reader);
        wait_for(&mem_stat, 2 * limit).await;
    }
}
