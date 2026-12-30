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
        Spiller {
            query,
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
