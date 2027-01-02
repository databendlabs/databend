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

//! The format of spilled blocks: Parquet, one row group per block.

use std::io;
use std::mem;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use arrow_schema::Schema;
use bytes::Bytes;
use bytes::BytesMut;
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

use crate::store::OBJECT_SIZE;

/// Size of the chunks of a [`ChunkedBuffer`], whose last one is partly unused.
const CHUNK_SIZE: usize = 1024 * 1024;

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
pub(crate) struct EncodedBlocks {
    pub(crate) data: Buffer,
    pub(crate) schema: DataSchemaRef,
    /// One row group per block.
    pub(crate) blocks: Vec<RowGroupMetaData>,
    /// Without the time to produce the blocks.
    pub(crate) elapsed: Duration,
}

struct Encoder {
    schema: DataSchemaRef,
    table_schema: TableSchemaRef,
    writer: ArrowWriter<ChunkedBuffer>,
}

/// Encodes the next blocks together, as many as fit in one object and at least one: they stay in
/// memory until their upload starts. `None` if no block with rows is left.
pub(crate) fn encode_blocks(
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

/// The arrow types to decode blocks of `schema` as, given the metadata of any of them.
pub(crate) fn decoded_types(
    schema: &DataSchemaRef,
    metadata: &RowGroupMetaData,
) -> Result<FieldLevels> {
    // Read back the arrow types the writer used. Without them, byte columns are
    // inferred as Binary/Utf8, whose i32 offsets overflow once a column of the
    // row group, which is decoded as one batch, holds more than 2 GiB.
    let hint = Schema::from(infer_table_schema(schema)?.as_ref());
    // Spilled blocks are written by Databend: their strings are read without UTF-8 validation.
    Ok(parquet_to_arrow_field_levels(
        &trusted_utf8_schema(metadata.schema_descr())?,
        ProjectionMask::all(),
        Some(hint.fields()),
    )?)
}

/// The bytes to read of a block, by column.
pub(crate) fn encoded_ranges(metadata: &RowGroupMetaData) -> Vec<Range<u64>> {
    RowGroupCore::new(metadata.clone(), None).fetch_ranges(&ProjectionMask::all())
}

/// Decodes a block from the bytes of its [`encoded_ranges`].
pub(crate) fn decode_block(
    schema: &DataSchemaRef,
    types: &FieldLevels,
    metadata: RowGroupMetaData,
    chunks: Vec<Bytes>,
) -> Result<DataBlock> {
    let mut rg_core = RowGroupCore::new(metadata, None);
    rg_core.fetch(&ProjectionMask::all(), None, |_| Ok(chunks))?;

    let num_rows = rg_core.num_rows();
    let mut reader =
        ParquetRecordBatchReader::try_new_with_row_groups(types, &rg_core, num_rows, None)?;
    let Some(batch) = reader.next().transpose()? else {
        return Err(ErrorCode::Internal(format!(
            "Spilled row group with {} rows returned no record batch",
            num_rows
        )));
    };
    debug_assert!(reader.next().is_none());
    DataBlock::from_record_batch_keep_null_const(schema, &batch)
}
