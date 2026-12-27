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
use std::mem;
use std::sync::Arc;

use arrow_schema::Schema;
use bytes::Bytes;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::infer_table_schema;
use databend_common_storages_parquet::parquet_reader::RowGroupCore;
use databend_storages_common_blocks::trusted_utf8_schema;
use parking_lot::Mutex;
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

/// Encoded bytes are collected in pieces of this size, so that they never move while they grow.
const PIECE_SIZE: usize = 1 << 20;
/// Row groups one encoder writes before it is replaced: it keeps the metadata of all of them.
const MAX_ENCODER_ROW_GROUPS: usize = 256;

/// Collects encoded bytes in memory.
#[derive(Default)]
struct PieceSink {
    pieces: Vec<Bytes>,
    current: Vec<u8>,
    len: usize,
}

impl PieceSink {
    fn take(&mut self) -> (Vec<Bytes>, usize) {
        let mut current = mem::take(&mut self.current);
        if !current.is_empty() {
            current.shrink_to_fit();
            self.pieces.push(current.into());
        }
        (mem::take(&mut self.pieces), mem::take(&mut self.len))
    }
}

impl Write for PieceSink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let written = buf.len().min(PIECE_SIZE - self.current.len());
        self.current.extend_from_slice(&buf[..written]);
        self.len += written;
        if self.current.len() == PIECE_SIZE {
            self.pieces.push(mem::take(&mut self.current).into());
        }
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// How to decode a chunk.
#[derive(Clone)]
pub(super) struct ChunkFormat {
    schema: DataSchemaRef,
    row_group: RowGroupMetaData,
    /// Where the chunk starts in the output of its encoder, which the offsets of `row_group`
    /// refer to.
    origin: u64,
}

pub(super) struct EncodedChunk {
    pub format: ChunkFormat,
    pub data: Vec<Bytes>,
    pub len: usize,
}

/// Encodes chunks of one schema, each as one Parquet row group. The chunks share the Parquet
/// schema, which is large for wide rows.
pub(super) struct ChunkEncoder {
    schema: DataSchemaRef,
    table_schema: TableSchemaRef,
    writer: ArrowWriter<PieceSink>,
    encoded: u64,
}

impl ChunkEncoder {
    pub fn try_create(schema: DataSchema) -> Result<Self> {
        let table_schema = infer_table_schema(&Arc::new(schema.clone()))?;
        let props = WriterProperties::builder()
            .set_compression(Compression::LZ4_RAW)
            .set_statistics_enabled(EnabledStatistics::None)
            .set_bloom_filter_enabled(false)
            .set_dictionary_enabled(false)
            .set_max_row_group_row_count(None)
            .build();
        let arrow_schema = Arc::new(Schema::from(table_schema.as_ref()));
        Ok(ChunkEncoder {
            schema: Arc::new(schema),
            table_schema,
            writer: ArrowWriter::try_new(PieceSink::default(), arrow_schema, Some(props))?,
            encoded: 0,
        })
    }

    pub fn schema(&self) -> &DataSchema {
        &self.schema
    }

    pub fn is_full(&self) -> bool {
        self.writer.flushed_row_groups().len() >= MAX_ENCODER_ROW_GROUPS
    }

    pub fn encode(&mut self, blocks: Vec<DataBlock>) -> Result<EncodedChunk> {
        for block in blocks {
            self.writer
                .write(&block.to_record_batch(&self.table_schema)?)?;
        }
        self.writer.flush()?;
        self.writer.sync()?;

        let Some(row_group) = self.writer.flushed_row_groups().last().cloned() else {
            return Err(ErrorCode::Internal("Encoded a spill chunk without rows"));
        };
        let (data, len) = self.writer.inner_mut().take();
        let origin = self.encoded;
        self.encoded += len as u64;
        Ok(EncodedChunk {
            format: ChunkFormat {
                schema: self.schema.clone(),
                row_group,
                origin,
            },
            data,
            len,
        })
    }
}

/// Decodes chunks one after another.
#[derive(Default)]
pub(super) struct ChunkDecoder {
    /// Never locked: a join stream must be `Sync`, which the Parquet reader is not.
    current: Option<(DataSchemaRef, Mutex<ParquetRecordBatchReader>)>,
}

impl ChunkDecoder {
    /// The next block of the chunk being decoded.
    pub fn next_block(&mut self) -> Result<Option<DataBlock>> {
        let Some((schema, reader)) = &mut self.current else {
            return Ok(None);
        };
        let Some(batch) = reader.get_mut().next().transpose()? else {
            self.current = None;
            return Ok(None);
        };
        let block = DataBlock::from_record_batch_keep_null_const(schema, &batch)?;
        Ok(Some(block))
    }

    /// Starts the next chunk, whose blocks hold up to `max_rows` rows. Returns its first block.
    pub fn start(
        &mut self,
        format: &ChunkFormat,
        data: Bytes,
        max_rows: usize,
    ) -> Result<Option<DataBlock>> {
        let ChunkFormat {
            schema,
            row_group,
            origin,
        } = format;
        let levels = field_levels(schema, row_group)?;
        let mut row_group = RowGroupCore::new(row_group.clone(), None);
        row_group.fetch(&ProjectionMask::all(), None, |ranges| {
            Ok(ranges
                .into_iter()
                .map(|range| {
                    data.slice((range.start - origin) as usize..(range.end - origin) as usize)
                })
                .collect())
        })?;
        let max_rows = max_rows.min(row_group.num_rows());
        let reader =
            ParquetRecordBatchReader::try_new_with_row_groups(&levels, &row_group, max_rows, None)?;
        self.current = Some((schema.clone(), Mutex::new(reader)));
        self.next_block()
    }
}

/// The Arrow types the encoder used. Without them, byte columns are inferred as Binary/Utf8,
/// whose i32 offsets overflow once a column of the chunk holds more than 2 GiB.
fn field_levels(schema: &DataSchemaRef, row_group: &RowGroupMetaData) -> Result<FieldLevels> {
    let arrow_schema = Schema::from(infer_table_schema(schema)?.as_ref());
    // Spill files are written by Databend: their strings are read without UTF-8 validation.
    let parquet_schema = trusted_utf8_schema(row_group.schema_descr())?;
    Ok(parquet_to_arrow_field_levels(
        &parquet_schema,
        ProjectionMask::all(),
        Some(arrow_schema.fields()),
    )?)
}

#[cfg(test)]
mod tests {
    use arrow_schema::DataType as ArrowDataType;
    use databend_common_expression::Column;
    use databend_common_expression::FromData;
    use databend_common_expression::types::BinaryType;
    use databend_common_expression::types::StringType;

    use super::*;

    /// Binary/Utf8 would be decoded with i32 offsets and overflow at 2 GiB.
    #[test]
    fn test_byte_columns_have_large_offsets() -> Result<()> {
        let binary = || BinaryType::from_data(vec![b"ab".as_slice(), b"c".as_slice()]);
        let block = DataBlock::new_from_columns(vec![
            StringType::from_data(vec!["a", "bc"]),
            binary(),
            Column::Tuple(vec![binary()]),
        ]);
        let mut encoder = ChunkEncoder::try_create(block.infer_schema())?;
        let chunk = encoder.encode(vec![block])?;

        let mut decoder = ChunkDecoder::default();
        decoder.start(&chunk.format, chunk.data.concat().into(), 1)?;
        let (_, reader) = decoder.current.as_mut().unwrap();
        let batch = reader.get_mut().next().transpose()?.unwrap();

        let schema = batch.schema();
        assert_eq!(schema.field(0).data_type(), &ArrowDataType::Utf8View);
        assert_eq!(schema.field(1).data_type(), &ArrowDataType::LargeBinary);
        let ArrowDataType::Struct(fields) = schema.field(2).data_type() else {
            panic!("expected a struct column");
        };
        assert_eq!(fields[0].data_type(), &ArrowDataType::LargeBinary);
        Ok(())
    }
}
