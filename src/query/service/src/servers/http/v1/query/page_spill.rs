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

use std::io::Write;
use std::sync::Arc;
use std::time::Instant;

use arrow_schema::Schema;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::Value;
use databend_common_expression::infer_table_schema;
use databend_common_spill::SpillTarget;
use databend_common_spill::record_read_profile;
use databend_common_spill::record_write_profile;
use databend_storages_common_io::BufferReader;
use opendal::Operator;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReader;
use parquet::basic::Compression;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::properties::EnabledStatistics;
use parquet::file::properties::WriterProperties;
use parquet::file::reader::ChunkReader;

/// Writes `blocks` as one page to the object `path`, which the caller has to delete.
pub(super) async fn write_page(
    operator: &Operator,
    path: &str,
    blocks: Vec<DataBlock>,
) -> Result<()> {
    let start = Instant::now();
    let mut data = Vec::new();
    bare_blocks_to_parquet(blocks, &mut data)?;
    let size = data.len();
    operator.write(path, data).await?;
    record_write_profile(SpillTarget::Remote, start.elapsed(), size);
    Ok(())
}

/// Reads a page of [`write_page`].
pub(super) async fn read_page(operator: &Operator, path: &str) -> Result<DataBlock> {
    let start = Instant::now();
    let data = operator.read(path).await?;
    record_read_profile(SpillTarget::Remote, start.elapsed(), data.len());
    bare_blocks_from_parquet(BufferReader(data))
}

/// Deserialize bare data block from parquet format.
fn bare_blocks_from_parquet<R: ChunkReader + 'static>(data: R) -> Result<DataBlock> {
    let reader = ParquetRecordBatchReader::try_new(data, usize::MAX)?;
    let mut blocks = Vec::new();
    for record_batch in reader {
        let record_batch = record_batch?;
        let schema = DataSchema::try_from(record_batch.schema().as_ref())?;
        let num_rows = record_batch.num_rows();
        let mut columns = Vec::with_capacity(record_batch.num_columns());
        for (array, field) in record_batch.columns().iter().zip(schema.fields()) {
            let data_type = field.data_type();
            columns.push(BlockEntry::new(
                Value::from_arrow_rs(array.clone(), data_type)?,
                || (data_type.clone(), num_rows),
            ))
        }
        let block = DataBlock::new(columns, num_rows);
        blocks.push(block);
    }

    if blocks.len() == 1 {
        Ok(blocks.remove(0))
    } else {
        DataBlock::concat(&blocks)
    }
}

/// Serialize bare data blocks to parquet format.
fn bare_blocks_to_parquet<W: Write + Send>(
    blocks: Vec<DataBlock>,
    write_buffer: W,
) -> Result<ParquetMetaData> {
    assert!(!blocks.is_empty());

    let data_schema = blocks.first().unwrap().infer_schema();
    let table_schema = infer_table_schema(&data_schema)?;

    let props = WriterProperties::builder()
        .set_compression(Compression::LZ4_RAW)
        .set_offset_index_disabled(true)
        .set_statistics_enabled(EnabledStatistics::None)
        .set_bloom_filter_enabled(false)
        .set_dictionary_enabled(false)
        .build();
    let batches = blocks
        .into_iter()
        .map(|block| block.to_record_batch(&table_schema))
        .collect::<Result<Vec<_>>>()?;
    let arrow_schema = Arc::new(Schema::from(table_schema.as_ref()));
    let mut writer = ArrowWriter::try_new(write_buffer, arrow_schema, Some(props))?;
    for batch in batches {
        writer.write(&batch)?;
    }
    let file_meta = writer.close()?;
    Ok(file_meta)
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use databend_common_expression::FromData;
    use databend_common_expression::block_debug::assert_block_value_eq;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::StringType;

    use super::*;

    #[test]
    fn test_serde_bin_column() -> Result<()> {
        let blocks = vec![
            [
                StringType::from_data(vec!["SM CASE", "a"]),
                StringType::from_data(vec!["SM CASE", "axx"]),
                Int64Type::from_data(vec![1, 3]),
            ],
            [
                StringType::from_data(vec!["b", "e", "f", "g"]),
                StringType::from_data(vec!["", "", "", "x"]),
                Int64Type::from_data(vec![99, 7, 3, 4]),
            ],
        ]
        .into_iter()
        .map(|columns| DataBlock::new_from_columns(columns.to_vec()))
        .collect::<Vec<_>>();

        let mut data = Vec::new();
        bare_blocks_to_parquet(blocks.clone(), &mut data)?;

        let reader = Bytes::from(data);

        let got = bare_blocks_from_parquet(reader)?;
        let want = DataBlock::concat(&blocks)?;

        assert_block_value_eq(&want, &got);

        Ok(())
    }
}
