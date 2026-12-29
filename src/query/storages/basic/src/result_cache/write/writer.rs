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

use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::TableSchemaRef;
use databend_storages_common_blocks::blocks_to_parquet;
use databend_storages_common_table_meta::table::TableCompression;
use opendal::Buffer;
use opendal::Operator;
use tokio::time::Instant;
use uuid::Uuid;

pub(super) struct ResultCacheWriter {
    operator: Operator,
    location: String,

    /// Bytes of the rows, as reported for the cached result.
    current_bytes: usize,
    /// Bytes the buffered blocks hold.
    held_bytes: usize,
    max_bytes: usize,
    min_execute_secs: usize,
    num_rows: usize,

    schema: TableSchemaRef,
    blocks: Vec<DataBlock>,
}

impl ResultCacheWriter {
    pub fn create(
        schema: TableSchemaRef,
        location: String,
        operator: Operator,
        max_bytes: usize,
        min_execute_secs: usize,
    ) -> Self {
        ResultCacheWriter {
            location,
            operator,
            current_bytes: 0,
            held_bytes: 0,
            max_bytes,
            min_execute_secs,
            num_rows: 0,
            schema,
            blocks: vec![],
        }
    }

    pub fn append_block(&mut self, block: DataBlock) {
        let block = block.maybe_gc();
        self.current_bytes += block.stored_memory_size();
        // A dictionary may hold many more bytes than its rows reference: decode it to drop them.
        let block = block.decode_owned().maybe_gc();
        self.held_bytes += block.memory_size();
        self.num_rows += block.num_rows();
        self.blocks.push(block);
    }

    pub fn over_limit(&self) -> bool {
        self.current_bytes.max(self.held_bytes) > self.max_bytes
    }

    pub fn not_over_time(&self, instant: &Instant) -> bool {
        instant.elapsed().as_secs() < self.min_execute_secs as u64
    }

    /// Serialize the buffered blocks.
    pub fn serialize(&mut self) -> Result<Buffer> {
        let serialized = blocks_to_parquet(
            &self.schema,
            std::mem::take(&mut self.blocks),
            TableCompression::None,
            false,
            None,
        )?;
        Ok(Buffer::from(serialized.payload))
    }

    /// Write the serialized result cache to the storage and return the location.
    #[async_backtrace::framed]
    pub async fn write_to_storage(&self, serialized: Buffer) -> Result<String> {
        let file_location = format!("{}/{}.parquet", self.location, Uuid::new_v4().as_simple());

        self.operator.write(&file_location, serialized).await?;
        Ok(file_location)
    }

    pub fn current_bytes(&self) -> usize {
        self.current_bytes
    }

    pub fn num_rows(&self) -> usize {
        self.num_rows
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::Column;
    use databend_common_expression::FromData;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::types::DictColumn;
    use databend_common_expression::types::EncodedColumn;
    use databend_common_expression::types::NarrowBuffer;
    use databend_common_expression::types::StringType;
    use opendal::services::Memory;

    use super::*;

    fn writer(max_bytes: usize) -> Result<ResultCacheWriter> {
        let schema = TableSchema::new(vec![TableField::new("s", TableDataType::String)]);
        Ok(ResultCacheWriter::create(
            schema.into(),
            "result_cache".to_string(),
            Operator::new(Memory::default())?.finish(),
            max_bytes,
            0,
        ))
    }

    fn dict_block(values: Vec<String>, keys: Vec<u64>) -> DataBlock {
        let max_key = values.len() as u64 - 1;
        DataBlock::new_from_columns(vec![Column::Encoded(Box::new(EncodedColumn::Dict(
            DictColumn::new(
                NarrowBuffer::pack(keys.into_iter(), max_key),
                StringType::from_data(values),
            ),
        )))])
    }

    #[test]
    fn test_unreferenced_dictionary_values_are_not_held() -> Result<()> {
        // Fewer values than rows, so the dictionary is kept, but all rows are the short value.
        let mut values = vec!["x".repeat(100_000); 100];
        values[0] = "a".to_string();
        let block = dict_block(values, vec![0; 110]);
        assert!(block.memory_size() > 9_900_000);

        let mut writer = writer(1 << 20)?;
        for _ in 0..500 {
            writer.append_block(block.clone());
        }
        assert_eq!(writer.current_bytes(), 500 * 110 * 16);
        assert!(!writer.over_limit());
        assert_eq!(writer.held_bytes, writer.current_bytes());
        Ok(())
    }

    #[test]
    fn test_repeated_dictionary_values_count_as_written() -> Result<()> {
        // One value of 1000 bytes held once, but written for each of the 2000 rows.
        let block = dict_block(vec!["x".repeat(1000)], vec![0; 2000]);
        assert!(block.memory_size() < 10_000);

        let mut writer = writer(1 << 20)?;
        writer.append_block(block);
        assert_eq!(writer.current_bytes(), 2000 * (16 + 1000));
        assert!(writer.held_bytes < 100_000);
        assert!(writer.over_limit());
        assert!(writer.serialize()?.len() > 2_000_000);
        Ok(())
    }
}
