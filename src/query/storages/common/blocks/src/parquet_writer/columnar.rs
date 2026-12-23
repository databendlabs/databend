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

//! Column-oriented streaming single-row-group Parquet writer.
//!
//! Unlike [`super::BlockParquetWriter`] (which receives row-chunks containing all columns at once
//! and keeps one open `ArrowColumnWriter` per leaf until `finish`), [`ColumnarParquetWriter`]
//! receives complete top-level columns **one field at a time** in schema order: each field is
//! configured with its own NDV dictionary heuristics, encoded into compressed Parquet `Bytes`,
//! closed immediately, and dropped before the caller materializes the next column.
//!
//! For wide sidecars (e.g. 400–500 virtual columns on 4+ GiB Variant blocks), peak transient RAM
//! drops from `O(all_uncompressed_columns)` to `O(single_column + compressed_parquet_bytes)` while
//! emitting an identical single-row-group Parquet file.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::FieldRef;
use arrow_schema::Schema;
use bytes::Bytes;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::ColumnId;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_storages_common_table_meta::meta::StatisticsOfColumns;
use databend_storages_common_table_meta::table::TableCompression;
use parquet::arrow::ArrowSchemaConverter;
#[allow(deprecated)]
use parquet::arrow::arrow_writer::get_column_writers;
use parquet::arrow::encode_arrow_schema;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterPropertiesPtr;
use parquet::schema::types::SchemaDescPtr;

use super::SerializedParquet;
use super::block::PARQUET_MAGIC;
use super::block::finish_single_row_group;
use super::block::push_closed_writer;
use super::passthrough::write_single_field_to_writers;
use crate::build_parquet_writer_properties;

/// Options configuring a [`ColumnarParquetWriter`] for a fixed `num_rows` single-row-group file.
pub struct ColumnarParquetOptions {
    pub num_rows: usize,
    pub compression: TableCompression,
    pub enable_dictionary: bool,
    pub metadata: Option<Vec<KeyValue>>,
    pub data_page_rows: Option<usize>,
    pub data_page_bytes: Option<usize>,
    pub string_dictionary_page_size: Option<usize>,
}

/// Encodes a single-row-group Parquet file one top-level [`TableField`] at a time.
pub struct ColumnarParquetWriter {
    table_fields: Vec<TableField>,
    next_column_id: ColumnId,
    arrow_fields: Vec<FieldRef>,
    encoded_arrow_schema: String,
    schema_descr: SchemaDescPtr,
    footer_props: WriterPropertiesPtr,
    options: ColumnarParquetOptions,
    payload: Vec<Bytes>,
    file_offset: i64,
    total_uncompressed: i64,
    column_chunks: Vec<ColumnChunkMetaData>,
    next_field_idx: usize,
    next_leaf_idx: usize,
}

impl ColumnarParquetWriter {
    pub fn try_new(
        table_schema: &TableSchema,
        mut options: ColumnarParquetOptions,
    ) -> Result<Self> {
        let arrow_schema = Schema::from(table_schema);
        let footer_metadata = options.metadata.take();
        let footer_props = Arc::new(build_parquet_writer_properties(
            options.compression,
            options.enable_dictionary,
            None::<&StatisticsOfColumns>,
            footer_metadata,
            options.num_rows,
            table_schema,
            options.data_page_rows,
            options.data_page_bytes,
            options.string_dictionary_page_size,
        ));
        let schema_descr: SchemaDescPtr = Arc::new(
            ArrowSchemaConverter::new()
                .with_coerce_types(footer_props.coerce_types())
                .convert(&arrow_schema)?,
        );
        let num_leaves = schema_descr.num_columns();
        let mut payload = Vec::with_capacity(num_leaves + 2);
        payload.push(Bytes::from_static(PARQUET_MAGIC));

        Ok(Self {
            table_fields: table_schema.fields().clone(),
            next_column_id: table_schema.next_column_id().max(1),
            arrow_fields: arrow_schema.fields().iter().cloned().collect(),
            encoded_arrow_schema: encode_arrow_schema(&arrow_schema),
            schema_descr,
            footer_props,
            options,
            payload,
            file_offset: PARQUET_MAGIC.len() as i64,
            total_uncompressed: 0,
            column_chunks: Vec::with_capacity(num_leaves),
            next_field_idx: 0,
            next_leaf_idx: 0,
        })
    }

    /// Encodes and closes the next top-level field in schema order, dropping `entry` and its
    /// column writers immediately after appending the compressed Parquet pages.
    pub fn write_next_field(
        &mut self,
        entry: BlockEntry,
        stats: Option<&StatisticsOfColumns>,
    ) -> Result<()> {
        if self.next_field_idx >= self.table_fields.len() {
            return Err(ErrorCode::Internal(format!(
                "ColumnarParquetWriter received extra field {} beyond schema len {}",
                self.next_field_idx,
                self.table_fields.len()
            )));
        }
        let field_idx = self.next_field_idx;
        let table_field = self.table_fields[field_idx].clone();
        // Preserve the exact `column_id` (and nested leaf column IDs) assigned by `table_schema`
        // so `stats` NDV lookups and dictionary heuristics match `blocks_to_parquet_with_stats`.
        let single_table_schema = TableSchema::new_from_column_ids(
            vec![table_field],
            BTreeMap::new(),
            self.next_column_id,
        );
        let single_arrow_schema = Arc::new(Schema::new(vec![self.arrow_fields[field_idx].clone()]));
        let single_pq_schema = ArrowSchemaConverter::new()
            .with_coerce_types(self.footer_props.coerce_types())
            .convert(&single_arrow_schema)?;
        let field_props = Arc::new(build_parquet_writer_properties(
            self.options.compression,
            self.options.enable_dictionary,
            stats,
            None,
            self.options.num_rows,
            &single_table_schema,
            self.options.data_page_rows,
            self.options.data_page_bytes,
            self.options.string_dictionary_page_size,
        ));

        #[allow(deprecated)]
        let mut writers =
            get_column_writers(&single_pq_schema, &field_props, &single_arrow_schema)?;
        write_single_field_to_writers(
            &single_arrow_schema,
            &mut writers,
            entry,
            self.options.num_rows,
        )?;
        let leaf_count = writers.len();
        for (local_i, writer) in writers.into_iter().enumerate() {
            self.column_chunks.push(push_closed_writer(
                writer,
                self.schema_descr.column(self.next_leaf_idx + local_i),
                &mut self.payload,
                &mut self.file_offset,
                &mut self.total_uncompressed,
            )?);
        }
        self.next_leaf_idx += leaf_count;
        self.next_field_idx += 1;
        Ok(())
    }

    pub fn finish(self) -> Result<SerializedParquet> {
        if self.next_field_idx != self.table_fields.len() {
            return Err(ErrorCode::Internal(format!(
                "ColumnarParquetWriter finished after {} of {} fields",
                self.next_field_idx,
                self.table_fields.len()
            )));
        }
        if self.next_leaf_idx != self.schema_descr.num_columns() {
            return Err(ErrorCode::Internal(format!(
                "ColumnarParquetWriter wrote {} of {} leaf columns",
                self.next_leaf_idx,
                self.schema_descr.num_columns()
            )));
        }
        finish_single_row_group(
            self.encoded_arrow_schema,
            &self.footer_props,
            self.schema_descr,
            self.column_chunks,
            self.total_uncompressed,
            self.options.num_rows,
            self.payload,
        )
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::Column;
    use databend_common_expression::DataBlock;
    use databend_common_expression::FromData;
    use databend_common_expression::Scalar;
    use databend_common_expression::TableDataType;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::UInt32Type;
    use databend_common_expression::types::VariantType;
    use databend_common_expression::types::array::ArrayColumn;
    use databend_storages_common_table_meta::meta::ColumnStatistics;

    use super::*;
    use crate::blocks_to_parquet_with_stats;
    use crate::parquet_writer::test_util::assert_blocks_eq;
    use crate::parquet_writer::test_util::read_back;
    use crate::parquet_writer::test_util::sample_block;
    use crate::parquet_writer::test_util::sample_schema;

    #[test]
    fn test_columnar_matches_blocks_to_parquet_byte_for_byte_with_ndv_and_nested_maps() {
        let schema = TableSchema::new(vec![
            TableField::new("low_ndv_str", TableDataType::String),
            TableField::new("high_ndv_str", TableDataType::String),
            TableField::new("i32", TableDataType::Number(NumberDataType::Int32)),
            TableField::new(
                "i64_null",
                TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int64))),
            ),
            TableField::new("var", TableDataType::Variant),
            TableField::new(
                "shared_map",
                TableDataType::Map(Box::new(TableDataType::Tuple {
                    fields_name: vec!["key".to_string(), "value".to_string()],
                    fields_type: vec![
                        TableDataType::Number(NumberDataType::UInt32),
                        TableDataType::String,
                    ],
                })),
            ),
        ]);

        let n = 64usize;
        let low_str =
            StringType::from_data((0..n).map(|i| format!("tag-{}", i % 3)).collect::<Vec<_>>());
        let high_str =
            StringType::from_data((0..n).map(|i| format!("uniq-{i:04}")).collect::<Vec<_>>());
        let i32_col = Int32Type::from_data((0..n as i32).collect::<Vec<_>>());
        let i64_null = Int64Type::from_opt_data(
            (0..n)
                .map(|i| (i % 2 == 0).then_some(i as i64 * 10))
                .collect::<Vec<_>>(),
        );
        let var_col = VariantType::from_data(vec![b"\x20\x00".to_vec(); n]);

        let mut offsets = Vec::with_capacity(n + 1);
        offsets.push(0u64);
        for i in 0..n {
            offsets.push((i + 1) as u64);
        }
        let map_col = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![
                UInt32Type::from_data((0..n as u32).map(|i| i % 4).collect::<Vec<_>>()),
                StringType::from_data((0..n).map(|i| format!("mv-{i:04}")).collect::<Vec<_>>()),
            ]),
            offsets.into(),
        )));

        let block = DataBlock::new_from_columns(vec![
            low_str, high_str, i32_col, i64_null, var_col, map_col,
        ]);

        // Populate NDV stats including high-NDV top-level string and high-NDV nested map value leaf!
        let leaf_fields = schema.leaf_fields();
        assert_eq!(leaf_fields.len(), 7);
        let mut stats = StatisticsOfColumns::new();
        stats.insert(
            leaf_fields[0].column_id(),
            ColumnStatistics::new(Scalar::Null, Scalar::Null, 0, 0, Some(3)),
        );
        stats.insert(
            leaf_fields[1].column_id(),
            ColumnStatistics::new(Scalar::Null, Scalar::Null, 0, 0, Some(n as u64)),
        );
        // Nested map value leaf is leaf index 6 (`shared_map` has key=5, value=6).
        stats.insert(
            leaf_fields[6].column_id(),
            ColumnStatistics::new(Scalar::Null, Scalar::Null, 0, 0, Some(n as u64)),
        );

        let custom_kv = vec![KeyValue {
            key: "databend_test_meta".to_string(),
            value: Some("v1".to_string()),
        }];

        let expected = blocks_to_parquet_with_stats(
            &schema,
            vec![block.clone()],
            TableCompression::Zstd,
            true,
            Some(custom_kv.clone()),
            Some(&stats),
            Some(16),
            None,
            Some(1024 * 1024),
        )
        .unwrap();

        let mut writer = ColumnarParquetWriter::try_new(&schema, ColumnarParquetOptions {
            num_rows: n,
            compression: TableCompression::Zstd,
            enable_dictionary: true,
            metadata: Some(custom_kv),
            data_page_rows: Some(16),
            data_page_bytes: None,
            string_dictionary_page_size: Some(1024 * 1024),
        })
        .unwrap();
        for entry in block.columns() {
            writer
                .write_next_field(entry.clone(), Some(&stats))
                .unwrap();
        }
        let actual = writer.finish().unwrap();

        assert_eq!(actual.payload.concat(), expected.payload.concat());
        let (decoded, num_rg) = read_back(actual.payload.concat());
        assert_eq!(num_rg, 1);
        let arrow_schema = Arc::new(Schema::from(&schema));
        assert_eq!(
            DataBlock::concat(&decoded)
                .unwrap()
                .to_record_batch_with_arrow_schema(&arrow_schema)
                .unwrap(),
            block
                .to_record_batch_with_arrow_schema(&arrow_schema)
                .unwrap()
        );
    }

    #[test]
    fn test_columnar_zero_rows_and_incomplete_write_checks() {
        let schema = sample_schema();
        let empty_block = sample_block().slice(0..0);

        let mut writer = ColumnarParquetWriter::try_new(&schema, ColumnarParquetOptions {
            num_rows: 0,
            compression: TableCompression::Zstd,
            enable_dictionary: true,
            metadata: None,
            data_page_rows: None,
            data_page_bytes: None,
            string_dictionary_page_size: None,
        })
        .unwrap();
        for entry in empty_block.columns() {
            writer.write_next_field(entry.clone(), None).unwrap();
        }
        let serialized = writer.finish().unwrap();
        assert_eq!(serialized.metadata.num_row_groups(), 1);
        assert_eq!(serialized.metadata.file_metadata().num_rows(), 0);
        let (blocks, _) = read_back(serialized.payload.concat());
        if !blocks.is_empty() {
            assert_blocks_eq(&empty_block, &DataBlock::concat(&blocks).unwrap());
        }

        // Finishing early before writing all declared fields must return an error.
        let mut partial = ColumnarParquetWriter::try_new(&schema, ColumnarParquetOptions {
            num_rows: 3,
            compression: TableCompression::Zstd,
            enable_dictionary: true,
            metadata: None,
            data_page_rows: None,
            data_page_bytes: None,
            string_dictionary_page_size: None,
        })
        .unwrap();
        partial
            .write_next_field(sample_block().columns()[0].clone(), None)
            .unwrap();
        assert!(partial.finish().is_err());
    }

    #[test]
    fn test_columnar_wide_types_extension_types_and_oversized_batch_split() {
        use databend_common_expression::types::BitmapType;
        use databend_common_expression::types::GeometryType;
        use parquet::file::reader::FileReader;
        use parquet::file::reader::SerializedFileReader;

        use crate::MAX_BATCH_MEMORY_SIZE;
        use crate::parquet_writer::test_util::wide_block;
        use crate::parquet_writer::test_util::wide_schema;

        // 1. All wide leaf types (bool, f64, decimal128, date, timestamp, binary, map, tuple)
        // must serialize byte-identically to `blocks_to_parquet_with_stats`.
        let w_schema = wide_schema();
        let w_block = DataBlock::concat(&[wide_block(), wide_block()]).unwrap();
        let expected_wide = blocks_to_parquet_with_stats(
            &w_schema,
            vec![w_block.clone()],
            TableCompression::Zstd,
            true,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap();
        let mut w_writer = ColumnarParquetWriter::try_new(&w_schema, ColumnarParquetOptions {
            num_rows: w_block.num_rows(),
            compression: TableCompression::Zstd,
            enable_dictionary: true,
            metadata: None,
            data_page_rows: None,
            data_page_bytes: None,
            string_dictionary_page_size: None,
        })
        .unwrap();
        for entry in w_block.columns() {
            w_writer.write_next_field(entry.clone(), None).unwrap();
        }
        assert_eq!(
            w_writer.finish().unwrap().payload.concat(),
            expected_wide.payload.concat()
        );

        // 2. Extension types (`Variant`, `Bitmap`, `Geometry`, `Nullable(Variant)`) preserve
        // `ARROW:schema` extension metadata and disable dictionary on Variant leaves.
        let ext_schema = TableSchema::new(vec![
            TableField::new("v", TableDataType::Variant),
            TableField::new("bm", TableDataType::Bitmap),
            TableField::new("geo", TableDataType::Geometry),
            TableField::new(
                "v_null",
                TableDataType::Nullable(Box::new(TableDataType::Variant)),
            ),
        ]);
        let ext_block = DataBlock::new_from_columns(vec![
            VariantType::from_data(vec![b"\x20\x00".to_vec(), b"\x40\x01".to_vec()]),
            BitmapType::from_data(vec![b"\x01\x02".to_vec(), b"\x03".to_vec()]),
            GeometryType::from_data(vec![b"\x00\x00\x00".to_vec(), b"\xff".to_vec()]),
            VariantType::from_opt_data(vec![Some(b"\x10".to_vec()), None]),
        ]);
        let expected_ext = blocks_to_parquet_with_stats(
            &ext_schema,
            vec![ext_block.clone()],
            TableCompression::Zstd,
            true,
            None,
            None,
            None,
            None,
            None,
        )
        .unwrap();
        let mut ext_writer = ColumnarParquetWriter::try_new(&ext_schema, ColumnarParquetOptions {
            num_rows: 2,
            compression: TableCompression::Zstd,
            enable_dictionary: true,
            metadata: None,
            data_page_rows: None,
            data_page_bytes: None,
            string_dictionary_page_size: None,
        })
        .unwrap();
        for entry in ext_block.columns() {
            ext_writer.write_next_field(entry.clone(), None).unwrap();
        }
        assert_eq!(
            ext_writer.finish().unwrap().payload.concat(),
            expected_ext.payload.concat()
        );

        // 3. Single column exceeding `MAX_BATCH_MEMORY_SIZE` (64 MiB) splits into multiple pages
        // cleanly without overflowing Parquet page bounds and round-trips intact.
        let big_schema = TableSchema::new(vec![TableField::new("s", TableDataType::String)]);
        let big_values: Vec<String> = (0..96).map(|i| format!("{i:08}").repeat(1 << 17)).collect();
        let big_entry = BlockEntry::Column(StringType::from_data(big_values.clone()));
        let mut big_writer = ColumnarParquetWriter::try_new(&big_schema, ColumnarParquetOptions {
            num_rows: big_values.len(),
            compression: TableCompression::None,
            enable_dictionary: false,
            metadata: None,
            data_page_rows: None,
            data_page_bytes: None,
            string_dictionary_page_size: None,
        })
        .unwrap();
        big_writer.write_next_field(big_entry, None).unwrap();
        let big_out = big_writer.finish().unwrap();
        assert!(big_out.len() > MAX_BATCH_MEMORY_SIZE);
        let raw = Bytes::from(big_out.payload.concat());
        let reader = SerializedFileReader::new(raw.clone()).unwrap();
        let mut page_reader = reader
            .get_row_group(0)
            .unwrap()
            .get_column_page_reader(0)
            .unwrap();
        let mut pages = 0;
        while page_reader.get_next_page().unwrap().is_some() {
            pages += 1;
        }
        assert!(pages > 1, "expected oversized column to split across pages");
        let (decoded, _) = read_back(raw.to_vec());
        let got = DataBlock::concat(&decoded).unwrap();
        assert_eq!(
            got.columns()[0].to_column(),
            StringType::from_data(big_values)
        );
    }
}
