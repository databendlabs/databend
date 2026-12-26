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
//! Unlike [`super::ParquetFileWriter`] (which receives row-chunks containing all columns at once
//! and keeps one open `ArrowColumnWriter` per leaf until `finish`), [`ColumnarParquetWriter`]
//! receives complete top-level columns **one field at a time** in schema order: each field is
//! configured with its own NDV dictionary heuristics, encoded into compressed Parquet `Bytes`,
//! closed immediately, and dropped before the caller materializes the next column.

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

use super::LeafPageLayout;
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
    /// Ends a data page of every leaf each `page_rows` rows, and captures the page layout in
    /// [`SerializedParquet::page_layout`], to address the rows of granules of that size.
    pub page_rows: Option<usize>,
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
    page_layout: Option<Vec<LeafPageLayout>>,
}

impl ColumnarParquetWriter {
    pub fn try_new(
        table_schema: &TableSchema,
        mut options: ColumnarParquetOptions,
    ) -> Result<Self> {
        if options.page_rows == Some(0) {
            return Err(ErrorCode::BadArguments(
                "ColumnarParquetWriter page rows must be positive",
            ));
        }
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
            payload,
            file_offset: PARQUET_MAGIC.len() as i64,
            total_uncompressed: 0,
            column_chunks: Vec::with_capacity(num_leaves),
            next_field_idx: 0,
            next_leaf_idx: 0,
            page_layout: options.page_rows.map(|_| Vec::with_capacity(num_leaves)),
            options,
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
        let single_table_schema = TableSchema::new_from_column_ids(
            vec![self.table_fields[field_idx].clone()],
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
        match self.options.page_rows {
            None => write_single_field_to_writers(
                &single_arrow_schema,
                &mut writers,
                entry,
                self.options.num_rows,
            )?,
            Some(page_rows) => {
                let mut start = 0;
                while start < self.options.num_rows {
                    let end = (start + page_rows).min(self.options.num_rows);
                    write_single_field_to_writers(
                        &single_arrow_schema,
                        &mut writers,
                        entry.slice(start..end),
                        end - start,
                    )?;
                    for writer in &mut writers {
                        writer.flush_data_page()?;
                    }
                    start = end;
                }
            }
        }
        let leaf_count = writers.len();
        for (local_i, writer) in writers.into_iter().enumerate() {
            self.column_chunks.push(push_closed_writer(
                writer,
                self.schema_descr.column(self.next_leaf_idx + local_i),
                &mut self.payload,
                &mut self.file_offset,
                &mut self.total_uncompressed,
                self.page_layout.as_mut(),
            )?);
        }
        self.next_leaf_idx += leaf_count;
        self.next_field_idx += 1;
        Ok(())
    }

    pub fn finish(self) -> Result<SerializedParquet> {
        if self.next_field_idx != self.table_fields.len()
            || self.next_leaf_idx != self.schema_descr.num_columns()
        {
            return Err(ErrorCode::Internal(format!(
                "ColumnarParquetWriter finished after {}/{} fields ({}/{} leaves)",
                self.next_field_idx,
                self.table_fields.len(),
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
            self.page_layout,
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
    use databend_common_expression::types::BitmapType;
    use databend_common_expression::types::GeometryType;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::UInt32Type;
    use databend_common_expression::types::VariantType;
    use databend_common_expression::types::array::ArrayColumn;
    use databend_storages_common_table_meta::meta::ColumnStatistics;
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;

    use super::*;
    use crate::MAX_BATCH_MEMORY_SIZE;
    use crate::blocks_to_parquet_with_stats;
    use crate::parquet_writer::test_util::assert_blocks_eq;
    use crate::parquet_writer::test_util::read_back;
    use crate::parquet_writer::test_util::sample_block;
    use crate::parquet_writer::test_util::sample_schema;
    use crate::parquet_writer::test_util::wide_block;
    use crate::parquet_writer::test_util::wide_schema;

    fn assert_byte_parity(
        schema: &TableSchema,
        block: &DataBlock,
        stats: Option<&StatisticsOfColumns>,
        kv: Option<Vec<KeyValue>>,
        page_rows: Option<usize>,
    ) {
        let expected = blocks_to_parquet_with_stats(
            schema,
            vec![block.clone()],
            TableCompression::Zstd,
            true,
            kv.clone(),
            stats,
            page_rows,
            None,
            Some(1024 * 1024),
        )
        .unwrap();
        let mut writer = ColumnarParquetWriter::try_new(schema, ColumnarParquetOptions {
            num_rows: block.num_rows(),
            compression: TableCompression::Zstd,
            enable_dictionary: true,
            metadata: kv,
            data_page_rows: page_rows,
            data_page_bytes: None,
            string_dictionary_page_size: Some(1024 * 1024),
            page_rows: None,
        })
        .unwrap();
        for entry in block.columns() {
            writer.write_next_field(entry.clone(), stats).unwrap();
        }
        let actual = writer.finish().unwrap();
        assert_eq!(actual.payload.concat(), expected.payload.concat());
    }

    #[test]
    fn test_columnar_byte_parity_ndv_extensions_and_oversized_pages() {
        // 1. NDV dictionary gating across top-level String, Variant, and nested Map value leaves.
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
        let map_col = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![
                UInt32Type::from_data((0..n as u32).map(|i| i % 4).collect::<Vec<_>>()),
                StringType::from_data((0..n).map(|i| format!("mv-{i:04}")).collect::<Vec<_>>()),
            ]),
            (0..=n as u64).collect::<Vec<_>>().into(),
        )));
        let block = DataBlock::new_from_columns(vec![
            StringType::from_data((0..n).map(|i| format!("tag-{}", i % 3)).collect::<Vec<_>>()),
            StringType::from_data((0..n).map(|i| format!("uniq-{i:04}")).collect::<Vec<_>>()),
            Int32Type::from_data((0..n as i32).collect::<Vec<_>>()),
            Int64Type::from_opt_data(
                (0..n)
                    .map(|i| (i % 2 == 0).then_some(i as i64))
                    .collect::<Vec<_>>(),
            ),
            VariantType::from_data(vec![b"\x20\x00".to_vec(); n]),
            map_col,
        ]);
        let leaves = schema.leaf_fields();
        let mut stats = StatisticsOfColumns::new();
        for (leaf_idx, ndv) in [(0, 3), (1, n as u64), (6, n as u64)] {
            stats.insert(
                leaves[leaf_idx].column_id(),
                ColumnStatistics::new(Scalar::Null, Scalar::Null, 0, 0, Some(ndv)),
            );
        }
        let kv = vec![KeyValue {
            key: "databend_test_meta".to_string(),
            value: Some("v1".to_string()),
        }];
        assert_byte_parity(&schema, &block, Some(&stats), Some(kv), Some(16));

        // 2. Wide types and extension types (`Variant`, `Bitmap`, `Geometry`).
        assert_byte_parity(
            &wide_schema(),
            &DataBlock::concat(&[wide_block(), wide_block()]).unwrap(),
            None,
            None,
            None,
        );
        let ext_schema = TableSchema::new(vec![
            TableField::new("v", TableDataType::Variant),
            TableField::new("bm", TableDataType::Bitmap),
            TableField::new("geo", TableDataType::Geometry),
            TableField::new(
                "vn",
                TableDataType::Nullable(Box::new(TableDataType::Variant)),
            ),
        ]);
        let ext_block = DataBlock::new_from_columns(vec![
            VariantType::from_data(vec![b"\x20\x00".to_vec(), b"\x40\x01".to_vec()]),
            BitmapType::from_data(vec![b"\x01\x02".to_vec(), b"\x03".to_vec()]),
            GeometryType::from_data(vec![b"\x00\x00\x00".to_vec(), b"\xff".to_vec()]),
            VariantType::from_opt_data(vec![Some(b"\x10".to_vec()), None]),
        ]);
        assert_byte_parity(&ext_schema, &ext_block, None, None, None);

        // 3. Zero-row round-trip and incomplete/extra field error checks.
        let s_schema = sample_schema();
        let empty = sample_block().slice(0..0);
        let mut zero_w = ColumnarParquetWriter::try_new(&s_schema, ColumnarParquetOptions {
            num_rows: 0,
            compression: TableCompression::Zstd,
            enable_dictionary: true,
            metadata: None,
            data_page_rows: None,
            data_page_bytes: None,
            string_dictionary_page_size: None,
            page_rows: None,
        })
        .unwrap();
        for entry in empty.columns() {
            zero_w.write_next_field(entry.clone(), None).unwrap();
        }
        assert!(
            zero_w
                .write_next_field(empty.columns()[0].clone(), None)
                .is_err()
        );
        let zero_out = zero_w.finish().unwrap();
        assert_eq!(zero_out.metadata.file_metadata().num_rows(), 0);
        let (decoded_zero, _) = read_back(zero_out.payload.concat());
        if !decoded_zero.is_empty() {
            assert_blocks_eq(&empty, &DataBlock::concat(&decoded_zero).unwrap());
        }

        let mut partial = ColumnarParquetWriter::try_new(&s_schema, ColumnarParquetOptions {
            num_rows: 3,
            compression: TableCompression::Zstd,
            enable_dictionary: true,
            metadata: None,
            data_page_rows: None,
            data_page_bytes: None,
            string_dictionary_page_size: None,
            page_rows: None,
        })
        .unwrap();
        partial
            .write_next_field(sample_block().columns()[0].clone(), None)
            .unwrap();
        assert!(partial.finish().is_err());

        // 4. Single column exceeding `MAX_BATCH_MEMORY_SIZE` splits across multiple pages cleanly.
        let big_schema = TableSchema::new(vec![TableField::new("s", TableDataType::String)]);
        let big_values: Vec<String> = (0..96).map(|i| format!("{i:08}").repeat(1 << 17)).collect();
        let mut big_w = ColumnarParquetWriter::try_new(&big_schema, ColumnarParquetOptions {
            num_rows: big_values.len(),
            compression: TableCompression::None,
            enable_dictionary: false,
            metadata: None,
            data_page_rows: None,
            data_page_bytes: None,
            string_dictionary_page_size: None,
            page_rows: None,
        })
        .unwrap();
        big_w
            .write_next_field(
                BlockEntry::Column(StringType::from_data(big_values.clone())),
                None,
            )
            .unwrap();
        let big_out = big_w.finish().unwrap();
        assert!(big_out.len() > MAX_BATCH_MEMORY_SIZE);
        let raw = Bytes::from(big_out.payload.concat());
        let mut page_reader = SerializedFileReader::new(raw.clone())
            .unwrap()
            .get_row_group(0)
            .unwrap()
            .get_column_page_reader(0)
            .unwrap();
        let mut pages = 0;
        while page_reader.get_next_page().unwrap().is_some() {
            pages += 1;
        }
        assert!(pages > 1);
        let (decoded_big, _) = read_back(raw.to_vec());
        assert_eq!(
            DataBlock::concat(&decoded_big).unwrap().columns()[0].to_column(),
            StringType::from_data(big_values)
        );
    }
}
