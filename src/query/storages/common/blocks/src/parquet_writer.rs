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

//! Streaming single-row-group Parquet writers.
//!
//! Built on the low-level `parquet` API (exposed by the datafuse-extras arrow-rs fork) so the
//! serialized payload is a list of `Bytes` ([`SerializedParquet::payload`]) that the fuse write
//! path forwards straight to opendal with no consolidation copy. Three writers are provided:
//!
//! - [`BulkParquetFileWriter`] (leaf-oriented, low-level — see the `bulk` module): drive it
//!   leaf by leaf; each `write` encodes an `ArrowLeafColumn` straight into the open leaf's page
//!   writer, flushing pages to the sink as they fill — no per-column chunk buffer. The
//!   vertical-merge path drives this directly, leaf-for-leaf against the reader.
//! - [`ColumnarParquetWriter`] (column-oriented, see the `columnar` module): receives one
//!   top-level column at a time for a fixed row count and encodes it into its leaves.
//! - [`ParquetFileWriter`] (row-oriented, high-level — see the `block` module): receives
//!   `DataBlock`s and encodes+compresses each immediately into one column writer per leaf, so
//!   buffered memory is the compressed pages rather than the raw blocks; at `finish` it
//!   assembles the file from the closed column chunks with no data copy.
//!
//! All are restricted to a single row group.
//!
//! NOTE: the leaf-value dispatch and the `ArrowColumnChunk::into_parts` accessor are reused from
//! arrow-rs via the fork's public API. Keep in sync with the pinned fork rev.

mod block;
mod bulk;
mod columnar;
mod passthrough;

use bytes::Bytes;
use parquet::file::metadata::ParquetMetaData;

pub use self::block::ParquetFileWriter;
pub use self::bulk::BlockingWrite;
pub use self::bulk::BulkParquetFileWriter;
pub use self::bulk::BulkParquetLeafWriter;
pub use self::bulk::DEFAULT_CHUNK_SIZE;
pub use self::bulk::MemoryBlockingWrite;
pub use self::columnar::ColumnarParquetOptions;
pub use self::columnar::ColumnarParquetWriter;
pub use self::passthrough::ParquetAssemblePlan;
pub use self::passthrough::PreEncodedColumnChunk;
pub use self::passthrough::SingleLeafEncoder;
pub use self::passthrough::assemble_parquet_with_passthrough;
pub use self::passthrough::assemble_parquet_with_passthrough_plan;

/// Result of finishing a [`BulkParquetFileWriter`] / [`ParquetFileWriter`]: the serialized
/// single-row-group Parquet bytes plus the file metadata.
///
/// `payload` is a list of chunks rather than one `Vec<u8>`: the fuse write path forwards it
/// straight to opendal (`Buffer::from(Vec<Bytes>)`) with no consolidation copy. Callers that
/// genuinely need one contiguous buffer should concat the chunks themselves (e.g.
/// `payload.concat()`) rather than relying on a helper, so the copy stays explicit at the call
/// site.
pub struct SerializedParquet {
    pub payload: Vec<Bytes>,
    pub metadata: ParquetMetaData,
    /// Per-leaf page layout (absolute byte offsets), in parquet leaf order. Populated only when
    /// the writer was asked to capture it (see [`ParquetFileWriter::enable_page_layout`]); `None`
    /// otherwise so the common write path pays nothing. Used to build the sparse granule index that
    /// maps cluster-key granules to physical page byte ranges.
    pub page_layout: Option<Vec<LeafPageLayout>>,
}

/// Physical page layout of one parquet leaf column, with all offsets already remapped to
/// absolute file positions. Used to compute the byte range of a run of granules at read time.
#[derive(Debug, Clone)]
pub struct LeafPageLayout {
    /// Absolute byte range `(offset, len)` of the dictionary page, if the chunk is
    /// dictionary-encoded. The read path must always fetch this to decode any data page.
    pub dict_page: Option<(u64, u64)>,
    /// Absolute end offset of this column chunk's pages (start of the next chunk / footer region
    /// for the last column). Bounds the last granule's data range.
    pub chunk_end: u64,
    /// Data pages in write order; each carries the row index of its first row (within the row
    /// group) and its absolute start offset. Pages whose `first_row_index` is a multiple of the
    /// index granularity are granule boundaries; interior pages are size-driven auto-splits.
    pub data_pages: Vec<DataPageOffset>,
}

#[derive(Debug, Clone, Copy)]
pub struct DataPageOffset {
    pub first_row_index: u64,
    pub offset: u64,
}

impl SerializedParquet {
    /// Total byte length of the serialized parquet across all chunks.
    pub fn len(&self) -> usize {
        self.payload.iter().map(|c| c.len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.payload.iter().all(|c| c.is_empty())
    }
}

/// Shared test fixtures for writer unit tests.
#[cfg(test)]
pub(crate) mod test_util {
    use std::sync::Arc;

    use arrow_schema::Schema;
    use bytes::Bytes;
    use databend_common_expression::Column;
    use databend_common_expression::DataBlock;
    use databend_common_expression::DataSchema;
    use databend_common_expression::FromData;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::types::ArgType;
    use databend_common_expression::types::BinaryType;
    use databend_common_expression::types::BooleanType;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::DateType;
    use databend_common_expression::types::Decimal128Type;
    use databend_common_expression::types::Float64Type;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::TimestampType;
    use databend_common_expression::types::array::ArrayColumn;
    use databend_common_expression::types::array::ArrayColumnBuilder;
    use databend_common_expression::types::decimal::DecimalDataType;
    use databend_common_expression::types::decimal::DecimalSize;
    use databend_storages_common_table_meta::table::TableCompression;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::file::properties::WriterPropertiesPtr;

    use crate::build_parquet_writer_properties;

    // A wide schema covering byte-array (String), primitive (Int32/Int64), nullable, and
    // nested list (Array) leaves — exercising both encoder kinds and nested leaf ordering.
    pub fn sample_schema() -> TableSchema {
        TableSchema::new(vec![
            TableField::new("s", TableDataType::String),
            TableField::new("i32", TableDataType::Number(NumberDataType::Int32)),
            TableField::new(
                "i64_null",
                TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int64))),
            ),
            TableField::new(
                "arr",
                TableDataType::Array(Box::new(TableDataType::Number(NumberDataType::Int32))),
            ),
            TableField::new(
                "s_null",
                TableDataType::Nullable(Box::new(TableDataType::String)),
            ),
        ])
    }

    pub fn sample_block() -> DataBlock {
        let mut array_builder = ArrayColumnBuilder::<Int32Type>::with_capacity(3, 3, &[]);
        {
            let mut arrays = array_builder.as_mut();
            arrays.put_item(1);
            arrays.put_item(2);
            arrays.commit_row();
            arrays.put_item(3);
            arrays.commit_row();
            arrays.push_default();
        }
        let array_column = Column::Array(Box::new(
            array_builder
                .build()
                .upcast(&DataType::Array(Int32Type::data_type().into())),
        ));

        DataBlock::new_from_columns(vec![
            StringType::from_data(vec!["alpha", "beta", "gamma"]),
            Int32Type::from_data(vec![10, 20, 30]),
            Int64Type::from_opt_data(vec![Some(100), None, Some(300)]),
            array_column,
            StringType::from_opt_data(vec![Some("x"), None, Some("z")]),
        ])
    }

    // A wide schema covering many leaf types and both encoder kinds: bool, float, decimal,
    // date, timestamp, binary (byte-array), string, nested array, map, tuple (struct).
    pub fn wide_schema() -> TableSchema {
        TableSchema::new(vec![
            TableField::new("b", TableDataType::Boolean),
            TableField::new("f64", TableDataType::Number(NumberDataType::Float64)),
            TableField::new(
                "dec",
                TableDataType::Decimal(DecimalDataType::Decimal128(
                    DecimalSize::new(20, 4).unwrap(),
                )),
            ),
            TableField::new("date", TableDataType::Date),
            TableField::new("ts", TableDataType::Timestamp),
            TableField::new("bin", TableDataType::Binary),
            TableField::new(
                "map",
                TableDataType::Map(Box::new(TableDataType::Tuple {
                    fields_name: vec!["key".to_string(), "value".to_string()],
                    fields_type: vec![TableDataType::String, TableDataType::String],
                })),
            ),
            TableField::new("tup", TableDataType::Tuple {
                fields_name: vec!["a".to_string(), "b".to_string()],
                fields_type: vec![
                    TableDataType::Number(NumberDataType::Int32),
                    TableDataType::String,
                ],
            }),
        ])
    }

    pub fn wide_block() -> DataBlock {
        let map = Column::Map(Box::new(ArrayColumn::new(
            Column::Tuple(vec![
                StringType::from_data(vec!["k1", "k2", "k3"]),
                StringType::from_data(vec!["v1", "v2", "v3"]),
            ]),
            vec![0_u64, 1, 2, 3].into(),
        )));
        let tup = Column::Tuple(vec![
            Int32Type::from_data(vec![1, 2, 3]),
            StringType::from_data(vec!["t1", "t2", "t3"]),
        ]);

        DataBlock::new_from_columns(vec![
            BooleanType::from_data(vec![true, false, true]),
            Float64Type::from_data(vec![1.5, 2.5, 3.5]),
            Decimal128Type::from_data_with_size(
                vec![12345i128, -67890, 0],
                Some(DecimalSize::new(20, 4).unwrap()),
            ),
            DateType::from_data(vec![18000, 18001, 18002]),
            TimestampType::from_data(vec![1_600_000_000_000_000, 1_600_000_001_000_000, 0]),
            BinaryType::from_data(vec![
                b"\x00\x01".as_slice(),
                b"ab".as_slice(),
                b"".as_slice(),
            ]),
            map,
            tup,
        ])
    }

    pub fn props(schema: &TableSchema) -> WriterPropertiesPtr {
        Arc::new(build_parquet_writer_properties(
            TableCompression::Zstd,
            true,
            None::<&databend_storages_common_table_meta::meta::StatisticsOfColumns>,
            None,
            0,
            schema,
            None,
            None,
            None,
        ))
    }

    /// Like [`props`] but caps each data page at `data_page_rows` rows, so a column chunk with
    /// more rows than that is split across multiple pages. Used to verify that a standard
    /// parquet reader can walk a multi-page column chunk written without an OffsetIndex.
    pub fn props_with_data_page_rows(
        schema: &TableSchema,
        data_page_rows: usize,
    ) -> WriterPropertiesPtr {
        Arc::new(build_parquet_writer_properties(
            TableCompression::Zstd,
            true,
            None::<&databend_storages_common_table_meta::meta::StatisticsOfColumns>,
            None,
            0,
            schema,
            Some(data_page_rows),
            None,
            None,
        ))
    }

    pub fn read_back(bytes: Vec<u8>) -> (Vec<DataBlock>, usize) {
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
            .unwrap()
            .with_batch_size(usize::MAX);
        let num_row_groups = reader.metadata().num_row_groups();
        let mut reader = reader.build().unwrap();
        let mut blocks = Vec::new();
        for batch in reader.by_ref() {
            let batch = batch.unwrap();
            let table_schema: TableSchema = batch.schema().as_ref().try_into().unwrap();
            let data_schema = DataSchema::from(&table_schema);
            blocks.push(DataBlock::from_record_batch(&data_schema, &batch).unwrap());
        }
        (blocks, num_row_groups)
    }

    pub fn assert_blocks_eq(expected: &DataBlock, actual: &DataBlock) {
        assert_eq!(expected.num_rows(), actual.num_rows());
        assert_eq!(expected.num_columns(), actual.num_columns());
        for (e, a) in expected.columns().iter().zip(actual.columns()) {
            assert_eq!(e.to_column(), a.to_column());
        }
    }

    /// Drive the low-level leaf API directly: for each top-level field, leaf-expand its column
    /// from every block, then write each leaf (fed all fragments) and close it. Shared by the
    /// low-level writer's tests and the cross-writer equality test.
    pub fn bulk_write_blocks(
        arrow_schema: Arc<Schema>,
        props: WriterPropertiesPtr,
        blocks: &[DataBlock],
    ) -> (Vec<u8>, parquet::file::metadata::ParquetMetaData) {
        use arrow_array::ArrayRef;
        use parquet::arrow::arrow_writer::compute_leaves;

        use super::BulkParquetFileWriter;

        let mut writer = BulkParquetFileWriter::new(arrow_schema.clone(), props).unwrap();
        for (field_idx, field) in arrow_schema.fields().iter().enumerate() {
            let leaves_per_fragment: Vec<_> = blocks
                .iter()
                .map(|block| {
                    let array = ArrayRef::from(&block.get_by_offset(field_idx).to_column());
                    compute_leaves(field, &array).unwrap()
                })
                .collect();
            let num_leaves = leaves_per_fragment[0].len();
            for leaf_idx in 0..num_leaves {
                let mut leaf = writer.next_leaf().unwrap();
                for fragment in &leaves_per_fragment {
                    leaf.write(&fragment[leaf_idx]).unwrap();
                }
                writer = leaf.finish().unwrap();
            }
        }
        let (metadata, sink) = writer.finish().unwrap();
        (sink.into_chunks().concat(), metadata)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::Schema;
    use databend_common_expression::DataBlock;

    use super::test_util::assert_blocks_eq;
    use super::test_util::bulk_write_blocks;
    use super::test_util::props;
    use super::test_util::props_with_data_page_rows;
    use super::test_util::read_back;
    use super::test_util::sample_block;
    use super::test_util::sample_schema;
    use super::*;

    // Low-level manual page flushing must define boundaries independently of writer row limits.
    #[test]
    fn test_bulk_manual_page_flush() {
        use arrow_array::ArrayRef;
        use databend_common_expression::FromData;
        use databend_common_expression::TableDataType;
        use databend_common_expression::TableField;
        use databend_common_expression::TableSchema;
        use databend_common_expression::types::Int64Type;
        use databend_common_expression::types::NumberDataType;
        use parquet::arrow::arrow_writer::compute_leaves;

        let schema = TableSchema::new(vec![TableField::new(
            "i",
            TableDataType::Number(NumberDataType::Int64),
        )]);
        let arrow_schema = Arc::new(Schema::from(&schema));
        // Default properties have no one-row page limit: the explicit flush calls below must be what
        // creates the three pages.
        let writer = BulkParquetFileWriter::new(arrow_schema.clone(), props(&schema)).unwrap();
        let mut leaf_writer = writer.next_leaf().unwrap();
        for value in [10i64, 20, 30] {
            let column = Int64Type::from_data(vec![value]);
            let array = ArrayRef::from(&column);
            let leaves = compute_leaves(&arrow_schema.fields()[0], &array).unwrap();
            assert_eq!(leaves.len(), 1);
            leaf_writer.write(&leaves[0]).unwrap();
            leaf_writer.flush_page().unwrap();
        }
        let writer = leaf_writer.finish().unwrap();
        let (metadata, sink) = writer.finish().unwrap();

        let pages = metadata.offset_index().unwrap()[0][0].page_locations();
        assert_eq!(pages.len(), 3);
        assert_eq!(pages[0].first_row_index, 0);
        assert_eq!(pages[1].first_row_index, 1);
        assert_eq!(pages[2].first_row_index, 2);

        let bytes = sink.into_chunks().concat();
        let (blocks, _) = read_back(bytes);
        let got = DataBlock::concat(&blocks).unwrap();
        assert_eq!(
            got.get_by_offset(0).to_column(),
            Int64Type::from_data(vec![10i64, 20, 30])
        );
    }

    // Finishing before all schema leaves have been written must fail rather than emit a malformed
    // row group.
    #[test]
    fn test_bulk_finish_requires_all_leaves() {
        let schema = sample_schema();
        let arrow_schema = Arc::new(Schema::from(&schema));
        let writer = BulkParquetFileWriter::new(arrow_schema, props(&schema)).unwrap();
        let error = match writer.finish() {
            Ok(_) => panic!("finishing an incomplete parquet file must fail"),
            Err(error) => error,
        };
        assert!(error.message().contains("cannot finish parquet file"));
    }

    // Both writers must produce semantically identical files: same decoded data when read back.
    #[test]
    fn test_both_writers_produce_equal_data() {
        let schema = sample_schema();
        let arrow_schema = Arc::new(Schema::from(&schema));

        let mut buffered = ParquetFileWriter::new(arrow_schema.clone(), props(&schema));
        buffered.write_block(sample_block()).unwrap();
        buffered.write_block(sample_block()).unwrap();
        let buffered_bytes = buffered.finish().unwrap().payload.concat();

        let blocks = [sample_block(), sample_block()];
        let (streaming_bytes, _) = bulk_write_blocks(arrow_schema, props(&schema), &blocks);

        let (buffered_blocks, _) = read_back(buffered_bytes);
        let (streaming_blocks, _) = read_back(streaming_bytes);
        let buffered_data = DataBlock::concat(&buffered_blocks).unwrap();
        let streaming_data = DataBlock::concat(&streaming_blocks).unwrap();
        assert_blocks_eq(&buffered_data, &streaming_data);
    }

    // Low-level leaf API roundtrips on its own.
    #[test]
    fn test_bulk_block_parquet_writer_roundtrip() {
        let schema = sample_schema();
        let arrow_schema = Arc::new(Schema::from(&schema));
        let blocks = [sample_block(), sample_block()];

        let (bytes, meta) = bulk_write_blocks(arrow_schema, props(&schema), &blocks);

        assert_eq!(meta.num_row_groups(), 1);
        let (read_blocks, num_rg) = read_back(bytes);
        assert_eq!(num_rg, 1);
        let got = DataBlock::concat(&read_blocks).unwrap();
        let expected = DataBlock::concat(&[sample_block(), sample_block()]).unwrap();
        assert_blocks_eq(&expected, &got);
    }

    // The low-level leaf writer goes through `SerializedFileWriter`, which (unlike the
    // hand-assembled high-level `ParquetFileWriter`) DOES emit an OffsetIndex. Either way a
    // column chunk split across many pages must read back correctly through a standard parquet
    // reader. This covers the low-level path's multi-page behavior.
    #[test]
    fn test_bulk_multi_page_chunk_reads_back() {
        use databend_common_expression::FromData;
        use databend_common_expression::TableDataType;
        use databend_common_expression::TableField;
        use databend_common_expression::TableSchema;
        use databend_common_expression::types::Int64Type;
        use databend_common_expression::types::NumberDataType;
        use databend_common_expression::types::StringType;
        use parquet::file::reader::FileReader;
        use parquet::file::reader::SerializedFileReader;

        let schema = TableSchema::new(vec![
            TableField::new("i", TableDataType::Number(NumberDataType::Int64)),
            TableField::new("s", TableDataType::String),
        ]);
        let arrow_schema = Arc::new(Schema::from(&schema));

        // 5000 rows, capped at 100 rows/page. Must exceed the column writer's 1024
        // `write_batch_size` several times over to reliably span multiple pages.
        let n = 5000i64;
        let block = DataBlock::new_from_columns(vec![
            Int64Type::from_data((0..n).collect::<Vec<_>>()),
            StringType::from_data((0..n).map(|i| format!("row-{i}")).collect::<Vec<_>>()),
        ]);

        let blocks = [block.clone()];
        let (bytes, meta) = bulk_write_blocks(
            arrow_schema,
            props_with_data_page_rows(&schema, 100),
            &blocks,
        );
        assert_eq!(meta.num_row_groups(), 1);
        assert!(
            meta.offset_index().is_some(),
            "BulkParquetFileWriter goes through SerializedFileWriter and keeps the OffsetIndex"
        );

        let reader = SerializedFileReader::new(bytes::Bytes::from(bytes.clone())).unwrap();
        let rg = reader.get_row_group(0).unwrap();
        for col in 0..2 {
            let mut pages = 0;
            let mut page_reader = rg.get_column_page_reader(col).unwrap();
            while page_reader.get_next_page().unwrap().is_some() {
                pages += 1;
            }
            assert!(
                pages > 2,
                "column {col} should span several pages, got {pages}"
            );
        }

        let (read_blocks, num_rg) = read_back(bytes);
        assert_eq!(num_rg, 1);
        let got = DataBlock::concat(&read_blocks).unwrap();
        assert_eq!(got.num_rows(), n as usize);
        assert_blocks_eq(&block, &got);
    }

    // The low-level writer must embed `ARROW:schema` (like `ArrowWriter`), so a reader that
    // reconstructs types purely from the file's own schema recovers Databend extension-backed
    // types (Variant, Bitmap, Geometry) instead of seeing plain LargeBinary.
    #[test]
    fn test_bulk_embeds_arrow_schema_for_extension_types() {
        use databend_common_expression::FromData;
        use databend_common_expression::TableDataType;
        use databend_common_expression::TableField;
        use databend_common_expression::TableSchema;
        use databend_common_expression::types::BitmapType;
        use databend_common_expression::types::GeometryType;
        use databend_common_expression::types::VariantType;
        use parquet::arrow::ARROW_SCHEMA_META_KEY;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let schema = TableSchema::new(vec![
            TableField::new("v", TableDataType::Variant),
            TableField::new("bm", TableDataType::Bitmap),
            TableField::new("geo", TableDataType::Geometry),
            TableField::new(
                "v_null",
                TableDataType::Nullable(Box::new(TableDataType::Variant)),
            ),
        ]);
        let arrow_schema = Arc::new(Schema::from(&schema));

        let block = DataBlock::new_from_columns(vec![
            VariantType::from_data(vec![b"\x20\x00".to_vec(), b"\x40\x01".to_vec()]),
            BitmapType::from_data(vec![b"\x01\x02".to_vec(), b"\x03".to_vec()]),
            GeometryType::from_data(vec![b"\x00\x00".to_vec(), b"\xff".to_vec()]),
            VariantType::from_opt_data(vec![Some(b"\x10".to_vec()), None]),
        ]);

        let (bytes, _) = bulk_write_blocks(arrow_schema, props(&schema), &[block]);

        // The footer must carry `ARROW:schema`, and a reader rebuilding its schema purely from
        // the file must recover the exact extension types.
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes.clone())).unwrap();
        assert!(
            builder
                .metadata()
                .file_metadata()
                .key_value_metadata()
                .unwrap()
                .iter()
                .any(|kv| kv.key == ARROW_SCHEMA_META_KEY),
            "BulkParquetFileWriter must embed ARROW:schema"
        );
        let recovered: TableSchema = builder.schema().as_ref().try_into().unwrap();
        assert_eq!(recovered.fields()[0].data_type(), &TableDataType::Variant);
        assert_eq!(recovered.fields()[1].data_type(), &TableDataType::Bitmap);
        assert_eq!(recovered.fields()[2].data_type(), &TableDataType::Geometry);
        assert_eq!(
            recovered.fields()[3].data_type(),
            &TableDataType::Nullable(Box::new(TableDataType::Variant))
        );
    }
}
