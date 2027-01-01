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

//! Page-header `PageLocation` indexing for skipping untouched V1/V2 Parquet data pages under sparse
//! `RowSelection`, plus single-page in-memory [`PageReader`] for zero-re-decompression page probes.

use opendal::Buffer;
use parquet::column::page::Page;
use parquet::column::page::PageMetadata;
use parquet::column::page::PageReader;
use parquet::errors::Result as ParquetResult;
use parquet::file::page_index::offset_index::PageLocation;

use super::page_header::DATA_PAGE;
use super::page_header::DATA_PAGE_V2;
use super::page_header::DICTIONARY_PAGE;
use super::page_header::chunk_parts;
use super::page_header::pages;

/// Scans Thrift page headers of a non-repeated column chunk (`max_rep_level == 0`) to build
/// [`PageLocation`]s when multiple data pages exist, enabling `SerializedPageReader` to skip
/// untouched V1 and V2 data pages under sparse `RowSelection`s without decompressing them.
pub(super) fn non_repeated_page_locations(
    chunk: &Buffer,
    total_rows: usize,
) -> Option<Vec<PageLocation>> {
    let parts = chunk_parts(chunk);
    let parsed = pages(&parts)?;
    if parsed.len() <= 1 {
        return None;
    }
    let mut locations = Vec::with_capacity(parsed.len());
    let (mut start, mut row_start) = (0usize, 0usize);
    for (idx, p) in parsed.iter().enumerate() {
        if idx == 0 && p.header.page_type == DICTIONARY_PAGE {
            start = p.data.end;
            continue;
        }
        let rows = match p.header.page_type {
            DATA_PAGE_V2 => {
                let nr = p.header.num_rows?;
                if p.header.num_values.is_some_and(|nv| nv != nr) {
                    return None;
                }
                nr
            }
            DATA_PAGE => p.header.num_values?,
            _ => return None,
        };
        let compressed_page_size = i32::try_from(p.data.end.checked_sub(start)?).ok()?;
        locations.push(PageLocation {
            offset: start as i64,
            compressed_page_size,
            first_row_index: row_start as i64,
        });
        row_start = row_start.checked_add(rows)?;
        start = p.data.end;
    }
    (locations.len() > 1 && start == chunk.len() && row_start == total_rows).then_some(locations)
}

pub(super) struct InMemorySinglePageReader {
    page: Option<Page>,
    num_rows: usize,
}

impl InMemorySinglePageReader {
    pub(super) fn new(page: Page, num_rows: usize) -> Self {
        Self {
            page: Some(page),
            num_rows,
        }
    }
}

impl Iterator for InMemorySinglePageReader {
    type Item = ParquetResult<Page>;

    fn next(&mut self) -> Option<Self::Item> {
        self.get_next_page().transpose()
    }
}

impl PageReader for InMemorySinglePageReader {
    fn get_next_page(&mut self) -> ParquetResult<Option<Page>> {
        Ok(self.page.take())
    }

    fn peek_next_page(&mut self) -> ParquetResult<Option<PageMetadata>> {
        Ok(self.page.as_ref().map(|p| PageMetadata {
            num_rows: Some(self.num_rows),
            num_levels: Some(p.num_values() as usize),
            is_dict: p.is_dictionary_page(),
        }))
    }

    fn skip_next_page(&mut self) -> ParquetResult<()> {
        self.page = None;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::Array;
    use arrow_array::Int32Array;
    use arrow_array::RecordBatch;
    use arrow_schema::DataType as ArrowDataType;
    use arrow_schema::Field;
    use arrow_schema::Schema;
    use bytes::Bytes;
    use opendal::Buffer;
    use parquet::arrow::ArrowSchemaConverter;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::ProjectionMask;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReader;
    use parquet::arrow::arrow_reader::RowSelection;
    use parquet::arrow::parquet_to_arrow_field_levels;
    use parquet::basic::Compression;
    use parquet::file::metadata::ParquetMetaDataReader;
    use parquet::file::properties::WriterProperties;
    use parquet::file::properties::WriterVersion;

    use super::non_repeated_page_locations;
    use crate::io::read::block::parquet::RowGroupImplBuilder;

    #[test]
    fn test_non_repeated_page_locations_v1_and_v2_row_selection() {
        let arrow_schema = Arc::new(Schema::new(vec![Field::new(
            "c0",
            ArrowDataType::Int32,
            true,
        )]));
        let pq_schema = Arc::new(ArrowSchemaConverter::new().convert(&arrow_schema).unwrap());
        let values: Vec<Option<i32>> = (0..1200).map(|i| (i % 7 != 0).then_some(i * 10)).collect();
        let batch = RecordBatch::try_new(arrow_schema.clone(), vec![Arc::new(Int32Array::from(
            values.clone(),
        ))])
        .unwrap();

        for (ver, dict) in [
            (WriterVersion::PARQUET_1_0, false),
            (WriterVersion::PARQUET_1_0, true),
            (WriterVersion::PARQUET_2_0, false),
            (WriterVersion::PARQUET_2_0, true),
        ] {
            let props = WriterProperties::builder()
                .set_writer_version(ver)
                .set_dictionary_enabled(dict)
                .set_compression(Compression::ZSTD(Default::default()))
                .set_data_page_row_count_limit(200)
                .set_write_batch_size(100)
                .build();
            let mut buf = Vec::new();
            let mut writer =
                ArrowWriter::try_new(&mut buf, arrow_schema.clone(), Some(props)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();

            let raw = Bytes::from(buf);
            let meta = ParquetMetaDataReader::new().parse_and_finish(&raw).unwrap();
            let (off, len) = meta.row_group(0).column(0).byte_range();
            let chunk = Buffer::from(raw.slice(off as usize..(off + len) as usize));
            let locs = non_repeated_page_locations(&chunk, 1200).unwrap();
            assert!(locs.len() >= 2);
            if dict {
                assert!(locs[0].offset > 0);
            } else {
                assert_eq!(locs[0].offset, 0);
            }

            let mut rg_builder =
                RowGroupImplBuilder::new(1200, &pq_schema, Compression::ZSTD(Default::default()));
            rg_builder.add_column_chunk(0, chunk);
            let rg = rg_builder.build();
            let levels = parquet_to_arrow_field_levels(
                &pq_schema,
                ProjectionMask::leaves(&pq_schema, [0]),
                Some(arrow_schema.fields()),
            )
            .unwrap();
            let picked = [5usize, 601, 1198];
            let sel =
                RowSelection::from_consecutive_ranges(picked.into_iter().map(|r| r..r + 1), 1200);
            let out = ParquetRecordBatchReader::try_new_with_row_groups(&levels, &rg, 3, Some(sel))
                .unwrap()
                .next()
                .unwrap()
                .unwrap();
            let arr = out.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
            for (idx, &row) in picked.iter().enumerate() {
                let got = (!arr.is_null(idx)).then(|| arr.value(idx));
                assert_eq!(got, values[row], "ver={ver:?} dict={dict} row={row}");
            }
        }
    }
}
