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

//! This module implements [`RowGroup`] trait from [`parquet_rs`], does not depend on other modules in our codebase.

use std::collections::HashMap;
use std::sync::Arc;

use databend_storages_common_io::BufferReader;
use opendal::Buffer;
use parquet::arrow::arrow_reader::RowGroups;
use parquet::basic::Compression;
use parquet::column::page::Page;
use parquet::column::page::PageIterator;
use parquet::column::page::PageReader;
use parquet::errors::Result as ParquetResult;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::metadata::FileMetaData;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::serialized_reader::SerializedPageReader;
use parquet::schema::types::SchemaDescPtr;

use super::page_header::all_pages_dictionary_encoded;
use super::page_header::dictionary_len;
use super::page_locations::InMemorySinglePageReader;
use super::page_locations::non_repeated_page_locations;

pub struct RowGroupImplBuilder<'a> {
    num_rows: usize,
    column_chunks: HashMap<usize, Buffer>,
    column_chunk_metadatas: HashMap<usize, ColumnChunkMetaData>,
    empty_column_metadatas: Option<&'a [ColumnChunkMetaData]>,
    schema_descriptor: &'a SchemaDescPtr,
    compression: Compression,
}

impl<'a> RowGroupImplBuilder<'a> {
    pub fn new(
        num_rows: usize,
        schema_descriptor: &'a SchemaDescPtr,
        compression: Compression,
    ) -> Self {
        Self {
            num_rows,
            column_chunks: HashMap::new(),
            column_chunk_metadatas: HashMap::new(),
            empty_column_metadatas: None,
            schema_descriptor,
            compression,
        }
    }

    pub fn with_empty_metadatas(mut self, empty: &'a [ColumnChunkMetaData]) -> Self {
        self.empty_column_metadatas = Some(empty);
        self
    }

    pub fn add_column_chunk(&mut self, dfs_id: usize, column_chunk: Buffer) {
        self.add_column_chunk_with_compression(dfs_id, column_chunk, self.compression);
    }

    /// Adds a column chunk compressed with its own codec, for chunks of one row group that
    /// come from files written with different codecs.
    pub fn add_column_chunk_with_compression(
        &mut self,
        dfs_id: usize,
        column_chunk: Buffer,
        compression: Compression,
    ) {
        let column_chunk_metadata =
            ColumnChunkMetaData::builder(self.schema_descriptor.column(dfs_id))
                .set_compression(compression)
                .set_data_page_offset(0)
                .set_total_compressed_size(column_chunk.len() as i64)
                .build()
                .unwrap();
        self.column_chunk_metadatas
            .insert(dfs_id, column_chunk_metadata);
        self.column_chunks.insert(dfs_id, column_chunk);
    }

    /// Check the encoding and optional dictionary size limit in one pass over the page headers.
    pub fn can_read_dictionary(&self, dfs_id: usize, max_len: Option<u64>) -> bool {
        self.column_chunks
            .get(&dfs_id)
            .is_some_and(|chunk| match max_len {
                Some(0) => false,
                Some(max) => dictionary_len(chunk).is_some_and(|len| len > 0 && len as u64 <= max),
                None => all_pages_dictionary_encoded(chunk),
            })
    }

    pub fn build(self) -> RowGroupImpl {
        let schema_descriptor = self.schema_descriptor.clone();
        let column_metadata = if let Some(empty) = self.empty_column_metadatas
            && empty.len() == schema_descriptor.num_columns()
        {
            let mut cols = empty.to_vec();
            for (&dfs_id, meta) in &self.column_chunk_metadatas {
                cols[dfs_id] = meta.clone();
            }
            cols
        } else {
            (0..schema_descriptor.num_columns())
                .map(|dfs_id| {
                    self.column_chunk_metadatas
                        .get(&dfs_id)
                        .cloned()
                        .unwrap_or_else(|| {
                            ColumnChunkMetaData::builder(self.schema_descriptor.column(dfs_id))
                                .set_compression(self.compression)
                                .set_data_page_offset(0)
                                .set_total_compressed_size(0)
                                .build()
                                .unwrap()
                        })
                })
                .collect()
        };
        let row_group = RowGroupMetaData::builder(schema_descriptor.clone())
            .set_num_rows(self.num_rows as i64)
            .set_column_metadata(column_metadata)
            .build()
            .unwrap();
        RowGroupImpl {
            num_rows: self.num_rows,
            column_chunks: self.column_chunks,
            column_chunk_metadatas: self.column_chunk_metadatas,
            in_memory_pages: HashMap::new(),
            parquet_meta: ParquetMetaData::new(
                FileMetaData::new(0, self.num_rows as i64, None, None, schema_descriptor, None),
                vec![row_group],
            ),
        }
    }

    pub fn build_single_in_memory_page(self, dfs_id: usize, page: Page) -> RowGroupImpl {
        let mut rg = self.build();
        rg.in_memory_pages.insert(dfs_id, page);
        rg
    }
}

// A single row group
pub struct RowGroupImpl {
    num_rows: usize,
    column_chunks: HashMap<usize, Buffer>,
    column_chunk_metadatas: HashMap<usize, ColumnChunkMetaData>,
    in_memory_pages: HashMap<usize, Page>,
    parquet_meta: ParquetMetaData,
}

impl RowGroups for RowGroupImpl {
    /// Get the number of rows in this collection
    fn num_rows(&self) -> usize {
        self.num_rows
    }

    /// Returns a [`PageIterator`] for the column chunk with the given leaf column index
    fn column_chunks(&self, i: usize) -> ParquetResult<Box<dyn PageIterator>> {
        if let Some(page) = self.in_memory_pages.get(&i) {
            let page_reader: Box<dyn PageReader> =
                Box::new(InMemorySinglePageReader::new(page.clone(), self.num_rows));
            return Ok(Box::new(PageIteratorImpl {
                reader: Some(Ok(page_reader)),
            }));
        }
        let raw_chunk = self.column_chunks.get(&i).unwrap();
        let column_chunk = Arc::new(BufferReader(raw_chunk.clone()));
        let column_chunk_meta = self.column_chunk_metadatas.get(&i).unwrap();
        let page_locations = (column_chunk_meta.column_descr().max_rep_level() == 0)
            .then(|| non_repeated_page_locations(raw_chunk, self.num_rows))
            .flatten();
        let page_reader = Box::new(SerializedPageReader::new(
            column_chunk,
            column_chunk_meta,
            self.num_rows(),
            page_locations,
        )?);

        Ok(Box::new(PageIteratorImpl {
            reader: Some(Ok(page_reader)),
        }))
    }

    fn row_groups(&self) -> Box<dyn Iterator<Item = &RowGroupMetaData> + '_> {
        Box::new(self.parquet_meta.row_groups().iter())
    }

    fn metadata(&self) -> &databend_storages_common_cache::ParquetMetaData {
        &self.parquet_meta
    }
}

struct PageIteratorImpl {
    reader: Option<ParquetResult<Box<dyn PageReader>>>,
}

impl Iterator for PageIteratorImpl {
    type Item = ParquetResult<Box<dyn PageReader>>;

    fn next(&mut self) -> Option<Self::Item> {
        self.reader.take()
    }
}

impl PageIterator for PageIteratorImpl {}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use opendal::Buffer;
    use parquet::arrow::arrow_reader::RowGroups;
    use parquet::basic::Compression;
    use parquet::basic::Repetition;
    use parquet::basic::Type as PhysicalType;
    use parquet::schema::types::SchemaDescPtr;
    use parquet::schema::types::SchemaDescriptor;
    use parquet::schema::types::Type;

    use super::RowGroupImplBuilder;

    fn test_schema() -> SchemaDescPtr {
        let fields = vec![
            Arc::new(
                Type::primitive_type_builder("c0", PhysicalType::INT32)
                    .with_repetition(Repetition::OPTIONAL)
                    .build()
                    .unwrap(),
            ),
            Arc::new(
                Type::primitive_type_builder("c1", PhysicalType::INT32)
                    .with_repetition(Repetition::OPTIONAL)
                    .build()
                    .unwrap(),
            ),
            Arc::new(
                Type::primitive_type_builder("c2", PhysicalType::INT32)
                    .with_repetition(Repetition::OPTIONAL)
                    .build()
                    .unwrap(),
            ),
        ];
        let schema = Type::group_type_builder("schema")
            .with_fields(fields)
            .build()
            .unwrap();
        Arc::new(SchemaDescriptor::new(Arc::new(schema)))
    }

    #[test]
    fn test_build_sparse_projection_row_group_metadata() {
        let schema = test_schema();
        let mut builder = RowGroupImplBuilder::new(1, &schema, Compression::UNCOMPRESSED);
        builder.add_column_chunk(2, Buffer::from(vec![1_u8, 2, 3, 4]));

        let row_group = builder.build();
        let metadata = row_group.row_groups().next().unwrap();

        assert_eq!(metadata.columns().len(), schema.num_columns());
        assert_eq!(metadata.column(2).compressed_size(), 4);
        assert_eq!(metadata.column(0).compressed_size(), 0);
        assert_eq!(metadata.column(1).compressed_size(), 0);
    }
}
