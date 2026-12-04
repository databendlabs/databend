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

use std::sync::Arc;

use bytes::Bytes;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::arrow::ArrowResultExt;
use databend_common_metrics::storage::metrics_inc_block_index_read_bytes;
use databend_storages_common_cache::CacheKind;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::DiskCachedStorage;
use databend_storages_common_cache::MemCache;
use databend_storages_common_cache::kinds::bloom;
use databend_storages_common_index::filters::Filter;
use databend_storages_common_index::filters::FilterImpl;
use databend_storages_common_table_meta::meta::SingleColumnMeta;
use opendal::Operator;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReader;
use parquet::arrow::parquet_to_arrow_field_levels;
use parquet::basic::Compression as ParquetCompression;
use parquet::schema::types::SchemaDescPtr;

use super::BloomIndexColumnOrdinal;
use crate::io::FuseCaches;
use crate::io::read::block::parquet::RowGroupImplBuilder;

/// Load the filter of a given bloom index column. Also
/// - generates the proper cache key
/// - takes cares of getting the correct cache instance from [CacheManager]
pub struct BloomColumnFilterReader {
    cache: MemCache<Arc<FilterImpl>>,
    loader: BloomFilterLoader,
    index_path: String,
}

impl BloomColumnFilterReader {
    /// Cache key of the filter of `filter_name` inside the index file at `index_path`.
    pub fn cache_key(index_path: &str, filter_name: &str) -> String {
        format!("{index_path}-{filter_name}")
    }

    pub fn new(
        index_path: String,
        column_ordinal: BloomIndexColumnOrdinal,
        filter_name: &str,
        column_chunk_meta: &SingleColumnMeta,
        operator: Operator,
        schema_desc: SchemaDescPtr,
        policy: CachePolicy,
    ) -> Self {
        let cache_key = Self::cache_key(&index_path, filter_name);

        let SingleColumnMeta {
            offset,
            len,
            num_values,
        } = column_chunk_meta;

        let loader = BloomFilterLoader {
            cache_key,
            storage: DiskCachedStorage::new(operator),
            offset: *offset,
            len: *len,
            num_values: *num_values,
            schema_desc,
            column_ordinal,
        };

        BloomColumnFilterReader {
            cache: FuseCaches::instance().bloom_filters.with_policy(policy),
            loader,
            index_path,
        }
    }

    #[async_backtrace::framed]
    pub async fn read(&self, whole_file: Option<&Arc<Bytes>>) -> Result<Arc<FilterImpl>> {
        let cache_key = &self.loader.cache_key;
        if let Some(item) = self.cache.lookup(cache_key) {
            return Ok(Arc::clone(&item));
        }

        let filter = if let Some(data) = whole_file {
            self.loader.load_from_source(data.as_ref())?
        } else {
            self.loader.load(&self.index_path, &self.cache).await?
        };
        Ok(Arc::clone(&self.cache.fill(cache_key, Arc::new(filter))))
    }
}

/// Loader that fetch range of the target object with customized cache key
pub struct BloomFilterLoader {
    pub offset: u64,
    pub len: u64,
    pub num_values: u64,
    pub schema_desc: SchemaDescPtr,
    pub column_ordinal: BloomIndexColumnOrdinal,
    pub cache_key: String,
    pub storage: DiskCachedStorage,
}

impl BloomFilterLoader {
    /// The filter's column chunk is a unit of the disk cache.
    #[async_backtrace::framed]
    async fn load(&self, path: &str, cache: &MemCache<Arc<FilterImpl>>) -> Result<FilterImpl> {
        let range = self.offset..self.offset + self.len;
        let chunk = self
            .storage
            .read(
                CacheKind::of::<bloom::Filter>(),
                path,
                Some(range),
                cache.policy().disk,
            )
            .await?;
        self.decode_filter(chunk)
    }

    fn load_from_source(&self, data: &Bytes) -> Result<FilterImpl> {
        let chunk = data.slice(self.offset as usize..(self.offset + self.len) as usize);
        self.decode_filter(chunk)
    }

    fn decode_filter(&self, chunk: Bytes) -> Result<FilterImpl> {
        let mut builder = RowGroupImplBuilder::new(
            self.num_values as usize,
            &self.schema_desc,
            ParquetCompression::UNCOMPRESSED,
        );
        builder.add_column_chunk(self.column_ordinal.as_parquet_leaf_index(), chunk.into());
        let row_group = Box::new(builder.build());
        let field_levels = parquet_to_arrow_field_levels(
            self.schema_desc.as_ref(),
            ProjectionMask::leaves(&self.schema_desc, vec![
                self.column_ordinal.as_parquet_leaf_index(),
            ]),
            None,
        )
        .map_err(ErrorCode::from_std_error)?;
        let mut record_reader = ParquetRecordBatchReader::try_new_with_row_groups(
            &field_levels,
            row_group.as_ref(),
            self.num_values as usize,
            None,
        )
        .map_err(ErrorCode::from_std_error)?;
        let record = record_reader.next().unwrap().map_arrow_err()?;
        assert!(record_reader.next().is_none());
        let bloom_filter_binary = record.column(0).clone();
        let col = Column::from_arrow_rs(
            bloom_filter_binary,
            &databend_common_expression::types::DataType::Binary,
        )?;
        let filter_bytes = col
            .as_binary()
            .expect("load bloom filter raw data as binary failed")
            .index(0)
            .unwrap();
        metrics_inc_block_index_read_bytes(filter_bytes.len() as u64);
        let (filter, _size) = FilterImpl::from_bytes(filter_bytes)?;
        Ok(filter)
    }
}
