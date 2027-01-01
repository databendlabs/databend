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

use std::collections::BTreeMap;
use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;

use arrow::datatypes::Field;
use arrow::datatypes::Fields;
use arrow::datatypes::Schema;
use bytes::Bytes;
use databend_common_base::runtime::GlobalIORuntime;
use databend_common_base::runtime::Runtime;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_storages_common_cache::CacheKind;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::DiskCachedStorage;
use databend_storages_common_cache::kinds::bloom;
use databend_storages_common_index::BloomIndexMeta;
use databend_storages_common_index::filters::FilterImpl;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::SingleColumnMeta;
use futures_util::future::try_join_all;
use opendal::Operator;
use parquet::arrow::ArrowSchemaConverter;
use parquet::file::metadata::ParquetMetaDataReader;
use parquet::schema::types::SchemaDescPtr;

use crate::index::filters::BlockBloomFilterIndexVersion;
use crate::index::filters::BlockFilter;
use crate::io::FuseCaches;
use crate::io::IndexMetaReader;
use crate::io::read::bloom::column_filter_reader::BloomColumnFilterReader;

/// Position of a column inside one bloom index file (`BloomIndexMeta::columns`).
///
/// This is an ordinal into the index file's own column list, not a table `ColumnId`: the
/// list only contains the indexed columns, in the order the index writer emitted them.
/// It is deliberately not convertible from/to `ColumnId` or `usize` implicitly; reading it
/// back as a parquet leaf index is the one place where the raw value is needed.
#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct BloomIndexColumnOrdinal(usize);

impl BloomIndexColumnOrdinal {
    pub(crate) const fn new(ordinal: usize) -> Self {
        Self(ordinal)
    }

    /// The parquet leaf index of this column in the bloom index file.
    pub(crate) const fn as_parquet_leaf_index(self) -> usize {
        self.0
    }
}

#[async_trait::async_trait]
pub trait BloomBlockFilterReader {
    async fn read_block_filter(
        &self,
        dal: Operator,
        settings: &ReadSettings,
        columns: &[String],
        index_length: u64,
        policy: CachePolicy,
    ) -> Result<BlockFilter>;
}

#[async_trait::async_trait]
impl BloomBlockFilterReader for Location {
    // NOTE that the `columns` will be de-duplicated first,
    // and the filters contained by the returned `BlockFilter` may not order by `columns`
    #[async_backtrace::framed]
    async fn read_block_filter(
        &self,
        dal: Operator,
        settings: &ReadSettings,
        columns: &[String],
        index_length: u64,
        policy: CachePolicy,
    ) -> Result<BlockFilter> {
        let (path, ver) = &self;
        let index_version = BlockBloomFilterIndexVersion::try_from(*ver)?;
        match index_version {
            BlockBloomFilterIndexVersion::V2(_)
            | BlockBloomFilterIndexVersion::V3(_)
            | BlockBloomFilterIndexVersion::V4(_) => {
                let res = load_bloom_filter_by_columns(
                    dal,
                    settings,
                    columns,
                    path,
                    index_length,
                    policy,
                )
                .await?;
                Ok(res)
            }
        }
    }
}

/// load index column data
#[fastrace::trace]
pub async fn load_bloom_filter_by_columns<'a>(
    dal: Operator,
    settings: &ReadSettings,
    column_needed: &'a [String],
    index_path: &'a str,
    index_length: u64,
    policy: CachePolicy,
) -> Result<BlockFilter> {
    // 0. Fast path: every requested filter is already cached. Serving them
    // straight from the filter cache needs neither the index meta nor the
    // index file, so a miss in the (count bounded) meta cache does not turn
    // into a remote read of the index file on every query.
    if let Some(block_filter) = load_cached_bloom_filters(index_path, column_needed, policy) {
        return Ok(block_filter);
    }

    let whole_file =
        prepare_bloom_index_read_source(&dal, settings, index_path, index_length, policy).await?;

    // 1. load index meta
    let bloom_index_meta = load_index_meta(
        dal.clone(),
        index_path,
        index_length,
        whole_file.as_ref(),
        policy,
    )
    .await?;

    // 2. filter out columns that needed and exist in the index
    // 2.1 dedup the columns
    let column_needed: HashSet<&String> = HashSet::from_iter(column_needed);
    // 2.2 collects the column metas and their column ids
    let index_column_chunk_metas = &bloom_index_meta.columns;
    let mut col_metas = BTreeMap::new();
    for column_name in column_needed {
        for (idx, (name, column_meta)) in index_column_chunk_metas.iter().enumerate() {
            if name == column_name {
                col_metas.insert(BloomIndexColumnOrdinal::new(idx), (name, column_meta));
                break;
            }
        }
    }

    // 3. load filters
    let whole_file = match whole_file {
        Some(whole_file) => Some(whole_file),
        None => {
            let names = col_metas.values().map(|(name, _)| name.as_str());
            let storage = DiskCachedStorage::new(dal.clone());
            cached_whole_file(&storage, index_path, names, policy).await?
        }
    };
    let bloom_index_fields: Vec<_> = bloom_index_meta
        .columns
        .iter()
        .map(|col| Field::new(col.0.clone(), arrow::datatypes::DataType::Binary, false))
        .collect();
    let bloom_index_schema = Schema::new(Fields::from(bloom_index_fields));
    let bloom_index_schema_desc =
        Arc::new(ArrowSchemaConverter::new().convert(&bloom_index_schema)?);

    let futs = col_metas
        .iter()
        .map(|(idx, (name, col_chunk_meta))| {
            load_column_bloom_filter(
                *idx,
                name,
                col_chunk_meta,
                index_path,
                &dal,
                bloom_index_schema_desc.clone(),
                whole_file.as_ref(),
                policy,
            )
        })
        .collect::<Vec<_>>();

    let filters = try_join_all(futs).await?.into_iter().collect();

    // 4. build index schema
    let fields = col_metas
        .iter()
        .map(|(_, (name, _col_chunk_mea))| TableField::new(name, TableDataType::Binary))
        .collect();

    let filter_schema = TableSchema::new(fields);

    Ok(BlockFilter {
        filter_schema: Arc::new(filter_schema),
        filters,
    })
}

/// Returns the requested filters when all of them are present in the
/// in-memory tier of the bloom filter cache, `None` otherwise (including when
/// the cache is disabled).
///
/// The lookups follow `policy`: when it does not read the memory cache, every
/// lookup misses and the request takes the full load path. Only the memory
/// cache is probed; this runs on the caller's thread and does no I/O.
///
/// The returned filters keep the order of `column_needed` with duplicates
/// removed, so callers that rewrite the index (e.g. ngram index refresh) get
/// a deterministic column order.
///
/// A column that carries no filter in this index is never cached, so such a
/// request falls through to the full load path, which keeps the behaviour of
/// silently omitting it. As a consequence, a block whose index skipped one of
/// the requested columns never takes this fast path: the bloom index builder
/// emits no filter for a column with fewer than 2 distinct values in the
/// block (e.g. constant or all-NULL) or for an over-long string column, while
/// the pruner still asks for it by the table schema.
fn load_cached_bloom_filters(
    index_path: &str,
    column_needed: &[String],
    policy: CachePolicy,
) -> Option<BlockFilter> {
    if column_needed.is_empty() {
        return None;
    }
    let cache = FuseCaches::instance().bloom_filters.with_policy(policy);
    let mut seen = HashSet::with_capacity(column_needed.len());
    let mut fields = Vec::with_capacity(column_needed.len());
    let mut filters = Vec::with_capacity(column_needed.len());
    for name in column_needed {
        if !seen.insert(name) {
            continue;
        }
        let filter = cache.lookup(&BloomColumnFilterReader::cache_key(index_path, name))?;
        fields.push(TableField::new(name, TableDataType::Binary));
        filters.push(Arc::clone(&filter));
    }
    Some(BlockFilter {
        filter_schema: Arc::new(TableSchema::new(fields)),
        filters,
    })
}

/// Loads bytes and index of the given column.
/// read data from cache, or populate cache items if possible
#[fastrace::trace]
async fn load_column_bloom_filter<'a>(
    column_ordinal: BloomIndexColumnOrdinal,
    filter_name: &str,
    col_chunk_meta: &'a SingleColumnMeta,
    index_path: &'a str,
    dal: &'a Operator,
    bloom_index_schema_desc: SchemaDescPtr,
    whole_file: Option<&Arc<Bytes>>,
    policy: CachePolicy,
) -> Result<Arc<FilterImpl>> {
    let storage_runtime = GlobalIORuntime::instance();
    let bytes = {
        let column_data_reader = BloomColumnFilterReader::new(
            index_path.to_owned(),
            column_ordinal,
            filter_name,
            col_chunk_meta,
            dal.clone(),
            bloom_index_schema_desc,
            policy,
        );
        let whole_file = whole_file.cloned();
        async move { column_data_reader.read(whole_file.as_ref()).await }
    }
    .execute_in_runtime(&storage_runtime)
    .await??;
    Ok(bytes)
}

/// Loads index meta data
/// read data from cache, or populate cache items if possible
#[fastrace::trace]
pub async fn load_index_meta(
    dal: Operator,
    path: &str,
    length: u64,
    whole_file: Option<&Arc<Bytes>>,
    policy: CachePolicy,
) -> Result<Arc<BloomIndexMeta>> {
    let cache = FuseCaches::instance().index_metas.bloom.with_policy(policy);
    if let Some(whole_file) = whole_file {
        let meta = load_index_meta_from_bytes(whole_file)?;
        return Ok(Arc::clone(&cache.fill(path, Arc::new(meta))));
    }

    let key = (path.to_owned(), Some(length));
    async move {
        let reader = IndexMetaReader::<BloomIndexMeta>::new(dal);
        let meta = cache.get(&reader, key).await?;
        Ok(Arc::clone(&meta))
    }
    .execute_in_runtime(&GlobalIORuntime::instance())
    .await?
}

/// A small index file whose footer is not cached yet is read whole, as one unit of the disk
/// cache: its footer and filters come from these bytes.
async fn prepare_bloom_index_read_source(
    dal: &Operator,
    settings: &ReadSettings,
    path: &str,
    index_length: u64,
    policy: CachePolicy,
) -> Result<Option<Arc<Bytes>>> {
    let storage = DiskCachedStorage::new(dal.clone());
    if should_read_whole_bloom_index(path, settings, index_length, &storage, policy) {
        let data = storage
            .read(CacheKind::of::<bloom::Filter>(), path, None, policy.disk)
            .await?;
        return Ok(Some(Arc::new(data)));
    }

    Ok(None)
}

/// Whether to read the index file whole: it is small, its footer is not in memory, and the
/// disk cache can keep it whole, as a filter unit, or keeps no footer either. Read whole, the
/// footer is not read through the meta pool, which would then never serve it. With the footer
/// in memory, see `cached_whole_file`.
fn should_read_whole_bloom_index(
    path: &str,
    settings: &ReadSettings,
    index_length: u64,
    storage: &DiskCachedStorage,
    policy: CachePolicy,
) -> bool {
    if index_length > settings.parquet_fast_read_bytes {
        return false;
    }
    if policy.memory.reads() && FuseCaches::instance().index_metas.bloom.contains(path) {
        return false;
    }
    let fill = policy.disk;
    storage.admits(CacheKind::of::<bloom::Filter>(), index_length, fill)
        || !storage.uses_disk(CacheKind::of::<bloom::IndexMeta>(), fill)
}

/// With the footer in memory: the whole file, when a filter of `names` misses memory and the
/// disk cache holds the file whole, as a cold read left it. Its filters are not on disk by range,
/// so range reads would go to storage. Filters all in memory need no read at all.
async fn cached_whole_file<'a>(
    storage: &DiskCachedStorage,
    path: &str,
    mut names: impl Iterator<Item = &'a str>,
    policy: CachePolicy,
) -> Result<Option<Arc<Bytes>>> {
    let filters = &FuseCaches::instance().bloom_filters;
    let in_memory =
        |name: &str| policy.memory.reads() && filters.contains(&format!("{path}-{name}"));
    if names.all(in_memory) {
        return Ok(None);
    }
    let kind = CacheKind::of::<bloom::Filter>();
    if !storage.holds(kind, path, None, policy.disk) {
        return Ok(None);
    }
    let bytes = storage.read(kind, path, None, policy.disk).await?;
    Ok(Some(Arc::new(bytes)))
}

fn load_index_meta_from_bytes(data: &Bytes) -> Result<BloomIndexMeta> {
    const HEADER_SIZE: usize = 4;
    const FOOTER_SIZE: usize = 8;
    const PARQUET_MAGIC: [u8; 4] = *b"PAR1";

    if data.len() < HEADER_SIZE + FOOTER_SIZE {
        return Err(ErrorCode::StorageOther(
            "read bloom index meta failed, A parquet file must contain a header and footer with at least 12 bytes"
                .to_string(),
        ));
    }

    if data[data.len() - PARQUET_MAGIC.len()..] != PARQUET_MAGIC {
        return Err(ErrorCode::StorageOther(
            "read bloom index meta failed, Invalid Parquet file. Corrupt footer".to_string(),
        ));
    }

    let metadata_len = i32::from_le_bytes(data[data.len() - 8..data.len() - 4].try_into().unwrap());
    let metadata_len: u64 = metadata_len.try_into()?;
    let footer_len = FOOTER_SIZE as u64 + metadata_len;
    if footer_len > data.len() as u64 {
        return Err(ErrorCode::StorageOther(
            "read bloom index meta failed, The footer size must be smaller or equal to the file's size"
                .to_string(),
        ));
    }

    let remaining = data.len() - footer_len as usize;
    let parquet_meta = ParquetMetaDataReader::decode_metadata(&data[remaining..])
        .map_err(|err| ErrorCode::StorageOther(format!("read bloom index meta failed, {err}")))?;
    BloomIndexMeta::try_from(parquet_meta)
}

#[async_trait::async_trait]
trait InRuntime
where Self: Future
{
    async fn execute_in_runtime(self, runtime: &Runtime) -> Result<Self::Output>;
}

#[async_trait::async_trait]
impl<T> InRuntime for T
where
    T: Future + Send + 'static,
    T::Output: Send + 'static,
{
    #[async_backtrace::framed]
    async fn execute_in_runtime(self, runtime: &Runtime) -> Result<T::Output> {
        runtime
            .spawn(self)
            .await
            .map_err(|e| ErrorCode::TokioError(format!("runtime join error. {}", e)))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use databend_common_exception::Result;
    use databend_common_expression::DataBlock;
    use databend_common_expression::FromData;
    use databend_common_expression::FunctionContext;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::types::Int32Type;
    use databend_storages_common_blocks::blocks_to_parquet;
    use databend_storages_common_cache::DiskCache;
    use databend_storages_common_index::BloomIndex;
    use databend_storages_common_index::BloomIndexBuilder;
    use databend_storages_common_index::BloomIndexType;
    use databend_storages_common_index::filters::BlockFilter;
    use databend_storages_common_index::filters::Filter;
    use databend_storages_common_index::filters::Xor8Filter;
    use databend_storages_common_table_meta::meta::Versioned;
    use databend_storages_common_table_meta::table::TableCompression;

    use super::*;
    use crate::test_utils::init_test_globals;

    fn write_bloom_index_bytes() -> Result<(Vec<u8>, String)> {
        let schema = TableSchema::new(vec![TableField::new(
            "y",
            TableDataType::Number(databend_common_expression::types::NumberDataType::Int32),
        )]);
        let field = schema.field_with_name("y")?;
        let bloom_columns_map = BTreeMap::from([(0usize, field.clone())]);
        let mut builder = BloomIndexBuilder::create(
            FunctionContext::default(),
            BloomIndexType::default(),
            bloom_columns_map,
            &[],
        )?;
        let block = DataBlock::new_from_columns(vec![Int32Type::from_data(vec![1, 2, 3, 4])]);
        builder.add_block(&block)?;
        let bloom_index = builder.finalize()?.unwrap();

        let index_block = bloom_index.serialize_to_data_block()?;
        let data = blocks_to_parquet(
            &bloom_index.filter_schema,
            vec![index_block],
            TableCompression::None,
            false,
            None,
        )?
        .payload
        .concat();

        let filter_name = BloomIndex::build_filter_bloom_name(
            BlockFilter::VERSION,
            schema.field_with_name("y")?,
        )?;
        Ok((data, filter_name))
    }

    #[test]
    fn test_should_read_whole_bloom_index_by_threshold_and_cache() -> Result<()> {
        init_test_globals()?;
        // Its own path: the meta cache is shared by the tests running alongside.
        let path = "should_read_whole/bloom_index";
        let settings = ReadSettings {
            max_gap_size: 0,
            max_range_size: 0,
            parquet_fast_read_bytes: 1024,
        };

        let operator = opendal::Operator::via_iter(opendal::Scheme::Memory, [])?;
        let storage = DiskCachedStorage::with_disk(operator.clone(), None);
        let cache = &FuseCaches::instance().index_metas.bloom;
        cache.evict(path);
        let policy = CachePolicy::DEFAULT;
        assert!(should_read_whole_bloom_index(
            path, &settings, 512, &storage, policy
        ));
        assert!(!should_read_whole_bloom_index(
            path, &settings, 2048, &storage, policy
        ));

        // With a disk cache: read whole when the file can be kept whole in the index pool,
        // not when only the footer would be kept, in the meta pool: the index pool is off, or
        // too small for the file (an entry is at most a quarter of its pool).
        let dir = tempfile::TempDir::new()?;
        for (index_pool, whole) in [(1 << 20, true), (0, false), (1_000, false)] {
            let disk = DiskCache::new(dir.path(), 1 << 30, [1 << 20, index_pool, 1 << 20], false)?;
            let storage = DiskCachedStorage::with_disk(operator.clone(), Some(Arc::new(disk)));
            assert_eq!(
                should_read_whole_bloom_index(path, &settings, 512, &storage, policy),
                whole,
                "index pool {index_pool}"
            );
        }

        cache.put(path, Arc::new(BloomIndexMeta { columns: vec![] }));
        assert!(!should_read_whole_bloom_index(
            path, &settings, 512, &storage, policy
        ));
        // A read that bypasses the disk cache keeps no footer there: read whole.
        assert!(should_read_whole_bloom_index(
            path,
            &settings,
            512,
            &storage,
            CachePolicy::BYPASS
        ));
        Ok(())
    }

    /// With the footer in memory, a filter missing from memory is read from the whole file the
    /// disk cache holds, and filters all in memory read nothing.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_cached_whole_file_serves_filters_missing_from_memory() -> Result<()> {
        init_test_globals()?;
        // Its own path: the filter cache is shared by the tests running alongside.
        let path = "cached_whole_file/bloom_index";
        let name = "filter";
        let operator = opendal::Operator::via_iter(opendal::Scheme::Memory, [])?;
        let dir = tempfile::TempDir::new()?;
        let disk = Arc::new(DiskCache::new(
            dir.path(),
            1 << 30,
            [1 << 20, 1 << 20, 1 << 20],
            false,
        )?);
        let storage = DiskCachedStorage::with_disk(operator, Some(disk.clone()));
        let filters = &FuseCaches::instance().bloom_filters;
        let filter_key = format!("{path}-{name}");
        filters.evict(&filter_key);
        let policy = CachePolicy::DEFAULT;
        let whole = |storage: &DiskCachedStorage| {
            let storage = storage.clone();
            async move { cached_whole_file(&storage, path, [name].into_iter(), policy).await }
        };

        // Nothing on disk: the filter is read by range.
        assert!(whole(&storage).await?.is_none());

        // The whole file on disk and the filter missing from memory: read from that entry.
        let kind = CacheKind::of::<bloom::Filter>();
        let key = storage.key(path, None);
        assert!(disk.put(kind, &key, Bytes::from_static(b"whole")).await);
        let bytes = whole(&storage).await?.expect("the whole file");
        assert_eq!(bytes.as_ref().as_ref(), b"whole");

        // The filter in memory: nothing is read.
        let filter = FilterImpl::Xor(Xor8Filter::default());
        filters.put(&filter_key, Arc::new(filter));
        if filters.contains(&filter_key) {
            assert!(whole(&storage).await?.is_none());
        }
        filters.evict(&filter_key);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_load_index_meta_reads_through_cache() -> Result<()> {
        init_test_globals()?;
        let (data, _) = write_bloom_index_bytes()?;
        let operator = opendal::Operator::via_iter(opendal::Scheme::Memory, [])?;
        let path = "bloom_index_meta_through_cache";
        operator.write(path, data.clone()).await?;
        FuseCaches::instance().index_metas.bloom.evict(path);

        let len = data.len() as u64;
        let policy = CachePolicy::DEFAULT;
        let meta = load_index_meta(operator.clone(), path, len, None, policy).await?;
        assert_eq!(meta.columns.len(), 1);

        // Served from the cache once the file is gone.
        operator.delete(path).await?;
        let cached = load_index_meta(operator.clone(), path, len, None, policy).await?;
        assert!(Arc::ptr_eq(&meta, &cached));
        FuseCaches::instance().index_metas.bloom.evict(path);
        assert!(
            load_index_meta(operator, path, len, None, policy)
                .await
                .is_err()
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_load_bloom_filter_by_columns_from_small_whole_file() -> Result<()> {
        init_test_globals()?;

        let (data, filter_name) = write_bloom_index_bytes()?;
        let operator = opendal::Operator::via_iter(opendal::Scheme::Memory, [])?;
        let path = "bloom_index";
        operator.write(path, data.clone()).await?;

        let caches = FuseCaches::instance();
        caches.index_metas.bloom.evict(path);
        caches.bloom_filters.evict(&format!("{path}-{filter_name}"));

        let settings = ReadSettings {
            max_gap_size: 0,
            max_range_size: 0,
            parquet_fast_read_bytes: data.len() as u64,
        };

        let block_filter = load_bloom_filter_by_columns(
            operator,
            &settings,
            &[filter_name.clone()],
            path,
            data.len() as u64,
            CachePolicy::DEFAULT,
        )
        .await?;

        assert_eq!(block_filter.filter_schema.num_fields(), 1);
        assert_eq!(block_filter.filter_schema.fields()[0].name(), &filter_name);
        assert_eq!(block_filter.filters.len(), 1);
        Ok(())
    }

    /// Cached filters must be served without touching the index meta or the
    /// index file: a miss in the meta cache (bounded by item count) used to
    /// trigger a remote read of the index file on every query even though the
    /// requested filters were still cached.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_cached_filters_do_not_need_meta_or_index_file() -> Result<()> {
        init_test_globals()?;

        let (data, filter_name) = write_bloom_index_bytes()?;
        let operator = opendal::Operator::via_iter(opendal::Scheme::Memory, [])?;
        let path = "bloom_index_cached_only";
        operator.write(path, data.clone()).await?;

        let caches = FuseCaches::instance();
        let filter_cache = &caches.bloom_filters;
        assert!(
            filter_cache.is_enabled(),
            "filter cache must be enabled in test globals"
        );
        caches.index_metas.bloom.evict(path);
        let filter_key = BloomColumnFilterReader::cache_key(path, &filter_name);
        filter_cache.evict(&filter_key);

        let settings = ReadSettings {
            max_gap_size: 0,
            max_range_size: 0,
            parquet_fast_read_bytes: data.len() as u64,
        };

        // Warm the filter cache.
        load_bloom_filter_by_columns(
            operator.clone(),
            &settings,
            &[filter_name.clone()],
            path,
            data.len() as u64,
            CachePolicy::DEFAULT,
        )
        .await?;
        let cached = Arc::clone(&filter_cache.lookup(&filter_key).unwrap());

        // Cache a second filter under another name, to check the order of the
        // returned filters.
        let other_name = format!("{filter_name}_other");
        let (other_filter, _) = FilterImpl::from_bytes(&cached.to_bytes()?)?;
        filter_cache.put(
            &BloomColumnFilterReader::cache_key(path, &other_name),
            Arc::new(other_filter),
        );

        // Simulate a meta-cache eviction and make any storage access fail.
        caches.index_metas.bloom.evict(path);
        operator.delete(path).await?;

        // Duplicates are removed and the request order is kept.
        let block_filter = load_bloom_filter_by_columns(
            operator.clone(),
            &settings,
            &[other_name.clone(), filter_name.clone(), other_name.clone()],
            path,
            data.len() as u64,
            CachePolicy::DEFAULT,
        )
        .await?;
        let names = block_filter
            .filter_schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        assert_eq!(names, vec![other_name.clone(), filter_name.clone()]);
        assert_eq!(block_filter.filters.len(), 2);
        assert!(Arc::ptr_eq(&block_filter.filters[1], &cached));

        // A policy that does not read the memory cache does not take the fast
        // path either: the full path runs and fails because the file is gone.
        assert!(
            load_bloom_filter_by_columns(
                operator.clone(),
                &settings,
                &[filter_name.clone()],
                path,
                data.len() as u64,
                CachePolicy::BYPASS,
            )
            .await
            .is_err()
        );

        // A filter that is not cached still goes through the full path (and
        // fails here because the file is gone), so the fast path is only taken
        // when every requested filter is cached.
        let missing = format!("{filter_name}_missing");
        assert!(
            load_bloom_filter_by_columns(
                operator,
                &settings,
                &[filter_name.clone(), missing],
                path,
                data.len() as u64,
                CachePolicy::DEFAULT,
            )
            .await
            .is_err()
        );

        filter_cache.evict(&filter_key);
        filter_cache.evict(&BloomColumnFilterReader::cache_key(path, &other_name));
        Ok(())
    }
}
