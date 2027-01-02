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

use std::borrow::Cow;
use std::io::SeekFrom;
use std::marker::PhantomData;
use std::sync::Arc;

use bytes::Buf;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::TableSchemaRef;
use databend_common_io::constants::DEFAULT_FOOTER_READ_SIZE;
use databend_storages_common_cache::CacheDef;
use databend_storages_common_cache::CacheFill;
use databend_storages_common_cache::CacheKind;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::DiskCachedStorage;
use databend_storages_common_cache::Reader;
use databend_storages_common_cache::kinds::bloom;
use databend_storages_common_cache::kinds::column;
use databend_storages_common_cache::kinds::segment;
use databend_storages_common_cache::kinds::spatial;
use databend_storages_common_cache::kinds::table;
use databend_storages_common_cache::kinds::vector;
use databend_storages_common_cache::kinds::virtual_column;
use databend_storages_common_index::BloomIndexMeta;
use databend_storages_common_index::SpatialIndexMeta;
use databend_storages_common_index::VectorIndexMeta;
use databend_storages_common_index::VirtualColumnFileMeta;
use databend_storages_common_table_meta::meta::CompactSegmentInfo;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::SegmentInfoVersion;
use databend_storages_common_table_meta::meta::SegmentStatistics;
use databend_storages_common_table_meta::meta::SegmentStatisticsVersion;
use databend_storages_common_table_meta::meta::SnapshotVersion;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::meta::TableSnapshotStatistics;
use databend_storages_common_table_meta::meta::TableSnapshotStatisticsVersion;
use databend_storages_common_table_meta::readers::VersionedReader;
use futures::AsyncSeek;
use futures_util::AsyncSeekExt;
use opendal::Buffer;
use opendal::Operator;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::ParquetMetaDataReader;

pub use self::thrift_file_meta_read::read_cached_thrift_file_metadata;
pub use self::thrift_file_meta_read::read_thrift_file_metadata;
use crate::io::SnapshotKey;

// workaround for the orphan rules
// Loader and types of table meta data are all defined outside (of this crate)
/// Reads and decodes table snapshots, through the disk cache. No memory caching; pair with
/// `SnapshotCache`.
#[derive(Clone)]
pub struct SnapshotReader {
    storage: DiskCachedStorage,
}

impl SnapshotReader {
    pub fn new(operator: Operator) -> Self {
        SnapshotReader {
            storage: DiskCachedStorage::new(operator),
        }
    }
}

impl Reader for SnapshotReader {
    type Key = SnapshotKey;
    type Item = Arc<TableSnapshot>;

    fn cache_key<'a>(&self, key: &'a SnapshotKey) -> Cow<'a, str> {
        Cow::Borrowed(&key.0)
    }

    #[async_backtrace::framed]
    async fn read(
        &self,
        (location, ver): &SnapshotKey,
        ctx: &CachePolicy,
    ) -> Result<Arc<TableSnapshot>> {
        let version = SnapshotVersion::try_from(*ver)?;
        let bytes = read_whole::<table::Snapshot>(&self.storage, location, ctx.disk).await?;
        Ok(Arc::new(version.read(bytes.reader())?))
    }
}

/// Reads and decodes table snapshot statistics. No caching; pair with `SnapshotCache`.
#[derive(Clone)]
pub struct SnapshotStatsReader {
    storage: DiskCachedStorage,
}

impl SnapshotStatsReader {
    pub fn new(operator: Operator) -> Self {
        SnapshotStatsReader {
            storage: DiskCachedStorage::new(operator),
        }
    }
}

impl Reader for SnapshotStatsReader {
    type Key = SnapshotKey;
    type Item = Arc<TableSnapshotStatistics>;

    fn cache_key<'a>(&self, key: &'a SnapshotKey) -> Cow<'a, str> {
        Cow::Borrowed(&key.0)
    }

    #[async_backtrace::framed]
    async fn read(
        &self,
        (location, ver): &SnapshotKey,
        ctx: &CachePolicy,
    ) -> Result<Arc<TableSnapshotStatistics>> {
        let version = TableSnapshotStatisticsVersion::try_from(*ver)?;
        let bytes = read_whole::<table::SnapshotStats>(&self.storage, location, ctx.disk).await?;
        Ok(Arc::new(version.read(bytes.reader())?))
    }
}

/// Reads and decodes row-oriented segments. No caching; pair with `SegmentCache`.
#[derive(Clone)]
pub struct SegmentInfoReader {
    storage: DiskCachedStorage,
    schema: TableSchemaRef,
}

impl SegmentInfoReader {
    pub fn new(operator: Operator, schema: TableSchemaRef) -> Self {
        SegmentInfoReader {
            storage: DiskCachedStorage::new(operator),
            schema,
        }
    }
}

impl Reader for SegmentInfoReader {
    type Key = Location;
    type Item = Arc<CompactSegmentInfo>;

    fn cache_key<'a>(&self, key: &'a Location) -> Cow<'a, str> {
        Cow::Borrowed(&key.0)
    }

    #[async_backtrace::framed]
    async fn read(
        &self,
        (location, ver): &Location,
        ctx: &CachePolicy,
    ) -> Result<Arc<CompactSegmentInfo>> {
        let version = SegmentInfoVersion::try_from(*ver)?;
        let bytes = read_whole::<segment::Info>(&self.storage, location, ctx.disk).await?;
        Ok(Arc::new(
            (version, self.schema.clone()).read(bytes.reader())?,
        ))
    }
}

/// Reads and decodes segment statistics. No caching; pair with `SegmentCache`.
#[derive(Clone)]
pub struct SegmentStatsReader {
    storage: DiskCachedStorage,
}

impl SegmentStatsReader {
    pub fn new(operator: Operator) -> Self {
        SegmentStatsReader {
            storage: DiskCachedStorage::new(operator),
        }
    }
}

impl Reader for SegmentStatsReader {
    type Key = Location;
    type Item = Arc<SegmentStatistics>;

    fn cache_key<'a>(&self, key: &'a Location) -> Cow<'a, str> {
        Cow::Borrowed(&key.0)
    }

    #[async_backtrace::framed]
    async fn read(
        &self,
        (location, ver): &Location,
        ctx: &CachePolicy,
    ) -> Result<Arc<SegmentStatistics>> {
        let version = SegmentStatisticsVersion::try_from(*ver)?;
        let bytes = read_whole::<segment::Stats>(&self.storage, location, ctx.disk).await?;
        Ok(Arc::new(version.read(bytes.reader())?))
    }
}

/// Reads and decodes the parquet footer of an index file as `T`. No caching; pair with
/// `FuseCaches::index_metas`. The key is the path and, when known, the file length.
pub struct IndexMetaReader<T> {
    storage: DiskCachedStorage,
    _meta: PhantomData<fn() -> T>,
}

impl<T> IndexMetaReader<T> {
    pub fn new(operator: Operator) -> Self {
        IndexMetaReader {
            storage: DiskCachedStorage::new(operator),
            _meta: PhantomData,
        }
    }

    async fn read_footer(
        &self,
        kind: CacheKind,
        (path, len): &IndexMetaKey,
        fill: CacheFill,
    ) -> Result<ParquetMetaData> {
        read_cached_thrift_file_metadata(&self.storage, kind, path, *len, fill)
            .await
            .map_err(|err| {
                ErrorCode::StorageOther(format!("read file meta failed, {}, {:?}", path, err))
            })
    }
}

pub type IndexMetaKey = (String, Option<u64>);

macro_rules! index_meta_reader {
    ($ty:ty, $kind:ty, |$meta:ident| $decode:expr) => {
        impl Reader for IndexMetaReader<$ty> {
            type Key = IndexMetaKey;
            type Item = Arc<$ty>;

            fn cache_key<'a>(&self, key: &'a IndexMetaKey) -> Cow<'a, str> {
                Cow::Borrowed(&key.0)
            }

            #[async_backtrace::framed]
            async fn read(&self, key: &IndexMetaKey, ctx: &CachePolicy) -> Result<Arc<$ty>> {
                let kind = CacheKind::of::<$kind>();
                let fill = if self.storage.uses_disk(kind, ctx.disk) {
                    ctx.disk
                } else {
                    ctx.disk.at_most(ctx.memory)
                };
                let $meta = self.read_footer(kind, key, fill).await?;
                Ok(Arc::new($decode))
            }
        }
    };
}

index_meta_reader!(BloomIndexMeta, bloom::IndexMeta, |meta| {
    BloomIndexMeta::try_from(meta)?
});
index_meta_reader!(SpatialIndexMeta, spatial::Meta, |meta| {
    SpatialIndexMeta::try_from(meta)?
});
index_meta_reader!(VectorIndexMeta, vector::Meta, |meta| {
    VectorIndexMeta::Legacy(SpatialIndexMeta::try_from(meta)?)
});
index_meta_reader!(VirtualColumnFileMeta, virtual_column::Meta, |meta| {
    VirtualColumnFileMeta::try_from(meta)?
});

/// The whole object at `path`, through the disk cache under the kind `D`.
pub async fn read_whole<D: CacheDef>(
    storage: &DiskCachedStorage,
    path: &str,
    fill: CacheFill,
) -> Result<bytes::Bytes> {
    storage.read(CacheKind::of::<D>(), path, None, fill).await
}

pub async fn bytes_reader(op: &Operator, path: &str, len_hint: Option<u64>) -> Result<Buffer> {
    let reader = if let Some(len) = len_hint {
        op.read_with(path).range(0..len).await?
    } else {
        op.read(path).await?
    };
    Ok(reader)
}

mod thrift_file_meta_read {
    use parquet::errors::ParquetError;

    use super::*;

    const HEADER_SIZE: u64 = PARQUET_MAGIC.len() as u64;
    const FOOTER_SIZE: u64 = 8;
    const PARQUET_MAGIC: [u8; 4] = *b"PAR1";

    #[async_backtrace::framed]
    async fn stream_len(
        seek: &mut (impl AsyncSeek + std::marker::Unpin),
    ) -> std::result::Result<u64, std::io::Error> {
        let old_pos = seek.seek(SeekFrom::Current(0)).await?;
        let len = seek.seek(SeekFrom::End(0)).await?;

        // Avoid seeking a third time when we were already at the end of the
        // stream. The branch is usually way cheaper than a seek operation.
        if old_pos != len {
            seek.seek(SeekFrom::Start(old_pos)).await?;
        }

        Ok(len)
    }

    fn metadata_len(buffer: &[u8], len: usize) -> i32 {
        i32::from_le_bytes(buffer[len - 8..len - 4].try_into().unwrap())
    }

    #[async_backtrace::framed]
    pub async fn read_thrift_file_metadata(
        op: Operator,
        path: &str,
        len_hint: Option<u64>,
    ) -> Result<ParquetMetaData> {
        read_footer(&op, path, len_hint, |range| {
            let op = op.clone();
            async move {
                let buffer = op
                    .read_with(path)
                    .range(range)
                    .await
                    .map_err(|err| ParquetError::General(err.to_string()))?;
                Ok(buffer.to_bytes())
            }
        })
        .await
    }

    /// `read_thrift_file_metadata` through the disk cache: the tail and the footer of the file
    /// are its units, under `kind`. When no disk cache serves either `kind` or `column::Data`
    /// and `kind` belongs to a Parquet file whose subsequent column reads go through
    /// `StorageChunkCache` (`virtual_column::Meta` or `column::Data`), a `len_hint` within
    /// `SMALL_OBJECT_INLINE_BYTES` reads `0..file_size` once into `StorageChunkCache` so
    /// subsequent column sub-range reads hit RAM with zero extra storage GETs.
    #[async_backtrace::framed]
    pub async fn read_cached_thrift_file_metadata(
        storage: &DiskCachedStorage,
        kind: CacheKind,
        path: &str,
        len_hint: Option<u64>,
        fill: CacheFill,
    ) -> Result<ParquetMetaData> {
        let reuses_chunk_cache = (kind == CacheKind::of::<virtual_column::Meta>()
            || kind == CacheKind::of::<column::Data>())
            && !storage.uses_disk(CacheKind::of::<column::Data>(), fill);
        if let Some(file_size) = len_hint
            && reuses_chunk_cache
            && (HEADER_SIZE + FOOTER_SIZE
                ..=databend_storages_common_cache::SMALL_OBJECT_INLINE_BYTES)
                .contains(&file_size)
            && !storage.uses_disk(kind, fill)
            && storage.caches_chunks(fill)
        {
            let buffer = storage
                .read_small_whole(kind, path, file_size, fill)
                .await?;
            return decode_footer_from_whole_bytes(&buffer, file_size);
        }
        read_footer(storage.operator(), path, len_hint, |range| async move {
            storage.read(kind, path, Some(range), fill).await
        })
        .await
    }

    fn decode_footer_from_whole_bytes(buffer: &[u8], file_size: u64) -> Result<ParquetMetaData> {
        if (buffer.len() as u64) < HEADER_SIZE + FOOTER_SIZE {
            return Err(ErrorCode::ParquetFileInvalid(
                "A parquet file must contain a header and footer with at least 12 bytes",
            ));
        }
        if buffer[buffer.len() - 4..] != PARQUET_MAGIC {
            return Err(ErrorCode::ParquetFileInvalid(
                "Invalid Parquet file. Corrupt footer",
            ));
        }
        let metadata_len: u64 = metadata_len(buffer, buffer.len()).try_into()?;
        let footer_len = FOOTER_SIZE + metadata_len;
        if footer_len > file_size || (footer_len as usize) > buffer.len() {
            return Err(ErrorCode::ParquetFileInvalid(
                "The footer size must be smaller or equal to the file's size",
            ));
        }
        let remaining = buffer.len() - footer_len as usize;
        ParquetMetaDataReader::decode_metadata(&buffer[remaining..])
            .map_err(|err| ErrorCode::ParquetFileInvalid(err.to_string()))
    }

    async fn read_footer<'a, F, Fut>(
        op: &Operator,
        path: &'a str,
        len_hint: Option<u64>,
        read_range: F,
    ) -> Result<ParquetMetaData>
    where
        F: Fn(std::ops::Range<u64>) -> Fut,
        Fut: std::future::Future<Output = Result<bytes::Bytes>> + 'a,
    {
        let file_size = if let Some(len) = len_hint {
            len
        } else {
            let meta = op
                .stat(path)
                .await
                .map_err(|err| ParquetError::General(err.to_string()))?;
            meta.content_length()
        };

        if file_size < HEADER_SIZE + FOOTER_SIZE {
            return Err(ErrorCode::ParquetFileInvalid(
                "A parquet file must contain a header and footer with at least 12 bytes",
            ));
        }

        // read and cache up to DEFAULT_FOOTER_READ_SIZE bytes from the end and process the footer
        let default_end_len = std::cmp::min(DEFAULT_FOOTER_READ_SIZE, file_size) as usize;

        // read the end of the file
        let buffer = read_range(file_size - default_end_len as u64..file_size).await?;

        // check this is indeed a parquet file
        if buffer[default_end_len - 4..] != PARQUET_MAGIC {
            return Err(ErrorCode::ParquetFileInvalid(
                "Invalid Parquet file. Corrupt footer",
            ));
        }

        let metadata_len = metadata_len(&buffer, default_end_len);
        let metadata_len: u64 = metadata_len.try_into()?;

        let footer_len = FOOTER_SIZE + metadata_len;
        if footer_len > file_size {
            return Err(ErrorCode::ParquetFileInvalid(
                "The footer size must be smaller or equal to the file's size",
            ));
        }

        if (footer_len as usize) < buffer.len() {
            // the whole metadata is in the bytes we already read
            let remaining = buffer.len() - footer_len as usize;
            ParquetMetaDataReader::decode_metadata(&buffer[remaining..])
                .map_err(|err| ErrorCode::ParquetFileInvalid(err.to_string()))
        } else {
            // the end of file read by default is not long enough, read again including the metadata.
            let buffer = read_range(file_size - footer_len..file_size).await?;
            ParquetMetaDataReader::decode_metadata(&buffer)
                .map_err(|err| ErrorCode::ParquetFileInvalid(err.to_string()))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use arrow_array::Int64Array;
    use arrow_array::RecordBatch;
    use arrow_array::StringArray;
    use arrow_schema::DataType as ArrowDataType;
    use arrow_schema::Field as ArrowField;
    use arrow_schema::Schema as ArrowSchema;
    use databend_storages_common_io::ReadSettings;
    use opendal::raw::Access;
    use opendal::raw::Layer;
    use opendal::raw::LayeredAccess;
    use opendal::raw::OpList;
    use opendal::raw::OpRead;
    use opendal::raw::OpStat;
    use opendal::raw::OpWrite;
    use opendal::raw::RpDelete;
    use opendal::raw::RpList;
    use opendal::raw::RpRead;
    use opendal::raw::RpStat;
    use opendal::raw::RpWrite;
    use opendal::services::Fs;
    use parquet::arrow::ArrowWriter;

    use super::*;

    #[derive(Clone, Default)]
    struct CountingLayer {
        reads: Arc<AtomicUsize>,
        read_bytes: Arc<AtomicUsize>,
        stats: Arc<AtomicUsize>,
    }

    #[derive(Clone, Debug)]
    struct CountingAccessor<A> {
        inner: A,
        reads: Arc<AtomicUsize>,
        read_bytes: Arc<AtomicUsize>,
        stats: Arc<AtomicUsize>,
    }

    impl<A: Access> Layer<A> for CountingLayer {
        type LayeredAccess = CountingAccessor<A>;

        fn layer(&self, inner: A) -> Self::LayeredAccess {
            CountingAccessor {
                inner,
                reads: self.reads.clone(),
                read_bytes: self.read_bytes.clone(),
                stats: self.stats.clone(),
            }
        }
    }

    impl<A: Access> LayeredAccess for CountingAccessor<A> {
        type Inner = A;
        type Reader = A::Reader;
        type Writer = A::Writer;
        type Lister = A::Lister;
        type Deleter = A::Deleter;

        fn inner(&self) -> &Self::Inner {
            &self.inner
        }

        async fn read(&self, path: &str, args: OpRead) -> opendal::Result<(RpRead, Self::Reader)> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            if let Some(sz) = args.range().size() {
                self.read_bytes.fetch_add(sz as usize, Ordering::SeqCst);
            }
            self.inner.read(path, args).await
        }

        async fn stat(&self, path: &str, args: OpStat) -> opendal::Result<RpStat> {
            self.stats.fetch_add(1, Ordering::SeqCst);
            self.inner.stat(path, args).await
        }

        async fn write(
            &self,
            path: &str,
            args: OpWrite,
        ) -> opendal::Result<(RpWrite, Self::Writer)> {
            self.inner.write(path, args).await
        }

        async fn list(&self, path: &str, args: OpList) -> opendal::Result<(RpList, Self::Lister)> {
            self.inner.list(path, args).await
        }

        async fn delete(&self) -> opendal::Result<(RpDelete, Self::Deleter)> {
            self.inner.delete().await
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_small_sidecar_footer_and_column_slices_share_one_get_across_layered_ops()
    -> Result<()> {
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("uid", ArrowDataType::Int64, false),
            ArrowField::new("region", ArrowDataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(schema.clone(), vec![
            Arc::new(Int64Array::from_iter_values(0..128)),
            Arc::new(StringArray::from_iter_values(
                (0..128).map(|i| if i % 2 == 0 { "us-east" } else { "eu-west" }),
            )),
        ])
        .unwrap();
        let mut parquet_bytes = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut parquet_bytes, schema, None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
        let file_size = parquet_bytes.len() as u64;
        assert!(file_size <= databend_storages_common_cache::SMALL_OBJECT_INLINE_BYTES);

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("vb_v2.parquet"), &parquet_bytes).unwrap();
        let base_op = Operator::new(Fs::default().root(dir.path().to_str().unwrap()))
            .unwrap()
            .finish();

        // Simulate two separate SQL queries wrapping `base_op` in distinct per-query layers.
        let q1 = CountingLayer::default();
        let storage_q1 = DiskCachedStorage::with_disk(base_op.clone().layer(q1.clone()), None);

        let q2 = CountingLayer::default();
        let storage_q2 = DiskCachedStorage::with_disk(base_op.clone().layer(q2.clone()), None);

        let meta_kind = CacheKind::of::<virtual_column::Meta>();
        let col_kind = CacheKind::of::<column::Data>();
        let meta = thrift_file_meta_read::read_cached_thrift_file_metadata(
            &storage_q1,
            meta_kind,
            "vb_v2.parquet",
            Some(file_size),
            CacheFill::ReadWrite,
        )
        .await?;
        assert_eq!(q1.stats.load(Ordering::SeqCst), 0, "expected 0 HEAD calls");
        assert_eq!(q1.reads.load(Ordering::SeqCst), 1, "expected 1 whole GET");

        let rg = &meta.row_groups()[0];
        let units: Vec<(u32, std::ops::Range<u64>)> = rg
            .columns()
            .iter()
            .enumerate()
            .map(|(idx, col)| {
                let (off, len) = col.byte_range();
                (idx as u32, off..(off + len))
            })
            .collect();

        // Query 2 uses a fresh layered `Operator` wrapper and slices column chunks directly
        // out of the cached whole-object entry with 0 extra storage GET/HEAD requests.
        let read = storage_q2
            .read_units(
                col_kind,
                "vb_v2.parquet",
                &units,
                CacheFill::ReadWrite,
                &ReadSettings::default(),
            )
            .await?;
        assert_eq!(read.cached.len(), 2);
        for (id, range) in &units {
            assert_eq!(
                read.unit(*id).unwrap().as_ref(),
                &parquet_bytes[range.start as usize..range.end as usize]
            );
        }
        assert_eq!(q2.stats.load(Ordering::SeqCst), 0);
        assert_eq!(q2.reads.load(Ordering::SeqCst), 0);

        // When the chunk cache is disabled (or fill does not write), or when `kind` belongs to an
        // index whose subsequent reads do not consult `StorageChunkCache` (e.g. `bloom::IndexMeta`
        // when `parquet_fast_read_bytes` selected footer/range I/O), files > 64 KiB must stick to
        // the <= 64 KiB tail footer read instead of prefetching the whole object.
        let large_batch = RecordBatch::try_new(batch.schema(), vec![
            Arc::new(Int64Array::from_iter_values(0..4096)),
            Arc::new(StringArray::from_iter_values(
                (0..4096).map(|i| format!("payload_{i:024}")),
            )),
        ])
        .unwrap();
        let mut large_sidecar = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(
                &mut large_sidecar,
                large_batch.schema(),
                Some(
                    parquet::file::properties::WriterProperties::builder()
                        .set_compression(parquet::basic::Compression::UNCOMPRESSED)
                        .build(),
                ),
            )
            .unwrap();
            writer.write(&large_batch).unwrap();
            writer.close().unwrap();
        }
        let large_size = large_sidecar.len() as u64;
        assert!(large_size > 64 * 1024);
        assert!(large_size <= databend_storages_common_cache::SMALL_OBJECT_INLINE_BYTES);
        std::fs::write(dir.path().join("vb_large.parquet"), &large_sidecar).unwrap();

        let q_bloom = CountingLayer::default();
        let enabled_cache = Arc::new(
            databend_storages_common_cache::StorageChunkCache::with_capacity(16 * 1024 * 1024),
        );
        let storage_bloom = DiskCachedStorage::with_caches(
            base_op.clone().layer(q_bloom.clone()),
            None,
            enabled_cache,
        );
        let _ = thrift_file_meta_read::read_cached_thrift_file_metadata(
            &storage_bloom,
            CacheKind::of::<bloom::IndexMeta>(),
            "vb_large.parquet",
            Some(large_size),
            CacheFill::ReadWrite,
        )
        .await?;
        assert_eq!(q_bloom.stats.load(Ordering::SeqCst), 0);
        assert_eq!(q_bloom.reads.load(Ordering::SeqCst), 1);
        assert!(
            q_bloom.read_bytes.load(Ordering::SeqCst) <= 64 * 1024,
            "bloom footer read prefetched whole {} B index instead of <=64 KiB footer",
            q_bloom.read_bytes.load(Ordering::SeqCst)
        );

        let q_disabled = CountingLayer::default();
        let disabled_cache =
            Arc::new(databend_storages_common_cache::StorageChunkCache::with_capacity(0));
        let storage_disabled =
            DiskCachedStorage::with_caches(base_op.layer(q_disabled.clone()), None, disabled_cache);
        let _ = thrift_file_meta_read::read_cached_thrift_file_metadata(
            &storage_disabled,
            meta_kind,
            "vb_large.parquet",
            Some(large_size),
            CacheFill::ReadWrite,
        )
        .await?;
        assert_eq!(q_disabled.stats.load(Ordering::SeqCst), 0);
        assert_eq!(q_disabled.reads.load(Ordering::SeqCst), 1);
        assert!(
            q_disabled.read_bytes.load(Ordering::SeqCst) <= 64 * 1024,
            "disabled chunk cache prefetched whole {} B sidecar instead of <=64 KiB footer",
            q_disabled.read_bytes.load(Ordering::SeqCst)
        );
        Ok(())
    }
}
