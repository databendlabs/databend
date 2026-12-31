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

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use bytes::Buf;
use bytes::Bytes;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_storages_common_cache::CacheFill;
use databend_storages_common_cache::CacheKind;
use databend_storages_common_cache::DiskCachedStorage;
use databend_storages_common_cache::kinds::column;
use databend_storages_common_io::ReadSettings as IoReadSettings;
use opendal::Operator;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::RowGroups;
use parquet::arrow::arrow_reader::RowSelection;
use parquet::column::page::PageIterator;
use parquet::column::page::PageReader;
use parquet::errors::ParquetError;
use parquet::file::metadata::FileMetaData;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use parquet::file::reader::ChunkReader;
use parquet::file::reader::Length;
use parquet::file::serialized_reader::SerializedPageReader;

use crate::parquet_reader::chunk_cache::ParquetChunkCache;
use crate::read_settings::ReadSettings;

/// An in-memory column chunk.
///
/// It is a private struct in apache `parquet` crate, so we just copied it here.
#[derive(Clone)]
enum ColumnChunkData {
    /// Column chunk data representing only a subset of data pages
    Sparse {
        /// Length of the full column chunk
        length: usize,
        /// Set of data pages included in this sparse chunk. Each element is a tuple
        /// of (page offset, page data)
        data: Vec<(usize, Bytes)>,
    },
    /// Full column chunk and its offset
    Dense { offset: usize, data: Bytes },
}

impl ColumnChunkData {
    fn get(&self, start: u64) -> parquet::errors::Result<Bytes> {
        match &self {
            ColumnChunkData::Sparse { data, .. } => data
                .binary_search_by_key(&start, |(offset, _)| *offset as u64)
                .map(|idx| data[idx].1.clone())
                .map_err(|_| {
                    ParquetError::General(format!(
                        "Invalid offset in sparse column chunk data: {start}"
                    ))
                }),
            ColumnChunkData::Dense { offset, data } => {
                let start = start as usize - *offset;
                Ok(data.slice(start..))
            }
        }
    }
}

impl Length for ColumnChunkData {
    fn len(&self) -> u64 {
        match &self {
            ColumnChunkData::Sparse { length, .. } => *length as u64,
            ColumnChunkData::Dense { data, .. } => data.len() as u64,
        }
    }
}

impl ChunkReader for ColumnChunkData {
    type T = bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        Ok(self.get(start)?.reader())
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        Ok(self.get(start)?.slice(..length))
    }
}

/// An in-memory collection of column chunks.
///
/// It's inspired by `InMemoryRowGroup` in apache `parquet` crate,
/// but it is a private struct. Therefore, we copied the main codes here and did some optimizations.
pub struct InMemoryRowGroup {
    location: String,
    op: Operator,
    inline_bytes: Option<Bytes>,

    core: RowGroupCore<RowGroupMetaData>,
    read_settings: ReadSettings,
}

impl InMemoryRowGroup {
    pub fn new(
        location: &str,
        op: Operator,
        rg: RowGroupMetaData,
        page_locations: Option<Vec<Vec<PageLocation>>>,
        read_settings: ReadSettings,
    ) -> Self {
        Self {
            location: location.to_string(),
            op,
            inline_bytes: None,
            core: RowGroupCore::new(rg, page_locations),
            read_settings,
        }
    }

    pub fn with_inline_bytes(mut self, inline_bytes: Option<Bytes>) -> Self {
        self.inline_bytes = inline_bytes;
        self
    }

    pub fn row_count(&self) -> usize {
        self.core.num_rows()
    }

    pub fn has_page_locations(&self) -> bool {
        self.core.page_locations.is_some()
    }

    /// Fetches the necessary column data into memory
    ///
    /// If call `fetch` multiple times, it will only fetch the data that has not been fetched.
    pub async fn fetch(
        &mut self,
        projection: &ProjectionMask,
        selection: Option<&RowSelection>,
    ) -> Result<()> {
        let inline_bytes = self.inline_bytes.clone();
        self.core
            .async_fetch(projection, selection, async |ranges| {
                if let Some(bytes) = &inline_bytes
                    && ranges.iter().all(|r| r.end <= bytes.len() as u64)
                {
                    return Ok(ranges
                        .iter()
                        .map(|r| bytes.slice(r.start as usize..r.end as usize))
                        .collect());
                }
                let (chunk, _) =
                    get_ranges(ranges, &self.read_settings, &self.location, &self.op).await?;
                Ok(chunk)
            })
            .await
    }
}

pub async fn get_ranges(
    ranges: &[Range<u64>],
    read_settings: &ReadSettings,
    location: &str,
    op: &Operator,
) -> Result<(Vec<Bytes>, bool)> {
    if ranges.is_empty() {
        return Ok((Vec::new(), false));
    }

    let mut units = Vec::with_capacity(ranges.len());
    let mut min_start = u64::MAX;
    let mut max_end = 0u64;
    for (idx, range) in ranges.iter().enumerate() {
        if !range.is_empty() {
            let id = u32::try_from(idx)
                .map_err(|_| ErrorCode::Internal("parquet range count exceeds u32::MAX"))?;
            min_start = min_start.min(range.start);
            max_end = max_end.max(range.end);
            units.push((id, range.clone()));
        }
    }

    if units.is_empty() {
        return Ok((vec![Bytes::new(); ranges.len()], false));
    }

    let span = max_end.saturating_sub(min_start);
    let io_settings = if span <= read_settings.parquet_fast_read_bytes {
        IoReadSettings {
            max_gap_size: read_settings.max_gap_size.max(span),
            max_range_size: read_settings.max_range_size.max(span),
            parquet_fast_read_bytes: read_settings.parquet_fast_read_bytes,
        }
    } else {
        IoReadSettings {
            max_gap_size: read_settings.max_gap_size,
            max_range_size: read_settings.max_range_size,
            parquet_fast_read_bytes: read_settings.parquet_fast_read_bytes,
        }
    };

    // `enable_cache` is off for stage tables, COPY included, and spill files: they stay off
    // the disk cache so rewritten stage objects are never served stale. Iceberg, Hive, and
    // result cache reads turn it on and cache per column/page unit.
    let fill = if read_settings.enable_cache {
        CacheFill::ReadWrite
    } else {
        CacheFill::Bypass
    };
    let storage = DiskCachedStorage::new(op.clone());
    let kind = CacheKind::of::<column::Data>();
    if read_settings.enable_cache
        && !storage.uses_disk(kind, fill)
        && ParquetChunkCache::is_cacheable_operator(op)
    {
        let (resolved, merged) = ParquetChunkCache::global()
            .read_units_cached(op, location, &units, &io_settings)
            .await?;
        let mut result = vec![Bytes::new(); ranges.len()];
        for (id, _) in &units {
            let data = resolved.get(id).cloned().ok_or_else(|| {
                ErrorCode::Internal(format!(
                    "parquet range unit {id} of {location} was not read"
                ))
            })?;
            result[*id as usize] = data;
        }
        return Ok((result, merged));
    }

    let read = storage
        .read_units(kind, location, &units, fill, &io_settings)
        .await?;

    let merged = read.fetched.owner_memory.chunks.len() + read.cached.len() < units.len();
    let mut result = vec![Bytes::new(); ranges.len()];
    for (id, _) in &units {
        let data = read.unit(*id).ok_or_else(|| {
            ErrorCode::Internal(format!(
                "parquet range unit {id} of {location} was not read"
            ))
        })?;
        result[*id as usize] = data;
    }

    Ok((result, merged))
}

pub struct RowGroupCore<T> {
    metadata: T,
    parquet_meta: ParquetMetaData,
    page_locations: Option<Vec<Vec<PageLocation>>>,
    column_chunks: Vec<Option<Arc<ColumnChunkData>>>,
}

impl<T: AsMetaRef> RowGroupCore<T> {
    pub fn new(meta: T, page_locations: Option<Vec<Vec<PageLocation>>>) -> RowGroupCore<T> {
        let row_group_meta = meta.meta().clone();
        let parquet_meta = ParquetMetaData::new(
            FileMetaData::new(
                0,
                row_group_meta.num_rows(),
                None,
                None,
                row_group_meta.schema_descr_ptr(),
                None,
            ),
            vec![row_group_meta],
        );
        RowGroupCore {
            column_chunks: vec![None; meta.meta().num_columns()],
            metadata: meta,
            parquet_meta,
            page_locations,
        }
    }

    pub async fn async_fetch(
        &mut self,
        projection: &ProjectionMask,
        selection: Option<&RowSelection>,
        get_ranges: impl AsyncFnOnce(&[Range<u64>]) -> Result<Vec<Bytes>>,
    ) -> Result<()> {
        if let Some((selection, page_locations)) = selection.zip(self.page_locations.as_ref()) {
            // If we have a `RowSelection` and an `OffsetIndex` then only fetch pages required for the
            // `RowSelection`
            let (fetch_ranges, page_start_offsets) =
                self.get_fetch_ranges_with_index(projection, selection, page_locations);

            // Fetch ranges in different async tasks.
            let chunk_data = get_ranges(&fetch_ranges).await?;

            self.set_data_with_index(projection, chunk_data, page_start_offsets);
            Ok(())
        } else {
            let fetch_ranges = self.get_fetch_ranges_without_index(projection);

            // Fetch ranges in different async tasks.
            let chunk_data = get_ranges(&fetch_ranges).await?;

            self.set_data_without_index(projection, chunk_data);
            Ok(())
        }
    }

    pub fn fetch(
        &mut self,
        projection: &ProjectionMask,
        selection: Option<&RowSelection>,
        get_ranges: impl FnOnce(Vec<Range<u64>>) -> Result<Vec<Bytes>>,
    ) -> Result<()> {
        if let Some((selection, page_locations)) = selection.zip(self.page_locations.as_ref()) {
            // If we have a `RowSelection` and an `OffsetIndex` then only fetch pages required for the
            // `RowSelection`
            let (fetch_ranges, page_start_offsets) =
                self.get_fetch_ranges_with_index(projection, selection, page_locations);

            // Fetch ranges in different async tasks.
            let chunk_data = get_ranges(fetch_ranges)?;

            self.set_data_with_index(projection, chunk_data, page_start_offsets);
            Ok(())
        } else {
            let fetch_ranges = self.get_fetch_ranges_without_index(projection);

            // Fetch ranges in different async tasks.
            let chunk_data = get_ranges(fetch_ranges)?;

            self.set_data_without_index(projection, chunk_data);
            Ok(())
        }
    }

    fn get_fetch_ranges_with_index(
        &self,
        projection: &ProjectionMask,
        selection: &RowSelection,
        page_locations: &[Vec<PageLocation>],
    ) -> (Vec<Range<u64>>, Vec<Vec<usize>>) {
        let mut page_start_offsets: Vec<Vec<usize>> = vec![];

        let fetch_ranges = self
            .column_chunks
            .iter()
            .zip(self.metadata.meta().columns())
            .enumerate()
            .filter(|&(idx, (chunk, _chunk_meta))| chunk.is_none() && projection.leaf_included(idx))
            .flat_map(|(idx, (_chunk, chunk_meta))| {
                // If the first page does not start at the beginning of the column,
                // then we need to also fetch a dictionary page.
                let mut ranges = vec![];
                let (start, _len) = chunk_meta.byte_range();
                match page_locations[idx].first() {
                    Some(first) if first.offset as u64 != start => {
                        ranges.push(start..first.offset as u64);
                    }
                    _ => (),
                }

                ranges.extend(
                    selection
                        .scan_ranges(&page_locations[idx])
                        .iter()
                        .map(|r| r.start..r.end),
                );
                page_start_offsets.push(ranges.iter().map(|range| range.start as usize).collect());

                ranges
            })
            .collect::<Vec<_>>();
        (fetch_ranges, page_start_offsets)
    }

    fn set_data_with_index(
        &mut self,
        projection: &ProjectionMask,
        chunk_data: Vec<Bytes>,
        page_start_offsets: Vec<Vec<usize>>,
    ) {
        let mut chunk_iter = chunk_data.into_iter();
        let mut page_start_offsets = page_start_offsets.into_iter();

        for (idx, chunk) in self.column_chunks.iter_mut().enumerate() {
            if chunk.is_some() || !projection.leaf_included(idx) {
                continue;
            }

            if let Some(offsets) = page_start_offsets.next() {
                let mut chunks = Vec::with_capacity(offsets.len());
                for _ in 0..offsets.len() {
                    chunks.push(chunk_iter.next().unwrap());
                }

                *chunk = Some(Arc::new(ColumnChunkData::Sparse {
                    length: self.metadata.meta().column(idx).byte_range().1 as usize,
                    data: offsets.into_iter().zip(chunks).collect(),
                }))
            }
        }
    }

    pub fn fetch_ranges(&self, projection: &ProjectionMask) -> Vec<Range<u64>> {
        self.get_fetch_ranges_without_index(projection)
    }

    fn get_fetch_ranges_without_index(&self, projection: &ProjectionMask) -> Vec<Range<u64>> {
        self.column_chunks
            .iter()
            .enumerate()
            .filter(|&(idx, chunk)| chunk.is_none() && projection.leaf_included(idx))
            .map(|(idx, _chunk)| {
                let column = self.metadata.meta().column(idx);
                let (start, length) = column.byte_range();
                start..(start + length)
            })
            .collect()
    }

    fn set_data_without_index(&mut self, projection: &ProjectionMask, chunk_data: Vec<Bytes>) {
        let mut chunk_iter = chunk_data.into_iter();

        for (idx, chunk) in self.column_chunks.iter_mut().enumerate() {
            if chunk.is_some() || !projection.leaf_included(idx) {
                continue;
            }

            if let Some(data) = chunk_iter.next() {
                *chunk = Some(Arc::new(ColumnChunkData::Dense {
                    offset: self.metadata.meta().column(idx).byte_range().0 as usize,
                    data,
                }));
            }
        }
    }
}

impl<T: AsMetaRef> RowGroups for RowGroupCore<T> {
    fn num_rows(&self) -> usize {
        self.metadata.meta().num_rows() as _
    }

    fn column_chunks(&self, i: usize) -> parquet::errors::Result<Box<dyn PageIterator>> {
        match &self.column_chunks[i] {
            None => Err(ParquetError::General(format!(
                "Invalid column index {i}, column was not fetched"
            ))),
            Some(data) => {
                let page_locations = self.page_locations.as_ref().map(|index| index[i].clone());
                let page_reader: Box<dyn PageReader> = Box::new(SerializedPageReader::new(
                    data.clone(),
                    self.metadata.meta().column(i),
                    self.num_rows(),
                    page_locations,
                )?);

                Ok(Box::new(ColumnChunkIterator {
                    reader: Some(Ok(page_reader)),
                }))
            }
        }
    }

    fn row_groups(&self) -> Box<dyn Iterator<Item = &RowGroupMetaData> + '_> {
        Box::new(self.parquet_meta.row_groups().iter())
    }

    fn metadata(&self) -> &databend_storages_common_cache::ParquetMetaData {
        &self.parquet_meta
    }
}

pub trait AsMetaRef {
    fn meta(&self) -> &RowGroupMetaData;
}

impl AsMetaRef for &RowGroupMetaData {
    fn meta(&self) -> &RowGroupMetaData {
        self
    }
}

impl AsMetaRef for RowGroupMetaData {
    fn meta(&self) -> &RowGroupMetaData {
        self
    }
}

impl AsMetaRef for Arc<RowGroupMetaData> {
    fn meta(&self) -> &RowGroupMetaData {
        self.as_ref()
    }
}

/// Implements [`PageIterator`] for a single column chunk, yielding a single [`PageReader`]
///
/// It is a private struct in apache `parquet` crate, so we just copied it here.
struct ColumnChunkIterator {
    reader: Option<parquet::errors::Result<Box<dyn PageReader>>>,
}

impl Iterator for ColumnChunkIterator {
    type Item = parquet::errors::Result<Box<dyn PageReader>>;

    fn next(&mut self) -> Option<Self::Item> {
        self.reader.take()
    }
}

impl PageIterator for ColumnChunkIterator {}

impl RowGroups for InMemoryRowGroup {
    fn num_rows(&self) -> usize {
        self.core.num_rows()
    }

    fn column_chunks(&self, i: usize) -> parquet::errors::Result<Box<dyn PageIterator>> {
        self.core.column_chunks(i)
    }

    fn row_groups(&self) -> Box<dyn Iterator<Item = &RowGroupMetaData> + '_> {
        self.core.row_groups()
    }

    fn metadata(&self) -> &databend_storages_common_cache::ParquetMetaData {
        self.core.metadata()
    }
}

pub async fn cached_range_full_read(
    op: &Operator,
    location: &str,
    size: usize,
    enable_cache: bool,
) -> Result<Bytes> {
    let range = 0..size as u64;
    let merged_ranges = vec![range];
    cached_range_read(op, location, merged_ranges, enable_cache)
        .await
        .map(|map| map.values().last().unwrap().clone())
}

pub async fn cached_range_read(
    op: &Operator,
    location: &str,
    merged_ranges: Vec<Range<u64>>,
    enable_cache: bool,
) -> Result<HashMap<Range<u64>, Bytes>> {
    // `enable_cache` is off for stage tables, COPY included, and small files read whole: they
    // stay off the disk cache altogether, as off the memory cache on main, so a stage file
    // overwritten under its name is read as rewritten. Iceberg, Hive and result cache reads
    // turn it on.
    let fill = if enable_cache {
        CacheFill::ReadWrite
    } else {
        CacheFill::Bypass
    };
    let storage = DiskCachedStorage::new(op.clone());
    storage
        .read_ranges(
            CacheKind::of::<column::Data>(),
            location,
            merged_ranges,
            fill,
        )
        .await
}

#[cfg(test)]
mod test {
    use std::sync::Arc;

    use arrow_array::ArrayRef;
    use arrow_array::Int64Array;
    use arrow_array::RecordBatch;
    use arrow_schema::DataType;
    use arrow_schema::Field;
    use arrow_schema::Schema;
    use bytes::Bytes;
    use opendal::Operator;
    use opendal::services::Memory;
    use parquet::arrow::ArrowWriter;
    use parquet::basic::Repetition;
    use parquet::file::metadata::RowGroupMetaData;
    use parquet::schema::types::*;
    use rand::Rng;

    use super::*;

    #[tokio::test]
    async fn test_merge() {
        // Set up random number generator
        let mut rng = rand::thread_rng();

        // Define the number of rows and columns in the Parquet file
        let num_rows = 100;
        let num_cols = rng.gen_range(2..10);

        // Generate random column names
        let mut column_names = Vec::new();
        for i in 0..num_cols {
            column_names.push(format!("column_{}", i));
        }

        // Define the schema for the Parquet file
        let mut fields: Vec<Field> = Vec::new();
        for name in &column_names {
            fields.push(Field::new(name, DataType::Int64, false));
        }
        let schema = Schema::new(fields);

        // Generate random data for each column
        let mut data = Vec::new();
        for _ in 0..num_cols {
            let values: Vec<i64> = (0..num_rows).map(|_| rng.gen_range(0..100)).collect();
            let array: ArrayRef = Arc::new(Int64Array::from(values));
            data.push(array);
        }

        // Create a RecordBatch from the data and schema
        let batch = RecordBatch::try_new(Arc::new(schema.clone()), data).unwrap();

        let mut buf = Vec::with_capacity(1024);
        let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        // prepare data
        let data = Bytes::from(buf);
        let builder = Memory::default();
        let path = "/tmp/test/merged";
        let op = Operator::new(builder).unwrap().finish();
        op.write(path, data).await.unwrap();

        let schema = Type::group_type_builder("schema")
            .with_repetition(Repetition::REPEATED)
            .build()
            .unwrap();
        let descr = SchemaDescriptor::new(Arc::new(schema));
        let meta = RowGroupMetaData::builder(descr.into()).build().unwrap();

        // for gap=0;
        let gap0 = InMemoryRowGroup::new(path, op.clone(), meta.clone(), None, ReadSettings {
            max_gap_size: 0,
            max_range_size: 0,
            parquet_fast_read_bytes: 1,
            enable_cache: false,
        });

        // for gap=10
        let gap10 = InMemoryRowGroup::new(path, op, meta, None, ReadSettings {
            max_gap_size: 10,
            max_range_size: 200,
            parquet_fast_read_bytes: 1,
            enable_cache: false,
        });
        let ranges = [(1..10), (15..30), (40..50)];
        let (gap0_chunks, gap0_merged) = get_ranges(
            ranges.as_ref(),
            &gap0.read_settings,
            &gap0.location,
            &gap0.op,
        )
        .await
        .unwrap();

        let (gap10_chunks, gap10_merged) = get_ranges(
            ranges.as_ref(),
            &gap10.read_settings,
            &gap10.location,
            &gap10.op,
        )
        .await
        .unwrap();
        // gap=0 no merged
        assert!(!gap0_merged);
        // gap=10  merge happened
        assert!(gap10_merged);
        // compare chunks
        for (chunk0, chunk10) in gap0_chunks.iter().zip(gap10_chunks.iter()) {
            assert_eq!(*chunk0, *chunk10);
        }
    }

    #[tokio::test]
    async fn test_get_ranges_isolates_oversized_column_and_respects_fast_read() {
        use std::sync::Mutex;

        use opendal::raw::Access;
        use opendal::raw::Layer;
        use opendal::raw::LayeredAccess;
        use opendal::raw::OpList;
        use opendal::raw::OpRead;
        use opendal::raw::OpWrite;
        use opendal::raw::RpDelete;
        use opendal::raw::RpList;
        use opendal::raw::RpRead;
        use opendal::raw::RpWrite;

        #[derive(Clone, Debug, Default)]
        struct RecordingLayer {
            ranges: Arc<Mutex<Vec<Range<u64>>>>,
        }

        impl<A: Access> Layer<A> for RecordingLayer {
            type LayeredAccess = RecordingAccessor<A>;

            fn layer(&self, inner: A) -> Self::LayeredAccess {
                RecordingAccessor {
                    inner,
                    ranges: self.ranges.clone(),
                }
            }
        }

        #[derive(Clone, Debug)]
        struct RecordingAccessor<A: Access> {
            inner: A,
            ranges: Arc<Mutex<Vec<Range<u64>>>>,
        }

        impl<A: Access> LayeredAccess for RecordingAccessor<A> {
            type Inner = A;
            type Reader = A::Reader;
            type Writer = A::Writer;
            type Lister = A::Lister;
            type Deleter = A::Deleter;

            fn inner(&self) -> &Self::Inner {
                &self.inner
            }

            async fn read(
                &self,
                path: &str,
                args: OpRead,
            ) -> opendal::Result<(RpRead, Self::Reader)> {
                let range = args.range();
                if let Some(size) = range.size() {
                    self.ranges
                        .lock()
                        .unwrap()
                        .push(range.offset()..range.offset() + size);
                }
                self.inner.read(path, args).await
            }

            async fn write(
                &self,
                path: &str,
                args: OpWrite,
            ) -> opendal::Result<(RpWrite, Self::Writer)> {
                self.inner.write(path, args).await
            }

            async fn list(
                &self,
                path: &str,
                args: OpList,
            ) -> opendal::Result<(RpList, Self::Lister)> {
                self.inner.list(path, args).await
            }

            async fn delete(&self) -> opendal::Result<(RpDelete, Self::Deleter)> {
                self.inner.delete().await
            }
        }

        let payload: Vec<u8> = (0..8192).map(|i| (i % 251) as u8).collect();
        let layer = RecordingLayer::default();
        let recorded = layer.ranges.clone();
        let op = Operator::new(Memory::default())
            .unwrap()
            .layer(layer)
            .finish();
        let path = "/tmp/test/unified_merge_io";
        op.write(path, payload.clone()).await.unwrap();

        // Two small leading columns + one oversized column exceeding `max_range_size`.
        // Strict post-merge span checking coalesces the two small columns into `0..1024`
        // without gluing them onto the oversized column `1024..5120`.
        let ranges = [0..512, 512..1024, 1024..5120];
        let settings = ReadSettings {
            max_gap_size: 256,
            max_range_size: 2048,
            parquet_fast_read_bytes: 1024,
            enable_cache: false,
        };
        let (chunks, merged) = get_ranges(&ranges, &settings, path, &op).await.unwrap();
        assert!(merged);
        for (chunk, range) in chunks.iter().zip(ranges.iter()) {
            assert_eq!(
                chunk.as_ref(),
                &payload[range.start as usize..range.end as usize]
            );
        }
        let mut reads = recorded.lock().unwrap().clone();
        reads.sort_unstable_by_key(|r| r.start);
        assert_eq!(reads, vec![0..1024, 1024..5120]);

        // When total span fits `parquet_fast_read_bytes`, disjoint ranges still collapse
        // into a single whole-span read.
        recorded.lock().unwrap().clear();
        let disjoint = [0..64, 4096..4160];
        let fast_settings = ReadSettings {
            max_gap_size: 0,
            max_range_size: 64,
            parquet_fast_read_bytes: 8192,
            enable_cache: false,
        };
        let (fast_chunks, fast_merged) = get_ranges(&disjoint, &fast_settings, path, &op)
            .await
            .unwrap();
        assert!(fast_merged);
        for (chunk, range) in fast_chunks.iter().zip(disjoint.iter()) {
            assert_eq!(
                chunk.as_ref(),
                &payload[range.start as usize..range.end as usize]
            );
        }
        assert_eq!(*recorded.lock().unwrap(), vec![0..4160]);
    }
}
