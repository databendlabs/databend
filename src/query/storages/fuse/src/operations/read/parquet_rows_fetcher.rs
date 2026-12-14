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
use std::collections::hash_map::Entry;
use std::future::Future;
use std::mem::size_of;
use std::sync::Arc;

use databend_common_base::runtime::run_cpu;
use databend_common_base::runtime::spawn;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::block_idx_in_segment;
use databend_common_catalog::plan::split_prefix;
use databend_common_catalog::plan::split_row_id;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_storage::ColumnNodes;
use databend_storages_common_cache::CacheAccessor;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::CacheValue;
use databend_storages_common_cache::InMemoryLruCache;
use databend_storages_common_cache::Reader;
use databend_storages_common_cache::SingleFlight;
use databend_storages_common_cache::size::hash_map as map_heap_bytes;
use databend_storages_common_cache::size::option as option_heap_bytes;
use databend_storages_common_cache::size::vec as vec_heap_bytes;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::BlockDataFile;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::ColumnMeta;
use databend_storages_common_table_meta::meta::CompactSegmentInfo;
use databend_storages_common_table_meta::meta::Compression;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::TableSnapshot;
use futures_util::TryStreamExt;
use futures_util::stream::FuturesUnordered;
use futures_util::stream::StreamExt;
use itertools::Itertools;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use super::fuse_rows_fetcher::RowsFetchMetadata;
use super::fuse_rows_fetcher::RowsFetcher;
use crate::BlockReadResult;
use crate::FuseBlockPartInfo;
use crate::FuseTable;
use crate::PartColumnGroup;
use crate::io::BlockReader;
use crate::io::FuseCaches;
use crate::io::SegmentCache;
use crate::io::SegmentInfoReader;

struct AbortOnDropTasks<T> {
    inner: FuturesUnordered<JoinHandle<T>>,
}

impl<T> AbortOnDropTasks<T> {
    fn new() -> Self {
        Self {
            inner: FuturesUnordered::new(),
        }
    }

    fn len(&self) -> usize {
        self.inner.len()
    }

    fn push(&self, task: JoinHandle<T>) {
        self.inner.push(task);
    }

    async fn next(&mut self) -> Option<std::result::Result<T, tokio::task::JoinError>> {
        self.inner.next().await
    }
}

impl<T> Drop for AbortOnDropTasks<T> {
    fn drop(&mut self) {
        for task in self.inner.iter() {
            task.abort();
        }
    }
}

pub struct RowsFetchMetadataImpl {
    // Average bytes per row
    pub row_bytes: usize,

    pub location: String,
    pub nums_rows: usize,
    pub compression: Compression,
    pub columns_meta: HashMap<ColumnId, ColumnMeta>,
    /// The group files of a split block, see [`FuseBlockPartInfo::column_groups`].
    pub column_groups: Vec<PartColumnGroup>,
}

impl RowsFetchMetadataImpl {
    fn data_files(&self) -> Vec<BlockDataFile<'_>> {
        PartColumnGroup::data_files(
            &self.location,
            &self.columns_meta,
            self.compression,
            &self.column_groups,
        )
    }

    fn mem_bytes(&self) -> usize {
        size_of::<Self>()
            + self.location.capacity()
            + map_heap_bytes(&self.columns_meta, |_, _| 0)
            + vec_heap_bytes(&self.column_groups, |g| {
                g.location.capacity()
                    + map_heap_bytes(&g.columns_meta, |_, _| 0)
                    + option_heap_bytes(&g.bloom, |b| b.location.0.capacity())
            })
    }
}

impl RowsFetchMetadata for RowsFetchMetadataImpl {
    fn row_bytes(&self) -> usize {
        self.row_bytes
    }
}

pub(super) struct ParquetRowsFetcher {
    snapshot: Option<Arc<TableSnapshot>>,
    table: Arc<FuseTable>,
    projection: Projection,
    // Column nodes of the table schema, to project the block metas.
    column_nodes: ColumnNodes,
    settings: ReadSettings,

    reader: Arc<BlockReader>,
    // Per-lane cap on concurrent S3 block/metadata requests (`max_storage_io_requests`).
    max_io_requests: usize,
    // Query-wide cap on total in-flight raw + decoding blocks across all lanes.
    in_flight_semaphore: Arc<Semaphore>,
    // Query-wide cap on concurrent S3 reads; permits are dropped before CPU decode.
    io_semaphore: Arc<Semaphore>,
    // Cross-lane cap on concurrent in-RAM Parquet block decodes (`max_threads`).
    decode_semaphore: Arc<Semaphore>,

    segment_cache: SegmentCache,
    segment_reader: SegmentInfoReader,
    // Operator-shared, byte-bounded cache of projected per-segment block metadata so
    // parallel lanes decode each segment once and retain only the fetched columns.
    fetched_segments: Arc<RowFetchSegmentCache>,
}

#[async_trait::async_trait]
impl RowsFetcher for ParquetRowsFetcher {
    type Metadata = Arc<RowsFetchMetadataImpl>;

    #[async_backtrace::framed]
    async fn initialize(&mut self) -> Result<()> {
        self.snapshot = self.table.read_table_snapshot().await?;
        Ok(())
    }
    async fn fetch_metadata(&self, block_id: u64) -> Result<Self::Metadata> {
        let (segment, block) = split_prefix(block_id);
        let blocks = self.load_segment_blocks(segment).await?;
        resolve_block_metadata(segment, block, &blocks)
    }

    async fn fetch_metadata_batch(&self, block_ids: &[u64]) -> Result<Vec<(u64, Self::Metadata)>> {
        let owner = self.table.file_owner();
        fetch_segment_block_metas(
            block_ids,
            self.max_io_requests,
            &self.fetched_segments,
            &self.segment_cache,
            &self.segment_reader,
            &self.io_semaphore,
            &self.decode_semaphore,
            |seg| self.resolve_segment_location(seg),
            |blocks| self.project_segment(blocks),
            |err| owner.missing_file_error("Segment file", err),
        )
        .await
    }

    #[async_backtrace::framed]
    async fn fetch(
        &mut self,
        row_ids: &[u64],
        metadata: &HashMap<u64, Self::Metadata>,
    ) -> Result<DataBlock> {
        // Dense output block indices for blocks in this batch (cached metadata stays separate).
        let mut tasks_indices: HashMap<u64, (u32, Vec<u32>)> = HashMap::new();
        // take rows from blocks
        let mut final_indices = Vec::with_capacity(row_ids.len());

        for row_id in row_ids {
            let (block_id, idx) = split_row_id(*row_id);
            let next_block_idx = tasks_indices.len() as u32;
            match tasks_indices.entry(block_id) {
                Entry::Occupied(mut v) => {
                    let (final_block_idx, task_indices) = v.get_mut();

                    let final_index = task_indices.len() as u32;
                    task_indices.push(idx as u32);
                    final_indices.push((*final_block_idx, final_index));
                }
                Entry::Vacant(v) => {
                    v.insert((next_block_idx, vec![idx as u32]));
                    final_indices.push((next_block_idx, 0_u32));
                }
            }
        }

        let mut final_blocks = HashMap::with_capacity(tasks_indices.len());

        // Two-layer cap: per-lane FuturesUnordered window + shared io_semaphore (released before decode).
        let max_concurrency = self.max_io_requests;
        let mut in_flight = AbortOnDropTasks::new();
        let mut tasks_indices = tasks_indices.into_iter();
        loop {
            // Fill the window up to max_concurrency.
            while in_flight.len() < max_concurrency {
                let Some((block_id, (final_take_index, task_indices))) = tasks_indices.next()
                else {
                    break;
                };
                let metadata = &metadata[&block_id];
                in_flight.push(spawn(self.fetch_block(
                    metadata.clone(),
                    final_take_index,
                    task_indices,
                )));
            }

            // Drain the first completed task to make room for the next block.
            let Some(result) = in_flight.next().await else {
                break;
            };
            let (final_index, block) = match result.expect("row-fetch task panicked") {
                Ok(v) => v,
                Err(e) => return Err(e),
            };
            final_blocks.insert(final_index, block);
        }

        let final_blocks = final_blocks
            .into_iter()
            .sorted_by_key(|(idx, _)| *idx)
            .map(|(_idx, block)| block)
            .collect::<Vec<_>>();

        // check if row index is in valid bounds cause we don't ensure rowid is valid
        for (block_idx, row_idx) in final_indices.iter() {
            if *block_idx as usize >= final_blocks.len()
                || *row_idx as usize >= final_blocks[*block_idx as usize].num_rows()
            {
                return Err(ErrorCode::Internal(format!(
                    "RowID is invalid, block idx {block_idx}, row idx {row_idx}, blocks len {}, block idx len {:?}",
                    final_blocks.len(),
                    final_blocks.get(*block_idx as usize).map(|b| b.num_rows()),
                )));
            }
        }

        Ok(DataBlock::take_blocks(&final_blocks, &final_indices))
    }
}

impl ParquetRowsFetcher {
    #[allow(clippy::too_many_arguments)]
    pub fn create(
        table: Arc<FuseTable>,
        projection: Projection,
        reader: Arc<BlockReader>,
        settings: ReadSettings,
        max_io_requests: usize,
        in_flight_semaphore: Arc<Semaphore>,
        io_semaphore: Arc<Semaphore>,
        decode_semaphore: Arc<Semaphore>,
        fetched_segments: Arc<RowFetchSegmentCache>,
    ) -> Self {
        let schema = table.schema();
        let operator = table.operator.clone();
        let segment_reader = SegmentInfoReader::new(operator, schema.clone());
        let segment_cache = FuseCaches::instance().segments.with_policy(reader.policy);
        let column_nodes = ColumnNodes::new_from_schema(&schema.as_ref().into(), Some(&schema));
        ParquetRowsFetcher {
            table,
            snapshot: None,
            segment_reader,
            projection,
            column_nodes,
            reader,
            settings,
            max_io_requests: max_io_requests.max(1),
            in_flight_semaphore,
            io_semaphore,
            decode_semaphore,
            segment_cache,
            fetched_segments,
        }
    }

    fn resolve_segment_location(&self, segment: u64) -> Result<Location> {
        let snapshot = self.snapshot.as_ref().ok_or_else(|| {
            ErrorCode::Internal(format!(
                "RowID is invalid, table {} has no snapshot",
                self.table.name()
            ))
        })?;
        snapshot
            .segments
            .get(segment as usize)
            .cloned()
            .ok_or_else(|| {
                ErrorCode::Internal(format!(
                    "RowID is invalid, segment idx {segment}, segments len {}",
                    snapshot.segments.len()
                ))
            })
    }

    async fn load_segment_blocks(&self, segment: u64) -> Result<ProjectedSegment> {
        let location = self.resolve_segment_location(segment)?;
        let owner = self.table.file_owner();
        load_segment_blocks_cached(
            &self.fetched_segments,
            &self.segment_cache,
            &self.segment_reader,
            &self.io_semaphore,
            &self.decode_semaphore,
            segment,
            &location,
            |blocks| self.project_segment(blocks),
            |err| owner.missing_file_error("Segment file", err),
        )
        .await
    }

    fn project_segment(&self, blocks: &[Arc<BlockMeta>]) -> Result<ProjectedSegment> {
        let projected = blocks
            .iter()
            .map(|block_meta| {
                if block_meta.row_count == 0 {
                    Ok(Err(block_meta.location.0.clone().into_boxed_str()))
                } else {
                    self.build_metadata(block_meta).map(|m| Ok(Arc::new(m)))
                }
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Arc::new(projected))
    }

    fn fetch_block(
        &self,
        metadata: Arc<RowsFetchMetadataImpl>,
        final_index: u32,
        take_indices: Vec<u32>,
    ) -> impl Future<Output = Result<(u32, DataBlock)>> + use<> {
        {
            let settings = self.settings;
            let reader = self.reader.clone();
            let in_flight_semaphore = self.in_flight_semaphore.clone();
            let io_semaphore = self.io_semaphore.clone();
            let decode_semaphore = self.decode_semaphore.clone();
            async move {
                let read_reader = reader.clone();
                let read_metadata = metadata.clone();
                run_staged_fetch_step(
                    in_flight_semaphore,
                    io_semaphore,
                    decode_semaphore,
                    async move {
                        read_reader
                            .read_files_by_merge_io(&settings, &read_metadata.data_files(), &None)
                            .await
                    },
                    move |chunk| {
                        let block = Self::build_block(&reader, &metadata, chunk)?;
                        check_take_indices(&block, &take_indices, &metadata.location)?;
                        Ok((final_index, block.take(take_indices.as_slice())?))
                    },
                )
                .await
            }
        }
    }

    fn build_metadata(&self, block_meta: &BlockMeta) -> Result<RowsFetchMetadataImpl> {
        let part_info = FuseTable::projection_part(
            block_meta,
            &None,
            &self.column_nodes,
            None,
            &self.projection,
        );

        let fuse_part = FuseBlockPartInfo::from_part(&part_info)?;

        let compression_ratio = block_meta.block_size as f64 / block_meta.file_size as f64;
        let mut average_bytes = 0;
        for (column_id, column_meta) in &fuse_part.columns_meta {
            if let Some(columns_stat) = &fuse_part.columns_stat {
                if let Some(column_stat) = columns_stat.get(column_id) {
                    average_bytes += column_stat.in_memory_size as usize / fuse_part.nums_rows;

                    continue;
                }
            }

            let compressed_size = column_meta.read_bytes(&None);
            let estimate_memory_size = (compressed_size as f64 * compression_ratio) as usize;
            average_bytes += estimate_memory_size / fuse_part.nums_rows;
        }

        Ok(RowsFetchMetadataImpl {
            row_bytes: average_bytes,
            nums_rows: fuse_part.nums_rows,
            compression: fuse_part.compression,
            location: fuse_part.location.clone(),
            columns_meta: fuse_part.columns_meta.clone(),
            column_groups: fuse_part.column_groups.clone(),
        })
    }

    fn build_block(
        reader: &BlockReader,
        metadata: &RowsFetchMetadataImpl,
        chunk: BlockReadResult,
    ) -> Result<DataBlock> {
        let columns_chunks = chunk.columns_chunks()?;
        reader.deserialize_parquet_files(
            metadata.nums_rows,
            &metadata.data_files(),
            columns_chunks,
            None,
            None,
        )
    }
}

/// Wraps a segment `Reader` so only actual cache-miss storage reads acquire a permit from the
/// query-wide RowFetch `io_semaphore`, leaving in-memory cache hits, `SingleFlight` followers,
/// and `block_metas` CPU deserialization outside the I/O budget.
struct IoBudgetedReader<'a, R> {
    inner: &'a R,
    io_semaphore: &'a Semaphore,
}

impl<R: Reader> Reader for IoBudgetedReader<'_, R> {
    type Key = R::Key;
    type Item = R::Item;

    fn cache_key<'a>(&self, key: &'a Self::Key) -> std::borrow::Cow<'a, str> {
        self.inner.cache_key(key)
    }

    async fn read(&self, key: &Self::Key, policy: &CachePolicy) -> Result<Self::Item> {
        let _permit = self
            .io_semaphore
            .acquire()
            .await
            .expect("row-fetch io semaphore never closed");
        self.inner.read(key, policy).await
    }
}

#[allow(clippy::too_many_arguments)]
async fn load_segment_blocks_cached<R>(
    fetched_segments: &RowFetchSegmentCache,
    segment_cache: &SegmentCache,
    reader: &R,
    io_semaphore: &Semaphore,
    decode_semaphore: &Semaphore,
    segment: u64,
    location: &Location,
    project: impl FnOnce(&[Arc<BlockMeta>]) -> Result<ProjectedSegment>,
    map_read_err: impl Fn(ErrorCode) -> ErrorCode,
) -> Result<ProjectedSegment>
where
    R: Reader<Key = Location, Item = Arc<CompactSegmentInfo>>,
{
    fetched_segments
        .get_or_load(segment, || async {
            // The process-wide `segment_block_metas` cache, when enabled, saves the decode.
            if let Some(blocks) = segment_cache.lookup_block_metas(&location.0) {
                return project(&blocks);
            }
            let budgeted_reader = IoBudgetedReader {
                inner: reader,
                io_semaphore,
            };
            let compact_segment_info = segment_cache
                .get(&budgeted_reader, location.clone())
                .await
                .map_err(&map_read_err)?;
            let _decode_permit = decode_semaphore
                .acquire()
                .await
                .expect("row-fetch decode semaphore never closed");
            let cache = segment_cache.clone();
            let loc_key = location.0.clone();
            let blocks =
                run_cpu(move || cache.block_metas(&loc_key, || compact_segment_info.block_metas()))
                    .await?;
            project(&blocks)
        })
        .await
}

#[allow(clippy::too_many_arguments)]
async fn fetch_segment_block_metas<R>(
    block_ids: &[u64],
    max_io_requests: usize,
    fetched_segments: &RowFetchSegmentCache,
    segment_cache: &SegmentCache,
    reader: &R,
    io_semaphore: &Semaphore,
    decode_semaphore: &Semaphore,
    resolve_location: impl Fn(u64) -> Result<Location>,
    project: impl Fn(&[Arc<BlockMeta>]) -> Result<ProjectedSegment>,
    map_read_err: impl Fn(ErrorCode) -> ErrorCode,
) -> Result<Vec<(u64, Arc<RowsFetchMetadataImpl>)>>
where
    R: Reader<Key = Location, Item = Arc<CompactSegmentInfo>>,
{
    let mut by_seg: HashMap<u64, Vec<u64>> = HashMap::new();
    for &id in block_ids {
        by_seg.entry(split_prefix(id).0).or_default().push(id);
    }
    let resolve_ref = &resolve_location;
    let project_ref = &project;
    let map_err_ref = &map_read_err;
    let per_seg: Vec<Vec<_>> = futures_util::stream::iter(by_seg)
        .map(|(seg, ids)| async move {
            let loc = resolve_ref(seg)?;
            let blocks = load_segment_blocks_cached(
                fetched_segments,
                segment_cache,
                reader,
                io_semaphore,
                decode_semaphore,
                seg,
                &loc,
                project_ref,
                map_err_ref,
            )
            .await?;
            ids.into_iter()
                .map(|id| {
                    Ok((
                        id,
                        resolve_block_metadata(seg, split_prefix(id).1, &blocks)?,
                    ))
                })
                .collect::<Result<Vec<_>>>()
        })
        .buffer_unordered(max_io_requests)
        .try_collect()
        .await?;
    Ok(per_seg.into_iter().flatten().collect())
}

fn resolve_block_metadata(
    segment: u64,
    block: u64,
    blocks: &ProjectedSegment,
) -> Result<Arc<RowsFetchMetadataImpl>> {
    if block as usize >= blocks.len() {
        return Err(ErrorCode::Internal(format!(
            "RowID is invalid, block id {block}, blocks len {} in segment {segment}",
            blocks.len()
        )));
    }
    match &blocks[block_idx_in_segment(blocks.len(), block as usize)] {
        Ok(meta) => Ok(meta.clone()),
        Err(location) => Err(ErrorCode::Internal(format!(
            "RowID is invalid, block {location} has no rows"
        ))),
    }
}

/// A block that a row id points to holds at least that row. The row size estimate of
/// [`ParquetRowsFetcher::build_metadata`] divides by the row count of the block.
async fn run_staged_fetch_step<Chunk, Out, ReadFut, DecodeFn>(
    in_flight_semaphore: Arc<Semaphore>,
    io_semaphore: Arc<Semaphore>,
    decode_semaphore: Arc<Semaphore>,
    read_fut: ReadFut,
    decode_fn: DecodeFn,
) -> Result<Out>
where
    Chunk: Send + 'static,
    Out: Send + 'static,
    ReadFut: Future<Output = Result<Chunk>>,
    DecodeFn: FnOnce(Chunk) -> Result<Out> + Send + 'static,
{
    let _in_flight_permit = in_flight_semaphore
        .acquire_owned()
        .await
        .expect("row-fetch in-flight semaphore never closed");
    let io_permit = io_semaphore
        .acquire_owned()
        .await
        .expect("row-fetch io semaphore never closed");
    let chunk = read_fut.await?;
    drop(io_permit);

    let _decode_permit = decode_semaphore
        .acquire_owned()
        .await
        .expect("row-fetch decode semaphore never closed");
    run_cpu(move || decode_fn(chunk)).await
}

/// Validates the row offsets against the block before taking rows.
fn check_take_indices(block: &DataBlock, take_indices: &[u32], location: &str) -> Result<()> {
    let num_rows = block.num_rows();
    match take_indices.iter().find(|idx| **idx as usize >= num_rows) {
        Some(idx) => Err(ErrorCode::Internal(format!(
            "RowID is invalid, row idx {idx}, block {location} has {num_rows} rows"
        ))),
        None => Ok(()),
    }
}

/// Default and clamped byte budgets for the operator-shared projected segment metadata cache.
const DEFAULT_SEGMENT_CACHE_BYTES: usize = 256 << 20;
const MIN_SEGMENT_CACHE_BYTES: usize = 16 << 20;
const MAX_SEGMENT_CACHE_BYTES: usize = 512 << 20;

pub(super) fn segment_cache_bytes_for_memory_limit(max_memory_usage: usize) -> usize {
    if max_memory_usage == 0 {
        DEFAULT_SEGMENT_CACHE_BYTES
    } else {
        (max_memory_usage / 64).clamp(MIN_SEGMENT_CACHE_BYTES, MAX_SEGMENT_CACHE_BYTES)
    }
}

/// `Err` keeps the location of an empty (`row_count == 0`) block so lookup fails only if referenced.
type ProjectedBlock = std::result::Result<Arc<RowsFetchMetadataImpl>, Box<str>>;
type ProjectedSegment = Arc<Vec<ProjectedBlock>>;

fn projected_segment_bytes(blocks: &ProjectedSegment) -> usize {
    let arc_header = 2 * size_of::<usize>();
    size_of::<Vec<ProjectedBlock>>()
        + arc_header
        + vec_heap_bytes(blocks, |entry| match entry {
            Ok(meta) => arc_header + meta.mem_bytes(),
            Err(loc) => loc.len(),
        })
}

/// Operator-shared, byte-bounded LRU of projected segment block metadata with single-flight miss
/// coalescing across parallel `RowFetch` lanes.
pub(super) struct RowFetchSegmentCache {
    cache: InMemoryLruCache<FetchedSegment>,
    inflight: SingleFlight<ProjectedSegment>,
}

struct FetchedSegment {
    blocks: ProjectedSegment,
    bytes: usize,
}

impl From<FetchedSegment> for CacheValue<FetchedSegment> {
    fn from(value: FetchedSegment) -> Self {
        let bytes = value.bytes;
        CacheValue::new(value, bytes)
    }
}

impl RowFetchSegmentCache {
    pub(super) fn new(bytes_capacity: usize) -> Self {
        Self {
            cache: InMemoryLruCache::with_bytes_capacity(
                String::from("RowFetchSegmentCache"),
                bytes_capacity,
            ),
            inflight: SingleFlight::default(),
        }
    }

    /// Returns projected block metas of `segment`, coalescing concurrent misses.
    async fn get_or_load<F, Fut>(&self, segment: u64, load: F) -> Result<ProjectedSegment>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<ProjectedSegment>>,
    {
        let key = segment.to_string();
        if let Some(entry) = self.cache.get(&key) {
            return Ok(entry.blocks.clone());
        }
        self.inflight
            .run(&key, async {
                if let Some(entry) = self.cache.get(&key) {
                    return Ok(entry.blocks.clone());
                }
                let blocks = load().await?;
                let bytes = projected_segment_bytes(&blocks);
                if bytes <= self.cache.bytes_capacity() as usize {
                    self.cache.insert(key.clone(), FetchedSegment {
                        blocks: blocks.clone(),
                        bytes,
                    });
                }
                Ok(blocks)
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::time::Duration;

    use tokio::sync::oneshot;
    use tokio::time::timeout;

    use super::*;

    struct DropSignal(Option<oneshot::Sender<()>>);

    impl Drop for DropSignal {
        fn drop(&mut self) {
            if let Some(sender) = self.0.take() {
                let _ = sender.send(());
            }
        }
    }

    fn sample_meta(location: &str, col_count: u32) -> Arc<RowsFetchMetadataImpl> {
        use databend_storages_common_table_meta::meta::ColumnMeta;
        use databend_storages_common_table_meta::meta::SingleColumnMeta;

        let columns_meta = (0..col_count)
            .map(|id| {
                (
                    id,
                    ColumnMeta::Parquet(SingleColumnMeta {
                        offset: 0,
                        len: 16,
                        num_values: 1,
                    }),
                )
            })
            .collect();
        Arc::new(RowsFetchMetadataImpl {
            row_bytes: 8,
            location: location.to_owned(),
            nums_rows: 1,
            compression: Compression::Lz4,
            columns_meta,
            column_groups: Vec::new(),
        })
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_segment_cache_shares_coalesces_and_evicts_by_bytes() -> Result<()> {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;

        use tokio::sync::Barrier;

        let one: ProjectedSegment = Arc::new(vec![Ok(sample_meta("1/2/_b/0.parquet", 2))]);
        let one_bytes = projected_segment_bytes(&one);
        assert!(one_bytes > 0);
        // Budget fits two projected segments, so inserting a third evicts segment 0.
        let cache = Arc::new(RowFetchSegmentCache::new(one_bytes * 2 + 16));
        let loads = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(4));

        // Four concurrent lanes requesting the same cold segment coalesce into a single load.
        let mut handles = Vec::new();
        for _ in 0..4 {
            let cache = cache.clone();
            let loads = loads.clone();
            let barrier = barrier.clone();
            let one = one.clone();
            handles.push(spawn(async move {
                barrier.wait().await;
                cache
                    .get_or_load(0, || {
                        let loads = loads.clone();
                        let one = one.clone();
                        async move {
                            loads.fetch_add(1, Ordering::SeqCst);
                            tokio::time::sleep(Duration::from_millis(20)).await;
                            Ok(one)
                        }
                    })
                    .await
            }));
        }
        for h in handles {
            assert!(Arc::ptr_eq(&h.await.unwrap()?, &one));
        }
        assert_eq!(loads.load(Ordering::SeqCst), 1);

        // Filling past the byte cap evicts the LRU segment (0); oversized entries do not wipe it.
        for seg in [1_u64, 2] {
            let seg_data = one.clone();
            cache
                .get_or_load(seg, || {
                    loads.fetch_add(1, Ordering::SeqCst);
                    async move { Ok(seg_data) }
                })
                .await?;
        }
        let oversized: ProjectedSegment = Arc::new(vec![
            Ok(sample_meta("1/2/_b/big0.parquet", 2)),
            Ok(sample_meta("1/2/_b/big1.parquet", 2)),
            Ok(sample_meta("1/2/_b/big2.parquet", 2)),
        ]);
        cache
            .get_or_load(99, || async move { Ok(oversized) })
            .await?;
        assert!(cache.cache.contains_key("1") && cache.cache.contains_key("2"));
        assert!(!cache.cache.contains_key("0"));
        assert!(!cache.cache.contains_key("99"));

        assert_eq!(
            segment_cache_bytes_for_memory_limit(0),
            DEFAULT_SEGMENT_CACHE_BYTES
        );
        assert_eq!(
            segment_cache_bytes_for_memory_limit(192 << 30),
            MAX_SEGMENT_CACHE_BYTES
        );
        assert_eq!(
            segment_cache_bytes_for_memory_limit(128 << 20),
            MIN_SEGMENT_CACHE_BYTES
        );
        Ok(())
    }

    #[test]
    fn test_resolve_block_metadata_defers_empty_block_error() -> Result<()> {
        let valid = sample_meta("1/2/_b/valid.parquet", 1);
        let segment: ProjectedSegment =
            Arc::new(vec![Ok(valid.clone()), Err("1/2/_b/empty.parquet".into())]);
        // `block_idx_in_segment` indexes from the tail: block 0 is index 1 (empty), block 1 is index 0.
        assert!(Arc::ptr_eq(
            &resolve_block_metadata(0, 1, &segment)?,
            &valid
        ));
        let err = resolve_block_metadata(0, 0, &segment)
            .err()
            .expect("empty referenced block must fail");
        assert!(err.message().contains("1/2/_b/empty.parquet has no rows"));
        Ok(())
    }

    #[tokio::test]
    async fn aborts_running_and_waiting_tasks_on_drop() {
        let semaphore = Arc::new(Semaphore::new(1));
        let tasks = AbortOnDropTasks::new();

        let (running_started_tx, running_started_rx) = oneshot::channel();
        let (running_dropped_tx, running_dropped_rx) = oneshot::channel();
        let running_semaphore = semaphore.clone();
        tasks.push(spawn(async move {
            let _drop_signal = DropSignal(Some(running_dropped_tx));
            let _permit = running_semaphore.acquire_owned().await.unwrap();
            running_started_tx.send(()).unwrap();
            pending::<()>().await;
        }));

        running_started_rx.await.unwrap();

        let (waiting_started_tx, waiting_started_rx) = oneshot::channel();
        let (waiting_dropped_tx, waiting_dropped_rx) = oneshot::channel();
        let waiting_semaphore = semaphore.clone();
        tasks.push(spawn(async move {
            let _drop_signal = DropSignal(Some(waiting_dropped_tx));
            waiting_started_tx.send(()).unwrap();
            let _permit = waiting_semaphore.acquire_owned().await.unwrap();
            pending::<()>().await;
        }));

        waiting_started_rx.await.unwrap();
        drop(tasks);

        timeout(Duration::from_secs(1), running_dropped_rx)
            .await
            .expect("running task should be aborted")
            .unwrap();
        timeout(Duration::from_secs(1), waiting_dropped_rx)
            .await
            .expect("task waiting for a permit should be aborted")
            .unwrap();

        let permit = timeout(Duration::from_secs(1), semaphore.acquire())
            .await
            .expect("aborted task should release its permit")
            .unwrap();
        drop(permit);
        assert_eq!(semaphore.available_permits(), 1);
    }

    #[tokio::test]
    async fn staged_fetch_step_caps_in_flight_chunks_and_decodes() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;

        let in_flight_cap = 6usize;
        let io_cap = 4usize;
        let decode_cap = 2usize;
        let in_flight_sem = Arc::new(Semaphore::new(in_flight_cap));
        let io_sem = Arc::new(Semaphore::new(io_cap));
        let decode_sem = Arc::new(Semaphore::new(decode_cap));

        let resident_chunks = Arc::new(AtomicUsize::new(0));
        let max_resident = Arc::new(AtomicUsize::new(0));
        let active_decodes = Arc::new(AtomicUsize::new(0));
        let max_decodes = Arc::new(AtomicUsize::new(0));

        struct TrackedChunk(Arc<AtomicUsize>);
        impl Drop for TrackedChunk {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }

        let mut handles = Vec::new();
        for i in 0..32usize {
            let in_flight_sem = in_flight_sem.clone();
            let io_sem = io_sem.clone();
            let decode_sem = decode_sem.clone();
            let resident_chunks = resident_chunks.clone();
            let max_resident = max_resident.clone();
            let active_decodes = active_decodes.clone();
            let max_decodes = max_decodes.clone();
            handles.push(spawn(async move {
                run_staged_fetch_step(
                    in_flight_sem,
                    io_sem,
                    decode_sem,
                    async {
                        tokio::task::yield_now().await;
                        let cur = resident_chunks.fetch_add(1, Ordering::SeqCst) + 1;
                        max_resident.fetch_max(cur, Ordering::SeqCst);
                        Ok((i, TrackedChunk(resident_chunks)))
                    },
                    move |(idx, chunk)| {
                        let cur = active_decodes.fetch_add(1, Ordering::SeqCst) + 1;
                        max_decodes.fetch_max(cur, Ordering::SeqCst);
                        std::thread::yield_now();
                        active_decodes.fetch_sub(1, Ordering::SeqCst);
                        drop(chunk);
                        Ok(idx)
                    },
                )
                .await
                .unwrap()
            }));
        }

        for (i, h) in handles.into_iter().enumerate() {
            assert_eq!(h.await.unwrap(), i);
        }
        assert!(max_resident.load(Ordering::SeqCst) <= in_flight_cap);
        assert!(max_decodes.load(Ordering::SeqCst) <= decode_cap);
        assert_eq!(resident_chunks.load(Ordering::SeqCst), 0);
        assert_eq!(in_flight_sem.available_permits(), in_flight_cap);
        assert_eq!(io_sem.available_permits(), io_cap);
        assert_eq!(decode_sem.available_permits(), decode_cap);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn cold_segment_loads_share_io_budget_across_lanes_and_hits_bypass_it() -> Result<()> {
        use std::borrow::Cow;
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;

        use databend_storages_common_cache::CacheKind;
        use databend_storages_common_cache::CacheManager;
        use databend_storages_common_cache::kinds::segment;
        use databend_storages_common_cache::legacy::LegacyCapacity;
        use databend_storages_common_cache::legacy::LegacyStore;
        use databend_storages_common_table_meta::meta::SegmentInfo;
        use databend_storages_common_table_meta::meta::Statistics;
        use databend_storages_common_table_meta::meta::Versioned;

        struct InstrumentedSegmentReader {
            payload: Arc<CompactSegmentInfo>,
            active: AtomicUsize,
            peak: AtomicUsize,
            total: AtomicUsize,
        }

        impl Reader for InstrumentedSegmentReader {
            type Key = Location;
            type Item = Arc<CompactSegmentInfo>;

            fn cache_key<'a>(&self, key: &'a Self::Key) -> Cow<'a, str> {
                Cow::Borrowed(&key.0)
            }

            async fn read(&self, _key: &Self::Key, _policy: &CachePolicy) -> Result<Self::Item> {
                let cur = self.active.fetch_add(1, Ordering::SeqCst) + 1;
                self.peak.fetch_max(cur, Ordering::SeqCst);
                self.total.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(5)).await;
                self.active.fetch_sub(1, Ordering::SeqCst);
                Ok(self.payload.clone())
            }
        }

        let store = Arc::new(LegacyStore::new([
            (
                CacheKind::of::<segment::Info>(),
                LegacyCapacity::Bytes(4 << 20),
            ),
            (
                CacheKind::of::<segment::BlockMetas>(),
                LegacyCapacity::Items(256),
            ),
        ]));
        let segment_cache = FuseCaches::new(&CacheManager::new(store, None))
            .segments
            .clone();
        use databend_common_catalog::plan::compute_row_id_prefix;

        let io_cap = 4usize;
        let decode_cap = 2usize;
        let io_sem = Arc::new(Semaphore::new(io_cap));
        let decode_sem = Arc::new(Semaphore::new(decode_cap));
        let shared_cache = Arc::new(RowFetchSegmentCache::new(DEFAULT_SEGMENT_CACHE_BYTES));
        let active_decodes = Arc::new(AtomicUsize::new(0));
        let peak_decodes = Arc::new(AtomicUsize::new(0));
        let lanes = 8usize;
        let segs_per_lane = 8usize;

        let block = Arc::new(BlockMeta::new(
            1,
            8,
            8,
            HashMap::new(),
            HashMap::new(),
            None,
            ("1/2/_b/0.parquet".to_owned(), 0),
            None,
            0,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Compression::Lz4,
            None,
        ));
        let seg_bytes = SegmentInfo::new(vec![block], Statistics::default()).to_bytes()?;
        let reader = Arc::new(InstrumentedSegmentReader {
            payload: Arc::new(CompactSegmentInfo::from_reader(seg_bytes.as_slice())?),
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            total: AtomicUsize::new(0),
        });
        let block_meta = sample_meta("1/2/_b/0.parquet", 1);

        // 8 concurrent fetcher lanes over 64 distinct cold segments stay within both `io_cap`
        // and `decode_cap`.
        let mut handles = Vec::with_capacity(lanes);
        for lane in 0..lanes {
            let segment_cache = segment_cache.clone();
            let reader = reader.clone();
            let io_sem = io_sem.clone();
            let decode_sem = decode_sem.clone();
            let shared_cache = shared_cache.clone();
            let active_decodes = active_decodes.clone();
            let peak_decodes = peak_decodes.clone();
            let block_meta = block_meta.clone();
            handles.push(spawn(async move {
                let base = (lane * segs_per_lane) as u64;
                let block_ids: Vec<u64> = (base..base + segs_per_lane as u64)
                    .map(|s| compute_row_id_prefix(s, 0))
                    .collect();
                fetch_segment_block_metas(
                    &block_ids,
                    16,
                    &shared_cache,
                    &segment_cache,
                    reader.as_ref(),
                    &io_sem,
                    &decode_sem,
                    |s| Ok((format!("1/2/_sg/{s}.mpk"), SegmentInfo::VERSION)),
                    |_| {
                        let cur = active_decodes.fetch_add(1, Ordering::SeqCst) + 1;
                        peak_decodes.fetch_max(cur, Ordering::SeqCst);
                        std::thread::sleep(Duration::from_millis(2));
                        active_decodes.fetch_sub(1, Ordering::SeqCst);
                        Ok(Arc::new(vec![Ok(block_meta.clone())]))
                    },
                    |e| e,
                )
                .await
            }));
        }
        for h in handles {
            assert_eq!(h.await.unwrap()?.len(), segs_per_lane);
        }

        let peak = reader.peak.load(Ordering::SeqCst);
        assert!(
            peak <= io_cap,
            "expected peak concurrent cold segment reads <= {io_cap}, got {peak}"
        );
        assert!(
            peak >= 2,
            "expected concurrent multi-lane contention, got {peak}"
        );
        assert!(peak_decodes.load(Ordering::SeqCst) <= decode_cap);
        assert_eq!(reader.total.load(Ordering::SeqCst), lanes * segs_per_lane);
        assert_eq!(io_sem.available_permits(), io_cap);
        assert_eq!(decode_sem.available_permits(), decode_cap);

        // Warm cache hits in a fresh cache bypass both `io_semaphore` and the storage reader.
        let zero_io_sem = Semaphore::new(0);
        let warm_lane_cache = RowFetchSegmentCache::new(DEFAULT_SEGMENT_CACHE_BYTES);
        let warm_ids: Vec<u64> = (0..16).map(|s| compute_row_id_prefix(s, 0)).collect();
        let warm = timeout(
            Duration::from_secs(1),
            fetch_segment_block_metas(
                &warm_ids,
                16,
                &warm_lane_cache,
                &segment_cache,
                reader.as_ref(),
                &zero_io_sem,
                &decode_sem,
                |s| Ok((format!("1/2/_sg/{s}.mpk"), SegmentInfo::VERSION)),
                |_| Ok(Arc::new(vec![Ok(block_meta.clone())])),
                |e| e,
            ),
        )
        .await
        .expect("warm segment cache hits must not block on 0-permit io_semaphore")?;
        assert_eq!(warm.len(), 16);
        assert_eq!(reader.total.load(Ordering::SeqCst), lanes * segs_per_lane);
        Ok(())
    }
}
