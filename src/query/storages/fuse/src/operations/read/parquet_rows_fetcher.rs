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
use std::collections::VecDeque;
use std::collections::hash_map::Entry;
use std::mem::size_of;
use std::sync::Arc;
use std::sync::OnceLock;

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
use futures_util::FutureExt;
use futures_util::TryStreamExt;
use futures_util::stream::FuturesUnordered;
use futures_util::stream::StreamExt;
use parking_lot::Mutex;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use super::fuse_rows_fetcher::RowFetchSemaphores;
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

struct AbortOnDropTasks<T>(FuturesUnordered<JoinHandle<T>>);

impl<T> AbortOnDropTasks<T> {
    fn new() -> Self {
        Self(FuturesUnordered::new())
    }
}

impl<T> Drop for AbortOnDropTasks<T> {
    fn drop(&mut self) {
        for task in self.0.iter() {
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
    column_nodes: ColumnNodes,
    settings: ReadSettings,
    reader: Arc<BlockReader>,
    max_io_requests: usize,
    // Query-wide IO/in-flight semaphores and lazy synchronous decode pool.
    semaphores: RowFetchSemaphores,
    segment_cache: SegmentCache,
    segment_reader: SegmentInfoReader,
    // Operator-shared, byte-bounded cache of projected per-segment block metadata.
    fetched_segments: Arc<RowFetchSegmentCache>,
    // Operator-shared, byte-bounded LRU of recently decoded blocks so multi-batch
    // streaming fetches on hot staging blocks skip repeated Parquet decode.
    decoded_blocks: Arc<RowFetchDecodedBlockCache>,
}

enum RawSegmentMetaEntry {
    Projected(ProjectedSegment),
    Decoded(Arc<Vec<Arc<BlockMeta>>>),
    Compact {
        location: Location,
        compact: Arc<CompactSegmentInfo>,
    },
}

pub struct RawParquetMetaBatch(Vec<(u64, Vec<u64>, RawSegmentMetaEntry)>);

struct RawBlockTaskResult {
    block_id: u64,
    final_index: u32,
    metadata: Arc<RowsFetchMetadataImpl>,
    take_indices: Vec<u32>,
    chunk: BlockReadResult,
    _in_flight_permit: OwnedSemaphorePermit,
}

type PendingFetchTask = (u64, u32, Arc<RowsFetchMetadataImpl>, Vec<u32>);
type CachedDecodedFetchHit = (u32, Arc<DataBlock>, Arc<RowsFetchMetadataImpl>, Vec<u32>);

pub struct ParquetFetchState {
    pending: VecDeque<PendingFetchTask>,
    in_flight: AbortOnDropTasks<Result<RawBlockTaskResult>>,
    ready: Vec<RawBlockTaskResult>,
    cached_hits: Vec<CachedDecodedFetchHit>,
    final_blocks: Vec<Option<DataBlock>>,
    final_indices: Vec<(u32, u32)>,
}

#[async_trait::async_trait]
impl RowsFetcher for ParquetRowsFetcher {
    type Metadata = Arc<RowsFetchMetadataImpl>;
    type RawMetaBatch = RawParquetMetaBatch;
    type FetchState = ParquetFetchState;

    fn max_meta_segments(&self) -> usize {
        self.max_io_requests
    }

    #[async_backtrace::framed]
    async fn initialize(&mut self) -> Result<()> {
        self.snapshot = self.table.read_table_snapshot().await?;
        Ok(())
    }

    async fn fetch_raw_metadata_batch(&self, block_ids: &[u64]) -> Result<Self::RawMetaBatch> {
        let owner = self.table.file_owner();
        fetch_raw_segment_block_metas(
            block_ids,
            self.max_io_requests,
            &self.fetched_segments,
            &self.segment_cache,
            &self.segment_reader,
            &self.semaphores.io,
            |seg| self.resolve_segment_location(seg),
            |err| owner.missing_file_error("Segment file", err),
        )
        .await
    }

    fn decode_metadata_batch(&self, raw: Self::RawMetaBatch) -> Result<Vec<(u64, Self::Metadata)>> {
        decode_segment_block_metas(raw, &self.fetched_segments, &self.segment_cache, |blocks| {
            self.project_segment(blocks)
        })
    }

    fn prepare_fetch(
        &self,
        row_ids: &[u64],
        metadata: &HashMap<u64, Self::Metadata>,
    ) -> Self::FetchState {
        let mut tasks_indices: HashMap<u64, (u32, Vec<u32>)> = HashMap::new();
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

        let num_blocks = tasks_indices.len();
        let mut pending = VecDeque::with_capacity(num_blocks);
        let mut cached_hits = Vec::new();
        for (block_id, (final_index, take_indices)) in tasks_indices {
            let meta = metadata[&block_id].clone();
            if let Some(block) = self.decoded_blocks.get(block_id) {
                cached_hits.push((final_index, block, meta, take_indices));
            } else {
                pending.push_back((block_id, final_index, meta, take_indices));
            }
        }

        ParquetFetchState {
            pending,
            in_flight: AbortOnDropTasks::new(),
            ready: Vec::new(),
            cached_hits,
            final_blocks: vec![None; num_blocks],
            final_indices,
        }
    }

    #[async_backtrace::framed]
    async fn poll_fetch_io(&self, state: &mut Self::FetchState) -> Result<()> {
        if state.pending.is_empty() && state.in_flight.0.is_empty() {
            return Ok(());
        }
        // Two-layer cap: per-lane FuturesUnordered window + shared in_flight/io semaphores.
        // Only await `in_flight_semaphore` when this lane has no active reads so we never
        // hold permits while blocking for additional permits (deadlock-free across lanes).
        while state.in_flight.0.len() < self.max_io_requests && !state.pending.is_empty() {
            let in_flight_permit = if state.in_flight.0.is_empty() && state.ready.is_empty() {
                self.semaphores
                    .in_flight
                    .clone()
                    .acquire_owned()
                    .await
                    .expect("row-fetch in-flight semaphore never closed")
            } else {
                match self.semaphores.in_flight.clone().try_acquire_owned() {
                    Ok(p) => p,
                    Err(_) => break,
                }
            };
            let (block_id, final_index, metadata, take_indices) =
                state.pending.pop_front().unwrap();
            let settings = self.settings;
            let reader = self.reader.clone();
            let io_semaphore = self.semaphores.io.clone();
            state.in_flight.0.push(spawn(async move {
                let io_permit = io_semaphore
                    .acquire_owned()
                    .await
                    .expect("row-fetch io semaphore never closed");
                let chunk = reader
                    .read_files_by_merge_io(&settings, &metadata.data_files(), &None)
                    .await?;
                drop(io_permit);
                Ok(RawBlockTaskResult {
                    block_id,
                    final_index,
                    metadata,
                    take_indices,
                    chunk,
                    _in_flight_permit: in_flight_permit,
                })
            }));
        }

        // Wait for the first completed S3 read, yield once so already-ready cached reads
        // coalesce into the same batch without waiting on slow network sockets, then drain
        // all completed reads so `Event::Sync` decodes them concurrently.
        if let Some(result) = state.in_flight.0.next().await {
            state.ready.push(result.expect("row-fetch task panicked")?);
            if !state.in_flight.0.is_empty() {
                tokio::task::yield_now().await;
            }
            while let Some(Some(more)) = state.in_flight.0.next().now_or_never() {
                state.ready.push(more.expect("row-fetch task panicked")?);
            }
        }
        Ok(())
    }

    fn decode_ready_or_finish(&self, state: &mut Self::FetchState) -> Result<Option<DataBlock>> {
        let cached_hits = std::mem::take(&mut state.cached_hits);
        if !cached_hits.is_empty() {
            let sliced = self.semaphores.decode_parallel(
                cached_hits,
                |(final_index, block, metadata, take_indices)| {
                    check_take_indices(&block, &take_indices, &metadata.location)?;
                    let taken = block.take(take_indices.as_slice())?;
                    Ok((final_index, taken))
                },
            )?;
            for (final_index, taken) in sliced {
                state.final_blocks[final_index as usize] = Some(taken);
            }
        }

        let ready = std::mem::take(&mut state.ready);
        if !ready.is_empty() {
            let reader = &self.reader;
            let decoded_blocks = &self.decoded_blocks;
            let decoded = self.semaphores.decode_parallel(ready, |raw| {
                let RawBlockTaskResult {
                    block_id,
                    final_index,
                    metadata,
                    take_indices,
                    chunk,
                    _in_flight_permit,
                } = raw;
                let block = Arc::new(Self::build_block(reader, &metadata, chunk)?);
                check_take_indices(&block, &take_indices, &metadata.location)?;
                let taken = block.take(take_indices.as_slice())?;
                decoded_blocks.insert(block_id, block);
                drop(_in_flight_permit);
                Ok((final_index, taken))
            })?;
            for (final_index, taken) in decoded {
                state.final_blocks[final_index as usize] = Some(taken);
            }
        }

        if !state.pending.is_empty() || !state.in_flight.0.is_empty() {
            return Ok(None);
        }

        let final_blocks: Vec<DataBlock> = state
            .final_blocks
            .drain(..)
            .map(|b| b.expect("all row-fetch blocks should be decoded"))
            .collect();

        for (block_idx, row_idx) in state.final_indices.iter() {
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

        Ok(Some(DataBlock::take_blocks(
            &final_blocks,
            &state.final_indices,
        )))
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
        semaphores: RowFetchSemaphores,
        fetched_segments: Arc<RowFetchSegmentCache>,
        decoded_blocks: Arc<RowFetchDecodedBlockCache>,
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
            semaphores,
            segment_cache,
            fetched_segments,
            decoded_blocks,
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
            if let Some(columns_stat) = &fuse_part.columns_stat
                && let Some(column_stat) = columns_stat.get(column_id)
            {
                average_bytes += column_stat.in_memory_size as usize / fuse_part.nums_rows;
                continue;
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
/// query-wide RowFetch `io_semaphore`, leaving cache hits and `SingleFlight` followers outside it.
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
async fn fetch_raw_segment_block_metas<R>(
    block_ids: &[u64],
    max_io_requests: usize,
    fetched_segments: &RowFetchSegmentCache,
    segment_cache: &SegmentCache,
    reader: &R,
    io_semaphore: &Semaphore,
    resolve_location: impl Fn(u64) -> Result<Location>,
    map_read_err: impl Fn(ErrorCode) -> ErrorCode,
) -> Result<RawParquetMetaBatch>
where
    R: Reader<Key = Location, Item = Arc<CompactSegmentInfo>>,
{
    let mut by_seg: HashMap<u64, Vec<u64>> = HashMap::new();
    for &id in block_ids {
        by_seg.entry(split_prefix(id).0).or_default().push(id);
    }
    let resolve_ref = &resolve_location;
    let map_err_ref = &map_read_err;

    // Coalesce concurrent cold segment S3 reads within this snapshot via `io_flight`,
    // and coalesce per-segment CPU decode/projection via `RowFetchSegmentCache::get_or_try_init`.
    let entries = futures_util::stream::iter(by_seg)
        .map(|(seg, ids)| async move {
            if let Some(projected) = fetched_segments.get(seg) {
                return Ok::<_, ErrorCode>((seg, ids, RawSegmentMetaEntry::Projected(projected)));
            }
            let loc = resolve_ref(seg)?;
            if let Some(blocks) = segment_cache.lookup_block_metas(&loc.0) {
                return Ok((seg, ids, RawSegmentMetaEntry::Decoded(blocks)));
            }
            let budgeted_reader = IoBudgetedReader {
                inner: reader,
                io_semaphore,
            };
            let compact = fetched_segments
                .io_flight
                .run(&loc.0, async {
                    segment_cache
                        .get(&budgeted_reader, loc.clone())
                        .await
                        .map_err(map_err_ref)
                })
                .await?;
            Ok((seg, ids, RawSegmentMetaEntry::Compact {
                location: loc,
                compact,
            }))
        })
        .buffer_unordered(max_io_requests)
        .try_collect()
        .await?;
    Ok(RawParquetMetaBatch(entries))
}

fn decode_segment_block_metas(
    raw: RawParquetMetaBatch,
    fetched_segments: &RowFetchSegmentCache,
    segment_cache: &SegmentCache,
    project: impl Fn(&[Arc<BlockMeta>]) -> Result<ProjectedSegment>,
) -> Result<Vec<(u64, Arc<RowsFetchMetadataImpl>)>> {
    let mut entries = Vec::new();
    for (seg, ids, entry) in raw.0 {
        let blocks = match entry {
            RawSegmentMetaEntry::Projected(projected) => projected,
            RawSegmentMetaEntry::Decoded(blocks) => {
                fetched_segments.get_or_try_init(seg, || project(&blocks))?
            }
            RawSegmentMetaEntry::Compact { location, compact } => fetched_segments
                .get_or_try_init(seg, || {
                    let blocks =
                        segment_cache.block_metas(&location.0, || compact.block_metas())?;
                    project(&blocks)
                })?,
        };
        for id in ids {
            entries.push((
                id,
                resolve_block_metadata(seg, split_prefix(id).1, &blocks)?,
            ));
        }
    }
    Ok(entries)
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

/// Clamped byte budgets for the operator-shared projected segment metadata cache.
#[cfg(test)]
const DEFAULT_SEGMENT_CACHE_BYTES: usize = 256 << 20;
const MIN_SEGMENT_CACHE_BYTES: usize = 16 << 20;
const MAX_SEGMENT_CACHE_BYTES: usize = 512 << 20;

/// Default and clamped byte budgets for the operator-shared decoded-block LRU cache.
/// Scales as `effective_memory_limit / 16` up to 2 GiB (resolving `default_server_memory_limit()`
/// when `max_memory_usage == 0` in OSS / default settings) so all active per-lane wide blocks
/// (60-200 MiB decoded) stay cached across `10 MiB` output batches without LRU thrashing.
const MIN_DECODED_BLOCK_CACHE_BYTES: usize = 64 << 20;
const MAX_DECODED_BLOCK_CACHE_BYTES: usize = 2048 << 20;
const MIN_DECODED_BLOCK_ENTRY_BYTES: usize = 256 << 20;

fn effective_server_memory_limit() -> usize {
    static LIMIT: OnceLock<usize> = OnceLock::new();
    *LIMIT.get_or_init(|| {
        let detected = databend_common_config::default_server_memory_limit() as usize;
        if detected == 0 { 16 << 30 } else { detected }
    })
}

pub(super) fn segment_cache_bytes_for_memory_limit(max_memory_usage: usize) -> usize {
    let effective = if max_memory_usage == 0 {
        effective_server_memory_limit()
    } else {
        max_memory_usage
    };
    (effective / 64).clamp(MIN_SEGMENT_CACHE_BYTES, MAX_SEGMENT_CACHE_BYTES)
}

pub(super) fn decoded_block_cache_bytes_for_memory_limit(max_memory_usage: usize) -> usize {
    let effective = if max_memory_usage == 0 {
        effective_server_memory_limit()
    } else {
        max_memory_usage
    };
    (effective / 16).clamp(MIN_DECODED_BLOCK_CACHE_BYTES, MAX_DECODED_BLOCK_CACHE_BYTES)
}

/// Operator-shared, strictly byte-bounded LRU of recently decoded `DataBlock`s so repeated
/// streaming batches (e.g. `10 MiB` output chunks from a few hot staging blocks) avoid
/// redundant Parquet decompression and deserialization.
pub(super) struct RowFetchDecodedBlockCache {
    cache: InMemoryLruCache<DecodedFetchBlock>,
    max_entry_bytes: usize,
}

struct DecodedFetchBlock {
    block: Arc<DataBlock>,
    bytes: usize,
}

impl From<DecodedFetchBlock> for CacheValue<DecodedFetchBlock> {
    fn from(value: DecodedFetchBlock) -> Self {
        let bytes = value.bytes;
        CacheValue::new(value, bytes)
    }
}

impl RowFetchDecodedBlockCache {
    pub(super) fn new(bytes_capacity: usize) -> Self {
        let max_entry_bytes = if bytes_capacity == 0 {
            0
        } else {
            (bytes_capacity / 2)
                .max(MIN_DECODED_BLOCK_ENTRY_BYTES)
                .min(bytes_capacity)
        };
        Self {
            cache: InMemoryLruCache::with_bytes_capacity(
                String::from("RowFetchDecodedBlockCache"),
                bytes_capacity,
            ),
            max_entry_bytes,
        }
    }

    fn get(&self, block_id: u64) -> Option<Arc<DataBlock>> {
        if self.max_entry_bytes == 0 {
            return None;
        }
        self.cache
            .get(block_id.to_string())
            .map(|entry| entry.block.clone())
    }

    fn insert(&self, block_id: u64, block: Arc<DataBlock>) {
        if self.max_entry_bytes == 0 {
            return;
        }
        let bytes = block.memory_size().max(1);
        if bytes <= self.max_entry_bytes {
            self.cache
                .insert(block_id.to_string(), DecodedFetchBlock { block, bytes });
        }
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

/// Operator-shared, byte-bounded LRU of projected segment block metadata with lock-order-safe
/// per-segment decode coalescing across parallel `RowFetch` lanes.
pub(super) struct RowFetchSegmentCache {
    cache: InMemoryLruCache<FetchedSegment>,
    io_flight: SingleFlight<Arc<CompactSegmentInfo>>,
    locks: Mutex<HashMap<u64, Arc<Mutex<()>>>>,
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
            io_flight: SingleFlight::default(),
            locks: Mutex::new(HashMap::new()),
        }
    }

    fn get(&self, segment: u64) -> Option<ProjectedSegment> {
        self.cache
            .get(segment.to_string())
            .map(|e| e.blocks.clone())
    }

    fn get_or_try_init(
        &self,
        segment: u64,
        init: impl FnOnce() -> Result<ProjectedSegment>,
    ) -> Result<ProjectedSegment> {
        if let Some(hit) = self.get(segment) {
            return Ok(hit);
        }
        let seg_lock = self
            .locks
            .lock()
            .entry(segment)
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone();
        let guard = seg_lock.lock();
        let res = match self.get(segment) {
            Some(hit) => Ok(hit),
            None => init().inspect(|blocks| {
                let bytes = projected_segment_bytes(blocks);
                if bytes <= self.cache.bytes_capacity() as usize {
                    self.cache.insert(segment.to_string(), FetchedSegment {
                        blocks: blocks.clone(),
                        bytes,
                    });
                }
            }),
        };
        drop(guard);
        let mut locks = self.locks.lock();
        if locks
            .get(&segment)
            .is_some_and(|l| Arc::ptr_eq(l, &seg_lock) && Arc::strong_count(&seg_lock) == 2)
        {
            locks.remove(&segment);
        }
        res
    }
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;
    use std::future::pending;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use databend_common_catalog::plan::compute_row_id_prefix;
    use databend_storages_common_cache::CacheKind;
    use databend_storages_common_cache::CacheManager;
    use databend_storages_common_cache::kinds::segment;
    use databend_storages_common_cache::legacy::LegacyCapacity;
    use databend_storages_common_cache::legacy::LegacyStore;
    use databend_storages_common_table_meta::meta::SegmentInfo;
    use databend_storages_common_table_meta::meta::SingleColumnMeta;
    use databend_storages_common_table_meta::meta::Statistics;
    use databend_storages_common_table_meta::meta::Versioned;
    use tokio::sync::Barrier;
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

    fn sample_meta(location: &str, col_count: u32) -> Arc<RowsFetchMetadataImpl> {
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

    fn sample_segment_reader() -> Result<Arc<InstrumentedSegmentReader>> {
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
        Ok(Arc::new(InstrumentedSegmentReader {
            payload: Arc::new(CompactSegmentInfo::from_reader(seg_bytes.as_slice())?),
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            total: AtomicUsize::new(0),
        }))
    }

    fn test_segment_cache(with_block_metas: bool) -> SegmentCache {
        let mut caps = vec![(
            CacheKind::of::<segment::Info>(),
            LegacyCapacity::Bytes(4 << 20),
        )];
        if with_block_metas {
            caps.push((
                CacheKind::of::<segment::BlockMetas>(),
                LegacyCapacity::Items(256),
            ));
        }
        let store = Arc::new(LegacyStore::new(caps));
        FuseCaches::new(&CacheManager::new(store, None))
            .segments
            .clone()
    }

    #[test]
    fn test_segment_cache_shares_coalesces_and_evicts_by_bytes() -> Result<()> {
        let one: ProjectedSegment = Arc::new(vec![Ok(sample_meta("1/2/_b/0.parquet", 2))]);
        let one_bytes = projected_segment_bytes(&one);
        assert!(one_bytes > 0);
        let cache = RowFetchSegmentCache::new(one_bytes * 2 + 16);
        let loads = AtomicUsize::new(0);
        let barrier = std::sync::Barrier::new(4);

        // 4 concurrent workers decoding the same cold segment coalesce into a single init.
        std::thread::scope(|s| {
            let handles: Vec<_> = (0..4)
                .map(|_| {
                    s.spawn(|| {
                        barrier.wait();
                        cache.get_or_try_init(0, || {
                            loads.fetch_add(1, Ordering::SeqCst);
                            std::thread::sleep(Duration::from_millis(10));
                            Ok(one.clone())
                        })
                    })
                })
                .collect();
            for h in handles {
                assert!(Arc::ptr_eq(&h.join().unwrap().unwrap(), &one));
            }
        });
        assert_eq!(loads.load(Ordering::SeqCst), 1);
        assert!(cache.locks.lock().is_empty());

        // Init errors clean up per-segment locks and allow subsequent retries.
        assert!(
            cache
                .get_or_try_init(77, || Err(ErrorCode::Internal("boom")))
                .is_err()
        );
        assert!(cache.locks.lock().is_empty());

        // Filling past the byte cap evicts LRU segment 0; oversized entries do not wipe it.
        for seg in [1_u64, 2] {
            cache.get_or_try_init(seg, || Ok(one.clone()))?;
        }
        let oversized: ProjectedSegment = Arc::new(vec![
            Ok(sample_meta("1/2/_b/big0.parquet", 2)),
            Ok(sample_meta("1/2/_b/big1.parquet", 2)),
            Ok(sample_meta("1/2/_b/big2.parquet", 2)),
        ]);
        cache.get_or_try_init(99, || Ok(oversized))?;
        assert!(cache.cache.contains_key("1") && cache.cache.contains_key("2"));
        assert!(!cache.cache.contains_key("0") && !cache.cache.contains_key("99"));
        assert!(
            (MIN_SEGMENT_CACHE_BYTES..=MAX_SEGMENT_CACHE_BYTES)
                .contains(&segment_cache_bytes_for_memory_limit(0))
        );
        assert_eq!(
            segment_cache_bytes_for_memory_limit(192 << 30),
            MAX_SEGMENT_CACHE_BYTES
        );
        assert_eq!(
            segment_cache_bytes_for_memory_limit(128 << 20),
            MIN_SEGMENT_CACHE_BYTES
        );
        assert!(
            (MIN_DECODED_BLOCK_CACHE_BYTES..=MAX_DECODED_BLOCK_CACHE_BYTES)
                .contains(&decoded_block_cache_bytes_for_memory_limit(0))
        );
        assert_eq!(
            decoded_block_cache_bytes_for_memory_limit(256 << 20),
            MIN_DECODED_BLOCK_CACHE_BYTES
        );
        assert_eq!(
            decoded_block_cache_bytes_for_memory_limit(64 << 30),
            MAX_DECODED_BLOCK_CACHE_BYTES
        );
        let wide_cache =
            RowFetchDecodedBlockCache::new(decoded_block_cache_bytes_for_memory_limit(25 << 30));
        assert!(wide_cache.max_entry_bytes >= 256 << 20);
        Ok(())
    }

    #[test]
    fn test_resolve_block_metadata_defers_empty_block_error() -> Result<()> {
        let valid = sample_meta("1/2/_b/valid.parquet", 1);
        let segment: ProjectedSegment =
            Arc::new(vec![Ok(valid.clone()), Err("1/2/_b/empty.parquet".into())]);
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
        let (run_start_tx, run_start_rx) = oneshot::channel();
        let (run_drop_tx, run_drop_rx) = oneshot::channel();
        let sem1 = semaphore.clone();
        tasks.0.push(spawn(async move {
            let _sig = DropSignal(Some(run_drop_tx));
            let _permit = sem1.acquire_owned().await.unwrap();
            run_start_tx.send(()).unwrap();
            pending::<()>().await;
        }));
        run_start_rx.await.unwrap();

        let (wait_start_tx, wait_start_rx) = oneshot::channel();
        let (wait_drop_tx, wait_drop_rx) = oneshot::channel();
        let sem2 = semaphore.clone();
        tasks.0.push(spawn(async move {
            let _sig = DropSignal(Some(wait_drop_tx));
            wait_start_tx.send(()).unwrap();
            let _permit = sem2.acquire_owned().await.unwrap();
            pending::<()>().await;
        }));
        wait_start_rx.await.unwrap();
        drop(tasks);

        timeout(Duration::from_secs(1), run_drop_rx)
            .await
            .unwrap()
            .unwrap();
        timeout(Duration::from_secs(1), wait_drop_rx)
            .await
            .unwrap()
            .unwrap();
        let _permit = timeout(Duration::from_secs(1), semaphore.acquire())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(semaphore.available_permits(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn cold_segment_loads_share_io_budget_and_coalesce_across_lanes() -> Result<()> {
        let segment_cache = test_segment_cache(true);
        let reader = sample_segment_reader()?;
        let block_meta = sample_meta("1/2/_b/0.parquet", 1);
        let (io_cap, lanes, segs_per_lane) = (4usize, 8usize, 8usize);
        let io_sem = Arc::new(Semaphore::new(io_cap));
        let shared_cache = Arc::new(RowFetchSegmentCache::new(DEFAULT_SEGMENT_CACHE_BYTES));

        // 8 lanes over 64 distinct cold segments obey `io_cap`.
        let mut handles = Vec::with_capacity(lanes);
        for lane in 0..lanes {
            let (sc, r, sem, fc, bm) = (
                segment_cache.clone(),
                reader.clone(),
                io_sem.clone(),
                shared_cache.clone(),
                block_meta.clone(),
            );
            handles.push(spawn(async move {
                let base = (lane * segs_per_lane) as u64;
                let ids: Vec<u64> = (base..base + segs_per_lane as u64)
                    .map(|s| compute_row_id_prefix(s, 0))
                    .collect();
                let raw = fetch_raw_segment_block_metas(
                    &ids,
                    16,
                    &fc,
                    &sc,
                    r.as_ref(),
                    &sem,
                    |s| Ok((format!("1/2/_sg/{s}.mpk"), SegmentInfo::VERSION)),
                    |e| e,
                )
                .await?;
                decode_segment_block_metas(raw, &fc, &sc, |_| Ok(Arc::new(vec![Ok(bm.clone())])))
            }));
        }
        for h in handles {
            assert_eq!(h.await.unwrap()?.len(), segs_per_lane);
        }
        let peak = reader.peak.load(Ordering::SeqCst);
        assert!((2..=io_cap).contains(&peak), "unexpected peak {peak}");
        assert_eq!(reader.total.load(Ordering::SeqCst), lanes * segs_per_lane);
        assert_eq!(io_sem.available_permits(), io_cap);

        // Warm segment hits bypass 0-permit `io_semaphore` and reader completely.
        let warm_ids: Vec<u64> = (0..16).map(|s| compute_row_id_prefix(s, 0)).collect();
        let warm_cache = RowFetchSegmentCache::new(DEFAULT_SEGMENT_CACHE_BYTES);
        let warm_raw = timeout(
            Duration::from_secs(1),
            fetch_raw_segment_block_metas(
                &warm_ids,
                16,
                &warm_cache,
                &segment_cache,
                reader.as_ref(),
                &Semaphore::new(0),
                |s| Ok((format!("1/2/_sg/{s}.mpk"), SegmentInfo::VERSION)),
                |e| e,
            ),
        )
        .await
        .expect("warm hits must not block on 0-permit io_semaphore")?;
        assert_eq!(
            decode_segment_block_metas(warm_raw, &warm_cache, &segment_cache, |_| Ok(Arc::new(
                vec![Ok(block_meta.clone())]
            )))?
            .len(),
            16
        );
        assert_eq!(reader.total.load(Ordering::SeqCst), lanes * segs_per_lane);

        // 8 lanes hitting the SAME 4 cold segments (reversed on odd lanes) coalesce both S3 IO
        // (via `SegmentCache` SingleFlight) and CPU projection (via `RowFetchSegmentCache`),
        // even with process-wide `segment::BlockMetas` disabled (production default).
        let coalesce_sc = test_segment_cache(false);
        let coalesce_reader = sample_segment_reader()?;
        let coalesce_fc = Arc::new(RowFetchSegmentCache::new(DEFAULT_SEGMENT_CACHE_BYTES));
        let project_calls = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(lanes));
        let num_segs = 4u64;
        let mut ch = Vec::with_capacity(lanes);
        for lane in 0..lanes {
            let (sc, r, sem, fc, bm, pc, bar) = (
                coalesce_sc.clone(),
                coalesce_reader.clone(),
                io_sem.clone(),
                coalesce_fc.clone(),
                block_meta.clone(),
                project_calls.clone(),
                barrier.clone(),
            );
            ch.push(spawn(async move {
                let mut ids: Vec<u64> =
                    (0..num_segs).map(|s| compute_row_id_prefix(s, 0)).collect();
                if lane % 2 == 1 {
                    ids.reverse();
                }
                bar.wait().await;
                let raw = fetch_raw_segment_block_metas(
                    &ids,
                    8,
                    &fc,
                    &sc,
                    r.as_ref(),
                    &sem,
                    |s| Ok((format!("1/2/_sg/{s}.mpk"), SegmentInfo::VERSION)),
                    |e| e,
                )
                .await?;
                decode_segment_block_metas(raw, &fc, &sc, |_| {
                    pc.fetch_add(1, Ordering::SeqCst);
                    std::thread::sleep(Duration::from_millis(2));
                    Ok(Arc::new(vec![Ok(bm.clone())]))
                })
            }));
        }
        for h in ch {
            assert_eq!(
                timeout(Duration::from_secs(3), h)
                    .await
                    .unwrap()
                    .unwrap()?
                    .len(),
                num_segs as usize
            );
        }
        assert_eq!(
            coalesce_reader.total.load(Ordering::SeqCst),
            num_segs as usize
        );
        assert_eq!(project_calls.load(Ordering::SeqCst), num_segs as usize);
        assert_eq!(coalesce_fc.io_flight.inflight(), 0);
        assert!(coalesce_fc.locks.lock().is_empty());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn in_flight_semaphore_protocol_is_deadlock_free_under_single_permit_multi_lane() {
        let (in_flight_sem, io_sem) = (Arc::new(Semaphore::new(1)), Arc::new(Semaphore::new(1)));
        let (resident, max_resident, active_io, max_io) = (
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
        );
        let mut handles = Vec::with_capacity(8);
        for _ in 0..8 {
            let (if_sem, io_s, res, m_res, a_io, m_io) = (
                in_flight_sem.clone(),
                io_sem.clone(),
                resident.clone(),
                max_resident.clone(),
                active_io.clone(),
                max_io.clone(),
            );
            handles.push(spawn(async move {
                let mut pending: VecDeque<usize> = (0..6).collect();
                let mut in_flight: AbortOnDropTasks<OwnedSemaphorePermit> = AbortOnDropTasks::new();
                let mut ready = Vec::new();
                let mut decoded = 0usize;
                while !pending.is_empty() || !in_flight.0.is_empty() {
                    while in_flight.0.len() < 4 && !pending.is_empty() {
                        let permit = if in_flight.0.is_empty() && ready.is_empty() {
                            if_sem.clone().acquire_owned().await.unwrap()
                        } else if let Ok(p) = if_sem.clone().try_acquire_owned() {
                            p
                        } else {
                            break;
                        };
                        pending.pop_front();
                        let (io_s, res, m_res, a_io, m_io) = (
                            io_s.clone(),
                            res.clone(),
                            m_res.clone(),
                            a_io.clone(),
                            m_io.clone(),
                        );
                        in_flight.0.push(spawn(async move {
                            let io_p = io_s.acquire_owned().await.unwrap();
                            m_io.fetch_max(
                                a_io.fetch_add(1, Ordering::SeqCst) + 1,
                                Ordering::SeqCst,
                            );
                            tokio::task::yield_now().await;
                            m_res.fetch_max(
                                res.fetch_add(1, Ordering::SeqCst) + 1,
                                Ordering::SeqCst,
                            );
                            a_io.fetch_sub(1, Ordering::SeqCst);
                            drop(io_p);
                            permit
                        }));
                    }
                    if let Some(r) = in_flight.0.next().await {
                        ready.push(r.unwrap());
                        while let Some(Some(more)) = in_flight.0.next().now_or_never() {
                            ready.push(more.unwrap());
                        }
                    }
                    for permit in ready.drain(..) {
                        res.fetch_sub(1, Ordering::SeqCst);
                        drop(permit);
                        decoded += 1;
                    }
                }
                decoded
            }));
        }
        for h in handles {
            assert_eq!(
                timeout(Duration::from_secs(2), h).await.unwrap().unwrap(),
                6
            );
        }
        assert!(max_resident.load(Ordering::SeqCst) <= 1 && max_io.load(Ordering::SeqCst) <= 1);
        assert_eq!(resident.load(Ordering::SeqCst), 0);
        assert_eq!(in_flight_sem.available_permits(), 1);
        assert_eq!(io_sem.available_permits(), 1);
    }
}
