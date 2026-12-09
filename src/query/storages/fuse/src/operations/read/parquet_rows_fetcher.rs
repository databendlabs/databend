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
use std::sync::Arc;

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
use databend_storages_common_cache::CacheValue;
use databend_storages_common_cache::InMemoryLruCache;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::BlockDataFile;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::ColumnMeta;
use databend_storages_common_table_meta::meta::Compression;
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
use crate::io::cache::BlockMetas;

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
    // Per-lane cap on concurrent S3 block/metadata requests (`max(max_threads, max_storage_io_requests)`).
    max_io_requests: usize,
    // Query-wide cap on total in-flight raw + decoding blocks across all lanes.
    in_flight_semaphore: Arc<Semaphore>,
    // Query-wide cap on concurrent S3 reads; permits are dropped before CPU decode.
    io_semaphore: Arc<Semaphore>,
    // Cross-lane cap on concurrent in-RAM Parquet block decodes (`max_threads`).
    decode_semaphore: Arc<Semaphore>,

    segment_cache: SegmentCache,
    segment_reader: SegmentInfoReader,
    // Decoded block metas of the segments this fetcher has read rows of. The
    // per-block metadata is built from them on each call: it is cheap next to
    // reading the block, and a block is looked up once per batch.
    fetched_segments: RowFetchSegmentCache,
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
        if block as usize >= blocks.len() {
            return Err(ErrorCode::Internal(format!(
                "RowID is invalid, block id {block}, blocks len {} in segment {segment}",
                blocks.len()
            )));
        }
        let block_idx = block_idx_in_segment(blocks.len(), block as usize);
        Ok(Arc::new(self.build_metadata(&blocks[block_idx])?))
    }

    async fn fetch_metadata_batch(&self, block_ids: &[u64]) -> Result<Vec<(u64, Self::Metadata)>> {
        let segs: Vec<u64> = block_ids
            .iter()
            .map(|id| split_prefix(*id).0)
            .unique()
            .collect();
        let loaded: HashMap<u64, BlockMetas> =
            futures_util::stream::iter(segs)
                .map(|seg| async move {
                    Ok::<_, ErrorCode>((seg, self.load_segment_blocks(seg).await?))
                })
                .buffer_unordered(self.max_io_requests)
                .try_collect()
                .await?;
        block_ids
            .iter()
            .map(|&id| {
                let (seg, blk) = split_prefix(id);
                let blocks = &loaded[&seg];
                if blk as usize >= blocks.len() {
                    return Err(ErrorCode::Internal(format!(
                        "RowID is invalid, block id {blk}, blocks len {} in segment {seg}",
                        blocks.len()
                    )));
                }
                let idx = block_idx_in_segment(blocks.len(), blk as usize);
                Ok((id, Arc::new(self.build_metadata(&blocks[idx])?)))
            })
            .collect()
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
    pub fn create(
        table: Arc<FuseTable>,
        projection: Projection,
        reader: Arc<BlockReader>,
        settings: ReadSettings,
        max_io_requests: usize,
        in_flight_semaphore: Arc<Semaphore>,
        io_semaphore: Arc<Semaphore>,
        decode_semaphore: Arc<Semaphore>,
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
            fetched_segments: RowFetchSegmentCache::new(SEGMENT_CACHE_CAPACITY),
        }
    }

    async fn load_segment_blocks(&self, segment: u64) -> Result<BlockMetas> {
        let snapshot = self.snapshot.clone().ok_or_else(|| {
            ErrorCode::Internal(format!(
                "RowID is invalid, table {} has no snapshot",
                self.table.name()
            ))
        })?;
        let location = snapshot.segments.get(segment as usize).ok_or_else(|| {
            ErrorCode::Internal(format!(
                "RowID is invalid, segment idx {segment}, segments len {}",
                snapshot.segments.len()
            ))
        })?;
        self.fetched_segments
            .get_or_load(segment, || async {
                // The process-wide `segment_block_metas` cache, when enabled, saves the decode.
                if let Some(blocks) = self.segment_cache.lookup_block_metas(&location.0) {
                    return Ok(blocks);
                }
                let compact_segment_info = self
                    .segment_cache
                    .get_for_table(&self.table.file_owner(), &self.segment_reader, location)
                    .await?;
                self.segment_cache
                    .block_metas(&location.0, || compact_segment_info.block_metas())
            })
            .await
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
                run_staged_fetch_step(
                    in_flight_semaphore,
                    io_semaphore,
                    decode_semaphore,
                    async {
                        reader
                            .read_files_by_merge_io(&settings, &metadata.data_files(), &None)
                            .await
                    },
                    |chunk| {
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
        check_block_row_count(block_meta)?;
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
    ReadFut: Future<Output = Result<Chunk>>,
    DecodeFn: FnOnce(Chunk) -> Result<Out>,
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
    decode_fn(chunk)
}

fn check_block_row_count(block_meta: &BlockMeta) -> Result<()> {
    if block_meta.row_count == 0 {
        return Err(ErrorCode::Internal(format!(
            "RowID is invalid, block {} has no rows",
            block_meta.location.0
        )));
    }
    Ok(())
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

/// Segments whose decoded block metas a fetcher keeps.
const SEGMENT_CACHE_CAPACITY: usize = 256;

/// Decoded block metas of segments, by segment index in the snapshot. Decoding
/// decompresses and deserializes the metas of every block of the segment, so rows
/// of many blocks of one segment decode it once rather than once per block.
struct RowFetchSegmentCache {
    cache: InMemoryLruCache<FetchedSegment>,
}

struct FetchedSegment(BlockMetas);

impl From<FetchedSegment> for CacheValue<FetchedSegment> {
    fn from(value: FetchedSegment) -> Self {
        CacheValue::new(value, 0)
    }
}

impl RowFetchSegmentCache {
    fn new(capacity: usize) -> Self {
        Self {
            cache: InMemoryLruCache::with_items_capacity(
                String::from("RowFetchSegmentCache"),
                capacity,
            ),
        }
    }

    /// The block metas of `segment`, decoded by `load` if not cached.
    async fn get_or_load<F, Fut>(&self, segment: u64, load: F) -> Result<BlockMetas>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<BlockMetas>>,
    {
        let key = segment.to_string();
        if let Some(blocks) = self.cache.get(&key) {
            return Ok(blocks.0.clone());
        }
        let blocks = load().await?;
        self.cache.insert(key, FetchedSegment(blocks.clone()));
        Ok(blocks)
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

    #[tokio::test]
    async fn test_segment_cache_decode_once() -> Result<()> {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;

        assert_eq!(SEGMENT_CACHE_CAPACITY, 256);

        let loads = AtomicUsize::new(0);
        let cache = RowFetchSegmentCache::new(2);
        let get = |segment| {
            cache.get_or_load(segment, || async {
                loads.fetch_add(1, Ordering::Relaxed);
                Ok(Arc::new(Vec::new()))
            })
        };
        // Rows of any number of blocks of one segment load it once.
        for _ in 0..5 {
            get(0).await?;
        }
        assert_eq!(loads.load(Ordering::Relaxed), 1);
        // Beyond the capacity, the least recently used segment is loaded again.
        get(1).await?;
        get(2).await?;
        assert_eq!(loads.load(Ordering::Relaxed), 3);
        get(0).await?;
        assert_eq!(loads.load(Ordering::Relaxed), 4);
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
                    |(idx, chunk)| {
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
}
