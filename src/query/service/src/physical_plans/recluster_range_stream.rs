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

//! Streaming two-phase in-memory range-bucket processor for distributed `RECLUSTER FINAL`.
//!
//! Phase A receives range-partitioned wide blocks from `GlobalShuffle` across
//! `W` contiguous super-bucket channels per node. Remote `FlightData` frames
//! arrive untouched (`RawFlightDataMeta`) and are retained directly without
//! decompressing/recompressing; only local-node blocks are adaptively compressed
//! into Arrow IPC + fast `zstd` chunks.
//!
//! Phase B starts as soon as Phase A finishes on the local node: a memory-bounded
//! async prefetcher streams node-local tight blocks directly from S3 in
//! `(lo_bucket, hi_bucket)` ascending order while local workers cooperatively
//! unpack one contiguous super-bucket channel at a time in parallel, sort ready
//! fine buckets via inline 8-byte key-prefix comparison, and gather balanced
//! output blocks directly into `TransformSerializeBlock` — achieving full-duplex
//! S3 GET + PUT overlap with zero local disk spill and zero double-compression.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Instant;

use arrow_flight::FlightData;
use arrow_schema::Schema as ArrowSchema;
use databend_common_base::runtime::GlobalIORuntime;
use databend_common_base::runtime::spawn_blocking;
use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::AbortChecker;
use databend_common_catalog::table_context::TableContext;
use databend_common_catalog::table_context::TableContextQueryState;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockIndex;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRef;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::PipeItem;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline_transforms::sorts::core::RowConverter;
use databend_common_pipeline_transforms::sorts::core::Rows;
use databend_common_pipeline_transforms::sorts::core::SortKeyDescription;
use databend_common_pipeline_transforms::sorts::core::VariableRowConverter;
use databend_common_storages_fuse::FuseBlockPartInfo;
use databend_common_storages_fuse::FuseStorageFormat;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::BlockReader;
use databend_common_storages_fuse::operations::NodeTightBlocks;
use databend_common_storages_fuse::operations::route_key_to_bucket;
use databend_common_storages_fuse::statistics::ClusterStatsGenerator;
use databend_storages_common_io::ReadSettings;
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use log::debug;
use opendal::Buffer;
use tokio::sync::Notify;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use crate::physical_plans::physical_recluster_range::bucket_to_local_channel;
use crate::servers::flight::v1::network::inbound::RawFlightDataMeta;
use crate::servers::flight::v1::network::wire_format::deserialize_flight_data;
use crate::servers::flight::v1::network::wire_format::flight_data_size;
use crate::sessions::QueryContext;
use crate::sessions::TableContextSettings;
use crate::spillers::LocalIpcZstdLayout;
use crate::spillers::deserialize_local_ipc_zstd;
use crate::spillers::serialize_local_ipc_zstd_with_level;

/// Minimum buffered uncompressed bytes before compressing a local Phase-A chunk
/// or an oversized Phase-B channel-unpack overflow chunk.
const COMPRESS_CHUNK_BYTES: usize = 8 * 1024 * 1024;
/// Fast zstd level for Phase-A local chunks while comfortably below budget
/// (~7.5x on JSON).
const PHASE_A_FAST_ZSTD_LEVEL: i32 = -5;
/// Tighter zstd level when Phase-A compressed RAM crosses 60% of budget
/// (~10.9x on JSON).
const PHASE_A_TIGHT_ZSTD_LEVEL: i32 = 1;

struct CompressedChunk {
    layout: LocalIpcZstdLayout,
    data: Vec<u8>,
}

/// Per-channel Phase-A buffer populated lock-free by worker `worker_id`.
#[derive(Default)]
struct ChannelPhaseA {
    remote_frames: Vec<FlightData>,
    local_uncomp: Vec<DataBlock>,
    local_uncomp_bytes: usize,
    local_compressed: Vec<CompressedChunk>,
}

/// Per-fine-bucket Phase-A inputs unpacked lazily from the bucket's owning channel.
#[derive(Default)]
struct BucketPhaseA {
    uncomp: Vec<DataBlock>,
    uncomp_bytes: usize,
    compressed: Vec<CompressedChunk>,
}

enum UnpackItem {
    Remote(FlightData),
    LocalCompressed(CompressedChunk),
    LocalUncomp(DataBlock),
}

struct UnpackWork {
    ch: usize,
    lo: usize,
    hi: usize,
    item: UnpackItem,
}

struct ActiveChannelUnpack {
    ch: usize,
    lo: usize,
    hi: usize,
    items: Vec<UnpackItem>,
    remaining_items: usize,
}

struct UnpackCoordinator {
    next_channel: usize,
    last_opened_channel: usize,
    active: Option<ActiveChannelUnpack>,
    open_channels: usize,
    channel_had_items: Vec<bool>,
    channel_buckets_left: Vec<usize>,
}

/// RAII reservation tracking in-flight tight-block memory before async S3 read
/// starts, releasing automatically on abort/error or transferring ownership
/// after decode into `tight_buckets`.
struct TightReservationGuard {
    state: Arc<NodeReclusterState>,
    reserved: usize,
}

impl TightReservationGuard {
    fn new(state: Arc<NodeReclusterState>, est_bytes: usize) -> Self {
        state
            .live_tight_bytes
            .fetch_add(est_bytes, Ordering::Relaxed);
        Self {
            state,
            reserved: est_bytes,
        }
    }

    /// Reconcile initial estimate with decoded `DataBlock` bytes and transfer
    /// accounting ownership to `tight_buckets`.
    fn commit(mut self, actual_bytes: usize) {
        if actual_bytes >= self.reserved {
            let diff = actual_bytes - self.reserved;
            if diff > 0 {
                self.state
                    .live_tight_bytes
                    .fetch_add(diff, Ordering::Relaxed);
            }
        } else {
            let diff = self.reserved - actual_bytes;
            self.state
                .live_tight_bytes
                .fetch_sub(diff, Ordering::Relaxed);
            self.state.tight_notify.notify_waiters();
        }
        self.reserved = 0;
    }
}

impl Drop for TightReservationGuard {
    fn drop(&mut self) {
        if self.reserved > 0 {
            self.state
                .live_tight_bytes
                .fetch_sub(self.reserved, Ordering::Relaxed);
            self.state.tight_notify.notify_waiters();
        }
    }
}

/// RAII task set backed by `FuturesUnordered<JoinHandle<_>>` so aborting or
/// dropping the tight-block prefetcher immediately aborts all in-flight reads.
struct AbortOnDropTasks(FuturesUnordered<JoinHandle<Result<()>>>);

impl AbortOnDropTasks {
    fn new() -> Self {
        Self(FuturesUnordered::new())
    }

    fn len(&self) -> usize {
        self.0.len()
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn spawn(&mut self, fut: impl std::future::Future<Output = Result<()>> + Send + 'static) {
        self.0.push(GlobalIORuntime::instance().spawn(fut));
    }

    fn abort_all(&mut self) {
        for handle in self.0.iter() {
            handle.abort();
        }
        self.0.clear();
    }
}

impl Drop for AbortOnDropTasks {
    fn drop(&mut self) {
        self.abort_all();
    }
}

/// Shared per-node state coordinating Phase-A zero-double-compression ingestion,
/// Phase-B tight-block S3 prefetching, cooperative channel unpacking, and
/// work-stealing bucket sort across all local worker threads.
pub(crate) struct NodeReclusterState {
    abort_checker: AbortChecker,
    block_reader: Arc<BlockReader>,
    read_settings: ReadSettings,
    storage_format: FuseStorageFormat,
    cluster_stats_gen: ClusterStatsGenerator,
    sort_schema: DataSchemaRef,
    arrow_schema: Arc<ArrowSchema>,
    split_keys: Arc<[Vec<u8>]>,
    key_desc: SortKeyDescription,
    buckets_per_node: usize,
    node_bucket_start: usize,
    rows_per_block: usize,
    bytes_per_block: usize,
    effective_spill_limit: usize,
    num_workers: usize,
    live_workers: AtomicUsize,
    phase_a_done: AtomicUsize,

    channel_ranges: Vec<(usize, usize)>,
    bucket_to_channel: Vec<usize>,
    channels: Vec<Mutex<ChannelPhaseA>>,
    buckets: Vec<Mutex<BucketPhaseA>>,
    total_phase_a_uncomp: AtomicUsize,
    total_phase_a_comp: AtomicUsize,
    initial_phase_a_comp: AtomicUsize,
    compress_threshold_bytes: usize,
    in_mem_comp_budget: usize,
    schema_cache: OnceLock<(DataSchemaRef, Arc<ArrowSchema>)>,

    unpack_coord: Mutex<UnpackCoordinator>,
    live_unpacked_phase_a_bytes: AtomicUsize,
    unpack_trigger_bytes: usize,
    max_unpacked_phase_a_bytes: usize,
    unpack_notify: Notify,

    tight_blocks: NodeTightBlocks,
    tight_buckets: Vec<Mutex<Vec<DataBlock>>>,
    /// Per-bucket readiness counter: `tight_remaining[b] + 1` (the `+ 1` waits
    /// for the bucket's owning Phase-A channel to finish unpacking).
    bucket_blockers: Vec<AtomicUsize>,
    /// Remaining unread tight blocks covering each local bucket `b`.
    tight_blockers: Vec<AtomicUsize>,
    buckets_dispatched: AtomicUsize,
    live_tight_bytes: AtomicUsize,
    tight_budget_bytes: usize,
    tight_decode_permits: Arc<Semaphore>,
    tight_notify: Notify,

    ready_tx: async_channel::Sender<Result<usize>>,
    ready_rx: async_channel::Receiver<Result<usize>>,
    sort_permits: Arc<Semaphore>,
    salt: AtomicUsize,
    prefetch_handle: Mutex<Option<JoinHandle<()>>>,

    start_time: Instant,
    phase_a_remote_frames: AtomicUsize,
    phase_a_remote_bytes: AtomicUsize,
    phase_a_local_comp_bytes: AtomicUsize,
    phase_b_start: OnceLock<Instant>,
    buckets_finished: AtomicUsize,
    output_blocks_emitted: AtomicUsize,
}

impl Drop for NodeReclusterState {
    fn drop(&mut self) {
        if let Some(handle) = self.prefetch_handle.get_mut().unwrap().take() {
            handle.abort();
        }
        for ch in &mut self.channels {
            let c = ch.get_mut().unwrap();
            c.remote_frames.clear();
            c.local_compressed.clear();
            c.local_uncomp.clear();
        }
        for bucket in &mut self.buckets {
            let b = bucket.get_mut().unwrap();
            b.compressed.clear();
            b.uncomp.clear();
        }
        for tight in &mut self.tight_buckets {
            tight.get_mut().unwrap().clear();
        }
    }
}

impl NodeReclusterState {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn try_new(
        ctx: Arc<QueryContext>,
        table: &FuseTable,
        cluster_stats_gen: ClusterStatsGenerator,
        sort_schema: DataSchemaRef,
        split_keys: Arc<[Vec<u8>]>,
        key_desc: SortKeyDescription,
        buckets_per_node: usize,
        node_bucket_start: usize,
        rows_per_block: usize,
        bytes_per_block: usize,
        num_workers: usize,
        tight_blocks: NodeTightBlocks,
        in_mem_comp_budget: usize,
    ) -> Result<Arc<Self>> {
        let buckets_per_node = buckets_per_node.max(1);
        let num_workers = num_workers.max(1);
        let schema = table.schema_with_stream();
        let projection = Projection::Columns((0..schema.fields().len()).collect());
        let block_reader = BlockReader::create(
            ctx.clone(),
            table.file_owner(),
            table.get_operator(),
            schema,
            projection,
            CachePolicy::READ_ONLY,
        )?;
        let table_ctx: Arc<dyn TableContext> = ctx.clone();
        let read_settings = ReadSettings::from_ctx(&table_ctx)?;
        let storage_format = table.get_storage_format();
        let arrow_schema = Arc::new(ArrowSchema::from(sort_schema.as_ref()));

        let mut channel_ranges = vec![(usize::MAX, 0usize); num_workers];
        let mut bucket_to_channel = Vec::with_capacity(buckets_per_node);
        for b in 0..buckets_per_node {
            let ch = bucket_to_local_channel(b, buckets_per_node, num_workers);
            bucket_to_channel.push(ch);
            let (lo, hi) = &mut channel_ranges[ch];
            *lo = (*lo).min(b);
            *hi = (*hi).max(b + 1);
        }
        let mut channel_buckets_left = Vec::with_capacity(num_workers);
        for (lo, hi) in &mut channel_ranges {
            if *lo == usize::MAX {
                *lo = 0;
                *hi = 0;
            }
            channel_buckets_left.push(*hi - *lo);
        }

        // Every bucket waits for its owning Phase-A channel (+1) plus every
        // tight block whose span covers it.
        let bucket_blockers: Vec<AtomicUsize> =
            (0..buckets_per_node).map(|_| AtomicUsize::new(1)).collect();
        let tight_blockers: Vec<AtomicUsize> =
            (0..buckets_per_node).map(|_| AtomicUsize::new(0)).collect();
        for &(lo, hi, _) in &tight_blocks.spans {
            let lo = (lo as usize).min(buckets_per_node - 1);
            let hi = (hi as usize).min(buckets_per_node - 1);
            for b in lo..=hi {
                bucket_blockers[b].fetch_add(1, Ordering::Relaxed);
                tight_blockers[b].fetch_add(1, Ordering::Relaxed);
            }
        }

        let settings = ctx.get_settings();
        let max_mem = settings.get_max_memory_usage()? as usize;
        let query_mem = settings.get_max_query_memory_usage()? as usize;
        let ratio = settings.get_sort_spilling_memory_ratio()?;
        let effective_spill_limit = match (max_mem, query_mem) {
            (0, 0) => 4usize << 30,
            (m, 0) => m.saturating_mul(if ratio > 0 { ratio.min(100) } else { 60 }) / 100,
            (0, q) => q,
            (m, q) => (m.saturating_mul(if ratio > 0 { ratio.min(100) } else { 60 }) / 100).min(q),
        };
        let in_mem_comp_budget = if in_mem_comp_budget > 0 {
            in_mem_comp_budget
        } else {
            effective_spill_limit * 55 / 100
        };
        // Below ~4% of spill limit (e.g. ~256 MiB on a 12 GiB node), keep local
        // Phase-A chunks uncompressed so small tables pay zero compression CPU.
        let compress_threshold_bytes =
            (effective_spill_limit * 4 / 100).clamp(128 << 20, 256 << 20);
        // Sliding-window uncompressed tight-block buffer (~12% of spill limit
        // when Phase A holds compressed buffers; expands to ~22% on tight-only
        // waves where Phase-A RAM is negligible).
        let tight_budget_bytes = (effective_spill_limit * 12 / 100).clamp(384 << 20, 880 << 20);
        // Open the next channel only as the current channel drains to its last
        // bucket and unpacked memory falls below ~3% of spill limit (~192–256 MiB)
        // so two full channels never overlap in RAM simultaneously.
        let unpack_trigger_bytes = (effective_spill_limit * 3 / 100).clamp(128 << 20, 256 << 20);
        // Strictly bound unpacked Phase-A memory (accounting for scattered
        // Arrow/String Vec slack) to ~12% of spill limit (~737 MiB on 6 GiB query limit).
        let max_unpacked_phase_a_bytes =
            (effective_spill_limit * 12 / 100).clamp(512 << 20, 880 << 20);

        // Two concurrent bucket sorts keep all Parquet serializers saturated
        // while keeping active sort/gather working RAM tightly bounded.
        let max_concurrent_sorts = (num_workers / 4).clamp(2, 4);
        let (ready_tx, ready_rx) = async_channel::unbounded();

        let abort_checker = ctx.clone().get_abort_checker();
        Ok(Arc::new(Self {
            abort_checker,
            block_reader,
            read_settings,
            storage_format,
            cluster_stats_gen,
            sort_schema,
            arrow_schema,
            split_keys,
            key_desc,
            buckets_per_node,
            node_bucket_start,
            rows_per_block: rows_per_block.max(1),
            bytes_per_block: bytes_per_block.max(1 << 20),
            effective_spill_limit,
            num_workers,
            live_workers: AtomicUsize::new(num_workers),
            phase_a_done: AtomicUsize::new(0),
            channel_ranges,
            bucket_to_channel,
            channels: (0..num_workers)
                .map(|_| Mutex::new(ChannelPhaseA::default()))
                .collect(),
            buckets: (0..buckets_per_node)
                .map(|_| Mutex::new(BucketPhaseA::default()))
                .collect(),
            total_phase_a_uncomp: AtomicUsize::new(0),
            total_phase_a_comp: AtomicUsize::new(0),
            initial_phase_a_comp: AtomicUsize::new(0),
            compress_threshold_bytes,
            in_mem_comp_budget,
            schema_cache: OnceLock::new(),
            unpack_coord: Mutex::new(UnpackCoordinator {
                next_channel: 0,
                last_opened_channel: 0,
                active: None,
                open_channels: 0,
                channel_had_items: vec![false; num_workers],
                channel_buckets_left,
            }),
            live_unpacked_phase_a_bytes: AtomicUsize::new(0),
            unpack_trigger_bytes,
            max_unpacked_phase_a_bytes,
            unpack_notify: Notify::new(),
            tight_blocks,
            tight_buckets: (0..buckets_per_node)
                .map(|_| Mutex::new(Vec::new()))
                .collect(),
            bucket_blockers,
            tight_blockers,
            buckets_dispatched: AtomicUsize::new(0),
            live_tight_bytes: AtomicUsize::new(0),
            tight_budget_bytes,
            tight_decode_permits: Arc::new(Semaphore::new(2)),
            tight_notify: Notify::new(),
            ready_tx,
            ready_rx,
            sort_permits: Arc::new(Semaphore::new(max_concurrent_sorts)),
            salt: AtomicUsize::new(0),
            prefetch_handle: Mutex::new(None),
            start_time: Instant::now(),
            phase_a_remote_frames: AtomicUsize::new(0),
            phase_a_remote_bytes: AtomicUsize::new(0),
            phase_a_local_comp_bytes: AtomicUsize::new(0),
            phase_b_start: OnceLock::new(),
            buckets_finished: AtomicUsize::new(0),
            output_blocks_emitted: AtomicUsize::new(0),
        }))
    }

    /// Choose the number of parallel `TransformSerializeBlock` encoders so CPU
    /// cores stay saturated in Parquet Zstd while leaving worker headroom for
    /// sort/gather/unpack and bounding in-flight output `DataBlock` memory to
    /// ~17% of the per-node spill limit (~5 encoders on a 7-core / 6 GiB query limit).
    pub(crate) fn recommended_serializers(&self, num_workers: usize) -> usize {
        let ser_mem_budget = (self.effective_spill_limit * 17 / 100).max(384 << 20);
        let per_serializer = self.bytes_per_block.max(32 << 20);
        let by_mem = (ser_mem_budget / per_serializer).max(4);
        let max_ser = num_workers.saturating_sub(1).max(1);
        by_mem.min(max_ser).max(1)
    }

    /// Sliding-window tight-block budget: uses ~28% of spill limit on tight-heavy
    /// waves where Phase-A compressed RAM is small, and ~13% otherwise.
    #[inline]
    fn effective_tight_budget(&self) -> usize {
        if self.initial_phase_a_comp.load(Ordering::Relaxed) <= (512 << 20) {
            (self.effective_spill_limit * 28 / 100).max(self.tight_budget_bytes)
        } else {
            self.tight_budget_bytes
        }
    }

    /// Break the `prefetch_handle` <-> `Arc<NodeReclusterState>` cycle and
    /// immediately release all buffered Phase-A/Phase-B memory once the last
    /// pipeline worker is dropped (including on OOM or query cancellation).
    fn shutdown(&self) {
        self.ready_tx.close();
        self.tight_notify.notify_waiters();
        self.unpack_notify.notify_waiters();
        if let Some(handle) = self.prefetch_handle.lock().unwrap().take() {
            handle.abort();
        }
        for ch in &self.channels {
            let mut c = ch.lock().unwrap();
            c.remote_frames.clear();
            c.local_compressed.clear();
            c.local_uncomp.clear();
        }
        for bucket in &self.buckets {
            let mut b = bucket.lock().unwrap();
            b.compressed.clear();
            b.uncomp.clear();
        }
        for tight in &self.tight_buckets {
            tight.lock().unwrap().clear();
        }
    }

    fn ingest_phase_a_remote_frame(&self, worker_id: usize, flight_data: FlightData) {
        let comp_len = flight_data_size(&flight_data);
        self.channels[worker_id]
            .lock()
            .unwrap()
            .remote_frames
            .push(flight_data);
        self.total_phase_a_comp
            .fetch_add(comp_len, Ordering::Relaxed);
        self.phase_a_remote_frames.fetch_add(1, Ordering::Relaxed);
        self.phase_a_remote_bytes
            .fetch_add(comp_len, Ordering::Relaxed);
    }

    fn ingest_phase_a_local_block(&self, worker_id: usize, block: DataBlock) -> Result<()> {
        if block.is_empty() {
            return Ok(());
        }
        let block_bytes = block.memory_size();
        let to_compress = {
            let mut ch = self.channels[worker_id].lock().unwrap();
            ch.local_uncomp.push(block);
            ch.local_uncomp_bytes = ch.local_uncomp_bytes.saturating_add(block_bytes);
            let total_uncomp = self
                .total_phase_a_uncomp
                .fetch_add(block_bytes, Ordering::Relaxed)
                .saturating_add(block_bytes);
            if total_uncomp > self.compress_threshold_bytes
                && ch.local_uncomp_bytes >= COMPRESS_CHUNK_BYTES
            {
                let taken_bytes = ch.local_uncomp_bytes;
                ch.local_uncomp_bytes = 0;
                Some((std::mem::take(&mut ch.local_uncomp), taken_bytes))
            } else {
                None
            }
        };

        if let Some((blocks, taken_bytes)) = to_compress {
            let merged = if blocks.len() == 1 {
                blocks.into_iter().next().unwrap()
            } else {
                DataBlock::concat(&blocks)?
            };
            let level = self.phase_a_zstd_level();
            if let Some((layout, bytes)) =
                serialize_local_ipc_zstd_with_level(&merged, &self.schema_cache, level)?
            {
                let comp_len = bytes.len();
                self.total_phase_a_uncomp
                    .fetch_sub(taken_bytes, Ordering::Relaxed);
                self.total_phase_a_comp
                    .fetch_add(comp_len, Ordering::Relaxed);
                self.phase_a_local_comp_bytes
                    .fetch_add(comp_len, Ordering::Relaxed);
                self.channels[worker_id]
                    .lock()
                    .unwrap()
                    .local_compressed
                    .push(CompressedChunk {
                        layout,
                        data: bytes,
                    });
            } else {
                let mut ch = self.channels[worker_id].lock().unwrap();
                ch.local_uncomp.push(merged);
                ch.local_uncomp_bytes = ch.local_uncomp_bytes.saturating_add(taken_bytes);
            }
        }
        Ok(())
    }

    #[inline]
    fn phase_a_zstd_level(&self) -> i32 {
        let cur_comp = self.total_phase_a_comp.load(Ordering::Relaxed);
        if self.in_mem_comp_budget > 0
            && cur_comp >= self.in_mem_comp_budget.saturating_mul(60) / 100
        {
            PHASE_A_TIGHT_ZSTD_LEVEL
        } else {
            PHASE_A_FAST_ZSTD_LEVEL
        }
    }

    fn release_bucket_blocker(&self, bucket_id: usize) {
        if self.bucket_blockers[bucket_id].fetch_sub(1, Ordering::AcqRel) == 1 {
            let _ = self.ready_tx.try_send(Ok(bucket_id));
            self.tight_notify.notify_waiters();
            if self.buckets_dispatched.fetch_add(1, Ordering::AcqRel) + 1 == self.buckets_per_node {
                self.ready_tx.close();
            }
            self.unpack_notify.notify_waiters();
        }
    }

    fn first_unready_bucket(&self) -> usize {
        for (b, blockers) in self.bucket_blockers.iter().enumerate() {
            if blockers.load(Ordering::Acquire) > 0 {
                return b;
            }
        }
        self.buckets_per_node
    }

    fn can_open_next_channel(&self, coord: &UnpackCoordinator) -> bool {
        if coord.next_channel >= self.num_workers {
            return false;
        }
        match coord.open_channels {
            0 => true,
            1 => {
                let prev_almost_done = coord.channel_buckets_left[coord.last_opened_channel] <= 1;
                let live_unpacked = self.live_unpacked_phase_a_bytes.load(Ordering::Relaxed);
                prev_almost_done && live_unpacked < self.unpack_trigger_bytes
            }
            _ => false,
        }
    }

    fn on_phase_a_worker_done(self: &Arc<Self>) {
        let finished = self.phase_a_done.fetch_add(1, Ordering::AcqRel) + 1;
        if finished != self.num_workers {
            return;
        }
        let initial_comp = self.total_phase_a_comp.load(Ordering::Relaxed);
        self.initial_phase_a_comp
            .store(initial_comp, Ordering::Relaxed);
        let _ = self.phase_b_start.set(Instant::now());
        debug!(
            event = "recluster.stream_phase_a_done",
            phase_a_ms = self.start_time.elapsed().as_millis() as u64,
            remote_frames = self.phase_a_remote_frames.load(Ordering::Relaxed),
            remote_comp_mb = self.phase_a_remote_bytes.load(Ordering::Relaxed) / (1024 * 1024),
            local_comp_mb = self.phase_a_local_comp_bytes.load(Ordering::Relaxed) / (1024 * 1024),
            local_uncomp_mb = self.total_phase_a_uncomp.load(Ordering::Relaxed) / (1024 * 1024),
            tight_blocks = self.tight_blocks.parts.len(),
            buckets = self.buckets_per_node,
            serializers = self.recommended_serializers(self.num_workers);
            "Recluster streaming Phase A complete"
        );

        // Wake all Phase-B workers so channel 0 starts unpacking immediately
        // in parallel with the first tight-block S3 GETs.
        self.unpack_notify.notify_waiters();

        if self.tight_blocks.parts.is_empty() {
            return;
        }

        let shared = self.clone();
        let handle = GlobalIORuntime::instance().spawn(async move {
            shared.run_tight_block_prefetcher().await;
        });
        *self.prefetch_handle.lock().unwrap() = Some(handle);
    }

    fn has_unpack_work_or_can_open(&self) -> bool {
        if self.phase_a_done.load(Ordering::Acquire) < self.num_workers {
            return false;
        }
        let coord = self.unpack_coord.lock().unwrap();
        if let Some(active) = &coord.active {
            return !active.items.is_empty();
        }
        self.can_open_next_channel(&coord)
    }

    /// Claim one compressed frame / local block from the active Phase-A channel,
    /// opening the next channel in bucket order whenever memory allows.
    fn poll_unpack_work(&self) -> Option<UnpackWork> {
        if self.phase_a_done.load(Ordering::Acquire) < self.num_workers {
            return None;
        }
        let mut ready_ranges: Vec<(usize, usize)> = Vec::new();
        let work = {
            let mut coord = self.unpack_coord.lock().unwrap();
            let mut result = None;
            loop {
                if let Some(active) = &mut coord.active {
                    if let Some(item) = active.items.pop() {
                        result = Some(UnpackWork {
                            ch: active.ch,
                            lo: active.lo,
                            hi: active.hi,
                            item,
                        });
                    }
                    break;
                }

                if !self.can_open_next_channel(&coord) {
                    break;
                }

                let ch = coord.next_channel;
                coord.next_channel += 1;
                let (lo, hi) = self.channel_ranges[ch];
                let mut chan = std::mem::take(&mut *self.channels[ch].lock().unwrap());
                if chan.local_uncomp_bytes > 0 {
                    self.total_phase_a_uncomp
                        .fetch_sub(chan.local_uncomp_bytes, Ordering::Relaxed);
                    chan.local_uncomp_bytes = 0;
                }
                if lo >= hi {
                    continue;
                }

                let total_items = chan.local_uncomp.len()
                    + chan.local_compressed.len()
                    + chan.remote_frames.len();
                if total_items == 0 {
                    ready_ranges.push((lo, hi));
                    continue;
                }

                let mut items = Vec::with_capacity(total_items);
                for b in chan.local_uncomp {
                    items.push(UnpackItem::LocalUncomp(b));
                }
                for c in chan.local_compressed {
                    items.push(UnpackItem::LocalCompressed(c));
                }
                for f in chan.remote_frames {
                    items.push(UnpackItem::Remote(f));
                }

                let remaining_items = items.len();
                let first = items.pop().unwrap();
                coord.open_channels += 1;
                coord.last_opened_channel = ch;
                coord.channel_had_items[ch] = true;
                coord.active = Some(ActiveChannelUnpack {
                    ch,
                    lo,
                    hi,
                    items,
                    remaining_items,
                });
                result = Some(UnpackWork {
                    ch,
                    lo,
                    hi,
                    item: first,
                });
                break;
            }
            result
        };

        for (lo, hi) in ready_ranges {
            for b in lo..hi {
                self.release_bucket_blocker(b);
            }
        }
        if work.is_some() {
            // Invite other idle workers to unpack remaining items in this channel concurrently.
            self.unpack_notify.notify_waiters();
        }
        work
    }

    fn process_unpack_work(
        &self,
        work: UnpackWork,
        converter: &VariableRowConverter,
    ) -> Result<()> {
        let UnpackWork { ch, lo, hi, item } = work;
        let block = match item {
            UnpackItem::Remote(flight_data) => {
                let comp_len = flight_data_size(&flight_data);
                let blk =
                    deserialize_flight_data(flight_data, &self.sort_schema, &self.arrow_schema)?;
                self.total_phase_a_comp
                    .fetch_sub(comp_len, Ordering::Relaxed);
                blk
            }
            UnpackItem::LocalCompressed(chunk) => self.decompress_phase_a_chunk(chunk)?,
            UnpackItem::LocalUncomp(blk) => blk,
        };

        if !block.is_empty() {
            self.scatter_unpacked_block(lo, hi, block, converter)?;
        }

        let channel_finished = {
            let mut coord = self.unpack_coord.lock().unwrap();
            let active = coord.active.as_mut().expect("active channel unpack");
            debug_assert_eq!(active.ch, ch);
            active.remaining_items -= 1;
            if active.remaining_items == 0 {
                coord.active = None;
                true
            } else {
                false
            }
        };

        if channel_finished {
            for b in lo..hi {
                self.release_bucket_blocker(b);
            }
            self.unpack_notify.notify_waiters();
        }
        Ok(())
    }

    fn scatter_unpacked_block(
        &self,
        lo: usize,
        hi: usize,
        block: DataBlock,
        converter: &VariableRowConverter,
    ) -> Result<()> {
        let n = block.num_rows();
        if n == 0 {
            return Ok(());
        }
        if hi <= lo + 1 || self.buckets_per_node == 1 || self.split_keys.is_empty() {
            return self.push_unpacked_bucket_chunk(lo, lo, block);
        }

        let encoded = converter.convert(&block)?;
        let base_salt = self.salt.fetch_add(n, Ordering::Relaxed);
        let hi_inclusive = hi - 1;

        let mut first_b = lo;
        let mut all_same = true;
        let mut raw_buckets = Vec::with_capacity(n);
        for row_idx in 0..n {
            let global_b = route_key_to_bucket(
                &self.split_keys,
                encoded.row(row_idx),
                base_salt.wrapping_add(row_idx),
            );
            // Clamping to [lo, hi - 1] is exact even for duplicate split keys
            // spanning adjacent channels, because the sender's bucket lies in
            // [eq_lo, eq_hi] ∩ [lo, hi - 1].
            let local_b = global_b
                .saturating_sub(self.node_bucket_start)
                .clamp(lo, hi_inclusive);
            if row_idx == 0 {
                first_b = local_b;
            } else if local_b != first_b {
                all_same = false;
            }
            raw_buckets.push(local_b);
        }

        if all_same {
            return self.push_unpacked_bucket_chunk(first_b, lo, block);
        }

        let mut slot_of_bucket: HashMap<usize, u32> = HashMap::new();
        let mut present_buckets: Vec<usize> = Vec::new();
        let mut compact_indices = Vec::with_capacity(n);
        for local_b in raw_buckets {
            let slot = *slot_of_bucket.entry(local_b).or_insert_with(|| {
                let s = present_buckets.len() as u32;
                present_buckets.push(local_b);
                s
            });
            compact_indices.push(slot);
        }

        let scattered = block.scatter(&compact_indices, present_buckets.len())?;
        for (local_b, sub) in present_buckets.into_iter().zip(scattered) {
            if !sub.is_empty() {
                self.push_unpacked_bucket_chunk(local_b, lo, sub)?;
            }
        }
        Ok(())
    }

    fn push_unpacked_bucket_chunk(
        &self,
        local_b: usize,
        ch_lo: usize,
        block: DataBlock,
    ) -> Result<()> {
        let block_bytes = block.memory_size();
        let to_compress = {
            let mut bucket = self.buckets[local_b].lock().unwrap();
            bucket.uncomp.push(block);
            bucket.uncomp_bytes = bucket.uncomp_bytes.saturating_add(block_bytes);
            let live = self
                .live_unpacked_phase_a_bytes
                .fetch_add(block_bytes, Ordering::Relaxed)
                .saturating_add(block_bytes);
            // Only recompress trailing buckets when one channel exceeds the
            // unpacked RAM cap (e.g., 0%-tight single-wave wide table).
            if local_b > ch_lo
                && live > self.max_unpacked_phase_a_bytes
                && bucket.uncomp_bytes >= COMPRESS_CHUNK_BYTES
            {
                let taken_bytes = bucket.uncomp_bytes;
                bucket.uncomp_bytes = 0;
                Some((std::mem::take(&mut bucket.uncomp), taken_bytes))
            } else {
                None
            }
        };

        if let Some((blocks, taken_bytes)) = to_compress {
            let merged = if blocks.len() == 1 {
                blocks.into_iter().next().unwrap()
            } else {
                DataBlock::concat(&blocks)?
            };
            if let Some((layout, bytes)) = serialize_local_ipc_zstd_with_level(
                &merged,
                &self.schema_cache,
                PHASE_A_FAST_ZSTD_LEVEL,
            )? {
                let comp_len = bytes.len();
                self.live_unpacked_phase_a_bytes
                    .fetch_sub(taken_bytes, Ordering::Relaxed);
                self.total_phase_a_comp
                    .fetch_add(comp_len, Ordering::Relaxed);
                self.buckets[local_b]
                    .lock()
                    .unwrap()
                    .compressed
                    .push(CompressedChunk {
                        layout,
                        data: bytes,
                    });
            } else {
                let mut bucket = self.buckets[local_b].lock().unwrap();
                bucket.uncomp.push(merged);
                bucket.uncomp_bytes = bucket.uncomp_bytes.saturating_add(taken_bytes);
            }
        }
        Ok(())
    }

    async fn run_tight_block_prefetcher(self: Arc<Self>) {
        let total = self.tight_blocks.parts.len();
        let total_tight_bytes: u64 = self.tight_blocks.spans.iter().map(|s| s.2).sum();
        let avg_tight_bytes = total_tight_bytes.checked_div(total as u64).unwrap_or(0);
        let low_phase_a = self.initial_phase_a_comp.load(Ordering::Relaxed) <= (512 << 20);
        // 6 concurrent S3 GETs/node on tight-heavy waves (4 on mixed waves)
        // saturates S3 RX while keeping in-flight read-ahead memory bounded.
        let io_concurrency = if avg_tight_bytes >= 64 * 1024 * 1024 {
            if low_phase_a { 6 } else { 4 }
        } else {
            self.num_workers.clamp(4, 8)
        };
        let mut in_flight = AbortOnDropTasks::new();
        let mut next_idx = 0usize;

        while next_idx < total || !in_flight.is_empty() {
            if self.ready_tx.is_closed() || self.live_workers.load(Ordering::Acquire) == 0 {
                in_flight.abort_all();
                return;
            }
            if let Err(err) = self.abort_checker.try_check_aborting() {
                let _ = self.ready_tx.try_send(Err(err));
                self.ready_tx.close();
                self.unpack_notify.notify_waiters();
                in_flight.abort_all();
                return;
            }

            let tight_budget = self.effective_tight_budget();
            while next_idx < total && in_flight.len() < io_concurrency {
                let live = self.live_tight_bytes.load(Ordering::Relaxed);
                let (lo_u16, hi_u16, est_u64) = self.tight_blocks.spans[next_idx];
                let lo = (lo_u16 as usize).min(self.buckets_per_node - 1);
                let hi = (hi_u16 as usize).min(self.buckets_per_node - 1);
                let est_bytes = (est_u64 as usize).max(1);
                // Strictly bound lookahead tight memory to `tight_budget`;
                // bypass the cap only for 1 block at a time when the earliest
                // unready bucket is genuinely waiting on tight blocks (not
                // Phase-A channel unpack) and the ready queue is empty.
                let first_unready = self.first_unready_bucket();
                let needs_tight = first_unready < self.buckets_per_node
                    && self.tight_blockers[first_unready].load(Ordering::Acquire) > 0;
                let must_read = needs_tight
                    && lo <= first_unready
                    && self.ready_rx.is_empty()
                    && in_flight.is_empty();
                if live.saturating_add(est_bytes) > tight_budget && !must_read {
                    break;
                }

                let part_ptr = self.tight_blocks.parts.partitions[next_idx].clone();
                next_idx += 1;

                // Reserve memory BEFORE spawning the async S3 GET so in-flight
                // wide blocks are counted immediately against `tight_budget_bytes`.
                let reservation = TightReservationGuard::new(self.clone(), est_bytes);
                let shared = self.clone();
                in_flight.spawn(async move {
                    shared
                        .read_and_dispatch_tight_block(part_ptr, lo, hi, reservation)
                        .await
                });
            }

            if in_flight.is_empty() && next_idx >= total {
                break;
            }

            let tight_fut = self.tight_notify.notified();
            tokio::pin!(tight_fut);
            tight_fut.as_mut().enable();

            tokio::select! {
                Some(joined) = in_flight.0.next(), if !in_flight.is_empty() => {
                    match joined {
                        Ok(Ok(())) => {}
                        Ok(Err(err)) => {
                            let _ = self.ready_tx.try_send(Err(err));
                            self.ready_tx.close();
                            self.unpack_notify.notify_waiters();
                            in_flight.abort_all();
                            return;
                        }
                        Err(join_err) => {
                            let _ = self.ready_tx.try_send(Err(ErrorCode::Internal(format!(
                                "tight block prefetch task cancelled: {join_err}"
                            ))));
                            self.ready_tx.close();
                            self.unpack_notify.notify_waiters();
                            in_flight.abort_all();
                            return;
                        }
                    }
                }
                _ = &mut tight_fut, if next_idx < total => {}
            }
        }
    }

    async fn read_and_dispatch_tight_block(
        self: Arc<Self>,
        part_ptr: databend_common_catalog::plan::PartInfoPtr,
        lo: usize,
        hi: usize,
        reservation: TightReservationGuard,
    ) -> Result<()> {
        let part = FuseBlockPartInfo::from_part(&part_ptr)?;
        let files = part.data_files();
        let data = self
            .block_reader
            .read_files_by_merge_io(&self.read_settings, &files, &None)
            .await?;

        // Bound concurrent Parquet decode + scatter tasks to 2 so 6 parallel
        // S3 network GETs (~90 MB compressed) never spike uncompressed decode RAM.
        let _decode_permit = self
            .tight_decode_permits
            .clone()
            .acquire_owned()
            .await
            .map_err(|err| {
                ErrorCode::Internal(format!("tight block decode semaphore closed: {err}"))
            })?;

        let shared = self.clone();
        spawn_blocking(move || -> Result<()> {
            let part = FuseBlockPartInfo::from_part(&part_ptr)?;
            let files = part.data_files();
            let mut block = shared.block_reader.deserialize_files(
                part.nums_rows,
                &files,
                data.columns_chunks()?,
                &shared.storage_format,
            )?;
            if block.is_empty() {
                reservation.commit(0);
                return Ok(());
            }
            for op in &shared.cluster_stats_gen.eval_operators {
                block = op.execute(&shared.cluster_stats_gen.func_ctx, block)?;
            }

            if lo == hi || shared.buckets_per_node == 1 || shared.split_keys.is_empty() {
                let bytes = block.memory_size();
                shared.tight_buckets[lo].lock().unwrap().push(block);
                reservation.commit(bytes);
                return Ok(());
            }

            let converter = VariableRowConverter::new(shared.key_desc.clone())?;
            let encoded = converter.convert(&block)?;
            let n = block.num_rows();
            let base_salt = shared.salt.fetch_add(n, Ordering::Relaxed);
            let span_len = hi - lo + 1;

            let mut first_slot = 0u32;
            let mut all_same = true;
            let mut indices = Vec::with_capacity(n);
            for row_idx in 0..n {
                let global_b = route_key_to_bucket(
                    &shared.split_keys,
                    encoded.row(row_idx),
                    base_salt.wrapping_add(row_idx),
                );
                let local_b = global_b.saturating_sub(shared.node_bucket_start);
                debug_assert!(
                    local_b >= lo && local_b <= hi,
                    "tight block row routed to local bucket {local_b} outside [{lo}..={hi}]"
                );
                let slot = (local_b.clamp(lo, hi) - lo) as u32;
                if row_idx == 0 {
                    first_slot = slot;
                } else if slot != first_slot {
                    all_same = false;
                }
                indices.push(slot);
            }

            if all_same {
                let target = lo + first_slot as usize;
                let bytes = block.memory_size();
                shared.tight_buckets[target].lock().unwrap().push(block);
                reservation.commit(bytes);
                return Ok(());
            }

            let scattered = block.scatter(&indices, span_len)?;
            let mut actual_bytes = 0usize;
            for (offset, sub) in scattered.into_iter().enumerate() {
                if !sub.is_empty() {
                    actual_bytes = actual_bytes.saturating_add(sub.memory_size());
                    shared.tight_buckets[lo + offset].lock().unwrap().push(sub);
                }
            }
            reservation.commit(actual_bytes);
            Ok(())
        })
        .await
        .map_err(|err| {
            ErrorCode::Internal(format!("tight block decode task cancelled: {err}"))
        })??;

        for b in lo..=hi {
            self.tight_blockers[b].fetch_sub(1, Ordering::AcqRel);
            self.release_bucket_blocker(b);
        }
        Ok(())
    }

    fn take_bucket_inputs(&self, bucket_id: usize) -> (BucketPhaseA, usize, Vec<DataBlock>, usize) {
        let phase_a = {
            let mut guard = self.buckets[bucket_id].lock().unwrap();
            std::mem::take(&mut *guard)
        };
        let phase_a_uncomp_bytes = phase_a.uncomp_bytes;
        let tight = {
            let mut guard = self.tight_buckets[bucket_id].lock().unwrap();
            std::mem::take(&mut *guard)
        };
        let tight_bytes: usize = tight.iter().map(DataBlock::memory_size).sum();
        (phase_a, phase_a_uncomp_bytes, tight, tight_bytes)
    }

    fn finish_active_bucket(
        &self,
        bucket_id: usize,
        phase_a_uncomp_bytes: usize,
        tight_bytes: usize,
    ) {
        if phase_a_uncomp_bytes > 0 {
            self.live_unpacked_phase_a_bytes
                .fetch_sub(phase_a_uncomp_bytes, Ordering::Relaxed);
        }
        if tight_bytes > 0 {
            self.live_tight_bytes
                .fetch_sub(tight_bytes, Ordering::Relaxed);
        }
        {
            let ch = self.bucket_to_channel[bucket_id];
            let mut coord = self.unpack_coord.lock().unwrap();
            if coord.channel_buckets_left[ch] > 0 {
                coord.channel_buckets_left[ch] -= 1;
                if coord.channel_buckets_left[ch] == 0 && coord.channel_had_items[ch] {
                    coord.open_channels = coord.open_channels.saturating_sub(1);
                }
            }
        }
        let done = self.buckets_finished.fetch_add(1, Ordering::AcqRel) + 1;
        if done == self.buckets_per_node {
            let phase_b_ms = self
                .phase_b_start
                .get()
                .map(|t| t.elapsed().as_millis() as u64)
                .unwrap_or(0);
            debug!(
                event = "recluster.stream_phase_b_done",
                phase_b_ms,
                total_ms = self.start_time.elapsed().as_millis() as u64,
                output_blocks = self.output_blocks_emitted.load(Ordering::Relaxed);
                "Recluster streaming Phase B complete"
            );
        }
        self.tight_notify.notify_waiters();
        self.unpack_notify.notify_waiters();
    }

    fn decompress_phase_a_chunk(&self, chunk: CompressedChunk) -> Result<DataBlock> {
        let len = chunk.data.len();
        let block = deserialize_local_ipc_zstd(&chunk.layout, Buffer::from(chunk.data))?;
        self.total_phase_a_comp.fetch_sub(len, Ordering::Relaxed);
        Ok(block)
    }
}

#[inline]
fn key_prefix_u64(key: &[u8]) -> u64 {
    let mut buf = [0u8; 8];
    let n = key.len().min(8);
    buf[..n].copy_from_slice(&key[..n]);
    u64::from_be_bytes(buf)
}

/// Partition `total_rows` into balanced output block slices respecting both
/// `rows_per_block` and `bytes_per_block` while avoiding tiny trailing slivers.
pub(crate) fn compute_balanced_output_slices(
    total_rows: usize,
    total_bytes: usize,
    rows_per_block: usize,
    bytes_per_block: usize,
) -> Vec<(usize, usize)> {
    if total_rows == 0 {
        return Vec::new();
    }
    let avg_row_bytes = (total_bytes / total_rows).max(1);
    let max_rows_by_bytes = (bytes_per_block / avg_row_bytes).max(1);
    let target_rows = rows_per_block.min(max_rows_by_bytes).max(1);
    if total_rows <= target_rows {
        return vec![(0, total_rows)];
    }
    // Fold a trailing remainder smaller than 25% of target_rows evenly across
    // the full blocks so bucket boundaries never emit tiny fragment blocks.
    let full = total_rows / target_rows;
    let rem = total_rows % target_rows;
    let num_blocks = if rem == 0 || rem * 4 < target_rows {
        full.max(1)
    } else {
        full + 1
    };
    let mut slices = Vec::with_capacity(num_blocks);
    for i in 0..num_blocks {
        let start = (total_rows * i) / num_blocks;
        let end = (total_rows * (i + 1)) / num_blocks;
        if end > start {
            slices.push((start, end));
        }
    }
    slices
}

struct ActiveBucketAccounting {
    bucket_id: usize,
    phase_a_uncomp_bytes: usize,
    tight_bytes: usize,
}

struct ActiveSortedBucket {
    accounting: ActiveBucketAccounting,
    blocks: Vec<DataBlock>,
    order: Vec<BlockIndex>,
    slices: Vec<(usize, usize)>,
    next_slice: usize,
    _permit: OwnedSemaphorePermit,
}

enum WorkerState {
    PhaseA,
    PhaseAProcess(DataBlock),
    PhaseBWait,
    PhaseBUnpack(UnpackWork),
    PhaseBSort {
        accounting: ActiveBucketAccounting,
        phase_a: BucketPhaseA,
        tight: Vec<DataBlock>,
        permit: OwnedSemaphorePermit,
    },
    PhaseBGather(ActiveSortedBucket),
    PhaseBPush {
        block: DataBlock,
        remaining: Option<ActiveSortedBucket>,
    },
    Finished,
}

/// Pipeline processor driving Phase-A zero-double-compression ingestion and
/// Phase-B cooperative channel unpacking + work-stealing in-memory sort/gather.
pub(crate) struct ReclusterStreamingBucketProcessor {
    worker_id: usize,
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    shared: Arc<NodeReclusterState>,
    converter: VariableRowConverter,
    state: WorkerState,
}

impl Drop for ReclusterStreamingBucketProcessor {
    fn drop(&mut self) {
        if self.shared.live_workers.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.shared.shutdown();
        }
    }
}

impl ReclusterStreamingBucketProcessor {
    pub(crate) fn create_item(
        worker_id: usize,
        shared: Arc<NodeReclusterState>,
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
    ) -> Result<PipeItem> {
        let converter = VariableRowConverter::new(shared.key_desc.clone())?;
        let processor = ProcessorPtr::create(Box::new(Self {
            worker_id,
            input: input.clone(),
            output: output.clone(),
            shared,
            converter,
            state: WorkerState::PhaseA,
        }));
        Ok(PipeItem::create(processor, vec![input], vec![output]))
    }

    fn enter_phase_b_sort(&mut self, bucket_id: usize, permit: OwnedSemaphorePermit) {
        let (phase_a, phase_a_uncomp_bytes, tight, tight_bytes) =
            self.shared.take_bucket_inputs(bucket_id);
        self.state = WorkerState::PhaseBSort {
            accounting: ActiveBucketAccounting {
                bucket_id,
                phase_a_uncomp_bytes,
                tight_bytes,
            },
            phase_a,
            tight,
            permit,
        };
    }

    fn build_sorted_bucket(
        &self,
        accounting: ActiveBucketAccounting,
        phase_a: BucketPhaseA,
        tight: Vec<DataBlock>,
        permit: OwnedSemaphorePermit,
    ) -> Result<Option<ActiveSortedBucket>> {
        let mut blocks =
            Vec::with_capacity(phase_a.uncomp.len() + phase_a.compressed.len() + tight.len());
        for b in phase_a.uncomp {
            if !b.is_empty() {
                blocks.push(b);
            }
        }
        for chunk in phase_a.compressed {
            let b = self.shared.decompress_phase_a_chunk(chunk)?;
            if !b.is_empty() {
                blocks.push(b);
            }
        }
        for b in tight {
            if !b.is_empty() {
                blocks.push(b);
            }
        }

        if blocks.is_empty() {
            drop(permit);
            return Ok(None);
        }

        let mut total_rows = 0usize;
        let mut total_bytes = 0usize;
        let mut encoded_blocks = Vec::with_capacity(blocks.len());
        for b in &blocks {
            total_rows += b.num_rows();
            total_bytes += b.memory_size();
            encoded_blocks.push(self.converter.convert(b)?);
        }

        // Inline the first 8 big-endian bytes of each mem-comparable key so >99%
        // of comparisons resolve in registers without touching the key arena.
        let mut keyed: Vec<(u64, u32, u32)> = Vec::with_capacity(total_rows);
        for (blk_idx, enc) in encoded_blocks.iter().enumerate() {
            let blk_u32 = blk_idx as u32;
            for row_idx in 0..enc.len() {
                keyed.push((key_prefix_u64(enc.row(row_idx)), blk_u32, row_idx as u32));
            }
        }
        keyed.sort_unstable_by(|&(p1, b1, r1), &(p2, b2, r2)| {
            p1.cmp(&p2).then_with(|| {
                encoded_blocks[b1 as usize]
                    .row(r1 as usize)
                    .cmp(encoded_blocks[b2 as usize].row(r2 as usize))
            })
        });
        drop(encoded_blocks);

        let order: Vec<BlockIndex> = keyed.into_iter().map(|(_, b, r)| (b, r)).collect();
        let slices = compute_balanced_output_slices(
            total_rows,
            total_bytes,
            self.shared.rows_per_block,
            self.shared.bytes_per_block,
        );
        if slices.is_empty() {
            drop(permit);
            return Ok(None);
        }

        Ok(Some(ActiveSortedBucket {
            accounting,
            blocks,
            order,
            slices,
            next_slice: 0,
            _permit: permit,
        }))
    }
}

#[async_trait::async_trait]
impl Processor for ReclusterStreamingBucketProcessor {
    fn name(&self) -> String {
        "ReclusterStreamingBucketProcessor".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.input.finish();
            match std::mem::replace(&mut self.state, WorkerState::Finished) {
                WorkerState::PhaseBSort { accounting, .. } => {
                    self.shared.finish_active_bucket(
                        accounting.bucket_id,
                        accounting.phase_a_uncomp_bytes,
                        accounting.tight_bytes,
                    );
                }
                WorkerState::PhaseBGather(active)
                | WorkerState::PhaseBPush {
                    remaining: Some(active),
                    ..
                } => {
                    let acc = active.accounting;
                    drop(active.blocks);
                    drop(active._permit);
                    self.shared.finish_active_bucket(
                        acc.bucket_id,
                        acc.phase_a_uncomp_bytes,
                        acc.tight_bytes,
                    );
                }
                _ => {}
            }
            return Ok(Event::Finished);
        }

        match &mut self.state {
            WorkerState::PhaseA => {
                if self.input.is_finished() {
                    self.shared.on_phase_a_worker_done();
                    self.state = WorkerState::PhaseBWait;
                    return Ok(Event::Async);
                }
                if !self.input.has_data() {
                    self.input.set_need_data();
                    return Ok(Event::NeedData);
                }
                let mut block = self.input.pull_data().unwrap()?;
                if let Some(meta) = block.take_meta() {
                    if let Some(raw) = RawFlightDataMeta::downcast_from(meta) {
                        // Zero-copy retention of already-compressed remote Flight frame.
                        self.shared
                            .ingest_phase_a_remote_frame(self.worker_id, raw.flight_data);
                        self.input.set_need_data();
                        return Ok(Event::NeedData);
                    }
                }
                if block.is_empty() {
                    self.input.set_need_data();
                    return Ok(Event::NeedData);
                }
                self.state = WorkerState::PhaseAProcess(block);
                Ok(Event::Sync)
            }
            WorkerState::PhaseAProcess(_)
            | WorkerState::PhaseBUnpack(_)
            | WorkerState::PhaseBSort { .. } => Ok(Event::Sync),
            WorkerState::PhaseBWait => Ok(Event::Async),
            WorkerState::PhaseBGather(_) => {
                if !self.output.can_push() {
                    return Ok(Event::NeedConsume);
                }
                Ok(Event::Sync)
            }
            WorkerState::PhaseBPush { .. } => {
                if !self.output.can_push() {
                    return Ok(Event::NeedConsume);
                }
                let WorkerState::PhaseBPush { block, remaining } =
                    std::mem::replace(&mut self.state, WorkerState::PhaseBWait)
                else {
                    unreachable!();
                };
                self.output.push_data(Ok(block));
                if let Some(active) = remaining {
                    self.state = WorkerState::PhaseBGather(active);
                }
                Ok(Event::NeedConsume)
            }
            WorkerState::Finished => {
                self.output.finish();
                Ok(Event::Finished)
            }
        }
    }

    fn process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.state, WorkerState::PhaseBWait) {
            WorkerState::PhaseAProcess(block) => {
                self.shared
                    .ingest_phase_a_local_block(self.worker_id, block)?;
                self.state = WorkerState::PhaseA;
                Ok(())
            }
            WorkerState::PhaseBUnpack(work) => {
                self.shared.process_unpack_work(work, &self.converter)?;
                self.state = WorkerState::PhaseBWait;
                Ok(())
            }
            WorkerState::PhaseBSort {
                accounting,
                phase_a,
                tight,
                permit,
            } => {
                let acc_id = accounting.bucket_id;
                let acc_pa = accounting.phase_a_uncomp_bytes;
                let acc_tb = accounting.tight_bytes;
                match self.build_sorted_bucket(accounting, phase_a, tight, permit)? {
                    Some(active) => {
                        self.state = WorkerState::PhaseBGather(active);
                    }
                    None => {
                        self.shared.finish_active_bucket(acc_id, acc_pa, acc_tb);
                        self.state = WorkerState::PhaseBWait;
                    }
                }
                Ok(())
            }
            WorkerState::PhaseBGather(mut active) => {
                let (start, end) = active.slices[active.next_slice];
                active.next_slice += 1;
                let gathered = DataBlock::take_blocks(&active.blocks, &active.order[start..end]);
                self.shared
                    .output_blocks_emitted
                    .fetch_add(1, Ordering::Relaxed);
                let remaining = if active.next_slice < active.slices.len() {
                    Some(active)
                } else {
                    let acc = active.accounting;
                    drop(active.blocks);
                    drop(active._permit);
                    self.shared.finish_active_bucket(
                        acc.bucket_id,
                        acc.phase_a_uncomp_bytes,
                        acc.tight_bytes,
                    );
                    None
                };
                self.state = WorkerState::PhaseBPush {
                    block: gathered,
                    remaining,
                };
                Ok(())
            }
            other => {
                self.state = other;
                Err(ErrorCode::Internal(
                    "ReclusterStreamingBucketProcessor::process called in invalid state",
                ))
            }
        }
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        if !matches!(self.state, WorkerState::PhaseBWait) {
            return Err(ErrorCode::Internal(
                "ReclusterStreamingBucketProcessor::async_process called in invalid state",
            ));
        }

        loop {
            // 1. Prefer sorting a ready bucket when a sort permit is immediately
            //    available, since draining a bucket frees unpacked + tight RAM.
            if !self.shared.ready_rx.is_empty()
                && let Ok(permit) = self.shared.sort_permits.clone().try_acquire_owned()
            {
                match self.shared.ready_rx.try_recv() {
                    Ok(bucket_res) => {
                        let bucket_id = bucket_res?;
                        self.enter_phase_b_sort(bucket_id, permit);
                        return Ok(());
                    }
                    Err(async_channel::TryRecvError::Closed) => {
                        drop(permit);
                        self.state = WorkerState::Finished;
                        return Ok(());
                    }
                    Err(async_channel::TryRecvError::Empty) => {
                        drop(permit);
                        self.shared.unpack_notify.notify_waiters();
                    }
                }
            }

            // 2. Otherwise help unpack the active (or next eligible) Phase-A channel.
            if let Some(work) = self.shared.poll_unpack_work() {
                self.state = WorkerState::PhaseBUnpack(work);
                return Ok(());
            }

            if self.shared.ready_rx.is_closed() && self.shared.ready_rx.is_empty() {
                self.state = WorkerState::Finished;
                return Ok(());
            }

            // 3. Wait for a ready bucket, a freed sort permit, or unpack work.
            let unpack_fut = self.shared.unpack_notify.notified();
            tokio::pin!(unpack_fut);
            unpack_fut.as_mut().enable();

            if self.shared.has_unpack_work_or_can_open()
                || (!self.shared.ready_rx.is_empty()
                    && self.shared.sort_permits.available_permits() > 0)
                || (self.shared.ready_rx.is_closed() && self.shared.ready_rx.is_empty())
            {
                continue;
            }
            unpack_fut.await;
        }
    }
}

/// Zero-copy slicer splitting wide blocks (`memory_size() > max_slice_bytes`)
/// before `HashShuffleWriter` so per-sender double-buffered partition builders
/// stay small during Phase A without copying column buffers.
pub(crate) struct TransformSliceWideBlocks {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    max_slice_bytes: usize,
    pending: Option<(DataBlock, usize, usize)>,
}

impl TransformSliceWideBlocks {
    pub(crate) fn create(
        input: Arc<InputPort>,
        output: Arc<OutputPort>,
        max_slice_bytes: usize,
    ) -> ProcessorPtr {
        ProcessorPtr::create(Box::new(Self {
            input,
            output,
            max_slice_bytes: max_slice_bytes.max(1 << 20),
            pending: None,
        }))
    }
}

#[async_trait::async_trait]
impl Processor for TransformSliceWideBlocks {
    fn name(&self) -> String {
        "TransformSliceWideBlocks".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.pending = None;
            self.input.finish();
            return Ok(Event::Finished);
        }

        if !self.output.can_push() {
            return Ok(Event::NeedConsume);
        }

        if let Some((block, offset, slice_rows)) = self.pending.take() {
            let num_rows = block.num_rows();
            let end = offset.saturating_add(slice_rows).min(num_rows);
            let sub = block.slice(offset..end);
            if end < num_rows {
                self.pending = Some((block, end, slice_rows));
            }
            self.output.push_data(Ok(sub));
            return Ok(Event::NeedConsume);
        }

        if self.input.is_finished() {
            self.output.finish();
            return Ok(Event::Finished);
        }

        if !self.input.has_data() {
            self.input.set_need_data();
            return Ok(Event::NeedData);
        }

        let block = self.input.pull_data().unwrap()?;
        let num_rows = block.num_rows();
        let mem = block.memory_size();
        if num_rows > 1 && mem > self.max_slice_bytes {
            let num_slices = mem.div_ceil(self.max_slice_bytes).max(2);
            let slice_rows = num_rows.div_ceil(num_slices).max(1);
            let end = slice_rows.min(num_rows);
            let sub = block.slice(0..end);
            if end < num_rows {
                self.pending = Some((block, end, slice_rows));
            }
            self.output.push_data(Ok(sub));
        } else {
            self.output.push_data(Ok(block));
        }
        Ok(Event::NeedConsume)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compute_balanced_output_slices_avoids_tiny_slivers() {
        // 40,500 rows with target 20,000 -> folds 500-row sliver into 2 equal blocks.
        assert_eq!(
            compute_balanced_output_slices(40_500, 40_500 * 1000, 20_000, 1 << 30),
            vec![(0, 20_250), (20_250, 40_500)]
        );
        // 50,000 rows with target 20,000 -> 3 balanced blocks (~16.7K each).
        assert_eq!(
            compute_balanced_output_slices(50_000, 50_000 * 1000, 20_000, 1 << 30),
            vec![(0, 16_666), (16_666, 33_333), (33_333, 50_000)]
        );
        // Byte cap overrides row cap for wide rows (10 KiB/row, 200 MiB block -> ~20,480 rows).
        let slices = compute_balanced_output_slices(60_000, 60_000 * 10_240, 1_000_000, 200 << 20);
        assert_eq!(slices.len(), 3);
        assert_eq!(slices.first().unwrap().0, 0);
        assert_eq!(slices.last().unwrap().1, 60_000);
    }
}
