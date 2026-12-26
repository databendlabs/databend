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

//! Pure in-memory Phase-A/B bucket sorter for `Range` recluster waves:
//! 1. **Direct In-Memory Fast Path** (`direct_in_mem`): small/medium local waves scatter
//!    `DataBlock`s directly into buckets without local IPC/Zstd encode/decode overhead.
//! 2. **Channel-Segmented Compressed Pass-Through** (`!direct_in_mem`, all distributed waves):
//!    retains `pass_through_remote_flight = true` (`FastZstd` wire frames buffered in `4-6x`
//!    smaller RAM with zero network-thread decompression) and unpacks one channel range at a
//!    time in Phase B alongside direct S3 tight-block prefetching.

use std::any::Any;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_base::base::Progress;
use databend_common_base::base::ProgressValues;
use databend_common_base::runtime::GLOBAL_MEM_STAT;
use databend_common_base::runtime::GlobalIORuntime;
use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::AbortChecker;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockIndex;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::ChunkIndex;
use databend_common_expression::DataBlock;
use databend_common_expression::DataBlockVec;
use databend_common_expression::RemoteExpr;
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
use databend_storages_common_io::ReadSettings;
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use log::debug;
use tokio::sync::Notify;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;

use super::scatter::RangeDeletedRows;
use super::scatter::bucket_to_local_channel;
use super::scatter::encode_bucket_ids;
use super::scatter::route_and_scatter_rows;
use super::scatter::scatter_by_ids;
use crate::BlockReadResult;
use crate::FuseBlockPartInfo;
use crate::FuseStorageFormat;
use crate::FuseTable;
use crate::io::BlockReader;
use crate::operations::TransformTtlFilter;
use crate::operations::recluster::base::bucket_sort_footprint;
use crate::operations::recluster::base::compute_node_memory_budget;
use crate::operations::recluster::range::planner::NodeTightBlocks;
use crate::statistics::ClusterStatsGenerator;

/// Round-scoped retry marker emitted when a pure in-memory range bucket exceeds node/bucket RAM,
/// allowing `ReclusterTableInterpreter` to halve the wave budget and retry in memory.
pub const RECLUSTER_RANGE_BUCKET_OVERFLOW: &str = "RECLUSTER_RANGE_BUCKET_OVERFLOW";

const LOCAL_COMPRESS_CHUNK_BYTES: usize = 8 << 20;
const LOCAL_WORKER_MAX_BUF_BYTES: usize = 32 << 20;

#[inline]
fn logical_block_bytes(block: &DataBlock) -> usize {
    block.estimate_block_size(block.num_columns())
}

/// Zero-copy pass-through codec for compressed Phase-A shuffle frames (`FlightData` + `FastZstd`),
/// keeping `storages/fuse` independent of `arrow-flight`.
pub trait ShuffleFrameCodec: Clone + Send + Sync + 'static {
    type Frame: Send + 'static;

    fn frame_size(frame: &Self::Frame) -> usize;

    fn try_extract_pass_through(
        &self,
        meta: Box<dyn BlockMetaInfo>,
    ) -> std::result::Result<Self::Frame, Box<dyn BlockMetaInfo>>;

    fn encode_blocks(&self, blocks: Vec<DataBlock>) -> Result<Self::Frame>;

    fn decode_frame(&self, frame: Self::Frame) -> Result<DataBlock>;
}

pub(crate) struct TightGuard {
    live: Arc<AtomicUsize>,
    notify: Arc<Notify>,
    reserved: usize,
}

impl TightGuard {
    pub(crate) fn new(live: Arc<AtomicUsize>, notify: Arc<Notify>, bytes: usize) -> Self {
        live.fetch_add(bytes, Ordering::Relaxed);
        Self {
            live,
            notify,
            reserved: bytes,
        }
    }

    pub(crate) fn commit(mut self, actual: usize) {
        if actual > self.reserved {
            self.live
                .fetch_add(actual - self.reserved, Ordering::Relaxed);
        } else if actual < self.reserved {
            self.live
                .fetch_sub(self.reserved - actual, Ordering::Relaxed);
            self.notify.notify_waiters();
        }
        self.reserved = 0;
    }
}

impl Drop for TightGuard {
    fn drop(&mut self) {
        if self.reserved > 0 {
            self.live.fetch_sub(self.reserved, Ordering::Relaxed);
            self.notify.notify_waiters();
        }
    }
}

#[derive(Default)]
struct BucketInputs {
    blocks: Vec<DataBlock>,
    phase_a_bytes: usize,
    tight_bytes: usize,
    rows: usize,
}

struct UnpackState<F> {
    next_ch: usize,
    active: Option<(usize, Vec<F>, usize)>,
}

impl<F> Default for UnpackState<F> {
    fn default() -> Self {
        Self {
            next_ch: 0,
            active: None,
        }
    }
}

struct AbortTasks(FuturesUnordered<JoinHandle<Result<()>>>);

impl Drop for AbortTasks {
    fn drop(&mut self) {
        for h in self.0.iter() {
            h.abort();
        }
        self.0.clear();
    }
}

struct TightPrefetchCtx {
    abort_checker: AbortChecker,
    scan_progress: Arc<Progress>,
    block_reader: Arc<BlockReader>,
    read_settings: ReadSettings,
    storage_format: FuseStorageFormat,
    tight_blocks: NodeTightBlocks,
}

struct TightDecodeWork {
    pctx: Arc<TightPrefetchCtx>,
    part_ptr: PartInfoPtr,
    data: BlockReadResult,
    lo: usize,
    hi: usize,
    reservation: TightGuard,
}

pub struct NodeBucketSortState<C: ShuffleFrameCodec> {
    pub(crate) codec: C,
    pub(crate) cluster_stats_gen: ClusterStatsGenerator,
    pub(crate) ttl_filter: Option<TransformTtlFilter>,
    pub(crate) split_keys: Arc<[Vec<u8>]>,
    pub(crate) key_desc: SortKeyDescription,
    pub(crate) deterministic_ties: bool,
    pub(crate) buckets_per_node: usize,
    pub(crate) node_bucket_start: usize,
    pub(crate) rows_per_block: usize,
    pub(crate) min_rows_per_block: usize,
    pub(crate) bytes_per_block: usize,
    pub(crate) node_budget: usize,
    pub(crate) max_memory_usage: usize,
    pub(crate) max_bucket_bytes: usize,
    pub(crate) max_live_bytes: usize,
    pub(crate) unpack_trigger: usize,
    pub(crate) num_workers: usize,
    pub(crate) is_local: bool,
    pub(crate) direct_in_mem: bool,
    live_workers: AtomicUsize,
    phase_a_done: AtomicUsize,
    channel_ranges: Vec<(usize, usize)>,
    channels: Vec<Mutex<Vec<C::Frame>>>,
    buckets: Vec<Mutex<BucketInputs>>,
    total_phase_a_comp: AtomicUsize,
    unpack_state: Mutex<UnpackState<C::Frame>>,
    live_unpacked_bytes: AtomicUsize,
    tight_live_bytes: Arc<AtomicUsize>,
    tight_notify: Arc<Notify>,
    work_notify: Notify,
    tight_decode_queue: Mutex<VecDeque<TightDecodeWork>>,
    tight_decode_queued: AtomicUsize,
    tight_decode_permits: Arc<Semaphore>,
    bucket_blockers: Vec<AtomicUsize>,
    tight_blockers: Vec<AtomicUsize>,
    buckets_dispatched: AtomicUsize,
    ready_tx: async_channel::Sender<Result<usize>>,
    ready_rx: async_channel::Receiver<Result<usize>>,
    unpack_permits: Arc<Semaphore>,
    sort_permits: Arc<Semaphore>,
    salt: AtomicUsize,
    prefetch_ctx: Mutex<Option<TightPrefetchCtx>>,
    prefetch_handle: Mutex<Option<JoinHandle<()>>>,
}

impl<C: ShuffleFrameCodec> Drop for NodeBucketSortState<C> {
    fn drop(&mut self) {
        self.shutdown();
    }
}

impl<C: ShuffleFrameCodec> NodeBucketSortState<C> {
    #[allow(clippy::too_many_arguments)]
    pub fn try_new(
        ctx: Arc<dyn TableContext>,
        table: &FuseTable,
        codec: C,
        cluster_stats_gen: ClusterStatsGenerator,
        key_desc: SortKeyDescription,
        split_keys: Vec<Vec<u8>>,
        deterministic_ties: bool,
        tight_blocks: NodeTightBlocks,
        ttl: Option<&RemoteExpr<String>>,
        node_idx: usize,
        buckets_per_node: usize,
        rows_per_block: usize,
        min_rows_per_block: usize,
        bytes_per_block: usize,
        wave_total_bytes: usize,
        num_workers: usize,
        is_local: bool,
    ) -> Result<Arc<Self>> {
        let schema = table.schema_with_stream();
        let ttl_filter = ttl
            .map(|expr| {
                TransformTtlFilter::try_create(cluster_stats_gen.func_ctx.clone(), expr, &schema)
            })
            .transpose()?;
        let proj = Projection::Columns((0..schema.fields().len()).collect());
        let block_reader = BlockReader::create(
            ctx.clone(),
            table.file_owner(),
            table.get_operator(),
            schema,
            proj,
            CachePolicy::READ_ONLY,
        )?;
        let num_workers = num_workers.max(1);
        let buckets_per_node = buckets_per_node.max(1);
        let mut channel_ranges = vec![(usize::MAX, 0usize); num_workers];
        for b in 0..buckets_per_node {
            let ch = bucket_to_local_channel(b, buckets_per_node, num_workers);
            channel_ranges[ch].0 = channel_ranges[ch].0.min(b);
            channel_ranges[ch].1 = channel_ranges[ch].1.max(b + 1);
        }
        for r in &mut channel_ranges {
            if r.0 == usize::MAX {
                *r = (0, 0);
            }
        }

        let bucket_blockers: Vec<_> = (0..buckets_per_node).map(|_| AtomicUsize::new(1)).collect();
        let tight_blockers: Vec<_> = (0..buckets_per_node).map(|_| AtomicUsize::new(0)).collect();
        for &(lo, hi, _) in &tight_blocks.spans {
            for b in
                (lo as usize).min(buckets_per_node - 1)..=(hi as usize).min(buckets_per_node - 1)
            {
                bucket_blockers[b].fetch_add(1, Ordering::Relaxed);
                tight_blockers[b].fetch_add(1, Ordering::Relaxed);
            }
        }

        let s = ctx.get_settings();
        let global_max = GLOBAL_MEM_STAT.get_limit().max(0) as usize;
        let session_max = s.get_max_memory_usage()? as usize;
        let max_memory_usage = match (global_max > 0, session_max > 0) {
            (true, true) => global_max.min(session_max),
            (true, false) => global_max,
            (false, true) => session_max,
            (false, false) => 0,
        };
        let node_budget = compute_node_memory_budget(
            max_memory_usage,
            GLOBAL_MEM_STAT.get_memory_usage(),
            s.get_max_query_memory_usage()? as usize,
            s.get_sort_spilling_memory_ratio()?,
            1,
        )
        .max(64 << 20);
        let direct_in_mem = is_local && wave_total_bytes <= (node_budget * 35 / 100);
        let (ready_tx, ready_rx) = async_channel::unbounded();
        let read_settings = ReadSettings::from_ctx(&ctx)?;
        let prefetch_ctx = (!tight_blocks.parts.is_empty()).then(|| TightPrefetchCtx {
            abort_checker: ctx.clone().get_abort_checker(),
            scan_progress: ctx.get_scan_progress(),
            block_reader,
            read_settings,
            storage_format: table.get_storage_format(),
            tight_blocks,
        });
        let conc = (num_workers / 2).clamp(2, 8);
        Ok(Arc::new(Self {
            codec,
            cluster_stats_gen,
            ttl_filter,
            split_keys: Arc::from(split_keys),
            key_desc,
            deterministic_ties,
            buckets_per_node,
            node_bucket_start: node_idx.saturating_mul(buckets_per_node),
            rows_per_block: rows_per_block.max(1),
            min_rows_per_block: min_rows_per_block.max(1),
            bytes_per_block: bytes_per_block.max(1 << 20),
            node_budget,
            max_memory_usage,
            max_bucket_bytes: (node_budget * 65 / 100).max(16 << 20),
            max_live_bytes: (node_budget * 80 / 100).max(32 << 20),
            unpack_trigger: (node_budget * 20 / 100).clamp(16 << 20, 8 << 30),
            num_workers,
            is_local,
            direct_in_mem,
            live_workers: AtomicUsize::new(num_workers),
            phase_a_done: AtomicUsize::new(0),
            channel_ranges,
            channels: (0..num_workers).map(|_| Mutex::default()).collect(),
            buckets: (0..buckets_per_node).map(|_| Mutex::default()).collect(),
            total_phase_a_comp: AtomicUsize::new(0),
            unpack_state: Mutex::default(),
            live_unpacked_bytes: AtomicUsize::new(0),
            tight_live_bytes: Arc::new(AtomicUsize::new(0)),
            tight_notify: Arc::new(Notify::new()),
            work_notify: Notify::new(),
            tight_decode_queue: Mutex::new(VecDeque::new()),
            tight_decode_queued: AtomicUsize::new(0),
            tight_decode_permits: Arc::new(Semaphore::new(conc)),
            bucket_blockers,
            tight_blockers,
            buckets_dispatched: AtomicUsize::new(0),
            ready_tx,
            ready_rx,
            unpack_permits: Arc::new(Semaphore::new(conc)),
            sort_permits: Arc::new(Semaphore::new(
                (node_budget / (bytes_per_block.max(32 << 20).saturating_mul(4))).clamp(1, conc),
            )),
            salt: AtomicUsize::new(0),
            prefetch_ctx: Mutex::new(prefetch_ctx),
            prefetch_handle: Mutex::new(None),
        }))
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    fn new_for_test(
        codec: C,
        key_desc: SortKeyDescription,
        split_keys: Vec<Vec<u8>>,
        buckets_per_node: usize,
        rows_per_block: usize,
        min_rows_per_block: usize,
        bytes_per_block: usize,
        num_workers: usize,
        is_local: bool,
        direct_in_mem: bool,
        node_budget: usize,
    ) -> Arc<Self> {
        let (ready_tx, ready_rx) = async_channel::unbounded();
        let mut channel_ranges = vec![(usize::MAX, 0usize); num_workers];
        for b in 0..buckets_per_node {
            let ch = bucket_to_local_channel(b, buckets_per_node, num_workers);
            channel_ranges[ch].0 = channel_ranges[ch].0.min(b);
            channel_ranges[ch].1 = channel_ranges[ch].1.max(b + 1);
        }
        for r in &mut channel_ranges {
            if r.0 == usize::MAX {
                *r = (0, 0);
            }
        }
        let bucket_blockers = (0..buckets_per_node).map(|_| AtomicUsize::new(1)).collect();
        let tight_blockers = (0..buckets_per_node).map(|_| AtomicUsize::new(0)).collect();
        let conc = num_workers.clamp(1, 4);
        Arc::new(Self {
            codec,
            cluster_stats_gen: ClusterStatsGenerator::default(),
            ttl_filter: None,
            split_keys: Arc::from(split_keys),
            key_desc,
            deterministic_ties: false,
            buckets_per_node,
            node_bucket_start: 0,
            rows_per_block: rows_per_block.max(1),
            min_rows_per_block: min_rows_per_block.max(1),
            bytes_per_block: bytes_per_block.max(1024),
            node_budget,
            max_memory_usage: 0,
            max_bucket_bytes: node_budget,
            max_live_bytes: node_budget,
            unpack_trigger: (node_budget * 20 / 100).max(1024),
            num_workers,
            is_local,
            direct_in_mem,
            live_workers: AtomicUsize::new(num_workers),
            phase_a_done: AtomicUsize::new(0),
            channel_ranges,
            channels: (0..num_workers).map(|_| Mutex::default()).collect(),
            buckets: (0..buckets_per_node).map(|_| Mutex::default()).collect(),
            total_phase_a_comp: AtomicUsize::new(0),
            unpack_state: Mutex::default(),
            live_unpacked_bytes: AtomicUsize::new(0),
            tight_live_bytes: Arc::new(AtomicUsize::new(0)),
            tight_notify: Arc::new(Notify::new()),
            work_notify: Notify::new(),
            tight_decode_queue: Mutex::new(VecDeque::new()),
            tight_decode_queued: AtomicUsize::new(0),
            tight_decode_permits: Arc::new(Semaphore::new(conc)),
            bucket_blockers,
            tight_blockers,
            buckets_dispatched: AtomicUsize::new(0),
            ready_tx,
            ready_rx,
            unpack_permits: Arc::new(Semaphore::new(conc)),
            sort_permits: Arc::new(Semaphore::new(conc)),
            salt: AtomicUsize::new(0),
            prefetch_ctx: Mutex::new(None),
            prefetch_handle: Mutex::new(None),
        })
    }

    fn shutdown(&self) {
        self.ready_tx.close();
        self.tight_notify.notify_waiters();
        self.work_notify.notify_waiters();
        *self.prefetch_ctx.lock().unwrap_or_else(|e| e.into_inner()) = None;
        if let Some(h) = self
            .prefetch_handle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            h.abort();
        }
        self.tight_decode_queue
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.tight_decode_queued.store(0, Ordering::Release);
        for ch in &self.channels {
            ch.lock().unwrap_or_else(|e| e.into_inner()).clear();
        }
        *self.unpack_state.lock().unwrap_or_else(|e| e.into_inner()) = UnpackState::default();
        self.total_phase_a_comp.store(0, Ordering::Relaxed);
        for b in &self.buckets {
            *b.lock().unwrap_or_else(|e| e.into_inner()) = BucketInputs::default();
        }
        self.live_unpacked_bytes.store(0, Ordering::Relaxed);
    }

    fn total_live_bytes(&self) -> usize {
        self.total_phase_a_comp
            .load(Ordering::Relaxed)
            .saturating_add(self.live_unpacked_bytes.load(Ordering::Relaxed))
            .saturating_add(self.tight_live_bytes.load(Ordering::Relaxed))
    }

    fn check_node_headroom(&self, extra: usize) -> Result<()> {
        if self.max_memory_usage > 0 {
            let used = GLOBAL_MEM_STAT.get_memory_usage();
            let cap = self.max_memory_usage.saturating_mul(85) / 100;
            if used.saturating_add(extra) > cap {
                return Err(ErrorCode::MemoryExceedsLimit(format!(
                    "{RECLUSTER_RANGE_BUCKET_OVERFLOW}: Recluster range bucket sort exceeded node memory headroom: used = {used} + {extra}, cap = {cap}"
                )));
            }
        }
        Ok(())
    }

    fn push_phase_a_frame(&self, target_ch: usize, frame: C::Frame) -> Result<()> {
        let sz = C::frame_size(&frame);
        self.check_node_headroom(sz)?;
        let retained = self
            .total_phase_a_comp
            .fetch_add(sz, Ordering::Relaxed)
            .saturating_add(sz);
        if let Err(err) = check_bucket_cap(target_ch, retained, self.max_bucket_bytes) {
            saturating_fetch_sub(&self.total_phase_a_comp, sz);
            return Err(err);
        }
        self.channels[target_ch].lock().unwrap().push(frame);
        Ok(())
    }

    fn push_phase_a_subblock(&self, local_b: usize, sub: DataBlock) -> Result<()> {
        let (sz, nr) = (logical_block_bytes(&sub), sub.num_rows());
        if nr == 0 {
            return Ok(());
        }
        self.check_node_headroom(sz)?;
        self.live_unpacked_bytes.fetch_add(sz, Ordering::Relaxed);
        check_bucket_cap(local_b, self.total_live_bytes(), self.max_live_bytes)?;
        let mut b = self.buckets[local_b].lock().unwrap();
        b.phase_a_bytes = b.phase_a_bytes.saturating_add(sz);
        b.rows = b.rows.saturating_add(nr);
        check_bucket_cap(
            local_b,
            bucket_sort_footprint(b.phase_a_bytes + b.tight_bytes, b.rows),
            self.max_bucket_bytes,
        )?;
        b.blocks.push(sub);
        Ok(())
    }

    fn release_bucket_blocker(&self, bucket_id: usize) {
        if self.bucket_blockers[bucket_id].fetch_sub(1, Ordering::AcqRel) == 1 {
            let _ = self.ready_tx.try_send(Ok(bucket_id));
            self.tight_notify.notify_waiters();
            if self.buckets_dispatched.fetch_add(1, Ordering::AcqRel) + 1 == self.buckets_per_node {
                self.ready_tx.close();
            }
            self.work_notify.notify_waiters();
        }
    }

    fn on_phase_a_worker_done(self: &Arc<Self>) {
        if self.phase_a_done.fetch_add(1, Ordering::AcqRel) + 1 != self.num_workers {
            return;
        }
        let init_comp = self.total_phase_a_comp.load(Ordering::Relaxed);
        let init_mem = self.live_unpacked_bytes.load(Ordering::Relaxed);
        debug!(
            event = "recluster.phase_a_done",
            comp_mb = init_comp >> 20,
            live_mb = init_mem >> 20,
            direct = self.direct_in_mem,
            buckets = self.buckets_per_node;
            "Phase A done"
        );
        if self.direct_in_mem {
            for b in 0..self.buckets_per_node {
                self.release_bucket_blocker(b);
            }
        }
        self.work_notify.notify_waiters();
        if let Some(pctx) = self.prefetch_ctx.lock().unwrap().take() {
            let shared = self.clone();
            let init_footprint = init_comp.saturating_add(init_mem);
            *self.prefetch_handle.lock().unwrap() = Some(
                GlobalIORuntime::instance()
                    .spawn(async move { shared.run_tight_prefetcher(pctx, init_footprint).await }),
            );
        }
    }

    fn can_start_next_channel(&self) -> bool {
        let unpacked = self.live_unpacked_bytes.load(Ordering::Relaxed);
        unpacked == 0
            || (unpacked < self.unpack_trigger
                && self.total_live_bytes() < self.max_live_bytes.saturating_mul(65) / 100)
    }

    fn has_unpack_work(&self) -> bool {
        if self.direct_in_mem || self.phase_a_done.load(Ordering::Acquire) < self.num_workers {
            return false;
        }
        let st = self.unpack_state.lock().unwrap();
        match &st.active {
            Some((_, items, _)) => !items.is_empty(),
            None => st.next_ch < self.num_workers && self.can_start_next_channel(),
        }
    }

    fn poll_unpack_work(&self) -> Option<(usize, C::Frame)> {
        if self.direct_in_mem || self.phase_a_done.load(Ordering::Acquire) < self.num_workers {
            return None;
        }
        let mut empty_ranges = Vec::new();
        let work = {
            let mut st = self.unpack_state.lock().unwrap();
            let mut out = None;
            loop {
                if let Some((ch, items, _)) = &mut st.active {
                    out = items.pop().map(|f| (*ch, f));
                    break;
                }
                if st.next_ch >= self.num_workers || !self.can_start_next_channel() {
                    break;
                }
                let ch = st.next_ch;
                st.next_ch += 1;
                let (lo, hi) = self.channel_ranges[ch];
                let mut frames = std::mem::take(&mut *self.channels[ch].lock().unwrap());
                if lo >= hi {
                    let dropped: usize = frames.iter().map(C::frame_size).sum();
                    saturating_fetch_sub(&self.total_phase_a_comp, dropped);
                    continue;
                }
                let Some(first) = frames.pop() else {
                    empty_ranges.push((lo, hi));
                    continue;
                };
                let rem = frames.len() + 1;
                st.active = Some((ch, frames, rem));
                out = Some((ch, first));
                break;
            }
            out
        };
        for (lo, hi) in empty_ranges {
            for b in lo..hi {
                self.release_bucket_blocker(b);
            }
        }
        if work.is_some() {
            self.work_notify.notify_waiters();
        }
        work
    }

    fn process_unpack_work(
        &self,
        ch: usize,
        frame: C::Frame,
        converter: &VariableRowConverter,
    ) -> Result<()> {
        let (lo, hi) = self.channel_ranges[ch];
        let f_sz = C::frame_size(&frame);
        saturating_fetch_sub(&self.total_phase_a_comp, f_sz);
        if self.ready_tx.is_closed() {
            return Ok(());
        }
        let block = self.codec.decode_frame(frame)?;
        if !block.is_empty() && lo < hi {
            for (local_b, sub) in route_and_scatter_rows(
                block,
                lo,
                hi.saturating_sub(1).max(lo),
                self.node_bucket_start,
                &self.split_keys,
                converter,
                &self.salt,
                self.deterministic_ties,
            )? {
                self.push_phase_a_subblock(local_b, sub)?;
            }
        }
        let finished = {
            let mut st = self.unpack_state.lock().unwrap();
            let Some(active) = st.active.as_mut() else {
                return Ok(());
            };
            active.2 -= 1;
            let done = active.2 == 0;
            if done {
                st.active = None;
            }
            done
        };
        if finished {
            for b in lo..hi {
                self.release_bucket_blocker(b);
            }
            self.tight_notify.notify_waiters();
            self.work_notify.notify_waiters();
        }
        Ok(())
    }

    fn fail_prefetch(&self, err: ErrorCode) {
        let _ = self.ready_tx.try_send(Err(err));
        self.ready_tx.close();
        self.work_notify.notify_waiters();
    }

    async fn run_tight_prefetcher(self: Arc<Self>, pctx: TightPrefetchCtx, init_footprint: usize) {
        let pctx = Arc::new(pctx);
        let total = pctx.tight_blocks.parts.len();
        let avg = pctx.tight_blocks.spans.iter().map(|s| s.2).sum::<u64>() / total.max(1) as u64;
        let io_conc = self
            .num_workers
            .clamp(4, if avg >= 64 << 20 { 12 } else { 16 });
        let tight_base = (self.node_budget * 18 / 100).min(8 << 30);
        let tight_budget = if init_footprint <= (512 << 20) {
            (self.node_budget * 35 / 100).min(12 << 30).max(tight_base)
        } else {
            tight_base
        };
        let mut in_flight = AbortTasks(FuturesUnordered::new());
        let mut next = 0usize;

        while next < total || !in_flight.0.is_empty() {
            let fut = self.tight_notify.notified();
            tokio::pin!(fut);
            fut.as_mut().enable();
            if self.ready_tx.is_closed() || self.live_workers.load(Ordering::Acquire) == 0 {
                return;
            }
            if let Err(err) = pctx.abort_checker.try_check_aborting() {
                return self.fail_prefetch(err);
            }
            while next < total
                && in_flight.0.len() + self.tight_decode_queued.load(Ordering::Acquire) < io_conc
            {
                let (lo_u16, hi_u16, est_u64) = pctx.tight_blocks.spans[next];
                let (lo, hi) = (
                    (lo_u16 as usize).min(self.buckets_per_node - 1),
                    (hi_u16 as usize).min(self.buckets_per_node - 1),
                );
                let est = (est_u64 as usize).max(1);
                let first_unready = self
                    .bucket_blockers
                    .iter()
                    .position(|b| b.load(Ordering::Acquire) > 0)
                    .unwrap_or(self.buckets_per_node);
                let must_read = first_unready < self.buckets_per_node
                    && self.tight_blockers[first_unready].load(Ordering::Acquire) > 0
                    && lo <= first_unready
                    && self.ready_rx.is_empty()
                    && in_flight.0.is_empty()
                    && self.tight_decode_queued.load(Ordering::Acquire) == 0;
                if (self
                    .tight_live_bytes
                    .load(Ordering::Relaxed)
                    .saturating_add(est)
                    > tight_budget
                    || self.total_live_bytes().saturating_add(est)
                        > self.max_live_bytes.saturating_mul(75) / 100)
                    && !must_read
                {
                    break;
                }
                let part_ptr = pctx.tight_blocks.parts.partitions[next].clone();
                next += 1;
                let res = TightGuard::new(
                    self.tight_live_bytes.clone(),
                    self.tight_notify.clone(),
                    est,
                );
                let (shared, pc) = (self.clone(), pctx.clone());
                in_flight
                    .0
                    .push(GlobalIORuntime::instance().spawn(async move {
                        shared.read_tight_block(pc, part_ptr, lo, hi, res).await
                    }));
            }
            if in_flight.0.is_empty() && next >= total {
                break;
            }
            tokio::select! {
                Some(joined) = in_flight.0.next(), if !in_flight.0.is_empty() => match joined {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => return self.fail_prefetch(err),
                    Err(e) => return self.fail_prefetch(ErrorCode::Internal(format!("tight prefetch: {e}"))),
                },
                _ = &mut fut, if next < total => {}
            }
        }
    }

    async fn read_tight_block(
        self: Arc<Self>,
        pctx: Arc<TightPrefetchCtx>,
        part_ptr: PartInfoPtr,
        lo: usize,
        hi: usize,
        reservation: TightGuard,
    ) -> Result<()> {
        let part = FuseBlockPartInfo::from_part(&part_ptr)?;
        let data = pctx
            .block_reader
            .read_files_by_merge_io(&pctx.read_settings, &part.data_files(), &None)
            .await?;
        if self.ready_tx.is_closed() || self.live_workers.load(Ordering::Acquire) == 0 {
            return Ok(());
        }
        self.tight_decode_queue
            .lock()
            .unwrap()
            .push_back(TightDecodeWork {
                pctx,
                part_ptr,
                data,
                lo,
                hi,
                reservation,
            });
        self.tight_decode_queued.fetch_add(1, Ordering::Release);
        self.work_notify.notify_waiters();
        Ok(())
    }

    fn has_tight_decode_work(&self) -> bool {
        self.tight_decode_queued.load(Ordering::Acquire) > 0
    }

    fn poll_tight_decode_work(&self) -> Option<TightDecodeWork> {
        let work = self.tight_decode_queue.lock().unwrap().pop_front()?;
        self.tight_decode_queued.fetch_sub(1, Ordering::AcqRel);
        self.tight_notify.notify_waiters();
        Some(work)
    }

    fn process_tight_decode_work(
        &self,
        work: TightDecodeWork,
        converter: &VariableRowConverter,
    ) -> Result<()> {
        let TightDecodeWork {
            pctx,
            part_ptr,
            data,
            lo,
            hi,
            reservation,
        } = work;
        let part = FuseBlockPartInfo::from_part(&part_ptr)?;
        let mut block = pctx.block_reader.deserialize_files(
            part.nums_rows,
            &part.data_files(),
            data.columns_chunks()?,
            &pctx.storage_format,
        )?;
        if !block.is_empty() {
            pctx.scan_progress.incr(&ProgressValues {
                rows: block.num_rows(),
                bytes: block.memory_size(),
            });
        }
        if let Some(ttl) = &self.ttl_filter {
            block = ttl.filter(block)?;
        }
        if block.is_empty() {
            reservation.commit(0);
        } else {
            for op in &self.cluster_stats_gen.eval_operators {
                block = op.execute(&self.cluster_stats_gen.func_ctx, block)?;
            }
            let mut actual = 0usize;
            for (local_b, sub) in route_and_scatter_rows(
                block,
                lo,
                hi,
                self.node_bucket_start,
                &self.split_keys,
                converter,
                &self.salt,
                self.deterministic_ties,
            )? {
                let (sz, nr) = (logical_block_bytes(&sub), sub.num_rows());
                actual = actual.saturating_add(sz);
                let mut b = self.buckets[local_b].lock().unwrap();
                b.tight_bytes = b.tight_bytes.saturating_add(sz);
                b.rows = b.rows.saturating_add(nr);
                check_bucket_cap(
                    local_b,
                    bucket_sort_footprint(b.phase_a_bytes + b.tight_bytes, b.rows),
                    self.max_bucket_bytes,
                )?;
                b.blocks.push(sub);
            }
            reservation.commit(actual);
            self.check_node_headroom(0)?;
            check_bucket_cap(lo, self.total_live_bytes(), self.max_live_bytes)?;
        }
        for b in lo..=hi {
            self.tight_blockers[b].fetch_sub(1, Ordering::AcqRel);
            self.release_bucket_blocker(b);
        }
        Ok(())
    }

    fn finish_bucket(&self, phase_a_bytes: usize, tight_bytes: usize) {
        if phase_a_bytes > 0 {
            saturating_fetch_sub(&self.live_unpacked_bytes, phase_a_bytes);
        }
        if tight_bytes > 0 {
            saturating_fetch_sub(&self.tight_live_bytes, tight_bytes);
        }
        self.tight_notify.notify_waiters();
        self.work_notify.notify_waiters();
    }
}

#[inline]
fn saturating_fetch_sub(counter: &AtomicUsize, val: usize) {
    let mut cur = counter.load(Ordering::Relaxed);
    while let Err(actual) = counter.compare_exchange_weak(
        cur,
        cur.saturating_sub(val),
        Ordering::Relaxed,
        Ordering::Relaxed,
    ) {
        cur = actual;
    }
}

fn check_bucket_cap(bucket_id: usize, bytes: usize, cap: usize) -> Result<()> {
    if bytes > cap {
        return Err(ErrorCode::MemoryExceedsLimit(format!(
            "{RECLUSTER_RANGE_BUCKET_OVERFLOW}: Recluster range bucket {bucket_id} bytes {bytes} exceeded in-memory cap {cap}"
        )));
    }
    Ok(())
}

#[inline]
fn key_prefix_u64(key: &[u8]) -> u64 {
    let mut buf = [0u8; 8];
    let n = key.len().min(8);
    buf[..n].copy_from_slice(&key[..n]);
    u64::from_be_bytes(buf)
}

pub(crate) fn sort_blocks_by_key(
    blocks: &[DataBlock],
    converter: &VariableRowConverter,
    max_bucket_bytes: usize,
) -> Result<(Vec<BlockIndex>, usize, usize)> {
    let (rows, bytes) = blocks.iter().fold((0usize, 0usize), |(r, b), blk| {
        (r + blk.num_rows(), b + logical_block_bytes(blk))
    });
    check_bucket_cap(0, bucket_sort_footprint(bytes, rows), max_bucket_bytes)?;
    let encoded: Vec<_> = blocks
        .iter()
        .map(|b| converter.convert(b))
        .collect::<Result<_>>()?;
    let mut keyed: Vec<(u64, u32, u32)> = Vec::with_capacity(rows);
    for (bi, enc) in encoded.iter().enumerate() {
        for ri in 0..enc.len() {
            keyed.push((key_prefix_u64(enc.row(ri)), bi as u32, ri as u32));
        }
    }
    keyed.sort_unstable_by(|&(p1, b1, r1), &(p2, b2, r2)| {
        p1.cmp(&p2).then_with(|| {
            encoded[b1 as usize]
                .row(r1 as usize)
                .cmp(encoded[b2 as usize].row(r2 as usize))
        })
    });
    Ok((
        keyed.into_iter().map(|(_, b, r)| (b, r)).collect(),
        rows,
        bytes,
    ))
}

pub fn compute_balanced_output_slices(
    total_rows: usize,
    total_bytes: usize,
    rows_per_block: usize,
    min_rows_per_block: usize,
    bytes_per_block: usize,
) -> Vec<(usize, usize)> {
    if total_rows == 0 {
        return Vec::new();
    }
    let target = rows_per_block
        .min((bytes_per_block / (total_bytes / total_rows).max(1)).max(1))
        .max(1);
    if total_rows <= target
        || (total_rows <= min_rows_per_block.saturating_mul(2)
            && total_bytes <= bytes_per_block.saturating_mul(2))
    {
        return vec![(0, total_rows)];
    }
    let min_cut = min_rows_per_block.min(target - target / 5);
    let (full, rem) = (total_rows / target, total_rows % target);
    let n = if rem == 0 || rem * 4 < target || total_rows / (full + 1) < min_cut {
        full.max(1)
    } else {
        full + 1
    };
    (0..n)
        .filter_map(|i| {
            let (s, e) = ((total_rows * i) / n, (total_rows * (i + 1)) / n);
            (e > s).then_some((s, e))
        })
        .collect()
}

fn gather_slice(blocks: &DataBlockVec, indices: &[BlockIndex]) -> DataBlock {
    let mut chunk_idx = ChunkIndex::default();
    for &(bi, ri) in indices {
        chunk_idx.push_merge(bi, ri);
    }
    blocks.take(&chunk_idx)
}

struct ActiveSortedBucket {
    phase_a_bytes: usize,
    tight_bytes: usize,
    blocks: DataBlockVec,
    order: Vec<BlockIndex>,
    slices: Vec<(usize, usize)>,
    next_slice: usize,
    _permit: OwnedSemaphorePermit,
}

enum WorkerState<F> {
    PhaseA,
    PhaseADirectRoute(DataBlock),
    PhaseALocalBufRoute(DataBlock),
    PhaseAFlush(usize, Vec<DataBlock>),
    PhaseAFlushAll,
    PhaseBWait,
    PhaseBTightDecode(TightDecodeWork, OwnedSemaphorePermit),
    PhaseBUnpack(usize, F, OwnedSemaphorePermit),
    PhaseBSort(BucketInputs, OwnedSemaphorePermit),
    PhaseBGather(ActiveSortedBucket),
    Finished,
}

pub struct ReclusterBucketSortProcessor<C: ShuffleFrameCodec> {
    worker_id: usize,
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    shared: Arc<NodeBucketSortState<C>>,
    converter: VariableRowConverter,
    local_bufs: Vec<(Vec<DataBlock>, usize)>,
    local_buf_total: usize,
    pending_out: Option<DataBlock>,
    state: WorkerState<C::Frame>,
}

impl<C: ShuffleFrameCodec> Drop for ReclusterBucketSortProcessor<C> {
    fn drop(&mut self) {
        if self.shared.live_workers.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.shared.shutdown();
        }
    }
}

impl<C: ShuffleFrameCodec> ReclusterBucketSortProcessor<C> {
    pub fn create_item(worker_id: usize, shared: Arc<NodeBucketSortState<C>>) -> Result<PipeItem> {
        let (input, output) = (InputPort::create(), OutputPort::create());
        let num_bufs = if shared.direct_in_mem {
            0
        } else if shared.is_local {
            shared.num_workers
        } else {
            1
        };
        let proc = ProcessorPtr::create(Box::new(Self {
            worker_id,
            input: input.clone(),
            output: output.clone(),
            converter: VariableRowConverter::new(shared.key_desc.clone())?,
            shared,
            local_bufs: vec![(Vec::new(), 0); num_bufs],
            local_buf_total: 0,
            pending_out: None,
            state: WorkerState::PhaseA,
        }));
        Ok(PipeItem::create(proc, vec![input], vec![output]))
    }

    fn flush_local_slot(&mut self, slot: usize) -> Result<()> {
        let (buf, bytes) = &mut self.local_bufs[slot];
        if buf.is_empty() {
            return Ok(());
        }
        let flushed = std::mem::take(buf);
        self.local_buf_total = self.local_buf_total.saturating_sub(*bytes);
        *bytes = 0;
        let frame = self.shared.codec.encode_blocks(flushed)?;
        let target = if self.shared.is_local {
            slot
        } else {
            self.worker_id
        };
        self.shared.push_phase_a_frame(target, frame)
    }

    fn release_active(&self, active: ActiveSortedBucket) {
        let (pa, tb) = (active.phase_a_bytes, active.tight_bytes);
        drop(active.blocks);
        drop(active._permit);
        self.shared.finish_bucket(pa, tb);
    }
}

#[async_trait::async_trait]
impl<C: ShuffleFrameCodec> Processor for ReclusterBucketSortProcessor<C> {
    fn name(&self) -> String {
        "ReclusterBucketSortProcessor".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.input.finish();
            self.pending_out = None;
            for (buf, bytes) in &mut self.local_bufs {
                buf.clear();
                *bytes = 0;
            }
            self.local_buf_total = 0;
            match std::mem::replace(&mut self.state, WorkerState::Finished) {
                WorkerState::PhaseBSort(inp, permit) => {
                    drop(permit);
                    self.shared
                        .finish_bucket(inp.phase_a_bytes, inp.tight_bytes);
                }
                WorkerState::PhaseBGather(active) => self.release_active(active),
                _ => {}
            }
            return Ok(Event::Finished);
        }
        if let Some(block) = self.pending_out.take() {
            if !self.output.can_push() {
                self.pending_out = Some(block);
                return Ok(Event::NeedConsume);
            }
            self.output.push_data(Ok(block));
            return Ok(Event::NeedConsume);
        }
        match &mut self.state {
            WorkerState::PhaseA => {
                if self.input.is_finished() {
                    if self.local_bufs.iter().any(|(b, _)| !b.is_empty()) {
                        self.state = WorkerState::PhaseAFlushAll;
                        return Ok(Event::Sync);
                    }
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
                    if let Some(rows) = RangeDeletedRows::downcast_ref_from(&meta) {
                        let ttl = self.shared.ttl_filter.as_ref().ok_or_else(|| {
                            ErrorCode::Internal("Range source reported deletions without a TTL")
                        })?;
                        ttl.add_deleted_rows(rows.0);
                    } else if let Ok(frame) = self.shared.codec.try_extract_pass_through(meta) {
                        self.shared.push_phase_a_frame(self.worker_id, frame)?;
                    }
                }
                if !block.is_empty() {
                    if self.shared.direct_in_mem {
                        self.state = WorkerState::PhaseADirectRoute(block);
                        return Ok(Event::Sync);
                    }
                    if self.shared.is_local {
                        self.state = WorkerState::PhaseALocalBufRoute(block);
                        return Ok(Event::Sync);
                    }
                    let sz = logical_block_bytes(&block);
                    self.local_bufs[0].1 = self.local_bufs[0].1.saturating_add(sz);
                    self.local_buf_total = self.local_buf_total.saturating_add(sz);
                    self.local_bufs[0].0.push(block);
                    if self.local_bufs[0].1 >= LOCAL_COMPRESS_CHUNK_BYTES {
                        let flushed = std::mem::take(&mut self.local_bufs[0].0);
                        self.local_buf_total =
                            self.local_buf_total.saturating_sub(self.local_bufs[0].1);
                        self.local_bufs[0].1 = 0;
                        self.state = WorkerState::PhaseAFlush(self.worker_id, flushed);
                        return Ok(Event::Sync);
                    }
                }
                self.input.set_need_data();
                Ok(Event::NeedData)
            }
            WorkerState::PhaseADirectRoute(..)
            | WorkerState::PhaseALocalBufRoute(..)
            | WorkerState::PhaseAFlush(..)
            | WorkerState::PhaseAFlushAll
            | WorkerState::PhaseBTightDecode(..)
            | WorkerState::PhaseBUnpack(..)
            | WorkerState::PhaseBSort(..) => Ok(Event::Sync),
            WorkerState::PhaseBWait => Ok(Event::Async),
            WorkerState::PhaseBGather(_) => Ok(if self.output.can_push() {
                Event::Sync
            } else {
                Event::NeedConsume
            }),
            WorkerState::Finished => {
                self.output.finish();
                Ok(Event::Finished)
            }
        }
    }

    fn process(&mut self) -> Result<()> {
        let res = (|| -> Result<()> {
            match std::mem::replace(&mut self.state, WorkerState::PhaseBWait) {
                WorkerState::PhaseADirectRoute(block) => {
                    for (local_b, sub) in route_and_scatter_rows(
                        block,
                        0,
                        self.shared.buckets_per_node.saturating_sub(1),
                        self.shared.node_bucket_start,
                        &self.shared.split_keys,
                        &self.converter,
                        &self.shared.salt,
                        self.shared.deterministic_ties,
                    )? {
                        self.shared.push_phase_a_subblock(local_b, sub)?;
                    }
                    self.state = WorkerState::PhaseA;
                }
                WorkerState::PhaseALocalBufRoute(block) => {
                    let n = block.num_rows();
                    let ch_ids: Vec<usize> =
                        if self.shared.num_workers <= 1 || self.shared.split_keys.is_empty() {
                            vec![0; n]
                        } else {
                            let max_b = self.shared.buckets_per_node - 1;
                            encode_bucket_ids(
                                &block,
                                &self.shared.split_keys,
                                &self.converter,
                                &self.shared.salt,
                                self.shared.deterministic_ties,
                            )?
                            .into_iter()
                            .map(|b| {
                                bucket_to_local_channel(
                                    b.min(max_b),
                                    self.shared.buckets_per_node,
                                    self.shared.num_workers,
                                )
                            })
                            .collect()
                        };
                    for (ch, sub) in scatter_by_ids(block, &ch_ids, 0, self.shared.num_workers - 1)?
                    {
                        let sz = logical_block_bytes(&sub);
                        self.local_bufs[ch].1 = self.local_bufs[ch].1.saturating_add(sz);
                        self.local_buf_total = self.local_buf_total.saturating_add(sz);
                        self.local_bufs[ch].0.push(sub);
                        if self.local_bufs[ch].1 >= LOCAL_COMPRESS_CHUNK_BYTES {
                            self.flush_local_slot(ch)?;
                        }
                    }
                    while self.local_buf_total >= LOCAL_WORKER_MAX_BUF_BYTES {
                        let Some((ch, _)) = self
                            .local_bufs
                            .iter()
                            .enumerate()
                            .filter(|(_, (b, _))| !b.is_empty())
                            .max_by_key(|(_, (_, bytes))| *bytes)
                        else {
                            break;
                        };
                        self.flush_local_slot(ch)?;
                    }
                    self.state = WorkerState::PhaseA;
                }
                WorkerState::PhaseAFlush(target, blocks) => {
                    let frame = self.shared.codec.encode_blocks(blocks)?;
                    self.shared.push_phase_a_frame(target, frame)?;
                    self.state = WorkerState::PhaseA;
                }
                WorkerState::PhaseAFlushAll => {
                    for slot in 0..self.local_bufs.len() {
                        self.flush_local_slot(slot)?;
                    }
                    self.shared.on_phase_a_worker_done();
                }
                WorkerState::PhaseBTightDecode(work, permit) => {
                    let r = self.shared.process_tight_decode_work(work, &self.converter);
                    drop(permit);
                    self.shared.work_notify.notify_waiters();
                    self.shared.tight_notify.notify_waiters();
                    r?;
                }
                WorkerState::PhaseBUnpack(ch, frame, permit) => {
                    let r = self.shared.process_unpack_work(ch, frame, &self.converter);
                    drop(permit);
                    self.shared.work_notify.notify_waiters();
                    r?;
                }
                WorkerState::PhaseBSort(mut inputs, permit) => {
                    inputs.blocks.retain(|b| !b.is_empty());
                    if inputs.blocks.is_empty() {
                        drop(permit);
                        self.shared
                            .finish_bucket(inputs.phase_a_bytes, inputs.tight_bytes);
                        return Ok(());
                    }
                    let (order, rows, bytes) = sort_blocks_by_key(
                        &inputs.blocks,
                        &self.converter,
                        self.shared.max_bucket_bytes,
                    )?;
                    let slices = compute_balanced_output_slices(
                        rows,
                        bytes,
                        self.shared.rows_per_block,
                        self.shared.min_rows_per_block,
                        self.shared.bytes_per_block,
                    );
                    if slices.is_empty() {
                        drop(permit);
                        self.shared
                            .finish_bucket(inputs.phase_a_bytes, inputs.tight_bytes);
                    } else {
                        self.state = WorkerState::PhaseBGather(ActiveSortedBucket {
                            phase_a_bytes: inputs.phase_a_bytes,
                            tight_bytes: inputs.tight_bytes,
                            blocks: DataBlockVec::from_blocks(inputs.blocks)?,
                            order,
                            slices,
                            next_slice: 0,
                            _permit: permit,
                        });
                    }
                }
                WorkerState::PhaseBGather(mut active) => {
                    let (s, e) = active.slices[active.next_slice];
                    active.next_slice += 1;
                    self.pending_out = Some(gather_slice(&active.blocks, &active.order[s..e]));
                    if active.next_slice < active.slices.len() {
                        self.state = WorkerState::PhaseBGather(active);
                    } else {
                        self.release_active(active);
                    }
                }
                other => {
                    self.state = other;
                    return Err(ErrorCode::Internal(
                        "ReclusterBucketSortProcessor invalid sync state",
                    ));
                }
            }
            Ok(())
        })();
        if res.is_err() {
            self.shared.shutdown();
        }
        res
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        let res = self.async_process_wait().await;
        if res.is_err() {
            self.shared.shutdown();
        }
        res
    }
}

impl<C: ShuffleFrameCodec> ReclusterBucketSortProcessor<C> {
    async fn async_process_wait(&mut self) -> Result<()> {
        if !matches!(self.state, WorkerState::PhaseBWait) {
            return Err(ErrorCode::Internal(
                "ReclusterBucketSortProcessor invalid async state",
            ));
        }
        loop {
            if !self.shared.ready_rx.is_empty()
                && let Ok(permit) = self.shared.sort_permits.clone().try_acquire_owned()
            {
                match self.shared.ready_rx.try_recv() {
                    Ok(bucket_res) => {
                        let id = bucket_res?;
                        let inputs = std::mem::take(&mut *self.shared.buckets[id].lock().unwrap());
                        self.state = WorkerState::PhaseBSort(inputs, permit);
                        return Ok(());
                    }
                    Err(async_channel::TryRecvError::Closed) => {
                        self.state = WorkerState::Finished;
                        return Ok(());
                    }
                    Err(async_channel::TryRecvError::Empty) => {
                        drop(permit);
                        self.shared.work_notify.notify_waiters();
                    }
                }
            }
            if self.shared.has_tight_decode_work()
                && let Ok(permit) = self.shared.tight_decode_permits.clone().try_acquire_owned()
            {
                if let Some(work) = self.shared.poll_tight_decode_work() {
                    self.state = WorkerState::PhaseBTightDecode(work, permit);
                    return Ok(());
                }
                drop(permit);
            }
            if self.shared.has_unpack_work()
                && let Ok(permit) = self.shared.unpack_permits.clone().try_acquire_owned()
            {
                if let Some((ch, frame)) = self.shared.poll_unpack_work() {
                    self.state = WorkerState::PhaseBUnpack(ch, frame, permit);
                    return Ok(());
                }
                drop(permit);
            }
            if self.shared.ready_rx.is_closed() && self.shared.ready_rx.is_empty() {
                self.state = WorkerState::Finished;
                return Ok(());
            }
            let fut = self.shared.work_notify.notified();
            tokio::pin!(fut);
            fut.as_mut().enable();
            if (self.shared.has_tight_decode_work()
                && self.shared.tight_decode_permits.available_permits() > 0)
                || (self.shared.has_unpack_work()
                    && self.shared.unpack_permits.available_permits() > 0)
                || (!self.shared.ready_rx.is_empty()
                    && self.shared.sort_permits.available_permits() > 0)
                || (self.shared.ready_rx.is_closed() && self.shared.ready_rx.is_empty())
            {
                continue;
            }
            fut.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::DataField;
    use databend_common_expression::DataSchemaRefExt;
    use databend_common_expression::FromData;
    use databend_common_expression::SortColumnDescription;
    use databend_common_expression::local_block_meta_serde;
    use databend_common_expression::types::AccessType;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::Int64Type;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::StringType;
    use databend_common_pipeline::core::EventCause;
    use databend_common_pipeline::core::port::connect;

    use super::*;
    use crate::operations::recluster::range::shuffle::compute_split_keys;

    #[derive(Debug)]
    struct MockPassThroughMeta(DataBlock);

    local_block_meta_serde!(MockPassThroughMeta);

    #[typetag::serde(name = "mock_recluster_pass_through")]
    impl BlockMetaInfo for MockPassThroughMeta {}

    #[derive(Clone)]
    struct MockFrameCodec;

    impl ShuffleFrameCodec for MockFrameCodec {
        type Frame = DataBlock;

        fn frame_size(frame: &Self::Frame) -> usize {
            frame.memory_size().max(1)
        }

        fn try_extract_pass_through(
            &self,
            meta: Box<dyn BlockMetaInfo>,
        ) -> std::result::Result<Self::Frame, Box<dyn BlockMetaInfo>> {
            match MockPassThroughMeta::downcast_from(meta) {
                Some(m) => Ok(m.0),
                None => Err(RangeDeletedRows(0).boxed()),
            }
        }

        fn encode_blocks(&self, blocks: Vec<DataBlock>) -> Result<Self::Frame> {
            if blocks.len() == 1 {
                Ok(blocks.into_iter().next().unwrap())
            } else {
                DataBlock::concat(&blocks)
            }
        }

        fn decode_frame(&self, frame: Self::Frame) -> Result<DataBlock> {
            Ok(frame)
        }
    }

    async fn drive_single_worker(item: PipeItem, inputs: Vec<DataBlock>) -> Result<Vec<DataBlock>> {
        let proc = item.processor;
        let upstream_out = OutputPort::create();
        let downstream_in = InputPort::create();
        unsafe {
            connect(&item.inputs_port[0], &upstream_out);
            connect(&downstream_in, &item.outputs_port[0]);
        }

        let mut pending_in = VecDeque::from(inputs);
        let mut outputs = Vec::new();
        downstream_in.set_need_data();

        loop {
            if downstream_in.has_data() {
                outputs.push(downstream_in.pull_data().unwrap()?);
                downstream_in.set_need_data();
            }
            if upstream_out.can_push() {
                if let Some(blk) = pending_in.pop_front() {
                    upstream_out.push_data(Ok(blk));
                } else if !upstream_out.is_finished() {
                    upstream_out.finish();
                }
            }
            match unsafe { proc.event(EventCause::Other)? } {
                Event::Finished => {
                    while downstream_in.has_data() {
                        outputs.push(downstream_in.pull_data().unwrap()?);
                    }
                    break;
                }
                Event::NeedData | Event::NeedConsume => {}
                Event::Sync => unsafe { proc.process()? },
                Event::Async => unsafe { proc.async_process().await? },
            }
        }
        Ok(outputs)
    }

    #[test]
    fn test_balanced_output_slices() {
        assert_eq!(
            compute_balanced_output_slices(150, 600, 100, 80, 1 << 30),
            vec![(0, 150)]
        );
        assert_eq!(
            compute_balanced_output_slices(180, 180 << 10, 100, 80, 200 << 10),
            vec![(0, 90), (90, 180)]
        );
    }

    #[tokio::test]
    async fn test_direct_in_mem_and_compressed_pass_through_bucket_sort() -> Result<()> {
        let schema = DataSchemaRefExt::create(vec![
            DataField::new("k", DataType::Number(NumberDataType::Int64)),
            DataField::new("v", DataType::String),
        ]);
        let key_desc = SortKeyDescription::new(
            Arc::from(vec![SortColumnDescription {
                offset: 0,
                asc: true,
                nulls_first: false,
            }]),
            schema,
            false,
        )?;
        let converter = VariableRowConverter::new(key_desc.clone())?;
        let sample_blk = DataBlock::new_from_columns(vec![
            Int64Type::from_data((0i64..200).collect::<Vec<_>>()),
            StringType::from_data((0..200).map(|i| format!("v{i}")).collect::<Vec<_>>()),
        ]);
        let enc = converter.convert(&sample_blk)?;
        let mut sample_keys: Vec<Vec<u8>> = (0..enc.len()).map(|i| enc.row(i).to_vec()).collect();
        let splits = compute_split_keys(&mut sample_keys, 2);

        let mut input_batches = Vec::with_capacity(40);
        for batch in 0..40i64 {
            let keys: Vec<i64> = (0..10).map(|j| (batch * 37 + j * 13) % 200).collect();
            let vals: Vec<String> = keys.iter().map(|k| format!("payload_{k:04}")).collect();
            input_batches.push(DataBlock::new_from_columns(vec![
                Int64Type::from_data(keys),
                StringType::from_data(vals),
            ]));
        }

        // 1. Direct in-memory fast path (`direct_in_mem = true`).
        let mem_shared = NodeBucketSortState::new_for_test(
            MockFrameCodec,
            key_desc.clone(),
            splits.clone(),
            2,
            120,
            60,
            1 << 20,
            1,
            true,
            true,
            64 << 20,
        );
        let mem_item = ReclusterBucketSortProcessor::create_item(0, mem_shared)?;
        let mem_out = drive_single_worker(mem_item, input_batches.clone()).await?;
        assert_eq!(mem_out.iter().map(DataBlock::num_rows).sum::<usize>(), 400);

        // 2. Distributed pass-through channel mode (`is_local = false, direct_in_mem = false`).
        let pass_through_inputs: Vec<DataBlock> = input_batches
            .into_iter()
            .enumerate()
            .map(|(i, blk)| {
                if i % 2 == 0 {
                    DataBlock::empty_with_meta(MockPassThroughMeta(blk).boxed())
                } else {
                    blk
                }
            })
            .collect();
        let chan_shared = NodeBucketSortState::new_for_test(
            MockFrameCodec,
            key_desc,
            splits,
            2,
            120,
            60,
            1 << 20,
            1,
            false,
            false,
            64 << 20,
        );
        let chan_item = ReclusterBucketSortProcessor::create_item(0, chan_shared)?;
        let chan_out = drive_single_worker(chan_item, pass_through_inputs).await?;
        assert_eq!(chan_out.iter().map(DataBlock::num_rows).sum::<usize>(), 400);

        let extract_keys = |blocks: &[DataBlock]| -> Vec<i64> {
            let mut all = Vec::new();
            for b in blocks {
                let col = Int64Type::try_downcast_column(&b.get_by_offset(0).to_column()).unwrap();
                let slice: Vec<i64> = col.iter().copied().collect();
                assert!(
                    slice.windows(2).all(|w| w[0] <= w[1]),
                    "output block must be sorted: {slice:?}"
                );
                all.extend(slice);
            }
            all.sort_unstable();
            all
        };
        assert_eq!(extract_keys(&chan_out), extract_keys(&mem_out));
        Ok(())
    }

    #[tokio::test]
    async fn test_tight_guard_commit_and_drop_wakeups() {
        let live = Arc::new(AtomicUsize::new(0));
        let notify = Arc::new(Notify::new());
        let guard = TightGuard::new(live.clone(), notify.clone(), 100);
        let fut = notify.notified();
        tokio::pin!(fut);
        fut.as_mut().enable();
        drop(guard);
        assert_eq!(live.load(Ordering::Relaxed), 0);
        tokio::time::timeout(std::time::Duration::from_millis(200), fut)
            .await
            .expect("enabled notification must observe drop before await");

        let mut queue = VecDeque::from([
            TightGuard::new(live.clone(), notify.clone(), 128),
            TightGuard::new(live.clone(), notify.clone(), 256),
        ]);
        let commit_fut = notify.notified();
        tokio::pin!(commit_fut);
        commit_fut.as_mut().enable();
        queue.pop_front().unwrap().commit(64);
        assert_eq!(live.load(Ordering::Relaxed), 64 + 256);
        tokio::time::timeout(std::time::Duration::from_millis(200), commit_fut)
            .await
            .expect("commit reducing reservation must wake notify");
    }

    #[test]
    fn test_sliced_string_block_logical_bytes_not_overcounted() {
        use databend_common_expression::types::StringType;

        let keys: Vec<i64> = (0..400).collect();
        let strs: Vec<String> = (0..400)
            .map(|i| format!("payload-{i:04}-{}", "x".repeat(256)))
            .collect();
        let block = DataBlock::new_from_columns(vec![
            Int64Type::from_data(keys),
            StringType::from_data(strs),
        ]);
        let full_logical = logical_block_bytes(&block);
        let ids: Vec<usize> = (0..400).map(|i| i / 100).collect();
        let subblocks = scatter_by_ids(block, &ids, 0, 3).unwrap();
        assert_eq!(subblocks.len(), 4);
        let sliced_sum: usize = subblocks
            .iter()
            .map(|(_, sub)| logical_block_bytes(sub))
            .sum();
        assert_eq!(sliced_sum, full_logical);

        let schema = DataSchemaRefExt::create(vec![
            DataField::new("k", DataType::Number(NumberDataType::Int64)),
            DataField::new("v", DataType::String),
        ]);
        let key_desc = SortKeyDescription::new(
            Arc::from(vec![SortColumnDescription {
                offset: 0,
                asc: true,
                nulls_first: false,
            }]),
            schema,
            false,
        )
        .unwrap();
        let conv = VariableRowConverter::new(key_desc).unwrap();
        let only_blocks: Vec<DataBlock> = subblocks.into_iter().map(|(_, b)| b).collect();
        let (_, rows, bytes) = sort_blocks_by_key(&only_blocks, &conv, full_logical * 2).unwrap();
        assert_eq!(rows, 400);
        assert_eq!(bytes, full_logical);
        assert_eq!(
            compute_balanced_output_slices(rows, bytes, 1000, 800, full_logical * 2),
            vec![(0, 400)]
        );
    }

    #[test]
    fn test_concurrent_unpack_and_overflow_shutdown_no_panic() {
        let schema = DataSchemaRefExt::create(vec![
            DataField::new("k", DataType::Number(NumberDataType::Int64)),
            DataField::new("v", DataType::String),
        ]);
        let key_desc = SortKeyDescription::new(
            Arc::from(vec![SortColumnDescription {
                offset: 0,
                asc: true,
                nulls_first: false,
            }]),
            schema,
            false,
        )
        .unwrap();
        let conv = VariableRowConverter::new(key_desc.clone()).unwrap();
        // Configure a tiny 1024-byte `node_budget` (`max_bucket_bytes = 1024`) with 2 workers.
        let shared = NodeBucketSortState::new_for_test(
            MockFrameCodec,
            key_desc,
            vec![],
            2,
            100,
            50,
            1024,
            2,
            false,
            false,
            1024,
        );
        let mk_blk = |base: i64, rows: usize| {
            DataBlock::new_from_columns(vec![
                Int64Type::from_data((base..base + rows as i64).collect::<Vec<_>>()),
                databend_common_expression::types::StringType::from_data(
                    (0..rows).map(|_| "x".repeat(64)).collect::<Vec<_>>(),
                ),
            ])
        };
        // Seed channel 0 directly with two frames; worker 1 pops frame A, worker 2 pops frame B.
        shared.channels[0].lock().unwrap().push(mk_blk(0, 2));
        shared.channels[0].lock().unwrap().push(mk_blk(100, 40));
        shared.phase_a_done.store(2, Ordering::Release);

        let (ch_big, frame_big) = shared.poll_unpack_work().unwrap();
        let (ch_small, frame_small) = shared.poll_unpack_work().unwrap();

        // Worker 1 hits bucket overflow and triggers `shutdown()` (clearing `unpack_state.active`).
        let err = shared
            .process_unpack_work(ch_big, frame_big, &conv)
            .unwrap_err();
        assert!(err.message().contains(RECLUSTER_RANGE_BUCKET_OVERFLOW));
        shared.shutdown();

        // Worker 2 finishing its in-flight unpack after `shutdown()` must return `Ok(())` cleanly.
        shared
            .process_unpack_work(ch_small, frame_small, &conv)
            .unwrap();
    }
}
