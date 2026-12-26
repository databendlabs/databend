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

//! High-throughput, spill-capable Phase-A/B bucket sorter for Range recluster waves.
//!
//! Combines three execution tiers for zero performance regression across all scales:
//! 1. **Direct In-Memory Fast Path** (`direct_in_mem`): small/medium local waves route
//!    `DataBlock`s directly into buckets without any local IPC/Zstd encode/decode round-trip.
//! 2. **Channel-Segmented Compressed Pass-Through** (`!direct_in_mem`, all distributed waves):
//!    retains `pass_through_remote_flight = true` (`FastZstd` wire frames buffered in
//!    `4-6x` smaller RAM with zero network-thread decompression) and unpacks one channel range
//!    at a time in Phase B so 30-100 GiB compressible distributed waves complete 100% in RAM
//!    with zero disk/S3 spill.
//! 3. **Seamless Disk/S3 Spill + `O(log K)` Tournament Winner-Tree External Merge**: whenever
//!    Phase-A compressed buffers, Phase-B skewed buckets, or `memory_settings.check_spill()`
//!    (`force_sort_data_spill`) exceed memory budgets, sorts and spills `16 MiB` ordered chunks
//!    via [`DataBlockSpill`], completely eliminating `RECLUSTER_RANGE_BUCKET_OVERFLOW` aborts.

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
use databend_common_expression::types::binary::BinaryColumn;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::PipeItem;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline_transforms::MemorySettings;
use databend_common_pipeline_transforms::sorts::core::RowConverter;
use databend_common_pipeline_transforms::sorts::core::Rows;
use databend_common_pipeline_transforms::sorts::core::SortKeyDescription;
use databend_common_pipeline_transforms::sorts::core::VariableRowConverter;
use databend_common_pipeline_transforms::traits::DataBlockSpill;
use databend_common_pipeline_transforms::traits::Location;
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
use crate::operations::recluster::base::compute_node_memory_budget;
use crate::operations::recluster::range::planner::NodeTightBlocks;
use crate::statistics::ClusterStatsGenerator;

const LOCAL_COMPRESS_CHUNK_BYTES: usize = 8 << 20;
const LOCAL_WORKER_MAX_BUF_BYTES: usize = 32 << 20;
const PHASE_A_DRAIN_TARGET_BYTES: usize = 32 << 20;
const SORT_AUX_BYTES_PER_ROW: usize = 32;
const DEFAULT_SPILL_CHUNK_BYTES: usize = 16 << 20;
const MAX_MERGE_FAN_IN: usize = 32;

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
    mem_blocks: Vec<DataBlock>,
    mem_bytes: usize,
    mem_rows: usize,
    total_rows: usize,
    total_bytes: usize,
    spilled_runs: Vec<VecDeque<Location>>,
    /// Outstanding producers (`1` for Phase A / owning channel unpack + `1` per spanning tight block).
    blockers: usize,
    /// In-flight background spills of `mem_blocks` for this bucket.
    in_flight_spills: usize,
    dispatched: bool,
}

impl BucketInputs {
    fn try_mark_ready(&mut self) -> bool {
        if !self.dispatched && self.blockers == 0 && self.in_flight_spills == 0 {
            self.dispatched = true;
            true
        } else {
            false
        }
    }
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
    pub(crate) spill_enabled: bool,
    pub(crate) spill_limit: usize,
    pub(crate) spill_chunk_bytes: usize,
    pub(crate) max_memory_usage: usize,
    pub(crate) max_bucket_bytes: usize,
    pub(crate) max_phase_a_comp_bytes: usize,
    pub(crate) spill_trigger_bytes: usize,
    pub(crate) unpack_trigger: usize,
    pub(crate) memory_settings: MemorySettings,
    pub(crate) num_workers: usize,
    pub(crate) is_local: bool,
    pub(crate) direct_in_mem: bool,
    live_workers: AtomicUsize,
    phase_a_done: AtomicUsize,
    channel_ranges: Vec<(usize, usize)>,
    channels: Vec<Mutex<(Vec<C::Frame>, usize)>>,
    total_phase_a_comp: AtomicUsize,
    unpack_state: Mutex<UnpackState<C::Frame>>,
    buckets: Vec<Mutex<BucketInputs>>,
    live_mem_bytes: AtomicUsize,
    tight_live_bytes: Arc<AtomicUsize>,
    tight_notify: Arc<Notify>,
    work_notify: Notify,
    tight_decode_queue: Mutex<VecDeque<TightDecodeWork>>,
    tight_decode_queued: AtomicUsize,
    tight_decode_permits: Arc<Semaphore>,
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
        memory_settings: MemorySettings,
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

        let mut init_blockers = vec![1usize; buckets_per_node];
        let tight_blockers: Vec<_> = (0..buckets_per_node).map(|_| AtomicUsize::new(0)).collect();
        for &(lo, hi, _) in &tight_blocks.spans {
            for b in
                (lo as usize).min(buckets_per_node - 1)..=(hi as usize).min(buckets_per_node - 1)
            {
                init_blockers[b] += 1;
                tight_blockers[b].fetch_add(1, Ordering::Relaxed);
            }
        }
        let buckets = init_blockers
            .into_iter()
            .map(|blockers| {
                Mutex::new(BucketInputs {
                    blockers,
                    ..BucketInputs::default()
                })
            })
            .collect();

        let s = ctx.get_settings();
        let max_memory_usage = s.get_max_memory_usage()? as usize;
        let spill_limit = compute_node_memory_budget(
            max_memory_usage,
            GLOBAL_MEM_STAT.get_memory_usage(),
            s.get_max_query_memory_usage()? as usize,
            s.get_sort_spilling_memory_ratio()?,
            1,
        )
        .max(64 << 20);
        let spill_enabled = ctx.get_enable_sort_spill();
        let forced_spill =
            memory_settings.enable_global_level_spill && memory_settings.max_memory_usage == 0;
        let direct_in_mem =
            is_local && !forced_spill && wave_total_bytes <= (spill_limit * 35 / 100);
        let spill_chunk_bytes = if memory_settings.spill_unit_size > 0 {
            memory_settings.spill_unit_size.clamp(2 << 20, 32 << 20)
        } else {
            DEFAULT_SPILL_CHUNK_BYTES
        };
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
            spill_enabled,
            spill_limit,
            spill_chunk_bytes,
            max_memory_usage,
            max_bucket_bytes: (spill_limit * 55 / 100).max(16 << 20),
            max_phase_a_comp_bytes: (spill_limit * 55 / 100).max(16 << 20),
            spill_trigger_bytes: (spill_limit * 75 / 100).max(32 << 20),
            unpack_trigger: (spill_limit * 20 / 100).clamp(16 << 20, 8 << 30),
            memory_settings,
            num_workers,
            is_local,
            direct_in_mem,
            live_workers: AtomicUsize::new(num_workers),
            phase_a_done: AtomicUsize::new(0),
            channel_ranges,
            channels: (0..num_workers).map(|_| Mutex::default()).collect(),
            total_phase_a_comp: AtomicUsize::new(0),
            unpack_state: Mutex::default(),
            buckets,
            live_mem_bytes: AtomicUsize::new(0),
            tight_live_bytes: Arc::new(AtomicUsize::new(0)),
            tight_notify: Arc::new(Notify::new()),
            work_notify: Notify::new(),
            tight_decode_queue: Mutex::new(VecDeque::new()),
            tight_decode_queued: AtomicUsize::new(0),
            tight_decode_permits: Arc::new(Semaphore::new(conc)),
            tight_blockers,
            buckets_dispatched: AtomicUsize::new(0),
            ready_tx,
            ready_rx,
            unpack_permits: Arc::new(Semaphore::new(conc)),
            sort_permits: Arc::new(Semaphore::new(
                (spill_limit / (bytes_per_block.max(32 << 20).saturating_mul(4))).clamp(2, conc),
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
        spill_limit: usize,
        spill_chunk_bytes: usize,
        max_bucket_bytes: usize,
        max_phase_a_comp_bytes: usize,
        spill_trigger_bytes: usize,
        memory_settings: MemorySettings,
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
        let buckets = (0..buckets_per_node)
            .map(|_| {
                Mutex::new(BucketInputs {
                    blockers: 1,
                    ..BucketInputs::default()
                })
            })
            .collect();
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
            spill_enabled: true,
            spill_limit,
            spill_chunk_bytes: spill_chunk_bytes.max(1),
            max_memory_usage: 0,
            max_bucket_bytes,
            max_phase_a_comp_bytes,
            spill_trigger_bytes,
            unpack_trigger: (spill_limit * 20 / 100).max(1024),
            memory_settings,
            num_workers,
            is_local,
            direct_in_mem,
            live_workers: AtomicUsize::new(num_workers),
            phase_a_done: AtomicUsize::new(0),
            channel_ranges,
            channels: (0..num_workers).map(|_| Mutex::default()).collect(),
            total_phase_a_comp: AtomicUsize::new(0),
            unpack_state: Mutex::default(),
            buckets,
            live_mem_bytes: AtomicUsize::new(0),
            tight_live_bytes: Arc::new(AtomicUsize::new(0)),
            tight_notify: Arc::new(Notify::new()),
            work_notify: Notify::new(),
            tight_decode_queue: Mutex::new(VecDeque::new()),
            tight_decode_queued: AtomicUsize::new(0),
            tight_decode_permits: Arc::new(Semaphore::new(conc)),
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
        *self.prefetch_ctx.lock().unwrap() = None;
        if let Some(h) = self.prefetch_handle.lock().unwrap().take() {
            h.abort();
        }
        self.tight_decode_queue.lock().unwrap().clear();
        self.tight_decode_queued.store(0, Ordering::Release);
        for ch in &self.channels {
            let mut g = ch.lock().unwrap();
            g.0.clear();
            g.1 = 0;
        }
        *self.unpack_state.lock().unwrap() = UnpackState::default();
        self.total_phase_a_comp.store(0, Ordering::Relaxed);
        for b in &self.buckets {
            *b.lock().unwrap() = BucketInputs::default();
        }
        self.live_mem_bytes.store(0, Ordering::Relaxed);
    }

    fn total_live_bytes(&self) -> usize {
        self.total_phase_a_comp
            .load(Ordering::Relaxed)
            .saturating_add(self.live_mem_bytes.load(Ordering::Relaxed))
            .saturating_add(self.tight_live_bytes.load(Ordering::Relaxed))
    }

    fn check_unspilled_oom_guard(&self) -> Result<()> {
        if !self.spill_enabled && self.max_memory_usage > 0 {
            let used = GLOBAL_MEM_STAT.get_memory_usage();
            let cap = self.max_memory_usage.saturating_mul(85) / 100;
            if used > cap {
                return Err(ErrorCode::MemoryExceedsLimit(format!(
                    "Recluster bucket sort exceeded memory limit with spill disabled: used = {used}, cap = {cap}"
                )));
            }
        }
        Ok(())
    }

    fn push_phase_a_frame(&self, target_ch: usize, frame: C::Frame) -> Result<bool> {
        let sz = C::frame_size(&frame);
        let comp = self
            .total_phase_a_comp
            .fetch_add(sz, Ordering::Relaxed)
            .saturating_add(sz);
        {
            let mut ch = self.channels[target_ch].lock().unwrap();
            ch.0.push(frame);
            ch.1 = ch.1.saturating_add(sz);
        }
        self.check_unspilled_oom_guard()?;
        Ok(self.should_drain_phase_a_comp(comp))
    }

    fn should_drain_phase_a_comp(&self, comp_bytes: usize) -> bool {
        if !self.spill_enabled || comp_bytes == 0 {
            return false;
        }
        if comp_bytes > self.max_phase_a_comp_bytes {
            return true;
        }
        if self.max_memory_usage > 0
            && GLOBAL_MEM_STAT.get_memory_usage() > self.max_memory_usage.saturating_mul(75) / 100
        {
            return true;
        }
        let min_unit = self.memory_settings.spill_unit_size.max(1);
        let forced = self.memory_settings.enable_global_level_spill
            && self.memory_settings.max_memory_usage == 0;
        (forced || comp_bytes >= min_unit) && self.memory_settings.check_spill()
    }

    /// Drains a bounded batch of compressed frames from the heaviest Phase-A channel so a worker
    /// can decode, route, sort, and spill them to disk without waiting for Phase A to finish.
    fn take_phase_a_channel_frames(&self) -> Option<(usize, Vec<C::Frame>)> {
        if !self.spill_enabled {
            return None;
        }
        let mut best: Option<(usize, usize)> = None;
        for (idx, chm) in self.channels.iter().enumerate() {
            let (lo, hi) = self.channel_ranges[idx];
            if lo >= hi {
                continue;
            }
            let ch = chm.lock().unwrap();
            if !ch.0.is_empty() && best.is_none_or(|(_, bsz)| ch.1 > bsz) {
                best = Some((idx, ch.1));
            }
        }
        let (target, _) = best?;
        let mut ch = self.channels[target].lock().unwrap();
        if ch.0.is_empty() {
            return None;
        }
        let mut taken = Vec::new();
        let mut taken_bytes = 0usize;
        while let Some(frame) = ch.0.pop() {
            let sz = C::frame_size(&frame);
            taken_bytes = taken_bytes.saturating_add(sz);
            taken.push(frame);
            if taken_bytes >= PHASE_A_DRAIN_TARGET_BYTES {
                break;
            }
        }
        ch.1 = ch.1.saturating_sub(taken_bytes);
        self.total_phase_a_comp
            .fetch_sub(taken_bytes, Ordering::Relaxed);
        Some((target, taken))
    }

    fn notify_bucket_dispatched(&self, bucket_id: usize) {
        let _ = self.ready_tx.try_send(Ok(bucket_id));
        self.tight_notify.notify_waiters();
        if self.buckets_dispatched.fetch_add(1, Ordering::AcqRel) + 1 == self.buckets_per_node {
            self.ready_tx.close();
        }
        self.work_notify.notify_waiters();
    }

    fn release_bucket_blocker(&self, bucket_id: usize) {
        let ready = {
            let mut b = self.buckets[bucket_id].lock().unwrap();
            b.blockers = b.blockers.saturating_sub(1);
            b.try_mark_ready()
        };
        if ready {
            self.notify_bucket_dispatched(bucket_id);
        }
    }

    fn push_bucket_subblock(&self, local_b: usize, sub: DataBlock) -> Result<bool> {
        let (sz, nr) = (sub.memory_size(), sub.num_rows());
        if nr == 0 {
            return Ok(false);
        }
        let live = self
            .live_mem_bytes
            .fetch_add(sz, Ordering::Relaxed)
            .saturating_add(sz);
        let bucket_over = {
            let mut b = self.buckets[local_b].lock().unwrap();
            b.mem_bytes = b.mem_bytes.saturating_add(sz);
            b.mem_rows = b.mem_rows.saturating_add(nr);
            b.total_bytes = b.total_bytes.saturating_add(sz);
            b.total_rows = b.total_rows.saturating_add(nr);
            b.mem_blocks.push(sub);
            bucket_sort_footprint(b.mem_bytes, b.mem_rows) > self.max_bucket_bytes
        };
        self.check_unspilled_oom_guard()?;
        Ok(self.should_spill_unpacked(bucket_over, live))
    }

    fn should_spill_unpacked(&self, bucket_over: bool, live_bytes: usize) -> bool {
        if !self.spill_enabled || live_bytes == 0 {
            return false;
        }
        if bucket_over || self.total_live_bytes() > self.spill_trigger_bytes {
            return true;
        }
        if self.max_memory_usage > 0
            && GLOBAL_MEM_STAT.get_memory_usage() > self.max_memory_usage.saturating_mul(75) / 100
        {
            return true;
        }
        let min_unit = self.memory_settings.spill_unit_size.max(1);
        let forced = self.memory_settings.enable_global_level_spill
            && self.memory_settings.max_memory_usage == 0;
        (forced || live_bytes >= min_unit) && self.memory_settings.check_spill()
    }

    fn take_bucket_for_spill(&self) -> Option<(usize, Vec<DataBlock>, usize)> {
        if !self.spill_enabled {
            return None;
        }
        let mut best: Option<(usize, usize)> = None;
        for (idx, bm) in self.buckets.iter().enumerate() {
            let b = bm.lock().unwrap();
            if !b.dispatched && !b.mem_blocks.is_empty() && b.mem_bytes > 0 {
                let score = bucket_sort_footprint(b.mem_bytes, b.mem_rows);
                if best.is_none_or(|(_, bs)| score > bs) {
                    best = Some((idx, score));
                }
            }
        }
        let (target, _) = best?;
        let mut b = self.buckets[target].lock().unwrap();
        if b.dispatched || b.mem_blocks.is_empty() {
            return None;
        }
        let blocks = std::mem::take(&mut b.mem_blocks);
        let mem_bytes = std::mem::replace(&mut b.mem_bytes, 0);
        b.mem_rows = 0;
        b.in_flight_spills += 1;
        Some((target, blocks, mem_bytes))
    }

    fn complete_bucket_spill(
        &self,
        bucket_id: usize,
        run_locs: VecDeque<Location>,
        released_bytes: usize,
    ) {
        if released_bytes > 0 {
            self.live_mem_bytes
                .fetch_sub(released_bytes, Ordering::Relaxed);
        }
        let ready = {
            let mut b = self.buckets[bucket_id].lock().unwrap();
            if !run_locs.is_empty() {
                b.spilled_runs.push(run_locs);
            }
            b.in_flight_spills = b.in_flight_spills.saturating_sub(1);
            b.try_mark_ready()
        };
        self.tight_notify.notify_waiters();
        self.work_notify.notify_waiters();
        if ready {
            self.notify_bucket_dispatched(bucket_id);
        }
    }

    fn cancel_bucket_spill(&self, bucket_id: usize, released_bytes: usize) {
        if released_bytes > 0 {
            self.live_mem_bytes
                .fetch_sub(released_bytes, Ordering::Relaxed);
        }
        let mut b = self.buckets[bucket_id].lock().unwrap();
        b.in_flight_spills = b.in_flight_spills.saturating_sub(1);
    }

    fn on_phase_a_worker_done(self: &Arc<Self>) {
        if self.phase_a_done.fetch_add(1, Ordering::AcqRel) + 1 != self.num_workers {
            return;
        }
        let init_comp = self.total_phase_a_comp.load(Ordering::Relaxed);
        let init_mem = self.live_mem_bytes.load(Ordering::Relaxed);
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
        let unpacked = self.live_mem_bytes.load(Ordering::Relaxed);
        unpacked == 0
            || (unpacked < self.unpack_trigger
                && self.total_live_bytes() < self.spill_trigger_bytes.saturating_mul(80) / 100)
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
                let (mut frames, ch_bytes) = {
                    let mut g = self.channels[ch].lock().unwrap();
                    let bytes = std::mem::replace(&mut g.1, 0);
                    (std::mem::take(&mut g.0), bytes)
                };
                if lo >= hi {
                    self.total_phase_a_comp
                        .fetch_sub(ch_bytes, Ordering::Relaxed);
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

    fn decode_and_route_channel_frame(
        &self,
        ch: usize,
        frame: C::Frame,
        converter: &VariableRowConverter,
        deduct_comp: bool,
    ) -> Result<bool> {
        let (lo, hi) = self.channel_ranges[ch];
        let f_sz = C::frame_size(&frame);
        let block = self.codec.decode_frame(frame);
        if deduct_comp {
            self.total_phase_a_comp.fetch_sub(f_sz, Ordering::Relaxed);
        }
        let block = block?;
        let mut need_spill = false;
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
                need_spill |= self.push_bucket_subblock(local_b, sub)?;
            }
        }
        Ok(need_spill)
    }

    fn process_unpack_work(
        &self,
        ch: usize,
        frame: C::Frame,
        converter: &VariableRowConverter,
    ) -> Result<bool> {
        let (lo, hi) = self.channel_ranges[ch];
        let need_spill = self.decode_and_route_channel_frame(ch, frame, converter, true)?;
        let finished = {
            let mut st = self.unpack_state.lock().unwrap();
            let active = st.active.as_mut().expect("active unpack channel");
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
        Ok(need_spill)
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
        let tight_base = (self.spill_limit * 18 / 100).min(8 << 30);
        let tight_budget = if init_footprint <= (512 << 20) {
            (self.spill_limit * 35 / 100).min(12 << 30).max(tight_base)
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
                    .buckets
                    .iter()
                    .position(|bm| !bm.lock().unwrap().dispatched)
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
                    || self.total_live_bytes().saturating_add(est) > self.spill_trigger_bytes)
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
    ) -> Result<bool> {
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
        reservation.commit(0);
        let mut need_spill = false;
        if !block.is_empty() {
            for op in &self.cluster_stats_gen.eval_operators {
                block = op.execute(&self.cluster_stats_gen.func_ctx, block)?;
            }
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
                need_spill |= self.push_bucket_subblock(local_b, sub)?;
            }
        }
        for b in lo..=hi {
            self.tight_blockers[b].fetch_sub(1, Ordering::AcqRel);
            self.release_bucket_blocker(b);
        }
        Ok(need_spill)
    }

    fn finish_bucket_mem(&self, mem_bytes: usize) {
        if mem_bytes > 0 {
            self.live_mem_bytes.fetch_sub(mem_bytes, Ordering::Relaxed);
        }
        self.tight_notify.notify_waiters();
        self.work_notify.notify_waiters();
    }
}

fn bucket_sort_footprint(data_bytes: usize, rows: usize) -> usize {
    data_bytes.saturating_add(rows.saturating_mul(SORT_AUX_BYTES_PER_ROW))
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
) -> Result<(Vec<BlockIndex>, usize, usize)> {
    let (rows, bytes) = blocks.iter().fold((0usize, 0usize), |(r, b), blk| {
        (r + blk.num_rows(), b + blk.memory_size())
    });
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
    if total_rows <= target {
        return vec![(0, total_rows)];
    }
    let min_cut = min_rows_per_block.min(target * 80 / 100);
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

fn sort_into_chunks(
    mut blocks: Vec<DataBlock>,
    converter: &VariableRowConverter,
    chunk_target_bytes: usize,
) -> Result<VecDeque<DataBlock>> {
    blocks.retain(|b| !b.is_empty());
    if blocks.is_empty() {
        return Ok(VecDeque::new());
    }
    let (order, rows, bytes) = sort_blocks_by_key(&blocks, converter)?;
    if rows == 0 {
        return Ok(VecDeque::new());
    }
    let num_chunks = bytes.div_ceil(chunk_target_bytes.max(1)).max(1);
    let vec_blocks = DataBlockVec::from_blocks(blocks)?;
    let mut out = VecDeque::with_capacity(num_chunks);
    for i in 0..num_chunks {
        let (s, e) = ((rows * i) / num_chunks, (rows * (i + 1)) / num_chunks);
        if e > s {
            out.push_back(gather_slice(&vec_blocks, &order[s..e]));
        }
    }
    Ok(out)
}

struct ActiveSortedBucket {
    mem_bytes: usize,
    blocks: DataBlockVec,
    order: Vec<BlockIndex>,
    slices: Vec<(usize, usize)>,
    next_slice: usize,
    _permit: OwnedSemaphorePermit,
}

enum MergeRunSource {
    Spilled(VecDeque<Location>),
    Memory(VecDeque<DataBlock>),
}

struct MergeRunStream {
    source: MergeRunSource,
    current: Option<(DataBlock, BinaryColumn, usize, u64)>,
}

impl MergeRunStream {
    fn set_head(&mut self, block: DataBlock, converter: &VariableRowConverter) -> Result<()> {
        if block.is_empty() {
            self.current = None;
            return Ok(());
        }
        let enc = converter.convert(&block)?;
        let prefix = key_prefix_u64(enc.row(0));
        self.current = Some((block, enc, 0, prefix));
        Ok(())
    }

    #[inline]
    fn head_key(&self) -> Option<(u64, &[u8])> {
        let (_, enc, cur, prefix) = self.current.as_ref()?;
        (*cur < enc.len()).then(|| (*prefix, enc.row(*cur)))
    }

    #[inline]
    fn advance_cursor(&mut self) -> bool {
        let Some((_, enc, cur, prefix)) = &mut self.current else {
            return false;
        };
        *cur += 1;
        if *cur >= enc.len() {
            false
        } else {
            *prefix = key_prefix_u64(enc.row(*cur));
            true
        }
    }

    #[inline]
    fn retire_if_exhausted(&mut self) {
        if self
            .current
            .as_ref()
            .is_some_and(|(_, enc, cur, _)| *cur >= enc.len())
        {
            self.current = None;
        }
    }
}

/// `O(log K)` complete binary tournament winner tree with 8-byte `u64` big-endian key-prefix
/// fast comparisons for external k-way run merging.
struct RunWinnerTree {
    cap: usize,
    tree: Vec<usize>,
}

impl RunWinnerTree {
    fn build(runs: &[MergeRunStream]) -> Self {
        let cap = runs.len().next_power_of_two().max(1);
        let mut tree = vec![usize::MAX; cap * 2];
        for (i, r) in runs.iter().enumerate() {
            if r.head_key().is_some() {
                tree[cap + i] = i;
            }
        }
        for p in (1..cap).rev() {
            tree[p] = Self::pick_winner(tree[p * 2], tree[p * 2 + 1], runs);
        }
        Self { cap, tree }
    }

    #[inline]
    fn winner(&self) -> Option<usize> {
        let w = self.tree[1];
        (w != usize::MAX).then_some(w)
    }

    #[inline]
    fn update(&mut self, run_idx: usize, alive: bool, runs: &[MergeRunStream]) {
        let mut pos = self.cap + run_idx;
        self.tree[pos] = if alive { run_idx } else { usize::MAX };
        pos >>= 1;
        while pos >= 1 {
            self.tree[pos] = Self::pick_winner(self.tree[pos * 2], self.tree[pos * 2 + 1], runs);
            pos >>= 1;
        }
    }

    #[inline]
    fn pick_winner(a: usize, b: usize, runs: &[MergeRunStream]) -> usize {
        if a == usize::MAX {
            return b;
        }
        if b == usize::MAX {
            return a;
        }
        let (pa, ka) = runs[a].head_key().unwrap();
        let (pb, kb) = runs[b].head_key().unwrap();
        if pa < pb || (pa == pb && ka <= kb) {
            a
        } else {
            b
        }
    }
}

struct ExternalMergePass {
    runs: Vec<MergeRunStream>,
    deferred_runs: Vec<VecDeque<Location>>,
    is_intermediate: bool,
    intermediate_locs: VecDeque<Location>,
    pending_spills: VecDeque<DataBlock>,
    pending_restores: Vec<(usize, Location)>,
    restored_blocks: Vec<(usize, DataBlock)>,
    output_targets: VecDeque<usize>,
    acc_pieces: Vec<DataBlock>,
    acc_rows: usize,
    total_rows: usize,
    total_bytes: usize,
    tail_mem_bytes: usize,
    _permit: OwnedSemaphorePermit,
}

impl ExternalMergePass {
    #[allow(clippy::too_many_arguments)]
    fn start(
        mut spilled_runs: Vec<VecDeque<Location>>,
        tail_mem_chunks: VecDeque<DataBlock>,
        tail_mem_bytes: usize,
        total_rows: usize,
        total_bytes: usize,
        rows_per_block: usize,
        min_rows_per_block: usize,
        bytes_per_block: usize,
        spill_chunk_bytes: usize,
        permit: OwnedSemaphorePermit,
    ) -> Self {
        let total_streams = spilled_runs.len() + usize::from(!tail_mem_chunks.is_empty());
        let is_intermediate = total_streams > MAX_MERGE_FAN_IN;
        let mut active_runs = Vec::with_capacity(total_streams.min(MAX_MERGE_FAN_IN));
        let mut remaining_mem = Some(tail_mem_chunks);
        let take_spilled = if is_intermediate {
            MAX_MERGE_FAN_IN - usize::from(remaining_mem.as_ref().is_some_and(|m| !m.is_empty()))
        } else {
            spilled_runs.len()
        };
        for locs in spilled_runs.drain(..take_spilled.min(spilled_runs.len())) {
            active_runs.push(MergeRunStream {
                source: MergeRunSource::Spilled(locs),
                current: None,
            });
        }
        if let Some(mem) = remaining_mem.take().filter(|m| !m.is_empty()) {
            active_runs.push(MergeRunStream {
                source: MergeRunSource::Memory(mem),
                current: None,
            });
        }

        let output_targets: VecDeque<usize> = if is_intermediate {
            let avg_row = (total_bytes / total_rows.max(1)).max(1);
            let chunk_rows = (spill_chunk_bytes / avg_row).max(1);
            VecDeque::from([chunk_rows])
        } else {
            compute_balanced_output_slices(
                total_rows,
                total_bytes,
                rows_per_block,
                min_rows_per_block,
                bytes_per_block,
            )
            .into_iter()
            .map(|(s, e)| e - s)
            .collect()
        };

        let mut pass = Self {
            runs: active_runs,
            deferred_runs: spilled_runs,
            is_intermediate,
            intermediate_locs: VecDeque::new(),
            pending_spills: VecDeque::new(),
            pending_restores: Vec::new(),
            restored_blocks: Vec::new(),
            output_targets,
            acc_pieces: Vec::new(),
            acc_rows: 0,
            total_rows,
            total_bytes,
            tail_mem_bytes,
            _permit: permit,
        };
        pass.collect_pending_restores();
        pass
    }

    fn collect_pending_restores(&mut self) {
        for (idx, run) in self.runs.iter_mut().enumerate() {
            if run.current.is_some() {
                continue;
            }
            if let MergeRunSource::Spilled(locs) = &mut run.source
                && let Some(loc) = locs.pop_front()
            {
                self.pending_restores.push((idx, loc));
            }
        }
    }
}

#[derive(Clone, Copy)]
enum ResumePhase {
    PhaseA,
    PhaseBWait,
}

enum WorkerState<F> {
    PhaseA,
    PhaseADirectRoute(DataBlock),
    PhaseALocalBufRoute(DataBlock),
    PhaseAFlush(usize, Vec<DataBlock>),
    PhaseAFlushAll,
    PhaseADrainComp(usize, Vec<F>),
    SpillSort {
        bucket_id: usize,
        blocks: Vec<DataBlock>,
        mem_bytes: usize,
        resume: ResumePhase,
    },
    SpillWrite {
        bucket_id: usize,
        chunks: VecDeque<DataBlock>,
        written: VecDeque<Location>,
        mem_bytes: usize,
        resume: ResumePhase,
    },
    PhaseBWait,
    PhaseBTightDecode(TightDecodeWork, OwnedSemaphorePermit),
    PhaseBUnpack(usize, F, OwnedSemaphorePermit),
    PhaseBSort(BucketInputs, OwnedSemaphorePermit),
    PhaseBGather(ActiveSortedBucket),
    PhaseBMerge(Box<ExternalMergePass>),
    Finished,
}

pub struct ReclusterBucketSortProcessor<S: DataBlockSpill, C: ShuffleFrameCodec> {
    worker_id: usize,
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    shared: Arc<NodeBucketSortState<C>>,
    spiller: S,
    converter: VariableRowConverter,
    local_bufs: Vec<(Vec<DataBlock>, usize)>,
    local_buf_total: usize,
    pending_out: Option<DataBlock>,
    state: WorkerState<C::Frame>,
}

impl<S: DataBlockSpill, C: ShuffleFrameCodec> Drop for ReclusterBucketSortProcessor<S, C> {
    fn drop(&mut self) {
        if self.shared.live_workers.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.shared.shutdown();
        }
    }
}

impl<S: DataBlockSpill, C: ShuffleFrameCodec> ReclusterBucketSortProcessor<S, C> {
    pub fn create_item(
        worker_id: usize,
        shared: Arc<NodeBucketSortState<C>>,
        spiller: S,
    ) -> Result<PipeItem> {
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
            spiller,
            local_bufs: vec![(Vec::new(), 0); num_bufs],
            local_buf_total: 0,
            pending_out: None,
            state: WorkerState::PhaseA,
        }));
        Ok(PipeItem::create(proc, vec![input], vec![output]))
    }

    fn flush_local_slot(&mut self, slot: usize) -> Result<bool> {
        let (buf, bytes) = &mut self.local_bufs[slot];
        if buf.is_empty() {
            return Ok(false);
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

    fn maybe_start_phase_a_spill(&mut self) -> bool {
        if let Some((bucket_id, blocks, mem_bytes)) = self.shared.take_bucket_for_spill() {
            self.state = WorkerState::SpillSort {
                bucket_id,
                blocks,
                mem_bytes,
                resume: ResumePhase::PhaseA,
            };
            true
        } else if let Some((ch, frames)) = self.shared.take_phase_a_channel_frames() {
            self.state = WorkerState::PhaseADrainComp(ch, frames);
            true
        } else {
            false
        }
    }

    fn release_active(&self, active: ActiveSortedBucket) {
        let mem = active.mem_bytes;
        drop(active.blocks);
        drop(active._permit);
        self.shared.finish_bucket_mem(mem);
    }

    fn step_external_merge(&mut self, mut pass: Box<ExternalMergePass>) -> Result<()> {
        for (idx, blk) in pass.restored_blocks.drain(..) {
            pass.runs[idx].set_head(blk, &self.converter)?;
        }
        for run in &mut pass.runs {
            if run.current.is_none()
                && let MergeRunSource::Memory(chunks) = &mut run.source
            {
                while let Some(blk) = chunks.pop_front() {
                    if !blk.is_empty() {
                        run.set_head(blk, &self.converter)?;
                        break;
                    }
                }
            }
        }
        pass.collect_pending_restores();
        if !pass.pending_restores.is_empty() {
            self.state = WorkerState::PhaseBMerge(pass);
            return Ok(());
        }

        let target_rows = pass
            .output_targets
            .front()
            .copied()
            .unwrap_or(self.shared.rows_per_block)
            .max(1);
        let needed = target_rows.saturating_sub(pass.acc_rows).max(1);

        let mut run_to_slot = vec![u32::MAX; pass.runs.len()];
        let mut live_blocks = Vec::with_capacity(pass.runs.len());
        for (r, stream) in pass.runs.iter().enumerate() {
            if let Some((blk, enc, cur, _)) = &stream.current
                && *cur < enc.len()
            {
                run_to_slot[r] = live_blocks.len() as u32;
                live_blocks.push(blk.clone());
            }
        }

        let mut picked: Vec<BlockIndex> = Vec::new();
        let mut exhausted_idx: Option<usize> = None;
        if !live_blocks.is_empty() {
            let mut tree = RunWinnerTree::build(&pass.runs);
            picked.reserve(needed.min(65_536));
            while picked.len() < needed {
                let Some(win) = tree.winner() else {
                    break;
                };
                let row_idx = pass.runs[win].current.as_ref().unwrap().2 as u32;
                picked.push((run_to_slot[win], row_idx));
                if pass.runs[win].advance_cursor() {
                    tree.update(win, true, &pass.runs);
                } else {
                    exhausted_idx = Some(win);
                    break;
                }
            }
        }

        if !picked.is_empty() {
            let vec_blocks = DataBlockVec::from_blocks(live_blocks)?;
            let piece = gather_slice(&vec_blocks, &picked);
            pass.acc_rows += piece.num_rows();
            pass.acc_pieces.push(piece);
        }
        if let Some(ex) = exhausted_idx {
            pass.runs[ex].retire_if_exhausted();
            pass.collect_pending_restores();
        }

        let all_eof = pass.pending_restores.is_empty()
            && pass.runs.iter().all(|r| {
                r.head_key().is_none()
                    && match &r.source {
                        MergeRunSource::Spilled(locs) => locs.is_empty(),
                        MergeRunSource::Memory(chunks) => chunks.is_empty(),
                    }
            });

        if pass.acc_rows >= target_rows || (all_eof && !pass.acc_pieces.is_empty()) {
            let pieces = std::mem::take(&mut pass.acc_pieces);
            pass.acc_rows = 0;
            let merged_blk = if pieces.len() == 1 {
                pieces.into_iter().next().unwrap()
            } else {
                DataBlock::concat(&pieces)?
            };
            if pass.is_intermediate {
                pass.pending_spills.push_back(merged_blk);
            } else {
                if pass.output_targets.len() > 1 {
                    pass.output_targets.pop_front();
                }
                self.pending_out = Some(merged_blk);
            }
        }

        if all_eof && pass.pending_spills.is_empty() {
            if pass.is_intermediate {
                let mut next_runs = std::mem::take(&mut pass.deferred_runs);
                if !pass.intermediate_locs.is_empty() {
                    next_runs.push(std::mem::take(&mut pass.intermediate_locs));
                }
                let tail_mem = pass.tail_mem_bytes;
                let total_rows = pass.total_rows;
                let total_bytes = pass.total_bytes;
                let permit = pass._permit;
                self.shared.finish_bucket_mem(tail_mem);
                let next_pass = ExternalMergePass::start(
                    next_runs,
                    VecDeque::new(),
                    0,
                    total_rows,
                    total_bytes,
                    self.shared.rows_per_block,
                    self.shared.min_rows_per_block,
                    self.shared.bytes_per_block,
                    self.shared.spill_chunk_bytes,
                    permit,
                );
                self.state = WorkerState::PhaseBMerge(Box::new(next_pass));
            } else {
                let tail_mem = pass.tail_mem_bytes;
                drop(pass);
                self.shared.finish_bucket_mem(tail_mem);
                self.state = WorkerState::PhaseBWait;
            }
        } else {
            self.state = WorkerState::PhaseBMerge(pass);
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl<S: DataBlockSpill, C: ShuffleFrameCodec> Processor for ReclusterBucketSortProcessor<S, C> {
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
                WorkerState::SpillSort {
                    bucket_id,
                    mem_bytes,
                    ..
                }
                | WorkerState::SpillWrite {
                    bucket_id,
                    mem_bytes,
                    ..
                } => self.shared.cancel_bucket_spill(bucket_id, mem_bytes),
                WorkerState::PhaseBSort(inp, permit) => {
                    drop(permit);
                    self.shared.finish_bucket_mem(inp.mem_bytes);
                }
                WorkerState::PhaseBGather(active) => self.release_active(active),
                WorkerState::PhaseBMerge(pass) => {
                    let mem = pass.tail_mem_bytes;
                    drop(pass);
                    self.shared.finish_bucket_mem(mem);
                }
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
                let mut drain_comp = false;
                if let Some(meta) = block.take_meta() {
                    if let Some(rows) = RangeDeletedRows::downcast_ref_from(&meta) {
                        let ttl = self.shared.ttl_filter.as_ref().ok_or_else(|| {
                            ErrorCode::Internal("Range source reported deletions without a TTL")
                        })?;
                        ttl.add_deleted_rows(rows.0);
                    } else if let Ok(frame) = self.shared.codec.try_extract_pass_through(meta) {
                        drain_comp = self.shared.push_phase_a_frame(self.worker_id, frame)?;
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
                    let sz = block.memory_size();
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
                if drain_comp && self.maybe_start_phase_a_spill() {
                    return Ok(Event::Sync);
                }
                self.input.set_need_data();
                Ok(Event::NeedData)
            }
            WorkerState::PhaseADirectRoute(..)
            | WorkerState::PhaseALocalBufRoute(..)
            | WorkerState::PhaseAFlush(..)
            | WorkerState::PhaseAFlushAll
            | WorkerState::PhaseADrainComp(..)
            | WorkerState::SpillSort { .. }
            | WorkerState::PhaseBTightDecode(..)
            | WorkerState::PhaseBUnpack(..)
            | WorkerState::PhaseBSort(..) => Ok(Event::Sync),
            WorkerState::SpillWrite { .. } | WorkerState::PhaseBWait => Ok(Event::Async),
            WorkerState::PhaseBGather(_) => Ok(if self.output.can_push() {
                Event::Sync
            } else {
                Event::NeedConsume
            }),
            WorkerState::PhaseBMerge(pass) => {
                if !pass.pending_restores.is_empty() || !pass.pending_spills.is_empty() {
                    Ok(Event::Async)
                } else if self.output.can_push() {
                    Ok(Event::Sync)
                } else {
                    Ok(Event::NeedConsume)
                }
            }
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
                    let mut need_spill = false;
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
                        need_spill |= self.shared.push_bucket_subblock(local_b, sub)?;
                    }
                    if !(need_spill && self.maybe_start_phase_a_spill()) {
                        self.state = WorkerState::PhaseA;
                    }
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
                    let mut drain_comp = false;
                    for (ch, sub) in scatter_by_ids(block, &ch_ids, 0, self.shared.num_workers - 1)?
                    {
                        let sz = sub.memory_size();
                        self.local_bufs[ch].1 = self.local_bufs[ch].1.saturating_add(sz);
                        self.local_buf_total = self.local_buf_total.saturating_add(sz);
                        self.local_bufs[ch].0.push(sub);
                        if self.local_bufs[ch].1 >= LOCAL_COMPRESS_CHUNK_BYTES {
                            drain_comp |= self.flush_local_slot(ch)?;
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
                        drain_comp |= self.flush_local_slot(ch)?;
                    }
                    if !(drain_comp && self.maybe_start_phase_a_spill()) {
                        self.state = WorkerState::PhaseA;
                    }
                }
                WorkerState::PhaseAFlush(target, blocks) => {
                    let frame = self.shared.codec.encode_blocks(blocks)?;
                    let drain_comp = self.shared.push_phase_a_frame(target, frame)?;
                    if !(drain_comp && self.maybe_start_phase_a_spill()) {
                        self.state = WorkerState::PhaseA;
                    }
                }
                WorkerState::PhaseAFlushAll => {
                    for slot in 0..self.local_bufs.len() {
                        let _ = self.flush_local_slot(slot)?;
                    }
                    self.shared.on_phase_a_worker_done();
                }
                WorkerState::PhaseADrainComp(ch, frames) => {
                    for frame in frames {
                        let _ = self.shared.decode_and_route_channel_frame(
                            ch,
                            frame,
                            &self.converter,
                            false,
                        )?;
                    }
                    if let Some((bucket_id, blocks, mem_bytes)) =
                        self.shared.take_bucket_for_spill()
                    {
                        self.state = WorkerState::SpillSort {
                            bucket_id,
                            blocks,
                            mem_bytes,
                            resume: ResumePhase::PhaseA,
                        };
                    } else {
                        self.state = WorkerState::PhaseA;
                    }
                }
                WorkerState::SpillSort {
                    bucket_id,
                    blocks,
                    mem_bytes,
                    resume,
                } => {
                    let chunks = match sort_into_chunks(
                        blocks,
                        &self.converter,
                        self.shared.spill_chunk_bytes,
                    ) {
                        Ok(c) => c,
                        Err(e) => {
                            self.shared.cancel_bucket_spill(bucket_id, mem_bytes);
                            return Err(e);
                        }
                    };
                    self.state = WorkerState::SpillWrite {
                        bucket_id,
                        chunks,
                        written: VecDeque::new(),
                        mem_bytes,
                        resume,
                    };
                }
                WorkerState::PhaseBTightDecode(work, permit) => {
                    let r = self.shared.process_tight_decode_work(work, &self.converter);
                    drop(permit);
                    self.shared.work_notify.notify_waiters();
                    self.shared.tight_notify.notify_waiters();
                    if r?
                        && let Some((bucket_id, blocks, mem_bytes)) =
                            self.shared.take_bucket_for_spill()
                    {
                        self.state = WorkerState::SpillSort {
                            bucket_id,
                            blocks,
                            mem_bytes,
                            resume: ResumePhase::PhaseBWait,
                        };
                    }
                }
                WorkerState::PhaseBUnpack(ch, frame, permit) => {
                    let r = self.shared.process_unpack_work(ch, frame, &self.converter);
                    drop(permit);
                    self.shared.work_notify.notify_waiters();
                    if r?
                        && let Some((bucket_id, blocks, mem_bytes)) =
                            self.shared.take_bucket_for_spill()
                    {
                        self.state = WorkerState::SpillSort {
                            bucket_id,
                            blocks,
                            mem_bytes,
                            resume: ResumePhase::PhaseBWait,
                        };
                    }
                }
                WorkerState::PhaseBSort(mut inputs, permit) => {
                    inputs.mem_blocks.retain(|b| !b.is_empty());
                    if inputs.spilled_runs.is_empty() {
                        if inputs.mem_blocks.is_empty() {
                            drop(permit);
                            self.shared.finish_bucket_mem(inputs.mem_bytes);
                            return Ok(());
                        }
                        let (order, rows, bytes) =
                            sort_blocks_by_key(&inputs.mem_blocks, &self.converter)?;
                        let slices = compute_balanced_output_slices(
                            rows,
                            bytes,
                            self.shared.rows_per_block,
                            self.shared.min_rows_per_block,
                            self.shared.bytes_per_block,
                        );
                        if slices.is_empty() {
                            drop(permit);
                            self.shared.finish_bucket_mem(inputs.mem_bytes);
                        } else {
                            self.state = WorkerState::PhaseBGather(ActiveSortedBucket {
                                mem_bytes: inputs.mem_bytes,
                                blocks: DataBlockVec::from_blocks(inputs.mem_blocks)?,
                                order,
                                slices,
                                next_slice: 0,
                                _permit: permit,
                            });
                        }
                    } else {
                        let tail_chunks = sort_into_chunks(
                            inputs.mem_blocks,
                            &self.converter,
                            self.shared.spill_chunk_bytes,
                        )?;
                        let pass = ExternalMergePass::start(
                            inputs.spilled_runs,
                            tail_chunks,
                            inputs.mem_bytes,
                            inputs.total_rows,
                            inputs.total_bytes,
                            self.shared.rows_per_block,
                            self.shared.min_rows_per_block,
                            self.shared.bytes_per_block,
                            self.shared.spill_chunk_bytes,
                            permit,
                        );
                        self.state = WorkerState::PhaseBMerge(Box::new(pass));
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
                WorkerState::PhaseBMerge(pass) => {
                    self.step_external_merge(pass)?;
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
        let res = self.async_process_step().await;
        if res.is_err() {
            self.shared.shutdown();
        }
        res
    }
}

impl<S, C> ReclusterBucketSortProcessor<S, C>
where
    S: DataBlockSpill + 'static,
    C: ShuffleFrameCodec,
{
    async fn async_process_step(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.state, WorkerState::PhaseBWait) {
            WorkerState::SpillWrite {
                bucket_id,
                mut chunks,
                mut written,
                mem_bytes,
                resume,
            } => {
                while let Some(chunk) = chunks.pop_front() {
                    match self.spiller.spill(chunk).await {
                        Ok(loc) => written.push_back(loc),
                        Err(e) => {
                            self.shared.cancel_bucket_spill(bucket_id, mem_bytes);
                            return Err(e);
                        }
                    }
                }
                self.shared
                    .complete_bucket_spill(bucket_id, written, mem_bytes);
                self.state = match resume {
                    ResumePhase::PhaseA => WorkerState::PhaseA,
                    ResumePhase::PhaseBWait => WorkerState::PhaseBWait,
                };
                Ok(())
            }
            WorkerState::PhaseBMerge(mut pass) => {
                while let Some(blk) = pass.pending_spills.pop_front() {
                    let loc = self.spiller.spill(blk).await?;
                    pass.intermediate_locs.push_back(loc);
                }
                let restores = std::mem::take(&mut pass.pending_restores);
                for (idx, loc) in restores {
                    let blk = self.spiller.restore(&loc).await?;
                    pass.restored_blocks.push((idx, blk));
                }
                self.state = WorkerState::PhaseBMerge(pass);
                Ok(())
            }
            WorkerState::PhaseBWait => loop {
                if !self.shared.ready_rx.is_empty()
                    && let Ok(permit) = self.shared.sort_permits.clone().try_acquire_owned()
                {
                    match self.shared.ready_rx.try_recv() {
                        Ok(bucket_res) => {
                            let id = bucket_res?;
                            let inputs =
                                std::mem::take(&mut *self.shared.buckets[id].lock().unwrap());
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
            },
            other => {
                self.state = other;
                Err(ErrorCode::Internal(
                    "ReclusterBucketSortProcessor invalid async state",
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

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
    #[typetag::serde(name = "mock_pass_through_meta")]
    impl BlockMetaInfo for MockPassThroughMeta {}

    #[derive(Clone, Default)]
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

    #[derive(Clone, Default)]
    struct MockSpiller {
        next_id: Arc<AtomicUsize>,
        files: Arc<Mutex<HashMap<String, DataBlock>>>,
    }

    impl MockSpiller {
        fn spilled_file_count(&self) -> usize {
            self.files.lock().unwrap().len()
        }
    }

    #[async_trait::async_trait]
    impl DataBlockSpill for MockSpiller {
        async fn merge_and_spill(&self, blocks: Vec<DataBlock>) -> Result<Location> {
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            let key = format!("mock_spill_{id}");
            let merged = if blocks.len() == 1 {
                blocks.into_iter().next().unwrap()
            } else {
                DataBlock::concat(&blocks)?
            };
            self.files.lock().unwrap().insert(key.clone(), merged);
            Ok(Location::Remote(key))
        }

        async fn restore(&self, location: &Location) -> Result<DataBlock> {
            let Location::Remote(key) = location else {
                return Err(ErrorCode::Internal("unexpected local location in mock"));
            };
            self.files
                .lock()
                .unwrap()
                .get(key)
                .cloned()
                .ok_or_else(|| ErrorCode::Internal(format!("missing mock spill {key}")))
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
    async fn test_direct_in_mem_compressed_pass_through_and_winner_tree_spill_merge() -> Result<()>
    {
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
        let mem_spiller = MockSpiller::default();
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
            1 << 20,
            64 << 20,
            64 << 20,
            64 << 20,
            MemorySettings::builder().build(),
        );
        let mem_item =
            ReclusterBucketSortProcessor::create_item(0, mem_shared, mem_spiller.clone())?;
        let mem_out = drive_single_worker(mem_item, input_batches.clone()).await?;
        assert_eq!(mem_spiller.spilled_file_count(), 0);
        assert_eq!(mem_out.iter().map(DataBlock::num_rows).sum::<usize>(), 400);

        // 2. Distributed pass-through channel mode (`is_local = false, direct_in_mem = false`)
        //    with forced Phase-A compressed channel drain + >32-way WinnerTree external merge!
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
        let disk_spiller = MockSpiller::default();
        let forced_settings = MemorySettings::builder()
            .with_max_memory_usage(0)
            .with_spill_unit_size(1)
            .build();
        let disk_shared = NodeBucketSortState::new_for_test(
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
            64,
            1,
            1,
            1,
            forced_settings,
        );
        let disk_item =
            ReclusterBucketSortProcessor::create_item(0, disk_shared, disk_spiller.clone())?;
        let disk_out = drive_single_worker(disk_item, pass_through_inputs).await?;
        assert!(
            disk_spiller.spilled_file_count() > 20,
            "expected Phase-A/B forced spills, got {}",
            disk_spiller.spilled_file_count()
        );
        assert_eq!(disk_out.iter().map(DataBlock::num_rows).sum::<usize>(), 400);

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
        assert_eq!(extract_keys(&disk_out), extract_keys(&mem_out));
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
}
