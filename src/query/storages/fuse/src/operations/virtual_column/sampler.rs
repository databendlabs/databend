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
use std::pin::pin;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicUsize;

use databend_common_base::base::ProgressValues;
use databend_common_base::base::WatchNotify;
use databend_common_base::runtime::CatchUnwindFuture;
use databend_common_base::runtime::Runtime;
use databend_common_base::runtime::ThreadTracker;
use databend_common_base::runtime::TrackingPayload;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::ComputedExpr;
use databend_common_expression::DataBlock;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::BlockVirtualState;
use databend_storages_common_table_meta::meta::DraftVirtualBlockMeta;
use databend_storages_common_table_meta::meta::ExtendedBlockMeta;
use databend_storages_common_table_meta::meta::VirtualBlockMeta;
use databend_storages_common_table_meta::meta::VirtualSegmentSchema;
use futures::future::Either;
use futures_util::StreamExt;
use log::debug;
use opendal::Operator;
use parking_lot::Mutex;
use tokio::sync::Semaphore;
use tokio::sync::SemaphorePermit;
use tokio::task::JoinHandle;

use crate::FuseStorageFormat;
use crate::FuseTable;
use crate::io::BlockReader;
use crate::io::JsonPathStatisticsBuilder;
use crate::io::TableFileOwner;
use crate::io::TableMetaLocationGenerator;
use crate::io::VirtualColumnLayoutPlanner;
use crate::io::VirtualColumnLayoutPolicy;
use crate::operations::BlockMetaIndex;
use crate::operations::MutationLogEntry;

/// Equidistant blocks sampled per legacy segment lacking persisted path stats.
/// Retained in memory (up to `MAX_PRESAMPLED_BYTES`) so local workers build
/// `_vb_v2` without re-reading S3.
const LEGACY_LAYOUT_SAMPLE_BLOCKS: usize = 8;
const MAX_PRESAMPLED_BYTES: usize = 512 * 1024 * 1024;
/// Sample bytes all planning tasks may hold at once; see `SampleBudget`.
const MAX_SAMPLE_BYTES: usize = 2 * 1024 * 1024 * 1024;

pub fn virtual_column_source_fields(table_schema: &TableSchemaRef) -> (TableSchemaRef, Vec<usize>) {
    let mut fields = Vec::new();
    let mut indices = Vec::new();
    for (i, f) in table_schema.fields().iter().enumerate() {
        if f.data_type().remove_nullable() == TableDataType::Variant
            && !matches!(f.computed_expr(), Some(ComputedExpr::Virtual(_)))
        {
            fields.push(f.clone());
            indices.push(i);
        }
    }
    (
        Arc::new(TableSchema {
            fields,
            ..table_schema.as_ref().clone()
        }),
        indices,
    )
}

#[inline]
fn equidistant_sample_indices(total: usize, max_samples: usize) -> Vec<usize> {
    let sample_count = total.min(max_samples);
    (0..sample_count)
        .map(|i| i * total / sample_count)
        .collect()
}

#[inline]
fn is_valid_v2_sidecar(meta: &VirtualBlockMeta) -> bool {
    meta.virtual_column_size > 0
        && !TableMetaLocationGenerator::is_legacy_virtual_block_location(&meta.virtual_location.0)
}

#[inline]
fn has_persisted_virtual_metadata(bm: &BlockMeta, overwrite: bool) -> bool {
    match bm.virtual_state() {
        BlockVirtualState::Uninspected => false,
        BlockVirtualState::EmptyPaths => !overwrite,
        BlockVirtualState::PathStatsOnly(_) => true,
        BlockVirtualState::Sidecar {
            meta,
            path_statistics,
        } => is_valid_v2_sidecar(meta) || path_statistics.is_some_and(|s| !s.is_empty()),
    }
}

#[inline]
fn needs_legacy_segment_sampling(block_metas: &[Arc<BlockMeta>], overwrite: bool) -> bool {
    let blocks_with_meta = block_metas
        .iter()
        .filter(|bm| has_persisted_virtual_metadata(bm, overwrite))
        .count();
    blocks_with_meta < block_metas.len().min(LEGACY_LAYOUT_SAMPLE_BLOCKS)
}

/// The error a planner stopped by the abort notify returns: the cause the query
/// was killed with (e.g. `QueryKilled`), or a generic abort when none is recorded.
fn abort_error<C>(checked: std::result::Result<(), ErrorCode<C>>) -> ErrorCode {
    match checked {
        Err(cause) => cause.with_context("failed to plan virtual column refresh"),
        Ok(()) => ErrorCode::aborting(),
    }
}

#[inline]
pub(crate) fn exceeds_segment_limit(
    user_limit: usize,
    already_selected: usize,
    segment_blocks: usize,
) -> bool {
    user_limit < usize::MAX
        && already_selected > 0
        && already_selected.saturating_add(segment_blocks) > user_limit
}

#[inline]
pub(crate) fn needs_sidecar_refresh(block_meta: &BlockMeta, overwrite: bool) -> bool {
    match block_meta.virtual_state() {
        BlockVirtualState::Uninspected | BlockVirtualState::PathStatsOnly(_) => true,
        BlockVirtualState::EmptyPaths => overwrite,
        BlockVirtualState::Sidecar { meta, .. } => overwrite || !is_valid_v2_sidecar(meta),
    }
}

#[inline]
pub(crate) fn empty_virtual_paths_mutation(
    index: BlockMetaIndex,
    block_meta: Arc<BlockMeta>,
) -> Option<MutationLogEntry> {
    (!block_meta.has_authoritative_empty_virtual_paths()).then(|| MutationLogEntry::ReplacedBlock {
        index,
        block_meta: Arc::new(ExtendedBlockMeta {
            block_meta: Arc::unwrap_or_clone(block_meta),
            draft_virtual_block_meta: Some(DraftVirtualBlockMeta::empty_paths()),
            column_hlls: None,
            column_top_n: None,
        }),
    })
}

/// Sample reads one segment keeps in flight. `window` segments share a budget of
/// `2 * max_threads` reads; a segment planned alone gets `max_threads`, which
/// matters when a pathless segment is scanned block by block.
#[inline]
fn sample_workers_per_segment(max_threads: usize, window: usize) -> usize {
    let max_threads = max_threads.max(1);
    (max_threads * 2 / window.max(1)).clamp(1, max_threads)
}

/// Decoded sample blocks kept so the local workers do not read them from S3 again.
/// All segment planning tasks share one byte budget.
struct PresampleCache {
    blocks: HashMap<String, DataBlock>,
    bytes: usize,
    max_bytes: usize,
}

impl PresampleCache {
    fn new(max_bytes: usize) -> Self {
        Self {
            blocks: HashMap::new(),
            bytes: 0,
            max_bytes,
        }
    }

    /// Keeps `block` if it fits in the remaining budget; otherwise drops it.
    fn try_admit(&mut self, location: String, block: DataBlock) -> bool {
        let mem = block.memory_size();
        if self.bytes.saturating_add(mem) > self.max_bytes {
            return false;
        }
        self.bytes += mem;
        self.blocks.insert(location, block);
        true
    }
}

/// Bytes of samples held at once across all planning tasks: a sample's
/// compressed read and its decoded block are charged from before the read is
/// issued until the block is dropped or cached. A sample larger than the budget
/// takes all of it and proceeds alone.
struct SampleBudget {
    permits: Semaphore,
    max_mib: usize,
}

impl SampleBudget {
    fn new(max_bytes: usize) -> Self {
        let max_mib = max_bytes.div_ceil(1 << 20).clamp(1, Semaphore::MAX_PERMITS);
        Self {
            permits: Semaphore::new(max_mib),
            max_mib,
        }
    }

    /// At most `MAX_SAMPLE_BYTES`, and a quarter of the query's memory limit.
    fn for_query(max_query_memory_usage: u64) -> Self {
        let limit = match max_query_memory_usage as usize {
            0 => MAX_SAMPLE_BYTES,
            limit => MAX_SAMPLE_BYTES.min(limit / 4),
        };
        Self::new(limit)
    }

    async fn acquire(&self, bytes: usize) -> Result<SemaphorePermit<'_>> {
        let mib = bytes.div_ceil(1 << 20).clamp(1, self.max_mib);
        self.permits
            .acquire_many(mib as u32)
            .await
            .map_err(|e| ErrorCode::Internal(format!("virtual column sample budget closed: {e}")))
    }
}

/// Bytes a sample of `bm` holds: the compressed chunks of its VARIANT sources,
/// plus their decoded size from column statistics (the whole block's when
/// missing). A source the block predates stays a `BlockEntry::Const` scalar
/// without expanding per row, so it costs `default_scalar_bytes` once.
fn estimated_sample_bytes(
    bm: &BlockMeta,
    source_column_ids: &[ColumnId],
    default_scalar_bytes: &[usize],
) -> usize {
    let compressed: u64 = source_column_ids
        .iter()
        .filter_map(|id| bm.column_meta(id))
        .map(|meta| meta.offset_length().1)
        .sum();
    let decoded: u64 = source_column_ids
        .iter()
        .filter_map(|id| bm.col_stats.get(id))
        .map(|stats| stats.in_memory_size)
        .sum();
    let decoded = if decoded > 0 { decoded } else { bm.block_size };
    let defaults: u64 = source_column_ids
        .iter()
        .zip(default_scalar_bytes)
        .filter(|(id, _)| bm.column_meta(id).is_none())
        .map(|(_, bytes)| *bytes as u64)
        .sum();
    (compressed + decoded + defaults) as usize
}

/// Spawned tasks joined in submission order. Tasks still pending when this is
/// dropped are aborted.
struct OrderedTasks<T> {
    pending: VecDeque<JoinHandle<Result<T>>>,
}

impl<T> Default for OrderedTasks<T> {
    fn default() -> Self {
        Self {
            pending: VecDeque::new(),
        }
    }
}

impl<T> OrderedTasks<T> {
    fn len(&self) -> usize {
        self.pending.len()
    }

    fn push(&mut self, task: JoinHandle<Result<T>>) {
        self.pending.push_back(task);
    }

    /// Waits for the oldest task. The handle stays queued until it completes, so
    /// dropping this future midway still aborts the task.
    async fn next(&mut self) -> Option<Result<T>> {
        let joined = self.pending.front_mut()?.await;
        self.pending.pop_front();
        Some(joined.map_err(ErrorCode::from).and_then(|res| res))
    }

    /// Like `next`, but fails as soon as `abort` is notified. A killed query is
    /// only notified, so nothing else would stop waiting on a slow segment.
    async fn next_unless_aborted(
        &mut self,
        abort: &WatchNotify,
        aborted: impl FnOnce() -> ErrorCode,
    ) -> Result<Option<T>> {
        if abort.has_notified() {
            return Err(aborted());
        }
        let notified = pin!(abort.notified());
        match futures::future::select(notified, pin!(self.next())).await {
            Either::Left(((), _)) => Err(aborted()),
            Either::Right((next, _)) => next.transpose(),
        }
    }
}

impl<T> Drop for OrderedTasks<T> {
    fn drop(&mut self) {
        for task in &self.pending {
            task.abort();
        }
    }
}

/// Turns a panic in `fut` into an error, on the thread that panicked, so a memory
/// limit panic stays `MemoryExceedsLimit` as it is when planning runs on the query
/// task itself.
async fn catch_unwind<T>(fut: impl Future<Output = Result<T>>, context: &'static str) -> Result<T> {
    match CatchUnwindFuture::create(fut).await {
        Ok(res) => res,
        Err(cause) => Err(cause.with_context(context)),
    }
}

fn empty_tracking_payload() -> TrackingPayload {
    TrackingPayload {
        query_id: None,
        warehouse_id: None,
        io_stats: None,
        profile: None,
        mem_stat: None,
        metrics: None,
        capture_log_settings: None,
        time_series_profile: None,
        local_time_series_profile: None,
        workload_group_resource: None,
        processor_interrupt: None,
        perf_enabled: false,
        perf_query_token: 0,
        process_rows: AtomicUsize::new(0),
    }
}

/// Builds a planning runtime under an empty tracking scope so its watchdog
/// thread (spawned via `Thread::named_spawn`) cannot retain the first caller's
/// `TrackingPayload` (e.g. `Arc<WorkloadGroupResource>`) for the lifetime of
/// the process.
fn create_planning_runtime(workers: usize, name: &str) -> Result<Runtime> {
    let _untracked = ThreadTracker::tracking(empty_tracking_payload());
    ThreadTracker::flush_worker_memory();
    Runtime::with_worker_threads(workers, Some(name.to_owned()))
}

/// The runtime planning tasks of all refreshes share. Sampling is CPU bound, so it
/// runs off the query task; a shared pool keeps concurrent refreshes from each
/// starting threads, and each refresh still keeps at most its window of tasks in
/// flight.
fn planning_runtime() -> Result<&'static Runtime> {
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    if let Some(runtime) = RUNTIME.get() {
        return Ok(runtime);
    }
    static INIT: Mutex<()> = Mutex::new(());
    let _init = INIT.lock();
    if let Some(runtime) = RUNTIME.get() {
        return Ok(runtime);
    }
    let workers = std::thread::available_parallelism().map_or(1, |n| n.get());
    let runtime = create_planning_runtime(workers, "refresh-virtual-column-plan")?;
    Ok(RUNTIME.get_or_init(|| runtime))
}

/// State shared by the segment layout sampling tasks.
pub(crate) struct SegmentPlanner {
    operator: Operator,
    file_owner: Arc<TableFileOwner>,
    source_schema: TableSchemaRef,
    layout_policy: VirtualColumnLayoutPolicy,
    /// Created when a segment is first sampled: it binds every column's default,
    /// which a refresh that samples nothing must not depend on.
    reader: Mutex<Option<Arc<BlockReader>>>,
    ctx: Arc<dyn TableContext>,
    reader_schema: TableSchemaRef,
    field_indices: Vec<usize>,
    read_settings: ReadSettings,
    storage_format: FuseStorageFormat,
    /// Column ids of the VARIANT sources, to estimate a sample's bytes.
    source_column_ids: Vec<ColumnId>,
    overwrite: bool,
    sample_budget: SampleBudget,
    presample: Mutex<PresampleCache>,
}

pub(crate) type VcLayoutJob = (
    usize,
    Option<VirtualSegmentSchema>,
    Arc<Vec<Arc<BlockMeta>>>,
    Option<Vec<Arc<BlockMeta>>>,
    bool,
);

pub(crate) type VcLayoutResult = (Option<VirtualColumnLayout>, HashMap<String, ProgressValues>);

impl SegmentPlanner {
    pub(crate) fn try_create(
        ctx: Arc<dyn TableContext>,
        fuse_table: &FuseTable,
        source_schema: TableSchemaRef,
        field_indices: Vec<usize>,
        overwrite: bool,
    ) -> Result<Arc<Self>> {
        let source_column_ids = source_schema.fields().iter().map(|f| f.column_id).collect();
        Ok(Arc::new(Self {
            operator: fuse_table.get_operator(),
            file_owner: fuse_table.file_owner(),
            source_schema,
            layout_policy: fuse_table.virtual_column_layout_policy(),
            reader: Mutex::new(None),
            read_settings: ReadSettings::from_ctx(&ctx)?,
            sample_budget: SampleBudget::for_query(
                ctx.get_settings().get_max_query_memory_usage()?,
            ),
            ctx,
            reader_schema: fuse_table.schema_with_stream(),
            field_indices,
            storage_format: fuse_table.get_write_settings().storage_format,
            source_column_ids,
            overwrite,
            presample: Mutex::new(PresampleCache::new(MAX_PRESAMPLED_BYTES)),
        }))
    }

    pub(crate) fn take_presampled(&self) -> HashMap<String, DataBlock> {
        std::mem::take(&mut self.presample.lock().blocks)
    }

    pub(crate) async fn plan_one(
        self: &Arc<Self>,
        job: VcLayoutJob,
        max_threads: usize,
    ) -> Result<VcLayoutResult> {
        let seg_idx = job.0;
        let mut results = self.plan_batch(vec![job], max_threads).await?;
        Ok(results.remove(&seg_idx).unwrap_or_default())
    }

    pub(crate) async fn plan_batch(
        self: &Arc<Self>,
        jobs: Vec<VcLayoutJob>,
        max_threads: usize,
    ) -> Result<HashMap<usize, VcLayoutResult>> {
        if jobs.is_empty() {
            return Ok(HashMap::new());
        }
        let aborted = || abort_error(self.ctx.check_aborting());
        let abort_notify = self.ctx.get_abort_notify();
        if self.ctx.check_aborting().is_err() || abort_notify.has_notified() {
            return Err(aborted());
        }
        let runtime = planning_runtime()?;
        let seg_conc = jobs.len().min(max_threads.max(1)).max(1);
        let workers = sample_workers_per_segment(max_threads, seg_conc);
        let (mut tasks, mut pending, mut out) =
            (OrderedTasks::default(), jobs.into_iter(), HashMap::new());
        loop {
            while tasks.len() < seg_conc
                && let Some((seg_idx, vschema, all_bms, pool, ov)) = pending.next()
            {
                let p = self.clone();
                let fut = async move {
                    let r = p
                        .build_layout(
                            seg_idx,
                            vschema.as_ref(),
                            &all_bms,
                            pool.as_deref(),
                            workers,
                            ov,
                        )
                        .await?;
                    Ok((seg_idx, r))
                };
                tasks
                    .push(runtime.spawn(catch_unwind(fut, "unified refresh vc planning panicked")));
            }
            let Some((seg_idx, res)) = tasks.next_unless_aborted(&abort_notify, aborted).await?
            else {
                break;
            };
            out.insert(seg_idx, res);
        }
        Ok(out)
    }

    fn block_reader(&self) -> Result<Arc<BlockReader>> {
        let mut reader = self.reader.lock();
        if let Some(reader) = reader.as_ref() {
            return Ok(reader.clone());
        }
        let created = BlockReader::create(
            self.ctx.clone(),
            self.file_owner.clone(),
            self.operator.clone(),
            self.reader_schema.clone(),
            Projection::Columns(self.field_indices.clone()),
            CachePolicy::READ_ONLY,
        )?;
        Ok(reader.insert(created).clone())
    }

    async fn build_layout(
        &self,
        segment_idx: usize,
        virtual_segment_schema: Option<&VirtualSegmentSchema>,
        block_metas: &[Arc<BlockMeta>],
        sample_pool_override: Option<&[Arc<BlockMeta>]>,
        sample_workers: usize,
        force_overwrite: bool,
    ) -> Result<VcLayoutResult> {
        let overwrite = self.overwrite || force_overwrite;
        let mut planner = VirtualColumnLayoutPlanner::create(self.layout_policy);
        planner.add_blocks(
            virtual_segment_schema,
            block_metas.iter().map(AsRef::as_ref),
        );

        let sample_pool = sample_pool_override.unwrap_or(block_metas);
        let untracked_blocks: Vec<Arc<BlockMeta>> = sample_pool
            .iter()
            .filter(|bm| !has_persisted_virtual_metadata(bm, overwrite))
            .cloned()
            .collect();
        let sampled_empty = if (!planner.has_observed_paths()
            || needs_legacy_segment_sampling(block_metas, overwrite))
            && !untracked_blocks.is_empty()
        {
            sample_legacy_segment_layout(
                segment_idx,
                &untracked_blocks,
                self.block_reader()?,
                self.read_settings,
                self.storage_format,
                &self.source_schema,
                self.layout_policy,
                sample_workers,
                &mut planner,
                &self.presample,
                &self.sample_budget,
                &self.source_column_ids,
            )
            .await?
        } else {
            HashMap::new()
        };
        Ok((planner.build(), sampled_empty))
    }
}

#[allow(clippy::too_many_arguments)]
fn admit_sampled_block(
    location: String,
    block: DataBlock,
    source_schema: &TableSchemaRef,
    layout_policy: VirtualColumnLayoutPolicy,
    planner: &mut VirtualColumnLayoutPlanner,
    sampled_rows: &mut u64,
    presample: &Mutex<PresampleCache>,
) -> Result<Option<ProgressValues>> {
    let mut path_builder =
        JsonPathStatisticsBuilder::try_create(source_schema.clone(), layout_policy)?;
    path_builder.add_block(&block)?;
    let rows = block.num_rows() as u64;
    *sampled_rows += rows;
    let stats = path_builder.finalize();
    let has_paths = !stats.is_empty();
    planner.add_draft_statistics(&stats, rows);
    if has_paths {
        presample.lock().try_admit(location, block);
        Ok(None)
    } else {
        Ok(Some(ProgressValues {
            rows: block.num_rows(),
            bytes: block.memory_size(),
        }))
    }
}

/// Streams concurrent compressed reads (`workers` in flight), then decodes and
/// admits at most ONE `DataBlock` at a time in deterministic sample order so
/// buffered futures never retain decoded blocks beyond the presample budget.
#[allow(clippy::too_many_arguments)]
async fn consume_compressed_samples<T, R, Fut>(
    targets: Vec<T>,
    workers: usize,
    stop_on_first_path: bool,
    mut fetch_compressed: impl FnMut(T) -> Fut,
    mut decode_one: impl FnMut(R) -> Result<(String, DataBlock)>,
    source_schema: &TableSchemaRef,
    layout_policy: VirtualColumnLayoutPolicy,
    planner: &mut VirtualColumnLayoutPlanner,
    sampled_rows: &mut u64,
    presample: &Mutex<PresampleCache>,
    sampled_empty: &mut HashMap<String, ProgressValues>,
    sample_budget: &SampleBudget,
    sample_bytes: impl Fn(&T) -> usize,
) -> Result<usize>
where
    Fut: std::future::Future<Output = Result<R>>,
{
    let concurrency = workers.min(targets.len()).max(1);
    let reserve_and_fetch = |target: T| {
        let bytes = sample_bytes(&target);
        let fetch = fetch_compressed(target);
        async move {
            let permit = sample_budget.acquire(bytes).await?;
            Result::<_>::Ok((permit, fetch.await?))
        }
    };
    let mut stream = futures_util::stream::iter(targets.into_iter().map(reserve_and_fetch))
        .buffered(concurrency);
    let mut inspected = 0usize;

    while let Some(fetched) = stream.next().await {
        let (_permit, raw) = fetched?;
        let (loc, block) = decode_one(raw)?;
        inspected += 1;
        match admit_sampled_block(
            loc.clone(),
            block,
            source_schema,
            layout_policy,
            planner,
            sampled_rows,
            presample,
        )? {
            Some(progress) => {
                sampled_empty.insert(loc, progress);
            }
            None if stop_on_first_path => break,
            None => {}
        }
    }
    Ok(inspected)
}

#[allow(clippy::too_many_arguments)]
#[async_backtrace::framed]
async fn sample_legacy_segment_layout(
    segment_idx: usize,
    untracked_blocks: &[Arc<BlockMeta>],
    reader: Arc<BlockReader>,
    read_settings: ReadSettings,
    storage_format: FuseStorageFormat,
    source_schema: &TableSchemaRef,
    layout_policy: VirtualColumnLayoutPolicy,
    workers: usize,
    planner: &mut VirtualColumnLayoutPlanner,
    presample: &Mutex<PresampleCache>,
    sample_budget: &SampleBudget,
    source_column_ids: &[ColumnId],
) -> Result<HashMap<String, ProgressValues>> {
    let default_scalar_bytes: Vec<usize> = reader
        .default_vals
        .iter()
        .map(|v| v.as_ref().memory_size())
        .collect();
    let sample_bytes =
        |bm: &Arc<BlockMeta>| estimated_sample_bytes(bm, source_column_ids, &default_scalar_bytes);
    let fetch_one = |bm: Arc<BlockMeta>| {
        let reader = reader.clone();
        async move {
            let read_res = reader
                .read_files_by_merge_io(&read_settings, &bm.data_files(), &None)
                .await?;
            Result::<_>::Ok((bm, read_res))
        }
    };
    let decode_one = |(bm, read_res): (Arc<BlockMeta>, crate::BlockReadResult)| {
        let block = reader.deserialize_files(
            bm.row_count as usize,
            &bm.data_files(),
            read_res.columns_chunks()?,
            &storage_format,
        )?;
        Ok((bm.location.0.clone(), block))
    };

    let sample_indices =
        equidistant_sample_indices(untracked_blocks.len(), LEGACY_LAYOUT_SAMPLE_BLOCKS);
    let sample_targets: Vec<Arc<BlockMeta>> = sample_indices
        .iter()
        .map(|&idx| untracked_blocks[idx].clone())
        .collect();
    let mut sampled_rows = 0u64;
    let mut sampled_empty = HashMap::new();

    let mut inspected = consume_compressed_samples(
        sample_targets,
        workers,
        false,
        fetch_one,
        decode_one,
        source_schema,
        layout_policy,
        planner,
        &mut sampled_rows,
        presample,
        &mut sampled_empty,
        sample_budget,
        sample_bytes,
    )
    .await?;

    // If the equidistant sample observed zero paths across a >8-block segment,
    // inspect the remaining untracked blocks before concluding the segment is
    // pathless, stopping immediately at the first discovered path.
    if !planner.has_observed_paths() && sample_indices.len() < untracked_blocks.len() {
        let mut next_sample = 0usize;
        let mut remaining_targets =
            Vec::with_capacity(untracked_blocks.len() - sample_indices.len());
        for (idx, bm) in untracked_blocks.iter().enumerate() {
            if next_sample < sample_indices.len() && sample_indices[next_sample] == idx {
                next_sample += 1;
            } else {
                remaining_targets.push(bm.clone());
            }
        }
        inspected += consume_compressed_samples(
            remaining_targets,
            workers,
            true,
            fetch_one,
            decode_one,
            source_schema,
            layout_policy,
            planner,
            &mut sampled_rows,
            presample,
            &mut sampled_empty,
            sample_budget,
            sample_bytes,
        )
        .await?;
    }

    debug!(
        "Virtual column refresh sampled {} blocks ({} rows) for segment {}",
        inspected, sampled_rows, segment_idx
    );
    Ok(sampled_empty)
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use databend_common_expression::ComputedExpr;
    use databend_common_expression::TableField;
    use databend_storages_common_table_meta::meta::Compression;
    use databend_storages_common_table_meta::meta::VirtualBlockMeta;

    use super::*;

    fn test_block_meta(virtual_block_meta: Option<VirtualBlockMeta>) -> BlockMeta {
        BlockMeta::new(
            10,
            1,
            1,
            HashMap::new(),
            HashMap::new(),
            None,
            ("1/b/block.parquet".to_string(), 0),
            None,
            0,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            virtual_block_meta,
            Compression::Lz4,
            None,
        )
    }

    #[test]
    fn test_virtual_column_source_fields_filters_only_physical_variants() {
        let virtual_variant = TableField::new("v_virt", TableDataType::Variant)
            .with_computed_expr(Some(ComputedExpr::Virtual("v1['a']".to_string())));
        let schema = Arc::new(TableSchema::new(vec![
            TableField::new("id", TableDataType::String),
            TableField::new("v1", TableDataType::Variant),
            TableField::new(
                "v2",
                TableDataType::Nullable(Box::new(TableDataType::Variant)),
            ),
            virtual_variant,
        ]));

        let (src_schema, indices) = virtual_column_source_fields(&schema);
        assert_eq!(indices, vec![1, 2]);
        let names: Vec<_> = src_schema
            .fields()
            .iter()
            .map(|f| f.name.as_str())
            .collect();
        assert_eq!(names, vec!["v1", "v2"]);
    }

    #[test]
    fn test_needs_sidecar_refresh_and_limits() {
        use databend_storages_common_table_meta::meta::VirtualColumnPathStatistics;

        let missing = test_block_meta(None);
        assert!(needs_sidecar_refresh(&missing, false));

        let empty_v2 = test_block_meta(Some(VirtualBlockMeta {
            virtual_column_metas: HashMap::new(),
            virtual_column_size: 0,
            virtual_location: ("1/_vb_v2/block.parquet".to_string(), 0),
            virtual_columns_complete: true,
        }));
        assert!(needs_sidecar_refresh(&empty_v2, false));

        let legacy_v1 = test_block_meta(Some(VirtualBlockMeta {
            virtual_column_metas: HashMap::new(),
            virtual_column_size: 128,
            virtual_location: ("1/_vb/block.parquet".to_string(), 0),
            virtual_columns_complete: true,
        }));
        assert!(needs_sidecar_refresh(&legacy_v1, false));

        let fresh_v2 = test_block_meta(Some(VirtualBlockMeta {
            virtual_column_metas: HashMap::new(),
            virtual_column_size: 128,
            virtual_location: ("1/_vb_v2/block.parquet".to_string(), 0),
            virtual_columns_complete: true,
        }));
        assert!(!needs_sidecar_refresh(&fresh_v2, false));
        assert!(needs_sidecar_refresh(&fresh_v2, true));

        let mut authoritative_empty = test_block_meta(None);
        authoritative_empty.virtual_path_statistics = Some(HashMap::new());
        assert!(!needs_sidecar_refresh(&authoritative_empty, false));
        assert!(needs_sidecar_refresh(&authoritative_empty, true));

        assert!(equidistant_sample_indices(0, 8).is_empty());
        assert_eq!(equidistant_sample_indices(1, 8), vec![0]);
        assert_eq!(equidistant_sample_indices(8, 8), vec![
            0, 1, 2, 3, 4, 5, 6, 7
        ]);
        for total in [9usize, 78, 838] {
            let idx = equidistant_sample_indices(total, 8);
            assert_eq!(idx.len(), 8);
            assert_eq!(idx[0], 0);
            assert!(*idx.last().unwrap() < total);
            assert!(idx.windows(2).all(|w| w[0] < w[1]));
        }

        assert!(!exceeds_segment_limit(usize::MAX, 100, 50));
        assert!(!exceeds_segment_limit(5, 0, 12));
        assert!(!exceeds_segment_limit(5, 3, 2));
        assert!(exceeds_segment_limit(5, 3, 3));

        let bare = Arc::new(test_block_meta(None));
        let empty_stats = Arc::new(authoritative_empty);
        let with_v2 = Arc::new(fresh_v2);
        let mut with_stats_bm = test_block_meta(None);
        with_stats_bm.virtual_path_statistics =
            Some(HashMap::from([(0, VirtualColumnPathStatistics {
                path_statistics_complete: true,
                path_counts: vec![(0, 5)],
            })]));
        let with_stats = Arc::new(with_stats_bm);

        assert!(!needs_legacy_segment_sampling(&[], false));
        assert!(needs_legacy_segment_sampling(
            &[bare.clone(), empty_stats.clone()],
            false
        ));
        assert!(!needs_legacy_segment_sampling(
            &[empty_stats.clone()],
            false
        ));
        assert!(needs_legacy_segment_sampling(&[empty_stats], true));
        let mut ten_blocks: Vec<Arc<BlockMeta>> = (0..7).map(|_| with_stats.clone()).collect();
        ten_blocks.extend((0..3).map(|_| bare.clone()));
        assert!(needs_legacy_segment_sampling(&ten_blocks, false));
        ten_blocks[7] = with_v2;
        assert!(!needs_legacy_segment_sampling(&ten_blocks, false));
    }

    #[test]
    fn test_sample_workers_per_segment_and_abort_error() {
        assert_eq!(sample_workers_per_segment(16, 1), 16);
        assert_eq!(sample_workers_per_segment(16, 16), 2);
        assert_eq!(sample_workers_per_segment(16, 4), 8);
        assert_eq!(sample_workers_per_segment(3, 3), 2);
        assert_eq!(sample_workers_per_segment(1, 64), 1);
        assert_eq!(sample_workers_per_segment(0, 0), 1);
        for (max_threads, window) in [(16, 15), (16, 9), (32, 7), (5, 3)] {
            let per_segment = sample_workers_per_segment(max_threads, window);
            assert!(per_segment * window <= 2 * max_threads);
        }

        let killed: std::result::Result<(), ErrorCode> =
            Err(ErrorCode::QueryKilled("killed by KILL QUERY"));
        assert_eq!(abort_error(killed).code(), ErrorCode::QUERY_KILLED);
        assert_eq!(abort_error::<()>(Ok(())).code(), ErrorCode::ABORTED_QUERY);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_streaming_cap_mixed_segment_and_deterministic_order() -> Result<()> {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;

        use databend_common_expression::FromData;
        use databend_common_expression::types::VariantType;
        use databend_storages_common_table_meta::meta::VirtualColumnPathStatistics;
        use databend_storages_common_table_meta::meta::VirtualSegmentColumnPath;
        use databend_storages_common_table_meta::meta::VirtualSegmentPath;
        use databend_storages_common_table_meta::meta::VirtualSegmentSchema;

        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "v",
            TableDataType::Variant,
        )]));
        let col_id = schema.fields[0].column_id;
        let policy = VirtualColumnLayoutPolicy {
            max_direct_columns: 1,
            max_path_statistics: 16,
        };
        let mut streaming_planner = VirtualColumnLayoutPlanner::create(policy);
        let big_val = format!(r#"{{"a":"{}"}}"#, "z".repeat(64 * 1024))
            .parse::<jsonb::OwnedJsonb>()
            .unwrap()
            .to_vec();
        let single_block =
            DataBlock::new_from_columns(vec![VariantType::from_data(vec![big_val.clone()])]);
        let one_mem = single_block.memory_size();
        let cap = one_mem * 2 + 16;

        #[derive(Debug)]
        struct DecodedBlockDropGuard {
            live: Arc<AtomicUsize>,
            bytes: usize,
        }
        impl Drop for DecodedBlockDropGuard {
            fn drop(&mut self) {
                self.live.fetch_sub(self.bytes, Ordering::SeqCst);
            }
        }
        databend_common_expression::local_block_meta_serde!(DecodedBlockDropGuard);
        #[typetag::serde(name = "test_decoded_block_drop_guard")]
        impl databend_common_expression::BlockMetaInfo for DecodedBlockDropGuard {}

        let live_decoded_bytes = Arc::new(AtomicUsize::new(0));
        let peak_decoded_bytes = Arc::new(AtomicUsize::new(0));
        let trailing_finished = Arc::new(AtomicUsize::new(0));
        let all_trailing_done = Arc::new(tokio::sync::Notify::new());

        let presample = Mutex::new(PresampleCache::new(cap));
        let mut sampled_rows = 0u64;

        let inspected = consume_compressed_samples(
            (0..8usize).collect(),
            8,
            false,
            |i| {
                let done_counter = trailing_finished.clone();
                let notify = all_trailing_done.clone();
                let payload = big_val.clone();
                async move {
                    if i == 0 {
                        while done_counter.load(Ordering::SeqCst) < 7 {
                            notify.notified().await;
                        }
                    } else if done_counter.fetch_add(1, Ordering::SeqCst) + 1 == 7 {
                        notify.notify_one();
                    }
                    Ok((format!("1/b/s{i}.parquet"), payload))
                }
            },
            |(loc, payload)| {
                let base_blk =
                    DataBlock::new_from_columns(vec![VariantType::from_data(vec![payload])]);
                let mem = base_blk.memory_size();
                let rows = base_blk.num_rows();
                let now = live_decoded_bytes.fetch_add(mem, Ordering::SeqCst) + mem;
                peak_decoded_bytes.fetch_max(now, Ordering::SeqCst);
                let tracked_blk = DataBlock::new_with_meta(
                    base_blk.take_columns(),
                    rows,
                    Some(Box::new(DecodedBlockDropGuard {
                        live: live_decoded_bytes.clone(),
                        bytes: mem,
                    })),
                );
                Ok((loc, tracked_blk))
            },
            &schema,
            policy,
            &mut streaming_planner,
            &mut sampled_rows,
            &presample,
            &mut HashMap::new(),
            &SampleBudget::new(MAX_SAMPLE_BYTES),
            |_| 0,
        )
        .await?;
        assert_eq!(inspected, 8);
        assert_eq!(trailing_finished.load(Ordering::SeqCst), 7);
        assert_eq!(sampled_rows, 8);
        assert_eq!(presample.lock().blocks.len(), 2);
        assert_eq!(live_decoded_bytes.load(Ordering::SeqCst), 2 * one_mem);
        assert!(peak_decoded_bytes.load(Ordering::SeqCst) <= cap + one_mem);
        drop(presample);
        assert_eq!(live_decoded_bytes.load(Ordering::SeqCst), 0);

        // Mixed segment samples only untracked blocks so persisted counts are never double-counted.
        let vschema = VirtualSegmentSchema {
            column_paths: vec![VirtualSegmentColumnPath {
                source_column_id: col_id,
                paths: vec![
                    VirtualSegmentPath {
                        path: "a".to_string(),
                        column_id: 100,
                    },
                    VirtualSegmentPath {
                        path: "b".to_string(),
                        column_id: 101,
                    },
                ],
            }],
        };
        let mut persisted_bm = test_block_meta(None);
        persisted_bm.row_count = 10;
        persisted_bm.location = ("1/b/persisted.parquet".to_string(), 0);
        persisted_bm.virtual_path_statistics =
            Some(HashMap::from([(col_id, VirtualColumnPathStatistics {
                path_statistics_complete: true,
                path_counts: vec![(100, 6), (101, 10)],
            })]));
        let mut untracked_bm = test_block_meta(None);
        untracked_bm.row_count = 10;
        untracked_bm.location = ("1/b/untracked.parquet".to_string(), 0);

        let mixed_blocks = vec![Arc::new(persisted_bm), Arc::new(untracked_bm)];
        assert!(needs_legacy_segment_sampling(&mixed_blocks, false));
        let mut planner = VirtualColumnLayoutPlanner::create(policy);
        planner.add_blocks(Some(&vschema), mixed_blocks.iter().map(AsRef::as_ref));
        let mut sample_pb = JsonPathStatisticsBuilder::try_create(schema.clone(), policy)?;
        let jb = |s: &str| s.parse::<jsonb::OwnedJsonb>().unwrap().to_vec();
        let mut b1_rows: Vec<Vec<u8>> = (0..5).map(|_| jb(r#"{"a":1}"#)).collect();
        b1_rows.extend((0..5).map(|_| jb("{}")));
        sample_pb.add_block(&DataBlock::new_from_columns(vec![VariantType::from_data(
            b1_rows,
        )]))?;
        planner.add_draft_statistics(&sample_pb.finalize(), 10);
        let layout = planner.build().unwrap();
        assert_eq!(layout.direct_paths.len(), 1);
        assert_eq!(layout.direct_paths[0].path, "a");

        // Opposite async completion order produces identical direct paths under a 1-path cap.
        let one_cap_policy = VirtualColumnLayoutPolicy {
            max_direct_columns: 1,
            max_path_statistics: 1,
        };
        let mut layouts_by_order = Vec::new();
        for delay_first in [false, true] {
            let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
            let (mut gate_tx, mut gate_rx) = (Some(gate_tx), Some(gate_rx));
            let s0 = DataBlock::new_from_columns(vec![VariantType::from_data(vec![jb(
                r#"{"alpha":1}"#,
            )])]);
            let s1 = DataBlock::new_from_columns(vec![VariantType::from_data(vec![
                jb(r#"{"beta":1}"#),
                jb(r#"{"beta":2}"#),
            ])]);
            let items = vec![
                ("1/b/0.parquet".to_string(), s0),
                ("1/b/1.parquet".to_string(), s1),
            ];
            let mut ordered_stream = futures_util::stream::iter(items.into_iter().enumerate().map(
                |(idx, (loc, blk))| {
                    let wait = ((idx == 0) == delay_first)
                        .then(|| gate_rx.take())
                        .flatten();
                    let notify = ((idx == 0) != delay_first)
                        .then(|| gate_tx.take())
                        .flatten();
                    async move {
                        if let Some(rx) = wait {
                            let _ = rx.await;
                        }
                        if let Some(tx) = notify {
                            let _ = tx.send(());
                        }
                        (loc, blk)
                    }
                },
            ))
            .buffered(2);

            let mut p = VirtualColumnLayoutPlanner::create(one_cap_policy);
            let mut rows = 0u64;
            let cache = Mutex::new(PresampleCache::new(MAX_PRESAMPLED_BYTES));
            while let Some((loc, blk)) = ordered_stream.next().await {
                admit_sampled_block(loc, blk, &schema, one_cap_policy, &mut p, &mut rows, &cache)?;
            }
            layouts_by_order.push(p.build().unwrap());
        }
        assert_eq!(layouts_by_order[0], layouts_by_order[1]);
        assert_eq!(layouts_by_order[0].direct_paths[0].path, "beta");

        Ok(())
    }

    #[test]
    fn test_estimated_sample_bytes_counts_reads_decodes_and_absent_defaults() {
        use databend_storages_common_table_meta::meta::ColumnMeta;
        use databend_storages_common_table_meta::meta::ColumnMetaV0;
        use databend_storages_common_table_meta::meta::ColumnStatistics;

        let mut bm = test_block_meta(None);
        bm.block_size = 1000;
        bm.row_count = 10;
        assert_eq!(estimated_sample_bytes(&bm, &[3], &[4096]), 1000 + 4096);
        let stats = |in_memory_size| {
            ColumnStatistics::new(
                databend_common_expression::Scalar::Null,
                databend_common_expression::Scalar::Null,
                0,
                in_memory_size,
                None,
            )
        };
        bm.col_stats.insert(3, stats(400));
        bm.col_stats.insert(4, stats(50));
        bm.col_stats.insert(5, stats(9999));
        bm.col_metas
            .insert(3, ColumnMeta::Parquet(ColumnMetaV0::new(0, 120, 10)));
        bm.col_metas
            .insert(4, ColumnMeta::Parquet(ColumnMetaV0::new(120, 30, 10)));
        assert_eq!(estimated_sample_bytes(&bm, &[3], &[4096]), 120 + 400);
        assert_eq!(
            estimated_sample_bytes(&bm, &[3, 4], &[4096, 4096]),
            150 + 450
        );
        assert_eq!(
            estimated_sample_bytes(&bm, &[3, 6], &[4096, 2048]),
            120 + 400 + 2048
        );
    }

    async fn admit_gated(budget: Arc<SampleBudget>, sizes: Vec<usize>, expected: usize) {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;
        use std::time::Duration;

        let admitted = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let mut handles = Vec::new();
        for size in sizes.iter().copied() {
            let (budget, admitted, gate) = (budget.clone(), admitted.clone(), gate.clone());
            handles.push(databend_common_base::runtime::spawn(async move {
                let _permit = budget.acquire(size).await.unwrap();
                admitted.fetch_add(1, Ordering::SeqCst);
                let _ = gate.acquire().await.unwrap();
            }));
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            while admitted.load(Ordering::SeqCst) < expected {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("budget admitted too few samples");
        if expected < sizes.len() {
            let next = sizes[expected].div_ceil(1 << 20).clamp(1, budget.max_mib);
            assert!(budget.permits.available_permits() < next);
        }
        assert_eq!(admitted.load(Ordering::SeqCst), expected);
        gate.add_permits(sizes.len());
        for h in handles {
            h.await.unwrap();
        }
        assert_eq!(admitted.load(Ordering::SeqCst), sizes.len());
        assert_eq!(budget.permits.available_permits(), budget.max_mib);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_sample_budget_bounds_held_samples() -> Result<()> {
        const MIB: usize = 1 << 20;
        let budget = Arc::new(SampleBudget::new(64 * MIB));
        admit_gated(budget.clone(), vec![MIB; 16], 16).await;
        admit_gated(budget.clone(), vec![30 * MIB; 16], 2).await;
        admit_gated(budget.clone(), vec![200 * MIB; 3], 1).await;

        assert_eq!(SampleBudget::for_query(0).max_mib, MAX_SAMPLE_BYTES >> 20);
        assert_eq!(SampleBudget::for_query(1 << 32).max_mib, 1024);
        assert_eq!(
            SampleBudget::for_query(1 << 40).max_mib,
            MAX_SAMPLE_BYTES >> 20
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_sample_reads_wait_for_budget_before_reading() -> Result<()> {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;

        use databend_common_expression::FromData;
        use databend_common_expression::types::VariantType;

        const MIB: usize = 1 << 20;
        let budget = SampleBudget::new(64 * MIB);
        let issued = Arc::new(AtomicUsize::new(0));
        let decoded = Arc::new(AtomicUsize::new(0));
        let peak_outstanding = Arc::new(AtomicUsize::new(0));
        let release_first = Arc::new(tokio::sync::Notify::new());
        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "v",
            TableDataType::Variant,
        )]));
        let policy = VirtualColumnLayoutPolicy {
            max_direct_columns: 1,
            max_path_statistics: 16,
        };
        let payload = "{\"k\":1}".parse::<jsonb::OwnedJsonb>().unwrap().to_vec();
        let mut planner = VirtualColumnLayoutPlanner::create(policy);
        let mut rows = 0;
        let cache = Mutex::new(PresampleCache::new(0));

        let watcher = {
            let (issued, decoded, release_first) =
                (issued.clone(), decoded.clone(), release_first.clone());
            databend_common_base::runtime::spawn(async move {
                while issued.load(Ordering::SeqCst) < 2 {
                    tokio::task::yield_now().await;
                }
                for _ in 0..1000 {
                    tokio::task::yield_now().await;
                }
                let seen = (
                    issued.load(Ordering::SeqCst),
                    decoded.load(Ordering::SeqCst),
                );
                release_first.notify_one();
                seen
            })
        };
        let inspected = consume_compressed_samples(
            (0..8usize).collect(),
            8,
            false,
            |i| {
                let (issued, decoded, peak, release_first, payload) = (
                    issued.clone(),
                    decoded.clone(),
                    peak_outstanding.clone(),
                    release_first.clone(),
                    payload.clone(),
                );
                async move {
                    let now = issued.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now - decoded.load(Ordering::SeqCst), Ordering::SeqCst);
                    if i == 0 {
                        release_first.notified().await;
                    }
                    Ok((format!("1/b/{i}.parquet"), payload))
                }
            },
            |(loc, payload)| {
                decoded.fetch_add(1, Ordering::SeqCst);
                Ok((
                    loc,
                    DataBlock::new_from_columns(vec![VariantType::from_data(vec![payload])]),
                ))
            },
            &schema,
            policy,
            &mut planner,
            &mut rows,
            &cache,
            &mut HashMap::new(),
            &budget,
            |_| 30 * MIB,
        )
        .await?;
        assert_eq!(watcher.await.unwrap(), (2, 0));
        assert_eq!(inspected, 8);
        assert_eq!(peak_outstanding.load(Ordering::SeqCst), 2);
        assert_eq!(budget.permits.available_permits(), budget.max_mib);

        let inspected = consume_compressed_samples(
            vec![0usize],
            8,
            false,
            |i| {
                let payload = "{\"k\":1}".parse::<jsonb::OwnedJsonb>().unwrap().to_vec();
                async move { Ok((format!("1/b/{i}.parquet"), payload)) }
            },
            |(loc, payload)| {
                Ok((
                    loc,
                    DataBlock::new_from_columns(vec![VariantType::from_data(vec![payload])]),
                ))
            },
            &schema,
            policy,
            &mut planner,
            &mut rows,
            &cache,
            &mut HashMap::new(),
            &budget,
            |_| 500 * MIB,
        )
        .await?;
        assert_eq!(inspected, 1);
        Ok(())
    }

    #[test]
    fn test_create_planning_runtime_does_not_retain_caller_tracking() -> Result<()> {
        use std::sync::atomic::AtomicBool;

        let marker = Arc::new(AtomicBool::new(false));
        let weak = Arc::downgrade(&marker);
        let mut payload = empty_tracking_payload();
        payload.processor_interrupt = Some(marker);

        let guard = ThreadTracker::tracking(payload);
        let runtime = create_planning_runtime(1, "test-untracked-planning")?;
        assert!(
            ThreadTracker::new_tracking_payload()
                .processor_interrupt
                .is_some()
        );
        drop(guard);

        assert!(
            weak.upgrade().is_none(),
            "planning runtime watchdog retained caller TrackingPayload"
        );
        drop(runtime);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_killed_refresh_returns_while_a_decode_is_running() -> Result<()> {
        use std::time::Duration;

        assert!(std::ptr::eq(planning_runtime()?, planning_runtime()?));

        let runtime = planning_runtime()?;
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let abort = WatchNotify::new();
        let mut tasks = OrderedTasks::<()>::default();
        tasks.push(runtime.spawn(async move {
            let _ = started_tx.send(());
            std::thread::sleep(Duration::from_secs(2));
            let _ = done_tx.send(());
            Ok(())
        }));
        started_rx.await.unwrap();

        let start = Instant::now();
        abort.notify_waiters();
        let err = tasks
            .next_unless_aborted(&abort, ErrorCode::aborting)
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::ABORTED_QUERY);
        drop(tasks);
        assert!(start.elapsed() < Duration::from_millis(500));
        done_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        Ok(())
    }

    #[test]
    fn test_presample_cache_budget_is_shared_by_concurrent_admitters() {
        use databend_common_expression::FromData;
        use databend_common_expression::types::VariantType;

        let jb = "{\"k\":1}".parse::<jsonb::OwnedJsonb>().unwrap().to_vec();
        let block = || DataBlock::new_from_columns(vec![VariantType::from_data(vec![jb.clone()])]);
        let one = block().memory_size();
        let cache = Mutex::new(PresampleCache::new(one * 3));
        std::thread::scope(|s| {
            for t in 0..8 {
                let cache = &cache;
                let block = &block;
                s.spawn(move || {
                    for i in 0..4 {
                        cache
                            .lock()
                            .try_admit(format!("1/b/{t}_{i}.parquet"), block());
                    }
                });
            }
        });
        let cache = cache.into_inner();
        assert_eq!(cache.blocks.len(), 3);
        assert_eq!(cache.bytes, one * 3);
        assert!(cache.bytes <= cache.max_bytes);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_ordered_tasks_join_parallel_abort_and_unwind() -> Result<()> {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;
        use std::time::Duration;

        struct SendOnDrop(Option<std::sync::mpsc::Sender<()>>);
        impl Drop for SendOnDrop {
            fn drop(&mut self) {
                if let Some(tx) = self.0.take() {
                    let _ = tx.send(());
                }
            }
        }

        // Submission-order join.
        let runtime = Runtime::with_worker_threads(4, Some("test-ordered-tasks".to_owned()))?;
        let mut tasks = OrderedTasks::default();
        for i in 0..4u64 {
            tasks.push(runtime.spawn(async move {
                tokio::time::sleep(Duration::from_millis((4 - i) * 30)).await;
                Ok(i)
            }));
        }
        let mut joined = Vec::new();
        while let Some(res) = tasks.next().await {
            joined.push(res?);
        }
        assert_eq!(joined, vec![0, 1, 2, 3]);
        assert_eq!(tasks.len(), 0);

        // Parallel CPU-bound execution.
        const N: usize = 4;
        let arrived = Arc::new(AtomicUsize::new(0));
        for _ in 0..N {
            let arrived = arrived.clone();
            tasks.push(runtime.spawn(async move {
                arrived.fetch_add(1, Ordering::SeqCst);
                let deadline = Instant::now() + Duration::from_secs(10);
                while arrived.load(Ordering::SeqCst) < N && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Ok(arrived.load(Ordering::SeqCst) as u64)
            }));
        }
        while let Some(seen) = tasks.next().await {
            assert_eq!(seen?, N as u64);
        }

        // Abort pending on drop & on kill notification.
        for notify_before in [false, true] {
            let abort = Arc::new(WatchNotify::new());
            let (tx, rx) = std::sync::mpsc::channel();
            let mut pending = OrderedTasks::<()>::default();
            let guard = SendOnDrop(Some(tx));
            pending.push(runtime.spawn(async move {
                let _guard = guard;
                std::future::pending::<()>().await;
                Ok(())
            }));
            if notify_before {
                abort.notify_waiters();
            } else {
                let abort = abort.clone();
                runtime.spawn(async move {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    abort.notify_waiters();
                });
            }
            let waited = tokio::time::timeout(
                Duration::from_secs(10),
                pending.next_unless_aborted(&abort, ErrorCode::aborting),
            )
            .await
            .expect("killed query kept waiting on a planning task");
            assert_eq!(waited.unwrap_err().code(), ErrorCode::ABORTED_QUERY);
            drop(pending);
            rx.recv_timeout(Duration::from_secs(10))
                .expect("planning task was not aborted");
        }

        // Caught and uncaught panics become unwind errors.
        let mut panics = OrderedTasks::<()>::default();
        panics.push(runtime.spawn(catch_unwind(
            async { panic!("segment planning panicked") },
            "virtual column refresh segment planning panicked",
        )));
        panics.push(runtime.spawn(async { panic!("uncaught") }));
        for _ in 0..2 {
            assert_eq!(
                panics.next().await.unwrap().unwrap_err().code(),
                ErrorCode::UNWIND_ERROR
            );
        }
        Ok(())
    }
}
