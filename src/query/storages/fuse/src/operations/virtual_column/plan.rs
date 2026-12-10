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

use std::any::Any;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::collections::hash_map::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::ops::ControlFlow;
use std::pin::pin;
use std::sync::Arc;
use std::time::Instant;

use databend_common_base::base::WatchNotify;
use databend_common_base::runtime::CatchUnwindFuture;
use databend_common_base::runtime::Runtime;
use databend_common_base::runtime::try_spawn_blocking;
use databend_common_catalog::plan::PartInfo;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::PartInfoType;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::ComputedExpr;
use databend_common_expression::DataBlock;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_sql::plans::RefreshSelection;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::Table;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::meta::VirtualSegmentSchema;
use futures::future::Either;
use futures_util::StreamExt;
use log::debug;
use log::info;
use opendal::Operator;
use parking_lot::Mutex;
use tokio::sync::Semaphore;
use tokio::sync::SemaphorePermit;
use tokio::task::JoinHandle;

use crate::FuseStorageFormat;
use crate::FuseTable;
use crate::io::BlockReader;
use crate::io::FuseCaches;
use crate::io::JsonPathStatisticsBuilder;
use crate::io::SegmentInfoReader;
use crate::io::TableFileOwner;
use crate::io::TableMetaLocationGenerator;
use crate::io::VirtualColumnBuilder;
use crate::io::VirtualColumnLayoutPlanner;
use crate::io::VirtualColumnLayoutPolicy;
use crate::operations::BlockMetaIndex;
use crate::operations::ensure_legacy_block;

/// Equidistant blocks sampled per legacy segment lacking persisted path stats.
/// Retained in memory (up to `MAX_PRESAMPLED_BYTES`) so local workers build
/// `_vb_v2` without re-reading S3.
const LEGACY_LAYOUT_SAMPLE_BLOCKS: usize = 8;
const MAX_PRESAMPLED_BYTES: usize = 512 * 1024 * 1024;
/// Estimated decoded bytes all planning tasks may decode at once.
const MAX_DECODING_BYTES: usize = 2 * 1024 * 1024 * 1024;

/// Block-level partition unit for distributed virtual-column sidecar generation.
#[derive(serde::Serialize, serde::Deserialize, PartialEq, Clone, Debug)]
pub struct VirtualColumnRefreshPartInfo {
    pub index: BlockMetaIndex,
    pub block_meta: Arc<BlockMeta>,
}

#[typetag::serde(name = "virtual_column_refresh_part")]
impl PartInfo for VirtualColumnRefreshPartInfo {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn equals(&self, info: &Box<dyn PartInfo>) -> bool {
        info.as_any()
            .downcast_ref::<Self>()
            .is_some_and(|other| self == other)
    }

    fn hash(&self) -> u64 {
        let mut h = DefaultHasher::new();
        self.index.segment_idx.hash(&mut h);
        self.index.block_idx.hash(&mut h);
        h.finish()
    }

    fn part_type(&self) -> PartInfoType {
        PartInfoType::BlockLevel
    }
}

impl VirtualColumnRefreshPartInfo {
    pub fn create(index: BlockMetaIndex, block_meta: Arc<BlockMeta>) -> PartInfoPtr {
        Arc::new(Box::new(Self { index, block_meta }))
    }

    pub fn from_part(info: &PartInfoPtr) -> Result<&Self> {
        info.as_any().downcast_ref::<Self>().ok_or_else(|| {
            ErrorCode::Internal("Cannot downcast PartInfo to VirtualColumnRefreshPartInfo")
        })
    }
}

/// Planned distributed virtual-column sidecar refresh.
pub struct PlannedVirtualColumnRefresh {
    pub snapshot: Arc<TableSnapshot>,
    pub parts: Partitions,
    pub segment_layouts: HashMap<usize, Arc<VirtualColumnLayout>>,
    pub presampled_blocks: Arc<Mutex<HashMap<String, DataBlock>>>,
}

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
fn has_persisted_virtual_metadata(bm: &BlockMeta) -> bool {
    bm.virtual_block_meta.as_ref().is_some_and(|m| {
        !TableMetaLocationGenerator::is_legacy_virtual_block_location(&m.virtual_location.0)
    }) || bm
        .virtual_path_statistics
        .as_ref()
        .is_some_and(|s| !s.is_empty())
}

#[inline]
fn needs_legacy_segment_sampling(block_metas: &[Arc<BlockMeta>]) -> bool {
    let blocks_with_meta = block_metas
        .iter()
        .filter(|bm| has_persisted_virtual_metadata(bm))
        .count();
    blocks_with_meta < block_metas.len().min(LEGACY_LAYOUT_SAMPLE_BLOCKS)
}

/// Segments planned at once. Under LIMIT a segment may only be planned once the
/// segments before it are known, otherwise blocks past LIMIT are read and decoded
/// for nothing, so LIMIT plans one segment at a time. A block selection plans at
/// most one segment and only reads the others' metadata.
#[inline]
fn planning_window(
    user_limit: usize,
    has_block_filter: bool,
    max_threads: usize,
    num_candidates: usize,
) -> usize {
    let window = if user_limit > 0 {
        1
    } else if has_block_filter {
        max_threads.clamp(1, 4)
    } else {
        max_threads
    };
    window.min(num_candidates).max(1)
}

fn unmatched_selection_error(selection: &RefreshSelection) -> ErrorCode {
    let msg = match selection {
        RefreshSelection::SegmentLocation(loc) => format!("segment_location '{loc}' not found"),
        RefreshSelection::BlockLocation(loc) => format!("block_location '{loc}' not found"),
    };
    ErrorCode::VirtualColumnError(msg)
}

#[inline]
fn exceeds_segment_limit(
    user_limit: usize,
    already_selected: usize,
    segment_blocks: usize,
) -> bool {
    user_limit > 0 && already_selected > 0 && already_selected + segment_blocks > user_limit
}

fn needs_sidecar_refresh(block_meta: &BlockMeta, overwrite: bool) -> bool {
    let Some(meta) = block_meta.virtual_block_meta.as_ref() else {
        return true;
    };
    overwrite
        || meta.virtual_column_size == 0
        || TableMetaLocationGenerator::is_legacy_virtual_block_location(&meta.virtual_location.0)
}

/// Sample reads one segment keeps in flight. `window` segments share a budget of
/// `2 * max_threads` reads; a segment planned alone gets `max_threads`, as on main,
/// which matters when a pathless segment is scanned block by block.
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

/// Estimated decoded bytes of samples being decoded at the same time, across all
/// planning tasks. Main decoded one sample at a time; this bounds what parallel
/// planning adds on top. A sample larger than the budget takes all of it and
/// decodes alone.
struct DecodeBudget {
    permits: Semaphore,
    max_mib: usize,
}

impl DecodeBudget {
    fn new(max_bytes: usize) -> Self {
        let max_mib = max_bytes.div_ceil(1 << 20).clamp(1, Semaphore::MAX_PERMITS);
        Self {
            permits: Semaphore::new(max_mib),
            max_mib,
        }
    }

    async fn acquire(&self, bytes: usize) -> Result<SemaphorePermit<'_>> {
        let mib = bytes.div_ceil(1 << 20).clamp(1, self.max_mib);
        self.permits
            .acquire_many(mib as u32)
            .await
            .map_err(|e| ErrorCode::Internal(format!("virtual column decode budget closed: {e}")))
    }
}

/// Decoded size of a block's VARIANT sources, from its column statistics; the
/// whole block's size when they are missing.
fn estimated_decoded_size(bm: &BlockMeta, source_column_ids: &[ColumnId]) -> usize {
    let sources: u64 = source_column_ids
        .iter()
        .filter_map(|id| bm.col_stats.get(id))
        .map(|s| s.in_memory_size)
        .sum();
    let bytes = if sources > 0 { sources } else { bm.block_size };
    bytes as usize
}

/// Blocks a segment contributes, decided from its metadata alone so nothing is
/// sampled for a segment that will not be refreshed.
#[derive(Debug, PartialEq)]
enum SegmentSelection {
    /// A `block_location` selection is active and this segment does not hold the block.
    Unmatched,
    /// The segment does not fit in what is left of LIMIT.
    OverLimit,
    /// Blocks that need a sidecar, in block order; possibly none.
    Selected(Vec<(usize, Arc<BlockMeta>)>),
}

fn select_segment_blocks(
    block_metas: &[Arc<BlockMeta>],
    overwrite: bool,
    block_filter: Option<&str>,
    user_limit: usize,
    selected_so_far: usize,
) -> SegmentSelection {
    if let Some(target) = block_filter
        && !block_metas.iter().any(|bm| bm.location.0 == target)
    {
        return SegmentSelection::Unmatched;
    }
    let selected: Vec<_> = block_metas
        .iter()
        .enumerate()
        .filter(|(_, bm)| needs_sidecar_refresh(bm, overwrite))
        .map(|(idx, bm)| (idx, bm.clone()))
        .collect();
    // LIMIT is segment-granular and never starves the first segment.
    if exceeds_segment_limit(user_limit, selected_so_far, selected.len()) {
        return SegmentSelection::OverLimit;
    }
    SegmentSelection::Selected(selected)
}

/// Planning result of one segment.
enum SegmentOutcome {
    Unmatched,
    OverLimit,
    Planned {
        segment_idx: usize,
        selected: Vec<(usize, Arc<BlockMeta>)>,
        /// `None` when nothing needs a sidecar or the segment has no JSON paths.
        layout: Option<VirtualColumnLayout>,
    },
}

/// Folds segment outcomes in snapshot order, so the plan is the one planning a
/// segment at a time produces.
struct RefreshPlanCollector {
    user_limit: usize,
    has_block_filter: bool,
    matched_selection: bool,
    selected_blocks: usize,
    part_infos: Vec<PartInfoPtr>,
    segment_layouts: HashMap<usize, Arc<VirtualColumnLayout>>,
}

impl RefreshPlanCollector {
    fn new(user_limit: usize, has_block_filter: bool, matched_selection: bool) -> Self {
        Self {
            user_limit,
            has_block_filter,
            matched_selection,
            selected_blocks: 0,
            part_infos: Vec::new(),
            segment_layouts: HashMap::new(),
        }
    }

    fn accept(&mut self, outcome: SegmentOutcome) -> ControlFlow<()> {
        let (segment_idx, selected, layout) = match outcome {
            SegmentOutcome::Unmatched => return ControlFlow::Continue(()),
            SegmentOutcome::OverLimit => return ControlFlow::Break(()),
            SegmentOutcome::Planned {
                segment_idx,
                selected,
                layout,
            } => (segment_idx, selected, layout),
        };
        // Only the segment holding the selected block is planned under a block filter.
        if self.has_block_filter {
            self.matched_selection = true;
        }
        let Some(layout) = layout else {
            return self.stop_on_block_filter();
        };
        self.segment_layouts.insert(segment_idx, Arc::new(layout));
        self.selected_blocks += selected.len();
        self.part_infos
            .extend(selected.into_iter().map(|(block_idx, bm)| {
                VirtualColumnRefreshPartInfo::create(
                    BlockMetaIndex {
                        segment_idx,
                        block_idx,
                    },
                    bm,
                )
            }));
        if self.has_block_filter || (self.user_limit > 0 && self.selected_blocks >= self.user_limit)
        {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    fn stop_on_block_filter(&self) -> ControlFlow<()> {
        if self.has_block_filter {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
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
    async fn next_unless_aborted(&mut self, abort: &WatchNotify) -> Result<Option<T>> {
        let notified = pin!(abort.notified());
        match futures::future::select(notified, pin!(self.next())).await {
            Either::Left(((), _)) => Err(ErrorCode::aborting()),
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

/// The planning runtime, shut down off the query task. Dropping a runtime waits
/// for its workers to finish their current poll, which can be a long decode; a
/// killed refresh must return, and release the table lock, without that wait.
struct PlanningRuntime(Option<Runtime>);

impl std::ops::Deref for PlanningRuntime {
    type Target = Runtime;

    fn deref(&self) -> &Runtime {
        self.0
            .as_ref()
            .expect("planning runtime is only taken on drop")
    }
}

impl Drop for PlanningRuntime {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take()
            && let Err(drop_runtime) = try_spawn_blocking(move || drop(runtime))
        {
            drop_runtime();
        }
    }
}

/// Segments to plan, in snapshot order. Locations are borrowed, and only copied
/// when a segment is submitted.
fn candidate_segments<'a>(
    segments: &'a [Location],
    seg_filter: Option<&'a str>,
) -> impl Iterator<Item = (usize, &'a Location)> + 'a {
    segments
        .iter()
        .enumerate()
        .filter(move |(_, (loc, _))| seg_filter.is_none_or(|target| loc == target))
}

/// State shared by the segment planning tasks.
struct SegmentPlanner {
    operator: Operator,
    table_schema: TableSchemaRef,
    file_owner: Arc<TableFileOwner>,
    cache_policy: CachePolicy,
    source_schema: TableSchemaRef,
    layout_policy: VirtualColumnLayoutPolicy,
    overwrite: bool,
    block_filter: Option<String>,
    user_limit: usize,
    reader: Arc<BlockReader>,
    read_settings: ReadSettings,
    storage_format: FuseStorageFormat,
    sample_workers: usize,
    /// Column ids of the VARIANT sources, to estimate a sample's decoded size.
    source_column_ids: Vec<ColumnId>,
    decode_budget: DecodeBudget,
    presample: Mutex<PresampleCache>,
}

impl SegmentPlanner {
    /// Reads one segment and builds its layout. Under LIMIT segments are planned
    /// one at a time, so `selected_so_far` is exact and an over-limit segment is
    /// rejected before any of its blocks is read.
    async fn plan(
        self: Arc<Self>,
        segment_idx: usize,
        location: Location,
        selected_so_far: usize,
    ) -> Result<SegmentOutcome> {
        let reader = SegmentInfoReader::new(self.operator.clone(), self.table_schema.clone());
        let segment_info = FuseCaches::instance()
            .segments
            .with_policy(self.cache_policy)
            .get_for_table(&self.file_owner, &reader, &location)
            .await?;
        let block_metas = segment_info.block_metas()?;
        let selected = match select_segment_blocks(
            &block_metas,
            self.overwrite,
            self.block_filter.as_deref(),
            self.user_limit,
            selected_so_far,
        ) {
            SegmentSelection::Unmatched => return Ok(SegmentOutcome::Unmatched),
            SegmentSelection::OverLimit => return Ok(SegmentOutcome::OverLimit),
            SegmentSelection::Selected(selected) => selected,
        };
        let layout = if selected.is_empty() {
            None
        } else {
            self.build_layout(
                segment_idx,
                segment_info.summary.virtual_segment_schema.as_ref(),
                &block_metas,
                &selected,
            )
            .await?
        };
        Ok(SegmentOutcome::Planned {
            segment_idx,
            selected,
            layout,
        })
    }

    async fn build_layout(
        &self,
        segment_idx: usize,
        virtual_segment_schema: Option<&VirtualSegmentSchema>,
        block_metas: &[Arc<BlockMeta>],
        selected: &[(usize, Arc<BlockMeta>)],
    ) -> Result<Option<VirtualColumnLayout>> {
        for (_, bm) in selected {
            ensure_legacy_block(bm, "virtual column refresh")?;
        }

        let mut planner = VirtualColumnLayoutPlanner::create(self.layout_policy);
        planner.add_blocks(
            virtual_segment_schema,
            block_metas.iter().map(AsRef::as_ref),
        );

        let untracked_blocks: Vec<Arc<BlockMeta>> = block_metas
            .iter()
            .filter(|bm| !has_persisted_virtual_metadata(bm))
            .cloned()
            .collect();
        if (!planner.has_observed_paths() || needs_legacy_segment_sampling(block_metas))
            && !untracked_blocks.is_empty()
        {
            sample_legacy_segment_layout(
                segment_idx,
                &untracked_blocks,
                self.reader.clone(),
                self.read_settings,
                self.storage_format,
                &self.source_schema,
                self.layout_policy,
                self.sample_workers,
                &mut planner,
                &self.presample,
                &self.decode_budget,
                &self.source_column_ids,
            )
            .await?;
        }
        Ok(planner.build())
    }
}

/// Plans virtual-column sidecar generation in a single metadata pass:
/// 1. Concurrent `SegmentInfo` reads (`CachePolicy::READ_ONLY`), zero `SegmentStats` reads.
/// 2. `O(1)` metadata-first layout planning when `>= min(N, 8)` blocks carry metadata.
/// 3. Concurrent equidistant `K = min(N, 8)` block sampling for legacy segments,
///    retaining decoded `DataBlock`s (up to `MAX_PRESAMPLED_BYTES`) to avoid local re-reads.
#[async_backtrace::framed]
pub async fn plan_refresh_virtual_column(
    ctx: Arc<dyn TableContext>,
    fuse_table: &FuseTable,
    limit: Option<u64>,
    overwrite: bool,
    selection: Option<RefreshSelection>,
) -> Result<Option<PlannedVirtualColumnRefresh>> {
    if !fuse_table.enable_virtual_column() {
        return Err(ErrorCode::VirtualColumnError(
            "Virtual column write is disabled for table, set table option enable_virtual_column=true first",
        ));
    }

    let start = Instant::now();
    let policy = CachePolicy::READ_ONLY.at_most(ctx.cache_policy());
    let Some(snapshot) = fuse_table.read_table_snapshot_with_policy(policy).await? else {
        if let Some(sel) = selection.as_ref() {
            return Err(unmatched_selection_error(sel));
        }
        return Ok(None);
    };

    let table_schema = fuse_table.schema();
    let (source_schema, field_indices) = virtual_column_source_fields(&table_schema);
    if field_indices.is_empty() {
        return Err(ErrorCode::VirtualColumnError(
            "Virtual column only support variant type, but this table don't have variant type fields",
        ));
    }
    let layout_policy = fuse_table.virtual_column_layout_policy();
    let _ = VirtualColumnBuilder::try_create(source_schema.clone(), layout_policy)?;

    let (seg_filter, block_filter) = match selection.as_ref() {
        Some(RefreshSelection::SegmentLocation(loc)) => (Some(loc.clone()), None),
        Some(RefreshSelection::BlockLocation(loc)) => (None, Some(loc.as_str())),
        None => (None, None),
    };

    let num_candidates = candidate_segments(&snapshot.segments, seg_filter.as_deref()).count();
    if num_candidates == 0 {
        return match selection.as_ref() {
            Some(sel) => Err(unmatched_selection_error(sel)),
            None => Ok(None),
        };
    }

    let max_threads = (ctx.get_settings().get_max_threads()? as usize).max(1);
    let user_limit = limit.unwrap_or_default() as usize;
    let window = planning_window(
        user_limit,
        block_filter.is_some(),
        max_threads,
        num_candidates,
    );
    let source_column_ids = source_schema.fields().iter().map(|f| f.column_id).collect();
    let planner = Arc::new(SegmentPlanner {
        operator: fuse_table.get_operator(),
        table_schema: table_schema.clone(),
        file_owner: fuse_table.file_owner(),
        cache_policy: policy,
        source_schema,
        layout_policy,
        overwrite,
        block_filter: block_filter.map(str::to_owned),
        user_limit,
        reader: fuse_table.create_block_reader(
            ctx.clone(),
            Projection::Columns(field_indices),
            CachePolicy::READ_ONLY,
        )?,
        read_settings: ReadSettings::from_ctx(&ctx)?,
        storage_format: fuse_table.get_write_settings().storage_format,
        sample_workers: sample_workers_per_segment(max_threads, window),
        source_column_ids,
        decode_budget: DecodeBudget::new(MAX_DECODING_BYTES),
        presample: Mutex::new(PresampleCache::new(MAX_PRESAMPLED_BYTES)),
    });
    // Sampling decodes VARIANT blocks and is CPU bound, so segments are planned
    // `window` at a time on their own runtime instead of one by one on this task.
    let runtime = PlanningRuntime(Some(Runtime::with_worker_threads(
        window,
        Some("refresh-virtual-column-plan".to_owned()),
    )?));
    // Declared after `runtime` so pending tasks are aborted before the runtime is dropped.
    let mut tasks = OrderedTasks::default();
    let mut collector =
        RefreshPlanCollector::new(user_limit, block_filter.is_some(), seg_filter.is_some());
    let abort_notify = ctx.get_abort_notify();
    let mut candidates = candidate_segments(&snapshot.segments, seg_filter.as_deref());
    loop {
        ctx.check_aborting()
            .map_err(|e| e.with_context("failed to plan virtual column refresh"))?;
        if abort_notify.has_notified() {
            return Err(ErrorCode::aborting());
        }
        while tasks.len() < window
            && let Some((segment_idx, location)) = candidates.next()
        {
            let plan =
                planner
                    .clone()
                    .plan(segment_idx, location.clone(), collector.selected_blocks);
            tasks.push(runtime.spawn(catch_unwind(
                plan,
                "virtual column refresh segment planning panicked",
            )));
        }
        let Some(outcome) = tasks.next_unless_aborted(&abort_notify).await? else {
            break;
        };
        if collector.accept(outcome).is_break() {
            break;
        }
    }
    drop(tasks);
    drop(runtime);
    drop(candidates);

    let RefreshPlanCollector {
        matched_selection,
        part_infos,
        segment_layouts,
        ..
    } = collector;
    if let (Some(sel), false) = (selection.as_ref(), matched_selection) {
        return Err(unmatched_selection_error(sel));
    }
    if part_infos.is_empty() {
        return Ok(None);
    }

    info!(
        "Planned {} blocks across {} segments for virtual column refresh in {} ms (planning window {})",
        part_infos.len(),
        segment_layouts.len().max(1),
        start.elapsed().as_millis(),
        window
    );
    let presampled_blocks = std::mem::take(&mut planner.presample.lock().blocks);
    Ok(Some(PlannedVirtualColumnRefresh {
        snapshot,
        parts: Partitions::create(PartitionsShuffleKind::Mod, part_infos),
        segment_layouts,
        presampled_blocks: Arc::new(Mutex::new(presampled_blocks)),
    }))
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
) -> Result<bool> {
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
    }
    Ok(has_paths)
}

/// Streams concurrent compressed reads (`workers` in flight), then decodes and
/// admits at most ONE `DataBlock` at a time in deterministic sample order so
/// buffered futures never retain decoded blocks beyond the presample budget.
#[allow(clippy::too_many_arguments)]
async fn consume_compressed_samples<T, R, Fut>(
    targets: Vec<T>,
    workers: usize,
    stop_on_first_path: bool,
    fetch_compressed: impl FnMut(T) -> Fut,
    mut decode_one: impl FnMut(R) -> Result<(String, DataBlock)>,
    source_schema: &TableSchemaRef,
    layout_policy: VirtualColumnLayoutPolicy,
    planner: &mut VirtualColumnLayoutPlanner,
    sampled_rows: &mut u64,
    presample: &Mutex<PresampleCache>,
    decode_budget: &DecodeBudget,
    decoded_size: impl Fn(&R) -> usize,
) -> Result<usize>
where
    Fut: std::future::Future<Output = Result<R>>,
{
    let concurrency = workers.min(targets.len()).max(1);
    let mut stream =
        futures_util::stream::iter(targets.into_iter().map(fetch_compressed)).buffered(concurrency);
    let mut inspected = 0usize;

    while let Some(raw) = stream.next().await {
        let raw = raw?;
        // Held until the decoded block is dropped or admitted to the presample cache.
        let _permit = decode_budget.acquire(decoded_size(&raw)).await?;
        let (loc, block) = decode_one(raw)?;
        inspected += 1;
        let has_paths = admit_sampled_block(
            loc,
            block,
            source_schema,
            layout_policy,
            planner,
            sampled_rows,
            presample,
        )?;
        if stop_on_first_path && has_paths {
            break;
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
    decode_budget: &DecodeBudget,
    source_column_ids: &[ColumnId],
) -> Result<()> {
    let decoded_size =
        |(bm, _): &(Arc<BlockMeta>, _)| estimated_decoded_size(bm, source_column_ids);
    let sample_indices =
        equidistant_sample_indices(untracked_blocks.len(), LEGACY_LAYOUT_SAMPLE_BLOCKS);
    let sample_targets: Vec<Arc<BlockMeta>> = sample_indices
        .iter()
        .map(|&idx| untracked_blocks[idx].clone())
        .collect();
    let mut sampled_rows = 0u64;

    let mut inspected = consume_compressed_samples(
        sample_targets,
        workers,
        false,
        |bm| {
            let reader = reader.clone();
            async move {
                let read_res = reader
                    .read_files_by_merge_io(&read_settings, &bm.data_files(), &None)
                    .await?;
                Result::<_>::Ok((bm, read_res))
            }
        },
        |(bm, read_res)| {
            let block = reader.deserialize_files(
                bm.row_count as usize,
                &bm.data_files(),
                read_res.columns_chunks()?,
                &storage_format,
            )?;
            Ok((bm.location.0.clone(), block))
        },
        source_schema,
        layout_policy,
        planner,
        &mut sampled_rows,
        presample,
        decode_budget,
        decoded_size,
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
            |bm| {
                let reader = reader.clone();
                async move {
                    let read_res = reader
                        .read_files_by_merge_io(&read_settings, &bm.data_files(), &None)
                        .await?;
                    Result::<_>::Ok((bm, read_res))
                }
            },
            |(bm, read_res)| {
                let block = reader.deserialize_files(
                    bm.row_count as usize,
                    &bm.data_files(),
                    read_res.columns_chunks()?,
                    &storage_format,
                )?;
                Ok((bm.location.0.clone(), block))
            },
            source_schema,
            layout_policy,
            planner,
            &mut sampled_rows,
            presample,
            decode_budget,
            decoded_size,
        )
        .await?;
    }

    debug!(
        "Virtual column refresh sampled {} blocks ({} rows) for segment {}",
        inspected, sampled_rows, segment_idx
    );
    Ok(())
}

#[cfg(test)]
mod tests {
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
    fn test_needs_sidecar_refresh_and_part_info() {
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

        let p1 = VirtualColumnRefreshPartInfo::create(
            BlockMetaIndex {
                segment_idx: 2,
                block_idx: 5,
            },
            Arc::new(fresh_v2.clone()),
        );
        let p2 = VirtualColumnRefreshPartInfo::create(
            BlockMetaIndex {
                segment_idx: 2,
                block_idx: 5,
            },
            Arc::new(fresh_v2),
        );
        assert!(p1.part_type() == PartInfoType::BlockLevel);
        assert_eq!(p1.hash(), p2.hash());
        assert!(p1.equals(&p2));
        let downcast = VirtualColumnRefreshPartInfo::from_part(&p1).unwrap();
        assert_eq!(downcast.index.segment_idx, 2);
        assert_eq!(downcast.index.block_idx, 5);
    }

    #[test]
    fn test_equidistant_sampling_metadata_threshold_and_segment_limit() {
        use databend_storages_common_table_meta::meta::VirtualColumnPathStatistics;

        assert!(equidistant_sample_indices(0, 8).is_empty());
        assert_eq!(equidistant_sample_indices(1, 8), vec![0]);
        assert_eq!(equidistant_sample_indices(5, 8), vec![0, 1, 2, 3, 4]);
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

        // Segment-granular LIMIT never starves the first segment even if larger than user_limit,
        // and stops before a subsequent segment that would push total blocks past user_limit.
        assert!(!exceeds_segment_limit(0, 100, 50));
        assert!(!exceeds_segment_limit(5, 0, 12));
        assert!(!exceeds_segment_limit(5, 3, 2));
        assert!(exceeds_segment_limit(5, 3, 3));

        // Metadata threshold: < min(N, 8) blocks with virtual metadata triggers legacy sampling.
        let bare = Arc::new(test_block_meta(None));
        let mut empty_stats_bm = test_block_meta(None);
        empty_stats_bm.virtual_path_statistics = Some(HashMap::new());
        let with_v2 = Arc::new(test_block_meta(Some(VirtualBlockMeta {
            virtual_column_metas: HashMap::new(),
            virtual_column_size: 64,
            virtual_location: ("1/_vb_v2/b.parquet".to_string(), 0),
            virtual_columns_complete: true,
        })));
        let mut with_stats_bm = test_block_meta(None);
        with_stats_bm.virtual_path_statistics =
            Some(HashMap::from([(0, VirtualColumnPathStatistics {
                path_statistics_complete: true,
                path_counts: vec![(0, 5)],
            })]));
        let with_stats = Arc::new(with_stats_bm);

        assert!(!needs_legacy_segment_sampling(&[]));
        assert!(needs_legacy_segment_sampling(&[
            bare.clone(),
            Arc::new(empty_stats_bm)
        ]));
        assert!(!needs_legacy_segment_sampling(&[
            with_v2.clone(),
            with_stats.clone()
        ]));
        let mut ten_blocks: Vec<Arc<BlockMeta>> = (0..7).map(|_| with_stats.clone()).collect();
        ten_blocks.extend((0..3).map(|_| bare.clone()));
        assert!(
            needs_legacy_segment_sampling(&ten_blocks),
            "7 < min(10, 8) must still sample"
        );
        ten_blocks[7] = with_v2;
        assert!(
            !needs_legacy_segment_sampling(&ten_blocks),
            "8 >= min(10, 8) uses O(1) metadata layout"
        );
    }

    #[test]
    fn test_refresh_part_info_flight_serde_roundtrip() {
        let bm = Arc::new(test_block_meta(None));
        let parts = Partitions::create(PartitionsShuffleKind::Mod, vec![
            VirtualColumnRefreshPartInfo::create(
                BlockMetaIndex {
                    segment_idx: 3,
                    block_idx: 11,
                },
                bm,
            ),
        ]);
        let wire = serde_json::to_vec(&parts).unwrap();
        let decoded: Partitions = serde_json::from_slice(&wire).unwrap();
        assert_eq!(decoded.len(), 1);
        let info = VirtualColumnRefreshPartInfo::from_part(&decoded.partitions[0]).unwrap();
        assert_eq!(info.index, BlockMetaIndex {
            segment_idx: 3,
            block_idx: 11,
        });
        assert_eq!(info.block_meta.location.0, "1/b/block.parquet");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_prefetch_window_split_block_limit_streaming_cap_and_mixed_segment() -> Result<()>
    {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;

        use databend_common_expression::FromData;
        use databend_common_expression::types::VariantType;
        use databend_storages_common_table_meta::meta::ColumnGroupFileMeta;
        use databend_storages_common_table_meta::meta::VirtualColumnPathStatistics;
        use databend_storages_common_table_meta::meta::VirtualSegmentColumnPath;
        use databend_storages_common_table_meta::meta::VirtualSegmentPath;
        use databend_storages_common_table_meta::meta::VirtualSegmentSchema;

        // 1. Loophole 6: LIMIT 1 uses window=1 and never polls an unreadable trailing segment.
        assert_eq!(planning_window(1, false, 16, 100), 1);

        let trailing_polls = Arc::new(AtomicUsize::new(0));
        let polls_clone = trailing_polls.clone();
        let mut seg_stream = futures_util::stream::iter((0..3usize).map(move |seg_idx| {
            let polls = polls_clone.clone();
            async move {
                if seg_idx > 0 {
                    polls.fetch_add(1, Ordering::SeqCst);
                    return Err::<usize, ErrorCode>(ErrorCode::StorageOther(
                        "unreadable trailing segment",
                    ));
                }
                Ok(1usize)
            }
        }))
        .buffered(planning_window(1, false, 16, 100));

        let first_selected = seg_stream.next().await.unwrap()?;
        assert_eq!(first_selected, 1);
        drop(seg_stream);
        assert_eq!(
            trailing_polls.load(Ordering::SeqCst),
            0,
            "LIMIT 1 must stop before polling segment beyond window"
        );

        // 2. Loophole 7: segment budget check precedes ensure_legacy_block validation.
        let mut split_bm = test_block_meta(None);
        split_bm.column_groups = vec![ColumnGroupFileMeta {
            location: ("1/_cg/g1.parquet".to_string(), 0),
            file_size: 16,
            leaf_column_metas: HashMap::new(),
            bloom: None,
            compression: Compression::Lz4,
        }];
        assert!(
            ensure_legacy_block(&split_bm, "virtual column refresh").is_err(),
            "explicitly selected split block must still error"
        );
        assert!(
            exceeds_segment_limit(2, 1, 2),
            "LIMIT 2 with 1 selected block skips a 2-block trailing segment before validation"
        );

        // 3. Loophole 8: unmatched selection error formatting for both segment and block filters.
        let blk_err = unmatched_selection_error(&RefreshSelection::BlockLocation(
            "1/b/stale.parquet".to_string(),
        ));
        assert!(
            blk_err
                .message()
                .contains("block_location '1/b/stale.parquet' not found")
        );
        let seg_err = unmatched_selection_error(&RefreshSelection::SegmentLocation(
            "1/_sg/stale.json".to_string(),
        ));
        assert!(
            seg_err
                .message()
                .contains("segment_location '1/_sg/stale.json' not found")
        );

        // 4. Concurrent compressed reads with 8 workers + delayed first read:
        //    buffered futures hold only compressed payloads; decoding happens one
        //    block at a time right before admission so live decoded bytes stay
        //    bounded by `cache_cap + 1 block` even when read #0 finishes last.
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
        let cap = one_mem * 2 + 16; // room for at most 2 decoded blocks in cache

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
                        // Delay read #0 until all 7 concurrent worker reads have completed.
                        while done_counter.load(Ordering::SeqCst) < 7 {
                            notify.notified().await;
                        }
                    } else if done_counter.fetch_add(1, Ordering::SeqCst) + 1 == 7 {
                        notify.notify_one();
                    }
                    // Only compressed bytes (represented by raw payload) sit in Buffered(8).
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
            &DecodeBudget::new(MAX_DECODING_BYTES),
            |_| 0,
        )
        .await?;
        assert_eq!(inspected, 8);
        assert_eq!(trailing_finished.load(Ordering::SeqCst), 7);
        assert_eq!(sampled_rows, 8);
        assert_eq!(presample.lock().blocks.len(), 2);
        assert_eq!(
            live_decoded_bytes.load(Ordering::SeqCst),
            2 * one_mem,
            "6 rejected samples must already be dropped; only 2 cached blocks remain live"
        );
        let observed_peak = peak_decoded_bytes.load(Ordering::SeqCst);
        assert!(
            observed_peak <= cap + one_mem,
            "peak live decoded bytes {observed_peak} exceeded cache cap {cap} + one block {one_mem}"
        );
        drop(presample);
        assert_eq!(live_decoded_bytes.load(Ordering::SeqCst), 0);

        // 5. Loophole 11: mixed segment samples only untracked blocks so persisted counts
        //    are never double-counted.
        //    Block 0 (persisted): a=6, b=10 (10 rows). Block 1 (untracked): a=5 (10 rows).
        //    True totals: a=11 > b=10 (winner = "a"). Double-counting Block 0 would yield b=20 > a=17!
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
        assert!(needs_legacy_segment_sampling(&mixed_blocks));
        let untracked_only: Vec<_> = mixed_blocks
            .iter()
            .filter(|bm| !has_persisted_virtual_metadata(bm))
            .collect();
        assert_eq!(untracked_only.len(), 1);
        assert_eq!(untracked_only[0].location.0, "1/b/untracked.parquet");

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

        // 6. Loophole 4: opposite async completion order produces identical direct paths
        //    even under a 1-path statistics cap.
        let one_cap_policy = VirtualColumnLayoutPolicy {
            max_direct_columns: 1,
            max_path_statistics: 1,
        };
        let mut layouts_by_order = Vec::new();
        for delay_first in [false, true] {
            let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();
            let mut gate_tx = Some(gate_tx);
            let mut gate_rx = Some(gate_rx);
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
                    let wait = if (idx == 0) == delay_first {
                        gate_rx.take()
                    } else {
                        None
                    };
                    let notify = if (idx == 0) != delay_first {
                        gate_tx.take()
                    } else {
                        None
                    };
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

    fn planned(
        segment_idx: usize,
        num_selected: usize,
        layout: Option<VirtualColumnLayout>,
    ) -> SegmentOutcome {
        let bm = Arc::new(test_block_meta(None));
        SegmentOutcome::Planned {
            segment_idx,
            selected: (0..num_selected).map(|i| (i, bm.clone())).collect(),
            layout,
        }
    }

    fn some_layout() -> Option<VirtualColumnLayout> {
        Some(VirtualColumnLayout::default())
    }

    fn collected_indices(collector: &RefreshPlanCollector) -> Vec<(usize, usize)> {
        collector
            .part_infos
            .iter()
            .map(|p| {
                let info = VirtualColumnRefreshPartInfo::from_part(p).unwrap();
                (info.index.segment_idx, info.index.block_idx)
            })
            .collect()
    }

    #[test]
    fn test_planning_window_and_sample_workers() {
        // Full refresh plans `max_threads` segments; never more than there are.
        assert_eq!(planning_window(0, false, 16, 451), 16);
        assert_eq!(planning_window(0, false, 16, 3), 3);
        // LIMIT plans one segment at a time, so no block past LIMIT is sampled.
        for limit in [1, 9, 1000, 100_000] {
            assert_eq!(planning_window(limit, false, 16, 451), 1);
        }
        // A block selection plans at most one segment; the others are only read.
        assert_eq!(planning_window(0, true, 16, 451), 4);
        assert_eq!(planning_window(0, true, 2, 451), 2);
        // A segment selection has a single candidate.
        assert_eq!(planning_window(0, false, 16, 1), 1);
        assert_eq!(planning_window(0, false, 0, 0), 1);

        // A segment planned alone keeps main's `max_threads` sample reads.
        assert_eq!(sample_workers_per_segment(16, 1), 16);
        assert_eq!(
            sample_workers_per_segment(16, planning_window(0, false, 16, 1)),
            16
        );
        // `max_threads` segments in flight share `2 * max_threads` reads.
        assert_eq!(sample_workers_per_segment(16, 16), 2);
        assert_eq!(sample_workers_per_segment(16, 4), 8);
        assert_eq!(sample_workers_per_segment(3, 3), 2);
        assert_eq!(sample_workers_per_segment(1, 64), 1);
        assert_eq!(sample_workers_per_segment(0, 0), 1);
        // Rounded down, so in-flight reads stay within the budget.
        for (max_threads, window) in [(16, 15), (16, 9), (32, 7), (5, 3)] {
            let per_segment = sample_workers_per_segment(max_threads, window);
            assert!(
                per_segment * window <= 2 * max_threads,
                "{max_threads}/{window}"
            );
        }
        assert_eq!(sample_workers_per_segment(16, 15), 2);
    }

    #[test]
    fn test_select_segment_blocks_decides_limit_before_sampling() {
        let fresh = Arc::new(test_block_meta(Some(VirtualBlockMeta {
            virtual_column_metas: HashMap::new(),
            virtual_column_size: 64,
            virtual_location: ("1/_vb_v2/b.parquet".to_string(), 0),
            virtual_columns_complete: true,
        })));
        let mut legacy = test_block_meta(None);
        legacy.location = ("1/b/legacy.parquet".to_string(), 0);
        let legacy = Arc::new(legacy);
        let segment = vec![legacy.clone(), fresh.clone(), legacy.clone()];
        let selected_idx = |sel: SegmentSelection| match sel {
            SegmentSelection::Selected(v) => v.into_iter().map(|(i, _)| i).collect::<Vec<_>>(),
            other => panic!("unexpected {other:?}"),
        };

        // Only blocks without a current sidecar are selected.
        assert_eq!(
            selected_idx(select_segment_blocks(&segment, false, None, 0, 0)),
            vec![0, 2]
        );
        assert_eq!(
            selected_idx(select_segment_blocks(&segment, true, None, 0, 0)),
            vec![0, 1, 2]
        );
        // LIMIT 3 with 2 blocks taken: a 2-block segment is rejected from metadata,
        // before any of its blocks is read.
        assert_eq!(
            select_segment_blocks(&segment, false, None, 3, 2),
            SegmentSelection::OverLimit
        );
        assert_eq!(
            selected_idx(select_segment_blocks(&segment, false, None, 4, 2)),
            vec![0, 2]
        );
        // The first segment is taken even when larger than LIMIT.
        assert_eq!(
            selected_idx(select_segment_blocks(&segment, false, None, 1, 0)),
            vec![0, 2]
        );
        // A segment with nothing to refresh never exceeds LIMIT.
        assert_eq!(
            select_segment_blocks(&[fresh.clone()], false, None, 1, 1),
            SegmentSelection::Selected(vec![])
        );
        // A block selection skips segments that do not hold the block.
        assert_eq!(
            select_segment_blocks(&[fresh.clone()], false, Some("1/b/legacy.parquet"), 0, 0),
            SegmentSelection::Unmatched
        );
        assert_eq!(
            selected_idx(select_segment_blocks(
                &segment,
                false,
                Some("1/b/legacy.parquet"),
                0,
                0
            )),
            vec![0, 2]
        );
    }

    #[test]
    fn test_collector_keeps_snapshot_order_and_stops_at_limit() {
        let mut c = RefreshPlanCollector::new(0, false, false);
        for outcome in [
            planned(0, 2, some_layout()),
            // No JSON paths: neither its blocks nor its layout are planned.
            planned(1, 3, None),
            // Nothing to refresh.
            planned(2, 0, None),
            planned(3, 1, some_layout()),
        ] {
            assert!(c.accept(outcome).is_continue());
        }
        assert_eq!(collected_indices(&c), vec![(0, 0), (0, 1), (3, 0)]);
        let mut layouts: Vec<_> = c.segment_layouts.keys().copied().collect();
        layouts.sort();
        assert_eq!(layouts, vec![0, 3]);

        // Pathless segments do not use up LIMIT; reaching it stops; so does a
        // segment rejected as over LIMIT.
        let mut c = RefreshPlanCollector::new(3, false, false);
        assert!(c.accept(planned(0, 1, some_layout())).is_continue());
        assert!(c.accept(planned(1, 5, None)).is_continue());
        assert_eq!(c.selected_blocks, 1);
        assert!(c.accept(planned(2, 2, some_layout())).is_break());
        assert_eq!(c.selected_blocks, 3);
        let mut c = RefreshPlanCollector::new(3, false, false);
        assert!(c.accept(planned(0, 2, some_layout())).is_continue());
        assert!(c.accept(SegmentOutcome::OverLimit).is_break());
        assert_eq!(collected_indices(&c), vec![(0, 0), (0, 1)]);
    }

    #[test]
    fn test_collector_block_selection_stops_at_matching_segment() {
        let mut c = RefreshPlanCollector::new(0, true, false);
        assert!(c.accept(SegmentOutcome::Unmatched).is_continue());
        assert!(!c.matched_selection);
        assert!(c.accept(planned(4, 2, some_layout())).is_break());
        assert!(c.matched_selection);
        assert_eq!(collected_indices(&c), vec![(4, 0), (4, 1)]);

        // Matching segment with nothing to refresh or without paths: matched, no parts.
        for outcome in [planned(1, 0, None), planned(1, 2, None)] {
            let mut c = RefreshPlanCollector::new(0, true, false);
            assert!(c.accept(outcome).is_break());
            assert!(c.matched_selection);
            assert!(c.part_infos.is_empty());
        }

        // A segment selection matched up front stays matched.
        assert!(RefreshPlanCollector::new(0, false, true).matched_selection);
    }

    #[test]
    fn test_candidate_segments_borrow_locations() {
        let segments: Vec<Location> = (0..1000).map(|i| (format!("1/_sg/{i}.json"), 2)).collect();
        let first = candidate_segments(&segments, None).next().unwrap();
        assert_eq!(first.0, 0);
        assert!(
            std::ptr::eq(first.1, &segments[0]),
            "candidates must not copy locations"
        );
        assert_eq!(candidate_segments(&segments, None).count(), 1000);

        let only: Vec<_> = candidate_segments(&segments, Some("1/_sg/417.json")).collect();
        assert_eq!(only.len(), 1);
        assert_eq!(only[0].0, 417);
        assert!(std::ptr::eq(only[0].1, &segments[417]));
        assert_eq!(
            candidate_segments(&segments, Some("1/_sg/missing.json")).count(),
            0
        );
    }

    #[test]
    fn test_estimated_decoded_size_prefers_source_column_stats() {
        use databend_storages_common_table_meta::meta::ColumnStatistics;

        let mut bm = test_block_meta(None);
        bm.block_size = 1000;
        assert_eq!(estimated_decoded_size(&bm, &[3]), 1000);
        let mut stats = ColumnStatistics::new(
            databend_common_expression::Scalar::Null,
            databend_common_expression::Scalar::Null,
            0,
            400,
            None,
        );
        bm.col_stats.insert(3, stats.clone());
        stats.in_memory_size = 50;
        bm.col_stats.insert(4, stats);
        assert_eq!(estimated_decoded_size(&bm, &[3]), 400);
        assert_eq!(estimated_decoded_size(&bm, &[3, 4]), 450);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_decode_budget_bounds_concurrent_decoding() -> Result<()> {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;

        const MIB: usize = 1 << 20;
        let budget = Arc::new(DecodeBudget::new(64 * MIB));

        // Decodes run at once while they fit; live estimated bytes never exceed the budget.
        let peak_with = |sizes: Vec<usize>| {
            let budget = budget.clone();
            async move {
                let live = Arc::new(AtomicUsize::new(0));
                let peak = Arc::new(AtomicUsize::new(0));
                let running = Arc::new(AtomicUsize::new(0));
                let max_running = Arc::new(AtomicUsize::new(0));
                let mut handles = Vec::new();
                for size in sizes {
                    let (budget, live, peak, running, max_running) = (
                        budget.clone(),
                        live.clone(),
                        peak.clone(),
                        running.clone(),
                        max_running.clone(),
                    );
                    handles.push(databend_common_base::runtime::spawn(async move {
                        let _permit = budget.acquire(size).await.unwrap();
                        let charged = size.min(64 * MIB);
                        peak.fetch_max(
                            live.fetch_add(charged, Ordering::SeqCst) + charged,
                            Ordering::SeqCst,
                        );
                        max_running.fetch_max(
                            running.fetch_add(1, Ordering::SeqCst) + 1,
                            Ordering::SeqCst,
                        );
                        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                        running.fetch_sub(1, Ordering::SeqCst);
                        live.fetch_sub(charged, Ordering::SeqCst);
                    }));
                }
                for h in handles {
                    h.await.unwrap();
                }
                (
                    peak.load(Ordering::SeqCst),
                    max_running.load(Ordering::SeqCst),
                )
            }
        };

        // Small samples still decode in parallel.
        let (peak, running) = peak_with(vec![MIB; 16]).await;
        assert_eq!(running, 16);
        assert!(peak <= 64 * MIB);
        // Large samples are limited by the budget, not by the number of tasks.
        let (peak, running) = peak_with(vec![30 * MIB; 16]).await;
        assert_eq!(running, 2);
        assert!(peak <= 64 * MIB);
        // A sample larger than the whole budget decodes alone instead of waiting forever.
        let (_, running) = peak_with(vec![200 * MIB; 3]).await;
        assert_eq!(running, 1);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_planning_runtime_drop_does_not_wait_for_running_decode() -> Result<()> {
        use std::time::Duration;

        let runtime = PlanningRuntime(Some(Runtime::with_worker_threads(
            1,
            Some("test-planning-runtime".to_owned()),
        )?));
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let mut tasks = OrderedTasks::<()>::default();
        // A decode that does not yield for 2 s.
        tasks.push(runtime.spawn(async move {
            let _ = started_tx.send(());
            std::thread::sleep(Duration::from_secs(2));
            let _ = done_tx.send(());
            Ok(())
        }));
        started_rx.await.unwrap();

        // What a killed refresh does on return: abort the tasks, then drop the runtime.
        let start = Instant::now();
        drop(tasks);
        drop(runtime);
        assert!(
            start.elapsed() < Duration::from_millis(500),
            "returning waited {:?} for a running decode",
            start.elapsed()
        );
        // The decode still finishes, off the query task.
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
    async fn test_ordered_tasks_join_in_submission_order() -> Result<()> {
        let runtime = Runtime::with_worker_threads(4, Some("test-ordered-tasks".to_owned()))?;
        let mut tasks = OrderedTasks::default();
        // Earlier tasks finish last.
        for i in 0..4u64 {
            tasks.push(runtime.spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis((4 - i) * 30)).await;
                Ok(i)
            }));
        }
        let mut joined = Vec::new();
        while let Some(res) = tasks.next().await {
            joined.push(res?);
        }
        assert_eq!(joined, vec![0, 1, 2, 3]);
        assert_eq!(tasks.len(), 0);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_ordered_tasks_run_cpu_bound_work_in_parallel() -> Result<()> {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;
        use std::time::Duration;

        // Each task blocks its thread until all tasks have arrived. This only
        // completes if the tasks run on different threads at the same time.
        const N: usize = 4;
        let runtime = Runtime::with_worker_threads(N, Some("test-ordered-tasks".to_owned()))?;
        let arrived = Arc::new(AtomicUsize::new(0));
        let mut tasks = OrderedTasks::default();
        for _ in 0..N {
            let arrived = arrived.clone();
            tasks.push(runtime.spawn(async move {
                arrived.fetch_add(1, Ordering::SeqCst);
                let deadline = Instant::now() + Duration::from_secs(10);
                while arrived.load(Ordering::SeqCst) < N && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Ok(arrived.load(Ordering::SeqCst))
            }));
        }
        while let Some(seen) = tasks.next().await {
            assert_eq!(seen?, N, "planning tasks did not run concurrently");
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_ordered_tasks_abort_pending_on_drop() -> Result<()> {
        struct SendOnDrop(Option<std::sync::mpsc::Sender<()>>);
        impl Drop for SendOnDrop {
            fn drop(&mut self) {
                if let Some(tx) = self.0.take() {
                    let _ = tx.send(());
                }
            }
        }

        let runtime = Runtime::with_worker_threads(2, Some("test-ordered-tasks".to_owned()))?;
        let (tx, rx) = std::sync::mpsc::channel();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let mut tasks = OrderedTasks::<()>::default();
        tasks.push(runtime.spawn(async move {
            let _guard = SendOnDrop(Some(tx));
            let _ = started_tx.send(());
            std::future::pending::<()>().await;
            Ok(())
        }));
        started_rx.await.unwrap();
        drop(tasks);
        rx.recv_timeout(std::time::Duration::from_secs(10))
            .expect("pending planning task was not aborted");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_planning_panics_become_errors() -> Result<()> {
        let runtime = Runtime::with_worker_threads(1, Some("test-ordered-tasks".to_owned()))?;
        let mut tasks = OrderedTasks::<()>::default();
        // Caught on the worker thread, as every planning task is.
        tasks.push(runtime.spawn(catch_unwind(
            async { panic!("segment planning panicked") },
            "virtual column refresh segment planning panicked",
        )));
        // An uncaught panic still surfaces as an unwind error.
        tasks.push(runtime.spawn(async { panic!("uncaught") }));
        for _ in 0..2 {
            let err = tasks.next().await.unwrap().unwrap_err();
            assert_eq!(err.code(), ErrorCode::UNWIND_ERROR);
        }

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_ordered_tasks_stop_waiting_when_query_is_killed() -> Result<()> {
        struct SendOnDrop(Option<std::sync::mpsc::Sender<()>>);
        impl Drop for SendOnDrop {
            fn drop(&mut self) {
                if let Some(tx) = self.0.take() {
                    let _ = tx.send(());
                }
            }
        }

        let runtime = Runtime::with_worker_threads(2, Some("test-ordered-tasks".to_owned()))?;
        for notify_before in [false, true] {
            let abort = Arc::new(WatchNotify::new());
            let (tx, rx) = std::sync::mpsc::channel();
            let mut tasks = OrderedTasks::<()>::default();
            // A head-of-line segment that never finishes. The guard is dropped with
            // the task whether or not it was polled before being aborted.
            let guard = SendOnDrop(Some(tx));
            tasks.push(runtime.spawn(async move {
                let _guard = guard;
                std::future::pending::<()>().await;
                Ok(())
            }));
            if notify_before {
                abort.notify_waiters();
            } else {
                let abort = abort.clone();
                runtime.spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    abort.notify_waiters();
                });
            }
            let waited = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                tasks.next_unless_aborted(&abort),
            )
            .await
            .expect("killed query kept waiting on a planning task");
            assert_eq!(waited.unwrap_err().code(), ErrorCode::ABORTED_QUERY);
            drop(tasks);
            rx.recv_timeout(std::time::Duration::from_secs(10))
                .expect("planning task was not aborted");
        }

        // Without a kill it simply joins.
        let abort = WatchNotify::new();
        let mut tasks = OrderedTasks::default();
        tasks.push(runtime.spawn(async { Ok(7) }));
        assert_eq!(tasks.next_unless_aborted(&abort).await?, Some(7));
        assert_eq!(tasks.next_unless_aborted(&abort).await?, None);
        Ok(())
    }
}
