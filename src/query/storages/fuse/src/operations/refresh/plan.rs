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

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_ast::ast;
use databend_common_base::base::ProgressValues;
use databend_common_base::base::WatchNotify;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression as expr;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_meta_app::schema::TableIndex;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_sql::plans::RefreshComponentFilter;
use databend_common_sql::plans::RefreshSelection;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_index::INVERTED_INDEX_FILE_FORMAT_VERSION;
use databend_storages_common_io::ReadSettings;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::CompactSegmentInfo;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::meta::TableSnapshot;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::future::try_join_all;
use futures::stream::iter;
use parking_lot::Mutex;

use crate::FuseTable;
use crate::io::FuseCaches;
use crate::io::SegmentInfoReader;
use crate::io::VirtualColumnBuilder;
use crate::operations::BlockMetaIndex;
use crate::operations::MutationLogEntry;
use crate::operations::refresh::part::ComponentBlockCounts;
use crate::operations::refresh::part::UnifiedRefreshPartInfo;
use crate::operations::refresh::part::VirtualRefreshMode;
use crate::operations::refresh::part::estimate_block_weighted_bytes;
use crate::operations::stored_column::has_unmaterialized_stored_column_in_block;
use crate::operations::stored_column::secondary_coalesce_ids;
use crate::operations::stored_column::stored_sql;
use crate::operations::table_index::IndexPresence;
use crate::operations::table_index::IndexSpec;
use crate::operations::table_index::build_index_specs;
use crate::operations::table_index::load_existing_bloom_meta;
use crate::operations::table_index::load_existing_spatial_meta;
use crate::operations::table_index::needs_ngram_refresh;
use crate::operations::table_index::needs_spatial_refresh;
use crate::operations::virtual_column::MAX_PRESAMPLED_BYTES;
use crate::operations::virtual_column::PlannedVirtualColumnRefresh;
use crate::operations::virtual_column::PresampleCache;
use crate::operations::virtual_column::SampleBudget;
use crate::operations::virtual_column::SegmentPlanner;
use crate::operations::virtual_column::VirtualColumnRefreshPartInfo;
use crate::operations::virtual_column::catch_unwind;
use crate::operations::virtual_column::empty_virtual_paths_mutation;
use crate::operations::virtual_column::needs_sidecar_refresh;
use crate::operations::virtual_column::plan_refresh_virtual_column;
use crate::operations::virtual_column::planning_runtime;
use crate::operations::virtual_column::virtual_column_source_fields;
use crate::pruning::SegmentLocation;

struct AbortOnDropTask<T>(Option<tokio::task::JoinHandle<T>>);

impl<T> AbortOnDropTask<T> {
    async fn join(mut self) -> std::result::Result<T, tokio::task::JoinError> {
        let res = self.0.as_mut().unwrap().await;
        self.0 = None;
        res
    }
}

impl<T> Drop for AbortOnDropTask<T> {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

async fn await_unless_aborted<T>(
    abort_notify: &WatchNotify,
    fut: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    if abort_notify.has_notified() {
        return Err(ErrorCode::aborting().with_context("planning unified refresh"));
    }
    let notified = std::pin::pin!(abort_notify.notified());
    let fut = std::pin::pin!(fut);
    match futures::future::select(notified, fut).await {
        futures::future::Either::Left(((), _)) => {
            Err(ErrorCode::aborting().with_context("planning unified refresh"))
        }
        futures::future::Either::Right((res, _)) => res,
    }
}

#[derive(Clone, Debug)]
struct DeferredBlockCand {
    block_idx: usize,
    bm: Arc<BlockMeta>,
    stored_target_ids: Vec<ColumnId>,
    stored_coalesce_ids: Vec<ColumnId>,
    need_origin: bool,
    missing_indexes: Vec<u16>,
    needs_vc: bool,
    rewriting_variant: bool,
    deferred_strict_err: Option<ErrorCode>,
}

#[derive(Clone)]
struct DeferredSegmentPlan {
    seg_info: Arc<CompactSegmentInfo>,
    all_block_metas: Arc<Vec<Arc<BlockMeta>>>,
    cands: Vec<DeferredBlockCand>,
    matched_block_filter: bool,
    was_truncated_mid_seg: bool,
}

#[derive(Clone)]
enum DeferredSegmentEntry {
    Empty { matched_block_filter: bool },
    Dirty(DeferredSegmentPlan),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct DeferredPlanKey {
    stored_target_ids: Vec<ColumnId>,
    index_specs: Vec<(String, String, TableIndexType)>,
    vc_active: Option<bool>,
    vector_build_threshold: usize,
    change_tracking: bool,
    is_strict_index_only: bool,
    filter_key: Option<String>,
    block_filter: Option<String>,
}

#[derive(Default)]
struct DeferredRefreshPlanInner {
    key: Option<DeferredPlanKey>,
    segments: HashMap<Location, DeferredSegmentEntry>,
}

/// Retains pre-checked segment planning results across Cost-DRR / multi-quantum turns
/// on the same table so cold deferred segments are never re-fetched or re-checked.
#[derive(Clone, Default)]
pub struct DeferredRefreshPlanCache {
    inner: Arc<Mutex<DeferredRefreshPlanInner>>,
}

impl std::fmt::Debug for DeferredRefreshPlanCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let g = self.inner.lock();
        f.debug_struct("DeferredRefreshPlanCache")
            .field("has_key", &g.key.is_some())
            .field("segments", &g.segments.len())
            .finish()
    }
}

impl DeferredRefreshPlanCache {
    pub fn clear(&self) {
        let mut g = self.inner.lock();
        g.key = None;
        g.segments.clear();
    }

    fn prepare(&self, key: DeferredPlanKey) {
        let mut g = self.inner.lock();
        if g.key.as_ref() != Some(&key) {
            g.key = Some(key);
            g.segments.clear();
        }
    }

    fn contains(&self, loc: &Location) -> bool {
        self.inner.lock().segments.contains_key(loc)
    }

    /// Returns `Some(Empty)` without removing (since immutable clean/pruned segments stay empty
    /// for all remaining quanta under `key`), or removes and returns `Some(Dirty(plan))`.
    fn inspect_or_take_dirty(&self, loc: &Location) -> Option<DeferredSegmentEntry> {
        let mut g = self.inner.lock();
        match g.segments.get(loc)? {
            DeferredSegmentEntry::Empty {
                matched_block_filter,
            } => Some(DeferredSegmentEntry::Empty {
                matched_block_filter: *matched_block_filter,
            }),
            DeferredSegmentEntry::Dirty(_) => g.segments.remove(loc),
        }
    }

    fn insert_empty(&self, loc: Location, matched_block_filter: bool) {
        self.inner
            .lock()
            .segments
            .insert(loc, DeferredSegmentEntry::Empty {
                matched_block_filter,
            });
    }

    fn insert_dirty(&self, loc: Location, plan: DeferredSegmentPlan) {
        self.inner
            .lock()
            .segments
            .insert(loc, DeferredSegmentEntry::Dirty(plan));
    }
}

/// Scheduling window and cursor constraints for one refresh quantum.
#[derive(Clone, Copy, Debug, Default)]
pub struct RefreshPlanBudget<'a> {
    /// Explicit SQL `LIMIT <n>` in blocks.
    pub user_block_limit: Option<u64>,
    /// Optional Cost-DRR quantum budget in weighted bytes (whole-segment aligned).
    pub quantum_weighted_bytes: Option<u64>,
    /// Segments already verified clean in earlier waves on this table.
    pub skip_segments: Option<&'a HashSet<Location>>,
    /// Baseline segment set captured at wave start to prevent hot-INSERT livelock.
    pub baseline_segments: Option<&'a HashSet<Location>>,
    /// Cross-quantum cache of pre-checked deferred segment plans for this table.
    pub deferred_cache: Option<&'a DeferredRefreshPlanCache>,
    /// Whether stored computed columns are permitted in `RefreshComponentFilter::All`.
    pub allow_stored_in_all: bool,
    /// Whether virtual columns are permitted in `RefreshComponentFilter::All` (`SUPER` / owner).
    pub allow_virtual_in_all: bool,
}

/// Planned single-pass refresh quantum ready for `RefreshSource -> CommitSink`.
pub struct PlannedUnifiedRefresh {
    pub snapshot: Arc<TableSnapshot>,
    pub parts: Partitions,
    pub active_indexes: Vec<TableIndex>,
    pub expected_stored_columns: Vec<(ColumnId, String)>,
    pub segment_layouts: HashMap<usize, Arc<VirtualColumnLayout>>,
    pub presampled_blocks: Arc<Mutex<HashMap<String, DataBlock>>>,
    pub pre_resolved_mutations: Vec<MutationLogEntry>,
    /// Per-segment count of sampled pathless blocks bypassed within mixed VC segments
    /// on legacy `REFRESH VIRTUAL COLUMN` runs.
    pub bypassed_vc_blocks_by_segment: HashMap<usize, u64>,
    pub table_meta_timestamps: TableMetaTimestamps,
    pub refreshed_blocks: u64,
    pub counts: ComponentBlockCounts,
    pub planned_weighted_bytes: u64,
    /// Segments scanned during this planning call that had zero dirty blocks across all components.
    pub newly_clean_segments: Vec<Location>,
    /// Base segment index whose dirty candidates were truncated mid-segment by `user_block_limit`.
    pub truncated_segment_idx: Option<usize>,
    /// True if no remaining dirty segments in the candidate snapshot were deferred by budget/limit.
    pub exhausted_snapshot: bool,
    /// Number of candidate index objects inspected via `IndexPresence` during this planning call.
    pub presence_checked_files: usize,
}

fn unscheduled_stored_column_for_index<'a>(
    table_schema: &'a expr::TableSchema,
    bm: &BlockMeta,
    spec: &IndexSpec,
    stored_target_ids: &[ColumnId],
) -> (bool, Option<&'a str>) {
    let mut unmat_not_scheduled = None;
    let mut on_stored_col = false;
    for &col_id in &spec.index.column_ids {
        if let Some(f) = table_schema
            .fields()
            .iter()
            .find(|f| f.column_id() == col_id)
            && has_unmaterialized_stored_column_in_block(bm, f)
        {
            on_stored_col = true;
            if !stored_target_ids.contains(&col_id) {
                unmat_not_scheduled = Some(f.name().as_str());
            }
        }
    }
    (on_stored_col, unmat_not_scheduled)
}

fn convert_ast_index_type(ty: ast::TableIndexType) -> TableIndexType {
    match ty {
        ast::TableIndexType::Inverted => TableIndexType::Inverted,
        ast::TableIndexType::Ngram => TableIndexType::Ngram,
        ast::TableIndexType::Vector => TableIndexType::Vector,
        ast::TableIndexType::Spatial => TableIndexType::Spatial,
    }
}

fn resolve_stored_targets(
    table: &FuseTable,
    component: &RefreshComponentFilter,
    allow_stored_in_all: bool,
) -> Result<Vec<TableField>> {
    let schema = table.schema_with_stream();
    match component {
        RefreshComponentFilter::All => {
            if !allow_stored_in_all
                || !table.storage_format_as_parquet()
                || table.is_column_oriented()
            {
                return Ok(Vec::new());
            }
            Ok(schema
                .fields()
                .iter()
                .filter(|f| stored_sql(f).is_some())
                .cloned()
                .collect())
        }
        RefreshComponentFilter::StoredColumns { columns } => {
            if !table.storage_format_as_parquet() || table.is_column_oriented() {
                return Err(ErrorCode::Unimplemented(
                    "REFRESH STORED COLUMN is only supported on Parquet Fuse tables",
                ));
            }
            if columns.is_empty() {
                Ok(schema
                    .fields()
                    .iter()
                    .filter(|f| stored_sql(f).is_some())
                    .cloned()
                    .collect())
            } else {
                let mut seen = HashSet::new();
                let mut out = Vec::with_capacity(columns.len());
                for name in columns {
                    let f = schema.field_with_name(name).map_err(|_| {
                        ErrorCode::UnknownColumn(format!("Column '{name}' does not exist"))
                    })?;
                    if stored_sql(f).is_none() {
                        return Err(ErrorCode::BadArguments(format!(
                            "Column '{}' is not a stored computed column",
                            f.name()
                        )));
                    }
                    if seen.insert(f.column_id()) {
                        out.push(f.clone());
                    }
                }
                Ok(out)
            }
        }
        _ => Ok(Vec::new()),
    }
}

fn resolve_index_specs(
    table: &FuseTable,
    component: &RefreshComponentFilter,
) -> Result<Vec<Arc<IndexSpec>>> {
    let table_meta = &table.get_table_info().meta;
    let table_schema = &table_meta.schema;
    match component {
        RefreshComponentFilter::All => {
            let names: Vec<String> = table_meta
                .indexes
                .values()
                .filter(|idx| {
                    matches!(
                        idx.index_type,
                        TableIndexType::Inverted
                            | TableIndexType::Vector
                            | TableIndexType::Ngram
                            | TableIndexType::Spatial
                    ) && idx
                        .column_ids
                        .iter()
                        .all(|col_id| table_schema.fields.iter().any(|f| f.column_id == *col_id))
                })
                .map(|idx| idx.name.clone())
                .collect();
            if names.is_empty() {
                Ok(Vec::new())
            } else {
                build_index_specs(table, &names, false)
            }
        }
        RefreshComponentFilter::Indexes {
            names,
            expected_type,
            ..
        } => {
            if names.is_empty() {
                let all_names: Vec<String> = table_meta
                    .indexes
                    .values()
                    .filter(|idx| {
                        matches!(
                            idx.index_type,
                            TableIndexType::Inverted
                                | TableIndexType::Vector
                                | TableIndexType::Ngram
                                | TableIndexType::Spatial
                        )
                    })
                    .map(|idx| idx.name.clone())
                    .collect();
                for name in &all_names {
                    let idx = &table_meta.indexes[name];
                    let valid_cols = idx
                        .column_ids
                        .iter()
                        .all(|col_id| table_schema.fields.iter().any(|f| f.column_id == *col_id));
                    if !valid_cols {
                        return Err(ErrorCode::RefreshIndexError(format!(
                            "Index {name} is invalid"
                        )));
                    }
                }
                if all_names.is_empty() {
                    Ok(Vec::new())
                } else {
                    build_index_specs(table, &all_names, false)
                }
            } else {
                for index_name in names {
                    let Some(index) = table_meta.indexes.get(index_name) else {
                        return match expected_type {
                            Some(ty) => Err(ErrorCode::RefreshIndexError(format!(
                                "{ty} index {index_name} does not exist"
                            ))),
                            None => Err(ErrorCode::RefreshIndexError(format!(
                                "Index {index_name} does not exist"
                            ))),
                        };
                    };
                    if index.index_type == TableIndexType::Bloom {
                        return Err(ErrorCode::RefreshIndexError(format!(
                            "BLOOM index {index_name} is not supported by this release and cannot be refreshed"
                        )));
                    }
                    if let Some(exp_ast) = expected_type {
                        let exp = convert_ast_index_type(*exp_ast);
                        if index.index_type != exp {
                            return Err(ErrorCode::RefreshIndexError(format!(
                                "Index {index_name} is not a {exp} index"
                            )));
                        }
                    }
                    let valid_columns = index
                        .column_ids
                        .iter()
                        .all(|col_id| table_schema.fields.iter().any(|f| f.column_id == *col_id));
                    if !valid_columns {
                        return match expected_type {
                            Some(ty) => Err(ErrorCode::RefreshIndexError(format!(
                                "{ty} index {index_name} is invalid"
                            ))),
                            None => Err(ErrorCode::RefreshIndexError(format!(
                                "Index {index_name} is invalid"
                            ))),
                        };
                    }
                }
                build_index_specs(table, names, false)
            }
        }
        _ => Ok(Vec::new()),
    }
}

/// Plans one unified refresh quantum across Stored Columns, Table Indexes, and Virtual Columns.
#[async_backtrace::framed]
pub async fn plan_unified_refresh(
    ctx: Arc<dyn TableContext>,
    table: &FuseTable,
    component: &RefreshComponentFilter,
    push_down: Option<PushDownInfo>,
    location_selection: Option<RefreshSelection>,
    budget: RefreshPlanBudget<'_>,
) -> Result<Option<PlannedUnifiedRefresh>> {
    // Fast-delegate pure VirtualColumns refresh (without predicate pushdown or Cost-DRR quantum)
    // to `plan_refresh_virtual_column` so every legacy segment-granular LIMIT and pathless-segment
    // contract is preserved verbatim, then normalize into `UnifiedRefreshPartInfo` for execution.
    if let RefreshComponentFilter::VirtualColumns { overwrite } = component
        && push_down.is_none()
        && budget.quantum_weighted_bytes.is_none()
    {
        if budget.user_block_limit == Some(0) {
            if !table.enable_virtual_column() {
                return Err(ErrorCode::VirtualColumnError(
                    "Virtual column write is disabled for table, set table option enable_virtual_column=true first",
                ));
            }
            return Ok(None);
        }
        let Some(PlannedVirtualColumnRefresh {
            snapshot,
            parts,
            segment_layouts,
            presampled_blocks,
            empty_path_mutations,
            bypassed_blocks_by_segment,
            refreshed_blocks,
        }) = plan_refresh_virtual_column(
            ctx.clone(),
            table,
            budget.user_block_limit,
            *overwrite,
            location_selection,
            budget.skip_segments,
            budget.baseline_segments,
        )
        .await?
        else {
            return Ok(None);
        };
        let table_meta_timestamps = ctx.get_table_meta_timestamps(table, Some(snapshot.clone()))?;
        let mut unified_parts = Vec::with_capacity(parts.len());
        let mut counts = ComponentBlockCounts::default();
        let mut weighted = 0u64;
        for p in &parts.partitions {
            let vc = VirtualColumnRefreshPartInfo::from_part(p)?;
            counts.record(false, false, true);
            let up = UnifiedRefreshPartInfo {
                index: vc.index.clone(),
                block_meta: vc.block_meta.clone(),
                stored_target_column_ids: Vec::new(),
                stored_coalesce_column_ids: Vec::new(),
                materialize_stream_origin: false,
                missing_indexes: Vec::new(),
                virtual_mode: VirtualRefreshMode::BuildSidecar,
            };
            weighted = weighted.saturating_add(up.weighted_cost_bytes());
            unified_parts.push(up.create());
        }
        if unified_parts.is_empty() && !empty_path_mutations.is_empty() {
            counts.virtual_blocks += empty_path_mutations.len() as u64;
        }
        return Ok(Some(PlannedUnifiedRefresh {
            snapshot,
            parts: Partitions::create(PartitionsShuffleKind::Mod, unified_parts),
            active_indexes: Vec::new(),
            expected_stored_columns: Vec::new(),
            segment_layouts,
            presampled_blocks,
            pre_resolved_mutations: empty_path_mutations,
            bypassed_vc_blocks_by_segment: bypassed_blocks_by_segment,
            table_meta_timestamps,
            refreshed_blocks,
            counts,
            planned_weighted_bytes: weighted,
            newly_clean_segments: Vec::new(),
            truncated_segment_idx: None,
            exhausted_snapshot: budget.user_block_limit.is_none(),
            presence_checked_files: 0,
        }));
    }

    // 1. Eagerly validate component definitions (runs even when LIMIT 0).
    let stored_targets = resolve_stored_targets(table, component, budget.allow_stored_in_all)?;
    let index_specs = resolve_index_specs(table, component)?;
    if let RefreshComponentFilter::Indexes {
        segment_locs: Some(locs),
        ..
    } = component
        && locs.is_empty()
    {
        return Ok(None);
    }

    let vc_overwrite = match component {
        RefreshComponentFilter::VirtualColumns { overwrite } => {
            if !table.enable_virtual_column() {
                return Err(ErrorCode::VirtualColumnError(
                    "Virtual column write is disabled for table, set table option enable_virtual_column=true first",
                ));
            }
            Some(*overwrite)
        }
        RefreshComponentFilter::All => (budget.allow_virtual_in_all
            && table.enable_virtual_column())
        .then_some(false)
        .filter(|_| table.storage_format_as_parquet() && !table.is_column_oriented()),
        _ => None,
    };

    if budget.user_block_limit == Some(0) {
        return Ok(None);
    }

    let policy = CachePolicy::READ_ONLY.at_most(ctx.cache_policy());
    let Some(snapshot) = table.read_table_snapshot_with_policy(policy).await? else {
        if let (RefreshComponentFilter::VirtualColumns { .. }, Some(sel)) =
            (component, location_selection.as_ref())
        {
            let msg = match sel {
                RefreshSelection::SegmentLocation(l) => format!("segment_location '{l}' not found"),
                RefreshSelection::BlockLocation(l) => format!("block_location '{l}' not found"),
            };
            return Err(ErrorCode::VirtualColumnError(msg));
        }
        return Ok(None);
    };

    let table_schema = table.schema();
    let (vc_source_schema, vc_field_indices) = virtual_column_source_fields(&table_schema);
    let vc_active = match (component, vc_overwrite) {
        (RefreshComponentFilter::VirtualColumns { .. }, Some(ov)) => {
            if vc_field_indices.is_empty() {
                return Err(ErrorCode::VirtualColumnError(
                    "Virtual column only support variant type, but this table don't have variant type fields",
                ));
            }
            let _ = VirtualColumnBuilder::try_create(
                vc_source_schema.clone(),
                table.virtual_column_layout_policy(),
            )?;
            Some(ov)
        }
        (_, Some(ov)) if !vc_field_indices.is_empty() => VirtualColumnBuilder::try_create(
            vc_source_schema.clone(),
            table.virtual_column_layout_policy(),
        )
        .ok()
        .map(|_| ov),
        _ => None,
    };

    let snapshot_location = table
        .meta_location_generator()
        .gen_snapshot_location(&snapshot.snapshot_id, snapshot.format_version)?;

    if stored_targets.is_empty() && index_specs.is_empty() && vc_active.is_none() {
        return Ok(None);
    }
    if snapshot.segments.is_empty() {
        if let Some(sel) = location_selection.as_ref() {
            let msg = match sel {
                RefreshSelection::SegmentLocation(l) => format!("segment_location '{l}' not found"),
                RefreshSelection::BlockLocation(l) => format!("block_location '{l}' not found"),
            };
            return Err(match component {
                RefreshComponentFilter::VirtualColumns { .. } => ErrorCode::VirtualColumnError(msg),
                _ => ErrorCode::BadArguments(msg),
            });
        }
        return Ok(None);
    }

    // 2. Filter candidate segments in newest-first snapshot order (`snapshot.segments[0..]`).
    let (seg_filter, blk_filter) = match &location_selection {
        Some(RefreshSelection::SegmentLocation(l)) => (Some(l.as_str()), None),
        Some(RefreshSelection::BlockLocation(l)) => (None, Some(l.as_str())),
        None => (None, None),
    };
    let explicit_index_seg_set: Option<HashSet<Location>> = match component {
        RefreshComponentFilter::Indexes {
            segment_locs: Some(locs),
            ..
        } => Some(locs.iter().cloned().collect()),
        _ => None,
    };

    let mut matched_segment_filter = false;
    let mut candidate_segments: Vec<(usize, Location)> = Vec::new();
    for (seg_idx, loc) in snapshot.segments.iter().enumerate() {
        if let Some(target_seg) = seg_filter {
            if loc.0 != target_seg {
                continue;
            }
            matched_segment_filter = true;
        }
        if let Some(set) = &explicit_index_seg_set
            && !set.contains(loc)
        {
            continue;
        }
        if let Some(base) = budget.baseline_segments
            && !base.contains(loc)
        {
            continue;
        }
        if let Some(skip) = budget.skip_segments
            && skip.contains(loc)
        {
            continue;
        }
        candidate_segments.push((seg_idx, loc.clone()));
    }
    if let Some(target_seg) = seg_filter
        && !matched_segment_filter
    {
        let msg = format!("segment_location '{target_seg}' not found");
        return Err(match component {
            RefreshComponentFilter::VirtualColumns { .. } => ErrorCode::VirtualColumnError(msg),
            _ => ErrorCode::BadArguments(msg),
        });
    }
    if candidate_segments.is_empty() {
        return Ok(None);
    }

    // 3. Prepare shared metadata readers, index presence checker, optional pruner, and VC segment planner.
    let schema_with_stream = table.schema_with_stream();
    let operator = table.get_operator();
    let segment_reader = SegmentInfoReader::new(operator.clone(), table_schema.clone());
    let file_owner = table.file_owner();
    let seg_cache = FuseCaches::instance().segments.with_policy(policy);
    let check_policy = ctx.cache_policy();
    let max_threads = (ctx.get_settings().get_max_threads()? as usize).max(1);
    let io_concurrency = (max_threads * 4).clamp(32, 128);
    let vector_build_threshold = ctx.get_settings().get_vector_index_build_threshold()? as usize;
    let thresholds = table.get_block_thresholds();
    let change_tracking = table.change_tracking_enabled();
    let is_strict_index_only = matches!(component, RefreshComponentFilter::Indexes { .. });

    let user_limit = budget
        .user_block_limit
        .map_or(usize::MAX, |n| usize::try_from(n).unwrap_or(usize::MAX));
    let expected_checks = if user_limit < usize::MAX {
        user_limit.max(1)
    } else {
        (snapshot.summary.block_count as usize).max(1)
    };
    let max_list_entries = expected_checks.saturating_mul(8).clamp(4_096, 1_000_000);
    let mut presence = IndexPresence::new(operator.clone(), Some(ctx.clone()), max_list_entries);
    let check_bloom = index_specs
        .iter()
        .any(|s| s.index.index_type == TableIndexType::Ngram);
    let check_spatial = index_specs
        .iter()
        .any(|s| s.index.index_type == TableIndexType::Spatial);

    let filter_key = push_down.as_ref().map(|p| format!("{p:?}"));
    if let Some(cache) = budget.deferred_cache {
        cache.prepare(DeferredPlanKey {
            stored_target_ids: stored_targets.iter().map(TableField::column_id).collect(),
            index_specs: index_specs
                .iter()
                .map(|s| {
                    (
                        s.index.name.clone(),
                        s.index.version.clone(),
                        s.index.index_type.clone(),
                    )
                })
                .collect(),
            vc_active,
            vector_build_threshold,
            change_tracking,
            is_strict_index_only,
            filter_key,
            block_filter: blk_filter.map(ToOwned::to_owned),
        });
    }

    let mut pruner = if push_down.is_some() {
        Some(table.build_fuse_pruner(
            ctx.clone(),
            push_down,
            schema_with_stream.clone(),
            operator.clone(),
        )?)
    } else {
        None
    };

    let has_stored_variant = stored_targets
        .iter()
        .any(|f| f.data_type().remove_nullable() == TableDataType::Variant);
    let vc_source_id_set: HashSet<ColumnId> = vc_source_schema
        .fields()
        .iter()
        .map(|f| f.column_id)
        .collect();
    let vc_planner = if let Some(ov) = vc_active {
        let source_column_ids = vc_source_id_set.iter().copied().collect();
        Some(Arc::new(SegmentPlanner {
            operator: operator.clone(),
            table_schema: table_schema.clone(),
            file_owner: file_owner.clone(),
            cache_policy: policy,
            source_schema: vc_source_schema,
            layout_policy: table.virtual_column_layout_policy(),
            reader: Mutex::new(None),
            ctx: ctx.clone(),
            reader_schema: schema_with_stream.clone(),
            field_indices: vc_field_indices,
            read_settings: ReadSettings::from_ctx(&ctx)?,
            storage_format: table.get_write_settings().storage_format,
            source_column_ids,
            overwrite: ov || has_stored_variant,
            sample_budget: SampleBudget::for_query(
                ctx.get_settings().get_max_query_memory_usage()?,
            ),
            presample: Mutex::new(PresampleCache::new(MAX_PRESAMPLED_BYTES)),
        }))
    } else {
        None
    };

    // 4. Windowed segment metadata scan (single pass per segment across all 3 components!).
    let seg_batch_size = if user_limit < usize::MAX {
        user_limit.div_ceil(8).clamp(1, max_threads.clamp(1, 16))
    } else if budget.quantum_weighted_bytes.is_some() {
        max_threads.clamp(4, 32)
    } else {
        (max_threads * 2).clamp(16, 64)
    };

    let mut parts: Vec<PartInfoPtr> = Vec::new();
    let mut pre_resolved_mutations: Vec<MutationLogEntry> = Vec::new();
    let mut segment_layouts: HashMap<usize, Arc<VirtualColumnLayout>> = HashMap::new();
    let mut bypassed_progress = ProgressValues::default();
    let mut touched_stored_ids: HashSet<ColumnId> = HashSet::new();
    let mut touched_index_slots: BTreeSet<u16> = BTreeSet::new();
    let mut counts = ComponentBlockCounts::default();
    let mut planned_weighted_bytes = 0u64;
    let mut newly_clean_segments: Vec<Location> = Vec::new();
    let mut truncated_segment_idx: Option<usize> = None;
    let mut matched_block_filter = false;
    let mut exhausted_snapshot = true;
    let mut presence_checked_files = 0usize;
    let mut offset = 0usize;

    'seg_batches: while offset < candidate_segments.len() {
        ctx.check_aborting()
            .map_err(|e| e.with_context("planning unified refresh"))?;
        if ctx.get_abort_notify().has_notified() {
            return Err(ErrorCode::aborting().with_context("planning unified refresh"));
        }
        let remaining_limit =
            (user_limit < usize::MAX).then(|| user_limit.saturating_sub(parts.len()));
        if remaining_limit == Some(0) {
            exhausted_snapshot = false;
            break;
        }

        let mut accepted_segments: Vec<(usize, Location, DeferredSegmentPlan)> = Vec::new();
        let mut est_running_weight = planned_weighted_bytes;
        let mut hit_quantum_cap = false;
        let mut accepted_guaranteed_blocks = 0usize;

        // 4a. Drain contiguous pre-checked deferred segments before issuing any S3 reads.
        if let Some(cache) = budget.deferred_cache {
            while offset < candidate_segments.len() {
                let (seg_idx, seg_loc) = &candidate_segments[offset];
                let Some(entry) = cache.inspect_or_take_dirty(seg_loc) else {
                    break;
                };
                match entry {
                    DeferredSegmentEntry::Empty {
                        matched_block_filter: seg_matched,
                    } => {
                        if seg_matched {
                            matched_block_filter = true;
                        }
                        if pruner.is_none() && blk_filter.is_none() {
                            newly_clean_segments.push(seg_loc.clone());
                        }
                        offset += 1;
                    }
                    DeferredSegmentEntry::Dirty(cached) => {
                        if cached.matched_block_filter {
                            matched_block_filter = true;
                        }
                        let seg_est_weight = cached.cands.iter().fold(0u64, |acc, c| {
                            acc.saturating_add(estimate_block_weighted_bytes(
                                c.bm.file_size,
                                !c.stored_target_ids.is_empty(),
                                c.missing_indexes.len(),
                                c.needs_vc,
                            ))
                        });
                        if let Some(max_weight) = budget.quantum_weighted_bytes
                            && (!parts.is_empty()
                                || !pre_resolved_mutations.is_empty()
                                || !accepted_segments.is_empty())
                            && est_running_weight.saturating_add(seg_est_weight) > max_weight
                        {
                            cache.insert_dirty(seg_loc.clone(), cached);
                            exhausted_snapshot = false;
                            hit_quantum_cap = true;
                            break;
                        }
                        offset += 1;
                        est_running_weight = est_running_weight.saturating_add(seg_est_weight);
                        accepted_guaranteed_blocks += cached
                            .cands
                            .iter()
                            .filter(|c| {
                                !c.stored_target_ids.is_empty() || !c.missing_indexes.is_empty()
                            })
                            .count();
                        accepted_segments.push((*seg_idx, seg_loc.clone(), cached));
                        if remaining_limit.is_some_and(|rem| accepted_guaranteed_blocks >= rem) {
                            if offset < candidate_segments.len() {
                                exhausted_snapshot = false;
                            }
                            break;
                        }
                        if budget
                            .quantum_weighted_bytes
                            .is_some_and(|max_w| est_running_weight >= max_w)
                            && offset < candidate_segments.len()
                        {
                            exhausted_snapshot = false;
                            hit_quantum_cap = true;
                            break;
                        }
                    }
                }
            }
        }

        let need_s3_batch = !hit_quantum_cap
            && offset < candidate_segments.len()
            && remaining_limit.is_none_or(|rem| accepted_guaranteed_blocks < rem);

        if need_s3_batch {
            let remaining_after_cached =
                remaining_limit.map(|rem| rem.saturating_sub(accepted_guaranteed_blocks));
            let batch_start = offset;
            let max_end = (offset + seg_batch_size).min(candidate_segments.len());
            let mut end = offset + 1;
            while end < max_end {
                if budget
                    .deferred_cache
                    .is_some_and(|c| c.contains(&candidate_segments[end].1))
                {
                    break;
                }
                end += 1;
            }
            let batch = &candidate_segments[batch_start..end];
            offset = end;

            struct LoadedBatchSegment {
                pos_in_batch: usize,
                seg_idx: usize,
                seg_loc: Location,
                seg_info: Arc<CompactSegmentInfo>,
                all_block_metas: Arc<Vec<Arc<BlockMeta>>>,
                pruned_blocks: Option<Vec<(usize, Arc<BlockMeta>)>>,
            }

            // Load and (when `WHERE` is present) prune segments in a single metadata pass:
            // segment-level pruning rejects non-matching segments before decoding `BlockMeta`s,
            // and surviving segments reuse their already-loaded `CompactSegmentInfo` + `BlockMeta`s.
            let mut loaded_segments: Vec<LoadedBatchSegment> = if let Some(pruner) = pruner.as_mut()
            {
                let seg_locs = batch
                    .iter()
                    .map(|(segment_idx, loc)| SegmentLocation {
                        segment_idx: *segment_idx,
                        location: loc.clone(),
                        snapshot_loc: Some(snapshot_location.clone()),
                    })
                    .collect();
                let surviving = pruner.refresh_pruning(seg_locs, policy).await?;
                surviving
                    .into_iter()
                    .map(|seg| {
                        let seg_idx = seg.location.segment_idx;
                        let pos_in_batch = batch
                            .binary_search_by_key(&seg_idx, |(idx, _)| *idx)
                            .unwrap_or(0);
                        let pruned_blocks = seg
                            .surviving_blocks
                            .into_iter()
                            .map(|(idx, bm)| (idx.block_idx, bm))
                            .collect();
                        LoadedBatchSegment {
                            pos_in_batch,
                            seg_idx,
                            seg_loc: seg.location.location,
                            seg_info: seg.segment_info,
                            all_block_metas: seg.all_block_metas,
                            pruned_blocks: Some(pruned_blocks),
                        }
                    })
                    .collect()
            } else {
                try_join_all(
                    batch
                        .iter()
                        .enumerate()
                        .map(|(pos_in_batch, (seg_idx, loc))| {
                            let (seg_cache, file_owner, segment_reader) = (
                                seg_cache.clone(),
                                file_owner.clone(),
                                segment_reader.clone(),
                            );
                            async move {
                                let seg_info = seg_cache
                                    .get_for_table(&file_owner, &segment_reader, loc)
                                    .await?;
                                let all_block_metas =
                                    seg_cache.block_metas(&loc.0, || seg_info.block_metas())?;
                                Ok::<_, ErrorCode>(LoadedBatchSegment {
                                    pos_in_batch,
                                    seg_idx: *seg_idx,
                                    seg_loc: loc.clone(),
                                    seg_info,
                                    all_block_metas,
                                    pruned_blocks: None,
                                })
                            }
                        }),
                )
                .await?
            };

            let mut cands: Vec<(usize, DeferredBlockCand)> = Vec::new();
            let mut file_checks: Vec<(usize, u16, String, u64)> = Vec::new();
            let mut seg_matched_blk = vec![false; loaded_segments.len()];
            let mut guaranteed = 0usize;
            let mut limit_stopped_at_seg: Option<usize> = None;
            let mut limit_stopped_mid_seg = false;

            'scan_batch: for (seg_pos_in_batch, loaded) in loaded_segments.iter().enumerate() {
                let mut block_iter_pruned;
                let mut block_iter_all;
                let blocks: &mut dyn Iterator<Item = (usize, &Arc<BlockMeta>)> =
                    if let Some(pruned) = &loaded.pruned_blocks {
                        block_iter_pruned = pruned.iter().map(|(idx, bm)| (*idx, bm));
                        &mut block_iter_pruned
                    } else {
                        block_iter_all = loaded.all_block_metas.iter().enumerate();
                        &mut block_iter_all
                    };

                while let Some((block_idx, bm)) = blocks.next() {
                    if let Some(target_blk) = blk_filter {
                        let hit = bm.location.0 == target_blk
                            || bm.data_files().iter().any(|f| f.location == target_blk);
                        if !hit {
                            continue;
                        }
                        matched_block_filter = true;
                        seg_matched_blk[seg_pos_in_batch] = true;
                    }

                    // (a) Stored columns check (including secondary column-group coalesces of VARIANT columns).
                    let mut stored_target_ids = Vec::new();
                    let mut rewriting_variant = false;
                    for f in &stored_targets {
                        if has_unmaterialized_stored_column_in_block(bm, f) {
                            stored_target_ids.push(f.column_id());
                            if vc_source_id_set.contains(&f.column_id()) {
                                rewriting_variant = true;
                            }
                        }
                    }
                    let (stored_coalesce_ids, need_origin) = if stored_target_ids.is_empty() {
                        (Vec::new(), false)
                    } else {
                        let coal =
                            secondary_coalesce_ids(&schema_with_stream, bm, &stored_target_ids);
                        if coal.iter().any(|id| vc_source_id_set.contains(id)) {
                            rewriting_variant = true;
                        }
                        let orig = change_tracking
                            && bm
                                .col_stats
                                .get(&expr::ORIGIN_VERSION_COLUMN_ID)
                                .is_none_or(|s| s.null_count > 0);
                        (coal, orig)
                    };

                    // (b) In-memory Inverted / Vector index metadata check.
                    let slot = cands.len();
                    let mut missing_indexes = Vec::new();
                    for (spec_idx, spec) in index_specs.iter().enumerate() {
                        let check = match spec.index.index_type {
                            TableIndexType::Inverted => {
                                bm.inverted_index_meta(&spec.index.name).filter(|m| {
                                    !m.location.0.is_empty()
                                        && m.index_version == spec.index.version
                                        && m.location.1 == INVERTED_INDEX_FILE_FORMAT_VERSION
                                })
                            }
                            TableIndexType::Vector => {
                                if !thresholds.should_build_vector_index(
                                    vector_build_threshold,
                                    bm.row_count as usize,
                                    bm.block_size as usize,
                                    bm.file_size as usize,
                                ) {
                                    continue;
                                }
                                bm.vector_index_meta(&spec.index.name)
                                    .filter(|m| m.index_version == spec.index.version)
                            }
                            _ => continue,
                        };
                        match check {
                            Some(m) => file_checks.push((
                                slot,
                                spec_idx as u16,
                                m.location.0.clone(),
                                m.size,
                            )),
                            None => missing_indexes.push(spec_idx as u16),
                        }
                    }

                    // (c) Virtual column metadata check (including S1/Sidecar -> dirty when any VARIANT is materialized or coalesced!).
                    let needs_vc = vc_active
                        .is_some_and(|ov| needs_sidecar_refresh(bm, ov || rewriting_variant));

                    let is_guaranteed = !stored_target_ids.is_empty()
                        || missing_indexes.iter().any(|&spec_idx| {
                            is_strict_index_only
                                || unscheduled_stored_column_for_index(
                                    &table_schema,
                                    bm,
                                    &index_specs[spec_idx as usize],
                                    &stored_target_ids,
                                )
                                .1
                                .is_none()
                        });

                    cands.push((seg_pos_in_batch, DeferredBlockCand {
                        block_idx,
                        bm: bm.clone(),
                        stored_target_ids,
                        stored_coalesce_ids,
                        need_origin,
                        missing_indexes,
                        needs_vc,
                        rewriting_variant,
                        deferred_strict_err: None,
                    }));

                    // Stop collecting trailing candidates (and their S3 `stat`/footer checks) once
                    // enough in-memory guaranteed-dirty worker blocks already satisfy `LIMIT`.
                    if is_guaranteed {
                        guaranteed += 1;
                        if remaining_after_cached.is_some_and(|rem| guaranteed >= rem) {
                            exhausted_snapshot = false;
                            limit_stopped_at_seg = Some(seg_pos_in_batch);
                            limit_stopped_mid_seg = blocks.next().is_some();
                            break 'scan_batch;
                        }
                    }
                }
            }
            if let Some(last_seg_pos) = limit_stopped_at_seg {
                loaded_segments.truncate(last_seg_pos + 1);
                seg_matched_blk.truncate(last_seg_pos + 1);
            }

            let scanned_batch_end = match limit_stopped_at_seg {
                Some(last_pos) => loaded_segments[last_pos].pos_in_batch + 1,
                None => batch.len(),
            };
            if pruner.is_some()
                && let Some(cache) = budget.deferred_cache
            {
                let mut present = vec![false; scanned_batch_end];
                for loaded in &loaded_segments {
                    if loaded.pos_in_batch < scanned_batch_end {
                        present[loaded.pos_in_batch] = true;
                    }
                }
                for (pos, is_present) in present.into_iter().enumerate() {
                    if !is_present {
                        cache.insert_empty(batch[pos].1.clone(), false);
                    }
                }
            }

            // Batch Inverted / Vector object existence check via adaptive prefix LIST / stat.
            if !file_checks.is_empty() {
                presence_checked_files += file_checks.len();
                let eager = remaining_after_cached.is_none_or(|rem| rem >= presence.threshold());
                for (slot, spec_idx) in presence
                    .find_missing(&file_checks, io_concurrency, eager)
                    .await?
                {
                    cands[slot].1.missing_indexes.push(spec_idx);
                }
            }

            // Concurrent Ngram / Spatial metadata check across candidates in this window.
            if (check_bloom || check_spatial) && !cands.is_empty() {
                let jobs: Vec<(usize, Arc<BlockMeta>)> = cands
                    .iter()
                    .enumerate()
                    .map(|(slot, (_, c))| (slot, c.bm.clone()))
                    .collect();
                let specs_ref = Arc::new(index_specs.clone());
                let extra = iter(jobs)
                    .map(|(slot, meta)| {
                        let (operator, specs_ref) = (operator.clone(), specs_ref.clone());
                        async move {
                            let bloom = if check_bloom {
                                load_existing_bloom_meta(&operator, &meta, check_policy).await?
                            } else {
                                None
                            };
                            let spatial = if check_spatial {
                                load_existing_spatial_meta(&operator, &meta, check_policy).await?
                            } else {
                                None
                            };
                            let mut missing = Vec::new();
                            for (spec_idx, spec) in specs_ref.iter().enumerate() {
                                let needs = match spec.index.index_type {
                                    TableIndexType::Ngram => needs_ngram_refresh(
                                        &spec.index,
                                        &spec.schema,
                                        bloom.as_deref(),
                                    )?,
                                    TableIndexType::Spatial => needs_spatial_refresh(
                                        &meta,
                                        &spec.index,
                                        spatial.as_deref(),
                                    ),
                                    _ => false,
                                };
                                if needs {
                                    missing.push(spec_idx as u16);
                                }
                            }
                            Ok::<_, ErrorCode>((slot, missing))
                        }
                    })
                    .buffered(io_concurrency)
                    .try_collect::<Vec<_>>()
                    .await?;
                for (slot, missing) in extra {
                    cands[slot].1.missing_indexes.extend(missing);
                }
            }

            // Group dirty candidates per segment so whole-segment Cost-DRR budgeting and
            // per-segment VirtualColumn layout planning run cleanly in segment order.
            let mut cands_by_seg: Vec<Vec<DeferredBlockCand>> =
                (0..loaded_segments.len()).map(|_| Vec::new()).collect();
            for (seg_pos_in_batch, mut cand) in cands {
                cand.missing_indexes.sort_unstable();
                cand.missing_indexes.dedup();

                // Validate or filter unmaterialized STORED columns & split-block Ngram constraints.
                if !cand.missing_indexes.is_empty() {
                    let mut filtered_missing = Vec::with_capacity(cand.missing_indexes.len());
                    for &spec_idx in &cand.missing_indexes {
                        let spec = &index_specs[spec_idx as usize];
                        let (on_stored_col, unmat_not_scheduled) =
                            unscheduled_stored_column_for_index(
                                &table_schema,
                                &cand.bm,
                                spec,
                                &cand.stored_target_ids,
                            );
                        if let Some(col_name) = unmat_not_scheduled {
                            if is_strict_index_only && cand.deferred_strict_err.is_none() {
                                cand.deferred_strict_err = Some(ErrorCode::BadArguments(format!(
                                    "Cannot refresh index '{}' on unmaterialized STORED column '{}'; run `REFRESH STORED COLUMN {} ON {}` first",
                                    spec.index.name,
                                    col_name,
                                    col_name,
                                    table.name()
                                )));
                            }
                            // Defer strict failure until emission so candidates past `LIMIT` never fail early.
                            continue;
                        }
                        if spec.index.index_type == TableIndexType::Ngram
                            && (cand.bm.is_split() || on_stored_col)
                            && !is_strict_index_only
                        {
                            // Split column-group blocks do not support legacy Ngram files;
                            // in `REFRESH ALL` / `REFRESH TABLE` skip Ngram on split blocks
                            // without blocking Inverted/Vector/Spatial/Stored/Virtual refresh.
                            continue;
                        }
                        filtered_missing.push(spec_idx);
                    }
                    cand.missing_indexes = filtered_missing;
                }

                if cand.stored_target_ids.is_empty()
                    && cand.missing_indexes.is_empty()
                    && !cand.needs_vc
                    && cand.deferred_strict_err.is_none()
                {
                    continue;
                }
                cands_by_seg[seg_pos_in_batch].push(cand);
            }

            let mut first_deferred_offset: Option<usize> = None;
            for (seg_pos, loaded) in loaded_segments.into_iter().enumerate() {
                let was_truncated_by_limit =
                    limit_stopped_at_seg == Some(seg_pos) && limit_stopped_mid_seg;
                let seg_matched = seg_matched_blk[seg_pos];
                let seg_cands = std::mem::take(&mut cands_by_seg[seg_pos]);
                if seg_cands.is_empty() {
                    if !was_truncated_by_limit {
                        if let Some(cache) = budget.deferred_cache {
                            cache.insert_empty(loaded.seg_loc.clone(), seg_matched);
                        }
                        if pruner.is_none() && blk_filter.is_none() {
                            newly_clean_segments.push(loaded.seg_loc);
                        }
                    }
                    continue;
                }

                if hit_quantum_cap {
                    if !was_truncated_by_limit && let Some(cache) = budget.deferred_cache {
                        cache.insert_dirty(loaded.seg_loc, DeferredSegmentPlan {
                            seg_info: loaded.seg_info,
                            all_block_metas: loaded.all_block_metas,
                            cands: seg_cands,
                            matched_block_filter: seg_matched,
                            was_truncated_mid_seg: false,
                        });
                    }
                    continue;
                }

                // Estimate segment's weighted cost before sampling VC layouts so segments deferred
                // to the next Cost-DRR quantum incur zero wasted sample reads!
                let seg_est_weight = seg_cands.iter().fold(0u64, |acc, c| {
                    acc.saturating_add(estimate_block_weighted_bytes(
                        c.bm.file_size,
                        !c.stored_target_ids.is_empty(),
                        c.missing_indexes.len(),
                        c.needs_vc,
                    ))
                });

                if let Some(max_weight) = budget.quantum_weighted_bytes
                    && (!parts.is_empty()
                        || !pre_resolved_mutations.is_empty()
                        || !accepted_segments.is_empty())
                    && est_running_weight.saturating_add(seg_est_weight) > max_weight
                {
                    exhausted_snapshot = false;
                    hit_quantum_cap = true;
                    if first_deferred_offset.is_none() {
                        first_deferred_offset = Some(batch_start + loaded.pos_in_batch);
                    }
                    if !was_truncated_by_limit && let Some(cache) = budget.deferred_cache {
                        cache.insert_dirty(loaded.seg_loc, DeferredSegmentPlan {
                            seg_info: loaded.seg_info,
                            all_block_metas: loaded.all_block_metas,
                            cands: seg_cands,
                            matched_block_filter: seg_matched,
                            was_truncated_mid_seg: false,
                        });
                    }
                    continue;
                }
                est_running_weight = est_running_weight.saturating_add(seg_est_weight);
                accepted_segments.push((loaded.seg_idx, loaded.seg_loc, DeferredSegmentPlan {
                    seg_info: loaded.seg_info,
                    all_block_metas: loaded.all_block_metas,
                    cands: seg_cands,
                    matched_block_filter: seg_matched,
                    was_truncated_mid_seg: was_truncated_by_limit,
                }));
            }
            if let Some(next_off) = first_deferred_offset {
                offset = next_off;
            }
        }

        // Plan VirtualColumn layouts concurrently across all accepted VC-dirty segments in this batch.
        let mut planned_vc_layouts = HashMap::new();
        if let Some(planner) = &vc_planner {
            let bound_vc_sample_pool =
                user_limit < usize::MAX || pruner.is_some() || blk_filter.is_some();
            let runtime = planning_runtime()?;
            let vc_jobs: Vec<_> = accepted_segments
                .iter()
                .filter(|(_, _, plan)| plan.cands.iter().any(|c| c.needs_vc))
                .map(|(seg_idx, _, plan)| {
                    let sample_pool: Option<Vec<Arc<BlockMeta>>> =
                        bound_vc_sample_pool.then(|| {
                            plan.cands
                                .iter()
                                .filter(|c| c.needs_vc)
                                .map(|c| c.bm.clone())
                                .collect()
                        });
                    (
                        *seg_idx,
                        plan.seg_info.summary.virtual_segment_schema.clone(),
                        plan.all_block_metas.clone(),
                        sample_pool,
                        plan.cands.iter().any(|c| c.rewriting_variant),
                    )
                })
                .collect();
            if !vc_jobs.is_empty() {
                ctx.check_aborting()
                    .map_err(|e| e.with_context("planning unified refresh"))?;
                let abort_notify = ctx.get_abort_notify();
                let seg_conc = vc_jobs.len().clamp(1, max_threads.clamp(2, 16));
                let sample_workers = (max_threads / seg_conc).max(1);
                let collect_fut = iter(vc_jobs)
                    .map(
                        |(seg_idx, virtual_schema, all_seg_bms, sample_pool, force_ov)| {
                            let planner = planner.clone();
                            let runtime = runtime.clone();
                            async move {
                                let task = AbortOnDropTask(Some(runtime.spawn(catch_unwind(
                                    async move {
                                        let res = planner
                                            .build_layout(
                                                seg_idx,
                                                virtual_schema.as_ref(),
                                                &all_seg_bms,
                                                sample_pool.as_deref(),
                                                sample_workers,
                                                force_ov,
                                            )
                                            .await?;
                                        Ok::<_, ErrorCode>((seg_idx, res))
                                    },
                                    "unified refresh virtual column segment planning panicked",
                                ))));
                                task.join().await.map_err(ErrorCode::from)?
                            }
                        },
                    )
                    .buffered(seg_conc)
                    .try_collect::<Vec<_>>();
                let results = await_unless_aborted(&abort_notify, collect_fut).await?;
                for (seg_idx, res) in results {
                    planned_vc_layouts.insert(seg_idx, res);
                }
            }
        }

        let mut accepted_iter = accepted_segments.into_iter();
        while let Some((seg_idx, seg_loc, seg_plan)) = accepted_iter.next() {
            let seg_matched_blk = seg_plan.matched_block_filter;
            let seg_truncated_mid = seg_plan.was_truncated_mid_seg;
            let (seg_layout, sampled_empty) = planned_vc_layouts
                .remove(&seg_idx)
                .unwrap_or_else(|| (None, HashMap::new()));

            if let Some(layout) = seg_layout.as_ref() {
                segment_layouts.insert(seg_idx, Arc::new(layout.clone()));
            }

            let mut seg_emitted_work = false;
            let mut cand_iter = seg_plan.cands.into_iter();
            while let Some(cand) = cand_iter.next() {
                if let Some(err) = cand.deferred_strict_err {
                    return Err(err);
                }
                let cand_index = BlockMetaIndex {
                    segment_idx: seg_idx,
                    block_idx: cand.block_idx,
                };
                let virtual_mode = if !cand.needs_vc {
                    VirtualRefreshMode::None
                } else if seg_layout.is_none() || sampled_empty.contains_key(&cand.bm.location.0) {
                    if let Some(pv) = sampled_empty.get(&cand.bm.location.0) {
                        bypassed_progress.rows += pv.rows;
                        bypassed_progress.bytes += pv.bytes;
                    }
                    if seg_layout.is_some() || sampled_empty.contains_key(&cand.bm.location.0) {
                        VirtualRefreshMode::StampEmpty
                    } else {
                        VirtualRefreshMode::None
                    }
                } else {
                    VirtualRefreshMode::BuildSidecar
                };

                let has_stored = !cand.stored_target_ids.is_empty();
                let has_index = !cand.missing_indexes.is_empty();
                let has_vc_worker = virtual_mode == VirtualRefreshMode::BuildSidecar;

                if !has_stored && !has_index && !has_vc_worker {
                    if virtual_mode == VirtualRefreshMode::StampEmpty
                        && let Some(entry) = empty_virtual_paths_mutation(cand_index, cand.bm)
                    {
                        seg_emitted_work = true;
                        counts.virtual_blocks += 1;
                        pre_resolved_mutations.push(entry);
                    }
                    continue;
                }

                seg_emitted_work = true;
                counts.record(
                    has_stored,
                    has_index,
                    has_vc_worker || virtual_mode == VirtualRefreshMode::StampEmpty,
                );
                touched_stored_ids.extend(cand.stored_target_ids.iter().copied());
                touched_stored_ids.extend(cand.stored_coalesce_ids.iter().copied());
                touched_index_slots.extend(cand.missing_indexes.iter().copied());

                let part = UnifiedRefreshPartInfo {
                    index: cand_index,
                    block_meta: cand.bm,
                    stored_target_column_ids: cand.stored_target_ids,
                    stored_coalesce_column_ids: cand.stored_coalesce_ids,
                    materialize_stream_origin: cand.need_origin,
                    missing_indexes: cand.missing_indexes,
                    virtual_mode,
                };
                planned_weighted_bytes =
                    planned_weighted_bytes.saturating_add(part.weighted_cost_bytes());
                parts.push(part.create());

                if parts.len() >= user_limit {
                    if seg_truncated_mid || cand_iter.next().is_some() {
                        truncated_segment_idx = Some(seg_idx);
                    }
                    if let Some(cache) = budget.deferred_cache {
                        for (_, rem_loc, rem_plan) in accepted_iter.by_ref() {
                            cache.insert_dirty(rem_loc, rem_plan);
                        }
                    }
                    exhausted_snapshot = false;
                    break 'seg_batches;
                }
            }
            if !seg_emitted_work {
                if let Some(cache) = budget.deferred_cache {
                    cache.insert_empty(seg_loc.clone(), seg_matched_blk);
                }
                if pruner.is_none() && blk_filter.is_none() {
                    newly_clean_segments.push(seg_loc);
                }
            }
        }
        if hit_quantum_cap {
            if parts.is_empty() && pre_resolved_mutations.is_empty() {
                exhausted_snapshot = true;
                continue 'seg_batches;
            }
            break 'seg_batches;
        }
    }

    if let Some(target_blk) = blk_filter
        && !matched_block_filter
    {
        let msg = format!("block_location '{target_blk}' not found");
        return Err(match component {
            RefreshComponentFilter::VirtualColumns { .. } => ErrorCode::VirtualColumnError(msg),
            _ => ErrorCode::BadArguments(msg),
        });
    }

    if bypassed_progress.rows > 0 || bypassed_progress.bytes > 0 {
        ctx.get_scan_progress().incr(&bypassed_progress);
    }

    if exhausted_snapshot && let Some(cache) = budget.deferred_cache {
        cache.clear();
    }

    if parts.is_empty() && pre_resolved_mutations.is_empty() {
        return Ok(None);
    }

    // Remap `missing_indexes` onto the compact sorted active index subset actually touched by `parts`.
    let slot_vec: Vec<u16> = touched_index_slots.into_iter().collect();
    if !slot_vec.is_empty() && slot_vec.len() < index_specs.len() {
        let mut remap = vec![0u16; index_specs.len()];
        for (new_pos, &old_slot) in slot_vec.iter().enumerate() {
            remap[old_slot as usize] = new_pos as u16;
        }
        parts = parts
            .into_iter()
            .map(|p| {
                let mut info = UnifiedRefreshPartInfo::from_part(&p)?.clone();
                for idx in &mut info.missing_indexes {
                    *idx = remap[*idx as usize];
                }
                Ok::<_, ErrorCode>(info.create())
            })
            .collect::<Result<Vec<_>>>()?;
    }
    let active_indexes: Vec<TableIndex> = slot_vec
        .into_iter()
        .map(|slot| index_specs[slot as usize].index.clone())
        .collect();

    let expected_stored_columns = schema_with_stream
        .fields()
        .iter()
        .filter(|f| touched_stored_ids.contains(&f.column_id()))
        .filter_map(|f| stored_sql(f).map(|s| (f.column_id(), s.to_string())))
        .collect();

    let presampled_blocks = match vc_planner {
        Some(planner) => std::mem::take(&mut planner.presample.lock().blocks),
        None => HashMap::new(),
    };
    let table_meta_timestamps = ctx.get_table_meta_timestamps(table, Some(snapshot.clone()))?;
    let refreshed_blocks = parts.len() as u64;

    Ok(Some(PlannedUnifiedRefresh {
        snapshot,
        parts: Partitions::create(PartitionsShuffleKind::Mod, parts),
        active_indexes,
        expected_stored_columns,
        segment_layouts,
        presampled_blocks: Arc::new(Mutex::new(presampled_blocks)),
        pre_resolved_mutations,
        bypassed_vc_blocks_by_segment: HashMap::new(),
        table_meta_timestamps,
        refreshed_blocks,
        counts,
        planned_weighted_bytes,
        newly_clean_segments,
        truncated_segment_idx,
        exhausted_snapshot,
        presence_checked_files,
    }))
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn test_await_unless_aborted_cancels_in_flight_vc_layout_tasks() -> Result<()> {
        let runtime = planning_runtime()?;
        for notify_before in [true, false] {
            let abort = Arc::new(WatchNotify::new());
            let (dropped_tx, dropped_rx) = mpsc::channel();
            let (started_tx, started_rx) = tokio::sync::oneshot::channel();
            struct DropSignal(mpsc::Sender<()>);
            impl Drop for DropSignal {
                fn drop(&mut self) {
                    let _ = self.0.send(());
                }
            }

            let rt = runtime.clone();
            let mut started_slot = Some(started_tx);
            let collect_fut = iter(vec![0usize])
                .map(move |_| {
                    let rt = rt.clone();
                    let dropped_tx = dropped_tx.clone();
                    let started = started_slot.take();
                    async move {
                        let signal = DropSignal(dropped_tx);
                        let task = AbortOnDropTask(Some(rt.spawn(async move {
                            let _signal = signal;
                            if let Some(tx) = started {
                                let _ = tx.send(());
                            }
                            std::future::pending::<Result<usize>>().await
                        })));
                        task.join().await.map_err(ErrorCode::from)?
                    }
                })
                .buffered(1)
                .try_collect::<Vec<_>>();

            if notify_before {
                abort.notify_waiters();
            } else {
                let abort_bg = abort.clone();
                runtime.spawn(async move {
                    let _ = started_rx.await;
                    abort_bg.notify_waiters();
                });
            }

            let waited = tokio::time::timeout(
                Duration::from_secs(5),
                await_unless_aborted(&abort, collect_fut),
            )
            .await
            .expect("await_unless_aborted must not hang after query abort");
            assert_eq!(waited.unwrap_err().code(), ErrorCode::ABORTED_QUERY);
            if !notify_before {
                dropped_rx
                    .recv_timeout(Duration::from_secs(5))
                    .expect("spawned VC layout sampling task must be aborted on cancellation");
            }
        }
        Ok(())
    }
}
