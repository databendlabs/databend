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

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Instant;

use databend_common_catalog::catalog_kind::CATALOG_DEFAULT;
use databend_common_catalog::database::Database;
use databend_common_catalog::database::is_system_database;
use databend_common_catalog::lock::LockTableOption;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableExt;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_license::license::Feature;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_meta_app::schema::is_dynamic_table_engine;
use databend_common_meta_app::schema::is_materialized_view_engine;
use databend_common_metrics::storage::metrics_add_refresh_dirty_objects;
use databend_common_metrics::storage::metrics_inc_refresh_errors;
use databend_common_metrics::storage::metrics_inc_refresh_fast_skipped_objects;
use databend_common_metrics::storage::metrics_observe_refresh_quantum_duration_ms;
use databend_common_pipeline::core::ExecutionInfo;
use databend_common_pipeline::core::LockGuard;
use databend_common_pipeline::core::always_callback;
use databend_common_sql::plans::RefreshComponentFilter;
use databend_common_sql::plans::RefreshPlan;
use databend_common_sql::plans::RefreshScope;
use databend_common_sql::plans::RefreshSelection;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::ComponentBlockCounts;
use databend_common_storages_fuse::operations::DeferredRefreshPlanCache;
use databend_common_storages_fuse::operations::MutationLogEntry;
use databend_common_storages_fuse::operations::PlannedUnifiedRefresh;
use databend_common_storages_fuse::operations::RefreshCleanLedger;
use databend_common_storages_fuse::operations::RefreshCommitOutcome;
use databend_common_storages_fuse::operations::RefreshCommitReceipt;
use databend_common_storages_fuse::operations::RefreshCommittedSnapshot;
use databend_common_storages_fuse::operations::RefreshPlanBudget;
use databend_common_storages_fuse::operations::TableRefreshClaimGuard;
use databend_common_storages_fuse::operations::UnifiedRefreshPartInfo;
use databend_common_storages_fuse::operations::VirtualRefreshMode;
use databend_common_storages_fuse::operations::compute_refresh_digest;
use databend_common_storages_fuse::operations::plan_unified_refresh;
use databend_common_storages_fuse::operations::virtual_column_source_fields;
use databend_enterprise_features::materialized_view::get_materialized_view_handler;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::SnapshotId;
use parking_lot::Mutex;

use super::filter::resolve_refresh_filter;
use super::telemetry::REFRESH_STATUS_TICK_INTERVAL;
use super::telemetry::RefreshRowSummary;
use super::telemetry::RefreshTelemetry;
use super::telemetry::build_scalar_data_block;
use super::telemetry::build_summary_data_block;
use crate::interpreters::access::check_refresh_mv_source_access;
use crate::interpreters::access::has_refresh_virtual_column_privilege;
use crate::interpreters::common::check_expected_table_id;
use crate::interpreters::hook::vacuum_hook::hook_clear_m_cte_temp_table;
use crate::interpreters::hook::vacuum_hook::hook_disk_temp_dir;
use crate::interpreters::hook::vacuum_hook::hook_vacuum_temp_files;
use crate::physical_plans::PhysicalPlan;
use crate::physical_plans::RefreshCommitSpec;
use crate::physical_plans::RefreshSpec;
use crate::physical_plans::build_refresh_physical_plan;
use crate::pipelines::PipelineBuildResult;
use crate::pipelines::executor::ExecutorSettings;
use crate::pipelines::executor::PipelineCompleteExecutor;
use crate::schedulers::build_query_pipeline_without_render_result_set;
use crate::sessions::QueryContext;
use crate::sessions::TableContextCluster;
use crate::sessions::TableContextLicense;
use crate::sessions::TableContextProgress;
use crate::sessions::TableContextQueryState;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTableAccess;
use crate::sessions::TableContextTableManagement;

/// Default weighted byte quantum per Cost-DRR turn (256 MiB weighted I/O + CPU cost).
const DEFAULT_QUANTUM_WEIGHTED_BYTES: u64 = 256 * 1024 * 1024;
const MIN_QUANTUM_WEIGHTED_BYTES: u64 = 32 * 1024 * 1024;
/// Soft wall-clock target per quantum; slower index-heavy tables adaptively halve their quantum.
const SOFT_QUANTUM_TARGET_MS: u64 = 15_000;

/// RAII gauge guard ensuring `fuse_refresh_dirty_objects` always returns to 0 even on cancel/error.
struct DirtyObjectsGaugeGuard(i64);

impl DirtyObjectsGaugeGuard {
    fn new() -> Self {
        Self(0)
    }

    fn add(&mut self, count: usize) {
        let delta = count as i64;
        if delta > 0 {
            metrics_add_refresh_dirty_objects(delta);
            self.0 += delta;
        }
    }

    fn dec_one(&mut self) {
        if self.0 > 0 {
            metrics_add_refresh_dirty_objects(-1);
            self.0 -= 1;
        }
    }
}

impl Drop for DirtyObjectsGaugeGuard {
    fn drop(&mut self) {
        if self.0 > 0 {
            metrics_add_refresh_dirty_objects(-self.0);
            self.0 = 0;
        }
    }
}

/// Cost-Weighted Deficit Round-Robin queue over multi-quantum table refresh states.
pub(super) struct CostDrrQueue<T> {
    quantum_bytes: u64,
    max_deficit_bytes: u64,
    entries: VecDeque<(T, u64)>,
}

impl<T> CostDrrQueue<T> {
    pub fn new(quantum_bytes: u64) -> Self {
        let q = quantum_bytes.max(1);
        Self {
            quantum_bytes: q,
            max_deficit_bytes: q.saturating_mul(4),
            entries: VecDeque::new(),
        }
    }

    pub fn push(&mut self, item: T, initial_deficit: u64) {
        self.entries
            .push_back((item, initial_deficit.min(self.max_deficit_bytes)));
    }

    pub fn next_turn(&mut self) -> Option<(T, u64)> {
        let (item, deficit) = self.entries.pop_front()?;
        let granted = deficit
            .saturating_add(self.quantum_bytes)
            .min(self.max_deficit_bytes);
        Some((item, granted))
    }

    pub fn requeue(&mut self, item: T, granted_budget: u64, spent_bytes: u64) {
        let leftover = granted_budget.saturating_sub(spent_bytes);
        self.entries.push_back((item, leftover));
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct MvNode<T> {
    pub table_id: u64,
    pub source_table_id: Option<u64>,
    pub sort_key: (String, String),
    pub payload: T,
}

/// Topologically orders Materialized Views by `source_table_id` (`Kahn` BFS with deterministic
/// `(database, view_name)` tie-breaking) so upstream MVs always refresh before downstream MVs.
pub(super) fn topological_sort_mvs<T>(nodes: Vec<MvNode<T>>) -> Vec<MvNode<T>> {
    if nodes.len() <= 1 {
        return nodes;
    }
    let id_to_idx: HashMap<u64, usize> = nodes
        .iter()
        .enumerate()
        .map(|(i, n)| (n.table_id, i))
        .collect();
    let mut in_degree = vec![0usize; nodes.len()];
    let mut dependents: Vec<Vec<usize>> = (0..nodes.len()).map(|_| Vec::new()).collect();

    for (idx, node) in nodes.iter().enumerate() {
        if let Some(src_id) = node.source_table_id
            && src_id != node.table_id
            && let Some(&src_idx) = id_to_idx.get(&src_id)
        {
            in_degree[idx] += 1;
            dependents[src_idx].push(idx);
        }
    }

    let mut ready: BTreeMap<(String, String, usize), usize> = BTreeMap::new();
    for (idx, &deg) in in_degree.iter().enumerate() {
        if deg == 0 {
            let k = &nodes[idx].sort_key;
            ready.insert((k.0.clone(), k.1.clone(), idx), idx);
        }
    }

    let mut slots: Vec<Option<MvNode<T>>> = nodes.into_iter().map(Some).collect();
    let mut ordered = Vec::with_capacity(slots.len());
    while let Some((_, idx)) = ready.pop_first() {
        if let Some(node) = slots[idx].take() {
            ordered.push(node);
        }
        for &dep_idx in &dependents[idx] {
            in_degree[dep_idx] -= 1;
            if in_degree[dep_idx] == 0
                && let Some(dep_node) = &slots[dep_idx]
            {
                let k = &dep_node.sort_key;
                ready.insert((k.0.clone(), k.1.clone(), dep_idx), dep_idx);
            }
        }
    }

    let mut remaining: Vec<MvNode<T>> = slots.into_iter().flatten().collect();
    remaining.sort_by(|a, b| a.sort_key.cmp(&b.sort_key));
    ordered.extend(remaining);
    ordered
}

/// Verifies that `post_snap` is the exact snapshot committed by *this* quantum directly on top
/// of `base_snapshot_id` (excluding OCC `is_noop_against` skips and any concurrent commits or
/// OCC-dropped replacement segments), returning the newly committed certifiable segment locations.
pub(super) fn verify_direct_quantum_replacements(
    base_snapshot_id: SnapshotId,
    base_segments: &[Location],
    post_snapshot_id: SnapshotId,
    post_prev_snapshot_id: Option<SnapshotId>,
    post_segments: &[Location],
    touched_seg_indices: &HashSet<usize>,
    uncertifiable_seg_indices: &HashSet<usize>,
    committed_receipt: Option<&RefreshCommittedSnapshot>,
) -> Vec<Location> {
    let Some(receipt) = committed_receipt else {
        return Vec::new();
    };
    if receipt.snapshot_id != post_snapshot_id || receipt.prev_snapshot_id != Some(base_snapshot_id)
    {
        return Vec::new();
    }
    if post_segments.len() != base_segments.len() {
        return Vec::new();
    }
    if post_snapshot_id == base_snapshot_id && touched_seg_indices.is_empty() {
        return Vec::new();
    }
    if post_prev_snapshot_id != Some(base_snapshot_id) {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(touched_seg_indices.len());
    for (idx, (base_loc, post_loc)) in base_segments.iter().zip(post_segments.iter()).enumerate() {
        if touched_seg_indices.contains(&idx) {
            if post_loc == base_loc || !receipt.replacement_segments.contains(post_loc) {
                return Vec::new();
            }
            if !uncertifiable_seg_indices.contains(&idx) {
                out.push(post_loc.clone());
            }
        } else if post_loc != base_loc {
            return Vec::new();
        }
    }
    out
}

/// Certifies `(snapshot_location, digest)` for [`RefreshCleanLedger`] only when:
/// 1. The observed definition digest matches `expected_digest` (no concurrent index/stored/VC DDL), AND
/// 2. Every single segment currently in `snapshot_segments` is in `proven_clean_segments`.
pub(super) fn can_certify_snapshot_clean(
    expected_digest: Option<u64>,
    observed_digest: Option<u64>,
    snapshot_segments: &[Location],
    proven_clean_segments: &HashSet<Location>,
) -> Option<u64> {
    let digest = expected_digest?;
    if observed_digest != Some(digest) {
        return None;
    }
    snapshot_segments
        .iter()
        .all(|loc| proven_clean_segments.contains(loc))
        .then_some(digest)
}

/// Executes a single `RefreshSource -> CommitSink` physical plan synchronously inside the
/// interpreter while running the 5-second live `SHOW PROCESSLIST` telemetry ticker.
async fn run_quantum_pipeline(
    ctx: &Arc<QueryContext>,
    catalog: &str,
    database: &str,
    table: &str,
    physical_plan: &PhysicalPlan,
    lock_guard: Option<Arc<LockGuard>>,
    telemetry: &RefreshTelemetry,
) -> Result<()> {
    if !ctx.get_cluster().is_empty() {
        ctx.next_exchange_generation();
    }
    let mut build_res = build_query_pipeline_without_render_result_set(ctx, physical_plan).await?;
    if build_res.main_pipeline.is_empty() {
        return Ok(());
    }
    build_res.main_pipeline.add_lock_guard(lock_guard);
    {
        let ctx = ctx.clone();
        let catalog = catalog.to_string();
        let database = database.to_string();
        let table = table.to_string();
        build_res
            .main_pipeline
            .set_on_finished(always_callback(move |info: &ExecutionInfo| {
                ctx.evict_table_from_cache(&catalog, &database, &table)?;
                ctx.unload_spill_meta();
                hook_clear_m_cte_temp_table(&ctx)?;
                hook_vacuum_temp_files(&ctx)?;
                ctx.clear_cluster_spill_progress();
                hook_disk_temp_dir(&ctx)?;
                match &info.res {
                    Ok(_) => Ok(()),
                    Err(err) => Err(err.clone()),
                }
            }));
    }

    let max_threads = (ctx.get_settings().get_max_threads()? as usize).max(1);
    build_res.set_max_threads(max_threads);
    let executor_settings = ExecutorSettings::try_create(ctx.clone())?;
    let mut pipelines = build_res.sources_pipelines;
    pipelines.push(build_res.main_pipeline);

    let complete_executor = PipelineCompleteExecutor::from_pipelines(pipelines, executor_settings)?;
    let exec_res = match ctx.set_executor(complete_executor.get_inner()) {
        Ok(()) => {
            telemetry.emit_status(ctx);
            let exec_fut = complete_executor.execute();
            tokio::pin!(exec_fut);
            let mut ticker = tokio::time::interval(REFRESH_STATUS_TICK_INTERVAL);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker.tick().await;
            loop {
                tokio::select! {
                    res = &mut exec_fut => break res,
                    _ = ticker.tick() => telemetry.emit_status(ctx),
                }
            }
        }
        Err(err) => Err(err),
    };
    drop(complete_executor);
    ctx.clear_pending_round_error();
    exec_res
}

fn is_refreshable_external_engine(engine: &str) -> bool {
    engine.eq_ignore_ascii_case("ICEBERG")
}

async fn resolve_verified_database(
    ctx: &Arc<QueryContext>,
    catalog: &str,
    database: &str,
    expected_db_id: Option<u64>,
) -> Result<Arc<dyn Database>> {
    let db = ctx
        .get_catalog(catalog)
        .await?
        .get_database(&ctx.get_tenant(), database)
        .await?;
    if let Some(expected) = expected_db_id {
        let actual = db.get_db_info().database_id.db_id;
        if actual != expected {
            return Err(ErrorCode::InvalidOperation(format!(
                "Database maintenance target changed: '{database}' resolved to id {actual}, expected {expected}"
            )));
        }
    }
    Ok(db)
}

fn needs_exclusive_refresh_table_lock(
    fuse_table: &FuseTable,
    component: &RefreshComponentFilter,
    allow_virtual_in_all: bool,
) -> bool {
    if fuse_table.is_temp() {
        return false;
    }
    let indexes = &fuse_table.get_table_info().meta.indexes;
    match component {
        RefreshComponentFilter::VirtualColumns { .. } => true,
        RefreshComponentFilter::Indexes {
            names,
            expected_type,
            ..
        } => {
            *expected_type == Some(databend_common_ast::ast::TableIndexType::Ngram)
                || if names.is_empty() {
                    indexes
                        .values()
                        .any(|i| i.index_type == TableIndexType::Ngram)
                } else {
                    names.iter().any(|n| {
                        indexes
                            .get(n)
                            .is_some_and(|i| i.index_type == TableIndexType::Ngram)
                    })
                }
        }
        RefreshComponentFilter::All => {
            let needs_vc = allow_virtual_in_all
                && fuse_table.enable_virtual_column()
                && !virtual_column_source_fields(&fuse_table.schema())
                    .1
                    .is_empty();
            let has_ngram = indexes
                .values()
                .any(|i| i.index_type == TableIndexType::Ngram);
            needs_vc || has_ngram
        }
        RefreshComponentFilter::StoredColumns { .. } => false,
    }
}

struct PinnedSnapshotCert {
    snapshot_location: String,
    digest: Option<u64>,
    segments: Vec<Location>,
}

struct QuantumOutcome {
    refreshed_blocks: u64,
    counts: ComponentBlockCounts,
    read_bytes: u64,
    written_bytes: u64,
    weighted_bytes: u64,
    duration_ms: u64,
    planned_digest: Option<u64>,
    newly_clean_segments: Vec<Location>,
    completed_segments: Vec<Location>,
    committed_clean_segments: Vec<Location>,
    post_cert: Option<PinnedSnapshotCert>,
    exhausted_snapshot: bool,
    superseded_uncommitted: bool,
    baseline_segments: Vec<Location>,
}

enum QuantumStep {
    /// Zero dirty blocks remained in the planned snapshot; carries the exact pinned snapshot
    /// metadata that was inspected (never a reloaded future snapshot).
    NoDirtyWork {
        planned_digest: Option<u64>,
        pinned_cert: Option<PinnedSnapshotCert>,
    },
    Executed(Box<QuantumOutcome>),
}

const MAX_OCC_SUPERSEDED_REPLANS: usize = 3;

/// Plans and executes ONE single-pass refresh quantum on `(catalog, database, table_name)`.
#[allow(clippy::too_many_arguments)]
async fn execute_single_fuse_quantum(
    ctx: &Arc<QueryContext>,
    catalog: &str,
    database: &str,
    expected_db_id: Option<u64>,
    table_name: &str,
    expected_table_id: u64,
    component: &RefreshComponentFilter,
    location_selection: Option<RefreshSelection>,
    push_down: Option<PushDownInfo>,
    budget: RefreshPlanBudget<'_>,
    wave: usize,
    telemetry: &RefreshTelemetry,
) -> Result<QuantumStep> {
    let quantum_start = Instant::now();
    let scan_before = ctx.get_scan_progress().get_values().bytes as u64;
    let write_before = ctx.get_write_progress().get_values().bytes as u64;

    for replan_attempt in 0..=MAX_OCC_SUPERSEDED_REPLANS {
        if replan_attempt > 0
            && let Some(cache) = budget.deferred_cache
        {
            cache.clear();
        }
        ctx.clear_table_meta_timestamps_cache();
        ctx.clear_pending_round_error();
        ctx.evict_table_from_cache(catalog, database, table_name)?;

        let mut table = ctx.get_table(catalog, database, table_name).await?;
        if !table.is_temp() {
            let _ = resolve_verified_database(ctx, catalog, database, expected_db_id).await?;
        }
        check_expected_table_id(table.get_id(), Some(expected_table_id))?;
        table.check_mutable_for_maintenance()?;
        let probe_fuse = FuseTable::try_from_table(table.as_ref())?;

        // Pin target by table ID and hold the table lock when Virtual Column `_vb_v2` or
        // in-place `_i_b/` Ngram refresh is active on this quantum.
        let mut lock_guard = None;
        if needs_exclusive_refresh_table_lock(probe_fuse, component, budget.allow_virtual_in_all) {
            drop(table);
            lock_guard = ctx
                .clone()
                .acquire_table_lock_by_id(
                    catalog,
                    expected_table_id,
                    &LockTableOption::LockWithRetry,
                )
                .await?;
            ctx.evict_table_from_cache(catalog, database, table_name)?;
            table = ctx.get_table(catalog, database, table_name).await?;
            if !table.is_temp() {
                let _ = resolve_verified_database(ctx, catalog, database, expected_db_id).await?;
            }
            check_expected_table_id(table.get_id(), Some(expected_table_id))?;
            table.check_mutable_for_maintenance()?;
        }
        let fuse_table = FuseTable::try_from_table(table.as_ref())?;
        let vector_threshold = ctx.get_settings().get_vector_index_build_threshold()? as usize;
        let planned_digest = compute_refresh_digest(
            fuse_table,
            vector_threshold,
            budget.allow_stored_in_all,
            budget.allow_virtual_in_all,
        );
        let pinned_snap_loc = fuse_table.snapshot_loc();

        let Some(PlannedUnifiedRefresh {
            snapshot,
            parts,
            active_indexes,
            expected_stored_columns,
            segment_layouts,
            presampled_blocks,
            pre_resolved_mutations,
            bypassed_vc_blocks_by_segment,
            table_meta_timestamps,
            refreshed_blocks: _,
            counts: _,
            planned_weighted_bytes: _,
            newly_clean_segments,
            truncated_segment_idx,
            mut exhausted_snapshot,
            ..
        }) = plan_unified_refresh(
            ctx.clone(),
            fuse_table,
            component,
            push_down.clone(),
            location_selection.clone(),
            budget,
        )
        .await?
        else {
            let pinned_cert = if matches!(component, RefreshComponentFilter::All)
                && budget.user_block_limit != Some(0)
                && push_down.is_none()
                && location_selection.is_none()
                && let Some(loc) = pinned_snap_loc
                && let Ok(Some(pinned_snap)) = fuse_table.read_table_snapshot().await
            {
                Some(PinnedSnapshotCert {
                    snapshot_location: loc,
                    digest: planned_digest,
                    segments: pinned_snap.segments.clone(),
                })
            } else {
                None
            };
            return Ok(QuantumStep::NoDirtyWork {
                planned_digest,
                pinned_cert,
            });
        };

        let base_snapshot_id = snapshot.snapshot_id;
        let baseline_segments = snapshot.segments.clone();
        let has_vector_idx = fuse_table
            .get_table_info()
            .meta
            .indexes
            .values()
            .any(|idx| idx.index_type == TableIndexType::Vector);
        let mut touched_seg_indices = HashSet::new();
        let mut stored_resized_segs = HashSet::new();
        let mut seg_mutating_stats: HashMap<usize, (u64, ComponentBlockCounts, u64)> =
            HashMap::new();
        let mut in_place_seg_indices = HashSet::new();

        for p in &parts.partitions {
            if let Ok(info) = UnifiedRefreshPartInfo::from_part(p) {
                let seg_idx = info.index.segment_idx;
                let has_stored = !info.stored_target_column_ids.is_empty();
                let has_index = !info.missing_indexes.is_empty();
                let has_vc = info.virtual_mode != VirtualRefreshMode::None;
                let mut part_counts = ComponentBlockCounts::default();
                part_counts.record(has_stored, has_index, has_vc);
                let w = info.weighted_cost_bytes();

                // Every worker part (Stored, all index types incl. Ngram, and VC) emits a
                // `ReplacedBlock` / `AppendColumnGroup` entry unless an `OVERWRITE` VC worker
                // suppresses a redundant `S1` draft (handled via `superseded_base_segment_indices`).
                touched_seg_indices.insert(seg_idx);
                let entry = seg_mutating_stats.entry(seg_idx).or_default();
                entry.0 += 1;
                entry.1.merge(part_counts);
                entry.2 = entry.2.saturating_add(w);
                if has_vector_idx && has_stored {
                    stored_resized_segs.insert(seg_idx);
                }
            }
        }
        for entry in &pre_resolved_mutations {
            match entry {
                MutationLogEntry::ReplacedBlock { index, .. }
                | MutationLogEntry::AppendColumnGroup { index, .. } => {
                    touched_seg_indices.insert(index.segment_idx);
                    seg_mutating_stats
                        .entry(index.segment_idx)
                        .or_default()
                        .1
                        .virtual_blocks += 1;
                }
                _ => {}
            }
        }
        for (&seg_idx, &cnt) in &bypassed_vc_blocks_by_segment {
            if touched_seg_indices.contains(&seg_idx) {
                seg_mutating_stats.entry(seg_idx).or_default().0 += cnt;
            }
        }

        let commit_receipt: RefreshCommitReceipt = Arc::new(Mutex::new(None));
        let index_names: Vec<String> = active_indexes.iter().map(|i| i.name.clone()).collect();
        let physical_plan = build_refresh_physical_plan(
            ctx,
            fuse_table,
            snapshot,
            parts,
            RefreshSpec {
                index_names,
                segment_layouts,
                presampled_blocks,
                table_meta_timestamps,
            },
            RefreshCommitSpec {
                expected_indexes: active_indexes,
                expected_stored_columns,
                pre_resolved_mutations,
                commit_receipt: Some(commit_receipt.clone()),
            },
        )?;

        run_quantum_pipeline(
            ctx,
            catalog,
            database,
            table_name,
            &physical_plan,
            lock_guard,
            telemetry,
        )
        .await?;

        let commit_outcome = commit_receipt.lock().clone();
        if matches!(commit_outcome, Some(RefreshCommitOutcome::SupersededNoop))
            && budget.baseline_segments.is_none()
            && replan_attempt < MAX_OCC_SUPERSEDED_REPLANS
        {
            continue;
        }

        if let Some(trunc_idx) = truncated_segment_idx {
            stored_resized_segs.insert(trunc_idx);
        }
        let mut committed_blocks = 0u64;
        let mut committed_counts = ComponentBlockCounts::default();
        let mut committed_weight = 0u64;
        let mut completed_segments = Vec::new();
        let mut superseded_uncommitted = false;
        let committed_snapshot = match &commit_outcome {
            Some(RefreshCommitOutcome::Committed(snap_receipt)) => {
                for (&seg_idx, &(b, c, w)) in &seg_mutating_stats {
                    if snap_receipt
                        .superseded_base_segment_indices
                        .contains(&seg_idx)
                    {
                        superseded_uncommitted = true;
                        exhausted_snapshot = false;
                    } else {
                        committed_blocks += b;
                        committed_counts.merge(c);
                        committed_weight = committed_weight.saturating_add(w);
                        if !snap_receipt
                            .committed_base_segment_indices
                            .contains(&seg_idx)
                        {
                            // Workers emitted no replacement for `seg_idx` (e.g. redundant `S1`
                            // virtual-column drafts suppressed under `OVERWRITE`), so `seg_idx`
                            // completed in place on its original baseline segment.
                            in_place_seg_indices.insert(seg_idx);
                            touched_seg_indices.remove(&seg_idx);
                        }
                    }
                }
                for (base_idx, loc) in &snap_receipt.committed_replacements {
                    if !stored_resized_segs.contains(base_idx) {
                        completed_segments.push(loc.clone());
                    }
                }
                for &seg_idx in &in_place_seg_indices {
                    if !stored_resized_segs.contains(&seg_idx)
                        && let Some(loc) = baseline_segments.get(seg_idx)
                    {
                        completed_segments.push(loc.clone());
                    }
                }
                Some(snap_receipt)
            }
            Some(RefreshCommitOutcome::InPlaceNoSnapshot) => {
                // Workers completed every scheduled block without needing a new snapshot
                // (e.g. `OVERWRITE` blocks already carrying authoritative-empty `S1` virtual path
                // metadata). No OCC supersession occurred.
                for &(b, c, w) in seg_mutating_stats.values() {
                    committed_blocks += b;
                    committed_counts.merge(c);
                    committed_weight = committed_weight.saturating_add(w);
                }
                in_place_seg_indices.extend(touched_seg_indices.iter().copied());
                touched_seg_indices.clear();
                for &seg_idx in &in_place_seg_indices {
                    if !stored_resized_segs.contains(&seg_idx)
                        && let Some(loc) = baseline_segments.get(seg_idx)
                    {
                        completed_segments.push(loc.clone());
                    }
                }
                None
            }
            Some(RefreshCommitOutcome::SupersededNoop) | None => {
                if !touched_seg_indices.is_empty() {
                    superseded_uncommitted = true;
                    exhausted_snapshot = false;
                }
                None
            }
        };

        // Inspect post-commit snapshot strictly to verify direct replacement segments for CleanLedger.
        let mut committed_clean_segments = Vec::new();
        let mut post_cert = None;
        if matches!(component, RefreshComponentFilter::All)
            && push_down.is_none()
            && location_selection.is_none()
        {
            let _ = ctx.evict_table_from_cache(catalog, database, table_name);
            if let Ok(post_table) = ctx.get_table(catalog, database, table_name).await
                && post_table.get_id() == expected_table_id
                && let Ok(post_fuse) = FuseTable::try_from_table(post_table.as_ref())
                && let Some(post_loc) = post_fuse.snapshot_loc()
                && let Ok(Some(post_snap)) = post_fuse.read_table_snapshot().await
            {
                let post_digest = compute_refresh_digest(
                    post_fuse,
                    vector_threshold,
                    budget.allow_stored_in_all,
                    budget.allow_virtual_in_all,
                );
                committed_clean_segments = verify_direct_quantum_replacements(
                    base_snapshot_id,
                    &baseline_segments,
                    post_snap.snapshot_id,
                    post_snap.prev_snapshot_id.map(|(id, _)| id),
                    &post_snap.segments,
                    &touched_seg_indices,
                    &stored_resized_segs,
                    committed_snapshot,
                );
                if matches!(
                    commit_outcome,
                    Some(RefreshCommitOutcome::Committed(_))
                        | Some(RefreshCommitOutcome::InPlaceNoSnapshot)
                ) {
                    for &seg_idx in &in_place_seg_indices {
                        if !touched_seg_indices.contains(&seg_idx)
                            && !stored_resized_segs.contains(&seg_idx)
                            && let Some(loc) = baseline_segments.get(seg_idx)
                            && post_snap.segments.contains(loc)
                            && !committed_clean_segments.contains(loc)
                        {
                            committed_clean_segments.push(loc.clone());
                        }
                    }
                }
                post_cert = Some(PinnedSnapshotCert {
                    snapshot_location: post_loc,
                    digest: post_digest,
                    segments: post_snap.segments.clone(),
                });
            }
        }

        let read_delta =
            (ctx.get_scan_progress().get_values().bytes as u64).saturating_sub(scan_before);
        let write_delta =
            (ctx.get_write_progress().get_values().bytes as u64).saturating_sub(write_before);
        let duration_ms = quantum_start.elapsed().as_millis() as u64;

        metrics_observe_refresh_quantum_duration_ms(duration_ms);
        if committed_blocks > 0 || committed_counts.virtual_blocks > 0 {
            telemetry.record_quantum_counts(committed_blocks, committed_counts);
            telemetry.log_quantum_committed(
                database,
                table_name,
                wave,
                committed_blocks,
                committed_counts,
                read_delta,
                write_delta,
                duration_ms,
            );
        }

        return Ok(QuantumStep::Executed(Box::new(QuantumOutcome {
            refreshed_blocks: committed_blocks,
            counts: committed_counts,
            read_bytes: read_delta,
            written_bytes: write_delta,
            weighted_bytes: committed_weight,
            duration_ms,
            planned_digest,
            newly_clean_segments,
            completed_segments,
            committed_clean_segments,
            post_cert,
            exhausted_snapshot,
            superseded_uncommitted,
            baseline_segments,
        })));
    }
    unreachable!("replan loop returns within MAX_OCC_SUPERSEDED_REPLANS")
}

fn try_certify_and_mark_clean(
    tenant: &str,
    catalog: &str,
    table_id: u64,
    expected_digest: Option<u64>,
    cert: Option<&PinnedSnapshotCert>,
    proven_clean_segments: &HashSet<Location>,
) {
    let Some(cert) = cert else {
        return;
    };
    if let Some(digest) = can_certify_snapshot_clean(
        expected_digest,
        cert.digest,
        &cert.segments,
        proven_clean_segments,
    ) {
        RefreshCleanLedger::instance().mark_clean(
            tenant,
            catalog,
            table_id,
            cert.snapshot_location.clone(),
            digest,
        );
    }
}

/// Shared Materialized View refresh (source-table `SELECT` authorization + identity pin +
/// incremental MV data refresh + any physical Fuse indexes on the MV).
async fn refresh_materialized_view_object(
    ctx: &Arc<QueryContext>,
    catalog: &str,
    database: &str,
    expected_db_id: Option<u64>,
    view_name: &str,
    expected_mv_id: u64,
    mv_table: Arc<dyn Table>,
    limit: Option<u64>,
    telemetry: &RefreshTelemetry,
) -> Result<(bool, RefreshRowSummary)> {
    let mv_start = Instant::now();
    let _ = resolve_verified_database(ctx, catalog, database, expected_db_id).await?;
    check_expected_table_id(mv_table.get_id(), Some(expected_mv_id))?;
    if !is_materialized_view_engine(mv_table.engine()) {
        return Err(ErrorCode::InvalidOperation(format!(
            "Materialized view maintenance target changed: '{database}.{view_name}' is no longer a MATERIALIZED VIEW"
        )));
    }
    check_refresh_mv_source_access(ctx.clone(), mv_table.as_ref()).await?;
    if limit == Some(0) {
        return Ok((false, RefreshRowSummary {
            database: database.to_string(),
            object: view_name.to_string(),
            kind: "MATERIALIZED VIEW",
            components: "-".to_string(),
            refreshed_blocks: 0,
            read_bytes: 0,
            written_bytes: 0,
            status: "CLEAN",
            duration_ms: mv_start.elapsed().as_millis() as u64,
            error: None,
        }));
    }

    let before_seq = mv_table.get_table_info().ident.seq;
    let scan_before = ctx.get_scan_progress().get_values().bytes as u64;
    let write_before = ctx.get_write_progress().get_values().bytes as u64;

    get_materialized_view_handler()
        .do_refresh_materialized_view(ctx.clone(), mv_table, catalog, database, view_name, None)
        .await?;

    ctx.evict_table_from_cache(catalog, database, view_name)?;
    let refreshed_mv = ctx.get_table(catalog, database, view_name).await?;
    check_expected_table_id(refreshed_mv.get_id(), Some(expected_mv_id))?;
    if !is_materialized_view_engine(refreshed_mv.engine()) {
        return Err(ErrorCode::InvalidOperation(format!(
            "Materialized view maintenance target changed: '{database}.{view_name}' was replaced after data refresh"
        )));
    }
    let mv_data_changed = refreshed_mv.get_table_info().ident.seq != before_seq;

    let mut idx_blocks = 0u64;
    let mut idx_counts = ComponentBlockCounts::default();
    let mut hit_limit = false;
    let vector_threshold = ctx.get_settings().get_vector_index_build_threshold()? as usize;
    let allow_vc =
        has_refresh_virtual_column_privilege(ctx.clone(), catalog, database, view_name).await;
    if let Ok(fuse_mv) = FuseTable::try_from_table(refreshed_mv.as_ref())
        && let Some(digest) = compute_refresh_digest(fuse_mv, vector_threshold, false, allow_vc)
    {
        let snap_loc = fuse_mv.snapshot_loc();
        let known_clean = snap_loc.as_deref().is_some_and(|loc| {
            RefreshCleanLedger::instance().is_known_clean(
                &ctx.get_tenant().tenant,
                catalog,
                expected_mv_id,
                loc,
                digest,
            )
        });
        if !known_clean {
            let (b, c, lim) = run_full_fuse_table_refresh(
                ctx,
                catalog,
                database,
                expected_db_id,
                view_name,
                expected_mv_id,
                &RefreshComponentFilter::All,
                None,
                None,
                limit,
                false,
                allow_vc,
                true,
                telemetry,
            )
            .await?;
            idx_blocks = b;
            idx_counts = c;
            hit_limit = lim;
        }
    }

    let did_work = mv_data_changed || idx_blocks > 0 || idx_counts.virtual_blocks > 0;
    let read_bytes =
        (ctx.get_scan_progress().get_values().bytes as u64).saturating_sub(scan_before);
    let written_bytes =
        (ctx.get_write_progress().get_values().bytes as u64).saturating_sub(write_before);
    let mut comp_parts = Vec::new();
    if mv_data_changed {
        comp_parts.push("mv".to_string());
    }
    let phys = idx_counts.format_components();
    if phys != "-" {
        comp_parts.push(phys);
    }
    let components = if comp_parts.is_empty() {
        "-".to_string()
    } else {
        comp_parts.join("+")
    };
    let status = if !did_work {
        "CLEAN"
    } else if hit_limit {
        "PARTIAL_LIMIT"
    } else {
        "REFRESHED"
    };

    Ok((did_work, RefreshRowSummary {
        database: database.to_string(),
        object: view_name.to_string(),
        kind: "MATERIALIZED VIEW",
        components,
        refreshed_blocks: idx_blocks,
        read_bytes,
        written_bytes,
        status,
        duration_ms: mv_start.elapsed().as_millis() as u64,
        error: None,
    }))
}

async fn refresh_external_table_cache(
    ctx: &Arc<QueryContext>,
    catalog: &str,
    database: &str,
    expected_db_id: Option<u64>,
    object: &str,
) -> Result<RefreshRowSummary> {
    let ext_start = Instant::now();
    resolve_verified_database(ctx, catalog, database, expected_db_id)
        .await?
        .refresh_table(object)
        .await?;
    Ok(RefreshRowSummary {
        database: database.to_string(),
        object: object.to_string(),
        kind: "EXTERNAL TABLE",
        components: "cache".to_string(),
        refreshed_blocks: 0,
        read_bytes: 0,
        written_bytes: 0,
        status: "REFRESHED",
        duration_ms: ext_start.elapsed().as_millis() as u64,
        error: None,
    })
}

/// Top-level unified `REFRESH` execution entry point.
pub(super) async fn execute_refresh(
    ctx: &Arc<QueryContext>,
    plan: &RefreshPlan,
) -> Result<PipelineBuildResult> {
    match &plan.scope {
        RefreshScope::Object {
            catalog,
            database,
            object,
            component,
            pinned_target,
        } => {
            let telemetry = RefreshTelemetry::new(format!("OBJECT({database}.{object})"));
            telemetry.add_targets(1);
            let row = execute_single_object_refresh(
                ctx,
                plan,
                catalog,
                database,
                object,
                component,
                pinned_target.get(),
                &telemetry,
            )
            .await?;
            telemetry.inc_completed();
            telemetry.log_object_converged(&row);
            telemetry.log_summary(ctx);
            if plan.legacy_scalar_output {
                PipelineBuildResult::from_blocks(vec![build_scalar_data_block(
                    row.refreshed_blocks,
                )])
            } else {
                PipelineBuildResult::from_blocks(vec![build_summary_data_block(&[row])])
            }
        }
        RefreshScope::Database {
            catalog,
            database,
            pinned_db_id,
        } => {
            let telemetry = RefreshTelemetry::new(format!("DATABASE({database})"));
            let rows = execute_multi_object_refresh(
                ctx,
                catalog,
                Some(database.as_str()),
                pinned_db_id.get(),
                plan.limit,
                &telemetry,
            )
            .await?;
            telemetry.log_summary(ctx);
            PipelineBuildResult::from_blocks(vec![build_summary_data_block(&rows)])
        }
        RefreshScope::All { catalog } => {
            let telemetry = RefreshTelemetry::new("ALL".to_string());
            let rows =
                execute_multi_object_refresh(ctx, catalog, None, None, plan.limit, &telemetry)
                    .await?;
            telemetry.log_summary(ctx);
            PipelineBuildResult::from_blocks(vec![build_summary_data_block(&rows)])
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_single_object_refresh(
    ctx: &Arc<QueryContext>,
    plan: &RefreshPlan,
    catalog: &str,
    database: &str,
    object: &str,
    component: &RefreshComponentFilter,
    pinned_target: Option<(u64, u64)>,
    telemetry: &RefreshTelemetry,
) -> Result<RefreshRowSummary> {
    let obj_start = Instant::now();
    telemetry.set_phase("object", 0, format!("{database}.{object}"));
    telemetry.emit_status(ctx);

    let table = ctx.get_table(catalog, database, object).await?;
    let expected_db_id = if table.is_temp() {
        None
    } else {
        let db_obj = resolve_verified_database(
            ctx,
            catalog,
            database,
            pinned_target.map(|(db_id, _)| db_id),
        )
        .await?;
        Some(db_obj.get_db_info().database_id.db_id)
    };
    check_expected_table_id(table.get_id(), pinned_target.map(|(_, tbl_id)| tbl_id))?;

    if is_dynamic_table_engine(table.engine()) {
        return Err(ErrorCode::BadArguments(format!(
            "DYNAMIC TABLE '{database}.{object}' alters query-visible data and is excluded from unified REFRESH; run `REFRESH DYNAMIC TABLE {database}.{object}` explicitly"
        )));
    }

    if is_materialized_view_engine(table.engine())
        && matches!(component, RefreshComponentFilter::All)
    {
        if plan.selection.is_some() {
            return Err(ErrorCode::BadArguments(
                "WHERE clause is not supported when refreshing a MATERIALIZED VIEW",
            ));
        }
        LicenseManagerSwitch::instance()
            .check_enterprise_enabled(ctx.get_license_key(), Feature::MaterializedView)?;
        let mv_id = table.get_id();
        let (_, row) = refresh_materialized_view_object(
            ctx,
            catalog,
            database,
            expected_db_id,
            object,
            mv_id,
            table,
            plan.limit,
            telemetry,
        )
        .await?;
        return Ok(row);
    }

    if FuseTable::try_from_table(table.as_ref()).is_err() {
        if !matches!(component, RefreshComponentFilter::All) {
            let _ = FuseTable::try_from_table(table.as_ref())?;
        }
        if !is_refreshable_external_engine(table.engine()) {
            return Err(ErrorCode::BadArguments(format!(
                "REFRESH is not supported for {} object '{database}.{object}'",
                table.engine()
            )));
        }
        if plan.selection.is_some() {
            return Err(ErrorCode::BadArguments(
                "WHERE clause is not supported when refreshing an external table",
            ));
        }
        if plan.limit == Some(0) {
            return Ok(RefreshRowSummary {
                database: database.to_string(),
                object: object.to_string(),
                kind: "EXTERNAL TABLE",
                components: "-".to_string(),
                refreshed_blocks: 0,
                read_bytes: 0,
                written_bytes: 0,
                status: "CLEAN",
                duration_ms: obj_start.elapsed().as_millis() as u64,
                error: None,
            });
        }
        return refresh_external_table_cache(ctx, catalog, database, expected_db_id, object).await;
    }

    // Fuse table (or explicit `REFRESH <type> INDEX ON <mv>`).
    table.check_mutable_for_maintenance()?;
    if matches!(component, RefreshComponentFilter::StoredColumns { .. }) {
        LicenseManagerSwitch::instance()
            .check_enterprise_enabled(ctx.get_license_key(), Feature::ComputedColumn)?;
    }
    let allow_stored_in_all = LicenseManagerSwitch::instance()
        .check_enterprise_enabled(ctx.get_license_key(), Feature::ComputedColumn)
        .is_ok();
    let allow_virtual_in_all = match component {
        RefreshComponentFilter::All => {
            has_refresh_virtual_column_privilege(ctx.clone(), catalog, database, object).await
        }
        RefreshComponentFilter::VirtualColumns { .. } => true,
        _ => false,
    };
    let (loc_sel, push_down) =
        resolve_refresh_filter(ctx, &table, &plan.location_selection, &plan.selection)?;

    let expected_table_id = table.get_id();
    let kind = if is_materialized_view_engine(table.engine()) {
        "MATERIALIZED VIEW"
    } else {
        "TABLE"
    };

    let scan_before = ctx.get_scan_progress().get_values().bytes as u64;
    let write_before = ctx.get_write_progress().get_values().bytes as u64;
    // Legacy scalar statements run in a single unbounded quantum to preserve 1:1 commit count.
    let (total_blocks, total_counts, hit_limit) = run_full_fuse_table_refresh(
        ctx,
        catalog,
        database,
        expected_db_id,
        object,
        expected_table_id,
        component,
        loc_sel,
        push_down,
        plan.limit,
        allow_stored_in_all,
        allow_virtual_in_all,
        !plan.legacy_scalar_output,
        telemetry,
    )
    .await?;

    let read_bytes =
        (ctx.get_scan_progress().get_values().bytes as u64).saturating_sub(scan_before);
    let written_bytes =
        (ctx.get_write_progress().get_values().bytes as u64).saturating_sub(write_before);
    let status = if total_blocks == 0 && total_counts.virtual_blocks == 0 {
        "CLEAN"
    } else if hit_limit {
        "PARTIAL_LIMIT"
    } else {
        "REFRESHED"
    };
    Ok(RefreshRowSummary {
        database: database.to_string(),
        object: object.to_string(),
        kind,
        components: total_counts.format_components(),
        refreshed_blocks: total_blocks,
        read_bytes,
        written_bytes,
        status,
        duration_ms: obj_start.elapsed().as_millis() as u64,
        error: None,
    })
}

#[allow(clippy::too_many_arguments)]
async fn run_full_fuse_table_refresh(
    ctx: &Arc<QueryContext>,
    catalog: &str,
    database: &str,
    expected_db_id: Option<u64>,
    object: &str,
    expected_table_id: u64,
    component: &RefreshComponentFilter,
    loc_sel: Option<RefreshSelection>,
    push_down: Option<PushDownInfo>,
    user_limit: Option<u64>,
    allow_stored_in_all: bool,
    allow_virtual_in_all: bool,
    enable_quantum_budget: bool,
    telemetry: &RefreshTelemetry,
) -> Result<(u64, ComponentBlockCounts, bool)> {
    if user_limit == Some(0) {
        let _ = execute_single_fuse_quantum(
            ctx,
            catalog,
            database,
            expected_db_id,
            object,
            expected_table_id,
            component,
            loc_sel,
            push_down,
            RefreshPlanBudget {
                user_block_limit: Some(0),
                allow_stored_in_all,
                allow_virtual_in_all,
                ..Default::default()
            },
            0,
            telemetry,
        )
        .await?;
        return Ok((0, ComponentBlockCounts::default(), false));
    }

    let unfiltered_all = matches!(component, RefreshComponentFilter::All)
        && loc_sel.is_none()
        && push_down.is_none()
        && user_limit.is_none();

    let mut clean_segments: HashSet<Location> = HashSet::new();
    let mut proven_clean_segments: HashSet<Location> = HashSet::new();
    let deferred_cache = DeferredRefreshPlanCache::default();
    let mut expected_digest: Option<Option<u64>> = None;
    let mut digest_drifted = false;
    let mut baseline_segments: Option<HashSet<Location>> = None;
    let mut superseded_replan_budget = MAX_OCC_SUPERSEDED_REPLANS;
    let mut quantum_cap = DEFAULT_QUANTUM_WEIGHTED_BYTES;
    let mut total_blocks = 0u64;
    let mut total_counts = ComponentBlockCounts::default();
    let mut wave = 0usize;
    let mut hit_limit = false;

    loop {
        ctx.check_aborting()
            .map_err(|e| e.with_context("refreshing table"))?;
        let remaining_limit = user_limit.map(|lim| lim.saturating_sub(total_blocks));
        if remaining_limit == Some(0) {
            hit_limit = true;
            break;
        }
        telemetry.set_phase("table", wave, format!("{database}.{object}"));
        let step = execute_single_fuse_quantum(
            ctx,
            catalog,
            database,
            expected_db_id,
            object,
            expected_table_id,
            component,
            loc_sel.clone(),
            push_down.clone(),
            RefreshPlanBudget {
                user_block_limit: remaining_limit,
                quantum_weighted_bytes: (enable_quantum_budget && loc_sel.is_none())
                    .then_some(quantum_cap),
                skip_segments: (!clean_segments.is_empty()).then_some(&clean_segments),
                baseline_segments: baseline_segments.as_ref(),
                deferred_cache: Some(&deferred_cache),
                allow_stored_in_all,
                allow_virtual_in_all,
            },
            wave,
            telemetry,
        )
        .await?;

        let out = match step {
            QuantumStep::NoDirtyWork {
                planned_digest,
                pinned_cert,
            } => {
                match expected_digest {
                    None => expected_digest = Some(planned_digest),
                    Some(prev) if prev != planned_digest => digest_drifted = true,
                    _ => {}
                }
                if unfiltered_all && !digest_drifted {
                    if wave == 0
                        && let Some(cert) = &pinned_cert
                    {
                        // Every segment in the pinned snapshot had 0 dirty blocks.
                        proven_clean_segments.extend(cert.segments.iter().cloned());
                    }
                    try_certify_and_mark_clean(
                        &ctx.get_tenant().tenant,
                        catalog,
                        expected_table_id,
                        expected_digest.flatten(),
                        pinned_cert.as_ref(),
                        &proven_clean_segments,
                    );
                }
                break;
            }
            QuantumStep::Executed(out) => *out,
        };

        match expected_digest {
            None => expected_digest = Some(out.planned_digest),
            Some(prev) if prev != out.planned_digest => digest_drifted = true,
            _ => {}
        }

        total_blocks += out.refreshed_blocks;
        total_counts.merge(out.counts);
        proven_clean_segments.extend(out.newly_clean_segments.iter().cloned());
        proven_clean_segments.extend(out.committed_clean_segments.iter().cloned());
        clean_segments.extend(out.newly_clean_segments);
        clean_segments.extend(out.completed_segments);
        clean_segments.extend(out.committed_clean_segments);
        if out.duration_ms > SOFT_QUANTUM_TARGET_MS {
            quantum_cap = (quantum_cap / 2).max(MIN_QUANTUM_WEIGHTED_BYTES);
        }

        if user_limit.is_some_and(|lim| total_blocks >= lim) {
            hit_limit = !out.exhausted_snapshot;
            break;
        }
        if out.superseded_uncommitted {
            if superseded_replan_budget > 0 {
                superseded_replan_budget -= 1;
                deferred_cache.clear();
                baseline_segments = out.post_cert.map(|c| c.segments.into_iter().collect());
                wave += 1;
                continue;
            }
            return Err(ErrorCode::StorageOther(format!(
                "Concurrent modifications repeatedly superseded refresh on '{database}.{object}' after {MAX_OCC_SUPERSEDED_REPLANS} retries"
            )));
        }
        if out.exhausted_snapshot || !enable_quantum_budget || loc_sel.is_some() {
            if unfiltered_all && out.exhausted_snapshot && !digest_drifted {
                try_certify_and_mark_clean(
                    &ctx.get_tenant().tenant,
                    catalog,
                    expected_table_id,
                    expected_digest.flatten(),
                    out.post_cert.as_ref(),
                    &proven_clean_segments,
                );
            }
            break;
        }
        if baseline_segments.is_none() {
            baseline_segments = Some(out.baseline_segments.into_iter().collect());
        }
        wave += 1;
    }

    Ok((total_blocks, total_counts, hit_limit))
}

struct MultiTableState {
    database: String,
    db_id: u64,
    table_name: String,
    table_id: u64,
    allow_virtual: bool,
    expected_digest: Option<u64>,
    digest_drifted: bool,
    quantum_cap: u64,
    clean_segments: HashSet<Location>,
    proven_clean_segments: HashSet<Location>,
    baseline_segments: Option<HashSet<Location>>,
    deferred_cache: DeferredRefreshPlanCache,
    superseded_replan_budget: usize,
    total_blocks: u64,
    total_counts: ComponentBlockCounts,
    read_bytes: u64,
    written_bytes: u64,
    duration_ms: u64,
    waves_executed: usize,
    _claim: TableRefreshClaimGuard,
}

#[allow(clippy::too_many_arguments)]
fn finalize_converged_table(
    summary_rows: &mut Vec<RefreshRowSummary>,
    telemetry: &RefreshTelemetry,
    dirty_gauge: &mut DirtyObjectsGaugeGuard,
    database: String,
    object: String,
    counts: ComponentBlockCounts,
    refreshed_blocks: u64,
    read_bytes: u64,
    written_bytes: u64,
    hit_limit: bool,
    duration_ms: u64,
) {
    let row = RefreshRowSummary {
        database,
        object,
        kind: "TABLE",
        components: counts.format_components(),
        refreshed_blocks,
        read_bytes,
        written_bytes,
        status: if hit_limit {
            "PARTIAL_LIMIT"
        } else {
            "REFRESHED"
        },
        duration_ms,
        error: None,
    };
    telemetry.inc_completed();
    telemetry.log_object_converged(&row);
    summary_rows.push(row);
    dirty_gauge.dec_one();
}

#[allow(clippy::too_many_arguments)]
fn record_failed_object(
    summary_rows: &mut Vec<RefreshRowSummary>,
    telemetry: &RefreshTelemetry,
    database: String,
    object: String,
    kind: &'static str,
    components: String,
    refreshed_blocks: u64,
    read_bytes: u64,
    written_bytes: u64,
    duration_ms: u64,
    err_msg: String,
) {
    metrics_inc_refresh_errors(1);
    telemetry.inc_failed();
    telemetry.log_object_failed(&database, &object, kind, &err_msg);
    summary_rows.push(RefreshRowSummary {
        database,
        object,
        kind,
        components,
        refreshed_blocks,
        read_bytes,
        written_bytes,
        status: "FAILED",
        duration_ms,
        error: Some(err_msg),
    });
}

/// Discovers and executes multi-object `REFRESH ALL` / `REFRESH DATABASE`
/// across the 3 DAG tiers (`Tier 1: Base Fuse Tables` -> `Tier 2: Materialized Views` ->
/// `Tier 3: External/Iceberg Table Caches`) with Wave-0 Fast-Lane + Cost-Weighted DRR.
async fn execute_multi_object_refresh(
    ctx: &Arc<QueryContext>,
    catalog: &str,
    target_database: Option<&str>,
    pinned_db_id: Option<u64>,
    global_block_limit: Option<u64>,
    telemetry: &RefreshTelemetry,
) -> Result<Vec<RefreshRowSummary>> {
    let catalog_obj = ctx.get_catalog(catalog).await?;
    let tenant = ctx.get_tenant();

    let db_list = if let Some(db_name) = target_database {
        vec![resolve_verified_database(ctx, catalog, db_name, pinned_db_id).await?]
    } else {
        catalog_obj
            .list_databases(&tenant)
            .await?
            .into_iter()
            .filter(|db| {
                !db.engine().eq_ignore_ascii_case("SYSTEM")
                    && !(catalog == CATALOG_DEFAULT && is_system_database(db.name()))
                    && !db.name().eq_ignore_ascii_case("information_schema")
                    && !db.name().eq_ignore_ascii_case("system")
            })
            .collect()
    };

    let vector_threshold = ctx.get_settings().get_vector_index_build_threshold()? as usize;
    let allow_stored = LicenseManagerSwitch::instance()
        .check_enterprise_enabled(ctx.get_license_key(), Feature::ComputedColumn)
        .is_ok();
    let allow_mv = LicenseManagerSwitch::instance()
        .check_enterprise_enabled(ctx.get_license_key(), Feature::MaterializedView)
        .is_ok();

    let mut total_scanned = 0usize;
    let mut fast_skipped = 0usize;
    let mut tier1_candidates: Vec<(u64, String, u64, String, u64, bool)> = Vec::new();
    let mut tier2_mv_nodes: Vec<MvNode<(String, u64, String)>> = Vec::new();
    let mut tier3_external: Vec<(String, u64, String)> = Vec::new();
    let mut summary_rows: Vec<RefreshRowSummary> = Vec::new();

    for db in &db_list {
        ctx.check_aborting()
            .map_err(|e| e.with_context("discovering refresh targets"))?;
        let db_name = db.name().to_string();
        let db_id = db.get_db_info().database_id.db_id;
        let list_res = if db.engine().eq_ignore_ascii_case("SYSTEM") {
            catalog_obj.list_tables(&tenant, &db_name).await
        } else {
            db.list_tables().await
        };
        let tables = match list_res {
            Ok(t) => t,
            Err(err) if err.is_abort() => return Err(err),
            Err(err) => {
                if target_database.is_some() {
                    return Err(err);
                }
                record_failed_object(
                    &mut summary_rows,
                    telemetry,
                    db_name,
                    "*".to_string(),
                    "DATABASE",
                    "-".to_string(),
                    0,
                    0,
                    0,
                    0,
                    err.message(),
                );
                continue;
            }
        };

        for tbl in tables {
            total_scanned += 1;
            let info = tbl.get_table_info();
            let tbl_name = info.name.clone();
            let engine = tbl.engine();

            // Explicitly exclude DYNAMIC TABLE, logical VIEW, and STREAM objects from batch REFRESH.
            if is_dynamic_table_engine(engine)
                || engine.eq_ignore_ascii_case("VIEW")
                || tbl.is_stream()
            {
                continue;
            }

            if is_materialized_view_engine(engine) {
                if allow_mv {
                    let src_id = info.meta.materialized_view_source_table_id().ok();
                    tier2_mv_nodes.push(MvNode {
                        table_id: tbl.get_id(),
                        source_table_id: src_id,
                        sort_key: (db_name.clone(), tbl_name.clone()),
                        payload: (db_name.clone(), db_id, tbl_name),
                    });
                }
                continue;
            }

            if let Ok(fuse) = FuseTable::try_from_table(tbl.as_ref()) {
                if tbl.check_mutable_for_maintenance().is_err() {
                    continue;
                }
                let allow_vc = if fuse.enable_virtual_column() {
                    has_refresh_virtual_column_privilege(ctx.clone(), catalog, &db_name, &tbl_name)
                        .await
                } else {
                    false
                };
                let Some(digest) =
                    compute_refresh_digest(fuse, vector_threshold, allow_stored, allow_vc)
                else {
                    fast_skipped += 1;
                    continue;
                };
                let Some(snap_loc) = fuse.snapshot_loc() else {
                    fast_skipped += 1;
                    continue;
                };
                if RefreshCleanLedger::instance().is_known_clean(
                    &tenant.tenant,
                    catalog,
                    tbl.get_id(),
                    &snap_loc,
                    digest,
                ) {
                    fast_skipped += 1;
                    continue;
                };
                let size_hint = info.meta.statistics.compressed_data_bytes;
                tier1_candidates.push((
                    size_hint,
                    db_name.clone(),
                    db_id,
                    tbl_name,
                    tbl.get_id(),
                    allow_vc,
                ));
            } else if is_refreshable_external_engine(engine) {
                tier3_external.push((db_name.clone(), db_id, tbl_name));
            }
        }
    }

    if fast_skipped > 0 {
        metrics_inc_refresh_fast_skipped_objects(fast_skipped as u64);
        telemetry.inc_fast_skipped(fast_skipped);
    }

    tier1_candidates.sort_by(|a, b| (a.0, &a.1, &a.3).cmp(&(b.0, &b.1, &b.3)));
    let ordered_mvs = topological_sort_mvs(tier2_mv_nodes);
    tier3_external.sort_by(|a, b| (&a.0, &a.2).cmp(&(&b.0, &b.2)));

    telemetry.add_targets(tier1_candidates.len() + ordered_mvs.len() + tier3_external.len());
    telemetry.log_discovery(
        total_scanned,
        tier1_candidates.len(),
        ordered_mvs.len(),
        tier3_external.len(),
        fast_skipped,
    );

    if global_block_limit == Some(0) {
        return Ok(summary_rows);
    }

    let mut remaining_global_blocks = global_block_limit;
    let mut dirty_gauge = DirtyObjectsGaugeGuard::new();
    dirty_gauge.add(tier1_candidates.len());

    // =========================================================================
    // TIER 1: Base Fuse Tables — Wave 0 Fast-Lane + Wave 1..N Cost-Weighted DRR
    // =========================================================================
    let mut drr_queue: CostDrrQueue<MultiTableState> =
        CostDrrQueue::new(DEFAULT_QUANTUM_WEIGHTED_BYTES);

    for (_, db_name, db_id, tbl_name, table_id, allow_vc) in tier1_candidates {
        if remaining_global_blocks == Some(0) {
            dirty_gauge.dec_one();
            continue;
        }
        ctx.check_aborting()
            .map_err(|e| e.with_context("executing Tier-1 Wave-0 refresh"))?;

        let Some(claim) =
            RefreshCleanLedger::instance().try_claim_table(&tenant.tenant, catalog, table_id)
        else {
            dirty_gauge.dec_one();
            telemetry.inc_completed();
            summary_rows.push(RefreshRowSummary {
                database: db_name,
                object: tbl_name,
                kind: "TABLE",
                components: "-".to_string(),
                refreshed_blocks: 0,
                read_bytes: 0,
                written_bytes: 0,
                status: "SKIPPED_BUSY",
                duration_ms: 0,
                error: None,
            });
            continue;
        };

        let deferred_cache = DeferredRefreshPlanCache::default();
        telemetry.set_phase("1/3(tables)", 0, format!("{db_name}.{tbl_name}"));
        let res = execute_single_fuse_quantum(
            ctx,
            catalog,
            &db_name,
            Some(db_id),
            &tbl_name,
            table_id,
            &RefreshComponentFilter::All,
            None,
            None,
            RefreshPlanBudget {
                user_block_limit: remaining_global_blocks,
                quantum_weighted_bytes: Some(DEFAULT_QUANTUM_WEIGHTED_BYTES),
                skip_segments: None,
                baseline_segments: None,
                deferred_cache: Some(&deferred_cache),
                allow_stored_in_all: allow_stored,
                allow_virtual_in_all: allow_vc,
            },
            0,
            telemetry,
        )
        .await;

        match res {
            Ok(QuantumStep::NoDirtyWork {
                planned_digest,
                pinned_cert,
            }) => {
                if let Some(cert) = &pinned_cert {
                    let proven: HashSet<Location> = cert.segments.iter().cloned().collect();
                    try_certify_and_mark_clean(
                        &tenant.tenant,
                        catalog,
                        table_id,
                        planned_digest,
                        Some(cert),
                        &proven,
                    );
                }
                metrics_inc_refresh_fast_skipped_objects(1);
                telemetry.inc_fast_skipped(1);
                telemetry.inc_completed();
                dirty_gauge.dec_one();
            }
            Ok(QuantumStep::Executed(out)) => {
                let mut proven_clean_segments: HashSet<Location> =
                    out.newly_clean_segments.iter().cloned().collect();
                proven_clean_segments.extend(out.committed_clean_segments.iter().cloned());

                if let Some(rem) = &mut remaining_global_blocks {
                    *rem = rem.saturating_sub(out.refreshed_blocks);
                }
                let hit_global_limit =
                    remaining_global_blocks == Some(0) && !out.exhausted_snapshot;
                if out.exhausted_snapshot || hit_global_limit {
                    if out.exhausted_snapshot {
                        try_certify_and_mark_clean(
                            &tenant.tenant,
                            catalog,
                            table_id,
                            out.planned_digest,
                            out.post_cert.as_ref(),
                            &proven_clean_segments,
                        );
                    }
                    finalize_converged_table(
                        &mut summary_rows,
                        telemetry,
                        &mut dirty_gauge,
                        db_name,
                        tbl_name,
                        out.counts,
                        out.refreshed_blocks,
                        out.read_bytes,
                        out.written_bytes,
                        hit_global_limit,
                        out.duration_ms,
                    );
                } else {
                    let mut clean_segments: HashSet<Location> =
                        out.newly_clean_segments.into_iter().collect();
                    clean_segments.extend(out.completed_segments);
                    clean_segments.extend(out.committed_clean_segments);
                    let baseline_segments: Option<HashSet<Location>> = if out.superseded_uncommitted
                    {
                        deferred_cache.clear();
                        out.post_cert.map(|c| c.segments.into_iter().collect())
                    } else {
                        Some(out.baseline_segments.into_iter().collect())
                    };
                    let quantum_cap = if out.duration_ms > SOFT_QUANTUM_TARGET_MS {
                        (DEFAULT_QUANTUM_WEIGHTED_BYTES / 2).max(MIN_QUANTUM_WEIGHTED_BYTES)
                    } else {
                        DEFAULT_QUANTUM_WEIGHTED_BYTES
                    };
                    clean_segments.shrink_to_fit();
                    let leftover =
                        DEFAULT_QUANTUM_WEIGHTED_BYTES.saturating_sub(out.weighted_bytes);
                    drr_queue.push(
                        MultiTableState {
                            database: db_name,
                            db_id,
                            table_name: tbl_name,
                            table_id,
                            allow_virtual: allow_vc,
                            expected_digest: out.planned_digest,
                            digest_drifted: false,
                            quantum_cap,
                            clean_segments,
                            proven_clean_segments,
                            baseline_segments,
                            deferred_cache,
                            superseded_replan_budget: MAX_OCC_SUPERSEDED_REPLANS,
                            total_blocks: out.refreshed_blocks,
                            total_counts: out.counts,
                            read_bytes: out.read_bytes,
                            written_bytes: out.written_bytes,
                            duration_ms: out.duration_ms,
                            waves_executed: 1,
                            _claim: claim,
                        },
                        leftover,
                    );
                }
            }
            Err(err) if err.is_abort() || ctx.check_aborting().is_err() => return Err(err),
            Err(err) => {
                record_failed_object(
                    &mut summary_rows,
                    telemetry,
                    db_name,
                    tbl_name,
                    "TABLE",
                    "-".to_string(),
                    0,
                    0,
                    0,
                    0,
                    err.message(),
                );
                dirty_gauge.dec_one();
            }
        }
    }

    // Wave 1..N Cost-Weighted DRR across remaining large multi-quantum tables.
    while let Some((mut st, granted_budget)) = drr_queue.next_turn() {
        if remaining_global_blocks == Some(0) {
            finalize_converged_table(
                &mut summary_rows,
                telemetry,
                &mut dirty_gauge,
                st.database,
                st.table_name,
                st.total_counts,
                st.total_blocks,
                st.read_bytes,
                st.written_bytes,
                true,
                st.duration_ms,
            );
            continue;
        }

        ctx.check_aborting()
            .map_err(|e| e.with_context("executing Tier-1 Cost-DRR refresh"))?;
        let wave = st.waves_executed;
        let effective_budget = granted_budget.min(st.quantum_cap);
        telemetry.set_phase(
            "1/3(tables)",
            wave,
            format!("{}.{}", st.database, st.table_name),
        );

        let res = execute_single_fuse_quantum(
            ctx,
            catalog,
            &st.database,
            Some(st.db_id),
            &st.table_name,
            st.table_id,
            &RefreshComponentFilter::All,
            None,
            None,
            RefreshPlanBudget {
                user_block_limit: remaining_global_blocks,
                quantum_weighted_bytes: Some(effective_budget),
                skip_segments: (!st.clean_segments.is_empty()).then_some(&st.clean_segments),
                baseline_segments: st.baseline_segments.as_ref(),
                deferred_cache: Some(&st.deferred_cache),
                allow_stored_in_all: allow_stored,
                allow_virtual_in_all: st.allow_virtual,
            },
            wave,
            telemetry,
        )
        .await;

        match res {
            Ok(QuantumStep::NoDirtyWork {
                planned_digest,
                pinned_cert,
            }) => {
                if st.expected_digest != planned_digest {
                    st.digest_drifted = true;
                }
                if !st.digest_drifted {
                    if st.baseline_segments.is_none()
                        && let Some(cert) = &pinned_cert
                    {
                        st.proven_clean_segments
                            .extend(cert.segments.iter().cloned());
                    }
                    try_certify_and_mark_clean(
                        &tenant.tenant,
                        catalog,
                        st.table_id,
                        st.expected_digest,
                        pinned_cert.as_ref(),
                        &st.proven_clean_segments,
                    );
                }
                finalize_converged_table(
                    &mut summary_rows,
                    telemetry,
                    &mut dirty_gauge,
                    st.database,
                    st.table_name,
                    st.total_counts,
                    st.total_blocks,
                    st.read_bytes,
                    st.written_bytes,
                    false,
                    st.duration_ms,
                );
            }
            Ok(QuantumStep::Executed(out)) => {
                if st.expected_digest != out.planned_digest {
                    st.digest_drifted = true;
                }
                st.total_blocks += out.refreshed_blocks;
                st.total_counts.merge(out.counts);
                st.read_bytes += out.read_bytes;
                st.written_bytes += out.written_bytes;
                st.duration_ms += out.duration_ms;
                st.proven_clean_segments
                    .extend(out.newly_clean_segments.iter().cloned());
                st.proven_clean_segments
                    .extend(out.committed_clean_segments.iter().cloned());
                st.clean_segments.extend(out.newly_clean_segments);
                st.clean_segments.extend(out.completed_segments);
                st.clean_segments.extend(out.committed_clean_segments);
                st.waves_executed += 1;
                if out.duration_ms > SOFT_QUANTUM_TARGET_MS {
                    st.quantum_cap = (st.quantum_cap / 2).max(MIN_QUANTUM_WEIGHTED_BYTES);
                }
                if let Some(rem) = &mut remaining_global_blocks {
                    *rem = rem.saturating_sub(out.refreshed_blocks);
                }
                let hit_global_limit =
                    remaining_global_blocks == Some(0) && !out.exhausted_snapshot;
                if out.superseded_uncommitted && !hit_global_limit {
                    if st.superseded_replan_budget > 0 {
                        st.superseded_replan_budget -= 1;
                        st.deferred_cache.clear();
                        st.baseline_segments = out
                            .post_cert
                            .as_ref()
                            .map(|c| c.segments.iter().cloned().collect());
                        drr_queue.requeue(st, granted_budget, out.weighted_bytes);
                    } else {
                        record_failed_object(
                            &mut summary_rows,
                            telemetry,
                            st.database,
                            st.table_name,
                            "TABLE",
                            st.total_counts.format_components(),
                            st.total_blocks,
                            st.read_bytes,
                            st.written_bytes,
                            st.duration_ms,
                            format!(
                                "Concurrent modifications repeatedly superseded refresh after {MAX_OCC_SUPERSEDED_REPLANS} retries"
                            ),
                        );
                        dirty_gauge.dec_one();
                    }
                    continue;
                }
                if out.exhausted_snapshot || hit_global_limit {
                    if out.exhausted_snapshot && !st.digest_drifted {
                        try_certify_and_mark_clean(
                            &tenant.tenant,
                            catalog,
                            st.table_id,
                            st.expected_digest,
                            out.post_cert.as_ref(),
                            &st.proven_clean_segments,
                        );
                    }
                    finalize_converged_table(
                        &mut summary_rows,
                        telemetry,
                        &mut dirty_gauge,
                        st.database,
                        st.table_name,
                        st.total_counts,
                        st.total_blocks,
                        st.read_bytes,
                        st.written_bytes,
                        hit_global_limit,
                        st.duration_ms,
                    );
                } else {
                    if st.baseline_segments.is_none() {
                        st.baseline_segments = Some(out.baseline_segments.into_iter().collect());
                    }
                    drr_queue.requeue(st, granted_budget, out.weighted_bytes);
                }
            }
            Err(err) if err.is_abort() || ctx.check_aborting().is_err() => return Err(err),
            Err(err) => {
                record_failed_object(
                    &mut summary_rows,
                    telemetry,
                    st.database,
                    st.table_name,
                    "TABLE",
                    st.total_counts.format_components(),
                    st.total_blocks,
                    st.read_bytes,
                    st.written_bytes,
                    st.duration_ms,
                    err.message(),
                );
                dirty_gauge.dec_one();
            }
        }
    }

    // =========================================================================
    // TIER 2: Materialized Views (Topologically Ordered + Physical MV Indexes)
    // =========================================================================
    for mv_node in ordered_mvs {
        if remaining_global_blocks == Some(0) {
            break;
        }
        ctx.check_aborting()
            .map_err(|e| e.with_context("executing Tier-2 Materialized View refresh"))?;
        let expected_mv_id = mv_node.table_id;
        let (db_name, db_id, view_name) = mv_node.payload;
        telemetry.set_phase("2/3(mvs)", 0, format!("{db_name}.{view_name}"));
        telemetry.emit_status(ctx);

        let mv_start = Instant::now();
        let mv_res = async {
            ctx.evict_table_from_cache(catalog, &db_name, &view_name)?;
            let mv_table = ctx.get_table(catalog, &db_name, &view_name).await?;
            refresh_materialized_view_object(
                ctx,
                catalog,
                &db_name,
                Some(db_id),
                &view_name,
                expected_mv_id,
                mv_table,
                remaining_global_blocks,
                telemetry,
            )
            .await
        }
        .await;

        match mv_res {
            Ok((true, row)) => {
                if let Some(rem) = &mut remaining_global_blocks {
                    *rem = rem.saturating_sub(row.refreshed_blocks);
                }
                telemetry.inc_completed();
                telemetry.log_object_converged(&row);
                summary_rows.push(row);
            }
            Ok((false, _)) => {
                metrics_inc_refresh_fast_skipped_objects(1);
                telemetry.inc_fast_skipped(1);
                telemetry.inc_completed();
            }
            Err(err) if err.is_abort() || ctx.check_aborting().is_err() => return Err(err),
            Err(err) => {
                record_failed_object(
                    &mut summary_rows,
                    telemetry,
                    db_name,
                    view_name,
                    "MATERIALIZED VIEW",
                    "-".to_string(),
                    0,
                    0,
                    0,
                    mv_start.elapsed().as_millis() as u64,
                    err.message(),
                );
            }
        }
    }

    // =========================================================================
    // TIER 3: External / Iceberg Table Metadata Caches
    // =========================================================================
    for (db_name, db_id, tbl_name) in tier3_external {
        if remaining_global_blocks == Some(0) {
            break;
        }
        ctx.check_aborting()
            .map_err(|e| e.with_context("executing Tier-3 external cache refresh"))?;
        telemetry.set_phase("3/3(external)", 0, format!("{db_name}.{tbl_name}"));
        telemetry.emit_status(ctx);
        let ext_start = Instant::now();
        match refresh_external_table_cache(ctx, catalog, &db_name, Some(db_id), &tbl_name).await {
            Ok(row) => {
                telemetry.inc_completed();
                telemetry.log_object_converged(&row);
                summary_rows.push(row);
            }
            Err(err) if err.is_abort() || ctx.check_aborting().is_err() => return Err(err),
            Err(err) => {
                record_failed_object(
                    &mut summary_rows,
                    telemetry,
                    db_name,
                    tbl_name,
                    "EXTERNAL TABLE",
                    "cache".to_string(),
                    0,
                    0,
                    0,
                    ext_start.elapsed().as_millis() as u64,
                    err.message(),
                );
            }
        }
    }

    Ok(summary_rows)
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;

    fn loc(s: &str) -> Location {
        (s.to_string(), 4)
    }

    #[test]
    fn test_topological_sort_mvs_orders_dependency_chains_and_breaks_ties() {
        let nodes = vec![
            MvNode {
                table_id: 30,
                source_table_id: Some(20),
                sort_key: ("db".to_string(), "mv_stage3".to_string()),
                payload: "mv_stage3",
            },
            MvNode {
                table_id: 20,
                source_table_id: Some(10),
                sort_key: ("db".to_string(), "mv_stage2".to_string()),
                payload: "mv_stage2",
            },
            MvNode {
                table_id: 40,
                source_table_id: Some(2),
                sort_key: ("db".to_string(), "mv_alpha".to_string()),
                payload: "mv_alpha",
            },
            MvNode {
                table_id: 10,
                source_table_id: Some(1),
                sort_key: ("db".to_string(), "mv_stage1".to_string()),
                payload: "mv_stage1",
            },
        ];

        let sorted: Vec<&str> = topological_sort_mvs(nodes)
            .into_iter()
            .map(|n| n.payload)
            .collect();
        assert_eq!(sorted, vec![
            "mv_alpha",
            "mv_stage1",
            "mv_stage2",
            "mv_stage3"
        ]);
    }

    #[test]
    fn test_cost_drr_queue_prevents_huge_table_starvation() {
        let quantum = 256;
        let mut q = CostDrrQueue::new(quantum);
        q.push(("huge", 3usize), 0);
        q.push(("med_a", 2usize), 0);
        q.push(("med_b", 2usize), 0);

        let mut turn_order = Vec::new();
        while let Some(((name, mut turns_left), granted)) = q.next_turn() {
            turn_order.push(name);
            turns_left -= 1;
            let spent = if name == "huge" { 300 } else { 64 };
            if turns_left > 0 {
                q.requeue((name, turns_left), granted, spent);
            }
        }

        assert_eq!(&turn_order[..3], &["huge", "med_a", "med_b"]);
        assert_eq!(turn_order.len(), 7);
    }

    #[test]
    fn test_clean_snapshot_certification_rejects_concurrent_append_ddl_occ_and_replacement() {
        let s0 = Uuid::from_u128(1);
        let s1 = Uuid::from_u128(2);
        let s_concurrent = Uuid::from_u128(3);
        let base_segs = vec![loc("seg_a0"), loc("seg_b0")];
        let dirty = HashSet::from([1usize]);
        let empty = HashSet::new();
        let receipt_s1 = RefreshCommittedSnapshot {
            snapshot_id: s1,
            prev_snapshot_id: Some(s0),
            committed_base_segment_indices: HashSet::from([1usize]),
            superseded_base_segment_indices: HashSet::new(),
            replacement_segments: HashSet::from([loc("seg_b1")]),
            committed_replacements: vec![(1usize, loc("seg_b1"))],
        };

        // 1. Direct child commit recorded in `commit_receipt` certifies replacement `seg_b1`.
        let post_segs = vec![loc("seg_a0"), loc("seg_b1")];
        let committed = verify_direct_quantum_replacements(
            s0,
            &base_segs,
            s1,
            Some(s0),
            &post_segs,
            &dirty,
            &empty,
            Some(&receipt_s1),
        );
        assert_eq!(committed, vec![loc("seg_b1")]);
        let mut proven: HashSet<Location> = HashSet::from([loc("seg_a0")]);
        proven.extend(committed);
        assert_eq!(
            can_certify_snapshot_clean(Some(77), Some(77), &post_segs, &proven),
            Some(77)
        );

        // 2. Concurrent DDL changed definition digest (77 -> 88): certification rejected.
        assert_eq!(
            can_certify_snapshot_clean(Some(77), Some(88), &post_segs, &proven),
            None
        );

        // 3. Concurrent INSERT appended `seg_c_new` after commit (`prev_snapshot_id = s1 != s0`): rejected.
        let appended_segs = vec![loc("seg_a0"), loc("seg_b1"), loc("seg_c_new")];
        assert!(
            verify_direct_quantum_replacements(
                s0,
                &base_segs,
                s_concurrent,
                Some(s1),
                &appended_segs,
                &dirty,
                &empty,
                Some(&receipt_s1),
            )
            .is_empty()
        );
        assert_eq!(
            can_certify_snapshot_clean(Some(77), Some(77), &appended_segs, &proven),
            None
        );

        // 4. OCC rebase against concurrent `OPTIMIZE` (`prev_snapshot_id = s_concurrent != s0`)
        //    that replaced `seg_b0` with `seg_b_opt` (dropping our planned replacement): rejected!
        let occ_rebased_segs = vec![loc("seg_a0"), loc("seg_b_opt")];
        let occ_receipt = RefreshCommittedSnapshot {
            snapshot_id: s1,
            prev_snapshot_id: Some(s_concurrent),
            committed_base_segment_indices: HashSet::new(),
            superseded_base_segment_indices: HashSet::from([1usize]),
            replacement_segments: HashSet::new(),
            committed_replacements: Vec::new(),
        };
        let occ_committed = verify_direct_quantum_replacements(
            s0,
            &base_segs,
            s1,
            Some(s_concurrent),
            &occ_rebased_segs,
            &dirty,
            &empty,
            Some(&occ_receipt),
        );
        assert!(occ_committed.is_empty());
        let occ_proven = HashSet::from([loc("seg_a0")]);
        assert_eq!(
            can_certify_snapshot_clean(Some(77), Some(77), &occ_rebased_segs, &occ_proven),
            None
        );

        // 5. Concurrent partial single-index refresh committed `s_concurrent` directly on top of `s0`
        //    (`prev_snapshot_id == Some(s0)`, `seg_b0 -> seg_b_partial`), causing this `All` quantum's
        //    `CommitSink` to exit via `is_noop_against` (`committed_receipt = None`): MUST reject!
        let partial_segs = vec![loc("seg_a0"), loc("seg_b_partial")];
        assert!(
            verify_direct_quantum_replacements(
                s0,
                &base_segs,
                s_concurrent,
                Some(s0),
                &partial_segs,
                &dirty,
                &empty,
                None,
            )
            .is_empty()
        );
        // Even if receipt is non-None, replacement segment identity mismatch MUST reject!
        let mismatched_receipt = RefreshCommittedSnapshot {
            snapshot_id: s_concurrent,
            prev_snapshot_id: Some(s0),
            committed_base_segment_indices: HashSet::from([1usize]),
            superseded_base_segment_indices: HashSet::new(),
            replacement_segments: HashSet::from([loc("seg_b1")]),
            committed_replacements: vec![(1usize, loc("seg_b1"))],
        };
        assert!(
            verify_direct_quantum_replacements(
                s0,
                &base_segs,
                s_concurrent,
                Some(s0),
                &partial_segs,
                &dirty,
                &empty,
                Some(&mismatched_receipt),
            )
            .is_empty()
        );

        // 6. Stored-resized segment on a Vector-indexed table (`uncertifiable_seg_indices`)
        //    validates replacement lineage without certifying the resized segment prematurely.
        let both_touched = HashSet::from([0usize, 1usize]);
        let uncertifiable = HashSet::from([1usize]);
        let post_both = vec![loc("seg_a1"), loc("seg_b1")];
        let receipt_both = RefreshCommittedSnapshot {
            snapshot_id: s1,
            prev_snapshot_id: Some(s0),
            committed_base_segment_indices: HashSet::from([0usize, 1usize]),
            superseded_base_segment_indices: HashSet::new(),
            replacement_segments: HashSet::from([loc("seg_a1"), loc("seg_b1")]),
            committed_replacements: vec![(0usize, loc("seg_a1")), (1usize, loc("seg_b1"))],
        };
        assert_eq!(
            verify_direct_quantum_replacements(
                s0,
                &base_segs,
                s1,
                Some(s0),
                &post_both,
                &both_touched,
                &uncertifiable,
                Some(&receipt_both),
            ),
            vec![loc("seg_a1")]
        );
    }
}
