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

use std::collections::HashSet;
use std::sync::Arc;

use databend_common_ast::ast::Expr;
use databend_common_catalog::database::Database;
use databend_common_catalog::lock::LockTableOption;
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableExt;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ComputedExpr;
use databend_common_license::license::Feature;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_pipeline::core::ExecutionInfo;
use databend_common_pipeline::core::LockGuard;
use databend_common_pipeline::core::always_callback;
use databend_common_sql::plans::RefreshComponentFilter;
use databend_common_sql::plans::RefreshSelection;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::PlannedUnifiedRefresh;
use databend_common_storages_fuse::operations::RefreshCleanLedger;
use databend_common_storages_fuse::operations::RefreshCommitOutcome;
use databend_common_storages_fuse::operations::RefreshCommitReceipt;
use databend_common_storages_fuse::operations::compute_refresh_digest;
use databend_common_storages_fuse::operations::plan_unified_refresh;
use databend_common_storages_fuse::operations::virtual_column_source_fields;

use super::filter::resolve_refresh_filter;
use crate::interpreters::common::MaintenanceMeter;
use crate::interpreters::common::MaintenanceReport;
use crate::interpreters::common::MaintenanceStatus;
use crate::interpreters::common::block_count;
use crate::interpreters::common::check_expected_table_id;
use crate::physical_plans::build_refresh_physical_plan;
use crate::pipelines::executor::ExecutorSettings;
use crate::pipelines::executor::PipelineCompleteExecutor;
use crate::schedulers::build_query_pipeline_without_render_result_set;
use crate::sessions::QueryContext;
use crate::sessions::TableContextCluster;
use crate::sessions::TableContextLicense;
use crate::sessions::TableContextQueryState;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTableAccess;
use crate::sessions::TableContextTableManagement;
use crate::sessions::TableContextTelemetry;

/// The name of the action in the report.
pub(super) const REFRESH: &str = "REFRESH";

/// Plans again this often if other statements replace the segments being refreshed.
const MAX_REPLANS: usize = 3;

/// A table as resolved when the statement started. Later loads must find the same IDs.
#[derive(Clone)]
pub(super) struct RefreshTarget {
    pub catalog: String,
    pub database: String,
    /// `None` for a temporary table.
    pub database_id: Option<u64>,
    pub table: String,
    pub table_id: u64,
}

impl RefreshTarget {
    pub fn label(&self) -> String {
        format!("{}.{}", self.database, self.table)
    }

    pub fn report(&self, status: MaintenanceStatus) -> MaintenanceReport {
        MaintenanceReport::new(&self.database, &self.table, REFRESH, status)
    }

    async fn load(&self, ctx: &Arc<QueryContext>) -> Result<Arc<dyn Table>> {
        ctx.evict_table_from_cache(&self.catalog, &self.database, &self.table)?;
        let table = ctx
            .get_table(&self.catalog, &self.database, &self.table)
            .await?;
        if let Some(id) = self.database_id {
            resolve_database(ctx, &self.catalog, &self.database, Some(id)).await?;
        }
        check_expected_table_id(table.get_id(), Some(self.table_id))?;
        table.check_mutable_for_maintenance()?;
        Ok(table)
    }
}

/// Resolves a database, which must have the ID `expected_id` if given.
pub(super) async fn resolve_database(
    ctx: &Arc<QueryContext>,
    catalog: &str,
    database: &str,
    expected_id: Option<u64>,
) -> Result<Arc<dyn Database>> {
    let resolved = ctx
        .get_catalog(catalog)
        .await?
        .get_database(&ctx.get_tenant(), database)
        .await?;
    let id = resolved.get_db_info().database_id.db_id;
    match expected_id {
        Some(expected) if id != expected => Err(ErrorCode::InvalidOperation(format!(
            "Maintenance target changed: database '{database}' resolved to id {id}, expected {expected}"
        ))),
        _ => Ok(resolved),
    }
}

/// What to refresh of a table.
pub(super) struct RefreshRequest {
    pub component: RefreshComponentFilter,
    pub location_selection: Option<RefreshSelection>,
    pub selection: Option<Expr>,
    pub limit: Option<u64>,
}

impl RefreshRequest {
    pub fn all(limit: Option<u64>) -> Self {
        Self {
            component: RefreshComponentFilter::All,
            location_selection: None,
            selection: None,
            limit,
        }
    }

    /// Whether a refresh that finds nothing more to do proves that the table misses nothing.
    fn covers_table(&self) -> bool {
        self.component == RefreshComponentFilter::All
            && self.location_selection.is_none()
            && self.selection.is_none()
            && self.limit.is_none()
    }

    fn check_license(&self, ctx: &QueryContext, table: &FuseTable) -> Result<()> {
        let stored = match &self.component {
            RefreshComponentFilter::StoredColumns { .. } => true,
            RefreshComponentFilter::All => table
                .schema()
                .fields()
                .iter()
                .any(|field| matches!(field.computed_expr(), Some(ComputedExpr::Stored(_)))),
            _ => false,
        };
        if stored {
            LicenseManagerSwitch::instance()
                .check_enterprise_enabled(ctx.get_license_key(), Feature::ComputedColumn)?;
        }
        Ok(())
    }

    /// Refreshes of ngram indexes and virtual columns wait for each other and for a vacuum of
    /// the virtual columns, instead of building the same files twice. Correctness does not
    /// depend on it: a refresh only adds files, and conflicts are resolved at commit.
    fn needs_table_lock(&self, table: &FuseTable) -> bool {
        if table.is_temp() {
            return false;
        }
        let indexes = &table.get_table_info().meta.indexes;
        let any_ngram = || {
            indexes
                .values()
                .any(|index| index.index_type == TableIndexType::Ngram)
        };
        match &self.component {
            RefreshComponentFilter::All => {
                any_ngram()
                    || (table.enable_virtual_column()
                        && !virtual_column_source_fields(&table.schema()).1.is_empty())
            }
            RefreshComponentFilter::Indexes { names, .. } if names.is_empty() => any_ngram(),
            RefreshComponentFilter::Indexes { names, .. } => names.iter().any(|name| {
                indexes
                    .get(name)
                    .is_some_and(|index| index.index_type == TableIndexType::Ngram)
            }),
            RefreshComponentFilter::VirtualColumns { .. } => true,
            RefreshComponentFilter::StoredColumns { .. } => false,
        }
    }
}

/// The snapshot and the definitions that the clean ledger certifies.
struct CleanProof {
    digest: Option<u64>,
    snapshot: Option<String>,
}

impl CleanProof {
    fn of(ctx: &QueryContext, table: &FuseTable) -> Result<Self> {
        let threshold = ctx.get_settings().get_vector_index_build_threshold()? as usize;
        Ok(Self {
            digest: compute_refresh_digest(table, threshold),
            snapshot: table.snapshot_loc(),
        })
    }

    fn certify(&self, ctx: &QueryContext, target: &RefreshTarget, snapshot: Option<String>) {
        if let (Some(digest), Some(snapshot)) = (self.digest, snapshot) {
            RefreshCleanLedger::instance().mark_clean(
                &ctx.get_tenant().tenant,
                &target.catalog,
                target.table_id,
                snapshot,
                digest,
            );
        }
    }
}

/// Whether `table` is known to miss nothing, from its definition or from an earlier refresh
/// of the same snapshot. Reads no metadata.
pub(super) fn is_known_clean(ctx: &QueryContext, catalog: &str, table: &FuseTable) -> Result<bool> {
    let CleanProof { digest, snapshot } = CleanProof::of(ctx, table)?;
    let (Some(digest), Some(snapshot)) = (digest, snapshot) else {
        return Ok(true);
    };
    Ok(RefreshCleanLedger::instance().is_known_clean(
        &ctx.get_tenant().tenant,
        catalog,
        table.get_id(),
        &snapshot,
        digest,
    ))
}

/// Refreshes one table: reads each block that misses something once, and commits once.
///
/// If other statements replace some of the segments meanwhile, the refresh of the others is
/// kept and the rest is planned again.
pub(super) async fn refresh_table(
    ctx: &Arc<QueryContext>,
    target: &RefreshTarget,
    request: &RefreshRequest,
) -> Result<MaintenanceReport> {
    let meter = MaintenanceMeter::start(ctx);
    let mut report = target.report(MaintenanceStatus::Clean);
    let mut remaining = request.limit;
    let mut first_digest = None;

    for attempt in 0.. {
        if attempt > MAX_REPLANS {
            return Err(ErrorCode::StorageOther(format!(
                "Concurrent statements kept replacing the segments of '{}' during {attempt} refreshes",
                target.label(),
            )));
        }
        ctx.check_aborting()
            .map_err(|e| e.with_context("refreshing table"))?;
        ctx.clear_table_meta_timestamps_cache();
        ctx.clear_pending_round_error();

        let (table, lock_guard) = load_and_lock(ctx, target, request).await?;
        let (location, push_down) =
            resolve_refresh_filter(ctx, &table, &request.location_selection, &request.selection)?;
        let fuse_table = FuseTable::try_from_table(table.as_ref())?;
        request.check_license(ctx, fuse_table)?;
        if attempt == 0 {
            report.blocks_before = block_count(&table);
        }
        report.blocks_after = block_count(&table);
        let proof = CleanProof::of(ctx, fuse_table)?;
        // Blocks refreshed by an earlier attempt prove nothing about other definitions.
        let can_certify =
            request.covers_table() && *first_digest.get_or_insert(proof.digest) == proof.digest;

        let Some(plan) = plan_unified_refresh(
            ctx.clone(),
            fuse_table,
            &request.component,
            push_down,
            location,
            remaining,
        )
        .await?
        else {
            if can_certify {
                proof.certify(ctx, target, proof.snapshot.clone());
            }
            break;
        };

        let exhausted = plan.exhausted_snapshot;
        let deferred = plan.deferred_vector_after_stored;
        let segments = plan.seg_stats.clone();
        let outcome = execute(ctx, target, fuse_table, plan, lock_guard).await?;
        let (superseded, committed) = match outcome {
            RefreshCommitOutcome::SupersededNoop => continue,
            RefreshCommitOutcome::InPlaceNoSnapshot => (HashSet::new(), proof.snapshot.clone()),
            // A commit onto a snapshot this refresh did not plan certifies nothing.
            RefreshCommitOutcome::Committed(snapshot, direct, superseded) => {
                (superseded, direct.then_some(snapshot))
            }
        };
        for (segment, (blocks, components)) in segments {
            if !superseded.contains(&segment) {
                report.refreshed_blocks += blocks;
                report.components.merge(components);
                remaining = remaining.map(|limit| limit.saturating_sub(blocks));
            }
        }
        if !superseded.is_empty() && remaining != Some(0) {
            continue;
        }
        if remaining == Some(0) && (!exhausted || !superseded.is_empty()) {
            report.status = MaintenanceStatus::PartialLimit;
        } else if can_certify && exhausted && !deferred {
            proof.certify(ctx, target, committed);
        }
        break;
    }

    let did_work = report.refreshed_blocks > 0 || report.components.virtual_blocks > 0;
    if did_work && report.status == MaintenanceStatus::Clean {
        report.status = MaintenanceStatus::Done;
    }
    meter.stop(ctx, &mut report);
    report.log();
    Ok(report)
}

/// Loads the table, again after waiting for its lock if the refresh needs that.
async fn load_and_lock(
    ctx: &Arc<QueryContext>,
    target: &RefreshTarget,
    request: &RefreshRequest,
) -> Result<(Arc<dyn Table>, Option<Arc<LockGuard>>)> {
    let table = target.load(ctx).await?;
    if !request.needs_table_lock(FuseTable::try_from_table(table.as_ref())?) {
        return Ok((table, None));
    }
    let guard = ctx
        .clone()
        .acquire_table_lock_by_id(
            &target.catalog,
            target.table_id,
            &LockTableOption::LockWithRetry,
        )
        .await?;
    Ok((target.load(ctx).await?, guard))
}

async fn execute(
    ctx: &Arc<QueryContext>,
    target: &RefreshTarget,
    table: &FuseTable,
    plan: PlannedUnifiedRefresh,
    lock_guard: Option<Arc<LockGuard>>,
) -> Result<RefreshCommitOutcome> {
    let (blocks, total) = plan.workload()?;
    let _work = ctx.track_work(blocks, total);
    ctx.set_status_info(&format!(
        "Building {}",
        plan.components().format_components()
    ));
    let receipt = RefreshCommitReceipt::default();
    let plan = build_refresh_physical_plan(ctx, table, plan, Some(receipt.clone()))?;
    if !ctx.get_cluster().is_empty() {
        ctx.next_exchange_generation();
    }
    let mut build_res = build_query_pipeline_without_render_result_set(ctx, &plan)
        .await
        .inspect_err(|_| ctx.clear_pending_round_error())?;
    build_res.main_pipeline.add_lock_guard(lock_guard);
    build_res.main_pipeline.set_on_finished(always_callback({
        let (ctx, target) = (ctx.clone(), target.clone());
        move |info: &ExecutionInfo| {
            ctx.evict_table_from_cache(&target.catalog, &target.database, &target.table)?;
            info.res.clone()
        }
    }));
    build_res.set_max_threads((ctx.get_settings().get_max_threads()? as usize).max(1));
    let mut pipelines = build_res.sources_pipelines;
    pipelines.push(build_res.main_pipeline);

    let executor = PipelineCompleteExecutor::from_pipelines(
        pipelines,
        ExecutorSettings::try_create(ctx.clone())?,
    )?;
    let result = match ctx.set_executor(executor.get_inner()) {
        Ok(()) => executor.execute().await,
        Err(e) => Err(e),
    };
    drop(executor);
    ctx.clear_pending_round_error();
    result?;
    let outcome = receipt.lock().take();
    outcome.ok_or_else(|| {
        ErrorCode::Internal(format!(
            "refresh of '{}' finished without a commit outcome",
            target.label()
        ))
    })
}
