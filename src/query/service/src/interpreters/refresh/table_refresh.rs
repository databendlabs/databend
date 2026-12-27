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
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_ast::ast::Expr;
use databend_common_catalog::database::Database;
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableExt;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ComputedExpr;
use databend_common_license::license::Feature;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_pipeline::core::ExecutionInfo;
use databend_common_pipeline::core::LockGuard;
use databend_common_pipeline::core::always_callback;
use databend_common_sql::MetadataRef;
use databend_common_sql::bind_table;
use databend_common_sql::plans::RefreshComponentFilter;
use databend_common_sql::plans::RefreshSelection;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::PlannedUnifiedRefresh;
use databend_common_storages_fuse::operations::RefreshCleanLedger;
use databend_common_storages_fuse::operations::RefreshCommitOutcome;
use databend_common_storages_fuse::operations::RefreshCommitReceipt;
use databend_common_storages_fuse::operations::RefreshPlanOptions;
use databend_common_storages_fuse::operations::compute_refresh_digest;
use databend_common_storages_fuse::operations::plan_unified_refresh;

use super::filter::resolve_refresh_filter;
use crate::interpreters::access::check_refresh_virtual_column_access;
use crate::interpreters::common::MaintenanceMeter;
use crate::interpreters::common::MaintenanceReport;
use crate::interpreters::common::MaintenanceStatus;
use crate::interpreters::common::block_count;
use crate::interpreters::common::check_expected_table_id;
use crate::interpreters::common::segment_claim::MAX_SEGMENT_CLAIM_RETRIES;
use crate::interpreters::common::segment_claim::SegmentClaimAttempt;
use crate::interpreters::common::segment_claim::SegmentClaimCoordinator;
use crate::interpreters::common::segment_claim::sleep_claim_backoff;
use crate::physical_plans::PhysicalPlan;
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

/// Plans again this often if other statements replace the segments being refreshed without progress.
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
    /// Table-scoped `REFRESH` only checks `SUPER` at authorization time when virtual columns are
    /// enabled then. Recheck on reload in case `enable_virtual_column` was turned on meanwhile.
    pub recheck_virtual_column_access: bool,
}

impl RefreshRequest {
    pub fn all(limit: Option<u64>) -> Self {
        Self {
            component: RefreshComponentFilter::All,
            location_selection: None,
            selection: None,
            limit,
            recheck_virtual_column_access: false,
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

/// Plans round 1 of a table refresh without acquiring segment claims, writing to storage, or
/// updating the clean ledger, for `EXPLAIN`.
pub(super) async fn explain_table_refresh(
    ctx: &Arc<QueryContext>,
    target: &RefreshTarget,
    request: &RefreshRequest,
) -> Result<Option<(PhysicalPlan, MetadataRef)>> {
    ctx.clear_table_meta_timestamps_cache();
    let table = target.load(ctx).await?;
    let (location, push_down) =
        resolve_refresh_filter(ctx, &table, &request.location_selection, &request.selection)?;
    let fuse_table = FuseTable::try_from_table(table.as_ref())?;
    if request.recheck_virtual_column_access
        && request.component == RefreshComponentFilter::All
        && fuse_table.enable_virtual_column()
    {
        check_refresh_virtual_column_access(
            ctx.clone(),
            &target.catalog,
            &target.database,
            &target.table,
        )
        .await?;
    }
    request.check_license(ctx, fuse_table)?;

    let batch_block_limit = ctx.get_settings().get_compact_max_block_selection()?.max(1);
    let is_vc_overwrite = matches!(request.component, RefreshComponentFilter::VirtualColumns {
        overwrite: true
    });
    let claims = SegmentClaimCoordinator::new(ctx.as_ref(), true, fuse_table.is_temp())?;
    let (round_block_limit, round_seg_limit) = if is_vc_overwrite {
        (request.limit, None)
    } else {
        let blocks = match request.limit {
            Some(0) => Some(0),
            Some(rem) => Some(rem.min(batch_block_limit)),
            None => Some(batch_block_limit),
        };
        (blocks, claims.max_segments_per_round())
    };

    let Some(plan) = plan_unified_refresh(
        ctx.clone(),
        fuse_table,
        &request.component,
        RefreshPlanOptions {
            push_down,
            location_selection: location,
            block_limit: round_block_limit,
            max_segments: round_seg_limit,
            claimed_segments: None,
        },
    )
    .await?
    .plan
    else {
        return Ok(None);
    };

    let phys_plan = build_refresh_physical_plan(ctx, fuse_table, plan, None)?;
    let (_, metadata) = bind_table(table)?;
    Ok(Some((phys_plan, metadata)))
}

/// Refreshes one table without taking a table lock: reads each block that misses something once
/// and commits in bounded rounds using segment claims so long-running refreshes never block DML
/// and never lose committed progress on conflict or cancellation.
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
    refresh_table_rounds(ctx, target, request, &mut report).await?;
    let did_work = report.refreshed_blocks > 0 || report.components.virtual_blocks > 0;
    if did_work && report.status == MaintenanceStatus::Clean {
        report.status = MaintenanceStatus::Done;
    }
    meter.stop(ctx, &mut report);
    report.log();
    Ok(report)
}

/// Refreshes one table as part of a batch (`OPTIMIZE TABLES REFRESH`), preserving any blocks
/// already committed in earlier bounded rounds in the returned `FAILED` report when a later
/// round errors (non-cancellation).
pub(super) async fn refresh_table_for_batch(
    ctx: &Arc<QueryContext>,
    target: &RefreshTarget,
    request: &RefreshRequest,
    is_canceled: impl Fn(&ErrorCode) -> bool,
) -> Result<MaintenanceReport> {
    let meter = MaintenanceMeter::start(ctx);
    let mut report = target.report(MaintenanceStatus::Clean);
    match refresh_table_rounds(ctx, target, request, &mut report).await {
        Ok(()) => {
            let did_work = report.refreshed_blocks > 0 || report.components.virtual_blocks > 0;
            if did_work && report.status == MaintenanceStatus::Clean {
                report.status = MaintenanceStatus::Done;
            }
        }
        Err(err) if is_canceled(&err) => return Err(err),
        Err(err) => {
            report.status = MaintenanceStatus::Failed;
            report.error = Some(err.message());
        }
    }
    meter.stop(ctx, &mut report);
    report.log();
    Ok(report)
}

async fn refresh_table_rounds(
    ctx: &Arc<QueryContext>,
    target: &RefreshTarget,
    request: &RefreshRequest,
    report: &mut MaintenanceReport,
) -> Result<()> {
    let mut remaining = request.limit;
    let mut first_digest = None;
    let batch_block_limit = ctx.get_settings().get_compact_max_block_selection()?.max(1);
    let is_vc_overwrite = matches!(request.component, RefreshComponentFilter::VirtualColumns {
        overwrite: true
    });
    let mut conflict_retries = 0usize;
    let mut claim_retries = 0usize;
    let mut any_skipped_claimed = false;
    let mut started = false;

    loop {
        if conflict_retries > MAX_REPLANS {
            return Err(ErrorCode::StorageOther(format!(
                "Concurrent statements kept replacing the segments of '{}' during {} refreshes",
                target.label(),
                conflict_retries,
            )));
        }
        ctx.check_aborting()
            .map_err(|e| e.with_context("refreshing table"))?;
        ctx.clear_table_meta_timestamps_cache();
        ctx.clear_pending_round_error();

        let table = target.load(ctx).await?;
        let (location, push_down) =
            resolve_refresh_filter(ctx, &table, &request.location_selection, &request.selection)?;
        let fuse_table = FuseTable::try_from_table(table.as_ref())?;
        if request.recheck_virtual_column_access
            && request.component == RefreshComponentFilter::All
            && fuse_table.enable_virtual_column()
        {
            check_refresh_virtual_column_access(
                ctx.clone(),
                &target.catalog,
                &target.database,
                &target.table,
            )
            .await?;
        }
        request.check_license(ctx, fuse_table)?;
        if !started {
            report.blocks_before = block_count(&table);
            started = true;
        }
        report.blocks_after = block_count(&table);
        let proof = CleanProof::of(ctx, fuse_table)?;
        // Blocks refreshed by an earlier round prove nothing about other definitions.
        let can_certify =
            request.covers_table() && *first_digest.get_or_insert(proof.digest) == proof.digest;

        let claims = SegmentClaimCoordinator::new(ctx.as_ref(), true, fuse_table.is_temp())?;
        let claimed_segments = claims
            .claimed_segments(ctx.as_ref(), target.table_id)
            .await?;

        let (round_block_limit, round_seg_limit) = if is_vc_overwrite {
            (remaining, None)
        } else {
            let blocks = match remaining {
                Some(0) => Some(0),
                Some(rem) => Some(rem.min(batch_block_limit)),
                None => Some(batch_block_limit),
            };
            (blocks, claims.max_segments_per_round())
        };

        let outcome = plan_unified_refresh(
            ctx.clone(),
            fuse_table,
            &request.component,
            RefreshPlanOptions {
                push_down,
                location_selection: location,
                block_limit: round_block_limit,
                max_segments: round_seg_limit,
                claimed_segments: Some(&claimed_segments),
            },
        )
        .await?;
        any_skipped_claimed |= outcome.skipped_claimed;

        let Some(plan) = outcome.plan else {
            if outcome.skipped_claimed && claim_retries < MAX_SEGMENT_CLAIM_RETRIES {
                claim_retries += 1;
                sleep_claim_backoff().await;
                continue;
            }
            if can_certify && !any_skipped_claimed {
                proof.certify(ctx, target, proof.snapshot.clone());
            }
            break;
        };

        let target_segments: Vec<String> = plan
            .seg_stats
            .keys()
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .filter_map(|idx| plan.snapshot.segments.get(idx).map(|loc| loc.0.clone()))
            .collect();
        let claim_guard = match claims
            .try_claim(ctx.clone(), target.table_id, target_segments)
            .await?
        {
            SegmentClaimAttempt::Acquired(guard) => guard,
            SegmentClaimAttempt::Contended => {
                any_skipped_claimed = true;
                if claim_retries >= MAX_SEGMENT_CLAIM_RETRIES {
                    break;
                }
                claim_retries += 1;
                sleep_claim_backoff().await;
                continue;
            }
        };

        let exhausted = plan.exhausted_snapshot;
        let deferred = plan.deferred_vector_after_stored;
        let segments = plan.seg_stats.clone();
        let had_claim = claim_guard.is_some();
        let exec_res = execute(ctx, target, fuse_table, plan, claim_guard).await;
        if had_claim {
            claims.wait_released(ctx.as_ref(), target.table_id).await;
        }
        let outcome = exec_res?;
        let (superseded, committed) = match outcome {
            RefreshCommitOutcome::SupersededNoop => {
                conflict_retries += 1;
                continue;
            }
            RefreshCommitOutcome::InPlaceNoSnapshot => (HashSet::new(), proof.snapshot.clone()),
            // A commit onto a snapshot this refresh did not plan certifies nothing.
            RefreshCommitOutcome::Committed(snapshot, direct, superseded) => {
                (superseded, direct.then_some(snapshot))
            }
        };
        let mut round_blocks = 0u64;
        let mut round_virtual = 0u64;
        for (segment, (blocks, components)) in segments {
            if !superseded.contains(&segment) {
                round_blocks += blocks;
                round_virtual += components.virtual_blocks;
                report.refreshed_blocks += blocks;
                report.components.merge(components);
                remaining = remaining.map(|limit| limit.saturating_sub(blocks));
            }
        }
        let progressed = round_blocks > 0 || round_virtual > 0;
        if progressed {
            conflict_retries = 0;
            claim_retries = 0;
        } else if !superseded.is_empty() {
            conflict_retries += 1;
        }

        if remaining != Some(0)
            && !is_vc_overwrite
            && (!exhausted || !superseded.is_empty())
            && (progressed || !superseded.is_empty())
        {
            continue;
        }
        if remaining == Some(0) && (!exhausted || !superseded.is_empty()) {
            report.status = MaintenanceStatus::PartialLimit;
        } else if can_certify && exhausted && !deferred && !any_skipped_claimed {
            proof.certify(ctx, target, committed);
        }
        break;
    }

    Ok(())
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
