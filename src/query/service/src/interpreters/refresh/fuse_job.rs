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
use std::time::Instant;

use databend_common_ast::ast::Expr;
use databend_common_catalog::database::Database;
use databend_common_catalog::lock::LockTableOption;
use databend_common_catalog::table::*;
use databend_common_exception::*;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_pipeline::core::*;
use databend_common_sql::plans::RefreshComponentFilter;
use databend_common_sql::plans::RefreshSelection;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations as fuse_ops;
use parking_lot::Mutex;

use super::filter::resolve_refresh_filter;
use super::telemetry::*;
use crate::interpreters::common::check_expected_table_id;
use crate::physical_plans::*;
use crate::pipelines::executor::*;
use crate::schedulers::build_query_pipeline_without_render_result_set;
use crate::sessions::*;

const MAX_OCC_REPLANS: usize = 3;

#[derive(Clone)]
pub(super) struct TargetIdent {
    pub catalog: String,
    pub database: String,
    pub db_id: Option<u64>,
    pub name: String,
    pub table_id: u64,
}

impl TargetIdent {
    pub fn new(cat: &str, db: &str, db_id: Option<u64>, name: &str, table_id: u64) -> Self {
        Self {
            catalog: cat.into(),
            database: db.into(),
            db_id,
            name: name.into(),
            table_id,
        }
    }
    pub fn label(&self) -> String {
        format!("{}.{}", self.database, self.name)
    }
    pub async fn reload(&self, ctx: &Arc<QueryContext>) -> Result<Arc<dyn Table>> {
        ctx.evict_table_from_cache(&self.catalog, &self.database, &self.name)?;
        ctx.get_table(&self.catalog, &self.database, &self.name)
            .await
    }
    pub async fn load_verified(&self, ctx: &Arc<QueryContext>) -> Result<Arc<dyn Table>> {
        let tbl = self.reload(ctx).await?;
        if !tbl.is_temp() {
            resolve_verified_database(ctx, &self.catalog, &self.database, self.db_id).await?;
        }
        check_expected_table_id(tbl.get_id(), Some(self.table_id))?;
        tbl.check_mutable_for_maintenance()?;
        Ok(tbl)
    }
    pub fn ok_row(
        &self,
        kind: &'static str,
        comp: impl Into<String>,
        st: &'static str,
    ) -> RefreshRowSummary {
        RefreshRowSummary::row(&self.database, &self.name, kind, comp.into(), st)
    }
}

pub(super) struct RefreshOpts {
    pub comp: RefreshComponentFilter,
    pub filter: (Option<RefreshSelection>, Option<Expr>),
    pub limit: Option<u64>,
    pub flags: (bool, bool, bool, bool),
}

impl RefreshOpts {
    pub fn all(limit: Option<u64>, stored: bool, vc: bool) -> Self {
        Self {
            comp: RefreshComponentFilter::All,
            filter: (None, None),
            limit,
            flags: (stored, vc, limit.is_none(), true),
        }
    }
}

pub(super) async fn resolve_verified_database(
    ctx: &Arc<QueryContext>,
    cat: &str,
    db_name: &str,
    exp_id: Option<u64>,
) -> Result<Arc<dyn Database>> {
    let db = ctx
        .get_catalog(cat)
        .await?
        .get_database(&ctx.get_tenant(), db_name)
        .await?;
    let actual = db.get_db_info().database_id.db_id;
    if let Some(exp) = exp_id
        && actual != exp
    {
        return Err(ErrorCode::InvalidOperation(format!(
            "Database maintenance target changed: '{db_name}' resolved to id {actual}, expected {exp}"
        )));
    }
    Ok(db)
}

fn needs_exclusive_lock(fuse: &FuseTable, comp: &RefreshComponentFilter, allow_vc: bool) -> bool {
    if fuse.is_temp() {
        return false;
    }
    let idxs = &fuse.get_table_info().meta.indexes;
    let any_ng = idxs.values().any(|i| i.index_type == TableIndexType::Ngram);
    match comp {
        RefreshComponentFilter::VirtualColumns { .. } => true,
        RefreshComponentFilter::Indexes {
            names,
            expected_type,
            ..
        } => {
            *expected_type == Some(databend_common_ast::ast::TableIndexType::Ngram)
                || (names.is_empty() && any_ng)
                || names.iter().any(|n| {
                    idxs.get(n)
                        .is_some_and(|i| i.index_type == TableIndexType::Ngram)
                })
        }
        RefreshComponentFilter::All => {
            any_ng
                || (allow_vc
                    && fuse.enable_virtual_column()
                    && !fuse_ops::virtual_column_source_fields(&fuse.schema())
                        .1
                        .is_empty())
        }
        RefreshComponentFilter::StoredColumns { .. } => false,
    }
}

fn occ_err(label: &str) -> ErrorCode {
    ErrorCode::StorageOther(format!(
        "Concurrent modifications repeatedly superseded refresh on '{label}' after {MAX_OCC_REPLANS} retries"
    ))
}

pub(super) async fn refresh_fuse_table(
    ctx: &Arc<QueryContext>,
    target: &TargetIdent,
    kind: &'static str,
    opts: RefreshOpts,
    phase: &'static str,
    telemetry: &RefreshTelemetry,
) -> Result<(bool, RefreshRowSummary, bool)> {
    let (allow_stored, allow_vc, certify_clean, fast_skip) = opts.flags;
    let (t0, (r0, w0), label) = (Instant::now(), progress_bytes(ctx), target.label());
    let (mut total_blocks, mut hit_limit) = (0u64, false);
    let mut total_counts = fuse_ops::ComponentBlockCounts::default();
    let mut rem_limit = opts.limit;
    let (mut first_digest, mut drifted) = (None::<Option<u64>>, false);
    let (ledger, tenant) = (
        fuse_ops::RefreshCleanLedger::instance(),
        ctx.get_tenant().tenant,
    );
    for attempt in 0..=MAX_OCC_REPLANS {
        ctx.check_aborting()
            .map_err(|e| e.with_context("refreshing table"))?;
        telemetry.set_phase(phase, label.clone());
        ctx.clear_table_meta_timestamps_cache();
        ctx.clear_pending_round_error();
        let mut table = target.load_verified(ctx).await?;
        let v_thresh = ctx.get_settings().get_vector_index_build_threshold()? as usize;
        if attempt == 0 && fast_skip {
            let f0 = FuseTable::try_from_table(table.as_ref())?;
            let d0 = fuse_ops::compute_refresh_digest(f0, v_thresh, allow_stored, allow_vc);
            let clean = match (d0, f0.snapshot_loc().as_deref()) {
                (None, _) => true,
                (Some(d), Some(l)) => {
                    ledger.is_known_clean(&tenant, &target.catalog, target.table_id, l, d)
                }
                _ => false,
            };
            if clean {
                break;
            }
        }
        let lock_guard = if needs_exclusive_lock(
            FuseTable::try_from_table(table.as_ref())?,
            &opts.comp,
            allow_vc,
        ) {
            drop(table);
            let g = ctx
                .clone()
                .acquire_table_lock_by_id(
                    &target.catalog,
                    target.table_id,
                    &LockTableOption::LockWithRetry,
                )
                .await?;
            table = target.load_verified(ctx).await?;
            g
        } else {
            None
        };
        let (loc_sel, pd) = resolve_refresh_filter(ctx, &table, &opts.filter.0, &opts.filter.1)?;
        let fuse = FuseTable::try_from_table(table.as_ref())?;
        let digest = fuse_ops::compute_refresh_digest(fuse, v_thresh, allow_stored, allow_vc);
        let pinned_loc = fuse.snapshot_loc();
        match first_digest {
            None => first_digest = Some(digest),
            Some(prev) if prev != digest => drifted = true,
            _ => {}
        }
        let Some(p) = fuse_ops::plan_unified_refresh(
            ctx.clone(),
            fuse,
            &opts.comp,
            pd,
            loc_sel,
            rem_limit,
            allow_stored,
            allow_vc,
        )
        .await?
        else {
            if certify_clean
                && !drifted
                && let (Some(d), Some(loc)) = (digest, pinned_loc)
            {
                ledger.mark_clean(&tenant, &target.catalog, target.table_id, loc, d);
            }
            break;
        };
        let (exhausted, deferred_vec) = (p.exhausted_snapshot, p.deferred_vector_after_stored);
        let seg_stats = p.seg_stats.clone();
        let receipt: fuse_ops::RefreshCommitReceipt = Arc::new(Mutex::new(None));
        let plan = build_refresh_physical_plan(ctx, fuse, p, Some(receipt.clone()))?;
        if !ctx.get_cluster().is_empty() {
            ctx.next_exchange_generation();
        }
        let mut br = build_query_pipeline_without_render_result_set(ctx, &plan)
            .await
            .inspect_err(|_| ctx.clear_pending_round_error())?;
        if !br.main_pipeline.is_empty() {
            br.main_pipeline.add_lock_guard(lock_guard);
            let (cb_ctx, t) = (ctx.clone(), target.clone());
            br.main_pipeline
                .set_on_finished(always_callback(move |info: &ExecutionInfo| {
                    cb_ctx.evict_table_from_cache(&t.catalog, &t.database, &t.name)?;
                    info.res.clone()
                }));
            br.set_max_threads((ctx.get_settings().get_max_threads()? as usize).max(1));
            let mut pipes = br.sources_pipelines;
            pipes.push(br.main_pipeline);
            let exec = PipelineCompleteExecutor::from_pipelines(
                pipes,
                ExecutorSettings::try_create(ctx.clone())?,
            )?;
            let res = match ctx.set_executor(exec.get_inner()) {
                Ok(()) => {
                    telemetry.emit_status(ctx);
                    exec.execute().await
                }
                Err(e) => Err(e),
            };
            drop(exec);
            ctx.clear_pending_round_error();
            res?;
        }
        let outcome = receipt.lock().clone();
        if matches!(
            outcome,
            Some(fuse_ops::RefreshCommitOutcome::SupersededNoop)
        ) && attempt < MAX_OCC_REPLANS
        {
            continue;
        }
        let (sup_segs, direct, cert_loc) = match outcome {
            Some(fuse_ops::RefreshCommitOutcome::Committed(loc, direct, sup)) => {
                (sup, direct, Some(loc))
            }
            Some(fuse_ops::RefreshCommitOutcome::InPlaceNoSnapshot) => {
                (HashSet::new(), true, pinned_loc)
            }
            _ => return Err(occ_err(&label)),
        };
        for (&seg_idx, &(blks, cnts)) in &seg_stats {
            if !sup_segs.contains(&seg_idx) {
                total_blocks += blks;
                total_counts.merge(cnts);
                if let Some(rem) = &mut rem_limit {
                    *rem = rem.saturating_sub(blks);
                }
            }
        }
        if !sup_segs.is_empty() && rem_limit != Some(0) {
            if attempt < MAX_OCC_REPLANS {
                continue;
            }
            return Err(occ_err(&label));
        }
        hit_limit = rem_limit == Some(0) && (!exhausted || !sup_segs.is_empty());
        if exhausted
            && sup_segs.is_empty()
            && !deferred_vec
            && certify_clean
            && direct
            && !drifted
            && let (Some(exp_d), Some(loc)) = (first_digest.flatten(), cert_loc)
        {
            ledger.mark_clean(&tenant, &target.catalog, target.table_id, loc, exp_d);
        }
        break;
    }
    let did = total_blocks > 0 || total_counts.virtual_blocks > 0;
    let st = match (did, hit_limit) {
        (false, _) => "CLEAN",
        (_, true) => "PARTIAL_LIMIT",
        _ => "REFRESHED",
    };
    let (r1, w1) = progress_bytes(ctx);
    let rw = (r1.saturating_sub(r0), w1.saturating_sub(w0));
    let row = target
        .ok_row(kind, total_counts.format_components(), st)
        .stats(total_blocks, total_counts, rw, t0);
    Ok((did, row, hit_limit))
}
