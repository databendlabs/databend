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

use std::sync::Arc;
use std::time::Instant;

use databend_common_catalog::catalog_kind::CATALOG_DEFAULT;
use databend_common_catalog::database::is_system_database;
use databend_common_catalog::table::*;
use databend_common_exception::*;
use databend_common_license::license::Feature;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_meta_app::schema::*;
use databend_common_sql::plans::*;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations as fuse_ops;
use databend_enterprise_features::materialized_view::get_materialized_view_handler;

use super::dag::*;
use super::fuse_job::*;
use super::telemetry::*;
use crate::interpreters::Interpreter;
use crate::interpreters::access::*;
use crate::interpreters::common::check_expected_table_id;
use crate::pipelines::PipelineBuildResult;
use crate::sessions::*;

pub struct RefreshInterpreter {
    ctx: Arc<QueryContext>,
    plan: RefreshPlan,
}

impl RefreshInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: RefreshPlan) -> Result<Self> {
        Ok(Self { ctx, plan })
    }
}

#[async_trait::async_trait]
impl Interpreter for RefreshInterpreter {
    fn name(&self) -> &str {
        "RefreshInterpreter"
    }
    fn is_maintenance(&self) -> bool {
        true
    }
    fn is_ddl(&self) -> bool {
        false
    }
    fn execute2(&self) -> futures::future::BoxFuture<'_, Result<PipelineBuildResult>> {
        Box::pin(execute_refresh(self.ctx.clone(), self.plan.clone()))
    }
}

fn check_feature(ctx: &QueryContext, f: Feature) -> Result<()> {
    LicenseManagerSwitch::instance().check_enterprise_enabled(ctx.get_license_key(), f)
}

async fn refresh_external_cache(
    ctx: &Arc<QueryContext>,
    t: &TargetIdent,
) -> Result<RefreshRowSummary> {
    let t0 = Instant::now();
    resolve_verified_database(ctx, &t.catalog, &t.database, t.db_id)
        .await?
        .refresh_table(&t.name)
        .await?;
    Ok(t.ok_row("EXTERNAL TABLE", "cache", "REFRESHED").ms(t0))
}

fn verify_mv_target(tbl: &dyn Table, t: &TargetIdent) -> Result<()> {
    check_expected_table_id(tbl.get_id(), Some(t.table_id))?;
    if !is_materialized_view_engine(tbl.engine()) {
        return Err(ErrorCode::InvalidOperation(format!(
            "Materialized view maintenance target changed: '{}' is no longer a MATERIALIZED VIEW",
            t.label()
        )));
    }
    Ok(())
}

async fn refresh_mv_object(
    ctx: &Arc<QueryContext>,
    t: &TargetIdent,
    mv_table: Arc<dyn Table>,
    limit: Option<u64>,
    telemetry: &RefreshTelemetry,
) -> Result<(bool, RefreshRowSummary)> {
    let t0 = Instant::now();
    resolve_verified_database(ctx, &t.catalog, &t.database, t.db_id).await?;
    verify_mv_target(mv_table.as_ref(), t)?;
    check_refresh_mv_source_access(ctx.clone(), mv_table.as_ref()).await?;
    if limit == Some(0) {
        return Ok((false, t.ok_row("MATERIALIZED VIEW", "-", "CLEAN").ms(t0)));
    }
    let (before_seq, (r0, w0)) = (mv_table.get_table_info().ident.seq, progress_bytes(ctx));
    if !ctx.get_cluster().is_empty() {
        ctx.next_exchange_generation();
    }
    let mv_h = get_materialized_view_handler();
    let mv_res = mv_h
        .do_refresh_materialized_view(
            ctx.clone(),
            mv_table,
            &t.catalog,
            &t.database,
            &t.name,
            None,
        )
        .await;
    ctx.clear_pending_round_error();
    mv_res?;
    let refreshed_mv = t.reload(ctx).await?;
    verify_mv_target(refreshed_mv.as_ref(), t)?;
    let mv_changed = refreshed_mv.get_table_info().ident.seq != before_seq;
    let (mut idx_blocks, mut idx_counts, mut hit_limit) =
        (0u64, fuse_ops::ComponentBlockCounts::default(), false);
    if let Ok(fuse_mv) = FuseTable::try_from_table(refreshed_mv.as_ref()) {
        let allow_vc = fuse_mv.enable_virtual_column()
            && has_refresh_virtual_column_privilege(ctx.clone(), &t.catalog, &t.database, &t.name)
                .await;
        let opts = RefreshOpts::all(limit, false, allow_vc);
        let (_, row, hl) =
            refresh_fuse_table(ctx, t, "MATERIALIZED VIEW", opts, "2/3(mvs)", telemetry).await?;
        (idx_blocks, idx_counts, hit_limit) = (row.refreshed_blocks, row.counts, hl);
    }
    let did_work = mv_changed || idx_blocks > 0 || idx_counts.virtual_blocks > 0;
    let phys = idx_counts.format_components();
    let comp = match (mv_changed, phys.as_str()) {
        (true, "-") => "mv".into(),
        (true, p) => format!("mv+{p}"),
        (false, p) => p.to_string(),
    };
    let st = match (did_work, hit_limit) {
        (false, _) => "CLEAN",
        (_, true) => "PARTIAL_LIMIT",
        _ => "REFRESHED",
    };
    let (r1, w1) = progress_bytes(ctx);
    let rw = (r1.saturating_sub(r0), w1.saturating_sub(w0));
    let row = t
        .ok_row("MATERIALIZED VIEW", comp, st)
        .stats(idx_blocks, idx_counts, rw, t0);
    Ok((did_work, row))
}

async fn execute_refresh(ctx: Arc<QueryContext>, plan: RefreshPlan) -> Result<PipelineBuildResult> {
    let scope_name = match &plan.scope {
        RefreshScope::Object {
            database, object, ..
        } => format!("OBJECT({database}.{object})"),
        RefreshScope::Database { database, .. } => format!("DATABASE({database})"),
        RefreshScope::All { .. } => "ALL".into(),
    };
    let telemetry = RefreshTelemetry::new(scope_name);
    let blk = match &plan.scope {
        RefreshScope::Object { .. } => {
            telemetry.update(|s| s.targets += 1);
            let row = execute_single_object(&ctx, &plan, &telemetry).await?;
            telemetry.finish_object(&row);
            if plan.legacy_scalar_output {
                build_scalar_data_block(row.refreshed_blocks)
            } else {
                build_summary_data_block(&[row])
            }
        }
        RefreshScope::Database { .. } | RefreshScope::All { .. } => {
            let (cat, db) = match &plan.scope {
                RefreshScope::Database {
                    catalog,
                    database,
                    pinned_db_id,
                } => (catalog, Some((database.as_str(), pinned_db_id.get()))),
                RefreshScope::All { catalog } => (catalog, None),
                _ => unreachable!(),
            };
            build_summary_data_block(
                &execute_multi_object(&ctx, cat, db, plan.limit, &telemetry).await?,
            )
        }
    };
    telemetry.log_summary(&ctx);
    PipelineBuildResult::from_blocks(vec![blk])
}

async fn execute_single_object(
    ctx: &Arc<QueryContext>,
    plan: &RefreshPlan,
    telemetry: &RefreshTelemetry,
) -> Result<RefreshRowSummary> {
    let RefreshScope::Object {
        catalog,
        database,
        object,
        component,
        pinned_target,
    } = &plan.scope
    else {
        unreachable!();
    };
    let (pinned, t0) = (pinned_target.get(), Instant::now());
    telemetry.set_phase("object", format!("{database}.{object}"));
    telemetry.emit_status(ctx);
    let table = ctx.get_table(catalog, database, object).await?;
    let db_id = if table.is_temp() {
        None
    } else {
        let db = resolve_verified_database(ctx, catalog, database, pinned.map(|(d, _)| d)).await?;
        Some(db.get_db_info().database_id.db_id)
    };
    check_expected_table_id(table.get_id(), pinned.map(|(_, t)| t))?;
    let target = TargetIdent::new(catalog, database, db_id, object, table.get_id());
    let eng = table.engine();
    if is_dynamic_table_engine(eng) {
        return Err(ErrorCode::BadArguments(format!(
            "DYNAMIC TABLE '{database}.{object}' alters query-visible data and is excluded from unified REFRESH; run `REFRESH DYNAMIC TABLE {database}.{object}` explicitly"
        )));
    }
    if is_materialized_view_engine(eng) && matches!(component, RefreshComponentFilter::All) {
        if plan.selection.is_some() {
            return Err(ErrorCode::BadArguments(
                "WHERE clause is not supported when refreshing a MATERIALIZED VIEW",
            ));
        }
        check_feature(ctx, Feature::MaterializedView)?;
        return Ok(
            refresh_mv_object(ctx, &target, table, plan.limit, telemetry)
                .await?
                .1,
        );
    }
    if FuseTable::try_from_table(table.as_ref()).is_err() {
        if !matches!(component, RefreshComponentFilter::All) {
            let _ = FuseTable::try_from_table(table.as_ref())?;
        }
        if !eng.eq_ignore_ascii_case("ICEBERG") {
            return Err(ErrorCode::BadArguments(format!(
                "REFRESH is not supported for {eng} object '{database}.{object}'"
            )));
        }
        if plan.selection.is_some() {
            return Err(ErrorCode::BadArguments(
                "WHERE clause is not supported when refreshing an external table",
            ));
        }
        if plan.limit == Some(0) {
            return Ok(target.ok_row("EXTERNAL TABLE", "-", "CLEAN").ms(t0));
        }
        return refresh_external_cache(ctx, &target).await;
    }
    table.check_mutable_for_maintenance()?;
    let allow_stored = check_feature(ctx, Feature::ComputedColumn).is_ok();
    if matches!(component, RefreshComponentFilter::StoredColumns { .. }) && !allow_stored {
        check_feature(ctx, Feature::ComputedColumn)?;
    }
    let allow_vc = match component {
        RefreshComponentFilter::All => {
            has_refresh_virtual_column_privilege(ctx.clone(), catalog, database, object).await
        }
        RefreshComponentFilter::VirtualColumns { .. } => true,
        _ => false,
    };
    let certify = matches!(component, RefreshComponentFilter::All)
        && plan.location_selection.is_none()
        && plan.selection.is_none()
        && plan.limit.is_none();
    let kind = if is_materialized_view_engine(eng) {
        "MATERIALIZED VIEW"
    } else {
        "TABLE"
    };
    let opts = RefreshOpts {
        comp: component.clone(),
        filter: (plan.location_selection.clone(), plan.selection.clone()),
        limit: plan.limit,
        flags: (allow_stored, allow_vc, certify, false),
    };
    Ok(
        refresh_fuse_table(ctx, &target, kind, opts, "table", telemetry)
            .await?
            .1,
    )
}

async fn execute_multi_object(
    ctx: &Arc<QueryContext>,
    catalog: &str,
    target_db: Option<(&str, Option<u64>)>,
    global_limit: Option<u64>,
    telemetry: &RefreshTelemetry,
) -> Result<Vec<RefreshRowSummary>> {
    let _round_scope = ctx.enter_round_scoped_remote_errors();
    let (catalog_obj, tenant) = (ctx.get_catalog(catalog).await?, ctx.get_tenant());
    let db_list = match target_db {
        Some((db_name, pinned_id)) => {
            vec![resolve_verified_database(ctx, catalog, db_name, pinned_id).await?]
        }
        None => catalog_obj
            .list_databases(&tenant)
            .await?
            .into_iter()
            .filter(|db| {
                let n = db.name();
                !db.engine().eq_ignore_ascii_case("SYSTEM")
                    && !(catalog == CATALOG_DEFAULT && is_system_database(n))
                    && !n.eq_ignore_ascii_case("information_schema")
                    && !n.eq_ignore_ascii_case("system")
            })
            .collect(),
    };
    let v_thresh = ctx.get_settings().get_vector_index_build_threshold()? as usize;
    let allow_stored = check_feature(ctx, Feature::ComputedColumn).is_ok();
    let allow_mv = check_feature(ctx, Feature::MaterializedView).is_ok();
    let ledger = fuse_ops::RefreshCleanLedger::instance();
    let (mut rem_blocks, mut rows) = (global_limit, Vec::new());
    let (mut scanned, mut skipped) = (0usize, 0usize);
    let (mut tier1, mut tier2_mvs, mut tier3_ext) = (Vec::new(), Vec::new(), Vec::new());
    for db in &db_list {
        ctx.check_aborting()
            .map_err(|e| e.with_context("discovering refresh targets"))?;
        let (db_name, db_id) = (db.name().to_string(), db.get_db_info().database_id.db_id);
        let list_res = if db.engine().eq_ignore_ascii_case("SYSTEM") {
            catalog_obj.list_tables(&tenant, &db_name).await
        } else {
            db.list_tables().await
        };
        let tables = match list_res {
            Ok(t) => t,
            Err(err) if err.is_abort() || target_db.is_some() => return Err(err),
            Err(err) => {
                let row = RefreshRowSummary::fail(&db_name, "*", "DATABASE", "-", err.message());
                telemetry.finish_object(&row);
                rows.push(row);
                continue;
            }
        };
        for tbl in tables {
            scanned += 1;
            let info = tbl.get_table_info();
            let (name, eng) = (info.name.clone(), tbl.engine());
            if is_dynamic_table_engine(eng) || eng.eq_ignore_ascii_case("VIEW") || tbl.is_stream() {
                continue;
            }
            let ident = TargetIdent::new(catalog, &db_name, Some(db_id), &name, tbl.get_id());
            if is_materialized_view_engine(eng) {
                if allow_mv {
                    let src = info.meta.materialized_view_source_table_id().ok();
                    tier2_mvs.push(MvNode {
                        table_id: ident.table_id,
                        source_table_id: src,
                        sort_key: (db_name.clone(), name),
                        payload: ident,
                    });
                }
            } else if let Ok(fuse) = FuseTable::try_from_table(tbl.as_ref()) {
                if tbl.check_mutable_for_maintenance().is_err() {
                    continue;
                }
                let allow_vc = fuse.enable_virtual_column()
                    && has_refresh_virtual_column_privilege(ctx.clone(), catalog, &db_name, &name)
                        .await;
                let d = fuse_ops::compute_refresh_digest(fuse, v_thresh, allow_stored, allow_vc);
                match (d, fuse.snapshot_loc()) {
                    (Some(d), Some(loc))
                        if !ledger.is_known_clean(
                            &tenant.tenant,
                            catalog,
                            ident.table_id,
                            &loc,
                            d,
                        ) =>
                    {
                        tier1.push((info.meta.statistics.compressed_data_bytes, ident, allow_vc));
                    }
                    _ => skipped += 1,
                }
            } else if eng.eq_ignore_ascii_case("ICEBERG") {
                tier3_ext.push(ident);
            }
        }
    }
    tier1.sort_by(|a, b| (a.0, &a.1.database, &a.1.name).cmp(&(b.0, &b.1.database, &b.1.name)));
    let ordered_mvs = topological_sort_mvs(tier2_mvs);
    tier3_ext.sort_by(|a, b| (&a.database, &a.name).cmp(&(&b.database, &b.name)));
    let (t1_n, t2_n, t3_n) = (tier1.len(), ordered_mvs.len(), tier3_ext.len());
    telemetry.update(|s| {
        (s.fast_skipped, s.targets) = (s.fast_skipped + skipped, s.targets + t1_n + t2_n + t3_n);
    });
    telemetry.log_discovery(scanned, t1_n, t2_n, t3_n, skipped);
    if global_limit == Some(0) {
        return Ok(rows);
    }
    for (_, t, allow_vc) in tier1 {
        if rem_blocks == Some(0) {
            break;
        }
        let Some(_claim) = ledger.try_claim_table(&tenant.tenant, catalog, t.table_id) else {
            telemetry.update(|s| s.completed += 1);
            rows.push(t.ok_row("TABLE", "-", "SKIPPED_BUSY"));
            continue;
        };
        let (t0, opts) = (
            Instant::now(),
            RefreshOpts::all(rem_blocks, allow_stored, allow_vc),
        );
        let r = refresh_fuse_table(ctx, &t, "TABLE", opts, "1/3(tables)", telemetry).await;
        let res = r.map(|(did, row, _)| did.then_some(row));
        let meta = (&t, "TABLE", "-");
        record_batch_row(ctx, telemetry, &mut rows, &mut rem_blocks, meta, t0, res)?;
    }
    for mv_node in ordered_mvs {
        if rem_blocks == Some(0) {
            break;
        }
        ctx.check_aborting()
            .map_err(|e| e.with_context("executing Tier-2 Materialized View refresh"))?;
        let (t, t0) = (mv_node.payload, Instant::now());
        telemetry.set_phase("2/3(mvs)", t.label());
        telemetry.emit_status(ctx);
        let res = match t.reload(ctx).await {
            Ok(mv) => refresh_mv_object(ctx, &t, mv, rem_blocks, telemetry)
                .await
                .map(|(did, row)| did.then_some(row)),
            Err(e) => Err(e),
        };
        let meta = (&t, "MATERIALIZED VIEW", "-");
        record_batch_row(ctx, telemetry, &mut rows, &mut rem_blocks, meta, t0, res)?;
    }
    for t in tier3_ext {
        if rem_blocks == Some(0) {
            break;
        }
        ctx.check_aborting()
            .map_err(|e| e.with_context("executing Tier-3 external cache refresh"))?;
        let t0 = Instant::now();
        telemetry.set_phase("3/3(external)", t.label());
        telemetry.emit_status(ctx);
        let res = refresh_external_cache(ctx, &t).await.map(Some);
        let meta = (&t, "EXTERNAL TABLE", "cache");
        record_batch_row(ctx, telemetry, &mut rows, &mut rem_blocks, meta, t0, res)?;
    }
    Ok(rows)
}

fn record_batch_row(
    ctx: &QueryContext,
    telemetry: &RefreshTelemetry,
    rows: &mut Vec<RefreshRowSummary>,
    rem_blocks: &mut Option<u64>,
    (t, kind, fcomp): (&TargetIdent, &'static str, &'static str),
    t0: Instant,
    res: Result<Option<RefreshRowSummary>>,
) -> Result<()> {
    match res {
        Ok(Some(row)) => {
            if kind != "EXTERNAL TABLE"
                && let Some(rem) = rem_blocks
            {
                *rem = rem.saturating_sub(row.refreshed_blocks);
            }
            telemetry.finish_object(&row);
            rows.push(row);
        }
        Ok(None) => telemetry.update(|s| {
            s.fast_skipped += 1;
            s.completed += 1;
        }),
        Err(e)
            if ctx.check_aborting().is_err()
                || ctx.get_abort_notify().has_notified()
                || (e.is_abort() && !e.is_abort_propagation()) =>
        {
            return Err(e);
        }
        Err(e) => {
            let row =
                RefreshRowSummary::fail(&t.database, &t.name, kind, fcomp, e.message()).ms(t0);
            telemetry.finish_object(&row);
            rows.push(row);
        }
    }
    Ok(())
}
