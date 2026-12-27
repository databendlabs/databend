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
use std::sync::Arc;
use std::time::*;

use databend_common_ast::ast::TableIndexType as AstIdxType;
use databend_common_catalog::plan::*;
use databend_common_catalog::session_type::*;
use databend_common_catalog::table::*;
use databend_common_exception::ErrorCode;
use databend_common_expression::types::number::*;
use databend_common_expression::*;
use databend_common_meta_app::principal::*;
use databend_common_meta_app::schema::database_name_ident::*;
use databend_common_meta_app::schema::*;
use databend_common_sql::plans::RefreshComponentFilter;
use databend_common_sql::*;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::*;
use databend_common_storages_fuse::operations::*;
use databend_common_version::BUILD_INFO;
use databend_meta_client::types::MatchSeq;
use databend_query::interpreters::*;
use databend_query::physical_plans::build_refresh_physical_plan;
use databend_query::pipelines::executor::*;
use databend_query::schedulers::*;
use databend_query::sessions::*;
use databend_query::test_kits::*;
use databend_storages_common_cache::*;
use databend_storages_common_table_meta::meta::*;
use databend_storages_common_table_meta::table::*;
use futures_util::TryStreamExt;
use futures_util::future::BoxFuture;
use parking_lot::Mutex;

type Res<T = ()> = anyhow::Result<T>;
type Row = ([String; 5], [u64; 3], Option<String>);

fn rows_ctx(ctx: Arc<QueryContext>, sql: &str) -> BoxFuture<'_, Res<Vec<Row>>> {
    Box::pin(async move {
        let blocks: Vec<_> = execute_query(ctx, sql).await?.try_collect().await?;
        let mut out = Vec::new();
        for b in blocks.iter().filter(|b| b.num_rows() > 0) {
            assert_eq!(b.num_columns(), 10);
            for r in 0..b.num_rows() {
                let cell = |c| b.get_by_offset(c).index(r).unwrap();
                let s = |c| cell(c).into_string().unwrap().to_string();
                let u = |c| {
                    let ScalarRef::Number(NumberScalar::UInt64(n)) = cell(c) else {
                        panic!()
                    };
                    n
                };
                let err = cell(9).into_string().ok().map(str::to_string);
                out.push(([s(0), s(1), s(2), s(3), s(7)], [u(4), u(5), u(6)], err));
            }
        }
        Ok(out)
    })
}

fn run<'a>(
    f: &'a TestFixture,
    us: Option<&'a Arc<Session>>,
    script: &'a str,
) -> BoxFuture<'a, Res> {
    Box::pin(async move {
        let db = f.default_db_name();
        for raw in script.lines().flat_map(|l| l.split(";;")).map(str::trim) {
            if raw.is_empty() {
                continue;
            }
            let item = raw.replace("$D", &db);
            let ctx = match us {
                Some(s) => s.create_query_context(&BUILD_INFO).await?,
                None => f.new_query_ctx().await?,
            };
            let Some((tag, sql)) = item.split_once(" => ") else {
                execute_command(ctx, &item).await?;
                continue;
            };
            if tag == "EMPTY" {
                let r = rows_ctx(ctx.clone(), sql).await?;
                assert!(r.is_empty() && ctx.get_io_stats().read_bytes == 0, "{sql}");
            } else if let Some(n) = tag.strip_prefix("U64:") {
                let b: Vec<_> = execute_query(ctx, sql).await?.try_collect().await?;
                assert_eq!(b[0].columns()[0].index(0).unwrap().to_string(), n, "{sql}");
            } else if let Some(spec) = tag.strip_prefix("ROW:") {
                let r = &rows_ctx(ctx, sql).await?[0];
                let p: Vec<_> = spec.split('|').collect();
                let got = [&*r.0[1], &*r.0[3], &r.1[0].to_string(), &*r.0[4]];
                assert_eq!(got, [p[0], p[1], p[2], p[3]], "{sql}");
            } else {
                let (k, sub) = tag.split_once(':').unwrap_or((tag, ""));
                let exp = [ErrorCode::BAD_ARGUMENTS, ErrorCode::PERMISSION_DENIED]
                    [(k == "DENY") as usize];
                let err = execute_command(ctx, sql).await.unwrap_err();
                assert!(err.code() == exp && err.message().contains(sub), "{err}");
            }
        }
        Ok(())
    })
}

async fn fuse_of(f: &TestFixture, d: &str, t: &str) -> Res<(Arc<QueryContext>, FuseTable)> {
    let ctx = f.new_query_ctx().await?;
    let tbl = ctx.get_table("default", d, t).await?;
    Ok((ctx, FuseTable::try_from_table(tbl.as_ref())?.clone()))
}

async fn seg0(fuse: &FuseTable) -> Res<(Location, Vec<Arc<BlockMeta>>)> {
    let loc = fuse.read_table_snapshot().await?.unwrap().segments[0].clone();
    let seg = SegmentInfoReader::new(fuse.get_operator(), fuse.schema())
        .read(&loc, &CachePolicy::BYPASS)
        .await?;
    Ok((loc, seg.block_metas()?))
}

fn plan1<'a>(
    ctx: Arc<QueryContext>,
    fuse: &'a FuseTable,
    idx: Option<&'a str>,
    pd: Option<PushDownInfo>,
    lim: Option<u64>,
) -> BoxFuture<'a, databend_common_exception::Result<Option<PlannedUnifiedRefresh>>> {
    Box::pin(async move {
        let comp = match idx {
            Some(n) => RefreshComponentFilter::Indexes {
                names: vec![n.into()],
                expected_type: Some(AstIdxType::Inverted),
                segment_locs: None,
            },
            None => RefreshComponentFilter::All,
        };
        let all = idx.is_none();
        plan_unified_refresh(ctx, fuse, &comp, pd, None, lim, all, all).await
    })
}

fn plan_interp(ctx: Arc<QueryContext>, sql: &str) -> BoxFuture<'_, Res<Arc<dyn Interpreter>>> {
    Box::pin(async move {
        let (plan, _) = Planner::new(ctx.clone()).plan_sql(sql).await?;
        Ok(InterpreterFactory::get(ctx, &plan).await?)
    })
}

fn mk_user(name: &str, grants: &[(&GrantObject, UserPrivilegeSet)]) -> UserInfo {
    let mut u = UserInfo::new(name, "%", AuthInfo::None);
    for (o, p) in grants {
        u.grants.grant_privileges(o, *p);
    }
    u
}

async fn as_role(s: &Arc<Session>, u: UserInfo, role: &str) -> anyhow::Result<()> {
    s.set_current_role_checked("public").await?;
    s.set_secondary_roles_checked(Some(vec![])).await?;
    s.set_authed_user(u, None).await?;
    s.set_current_role_checked(role).await?;
    Ok(())
}

#[test]
fn test_unified_refresh_execution_pruning_occ_and_security() -> Res {
    let mut tb = tokio::runtime::Builder::new_multi_thread();
    let rt = tb
        .thread_name("ur_w")
        .thread_stack_size(16 << 20)
        .enable_all()
        .build()?;
    let b = std::thread::Builder::new()
        .name("unified_refresh".into())
        .stack_size(16 << 20);
    b.spawn(move || rt.block_on(Box::pin(run_unified_refresh_suite())))?
        .join()
        .unwrap()
}

async fn run_unified_refresh_suite() -> Res {
    let f = TestFixture::setup().await?;
    f.create_default_database().await?;
    let (db, ctx0) = (f.default_db_name(), f.new_query_ctx().await?);
    let (cat, ten) = (ctx0.get_default_catalog()?, ctx0.get_tenant());
    let sh = |s| run(&f, None, s);
    let snap = |d: &'static str, t: &'static str| {
        let (cat, ten) = (cat.clone(), ten.clone());
        async move {
            let tbl = cat.get_table(&ten, d, t).await?;
            Ok::<_, anyhow::Error>(FuseTable::try_from_table(tbl.as_ref())?.snapshot_loc())
        }
    };

    let s = "USE $D ;; SET enable_compact_after_write = 0 ;; SET enable_table_lock = 1 ;; SET acquire_lock_timeout = 3 ;; CREATE DATABASE db_iso ;; CREATE TABLE db_iso.t_broken (id INT, body STRING) ;; INSERT INTO db_iso.t_broken VALUES (1, 'resilient') ;; CREATE ASYNC INVERTED INDEX idx_b ON db_iso.t_broken(body) ;; CREATE TABLE db_iso.t_healthy (id INT, body STRING, v VARIANT) ENABLE_VIRTUAL_COLUMN = TRUE ;; INSERT INTO db_iso.t_healthy VALUES (1, 'resilient beta', '{\"k\": 42}') ;; CREATE ASYNC INVERTED INDEX idx_h ON db_iso.t_healthy(body) ;; CREATE ASYNC NGRAM INDEX idx_ng ON db_iso.t_healthy(body) gram_size = 3 ;; CREATE DATABASE db_occ ;; CREATE TABLE db_occ.t_noop (id INT, a STRING, b STRING) ;; INSERT INTO db_occ.t_noop VALUES (1, 'alpha', 'beta')";
    sh(s).await?;

    let (ab_ctx, ab_fuse) = fuse_of(&f, "db_iso", "t_healthy").await?;
    ab_ctx.get_abort_notify().notify_waiters();
    let ab_res = plan1(ab_ctx, &ab_fuse, None, None, None).await;
    assert_eq!(ab_res.err().unwrap().code(), ErrorCode::ABORTED_QUERY);

    let (_, b_fuse) = fuse_of(&f, "db_iso", "t_broken").await?;
    let b0_loc = seg0(&b_fuse).await?.1[0].location.0.clone();
    b_fuse.get_operator().delete(&b0_loc).await?;
    let ctx1 = f.new_query_ctx().await?;
    let iso = rows_ctx(ctx1.clone(), "REFRESH DATABASE db_iso").await?;
    let b_row = iso.iter().find(|r| r.0[1] == "t_broken").unwrap();
    assert!(iso.len() == 2 && b_row.0[4] == "FAILED" && b_row.2.is_some());
    let h = iso.iter().find(|r| r.0[1] == "t_healthy").unwrap();
    let exp_h = ["db_iso", "TABLE", "index+virtual", "REFRESHED"];
    assert_eq!([&*h.0[0], &*h.0[2], &*h.0[3], &*h.0[4]], exp_h);
    assert!(h.1[0] == 1 && h.1[1] > 0 && h.1[2] > 0 && h.2.is_none());
    assert!(ctx1.get_write_progress().get_values().bytes > 0);
    let t0 = Instant::now();
    let s = "ROW:t_healthy|-|0|CLEAN => REFRESH db_iso.t_healthy ;; UPDATE db_iso.t_healthy SET body = 'omega zeta' WHERE id = 1 ;; ROW:t_healthy|virtual|1|REFRESHED => REFRESH db_iso.t_healthy";
    sh(s).await?;
    assert!(t0.elapsed() < Duration::from_secs(3));

    let occ_tbl = cat.get_table(&ten, "db_occ", "t_noop").await?;
    let leg = snap("db_occ", "t_noop").await?;
    let options = HashMap::from([
        (OPT_KEY_SNAPSHOT_LOCATION.into(), None),
        (OPT_KEY_LEGACY_SNAPSHOT_LOC.into(), leg),
    ]);
    let req = UpsertTableOptionReq {
        table_id: occ_tbl.get_id(),
        seq: MatchSeq::Exact(occ_tbl.get_table_info().ident.seq),
        options,
    };
    cat.upsert_table_option(&ten, "db_occ", req).await?;
    let s = "CREATE ASYNC INVERTED INDEX idx_a ON db_occ.t_noop(a) ;; CREATE ASYNC INVERTED INDEX idx_b ON db_occ.t_noop(b)";
    sh(s).await?;

    let (occ_ctx, occ_fuse) = fuse_of(&f, "db_occ", "t_noop").await?;
    let p = plan1(occ_ctx.clone(), &occ_fuse, None, None, None)
        .await?
        .unwrap();
    assert_eq!(p.active_indexes.len(), 2);
    let receipt: RefreshCommitReceipt = Arc::new(Mutex::new(None));
    let plan = build_refresh_physical_plan(&occ_ctx, &occ_fuse, p, Some(receipt.clone()))?;
    sh("REFRESH INVERTED INDEX idx_a ON db_occ.t_noop").await?;
    let mut br = build_query_pipeline_without_render_result_set(&occ_ctx, &plan).await?;
    br.set_max_threads(2);
    let mut pipes = br.sources_pipelines;
    pipes.push(br.main_pipeline);
    let settings = ExecutorSettings::try_create(occ_ctx)?;
    PipelineCompleteExecutor::from_pipelines(pipes, settings)?
        .execute()
        .await?;
    assert_eq!(*receipt.lock(), Some(RefreshCommitOutcome::SupersededNoop));
    let s = "ROW:t_noop|index|1|REFRESHED => REFRESH DATABASE db_occ ;; DROP TABLE db_iso.t_broken ;; EMPTY => REFRESH ALL ;; CREATE TABLE t_lim (id INT, body STRING) ROW_PER_BLOCK = 1 ;; INSERT INTO t_lim SELECT number, concat('doc_', to_string(number)) FROM numbers(8) ;; CREATE ASYNC INVERTED INDEX idx_lim ON t_lim(body) ;; REFRESH t_lim WHERE id >= 1 ;; CREATE TABLE t_lo (id INT, g GEOMETRY NULL) ;; INSERT INTO t_lo VALUES (2, to_geometry('POINT(0 0)')) ;; CREATE ASYNC SPATIAL INDEX idx_origin ON t_lo(g) ;; CREATE TABLE t_vcl (id INT, b STRING, v VARIANT) ROW_PER_BLOCK = 1 ENABLE_VIRTUAL_COLUMN = TRUE ;; INSERT INTO t_vcl SELECT number, concat('r_', to_string(number)), parse_json('[]') FROM numbers(8) ;; CREATE ASYNC INVERTED INDEX idx_vcl ON t_vcl(b)";
    sh(s).await?;

    let (lim_ctx, lim_fuse) = fuse_of(&f, &db, "t_lim").await?;
    let lim_b7 = seg0(&lim_fuse).await?.1[7].clone();
    let idx7 = &lim_b7.inverted_index_metas.as_ref().unwrap()[0].location.0;
    lim_fuse.get_operator().delete(idx7).await?;
    let lim_p = plan1(lim_ctx, &lim_fuse, Some("idx_lim"), None, Some(1))
        .await?
        .unwrap();
    assert_eq!((lim_p.parts.len(), lim_p.exhausted_snapshot), (1, false));
    let s = "U64:1 => REFRESH INVERTED INDEX idx_lim ON t_lim LIMIT 1 ;; U64:1 => REFRESH INVERTED INDEX idx_lim ON t_lim";
    sh(s).await?;
    let (lim_ctx2, lim_fuse2) = fuse_of(&f, &db, "t_lim").await?;
    assert!(
        plan1(lim_ctx2, &lim_fuse2, Some("idx_lim"), None, None)
            .await?
            .is_none()
    );

    let (_, lo_fuse) = fuse_of(&f, &db, "t_lo").await?;
    let (lo_op, (lo_loc, _)) = (lo_fuse.get_operator(), seg0(&lo_fuse).await?);
    let lo_seg: SegmentInfo = SegmentInfoReader::new(lo_op.clone(), lo_fuse.schema())
        .read(&lo_loc, &CachePolicy::BYPASS)
        .await?
        .try_into()?;
    let drop_keys = ",\"has_empty_rect\":false,\"is_valid\":true";
    let strip = |s: String| s.replace(drop_keys, "").into_bytes();
    let bb = strip(serde_json::to_string(&lo_seg.blocks)?);
    let sb = strip(serde_json::to_string(&lo_seg.summary)?);
    let mut raw = Vec::from(SegmentInfo::VERSION.to_le_bytes());
    raw.extend([MetaEncoding::Json as u8, MetaCompression::None as u8]);
    for n in [bb.len() as u64, sb.len() as u64] {
        raw.extend(n.to_le_bytes());
    }
    raw.extend([bb, sb].concat());
    lo_op.write(&lo_loc.0, raw).await?;
    FuseCaches::instance().segments.evict(&lo_loc.0);
    fn sp_st(b: &BlockMeta) -> SpatialStatistics {
        b.spatial_stats
            .as_ref()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .clone()
    }
    let leg_st = sp_st(&seg0(&lo_fuse).await?.1[0]);
    assert!(leg_st == SpatialStatistics::default() && !leg_st.is_unindexable());
    sh("ROW:t_lo|index|1|REFRESHED => REFRESH t_lo").await?;
    let built_bms = seg0(&fuse_of(&f, &db, "t_lo").await?.1).await?.1;
    assert!(built_bms[0].spatial_index_location.is_some() && sp_st(&built_bms[0]).is_valid);
    sh("INSERT INTO t_lo VALUES (1, NULL) ;; ROW:t_lo|-|0|CLEAN => REFRESH t_lo LIMIT 1").await?;

    let (_, vcl_fuse) = fuse_of(&f, &db, "t_vcl").await?;
    let vcl7 = seg0(&vcl_fuse).await?.1[7].location.0.clone();
    vcl_fuse.get_operator().delete(&vcl7).await?;
    let s = "ROW:t_vcl|index|1|PARTIAL_LIMIT => REFRESH t_vcl LIMIT 1 ;; DROP TABLE t_vcl ;; CREATE TABLE t_cw (id INT, body STRING) ;; INSERT INTO t_cw VALUES (1,'d1') ;; INSERT INTO t_cw VALUES (2,'d2') ;; INSERT INTO t_cw VALUES (3,'d3') ;; INSERT INTO t_cw VALUES (4,'d4') ;; INSERT INTO t_cw VALUES (5,'d5') ;; INSERT INTO t_cw VALUES (6,'d6') ;; CREATE ASYNC INVERTED INDEX idx_cw ON t_cw(body)";
    sh(s).await?;

    let (_, cw_fuse) = fuse_of(&f, &db, "t_cw").await?;
    let sl = cw_fuse.snapshot_loc().unwrap();
    let snap_cw = cw_fuse.read_table_snapshot().await?.unwrap();
    let op = cw_fuse.get_operator();
    let mut exp_bytes = op.stat(&sl).await?.content_length() as usize;
    for loc in &snap_cw.segments {
        exp_bytes += op.stat(&loc.0).await?.content_length() as usize;
    }
    let rej_path = snap_cw.segments[5].0.clone();
    let orig = op.read(&rej_path).await?.to_vec();
    let slc = CompactSegmentInfo::from_reader(orig.as_slice())?
        .raw_block_metas
        .bytes;
    let off = orig.windows(slc.len()).position(|w| w == &*slc).unwrap();
    let mut bad = orig.clone();
    bad[off..off + slc.len()].fill(0xFF);
    let bad_info = CompactSegmentInfo::from_reader(bad.as_slice())?;
    assert!(bad_info.block_metas().is_err());
    op.write(&rej_path, bad).await?;

    let evict = || {
        FuseCaches::instance().snapshots.evict(&sl);
        for l in &snap_cw.segments {
            FuseCaches::instance().segments.evict(&l.0);
        }
    };
    evict();
    let (p_ctx, p_fuse) = fuse_of(&f, &db, "t_cw").await?;
    let p_tbl = p_ctx.get_table("default", &db, "t_cw").await?;
    let pd = PushDownInfo {
        filters: Some(parse_to_filters(p_ctx.clone(), p_tbl, "id = 6")?),
        ..Default::default()
    };
    let m = p_fuse.get_data_metrics().unwrap();
    let b0 = m.get_read_bytes();
    let p_cw = plan1(p_ctx, &p_fuse, None, Some(pd), None).await?.unwrap();
    assert_eq!((p_cw.parts.len(), m.get_read_bytes() - b0), (1, exp_bytes));

    evict();
    sh("ROW:t_cw|index|1|REFRESHED => REFRESH t_cw WHERE id = 6").await?;
    op.write(&rej_path, orig).await?;
    FuseCaches::instance().segments.evict(&rej_path);
    let s = "ROW:t_cw|index|5|REFRESHED => REFRESH t_cw ;; CREATE TABLE t_mix (id INT, d VARIANT) ROW_PER_BLOCK = 1 ENABLE_VIRTUAL_COLUMN = FALSE ;; INSERT INTO t_mix SELECT number, CASE WHEN number = 9 THEN parse_json('{\"rare_tail\": 99}') ELSE parse_json('[1,2]') END FROM numbers(10) ;; INSERT INTO t_mix VALUES (10, '[10]'), (11, '{}') ;; ALTER TABLE t_mix SET OPTIONS (ENABLE_VIRTUAL_COLUMN = TRUE) ;; U64:10 => REFRESH VIRTUAL COLUMN FOR t_mix ;; U64:0 => REFRESH VIRTUAL COLUMN FOR t_mix ;; U64:10 => REFRESH VIRTUAL COLUMN FOR t_mix OVERWRITE ;; U64:1 => REFRESH VIRTUAL COLUMN FOR t_mix WHERE id = 9 OVERWRITE ;; DENY:sensitive system resource => REFRESH NGRAM INDEX i ON system_history.i ;; DENY:sensitive system resource => REFRESH TABLE system_history.i ;; DENY:sensitive system resource => REFRESH DATABASE system_history";
    sh(s).await?;

    let session = f.default_session();
    let mut admin = session.get_current_user()?;
    admin.grants.grant_role("account_admin".into());
    as_role(&session, admin.clone(), "account_admin").await?;

    let s = "CREATE DATABASE vc_rbac_db ;; CREATE TABLE vc_rbac_db.t_vc (id INT, b STRING, v VARIANT) ENABLE_VIRTUAL_COLUMN = FALSE ;; INSERT INTO vc_rbac_db.t_vc VALUES (1, 'rbac', '{\"s\": 42}') ;; ALTER TABLE vc_rbac_db.t_vc SET OPTIONS (ENABLE_VIRTUAL_COLUMN = TRUE) ;; CREATE ASYNC INVERTED INDEX idx_rbac_b ON vc_rbac_db.t_vc(b) ;; CREATE VIEW vc_rbac_db.v_logical AS SELECT id FROM vc_rbac_db.t_vc ;; CREATE DATABASE db_private ;; CREATE TABLE db_private.t_secret (id INT, body STRING) ;; INSERT INTO db_private.t_secret VALUES (1, 'secret') ;; CREATE ASYNC INVERTED INDEX idx_sec ON db_private.t_secret(body) ;; CREATE DATABASE db_hist_seed ;; CREATE TABLE db_hist_seed.t_hist (id INT, body STRING) ;; INSERT INTO db_hist_seed.t_hist VALUES (1, 'hist') ;; CREATE ASYNC INVERTED INDEX idx_hist ON db_hist_seed.t_hist(body)";
    sh(s).await?;

    let vc_db = cat.get_database(&ten, "vc_rbac_db").await?;
    let vc_db_id = vc_db.get_db_info().database_id.db_id;
    let vc_tid = cat.get_table(&ten, "vc_rbac_db", "t_vc").await?.get_id();
    let db_g = GrantObject::DatabaseById("default".into(), vc_db_id);
    let tbl_g = GrantObject::TableById("default".into(), vc_db_id, vc_tid);
    let p_ua = (UserPrivilegeType::Usage | UserPrivilegeType::Alter).into();
    let p_sa = (UserPrivilegeType::Select | UserPrivilegeType::Alter).into();
    let u_r = mk_user("r", &[(&db_g, p_ua), (&tbl_g, p_sa)]);
    as_role(&session, u_r, "public").await?;
    let s = "DENY => REFRESH VIRTUAL COLUMN FOR vc_rbac_db.t_vc ;; ROW:t_vc|index|1|REFRESHED => REFRESH DATABASE vc_rbac_db ;; EMPTY => REFRESH DATABASE vc_rbac_db";
    sh(s).await?;

    as_role(&session, admin.clone(), "account_admin").await?;
    let s = "ROW:t_vc|virtual|1|REFRESHED => REFRESH DATABASE vc_rbac_db ;; BAD => REFRESH TABLE vc_rbac_db.v_logical";
    sh(s).await?;

    let req = RenameDatabaseReq {
        if_exists: false,
        name_ident: DatabaseNameIdent::new(&ten, "db_hist_seed"),
        new_db_name: "system_history".into(),
    };
    cat.rename_database(req).await?;
    let hist_before = snap("system_history", "t_hist").await?;
    for r in rows_ctx(f.new_query_ctx().await?, "REFRESH ALL").await? {
        assert!(!r.0[0].eq_ignore_ascii_case("system_history"));
    }
    assert_eq!(hist_before, snap("system_history", "t_hist").await?);

    sh("INSERT INTO db_private.t_secret VALUES (2, 'secret2')").await?;
    let secret_before = snap("db_private", "t_secret").await?;
    as_role(&session, mk_user("db_id_pin", &[(&db_g, p_ua)]), "public").await?;
    let rctx = f.new_query_ctx().await?;
    let interp = plan_interp(rctx.clone(), "REFRESH DATABASE vc_rbac_db").await?;

    as_role(&session, admin, "account_admin").await?;
    let s = "ALTER DATABASE vc_rbac_db RENAME TO vc_rbac_moved ;; ALTER DATABASE db_private RENAME TO vc_rbac_db";
    sh(s).await?;
    assert_eq!(
        interp.execute(rctx).await.err().unwrap().code(),
        ErrorCode::INVALID_OPERATION
    );
    assert_eq!(secret_before, snap("vc_rbac_db", "t_secret").await?);

    let s = "CREATE TABLE t_pw (id INT, secret STRING) ;; INSERT INTO t_pw VALUES (1, 'topsecret') ;; CREATE ASYNC INVERTED INDEX idx_sec ON t_pw(secret) ;; CREATE TABLE t_seed (id INT, tup_secret TUPLE(a INT, nested TUPLE(x INT, y INT)), pub_tup TUPLE(p INT, q INT))";
    sh(s).await?;
    let (_, pw_fuse) = fuse_of(&f, &db, "t_pw").await?;
    let real_blk = seg0(&pw_fuse).await?.1[0].location.0.clone();
    let us = f.new_session_with_type(SessionType::MySQL).await?;
    let ux = |s| run(&f, Some(&us), s);

    let pw_db_g = GrantObject::Database("default".into(), db.clone());
    let pw_tbl_g = GrantObject::Table("default".into(), db.clone(), "t_pw".into());
    let ct_tbl_g = GrantObject::Table("default".into(), db.clone(), "t_ctup".into());
    let (p_u, p_a) = (
        UserPrivilegeType::Usage.into(),
        UserPrivilegeType::Alter.into(),
    );
    let mut u = mk_user("alter_only", &[(&pw_db_g, p_u), (&pw_tbl_g, p_a)]);
    set_meta_user(&us, u.clone()).await?;
    let q3 = format!(
        "DENY => REFRESH TABLE $D.t_pw WHERE secret = 'topsecret' ;; ROW:t_pw|-|0|CLEAN => REFRESH TABLE $D.t_pw WHERE block_location = '{real_blk}' LIMIT 0 ;; BAD => REFRESH TABLE $D.t_pw WHERE block_location = 'no/such.parquet' ;; ROW:t_pw|-|0|CLEAN => REFRESH TABLE $D.t_pw LIMIT 0"
    );
    ux(&q3).await?;

    u.grants
        .grant_privileges(&pw_tbl_g, UserPrivilegeType::Select.into());
    u.grants.grant_privileges(&ct_tbl_g, p_sa);
    let ni32 = TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int32)));
    let cf = |n, e| TableField::new(n, ni32.clone()).with_computed_expr(Some(e));
    let seed_tbl = cat.get_table(&ten, &db, "t_seed").await?;
    let mut table_meta = seed_tbl.get_table_info().meta.clone();
    let mut fields = table_meta.schema.fields().clone();
    fields.insert(1, cf("v_shift", ComputedExpr::Virtual("id + 1".into())));
    fields.push(cf("s_leak", ComputedExpr::Stored("tup_secret.2.2".into())));
    fields.push(cf("v_leak", ComputedExpr::Virtual("tup_secret.2.2".into())));
    table_meta.schema = Arc::new(TableSchema::new(fields));
    let name_ident = TableNameIdent::new(&ten, &db, "t_ctup");
    cat.create_table(CreateTableReq {
        create_option: CreateOption::Create,
        catalog_name: None,
        name_ident,
        table_meta,
        source_table_option: None,
        as_dropped: false,
        materialized_view: None,
        clone: None,
        table_properties: None,
        table_partition: None,
    })
    .await?;

    for (t_name, pid, col) in [("t_pw", 9001, "secret"), ("t_ctup", 9004, "tup_secret")] {
        let tbl = cat.get_table(&ten, &db, t_name).await?;
        let action =
            SetSecurityPolicyAction::Set(pid, vec![tbl.schema().field_with_name(col)?.column_id()]);
        let seq = MatchSeq::Exact(tbl.get_table_info().ident.seq);
        let req = SetTableColumnMaskPolicyReq {
            tenant: ten.clone(),
            table_id: tbl.get_id(),
            seq,
            action,
            where_use_unmasked_value: true,
        };
        cat.set_table_column_mask_policy(req).await?;
    }
    set_meta_user(&us, u).await?;

    let s = "BAD => REFRESH TABLE $D.t_pw WHERE id IN (SELECT 1) ;; DENY => REFRESH TABLE $D.t_pw WHERE secret = 'topsecret' ;; ROW:t_pw|-|0|CLEAN => REFRESH TABLE $D.t_pw WHERE id = 1 LIMIT 0 ;; DENY:'tup_secret' => REFRESH TABLE $D.t_ctup WHERE tup_secret.1 = 10 ;; DENY:'tup_secret' => REFRESH TABLE $D.t_ctup WHERE tup_secret.2.2 = 30 ;; DENY:'tup_secret' => REFRESH TABLE $D.t_ctup WHERE tup_secret:nested:y = 30 ;; DENY:'tup_secret' => REFRESH TABLE $D.t_ctup WHERE s_leak = 30 ;; DENY:'tup_secret' => REFRESH TABLE $D.t_ctup WHERE v_leak = 30 ;; DENY:'tup_secret' => REFRESH STORED COLUMN s_leak ON $D.t_ctup WHERE tup_secret.2.2 = 30 ;; ROW:t_ctup|-|0|CLEAN => REFRESH TABLE $D.t_ctup WHERE v_shift = 2 AND pub_tup.2 = 200 LIMIT 0";
    ux(s).await?;

    let rap_ctx = us.create_query_context(&BUILD_INFO).await?;
    let rap_sql = format!("REFRESH TABLE {db}.t_pw WHERE id = 1");
    let rap_interp = plan_interp(rap_ctx.clone(), &rap_sql).await?;
    let pw_tbl = cat.get_table(&ten, &db, "t_pw").await?;
    let id_cid = pw_tbl.schema().field_with_name("id")?.column_id();
    let req = SetTableRowAccessPolicyReq {
        tenant: ten,
        table_id: pw_tbl.get_id(),
        action: SetSecurityPolicyAction::Set(9002, vec![id_cid]),
    };
    cat.set_table_row_access_policy(req).await?;
    let rap_err = rap_interp.execute(rap_ctx).await.err().unwrap();
    assert_eq!(rap_err.code(), ErrorCode::PERMISSION_DENIED);
    let s = "DENY => REFRESH TABLE $D.t_pw WHERE id = 1 ;; ROW:t_pw|index|1|REFRESHED => REFRESH TABLE $D.t_pw";
    ux(s).await?;
    Ok(())
}
