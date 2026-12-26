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

use databend_common_ast::ast::TableIndexType as AstTableIndexType;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_expression::DataBlock;
use databend_common_expression::ScalarRef;
use databend_common_expression::types::number::NumberScalar;
use databend_common_meta_app::principal::AuthInfo;
use databend_common_meta_app::principal::GrantObject;
use databend_common_meta_app::principal::UserInfo;
use databend_common_meta_app::principal::UserPrivilegeType;
use databend_common_meta_app::schema::UpsertTableOptionReq;
use databend_common_sql::plans::Plan;
use databend_common_sql::plans::RefreshComponentFilter;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::SegmentInfoReader;
use databend_common_storages_fuse::operations::RefreshCommitOutcome;
use databend_common_storages_fuse::operations::RefreshCommitReceipt;
use databend_common_storages_fuse::operations::RefreshPlanBudget;
use databend_common_storages_fuse::operations::plan_unified_refresh;
use databend_meta_client::types::MatchSeq;
use databend_query::interpreters::InterpreterFactory;
use databend_query::physical_plans::RefreshCommitSpec;
use databend_query::physical_plans::RefreshSpec;
use databend_query::physical_plans::build_refresh_physical_plan;
use databend_query::pipelines::executor::ExecutorSettings;
use databend_query::pipelines::executor::PipelineCompleteExecutor;
use databend_query::schedulers::build_query_pipeline_without_render_result_set;
use databend_query::sessions::TableContextProgress;
use databend_query::sessions::TableContextTableAccess;
use databend_query::sql::Planner;
use databend_query::test_kits::*;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::Reader;
use databend_storages_common_table_meta::table::OPT_KEY_LEGACY_SNAPSHOT_LOC;
use databend_storages_common_table_meta::table::OPT_KEY_SNAPSHOT_LOCATION;
use futures_util::TryStreamExt;
use parking_lot::Mutex;

#[derive(Debug)]
struct SummaryRow {
    database: String,
    object: String,
    kind: String,
    components: String,
    refreshed_blocks: u64,
    read_bytes: u64,
    written_bytes: u64,
    status: String,
    error: Option<String>,
}

fn decode_summary_rows(blocks: &[DataBlock]) -> Vec<SummaryRow> {
    let mut rows = Vec::new();
    for block in blocks {
        if block.num_rows() == 0 {
            continue;
        }
        assert_eq!(block.num_columns(), 10);
        for r in 0..block.num_rows() {
            let get_str = |c: usize| -> String {
                let val = block.get_by_offset(c).value();
                match unsafe { val.index_unchecked(r) } {
                    ScalarRef::String(s) => s.to_string(),
                    other => panic!("expected String at col {c}, got {other:?}"),
                }
            };
            let get_opt_str = |c: usize| -> Option<String> {
                let val = block.get_by_offset(c).value();
                match unsafe { val.index_unchecked(r) } {
                    ScalarRef::Null => None,
                    ScalarRef::String(s) => Some(s.to_string()),
                    other => panic!("expected Nullable(String) at col {c}, got {other:?}"),
                }
            };
            let get_u64 = |c: usize| -> u64 {
                let val = block.get_by_offset(c).value();
                match unsafe { val.index_unchecked(r) } {
                    ScalarRef::Number(NumberScalar::UInt64(n)) => n,
                    other => panic!("expected UInt64 at col {c}, got {other:?}"),
                }
            };
            rows.push(SummaryRow {
                database: get_str(0),
                object: get_str(1),
                kind: get_str(2),
                components: get_str(3),
                refreshed_blocks: get_u64(4),
                read_bytes: get_u64(5),
                written_bytes: get_u64(6),
                status: get_str(7),
                error: get_opt_str(9),
            });
        }
    }
    rows
}

#[tokio::test(flavor = "multi_thread")]
async fn test_unified_refresh_summary_write_progress_and_zero_s3_clean_ledger() -> anyhow::Result<()>
{
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();

    fixture
        .execute_command("SET enable_compact_after_write = 0")
        .await?;
    fixture
        .execute_command(&format!(
            "CREATE TABLE {db}.t_obs (
                id INT,
                body STRING,
                payload VARIANT
            ) ENABLE_VIRTUAL_COLUMN = TRUE"
        ))
        .await?;
    fixture
        .execute_command(&format!(
            "INSERT INTO {db}.t_obs VALUES (1, 'hello unified refresh metrics', '{{\"k\": 42}}')"
        ))
        .await?;
    fixture
        .execute_command(&format!(
            "CREATE ASYNC INVERTED INDEX idx_body ON {db}.t_obs(body)"
        ))
        .await?;

    // 1. First REFRESH TABLE fuses Inverted Index + Virtual Column in 1 commit and records real write bytes.
    let ctx1 = fixture.new_query_ctx().await?;
    let blocks1 = TestFixture::execute_query_with_ctx(ctx1.clone(), &format!("REFRESH {db}.t_obs"))
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let rows1 = decode_summary_rows(&blocks1);
    assert_eq!(rows1.len(), 1);
    assert_eq!(rows1[0].database, db);
    assert_eq!(rows1[0].object, "t_obs");
    assert_eq!(rows1[0].kind, "TABLE");
    assert_eq!(rows1[0].components, "index+virtual");
    assert_eq!(rows1[0].refreshed_blocks, 1);
    assert!(rows1[0].read_bytes > 0);
    assert!(rows1[0].written_bytes > 0);
    assert_eq!(rows1[0].status, "REFRESHED");
    assert!(rows1[0].error.is_none());
    assert!(ctx1.get_write_progress().get_values().bytes > 0);

    // 2. Subsequent REFRESH ALL hits RefreshCleanLedger with ZERO storage read bytes!
    let ctx2 = fixture.new_query_ctx().await?;
    let blocks2 = TestFixture::execute_query_with_ctx(ctx2.clone(), "REFRESH ALL")
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let rows2 = decode_summary_rows(&blocks2);
    assert!(rows2.is_empty(), "expected 0 dirty objects, got {rows2:?}");
    assert_eq!(
        ctx2.get_io_stats().read_bytes,
        0,
        "clean REFRESH ALL must bypass storage I/O via RefreshCleanLedger"
    );

    // 3. Direct REFRESH TABLE on already-converged table reports 1 CLEAN summary row.
    let ctx3 = fixture.new_query_ctx().await?;
    let blocks3 =
        TestFixture::execute_query_with_ctx(ctx3.clone(), &format!("REFRESH TABLE {db}.t_obs"))
            .await?
            .try_collect::<Vec<_>>()
            .await?;
    let rows3 = decode_summary_rows(&blocks3);
    assert_eq!(rows3.len(), 1);
    assert_eq!(rows3[0].status, "CLEAN");
    assert_eq!(rows3[0].refreshed_blocks, 0);
    assert_eq!(rows3[0].components, "-");

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_refresh_all_isolates_corrupted_table_and_converges_healthy_siblings()
-> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();

    for name in ["t_broken", "t_healthy"] {
        fixture
            .execute_command(&format!("CREATE TABLE {db}.{name} (id INT, body STRING)"))
            .await?;
        fixture
            .execute_command(&format!(
                "INSERT INTO {db}.{name} VALUES (1, 'resilient refresh scheduler')"
            ))
            .await?;
        fixture
            .execute_command(&format!(
                "CREATE ASYNC INVERTED INDEX idx_{name} ON {db}.{name}(body)"
            ))
            .await?;
    }

    // Corrupt `t_broken` by deleting its underlying Parquet block file directly from storage.
    let ctx = fixture.new_query_ctx().await?;
    let broken_tbl = ctx
        .get_table(&fixture.default_catalog_name(), &db, "t_broken")
        .await?;
    let broken_fuse = FuseTable::try_from_table(broken_tbl.as_ref())?;
    let snap = broken_fuse.read_table_snapshot().await?.unwrap();
    let seg_reader = SegmentInfoReader::new(broken_fuse.get_operator(), broken_fuse.schema());
    let seg = seg_reader
        .read(&snap.segments[0], &CachePolicy::BYPASS)
        .await?;
    let blk_path = seg.block_metas()?[0].location.0.clone();
    broken_fuse.get_operator().delete(&blk_path).await?;

    // REFRESH DATABASE must isolate `t_broken` as FAILED while converging `t_healthy` as REFRESHED!
    let refresh_ctx = fixture.new_query_ctx().await?;
    let blocks =
        TestFixture::execute_query_with_ctx(refresh_ctx, &format!("REFRESH DATABASE {db}"))
            .await?
            .try_collect::<Vec<_>>()
            .await?;
    let rows = decode_summary_rows(&blocks);
    assert_eq!(rows.len(), 2, "expected 2 summary rows, got {rows:?}");

    let broken_row = rows.iter().find(|r| r.object == "t_broken").unwrap();
    assert_eq!(broken_row.status, "FAILED");
    assert!(broken_row.error.is_some());

    let healthy_row = rows.iter().find(|r| r.object == "t_healthy").unwrap();
    assert_eq!(healthy_row.status, "REFRESHED");
    assert_eq!(healthy_row.refreshed_blocks, 1);
    assert!(healthy_row.written_bytes > 0);
    assert!(healthy_row.error.is_none());

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_virtual_column_overwrite_advances_past_noop_pathless_quantum() -> anyhow::Result<()> {
    use databend_common_sql::plans::RefreshComponentFilter;
    use databend_common_storages_fuse::operations::RefreshPlanBudget;
    use databend_common_storages_fuse::operations::plan_unified_refresh;

    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();

    fixture
        .execute_command("SET enable_compact_after_write = 0")
        .await?;
    fixture
        .execute_command(&format!(
            "CREATE TABLE {db}.t_vc_ow (id INT, v VARIANT) ENABLE_VIRTUAL_COLUMN = TRUE"
        ))
        .await?;
    // Older segment (index 1 in newest-first snapshot): object with sidecar paths.
    fixture
        .execute_command(&format!(
            "INSERT INTO {db}.t_vc_ow VALUES (1, '{{\"k\": 100}}')"
        ))
        .await?;
    // Newest segment (index 0 in newest-first snapshot): scalar array (`S1` authoritative 0-path).
    fixture
        .execute_command(&format!("INSERT INTO {db}.t_vc_ow VALUES (2, '[1, 2, 3]')"))
        .await?;
    fixture
        .execute_command(&format!("REFRESH {db}.t_vc_ow"))
        .await?;

    let ctx = fixture.new_query_ctx().await?;
    let tbl = ctx
        .get_table(&fixture.default_catalog_name(), &db, "t_vc_ow")
        .await?;
    let fuse = FuseTable::try_from_table(tbl.as_ref())?;

    // Force `quantum_weighted_bytes = Some(1)` so the leading `S1` pathless segment fills the
    // initial quantum estimate on its own; planner must continue past the 0-mutation segment
    // and schedule the trailing sidecar-bearing segment rather than returning `None`.
    let planned = plan_unified_refresh(
        ctx,
        fuse,
        &RefreshComponentFilter::VirtualColumns { overwrite: true },
        None,
        None,
        RefreshPlanBudget {
            quantum_weighted_bytes: Some(1),
            ..Default::default()
        },
    )
    .await?;
    let planned =
        planned.expect("overwrite must advance past leading S1 no-op segment to trailing segment");
    assert_eq!(planned.refreshed_blocks, 1);
    assert_eq!(planned.newly_clean_segments.len(), 1);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_virtual_column_super_privilege_and_role_scoped_clean_ledger() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let session = fixture.default_session();
    let mut admin = session.get_current_user()?;
    admin.grants.grant_role("account_admin".to_string());
    session.set_authed_user(admin.clone(), None).await?;
    session.set_current_role_checked("account_admin").await?;

    for sql in [
        "SET enable_compact_after_write = 0",
        "CREATE DATABASE vc_rbac_db",
        "CREATE TABLE vc_rbac_db.t_vc (id INT, body STRING, v VARIANT) ENABLE_VIRTUAL_COLUMN = FALSE",
        "INSERT INTO vc_rbac_db.t_vc VALUES (1, 'rbac check', '{\"secret_path\": 42}')",
        "ALTER TABLE vc_rbac_db.t_vc SET OPTIONS (ENABLE_VIRTUAL_COLUMN = TRUE)",
        "CREATE ASYNC INVERTED INDEX idx_rbac_body ON vc_rbac_db.t_vc(body)",
    ] {
        fixture.execute_command(sql).await?;
    }

    let ctx = fixture.new_query_ctx().await?;
    let catalog = ctx.get_default_catalog()?;
    let tenant = ctx.get_tenant();
    let db_id = catalog
        .get_database(&tenant, "vc_rbac_db")
        .await?
        .get_db_info()
        .database_id
        .db_id;
    let table_id = catalog
        .get_table(&tenant, "vc_rbac_db", "t_vc")
        .await?
        .get_id();

    // Switch to a restricted non-owner user with only database/table ALTER + SELECT (no SUPER).
    session.set_current_role_checked("public").await?;
    session.set_secondary_roles_checked(Some(vec![])).await?;
    let mut alter_user = UserInfo::new("refresh_alter_only", "%", AuthInfo::None);
    let db_grant = GrantObject::DatabaseById("default".into(), db_id);
    alter_user
        .grants
        .grant_privileges(&db_grant, UserPrivilegeType::Usage.into());
    alter_user
        .grants
        .grant_privileges(&db_grant, UserPrivilegeType::Alter.into());
    let tbl_grant = GrantObject::TableById("default".into(), db_id, table_id);
    alter_user
        .grants
        .grant_privileges(&tbl_grant, UserPrivilegeType::Select.into());
    alter_user
        .grants
        .grant_privileges(&tbl_grant, UserPrivilegeType::Alter.into());
    session.set_authed_user(alter_user, None).await?;

    // 1. Explicit virtual-column refresh requires SUPER.
    let err = fixture
        .execute_command("REFRESH VIRTUAL COLUMN FOR vc_rbac_db.t_vc")
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::PERMISSION_DENIED, "{err}");

    // 2. Database refresh under ALTER-only role refreshes the async inverted index while skipping `_vb_v2`.
    let blocks_alter = fixture
        .execute_query("REFRESH DATABASE vc_rbac_db")
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let rows_alter = decode_summary_rows(&blocks_alter);
    assert_eq!(rows_alter.len(), 1);
    assert_eq!(rows_alter[0].object, "t_vc");
    assert_eq!(rows_alter[0].components, "index");
    assert_eq!(rows_alter[0].refreshed_blocks, 1);
    assert_eq!(rows_alter[0].status, "REFRESHED");

    // Re-running as the same ALTER-only role hits its privilege-scoped CleanLedger digest with 0 I/O.
    let ctx_alter_repeat = fixture.new_query_ctx().await?;
    let blocks_alter_repeat = TestFixture::execute_query_with_ctx(
        ctx_alter_repeat.clone(),
        "REFRESH DATABASE vc_rbac_db",
    )
    .await?
    .try_collect::<Vec<_>>()
    .await?;
    assert!(decode_summary_rows(&blocks_alter_repeat).is_empty());
    assert_eq!(ctx_alter_repeat.get_io_stats().read_bytes, 0);

    // 3. Subsequent SUPER (`account_admin`) REFRESH DATABASE must NOT hit the ALTER-only digest
    //    and must materialize the pending `_vb_v2` virtual-column sidecar!
    session.set_authed_user(admin, None).await?;
    session.set_current_role_checked("account_admin").await?;
    let blocks_admin = fixture
        .execute_query("REFRESH DATABASE vc_rbac_db")
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let rows_admin = decode_summary_rows(&blocks_admin);
    assert_eq!(rows_admin.len(), 1);
    assert_eq!(rows_admin[0].object, "t_vc");
    assert_eq!(rows_admin[0].components, "virtual");
    assert_eq!(rows_admin[0].refreshed_blocks, 1);
    assert_eq!(rows_admin[0].status, "REFRESHED");

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_batch_refresh_discovers_legacy_snapshot_loc_table() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();

    for sql in [
        format!("CREATE TABLE {db}.t_legacy (id INT, body STRING)"),
        format!("INSERT INTO {db}.t_legacy VALUES (1, 'legacy snapshot_loc compatibility')"),
    ] {
        fixture.execute_command(&sql).await?;
    }

    // Rewrite persisted metadata to use only the legacy `snapshot_loc` option key, then register
    // an ASYNC index (which updates schema indexes without migrating `snapshot_loc`).
    let ctx = fixture.new_query_ctx().await?;
    let catalog = ctx.get_default_catalog()?;
    let tenant = ctx.get_tenant();
    let tbl = catalog.get_table(&tenant, &db, "t_legacy").await?;
    let snap_loc = FuseTable::try_from_table(tbl.as_ref())?
        .snapshot_loc()
        .expect("snapshot_loc must exist");
    catalog
        .upsert_table_option(&tenant, &db, UpsertTableOptionReq {
            table_id: tbl.get_id(),
            seq: MatchSeq::Exact(tbl.get_table_info().ident.seq),
            options: HashMap::from([
                (OPT_KEY_SNAPSHOT_LOCATION.to_string(), None),
                (OPT_KEY_LEGACY_SNAPSHOT_LOC.to_string(), Some(snap_loc)),
            ]),
        })
        .await?;

    fixture
        .execute_command(&format!(
            "CREATE ASYNC INVERTED INDEX idx_leg ON {db}.t_legacy(body)"
        ))
        .await?;

    let blocks = fixture
        .execute_query(&format!("REFRESH DATABASE {db}"))
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let rows = decode_summary_rows(&blocks);
    assert_eq!(rows.len(), 1, "expected legacy table refresh, got {rows:?}");
    assert_eq!(rows[0].object, "t_legacy");
    assert_eq!(rows[0].components, "index");
    assert_eq!(rows[0].refreshed_blocks, 1);
    assert_eq!(rows[0].status, "REFRESHED");

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_superseded_all_quantum_noop_does_not_certify_partial_index_snapshot()
-> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();

    for sql in [
        format!("CREATE TABLE {db}.t_noop (id INT, a STRING, b STRING)"),
        format!("INSERT INTO {db}.t_noop VALUES (1, 'alpha', 'beta')"),
        format!("CREATE ASYNC INVERTED INDEX idx_a ON {db}.t_noop(a)"),
        format!("CREATE ASYNC INVERTED INDEX idx_b ON {db}.t_noop(b)"),
    ] {
        fixture.execute_command(&sql).await?;
    }

    // 1. Plan a full `All` quantum (`idx_a` + `idx_b`) against base snapshot `S0`.
    let ctx = fixture.new_query_ctx().await?;
    let tbl = ctx.get_table("default", &db, "t_noop").await?;
    let fuse = FuseTable::try_from_table(tbl.as_ref())?;
    let planned = plan_unified_refresh(
        ctx.clone(),
        fuse,
        &RefreshComponentFilter::All,
        None,
        None,
        RefreshPlanBudget {
            allow_stored_in_all: true,
            allow_virtual_in_all: true,
            ..Default::default()
        },
    )
    .await?
    .expect("both async indexes must be dirty on S0");
    assert_eq!(planned.active_indexes.len(), 2);

    let receipt: RefreshCommitReceipt = Arc::new(Mutex::new(None));
    let index_names = planned
        .active_indexes
        .iter()
        .map(|i| i.name.clone())
        .collect();
    let plan = build_refresh_physical_plan(
        &ctx,
        fuse,
        planned.snapshot.clone(),
        planned.parts,
        RefreshSpec {
            index_names,
            segment_layouts: planned.segment_layouts,
            presampled_blocks: planned.presampled_blocks,
            table_meta_timestamps: planned.table_meta_timestamps,
        },
        RefreshCommitSpec {
            expected_indexes: planned.active_indexes,
            expected_stored_columns: planned.expected_stored_columns,
            pre_resolved_mutations: planned.pre_resolved_mutations,
            commit_receipt: Some(receipt.clone()),
        },
    )?;

    // 2. Before `All` commits, a concurrent single-index refresh commits `S_partial` (`prev = S0`)
    //    with only `idx_a` built (`idx_b` still absent).
    fixture
        .execute_command(&format!("REFRESH INVERTED INDEX idx_a ON {db}.t_noop"))
        .await?;

    // 3. Execute the superseded `All` quantum: `CommitSink` hits `is_noop_against` and skips
    //    publishing its snapshot, recording `RefreshCommitOutcome::SupersededNoop`.
    let mut build_res = build_query_pipeline_without_render_result_set(&ctx, &plan).await?;
    build_res.set_max_threads(2);
    let settings = ExecutorSettings::try_create(ctx.clone())?;
    let mut pipelines = build_res.sources_pipelines;
    pipelines.push(build_res.main_pipeline);
    let executor = PipelineCompleteExecutor::from_pipelines(pipelines, settings)?;
    executor.execute().await?;
    assert_eq!(
        *receipt.lock(),
        Some(RefreshCommitOutcome::SupersededNoop),
        "superseded is_noop_against refresh must record SupersededNoop"
    );

    // 4. Subsequent `REFRESH DATABASE` must NOT treat `S_partial` as clean and must build `idx_b`.
    let blocks = fixture
        .execute_query(&format!("REFRESH DATABASE {db}"))
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let rows = decode_summary_rows(&blocks);
    assert_eq!(rows.len(), 1, "idx_b must still be refreshed, got {rows:?}");
    assert_eq!(rows[0].object, "t_noop");
    assert_eq!(rows[0].components, "index");
    assert_eq!(rows[0].refreshed_blocks, 1);
    assert_eq!(rows[0].status, "REFRESHED");

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_refresh_inverted_index_limit_bounds_presence_checks() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();

    for sql in [
        "SET enable_compact_after_write = 0".to_string(),
        format!("CREATE TABLE {db}.t_lim (id INT, body STRING) ROW_PER_BLOCK = 1"),
        format!(
            "INSERT INTO {db}.t_lim SELECT number, concat('doc_', to_string(number)) FROM numbers(8)"
        ),
        format!("CREATE ASYNC INVERTED INDEX idx_lim ON {db}.t_lim(body)"),
        // Index blocks 1..7 inside the single 8-block segment, leaving block 0 (`id = 0`) unindexed.
        format!("REFRESH TABLE {db}.t_lim WHERE id >= 1"),
    ] {
        fixture.execute_command(&sql).await?;
    }

    let filter = RefreshComponentFilter::Indexes {
        names: vec!["idx_lim".to_string()],
        expected_type: Some(AstTableIndexType::Inverted),
        segment_locs: None,
    };

    // Confirm all 8 blocks live inside a single segment, and with block 0 guaranteed dirty + `LIMIT 1`,
    // zero trailing blocks (1..7) are added to `IndexPresence`.
    let ctx = fixture.new_query_ctx().await?;
    let tbl = ctx.get_table("default", &db, "t_lim").await?;
    let fuse = FuseTable::try_from_table(tbl.as_ref())?;
    let snap = fuse.read_table_snapshot().await?.expect("snapshot");
    assert_eq!(snap.segments.len(), 1);
    assert_eq!(snap.summary.block_count, 8);

    let planned = plan_unified_refresh(ctx.clone(), fuse, &filter, None, None, RefreshPlanBudget {
        user_block_limit: Some(1),
        ..Default::default()
    })
    .await?
    .expect("block 0 must be planned");
    assert_eq!(planned.parts.len(), 1);
    assert_eq!(planned.presence_checked_files, 0);
    assert!(!planned.exhausted_snapshot);

    // Refresh that final block and confirm the table is now 100% indexed.
    fixture
        .execute_command(&format!(
            "REFRESH INVERTED INDEX idx_lim ON {db}.t_lim LIMIT 1"
        ))
        .await?;
    let ctx2 = fixture.new_query_ctx().await?;
    let tbl2 = ctx2.get_table("default", &db, "t_lim").await?;
    let fuse2 = FuseTable::try_from_table(tbl2.as_ref())?;
    assert!(
        plan_unified_refresh(
            ctx2,
            fuse2,
            &filter,
            None,
            None,
            RefreshPlanBudget::default(),
        )
        .await?
        .is_none()
    );

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_database_refresh_pins_authorized_db_id_and_rejects_unsupported_view()
-> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    for sql in [
        "CREATE DATABASE db_allowed",
        "CREATE DATABASE db_private",
        "CREATE TABLE db_allowed.t_ok (id INT, body STRING)",
        "INSERT INTO db_allowed.t_ok VALUES (1, 'ok')",
        "CREATE ASYNC INVERTED INDEX idx_ok ON db_allowed.t_ok(body)",
        "CREATE TABLE db_private.t_secret (id INT, body STRING)",
        "INSERT INTO db_private.t_secret VALUES (1, 'secret')",
        "CREATE ASYNC INVERTED INDEX idx_sec ON db_private.t_secret(body)",
        "CREATE VIEW db_allowed.v_logical AS SELECT id FROM db_allowed.t_ok",
    ] {
        fixture.execute_command(sql).await?;
    }

    // 1. Direct `REFRESH TABLE` on a logical VIEW must fail rather than masquerading as an external cache refresh.
    let view_err = fixture
        .execute_command("REFRESH TABLE db_allowed.v_logical")
        .await
        .unwrap_err();
    assert_eq!(view_err.code(), ErrorCode::BAD_ARGUMENTS, "{view_err}");

    // 2. Authorize `REFRESH DATABASE db_allowed` under an ID-scoped grant, swap `db_private` into
    //    the name `db_allowed` before `interpreter.execute`, and verify execution is rejected
    //    without touching `db_private.t_secret`!
    let admin_ctx = fixture.new_query_ctx().await?;
    let admin_session = admin_ctx.get_current_session();
    let mut admin_user = admin_session.get_current_user()?;
    admin_user.grants.grant_role("account_admin".to_string());
    admin_session
        .set_authed_user(admin_user.clone(), None)
        .await?;
    admin_session
        .set_current_role_checked("account_admin")
        .await?;
    let catalog = admin_ctx.get_default_catalog()?;
    let tenant = admin_ctx.get_tenant();
    let allowed_db_id = catalog
        .get_database(&tenant, "db_allowed")
        .await?
        .get_db_info()
        .database_id
        .db_id;
    let secret_snap_before = FuseTable::try_from_table(
        catalog
            .get_table(&tenant, "db_private", "t_secret")
            .await?
            .as_ref(),
    )?
    .snapshot_loc();

    admin_session.set_current_role_checked("public").await?;
    admin_session
        .set_secondary_roles_checked(Some(vec![]))
        .await?;
    let mut scoped_user = UserInfo::new("db_id_pinned_user", "%", AuthInfo::None);
    let db_grant = GrantObject::DatabaseById("default".into(), allowed_db_id);
    scoped_user
        .grants
        .grant_privileges(&db_grant, UserPrivilegeType::Usage.into());
    scoped_user
        .grants
        .grant_privileges(&db_grant, UserPrivilegeType::Alter.into());
    admin_session.set_authed_user(scoped_user, None).await?;

    let refresh_ctx = fixture.new_query_ctx().await?;
    let mut planner = Planner::new(refresh_ctx.clone());
    let (plan, _) = planner.plan_sql("REFRESH DATABASE db_allowed").await?;
    assert!(matches!(plan, Plan::Refresh(_)));
    let interpreter = InterpreterFactory::get(refresh_ctx.clone(), &plan).await?;

    // Switch back to admin on session to perform the concurrent database rename swap before execution.
    admin_session.set_authed_user(admin_user, None).await?;
    admin_session
        .set_current_role_checked("account_admin")
        .await?;
    for sql in [
        "ALTER DATABASE db_allowed RENAME TO db_allowed_moved",
        "ALTER DATABASE db_private RENAME TO db_allowed",
    ] {
        fixture.execute_command(sql).await?;
    }

    let exec_err = interpreter
        .execute(refresh_ctx)
        .await
        .err()
        .expect("swapped database must fail");
    assert_eq!(
        exec_err.code(),
        ErrorCode::INVALID_OPERATION,
        "swapped database must be rejected by pinned db_id: {exec_err}"
    );

    let secret_snap_after = FuseTable::try_from_table(
        catalog
            .get_table(&tenant, "db_allowed", "t_secret")
            .await?
            .as_ref(),
    )?
    .snapshot_loc();
    assert_eq!(
        secret_snap_before, secret_snap_after,
        "replacement database table must never be modified"
    );

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_spatial_all_null_block_does_not_starve_limit_and_bounded_limit_skips_trailing_vc_sampling()
-> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();

    // Part A: All-NULL spatial segment 0 (prepended newest) in front of valid spatial segment 1
    // under repeated `LIMIT 1` must skip proven-unindexable segment 0, build segment 1, and converge.
    for sql in [
        "SET enable_compact_after_write = 0".to_string(),
        format!("CREATE TABLE {db}.t_sp (id INT, g GEOMETRY NULL)"),
        format!("INSERT INTO {db}.t_sp VALUES (2, to_geometry('POINT(1 2)'))"),
        format!("INSERT INTO {db}.t_sp VALUES (1, NULL)"),
        format!("CREATE ASYNC SPATIAL INDEX idx_sp ON {db}.t_sp(g)"),
    ] {
        fixture.execute_command(&sql).await?;
    }

    let sp_ctx = fixture.new_query_ctx().await?;
    let sp_tbl = sp_ctx.get_table("default", &db, "t_sp").await?;
    let sp_snap = FuseTable::try_from_table(sp_tbl.as_ref())?
        .read_table_snapshot()
        .await?
        .expect("t_sp snapshot");
    assert_eq!(sp_snap.segments.len(), 2);

    // 1st `LIMIT 1` skips proven-unindexable all-NULL segment 0 and builds R-tree on segment 1;
    // 2nd `LIMIT 1` observes 0 remaining dirty blocks (`CLEAN`) instead of starving on segment 0.
    let b1 = fixture
        .execute_query(&format!("REFRESH TABLE {db}.t_sp LIMIT 1"))
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let r1 = &decode_summary_rows(&b1)[0];
    assert_eq!(r1.refreshed_blocks, 1);
    assert_eq!(r1.status, "PARTIAL_LIMIT");

    let b2 = fixture
        .execute_query(&format!("REFRESH TABLE {db}.t_sp LIMIT 1"))
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let r2 = &decode_summary_rows(&b2)[0];
    assert_eq!(r2.refreshed_blocks, 0);
    assert_eq!(r2.status, "CLEAN");

    // Part B: On an 8-block pathless `VARIANT` segment with a guaranteed-dirty inverted index on
    // block 0, `REFRESH TABLE ... LIMIT 1` must bound VC sampling strictly to block 0 (never
    // reading trailing blocks 1..7, verified by deleting block 7's Parquet file beforehand!).
    for sql in [
        format!(
            "CREATE TABLE {db}.t_vc_lim (id INT, body STRING, v VARIANT) ROW_PER_BLOCK = 1 ENABLE_VIRTUAL_COLUMN = TRUE"
        ),
        format!(
            "INSERT INTO {db}.t_vc_lim SELECT number, concat('row_', to_string(number)), parse_json('[]') FROM numbers(8)"
        ),
        format!("CREATE ASYNC INVERTED INDEX idx_vclim ON {db}.t_vc_lim(body)"),
    ] {
        fixture.execute_command(&sql).await?;
    }

    let ctx = fixture.new_query_ctx().await?;
    let tbl = ctx.get_table("default", &db, "t_vc_lim").await?;
    let fuse = FuseTable::try_from_table(tbl.as_ref())?;
    let snap = fuse.read_table_snapshot().await?.expect("snapshot");
    assert_eq!(snap.segments.len(), 1);
    let seg_reader = SegmentInfoReader::new(fuse.get_operator(), fuse.schema());
    let seg = seg_reader
        .read(&snap.segments[0], &CachePolicy::BYPASS)
        .await?;
    let seg_blocks = seg.block_metas()?;
    assert_eq!(seg_blocks.len(), 8);
    fuse.get_operator()
        .delete(&seg_blocks[7].location.0)
        .await?;

    let lim_blocks = fixture
        .execute_query(&format!("REFRESH TABLE {db}.t_vc_lim LIMIT 1"))
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let rl = &decode_summary_rows(&lim_blocks)[0];
    assert_eq!(rl.refreshed_blocks, 1);
    assert_eq!(rl.status, "PARTIAL_LIMIT");

    Ok(())
}
