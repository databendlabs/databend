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
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use databend_common_base::runtime::GlobalIORuntime;
use databend_common_catalog::lock::LockTableOption;
use databend_common_catalog::session_type::SessionType;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_sql::Planner;
use databend_common_sql::plans::RefreshComponentFilter;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::PlannedUnifiedRefresh;
use databend_common_storages_fuse::operations::RefreshCleanLedger;
use databend_common_storages_fuse::operations::RefreshCommitOutcome;
use databend_common_storages_fuse::operations::RefreshCommitReceipt;
use databend_common_storages_fuse::operations::RefreshPlanOptions;
use databend_common_storages_fuse::operations::plan_unified_refresh;
use databend_common_version::BUILD_INFO;
use databend_query::interpreters::InterpreterFactory;
use databend_query::locks::CoordinationManager;
use databend_query::physical_plans::build_refresh_physical_plan;
use databend_query::pipelines::executor::ExecutorSettings;
use databend_query::pipelines::executor::PipelineCompleteExecutor;
use databend_query::schedulers::build_query_pipeline_without_render_result_set;
use databend_query::sessions::QueryContext;
use databend_query::sessions::Session;
use databend_query::sessions::TableContextTableAccess;
use databend_query::test_kits::TestFixture;
use futures_util::TryStreamExt;

use super::fixture::exec_on;
use super::fixture::fuse_table;
use super::fixture::optimize_rows;
use super::fixture::query_i64s_on;
use super::fixture::query_u64_row_on;
use super::fixture::setup_fixture;
use super::fixture::snapshot_segments;

async fn execute_refresh_plan(
    ctx: Arc<QueryContext>,
    table: &FuseTable,
    plan: PlannedUnifiedRefresh,
) -> anyhow::Result<Option<RefreshCommitOutcome>> {
    let receipt = RefreshCommitReceipt::default();
    let phys_plan = build_refresh_physical_plan(&ctx, table, plan, Some(receipt.clone()))?;
    let mut build_res = build_query_pipeline_without_render_result_set(&ctx, &phys_plan).await?;
    build_res.set_max_threads(2);
    let mut pipelines = build_res.sources_pipelines;
    pipelines.push(build_res.main_pipeline);
    PipelineCompleteExecutor::from_pipelines(pipelines, ExecutorSettings::try_create(ctx)?)?
        .execute()
        .await?;
    let outcome = receipt.lock().take();
    Ok(outcome)
}

fn is_expected_concurrency_error(err: &ErrorCode) -> bool {
    matches!(
        err.code(),
        ErrorCode::COMMIT_TABLE_META_ERROR
            | ErrorCode::TABLE_VERSION_MISMATCHED
            | ErrorCode::UNRESOLVABLE_CONFLICT
            | ErrorCode::SNAPSHOT_TIMESTAMP_CONFLICT
            | ErrorCode::STORAGE_OTHER
            | ErrorCode::REFRESH_INDEX_ERROR
    ) || err.message().contains("conflict")
        || err.message().contains("Conflict")
        || err.message().contains("Lock")
        || err.message().contains("lock")
        || err.message().contains("Concurrent statements")
}

async fn exec_allow_conflict(session: &Arc<Session>, sql: &str, context: &str) -> bool {
    match exec_on(session, sql).await {
        Ok(()) => true,
        Err(err) => {
            assert!(
                is_expected_concurrency_error(&err),
                "{context} unexpected error on `{sql}`: {err}"
            );
            false
        }
    }
}

async fn new_worker_session(
    fixture: &TestFixture,
    database: &str,
    enable_table_lock: u64,
) -> anyhow::Result<Arc<Session>> {
    let session = fixture.new_session_with_type(SessionType::MySQL).await?;
    let user = fixture.default_session().get_current_user()?;
    session.set_authed_user(user, None).await?;
    session.set_current_database(database.to_string());
    let settings = session.get_settings();
    settings.set_enable_table_lock(enable_table_lock)?;
    settings.set_setting("enable_compact_after_write".to_string(), "0".to_string())?;
    settings.set_setting("vector_index_build_threshold".to_string(), "0".to_string())?;
    Ok(session)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_refresh_superseded_by_a_concurrent_one_commits_nothing() -> anyhow::Result<()> {
    let (fixture, db) = setup_fixture().await?;
    for sql in [
        "CREATE TABLE t (id INT, a STRING, b STRING)",
        "INSERT INTO t VALUES (1, 'alpha', 'beta')",
        "CREATE ASYNC INVERTED INDEX idx_a ON t(a)",
        "CREATE ASYNC INVERTED INDEX idx_b ON t(b)",
    ] {
        fixture.execute_command(sql).await?;
    }
    let (ctx, fuse) = fuse_table(&fixture, &db, "t").await?;
    let plan = plan_unified_refresh(
        ctx.clone(),
        &fuse,
        &RefreshComponentFilter::All,
        RefreshPlanOptions::default(),
    )
    .await?
    .plan
    .unwrap();
    assert_eq!(plan.active_indexes.len(), 2);

    fixture
        .execute_command("OPTIMIZE TABLE t REFRESH INDEX (idx_a)")
        .await?;

    let outcome = execute_refresh_plan(ctx, &fuse, plan).await?;
    assert_eq!(outcome, Some(RefreshCommitOutcome::SupersededNoop));
    let row = &optimize_rows(&fixture, "OPTIMIZE TABLE t REFRESH").await?[0];
    assert_eq!(
        (
            row.components.as_str(),
            row.refreshed_blocks,
            row.status.as_str()
        ),
        ("index", 1, "DONE")
    );
    Ok(())
}

/// When a concurrent mutation replaces one of two planned segments during refresh, commit
/// conflict resolution preserves the refreshed index on the untouched segment, never overwrites
/// the concurrent DML on the replaced segment, and a subsequent refresh finishes cleanly.
#[tokio::test(flavor = "multi_thread")]
async fn test_refresh_partial_segment_conflict_keeps_untouched_and_replans() -> anyhow::Result<()> {
    let (fixture, db) = setup_fixture().await?;
    for sql in [
        "CREATE TABLE t (id INT, body STRING) ROW_PER_BLOCK = 2 BLOCK_PER_SEGMENT = 1",
        "INSERT INTO t VALUES (1, 'seg0_alpha'), (2, 'seg0_beta')",
        "INSERT INTO t VALUES (3, 'seg1_gamma'), (4, 'seg1_delta')",
        "CREATE ASYNC INVERTED INDEX idx_inv ON t(body)",
        "CREATE ASYNC NGRAM INDEX idx_ng ON t(body) gram_size = 3",
    ] {
        fixture.execute_command(sql).await?;
    }

    let (ctx, fuse) = fuse_table(&fixture, &db, "t").await?;
    assert_eq!(snapshot_segments(&fuse).await?.len(), 2);
    let plan = plan_unified_refresh(
        ctx.clone(),
        &fuse,
        &RefreshComponentFilter::All,
        RefreshPlanOptions::default(),
    )
    .await?
    .plan
    .unwrap();
    assert_eq!(plan.parts.len(), 2);

    fixture
        .execute_command("DELETE FROM t WHERE id = 4")
        .await?;

    let cov_sql = format!(
        "SELECT count(), count_if(inverted_index_size > 0), count_if(ngram_index_size > 0) FROM fuse_block('{db}', 't')"
    );
    let session = fixture.default_session();
    let before = query_u64_row_on(&session, &cov_sql, 3).await?;
    assert_eq!(before[0], 2);
    assert!(before[1] < 2 && before[2] < 2);

    match execute_refresh_plan(ctx, &fuse, plan).await? {
        Some(RefreshCommitOutcome::Committed {
            direct, superseded, ..
        }) => {
            assert!(!direct, "commit had to rebase onto the concurrent DELETE");
            assert_eq!(superseded.len(), 1);
        }
        other => panic!("expected partial rebase commit, got {other:?}"),
    }

    let after = query_u64_row_on(&session, &cov_sql, 3).await?;
    assert_eq!(after[0], 2);
    assert!(after[1] > before[1] && after[2] > before[2]);

    let row = &optimize_rows(&fixture, "OPTIMIZE TABLE t REFRESH").await?[0];
    if after[1] < 2 || after[2] < 2 {
        assert_eq!((row.refreshed_blocks, row.status.as_str()), (1, "DONE"));
        let clean = &optimize_rows(&fixture, "OPTIMIZE TABLE t REFRESH").await?[0];
        assert_eq!(clean.status, "CLEAN");
    } else {
        assert_eq!(row.status, "CLEAN");
    }
    assert_eq!(query_u64_row_on(&session, &cov_sql, 3).await?, vec![
        2, 2, 2
    ]);
    assert_eq!(
        query_i64s_on(&session, "SELECT id FROM t ORDER BY id").await?,
        vec![1, 2, 3]
    );
    assert_eq!(
        query_i64s_on(
            &session,
            "SELECT id FROM t WHERE match(body, 'seg0_alpha') OR body LIKE '%gamma%' ORDER BY id"
        )
        .await?,
        vec![1, 3]
    );
    Ok(())
}

/// Concurrent `OPTIMIZE TABLES REFRESH` batches on the same node skip a table already claimed
/// by another batch (`SKIPPED_BUSY`) without corrupting or failing the rest of the batch.
#[tokio::test(flavor = "multi_thread")]
async fn test_optimize_tables_skips_busy_table_claimed_by_another_batch() -> anyhow::Result<()> {
    let (fixture, db) = setup_fixture().await?;
    for sql in [
        "CREATE TABLE t_busy (id INT, body STRING)",
        "INSERT INTO t_busy VALUES (1, 'busy_doc')",
        "CREATE ASYNC INVERTED INDEX idx_busy ON t_busy(body)",
        "CREATE TABLE t_free (id INT, body STRING)",
        "INSERT INTO t_free VALUES (1, 'free_doc')",
        "CREATE ASYNC INVERTED INDEX idx_free ON t_free(body)",
    ] {
        fixture.execute_command(sql).await?;
    }

    let (ctx, busy_fuse) = fuse_table(&fixture, &db, "t_busy").await?;
    let claim = RefreshCleanLedger::instance()
        .try_claim_table(&ctx.get_tenant().tenant, "default", busy_fuse.get_id())
        .expect("table should be unclaimed");

    let batch_sql = format!("OPTIMIZE TABLES FROM {db} REFRESH");
    let mut rows = optimize_rows(&fixture, &batch_sql).await?;
    rows.sort_by(|a, b| a.table.cmp(&b.table));
    assert_eq!(rows.len(), 2);
    assert_eq!(
        (
            rows[0].table.as_str(),
            rows[0].status.as_str(),
            rows[0].refreshed_blocks
        ),
        ("t_busy", "SKIPPED_BUSY", 0)
    );
    assert!(rows[0].error.is_none());
    assert_eq!(
        (
            rows[1].table.as_str(),
            rows[1].status.as_str(),
            rows[1].refreshed_blocks
        ),
        ("t_free", "DONE", 1)
    );

    drop(claim);
    let retried = optimize_rows(&fixture, &batch_sql).await?;
    assert_eq!(retried.len(), 1);
    assert_eq!(
        (retried[0].table.as_str(), retried[0].status.as_str()),
        ("t_busy", "DONE")
    );
    assert!(optimize_rows(&fixture, &batch_sql).await?.is_empty());
    Ok(())
}

/// Multi-session `OPTIMIZE TABLE`, DML (`INSERT`/`UPDATE`/`DELETE`), and indexed reads (tested
/// both with and without table locks) must never corrupt data, drop committed writes, corrupt
/// historical snapshots, or cause index queries to diverge from a full scan.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn test_concurrent_optimize_and_dml_preserves_data_and_indexes() -> anyhow::Result<()> {
    for enable_table_lock in [1u64, 0u64] {
        run_concurrent_optimize_and_dml(enable_table_lock).await?;
    }
    Ok(())
}

async fn run_concurrent_optimize_and_dml(enable_table_lock: u64) -> anyhow::Result<()> {
    let (fixture, db) = setup_fixture().await?;
    let fixture = Arc::new(fixture);
    for sql in [
        "SET vector_index_build_threshold = 0",
        "CREATE TABLE t (id INT NOT NULL, body STRING NOT NULL, vec VECTOR(3) NOT NULL, geom GEOMETRY, v VARIANT) CLUSTER BY (id) ROW_PER_BLOCK = 4 BLOCK_PER_SEGMENT = 2 ENABLE_VIRTUAL_COLUMN = TRUE",
    ] {
        fixture.execute_command(sql).await?;
    }

    let mut initial_model = BTreeMap::<i64, String>::new();
    for batch in 0..4i64 {
        let mut vals = Vec::new();
        for j in 0..3i64 {
            let id = batch * 10 + j;
            let body = format!("row{id} ver0 tok{} common", id % 7);
            initial_model.insert(id, body.clone());
            vals.push(format!(
                "({id}, '{body}', [{}, {}, 1], to_geometry('POINT({} {})'), '{{\"k\": {}}}')",
                id % 5,
                id % 3,
                id % 10,
                id % 10,
                id % 11
            ));
        }
        fixture
            .execute_command(&format!("INSERT INTO t VALUES {}", vals.join(", ")))
            .await?;
    }
    for sql in [
        "CREATE ASYNC INVERTED INDEX inv_body ON t(body)",
        "CREATE ASYNC NGRAM INDEX ng_body ON t(body) gram_size = 3",
        "CREATE ASYNC VECTOR INDEX vec_idx ON t(vec) distance = 'l2'",
        "CREATE ASYNC SPATIAL INDEX sp_idx ON t(geom)",
        "OPTIMIZE TABLE t REFRESH",
    ] {
        fixture.execute_command(sql).await?;
    }

    let (_, pre_fuse) = fuse_table(&fixture, &db, "t").await?;
    let snap_before = pre_fuse
        .read_table_snapshot()
        .await?
        .unwrap()
        .snapshot_id
        .simple()
        .to_string();

    let stop = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();

    for worker in 0..2usize {
        let (fixture, db, stop) = (fixture.clone(), db.clone(), stop.clone());
        handles.push(GlobalIORuntime::instance().spawn(async move {
            let session = new_worker_session(&fixture, &db, enable_table_lock).await?;
            let cmds = [
                "OPTIMIZE TABLE t",
                "OPTIMIZE TABLE t COMPACT, REFRESH",
                "OPTIMIZE TABLE t RECLUSTER, REFRESH",
                "OPTIMIZE TABLE t REFRESH",
            ];
            let mut i = worker;
            while !stop.load(Ordering::Relaxed) {
                let sql = cmds[i % cmds.len()];
                i += 1;
                exec_allow_conflict(&session, sql, &format!("lock={enable_table_lock} optimize"))
                    .await;
            }
            Ok::<_, anyhow::Error>(())
        }));
    }

    {
        let (fixture, db, stop) = (fixture.clone(), db.clone(), stop.clone());
        handles.push(GlobalIORuntime::instance().spawn(async move {
            let session = new_worker_session(&fixture, &db, enable_table_lock).await?;
            let mut step = 0usize;
            while !stop.load(Ordering::Relaxed) {
                let tok = step % 7;
                step += 1;
                let sql = if step.is_multiple_of(2) {
                    format!("SELECT id FROM t WHERE match(body, 'tok{tok}')")
                } else {
                    format!("SELECT id FROM t WHERE body LIKE '%tok{tok} common%'")
                };
                match query_i64s_on(&session, &sql).await {
                    Ok(ids) => {
                        let unique: HashSet<_> = ids.iter().copied().collect();
                        assert_eq!(ids.len(), unique.len(), "duplicate ids during read");
                    }
                    Err(err) => assert!(
                        is_expected_concurrency_error(&err),
                        "lock={enable_table_lock} unexpected read error: {err}"
                    ),
                }
            }
            Ok::<_, anyhow::Error>(())
        }));
    }

    let writer_handle = {
        let (fixture, db, stop) = (fixture.clone(), db.clone(), stop.clone());
        GlobalIORuntime::instance().spawn(async move {
            let session = new_worker_session(&fixture, &db, enable_table_lock).await?;
            let mut committed = BTreeMap::<i64, Option<String>>::new();
            let ctx_label = format!("lock={enable_table_lock} dml");
            for step in 0..12i64 {
                let id = 100 + step;
                let body0 = format!("row{id} ver0 tok{} common", id % 7);
                let ins = format!(
                    "INSERT INTO t VALUES ({id}, '{body0}', [{}, {}, 1], to_geometry('POINT({} {})'), '{{\"k\": {}}}')",
                    id % 5,
                    id % 3,
                    id % 10,
                    id % 10,
                    id % 11
                );
                if !exec_allow_conflict(&session, &ins, &ctx_label).await {
                    continue;
                }
                committed.insert(id, Some(body0));
                if step % 3 == 1 {
                    let body1 = format!("row{id} ver1 tok{} common", id % 7);
                    let upd = format!("UPDATE t SET body = '{body1}' WHERE id = {id}");
                    if exec_allow_conflict(&session, &upd, &ctx_label).await {
                        committed.insert(id, Some(body1));
                    }
                } else if step % 3 == 2 {
                    let del = format!("DELETE FROM t WHERE id = {id}");
                    if exec_allow_conflict(&session, &del, &ctx_label).await {
                        committed.insert(id, None);
                    }
                }
            }
            stop.store(true, Ordering::Relaxed);
            Ok::<_, anyhow::Error>(committed)
        })
    };

    let delta = writer_handle.await??;
    for handle in handles {
        handle.await??;
    }

    let mut expected = initial_model.clone();
    for (id, body) in delta {
        match body {
            Some(b) => {
                expected.insert(id, b);
            }
            None => {
                expected.remove(&id);
            }
        }
    }

    for _ in 0..4 {
        let rows = optimize_rows(&fixture, "OPTIMIZE TABLE t").await?;
        assert!(rows.iter().all(|r| r.status != "FAILED"), "{rows:?}");
        if rows.iter().all(|r| r.status == "CLEAN") {
            break;
        }
    }
    let clean = optimize_rows(&fixture, "OPTIMIZE TABLE t").await?;
    assert!(
        clean.iter().all(|r| r.status == "CLEAN"),
        "lock={enable_table_lock} expected convergence to CLEAN, got {clean:?}"
    );

    let got_blocks: Vec<_> = fixture
        .execute_query("SELECT id, body, v['k']::INT FROM t ORDER BY id")
        .await?
        .try_collect()
        .await?;
    let mut got = BTreeMap::new();
    for block in &got_blocks {
        for r in 0..block.num_rows() {
            let cell = |c: usize| block.get_by_offset(c).index(r).unwrap();
            let id: i64 = cell(0).to_string().parse()?;
            let body = cell(1).into_string().unwrap().to_string();
            let vk: i64 = cell(2).to_string().parse()?;
            assert_eq!(vk, id % 11);
            assert!(got.insert(id, body).is_none(), "duplicate id {id}");
        }
    }
    assert_eq!(got, expected);

    let check_session = new_worker_session(&fixture, &db, enable_table_lock).await?;
    let cov_sql = format!(
        "SELECT count(), count_if(inverted_index_size > 0), count_if(ngram_index_size > 0), count_if(vector_index_size > 0), count_if(spatial_index_size > 0), count_if(virtual_column_size > 0) FROM fuse_block('{db}', 't')"
    );
    let nums = query_u64_row_on(&check_session, &cov_sql, 6).await?;
    assert!(
        nums[0] > 0 && nums.iter().all(|&n| n == nums[0]),
        "{nums:?}"
    );

    for tok in 0..7i64 {
        let mut exp_ids: Vec<i64> = expected
            .keys()
            .copied()
            .filter(|id| id % 7 == tok)
            .collect();
        exp_ids.sort_unstable();
        assert_eq!(
            query_i64s_on(
                &check_session,
                &format!("SELECT id FROM t WHERE match(body, 'tok{tok}') ORDER BY id")
            )
            .await?,
            exp_ids
        );
        assert_eq!(
            query_i64s_on(
                &check_session,
                &format!("SELECT id FROM t WHERE body LIKE '%tok{tok} common%' ORDER BY id")
            )
            .await?,
            exp_ids
        );
    }
    let exp_sp: Vec<i64> = expected.keys().copied().filter(|id| id % 10 == 0).collect();
    assert_eq!(
        query_i64s_on(
            &check_session,
            "SELECT id FROM t WHERE ST_INTERSECTS(geom, to_geometry('POINT(0 0)')) ORDER BY id",
        )
        .await?,
        exp_sp
    );
    assert!(
        !query_i64s_on(
            &check_session,
            "SELECT id FROM t ORDER BY l2_distance(vec, [0, 0, 1]::VECTOR(3)) LIMIT 3",
        )
        .await?
        .is_empty()
    );

    let mut exp_initial: Vec<i64> = initial_model.keys().copied().collect();
    exp_initial.sort_unstable();
    assert_eq!(
        query_i64s_on(
            &check_session,
            &format!("SELECT id FROM t AT (SNAPSHOT => '{snap_before}') ORDER BY id"),
        )
        .await?,
        exp_initial
    );
    let exp_hist_tok1: Vec<i64> = initial_model
        .keys()
        .copied()
        .filter(|id| id % 7 == 1)
        .collect();
    assert_eq!(
        query_i64s_on(
            &check_session,
            &format!(
                "SELECT id FROM t AT (SNAPSHOT => '{snap_before}') WHERE body LIKE '%tok1 common%' ORDER BY id"
            ),
        )
        .await?,
        exp_hist_tok1
    );
    Ok(())
}

/// Concurrent index DDL (`CREATE OR REPLACE`) racing with `OPTIMIZE TABLE` must never corrupt
/// block metadata or lose rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_optimize_concurrent_index_ddl_safety() -> anyhow::Result<()> {
    let (fixture, db) = setup_fixture().await?;
    let fixture = Arc::new(fixture);
    for sql in [
        "CREATE TABLE t (id INT NOT NULL, body STRING NOT NULL) CLUSTER BY (id) ROW_PER_BLOCK = 2",
        "INSERT INTO t VALUES (1, 'alpha needle'), (2, 'beta stone')",
        "INSERT INTO t VALUES (3, 'gamma needle'), (4, 'delta stone')",
        "CREATE ASYNC INVERTED INDEX inv_body ON t(body)",
        "CREATE ASYNC NGRAM INDEX ng_body ON t(body) gram_size = 3",
    ] {
        fixture.execute_command(sql).await?;
    }

    let stop = Arc::new(AtomicBool::new(false));
    let (opt_fixture, opt_db, opt_stop) = (fixture.clone(), db.clone(), stop.clone());
    let opt_task = GlobalIORuntime::instance().spawn(async move {
        let session = new_worker_session(&opt_fixture, &opt_db, 0).await?;
        while !opt_stop.load(Ordering::Relaxed) {
            exec_allow_conflict(&session, "OPTIMIZE TABLE t", "concurrent index DDL").await;
        }
        Ok::<_, anyhow::Error>(())
    });

    let ddl_session = new_worker_session(&fixture, &db, 0).await?;
    for round in 0..6 {
        let gram = if round % 2 == 0 { 4 } else { 3 };
        for sql in [
            format!("CREATE OR REPLACE ASYNC NGRAM INDEX ng_body ON t(body) gram_size = {gram}"),
            "CREATE OR REPLACE ASYNC INVERTED INDEX inv_body ON t(body)".to_string(),
        ] {
            exec_allow_conflict(&ddl_session, &sql, "index DDL").await;
        }
    }
    stop.store(true, Ordering::Relaxed);
    opt_task.await??;

    fixture.execute_command("OPTIMIZE TABLE t").await?;
    assert_eq!(
        query_i64s_on(&ddl_session, "SELECT id FROM t ORDER BY id").await?,
        vec![1, 2, 3, 4]
    );
    assert_eq!(
        query_i64s_on(
            &ddl_session,
            "SELECT id FROM t WHERE match(body, 'needle') ORDER BY id"
        )
        .await?,
        vec![1, 3]
    );
    assert_eq!(
        query_i64s_on(
            &ddl_session,
            "SELECT id FROM t WHERE body LIKE '%needle%' ORDER BY id"
        )
        .await?,
        vec![1, 3]
    );
    Ok(())
}

/// `OPTIMIZE TABLE` (`COMPACT`, `COMPACT SEGMENT`, `REFRESH` including ngram & virtual columns)
/// never acquires or waits on `LockKey::Table`.
#[tokio::test(flavor = "multi_thread")]
async fn test_optimize_does_not_hold_or_wait_on_table_lock() -> anyhow::Result<()> {
    let (fixture, db) = setup_fixture().await?;
    for sql in [
        "SET compact_newest_data_wait_secs = 0",
        "SET vector_index_build_threshold = 0",
        "CREATE TABLE t_nolock (id INT NOT NULL, body STRING NOT NULL, vec VECTOR(3) NOT NULL, geom GEOMETRY NOT NULL, v VARIANT NOT NULL) ROW_PER_BLOCK = 2 BLOCK_PER_SEGMENT = 4 ENABLE_VIRTUAL_COLUMN = TRUE",
        "INSERT INTO t_nolock VALUES (1, 'alpha one', [1, 0, 0], to_geometry('POINT(0 0)'), '{\"k\": 1}')",
        "INSERT INTO t_nolock VALUES (2, 'beta two', [0, 1, 0], to_geometry('POINT(1 1)'), '{\"k\": 2}')",
        "INSERT INTO t_nolock VALUES (3, 'gamma three', [0, 0, 1], to_geometry('POINT(2 2)'), '{\"k\": 3}'), (4, 'delta four', [1, 1, 0], to_geometry('POINT(3 3)'), '{\"k\": 4}')",
        "CREATE ASYNC INVERTED INDEX inv_nl ON t_nolock(body)",
        "CREATE ASYNC NGRAM INDEX ng_nl ON t_nolock(body) gram_size = 3",
        "CREATE ASYNC VECTOR INDEX vec_nl ON t_nolock(vec) distance = 'l2'",
        "CREATE ASYNC SPATIAL INDEX sp_nl ON t_nolock(geom)",
    ] {
        fixture.execute_command(sql).await?;
    }

    let (holder_ctx, fuse) = fuse_table(&fixture, &db, "t_nolock").await?;
    let table_lock = holder_ctx
        .clone()
        .acquire_table_lock_by_id("default", fuse.get_id(), &LockTableOption::LockWithRetry)
        .await?
        .expect("table lock enabled by default");

    let rows = optimize_rows(&fixture, "OPTIMIZE TABLE t_nolock COMPACT, REFRESH").await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(
        (
            rows[0].action.as_str(),
            rows[0].status.as_str(),
            (rows[0].blocks_before, rows[0].blocks_after)
        ),
        ("COMPACT", "DONE", (3, 2))
    );
    assert_eq!(
        (rows[1].action.as_str(), rows[1].status.as_str()),
        ("REFRESH", "DONE")
    );

    for sql in [
        "INSERT INTO t_nolock VALUES (5, 'eps five', [0, 1, 1], to_geometry('POINT(4 4)'), '{\"k\": 5}'), (6, 'zeta six', [1, 0, 1], to_geometry('POINT(5 5)'), '{\"k\": 6}')",
        "INSERT INTO t_nolock VALUES (7, 'eta seven', [1, 1, 1], to_geometry('POINT(6 6)'), '{\"k\": 7}'), (8, 'theta eight', [0, 0, 0], to_geometry('POINT(7 7)'), '{\"k\": 8}')",
    ] {
        fixture.execute_command(sql).await?;
    }
    let (_, before_seg_fuse) = fuse_table(&fixture, &db, "t_nolock").await?;
    assert_eq!(snapshot_segments(&before_seg_fuse).await?.len(), 3);

    let seg_rows =
        optimize_rows(&fixture, "OPTIMIZE TABLE t_nolock COMPACT SEGMENT, REFRESH").await?;
    assert_eq!(
        (seg_rows[0].action.as_str(), seg_rows[0].status.as_str()),
        ("COMPACT SEGMENT", "DONE")
    );
    let (_, after_seg_fuse) = fuse_table(&fixture, &db, "t_nolock").await?;
    assert_eq!(snapshot_segments(&after_seg_fuse).await?.len(), 1);

    let seg_clean =
        optimize_rows(&fixture, "OPTIMIZE TABLE t_nolock COMPACT SEGMENT, REFRESH").await?;
    assert_eq!(
        (seg_clean[0].status.as_str(), seg_clean[1].status.as_str()),
        ("CLEAN", "CLEAN")
    );
    drop(table_lock);
    Ok(())
}

/// While a segment claim is held on one segment, DML proceeds unblocked and concurrent
/// `OPTIMIZE TABLE ... REFRESH` skips the claimed segment without falsely certifying clean.
#[tokio::test(flavor = "multi_thread")]
async fn test_optimize_segment_claims_cooperate_without_blocking_dml() -> anyhow::Result<()> {
    let (fixture, db) = setup_fixture().await?;
    for sql in [
        "CREATE TABLE t_claim (id INT NOT NULL, body STRING NOT NULL) ROW_PER_BLOCK = 1 BLOCK_PER_SEGMENT = 1",
        "INSERT INTO t_claim VALUES (1, 'seg0_doc')",
        "INSERT INTO t_claim VALUES (2, 'seg1_doc')",
        "CREATE ASYNC INVERTED INDEX inv_cl ON t_claim(body)",
        "CREATE ASYNC NGRAM INDEX ng_cl ON t_claim(body) gram_size = 3",
    ] {
        fixture.execute_command(sql).await?;
    }
    let (claim_ctx, claim_fuse) = fuse_table(&fixture, &db, "t_claim").await?;
    let claim_segs = snapshot_segments(&claim_fuse).await?;
    assert_eq!(claim_segs.len(), 2);
    let seg_claim = CoordinationManager::instance()
        .try_segment_claim(claim_ctx.clone(), claim_fuse.get_id(), vec![
            claim_segs[0].0.clone(),
        ])
        .await?
        .expect("segment 0 should be claimable");

    let r1 = &optimize_rows(&fixture, "OPTIMIZE TABLE t_claim REFRESH").await?[0];
    assert_eq!((r1.refreshed_blocks, r1.status.as_str()), (1, "DONE"));

    // Only segment 0 remains dirty and is still claimed: both single-table and batch REFRESH must
    // report SKIPPED_BUSY rather than CLEAN.
    let busy_single = &optimize_rows(&fixture, "OPTIMIZE TABLE t_claim REFRESH").await?[0];
    assert_eq!(
        (busy_single.refreshed_blocks, busy_single.status.as_str()),
        (0, "SKIPPED_BUSY")
    );
    let busy_batch = optimize_rows(&fixture, &format!("OPTIMIZE TABLES FROM {db} REFRESH")).await?;
    assert_eq!(busy_batch.len(), 1);
    assert_eq!(
        (
            busy_batch[0].table.as_str(),
            busy_batch[0].refreshed_blocks,
            busy_batch[0].status.as_str(),
        ),
        ("t_claim", 0, "SKIPPED_BUSY")
    );

    // COMPACT, COMPACT SEGMENT, and RECLUSTER stages also report SKIPPED_BUSY rather than CLEAN
    // when another maintenance query holds all compactable/reclusterable segments.
    for sql in [
        "SET compact_newest_data_wait_secs = 0",
        "CREATE TABLE t_claim_compact (id INT NOT NULL) CLUSTER BY (id) ROW_PER_BLOCK = 10 BLOCK_PER_SEGMENT = 10",
        "INSERT INTO t_claim_compact VALUES (1), (3)",
        "INSERT INTO t_claim_compact VALUES (2), (4)",
    ] {
        fixture.execute_command(sql).await?;
    }
    let (compact_claim_ctx, compact_fuse) = fuse_table(&fixture, &db, "t_claim_compact").await?;
    let compact_segs: Vec<String> = snapshot_segments(&compact_fuse)
        .await?
        .into_iter()
        .map(|loc| loc.0)
        .collect();
    assert_eq!(compact_segs.len(), 2);
    let compact_claim = CoordinationManager::instance()
        .try_segment_claim(
            compact_claim_ctx.clone(),
            compact_fuse.get_id(),
            compact_segs,
        )
        .await?
        .expect("compactable segments should be claimable");
    let busy_stages = optimize_rows(
        &fixture,
        "OPTIMIZE TABLE t_claim_compact COMPACT, RECLUSTER, REFRESH",
    )
    .await?;
    assert_eq!(busy_stages.len(), 3);
    assert_eq!(
        (
            busy_stages[0].action.as_str(),
            busy_stages[0].status.as_str()
        ),
        ("COMPACT", "SKIPPED_BUSY")
    );
    assert_eq!(
        (
            busy_stages[1].action.as_str(),
            busy_stages[1].status.as_str()
        ),
        ("RECLUSTER", "SKIPPED_BUSY")
    );
    let busy_compact_seg = optimize_rows(
        &fixture,
        "OPTIMIZE TABLE t_claim_compact COMPACT SEGMENT, REFRESH",
    )
    .await?;
    assert_eq!(
        (
            busy_compact_seg[0].action.as_str(),
            busy_compact_seg[0].status.as_str(),
        ),
        ("COMPACT SEGMENT", "SKIPPED_BUSY")
    );
    drop(compact_claim);
    CoordinationManager::instance()
        .wait_query_segment_claims_released(compact_claim_ctx.as_ref(), compact_fuse.get_id())
        .await;
    let done_compact =
        optimize_rows(&fixture, "OPTIMIZE TABLE t_claim_compact COMPACT, REFRESH").await?;
    assert_eq!(
        (
            done_compact[0].action.as_str(),
            done_compact[0].status.as_str()
        ),
        ("COMPACT", "DONE")
    );
    fixture
        .execute_command("UNSET compact_newest_data_wait_secs")
        .await?;

    fixture
        .execute_command("UPDATE t_claim SET body = 'seg0_updated' WHERE id = 1")
        .await?;
    drop(seg_claim);
    CoordinationManager::instance()
        .wait_query_segment_claims_released(claim_ctx.as_ref(), claim_fuse.get_id())
        .await;

    let r2 = &optimize_rows(&fixture, "OPTIMIZE TABLE t_claim REFRESH").await?[0];
    assert_eq!((r2.refreshed_blocks, r2.status.as_str()), (1, "DONE"));
    let r3 = &optimize_rows(&fixture, "OPTIMIZE TABLE t_claim REFRESH").await?[0];
    assert_eq!(r3.status, "CLEAN");
    assert_eq!(
        query_u64_row_on(
            &fixture.default_session(),
            &format!(
                "SELECT count(), count_if(inverted_index_size > 0), count_if(ngram_index_size > 0) FROM fuse_block('{db}', 't_claim')"
            ),
            3,
        )
        .await?,
        vec![2, 2, 2]
    );
    Ok(())
}

/// Bounded multi-round `REFRESH` commits in chunks of `compact_max_block_selection` so long
/// refreshes never risk losing all progress or expiring writer leases.
#[tokio::test(flavor = "multi_thread")]
async fn test_refresh_commits_in_bounded_rounds() -> anyhow::Result<()> {
    let (fixture, db) = setup_fixture().await?;
    for sql in [
        "CREATE TABLE t_batch (id INT NOT NULL, body STRING NOT NULL) ROW_PER_BLOCK = 1 BLOCK_PER_SEGMENT = 1",
        "INSERT INTO t_batch VALUES (1, 'b1'), (2, 'b2'), (3, 'b3'), (4, 'b4'), (5, 'b5')",
        "CREATE ASYNC INVERTED INDEX inv_b ON t_batch(body)",
    ] {
        fixture.execute_command(sql).await?;
    }
    let session = fixture.default_session();
    let snap_sql = format!("SELECT count() FROM fuse_snapshot('{db}', 't_batch')");
    let snaps_before = query_u64_row_on(&session, &snap_sql, 1).await?[0];

    fixture
        .execute_command("SET compact_max_block_selection = 2")
        .await?;
    let row = &optimize_rows(&fixture, "OPTIMIZE TABLE t_batch REFRESH").await?[0];
    fixture
        .execute_command("UNSET compact_max_block_selection")
        .await?;
    let snaps_after = query_u64_row_on(&session, &snap_sql, 1).await?[0];

    assert_eq!((row.refreshed_blocks, row.status.as_str()), (5, "DONE"));
    assert_eq!(snaps_after - snaps_before, 3);
    assert_eq!(
        optimize_rows(&fixture, "OPTIMIZE TABLE t_batch REFRESH").await?[0].status,
        "CLEAN"
    );

    // A `segment_location` filter on a segment with more dirty blocks than
    // `compact_max_block_selection` tracks the successor segment location across rounds.
    for sql in [
        "CREATE TABLE t_segloc (id INT NOT NULL, body STRING NOT NULL) ROW_PER_BLOCK = 1 BLOCK_PER_SEGMENT = 10",
        "INSERT INTO t_segloc VALUES (1, 's1'), (2, 's2'), (3, 's3')",
        "CREATE ASYNC INVERTED INDEX inv_sl ON t_segloc(body)",
    ] {
        fixture.execute_command(sql).await?;
    }
    let (_, seg_fuse) = fuse_table(&fixture, &db, "t_segloc").await?;
    let seg_locs = snapshot_segments(&seg_fuse).await?;
    assert_eq!(seg_locs.len(), 1);
    let seg_snap_sql = format!("SELECT count() FROM fuse_snapshot('{db}', 't_segloc')");
    let seg_snaps_before = query_u64_row_on(&session, &seg_snap_sql, 1).await?[0];

    fixture
        .execute_command("SET compact_max_block_selection = 2")
        .await?;
    let seg_row = &optimize_rows(
        &fixture,
        &format!(
            "OPTIMIZE TABLE t_segloc REFRESH WHERE segment_location = '{}'",
            seg_locs[0].0
        ),
    )
    .await?[0];
    fixture
        .execute_command("UNSET compact_max_block_selection")
        .await?;
    let seg_snaps_after = query_u64_row_on(&session, &seg_snap_sql, 1).await?[0];
    assert_eq!(
        (seg_row.refreshed_blocks, seg_row.status.as_str()),
        (3, "DONE")
    );
    assert_eq!(seg_snaps_after - seg_snaps_before, 2);
    assert_eq!(
        optimize_rows(&fixture, "OPTIMIZE TABLE t_segloc REFRESH").await?[0].status,
        "CLEAN"
    );
    Ok(())
}

/// Opportunistic post-write auto-compaction (`enable_compact_after_write = 1`) yields immediately
/// when an active `UPDATE`/`DELETE`/`MERGE` holds `LockKey::Table`, so the concurrent mutation
/// commits cleanly without `UnresolvableConflict` while explicit `OPTIMIZE TABLE` stays lock-free.
#[tokio::test(flavor = "multi_thread")]
async fn test_auto_compact_hook_yields_to_table_lock_preserving_dml() -> anyhow::Result<()> {
    let (fixture, db) = setup_fixture().await?;
    for sql in [
        "CREATE TABLE t_hook (id INT NOT NULL, body STRING NOT NULL) CLUSTER BY (id) ROW_PER_BLOCK = 10",
        "INSERT INTO t_hook VALUES (1, 'v0'), (3, 'v0')",
        "INSERT INTO t_hook VALUES (2, 'v0'), (4, 'v0')",
    ] {
        fixture.execute_command(sql).await?;
    }

    // Session B plans an UPDATE (`enable_table_lock = 1`), acquiring `LockKey::Table` and
    // snapshotting the target segments before execution commits.
    let dml_session = new_worker_session(&fixture, &db, 1).await?;
    let dml_ctx = dml_session.create_query_context(&BUILD_INFO).await?;
    let (dml_plan, _) = Planner::new(dml_ctx.clone())
        .plan_sql("UPDATE t_hook SET body = 'v1' WHERE id = 1")
        .await?;
    let dml_interp = InterpreterFactory::get(dml_ctx.clone(), &dml_plan).await?;

    // Session A inserts with aggressive auto-compaction settings. The INSERT itself succeeds
    // without blocking, and its post-write compact hook yields to Session B's table lock instead
    // of compacting segment 0 underneath Session B.
    let writer_session = new_worker_session(&fixture, &db, 1).await?;
    for (k, v) in [
        ("enable_compact_after_write", "1"),
        ("auto_compaction_imperfect_blocks_threshold", "2"),
        ("compact_newest_data_wait_secs", "0"),
    ] {
        writer_session
            .get_settings()
            .set_setting(k.to_string(), v.to_string())?;
    }
    exec_on(&writer_session, "INSERT INTO t_hook VALUES (5, 'v0')").await?;

    let blocks_during_lock = query_u64_row_on(
        &fixture.default_session(),
        &format!("SELECT count() FROM fuse_block('{db}', 't_hook')"),
        1,
    )
    .await?[0];
    assert_eq!(blocks_during_lock, 3);

    // Session B's UPDATE commits cleanly without UnresolvableConflict.
    let _: Vec<_> = dml_interp.execute(dml_ctx).await?.try_collect().await?;
    assert_eq!(
        query_i64s_on(
            &fixture.default_session(),
            "SELECT id FROM t_hook WHERE body = 'v1' ORDER BY id",
        )
        .await?,
        vec![1]
    );

    // Once Session B releases `LockKey::Table`, a subsequent INSERT runs both the compact and
    // recluster stages of `compact_hook` without self-deadlocking on `_table_lock`.
    let hook_start = std::time::Instant::now();
    exec_on(&writer_session, "INSERT INTO t_hook VALUES (0, 'v0')").await?;
    assert!(
        hook_start.elapsed() < std::time::Duration::from_secs(10),
        "compact_hook on CLUSTER BY table stalled: {:?}",
        hook_start.elapsed()
    );
    let blocks_after_hook = query_u64_row_on(
        &fixture.default_session(),
        &format!("SELECT count() FROM fuse_block('{db}', 't_hook')"),
        1,
    )
    .await?[0];
    assert_eq!(blocks_after_hook, 1);
    assert_eq!(
        query_i64s_on(
            &fixture.default_session(),
            "SELECT id FROM t_hook ORDER BY id",
        )
        .await?,
        vec![0, 1, 2, 3, 4, 5]
    );

    // Session-private temporary tables skip distributed table lock acquisition and still run
    // post-write auto-compaction + recluster cleanly.
    for sql in [
        "CREATE TEMP TABLE t_temp_hook (id INT NOT NULL, body STRING NOT NULL) CLUSTER BY (id) ROW_PER_BLOCK = 10",
        "INSERT INTO t_temp_hook VALUES (3, 't3')",
        "INSERT INTO t_temp_hook VALUES (1, 't1')",
        "INSERT INTO t_temp_hook VALUES (2, 't2')",
    ] {
        exec_on(&writer_session, sql).await?;
    }
    let temp_blocks = query_u64_row_on(
        &writer_session,
        &format!("SELECT count() FROM fuse_block('{db}', 't_temp_hook')"),
        1,
    )
    .await?[0];
    assert_eq!(temp_blocks, 1);
    assert_eq!(
        query_i64s_on(&writer_session, "SELECT id FROM t_temp_hook ORDER BY id").await?,
        vec![1, 2, 3]
    );
    Ok(())
}
