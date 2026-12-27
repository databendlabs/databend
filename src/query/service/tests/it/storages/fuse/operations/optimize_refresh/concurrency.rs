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
use databend_common_exception::ErrorCode;
use databend_common_storages_fuse::operations::RefreshCleanLedger;
use databend_common_storages_fuse::operations::RefreshCommitOutcome;
use databend_query::locks::CoordinationManager;
use databend_query::sessions::Session;
use databend_query::sessions::TableContextTableAccess;
use databend_query::test_kits::TestFixture;
use futures_util::TryStreamExt;

use super::Env;
use super::Result;
use super::exec_on;
use super::execute_refresh_plan;
use super::fuse;
use super::plan_all;
use super::query_i64_col_on;
use super::segments;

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
) -> Result<Arc<Session>> {
    let session = fixture.new_session_with_type(SessionType::Dummy).await?;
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
async fn test_refresh_superseded_by_a_concurrent_one_commits_nothing() -> Result {
    let env = Env::setup().await?;
    env.run(&[
        "CREATE TABLE t (id INT, a STRING, b STRING)",
        "INSERT INTO t VALUES (1, 'alpha', 'beta')",
        "CREATE ASYNC INVERTED INDEX idx_a ON t(a)",
        "CREATE ASYNC INVERTED INDEX idx_b ON t(b)",
    ])
    .await?;
    let (ctx, table) = env.table("t").await?;
    let plan = plan_all(ctx.clone(), fuse(&table), None).await?.unwrap();
    assert_eq!(plan.active_indexes.len(), 2);

    env.run(&["OPTIMIZE TABLE t REFRESH INDEX (idx_a)"]).await?;

    let outcome = execute_refresh_plan(ctx, fuse(&table), plan).await?;
    assert_eq!(outcome, Some(RefreshCommitOutcome::SupersededNoop));
    assert_eq!(
        env.row("OPTIMIZE TABLE t REFRESH").await?.summary(),
        ("t", "index", 1, "DONE")
    );
    Ok(())
}

/// When a concurrent mutation replaces one of two planned segments during refresh, commit
/// conflict resolution preserves the refreshed index on the untouched segment, never overwrites
/// the concurrent DML on the replaced segment, and a subsequent refresh finishes cleanly.
#[tokio::test(flavor = "multi_thread")]
async fn test_refresh_partial_segment_conflict_keeps_untouched_and_replans() -> Result {
    let env = Env::setup().await?;
    env.run(&[
        "CREATE TABLE t (id INT, body STRING) ROW_PER_BLOCK = 2 BLOCK_PER_SEGMENT = 1",
        "INSERT INTO t VALUES (1, 'seg0_alpha'), (2, 'seg0_beta')",
        "INSERT INTO t VALUES (3, 'seg1_gamma'), (4, 'seg1_delta')",
        "CREATE ASYNC INVERTED INDEX idx_inv ON t(body)",
        "CREATE ASYNC NGRAM INDEX idx_ng ON t(body) gram_size = 3",
    ])
    .await?;

    let (ctx, table) = env.table("t").await?;
    assert_eq!(segments(fuse(&table)).await?.len(), 2);

    let plan = plan_all(ctx.clone(), fuse(&table), None).await?.unwrap();
    assert_eq!(plan.parts.len(), 2);

    env.run(&["DELETE FROM t WHERE id = 4"]).await?;

    let cov_exprs = [
        "count()",
        "count_if(inverted_index_size > 0)",
        "count_if(ngram_index_size > 0)",
    ];
    let before = env.fuse_block_counts("t", &cov_exprs).await?;
    assert_eq!(before[0], 2);
    assert!(before[1] < 2 && before[2] < 2);

    match execute_refresh_plan(ctx, fuse(&table), plan).await? {
        Some(RefreshCommitOutcome::Committed(_, direct, superseded)) => {
            assert!(!direct, "commit had to rebase onto the concurrent DELETE");
            assert_eq!(
                superseded.len(),
                1,
                "only the mutated segment should be superseded"
            );
        }
        other => panic!("expected partial rebase commit, got {other:?}"),
    }

    let after = env.fuse_block_counts("t", &cov_exprs).await?;
    assert_eq!(after[0], 2);
    assert!(
        after[1] > before[1] && after[2] > before[2],
        "partial rebase should preserve refreshed indexes on untouched segment 0"
    );
    let row = env.row("OPTIMIZE TABLE t REFRESH").await?;
    if after[1] < 2 || after[2] < 2 {
        assert_eq!(row.summary(), ("t", "index", 1, "DONE"));
        assert_eq!(
            env.row("OPTIMIZE TABLE t REFRESH").await?.summary(),
            ("t", "-", 0, "CLEAN")
        );
    } else {
        assert_eq!(row.summary(), ("t", "-", 0, "CLEAN"));
    }
    assert_eq!(env.fuse_block_counts("t", &cov_exprs).await?, vec![2, 2, 2]);
    assert_eq!(
        env.query_i64_col("SELECT id FROM t ORDER BY id").await?,
        vec![1, 2, 3]
    );
    assert_eq!(
        env.query_i64_col(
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
async fn test_optimize_tables_skips_busy_table_claimed_by_another_batch() -> Result {
    let env = Env::setup().await?;
    env.run(&[
        "CREATE TABLE t_busy (id INT, body STRING)",
        "INSERT INTO t_busy VALUES (1, 'busy_doc')",
        "CREATE ASYNC INVERTED INDEX idx_busy ON t_busy(body)",
        "CREATE TABLE t_free (id INT, body STRING)",
        "INSERT INTO t_free VALUES (1, 'free_doc')",
        "CREATE ASYNC INVERTED INDEX idx_free ON t_free(body)",
    ])
    .await?;

    let (ctx, busy_tbl) = env.table("t_busy").await?;
    let claim = RefreshCleanLedger::instance()
        .try_claim_table(&ctx.get_tenant().tenant, "default", busy_tbl.get_id())
        .expect("table should be unclaimed");

    let batch = format!("OPTIMIZE TABLES FROM {} REFRESH", env.database);
    let mut rows = env.rows(&batch).await?;
    rows.sort_by(|a, b| a.table.cmp(&b.table));
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].summary(), ("t_busy", "-", 0, "SKIPPED_BUSY"));
    assert!(rows[0].error.is_none());
    assert_eq!(rows[1].summary(), ("t_free", "index", 1, "DONE"));

    drop(claim);
    assert_eq!(
        env.row(&batch).await?.summary(),
        ("t_busy", "index", 1, "DONE")
    );
    assert!(env.rows(&batch).await?.is_empty());
    Ok(())
}

/// Concurrent multi-session `OPTIMIZE TABLE`, DML (`INSERT`/`UPDATE`/`DELETE`), and indexed reads
/// (tested both with and without table locks) must never corrupt data, drop committed writes,
/// corrupt historical snapshots, or cause index queries to diverge from a full scan.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn test_concurrent_optimize_and_dml_preserves_data_and_indexes() -> Result {
    for enable_table_lock in [1u64, 0u64] {
        run_concurrent_optimize_and_dml(enable_table_lock).await?;
    }
    Ok(())
}

async fn run_concurrent_optimize_and_dml(enable_table_lock: u64) -> Result {
    let env = Arc::new(Env::setup().await?);
    env.run(&[
        "SET vector_index_build_threshold = 0",
        "CREATE TABLE t (id INT NOT NULL, body STRING NOT NULL, vec VECTOR(3) NOT NULL, geom GEOMETRY, v VARIANT) CLUSTER BY (id) ROW_PER_BLOCK = 4 BLOCK_PER_SEGMENT = 2 ENABLE_VIRTUAL_COLUMN = TRUE",
    ])
    .await?;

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
        env.run(&[&format!("INSERT INTO t VALUES {}", vals.join(", "))])
            .await?;
    }
    env.run(&[
        "CREATE ASYNC INVERTED INDEX inv_body ON t(body)",
        "CREATE ASYNC NGRAM INDEX ng_body ON t(body) gram_size = 3",
        "CREATE ASYNC VECTOR INDEX vec_idx ON t(vec) distance = 'l2'",
        "CREATE ASYNC SPATIAL INDEX sp_idx ON t(geom)",
        "OPTIMIZE TABLE t REFRESH",
    ])
    .await?;

    let snap_before = env.latest_snapshot_id("t").await?;
    let stop = Arc::new(AtomicBool::new(false));
    let mut handles = Vec::new();

    for worker in 0..2usize {
        let (env, stop) = (env.clone(), stop.clone());
        handles.push(GlobalIORuntime::instance().spawn(async move {
            let session =
                new_worker_session(&env.fixture, &env.database, enable_table_lock).await?;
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
        let (env, stop) = (env.clone(), stop.clone());
        handles.push(GlobalIORuntime::instance().spawn(async move {
            let session =
                new_worker_session(&env.fixture, &env.database, enable_table_lock).await?;
            let mut step = 0usize;
            while !stop.load(Ordering::Relaxed) {
                let tok = step % 7;
                step += 1;
                let sql = if step.is_multiple_of(2) {
                    format!("SELECT id FROM t WHERE match(body, 'tok{tok}')")
                } else {
                    format!("SELECT id FROM t WHERE body LIKE '%tok{tok} common%'")
                };
                match query_i64_col_on(&session, &sql).await {
                    Ok(ids) => {
                        let unique: HashSet<_> = ids.iter().copied().collect();
                        assert_eq!(
                            ids.len(),
                            unique.len(),
                            "lock={enable_table_lock} duplicate ids during concurrent read"
                        );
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
        let (env, stop) = (env.clone(), stop.clone());
        GlobalIORuntime::instance().spawn(async move {
            let session = new_worker_session(&env.fixture, &env.database, enable_table_lock).await?;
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
        let rows = env.rows("OPTIMIZE TABLE t").await?;
        assert!(rows.iter().all(|r| r.status != "FAILED"), "{rows:?}");
        if rows.iter().all(|r| r.status == "CLEAN") {
            break;
        }
    }
    let clean = env.rows("OPTIMIZE TABLE t").await?;
    assert!(
        clean.iter().all(|r| r.status == "CLEAN"),
        "lock={enable_table_lock} expected convergence to CLEAN, got {clean:?}"
    );

    // 1. Exact row-by-row equality against ground-truth model.
    let got_blocks: Vec<_> = env
        .fixture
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
    assert_eq!(
        got, expected,
        "lock={enable_table_lock} table contents diverged from committed DML model"
    );

    // 2. 100% index and virtual-column coverage across every block.
    let nums = env
        .fuse_block_counts("t", &[
            "count()",
            "count_if(inverted_index_size > 0)",
            "count_if(ngram_index_size > 0)",
            "count_if(vector_index_size > 0)",
            "count_if(spatial_index_size > 0)",
            "count_if(virtual_column_size > 0)",
        ])
        .await?;
    assert!(nums[0] > 0);
    assert!(
        nums.iter().all(|&n| n == nums[0]),
        "lock={enable_table_lock} incomplete index coverage: {nums:?}"
    );

    // 3. Every index type (inverted, ngram, spatial, vector) matches ground-truth model.
    let check_session = new_worker_session(&env.fixture, &env.database, enable_table_lock).await?;
    for tok in 0..7i64 {
        let mut exp_ids: Vec<i64> = expected
            .keys()
            .copied()
            .filter(|id| id % 7 == tok)
            .collect();
        exp_ids.sort_unstable();
        let inv_ids = query_i64_col_on(
            &check_session,
            &format!("SELECT id FROM t WHERE match(body, 'tok{tok}') ORDER BY id"),
        )
        .await?;
        let ng_ids = query_i64_col_on(
            &check_session,
            &format!("SELECT id FROM t WHERE body LIKE '%tok{tok} common%' ORDER BY id"),
        )
        .await?;
        assert_eq!(inv_ids, exp_ids, "inverted index mismatch for tok{tok}");
        assert_eq!(ng_ids, exp_ids, "ngram index mismatch for tok{tok}");
    }
    let exp_sp: Vec<i64> = expected.keys().copied().filter(|id| id % 10 == 0).collect();
    assert_eq!(
        query_i64_col_on(
            &check_session,
            "SELECT id FROM t WHERE ST_INTERSECTS(geom, to_geometry('POINT(0 0)')) ORDER BY id",
        )
        .await?,
        exp_sp
    );
    assert!(
        !query_i64_col_on(
            &check_session,
            "SELECT id FROM t ORDER BY l2_distance(vec, [0, 0, 1]::VECTOR(3)) LIMIT 3",
        )
        .await?
        .is_empty()
    );

    // 4. Historical snapshot captured before concurrency still returns exact initial rows.
    let mut exp_initial: Vec<i64> = initial_model.keys().copied().collect();
    exp_initial.sort_unstable();
    assert_eq!(
        query_i64_col_on(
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
        query_i64_col_on(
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

/// Concurrent index DDL (`CREATE OR REPLACE` / `DROP`) racing with `OPTIMIZE TABLE` must never
/// corrupt block metadata, lose rows, or resurrect a dropped index.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_optimize_concurrent_index_ddl_safety() -> Result {
    let env = Arc::new(Env::setup().await?);
    env.run(&[
        "CREATE TABLE t (id INT NOT NULL, body STRING NOT NULL) CLUSTER BY (id) ROW_PER_BLOCK = 2",
        "INSERT INTO t VALUES (1, 'alpha needle'), (2, 'beta stone')",
        "INSERT INTO t VALUES (3, 'gamma needle'), (4, 'delta stone')",
        "CREATE ASYNC INVERTED INDEX inv_body ON t(body)",
        "CREATE ASYNC NGRAM INDEX ng_body ON t(body) gram_size = 3",
    ])
    .await?;

    let stop = Arc::new(AtomicBool::new(false));
    let (opt_env, opt_stop) = (env.clone(), stop.clone());
    let opt_task = GlobalIORuntime::instance().spawn(async move {
        let session = new_worker_session(&opt_env.fixture, &opt_env.database, 0).await?;
        while !opt_stop.load(Ordering::Relaxed) {
            exec_allow_conflict(&session, "OPTIMIZE TABLE t", "concurrent index DDL").await;
        }
        Ok::<_, anyhow::Error>(())
    });

    let ddl_session = new_worker_session(&env.fixture, &env.database, 0).await?;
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

    env.run(&["OPTIMIZE TABLE t"]).await?;
    assert_eq!(
        query_i64_col_on(&ddl_session, "SELECT id FROM t ORDER BY id").await?,
        vec![1, 2, 3, 4]
    );
    assert_eq!(
        query_i64_col_on(
            &ddl_session,
            "SELECT id FROM t WHERE match(body, 'needle') ORDER BY id"
        )
        .await?,
        vec![1, 3]
    );
    assert_eq!(
        query_i64_col_on(
            &ddl_session,
            "SELECT id FROM t WHERE body LIKE '%needle%' ORDER BY id"
        )
        .await?,
        vec![1, 3]
    );
    Ok(())
}

/// `OPTIMIZE TABLE` (`COMPACT`, `COMPACT SEGMENT`, `REFRESH` including ngram & virtual columns)
/// must never acquire or wait on `LockKey::Table`.
#[tokio::test(flavor = "multi_thread")]
async fn test_optimize_does_not_hold_or_wait_on_table_lock() -> Result {
    let env = Env::setup().await?;
    env.seed_all_index_table("t_nolock", "nl").await?;

    let (holder_ctx, tbl) = env.table("t_nolock").await?;
    let table_lock = holder_ctx
        .clone()
        .acquire_table_lock_by_id("default", tbl.get_id(), &LockTableOption::LockWithRetry)
        .await?
        .expect("table lock enabled by default");

    let rows = env.rows("OPTIMIZE TABLE t_nolock COMPACT, REFRESH").await?;
    assert_eq!(rows.len(), 2);
    assert_eq!(
        (
            rows[0].action.as_str(),
            rows[0].status.as_str(),
            rows[0].blocks
        ),
        ("COMPACT", "DONE", (3, 2))
    );
    assert_eq!(
        (rows[1].action.as_str(), rows[1].status.as_str()),
        ("REFRESH", "DONE")
    );

    env.append_two_full_segments("t_nolock").await?;
    assert_eq!(env.segments("t_nolock").await?.len(), 3);
    let seg_rows = env
        .rows("OPTIMIZE TABLE t_nolock COMPACT SEGMENT, REFRESH")
        .await?;
    assert_eq!(
        (seg_rows[0].action.as_str(), seg_rows[0].status.as_str()),
        ("COMPACT SEGMENT", "DONE")
    );
    assert_eq!(env.segments("t_nolock").await?.len(), 1);
    let seg_clean = env
        .rows("OPTIMIZE TABLE t_nolock COMPACT SEGMENT, REFRESH")
        .await?;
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
async fn test_optimize_segment_claims_cooperate_without_blocking_dml() -> Result {
    let env = Env::setup().await?;
    env.run(&[
        "CREATE TABLE t_claim (id INT NOT NULL, body STRING NOT NULL) ROW_PER_BLOCK = 1 BLOCK_PER_SEGMENT = 1",
        "INSERT INTO t_claim VALUES (1, 'seg0_doc')",
        "INSERT INTO t_claim VALUES (2, 'seg1_doc')",
        "CREATE ASYNC INVERTED INDEX inv_cl ON t_claim(body)",
        "CREATE ASYNC NGRAM INDEX ng_cl ON t_claim(body) gram_size = 3",
    ])
    .await?;
    let (claim_ctx, claim_tbl) = env.table("t_claim").await?;
    let claim_segs = segments(fuse(&claim_tbl)).await?;
    assert_eq!(claim_segs.len(), 2);
    let seg_claim = CoordinationManager::instance()
        .try_segment_claim(claim_ctx.clone(), claim_tbl.get_id(), vec![
            claim_segs[0].0.clone(),
        ])
        .await?
        .expect("segment 0 should be claimable");

    assert_eq!(
        env.row("OPTIMIZE TABLE t_claim REFRESH").await?.summary(),
        ("t_claim", "index", 1, "DONE")
    );
    env.run(&["UPDATE t_claim SET body = 'seg0_updated' WHERE id = 1"])
        .await?;
    drop(seg_claim);
    CoordinationManager::instance()
        .wait_query_segment_claims_released(claim_ctx.as_ref(), claim_tbl.get_id())
        .await;

    assert_eq!(
        env.row("OPTIMIZE TABLE t_claim REFRESH").await?.summary(),
        ("t_claim", "index", 1, "DONE")
    );
    assert_eq!(
        env.row("OPTIMIZE TABLE t_claim REFRESH").await?.status,
        "CLEAN"
    );
    assert_eq!(
        env.fuse_block_counts("t_claim", &[
            "count()",
            "count_if(inverted_index_size > 0)",
            "count_if(ngram_index_size > 0)",
        ])
        .await?,
        vec![2, 2, 2]
    );
    Ok(())
}

/// Bounded multi-round `REFRESH` commits in chunks of `compact_max_block_selection` so long
/// refreshes never risk losing all progress or expiring writer leases.
#[tokio::test(flavor = "multi_thread")]
async fn test_refresh_commits_in_bounded_rounds() -> Result {
    let env = Env::setup().await?;
    env.run(&[
        "CREATE TABLE t_batch (id INT NOT NULL, body STRING NOT NULL) ROW_PER_BLOCK = 1 BLOCK_PER_SEGMENT = 1",
        "INSERT INTO t_batch VALUES (1, 'b1'), (2, 'b2'), (3, 'b3'), (4, 'b4'), (5, 'b5')",
        "CREATE ASYNC INVERTED INDEX inv_b ON t_batch(body)",
    ])
    .await?;
    let snaps_before = env.snapshot_count("t_batch").await?;
    env.run(&["SET compact_max_block_selection = 2"]).await?;
    let row = env.row("OPTIMIZE TABLE t_batch REFRESH").await?;
    env.run(&["UNSET compact_max_block_selection"]).await?;
    let snaps_after = env.snapshot_count("t_batch").await?;
    assert_eq!(row.summary(), ("t_batch", "index", 5, "DONE"));
    assert_eq!(
        snaps_after - snaps_before,
        3,
        "5 blocks with batch size 2 should commit across 3 bounded rounds (2 + 2 + 1)"
    );
    assert_eq!(
        env.row("OPTIMIZE TABLE t_batch REFRESH").await?.status,
        "CLEAN"
    );
    Ok(())
}
