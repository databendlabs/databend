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

use std::future::pending;
use std::time::Duration;

use databend_common_catalog::lock::LockTableOption;
use databend_common_exception::ErrorCode;
use databend_common_storages_fuse::FuseTable;

use super::*;
use crate::sessions::TableContextTableAccess;
use crate::table_maintenance::MaintenanceContext;
use crate::table_maintenance::TableMaintenanceService;
use crate::test_kits::TestFixture;

fn target(table: &str, table_id: u64) -> TableHookTarget {
    TableHookTarget {
        catalog: "default".into(),
        database: "default".into(),
        table: table.into(),
        table_id,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_coalesced_refresh_unions_segments_without_retaining_writer() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    let request = async |segment: &str| {
        let segments = vec![(segment.to_string(), 4)];
        let mut tasks = MaintenanceTask::from_write(&ctx, target("t", 1), None, segments).await?;
        Ok::<_, ErrorCode>(tasks.remove(0))
    };
    let mut refresh = request("first").await?;
    let later = request("later").await?;
    let writer = Arc::downgrade(&ctx);
    drop(ctx);
    assert!(writer.upgrade().is_none());

    refresh
        .runtime
        .apply_outcome(Err(ErrorCode::Internal("index build failed")));
    let retry_at = refresh.ready_at();
    refresh.merge(later);
    assert_eq!(refresh.ready_at(), retry_at);
    let TaskData::Refresh(Some(segments)) = &refresh.data else {
        unreachable!()
    };
    assert_eq!(segments, &vec![
        ("first".to_string(), 4),
        ("later".to_string(), 4)
    ]);

    // A backlog over the bound collapses into one full Refresh and stays bounded.
    let backlog = (0..MAX_REFRESH_SEGMENTS)
        .map(|i| (i.to_string(), 4))
        .collect();
    let ctx = fixture.new_query_ctx().await?;
    let mut tasks = MaintenanceTask::from_write(&ctx, target("t", 1), None, backlog).await?;
    refresh.merge(tasks.remove(0));
    assert!(matches!(refresh.data, TaskData::Refresh(None)));
    let mut tasks =
        MaintenanceTask::from_write(&ctx, target("t", 1), None, vec![("x".into(), 4)]).await?;
    refresh.merge(tasks.remove(0));
    assert!(matches!(refresh.data, TaskData::Refresh(None)));
    Ok(())
}

#[tokio::test]
async fn test_warehouse_idle_probe_does_not_share_timeout_after_waiting() {
    let probes = WarehouseIdleProbes::default();
    let cancellation = CancellationToken::new();
    let expires = Instant::now() + MAX_TASK_BLOCKED;
    let slot = Arc::new(WarehouseProbe::default());
    let guard = slot.lock().await;
    probes.0.lock().insert("a".into(), slot.clone());

    // The previous probe leaves no sample. The waiter takes over with less time.
    let (timed_out, ()) = tokio::join!(
        biased;
        probes.check_with("a", expires, &cancellation, pending()),
        async { drop(guard) },
    );
    assert_eq!(timed_out, None);
    assert!(
        probes
            .check_with("a", expires, &cancellation, async { true })
            .await
            .is_some()
    );
}

#[test]
fn test_only_real_progress_resets_the_attempt_budget() {
    let mut runtime = TaskRuntime::new(Instant::now());
    runtime.failures = MAX_TASK_FAILURES - 1;
    assert_eq!(
        runtime.apply_outcome(Ok(MaintenanceOutcome::ScanProgress)),
        TaskDecision::Continue
    );
    assert_eq!(
        runtime.apply_outcome(Err(ErrorCode::Internal("unrepairable range"))),
        TaskDecision::Exhausted("retry_exhausted")
    );
    runtime.blocked_since = Some(Instant::now() - MAX_TASK_BLOCKED);
    assert_eq!(
        runtime.apply_outcome(Ok(MaintenanceOutcome::ScanProgress)),
        TaskDecision::Exhausted("no_progress")
    );
    assert_eq!(
        runtime.apply_outcome(Ok(MaintenanceOutcome::Progress(Duration::ZERO))),
        TaskDecision::Continue
    );
    assert_eq!(runtime.failures, 0);
    assert!(runtime.blocked_since.is_none());
    assert_eq!(
        runtime.apply_outcome(resource_outcome(Err(ErrorCode::NoResourcesAvailable(
            "peer busy"
        )))),
        TaskDecision::Continue
    );
    assert_eq!(runtime.failures, 0);
    // A full node wakes the task on release; the retry time is only a fallback.
    let before = Instant::now();
    assert_eq!(
        runtime.apply_outcome(Ok(MaintenanceOutcome::LocalBusy)),
        TaskDecision::Continue
    );
    assert!(runtime.ready_at >= before + LOCAL_CAPACITY_RECHECK);
    assert_eq!(runtime.failures, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_background_refresh_needs_commit_gate_and_current_segments() -> Result<()> {
    let fixture = TestFixture::setup_with_stopped_maintenance().await?;
    fixture
        .execute_command(
            "CREATE TABLE refresh_guard(s STRING, ASYNC INVERTED INDEX inv(s)) \
             AUTO_COMPACTION_IMPERFECT_BLOCKS_THRESHOLD=0",
        )
        .await?;
    fixture
        .execute_command("INSERT INTO refresh_guard VALUES ('alpha')")
        .await?;
    let snapshot_loc = async || {
        let table = fixture
            .new_query_ctx()
            .await?
            .get_table("default", "default", "refresh_guard")
            .await?;
        Ok::<_, ErrorCode>(FuseTable::try_from_table(table.as_ref())?.snapshot_loc())
    };
    let table = fixture
        .new_query_ctx()
        .await?
        .get_table("default", "default", "refresh_guard")
        .await?;
    let written = FuseTable::try_from_table(table.as_ref())?
        .read_table_snapshot()
        .await?
        .unwrap()
        .segments
        .clone();
    let before = snapshot_loc().await?;
    let target = target("refresh_guard", table.get_id());
    let writer = fixture.new_query_ctx().await?;
    let identity = MaintenanceIdentity::capture(&writer).await?;
    let maintenance_ctx =
        async || Ok::<_, ErrorCode>(MaintenanceContext::from_identity(&identity).await?.ctx);
    let lock = writer
        .acquire_table_lock_by_id("default", table.get_id(), &LockTableOption::LockWithRetry)
        .await?
        .expect("foreground table lock");
    let result = refresh_hook::run(maintenance_ctx().await?, &target, Some(&written)).await;
    assert_eq!(
        result.err().map(|err| err.code()),
        Some(ErrorCode::TABLE_ALREADY_LOCKED)
    );
    drop(lock);

    let replaced = vec![("replaced".to_string(), written[0].1)];
    assert!(matches!(
        refresh_hook::run(maintenance_ctx().await?, &target, Some(&replaced)).await?,
        MaintenanceOutcome::Completed
    ));
    assert_eq!(
        snapshot_loc().await?,
        before,
        "a segment no longer in the snapshot must not widen Refresh to the table"
    );
    assert!(matches!(
        refresh_hook::run(maintenance_ctx().await?, &target, Some(&written)).await?,
        MaintenanceOutcome::Completed
    ));
    assert_ne!(snapshot_loc().await?, before);

    // A full Refresh indexes every block still missing an index, and only those.
    fixture
        .execute_command("INSERT INTO refresh_guard VALUES ('beta')")
        .await?;
    for changed in [true, false] {
        let before = snapshot_loc().await?;
        refresh_hook::run(maintenance_ctx().await?, &target, None).await?;
        assert_eq!(snapshot_loc().await? != before, changed);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_hook_target_follows_rename_but_not_replacement() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    let create = "CREATE TABLE refresh_target(s STRING)";
    fixture.execute_command(create).await?;
    let ctx = fixture.new_query_ctx().await?;
    let table = ctx
        .get_table("default", "default", "refresh_target")
        .await?;
    let target = target("refresh_target", table.get_id());
    fixture
        .execute_command("ALTER TABLE refresh_target RENAME TO renamed")
        .await?;
    fixture.execute_command(create).await?;
    let renamed = target.resolve(&ctx, "refresh").await?.unwrap();
    assert_eq!(renamed.table, "renamed");

    fixture.execute_command("DROP TABLE renamed").await?;
    assert!(target.resolve(&ctx, "refresh").await?.is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_stopped_background_recluster_finishes_committed_rounds() -> Result<()> {
    let fixture = TestFixture::setup_with_stopped_maintenance().await?;
    fixture
        .execute_command("CREATE TABLE t(a INT) CLUSTER BY (a) block_per_segment = 2")
        .await?;
    for values in ["(1), (3)", "(2), (4)"] {
        fixture
            .execute_command(&format!(
                "SETTINGS(enable_compact_after_write = 0) INSERT INTO t VALUES {values}"
            ))
            .await?;
    }
    let ctx = fixture.new_query_ctx().await?;
    ctx.set_maintenance_reservation(TableMaintenanceService::instance().reserve()?)?;
    let settings = ctx.get_settings();
    // Each block exceeds a 3-byte input budget, but the overlapping blocks form one task.
    settings.set_max_query_memory_usage(10)?;
    settings.set_setting("segment_zone_map_full_segment_threshold".into(), "0".into())?;
    let table = ctx.get_table("default", "default", "t").await?;
    let target = target("t", table.get_id());
    let key_id = table.get_table_info().meta.cluster_key_id().unwrap();
    let mut progress = None;
    let mut run =
        async || ReclusterProgress::run(&mut progress, ctx.clone(), &target, key_id).await;

    // The segment repack commits, then the over-budget task defers instead of completing.
    let mut result = run().await;
    for _ in 0..8 {
        let Ok(MaintenanceOutcome::Progress(_) | MaintenanceOutcome::ScanProgress) = result else {
            break;
        };
        result = run().await;
    }
    assert_eq!(
        result.err().map(|error| error.code()),
        Some(ErrorCode::NO_RESOURCES_AVAILABLE)
    );

    // A stopped job finishes its committed rounds in one more unit.
    assert!(progress.as_mut().unwrap().stop());
    let outcome = ReclusterProgress::run(&mut progress, ctx.clone(), &target, key_id).await?;
    assert!(matches!(outcome, MaintenanceOutcome::Completed));
    let table = fixture
        .new_query_ctx()
        .await?
        .get_table("default", "default", "t")
        .await?;
    let fuse_table = FuseTable::try_from_table(table.as_ref())?;
    let snapshot = fuse_table.read_table_snapshot().await?.unwrap();
    assert!(snapshot.segment_zone_map.is_some());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_multi_table_insert_queues_refresh_only_for_async_index_tables() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    let settings = fixture.default_session().get_settings();
    // A pending Recluster holds back each table's Refresh, so the queue stays observable.
    settings.set_setting("recluster_accumulation_secs".into(), "600".into())?;
    settings.set_setting("enable_compact_after_multi_table_insert".into(), "1".into())?;
    fixture
        .execute_command(
            "CREATE TABLE a(s STRING) CLUSTER BY (s) \
             AUTO_COMPACTION_IMPERFECT_BLOCKS_THRESHOLD = 1",
        )
        .await?;
    fixture
        .execute_command("CREATE TABLE b(s STRING) CLUSTER BY (s)")
        .await?;
    fixture
        .execute_command("INSERT INTO a VALUES ('x')")
        .await?;
    // Only the Compact of the multi-table INSERT below can queue A's Refresh.
    fixture
        .execute_command("CREATE ASYNC INVERTED INDEX inv ON a(s)")
        .await?;
    fixture
        .execute_command("INSERT ALL INTO a INTO b SELECT 'y'")
        .await?;

    let ctx = fixture.new_query_ctx().await?;
    let a = ctx.get_table("default", "default", "a").await?.get_id();
    let b = ctx.get_table("default", "default", "b").await?.get_id();
    let scheduler = &TableMaintenanceService::instance().scheduler;
    // The statement's written segments are A's Compact outputs; B must not inherit them.
    assert!(scheduler.is_registered(a, TaskKind::Refresh));
    assert!(scheduler.is_registered(b, TaskKind::Recluster));
    assert!(!scheduler.is_registered(b, TaskKind::Refresh));
    Ok(())
}
