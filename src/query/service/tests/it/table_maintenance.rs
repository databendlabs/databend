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
use std::time::Instant;

use databend_common_catalog::lock::LockTableOption;
use databend_common_catalog::session_type::SessionType;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::principal::UserIdentity;
use databend_common_storages_fuse::FuseTable;
use databend_common_users::UserApiProvider;
use databend_common_version::BUILD_INFO;
use databend_query::interpreters::commit_transaction;
use databend_query::sessions::TableContextSession;
use databend_query::sessions::TableContextSettings;
use databend_query::sessions::TableContextTableAccess;
use databend_query::test_kits::TestFixture;
use databend_query::test_kits::maintenance::*;

fn target(table: &str, table_id: u64) -> TableHookTarget {
    TableHookTarget {
        catalog: "default".into(),
        database: "default".into(),
        table: table.into(),
        table_id,
    }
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
        .iter()
        .cloned()
        .collect::<HashSet<_>>();
    let before = snapshot_loc().await?;
    let target = target("refresh_guard", table.get_id());
    let writer = fixture.new_query_ctx().await?;
    let lock = writer
        .acquire_table_lock_by_id("default", table.get_id(), &LockTableOption::LockWithRetry)
        .await?
        .expect("foreground table lock");
    let result = refresh(fixture.new_maintenance_ctx().await?, &target, &written).await;
    assert_eq!(
        result.err().map(|err| err.code()),
        Some(ErrorCode::TABLE_ALREADY_LOCKED)
    );
    drop(lock);

    let replaced = HashSet::from([("replaced".to_string(), written.iter().next().unwrap().1)]);
    assert!(matches!(
        refresh(fixture.new_maintenance_ctx().await?, &target, &replaced).await?,
        MaintenanceOutcome::Completed
    ));
    assert_eq!(
        snapshot_loc().await?,
        before,
        "a segment no longer in the snapshot must not widen Refresh to the table"
    );
    assert!(matches!(
        refresh(fixture.new_maintenance_ctx().await?, &target, &written).await?,
        MaintenanceOutcome::Completed
    ));
    assert_ne!(snapshot_loc().await?, before);

    // Empty hints must not index another write's segments.
    fixture
        .execute_command("INSERT INTO refresh_guard VALUES ('beta')")
        .await?;
    let before = snapshot_loc().await?;
    refresh(
        fixture.new_maintenance_ctx().await?,
        &target,
        &HashSet::new(),
    )
    .await?;
    assert_eq!(snapshot_loc().await?, before);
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
    let ctx = fixture.new_maintenance_ctx().await?;
    let settings = ctx.get_session_settings();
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
    // The statement's written segments are A's Compact outputs; B must not inherit them.
    assert!(is_registered(a, TaskKind::Refresh));
    assert!(is_registered(b, TaskKind::Recluster));
    assert!(!is_registered(b, TaskKind::Refresh));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_recluster_handoff_honors_write_setting_without_compact_hint() -> Result<()> {
    let fixture = TestFixture::setup_with_stopped_maintenance().await?;
    let settings = fixture.default_session().get_settings();
    fixture
        .execute_command(
            "CREATE TABLE hook_txn(id BIGINT NOT NULL) CLUSTER BY (id) \
             AUTO_COMPACTION_IMPERFECT_BLOCKS_THRESHOLD = 0",
        )
        .await?;

    for (write_setting, commit_setting) in [("1", "0"), ("0", "1")] {
        settings.set_setting("enable_compact_after_write".into(), write_setting.into())?;
        fixture.execute_command("BEGIN").await?;
        fixture
            .execute_command("INSERT INTO hook_txn VALUES (3), (4)")
            .await?;
        fixture
            .execute_command("INSERT INTO hook_txn VALUES (5), (6)")
            .await?;

        // COMMIT must not override the settings of the writes in the transaction.
        settings.set_setting("enable_compact_after_write".into(), commit_setting.into())?;
        let before_commit = Instant::now();
        let ctx = fixture.new_query_ctx().await?;
        let hooks = commit_transaction(ctx.clone()).await?.unwrap();
        assert!(!ctx.txn_mgr().lock().is_active());
        assert_eq!(hooks.table_hooks().len(), 1);
        let hook = &hooks.table_hooks()[0];
        assert_eq!(hook.compaction_num_block_hint, 0);
        assert!(
            hook.written_segments.is_empty(),
            "a version without ASYNC indexes leaves no Refresh work"
        );
        if write_setting == "1" {
            let write = hook.recluster_write.expect("a committed Recluster hint");
            assert_eq!(write.known_bytes, 4 * size_of::<i64>() as u64);
            assert!(write.committed_at >= before_commit);
        } else {
            assert!(hook.recluster_write.is_none());
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_revoked_role_is_not_replayed_from_queued_grants() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture
        .execute_command("CREATE USER maintenance_user IDENTIFIED BY 'test-password'")
        .await?;
    fixture
        .execute_command("CREATE ROLE maintenance_role")
        .await?;
    fixture
        .execute_command("GRANT ROLE maintenance_role TO USER maintenance_user")
        .await?;
    let user = UserApiProvider::instance()
        .get_user(
            &fixture.default_tenant(),
            UserIdentity::new("maintenance_user", "%"),
        )
        .await?;
    let session = fixture.new_session_with_type(SessionType::Dummy).await?;
    session.unset_current_role().await?;
    session.set_authed_user(user, None).await?;
    session.set_current_role_checked("maintenance_role").await?;
    let identity =
        MaintenanceIdentity::capture(&session.create_query_context(&BUILD_INFO).await?).await?;
    assert!(identity.create_session().await.is_ok());
    fixture
        .execute_command("REVOKE ROLE maintenance_role FROM USER maintenance_user")
        .await?;
    let error = identity
        .create_session()
        .await
        .err()
        .expect("revoked role must be rejected");
    assert_eq!(error.code(), ErrorCode::INVALID_ROLE);
    Ok(())
}
