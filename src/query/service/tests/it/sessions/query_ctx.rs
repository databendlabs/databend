// Copyright 2022 Datafuse Labs.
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

use std::time::Duration;

use anyhow::Context;
use databend_common_catalog::lock::LockTableOption;
use databend_common_catalog::query_kind::QueryKind;
use databend_common_exception::ErrorCode;
use databend_common_meta_app::schema::DeleteLockRevReq;
use databend_common_meta_app::schema::ListLockRevReq;
use databend_common_meta_app::schema::LockKey;
use databend_common_meta_app::storage::StorageFsConfig;
use databend_common_meta_app::storage::StorageParams;
use databend_common_meta_app::storage::StorageS3Config;
use databend_common_meta_store::MetaStore;
use databend_common_sql::Planner;
use databend_meta_client::kvapi::KvApiExt;
use databend_meta_client::kvapi::StructKey;
use databend_meta_runtime::DatabendRuntime;
use databend_query::interpreters::interpreter_plan_sql;
use databend_query::sessions::QueryContext;
use databend_query::sessions::TableContextQueryIdentity;
use databend_query::sessions::TableContextQueryInfo;
use databend_query::sessions::TableContextQueryState;
use databend_query::sessions::TableContextTableAccess;
use databend_query::test_kits::ConfigBuilder;
use databend_query::test_kits::TestFixture;
use databend_query::test_kits::execute_command;
use wiremock::Mock;
use wiremock::MockServer;
use wiremock::ResponseTemplate;
use wiremock::matchers::method;
use wiremock::matchers::path;

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_user_passwords_are_not_attached_to_query_history() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture
        .execute_command(
            "CREATE USER history_user IDENTIFIED WITH sha256_password BY 'old_password'",
        )
        .await?;
    fixture
        .execute_command(
            "CREATE PROCEDURE history_p(password STRING) RETURNS STRING LANGUAGE SQL AS $$ BEGIN \
             EXECUTE IMMEDIATE concat('ALTER USER history_user IDENTIFIED BY ''', :password, ''''); \
             RETURN 'ok'; END; $$",
        )
        .await?;
    // (SQL, succeeds, structure that must remain auditable)
    for (sql, succeeds, kept) in [
        (
            "EXECUTE IMMEDIATE concat('ALTER USER history_user IDENTIFIED BY ', '''history_secret''')",
            true,
            "ALTER USER",
        ),
        // Arguments may be passed on to dynamic SQL.
        (
            "CALL PROCEDURE history_p('history_secret')",
            true,
            "CALL PROCEDURE history_p",
        ),
        // Failed planning must also attach masked history and retain diagnostics.
        (
            "CREATE USER history_user IDNETIFIED BY 'history_secret'",
            false,
            "IDNETIFIED",
        ),
        (
            "EXECUTE IMMEDIATE $$CREATE CONNECTION c STORAGE_TYPE='s3 SECRET_ACCESS_KEY='history_secret'$$",
            false,
            "CREATE CONNECTION",
        ),
        // The binder's recorded values still scrub runtime errors after the
        // interpreter's duplicate secret collection has been removed.
        (
            "EXECUTE IMMEDIATE $$BEGIN LET pw := 'history_secret'; THROW 'runtime failure'; END;$$",
            false,
            "THROW",
        ),
    ] {
        let ctx = fixture.new_query_ctx().await?;
        // Use the server planning entry point, which also attaches failed
        // statements; the execution-only test helper does not do that.
        let result = match interpreter_plan_sql(ctx.clone(), sql, false, None).await {
            Ok(_) => execute_command(ctx.clone(), sql).await,
            Err(err) => Err(err),
        };
        assert_eq!(result.is_ok(), succeeds, "{result:?}");
        if let Err(err) = result {
            // The log/history copy is scrubbed with the recorded values,
            // but still locates the error. Client errors are left untouched.
            let err = ctx
                .query_secrets()
                .scrub(&err.display_with_sql(sql).to_string());
            assert!(!err.contains("history_secret"), "{err}");
            assert!(err.contains(kept), "diagnostic must remain: {err}");
        }
        let logged = ctx.get_query_str();
        assert!(!logged.contains("history_secret"), "{logged}");
        assert!(logged.contains("***"), "{sql}: {logged}");
        assert!(logged.contains(kept), "{sql}: {logged}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_execute_immediate_planner_history() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    // Both planner entry points must attach failed statements without relying
    // on interpreter_plan_sql's error handler. Include SETTINGS wrappers.
    for bind_only in [false, true] {
        for (sql, kept) in [
            (
                "EXECUTE IMMEDIATE concat('ALTER USER history_user IDENTIFIED BY ', no_such_fn('history_secret'))",
                "EXECUTE IMMEDIATE concat(",
            ),
            (
                "EXECUTE IMMEDIATE length('history_secret')",
                "EXECUTE IMMEDIATE length(",
            ),
            ("EXECUTE IMMEDIATE $missing_script", "EXECUTE IMMEDIATE"),
            (
                "SETTINGS (max_threads = 1) EXECUTE IMMEDIATE length('history_secret')",
                "EXECUTE IMMEDIATE length(",
            ),
        ] {
            let ctx = fixture.new_query_ctx().await?;
            let mut planner = Planner::new(ctx.clone());
            let result = if bind_only {
                planner.bind_sql(sql).await
            } else {
                planner.plan_sql(sql).await.map(|(plan, _)| plan)
            };
            assert!(result.is_err(), "{sql}");
            let logged = ctx.get_query_str();
            assert!(!logged.contains("history_secret"), "{logged}");
            assert!(logged.contains(kept), "{sql}: {logged}");
            if sql.contains("history_secret") {
                assert_eq!(ctx.query_secrets().scrub("history_secret"), "***", "{sql}");
            }
        }

        // On success the evaluated SQL, rather than the pre-bind expression, must
        // win. Also keep an already attached outer statement (e.g. CREATE VIEW).
        for prefix in ["", "SETTINGS (max_threads = 1) "] {
            for outer in [None, Some("outer statement")] {
                let ctx = fixture.new_query_ctx().await?;
                if let Some(outer) = outer {
                    ctx.attach_query_str(
                        databend_common_catalog::query_kind::QueryKind::Other,
                        outer.to_string(),
                    );
                }
                let sql = format!(
                    "{prefix}EXECUTE IMMEDIATE concat('CREATE USER planned_user IDENTIFIED BY ', '''history_secret''')"
                );
                let mut planner = Planner::new(ctx.clone());
                if bind_only {
                    planner.bind_sql(&sql).await?;
                } else {
                    planner.plan_sql(&sql).await?;
                }
                let logged = ctx.get_query_str();
                assert!(!logged.contains("history_secret"), "{logged}");
                if let Some(outer) = outer {
                    assert_eq!(logged, outer);
                } else {
                    assert!(logged.contains("CREATE USER"), "{logged}");
                    assert!(!logged.contains("concat("), "{logged}");
                }
                assert_eq!(ctx.query_secrets().scrub("history_secret"), "***");
            }
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_attach_query_kind_keeps_first_known_kind() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;

    // A statement planned later on a shared context, such as a subquery of
    // COPY, attaches its own kind; the kind of the query is kept.
    let ctx = fixture.new_query_ctx().await?;
    ctx.attach_query_kind(QueryKind::CopyIntoTable);
    let shared = QueryContext::create_from(ctx.as_ref());
    shared.attach_query_kind(QueryKind::Query);
    shared.attach_query_str(QueryKind::Query, "SELECT 1".to_string());
    assert_eq!(ctx.get_query_kind(), QueryKind::CopyIntoTable);
    // The first text is still attached as before.
    assert_eq!(ctx.get_query_str(), "SELECT 1");

    // An unknown kind does not replace a known one, and is replaced by one.
    let ctx = fixture.new_query_ctx().await?;
    ctx.attach_query_kind(QueryKind::Unknown);
    assert_eq!(ctx.get_query_kind(), QueryKind::Unknown);
    ctx.attach_query_str(QueryKind::Unknown, "SELECT (".to_string());
    ctx.attach_query_kind(QueryKind::Insert);
    assert_eq!(ctx.get_query_kind(), QueryKind::Insert);
    ctx.attach_query_str(QueryKind::Unknown, "other text".to_string());
    assert_eq!(ctx.get_query_kind(), QueryKind::Insert);
    assert_eq!(ctx.get_query_str(), "SELECT (");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_get_storage_accessor_s3() -> anyhow::Result<()> {
    let mock_server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/bucket"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&mock_server)
        .await;

    let mut conf = ConfigBuilder::create().config();
    conf.storage.params = StorageParams::S3(StorageS3Config {
        region: "us-east-2".to_string(),
        endpoint_url: mock_server.uri(),
        bucket: "bucket".to_string(),
        access_key_id: "access_key_id".to_string(),
        secret_access_key: "secret_access_key".to_string(),
        disable_credential_loader: true,
        ..Default::default()
    });
    let fixture = TestFixture::setup_with_config(&conf).await?;
    let ctx = fixture.new_query_ctx().await?;

    let _ = ctx.get_application_level_data_operator()?;

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_get_storage_accessor_fs() -> anyhow::Result<()> {
    let mut conf = ConfigBuilder::create().config();
    conf.storage.params = StorageParams::Fs(StorageFsConfig {
        root: "/tmp".to_string(),
    });
    let fixture = TestFixture::setup_with_config(&conf).await?;
    let ctx = fixture.new_query_ctx().await?;
    let _ = ctx.get_application_level_data_operator()?;

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_query_created_time_propagation() -> anyhow::Result<()> {
    use std::time::Duration;
    use std::time::SystemTime;

    use databend_common_catalog::session_type::SessionType;
    use databend_common_version::BUILD_INFO;
    use databend_query::schedulers::QueryFragmentsActions;
    use databend_query::servers::flight::v1::packets::QueryEnv;
    use databend_query::sessions::QueryContext;
    use databend_query::sessions::TableContextCluster;
    use databend_query::sessions::TableContextQueryIdentity;
    use databend_query::sessions::TableContextSettings;

    let fixture = TestFixture::setup().await?;
    let session = fixture.new_session_with_type(SessionType::MySQL).await?;

    let ctx = session.create_query_context(&BUILD_INFO).await?;
    assert_eq!(
        ctx.get_function_context()?.now,
        chrono::DateTime::<chrono::Utc>::from(ctx.get_query_created_time())
    );
    assert_eq!(
        session.process_info().created_time,
        ctx.get_query_created_time()
    );
    let cluster = ctx.get_cluster();
    drop(ctx);

    // Use an explicit historical timestamp to catch worker-local clock sampling.
    let query_created_time = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let ctx = session.create_query_context_with_cluster(
        cluster.clone(),
        &BUILD_INFO,
        Some(query_created_time),
    )?;
    assert_eq!(ctx.get_query_created_time(), query_created_time);
    let expected_now: chrono::DateTime<chrono::Utc> = query_created_time.into();
    assert_eq!(ctx.get_function_context()?.now, expected_now);

    let env = QueryFragmentsActions::create(ctx.clone()).get_query_env()?;
    assert_eq!(env.query_created_time, query_created_time);
    let serialized = serde_json::to_value(&env)?;
    let received: QueryEnv = serde_json::from_value(serialized)?;
    let before_worker = SystemTime::now();
    let worker = received.create_query_ctx().await?;
    assert_eq!(worker.get_id(), ctx.get_id());
    assert_eq!(worker.get_query_created_time(), query_created_time);
    assert_eq!(worker.get_function_context()?.now, expected_now);
    let worker_info = worker.get_current_session().process_info();
    assert!(worker_info.created_time >= before_worker);
    assert_ne!(worker_info.created_time, query_created_time);
    let derived = QueryContext::create_from(&worker);
    assert_eq!(derived.get_query_created_time(), query_created_time);
    assert_eq!(derived.get_function_context()?.now, expected_now);
    assert_eq!(worker.get_function_context()?.now, expected_now);

    drop(ctx);
    let next_time = query_created_time + Duration::from_secs(60);
    let next = session.create_query_context_with_cluster(cluster, &BUILD_INFO, Some(next_time))?;
    assert_eq!(next.get_query_created_time(), next_time);
    assert_eq!(
        next.get_function_context()?.now,
        chrono::DateTime::<chrono::Utc>::from(next_time)
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_external_timeout_releases_table_lock_revision() -> anyhow::Result<()> {
    let ttl = Duration::from_secs(3);
    let cleanup_timeout = ttl * 2 + Duration::from_secs(1);
    // Catalog lists revisions while UserApiProvider watches them. Both must connect to the
    // same Meta; the default fixture gives each a separate embedded Meta instance.
    let meta = MetaStore::new_local_testing::<DatabendRuntime>().await;
    let mut config = ConfigBuilder::create().build();
    config.meta.endpoints = meta.inner().get_cached_endpoints().await?;
    config.meta.auto_sync_interval = 0;
    let fixture = TestFixture::setup_with_config(&config).await?;
    let settings = fixture.default_session().get_settings();
    settings.set_setting(
        "table_lock_expire_secs".to_string(),
        ttl.as_secs().to_string(),
    )?;
    settings.set_setting("acquire_lock_timeout".to_string(), "60".to_string())?;
    fixture.create_default_database().await?;
    fixture.create_default_table().await?;
    let catalog_name = fixture.default_catalog_name();
    let owner_ctx = fixture.new_query_ctx().await?;
    let catalog = owner_ctx.get_catalog(&catalog_name).await?;
    let table_id = fixture.latest_default_table().await?.get_id();
    let lock_key = LockKey::Table {
        tenant: fixture.default_tenant(),
        table_id,
    };
    let wait_for_revisions = |count| {
        let catalog = &catalog;
        let lock_key = lock_key.clone();
        async move {
            tokio::time::timeout(cleanup_timeout, async {
                loop {
                    let revisions = catalog
                        .list_lock_revisions(ListLockRevReq::new(lock_key.clone()))
                        .await?;
                    if revisions.len() == count {
                        return Ok::<_, anyhow::Error>(revisions);
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .with_context(|| format!("expected {count} lock revisions"))?
        }
    };
    let owner = owner_ctx
        .acquire_table_lock_by_id(&catalog_name, table_id, &LockTableOption::LockWithRetry)
        .await?
        .context("the first writer must acquire the lock")?;
    let owner_revision = wait_for_revisions(1).await?[0].0;
    let waiter_ctx = fixture.new_query_ctx().await?;
    let mut acquisition = Box::pin(waiter_ctx.clone().acquire_table_lock_by_id(
        &catalog_name,
        table_id,
        &LockTableOption::LockWithRetry,
    ));
    // Poll on the initialized test thread: Databend's test globals are thread-name scoped.
    let queued = tokio::select! {
        result = &mut acquisition => {
            match result {
                Ok(_) => anyhow::bail!("the second writer acquired an already held lock"),
                Err(error) => anyhow::bail!("waiting failed before cancellation: {error}"),
            }
        }
        result = wait_for_revisions(2) => result?,
    };
    let waiting_revision = queued
        .iter()
        .find(|(_, meta)| meta.acquired_on.is_none())
        .context("the second writer must have a queued revision")?
        .0;
    let key = lock_key.gen_v2_key(waiting_revision).to_string_key();
    let initial_seq = meta
        .get_kv(&key)
        .await?
        .context("queued lease must exist")?
        .seq;
    let renewal = async {
        loop {
            let lease = meta.get_kv(&key).await?.context("queued lease expired")?;
            if lease.seq > initial_seq {
                return Ok::<_, anyhow::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    // Observing Create alone can race its reply. A renewal proves the keeper has started.
    tokio::select! {
        result = &mut acquisition => {
            match result {
                Ok(_) => anyhow::bail!("the second writer acquired an already held lock"),
                Err(error) => anyhow::bail!("waiting failed before cancellation: {error}"),
            }
        }
        result = tokio::time::timeout(ttl * 2, renewal) => {
            result.context("the queued lease must renew before cancellation")??;
        }
    }
    // This owns and drops the future, well before the 60s internal acquire timeout.
    assert!(
        tokio::time::timeout(Duration::from_millis(50), acquisition)
            .await
            .is_err()
    );
    let cleanup = wait_for_revisions(1).await;
    if cleanup.is_err() {
        // If the regression returns, do not leave its detached keeper renewing forever after
        // the test globals are torn down. Delete only the abandoned waiter and let it stop.
        catalog
            .delete_lock_revision(DeleteLockRevReq::new(lock_key.clone(), waiting_revision))
            .await?;
        tokio::time::sleep(ttl).await;
    }
    let remaining = cleanup.context("cancelled acquisition kept renewing its revision")?;
    assert_eq!(remaining[0].0, owner_revision, "the owner must stay locked");
    assert!(remaining[0].1.acquired_on.is_some());
    drop(owner);
    wait_for_revisions(0).await?;
    let guard = waiter_ctx
        .acquire_table_lock_by_id(&catalog_name, table_id, &LockTableOption::LockNoRetry)
        .await?
        .context("a subsequent writer must acquire the table lock")?;
    drop(guard);
    wait_for_revisions(0).await?;
    Ok(())
}

/// A holder whose table lock lease cannot be renewed must stop: another writer may own the
/// table once the lease is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_lost_table_lock_lease_kills_holder_query() -> anyhow::Result<()> {
    let ttl = Duration::from_secs(3);
    let fixture = TestFixture::setup().await?;
    fixture.default_session().get_settings().set_setting(
        "table_lock_expire_secs".to_string(),
        ttl.as_secs().to_string(),
    )?;
    fixture.create_default_database().await?;
    fixture.create_default_table().await?;
    let catalog_name = fixture.default_catalog_name();
    let table_id = fixture.latest_default_table().await?.get_id();
    let ctx = fixture.new_query_ctx().await?;
    let catalog = ctx.get_catalog(&catalog_name).await?;
    let lock_key = LockKey::Table {
        tenant: fixture.default_tenant(),
        table_id,
    };

    let guard = ctx
        .clone()
        .acquire_table_lock_by_id(&catalog_name, table_id, &LockTableOption::LockNoRetry)
        .await?
        .context("the writer must acquire the lock")?;
    let revisions = catalog
        .list_lock_revisions(ListLockRevReq::new(lock_key.clone()))
        .await?;
    assert_eq!(revisions.len(), 1);
    // Drop the lease behind the keeper's back, as TTL expiry during a Meta outage does.
    catalog
        .delete_lock_revision(DeleteLockRevReq::new(lock_key, revisions[0].0))
        .await?;

    // The keeper renews within 2/3 of the TTL; its renewal fails as the lease is gone.
    let aborted = tokio::time::timeout(ttl * 2, async {
        while ctx.check_aborting().is_ok() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    drop(guard);
    aborted.context("the holder query must be killed after it loses its lease")?;
    Ok(())
}

/// A query keeps the id of the database of each table it read, which is the id
/// `get_database` returns; the privilege checks of the query reuse it.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_query_ctx_keeps_resolved_database_ids() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.execute_command("CREATE DATABASE db_ids").await?;
    fixture
        .execute_command("CREATE TABLE db_ids.t(a INT)")
        .await?;

    let ctx = fixture.new_query_ctx().await?;
    assert_eq!(ctx.get_resolved_database_id("default", "db_ids"), None);
    ctx.get_table("default", "db_ids", "t").await?;
    let db = ctx
        .get_catalog("default")
        .await?
        .get_database(&ctx.get_tenant(), "db_ids")
        .await?;
    assert_eq!(
        ctx.get_resolved_database_id("default", "db_ids"),
        Some(db.get_db_info().database_id.db_id)
    );
    // Tables of immutable databases have no database id to keep.
    ctx.get_table("default", "system", "one").await?;
    assert_eq!(ctx.get_resolved_database_id("default", "system"), None);
    // Another query reads its own.
    let other = fixture.new_query_ctx().await?;
    assert_eq!(other.get_resolved_database_id("default", "db_ids"), None);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_query_ctx_rejects_recreated_database() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.execute_command("CREATE DATABASE d").await?;
    fixture.execute_command("CREATE TABLE d.a(i INT)").await?;
    fixture.execute_command("CREATE TABLE d.b(i INT)").await?;

    let ctx = fixture.new_query_ctx().await?;
    let first = ctx.get_table("default", "d", "a").await?;
    let old_id = ctx.get_resolved_database_id("default", "d").unwrap();
    ctx.get_table("default", "d", "b").await?;

    fixture.execute_command("DROP DATABASE d").await?;
    fixture.execute_command("CREATE DATABASE d").await?;
    fixture.execute_command("CREATE TABLE d.c(i INT)").await?;

    // Repeat the lookup: the first failure must not cache the replacement table.
    for _ in 0..2 {
        let err = ctx
            .get_table("default", "d", "c")
            .await
            .err()
            .context("the original query accepted a table from the replacement database")?;
        assert_eq!(err.code(), ErrorCode::DATABASE_VERSION_MISMATCHED);
    }
    assert_eq!(ctx.get_resolved_database_id("default", "d"), Some(old_id));
    assert_eq!(
        ctx.get_table("default", "d", "a").await?.get_id(),
        first.get_id()
    );

    let fresh = fixture.new_query_ctx().await?;
    fresh.get_table("default", "d", "c").await?;
    assert_ne!(
        fresh.get_resolved_database_id("default", "d").unwrap(),
        old_id
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_check_materialized_cte_receivers_taken() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.check_materialized_cte_receivers_taken()?;

    // Two channels, one consumer so far.
    let _senders = ctx.get_materialized_cte_senders("cte", 2, Some(2));
    let _first = ctx.get_materialized_cte_receiver("cte");
    let err = ctx.check_materialized_cte_receivers_taken().unwrap_err();
    assert_eq!(err.code(), ErrorCode::INTERNAL);
    assert!(err.message().contains("cte (1)"), "{}", err.message());

    let _second = ctx.get_materialized_cte_receiver("cte");
    ctx.check_materialized_cte_receivers_taken()?;

    // A consumer built later, by a recursive CTE step, has not taken its channel yet.
    let _senders = ctx.get_materialized_cte_senders("deferred", 1, Some(2));
    ctx.defer_materialized_cte_consumers(["deferred".to_string()]);
    ctx.check_materialized_cte_receivers_taken()?;
    Ok(())
}
