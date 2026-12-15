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
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use databend_common_catalog::session_type::SessionType;
use databend_common_catalog::table_context::TableContextQueryIdentity;
use databend_common_catalog::table_context::TableContextQueryState;
use databend_common_exception::ErrorCode;
use databend_common_meta_app::principal::UserInfo;
use databend_common_meta_app::tenant::Tenant;
use databend_common_version::BUILD_INFO;
use databend_query::sessions::QueriesQueueManager;
use databend_query::sessions::QueryEntry;
use databend_query::sessions::Session;
use databend_query::sessions::SessionContext;
use databend_query::sessions::SessionManager;
use databend_query::test_kits::ConfigBuilder;
use databend_query::test_kits::TestFixture;
use databend_query::test_kits::execute_command;
use databend_query::test_kits::set_meta_user;

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_kill_queued_query_authorization() -> anyhow::Result<()> {
    let mut config = ConfigBuilder::create().config();
    config.query.common.max_running_queries = 1;
    config.query.common.global_statement_queue = false;
    let fixture = TestFixture::setup_with_config(&config).await?;
    let queue = QueriesQueueManager::instance();
    let holder_ctx = fixture.new_query_ctx().await?;
    let _holder = queue
        .acquire(QueryEntry::create_entry(&holder_ctx, true)?)
        .await?;

    for (kind, id_type, registered) in [
        ("QUERY", "session", true),
        ("CONNECTION", "session", true),
        ("QUERY", "mysql", true),
        ("CONNECTION", "mysql", true),
        ("QUERY", "query", true),
        ("QUERY", "query_prefixed", true),
        ("QUERY", "query", false),
        ("QUERY", "query_prefixed", false),
    ] {
        let target = fixture.new_session_with_type(SessionType::MySQL).await?;
        set_meta_user(&target, UserInfo::new_no_auth("u1", "%")).await?;
        let io_closed = Arc::new(AtomicBool::new(false));
        let on_shutdown = io_closed.clone();
        target.attach(None, move || on_shutdown.store(true, Ordering::SeqCst));
        let target_ctx = target.create_query_context(&BUILD_INFO).await?;
        if id_type == "query_prefixed" {
            target_ctx.update_init_query_id(format!("p-{}", uuid::Uuid::new_v4()));
        }
        let mut acquire = Box::pin(queue.acquire(QueryEntry::create_entry(&target_ctx, true)?));
        // Model KILL both before queue registration and during a queued wait.
        if registered {
            assert!(futures::poll!(acquire.as_mut()).is_pending());
        }
        assert_eq!(queue.length(), usize::from(registered));

        let id = match id_type {
            // Leading zeros must still resolve as a local MySQL id.
            "mysql" => format!("000{}", target.get_mysql_conn_id().unwrap()),
            "query" | "query_prefixed" => target_ctx.get_id(),
            _ => target.get_id(),
        };
        let sql = format!("KILL {} '{}'", kind, id);
        let requester = fixture.new_session_with_type(SessionType::MySQL).await?;
        set_meta_user(&requester, UserInfo::new_no_auth("u2", "%")).await?;
        let ctx = requester.create_query_context(&BUILD_INFO).await?;
        let error = execute_command(ctx, &sql).await.unwrap_err();
        assert_eq!(error.code(), ErrorCode::PERMISSION_DENIED);
        assert!(error.message().contains("not owner of target"));
        assert_eq!(
            queue.length(),
            usize::from(registered),
            "unauthorized KILL removed queued query"
        );
        assert!(!target.is_aborting());
        assert!(!io_closed.load(Ordering::SeqCst));
        assert!(
            target_ctx
                .clone()
                .get_abort_checker()
                .try_check_aborting()
                .is_ok()
        );

        set_meta_user(&requester, UserInfo::new_no_auth("u1", "%")).await?;
        let ctx = requester.create_query_context(&BUILD_INFO).await?;
        execute_command(ctx, &sql).await?;
        assert_eq!(queue.length(), 0);
        assert_eq!(target.is_aborting(), kind == "CONNECTION");
        assert_eq!(io_closed.load(Ordering::SeqCst), kind == "CONNECTION");
        if kind == "CONNECTION" {
            let error = target_ctx
                .clone()
                .get_abort_checker()
                .try_check_aborting()
                .unwrap_err();
            assert_eq!(error.code(), ErrorCode::ABORTED_SESSION);
        }
        let error = acquire.await.unwrap_err();
        let (code, message) = if kind == "CONNECTION" {
            (ErrorCode::ABORTED_SESSION, "Session canceled by KILL")
        } else {
            (ErrorCode::QUERY_KILLED, "Query canceled by KILL")
        };
        assert_eq!(error.code(), code);
        assert!(error.message().contains(message), "{error}");
        assert_eq!(queue.length(), 0);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_kill_queued_duplicate_query_ids_are_isolated() -> anyhow::Result<()> {
    let mut config = ConfigBuilder::create().config();
    config.query.common.max_running_queries = 1;
    config.query.common.global_statement_queue = false;
    config.query.common.internal_enable_sandbox_tenant = true;
    let fixture = TestFixture::setup_with_config(&config).await?;
    let queue = QueriesQueueManager::instance();
    let requester = fixture.new_session_with_type(SessionType::MySQL).await?;
    for (foreign_tenant, kind, by_query_id, other_host) in [
        (true, "QUERY", true, false),
        (true, "QUERY", false, false),
        (true, "CONNECTION", false, false),
        (false, "QUERY", false, false),
        (false, "CONNECTION", false, false),
        (false, "QUERY", true, false),
        (false, "QUERY", true, true),
    ] {
        set_meta_user(&requester, UserInfo::new_no_auth("u1", "%")).await?;
        let holder_ctx = fixture.new_query_ctx().await?;
        let holder = queue
            .acquire(QueryEntry::create_entry(&holder_ctx, true)?)
            .await?;
        // Streaming loads accept client query IDs without HttpQueryManager deduplication.
        let id = uuid::Uuid::new_v4().to_string();
        let own = fixture
            .new_session_with_type(SessionType::HTTPStreamingLoad)
            .await?;
        own.set_authed_user(UserInfo::new_no_auth("u1", "%"), None)
            .await?;
        let own_ctx = own.create_query_context(&BUILD_INFO).await?;
        own_ctx.update_init_query_id(id.clone());
        let mut own_acquire = Box::pin(queue.acquire(QueryEntry::create_entry(&own_ctx, true)?));
        assert!(futures::poll!(own_acquire.as_mut()).is_pending());

        let other = fixture
            .new_session_with_type(SessionType::HTTPStreamingLoad)
            .await?;
        if foreign_tenant {
            other
                .get_settings()
                .set_setting("sandbox_tenant".to_string(), "other_tenant".to_string())?;
        }
        let other_user = if other_host {
            UserInfo::new_no_auth("u1", "other-host")
        } else {
            UserInfo::new_no_auth("u2", "%")
        };
        other.set_authed_user(other_user.clone(), None).await?;
        let other_ctx = other.create_query_context(&BUILD_INFO).await?;
        other_ctx.update_init_query_id(id.clone());
        let mut other_acquire =
            Box::pin(queue.acquire(QueryEntry::create_entry(&other_ctx, true)?));
        assert!(futures::poll!(other_acquire.as_mut()).is_pending());
        assert_eq!(
            queue.length(),
            2,
            "duplicate query IDs must not replace entries"
        );

        let target = if by_query_id {
            id.clone()
        } else {
            own.get_id()
        };
        let ctx = requester.create_query_context(&BUILD_INFO).await?;
        execute_command(ctx, &format!("KILL {} '{}'", kind, target)).await?;
        assert_eq!(queue.length(), 1);
        assert_eq!(own.is_aborting(), kind == "CONNECTION");
        if by_query_id {
            assert!(
                own_ctx
                    .clone()
                    .get_abort_checker()
                    .try_check_aborting()
                    .is_err()
            );
        }
        let error = own_acquire.await.unwrap_err();
        let (code, message) = if kind == "CONNECTION" {
            (ErrorCode::ABORTED_SESSION, "Session canceled by KILL")
        } else {
            (ErrorCode::QUERY_KILLED, "Query canceled by KILL")
        };
        assert_eq!(error.code(), code);
        assert!(error.message().contains(message), "{error}");
        assert!(futures::poll!(other_acquire.as_mut()).is_pending());
        assert!(!other.is_aborting());
        assert!(
            other_ctx
                .clone()
                .get_abort_checker()
                .try_check_aborting()
                .is_ok()
        );

        if !foreign_tenant && by_query_id {
            // Keep both contexts alive: whichever HashMap match comes first,
            // the second caller must still find its own full username/hostname.
            set_meta_user(&requester, other_user).await?;
            let ctx = requester.create_query_context(&BUILD_INFO).await?;
            let error = execute_command(ctx, &format!("KILL CONNECTION '{}'", id))
                .await
                .unwrap_err();
            assert_eq!(error.code(), ErrorCode::BAD_ARGUMENTS);
            assert_eq!(queue.length(), 1);
            assert!(futures::poll!(other_acquire.as_mut()).is_pending());
            let ctx = requester.create_query_context(&BUILD_INFO).await?;
            execute_command(ctx, &format!("KILL QUERY '{}'", id)).await?;
            assert_eq!(queue.length(), 0);
            assert_eq!(
                other_acquire.await.unwrap_err().code(),
                ErrorCode::QUERY_KILLED
            );
            assert!(other_ctx.get_abort_checker().try_check_aborting().is_err());
            continue;
        }

        drop(holder);
        let _survivor = other_acquire.await?;
        assert_eq!(queue.length(), 0);
        assert!(other_ctx.get_abort_checker().try_check_aborting().is_ok());
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_kill_with_super_from_role() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.execute_command("CREATE ROLE kill_admin").await?;
    fixture
        .execute_command("GRANT SUPER ON *.* TO ROLE kill_admin")
        .await?;

    for (kind, id_type) in [
        ("QUERY", "session"),
        ("CONNECTION", "session"),
        ("QUERY", "query"),
        ("QUERY", "mysql"),
    ] {
        let target = fixture.new_session_with_type(SessionType::MySQL).await?;
        set_meta_user(&target, UserInfo::new_no_auth("u1", "%")).await?;
        let target_ctx = target.create_query_context(&BUILD_INFO).await?;

        let requester = fixture.new_session_with_type(SessionType::MySQL).await?;
        let mut user = UserInfo::new_no_auth("u2", "%");
        user.grants.grant_role("kill_admin".to_string());
        set_meta_user(&requester, user).await?;
        let ctx = requester.create_query_context(&BUILD_INFO).await?;
        let id = match id_type {
            "query" => target_ctx.get_id(),
            "mysql" => target.get_mysql_conn_id().unwrap().to_string(),
            _ => target.get_id(),
        };
        execute_command(ctx, &format!("KILL {} '{}'", kind, id)).await?;
        assert_eq!(target.is_aborting(), kind == "CONNECTION");
        let error = target_ctx
            .get_abort_checker()
            .try_check_aborting()
            .unwrap_err();
        if kind == "QUERY" {
            assert_eq!(error.code(), ErrorCode::QUERY_KILLED);
            assert_eq!(error.message(), "Query canceled by KILL");
        } else {
            assert_eq!(error.code(), ErrorCode::ABORTED_SESSION);
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_kill_super_respects_tenant_before_queue_removal() -> anyhow::Result<()> {
    let mut config = ConfigBuilder::create().config();
    config.query.common.max_running_queries = 1;
    config.query.common.global_statement_queue = false;
    let fixture = TestFixture::setup_with_config(&config).await?;
    fixture.execute_command("CREATE ROLE kill_admin").await?;
    fixture
        .execute_command("GRANT SUPER ON *.* TO ROLE kill_admin")
        .await?;
    let manager = SessionManager::instance();
    let queue = QueriesQueueManager::instance();
    for role_super in [false, true] {
        for queued in [false, true] {
            for (kind, by_query_id) in [("QUERY", false), ("CONNECTION", false), ("QUERY", true)] {
                let holder_ctx = fixture.new_query_ctx().await?;
                let _holder = if queued {
                    Some(
                        queue
                            .acquire(QueryEntry::create_entry(&holder_ctx, true)?)
                            .await?,
                    )
                } else {
                    None
                };
                let mut target = manager.create_session(SessionType::Local).await?;
                target.set_current_tenant(Tenant::new_literal("other_tenant"))?;
                let target = manager.register_session(target)?;
                target
                    .set_authed_user(UserInfo::new_no_auth("u1", "%"), None)
                    .await?;
                let target_ctx = target.create_query_context(&BUILD_INFO).await?;
                let mut acquire =
                    Box::pin(queue.acquire(QueryEntry::create_entry(&target_ctx, true)?));
                if queued {
                    assert!(futures::poll!(acquire.as_mut()).is_pending());
                }
                let requester = fixture.new_session_with_type(SessionType::MySQL).await?;
                if role_super {
                    let mut user = UserInfo::new_no_auth("u2", "%");
                    user.grants.grant_role("kill_admin".to_string());
                    set_meta_user(&requester, user).await?;
                }
                let ctx = requester.create_query_context(&BUILD_INFO).await?;
                let id = if by_query_id {
                    target_ctx.get_id()
                } else {
                    target.get_id()
                };
                let error = execute_command(ctx, &format!("KILL {} '{}'", kind, id))
                    .await
                    .unwrap_err();
                assert_eq!(error.code(), ErrorCode::UNKNOWN_SESSION);
                assert_eq!(queue.length(), usize::from(queued));
                assert!(!target.is_aborting());
                assert!(target_ctx.get_abort_checker().try_check_aborting().is_ok());
                drop(acquire);
                assert_eq!(queue.length(), 0);
            }
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_kill_client_query_id_formats() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    for id in [
        uuid::Uuid::new_v4().simple().to_string(),
        uuid::Uuid::new_v4().to_string(),
        format!("{}.2", uuid::Uuid::new_v4()),
        format!("p-{}", uuid::Uuid::new_v4()),
        "p-".to_string(),
    ] {
        let target = fixture.new_session_with_type(SessionType::MySQL).await?;
        set_meta_user(&target, UserInfo::new_no_auth("u1", "%")).await?;
        let target_ctx = target.create_query_context(&BUILD_INFO).await?;
        target_ctx.update_init_query_id(id.clone());
        let requester = fixture.new_session_with_type(SessionType::MySQL).await?;
        set_meta_user(&requester, UserInfo::new_no_auth("u1", "%")).await?;
        let ctx = requester.create_query_context(&BUILD_INFO).await?;
        execute_command(ctx, &format!("KILL QUERY '{}'", id)).await?;
        let err = target_ctx
            .get_abort_checker()
            .try_check_aborting()
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::QUERY_KILLED);
        assert!(err.message().contains("canceled"));
        assert!(!target.is_aborting());
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_kill_legacy_session_fallback() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let manager = SessionManager::instance();
    // Model a session created by an old node, with an unprefixed UUID.
    let legacy_id = uuid::Uuid::new_v4().to_string();
    let legacy = manager.register_session(Session::try_create(
        legacy_id.clone(),
        SessionType::MySQL,
        Box::new(SessionContext::try_create(
            fixture.default_session().get_settings(),
            SessionType::MySQL,
            None,
        )?),
        Some(manager.alloc_mysql_conn_id()),
    )?)?;
    set_meta_user(&legacy, UserInfo::new_no_auth("u1", "%")).await?;
    // Collision priority is covered separately. Here no query id matches, so
    // either KILL form must still accept an old, unprefixed session id.
    for kind in ["QUERY", "CONNECTION"] {
        let target_ctx = legacy.create_query_context(&BUILD_INFO).await?;
        let ctx = fixture.new_query_ctx().await?;
        execute_command(ctx, &format!("KILL {} '{}'", kind, legacy_id)).await?;
        assert!(target_ctx.get_abort_checker().try_check_aborting().is_err());
        assert_eq!(legacy.is_aborting(), kind == "CONNECTION");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_kill_connection_rejects_query_id_and_numeric_id_is_connection() -> anyhow::Result<()>
{
    let fixture = TestFixture::setup().await?;
    let target = fixture.new_session_with_type(SessionType::MySQL).await?;
    let target_ctx = target.create_query_context(&BUILD_INFO).await?;
    for query_id in [
        target_ctx.get_id(),
        format!("p-{}", uuid::Uuid::new_v4()),
        "p-".to_string(),
    ] {
        target_ctx.update_init_query_id(query_id.clone());
        let ctx = fixture.new_query_ctx().await?;
        let err = execute_command(ctx, &format!("KILL CONNECTION '{}'", query_id))
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::BAD_ARGUMENTS);
        assert!(
            target_ctx
                .clone()
                .get_abort_checker()
                .try_check_aborting()
                .is_ok()
        );
        assert!(!target.is_aborting());
    }

    target_ctx.update_init_query_id(u32::MAX.to_string());
    let ctx = fixture.new_query_ctx().await?;
    let err = execute_command(ctx, &format!("KILL QUERY '{}'", u32::MAX))
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::UNKNOWN_SESSION);
    assert!(target_ctx.get_abort_checker().try_check_aborting().is_ok());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_kill_prefix_lookup_priority_and_no_permission_fallback() -> anyhow::Result<()> {
    let mut config = ConfigBuilder::create().config();
    config.query.common.internal_enable_sandbox_tenant = true;
    let fixture = TestFixture::setup_with_config(&config).await?;
    let manager = SessionManager::instance();
    for prefixed in [false, true] {
        let id = if prefixed {
            format!("p-{}", uuid::Uuid::new_v4())
        } else {
            uuid::Uuid::new_v4().to_string()
        };
        let sid_target = manager.register_session(Session::try_create(
            id.clone(),
            SessionType::MySQL,
            Box::new(SessionContext::try_create(
                fixture.default_session().get_settings(),
                SessionType::MySQL,
                None,
            )?),
            Some(manager.alloc_mysql_conn_id()),
        )?)?;
        let query_target = fixture.new_session_with_type(SessionType::MySQL).await?;
        // Only the lower-priority match belongs to the requester initially.
        set_meta_user(
            &sid_target,
            UserInfo::new_no_auth(if prefixed { "u2" } else { "u1" }, "%"),
        )
        .await?;
        set_meta_user(
            &query_target,
            UserInfo::new_no_auth(if prefixed { "u1" } else { "u2" }, "%"),
        )
        .await?;
        let sid_ctx = sid_target.create_query_context(&BUILD_INFO).await?;
        let query_ctx = query_target.create_query_context(&BUILD_INFO).await?;
        query_ctx.update_init_query_id(id.clone());
        let requester = fixture.new_session_with_type(SessionType::MySQL).await?;
        set_meta_user(&requester, UserInfo::new_no_auth("u1", "%")).await?;
        let ctx = requester.create_query_context(&BUILD_INFO).await?;
        let err = execute_command(ctx, &format!("KILL QUERY '{}'", id))
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::PERMISSION_DENIED);
        assert!(
            sid_ctx
                .clone()
                .get_abort_checker()
                .try_check_aborting()
                .is_ok()
        );
        assert!(
            query_ctx
                .clone()
                .get_abort_checker()
                .try_check_aborting()
                .is_ok()
        );

        set_meta_user(&sid_target, UserInfo::new_no_auth("u1", "%")).await?;
        set_meta_user(&query_target, UserInfo::new_no_auth("u1", "%")).await?;
        let ctx = requester.create_query_context(&BUILD_INFO).await?;
        execute_command(ctx, &format!("KILL QUERY '{}'", id)).await?;
        assert_eq!(
            sid_ctx
                .clone()
                .get_abort_checker()
                .try_check_aborting()
                .is_err(),
            prefixed
        );
        assert_eq!(
            query_ctx
                .clone()
                .get_abort_checker()
                .try_check_aborting()
                .is_err(),
            !prefixed
        );
        assert!(!sid_target.is_aborting());
        assert!(!query_target.is_aborting());

        // A preferred match in another tenant is absence, not a denial: it must
        // not hide the alternate identifier in the requester's own tenant.
        let preferred = if prefixed { &sid_target } else { &query_target };
        preferred
            .get_settings()
            .set_setting("sandbox_tenant".to_string(), "other_tenant".to_string())?;
        // The session reloads its user from its new tenant before each query.
        set_meta_user(preferred, UserInfo::new_no_auth("u1", "%")).await?;
        let next_sid_ctx = sid_target.create_query_context(&BUILD_INFO).await?;
        let next_query_ctx = query_target.create_query_context(&BUILD_INFO).await?;
        next_query_ctx.update_init_query_id(id.clone());
        let ctx = requester.create_query_context(&BUILD_INFO).await?;
        execute_command(ctx, &format!("KILL QUERY '{}'", id)).await?;
        assert_eq!(
            next_sid_ctx
                .get_abort_checker()
                .try_check_aborting()
                .is_err(),
            !prefixed
        );
        assert_eq!(
            next_query_ctx
                .get_abort_checker()
                .try_check_aborting()
                .is_err(),
            prefixed
        );
        preferred
            .get_settings()
            .set_setting("sandbox_tenant".to_string(), String::new())?;
        // The `u1` of the other tenant is another account: log in again as this tenant's.
        set_meta_user(preferred, UserInfo::new_no_auth("u1", "%")).await?;

        // CONNECTION always chooses the actual sid, even if an unprefixed query
        // with the same string exists. It never disconnects the query's session.
        let next_query = query_target.create_query_context(&BUILD_INFO).await?;
        next_query.update_init_query_id(id.clone());
        let ctx = requester.create_query_context(&BUILD_INFO).await?;
        execute_command(ctx, &format!("KILL CONNECTION '{}'", id)).await?;
        assert!(sid_target.is_aborting());
        assert!(!query_target.is_aborting());
        assert!(next_query.get_abort_checker().try_check_aborting().is_ok());
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_kill_cross_tenant_ids_are_hidden() -> anyhow::Result<()> {
    let mut config = ConfigBuilder::create().config();
    config.query.common.internal_enable_sandbox_tenant = true;
    let fixture = TestFixture::setup_with_config(&config).await?;
    let manager = SessionManager::instance();
    for prefixed in [false, true] {
        let foreign = fixture.new_session_with_type(SessionType::MySQL).await?;
        foreign
            .get_settings()
            .set_setting("sandbox_tenant".to_string(), "other_tenant".to_string())?;
        let foreign_ctx = foreign.create_query_context(&BUILD_INFO).await?;
        let id = if prefixed {
            format!("p-{}", uuid::Uuid::new_v4())
        } else {
            uuid::Uuid::new_v4().to_string()
        };
        foreign_ctx.update_init_query_id(id.clone());
        let requester = fixture.new_session_with_type(SessionType::MySQL).await?;
        set_meta_user(&requester, UserInfo::new_no_auth("u1", "%")).await?;
        for kind in ["QUERY", "CONNECTION"] {
            for target in [
                foreign.get_id(),
                id.clone(),
                foreign.get_mysql_conn_id().unwrap().to_string(),
            ] {
                let ctx = requester.create_query_context(&BUILD_INFO).await?;
                let err = execute_command(ctx, &format!("KILL {} '{}'", kind, target))
                    .await
                    .unwrap_err();
                assert_eq!(err.code(), ErrorCode::UNKNOWN_SESSION);
            }
        }
        assert!(!foreign.is_aborting());
        assert!(
            foreign_ctx
                .clone()
                .get_abort_checker()
                .try_check_aborting()
                .is_ok()
        );

        // A client-chosen query id may exist in both tenants. Cancel only the
        // in-tenant query; another tenant must neither shadow nor receive it.
        let own = fixture.new_session_with_type(SessionType::MySQL).await?;
        set_meta_user(&own, UserInfo::new_no_auth("u1", "%")).await?;
        let own_ctx = own.create_query_context(&BUILD_INFO).await?;
        own_ctx.update_init_query_id(id.clone());
        let ctx = requester.create_query_context(&BUILD_INFO).await?;
        execute_command(ctx, &format!("KILL QUERY '{}'", id)).await?;
        assert!(
            own_ctx
                .clone()
                .get_abort_checker()
                .try_check_aborting()
                .is_err()
        );
        assert!(foreign_ctx.get_abort_checker().try_check_aborting().is_ok());
        drop(own_ctx);
        drop(own);
        assert!(
            manager
                .get_sessions_by_query_id("test", &id)
                .next()
                .is_none()
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_conditional_kill_does_not_cancel_next_query() -> anyhow::Result<()> {
    let mut config = ConfigBuilder::create().config();
    config.query.common.max_running_queries = 1;
    config.query.common.global_statement_queue = false;
    let fixture = TestFixture::setup_with_config(&config).await?;
    let session = fixture.new_session_with_type(SessionType::MySQL).await?;
    let old = session.create_query_context(&BUILD_INFO).await?;
    let old_id = old.get_id();
    let next = session.create_query_context(&BUILD_INFO).await?;
    assert!(!session.force_kill_query_if_id(&old_id, ErrorCode::aborting()));
    assert!(
        next.clone()
            .get_abort_checker()
            .try_check_aborting()
            .is_ok()
    );
    assert!(session.force_kill_query_if_id(&next.get_id(), ErrorCode::aborting()));
    assert!(next.get_abort_checker().try_check_aborting().is_err());

    // Exercise both orderings of replacing the context slot versus conditional kill.
    for _ in 0..32 {
        let old = session.create_query_context(&BUILD_INFO).await?;
        let old_id = old.get_id();
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let kill_session = session.clone();
        let kill_barrier = barrier.clone();
        let kill = std::thread::Builder::new()
            .name(std::thread::current().name().unwrap().to_string())
            .spawn(move || {
                kill_barrier.wait();
                kill_session.force_kill_query_if_id(&old_id, ErrorCode::aborting())
            })?;
        barrier.wait();
        let next = session.create_query_context(&BUILD_INFO).await?;
        kill.join().unwrap();
        assert!(next.get_abort_checker().try_check_aborting().is_ok());
    }

    // Delayed cleanup of the old acquire must not remove the next statement,
    // even if the client reuses its query ID on the very same session.
    let queue = QueriesQueueManager::instance();
    let holder_ctx = fixture.new_query_ctx().await?;
    let _holder = queue
        .acquire(QueryEntry::create_entry(&holder_ctx, true)?)
        .await?;
    let reused_id = uuid::Uuid::new_v4().to_string();
    let old = session.create_query_context(&BUILD_INFO).await?;
    old.update_init_query_id(reused_id.clone());
    let mut old_acquire = Box::pin(queue.acquire(QueryEntry::create_entry(&old, true)?));
    assert!(futures::poll!(old_acquire.as_mut()).is_pending());
    let next = session.create_query_context(&BUILD_INFO).await?;
    next.update_init_query_id(reused_id.clone());
    let mut next_acquire = Box::pin(queue.acquire(QueryEntry::create_entry(&next, true)?));
    assert!(futures::poll!(next_acquire.as_mut()).is_pending());
    assert_eq!(queue.length(), 2);
    drop(old_acquire);
    assert_eq!(queue.length(), 1);
    assert!(futures::poll!(next_acquire.as_mut()).is_pending());
    assert!(session.force_kill_query_if_id(&reused_id, ErrorCode::aborting()));
    assert_eq!(queue.length(), 0);
    assert_eq!(
        next_acquire.await.unwrap_err().code(),
        ErrorCode::ABORTED_QUERY
    );
    assert!(next.get_abort_checker().try_check_aborting().is_err());
    assert!(old.get_abort_checker().try_check_aborting().is_ok());
    Ok(())
}
