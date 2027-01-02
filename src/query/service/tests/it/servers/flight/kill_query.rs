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

use databend_common_catalog::session_access::SessionAccess;
use databend_common_catalog::session_type::SessionType;
use databend_common_catalog::table_context::TableContextQueryIdentity;
use databend_common_catalog::table_context::TableContextQueryState;
use databend_common_exception::ErrorCode;
use databend_common_meta_app::principal::UserIdentity;
use databend_common_meta_app::principal::UserInfo;
use databend_common_sql::plans::KillPlan;
use databend_common_version::BUILD_INFO;
use databend_query::servers::flight::v1::actions::KILL_QUERY;
use databend_query::servers::flight::v1::actions::KillQueryRequest;
use databend_query::servers::flight::v1::actions::flight_actions;
use databend_query::sessions::SessionManager;
use databend_query::test_kits::TestFixture;
use databend_query::test_kits::set_meta_user;

#[test]
fn test_session_access() {
    let mut access = SessionAccess {
        tenant: "tenant1".to_string(),
        user: UserIdentity::new("u1", "%"),
        is_super: false,
        task_session_scope: None,
    };
    let other = UserIdentity::new("u2", "%");
    let other_host = UserIdentity::new("u1", "localhost");

    assert!(access.can_access("tenant1", Some(&access.user), None));
    assert!(!access.can_access("tenant1", Some(&access.user), Some("task-a")));
    assert!(!access.can_access("tenant1", Some(&other), None));
    assert!(!access.can_access("tenant1", Some(&other_host), None));
    assert!(!access.can_access("tenant2", Some(&access.user), None));
    assert!(!access.can_access("tenant1", None, None));

    access.task_session_scope = Some("task-a".to_string());
    assert!(access.can_access("tenant1", Some(&access.user), Some("task-a")));
    assert!(!access.can_access("tenant1", Some(&access.user), Some("task-b")));
    assert!(!access.can_access("tenant1", Some(&access.user), None));
    assert!(!access.can_access("tenant1", Some(&other), Some("task-a")));

    access.is_super = true;
    assert!(access.can_access("tenant1", Some(&other), None));
    assert!(access.can_access("tenant1", Some(&access.user), Some("task-b")));
    assert!(access.can_access("tenant1", None, None));
    assert!(!access.can_access("tenant2", Some(&access.user), Some("task-a")));
    assert!(!access.can_access("tenant2", None, None));
    access.tenant.clear();
    assert!(!access.can_access("tenant1", Some(&access.user), Some("task-a")));
    assert!(!access.can_access("", Some(&access.user), Some("task-a")));
}

#[test]
fn test_kill_query_request_requires_access() {
    assert!(
        serde_json::from_slice::<KillQueryRequest>(
            b"{\"plan\":{\"id\":\"x\",\"kill_connection\":false}}"
        )
        .is_err()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_kill_query_id_ignores_fragment_sessions() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let coordinator = fixture.new_session_with_type(SessionType::MySQL).await?;
    let coordinator_ctx = coordinator.create_query_context(&BUILD_INFO).await?;
    let fragment = fixture
        .new_session_with_type(SessionType::FlightRPC)
        .await?;
    let fragment_ctx = fragment.create_query_context(&BUILD_INFO).await?;
    let id = coordinator_ctx.get_id();
    fragment_ctx.update_init_query_id(id.clone());
    let manager = SessionManager::instance();
    assert_eq!(
        manager
            .get_sessions_by_query_id("test", &id)
            .next()
            .unwrap()
            .get_id(),
        coordinator.get_id()
    );
    drop(coordinator_ctx);
    drop(coordinator);
    assert!(
        manager
            .get_sessions_by_query_id("test", &id)
            .next()
            .is_none()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_kill_authorizes_target() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let actions = flight_actions();

    for (kill_connection, by_query_id, prefixed) in [
        (false, false, false),
        (true, false, false),
        (false, true, false),
        (false, true, true),
        (true, true, false),
        (true, true, true),
    ] {
        for (user, tenant, is_super, caller_scope, target_scope, expected) in [
            (
                "u2",
                "test",
                false,
                None,
                None,
                Err(ErrorCode::PERMISSION_DENIED),
            ),
            ("u1", "other_tenant", false, None, None, Ok(false)),
            ("u1", "test", false, None, None, Ok(true)),
            (
                "u1",
                "test",
                false,
                Some("task-a"),
                None,
                Err(ErrorCode::PERMISSION_DENIED),
            ),
            (
                "u1",
                "test",
                false,
                Some("task-a"),
                Some("task-b"),
                Err(ErrorCode::PERMISSION_DENIED),
            ),
            (
                "u1",
                "test",
                false,
                Some("task-a"),
                Some("task-a"),
                Ok(true),
            ),
            ("u1", "test", true, Some("task-a"), Some("task-b"), Ok(true)),
            ("u2", "test", true, None, None, Ok(true)),
            ("u2", "other_tenant", true, None, None, Ok(false)),
            ("u1", "", true, None, None, Ok(false)),
        ] {
            let target = fixture.new_session_with_type(SessionType::MySQL).await?;
            set_meta_user(&target, UserInfo::new_no_auth("u1", "%")).await?;
            target.set_task_session_scope(target_scope.map(str::to_string));
            let target_ctx = target.create_query_context(&BUILD_INFO).await?;
            if prefixed {
                target_ctx.update_init_query_id(format!("p-{}", uuid::Uuid::new_v4()));
            }
            let request = KillQueryRequest {
                plan: KillPlan {
                    id: if by_query_id {
                        target_ctx.get_id()
                    } else {
                        target.get_id()
                    },
                    kill_connection,
                },
                access: SessionAccess {
                    tenant: tenant.to_string(),
                    user: UserIdentity::new(user, "%"),
                    is_super,
                    task_session_scope: caller_scope.map(str::to_string),
                },
            };
            let response = actions
                .do_action(KILL_QUERY, &serde_json::to_vec(&request)?)
                .await;
            let expected = if expected == Ok(true) && kill_connection && by_query_id {
                Err(ErrorCode::BAD_ARGUMENTS)
            } else {
                expected
            };
            match expected {
                Ok(found) => assert_eq!(serde_json::from_slice::<bool>(&response?)?, found),
                Err(code) => assert_eq!(response.unwrap_err().code(), code),
            }
            let canceled = expected == Ok(true);
            assert_eq!(
                target_ctx.get_abort_checker().try_check_aborting().is_err(),
                canceled
            );
            assert_eq!(target.is_aborting(), canceled && kill_connection);
        }
    }
    Ok(())
}
