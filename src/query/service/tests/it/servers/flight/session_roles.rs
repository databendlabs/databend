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

use chrono::Duration;
use databend_common_catalog::session_type::SessionType;
use databend_common_exception::ErrorCode;
use databend_common_meta_app::principal::AuthInfo;
use databend_common_meta_app::principal::RoleInfo;
use databend_common_meta_app::principal::UserInfo;
use databend_common_meta_app::schema::CreateOption;
use databend_common_users::RoleCacheManager;
use databend_common_users::UserApiProvider;
use databend_common_version::BUILD_INFO;
use databend_query::schedulers::QueryFragmentsActions;
use databend_query::servers::flight::v1::packets::QueryEnv;
use databend_query::servers::flight::v1::packets::SessionRoles;
use databend_query::sessions::AuthRole;
use databend_query::sessions::QueryContext;
use databend_query::sessions::Session;
use databend_query::sessions::SessionPrivilegeManager;
use databend_query::test_kits::TestFixture;

async fn effective_roles(session: &Arc<Session>) -> anyhow::Result<Vec<String>> {
    let mut names = session
        .get_all_effective_roles()
        .await?
        .into_iter()
        .map(|role| role.name)
        .collect::<Vec<_>>();
    names.sort();
    Ok(names)
}

/// The context a node creates from the `QueryEnv` of the coordinator, after the wire.
async fn remote_context(ctx: &Arc<QueryContext>) -> anyhow::Result<Arc<QueryContext>> {
    let env = QueryFragmentsActions::create(ctx.clone()).get_query_env()?;
    let received: QueryEnv = serde_json::from_value(serde_json::to_value(&env)?)?;
    assert_eq!(received.session_roles, env.session_roles, "over the wire");
    Ok(received.create_query_ctx().await?)
}

/// A node authorizes the fragments of a statement with the effective roles of the
/// coordinator session: the user's default role and the roles that `SET ROLE` and
/// `SET SECONDARY ROLES` left out must not take effect there.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_session_roles_reach_every_node() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    for sql in ["CREATE ROLE wide", "CREATE ROLE narrow"] {
        fixture.execute_command(sql).await?;
    }
    let mut user = UserInfo::new("role_user", "%", AuthInfo::None);
    user.grants.grant_role("wide".to_string());
    user.grants.grant_role("narrow".to_string());
    user.option.set_default_role(Some("wide".to_string()));

    let session = fixture.default_session();
    session.set_authed_user(user, None).await?;
    for secondary_roles in [Some(vec![]), Some(vec!["wide".to_string()]), None] {
        session.set_current_role_checked("narrow").await?;
        session
            .set_secondary_roles_checked(secondary_roles.clone())
            .await?;
        let ctx = session.create_query_context(&BUILD_INFO).await?;
        let remote = remote_context(&ctx).await?;
        let remote_session = remote.get_current_session();

        assert_eq!(
            remote_session.get_current_role().map(|role| role.name),
            Some("narrow".to_string())
        );
        assert_eq!(remote_session.get_secondary_roles(), secondary_roles);
        assert_eq!(
            effective_roles(&remote_session).await?,
            effective_roles(&session).await?,
            "secondary roles {secondary_roles:?}"
        );
    }
    Ok(())
}

/// Both name-only and instance-bound `AuthRole` values propagate through `QueryEnv`,
/// and a bound role whose `expected_created_on` no longer matches is rejected.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_auth_role_reaches_every_node() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    for sql in ["CREATE ROLE wide", "CREATE ROLE narrow"] {
        fixture.execute_command(sql).await?;
    }
    let mut user = UserInfo::new("auth_role_user", "%", AuthInfo::None);
    user.grants.grant_role("wide".to_string());
    user.grants.grant_role("narrow".to_string());

    // Name-only auth role (external authenticator).
    let session = fixture.default_session();
    session
        .set_authed_user(user.clone(), Some("narrow".to_string()))
        .await?;
    let ctx = session.create_query_context(&BUILD_INFO).await?;
    let remote = remote_context(&ctx).await?;
    let remote_session = remote.get_current_session();

    let expected = effective_roles(&session).await?;
    assert!(!expected.contains(&"wide".to_string()));
    assert_eq!(effective_roles(&remote_session).await?, expected);

    // Instance-bound auth role (`expected_created_on` preserved and checked).
    let tenant = session.get_current_tenant();
    let narrow_role = RoleCacheManager::instance()
        .find_role(&tenant, "narrow")
        .await?
        .expect("narrow role exists");
    let bound_auth = AuthRole {
        name: "narrow".to_string(),
        expected_created_on: Some(narrow_role.created_on),
    };
    session
        .privilege_mgr()
        .set_authed_user(user.clone(), Some(bound_auth.clone()))
        .await?;
    let ctx = session.create_query_context(&BUILD_INFO).await?;
    let remote = remote_context(&ctx).await?;
    let remote_session = remote.get_current_session();
    assert_eq!(
        remote_session.privilege_mgr().get_auth_role(),
        Some(bound_auth)
    );
    assert_eq!(effective_roles(&remote_session).await?, expected);

    // A mismatched `expected_created_on` must fail instead of falling back to PUBLIC.
    let mut env = QueryFragmentsActions::create(ctx).get_query_env()?;
    env.session_roles.as_mut().unwrap().auth_role = Some(AuthRole {
        name: "narrow".to_string(),
        expected_created_on: Some(narrow_role.created_on - Duration::seconds(1)),
    });
    let received: QueryEnv = serde_json::from_value(serde_json::to_value(&env)?)?;
    let err = received
        .create_query_ctx()
        .await
        .err()
        .expect("stale bound auth role must fail");
    assert_eq!(err.code(), ErrorCode::INVALID_ROLE);
    Ok(())
}

/// A worker whose warm `RoleCacheManager` has not yet polled a role created on another
/// node reloads once before rejecting either a propagated current role or bound auth role.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_worker_reloads_stale_role_cache() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let session = fixture.default_session();
    let tenant = session.get_current_tenant();

    // Warm the local role cache first so it does not contain the roles added below.
    RoleCacheManager::instance()
        .find_related_roles(&tenant, &[])
        .await?;

    // Add a role directly through UserApiProvider without invalidating RoleCacheManager,
    // reproducing a role created on a different node in the cluster.
    let fresh_role = RoleInfo::new("fresh_worker_role", None);
    let fresh_created_on = fresh_role.created_on;
    UserApiProvider::instance()
        .create_role(&tenant, fresh_role, &CreateOption::Create)
        .await?;
    assert!(
        RoleCacheManager::instance()
            .find_role(&tenant, "fresh_worker_role")
            .await?
            .is_none()
    );

    let mut user = UserInfo::new("stale_cache_user", "%", AuthInfo::None);
    user.grants.grant_role("fresh_worker_role".to_string());
    let base_ctx = session.create_query_context(&BUILD_INFO).await?;
    let mut env = QueryFragmentsActions::create(base_ctx).get_query_env()?;
    env.user = user.clone();
    env.session_roles = Some(SessionRoles {
        current_role: Some("fresh_worker_role".to_string()),
        auth_role: None,
        secondary_roles: None,
    });
    let received: QueryEnv = serde_json::from_value(serde_json::to_value(&env)?)?;
    let remote = received.create_query_ctx().await?;
    assert_eq!(
        remote
            .get_current_session()
            .get_current_role()
            .map(|r| r.name),
        Some("fresh_worker_role".to_string())
    );

    // Repeat for a bound AuthRole against a stale cache.
    let bound_role = RoleInfo::new("fresh_bound_role", None);
    let bound_created_on = bound_role.created_on;
    UserApiProvider::instance()
        .create_role(&tenant, bound_role, &CreateOption::Create)
        .await?;
    assert!(
        RoleCacheManager::instance()
            .find_role(&tenant, "fresh_bound_role")
            .await?
            .is_none()
    );
    env.session_roles = Some(SessionRoles {
        current_role: Some("fresh_bound_role".to_string()),
        auth_role: Some(AuthRole {
            name: "fresh_bound_role".to_string(),
            expected_created_on: Some(bound_created_on),
        }),
        secondary_roles: None,
    });
    let received: QueryEnv = serde_json::from_value(serde_json::to_value(&env)?)?;
    let remote = received.create_query_ctx().await?;
    assert_eq!(
        remote.get_current_session().privilege_mgr().get_auth_role(),
        Some(AuthRole {
            name: "fresh_bound_role".to_string(),
            expected_created_on: Some(bound_created_on),
        })
    );
    assert!(fresh_created_on <= bound_created_on);
    Ok(())
}

/// A `QueryEnv` without the roles, as a coordinator of an older version sends, still
/// creates the context of the node.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_query_env_without_session_roles() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let session = fixture.new_session_with_type(SessionType::MySQL).await?;
    let ctx = session.create_query_context(&BUILD_INFO).await?;
    let env = QueryFragmentsActions::create(ctx.clone()).get_query_env()?;
    let mut value = serde_json::to_value(&env)?;
    assert!(
        value
            .as_object_mut()
            .unwrap()
            .remove("session_roles")
            .is_some()
    );
    let received: QueryEnv = serde_json::from_value(value)?;
    assert_eq!(received.session_roles, None::<SessionRoles>);
    received.create_query_ctx().await?;
    Ok(())
}
