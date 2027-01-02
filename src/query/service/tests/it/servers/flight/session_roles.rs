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
use databend_common_exception::ErrorCode;
use databend_common_meta_app::principal::AuthInfo;
use databend_common_meta_app::principal::RoleInfo;
use databend_common_meta_app::principal::UserInfo;
use databend_common_meta_app::schema::CreateOption;
use databend_common_users::BUILTIN_ROLE_PUBLIC;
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

/// Both name-only and instance-bound `AuthRole` values propagate through `QueryEnv`
/// (states SQL cannot construct), a mismatched `expected_created_on` is rejected, and
/// `QueryEnv` rejects wire payloads missing `session_roles`.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_auth_role_and_wire_contract() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let session = fixture.default_session();
    let tenant = session.get_current_tenant();

    let narrow_role = RoleInfo::new("narrow", None);
    let narrow_created_on = narrow_role.created_on;
    UserApiProvider::instance()
        .create_role(&tenant, RoleInfo::new("wide", None), &CreateOption::Create)
        .await?;
    UserApiProvider::instance()
        .create_role(&tenant, narrow_role, &CreateOption::Create)
        .await?;
    RoleCacheManager::instance().invalidate_cache(&tenant);

    let mut user = UserInfo::new("auth_role_user", "%", AuthInfo::None);
    user.grants.grant_role("wide".to_string());
    user.grants.grant_role("narrow".to_string());

    // Name-only auth role (external authenticator).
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
    let bound_auth = AuthRole {
        name: "narrow".to_string(),
        expected_created_on: Some(narrow_created_on),
    };
    session
        .privilege_mgr()
        .set_authed_user(user, Some(bound_auth.clone()))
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
    let mut raw = serde_json::to_value(&env)?;
    assert!(
        raw.as_object_mut()
            .unwrap()
            .remove("session_roles")
            .is_some()
    );
    assert!(
        serde_json::from_value::<QueryEnv>(raw).is_err(),
        "QueryEnv must require session_roles without a mixed-version fallback"
    );

    env.session_roles.auth_role = Some(AuthRole {
        name: "narrow".to_string(),
        expected_created_on: Some(narrow_created_on - Duration::seconds(1)),
    });
    let received: QueryEnv = serde_json::from_value(serde_json::to_value(&env)?)?;
    let err = received
        .create_query_ctx()
        .await
        .expect_err("stale bound auth role must fail");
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
    env.user = user;
    env.session_roles = SessionRoles {
        current_role: Some("fresh_worker_role".to_string()),
        auth_role: None,
        secondary_roles: None,
    };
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
    env.session_roles = SessionRoles {
        current_role: Some("fresh_bound_role".to_string()),
        auth_role: Some(AuthRole {
            name: "fresh_bound_role".to_string(),
            expected_created_on: Some(bound_created_on),
        }),
        secondary_roles: None,
    };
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

/// With `SECONDARY ROLES ALL`, resolving effective roles revalidates `current_role`
/// so a child role revoked mid-session resets to `PUBLIC` instead of failing on workers.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_revoked_current_role_revalidated_under_secondary_roles_all() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let session = fixture.default_session();
    let tenant = session.get_current_tenant();

    UserApiProvider::instance()
        .create_role(
            &tenant,
            RoleInfo::new("parent_role", None),
            &CreateOption::Create,
        )
        .await?;
    UserApiProvider::instance()
        .create_role(
            &tenant,
            RoleInfo::new("child_role", None),
            &CreateOption::Create,
        )
        .await?;
    UserApiProvider::instance()
        .grant_role_to_role(
            &tenant,
            &"parent_role".to_string(),
            "child_role".to_string(),
        )
        .await?;
    RoleCacheManager::instance().invalidate_cache(&tenant);

    let mut user = UserInfo::new("script_user", "%", AuthInfo::None);
    user.grants.grant_role("parent_role".to_string());
    session.set_authed_user(user, None).await?;
    session.set_current_role_checked("child_role").await?;
    assert_eq!(session.get_secondary_roles(), None);

    // Revoke child_role from parent_role while keeping the session open (like ScriptClient).
    UserApiProvider::instance()
        .revoke_role_from_role(&tenant, "parent_role", &"child_role".to_string())
        .await?;
    RoleCacheManager::instance().invalidate_cache(&tenant);

    // Resolving effective roles under SECONDARY ROLES ALL must reset current_role to PUBLIC.
    let roles = effective_roles(&session).await?;
    assert!(!roles.contains(&"child_role".to_string()));
    assert_eq!(
        session.get_current_role().map(|r| r.name),
        Some(BUILTIN_ROLE_PUBLIC.to_string())
    );

    let ctx = session.create_query_context(&BUILD_INFO).await?;
    let remote = remote_context(&ctx).await?;
    assert_eq!(
        remote
            .get_current_session()
            .get_current_role()
            .map(|r| r.name),
        Some(BUILTIN_ROLE_PUBLIC.to_string())
    );
    Ok(())
}
