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

use databend_common_catalog::session_type::SessionType;
use databend_common_meta_app::principal::AuthInfo;
use databend_common_meta_app::principal::UserInfo;
use databend_common_version::BUILD_INFO;
use databend_query::schedulers::QueryFragmentsActions;
use databend_query::servers::flight::v1::packets::QueryEnv;
use databend_query::servers::flight::v1::packets::SessionRoles;
use databend_query::sessions::QueryContext;
use databend_query::sessions::Session;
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

/// The role granted by an external authenticator limits the roles of the node too.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_auth_role_reaches_every_node() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    for sql in ["CREATE ROLE wide", "CREATE ROLE narrow"] {
        fixture.execute_command(sql).await?;
    }
    let mut user = UserInfo::new("auth_role_user", "%", AuthInfo::None);
    user.grants.grant_role("wide".to_string());
    user.grants.grant_role("narrow".to_string());

    let session = fixture.default_session();
    session
        .set_authed_user(user, Some("narrow".to_string()))
        .await?;
    let ctx = session.create_query_context(&BUILD_INFO).await?;
    let remote = remote_context(&ctx).await?;
    let remote_session = remote.get_current_session();

    let expected = effective_roles(&session).await?;
    assert!(!expected.contains(&"wide".to_string()));
    assert_eq!(effective_roles(&remote_session).await?, expected);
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
