//  Copyright 2021 Datafuse Labs.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

use databend_common_expression::block_debug::pretty_format_blocks;
use databend_common_meta_app::principal::AuthInfo;
use databend_common_meta_app::principal::GrantObject;
use databend_common_meta_app::principal::RoleInfo;
use databend_common_meta_app::principal::UserInfo;
use databend_common_meta_app::principal::UserPrivilegeSet;
use databend_common_meta_app::principal::UserPrivilegeType;
use databend_common_meta_app::schema::CreateOption::Create;
use databend_common_users::RoleCacheManager;
use databend_common_users::UserApiProvider;
use databend_query::test_kits::TestFixture;
use futures::TryStreamExt;
use pretty_assertions::assert_eq;

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_show_role_grantees_hides_other_users_and_roles() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let tenant = fixture.default_tenant();
    let api = UserApiProvider::instance();
    // `shared_role` is granted to both users and to both other roles.
    for role in ["shared_role", "visible_role", "hidden_role"] {
        let mut info = RoleInfo::new(role, None);
        if role != "shared_role" {
            info.grants.grant_role("shared_role".to_string());
        }
        api.create_role(&tenant, info, &Create).await?;
    }

    let mut current_user = UserInfo::new("visible_user", "%", AuthInfo::None);
    current_user.grants.grant_role("shared_role".to_string());
    current_user.grants.grant_role("visible_role".to_string());
    let mut hidden_user = UserInfo::new("hidden_user", "%", AuthInfo::None);
    hidden_user.grants.grant_role("shared_role".to_string());
    for user in [current_user.clone(), hidden_user] {
        api.create_user(&tenant, user, &Create).await?;
    }
    RoleCacheManager::instance().force_reload(&tenant).await?;
    fixture
        .default_session()
        .set_authed_user(current_user.clone(), None)
        .await?;

    // Without a global GRANT privilege only the current user and its
    // available roles are listed.
    let blocks: Vec<_> = fixture
        .execute_query("SHOW GRANTS OF ROLE shared_role")
        .await?
        .try_collect()
        .await?;
    assert_eq!(
        blocks.iter().map(|block| block.num_rows()).sum::<usize>(),
        2
    );
    let output = pretty_format_blocks(&blocks)?.to_string();
    assert!(output.contains("visible_user"));
    assert!(output.contains("visible_role"));
    assert!(!output.contains("hidden_user"));
    assert!(!output.contains("hidden_role"));

    // A role the current user does not hold has no visible grantee.
    let blocks: Vec<_> = fixture
        .execute_query("SHOW GRANTS OF ROLE hidden_role")
        .await?
        .try_collect()
        .await?;
    assert_eq!(
        blocks.iter().map(|block| block.num_rows()).sum::<usize>(),
        0
    );

    // A global GRANT privilege exposes every grantee in the tenant.
    let mut granted = current_user;
    granted.grants.grant_privileges(
        &GrantObject::Global,
        UserPrivilegeSet::from(UserPrivilegeType::Grant),
    );
    fixture
        .default_session()
        .set_authed_user(granted, None)
        .await?;
    let blocks: Vec<_> = fixture
        .execute_query("SHOW GRANTS OF ROLE shared_role")
        .await?
        .try_collect()
        .await?;
    assert_eq!(
        blocks.iter().map(|block| block.num_rows()).sum::<usize>(),
        4
    );
    let output = pretty_format_blocks(&blocks)?.to_string();
    assert!(output.contains("hidden_user"));
    assert!(output.contains("hidden_role"));
    Ok(())
}
