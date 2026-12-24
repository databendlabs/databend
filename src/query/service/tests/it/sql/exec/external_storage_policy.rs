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

//! `storage.allowed_external_schemes`, `storage.inline_location_roles` and
//! the privilege to move a stage. They are node config, so sqllogictests
//! cannot reach them.

use std::sync::Arc;

use databend_common_catalog::session_type::SessionType;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_meta_app::principal::StageInfo;
use databend_common_meta_app::principal::UserIdentity;
use databend_common_meta_app::principal::UserInfo;
use databend_common_meta_app::storage::StorageHttpConfig;
use databend_common_meta_app::storage::StorageParams;
use databend_common_users::UserApiProvider;
use databend_common_version::BUILD_INFO;
use databend_query::sessions::Session;
use databend_query::test_kits::ConfigBuilder;
use databend_query::test_kits::MOCK_S3_BUCKET;
use databend_query::test_kits::MockS3;
use databend_query::test_kits::TestFixture;
use databend_query::test_kits::execute_query;
use databend_query::test_kits::set_meta_user;
use futures_util::TryStreamExt;

const INLINE_ROLE: &str = "inline_location_user";

async fn setup(
    inline_location_roles: Option<Vec<&str>>,
    allowed_external_schemes: Option<Vec<&str>>,
) -> Result<TestFixture> {
    let to_vec = |v: Vec<&str>| v.into_iter().map(String::from).collect();
    let mut config = ConfigBuilder::create().config();
    // The S3 server of the tests serves plain HTTP.
    config.storage.allow_insecure = true;
    config.storage.inline_location_roles = inline_location_roles.map(to_vec);
    config.storage.allowed_external_schemes = allowed_external_schemes.map(to_vec);
    let fixture = TestFixture::setup_with_config(&config).await?;
    fixture
        .execute_command("create table default.t(a int)")
        .await?;
    Ok(fixture)
}

async fn run(session: &Arc<Session>, sql: &str) -> Result<()> {
    let ctx = session.create_query_context(&BUILD_INFO).await?;
    let stream = execute_query(ctx, sql).await?;
    stream.try_collect::<Vec<DataBlock>>().await.map(|_| ())
}

async fn run_err(session: &Arc<Session>, sql: &str) -> ErrorCode {
    run(session, sql).await.expect_err(sql)
}

/// A session of a user that can read and write `default.t` and create tables
/// in `default`, but has no other role.
async fn user_session(fixture: &TestFixture, name: &str) -> Result<Arc<Session>> {
    let session = fixture
        .new_session_with_type(SessionType::HTTPQuery)
        .await?;
    set_meta_user(&session, UserInfo::new_no_auth(name, "%")).await?;
    for sql in [
        format!("create role {name}_role"),
        format!("grant select, insert on default.t to role {name}_role"),
        format!("grant create on default.* to role {name}_role"),
        format!("grant role {name}_role to '{name}'@'%'"),
    ] {
        fixture.execute_command(&sql).await?;
    }
    reload_user(&session, name).await?;
    Ok(session)
}

async fn reload_user(session: &Arc<Session>, name: &str) -> Result<()> {
    let user = UserApiProvider::instance()
        .get_user(&session.get_current_tenant(), UserIdentity::new(name, "%"))
        .await?;
    session.set_authed_user(user, None).await
}

/// A session of a user with the `account_admin` role, as the users of
/// `[[query.users]]` have.
async fn admin_session(fixture: &TestFixture) -> Result<Arc<Session>> {
    let session = fixture
        .new_session_with_type(SessionType::HTTPQuery)
        .await?;
    set_meta_user(&session, UserInfo::new_no_auth("admin", "%")).await?;
    fixture
        .execute_command("grant role account_admin to 'admin'@'%'")
        .await?;
    reload_user(&session, "admin").await?;
    run(&session, "set role account_admin").await?;
    Ok(session)
}

fn inline_sqls(location: &str) -> Vec<String> {
    vec![
        format!("copy into {location} from (select 1) file_format = (type = csv)"),
        format!("copy into default.t from {location} file_format = (type = csv)"),
        format!("create table default.ext(a int) {location}"),
        format!("attach table default.attached {location}"),
    ]
}

fn assert_inline_denied(err: &ErrorCode, sql: &str) {
    assert_eq!(err.code(), ErrorCode::PERMISSION_DENIED, "{sql}: {err}");
    assert!(
        err.message().contains("storage.inline_location_roles"),
        "{sql}: {err}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_inline_location_roles_limit_uri_locations() -> Result<()> {
    let fixture = setup(Some(vec![INLINE_ROLE]), None).await?;
    fixture
        .execute_command(&format!("create role {INLINE_ROLE}"))
        .await?;
    let location = MockS3::instance().location_sql(&MockS3::unique_root());
    let admin = admin_session(&fixture).await?;
    run(
        &admin,
        &format!("create stage granted_stage url = {location}"),
    )
    .await?;

    let alice = user_session(&fixture, "alice").await?;
    for sql in inline_sqls(&location) {
        assert_inline_denied(&run_err(&alice, &sql).await, &sql);
    }
    // A URI with a connection defined by an administrator is still a path
    // chosen by the user.
    fixture
        .execute_command(&format!(
            "create connection mock_s3 {}",
            MockS3::instance().connection_sql()
        ))
        .await?;
    let sql = format!(
        "copy into 's3://{}/{}' connection = (connection_name = 'mock_s3') from (select 1) file_format = (type = csv)",
        MOCK_S3_BUCKET,
        MockS3::unique_root().trim_start_matches('/')
    );
    assert_inline_denied(&run_err(&alice, &sql).await, &sql);

    // Granted stages keep working.
    fixture
        .execute_command("grant read on stage granted_stage to 'alice'@'%'")
        .await?;
    reload_user(&alice, "alice").await?;
    run(&alice, "list @granted_stage").await?;
    run(
        &alice,
        "copy into default.t from @granted_stage file_format = (type = csv)",
    )
    .await?;

    // The role allows URI locations, without restarting.
    fixture
        .execute_command(&format!("grant role {INLINE_ROLE} to 'alice'@'%'"))
        .await?;
    reload_user(&alice, "alice").await?;
    run(
        &alice,
        &format!("copy into {location} from (select 1) file_format = (type = csv)"),
    )
    .await?;

    // account_admin has every role.
    run(
        &admin,
        &format!("copy into {location} from (select 1) file_format = (type = csv)"),
    )
    .await?;
    run(
        &admin,
        &format!("create table default.ext(a int) {location}"),
    )
    .await?;

    // Without the role again, URI locations are rejected.
    fixture
        .execute_command(&format!("revoke role {INLINE_ROLE} from 'alice'@'%'"))
        .await?;
    reload_user(&alice, "alice").await?;
    let sql = format!("copy into {location} from (select 1) file_format = (type = csv)");
    assert_inline_denied(&run_err(&alice, &sql).await, &sql);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_empty_inline_location_roles_allow_only_stages() -> Result<()> {
    let fixture = setup(Some(vec![]), None).await?;
    let location = MockS3::instance().location_sql(&MockS3::unique_root());
    let admin = admin_session(&fixture).await?;
    for sql in inline_sqls(&location) {
        assert_inline_denied(&run_err(&admin, &sql).await, &sql);
    }

    // Defining and using stages is not an inline location.
    run(&admin, &format!("create stage s url = {location}")).await?;
    run(
        &admin,
        "copy into @s from (select 1) file_format = (type = csv)",
    )
    .await?;
    run(
        &admin,
        "copy into default.t from @s file_format = (type = csv)",
    )
    .await?;
    run(&admin, "select count(*) from default.t").await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_unset_inline_location_roles_keep_behavior() -> Result<()> {
    let fixture = setup(None, None).await?;
    let location = MockS3::instance().location_sql(&MockS3::unique_root());
    let alice = user_session(&fixture, "alice").await?;
    run(
        &alice,
        &format!("copy into {location} from (select 1) file_format = (type = csv)"),
    )
    .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_allowed_external_schemes() -> Result<()> {
    let fixture = setup(None, Some(vec!["s3"])).await?;
    let admin = admin_session(&fixture).await?;
    let location = MockS3::instance().location_sql(&MockS3::unique_root());

    for sql in [
        "copy into default.t from 'https://example.com/a.csv' file_format = (type = csv)",
        "copy into default.t from 'http://169.254.169.254/a.csv' file_format = (type = csv)",
        "create stage https_stage url = 'https://example.com/'",
    ] {
        let err = run_err(&admin, sql).await;
        assert_eq!(err.code(), ErrorCode::STORAGE_UNSUPPORTED, "{sql}: {err}");
    }

    // A stored stage of a scheme that is not allowed cannot be used.
    let stored = StageInfo::new_external_stage(
        StorageParams::Http(StorageHttpConfig {
            endpoint_url: "https://example.com".to_string(),
            paths: vec!["/a.csv".to_string()],
            network_config: None,
        }),
        false,
    )
    .with_stage_name("stored_https_stage");
    UserApiProvider::instance()
        .add_stage(&fixture.default_tenant(), stored, false, None)
        .await?;
    for sql in [
        "list @stored_https_stage",
        "copy into default.t from @stored_https_stage file_format = (type = csv)",
    ] {
        let err = run_err(&admin, sql).await;
        assert_eq!(err.code(), ErrorCode::STORAGE_UNSUPPORTED, "{sql}: {err}");
    }

    // s3 keeps working.
    run(&admin, &format!("create stage s3_stage url = {location}")).await?;
    run(&admin, "list @s3_stage").await?;
    run(
        &admin,
        &format!("copy into {location} from (select 1) file_format = (type = csv)"),
    )
    .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_moving_stage_requires_ownership_or_super() -> Result<()> {
    let fixture = setup(None, None).await?;
    let location = MockS3::instance().location_sql(&MockS3::unique_root());
    let other = MockS3::instance().location_sql(&MockS3::unique_root());
    let admin = admin_session(&fixture).await?;
    run(
        &admin,
        &format!("create stage moved_stage url = {location}"),
    )
    .await?;

    let alice = user_session(&fixture, "alice").await?;
    fixture
        .execute_command("grant read, write on stage moved_stage to 'alice'@'%'")
        .await?;
    reload_user(&alice, "alice").await?;

    let sql = format!("alter stage moved_stage set url = {other}");
    let err = run_err(&alice, &sql).await;
    assert_eq!(err.code(), ErrorCode::PERMISSION_DENIED, "{sql}: {err}");
    run(&alice, "alter stage moved_stage set comment = 'c'").await?;

    run(&admin, &sql).await?;
    Ok(())
}
