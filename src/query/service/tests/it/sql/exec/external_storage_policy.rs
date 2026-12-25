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

//! `storage.allowed_external_schemes` and `storage.inline_location_roles`.
//! They are node config, so sqllogictests cannot reach them.

use std::sync::Arc;

use databend_common_catalog::session_type::SessionType;
use databend_common_catalog::table_context::TableContextTableAccess;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::types::NumberDataType;
use databend_common_meta_app::principal::StageInfo;
use databend_common_meta_app::principal::UserIdentity;
use databend_common_meta_app::principal::UserInfo;
use databend_common_meta_app::schema::CreateOption;
use databend_common_meta_app::schema::CreateTableReq;
use databend_common_meta_app::schema::TableMeta;
use databend_common_meta_app::schema::TableNameIdent;
use databend_common_meta_app::storage::StorageGcsConfig;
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
use databend_storages_common_table_meta::table::OPT_KEY_DATABASE_ID;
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

/// `location` (`'<uri>' CONNECTION = (...)`) as a table in `SELECT ... FROM`.
fn select_location(location: &str) -> String {
    let (uri, connection) = location.split_once(" CONNECTION = ").unwrap();
    format!("{uri} (connection => {connection}, file_format => 'csv')")
}

fn inline_sqls(location: &str) -> Vec<String> {
    vec![
        format!("copy into {location} from (select 1) file_format = (type = csv)"),
        format!("copy into default.t from {location} file_format = (type = csv)"),
        format!("select $1 from {}", select_location(location)),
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

    // A view reads its URI locations as the querying user.
    run(
        &admin,
        &format!("copy into {location} from (select 1) file_format = (type = csv)"),
    )
    .await?;
    run(
        &admin,
        &format!(
            "create view default.inline_view as select $1 from {}",
            select_location(&location)
        ),
    )
    .await?;
    fixture
        .execute_command("grant select on default.inline_view to 'alice'@'%'")
        .await?;
    reload_user(&alice, "alice").await?;
    let sql = "select * from default.inline_view";
    let err = run_err(&alice, sql).await;
    assert_inline_denied(&err, sql);
    assert!(
        err.message().contains("view default.inline_view"),
        "{sql}: {err}"
    );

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

/// An external table whose scheme is no longer allowed stays visible and
/// droppable, but its storage cannot be used.
#[tokio::test(flavor = "multi_thread")]
async fn test_stored_table_of_disallowed_scheme() -> Result<()> {
    let fixture = setup(None, Some(vec!["s3"])).await?;
    let ctx = fixture.new_query_ctx().await?;
    let tenant = ctx.get_tenant();
    let catalog = ctx.get_catalog("default").await?;
    let database = catalog.get_database(&tenant, "default").await?;
    catalog
        .create_table(CreateTableReq {
            create_option: CreateOption::Create,
            catalog_name: None,
            name_ident: TableNameIdent {
                tenant: tenant.clone(),
                db_name: "default".to_string(),
                table_name: "gcs_table".to_string(),
            },
            table_meta: TableMeta {
                schema: Arc::new(TableSchema::new(vec![TableField::new(
                    "a",
                    TableDataType::Number(NumberDataType::Int32),
                )])),
                engine: "FUSE".to_string(),
                options: [(
                    OPT_KEY_DATABASE_ID.to_string(),
                    database.get_db_info().database_id.db_id.to_string(),
                )]
                .into(),
                storage_params: Some(StorageParams::Gcs(StorageGcsConfig {
                    bucket: "bucket".to_string(),
                    root: "/table/".to_string(),
                    ..Default::default()
                })),
                ..TableMeta::default()
            },
            source_table_option: None,
            as_dropped: false,
            clone: None,
            materialized_view: None,
            table_properties: None,
            table_partition: None,
        })
        .await?;

    let tables = catalog.list_tables(&tenant, "default").await?;
    assert!(tables.iter().any(|table| table.name() == "gcs_table"));

    let admin = admin_session(&fixture).await?;
    // The table has no snapshot yet, so writing is the first I/O.
    let sql = "insert into default.gcs_table values (1)";
    let err = run_err(&admin, sql).await;
    assert!(
        err.message().contains("storage.allowed_external_schemes"),
        "{sql}: {err}"
    );
    run(&admin, "drop table default.gcs_table").await?;
    Ok(())
}
