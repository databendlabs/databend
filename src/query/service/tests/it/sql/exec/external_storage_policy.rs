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

//! Objects stored in meta before `storage.allowed_external_schemes` was set.
//! SQL cannot create them, the SQL behavior of the policy is covered by the
//! `external_storage_policy` sqllogictest suite.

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
use databend_query::test_kits::TestFixture;
use databend_query::test_kits::execute_query;
use databend_query::test_kits::set_meta_user;
use databend_storages_common_table_meta::table::OPT_KEY_DATABASE_ID;
use futures_util::TryStreamExt;

async fn setup() -> Result<TestFixture> {
    let mut config = ConfigBuilder::create().config();
    config.storage.allowed_external_schemes = Some(vec!["s3".to_string()]);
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
    let user = UserApiProvider::instance()
        .get_user(&fixture.default_tenant(), UserIdentity::new("admin", "%"))
        .await?;
    session.set_authed_user(user, None).await?;
    run(&session, "set role account_admin").await?;
    Ok(session)
}

/// A stage whose scheme is no longer allowed cannot be used.
#[tokio::test(flavor = "multi_thread")]
async fn test_stored_stage_of_disallowed_scheme() -> Result<()> {
    let fixture = setup().await?;
    let admin = admin_session(&fixture).await?;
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
    run(&admin, "drop stage stored_https_stage").await?;
    Ok(())
}

/// An external table whose scheme is no longer allowed stays visible and
/// droppable, but its storage cannot be used.
#[tokio::test(flavor = "multi_thread")]
async fn test_stored_table_of_disallowed_scheme() -> Result<()> {
    let fixture = setup().await?;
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
