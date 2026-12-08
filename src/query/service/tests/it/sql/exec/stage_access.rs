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

use databend_common_base::runtime::CaptureLogSettings;
use databend_common_base::runtime::ThreadTracker;
use databend_common_base::runtime::TrackingPayloadExt;
use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_meta_app::principal::AuthInfo;
use databend_common_meta_app::principal::StageInfo;
use databend_common_meta_app::principal::UserInfo;
use databend_common_meta_app::storage::StorageFsConfig;
use databend_common_meta_app::storage::StorageParams;
use databend_common_meta_app::storage::StorageS3Config;
use databend_common_sql::binder::StagePathAccess;
use databend_common_sql::binder::StageResolver;
use databend_common_storage::HistoryLogStage;
use databend_common_users::UserApiProvider;
use databend_query::test_kits::ConfigBuilder;
use databend_query::test_kits::TestFixture;
use futures_util::TryStreamExt;

async fn query_error(fixture: &TestFixture, sql: &str) -> ErrorCode {
    let result = match fixture.execute_query(sql).await {
        Ok(stream) => stream.try_collect::<Vec<DataBlock>>().await.map(|_| ()),
        Err(err) => Err(err),
    };
    result.expect_err(sql)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_stored_locations_respect_allow_insecure() -> Result<()> {
    let mut config = ConfigBuilder::create().config();
    config.storage.allow_insecure = false;
    let fixture = TestFixture::setup_with_config(&config).await?;
    let db = fixture.default_db_name();
    fixture
        .execute_command(&format!("create database {db}"))
        .await?;

    let dir = tempfile::tempdir()?;
    let url = format!("fs://{}/", dir.path().display());

    for sql in [
        format!("create stage insecure_fs_stage url = '{url}'"),
        format!(
            "create stage insecure_http_stage url = 's3://bucket/dir/' connection = (endpoint_url = 'http://127.0.0.1:9000' access_key_id = 'a' secret_access_key = 'b')"
        ),
        format!("create table {db}.insecure_fs_table(a int) '{url}'"),
        format!("create temporary table {db}.insecure_fs_tmp(a int) '{url}'"),
    ] {
        let err = fixture.execute_command(&sql).await.expect_err(sql.as_str());
        assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE, "{sql}: {err}");
    }

    let sql = "create connection insecure_conn storage_type = 's3' endpoint_url = 'http://127.0.0.1:9000' access_key_id = 'a' secret_access_key = 'b'";
    let err = fixture.execute_command(sql).await.expect_err(sql);
    assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE, "{sql}: {err}");

    // A stage stored before the DDL check must not be usable either.
    let stored = StageInfo::new_external_stage(
        StorageParams::Fs(StorageFsConfig {
            root: format!("{}/", dir.path().display()),
        }),
        false,
    )
    .with_stage_name("stored_fs_stage");
    UserApiProvider::instance()
        .add_stage(&fixture.default_tenant(), stored, false, None)
        .await?;
    for sql in [
        "select read_file('@stored_fs_stage/a')",
        "list @stored_fs_stage",
    ] {
        let err = query_error(&fixture, sql).await;
        assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE, "{sql}: {err}");
    }

    fixture
        .execute_command("create stage internal_stage")
        .await?;
    let sql = format!("alter stage internal_stage set url = '{url}'");
    let err = fixture.execute_command(&sql).await.expect_err(sql.as_str());
    assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE, "{sql}: {err}");

    Ok(())
}

/// Runs `sql` the way the history log worker runs its own queries.
async fn history_log_query(fixture: &TestFixture, sql: &str) -> Result<()> {
    let mut payload = ThreadTracker::new_tracking_payload();
    payload.capture_log_settings = Some(CaptureLogSettings::capture_off());
    payload
        .tracking(async {
            let stream = fixture.execute_query(sql).await?;
            stream.try_collect::<Vec<DataBlock>>().await.map(|_| ())
        })
        .await
}

async fn add_external_stage(
    fixture: &TestFixture,
    name: &str,
    storage: StorageParams,
) -> Result<()> {
    let stage = StageInfo::new_external_stage(storage, false).with_stage_name(name);
    UserApiProvider::instance()
        .add_stage(&fixture.default_tenant(), stage, false, None)
        .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_history_log_queries_only_exempt_history_stage() -> Result<()> {
    let mut config = ConfigBuilder::create().config();
    config.storage.allow_insecure = false;
    let fixture = TestFixture::setup_with_config(&config).await?;

    let dir = tempfile::tempdir()?;
    let storage = StorageParams::Fs(StorageFsConfig {
        root: format!("{}/", dir.path().display()),
    });
    let other_dir = tempfile::tempdir()?;
    let other_storage = StorageParams::Fs(StorageFsConfig {
        root: format!("{}/", other_dir.path().display()),
    });
    add_external_stage(&fixture, "history_stage", storage.clone()).await?;
    add_external_stage(&fixture, "other_stage", storage.clone()).await?;
    add_external_stage(&fixture, "renamed_history_stage", other_storage).await?;
    HistoryLogStage::init().set_expected("history_stage".to_string(), storage);

    history_log_query(&fixture, "list @history_stage").await?;

    for sql in ["list @other_stage", "list @renamed_history_stage"] {
        let err = history_log_query(&fixture, sql).await.expect_err(sql);
        assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE, "{sql}: {err}");
    }

    // Other queries keep the normal check on the history stage.
    let err = query_error(&fixture, "list @history_stage").await;
    assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE, "{err}");

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_history_log_queries_only_use_credential_chain_for_history_stage() -> Result<()> {
    let fixture = TestFixture::setup().await?;

    let storage = |bucket: &str| {
        StorageParams::S3(StorageS3Config {
            endpoint_url: "https://s3.amazonaws.com".to_string(),
            region: "us-east-1".to_string(),
            bucket: bucket.to_string(),
            root: "/stage/".to_string(),
            ..Default::default()
        })
    };
    add_external_stage(&fixture, "history_stage", storage("history")).await?;
    add_external_stage(&fixture, "other_stage", storage("other")).await?;
    HistoryLogStage::init().set_expected("history_stage".to_string(), storage("history"));

    let ctx = fixture.new_query_ctx().await?;
    let resolver = StageResolver::from_table_context_for_stage(
        ctx.as_ref(),
        UserApiProvider::instance(),
        false,
    )?;
    let resolve = |location: &'static str| {
        let mut payload = ThreadTracker::new_tracking_payload();
        payload.capture_log_settings = Some(CaptureLogSettings::capture_off());
        payload.tracking(resolver.resolve_stage_location(location, StagePathAccess::Read))
    };

    let (stage, _) = resolve("@history_stage/").await?;
    assert!(stage.allow_credential_chain);
    let (stage, _) = resolve("@other_stage/").await?;
    assert!(!stage.allow_credential_chain);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_create_history_stage_requires_account_admin() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    let stage_name = GlobalConfig::instance().log.history.stage_name.clone();

    fixture.execute_command("create role stage_creator").await?;
    fixture
        .execute_command("grant super on *.* to role stage_creator")
        .await?;
    let mut user = UserInfo::new("stage_creator", "%", AuthInfo::None);
    user.grants.grant_role("stage_creator".into());
    let session = fixture.default_session();
    session.set_authed_user(user, None).await?;
    session.set_current_role_checked("stage_creator").await?;

    for sql in [
        format!("create stage {stage_name}"),
        format!("create or replace stage {stage_name}"),
    ] {
        let err = fixture.execute_command(&sql).await.expect_err(sql.as_str());
        assert_eq!(err.code(), ErrorCode::PERMISSION_DENIED, "{sql}: {err}");
    }
    fixture.execute_command("create stage other_stage").await?;

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_ddl_into_history_database_requires_history_user() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.execute_command("create database user_db").await?;

    for sql in [
        "create database system_history",
        "create or replace database system_history",
        "create database if not exists SYSTEM_HISTORY",
        "alter database user_db rename to system_history",
    ] {
        let err = fixture.execute_command(sql).await.expect_err(sql);
        assert_eq!(err.code(), ErrorCode::PERMISSION_DENIED, "{sql}: {err}");
    }

    fixture
        .execute_command("alter database user_db rename to user_db2")
        .await?;
    fixture.execute_command("create database other_db").await?;

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_user_name_must_be_a_single_path_component() -> Result<()> {
    let fixture = TestFixture::setup().await?;

    for name in ["", ".", "..", "../..", "alice/", "/"] {
        let sql = format!("create user '{name}' identified by 'password'");
        let err = fixture.execute_command(&sql).await.expect_err(sql.as_str());
        assert_eq!(err.code(), ErrorCode::ILLEGAL_USER, "{sql}: {err}");
    }

    fixture
        .execute_command("create user 'user@example.com' identified by 'password'")
        .await?;

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_read_file_rejects_parent_components() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture
        .execute_command("create stage read_file_stage")
        .await?;
    fixture
        .execute_command("create table read_file_paths(stage_name string, path string)")
        .await?;
    fixture
        .execute_command(
            "insert into read_file_paths values ('@read_file_stage', '../x'), ('@~', 'a/../../x')",
        )
        .await?;

    for sql in [
        "select read_file('@~/../x')",
        "select read_file('@read_file_stage/a/../../x')",
        "select read_file('@~', '../x')",
        "select read_file(stage_name || '/' || path) from read_file_paths",
        "select read_file('@read_file_stage', path) from read_file_paths",
        "select read_file(stage_name, '../x') from read_file_paths",
        "select read_file(stage_name, path) from read_file_paths",
    ] {
        let err = query_error(&fixture, sql).await;
        assert!(
            err.message()
                .contains("stage path traversal is not allowed"),
            "{sql}: {err}"
        );
    }

    Ok(())
}
