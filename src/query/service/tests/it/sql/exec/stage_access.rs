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
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_management::UserApi;
use databend_common_meta_app::principal::StageInfo;
use databend_common_meta_app::principal::StageType;
use databend_common_meta_app::principal::UserIdentity;
use databend_common_meta_app::principal::UserInfo;
use databend_common_meta_app::storage::StorageParams;
use databend_common_meta_app::storage::StorageS3Config;
use databend_common_sql::binder::StagePathAccess;
use databend_common_sql::binder::StageResolver;
use databend_common_storage::FaultInjection;
use databend_common_storage::FaultKind;
use databend_common_storage::FaultOp;
use databend_common_storage::FaultRule;
use databend_common_storage::HistoryLogStorage;
use databend_common_storage::init_stage_operator;
use databend_common_users::UserApiProvider;
use databend_query::test_kits::ConfigBuilder;
use databend_query::test_kits::MockS3;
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

    // The S3 server of the tests serves plain HTTP.
    let location = MockS3::instance().location_sql(&MockS3::unique_root());

    for sql in [
        format!("create stage insecure_http_stage url = {location}"),
        format!("create table {db}.insecure_http_table(a int) {location}"),
        format!("create temporary table {db}.insecure_http_tmp(a int) {location}"),
    ] {
        let err = fixture.execute_command(&sql).await.expect_err(sql.as_str());
        assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE, "{sql}: {err}");
    }

    let sql = "create connection insecure_conn storage_type = 's3' endpoint_url = 'http://127.0.0.1:9000' access_key_id = 'a' secret_access_key = 'b'";
    let err = fixture.execute_command(sql).await.expect_err(sql);
    assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE, "{sql}: {err}");

    // A stage stored before the DDL check must not be usable either.
    let stored = StageInfo::new_external_stage(MockS3::instance().storage_params(), false)
        .with_stage_name("stored_http_stage");
    UserApiProvider::instance()
        .add_stage(&fixture.default_tenant(), stored, false, None)
        .await?;
    for sql in [
        "select read_file('@stored_http_stage/a')",
        "list @stored_http_stage",
    ] {
        let err = query_error(&fixture, sql).await;
        assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE, "{sql}: {err}");
    }

    fixture
        .execute_command("create stage internal_stage")
        .await?;
    let sql = format!("alter stage internal_stage set url = {location}");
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

    // The S3 server of the tests serves plain HTTP.
    let storage = MockS3::instance().storage_params();
    let other_storage = MockS3::instance().storage_params();
    add_external_stage(&fixture, "history_stage", storage.clone()).await?;
    add_external_stage(&fixture, "other_stage", storage.clone()).await?;
    add_external_stage(&fixture, "renamed_history_stage", other_storage).await?;
    HistoryLogStorage::init().set_stage("history_stage".to_string(), storage);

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
    HistoryLogStorage::init().set_stage("history_stage".to_string(), storage("history"));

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
async fn test_drop_user_preserves_overlapping_legacy_stage() -> Result<()> {
    let mut config = ConfigBuilder::create().config();
    config.query.common.enable_user_stage_instance_id = true;
    let fixture = TestFixture::setup_with_config(&config).await?;
    let tenant = fixture.default_tenant();
    let users = UserApiProvider::instance();
    // Current CREATE STAGE cannot produce a LegacyInternal stage.
    let stage = StageInfo {
        stage_type: StageType::LegacyInternal,
        ..StageInfo::new_internal_stage("user")
    };
    let op = init_stage_operator(&stage)?;
    users.add_stage(&tenant, stage, false, None).await?;
    op.write("legacy_stage_owner/keep.csv", "1\n").await?;

    // Inject an existing account created before instance IDs were enabled.
    users
        .user_api(&tenant)
        .create_user(UserInfo::new_no_auth("legacy_stage_owner", "%"), false)
        .await
        .unwrap()
        .unwrap();
    fixture
        .execute_command("DROP USER legacy_stage_owner")
        .await?;

    let user = UserIdentity::new("legacy_stage_owner", "%");
    let err = users.get_meta_user(&tenant, user).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::UNKNOWN_USER);
    assert!(op.exists("legacy_stage_owner/keep.csv").await?);
    Ok(())
}

// Simulate a listed object vanishing before stat; SQL alone cannot inject this error.
#[tokio::test(flavor = "multi_thread")]
async fn test_drop_user_does_not_stat_listed_files() -> Result<()> {
    let mut config = ConfigBuilder::create().config();
    config.query.common.enable_user_stage_instance_id = true;
    let fixture = TestFixture::setup_with_config(&config).await?;
    let tenant = fixture.default_tenant();
    fixture
        .execute_command("CREATE USER purge_no_stat IDENTIFIED BY 'password'")
        .await?;
    let user = UserApiProvider::instance()
        .get_meta_user(&tenant, UserIdentity::new("purge_no_stat", "%"))
        .await?
        .data;
    assert!(user.stage_id.is_some());
    let stage = StageInfo::new_user_stage(&user.name, user.stage_id);
    let op = init_stage_operator(&stage)?;
    op.write("nested/file.csv", "1\n").await?;
    let path = format!("{}nested/file.csv", stage.stage_prefix());
    let fault = FaultInjection::install(
        FaultRule::new(
            FaultOp::Stat,
            path.trim_start_matches('/'),
            FaultKind::NotFound,
        )
        .in_root(fixture.storage_root()),
    );
    fixture.execute_command("DROP USER purge_no_stat").await?;
    assert_eq!(fault.hits(), 0);
    fault.remove();
    assert!(!op.exists("nested/file.csv").await?);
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
