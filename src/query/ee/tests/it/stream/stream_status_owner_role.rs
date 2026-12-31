// Copyright 2023 Databend Cloud
//
// Licensed under the Elastic License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.elastic.co/licensing/elastic-license
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use chrono::SecondsFormat;
use databend_common_base::headers::HEADER_TASK_OWNER_ROLE;
use databend_common_base::headers::HEADER_TASK_OWNER_ROLE_CREATED_ON;
use databend_common_catalog::session_type::SessionType;
use databend_common_users::UserApiProvider;
use databend_query::servers::admin::AdminService;
use databend_query::test_kits::ConfigBuilder;
use databend_query::test_kits::MockS3;
use http::Method;
use http::StatusCode;
use http::Uri;
use poem::Endpoint;
use poem::Request;

use super::shared_stream::command;
use super::shared_stream::shared_fixture;

/// A WHEN condition of a task that runs with its owner role reads the stream only if the owner
/// role may read it, like `SELECT ... FROM <stream>` in a session of the role.
#[tokio::test(flavor = "multi_thread")]
async fn test_stream_status_with_task_owner_role() -> anyhow::Result<()> {
    let (fixture, _meta) = shared_fixture().await?;
    // The test session has no roles: its objects would be owned by public, which every role
    // inherits. Create them as account_admin.
    let session = fixture.default_session();
    let root = session.get_current_user()?;
    session
        .set_authed_user(root, Some("account_admin".to_string()))
        .await?;
    session.set_current_role_checked("account_admin").await?;
    for sql in [
        "CREATE DATABASE stream_db",
        "CREATE TABLE stream_db.t(i INT) CHANGE_TRACKING = true",
        "CREATE STREAM stream_db.s ON TABLE stream_db.t",
        "CREATE ROLE reader",
        "CREATE ROLE other",
        "CREATE ROLE stream_only",
        "GRANT SELECT ON stream_db.* TO ROLE reader",
        "GRANT SELECT ON stream_db.s TO ROLE stream_only",
    ] {
        fixture.execute_command(sql).await?;
    }
    let tenant = fixture.default_tenant();
    let created_on = |role: &str| {
        let tenant = tenant.clone();
        let role = role.to_string();
        async move {
            let role = UserApiProvider::instance().get_role(&tenant, role).await?;
            anyhow::Ok(role.created_on.to_rfc3339_opts(SecondsFormat::Nanos, true))
        }
    };
    let reader = created_on("reader").await?;
    let other = created_on("other").await?;
    let stream_only = created_on("stream_only").await?;

    let srv = AdminService::create(&ConfigBuilder::create().with_management_mode().build());
    let router = srv.build_router();
    let status = |stream: &str, owner: Option<(&str, &str)>| {
        let uri = format!(
            "/v1/tenants/{}/stream_status?database=stream_db&stream_name={stream}",
            tenant.tenant_name()
        );
        let mut request = Request::builder()
            .uri(Uri::from_maybe_shared(uri).unwrap())
            .method(Method::GET);
        if let Some((role, created_on)) = owner {
            request = request.header(HEADER_TASK_OWNER_ROLE, role);
            if role != "account_admin" {
                request = request.header(HEADER_TASK_OWNER_ROLE_CREATED_ON, created_on);
            }
        }
        let request = request.finish();
        async {
            let response = router.get_response(request).await;
            let status = response.status();
            (status, response.into_body().into_string().await.unwrap())
        }
    };

    // A legacy task reads the status as before. The response does not echo an owner role.
    let (code, body) = status("s", None).await;
    assert_eq!(code, StatusCode::OK, "{body}");
    assert!(body.contains("\"has_data\":false"), "{body}");
    assert!(!body.contains("owner_role"), "{body}");

    let (code, body) = status("s", Some(("reader", &reader))).await;
    assert_eq!(code, StatusCode::OK, "{body}");

    // No privilege, or no such stream: the same answer, so a role can not probe for streams.
    for (stream, role, created_on) in [
        ("s", "other", &other),
        ("s", "stream_only", &stream_only),
        ("no_such_stream", "reader", &reader),
    ] {
        let (code, body) = status(stream, Some((role, created_on))).await;
        assert_eq!(code, StatusCode::FORBIDDEN, "{body}");
        assert_eq!(
            body,
            format!(
                "stream 'stream_db.{stream}' does not exist or the task owner role '{role}' can not read it"
            )
        );
    }

    // The role must be the one the task was bound to.
    let (code, body) = status("s", Some(("reader", &other))).await;
    assert_eq!(code, StatusCode::FORBIDDEN, "{body}");
    assert!(body.contains("Invalid owner role 'reader'"), "{body}");

    // Keep the consumer in the default tenant served by the admin router.
    let provider = fixture.new_session_with_type(SessionType::Dummy).await?;
    provider
        .get_settings()
        .set_setting("sandbox_tenant".into(), "stream_provider".into())?;
    let connection = format!(
        "CREATE CONNECTION c {}",
        MockS3::instance().connection_sql()
    );
    let add = format!("ALTER SHARE s ADD ACCOUNTS = {}", tenant.tenant_name());
    for sql in [
        "CREATE DATABASE provider",
        "CREATE TABLE provider.t(i INT) CHANGE_TRACKING = true",
        &connection,
        "CREATE SHARE s CONNECTION = c",
        "GRANT USAGE ON DATABASE provider TO SHARE s",
        "GRANT SELECT ON TABLE provider.t TO SHARE s",
        &add,
    ] {
        command(&provider, sql).await?;
    }
    let create = "CREATE DATABASE shared FROM SHARE stream_provider.s";
    for sql in [
        create,
        "CREATE STREAM stream_db.shared_s ON TABLE shared.t",
        "GRANT SELECT ON shared.* TO ROLE reader",
        "GRANT SELECT ON stream_db.shared_s TO ROLE stream_only",
    ] {
        command(&session, sql).await?;
    }
    let owners = [("account_admin", ""), ("reader", reader.as_str())];
    let check = async |owner: (&str, &str), expected| {
        let (code, body) = status("shared_s", Some(owner)).await;
        assert_eq!(code, expected, "{}: {body}", owner.0);
        if expected == StatusCode::FORBIDDEN {
            assert_eq!(
                body,
                format!(
                    "stream 'stream_db.shared_s' does not exist or the task owner role '{}' can not read it",
                    owner.0
                )
            );
        }
    };
    for owner in owners {
        check(owner, StatusCode::OK).await;
    }
    command(&provider, "REVOKE SELECT ON TABLE provider.t FROM SHARE s").await?;
    for owner in owners {
        check(owner, StatusCode::FORBIDDEN).await;
    }
    command(&provider, "GRANT SELECT ON TABLE provider.t TO SHARE s").await?;
    check(owners[1], StatusCode::OK).await;
    let remove = format!("ALTER SHARE s REMOVE ACCOUNTS = {}", tenant.tenant_name());
    command(&provider, &remove).await?;
    check(owners[0], StatusCode::FORBIDDEN).await;
    command(&provider, &add).await?;
    check(owners[0], StatusCode::OK).await;

    // Same provider table, different consumer database identity.
    command(&session, "DROP DATABASE shared").await?;
    command(&session, create).await?;
    for owner in owners {
        check(owner, StatusCode::FORBIDDEN).await;
    }
    check(("stream_only", &stream_only), StatusCode::FORBIDDEN).await;
    Ok(())
}
