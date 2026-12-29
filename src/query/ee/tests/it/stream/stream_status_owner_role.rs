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
use databend_common_users::UserApiProvider;
use databend_enterprise_query::test_kits::context::EESetup;
use databend_query::servers::admin::AdminService;
use databend_query::test_kits::ConfigBuilder;
use databend_query::test_kits::TestFixture;
use http::Method;
use http::StatusCode;
use http::Uri;
use poem::Endpoint;
use poem::Request;

/// A WHEN condition of a task that runs with its owner role reads the stream only if the owner
/// role may read it, like `SELECT ... FROM <stream>` in a session of the role.
#[tokio::test(flavor = "multi_thread")]
async fn test_stream_status_with_task_owner_role() -> anyhow::Result<()> {
    let fixture = TestFixture::setup_with_custom(EESetup::new()).await?;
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
            request = request
                .header(HEADER_TASK_OWNER_ROLE, role)
                .header(HEADER_TASK_OWNER_ROLE_CREATED_ON, created_on);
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
    Ok(())
}
