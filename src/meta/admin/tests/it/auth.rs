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

//! The admin router applies the token policy to every path but `/v1/health`.

use std::sync::Arc;

use databend_meta::Secret;
use databend_meta::configs::AdminAuthConfig;
use databend_meta::configs::AdminToken;
use databend_meta::meta_node::meta_worker::MetaWorker;
use databend_meta::runtime_api::RuntimeApi;
use databend_meta_admin::HttpService;
use databend_meta_admin::HttpServiceConfig;
use databend_meta_runtime::DatabendRuntime;
use databend_meta_test_harness::MetaSrvTestContext;
use databend_meta_test_harness::meta_service_test_harness;
use http::Method;
use http::StatusCode;
use http::header;
use poem::Endpoint;
use poem::EndpointExt;
use poem::Request;
use poem::Response;
use test_harness::test;

const TOKEN: &str = "ops-token-for-tests-00000000000000000000";

/// Every path the admin API serves but `/v1/health`, and one it does not serve.
const PROTECTED_PATHS: &[&str] = &[
    "/v1/config",
    "/v1/ctrl/trigger_snapshot",
    "/v1/ctrl/trigger_transfer_leader",
    "/v1/features/list",
    "/v1/features/set",
    "/v1/cluster/nodes",
    "/v1/cluster/status",
    "/v1/metrics",
    "/debug/home",
    "/debug/pprof/profile",
    "/no/such/path",
];

fn policy(strict: bool) -> AdminAuthConfig {
    AdminAuthConfig {
        tokens: vec![AdminToken {
            name: "ops".to_string(),
            token: Secret::new(TOKEN),
        }],
        strict,
    }
}

/// Starts a meta node and builds its admin router with the policy `auth`.
///
/// The returned context owns the node's data dir: keep it until the test ends.
pub(crate) async fn admin_router(
    auth: Option<AdminAuthConfig>,
) -> anyhow::Result<(
    MetaSrvTestContext<DatabendRuntime>,
    impl Endpoint<Output = Response>,
)> {
    let tc = MetaSrvTestContext::<DatabendRuntime>::new(0);

    let runtime = DatabendRuntime::new_testing("meta-io-rt-ut");
    let mh = MetaWorker::create_meta_worker(tc.config.clone(), Arc::new(runtime)).await?;

    let mut admin = tc.admin.clone();
    admin.auth = auth;
    let http_cfg = HttpServiceConfig {
        admin,
        config_display: "test config".to_string(),
    };
    let srv = HttpService::create(http_cfg, "test-version".to_string(), Arc::new(mh));
    let router = srv.build_router().map_to_response();
    Ok((tc, router))
}

/// Sends `method path` to `router`, with the header `Authorization:
/// authorization` when it is set.
pub(crate) async fn send(
    router: &impl Endpoint<Output = Response>,
    method: Method,
    path: &str,
    authorization: Option<&str>,
) -> Response {
    let mut req = Request::builder().method(method).uri(path.parse().unwrap());
    if let Some(value) = authorization {
        req = req.header(header::AUTHORIZATION, value);
    }
    router.get_response(req.finish()).await
}

async fn get(
    router: &impl Endpoint<Output = Response>,
    path: &str,
    authorization: Option<&str>,
) -> Response {
    send(router, Method::GET, path, authorization).await
}

/// The count of admin requests served without a token, from `/v1/metrics`.
async fn passed_without_token(router: &impl Endpoint<Output = Response>) -> anyhow::Result<u64> {
    let resp = get(router, "/v1/metrics", None).await;
    let text = resp.into_body().into_string().await?;

    let prefix = "metasrv_admin_unauthenticated_passed_total{reason=\"missing\"} ";
    let Some(line) = text.lines().find(|line| line.starts_with(prefix)) else {
        return Ok(0);
    };
    Ok(line[prefix.len()..].trim().parse()?)
}

/// In strict mode, every path but `/v1/health` refuses a request without an
/// accepted token, a path that does not exist included, whether it is sent as
/// GET or as POST: a route is protected without being listed anywhere.
#[test(harness = meta_service_test_harness::<DatabendRuntime, _, _>)]
#[fastrace::trace]
async fn test_strict_protects_every_path_but_health() -> anyhow::Result<()> {
    let (_tc, router) = admin_router(Some(policy(true))).await?;

    let unaccepted = [
        None,
        Some("Bearer not-a-configured-token".to_string()),
        Some(format!("Basic {TOKEN}")),
    ];
    for path in PROTECTED_PATHS {
        for method in [Method::GET, Method::POST] {
            for authorization in &unaccepted {
                let resp = send(&router, method.clone(), path, authorization.as_deref()).await;
                let status = resp.status();
                assert_eq!(
                    status,
                    StatusCode::UNAUTHORIZED,
                    "{method} {path} {authorization:?}"
                );

                let challenge = resp.headers().get(header::WWW_AUTHENTICATE);
                assert!(challenge.is_some(), "{path}: a refusal carries a challenge");
            }
        }
    }

    let resp = get(&router, "/v1/health", None).await;
    assert_eq!(resp.status(), StatusCode::OK, "a probe needs no token");
    Ok(())
}

/// In strict mode, a request with an accepted token is routed as before.
#[test(harness = meta_service_test_harness::<DatabendRuntime, _, _>)]
#[fastrace::trace]
async fn test_strict_serves_a_request_with_an_accepted_token() -> anyhow::Result<()> {
    let (_tc, router) = admin_router(Some(policy(true))).await?;
    let bearer = format!("Bearer {TOKEN}");

    let resp = get(&router, "/v1/config", Some(&bearer)).await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.into_body().into_string().await?, "test config");

    let resp = get(&router, "/no/such/path", Some(&bearer)).await;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    Ok(())
}

/// In permissive mode, a request without a token is served as before, and
/// counted.
#[test(harness = meta_service_test_harness::<DatabendRuntime, _, _>)]
#[fastrace::trace]
async fn test_permissive_serves_and_counts_a_request_without_a_token() -> anyhow::Result<()> {
    let (_tc, router) = admin_router(Some(policy(false))).await?;
    let before = passed_without_token(&router).await?;

    let resp = get(&router, "/v1/config", None).await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(resp.headers().get(header::WWW_AUTHENTICATE).is_none());

    // Both this request and the one that reads the count are counted.
    let after = passed_without_token(&router).await?;
    assert!(after >= before + 2, "before: {before}, after: {after}");
    Ok(())
}

/// Without a policy, a request without a token is served, as before the admin
/// API had one.
#[test(harness = meta_service_test_harness::<DatabendRuntime, _, _>)]
#[fastrace::trace]
async fn test_no_policy_serves_a_request_without_a_token() -> anyhow::Result<()> {
    let (_tc, router) = admin_router(None).await?;

    let resp = get(&router, "/v1/config", None).await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(resp.headers().get(header::WWW_AUTHENTICATE).is_none());
    Ok(())
}
