// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The HTTP methods that the admin endpoints which change the cluster serve.

use databend_meta_runtime::DatabendRuntime;
use databend_meta_test_harness::meta_service_test_harness;
use http::Method;
use http::StatusCode;
use test_harness::test;

use crate::auth::admin_router;
use crate::auth::send;

/// The endpoints that change the cluster, each with a query its handler
/// accepts.
const STATE_CHANGING_PATHS: &[&str] = &[
    "/v1/ctrl/trigger_snapshot",
    "/v1/ctrl/trigger_transfer_leader?to=0",
    "/v1/features/set?feature=dummy&enable=true",
];

/// An endpoint that changes the cluster serves POST and, until the clients
/// that still send GET are gone, GET; it refuses every other method.
#[test(harness = meta_service_test_harness::<DatabendRuntime, _, _>)]
#[fastrace::trace]
async fn test_state_changing_endpoints_serve_post_and_get() -> anyhow::Result<()> {
    let (_tc, router) = admin_router(None).await?;

    for path in STATE_CHANGING_PATHS {
        for method in [Method::POST, Method::GET] {
            let resp = send(&router, method.clone(), path, None).await;
            assert_ne!(
                resp.status(),
                StatusCode::METHOD_NOT_ALLOWED,
                "{method} {path} reaches its handler"
            );
        }
        for method in [Method::PUT, Method::DELETE, Method::PATCH] {
            let resp = send(&router, method.clone(), path, None).await;
            assert_eq!(
                resp.status(),
                StatusCode::METHOD_NOT_ALLOWED,
                "{method} {path}"
            );
        }
    }

    for method in [Method::POST, Method::GET] {
        let resp = send(&router, method.clone(), "/v1/ctrl/trigger_snapshot", None).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "{method} triggers a snapshot"
        );
    }
    Ok(())
}
