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

//! Bearer token authentication of the admin HTTP API.
//!
//! The policy lives in `databend-meta`: [`AdminTokenChecker`] decides each
//! request, and counts and logs the decision. This module applies it to the
//! requests of the admin HTTP server.

use std::net::SocketAddr;

use databend_meta::admin_auth::AdminAuthDecision;
use databend_meta::admin_auth::AdminTokenChecker;
use databend_meta::configs::AdminAuthConfig;
use databend_meta::configs::AdminConfig;
use http::StatusCode;
use http::header;
use poem::Endpoint;
use poem::IntoResponse;
use poem::Middleware;
use poem::Request;
use poem::Response;

/// The challenge sent with a refused request.
const CHALLENGE: &str = "Bearer realm=\"databend-meta-admin\"";

/// How the admin API authenticates requests, for the startup output.
///
/// It names the configured tokens, never their values.
pub fn describe_admin_auth(admin: &AdminConfig) -> String {
    let Some(auth) = &admin.auth else {
        return "not configured".to_string();
    };

    let mode = if auth.strict { "strict" } else { "permissive" };
    let names: Vec<&str> = auth.tokens.iter().map(|t| t.name.as_str()).collect();
    format!("{mode}; tokens: {}", names.join(", "))
}

/// Whether the admin API at `listening` serves a request without an accepted
/// token from another host.
///
/// A permissive policy serves such a request just as no policy does: only
/// `strict` keeps it out.
pub(crate) fn serves_unauthenticated_remote_requests(
    admin: &AdminConfig,
    listening: SocketAddr,
) -> bool {
    let strict = admin.auth.as_ref().is_some_and(|auth| auth.strict);
    !strict && !listening.ip().is_loopback()
}

/// The name of the token that a request authenticated with, which
/// [`AdminAuth`] stores in the request extensions.
#[derive(Clone, Debug)]
struct AdminTokenName(String);

/// The name of the token that `req` authenticated with, for a log line.
///
/// It is `-` for a request that presented no accepted token, and for every
/// request when the admin API has no policy.
pub(crate) fn token_name(req: &Request) -> String {
    match req.extensions().get::<AdminTokenName>() {
        Some(AdminTokenName(name)) => name.clone(),
        None => "-".to_string(),
    }
}

/// Applies the admin API's authentication policy to every request of the
/// endpoint it wraps.
///
/// Without a policy it serves every request, as the admin API did before it
/// had one.
pub(crate) struct AdminAuth {
    checker: Option<AdminTokenChecker>,
}

impl AdminAuth {
    pub(crate) fn new(auth: Option<&AdminAuthConfig>) -> Self {
        Self {
            checker: auth.map(AdminTokenChecker::new),
        }
    }
}

impl<E: Endpoint> Middleware<E> for AdminAuth {
    type Output = AdminAuthEndpoint<E>;

    fn transform(&self, ep: E) -> Self::Output {
        AdminAuthEndpoint {
            ep,
            checker: self.checker.clone(),
        }
    }
}

pub(crate) struct AdminAuthEndpoint<E> {
    ep: E,
    checker: Option<AdminTokenChecker>,
}

impl<E: Endpoint> Endpoint for AdminAuthEndpoint<E> {
    type Output = Response;

    async fn call(&self, mut req: Request) -> poem::Result<Self::Output> {
        if let Some(checker) = &self.checker {
            let authorization = req.headers().get(header::AUTHORIZATION);
            let authorization = authorization.map(|value| value.as_bytes());
            let remote = req.remote_addr().as_socket_addr().copied();

            // The path goes to the log; the query string, which the caller may
            // fill with anything, does not.
            match checker.check(authorization, remote, req.uri().path()) {
                AdminAuthDecision::Authenticated(name) => {
                    let name = AdminTokenName(name.to_string());
                    req.extensions_mut().insert(name);
                }
                AdminAuthDecision::Passed(_reason) => {}
                AdminAuthDecision::Refused(reason) => return Ok(refused(reason)),
            }
        }

        let resp = self.ep.call(req).await?;
        Ok(resp.into_response())
    }
}

/// The answer to a refused request: `401` with a bearer challenge, and the
/// reason in the body, never a token.
fn refused(reason: &str) -> Response {
    Response::builder()
        .status(StatusCode::UNAUTHORIZED)
        .header(header::WWW_AUTHENTICATE, CHALLENGE)
        .body(format!("admin token is {reason}"))
}

#[cfg(test)]
mod tests {
    use databend_meta::Secret;
    use databend_meta::configs::AdminAuthConfig;
    use databend_meta::configs::AdminConfig;
    use databend_meta::configs::AdminToken;
    use http::StatusCode;
    use http::header;
    use poem::Endpoint;
    use poem::EndpointExt;
    use poem::Request;
    use poem::Response;
    use poem::endpoint::make_sync;

    use super::AdminAuth;
    use super::describe_admin_auth;
    use super::serves_unauthenticated_remote_requests;
    use super::token_name;

    const ROLLOUT_TOKEN: &str = "rollout-token-for-tests-0000000000000000";
    const OPS_TOKEN: &str = "ops-token-for-tests-00000000000000000000";

    fn policy(strict: bool) -> AdminAuthConfig {
        AdminAuthConfig {
            tokens: vec![
                AdminToken {
                    name: "rollout".to_string(),
                    token: Secret::new(ROLLOUT_TOKEN),
                },
                AdminToken {
                    name: "ops".to_string(),
                    token: Secret::new(OPS_TOKEN),
                },
            ],
            strict,
        }
    }

    /// An endpoint that answers with the token name it sees, behind `auth`.
    fn echo_token_name(auth: Option<AdminAuthConfig>) -> impl Endpoint<Output = Response> {
        let ep = make_sync(|req: Request| token_name(&req));
        ep.with(AdminAuth::new(auth.as_ref()))
    }

    async fn call(ep: &impl Endpoint<Output = Response>, authorization: Option<&str>) -> Response {
        let mut req = Request::builder();
        if let Some(value) = authorization {
            req = req.header(header::AUTHORIZATION, value);
        }
        ep.get_response(req.finish()).await
    }

    #[test]
    fn test_describe_admin_auth() {
        let mut admin = AdminConfig::default();
        assert_eq!(describe_admin_auth(&admin), "not configured");

        admin.auth = Some(policy(true));
        assert_eq!(describe_admin_auth(&admin), "strict; tokens: rollout, ops");

        admin.auth = Some(policy(false));
        let described = describe_admin_auth(&admin);
        assert_eq!(described, "permissive; tokens: rollout, ops");
        assert!(!described.contains(OPS_TOKEN));
    }

    /// Only a strict policy, or a loopback listener, keeps a request without a
    /// token from another host out.
    #[test]
    fn test_serves_unauthenticated_remote_requests() {
        let public = "0.0.0.0:28002".parse().unwrap();
        let loopback = "127.0.0.1:28002".parse().unwrap();

        let mut admin = AdminConfig::default();
        assert!(serves_unauthenticated_remote_requests(&admin, public));
        assert!(!serves_unauthenticated_remote_requests(&admin, loopback));

        admin.auth = Some(policy(false));
        let permissive = serves_unauthenticated_remote_requests(&admin, public);
        assert!(permissive, "a permissive policy serves it too");

        admin.auth = Some(policy(true));
        assert!(!serves_unauthenticated_remote_requests(&admin, public));
    }

    /// Each accepted token reaches the handler under its own name.
    #[tokio::test]
    async fn test_accepted_token_reaches_the_handler_by_name() -> anyhow::Result<()> {
        let ep = echo_token_name(Some(policy(true)));

        for (token, name) in [(ROLLOUT_TOKEN, "rollout"), (OPS_TOKEN, "ops")] {
            let resp = call(&ep, Some(&format!("Bearer {token}"))).await;
            assert_eq!(resp.status(), StatusCode::OK);
            assert_eq!(resp.into_body().into_string().await?, name);
        }
        Ok(())
    }

    /// In strict mode, a request without an accepted token gets `401` and a
    /// bearer challenge, and the body tells why but holds no token. A valid
    /// token under another scheme is not accepted either.
    #[tokio::test]
    async fn test_strict_refuses_a_request_without_an_accepted_token() -> anyhow::Result<()> {
        let ep = echo_token_name(Some(policy(true)));

        let cases = [
            (None, "missing"),
            (
                Some("Bearer not-a-configured-token".to_string()),
                "unaccepted",
            ),
            (Some(format!("Basic {OPS_TOKEN}")), "unaccepted"),
        ];
        for (authorization, reason) in cases {
            let resp = call(&ep, authorization.as_deref()).await;
            assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "{authorization:?}");

            let challenge = resp.headers().get(header::WWW_AUTHENTICATE);
            let challenge = challenge.map(|v| v.to_str().unwrap().to_string());
            let expected = "Bearer realm=\"databend-meta-admin\"";
            assert_eq!(challenge.as_deref(), Some(expected));

            let body = resp.into_body().into_string().await?;
            assert_eq!(body, format!("admin token is {reason}"));
        }
        Ok(())
    }

    /// A request without a token is served in permissive mode, and when the
    /// admin API has no policy, as it was before the policy existed.
    #[tokio::test]
    async fn test_request_without_a_token_is_served_unless_strict() -> anyhow::Result<()> {
        for auth in [Some(policy(false)), None] {
            let ep = echo_token_name(auth);
            let resp = call(&ep, None).await;
            assert_eq!(resp.status(), StatusCode::OK);
            assert!(resp.headers().get(header::WWW_AUTHENTICATE).is_none());
            assert_eq!(resp.into_body().into_string().await?, "-");
        }

        // Without a policy, a token is not checked, and names nothing.
        let ep = echo_token_name(None);
        let resp = call(&ep, Some(&format!("Bearer {OPS_TOKEN}"))).await;
        assert_eq!(resp.into_body().into_string().await?, "-");
        Ok(())
    }
}
