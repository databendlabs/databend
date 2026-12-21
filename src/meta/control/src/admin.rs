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

use std::fs;
use std::net::SocketAddr;
use std::net::ToSocketAddrs;

use anyhow::Context;
use databend_meta::Secret;
use databend_meta_admin::v1::features::FeatureResponse;
use reqwest::Certificate;
use reqwest::Client;
use reqwest::Method;
use reqwest::StatusCode;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::admin_client_config::AdminClientConfig;
use crate::admin_client_config::AdminClientTlsConfig;

/// HTTP client for the `databend-meta` admin API.
pub struct MetaAdminClient {
    client: Client,
    endpoint: String,
    /// Sent as `Authorization: Bearer <token>` with every request, when set.
    token: Option<Secret>,
}

impl MetaAdminClient {
    /// A client of the admin API at `addr`, a `host:port`.
    ///
    /// With TLS configured, it fails when the CA certificate cannot be read or
    /// `addr` cannot be resolved.
    pub fn new(addr: &str, config: &AdminClientConfig) -> anyhow::Result<Self> {
        let token = config.token.clone();
        let Some(tls) = &config.tls else {
            return Ok(MetaAdminClient {
                client: Client::new(),
                endpoint: format!("http://{}", addr),
                token,
            });
        };

        let (client, endpoint) = Self::tls_client(addr, tls)?;
        Ok(MetaAdminClient {
            client,
            endpoint,
            token,
        })
    }

    /// An HTTPS client that trusts only the configured CA, and the URL to send
    /// its requests to.
    ///
    /// The URL names `domain_name`, so that the server certificate is checked
    /// against it, and the client resolves that name to `addr`: an operator can
    /// reach a node by its IP address while its certificate names a domain.
    fn tls_client(addr: &str, tls: &AdminClientTlsConfig) -> anyhow::Result<(Client, String)> {
        let pem = fs::read(&tls.ca_cert).with_context(|| {
            format!(
                "failed to read admin TLS CA certificate from {:?}",
                tls.ca_cert
            )
        })?;
        let ca = Certificate::from_pem(&pem).with_context(|| {
            format!(
                "admin TLS CA certificate {:?} is not a PEM certificate",
                tls.ca_cert
            )
        })?;

        let addrs: Vec<SocketAddr> = addr
            .to_socket_addrs()
            .with_context(|| format!("failed to resolve admin API address {addr}"))?
            .collect();
        let Some(port) = addrs.first().map(|a| a.port()) else {
            anyhow::bail!("admin API address {addr} resolves to no address");
        };

        let client = Client::builder()
            .tls_built_in_root_certs(false)
            .add_root_certificate(ca)
            .resolve_to_addrs(&tls.domain_name, &addrs)
            .build()?;
        let endpoint = format!("https://{}:{port}", tls.domain_name);
        Ok((client, endpoint))
    }

    /// Send a request and return its response, whatever its status.
    async fn send(&self, method: Method, path: &str) -> anyhow::Result<reqwest::Response> {
        let mut req = self
            .client
            .request(method, format!("{}{path}", self.endpoint));
        if let Some(token) = &self.token {
            req = req.bearer_auth(token.expose());
        }
        Ok(req.send().await?)
    }

    /// Send a GET request and return the response on success,
    /// or an error containing the status code and response body on failure.
    async fn checked_get(&self, path: &str) -> anyhow::Result<reqwest::Response> {
        let resp = self.send(Method::GET, path).await?;
        self.checked(resp).await
    }

    /// Send a POST request to an endpoint that changes the cluster, and return
    /// the response as [`Self::checked_get`] does.
    ///
    /// A server older than POST for these endpoints serves them for GET only
    /// and answers POST with `405 Method Not Allowed`; the request is then sent
    /// again as GET, so that this client still works with such a server.
    async fn checked_post(&self, path: &str) -> anyhow::Result<reqwest::Response> {
        let mut resp = self.send(Method::POST, path).await?;
        if resp.status() == StatusCode::METHOD_NOT_ALLOWED {
            resp = self.send(Method::GET, path).await?;
        }
        self.checked(resp).await
    }

    /// `resp` if it succeeded, or an error with its status code and body.
    ///
    /// The status code stays in the error, so that a caller can tell a refused
    /// token, `401`, from a node that is not the leader, `404`.
    async fn checked(&self, resp: reqwest::Response) -> anyhow::Result<reqwest::Response> {
        let status = resp.status();
        if status.is_success() {
            return Ok(resp);
        }

        let data = resp.bytes().await?;
        let msg = String::from_utf8_lossy(&data);
        if status == StatusCode::UNAUTHORIZED {
            let hint = match self.token {
                None => "the admin API requires a token: pass it with --admin-token-file",
                Some(_) => "the admin API does not accept the token of --admin-token-file",
            };
            return Err(anyhow::anyhow!("status code: {status}, msg: {msg}; {hint}"));
        }
        Err(anyhow::anyhow!("status code: {status}, msg: {msg}"))
    }

    /// Send a POST request to an endpoint that changes the cluster, and
    /// deserialize the JSON response.
    async fn post_json<T: DeserializeOwned>(&self, path: &str) -> anyhow::Result<T> {
        let resp = self.checked_post(path).await?;
        Ok(resp.json().await?)
    }

    /// Send a GET request and deserialize the JSON response.
    async fn get_json<T: DeserializeOwned>(&self, path: &str) -> anyhow::Result<T> {
        let resp = self.checked_get(path).await?;
        Ok(resp.json().await?)
    }

    /// The status of this node, as the JSON object the server sends.
    ///
    /// The server's status type is serialize-only, and its fields differ
    /// across server versions, so the client keeps the JSON as it is: a Lua
    /// script gets every field the node reports, from a node of any version.
    pub async fn status(&self) -> anyhow::Result<serde_json::Value> {
        self.get_json("/v1/cluster/status").await
    }

    /// Transfer raft leadership to the specified node, or to a random voter if `target` is `None`.
    pub async fn transfer_leader(
        &self,
        target: Option<u64>,
    ) -> anyhow::Result<AdminTransferLeaderResponse> {
        let mut path = "/v1/ctrl/trigger_transfer_leader".to_string();
        if let Some(to) = target {
            path = format!("{path}?to={to}");
        }
        self.post_json(&path).await
    }

    /// Trigger a raft snapshot on this node.
    pub async fn trigger_snapshot(&self) -> anyhow::Result<()> {
        self.checked_post("/v1/ctrl/trigger_snapshot").await?;
        Ok(())
    }

    /// Enable or disable a feature flag.
    pub async fn set_feature(
        &self,
        feature: &str,
        enable: bool,
    ) -> anyhow::Result<FeatureResponse> {
        self.post_json(&format!(
            "/v1/features/set?feature={feature}&enable={enable}"
        ))
        .await
    }

    /// List all feature flags and their current states.
    pub async fn list_features(&self) -> anyhow::Result<FeatureResponse> {
        self.get_json("/v1/features/list").await
    }

    /// Retrieve Prometheus-format metrics from this node.
    pub async fn get_metrics(&self) -> anyhow::Result<String> {
        let resp = self.checked_get("/v1/metrics").await?;
        Ok(resp.text().await?)
    }
}

#[derive(Serialize, Deserialize, Debug)]
pub struct AdminTransferLeaderResponse {
    pub from: u64,
    pub to: u64,
    pub voter_ids: Vec<u64>,
}
