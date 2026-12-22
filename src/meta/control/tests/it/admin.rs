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

//! The admin client sends POST to the endpoints that change the cluster, and
//! GET to a server that serves them for GET only.

use databend_common_meta_control::admin::MetaAdminClient;
use databend_common_meta_control::admin_client_config::AdminClientConfig;
use poem::Endpoint;
use poem::Route;
use poem::RouteMethod;
use poem::Server;
use poem::endpoint::make_sync;
use poem::http::Method;
use poem::listener::Acceptor;
use poem::listener::Listener;
use poem::listener::TcpListener;
use poem::web::Json;
use serde_json::json;

fn only(method: &Method, ep: impl Endpoint + 'static) -> RouteMethod {
    RouteMethod::new().method(method.clone(), ep)
}

/// Runs every client method that changes the cluster against a server that
/// serves those endpoints for `method` only.
///
/// The server runs in this task, beside the client calls, until they return.
async fn change_the_cluster_on_a_server_for(method: Method) -> anyhow::Result<()> {
    let transfer = json!({"from": 1, "to": 2, "voter_ids": [1, 2]});
    let features = json!({"features": [], "enabled": ["dummy"]});
    let app = Route::new()
        .at(
            "/v1/ctrl/trigger_snapshot",
            only(&method, make_sync(|_| Json(()))),
        )
        .at(
            "/v1/ctrl/trigger_transfer_leader",
            only(&method, make_sync(move |_| Json(transfer.clone()))),
        )
        .at(
            "/v1/features/set",
            only(&method, make_sync(move |_| Json(features.clone()))),
        );

    let acceptor = TcpListener::bind("127.0.0.1:0").into_acceptor().await?;
    let Some(addr) = acceptor.local_addr()[0].as_socket_addr().copied() else {
        anyhow::bail!("the test server listens on no socket address");
    };
    let addr = addr.to_string();
    let server = Server::new_with_acceptor(acceptor).run(app);

    tokio::select! {
        served = server => anyhow::bail!("the test server stopped: {served:?}"),
        changed = change_the_cluster(&addr) => changed,
    }
}

/// Calls every client method that changes the cluster against `addr`.
async fn change_the_cluster(addr: &str) -> anyhow::Result<()> {
    let client = MetaAdminClient::new(addr, &AdminClientConfig::default())?;

    client.trigger_snapshot().await?;

    let transfer = client.transfer_leader(Some(2)).await?;
    assert_eq!(transfer.to, 2);

    let features = client.set_feature("dummy", true).await?;
    assert_eq!(features.enabled, vec!["dummy".to_string()]);
    Ok(())
}

/// The client sends POST to an endpoint that changes the cluster.
#[tokio::test]
async fn test_admin_client_sends_post() -> anyhow::Result<()> {
    change_the_cluster_on_a_server_for(Method::POST).await
}

/// A server older than POST for these endpoints answers POST with `405`; the
/// client then sends GET, which such a server serves.
#[tokio::test]
async fn test_admin_client_sends_get_to_a_server_without_post() -> anyhow::Result<()> {
    change_the_cluster_on_a_server_for(Method::GET).await
}
