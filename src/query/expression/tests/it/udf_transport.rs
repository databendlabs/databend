// Copyright 2022 Datafuse Labs.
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

use std::future::poll_fn;
use std::time::Duration;

use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::types::DataType;
use databend_common_expression::udf_client::UDFFlightClient;
use databend_common_expression::udf_client::error_kind;
use tokio::net::TcpListener;
use tokio::time::timeout;
use tonic::codegen::http::Response;

async fn exchange_failure(reset: bool) -> anyhow::Result<String> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = format!("http://{}", listener.local_addr()?);
    let endpoint = UDFFlightClient::build_endpoint(&addr, 3, 1, "udf-test")?;
    let client = async {
        let mut client = UDFFlightClient::connect("f", endpoint, 3, 1024).await?;
        let args = vec![BlockEntry::from(Column::Null { len: 1 })];
        let result = client
            .do_exchange("f", "f", Some(1), args, &DataType::Null)
            .await;
        anyhow::Ok(result.unwrap_err().message())
    };
    let server = async {
        let (socket, _) = listener.accept().await?;
        let mut conn = h2::server::handshake(socket).await?;
        let (_request, mut respond) = conn.accept().await.unwrap()?;
        if reset {
            let headers = Response::builder()
                .header("content-type", "application/grpc")
                .body(())?;
            let mut stream = respond.send_response(headers, false)?;
            // Drive the connection first so headers are flushed before the PING.
            let mut ping = conn.ping_pong().unwrap();
            tokio::select! {
                biased;
                _ = poll_fn(|cx| conn.poll_closed(cx)) => anyhow::bail!("closed before reset"),
                pong = ping.ping(h2::Ping::opaque()) => pong?,
            };
            stream.send_reset(h2::Reason::INTERNAL_ERROR);
        }
        // Without a response the client must hit its own request timeout.
        poll_fn(|cx| conn.poll_closed(cx)).await?;
        anyhow::bail!("unexpected disconnect")
    };
    tokio::select! {
        result = server => result,
        result = timeout(Duration::from_secs(5), client) => result?,
    }
}

#[tokio::test]
async fn local_request_timeout() -> anyhow::Result<()> {
    let message = exchange_failure(false).await?;
    assert_eq!(error_kind(&message), "RequestTimeout", "{message}");
    Ok(())
}

#[tokio::test]
async fn remote_reset_after_response_headers() -> anyhow::Result<()> {
    let message = exchange_failure(true).await?;
    assert!(message.contains("may already have executed"), "{message}");
    assert!(
        message.contains("Retry only if replay is safe"),
        "{message}"
    );
    assert_eq!(error_kind(&message), "ConnectionReset", "{message}");
    Ok(())
}
