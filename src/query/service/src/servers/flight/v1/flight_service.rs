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

use std::pin::Pin;

use arrow_flight::Action;
use arrow_flight::ActionType;
use arrow_flight::Criteria;
use arrow_flight::Empty;
use arrow_flight::FlightData;
use arrow_flight::FlightDescriptor;
use arrow_flight::FlightInfo;
use arrow_flight::HandshakeRequest;
use arrow_flight::HandshakeResponse;
use arrow_flight::PollInfo;
use arrow_flight::PutResult;
use arrow_flight::Result as FlightResult;
use arrow_flight::SchemaResult;
use arrow_flight::Ticket;
use arrow_flight::flight_service_server::FlightService;
use databend_common_base::runtime::GlobalIORuntime;
use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use fastrace::func_path;
use fastrace::prelude::*;
use futures_util::stream;
use tokio_stream::Stream;
use tokio_stream::StreamExt;
use tonic::Request;
use tonic::Response as RawResponse;
use tonic::Status;
use tonic::Streaming;

use crate::servers::flight::request_builder::RequestGetter;
use crate::servers::flight::v1::actions::FlightActions;
use crate::servers::flight::v1::actions::SECONDARY_INDEX;
use crate::servers::flight::v1::actions::flight_actions;
use crate::servers::flight::v1::exchange::DataExchangeManager;
use crate::servers::flight::v1::network::MAX_FRAMES_IN_FLIGHT;

pub type FlightStream<T> =
    Pin<Box<dyn Stream<Item = Result<T, tonic::Status>> + Send + Sync + 'static>>;

pub struct DatabendQueryFlightService {
    actions: FlightActions,
}

impl DatabendQueryFlightService {
    pub fn create() -> Self {
        DatabendQueryFlightService {
            actions: flight_actions(),
        }
    }
}

type Response<T> = Result<RawResponse<T>, Status>;
type StreamReq<T> = Request<Streaming<T>>;

#[async_trait::async_trait]
impl FlightService for DatabendQueryFlightService {
    type HandshakeStream = FlightStream<HandshakeResponse>;

    #[async_backtrace::framed]
    async fn handshake(&self, _: StreamReq<HandshakeRequest>) -> Response<Self::HandshakeStream> {
        Result::Err(Status::unimplemented(
            "DatabendQuery does not implement handshake.",
        ))
    }

    type ListFlightsStream = FlightStream<FlightInfo>;

    #[async_backtrace::framed]
    async fn list_flights(&self, _: Request<Criteria>) -> Response<Self::ListFlightsStream> {
        Result::Err(Status::unimplemented(
            "DatabendQuery does not implement list_flights.",
        ))
    }

    #[async_backtrace::framed]
    async fn get_flight_info(&self, _: Request<FlightDescriptor>) -> Response<FlightInfo> {
        Err(Status::unimplemented(
            "DatabendQuery does not implement get_flight_info.",
        ))
    }

    #[async_backtrace::framed]
    async fn poll_flight_info(&self, _request: Request<FlightDescriptor>) -> Response<PollInfo> {
        Err(Status::unimplemented(
            "DatabendQuery does not implement poll_flight_info.",
        ))
    }

    #[async_backtrace::framed]
    async fn get_schema(&self, _: Request<FlightDescriptor>) -> Response<SchemaResult> {
        Err(Status::unimplemented(
            "DatabendQuery does not implement get_schema.",
        ))
    }

    type DoGetStream = FlightStream<FlightData>;

    #[async_backtrace::framed]
    async fn do_get(&self, request: Request<Ticket>) -> Response<Self::DoGetStream> {
        let root = databend_common_tracing::start_trace_for_remote_request(func_path!(), &request);
        let _guard = root.set_local_parent();

        match request.get_metadata("x-type")?.as_str() {
            "request_server_exchange" => {
                let target = request.get_metadata("x-target")?;
                let query_id = request.get_metadata("x-query-id")?;
                let receiver = DataExchangeManager::instance()
                    .handle_statistics_exchange(query_id, target)
                    .map_err(ErrorCode::into_flight_status)?;
                Ok(RawResponse::new(Box::pin(receiver)))
            }
            "exchange_fragment" => {
                let query_id = request.get_metadata("x-query-id")?;
                let channel_id = request.get_metadata("x-channel-id")?;
                let receiver = DataExchangeManager::instance()
                    .handle_exchange_fragment(query_id, channel_id)
                    .map_err(ErrorCode::into_flight_status)?;
                Ok(RawResponse::new(Box::pin(receiver)))
            }
            exchange_type => Err(Status::unimplemented(format!(
                "Unimplemented exchange type: {:?}",
                exchange_type
            ))),
        }
    }

    type DoPutStream = FlightStream<PutResult>;

    #[async_backtrace::framed]
    async fn do_put(&self, _req: StreamReq<FlightData>) -> Response<Self::DoPutStream> {
        Err(Status::unimplemented("unimplemented do_put"))
    }

    type DoExchangeStream = FlightStream<FlightData>;

    #[async_backtrace::framed]
    async fn do_exchange(&self, req: StreamReq<FlightData>) -> Response<Self::DoExchangeStream> {
        let params_json = req.get_metadata("x-exchange-params")?;
        let params: crate::servers::flight::DoExchangeParams = serde_json::from_str(&params_json)
            .map_err(|e| {
            Status::invalid_argument(format!("Failed to parse DoExchangeParams: {}", e))
        })?;

        let router = DataExchangeManager::instance()
            .handle_do_exchange(
                &params.query_id,
                &params.exchange_id,
                params.num_threads,
                params.max_bytes_per_connection,
            )
            .map_err(ErrorCode::into_flight_status)?;

        let mut stream = req.into_inner();
        // A response per request in flight.
        let (tx, rx) = async_channel::bounded(MAX_FRAMES_IN_FLIGHT);

        GlobalIORuntime::instance().spawn(async move {
            while let Some(result) = stream.next().await {
                let Ok(flight_data) = result else {
                    break;
                };

                if router.route_frame(flight_data).await.is_err() {
                    // Receiver closed
                    break;
                }

                // Send pong (empty response signals readiness for next ping)
                if tx.send(Ok(FlightData::default())).await.is_err() {
                    break;
                }
            }
            // Dropping the router releases this connection's channel senders.
        });

        Ok(RawResponse::new(Box::pin(rx)))
    }

    type DoActionStream = Pin<Box<dyn Stream<Item = Result<FlightResult, Status>> + Send>>;

    #[async_backtrace::framed]
    async fn do_action(&self, request: Request<Action>) -> Response<Self::DoActionStream> {
        let root = databend_common_tracing::start_trace_for_remote_request(func_path!(), &request);

        let secret = request.get_metadata("secret")?;

        let config = GlobalConfig::instance();
        if secret != config.query.node_secret {
            let error = ErrorCode::AuthenticateFailure(format!(
                "authenticate failure while flight, node: {}",
                config.query.node_id,
            ));
            return Err(error.into_flight_status());
        }

        let action = request.into_inner();
        let work = self
            .actions
            .do_action(&action.r#type, &action.body)
            .map_err(ErrorCode::into_flight_status)?
            .in_span(root);
        let result = async move {
            let body = work.await.map_err(ErrorCode::into_flight_status)?;
            Ok(FlightResult { body: body.into() })
        };
        if action.r#type == SECONDARY_INDEX {
            // Send headers before shard work starts. The response stream owns
            // the work until completion or client cancellation.
            return Ok(RawResponse::new(Box::pin(stream::once(result))));
        }
        Ok(RawResponse::new(Box::pin(tokio_stream::once(Ok(
            result.await?
        )))))
    }

    type ListActionsStream = FlightStream<ActionType>;

    #[async_backtrace::framed]
    async fn list_actions(&self, _: Request<Empty>) -> Response<Self::ListActionsStream> {
        Ok(RawResponse::new(Box::pin(stream::empty())))
    }
}
