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

mod flight_client;
mod flight_service;
pub(crate) mod keep_alive;
mod request_builder;
pub mod v1;

pub use flight_client::DoExchangeParams;
pub use flight_client::FlightClient;
pub use flight_client::FlightExchange;
pub(crate) use flight_client::FlightOperation;
pub use flight_client::FlightReceiver;
pub use flight_client::FlightSender;
pub use flight_client::NotifyingFlightStream;
pub(crate) use flight_client::add_flight_error_context;
pub use flight_service::FlightService;

/// Local result of offering data to an exchange, not a delivery acknowledgement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SendOutcome {
    Accepted,
    ReceiverClosed,
}
