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

use arrow_flight::FlightData;
use tonic::Code;
use tonic::Status;

use crate::ErrorCode;
use crate::Result;
use crate::SerializedError;

impl ErrorCode {
    /// Encodes this error as a status for a query Flight RPC.
    pub fn into_flight_status(self) -> Status {
        let error = SerializedError {
            code: self.code(),
            name: self.name(),
            message: self.message(),
            span: self.span(),
            stacks: self.stacks().iter().map(Into::into).collect(),
            backtrace: self.backtrace,
        };

        match serde_json::to_vec(&error) {
            // h2 uses Internal for transport failures. Use Unknown for query errors.
            Ok(details) => Status::with_details(Code::Unknown, error.message, details.into()),
            Err(error) => Status::unknown(error.to_string()),
        }
    }
}

impl From<ErrorCode> for FlightData {
    fn from(error: ErrorCode) -> Self {
        let serialized_error =
            serde_json::to_vec::<SerializedError>(&SerializedError::from(&error)).unwrap();

        FlightData {
            data_body: serialized_error.into(),
            app_metadata: vec![0x02].into(),
            data_header: error.code().to_be_bytes().to_vec().into(),
            flight_descriptor: None,
        }
    }
}

impl TryFrom<FlightData> for ErrorCode {
    type Error = ErrorCode;

    fn try_from(flight_data: FlightData) -> Result<Self> {
        match serde_json::from_slice::<SerializedError>(&flight_data.data_body) {
            Err(error) => Ok(ErrorCode::from(error)),
            Ok(serialized_error) => Ok(ErrorCode::from(&serialized_error)),
        }
    }
}
