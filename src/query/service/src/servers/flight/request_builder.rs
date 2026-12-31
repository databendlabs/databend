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

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use tonic::Request;
use tonic::Status;
use tonic::metadata::MetadataKey;
use tonic::metadata::MetadataValue;

pub struct RequestBuilder<T> {
    request: Request<T>,
}

impl<T> RequestBuilder<T> {
    pub fn create(message: T) -> RequestBuilder<T> {
        RequestBuilder {
            request: Request::new(message),
        }
    }

    pub fn with_metadata(mut self, key: &'static str, value: &str) -> Result<Self> {
        match MetadataValue::try_from(value) {
            Ok(metadata_value) => {
                let metadata_key = MetadataKey::from_static(key);
                self.request
                    .metadata_mut()
                    .insert(metadata_key, metadata_value);
                Ok(self)
            }
            Err(cause) => Err(ErrorCode::BadBytes(format!(
                "Cannot parse query id to MetadataValue, {:?}",
                cause
            ))),
        }
    }

    pub fn build(self) -> Request<T> {
        self.request
    }
}

pub trait RequestGetter {
    fn get_metadata(&self, key: &str) -> std::result::Result<String, Status>;
}

impl<T> RequestGetter for Request<T> {
    fn get_metadata(&self, key: &str) -> std::result::Result<String, Status> {
        let value = self.metadata().get(key).ok_or_else(|| {
            ErrorCode::BadBytes(format!("Must be send {} metadata.", key)).into_flight_status()
        })?;

        value.to_str().map(str::to_owned).map_err(|cause| {
            ErrorCode::BadBytes(format!("Cannot parse metadata value, cause: {:?}", cause))
                .into_flight_status()
        })
    }
}
