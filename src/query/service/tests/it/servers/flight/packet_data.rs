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

use arrow_flight::FlightData;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_exception::StackTrace;
use databend_query::servers::flight::v1::packets::DataPacket;

#[test]
fn test_error_code_flight_data_roundtrip() -> Result<()> {
    let error_code = ErrorCode::create(
        1,
        "test_name",
        String::from("test_message"),
        String::new(),
        None,
        StackTrace::capture(),
    )
    .set_span(Some((0..1).into()));
    let backtrace_str = error_code.backtrace_str();

    let flight_data = FlightData::try_from(DataPacket::ErrorCode(error_code))?;
    assert_eq!(flight_data.app_metadata.as_ref(), &[0x02]);
    assert_eq!(flight_data.data_header.as_ref(), &1u16.to_be_bytes());

    let DataPacket::ErrorCode(error_code) = DataPacket::try_from(flight_data)? else {
        panic!("expected DataPacket::ErrorCode");
    };
    assert_eq!(1, error_code.code());
    assert_eq!(String::from("test_name"), error_code.name());
    assert_eq!(String::from("test_message"), error_code.message());
    assert_eq!(backtrace_str, error_code.backtrace_str());
    assert_eq!(error_code.span(), Some((0..1).into()));
    Ok(())
}
