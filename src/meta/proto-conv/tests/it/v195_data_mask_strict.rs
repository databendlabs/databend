// Copyright 2023 Datafuse Labs.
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

use chrono::TimeZone;
use chrono::Utc;
use databend_common_proto_conv::FromToProto;
use databend_common_proto_conv::MIN_READER_VER;
use fastrace::func_name;

use crate::common;

// These bytes are built when a new version in introduced,
// and are kept for backward compatibility test.
//
// *************************************************************
// * These messages should never be updated,                   *
// * only be added when a new version is added,                *
// * or be removed when an old version is no longer supported. *
// *************************************************************
//
// The message bytes are built from the output of `test_pb_from_to()`
#[test]
fn test_decode_v195_data_mask_strict() -> anyhow::Result<()> {
    let datamask_meta_v195: Vec<u8> = vec![
        18, 6, 83, 116, 114, 105, 110, 103, 26, 23, 105, 102, 40, 118, 105, 115, 105, 98, 108, 101,
        44, 32, 118, 97, 108, 44, 32, 39, 42, 42, 42, 39, 41, 42, 23, 50, 48, 50, 54, 45, 49, 50,
        45, 49, 54, 32, 49, 50, 58, 48, 48, 58, 48, 57, 32, 85, 84, 67, 58, 13, 10, 3, 118, 97,
        108, 18, 6, 83, 116, 114, 105, 110, 103, 58, 18, 10, 7, 118, 105, 115, 105, 98, 108, 101,
        18, 7, 66, 111, 111, 108, 101, 97, 110, 64, 1, 160, 6, 195, 1, 168, 6, 24,
    ];

    let want = || databend_common_meta_app::data_mask::DatamaskMeta {
        args: vec![
            ("val".to_string(), "String".to_string()),
            ("visible".to_string(), "Boolean".to_string()),
        ],
        return_type: "String".to_string(),
        body: "if(visible, val, '***')".to_string(),
        comment: None,
        create_on: Utc.with_ymd_and_hms(2026, 12, 16, 12, 0, 9).unwrap(),
        update_on: None,
        strict: true,
    };

    common::test_pb_from_to(func_name!(), want())?;
    common::test_load_old(func_name!(), datamask_meta_v195.as_slice(), 195, want())?;

    // A reader that does not know the flag applies the policy as before,
    // which a strict body allows, so it is not locked out.
    assert_eq!(want().to_pb().min_reader_ver, MIN_READER_VER);

    Ok(())
}
