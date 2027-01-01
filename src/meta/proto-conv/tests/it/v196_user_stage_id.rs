// Copyright 2021 Datafuse Labs.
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
use databend_common_meta_app::principal::UserInfo;
use databend_common_proto_conv::FromToProto;
use databend_common_protos::pb;
use fastrace::func_name;
use prost::Message;

use crate::common;

#[test]
fn test_decode_v196_user_stage_id() -> anyhow::Result<()> {
    // Frozen v196 message. Do not regenerate when the schema or writer version changes.
    let bytes = [
        10, 5, 97, 108, 105, 99, 101, 18, 1, 37, 26, 9, 10, 0, 160, 6, 196, 1, 168, 6, 24, 34, 7,
        160, 6, 196, 1, 168, 6, 24, 42, 7, 160, 6, 196, 1, 168, 6, 24, 50, 7, 160, 6, 196, 1, 168,
        6, 24, 90, 23, 50, 48, 50, 54, 45, 49, 50, 45, 50, 49, 32, 48, 48, 58, 48, 48, 58, 48, 48,
        32, 85, 84, 67, 98, 23, 50, 48, 50, 54, 45, 49, 50, 45, 50, 49, 32, 48, 48, 58, 48, 48, 58,
        48, 48, 32, 85, 84, 67, 104, 185, 96, 160, 6, 196, 1, 168, 6, 196, 1,
    ];
    let mut want = UserInfo::new_no_auth("alice", "%");
    want.created_on = Utc.with_ymd_and_hms(2026, 12, 21, 0, 0, 0).unwrap();
    want.update_on = want.created_on;
    want.stage_id = Some(12345);

    // A pre-v196 reader must reject the record rather than ignore the ID.
    assert_eq!(pb::UserInfo::decode(bytes.as_slice())?.min_reader_ver, 196);
    assert_eq!(want.to_pb().min_reader_ver, 196);
    common::test_load_old(func_name!(), &bytes, 196, want)
}
