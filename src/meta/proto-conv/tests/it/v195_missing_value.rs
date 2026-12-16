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

use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::types::PersistedScalar;
use databend_common_proto_conv::FromToProto;
use databend_common_proto_conv::MIN_READER_VER;
use fastrace::func_name;

use crate::common;

#[test]
fn test_decode_v195_missing_value() -> anyhow::Result<()> {
    let mut field = TableField::new("ts", TableDataType::Timestamp);
    assert_eq!(field.to_pb().min_reader_ver, MIN_READER_VER);
    field.missing_value = Some(PersistedScalar::Timestamp(123456));
    assert_eq!(field.to_pb().min_reader_ver, 195);
    let encoded = [
        10, 2, 116, 115, 26, 10, 162, 2, 0, 160, 6, 195, 1, 168, 6, 24, 58, 11, 32, 128, 137, 15,
        160, 6, 195, 1, 168, 6, 24, 160, 6, 195, 1, 168, 6, 195, 1,
    ];
    common::test_pb_from_to(func_name!(), field.clone())?;
    common::test_load_old(func_name!(), &encoded, 195, field)?;
    Ok(())
}
