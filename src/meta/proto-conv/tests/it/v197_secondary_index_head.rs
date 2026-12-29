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

use databend_common_expression::TableDataType;
use databend_common_meta_app::schema::secondary_index::SecondaryIndexHead;
use databend_common_meta_app::schema::secondary_index::SecondaryIndexSnapshot;
use fastrace::func_name;

use crate::common;

#[test]
fn test_decode_v197_secondary_index_head() -> anyhow::Result<()> {
    let head = SecondaryIndexHead {
        key_type: TableDataType::String.wrap_nullable(),
        gc_before_ms: 1000,
        snapshot: Some(SecondaryIndexSnapshot {
            format_version: 1,
            manifest: "m".into(),
            segments: "s".into(),
            blocks: "b".into(),
            blocks_footer_offset: 42,
        }),
    };
    common::test_pb_from_to(func_name!(), head.clone())?;
    // Frozen wire representation for independent index publications.
    let secondary_index_head_v197 = vec![
        10, 20, 178, 2, 10, 146, 2, 0, 160, 6, 197, 1, 168, 6, 24, 160, 6, 197, 1, 168, 6, 24, 16,
        232, 7, 26, 13, 8, 1, 18, 1, 109, 26, 1, 115, 34, 1, 98, 40, 42, 160, 6, 197, 1, 168, 6,
        197, 1,
    ];
    common::test_load_old(func_name!(), &secondary_index_head_v197, 197, head)?;
    Ok(())
}
