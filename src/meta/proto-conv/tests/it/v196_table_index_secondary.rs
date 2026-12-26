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
use databend_common_meta_app::schema as mt;
use databend_common_proto_conv::FromToProto;
use fastrace::func_name;
use maplit::btreemap;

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
fn test_decode_v196_table_index_secondary() -> anyhow::Result<()> {
    let table_meta_v196: Vec<u8> = vec![
        10, 7, 160, 6, 196, 1, 168, 6, 24, 50, 4, 70, 85, 83, 69, 64, 0, 162, 1, 23, 50, 48, 49,
        52, 45, 49, 49, 45, 50, 56, 32, 49, 50, 58, 48, 48, 58, 48, 57, 32, 85, 84, 67, 170, 1, 23,
        50, 48, 49, 52, 45, 49, 49, 45, 50, 57, 32, 49, 50, 58, 48, 48, 58, 49, 48, 32, 85, 84, 67,
        186, 1, 7, 160, 6, 196, 1, 168, 6, 24, 250, 1, 64, 10, 5, 105, 100, 120, 95, 97, 18, 55,
        10, 5, 105, 100, 120, 95, 97, 18, 1, 0, 24, 1, 34, 32, 48, 102, 55, 98, 51, 101, 57, 97,
        54, 99, 50, 100, 52, 101, 56, 102, 57, 97, 49, 98, 50, 99, 51, 100, 52, 101, 53, 102, 54,
        97, 55, 98, 48, 1, 160, 6, 196, 1, 168, 6, 24, 250, 1, 64, 10, 5, 105, 100, 120, 95, 98,
        18, 55, 10, 5, 105, 100, 120, 95, 98, 18, 1, 1, 24, 1, 34, 32, 48, 102, 55, 98, 51, 101,
        57, 97, 54, 99, 50, 100, 52, 101, 56, 102, 57, 97, 49, 98, 50, 99, 51, 100, 52, 101, 53,
        102, 54, 97, 55, 98, 48, 5, 160, 6, 196, 1, 168, 6, 24, 200, 2, 0, 160, 6, 196, 1, 168, 6,
        196, 1,
    ];

    let want = || mt::TableMeta {
        created_on: Utc.with_ymd_and_hms(2014, 11, 28, 12, 0, 9).unwrap(),
        updated_on: Utc.with_ymd_and_hms(2014, 11, 29, 12, 0, 10).unwrap(),
        indexes: btreemap! {
            "idx_a".to_string() => index(mt::TableIndexType::Ngram, "idx_a", 0),
            "idx_b".to_string() => index(mt::TableIndexType::Secondary, "idx_b", 1),
        },
        ..Default::default()
    };

    common::test_pb_from_to(func_name!(), want())?;
    common::test_load_old(func_name!(), table_meta_v196.as_slice(), 196, want())?;

    // Both a base table carrying SECONDARY indexes and a hidden SECONDARY index table
    // require reader version 196, blocking v195 readers from opening hidden tables or
    // reading `IndexType::SECONDARY` in `indexes`.
    let base_pb = want().to_pb();
    assert_eq!(base_pb.min_reader_ver, 196);

    let hidden = mt::TableMeta {
        options: btreemap! {
            mt::OPT_KEY_SECONDARY_INDEX_OF.to_string() => "42".to_string(),
        },
        ..Default::default()
    };
    let hidden_pb = hidden.to_pb();
    assert_eq!(hidden_pb.min_reader_ver, 196);
    assert_eq!(mt::TableMeta::from_pb(hidden_pb)?, hidden);

    // Ordinary tables without SECONDARY indexes keep the baseline min_reader_ver.
    let mut ordinary = want();
    ordinary.indexes.remove("idx_b");
    assert_eq!(
        ordinary.to_pb().min_reader_ver,
        databend_common_proto_conv::MIN_READER_VER
    );

    Ok(())
}

fn index(index_type: mt::TableIndexType, name: &str, column_id: u32) -> mt::TableIndex {
    mt::TableIndex {
        index_type,
        name: name.to_string(),
        column_ids: vec![column_id],
        sync_creation: true,
        version: "0f7b3e9a6c2d4e8f9a1b2c3d4e5f6a7b".to_string(),
        options: btreemap! {},
    }
}
