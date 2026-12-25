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

use std::sync::Arc;

use databend_common_column::types::timestamp_tz;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::ChunkIndex;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::DataBlockVec;
use databend_common_expression::FromData;
use databend_common_expression::LimitType;
use databend_common_expression::Scalar;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::types::BinaryType;
use databend_common_expression::types::BooleanType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DateType;
use databend_common_expression::types::Int32Type;
use databend_common_expression::types::Int64Type;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::StringType;
use databend_common_expression::types::TimestampType;
use databend_common_expression::types::UInt64Type;
use databend_common_expression::types::decimal::Decimal128Type;
use proptest::prelude::*;

const MAX_ROWS: usize = 64;
const MAX_SPLITS: usize = 32;
const MAX_LIMIT: usize = 96;

fn assert_blocks_equal(actual: &DataBlock, expected: &DataBlock) {
    assert_eq!(actual.num_rows(), expected.num_rows());
    assert_eq!(actual.num_columns(), expected.num_columns());
    for idx in 0..actual.num_columns() {
        assert_eq!(
            actual.get_by_offset(idx).to_column(),
            expected.get_by_offset(idx).to_column()
        );
    }
}

fn assert_sort_limit_equivalent(
    key_column: Column,
    use_const_key: bool,
    const_index: usize,
    raw_cuts: Vec<usize>,
    asc: bool,
    nulls_first: bool,
    limit_kind: u8,
    limit_value: usize,
) -> Result<()> {
    let num_rows = key_column.len();
    let row_ids = (0..num_rows).map(|i| i as u64).collect::<Vec<_>>();
    let payload = (0..num_rows)
        .map(|i| ((i as i32) * 13) - 97)
        .collect::<Vec<_>>();

    let key_entry = if use_const_key {
        let scalar = key_column
            .index(const_index % num_rows)
            .expect("const index out of bounds")
            .to_owned();
        BlockEntry::new_const_column(key_column.data_type(), scalar, num_rows)
    } else {
        key_column.into()
    };

    let full_block = DataBlock::new(
        vec![
            key_entry,
            UInt64Type::from_data(row_ids).into(),
            Int32Type::from_data(payload).into(),
        ],
        num_rows,
    );

    let mut split_points = raw_cuts
        .into_iter()
        .map(|cut| cut % (num_rows + 1))
        .collect::<Vec<_>>();
    split_points.push(num_rows);
    split_points.sort_unstable();

    let mut blocks = Vec::with_capacity(split_points.len());
    let mut start = 0;
    for end in split_points {
        blocks.push(full_block.slice(start..end));
        start = end;
    }

    let sort_desc: Arc<[SortColumnDescription]> = vec![
        SortColumnDescription {
            offset: 0,
            asc,
            nulls_first,
        },
        SortColumnDescription {
            offset: 1,
            asc: true,
            nulls_first: false,
        },
    ]
    .into();

    let limit = match limit_kind % 3 {
        0 => LimitType::None,
        1 => LimitType::LimitRows(limit_value),
        _ => LimitType::LimitRank(limit_value.max(1)),
    };

    let expected = DataBlock::sort_with_type(DataBlock::concat(&blocks)?, &sort_desc, limit)?;
    let actual = DataBlockVec::from_blocks(blocks)?.sort_limit(sort_desc, limit)?;
    assert_blocks_equal(&actual, &expected);
    Ok(())
}

fn arb_sort_key_column() -> impl Strategy<Value = Column> {
    prop_oneof![
        prop::collection::vec(any::<i64>(), 1..=MAX_ROWS).prop_map(Int64Type::from_data),
        prop::collection::vec(prop::option::of(any::<i64>()), 1..=MAX_ROWS)
            .prop_map(Int64Type::from_opt_data),
        prop::collection::vec(any::<bool>(), 1..=MAX_ROWS).prop_map(BooleanType::from_data),
        prop::collection::vec(prop::option::of(any::<bool>()), 1..=MAX_ROWS)
            .prop_map(BooleanType::from_opt_data),
        prop::collection::vec(
            proptest::string::string_regex("[a-z0-9]{0,8}").expect("invalid regex"),
            1..=MAX_ROWS
        )
        .prop_map(StringType::from_data),
        prop::collection::vec(
            prop::option::of(
                proptest::string::string_regex("[a-z0-9]{0,8}").expect("invalid regex")
            ),
            1..=MAX_ROWS
        )
        .prop_map(StringType::from_opt_data),
        prop::collection::vec(prop::collection::vec(any::<u8>(), 0..8), 1..=MAX_ROWS)
            .prop_map(BinaryType::from_data),
        prop::collection::vec(
            prop::option::of(prop::collection::vec(any::<u8>(), 0..8)),
            1..=MAX_ROWS
        )
        .prop_map(BinaryType::from_opt_data),
        prop::collection::vec(any::<i32>(), 1..=MAX_ROWS).prop_map(DateType::from_data),
        prop::collection::vec(prop::option::of(any::<i32>()), 1..=MAX_ROWS)
            .prop_map(DateType::from_opt_data),
        prop::collection::vec(any::<i64>(), 1..=MAX_ROWS).prop_map(TimestampType::from_data),
        prop::collection::vec(prop::option::of(any::<i64>()), 1..=MAX_ROWS)
            .prop_map(TimestampType::from_opt_data),
        prop::collection::vec(any::<i128>(), 1..=MAX_ROWS)
            .prop_map(|keys| Decimal128Type::from_data_with_size(keys, None)),
        prop::collection::vec(prop::option::of(any::<i128>()), 1..=MAX_ROWS)
            .prop_map(|keys| Decimal128Type::from_opt_data_with_size(keys, None)),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn prop_sort_limit_equivalent_random_type(
        key_column in arb_sort_key_column(),
        use_const_key in any::<bool>(),
        const_index in any::<usize>(),
        cuts in prop::collection::vec(0usize..=MAX_ROWS, 0..=MAX_SPLITS),
        asc in any::<bool>(),
        nulls_first in any::<bool>(),
        limit_kind in any::<u8>(),
        limit_value in 0usize..=MAX_LIMIT,
    ) {
        assert_sort_limit_equivalent(
            key_column,
            use_const_key,
            const_index,
            cuts,
            asc,
            nulls_first,
            limit_kind,
            limit_value,
        ).expect("sort_limit equivalence check failed");
    }
}

fn const_entry(data_type: DataType, scalar: Scalar, num_rows: usize) -> BlockEntry {
    BlockEntry::new_const_column(data_type, scalar, num_rows)
}

fn nullable_null_block(num_rows: usize, start: i32) -> DataBlock {
    DataBlock::new(
        vec![
            Int32Type::from_data((start..start + num_rows as i32).collect::<Vec<_>>()).into(),
            const_entry(
                DataType::Number(NumberDataType::Int64).wrap_nullable(),
                Scalar::Null,
                num_rows,
            ),
            const_entry(DataType::String, Scalar::String("x".to_string()), num_rows),
        ],
        num_rows,
    )
}

#[test]
fn test_take_keeps_const_from_const_blocks() -> Result<()> {
    let blocks = vec![nullable_null_block(3, 0), nullable_null_block(4, 10)];
    let expected = DataBlock::concat(&blocks)?;
    let vec = DataBlockVec::from_blocks(blocks)?;

    let mut indices = ChunkIndex::default();
    indices.push_merge(1, 2);
    indices.push_merge_range(0, 0, 2);
    indices.push_merge(1, 0);
    indices.push_repeat(0, 2, 2);
    let actual = vec.take(&indices);

    assert_eq!(actual.num_rows(), 6);
    assert!(actual.get_by_offset(0).as_column().is_some());
    for offset in [1, 2] {
        let entry = actual.get_by_offset(offset);
        assert!(entry.as_scalar().is_some(), "column {offset} is not const");
        assert_eq!(
            entry.data_type(),
            expected.get_by_offset(offset).data_type()
        );
        assert_eq!(entry.len(), 6);
    }
    assert_eq!(actual.get_by_offset(1).as_scalar(), Some(&Scalar::Null));
    assert_eq!(
        actual.get_by_offset(0).to_column(),
        Int32Type::from_data(vec![12, 0, 1, 10, 2, 2])
    );
    Ok(())
}

#[test]
fn test_take_const_ignores_blocks_not_taken() -> Result<()> {
    // A merge holds blocks it does not take from in this output, such as
    // drained ones replaced by empty columns.
    let column_block = DataBlock::new(
        vec![
            Int32Type::from_data(vec![7, 8]).into(),
            Int64Type::from_opt_data(vec![Some(1), None]).into(),
            StringType::from_data(vec!["a", "b"]).into(),
        ],
        2,
    );
    let mut vec = DataBlockVec::from_blocks(vec![nullable_null_block(2, 0), column_block])?;
    vec.replace_with_empty(1);

    let mut indices = ChunkIndex::default();
    indices.push_merge_range(0, 0, 2);
    let actual = vec.take(&indices);
    assert_eq!(actual.get_by_offset(1).as_scalar(), Some(&Scalar::Null));
    assert_eq!(
        actual.get_by_offset(2).as_scalar(),
        Some(&Scalar::String("x".to_string()))
    );
    Ok(())
}

#[test]
fn test_take_expands_mixed_or_different_const() -> Result<()> {
    let column_block = DataBlock::new(
        vec![
            Int32Type::from_data(vec![7, 8]).into(),
            Int64Type::from_opt_data(vec![Some(1), None]).into(),
            const_entry(DataType::String, Scalar::String("y".to_string()), 2),
        ],
        2,
    );
    let blocks = vec![nullable_null_block(2, 0), column_block];
    let vec = DataBlockVec::from_blocks(blocks)?;

    let mut indices = ChunkIndex::default();
    indices.push_merge(1, 1);
    indices.push_merge(0, 0);
    indices.push_merge(1, 0);
    let actual = vec.take(&indices);

    // Const NULL mixed with a column, and two different constants.
    assert!(actual.get_by_offset(1).as_column().is_some());
    assert!(actual.get_by_offset(2).as_column().is_some());
    assert_eq!(
        actual.get_by_offset(1).to_column(),
        Int64Type::from_opt_data(vec![None, None, Some(1)])
    );
    assert_eq!(
        actual.get_by_offset(2).to_column(),
        StringType::from_data(vec!["y", "x", "y"])
    );
    Ok(())
}

#[test]
fn test_take_expands_equal_const_stored_differently() -> Result<()> {
    // The same instant at two offsets.
    let scalars = [0, 8 * 3600].map(|offset| Scalar::TimestampTz(timestamp_tz::new(0, offset)));
    let block = |scalar: &Scalar| {
        DataBlock::new(
            vec![const_entry(DataType::TimestampTz, scalar.clone(), 1)],
            1,
        )
    };
    let vec = DataBlockVec::from_blocks(scalars.iter().map(block).collect())?;

    let mut indices = ChunkIndex::default();
    indices.push_merge(0, 0);
    indices.push_merge(1, 0);
    let actual = vec.take(&indices);

    for (row, expected) in scalars.iter().enumerate() {
        let actual = actual.get_by_offset(0).index(row).unwrap();
        assert!(actual.same_stored_value(&expected.as_ref()));
    }
    Ok(())
}

#[test]
fn test_encoded_sort_order() -> Result<()> {
    use databend_common_expression::types::DictColumn;
    use databend_common_expression::types::EncodedColumn;
    use databend_common_expression::types::Float64Type;
    use databend_common_expression::types::ForColumn;
    use databend_common_expression::types::NarrowBuffer;
    let dict = |values: Column, keys: &[u64]| {
        let max = values.len().saturating_sub(1) as u64;
        Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn::new(
            NarrowBuffer::pack(keys.iter().copied(), max),
            values,
        ))))
    };
    let for_col = |values: Vec<i64>| {
        let base = *values.iter().min().unwrap() as i128;
        let delta = (*values.iter().max().unwrap() as i128 - base) as u64;
        let deltas =
            NarrowBuffer::pack(values.into_iter().map(|v| (v as i128 - base) as u64), delta);
        Column::Encoded(Box::new(EncodedColumn::For(ForColumn::new(
            DataType::Number(NumberDataType::Int64),
            base,
            delta,
            deltas,
        ))))
    };
    let strings = dict(
        StringType::from_data(vec!["z", "a", "a", "b", "unused"]),
        &[0, 2, 3, 1, 2, 0],
    );
    let mut cases = vec![
        vec![strings.clone()],
        vec![
            strings.clone().wrap_nullable(Some(
                vec![true, false, true, true, false, true]
                    .into_iter()
                    .collect(),
            )),
        ],
        vec![strings.clone().slice(1..5)],
        vec![strings.slice(0..0)],
        vec![dict(Int64Type::from_data(vec![9, -4, -4, 2]), &[
            3, 0, 1, 2, 3, 1,
        ])],
        vec![dict(
            Float64Type::from_data(vec![-0.0, 0.0, f64::NAN, f64::INFINITY, -1.0]),
            &[2, 0, 1, 4, 3, 2],
        )],
        // Different local dictionaries/ranks must use the cross-block fallback.
        vec![
            dict(StringType::from_data(vec!["a", "z"]), &[1, 0]),
            dict(StringType::from_data(vec!["b", "c"]), &[0, 1]),
        ],
        // Same delta does not imply the same value with different FOR bases.
        vec![for_col(vec![-100, -99]), for_col(vec![1000, 1001])],
    ];
    for values in [
        vec![-5, -3, -5, -4],
        vec![i64::MIN, i64::MAX, i64::MIN + 1, i64::MAX - 1],
        vec![7, 7, 7, 7],
        vec![0, 255, 256, 0],
        vec![0, 65535, 65536, 0],
    ] {
        cases.push(vec![for_col(values)]);
    }
    for keys in cases {
        let mut start = 0;
        let blocks = keys
            .into_iter()
            .map(|key| {
                let n = key.len();
                let ids = UInt64Type::from_data((start..start + n as u64).collect::<Vec<_>>());
                start += n as u64;
                DataBlock::new(vec![key.into(), ids.into()], n)
            })
            .collect::<Vec<_>>();
        let plain = DataBlock::concat(
            &blocks
                .iter()
                .map(|block| {
                    DataBlock::new(
                        block
                            .columns()
                            .iter()
                            .map(|entry| BlockEntry::from(entry.to_column().decode_owned()))
                            .collect(),
                        block.num_rows(),
                    )
                })
                .collect::<Vec<_>>(),
        )?;
        for asc in [false, true] {
            for second_key in [false, true] {
                let mut desc = vec![SortColumnDescription {
                    offset: 0,
                    asc,
                    nulls_first: false,
                }];
                if second_key {
                    desc.push(SortColumnDescription {
                        offset: 1,
                        asc: true,
                        nulls_first: false,
                    });
                }
                for limit in [
                    LimitType::None,
                    LimitType::LimitRows(2),
                    LimitType::LimitRank(2),
                ] {
                    let expected = DataBlock::sort_with_type(plain.clone(), &desc, limit)?;
                    let actual = DataBlockVec::from_blocks(blocks.clone())?
                        .sort_limit(desc.clone().into(), limit)?;
                    assert_blocks_equal(&actual, &expected);
                }
            }
        }
    }
    Ok(())
}
