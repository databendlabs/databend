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

use core::ops::Range;

use databend_common_base::base::OrderedFloat;
use databend_common_column::bitmap::Bitmap;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::DataBlock;
use databend_common_expression::FilterVisitor;
use databend_common_expression::FromData;
use databend_common_expression::IterationStrategy;
use databend_common_expression::RepeatIndex;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::block_debug::assert_block_value_eq;
use databend_common_expression::types::AccessType;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::BooleanType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalScalar;
use databend_common_expression::types::DecimalSize;
use databend_common_expression::types::IntervalType;
use databend_common_expression::types::NullableType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::StringType;
use databend_common_expression::types::ValueType;
use databend_common_expression::types::number::*;
use databend_common_expression::visitor::ValueVisitor;
use goldenfile::Mint;

use crate::DataTypeFilter;
use crate::common::*;
use crate::get_all_test_data_types;
use crate::rand_block_for_all_types;

#[test]
pub fn test_pass() {
    let mut mint = Mint::new("tests/it/testdata");
    let mut file = mint.new_goldenfile("kernel-pass.txt").unwrap();

    run_filter(
        &mut file,
        vec![true, false, false, false, true],
        &DataBlock::new_from_columns(vec![
            Int32Type::from_data(vec![0i32, 1, 2, 3, -4]),
            UInt8Type::from_data_with_validity(vec![10u8, 11, 12, 13, 14], vec![
                false, true, false, false, false,
            ]),
            Column::Null { len: 5 },
            StringType::from_data_with_validity(vec!["x", "y", "z", "a", "b"], vec![
                false, true, true, false, false,
            ]),
        ]),
    );

    run_concat(&mut file, &[
        DataBlock::new_from_columns(vec![
            Int32Type::from_data(vec![0i32, 1, 2, 3, -4]),
            UInt8Type::from_data_with_validity(vec![10u8, 11, 12, 13, 14], vec![
                false, true, false, false, false,
            ]),
            Column::Null { len: 5 },
            Column::EmptyArray { len: 5 },
            StringType::from_data_with_validity(vec!["x", "y", "z", "a", "b"], vec![
                false, true, true, false, false,
            ]),
        ]),
        DataBlock::new_from_columns(vec![
            Int32Type::from_data(vec![5i32, 6]),
            UInt8Type::from_data_with_validity(vec![15u8, 16], vec![false, true]),
            Column::Null { len: 2 },
            Column::EmptyArray { len: 2 },
            StringType::from_data_with_validity(vec!["x", "y"], vec![false, true]),
        ]),
    ]);

    run_take(
        &mut file,
        &[0, 3, 1],
        &DataBlock::new_from_columns(vec![
            Int32Type::from_data(vec![0i32, 1, 2, 3, -4]),
            UInt8Type::from_data_with_validity(vec![10u8, 11, 12, 13, 14], vec![
                false, true, false, false, false,
            ]),
            Column::Null { len: 5 },
            StringType::from_data_with_validity(vec!["x", "y", "z", "a", "b"], vec![
                false, true, true, false, false,
            ]),
        ]),
    );

    {
        let mut blocks = Vec::with_capacity(3);
        let indices = vec![
            (0, 0),
            (1, 0),
            (2, 0),
            (0, 1),
            (1, 1),
            (2, 1),
            (0, 2),
            (1, 2),
            (2, 2),
            (0, 3),
            (1, 3),
            (2, 3),
            (0, 0),
            (0, 0),
            (0, 0),
        ];
        for i in 0..3 {
            let mut entries = Vec::with_capacity(3);
            entries.push(UInt8Type::from_data(vec![(i + 10) as u8; 4]).into());
            entries.push(
                UInt8Type::from_data_with_validity(vec![(i + 10) as u8; 4], vec![
                    true, true, false, false,
                ])
                .into(),
            );
            blocks.push(DataBlock::new(entries, 4))
        }

        run_take_block(&mut file, &indices, &blocks);
    }

    {
        let mut blocks = Vec::with_capacity(3);
        let indices = vec![
            (0, 0, 2),
            (1, 0, 3),
            (2, 0, 1),
            (2, 1, 1),
            (0, 2, 1),
            (2, 2, 1),
            (0, 3, 1),
            (2, 3, 1),
        ];
        for i in 0..3 {
            let columns = vec![
                UInt8Type::from_data(vec![(i + 10) as u8; 4]).into(),
                UInt8Type::from_data_with_validity(vec![(i + 10) as u8; 4], vec![
                    true, true, false, false,
                ])
                .into(),
                BlockEntry::new_const_column(
                    DataType::Array(Box::new(DataType::String)),
                    Scalar::Array(StringType::from_data(vec![
                        (20 + i).to_string(),
                        (30 + i).to_string(),
                    ])),
                    4,
                ),
                BlockEntry::new_const_column(
                    DataType::Tuple(vec![DataType::Boolean, DataType::Date]),
                    Scalar::Tuple(vec![Scalar::Boolean(i % 2 == 0), Scalar::Date(9 + i)]),
                    4,
                ),
            ];
            blocks.push(DataBlock::new(columns, 4))
        }

        run_take_block_by_slices_with_limit(&mut file, &indices, &blocks, None);
        run_take_block_by_slices_with_limit(&mut file, &indices, &blocks, Some(4));
    }

    run_scatter(
        &mut file,
        &DataBlock::new_from_columns(vec![
            Int32Type::from_data(vec![0i32, 1, 2, 3, -4]),
            UInt8Type::from_data_with_validity(vec![10u8, 11, 12, 13, 14], vec![
                false, true, false, false, false,
            ]),
            Column::Null { len: 5 },
            StringType::from_data_with_validity(vec!["x", "y", "z", "a", "b"], vec![
                false, true, true, false, false,
            ]),
        ]),
        &[0, 0, 1, 2, 1],
        3,
    );
}

// Build a range selection from a selection array.
pub fn build_range_selection(selection: &[u32], count: usize) -> Vec<Range<u32>> {
    let mut range_selection = Vec::with_capacity(count);
    let mut start = selection[0];
    let mut idx = 1;
    while idx < count {
        if selection[idx] != selection[idx - 1] + 1 {
            range_selection.push(start..selection[idx - 1] + 1);
            start = selection[idx];
        }
        idx += 1;
    }
    range_selection.push(start..selection[count - 1] + 1);
    range_selection
}

/// This test covers take.rs, take_chunks.rs, take_compact.rs, take_ranges.rs, filter.rs, concat.rs.
#[test]
pub fn test_take_and_filter_and_concat() -> databend_common_exception::Result<()> {
    use databend_common_expression::Column;
    use databend_common_expression::DataBlock;
    use databend_common_expression::types::DataType;
    use databend_common_hashtable::RowPtr;
    use itertools::Itertools;
    use rand::Rng;

    let mut rng = rand::thread_rng();
    let num_blocks = rng.gen_range(5..30);
    let data_types: Vec<DataType> = get_all_test_data_types(DataTypeFilter::All);

    let mut count = 0;
    let mut take_indices = Vec::new();
    let mut take_chunks_indices = Vec::new();
    let mut take_compact_indices = Vec::new();
    let mut idx = 0;
    let mut blocks = Vec::with_capacity(num_blocks);
    let mut filtered_blocks = Vec::with_capacity(data_types.len());

    for i in 0..num_blocks {
        let len = rng.gen_range(2..100);
        let slice_start = rng.gen_range(0..len - 1);
        let slice_end = rng.gen_range(slice_start..len);
        let slice_len = slice_end - slice_start;

        let mut filter = Column::random(&DataType::Boolean, len, None)
            .into_boolean()
            .unwrap();
        filter.slice(slice_start, slice_len);

        let random_block = rand_block_for_all_types(len, DataTypeFilter::All);
        let random_block = random_block.slice(slice_start..slice_end);

        {
            // test filter
            let mut f1 =
                FilterVisitor::new(&filter).with_strategy(IterationStrategy::SlicesIterator);
            let mut f2 =
                FilterVisitor::new(&filter).with_strategy(IterationStrategy::IndexIterator);

            for col in random_block.columns() {
                f1.visit_value(col.value())?;
                f2.visit_value(col.value())?;

                let l = f1.take_result();
                let r = f2.take_result();
                assert_eq!(l, r);
            }
        }

        filtered_blocks.push(random_block.clone().filter_with_bitmap(&filter)?);

        blocks.push(random_block);

        for (j, val) in filter.iter().enumerate() {
            if val {
                count += 1;
                take_indices.push(idx);
                take_chunks_indices.push(RowPtr {
                    chunk_index: i as u32,
                    row_index: j as u32,
                });
                take_compact_indices.push(RepeatIndex { row: idx, count: 1 });
            }
            idx += 1;
        }
    }

    let column_vec = (0..data_types.len())
        .map(|index| {
            let columns = blocks
                .iter()
                .map(|block| block.get_by_offset(index).value().into_column().unwrap())
                .collect_vec();
            Column::take_downcast_column_vec(&columns)
        })
        .collect_vec();

    let concated_blocks = DataBlock::concat(&blocks)?;
    let block_1 = concated_blocks.take(take_indices.as_slice())?;
    let block_2 = concated_blocks.take_compacted_indices(&take_compact_indices, count)?;
    let block_3 = DataBlock::take_column_vec(&column_vec, &data_types, &take_chunks_indices);
    let block_4 = DataBlock::concat(&filtered_blocks)?;
    let block_5 = concated_blocks.take_ranges(
        &build_range_selection(&take_indices, take_indices.len()),
        take_indices.len(),
    )?;

    assert_eq!(block_1.num_columns(), block_2.num_columns());
    assert_eq!(block_1.num_rows(), block_2.num_rows());
    assert_eq!(block_1.num_columns(), block_3.num_columns());
    assert_eq!(block_1.num_rows(), block_3.num_rows());
    assert_eq!(block_1.num_columns(), block_4.num_columns());
    assert_eq!(block_1.num_rows(), block_4.num_rows());
    assert_eq!(block_1.num_columns(), block_5.num_columns());
    assert_eq!(block_1.num_rows(), block_5.num_rows());

    let columns_1 = block_1.columns();
    let columns_2 = block_2.columns();
    let columns_3 = block_3.columns();
    let columns_4 = block_4.columns();
    let columns_5 = block_5.columns();
    for idx in 0..columns_1.len() {
        assert_eq!(columns_1[idx].data_type(), columns_2[idx].data_type());
        assert_eq!(columns_1[idx].value(), columns_2[idx].value());
        assert_eq!(columns_1[idx].data_type(), columns_3[idx].data_type());
        assert_eq!(columns_1[idx].value(), columns_3[idx].value());
        assert_eq!(columns_1[idx].data_type(), columns_4[idx].data_type());
        assert_eq!(columns_1[idx].value(), columns_4[idx].value());
        assert_eq!(columns_1[idx].data_type(), columns_5[idx].data_type());
        assert_eq!(columns_1[idx].value(), columns_5[idx].value());
    }

    Ok(())
}

#[test]
pub fn test_concat_scalar() -> databend_common_exception::Result<()> {
    use databend_common_expression::DataBlock;
    use databend_common_expression::Scalar;
    use databend_common_expression::types::DataType;

    let ty = DataType::Number(NumberDataType::UInt8);
    let scalar = Scalar::Number(NumberScalar::UInt8(1));
    let column = UInt8Type::from_data(vec![2, 3]);

    let blocks = [
        DataBlock::new(
            vec![
                BlockEntry::new_const_column(ty.clone(), scalar.clone(), 2),
                BlockEntry::new_const_column(ty.clone(), scalar.clone(), 2),
            ],
            2,
        ),
        DataBlock::new(
            vec![
                BlockEntry::new_const_column(ty.clone(), scalar.clone(), 2),
                column.into(),
            ],
            2,
        ),
    ];
    let block = DataBlock::concat(&blocks)?;
    let expect = DataBlock::new(
        vec![
            BlockEntry::new_const_column(ty.clone(), scalar.clone(), 4),
            UInt8Type::from_data(vec![1, 1, 2, 3]).into(),
        ],
        4,
    );
    assert_eq!(block.columns(), expect.columns());
    assert_eq!(block.num_rows(), expect.num_rows());
    Ok(())
}

/// Add more tests for take_compact.rs.
#[test]
pub fn test_take_compact() -> databend_common_exception::Result<()> {
    use rand::Rng;

    let mut rng = rand::thread_rng();
    for _ in 0..rng.gen_range(5..30) {
        let len = rng.gen_range(5..100);

        let block = rand_block_for_all_types(len, DataTypeFilter::All);

        let mut count = 0;
        let mut take_indices = Vec::new();
        let mut take_compact_indices = Vec::new();
        for _ in 0..len {
            let batch_index = rng.gen_range(0..len);
            let batch_size = rng.gen_range(1..1025);
            count += batch_size;
            take_indices.extend(std::iter::repeat_n(batch_index as u32, batch_size));
            take_compact_indices.push(RepeatIndex {
                row: batch_index as u32,
                count: batch_size as u32,
            });
        }
        let block_1 = block.take(take_indices.as_slice())?;
        let block_2 = block.take_compacted_indices(&take_compact_indices, count)?;

        assert_eq!(block_1.num_columns(), block_2.num_columns());
        assert_eq!(block_1.num_rows(), block_2.num_rows());

        let columns_1 = block_1.columns();
        let columns_2 = block_2.columns();
        for idx in 0..columns_1.len() {
            assert_eq!(columns_1[idx].data_type(), columns_2[idx].data_type());
            assert_eq!(columns_1[idx].value(), columns_2[idx].value());
        }
    }

    Ok(())
}

/// Random Block A
/// +----+----+----+----+----+----+----+----+----+----+
/// B = A + A + A,  l = A.len()
/// B.slice(0, l) == B.slice(l, l) == A
#[test]
pub fn test_filters() -> databend_common_exception::Result<()> {
    use databend_common_expression::Column;
    use databend_common_expression::DataBlock;
    use databend_common_expression::types::DataType;
    use rand::Rng;

    let mut rng = rand::thread_rng();
    let num_rows = 24;
    let blocks = 10;
    for _ in 0..rng.gen_range(5..30) {
        let a = rand_block_for_all_types(num_rows, DataTypeFilter::All);
        let b = DataBlock::concat(&vec![a.clone(); blocks])?;
        let c = b.clone();

        assert!(c.num_rows() == a.num_rows() * blocks);
        assert!(c.num_columns() == a.num_columns());

        // slice and filters and take
        for i in 0..blocks - 1 {
            let offset = rng.gen_range(0..num_rows);

            let start = i * num_rows + offset;
            let end = (start + rng.gen_range(1..num_rows)).min(c.num_rows() - a.num_rows());

            // random filter
            let mut f = Column::random(&DataType::Boolean, num_rows * blocks, None)
                .into_boolean()
                .unwrap();
            f.slice(start, end - start);

            let bb = b.slice(start..end);
            let cc = c.slice(a.num_rows()..c.num_rows()).slice(start..end);

            assert_eq!(f.len(), end - start);
            assert_eq!(f.len(), bb.num_rows());
            assert_eq!(f.len(), cc.num_rows());

            assert_block_value_eq(&bb, &cc);

            let indices = f
                .iter()
                .enumerate()
                .filter(|(_, v)| *v)
                .map(|(i, _)| i as u32)
                .collect::<Vec<_>>();

            let t_b = bb.take(indices.as_slice())?;
            let t_c = cc.take(indices.as_slice())?;

            let f_b = bb.filter_with_bitmap(&f)?;
            let f_c = cc.filter_with_bitmap(&f)?;

            assert_block_value_eq(&f_b, &f_c);

            assert_block_value_eq(&f_b, &t_b);
            assert_block_value_eq(&f_c, &t_c);
        }
    }

    Ok(())
}

#[test]
pub fn test_divide_indices_by_scatter_size() -> databend_common_exception::Result<()> {
    use databend_common_expression::DataBlock;
    use itertools::Itertools;
    use rand::Rng;

    let mut rng = rand::thread_rng();
    let num_blocks = rng.gen_range(5..30);

    for _ in 0..num_blocks {
        let len = rng.gen_range(2..100);
        let scatter_size = rng.gen_range(2..50);

        let random_indices = (0..len)
            .map(|_| rng.gen_range(0..scatter_size) as u32)
            .collect_vec();
        let scatter_indices =
            DataBlock::divide_indices_by_scatter_size(&random_indices, scatter_size)?;
        let mut blocks_idx = 0;
        let mut row_idx = 0;

        for i in 0..scatter_size as u32 {
            for (j, index) in random_indices.iter().enumerate() {
                if *index == i {
                    while row_idx == scatter_indices[blocks_idx].len() {
                        blocks_idx += 1;
                        assert!(blocks_idx < scatter_indices.len());
                        row_idx = 0;
                    }
                    assert_eq!(j as u32, scatter_indices[blocks_idx][row_idx]);
                    row_idx += 1;
                }
            }
        }
    }

    Ok(())
}

/// Indices not below the scatter size are reported as an error.
#[test]
pub fn test_scatter_rejects_index_not_below_scatter_size() {
    use databend_common_expression::DataBlock;

    let indices: Vec<u32> = vec![0, 1, 4];
    let err = DataBlock::divide_indices_by_scatter_size(&indices, 4).unwrap_err();
    assert!(err.message().contains("Scatter index 4"), "{err}");

    let block = take_test_block(3);
    assert!(block.scatter(&indices, 4).is_err());

    let indices: Vec<u64> = vec![0, 1 << 32, 1];
    assert!(DataBlock::divide_indices_by_scatter_size(&indices, 1).is_err());
}

/// This test covers scatter.rs.
#[test]
pub fn test_scatter() -> databend_common_exception::Result<()> {
    use databend_common_expression::DataBlock;
    use itertools::Itertools;
    use rand::Rng;

    let mut rng = rand::thread_rng();
    let num_blocks = rng.gen_range(5..30);

    for _ in 0..num_blocks {
        let len = rng.gen_range(2..300);
        let slice_start = rng.gen_range(0..len - 1);
        let slice_end = rng.gen_range(slice_start..len);
        let scatter_size = rng.gen_range(2..25);

        let random_block = rand_block_for_all_types(len, DataTypeFilter::All);
        let random_block = random_block.slice(slice_start..slice_end);
        let len = slice_end - slice_start;

        let random_indices: Vec<u32> = (0..len)
            .map(|_| rng.gen_range(0..scatter_size))
            .collect_vec();
        let scattered_blocks = random_block.scatter(&random_indices, scatter_size as usize)?;

        let mut take_indices = Vec::with_capacity(len);
        for i in 0..scatter_size {
            for (j, index) in random_indices.iter().enumerate() {
                if *index == i {
                    take_indices.push(j as u32);
                }
            }
        }

        let block_1 = random_block.take(take_indices.as_slice())?;
        let block_2 = DataBlock::concat(&scattered_blocks)?;

        assert_eq!(block_1.num_columns(), block_2.num_columns());
        assert_eq!(block_1.num_rows(), block_2.num_rows());

        let columns_1 = block_1.columns();
        let columns_2 = block_2.columns();
        for idx in 0..columns_1.len() {
            assert_eq!(columns_1[idx].data_type(), columns_2[idx].data_type());
            assert_eq!(columns_1[idx].value(), columns_2[idx].value());
        }
    }

    Ok(())
}

#[test]
fn test_builder() {
    let ty = DataType::String;
    let len = 30;
    let col = Column::random(&ty, len, None);

    let bitmap = Bitmap::from_iter((0..len).map(|x| x % 4 != 0));

    let mut builder1 = ColumnBuilder::with_capacity(&col.data_type(), col.len());
    let mut builder2 = ColumnBuilder::with_capacity(&col.data_type(), col.len());

    for i in 0..len {
        if bitmap.get_bit(i) {
            builder1.push(col.index(i).unwrap());
        }
    }

    for (start, len) in databend_common_column::bitmap::utils::SlicesIterator::new(&bitmap) {
        let sub_col = col.slice(start..start + len);
        AnyType::append_column(&mut builder2, &sub_col);
    }

    let r1 = builder1.build();
    let r2 = builder2.build();

    assert_eq!(r1, r2)
}

fn assert_estimated_scalar_repeat_size(scalar: ScalarRef, num_rows: usize, ty: DataType) {
    let builder = ColumnBuilder::repeat(&scalar, num_rows, &ty);
    let col = builder.build();
    assert_eq!(
        scalar.estimated_scalar_repeat_size(num_rows, &ty),
        col.memory_size(true)
    );
}

#[test]
fn test_estimated_scalar_repeat_size() {
    let num_rows = 108;

    // null
    {
        let scalar = ScalarRef::Null;
        let ty = DataType::Null;
        assert_estimated_scalar_repeat_size(scalar, num_rows, ty);
    }

    // nullable
    {
        let scalar = ScalarRef::Null;
        let ty = DataType::Nullable(Box::new(DataType::Interval));
        let builder = ColumnBuilder::repeat(&scalar, num_rows, &ty);
        let col = builder.build();
        let col = NullableType::<IntervalType>::try_downcast_column(&col).unwrap();
        assert_eq!(
            scalar.estimated_scalar_repeat_size(num_rows, &ty),
            col.validity().as_slice().0.len()
        );
    }

    // nullable(float32)
    {
        let scalar = ScalarRef::Number(NumberScalar::Float32(OrderedFloat(2.33)));
        let ty = DataType::Nullable(Box::new(DataType::Number(NumberDataType::Float32)));
        assert_estimated_scalar_repeat_size(scalar, num_rows, ty);
    }

    // decimal
    {
        let scalar = ScalarRef::Decimal(DecimalScalar::Decimal128(
            233,
            DecimalSize::new_unchecked(46, 6),
        ));
        let ty = DataType::Decimal(DecimalSize::new_unchecked(46, 6));
        assert_estimated_scalar_repeat_size(scalar, num_rows, ty);
    }

    // string short
    {
        let scalar = ScalarRef::String("abc");
        let ty = DataType::String;
        assert_estimated_scalar_repeat_size(scalar, num_rows, ty);
    }

    // string short, single row
    {
        let scalar = ScalarRef::String("abc");
        let ty = DataType::String;
        assert_estimated_scalar_repeat_size(scalar, 1, ty);
    }

    // long string
    {
        let scalar = ScalarRef::String("abcdefghijklmn123");
        let ty = DataType::String;
        assert_estimated_scalar_repeat_size(scalar, num_rows, ty);
    }

    // nullable(string)
    {
        let scalar = ScalarRef::String("abc");
        let ty = DataType::Nullable(Box::new(DataType::String));
        assert_estimated_scalar_repeat_size(scalar, num_rows, ty);
    }

    // binary
    {
        let scalar = ScalarRef::Binary(&[1, 133, 244, 123]);
        let ty = DataType::Binary;
        assert_estimated_scalar_repeat_size(scalar, num_rows, ty);
    }

    // boolean
    {
        let scalar = ScalarRef::Boolean(true);
        let ty = DataType::Boolean;
        assert_estimated_scalar_repeat_size(scalar, num_rows, ty);
    }

    // bitmap
    {
        let scalar = ScalarRef::Bitmap(&[1, 133, 244, 123]);
        let ty = DataType::Bitmap;
        assert_estimated_scalar_repeat_size(scalar, num_rows, ty);
    }

    // array
    {
        let scalar = ScalarRef::Array(StringType::from_data(vec!["abc", "abcdefghijklmn123"]));
        let ty = DataType::Array(Box::new(DataType::String));
        assert_estimated_scalar_repeat_size(scalar, num_rows, ty);
    }

    // map
    {
        let scalar = ScalarRef::Map(Column::Tuple(vec![
            UInt8Type::from_data(vec![1, 2]),
            StringType::from_data(vec!["a", "b"]),
        ]));
        let ty = DataType::Map(Box::new(DataType::Tuple(vec![
            DataType::Number(NumberDataType::UInt8),
            DataType::String,
        ])));
        assert_estimated_scalar_repeat_size(scalar, num_rows, ty);
    }

    // tuple
    {
        let scalar = ScalarRef::Tuple(vec![
            ScalarRef::Number(NumberScalar::UInt8(1)),
            ScalarRef::String("abc"),
        ]);
        let ty = DataType::Tuple(vec![
            DataType::Number(NumberDataType::UInt8),
            DataType::String,
        ]);
        assert_estimated_scalar_repeat_size(scalar, num_rows, ty);
    }
}

#[test]
fn test_select_if_then_else() {
    use databend_common_expression::Value;
    use databend_common_expression::select_if_then_else;
    use rand::Rng;
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    let mut rng = StdRng::seed_from_u64(20881);
    let mut data_types = get_all_test_data_types(DataTypeFilter::All);
    data_types.extend([
        DataType::Decimal(DecimalSize::new_unchecked(50, 5)),
        DataType::Tuple(vec![
            DataType::Number(NumberDataType::Int16),
            DataType::String,
        ]),
    ]);
    data_types.extend(
        [
            DataType::Boolean,
            DataType::Number(NumberDataType::Int64),
            DataType::Number(NumberDataType::Float64),
            DataType::Decimal(DecimalSize::new_unchecked(10, 2)),
            DataType::Decimal(DecimalSize::new_unchecked(35, 3)),
            DataType::Decimal(DecimalSize::new_unchecked(50, 5)),
            DataType::Date,
            DataType::Timestamp,
            DataType::Binary,
            DataType::Variant,
            DataType::Array(Box::new(DataType::Number(NumberDataType::UInt32))),
            DataType::Opaque(1),
        ]
        .map(|ty| DataType::Nullable(Box::new(ty))),
    );

    for len in [0, 1, 63, 64, 65, 130, 700] {
        for shape in ["random", "runs", "all_set", "all_unset"] {
            // Byte-aligned masks are read with `BitChunksExact`, the others with
            // `BitChunks`; a sliced mask has a bit offset that is not word aligned.
            let offset = match shape {
                "random" | "all_set" => 0,
                _ => rng.gen_range(1..64),
            };
            let mut run_left = 0;
            let mut bit = false;
            let bits = (0..offset + len)
                .map(|_| match shape {
                    "random" => rng.gen_bool(0.5),
                    "runs" => {
                        if run_left == 0 {
                            run_left = rng.gen_range(1..200);
                            bit = !bit;
                        }
                        run_left -= 1;
                        bit
                    }
                    "all_set" => true,
                    _ => false,
                })
                .collect::<Vec<_>>();
            let mut mask = Bitmap::from(bits.as_slice());
            mask.slice(offset, len);

            for data_type in &data_types {
                let then_column = Column::random(data_type, len, None);
                let else_column = Column::random(data_type, len, None);
                let mut scalars = vec![
                    Column::random(data_type, 1, None)
                        .index(0)
                        .unwrap()
                        .to_owned(),
                ];
                if data_type.is_nullable_or_null() {
                    scalars.push(Scalar::Null);
                }

                let mut cases = vec![(
                    Value::Column(then_column.clone()),
                    Value::Column(else_column.clone()),
                )];
                for scalar in scalars {
                    cases.push((
                        Value::Scalar(scalar.clone()),
                        Value::Column(else_column.clone()),
                    ));
                    cases.push((
                        Value::Column(then_column.clone()),
                        Value::Scalar(scalar.clone()),
                    ));
                    cases.push((Value::Scalar(scalar.clone()), Value::Scalar(scalar)));
                }

                for (then_value, else_value) in cases {
                    let result = select_if_then_else(&mask, &then_value, &else_value, data_type);
                    assert_eq!(&result.data_type(), data_type);
                    assert_eq!(result.len(), len);
                    for (row, take_then) in mask.iter().enumerate() {
                        let source = if take_then { &then_value } else { &else_value };
                        assert_eq!(
                            result.index(row).unwrap(),
                            source.index(row).unwrap(),
                            "{data_type} {shape} len {len} row {row}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn test_select_if_then_else_non_strict_decimal() {
    use databend_common_expression::Value;
    use databend_common_expression::select_if_then_else;
    use databend_common_expression::types::AggregateStateDataType;
    use databend_common_expression::types::DecimalColumn;
    use databend_common_expression::types::DictColumn;
    use databend_common_expression::types::EncodedColumn;
    use databend_common_expression::types::NarrowBuffer;

    // Decimal(10, 2) carried by a Decimal128 column is a non-strict
    // representation: the selection reads it at the strict Decimal64 width.
    let size = DecimalSize::new_unchecked(10, 2);
    let data_type = DataType::Decimal(size);
    let non_strict = Column::Decimal(DecimalColumn::Decimal128(vec![1_i128, 2, 3].into(), size));
    let mask = Bitmap::from([true, false, true].as_slice());
    let zero = Value::Scalar(Scalar::Decimal(DecimalScalar::Decimal128(0, size)));
    let result = select_if_then_else(&mask, &Value::Column(non_strict.clone()), &zero, &data_type);
    assert_eq!(
        result,
        Column::Decimal(DecimalColumn::Decimal64(vec![1_i64, 0, 3].into(), size))
    );

    // The same values as a dictionary-encoded column, with all-set and mixed masks.
    let dict = Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn::new(
        NarrowBuffer::pack([0_u64, 1, 2].into_iter(), 2),
        non_strict.clone(),
    ))));
    for (bits, expected) in [
        ([true; 3], vec![1_i64, 2, 3]),
        ([true, false, true], vec![1_i64, 0, 3]),
    ] {
        let result = select_if_then_else(
            &Bitmap::from(bits.as_slice()),
            &Value::Column(dict.clone()),
            &zero,
            &data_type,
        );
        assert_eq!(
            result,
            Column::Decimal(DecimalColumn::Decimal64(expected.clone().into(), size))
        );
    }

    // The same column under a nullable type, with a NULL scalar on the other side.
    let nullable_type = data_type.wrap_nullable();
    let nullable = non_strict.wrap_nullable(Some(Bitmap::from([true, true, false].as_slice())));
    let result = select_if_then_else(
        &mask,
        &Value::Column(nullable),
        &Value::Scalar(Scalar::Null),
        &nullable_type,
    );
    assert_eq!(
        result,
        Column::Decimal(DecimalColumn::Decimal64(vec![1_i64, 2, 3].into(), size))
            .wrap_nullable(Some(Bitmap::from([true, false, false].as_slice())))
    );

    // Inside a tuple, for all-set, all-unset and mixed masks, and for two
    // consecutive full-word runs that reach both branches.
    let tuple_type = DataType::Tuple(vec![
        data_type.clone(),
        DataType::Number(NumberDataType::Int16),
    ]);
    // The same tuple as the physical type of an aggregate state.
    let state_type = DataType::AggregateState(Box::new(AggregateStateDataType {
        function_name: "test".to_string(),
        params: vec![],
        argument_types: vec![],
        state_type: Box::new(tuple_type.clone()),
        state_version: 0,
    }));
    let tuple = |base: i16, len: usize| {
        Column::Tuple(vec![
            Column::Decimal(DecimalColumn::Decimal128(
                (0..len).map(|row| (base as i128) + row as i128).collect(),
                size,
            )),
            Int16Type::from_data((0..len).map(|row| base + row as i16).collect::<Vec<_>>()),
        ])
    };
    let masks = [
        vec![true; 3],
        vec![false; 3],
        vec![true, false, true],
        [vec![true; 64], vec![false; 64]].concat(),
    ];
    for (ty, bits) in [&tuple_type, &state_type]
        .into_iter()
        .flat_map(|ty| masks.iter().map(move |bits| (ty, bits)))
    {
        let len = bits.len();
        let (then_column, else_column) = (tuple(1000, len), tuple(2000, len));
        let result = select_if_then_else(
            &Bitmap::from(bits.as_slice()),
            &Value::Column(then_column.clone()),
            &Value::Column(else_column.clone()),
            ty,
        );
        let expected = bits
            .iter()
            .enumerate()
            .map(|(row, take_then)| (if *take_then { 1000 } else { 2000 }) + row as i64)
            .collect::<Vec<i64>>();
        assert_eq!(
            result.as_tuple().unwrap()[0],
            Column::Decimal(DecimalColumn::Decimal64(expected.clone().into(), size))
        );
        assert_eq!(
            result.as_tuple().unwrap()[1],
            Int16Type::from_data(expected.iter().map(|v| *v as i16).collect::<Vec<_>>())
        );
    }
}

#[test]
fn test_filter_by_mask_word() {
    use databend_common_expression::Value;
    use databend_common_expression::types::BooleanType;
    use rand::Rng;
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    /// Row `j` of `result` is row `rows[j]` of `column`; for a nullable column
    /// the inner values are compared too, also at NULL rows.
    fn assert_rows(result: &Column, column: &Column, rows: &[usize], context: &str) {
        assert_eq!(result.data_type(), column.data_type(), "{context}");
        assert_eq!(result.len(), rows.len(), "{context}");
        for (j, row) in rows.iter().enumerate() {
            assert_eq!(
                result.index(j).unwrap(),
                column.index(*row).unwrap(),
                "{context} row {row}"
            );
        }
        if let (Column::Nullable(result), Column::Nullable(column)) = (result, column) {
            assert_rows(result.column(), column.column(), rows, context);
        }
    }

    let mut rng = StdRng::seed_from_u64(20904);
    let mut data_types = get_all_test_data_types(DataTypeFilter::All);
    data_types.extend([
        DataType::Decimal(DecimalSize::new_unchecked(50, 5)),
        DataType::Tuple(vec![
            DataType::Number(NumberDataType::Int16),
            DataType::String,
        ]),
    ]);
    data_types.extend(
        [
            DataType::Boolean,
            DataType::Number(NumberDataType::Int64),
            DataType::Decimal(DecimalSize::new_unchecked(35, 3)),
            DataType::Date,
            DataType::String,
            DataType::Binary,
            DataType::Variant,
            DataType::Array(Box::new(DataType::Number(NumberDataType::UInt32))),
            DataType::Opaque(1),
        ]
        .map(|ty| DataType::Nullable(Box::new(ty))),
    );

    for len in [0, 1, 63, 64, 65, 130, 700] {
        for shape in [
            "random_50",
            "random_1",
            "random_99",
            "runs",
            "all_set",
            "all_unset",
        ] {
            // Both the mask and the columns start at random bit offsets, so the
            // mask words and the value words are not aligned with each other.
            let offset = rng.gen_range(0..64);
            let mut run_left = 0;
            let mut bit = false;
            let bits = (0..offset + len)
                .map(|_| match shape {
                    "random_50" => rng.gen_bool(0.5),
                    "random_1" => rng.gen_bool(0.01),
                    "random_99" => rng.gen_bool(0.99),
                    "runs" => {
                        if run_left == 0 {
                            run_left = rng.gen_range(1..200);
                            bit = !bit;
                        }
                        run_left -= 1;
                        bit
                    }
                    "all_set" => true,
                    _ => false,
                })
                .collect::<Vec<_>>();
            let mut mask = Bitmap::from(bits.as_slice());
            mask.slice(offset, len);
            let rows = (0..len)
                .filter(|row| mask.get_bit(*row))
                .collect::<Vec<_>>();

            for data_type in &data_types {
                let column_offset = rng.gen_range(0..10);
                let column = Column::random(data_type, column_offset + len, None)
                    .slice(column_offset..column_offset + len);
                let context = format!("{data_type} {shape} len {len}");
                for strategy in [
                    IterationStrategy::SlicesIterator,
                    IterationStrategy::IndexIterator,
                ] {
                    let mut visitor = FilterVisitor::new(&mask).with_strategy(strategy);
                    visitor.visit_value(Value::Column(column.clone())).unwrap();
                    let result = visitor.take_result().unwrap().into_column().unwrap();
                    assert_rows(&result, &column, &rows, &context);
                }
                assert_rows(&column.filter(&mask), &column, &rows, &context);
            }

            // A boolean column whose bits are all set takes the fast path.
            let column = BooleanType::from_data(vec![true; len]);
            assert_rows(&column.filter(&mask), &column, &rows, shape);
        }
    }

    // Strings longer than 12 bytes live in the data buffers: the slices strategy
    // keeps them, the index strategy copies the selected strings.
    let column = StringType::from_data(
        (0..200)
            .map(|row| format!("a string longer than twelve bytes {row}"))
            .collect::<Vec<_>>(),
    );
    let input = column.as_string().unwrap();
    let mask = Bitmap::from_iter((0..200).map(|row| row % 3 != 0));
    for (strategy, keeps_buffers) in [
        (IterationStrategy::SlicesIterator, true),
        (IterationStrategy::IndexIterator, false),
    ] {
        let mut visitor = FilterVisitor::new(&mask).with_strategy(strategy);
        visitor.visit_value(Value::Column(column.clone())).unwrap();
        let result = visitor.take_result().unwrap().into_column().unwrap();
        let result = result.as_string().unwrap();
        assert_eq!(
            std::sync::Arc::ptr_eq(result.data_buffers(), input.data_buffers()),
            keeps_buffers
        );
        assert_eq!(result.len(), 133);
    }
}

/// Data types for the take tests: every test type, a tuple, a nested array and
/// nullable variants of the types with their own take paths.
fn take_test_data_types() -> Vec<DataType> {
    let mut data_types = get_all_test_data_types(DataTypeFilter::All);
    let tuple = DataType::Tuple(vec![
        DataType::Number(NumberDataType::Int16),
        DataType::String,
    ]);
    data_types.extend([
        DataType::Decimal(DecimalSize::new_unchecked(50, 5)),
        tuple.clone(),
        DataType::Array(Box::new(DataType::Array(Box::new(DataType::String)))),
    ]);
    data_types.extend(
        [
            DataType::Boolean,
            DataType::Number(NumberDataType::Int64),
            DataType::Decimal(DecimalSize::new_unchecked(10, 2)),
            DataType::Binary,
            DataType::Variant,
            DataType::Bitmap,
            DataType::Array(Box::new(DataType::Number(NumberDataType::UInt32))),
            DataType::Map(Box::new(DataType::Tuple(vec![
                DataType::Number(NumberDataType::UInt64),
                DataType::String,
            ]))),
            tuple,
        ]
        .map(|ty| DataType::Nullable(Box::new(ty))),
    );
    data_types
}

/// A block with a random column of every take test type, constant Boolean
/// columns (the Boolean fast paths), a nullable column without NULLs and a
/// constant column.
fn take_test_block(len: usize) -> DataBlock {
    let mut entries = take_test_data_types()
        .iter()
        .map(|ty| BlockEntry::from(Column::random(ty, len, None)))
        .collect::<Vec<_>>();
    entries.extend([
        BooleanType::from_data(vec![true; len]).into(),
        BooleanType::from_data(vec![false; len]).into(),
        Int64Type::from_data_with_validity((0..len as i64).collect(), vec![true; len]).into(),
        BlockEntry::new_const_column(
            DataType::String,
            Scalar::String("constant".to_string()),
            len,
        ),
    ]);
    DataBlock::new(entries, len)
}

/// Splits `indices` into runs of consecutive rows in their order.
fn index_runs(indices: &[u32]) -> Vec<Range<u32>> {
    let mut runs: Vec<Range<u32>> = Vec::new();
    for &index in indices {
        match runs.last_mut() {
            Some(run) if run.end == index => run.end += 1,
            _ => runs.push(index..index + 1),
        }
    }
    runs
}

/// Row indices of several shapes for a block of `len` rows.
fn take_index_shapes(rng: &mut impl rand::Rng, len: usize) -> Vec<(&'static str, Vec<u32>)> {
    use rand::seq::SliceRandom;

    if len == 0 {
        return vec![("empty", vec![])];
    }
    let len = len as u32;
    // Runs of random lengths in row order, with random gaps between them.
    let mut runs = Vec::new();
    let mut start = rng.gen_range(0..len.min(8));
    while start < len {
        let end = (start + rng.gen_range(1..100)).min(len);
        runs.push(start..end);
        start = end + rng.gen_range(0..50);
    }
    let mut shuffled_runs = runs.clone();
    shuffled_runs.shuffle(rng);
    let repeated_runs = runs.iter().flat_map(|run| [run.clone(), run.clone()]);

    vec![
        // Unordered, with duplicates.
        ("random", (0..len).map(|_| rng.gen_range(0..len)).collect()),
        (
            "sorted_random",
            (0..len).filter(|_| rng.gen_bool(0.5)).collect(),
        ),
        ("long_runs", runs.iter().cloned().flatten().collect()),
        (
            "unordered_runs",
            shuffled_runs.iter().cloned().flatten().collect(),
        ),
        ("repeated_runs", repeated_runs.flatten().collect()),
        // Runs of 8 rows: the variable-length columns of `take_test_block`
        // copy the runs, the fixed-width and bitmap columns gather rows.
        (
            "short_runs",
            (0..len).filter(|row| (row / 8) % 2 == 0).collect(),
        ),
        ("single_rows", (0..len).step_by(2).collect()),
        ("all", (0..len).collect()),
        ("one_row", vec![rng.gen_range(0..len)]),
    ]
}

/// Checks that row `row` of every column of `result` is row `indices[row]`
/// of the same column of `block`, and that the data types are kept.
fn assert_taken_rows(block: &DataBlock, result: &DataBlock, indices: &[u32], case: &str) {
    assert_eq!(result.num_rows(), indices.len(), "{case}");
    assert_eq!(result.num_columns(), block.num_columns(), "{case}");
    for (source, taken) in block.columns().iter().zip(result.columns()) {
        let data_type = source.data_type();
        assert_eq!(data_type, taken.data_type(), "{case}");
        let (source, taken) = (source.value(), taken.value());
        for (row, &index) in indices.iter().enumerate() {
            assert_eq!(
                taken.index(row),
                source.index(index as usize),
                "{case} {data_type} row {row} index {index}"
            );
        }
    }
}

fn assert_same_columns(left: &DataBlock, right: &DataBlock, case: &str) {
    assert_eq!(left.num_rows(), right.num_rows(), "{case}");
    for (l, r) in left.columns().iter().zip(right.columns()) {
        assert_eq!(l.data_type(), r.data_type(), "{case}");
        assert_eq!(l.value(), r.value(), "{case}");
    }
}

/// `take_ranges`, `take_with_optimize_size_by_runs` and
/// `take_compacted_indices` against row-by-row references, for random,
/// long-run, unordered, repeated and single-row indices.
#[test]
fn test_take_by_runs_and_ranges() -> databend_common_exception::Result<()> {
    use rand::Rng;
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    let mut rng = StdRng::seed_from_u64(20904);
    for len in [0, 1, 7, 63, 64, 65, 130, 700, 2100] {
        let all_types = take_test_block(len);
        // `take_with_optimize_size_by_runs` finds the runs for some columns
        // only: from 4 rows per run on average with variable-length columns,
        // from 32 with fixed-width or bitmap columns only, and never for one
        // fixed-width column.
        let fixed_types = DataBlock::new_from_columns(
            [
                DataType::Number(NumberDataType::Int64),
                DataType::Decimal(DecimalSize::new_unchecked(35, 3)),
                DataType::Date,
                DataType::Timestamp,
                DataType::Boolean,
                DataType::Nullable(Box::new(DataType::Number(NumberDataType::Int32))),
            ]
            .iter()
            .map(|ty| Column::random(ty, len, None))
            .collect(),
        );
        let one_fixed_type = DataBlock::new_from_columns(vec![Column::random(
            &DataType::Number(NumberDataType::Int64),
            len,
            None,
        )]);
        for (block, (shape, indices)) in [all_types, fixed_types, one_fixed_type]
            .iter()
            .flat_map(|block| {
                take_index_shapes(&mut rng, len)
                    .into_iter()
                    .map(move |shape| (block, shape))
            })
            .collect::<Vec<_>>()
        {
            let case = format!("len {len} {shape} columns {}", block.num_columns());

            let by_runs = block.take_with_optimize_size_by_runs(&indices)?;
            assert_taken_rows(block, &by_runs, &indices, &case);
            assert_same_columns(
                &by_runs,
                &block.take_with_optimize_size(indices.as_slice())?,
                &case,
            );

            // Ranges split at random points (adjacent ranges) and with empty
            // ranges in between.
            let mut ranges = Vec::new();
            for run in index_runs(&indices) {
                if rng.gen_bool(0.3) {
                    ranges.push(run.start..run.start);
                }
                if run.len() > 1 && rng.gen_bool(0.5) {
                    let mid = rng.gen_range(run.start + 1..run.end);
                    ranges.extend([run.start..mid, mid..run.end]);
                } else {
                    ranges.push(run);
                }
            }
            let by_ranges = block.clone().take_ranges(&ranges, indices.len())?;
            assert_taken_rows(block, &by_ranges, &indices, &case);
            assert_same_columns(&by_ranges, &block.take(indices.as_slice())?, &case);

            if indices.is_empty() {
                continue;
            }
            // Each index repeated 1 to 4 times, or 100 times.
            let repeats = indices
                .iter()
                .map(|&row| RepeatIndex {
                    row,
                    count: if rng.gen_bool(0.1) {
                        100
                    } else {
                        rng.gen_range(1..5)
                    },
                })
                .collect::<Vec<_>>();
            let expanded = repeats
                .iter()
                .flat_map(|repeat| std::iter::repeat_n(repeat.row, repeat.count as usize))
                .collect::<Vec<_>>();
            let compacted = block.take_compacted_indices(&repeats, expanded.len())?;
            assert_taken_rows(block, &compacted, &expanded, &case);
            assert_same_columns(&compacted, &block.take(expanded.as_slice())?, &case);
        }
    }
    Ok(())
}

/// `take_with_optimize_size_by_runs` copies the selected `String` values like
/// `take_with_optimize_size`, while `take_ranges` shares the data buffers. A
/// top-level `String` column keeps the row gather; a `Nullable(String)`
/// column with runs of 32 rows or more takes the runs path.
#[test]
fn test_take_by_runs_copies_strings() -> databend_common_exception::Result<()> {
    use databend_common_expression::types::StringColumn;

    let values = (0..1000)
        .map(|i| format!("a string longer than a view: {i:06}"))
        .collect::<Vec<_>>();
    let strings = StringType::from_data(values);
    let validity = Bitmap::from_iter((0..1000).map(|row| row % 7 != 0));
    let nullable_strings = strings.clone().wrap_nullable(Some(validity.clone()));
    let ranges = [100..400, 600..700];
    let indices = ranges.iter().cloned().flatten().collect::<Vec<u32>>();

    let inner_strings = |column: &Column| -> StringColumn {
        match column {
            Column::Nullable(nullable) => nullable.column().as_string().unwrap().clone(),
            column => column.as_string().unwrap().clone(),
        }
    };
    for column in [strings, nullable_strings] {
        let block = DataBlock::new_from_columns(vec![column.clone()]);
        let source = inner_strings(&column);
        let shares_buffers = |taken: &DataBlock| {
            let taken = inner_strings(taken.get_by_offset(0).as_column().unwrap());
            taken.data_buffers().iter().any(|buffer| {
                source
                    .data_buffers()
                    .iter()
                    .any(|s| s.as_ptr() == buffer.as_ptr())
            })
        };
        let case = column.data_type().to_string();

        let by_runs = block.take_with_optimize_size_by_runs(&indices)?;
        assert_taken_rows(&block, &by_runs, &indices, &case);
        assert!(!shares_buffers(&by_runs), "{case}");
        let taken = inner_strings(by_runs.get_by_offset(0).as_column().unwrap());
        assert!(
            taken.total_buffer_len() < source.total_buffer_len() / 2,
            "{case}"
        );
        if let Column::Nullable(taken) = by_runs.get_by_offset(0).as_column().unwrap() {
            let expected = indices.iter().map(|&row| validity.get_bit(row as usize));
            assert!(taken.validity().iter().eq(expected), "{case}");
        }

        let by_ranges = block.clone().take_ranges(&ranges, indices.len())?;
        assert_taken_rows(&block, &by_ranges, &indices, &case);
        assert!(shares_buffers(&by_ranges), "{case}");
    }
    Ok(())
}

/// A non-strict decimal inside a tuple (e.g. `Decimal(10, 2)` carried by
/// `Decimal128`) is converted to the strict width by the row-by-row take; the
/// range takes and the filter keep that result.
#[test]
fn test_take_ranges_non_strict_nested_decimal() -> databend_common_exception::Result<()> {
    use databend_common_expression::types::DecimalColumn;

    let size = DecimalSize::new_unchecked(10, 2);
    let len = 200;
    let tuple = Column::Tuple(vec![
        Column::Decimal(DecimalColumn::Decimal128((0..len as i128).collect(), size)),
        Int16Type::from_data((0..len as i16).collect::<Vec<_>>()),
    ]);
    let nullable_tuple = tuple
        .clone()
        .wrap_nullable(Some(Bitmap::from_iter((0..len).map(|row| row % 3 != 0))));
    let block = DataBlock::new_from_columns(vec![tuple, nullable_tuple]);
    let ranges = [10..140, 150..190];
    let indices = ranges.iter().cloned().flatten().collect::<Vec<u32>>();

    let expected = block.take(indices.as_slice())?;
    let strict = Column::Decimal(DecimalColumn::Decimal64(
        indices.iter().map(|&row| row as i64).collect(),
        size,
    ));
    let expected_tuple = expected.get_by_offset(0).as_column().unwrap();
    assert_eq!(expected_tuple.as_tuple().unwrap()[0], strict);

    let by_ranges = block.clone().take_ranges(&ranges, indices.len())?;
    assert_same_columns(&by_ranges, &expected, "take_ranges");
    let by_runs = block.take_with_optimize_size_by_runs(&indices)?;
    assert_same_columns(&by_runs, &expected, "take_with_optimize_size_by_runs");
    // Rows 64..128 fill a whole mask word, which the filter copies as a run.
    let mask =
        Bitmap::from_iter((0..len as u32).map(|row| ranges.iter().any(|r| r.contains(&row))));
    let by_filter = block.filter_with_bitmap(&mask)?;
    assert_same_columns(&by_filter, &expected, "filter_with_bitmap");
    Ok(())
}

/// `scatter` with partition ids in long runs (the bulk path) and in random
/// order (the gather path), against a row-by-row reference.
#[test]
fn test_scatter_by_runs() -> databend_common_exception::Result<()> {
    use rand::Rng;
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    let mut rng = StdRng::seed_from_u64(20927);
    let len = 1000;
    let block = take_test_block(len);
    for scatter_size in [1, 2, 7] {
        for run in [1, 37, 300] {
            let partitions = (0..len)
                .map(|row| ((row / run) + rng.gen_range(0..2) * (run == 1) as usize) as u32)
                .map(|id| id % scatter_size as u32)
                .collect::<Vec<_>>();
            let scattered = block.scatter(&partitions, scatter_size)?;
            assert_eq!(scattered.len(), scatter_size);
            for (partition, taken) in scattered.iter().enumerate() {
                let indices = (0..len as u32)
                    .filter(|&row| partitions[row as usize] == partition as u32)
                    .collect::<Vec<_>>();
                let case = format!("scatter {scatter_size} run {run} partition {partition}");
                assert_taken_rows(&block, taken, &indices, &case);
                assert_same_columns(
                    taken,
                    &block.take_with_optimize_size(indices.as_slice())?,
                    &case,
                );
            }
        }
    }
    Ok(())
}
