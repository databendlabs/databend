//  Copyright 2021 Datafuse Labs.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;

use chrono::Utc;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::BlockThresholds;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::FromData;
use databend_common_expression::FunctionContext;
use databend_common_expression::RawExpr;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::type_check::check;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::StringType;
use databend_common_expression::types::number::Int32Type;
use databend_common_expression::types::number::NumberScalar;
use databend_common_expression::types::number::UInt64Type;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_functions::aggregates::eval_aggr;
use databend_common_sql::ApproxDistinctColumns;
use databend_common_sql::evaluator::BlockOperator;
use databend_common_storages_fuse::FuseStorageFormat;
use databend_common_storages_fuse::io::build_column_hlls;
use databend_common_storages_fuse::statistics::END_OF_UNICODE_RANGE;
use databend_common_storages_fuse::statistics::STATS_STRING_PREFIX_LEN;
use databend_common_storages_fuse::statistics::Trim;
use databend_common_storages_fuse::statistics::reducers::reduce_block_metas;
use databend_query::storages::fuse::io::TableMetaLocationGenerator;
use databend_query::storages::fuse::statistics::ClusterStatsGenerator;
use databend_query::storages::fuse::statistics::ClusterStatsKey;
use databend_query::storages::fuse::statistics::ClusterStatsLayout;
use databend_query::storages::fuse::statistics::ColumnDefaults;
use databend_query::storages::fuse::statistics::RowOrientedSegmentBuilder;
use databend_query::storages::fuse::statistics::VectorClusterInfo;
use databend_query::storages::fuse::statistics::VectorClusterOperator;
use databend_query::storages::fuse::statistics::gen_columns_statistics;
use databend_query::storages::fuse::statistics::reducers;
use databend_query::test_kits::*;
use databend_storages_common_index::RangeIndex;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::ClusterKeyInfo;
use databend_storages_common_table_meta::meta::ClusterStatistics;
use databend_storages_common_table_meta::meta::ColumnMeta;
use databend_storages_common_table_meta::meta::ColumnMetaV0;
use databend_storages_common_table_meta::meta::ColumnStatistics;
use databend_storages_common_table_meta::meta::Compression;
use databend_storages_common_table_meta::meta::Statistics;
use databend_storages_common_table_meta::meta::VectorDistanceType;
use databend_storages_common_table_meta::meta::VirtualColumnMeta;
use databend_storages_common_table_meta::meta::column_oriented_segment::SegmentBuilder;
use databend_storages_common_table_meta::meta::column_oriented_segment::VirtualBlockInput;
use databend_storages_common_table_meta::meta::decode_column_hll;
use databend_storages_common_table_meta::meta::encode_column_hll;
use databend_storages_common_table_meta::table::ClusterType;
use opendal::Operator;
use rand::Rng;

#[test]
fn test_ft_stats_block_stats() -> anyhow::Result<()> {
    let schema = Arc::new(TableSchema::new(vec![
        TableField::new("a", TableDataType::Number(NumberDataType::Int32)),
        TableField::new("b", TableDataType::String),
    ]));
    let block = DataBlock::new_from_columns(vec![
        Int32Type::from_data(vec![1, 2, 3]),
        StringType::from_data(vec!["aa", "aa", "bb"]),
    ]);

    let r = gen_columns_statistics(&block, None, &schema, &BTreeMap::new(), HashMap::new())?;
    assert_eq!(2, r.len());
    let col_stats = r.get(&0).unwrap();
    assert_eq!(col_stats.min(), &Scalar::Number(NumberScalar::Int32(1)));
    assert_eq!(col_stats.max(), &Scalar::Number(NumberScalar::Int32(3)));
    assert_eq!(col_stats.distinct_of_values, Some(3));
    let col_stats = r.get(&1).unwrap();
    assert_eq!(col_stats.min(), &Scalar::String("aa".to_string()));
    assert_eq!(col_stats.max(), &Scalar::String("bb".to_string()));
    assert_eq!(col_stats.distinct_of_values, Some(2));
    Ok(())
}

#[test]
fn test_ft_stats_block_stats_with_column_distinct_count() -> anyhow::Result<()> {
    let schema = Arc::new(TableSchema::new(vec![
        TableField::new_from_column_id("a", TableDataType::Number(NumberDataType::Int32), 0),
        TableField::new_from_column_id("b", TableDataType::String, 1),
    ]));

    let block = DataBlock::new_from_columns(vec![
        Int32Type::from_data(vec![1, 2, 3]),
        StringType::from_data(vec!["aa", "aa", "bb"]),
    ]);
    let mut column_distinct_count = HashMap::new();
    column_distinct_count.insert(0, 3);
    column_distinct_count.insert(1, 2);
    let r = gen_columns_statistics(
        &block,
        Some(column_distinct_count),
        &schema,
        &BTreeMap::new(),
        HashMap::new(),
    )?;
    assert_eq!(2, r.len());
    let col_stats = r.get(&0).unwrap();
    assert_eq!(col_stats.min(), &Scalar::Number(NumberScalar::Int32(1)));
    assert_eq!(col_stats.max(), &Scalar::Number(NumberScalar::Int32(3)));
    assert_eq!(col_stats.distinct_of_values, Some(3));
    let col_stats = r.get(&1).unwrap();
    assert_eq!(col_stats.min(), &Scalar::String("aa".to_string()));
    assert_eq!(col_stats.max(), &Scalar::String("bb".to_string()));
    assert_eq!(col_stats.distinct_of_values, Some(2));
    Ok(())
}

#[test]
fn test_ft_tuple_stats_block_stats() -> anyhow::Result<()> {
    let schema = Arc::new(TableSchema::new(vec![TableField::new(
        "a",
        TableDataType::Tuple {
            fields_name: vec!["a11".to_string(), "a12".to_string()],
            fields_type: vec![
                TableDataType::Number(NumberDataType::Int32),
                TableDataType::Number(NumberDataType::Int32),
            ],
        },
    )]));

    let inner_columns = vec![
        Int32Type::from_data(vec![1, 2, 3]),
        Int32Type::from_data(vec![4, 5, 6]),
    ];
    let column = Column::Tuple(inner_columns);

    let block = DataBlock::new_from_columns(vec![column]);

    let r = gen_columns_statistics(&block, None, &schema, &BTreeMap::new(), HashMap::new())?;
    assert_eq!(2, r.len());
    let col0_stats = r.get(&0).unwrap();
    assert_eq!(col0_stats.min(), &Scalar::Number(NumberScalar::Int32(1)));
    assert_eq!(col0_stats.max(), &Scalar::Number(NumberScalar::Int32(3)));

    let col1_stats = r.get(&1).unwrap();
    assert_eq!(col1_stats.min(), &Scalar::Number(NumberScalar::Int32(4)));
    assert_eq!(col1_stats.max(), &Scalar::Number(NumberScalar::Int32(6)));
    Ok(())
}

#[test]
fn test_ft_stats_col_stats_reduce() -> anyhow::Result<()> {
    let num_of_blocks = 10;
    let rows_per_block = 3;
    let val_start_with = 1;

    let (schema, blocks) =
        TestFixture::gen_sample_blocks_ex(num_of_blocks, rows_per_block, val_start_with);
    let col_stats = blocks
        .iter()
        .map(|b| {
            gen_columns_statistics(
                &b.clone().unwrap(),
                None,
                &schema,
                &BTreeMap::new(),
                HashMap::new(),
            )
        })
        .collect::<databend_common_exception::Result<Vec<_>>>()?;
    let r = reducers::reduce_block_statistics(&col_stats);
    assert_eq!(3, r.len());
    let col0_stats = r.get(&0).unwrap();
    assert_eq!(
        col0_stats.min(),
        &Scalar::Number(NumberScalar::Int32(val_start_with))
    );
    assert_eq!(
        col0_stats.max(),
        &Scalar::Number(NumberScalar::Int32(num_of_blocks as i32))
    );

    let col1_stats = r.get(&1).unwrap();
    assert_eq!(
        col1_stats.min(),
        &Scalar::Number(NumberScalar::Int32(val_start_with * 2))
    );

    assert_eq!(
        col1_stats.max(),
        &Scalar::Number(NumberScalar::Int32((num_of_blocks * 2) as i32))
    );
    let col2_stats = r.get(&2).unwrap();
    assert_eq!(
        col2_stats.min(),
        &Scalar::Number(NumberScalar::Int32(val_start_with * 3))
    );
    assert_eq!(
        col2_stats.max(),
        &Scalar::Number(NumberScalar::Int32((num_of_blocks * 3) as i32))
    );
    Ok(())
}

#[test]
fn test_reduce_block_statistics_in_memory_size() -> anyhow::Result<()> {
    let iter = |mut idx| {
        std::iter::from_fn(move || {
            idx += 1;
            Some((
                idx,
                ColumnStatistics::new(Scalar::Null, Scalar::Null, 1, 1, Some(1)),
            ))
        })
    };

    let num_of_cols = 100;
    // combine two statistics
    let col_stats_left = HashMap::from_iter(iter(0).take(num_of_cols));
    let col_stats_right = HashMap::from_iter(iter(0).take(num_of_cols));
    let r = reducers::reduce_block_statistics(&[col_stats_left, col_stats_right]);
    assert_eq!(num_of_cols, r.len());
    // there should be 100 columns in the result
    for idx in 1..=num_of_cols as u32 {
        let col_stats = r.get(&idx);
        assert!(col_stats.is_some());
        let col_stats = col_stats.unwrap();
        // for each column, the reduced value of in_memory_size should be 1 + 1
        assert_eq!(col_stats.in_memory_size, 2);
        // for each column, the reduced value of null_count should be 1 + 1
        assert_eq!(col_stats.null_count, 2);
    }
    Ok(())
}

#[test]
fn test_generate_virtual_column_statistics_in_memory_size() -> anyhow::Result<()> {
    let iter = |mut idx, data_type: DataType, has_null: bool| {
        std::iter::from_fn(move || {
            idx += 1;
            let (min, max, null_count) = if has_null {
                match data_type {
                    DataType::Number(NumberDataType::UInt64) => (
                        Scalar::Null,
                        Scalar::Number(NumberScalar::UInt64(idx as u64 + 10)),
                        1,
                    ),
                    DataType::String => (Scalar::Null, Scalar::String(format!("{}", idx + 10)), 1),
                    _ => unreachable!(),
                }
            } else {
                match data_type {
                    DataType::Number(NumberDataType::UInt64) => (
                        Scalar::Number(NumberScalar::UInt64(idx as u64)),
                        Scalar::Number(NumberScalar::UInt64(idx as u64 + 10)),
                        0,
                    ),
                    DataType::String => (
                        Scalar::String(format!("{}", idx)),
                        Scalar::String(format!("{}", idx + 10)),
                        0,
                    ),
                    _ => unreachable!(),
                }
            };
            // the type code of virtual column statistics
            let data_type_code = match data_type {
                DataType::Number(NumberDataType::UInt64) => 2,
                DataType::String => 5,
                _ => unreachable!(),
            };

            let col_stats = ColumnStatistics::new(min, max, null_count, 10, Some(5));
            let virtual_col_meta = VirtualColumnMeta {
                offset: 0,
                len: 100,
                num_values: 10,
                data_type: data_type_code,
                extended_physical_type: None,
                column_stat: Some(col_stats),
            };
            Some((idx, virtual_col_meta))
        })
    };

    let tests = vec![
        // combine two virtual column statistics with same data type
        (DataType::String, DataType::String, true),
        (
            DataType::Number(NumberDataType::UInt64),
            DataType::Number(NumberDataType::UInt64),
            false,
        ),
        // combine two virtual column statistics with different data type
        (
            DataType::String,
            DataType::Number(NumberDataType::UInt64),
            true,
        ),
        (
            DataType::String,
            DataType::Number(NumberDataType::UInt64),
            false,
        ),
    ];

    let num_of_cols = 100;
    for (left_type, right_type, has_null) in tests {
        let left_virtual_col_meta =
            HashMap::from_iter(iter(0, left_type.clone(), has_null).take(num_of_cols));
        let right_virtual_col_meta =
            HashMap::from_iter(iter(0, right_type.clone(), has_null).take(num_of_cols));
        let r = reducers::generate_virtual_column_statistics(&[
            left_virtual_col_meta,
            right_virtual_col_meta,
        ]);
        // if types are different, do not generate virtual column statistics
        if left_type != right_type {
            assert_eq!(0, r.len());
            continue;
        }
        assert_eq!(num_of_cols, r.len());
        for idx in 1..=num_of_cols as u32 {
            let col_stats = r.get(&idx);
            assert!(col_stats.is_some());
            let col_stats = col_stats.unwrap();
            assert_eq!(col_stats.in_memory_size, 20);
            if has_null {
                assert_eq!(col_stats.null_count, 2);
            } else {
                assert_eq!(col_stats.null_count, 0);
            }
        }
    }

    Ok(())
}

#[test]
fn test_reduce_virtual_column_statistics_in_memory_size() -> anyhow::Result<()> {
    let iter = |mut idx, data_type: DataType, has_null: bool| {
        std::iter::from_fn(move || {
            idx += 1;
            let (min, max, null_count) = if has_null {
                match data_type {
                    DataType::Number(NumberDataType::UInt64) => (
                        Scalar::Null,
                        Scalar::Number(NumberScalar::UInt64(idx as u64 + 10)),
                        1,
                    ),
                    DataType::String => (Scalar::Null, Scalar::String(format!("{}", idx + 10)), 1),
                    _ => unreachable!(),
                }
            } else {
                match data_type {
                    DataType::Number(NumberDataType::UInt64) => (
                        Scalar::Number(NumberScalar::UInt64(idx as u64)),
                        Scalar::Number(NumberScalar::UInt64(idx as u64 + 10)),
                        0,
                    ),
                    DataType::String => (
                        Scalar::String(format!("{}", idx)),
                        Scalar::String(format!("{}", idx + 10)),
                        0,
                    ),
                    _ => unreachable!(),
                }
            };
            Some((
                idx,
                ColumnStatistics::new(min, max, null_count, 10, Some(5)),
            ))
        })
    };

    let tests = vec![
        // combine two virtual column statistics with same data type
        (DataType::String, DataType::String, true),
        (
            DataType::Number(NumberDataType::UInt64),
            DataType::Number(NumberDataType::UInt64),
            false,
        ),
        // combine two virtual column statistics with different data type
        (
            DataType::String,
            DataType::Number(NumberDataType::UInt64),
            true,
        ),
        (
            DataType::String,
            DataType::Number(NumberDataType::UInt64),
            false,
        ),
    ];

    let num_of_cols = 100;
    for (left_type, right_type, has_null) in tests {
        let left_virtual_col_stats =
            HashMap::from_iter(iter(0, left_type.clone(), has_null).take(num_of_cols));
        let right_virtual_col_stats =
            HashMap::from_iter(iter(0, right_type.clone(), has_null).take(num_of_cols));
        let r = reducers::reduce_virtual_column_statistics(&[
            Some(left_virtual_col_stats),
            Some(right_virtual_col_stats),
        ]);
        assert!(r.is_some());
        let r = r.unwrap();
        // if virtual column statistics types are different, the result is empty.
        if left_type != right_type {
            assert_eq!(0, r.len());
            continue;
        }
        assert_eq!(num_of_cols, r.len());
        // there should be 100 columns in the result
        for idx in 1..=num_of_cols as u32 {
            let col_stats = r.get(&idx);
            assert!(col_stats.is_some());
            let col_stats = col_stats.unwrap();
            assert_eq!(col_stats.in_memory_size, 20);
            if has_null {
                assert_eq!(col_stats.null_count, 2);
            } else {
                assert_eq!(col_stats.null_count, 0);
            }
        }
    }

    // if any virtual column statistics is None, the result is None.
    let left_virtual_col_stats =
        HashMap::from_iter(iter(0, DataType::String, true).take(num_of_cols));
    let r = reducers::reduce_virtual_column_statistics(&[Some(left_virtual_col_stats), None]);
    assert!(r.is_none());

    Ok(())
}

#[test]
fn test_reduce_cluster_statistics() -> anyhow::Result<()> {
    let default_cluster_key_info = ClusterKeyInfo::new((0, "(a)".to_string()), ClusterType::Linear);
    let cluster_stats_0 = Some(ClusterStatistics::new(
        0,
        vec![Scalar::from(2i64)],
        vec![Scalar::from(4i64)],
        0,
    ));

    let cluster_stats_1 = Some(ClusterStatistics::new(
        0,
        vec![Scalar::from(1i64)],
        vec![Scalar::from(3i64)],
        1,
    ));

    let cluster_stats_2 = Some(ClusterStatistics::new(
        0,
        vec![Scalar::Null],
        vec![Scalar::Null],
        0,
    ));

    let res_0 = reducers::reduce_cluster_statistics(
        &[cluster_stats_0.clone(), cluster_stats_1.clone()],
        Some(&default_cluster_key_info),
    );
    let expect = Some(ClusterStatistics::new(
        0,
        vec![Scalar::from(1i64)],
        vec![Scalar::from(4i64)],
        1,
    ));
    assert_eq!(res_0, expect);

    let res_1 = reducers::reduce_cluster_statistics(
        &[cluster_stats_2, cluster_stats_0.clone()],
        Some(&default_cluster_key_info),
    );
    let expect = Some(ClusterStatistics::new(
        0,
        vec![Scalar::from(2i64)],
        vec![Scalar::Null],
        0,
    ));
    assert_eq!(res_1, expect);

    let res_2 = reducers::reduce_cluster_statistics(
        &[cluster_stats_0.clone(), None],
        Some(&default_cluster_key_info),
    );
    assert_eq!(res_2, None);

    let other_cluster_key_info = ClusterKeyInfo::new((1, "(a)".to_string()), ClusterType::Linear);
    let res_3 = reducers::reduce_cluster_statistics(
        &[cluster_stats_0, cluster_stats_1],
        Some(&other_cluster_key_info),
    );
    assert_eq!(res_3, None);

    // multi cluster keys.
    let multi_cluster_stats_0 = Some(ClusterStatistics::new(
        0,
        vec![Scalar::from(1i64), Scalar::from(4i64)],
        vec![Scalar::from(1i64), Scalar::from(4i64)],
        0,
    ));
    let multi_cluster_stats_2 = Some(ClusterStatistics::new(
        0,
        vec![Scalar::from(3i64), Scalar::from(2i64)],
        vec![Scalar::from(3i64), Scalar::from(2i64)],
        0,
    ));
    let res_4 = reducers::reduce_cluster_statistics(
        &[multi_cluster_stats_0, multi_cluster_stats_2],
        Some(&default_cluster_key_info),
    );
    let expect = Some(ClusterStatistics::new(
        0,
        vec![Scalar::from(1i64), Scalar::from(4i64)],
        vec![Scalar::from(3i64), Scalar::from(2i64)],
        0,
    ));
    assert_eq!(res_4, expect);

    let hilbert_cluster_stats_0 = Some(ClusterStatistics::new(
        0,
        vec![Scalar::from(5i64), Scalar::from(2i64)],
        vec![Scalar::from(6i64), Scalar::from(4i64)],
        1,
    ));
    let hilbert_cluster_stats_1 = Some(ClusterStatistics::new(
        0,
        vec![Scalar::from(1i64), Scalar::from(3i64)],
        vec![Scalar::from(7i64), Scalar::from(8i64)],
        2,
    ));
    let hilbert_cluster_key_info =
        ClusterKeyInfo::new((0, "HILBERT(a, b)".to_string()), ClusterType::Hilbert);
    let res_5 = reducers::reduce_cluster_statistics(
        &[hilbert_cluster_stats_0, hilbert_cluster_stats_1],
        Some(&hilbert_cluster_key_info),
    );
    let expect = Some(ClusterStatistics::new(
        0,
        vec![Scalar::from(1i64), Scalar::from(2i64)],
        vec![Scalar::from(7i64), Scalar::from(8i64)],
        2,
    ));
    assert_eq!(res_5, expect);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_ft_cluster_stats_with_vector_keeps_full_block_for_scalar_suffix() -> anyhow::Result<()>
{
    let blocks = DataBlock::new_from_columns(vec![
        Int32Type::from_data(vec![1i32, 2, 3, 4]),
        UInt64Type::from_data(vec![10u64, 20, 30, 40]),
        Int32Type::from_data(vec![50i32, 1, 100, 60]),
    ]);
    let origin = Some(ClusterStatistics::new(
        0,
        vec![
            Scalar::Number(NumberScalar::Int32(1)),
            Scalar::Number(NumberScalar::Int32(1)),
        ],
        vec![
            Scalar::Number(NumberScalar::Int32(4)),
            Scalar::Number(NumberScalar::Int32(100)),
        ],
        0,
    ));

    let block_compactor =
        BlockThresholds::new(1_000_000, 125 * 1024 * 1024, 16 * 1024 * 1024, 1000);
    let stats_gen = ClusterStatsGenerator::new(
        0,
        vec![
            ClusterStatsKey {
                offset: 0,
                source_column_id: Some(10),
            },
            ClusterStatsKey {
                offset: 2,
                source_column_id: Some(20),
            },
        ],
        0,
        0,
        block_compactor,
        vec![],
        ClusterStatsLayout::Vector(VectorClusterOperator {
            info: VectorClusterInfo {
                key_index: 1,
                column_id: 1,
                column_name: "embedding".to_string(),
                dimension: 2,
                distance_type: VectorDistanceType::L2,
            },
            vector_column_input_offset: 1,
            vector_cluster_id_offset: 1,
        }),
        vec![],
        FunctionContext::default(),
    );

    let state = stats_gen.gen_with_origin_stats(blocks, origin)?;
    let stats = state.cluster_stats.unwrap();
    assert_eq!(stats.min().as_slice(), &[
        Scalar::from(1i32),
        Scalar::from(1i32)
    ]);
    assert_eq!(stats.max().as_slice(), &[
        Scalar::from(4i32),
        Scalar::from(100i32)
    ]);
    assert_eq!(
        state.column_min_max[&10],
        (Some(Scalar::from(1i32)), Some(Scalar::from(4i32)))
    );
    assert_eq!(
        state.column_min_max[&20],
        (Some(Scalar::from(1i32)), Some(Scalar::from(100i32)))
    );

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_accumulator() -> anyhow::Result<()> {
    let (schema, blocks) = TestFixture::gen_sample_blocks(10, 1);
    let mut stats_acc = RowOrientedSegmentBuilder::default();

    let operator = Operator::new(opendal::services::Memory::default())?.finish();
    let loc_generator = TableMetaLocationGenerator::new("/".to_owned());
    for item in blocks {
        let block = item?;
        let col_stats =
            gen_columns_statistics(&block, None, &schema, &BTreeMap::new(), HashMap::new())?;
        let block_writer = BlockWriter::new(
            &operator,
            &loc_generator,
            TestFixture::default_table_meta_timestamps(),
            true,
        );
        let (block_meta, _index_meta, _) = block_writer
            .write(FuseStorageFormat::Parquet, &schema, block, col_stats, None)
            .await?;
        stats_acc
            .add_block(block_meta, VirtualBlockInput::None)
            .unwrap();
    }

    assert_eq!(10, stats_acc.blocks_metas.len());
    assert!(stats_acc.block_count() > 0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_ft_cluster_stats_with_stats() -> anyhow::Result<()> {
    let schema = DataSchemaRefExt::create(vec![DataField::new(
        "a",
        DataType::Number(NumberDataType::Int32),
    )]);

    let columns = vec![Int32Type::from_data(vec![1i32, 2, 3])];

    let blocks = DataBlock::new_from_columns(columns);
    let origin = Some(ClusterStatistics::new(
        0,
        vec![Scalar::Number(NumberScalar::Int32(1))],
        vec![Scalar::Number(NumberScalar::Int32(5))],
        0,
    ));

    let block_compactor =
        BlockThresholds::new(1_000_000, 125 * 1024 * 1024, 16 * 1024 * 1024, 1000);
    let stats_gen = ClusterStatsGenerator::new(
        0,
        vec![ClusterStatsKey {
            offset: 0,
            source_column_id: None,
        }],
        0,
        0,
        block_compactor,
        vec![],
        ClusterStatsLayout::Linear,
        vec![],
        FunctionContext::default(),
    );
    let state = stats_gen.gen_with_origin_stats(blocks.clone(), origin.clone())?;
    let stats = state.cluster_stats.unwrap();
    assert_eq!(stats.min().as_slice(), &[Scalar::from(1i32)]);
    assert_eq!(stats.max().as_slice(), &[Scalar::from(3i32)]);

    // add expression executor.
    let expr = RawExpr::FunctionCall {
        span: None,
        name: "plus".to_string(),
        params: vec![],
        args: vec![
            RawExpr::ColumnRef {
                span: None,
                id: 0usize,
                data_type: schema.field(0).data_type().clone(),
                display_name: schema.field(0).name().clone(),
            },
            RawExpr::Constant {
                span: None,
                scalar: Scalar::Number(NumberScalar::UInt64(1)),
                data_type: None,
            },
        ],
    };
    let expr = check(expr, &BUILTIN_FUNCTIONS).unwrap();
    let operators = vec![BlockOperator::Map {
        exprs: vec![expr],
        projections: None,
    }];

    let stats_gen = ClusterStatsGenerator::new(
        0,
        vec![ClusterStatsKey {
            offset: 1,
            source_column_id: None,
        }],
        0,
        0,
        block_compactor,
        operators,
        ClusterStatsLayout::Linear,
        vec![],
        FunctionContext::default(),
    );
    let state = stats_gen.gen_with_origin_stats(blocks.clone(), origin.clone())?;
    let stats = state.cluster_stats.unwrap();
    assert_eq!(stats.min().as_slice(), &[Scalar::from(2i64)]);
    assert_eq!(stats.max().as_slice(), &[Scalar::from(4i64)]);

    // different cluster_key_id.
    let stats_gen = ClusterStatsGenerator::new(
        1,
        vec![ClusterStatsKey {
            offset: 0,
            source_column_id: None,
        }],
        0,
        0,
        block_compactor,
        vec![],
        ClusterStatsLayout::Linear,
        vec![],
        FunctionContext::default(),
    );
    let state = stats_gen.gen_with_origin_stats(blocks, origin)?;
    assert!(state.cluster_stats.is_none());

    Ok(())
}

#[test]
fn test_ft_stats_block_stats_string_columns_trimming() -> anyhow::Result<()> {
    let suite = || -> Result<()> {
        // prepare random strings
        // 100 string, length ranges from 0 to 100 (chars)
        let mut rand_strings: Vec<String> = vec![];
        for _ in 0..100 {
            let mut rnd = rand::thread_rng();
            let rand_string: String = rand::thread_rng()
                .sample_iter::<char, _>(rand::distributions::Standard)
                .take(rnd.gen_range(0..1000))
                .collect();

            rand_strings.push(rand_string);
        }

        let min_expr = rand_strings.iter().min().unwrap();
        let max_expr = rand_strings.iter().max().unwrap();

        let data_value_min = Scalar::String(min_expr.clone());
        let data_value_max = Scalar::String(max_expr.clone());

        let trimmed_min = data_value_min.clone().trim_min();
        let trimmed_max = data_value_max.clone().trim_max();

        // A prefix of U+10FFFF scalars only has no upper bound of its length:
        // the bound is unknown, stored as null.
        if is_degenerated_case(max_expr.as_str()) {
            assert_eq!(trimmed_max, Scalar::Null);
        } else {
            assert!(char_len(trimmed_max.as_string().unwrap()) <= STATS_STRING_PREFIX_LEN);
            assert!(trimmed_max >= data_value_max);
        }
        assert!(char_len(trimmed_min.as_string().unwrap()) <= STATS_STRING_PREFIX_LEN);
        assert!(trimmed_min <= data_value_min);
        Ok(())
    };

    // let runs = 0..1000;  // use this setting at home
    let runs = 0..100;
    for _ in runs {
        suite()?
    }
    Ok(())
}

#[test]
fn test_ft_stats_block_stats_string_columns_trimming_using_eval() -> anyhow::Result<()> {
    // verifies (randomly) the following assumptions:
    //
    // https://github.com/datafuselabs/databend/issues/7829
    // > ...
    // > in a way that preserves the property of min/max statistics:
    // > the trimmed max should be larger than the non-trimmed one, and the trimmed min
    // > should be lesser than the non-trimmed one.

    let suite = || -> Result<()> {
        // prepare random strings
        // 100 string, length ranges from 0 to 100 (chars)
        let mut rand_strings: Vec<String> = vec![];
        let rows = 100;
        for _ in 0..rows {
            let mut rnd = rand::thread_rng();
            let rand_string: String = rand::thread_rng()
                .sample_iter::<char, _>(rand::distributions::Standard)
                .take(rnd.gen_range(0..1000))
                .collect();

            rand_strings.push(rand_string);
        }

        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "a",
            TableDataType::String,
        )]));

        // build test data block, which has only on column, of String type
        let data_col = StringType::from_data(
            rand_strings
                .iter()
                .map(|s| s.as_str())
                .collect::<Vec<&str>>(),
        );
        let block = DataBlock::new_from_columns(vec![data_col.clone()]);

        let entries = [data_col.into()];
        let min_col = eval_aggr("min", vec![], &entries, rows, vec![])?;
        let max_col = eval_aggr("max", vec![], &entries, rows, vec![])?;

        let min_expr = min_col.0.index(0).unwrap();
        let max_expr = max_col.0.index(0).unwrap();

        // generate the statistics of column
        let stats_of_columns =
            gen_columns_statistics(&block, None, &schema, &BTreeMap::new(), HashMap::new())
                .unwrap();

        // Statistics are collected even when the max starts with U+10FFFF scalars;
        // its upper bound is then unknown, stored as null. Otherwise
        // check that, trimmed "col_stats.max" always large than or equal to the untrimmed "max_expr"
        let col_stats = stats_of_columns.get(&0).unwrap();
        if is_degenerated_case(max_expr.as_string().unwrap()) {
            assert_eq!(col_stats.max(), &Scalar::Null);
        } else {
            assert!(
                col_stats.max().clone() >= max_expr.to_owned(),
                "left [{}]\nright [{}]",
                col_stats.max().clone(),
                max_expr
            );
        }
        // check that, trimmed "col_stats.min always less than or equal to the untrimmed "mn_expr"
        assert!(
            col_stats.min().clone() <= min_expr.to_owned(),
            "left [{}]\nright [{}]",
            col_stats.min().clone(),
            min_expr
        );
        Ok(())
    };

    // let runs = 0..1000;  // use this at home

    let runs = 0..100;
    for _ in runs {
        suite()?
    }
    Ok(())
}

fn is_degenerated_case(value: &str) -> bool {
    // check if the value (untrimmed) is in degenerated condition:
    // - the length of string value is larger or equal than STRING_PREFIX_LEN
    // - AND the string has a prefix of length STRING_PREFIX_LEN, for all the char C in prefix,
    //   C > REPLACEMENT_CHAR; which means we can not replace any of them.
    let larger_than_prefix_len = value.chars().count() > STATS_STRING_PREFIX_LEN;
    let prefixed_with_irreplaceable_chars = value
        .chars()
        .take(STATS_STRING_PREFIX_LEN)
        .all(|c| c >= END_OF_UNICODE_RANGE);

    larger_than_prefix_len && prefixed_with_irreplaceable_chars
}

fn char_len(value: &str) -> usize {
    value.chars().count()
}

#[test]
fn test_reduce_block_meta() -> anyhow::Result<()> {
    // case 1: empty input should return the default statistics
    let block_metas: Vec<BlockMeta> = vec![];
    let reduced = reduce_block_metas(&block_metas, BlockThresholds::default(), None)?;
    assert_eq!(Statistics::default(), reduced);

    // case 2: accumulated variants of size index should be as expected
    // reduction of ColumnStatistics, ClusterStatistics already covered by other cases
    let mut rng = rand::thread_rng();
    let size = 100_u64;
    let location = ("".to_owned(), 0);
    let mut blocks = vec![];
    let mut acc_row_count = 0;
    let mut acc_block_size = 0;
    let mut acc_file_size = 0;
    let mut acc_bloom_filter_index_size = 0;
    let mut acc_granule_index_size = 0;
    for _ in 0..size {
        let row_count = rng.r#gen::<u64>() / size;
        let block_size = rng.r#gen::<u64>() / size;
        let file_size = rng.r#gen::<u64>() / size;
        let bloom_filter_index_size = rng.r#gen::<u64>() / size / 3;
        let granule_mins_size = rng.r#gen::<u64>() / size / 6;
        let granule_offsets_size = rng.r#gen::<u64>() / size / 6;
        acc_row_count += row_count;
        acc_block_size += block_size;
        acc_file_size += file_size;
        acc_bloom_filter_index_size += bloom_filter_index_size;
        acc_granule_index_size += granule_mins_size + granule_offsets_size;
        let mut block_meta = BlockMeta::new(
            row_count,
            block_size,
            file_size,
            HashMap::new(),
            HashMap::new(),
            None,
            location.clone(),
            None,
            bloom_filter_index_size,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Compression::Lz4Raw,
            Some(Utc::now()),
        );
        block_meta.granule_index = Some(
            databend_storages_common_table_meta::meta::GranuleIndexLayout {
                granule_rows: 100,
                mins: Some(
                    databend_storages_common_table_meta::meta::GranuleIndexFileLayout {
                        location: ("mins".to_string(), 0),
                        size: granule_mins_size,
                        columns: HashMap::new(),
                    },
                ),
                offsets: databend_storages_common_table_meta::meta::GranuleIndexFileLayout {
                    location: ("offsets".to_string(), 0),
                    size: granule_offsets_size,
                    columns: HashMap::new(),
                },
            },
        );
        blocks.push(block_meta);
    }

    let stats = reduce_block_metas(&blocks, BlockThresholds::default(), None)?;

    assert_eq!(acc_row_count, stats.row_count);
    assert_eq!(acc_block_size, stats.uncompressed_byte_size);
    assert_eq!(acc_file_size, stats.compressed_byte_size);
    assert_eq!(
        acc_bloom_filter_index_size + acc_granule_index_size,
        stats.index_size
    );

    Ok(())
}

// A block written before ADD COLUMN does not store the column and reads it as the
// default value. A block that stores a column without statistics leaves it unknown.
#[tokio::test(flavor = "multi_thread")]
async fn test_column_statistics_complete_with_defaults() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx: Arc<dyn TableContext> = fixture.new_query_ctx().await?;
    let int = |v: i32| Scalar::Number(NumberScalar::Int32(v));
    let int_type = TableDataType::Number(NumberDataType::Int32);
    let schema = TableSchema::new(vec![
        TableField::new_from_column_id("id", int_type.clone(), 0),
        TableField::new_from_column_id("c", int_type.wrap_nullable(), 1)
            .with_default_expr(Some("5".to_string())),
        TableField::new_from_column_id("ts", TableDataType::Timestamp, 2)
            .with_default_expr(Some("'2024-01-01 00:00:00'".to_string())),
        TableField::new_from_column_id(
            "a",
            TableDataType::Array(Box::new(int_type.clone())).wrap_nullable(),
            3,
        ),
        TableField::new_from_column_id("ts_utc", TableDataType::Timestamp, 4)
            .with_default_expr(Some("'2024-01-01 00:00:00.000000+00:00'".to_string())),
    ]);
    let defaults = ColumnDefaults::new(ctx, Arc::new(schema));

    let block = |stats: &[(u32, i32)], stored: &[u32]| {
        let col_stats = stats
            .iter()
            .map(|(id, v)| (*id, ColumnStatistics::new(int(*v), int(*v), 0, 4, Some(1))))
            .collect::<HashMap<_, _>>();
        let col_metas = stored
            .iter()
            .map(|id| (*id, ColumnMeta::Parquet(ColumnMetaV0::new(0, 4, 1))))
            .collect::<HashMap<_, _>>();
        BlockMeta::new(
            1,
            4,
            4,
            col_stats,
            col_metas,
            None,
            ("".to_owned(), 0),
            None,
            0,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Compression::Lz4Raw,
            None,
        )
    };
    let reduce =
        |blocks: &[BlockMeta]| reduce_block_metas(blocks, BlockThresholds::default(), None);
    let old = block(&[(0, 1)], &[0]);
    let new = block(&[(0, 2), (1, 10)], &[0, 1]);
    let no_stats = block(&[(0, 3)], &[0, 1]);

    // `old` does not store the column and counts as the default 5.
    let blocks = [old, new.clone()];
    let summary = reduce(&blocks)?;
    let Cow::Owned(mut stats) = defaults.segment_summary(&summary, &blocks) else {
        panic!("expected the missing column statistics to be filled");
    };
    assert_eq!(stats.col_stats[&1].min(), &int(5));
    assert_eq!(stats.col_stats[&1].max(), &int(10));
    // A timestamp default without an offset, read in the time zone of each session, and
    // an array leaf without a default are not completed, and do not keep the summary
    // incomplete. A timestamp default with an offset is the same instant everywhere.
    assert!(!stats.col_stats.contains_key(&2) && !stats.col_stats.contains_key(&3));
    let utc = Scalar::Timestamp(1_704_067_200_000_000);
    assert_eq!(stats.col_stats[&4].min(), &utc);
    assert!(defaults.is_complete(&stats));

    // `no_stats` stores the column without statistics: it stays unknown.
    let blocks = [no_stats.clone(), new];
    let summary = reduce(&blocks)?;
    assert!(
        !(defaults.segment_summary(&summary, &blocks))
            .col_stats
            .contains_key(&1)
    );
    // And subtracting those rows leaves it unknown.
    reducers::deduct_statistics_mut(&mut stats, &reduce(&[no_stats])?);
    assert!(!stats.col_stats.contains_key(&1));

    // So does subtracting more NULLs than counted, as older versions could count.
    let with_nulls = |row_count, null_count| Statistics {
        row_count,
        col_stats: HashMap::from([(
            1,
            ColumnStatistics::new(int(5), int(5), null_count, 0, None),
        )]),
        ..Default::default()
    };
    let mut stats = with_nulls(3, 1);
    reducers::deduct_statistics_mut(&mut stats, &with_nulls(2, 2));
    assert!(!stats.col_stats.contains_key(&1));

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_column_statistics_complete_with_literal_defaults() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx: Arc<dyn TableContext> = fixture.new_query_ctx().await?;
    let timestamp = TableDataType::Timestamp;
    let timestamp_tz = TableDataType::TimestampTz;
    let int = TableDataType::Number(NumberDataType::Int32);
    let pair = TableDataType::Tuple {
        fields_name: vec!["ts".to_string(), "n".to_string()],
        fields_type: vec![timestamp.clone(), int.clone()],
    };
    for (data_type, default, complete) in [
        (timestamp.clone(), "'2024-01-01 00:00:00'", false),
        (timestamp.clone(), "'2024-01-01 00:00:00'::TIMESTAMP", false),
        (
            timestamp.clone(),
            "to_timestamp('2024-01-01 00:00:00')",
            false,
        ),
        (timestamp.clone(), "'2024-01-01 00:00:00+00:00'", true),
        (timestamp.clone(), "'2024-02-30 00:00:00+00:00'", false),
        (timestamp.wrap_nullable(), "NULL", true),
        (timestamp_tz.clone(), "'2024-01-01T08:00:00+0800'", true),
        // As DDL stores a TIMESTAMP_TZ value.
        (
            timestamp_tz.clone(),
            "'2024-01-01 08:00:00.000000 +0800'",
            true,
        ),
        (timestamp_tz, "'2024-01-01 08:00:00'", false),
        (TableDataType::Date, "'2024-01-01'", true),
        (TableDataType::Date, "'2024-02-30'", false),
        (int.clone(), "-5", true),
        (int.clone(), "1.9", false),
        (
            int,
            "to_minute(to_timestamp('2024-01-01 00:00:00+00:00'))",
            false,
        ),
        (pair.clone(), "('2024-01-01T00:00:00Z', -5)", true),
        (pair, "('2024-01-01 00:00:00', -5)", false),
    ] {
        let field = TableField::new("a", data_type).with_default_expr(Some(default.to_string()));
        let schema = TableSchema::new(vec![field]);
        let defaults = ColumnDefaults::of_fields(ctx.clone(), &schema, |_| true);
        let mut summary = Statistics {
            row_count: 2,
            ..Default::default()
        };
        defaults.complete_new_columns(&mut summary);
        for id in schema.field(0).leaf_column_ids() {
            assert_eq!(summary.col_stats.contains_key(&id), complete, "{default}");
        }
    }
    Ok(())
}

#[test]
fn test_encode_column_hll() -> anyhow::Result<()> {
    let schema = Arc::new(TableSchema::new(vec![
        TableField::new("a", TableDataType::Number(NumberDataType::Int32)),
        TableField::new("b", TableDataType::String),
    ]));
    let block = DataBlock::new_from_columns(vec![
        Int32Type::from_data(vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 9]),
        StringType::from_data(vec![
            "aa", "aa", "bb", "bb", "cc", "dd", "dd", "dd", "ee", "ff",
        ]),
    ]);

    let hll_columns = ApproxDistinctColumns::All;
    let ndv_columns_map =
        hll_columns.distinct_column_fields(schema.clone(), RangeIndex::supported_table_type)?;
    let column_hlls = build_column_hlls(&block, &ndv_columns_map)?.unwrap();
    let encoded = encode_column_hll(&column_hlls)?;
    let decoded = decode_column_hll(&encoded)?.unwrap();
    assert_eq!(column_hlls, decoded);
    Ok(())
}
