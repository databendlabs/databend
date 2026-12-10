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

use std::collections::HashMap;

use databend_common_exception::Result;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ColumnRef;
use databend_common_expression::Constant;
use databend_common_expression::DataBlock;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FromData;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalScalar;
use databend_common_expression::types::Int64Type;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::TimestampNtzType;
use databend_common_expression::types::TimestampType;
use databend_common_expression::types::decimal::DecimalSize;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_sql::plans::RuntimeFilterOp;

use super::JoinRuntimeFilterPacket;
use super::build_runtime_filter_infos;
use super::convert::build_min_max_filter;
use super::local_builder::SingleFilterBuilder;
use super::merge_join_runtime_filter_packets;
use super::packet::RuntimeFilterPacket;
use super::packet::SerializableDomain;
use crate::pipelines::processors::transforms::hash_join::desc::RuntimeFilterDesc;

fn make_desc(
    op: RuntimeFilterOp,
    data_type: DataType,
    single_row_build: bool,
) -> RuntimeFilterDesc {
    RuntimeFilterDesc {
        id: 0,
        op,
        build_key_index: None,
        single_row_build,
        build_key: Expr::ColumnRef(ColumnRef {
            span: None,
            id: 0,
            data_type: data_type.clone(),
            display_name: "b".to_string(),
        }),
        probe_targets: vec![(
            Expr::ColumnRef(ColumnRef {
                span: None,
                id: "p".to_string(),
                data_type,
                display_name: "p".to_string(),
            }),
            3,
        )],
        build_table_rows: Some(2),
        probe_table_rows: None,
        enable_bloom_runtime_filter: false,
        enable_inlist_runtime_filter: false,
        enable_min_max_runtime_filter: true,
    }
}

fn eval_bool_mask(filter: &Expr<String>, block: &DataBlock) -> Vec<Option<bool>> {
    let projected = filter
        .clone()
        .project_column_ref(|name| if name == "p" { Ok(0) } else { unreachable!() })
        .unwrap();
    let col = Evaluator::new(block, &FunctionContext::default(), &BUILTIN_FUNCTIONS)
        .run(&projected)
        .unwrap()
        .convert_to_full_column(projected.data_type(), block.num_rows());
    (0..col.len())
        .map(|i| match unsafe { col.index_unchecked(i) }.to_owned() {
            Scalar::Boolean(v) => Some(v),
            Scalar::Null => None,
            other => panic!("unexpected scalar {other:?}"),
        })
        .collect()
}

#[test]
fn test_local_builder_nullable_ignores_null_backing_slots() -> Result<()> {
    let desc = make_desc(
        RuntimeFilterOp::Gte,
        DataType::Number(NumberDataType::Int64).wrap_nullable(),
        false,
    );
    let mut builder = SingleFilterBuilder::new(&desc, 0, 0, 10)?;
    // Backing buffer for NULL slots contains 0, which must not pull min down from 50 to 0.
    builder.add_column(&Int64Type::from_opt_data(vec![None, Some(50), Some(80)]), 0)?;
    let packet = builder.finish(&FunctionContext::default())?;
    assert!(!packet.min_max_all_null);
    assert_eq!(
        packet.min_max,
        Some(SerializableDomain {
            min: Scalar::Number(NumberScalar::Int64(50)),
            max: Scalar::Number(NumberScalar::Int64(80)),
        })
    );
    Ok(())
}

#[test]
fn test_local_builder_all_null_marks_flag_without_domain() -> Result<()> {
    let desc = make_desc(
        RuntimeFilterOp::Gte,
        DataType::Number(NumberDataType::Int64).wrap_nullable(),
        false,
    );
    let mut builder = SingleFilterBuilder::new(&desc, 0, 0, 10)?;
    builder.add_column(&Int64Type::from_opt_data(vec![None, None]), 0)?;
    let packet = builder.finish(&FunctionContext::default())?;
    assert!(packet.min_max.is_none());
    assert!(packet.min_max_all_null);
    Ok(())
}

#[test]
fn test_local_builder_threshold_overflow_clears_domain_and_all_null_flag() -> Result<()> {
    let desc = make_desc(
        RuntimeFilterOp::Gte,
        DataType::Number(NumberDataType::Int64).wrap_nullable(),
        false,
    );
    let mut builder = SingleFilterBuilder::new(&desc, 0, 0, 2)?;
    builder.add_column(&Int64Type::from_opt_data(vec![None, None, None]), 0)?;
    let packet = builder.finish(&FunctionContext::default())?;
    assert!(packet.min_max.is_none());
    assert!(!packet.min_max_all_null);
    Ok(())
}

#[test]
fn test_local_builder_extracts_timestamp_and_decimal_min_max() -> Result<()> {
    let ts_desc = make_desc(RuntimeFilterOp::Gte, DataType::Timestamp, false);
    let mut ts_builder = SingleFilterBuilder::new(&ts_desc, 0, 0, 10)?;
    ts_builder.add_column(&TimestampType::from_data(vec![2_000_000, 1_000_000]), 0)?;
    let ts_pkt = ts_builder.finish(&FunctionContext::default())?;
    assert_eq!(
        ts_pkt.min_max,
        Some(SerializableDomain {
            min: Scalar::Timestamp(1_000_000),
            max: Scalar::Timestamp(2_000_000),
        })
    );

    let size = DecimalSize::new_unchecked(38, 2);
    let dec_ty = DataType::Decimal(size);
    let dec_desc = make_desc(RuntimeFilterOp::Lt, dec_ty.clone(), false);
    let mut col = ColumnBuilder::with_capacity(&dec_ty, 2);
    col.push(Scalar::Decimal(DecimalScalar::Decimal128(950, size)).as_ref());
    col.push(Scalar::Decimal(DecimalScalar::Decimal128(-125, size)).as_ref());
    let mut dec_builder = SingleFilterBuilder::new(&dec_desc, 0, 0, 10)?;
    dec_builder.add_column(&col.build(), 0)?;
    let dec_pkt = dec_builder.finish(&FunctionContext::default())?;
    assert_eq!(
        dec_pkt.min_max,
        Some(SerializableDomain {
            min: Scalar::Decimal(DecimalScalar::Decimal128(-125, size)),
            max: Scalar::Decimal(DecimalScalar::Decimal128(950, size)),
        })
    );
    Ok(())
}

#[test]
fn test_merge_all_null_with_valid_bounds_keeps_bounds() -> Result<()> {
    let bounds = SerializableDomain {
        min: Scalar::Number(NumberScalar::Int32(10)),
        max: Scalar::Number(NumberScalar::Int32(20)),
    };
    let p1 = JoinRuntimeFilterPacket::complete(
        HashMap::from([(1, RuntimeFilterPacket {
            id: 1,
            inlist: None,
            min_max: None,
            min_max_all_null: true,
            bloom: None,
        })]),
        2,
    );
    let p2 = JoinRuntimeFilterPacket::complete(
        HashMap::from([(1, RuntimeFilterPacket {
            id: 1,
            inlist: None,
            min_max: Some(bounds.clone()),
            min_max_all_null: false,
            bloom: None,
        })]),
        2,
    );
    let merged = merge_join_runtime_filter_packets(vec![p1, p2], 100, 100, 100)?;
    let entry = merged.packets.unwrap().remove(&1).unwrap();
    assert_eq!(entry.min_max, Some(bounds));
    assert!(!entry.min_max_all_null);
    Ok(())
}

#[test]
fn test_merge_two_all_null_packets_stays_all_null() -> Result<()> {
    let make = || {
        JoinRuntimeFilterPacket::complete(
            HashMap::from([(1, RuntimeFilterPacket {
                id: 1,
                inlist: None,
                min_max: None,
                min_max_all_null: true,
                bloom: None,
            })]),
            2,
        )
    };
    let merged = merge_join_runtime_filter_packets(vec![make(), make()], 100, 100, 100)?;
    let entry = merged.packets.unwrap().remove(&1).unwrap();
    assert!(entry.min_max.is_none());
    assert!(entry.min_max_all_null);
    Ok(())
}

#[test]
fn test_merge_overflowed_packet_clears_bounds_and_all_null() -> Result<()> {
    let overflowed = JoinRuntimeFilterPacket::complete(
        HashMap::from([(1, RuntimeFilterPacket {
            id: 1,
            inlist: None,
            min_max: None,
            min_max_all_null: false,
            bloom: None,
        })]),
        2,
    );
    let valid = JoinRuntimeFilterPacket::complete(
        HashMap::from([(1, RuntimeFilterPacket {
            id: 1,
            inlist: None,
            min_max: Some(SerializableDomain {
                min: Scalar::Number(NumberScalar::Int32(10)),
                max: Scalar::Number(NumberScalar::Int32(20)),
            }),
            min_max_all_null: false,
            bloom: None,
        })]),
        2,
    );
    let merged = merge_join_runtime_filter_packets(vec![overflowed, valid], 100, 100, 100)?;
    let entry = merged.packets.unwrap().remove(&1).unwrap();
    assert!(entry.min_max.is_none());
    assert!(!entry.min_max_all_null);
    Ok(())
}

#[test]
fn test_convert_one_sided_range_operators_evaluate_exact_rows() -> Result<()> {
    let ty = DataType::Number(NumberDataType::Int64).wrap_nullable();
    let desc = make_desc(RuntimeFilterOp::Eq, ty, false);
    let bounds = SerializableDomain {
        min: Scalar::Number(NumberScalar::Int64(10)),
        max: Scalar::Number(NumberScalar::Int64(20)),
    };
    let block = DataBlock::new_from_columns(vec![Int64Type::from_opt_data(vec![
        Some(5),
        Some(10),
        Some(15),
        Some(20),
        Some(25),
        None,
    ])]);

    for (op, expected) in [
        // `and_filters` maps a NULL probe key to false; both drop the row.
        (RuntimeFilterOp::Eq, vec![
            Some(false),
            Some(true),
            Some(true),
            Some(true),
            Some(false),
            Some(false),
        ]),
        (RuntimeFilterOp::Gt, vec![
            Some(false),
            Some(false),
            Some(true),
            Some(true),
            Some(true),
            None,
        ]),
        (RuntimeFilterOp::Gte, vec![
            Some(false),
            Some(true),
            Some(true),
            Some(true),
            Some(true),
            None,
        ]),
        (RuntimeFilterOp::Lt, vec![
            Some(true),
            Some(true),
            Some(true),
            Some(false),
            Some(false),
            None,
        ]),
        (RuntimeFilterOp::Lte, vec![
            Some(true),
            Some(true),
            Some(true),
            Some(true),
            Some(false),
            None,
        ]),
    ] {
        let expr = build_min_max_filter(
            bounds.clone(),
            op,
            &desc.probe_targets[0].0,
            &desc.build_key,
        )?
        .unwrap();
        assert_eq!(eval_bool_mask(&expr, &block), expected, "failed for {op:?}");
    }
    Ok(())
}

#[test]
fn test_convert_timestamp_ntz_and_decimal_evaluate_exact_rows() -> Result<()> {
    let ntz_desc = make_desc(RuntimeFilterOp::Gte, DataType::TimestampNtz, false);
    let ntz_expr = build_min_max_filter(
        SerializableDomain {
            min: Scalar::TimestampNtz(100),
            max: Scalar::TimestampNtz(200),
        },
        RuntimeFilterOp::Gte,
        &ntz_desc.probe_targets[0].0,
        &ntz_desc.build_key,
    )?
    .unwrap();
    let ntz_block =
        DataBlock::new_from_columns(vec![TimestampNtzType::from_data(vec![99, 100, 250])]);
    assert_eq!(eval_bool_mask(&ntz_expr, &ntz_block), vec![
        Some(false),
        Some(true),
        Some(true)
    ]);

    let size = DecimalSize::new_unchecked(18, 2);
    let dec_ty = DataType::Decimal(size);
    let dec_desc = make_desc(RuntimeFilterOp::Lt, dec_ty.clone(), false);
    let dec_expr = build_min_max_filter(
        SerializableDomain {
            min: Scalar::Decimal(DecimalScalar::Decimal64(100, size)),
            max: Scalar::Decimal(DecimalScalar::Decimal64(300, size)),
        },
        RuntimeFilterOp::Lt,
        &dec_desc.probe_targets[0].0,
        &dec_desc.build_key,
    )?
    .unwrap();
    let mut dec_col = ColumnBuilder::with_capacity(&dec_ty, 3);
    dec_col.push(Scalar::Decimal(DecimalScalar::Decimal64(299, size)).as_ref());
    dec_col.push(Scalar::Decimal(DecimalScalar::Decimal64(300, size)).as_ref());
    dec_col.push(Scalar::Decimal(DecimalScalar::Decimal64(301, size)).as_ref());
    let dec_block = DataBlock::new_from_columns(vec![dec_col.build()]);
    assert_eq!(eval_bool_mask(&dec_expr, &dec_block), vec![
        Some(true),
        Some(false),
        Some(false)
    ]);
    Ok(())
}

#[test]
fn test_convert_string_unbounded_max_allows_lower_bound_and_skips_upper_bound() -> Result<()> {
    let desc = make_desc(RuntimeFilterOp::Gte, DataType::String, false);
    let unbounded = SerializableDomain {
        min: Scalar::String("m".to_string()),
        max: Scalar::Null,
    };
    assert!(
        build_min_max_filter(
            unbounded.clone(),
            RuntimeFilterOp::Gte,
            &desc.probe_targets[0].0,
            &desc.build_key,
        )?
        .is_some()
    );
    for upper_op in [
        RuntimeFilterOp::Lt,
        RuntimeFilterOp::Lte,
        RuntimeFilterOp::Eq,
    ] {
        assert!(
            build_min_max_filter(
                unbounded.clone(),
                upper_op,
                &desc.probe_targets[0].0,
                &desc.build_key,
            )?
            .is_none()
        );
    }
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_convert_empty_and_all_null_builds_emit_false_for_range_only() -> Result<()> {
    let range_desc = make_desc(RuntimeFilterOp::Gte, DataType::Timestamp, true);
    let eq_desc = make_desc(RuntimeFilterOp::Eq, DataType::Timestamp, false);

    let empty = JoinRuntimeFilterPacket::complete_without_filters(0);
    let range_empty =
        build_runtime_filter_infos(empty.clone(), HashMap::from([(0, &range_desc)]), 10, 1).await?;
    assert!(matches!(
        range_empty[&3].filters[0].min_max,
        Some(Expr::Constant(Constant {
            scalar: Scalar::Boolean(false),
            ..
        }))
    ));
    let eq_empty = build_runtime_filter_infos(empty, HashMap::from([(0, &eq_desc)]), 10, 1).await?;
    assert!(eq_empty.is_empty());

    let all_null = JoinRuntimeFilterPacket::complete(
        HashMap::from([(0, RuntimeFilterPacket {
            id: 0,
            inlist: None,
            min_max: None,
            min_max_all_null: true,
            bloom: None,
        })]),
        1,
    );
    let range_null =
        build_runtime_filter_infos(all_null.clone(), HashMap::from([(0, &range_desc)]), 10, 1)
            .await?;
    assert!(matches!(
        range_null[&3].filters[0].min_max,
        Some(Expr::Constant(Constant {
            scalar: Scalar::Boolean(false),
            ..
        }))
    ));
    let eq_null =
        build_runtime_filter_infos(all_null, HashMap::from([(0, &eq_desc)]), 10, 1).await?;
    assert!(eq_null[&3].filters[0].min_max.is_none());
    Ok(())
}

#[tokio::test(flavor = "current_thread")]
async fn test_convert_single_row_build_allows_one_row_and_suppresses_multiple_rows() -> Result<()> {
    let desc = make_desc(RuntimeFilterOp::Gte, DataType::Timestamp, true);
    let pkt = |rows| {
        JoinRuntimeFilterPacket::complete(
            HashMap::from([(0, RuntimeFilterPacket {
                id: 0,
                inlist: None,
                min_max: Some(SerializableDomain {
                    min: Scalar::Timestamp(1_000),
                    max: Scalar::Timestamp(2_000),
                }),
                min_max_all_null: false,
                bloom: None,
            })]),
            rows,
        )
    };

    let one_row = build_runtime_filter_infos(pkt(1), HashMap::from([(0, &desc)]), 10, 1).await?;
    assert!(one_row[&3].filters[0].min_max.is_some());

    let two_rows = build_runtime_filter_infos(pkt(2), HashMap::from([(0, &desc)]), 10, 1).await?;
    assert!(two_rows.is_empty());
    Ok(())
}
