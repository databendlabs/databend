use std::io::Write;

use databend_common_column::types::months_days_micros;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::FromData;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::StateSerdeItem;
use databend_common_expression::aggregate::aggregate_function::*;
use databend_common_expression::aggregate_function::AggregateStateWritePolicy;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::BooleanType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::Decimal64Type;
use databend_common_expression::types::Decimal128Type;
use databend_common_expression::types::DecimalScalar;
use databend_common_expression::types::DecimalSize;
use databend_common_expression::types::Float64Type;
use databend_common_expression::types::Int32Type;
use databend_common_expression::types::Int64Type;
use databend_common_expression::types::IntervalType;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::StringType;
use databend_common_expression::types::UInt64Type;
use databend_common_functions::aggregates::AGGR_REGISTRY;
use goldenfile::Mint;

use super::support::AggregationSimulator;
use super::support::assert_v2_direct_matches_serialized;
use super::support::assert_v2_read_only_matches_final_result;
use super::support::assert_v2_serialized_read_only_matches_final_result;
use super::support::eval_aggregate;
use super::support::eval_v2_aggr;
use super::support::simulate_two_groups_group_by;
use super::support::write_aggregate_expr_case;

fn run_sum_cases(file: &mut impl Write, simulator: impl AggregationSimulator) {
    let columns = [
        (
            "a",
            databend_common_expression::types::number::Int64Type::from_data(vec![4i64, 3, 2, 1])
                .into(),
        ),
        (
            "b",
            databend_common_expression::types::number::UInt64Type::from_data(vec![1u64, 2, 1, 3])
                .into(),
        ),
        (
            "i32_col",
            Int32Type::from_data(vec![-10, 20, -30, 40]).into(),
        ),
        (
            "f",
            Float64Type::from_data(vec![1.25, -2.5, 3.75, 4.5]).into(),
        ),
        (
            "dec",
            Decimal64Type::from_opt_data_with_size(
                vec![Some(110), Some(220), None, Some(330)],
                Some(DecimalSize::new_unchecked(15, 2)),
            )
            .into(),
        ),
        (
            "dec128",
            Decimal128Type::from_data_with_size(
                vec![123_i128, -45, 600, 22],
                Some(DecimalSize::new_unchecked(38, 2)),
            )
            .into(),
        ),
        (
            "interval_col",
            IntervalType::from_data(vec![
                months_days_micros::new(1, 2, 3),
                months_days_micros::new(0, 3, 4),
                months_days_micros::new(2, 0, 5),
                months_days_micros::new(0, 1, 6),
            ])
            .into(),
        ),
        (
            "cond",
            BooleanType::from_data(vec![true, false, true, false]).into(),
        ),
        (
            "cond_nullable",
            BooleanType::from_data_with_validity(vec![true, true, false, true], vec![
                true, false, true, true,
            ])
            .into(),
        ),
        (
            "const_int",
            databend_common_expression::BlockEntry::new_const_column_arg::<
                databend_common_expression::types::Int32Type,
            >(5, 4),
        ),
        (
            "const_int_null",
            databend_common_expression::BlockEntry::new_const_column_arg::<
                databend_common_expression::types::NullableType<
                    databend_common_expression::types::Int32Type,
                >,
            >(None, 4),
        ),
        (
            "x_null",
            databend_common_expression::types::number::UInt64Type::from_data_with_validity(
                vec![1u64, 2, 3, 4],
                vec![true, true, false, false],
            )
            .into(),
        ),
        (
            "all_null",
            databend_common_expression::types::number::UInt64Type::from_data_with_validity(
                vec![1u64, 2, 3, 4],
                vec![false, false, false, false],
            )
            .into(),
        ),
    ];
    let columns = columns.as_slice();

    write_aggregate_expr_case(file, "sum(1)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum(NULL)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum(a)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum(i32_col)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum(const_int)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum(const_int_null)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum(f)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum(dec)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum(dec128)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum(interval_col)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum(x_null)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum(all_null)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum_state(x_null)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum_state(NULL)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum_distinct(NULL)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum_distinct(b)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum_distinct(dec)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum_distinct(x_null)", columns, simulator, vec![]);
    write_aggregate_expr_case(
        file,
        "sum_distinct(interval_col)",
        columns,
        simulator,
        vec![],
    );
    write_aggregate_expr_case(file, "sum_if(b, cond)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum_if(b, cond_nullable)", columns, simulator, vec![]);
    write_aggregate_expr_case(
        file,
        "sum_if(x_null, cond_nullable)",
        columns,
        simulator,
        vec![],
    );
    write_aggregate_expr_case(file, "sum0(NULL)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum0(b)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum0_state(x_null)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum_zero_state(x_null)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum0(all_null)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum_zero(NULL)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum_zero(b)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "sum0_distinct(b)", columns, simulator, vec![]);
    write_aggregate_expr_case(
        file,
        "sum_zero_distinct(all_null)",
        columns,
        simulator,
        vec![],
    );
}

#[test]
fn test_sum() {
    let mut mint = Mint::new("tests/it/aggregates/testdata");
    let file = &mut mint.new_goldenfile("sum.txt").unwrap();
    run_sum_cases(file, eval_aggregate);
}

#[test]
fn test_sum_group_by() {
    let mut mint = Mint::new("tests/it/aggregates/testdata");
    let file = &mut mint.new_goldenfile("sum_group_by.txt").unwrap();
    run_sum_cases(file, simulate_two_groups_group_by);
}

// Decimal64 aggregates retain Decimal64 states/results, so overflow must be
// reported even when the average or a later cancellation would fit.
#[test]
fn test_decimal64_aggregate_overflow() -> Result<()> {
    let max = 999_999_999_999_999_999_i64;
    for name in ["sum", "sum_distinct", "avg", "avg_distinct"] {
        for scale in [0, 17] {
            for sign in [1, -1] {
                let size = DecimalSize::new_unchecked(18, scale);
                // The second value is distinct; both SUM variants must overflow.
                let values = vec![sign * max, sign * (max - 1)];
                let entries = [Decimal64Type::from_data_with_size(values, Some(size)).into()];
                for serialized in [false, true] {
                    let error = eval_v2_aggr(name, &entries, 2, serialized).unwrap_err();
                    assert_eq!(error.code(), 1049, "{name}: {error}");
                    assert!(error.message().contains("Decimal overflow"));
                }
            }
        }
    }

    // Match the issue's ten-row native-i64 wraparound, including constants.
    let size = DecimalSize::new_unchecked(18, 17);
    for entry in [
        Decimal64Type::from_data_with_size(vec![max; 10], Some(size)).into(),
        BlockEntry::new_const_column(
            DataType::Decimal(size),
            Scalar::Decimal(DecimalScalar::Decimal64(max, size)),
            10,
        ),
    ] {
        for name in ["sum", "avg"] {
            let error = eval_v2_aggr(name, std::slice::from_ref(&entry), 10, false).unwrap_err();
            assert_eq!(error.code(), 1049);
        }
    }
    Ok(())
}

#[test]
fn test_decimal64_aggregate_boundaries_and_nulls() -> Result<()> {
    let max = 999_999_999_999_999_999_i64;
    let size = DecimalSize::new_unchecked(18, 17);
    for name in ["sum", "sum_distinct", "avg", "avg_distinct"] {
        for sign in [1, -1] {
            // The masked-out value would overflow if it were accumulated.
            let entries =
                [
                    Decimal64Type::from_data_with_size(vec![sign * max, sign * max], Some(size))
                        .wrap_nullable(Some(Bitmap::from([true, false])))
                        .into(),
                ];
            for serialized in [false, true] {
                let (column, ty) = eval_v2_aggr(name, &entries, 2, serialized)?;
                assert_eq!(ty, DataType::Decimal(size).wrap_nullable());
                assert_eq!(
                    column.index(0).unwrap(),
                    ScalarRef::Decimal(DecimalScalar::Decimal64(sign * max, size))
                );
            }
        }
        for values in [vec![], vec![None, None]] {
            let rows = values.len();
            let entries = [Decimal64Type::from_opt_data_with_size(values, Some(size)).into()];
            let (column, _) = eval_v2_aggr(name, &entries, rows, false)?;
            assert_eq!(column.index(0).unwrap(), ScalarRef::Null);
        }
    }
    Ok(())
}

#[test]
fn test_decimal64_aggregate_row_and_merge_overflow() -> Result<()> {
    let size = DecimalSize::new_unchecked(18, 17);
    let value = 500_000_000_000_000_000_i64;
    let entries = [Decimal64Type::from_data_with_size(vec![value, value], Some(size)).into()];
    let args_type = [DataType::Decimal(size)];
    for name in ["sum", "avg"] {
        let function = AGGR_REGISTRY.resolve(RawAggregateCall {
            name,
            params: &[],
            args_type: &args_type,
            distinct: false,
            order_by: &[],
        })?;
        let left = AggregateStateOwner::new(vec![function.clone()])?;
        let right = AggregateStateOwner::new(vec![function.clone()])?;
        function.accumulate_row(left.state(0), (&entries).into(), 0)?;
        function.accumulate_row(right.state(0), (&entries).into(), 1)?;

        // Both partial states fit; merging them must check the combined sum.
        let error = function
            .merge_states(left.state(0), right.state(0))
            .unwrap_err();
        assert_eq!(error.code(), 1049, "{name}: {error}");

        let target = AggregateStateOwner::new(vec![function.clone()])?;
        function.accumulate_row(target.state(0), (&entries).into(), 0)?;
        let error = function
            .accumulate_row(target.state(0), (&entries).into(), 1)
            .unwrap_err();
        assert_eq!(error.code(), 1049, "{name}: {error}");

        let target = AggregateStateOwner::new(vec![function.clone()])?;
        let places = [target.state(0).addr; 2];
        let error = function
            .accumulate_keys(
                AggregateStateSet::new(&places, target.state(0).loc),
                (&entries).into(),
            )
            .unwrap_err();
        assert_eq!(error.code(), 1049, "{name}: {error}");

        let mut builders = function
            .state()
            .serde_items()
            .iter()
            .map(|item| {
                let StateSerdeItem::DataType(ty) = item else {
                    panic!("decimal aggregates use typed state fields");
                };
                ColumnBuilder::with_capacity(ty, 1)
            })
            .collect::<Vec<_>>();
        function.serialize(right.state_set(0), &mut builders)?;
        let state: BlockEntry =
            Column::Tuple(builders.into_iter().map(ColumnBuilder::build).collect()).into();
        let target = AggregateStateOwner::new(vec![function.clone()])?;
        function.accumulate_row(target.state(0), (&entries).into(), 0)?;
        let error = function
            .merge_serialized(target.state_set(0), &state)
            .unwrap_err();
        assert_eq!(error.code(), 1049, "{name}: {error}");
    }
    Ok(())
}

#[test]
fn test_v2_sum_dictionary_preserves_row_order() -> Result<()> {
    use databend_common_expression::types::DictColumn;
    use databend_common_expression::types::EncodedColumn;
    use databend_common_expression::types::NarrowBuffer;

    // Summing dictionary values by frequency would produce 5 instead of 4.
    let values = Float64Type::from_data(vec![1e16, 1.0, -1e16, 3.0]);
    let keys = NarrowBuffer::pack([0, 1, 2, 3, 1].into_iter(), 3);
    let entry: BlockEntry =
        Column::Encoded(Box::new(EncodedColumn::Dict(DictColumn::new(keys, values)))).into();
    let result = eval_v2_aggr("sum", &[entry], 5, false)?;
    assert_eq!(
        result.0.index(0).unwrap(),
        ScalarRef::Number(NumberScalar::Float64(4.0.into()))
    );
    Ok(())
}

#[test]
fn test_v2_sum_zero_uint64_matches_expected_sum() -> Result<()> {
    let entries = [UInt64Type::from_data(vec![1, 2, 3, 4]).into()];
    let direct_v2 = eval_v2_aggr("sum0", &entries, 4, false)?;
    let serialized_v2 = eval_v2_aggr("sum0", &entries, 4, true)?;

    assert_eq!(
        unsafe { direct_v2.0.index_unchecked(0) },
        ScalarRef::Number(NumberScalar::UInt64(10))
    );
    assert_eq!(serialized_v2, direct_v2);
    Ok(())
}

#[test]
fn test_v2_sum_if_null_condition_roundtrips() -> Result<()> {
    let entries = [
        UInt64Type::from_data(vec![10, 20, 30]).into(),
        BlockEntry::new_const_column(DataType::Null, Scalar::Null, 3),
    ];
    assert_v2_direct_matches_serialized("sum_if", &entries, 3)
}

#[test]
fn test_v2_sum_if_always_false_returns_null() -> Result<()> {
    let entries = [
        UInt64Type::from_data(vec![10, 20, 30]).into(),
        BooleanType::from_data(vec![false, false, false]).into(),
    ];
    let expected = (
        UInt64Type::from_opt_data(vec![None]),
        DataType::Nullable(Box::new(UInt64Type::data_type())),
    );

    let direct_v2 = eval_v2_aggr("sum_if", &entries, 3, false)?;
    let serialized_v2 = eval_v2_aggr("sum_if", &entries, 3, true)?;
    assert_eq!(direct_v2, expected);
    assert_eq!(serialized_v2, expected);
    Ok(())
}

#[test]
fn test_v2_sum_if_suffix_names_are_case_insensitive() -> Result<()> {
    let values = UInt64Type::from_data(vec![10, 20, 10, 40, 20])
        .wrap_nullable(Some(Bitmap::from([true, false, true, true, true])));
    let conditions = BooleanType::from_data(vec![true, false, true, true, false]);
    let entries = [values.into(), conditions.into()];

    assert_v2_direct_matches_serialized("SUM_IF", &entries, 5)
}

#[test]
fn test_v2_sum_suffix_names_are_case_insensitive() -> Result<()> {
    let values = UInt64Type::from_data(vec![10, 20, 10, 40, 20])
        .wrap_nullable(Some(Bitmap::from([true, false, true, true, true])));
    let entries = [values.into()];

    assert_v2_direct_matches_serialized("Sum_State", &entries, 5)
}

#[test]
fn test_v2_sum_decorator_read_only_finalization_preserves_result() -> Result<()> {
    let values = UInt64Type::from_data(vec![10, 20, 10, 40, 20])
        .wrap_nullable(Some(Bitmap::from([true, false, true, true, true])));
    let values: BlockEntry = values.into();
    let if_values: BlockEntry = UInt64Type::from_data(vec![10, 20, 10, 40, 20]).into();
    let conditions: BlockEntry =
        BooleanType::from_data(vec![true, false, true, true, false]).into();
    let if_entries = [if_values, conditions];

    assert_v2_read_only_matches_final_result("sum_if", vec![], &if_entries, 5)?;
    assert_v2_read_only_matches_final_result(
        "sum_distinct",
        vec![],
        std::slice::from_ref(&values),
        5,
    )?;
    assert_v2_read_only_matches_final_result(
        "sum_state",
        vec![],
        std::slice::from_ref(&values),
        5,
    )?;
    assert_v2_serialized_read_only_matches_final_result("sum_if", vec![], &if_entries)?;
    assert_v2_serialized_read_only_matches_final_result(
        "sum_distinct",
        vec![],
        std::slice::from_ref(&values),
    )
}

fn eval_v2_state_merge(
    name: &str,
    params: &[Scalar],
    state: &(Column, DataType),
) -> Result<(Column, DataType)> {
    eval_v2_state_merge_entry(name, params, &state.1, BlockEntry::from(state.0.clone()))
}

fn eval_v2_state_merge_entry(
    name: &str,
    params: &[Scalar],
    state_type: &DataType,
    state: BlockEntry,
) -> Result<(Column, DataType)> {
    let args_type = [state_type.clone()];
    let function = AGGR_REGISTRY.resolve(RawAggregateCall {
        name,
        params,
        args_type: &args_type,
        distinct: false,
        order_by: &[],
    })?;
    let return_type = function.signature().return_type.clone();
    let owner = AggregateStateOwner::new(vec![function.clone()])?;
    let entries = [state];
    function.accumulate(owner.state(0), (&entries).into())?;

    let mut builder = ColumnBuilder::with_capacity(&return_type, 1);
    function.merge_result(owner.state(0), &mut builder)?;
    Ok((builder.build(), return_type))
}

#[test]
fn test_v2_sum_merge_and_merge_state() -> Result<()> {
    let entries = [UInt64Type::from_data(vec![1, 2, 3, 4]).into()];
    let state = eval_v2_aggr("sum_state", &entries, 4, false)?;
    assert!(matches!(state.1, DataType::AggregateState(_)));

    let merged = eval_v2_state_merge("sum_merge", &[], &state)?;
    assert_eq!(
        unsafe { merged.0.index_unchecked(0) },
        ScalarRef::Number(NumberScalar::UInt64(10))
    );

    let merged_state = eval_v2_state_merge("sum_merge_state", &[], &state)?;
    assert_eq!(merged_state.1, state.1);
    let merged_again = eval_v2_state_merge("sum_merge", &[], &merged_state)?;
    assert_eq!(merged_again, merged);

    let DataType::AggregateState(state_metadata) = &state.1 else {
        unreachable!()
    };
    assert_eq!(state_metadata.state_version, 0);
    Ok(())
}

#[test]
fn test_nullable_sum_request_state_settings() -> Result<()> {
    let nullable_int64 = [DataType::Nullable(Box::new(Int64Type::data_type()))];
    fn call<'a>(name: &'a str, args_type: &'a [DataType]) -> RawAggregateCall<'a> {
        RawAggregateCall {
            name,
            params: &[],
            args_type,
            distinct: false,
            order_by: &[],
        }
    }
    let request = AGGR_REGISTRY.resolve(call("sum", &nullable_int64))?;
    let compatible = AGGR_REGISTRY.resolve_with_state_settings(
        call("sum", &nullable_int64),
        AggregateStateSettings::v0_compatibility(),
    )?;
    assert_eq!(
        compatible.state().data_type(),
        DataType::Tuple(vec![
            Int64Type::data_type(),
            DataType::Boolean,
            DataType::Boolean,
        ])
    );
    assert_eq!(
        request.state().data_type(),
        DataType::Tuple(vec![Int64Type::data_type(), DataType::Boolean])
    );
    assert_eq!(compatible.state().state_version(), 0);
    assert_eq!(
        request.state().state_version(),
        EXECUTION_ONLY_STATE_VERSION
    );

    // Persisted state routes do not inherit the ordinary SUM optimization.
    let persisted = AGGR_REGISTRY.resolve(call("sum_state", &nullable_int64))?;
    let DataType::AggregateState(ty) = &persisted.signature().return_type else {
        panic!("sum_state must return AggregateState");
    };
    assert_eq!(ty.state_version, 0);
    assert_eq!(
        ty.state_type.as_ref(),
        &DataType::Tuple(vec![
            Int64Type::data_type(),
            DataType::Boolean,
            DataType::Boolean,
        ])
    );

    // The SUM descriptor selects v1 for other argument types as well.
    let nullable_uint64 = [DataType::Nullable(Box::new(UInt64Type::data_type()))];
    let other_state = AGGR_REGISTRY.resolve_with_state_policy(
        call("sum_state", &nullable_uint64),
        AggregateStateWritePolicy::Latest,
    )?;
    let DataType::AggregateState(ty) = &other_state.signature().return_type else {
        panic!("sum_state must return AggregateState");
    };
    assert_eq!(ty.state_version, 1);
    assert_eq!(
        ty.state_type.as_ref(),
        &DataType::Tuple(vec![UInt64Type::data_type(), DataType::Boolean])
    );
    let non_nullable_int32 = [Int32Type::data_type()];
    let non_nullable_state = AGGR_REGISTRY.resolve_with_state_policy(
        call("sum_state", &non_nullable_int32),
        AggregateStateWritePolicy::Latest,
    )?;
    let DataType::AggregateState(ty) = &non_nullable_state.signature().return_type else {
        panic!("sum_state must return AggregateState");
    };
    assert_eq!(ty.state_version, 1);
    let v0_state = AGGR_REGISTRY.resolve_with_state_policy(
        call("sum_state", &non_nullable_int32),
        AggregateStateWritePolicy::Compatible,
    )?;
    let DataType::AggregateState(v0_ty) = &v0_state.signature().return_type else {
        panic!("sum_state must return AggregateState");
    };
    assert_eq!(ty.state_type, v0_ty.state_type);

    // Other ordinary aggregate calls also use the compact execution layout.
    for name in ["sum", "avg", "min", "stddev_pop"] {
        let execution = AGGR_REGISTRY.resolve(call(name, &nullable_uint64))?;
        let compatible = AGGR_REGISTRY.resolve_with_state_settings(
            call(name, &nullable_uint64),
            AggregateStateSettings::v0_compatibility(),
        )?;
        assert_eq!(
            execution.state().state_version(),
            EXECUTION_ONLY_STATE_VERSION,
            "{name}"
        );
        assert_eq!(compatible.state().state_version(), 0, "{name}");
    }
    Ok(())
}

#[test]
fn test_sum_default_state_read_and_write_policy() -> Result<()> {
    let nullable = [DataType::Nullable(Box::new(Int64Type::data_type()))];
    let call = |name: &str, args_type: &[DataType]| -> Result<_> {
        AGGR_REGISTRY.resolve(RawAggregateCall {
            name,
            params: &[],
            args_type,
            distinct: false,
            order_by: &[],
        })
    };
    let old = call("sum_state", &nullable)?;
    let old_type = old.signature().return_type.clone();
    let DataType::AggregateState(old_metadata) = &old_type else {
        panic!("sum_state must return an AggregateState");
    };
    assert_eq!(old_metadata.state_version, 0);
    let merged = call("sum_merge", std::slice::from_ref(&old_type))?;
    assert_eq!(merged.state().state_version(), EXECUTION_ONLY_STATE_VERSION);
    assert_eq!(
        merged.state().data_type(),
        DataType::Tuple(vec![Int64Type::data_type(), DataType::Boolean])
    );
    let rewritten = call("sum_merge_state", std::slice::from_ref(&old_type))?;
    assert_eq!(rewritten.signature().return_type, old_type);

    let new = AGGR_REGISTRY.resolve_with_state_policy(
        RawAggregateCall {
            name: "sum_state",
            params: &[],
            args_type: &nullable,
            distinct: false,
            order_by: &[],
        },
        AggregateStateWritePolicy::Latest,
    )?;
    let new_type = new.signature().return_type.clone();
    assert_eq!(
        call("sum_merge", std::slice::from_ref(&new_type))?
            .state()
            .state_version(),
        EXECUTION_ONLY_STATE_VERSION
    );
    assert!(call("sum_merge_state", std::slice::from_ref(&new_type)).is_err());

    // Physical equality is not a substitute for validating the format version.
    let non_nullable = [Int32Type::data_type()];
    let v0 = call("sum_state", &non_nullable)?
        .signature()
        .return_type
        .clone();
    let v1 = AGGR_REGISTRY
        .resolve_with_state_policy(
            RawAggregateCall {
                name: "sum_state",
                params: &[],
                args_type: &non_nullable,
                distinct: false,
                order_by: &[],
            },
            AggregateStateWritePolicy::Latest,
        )?
        .signature()
        .return_type
        .clone();
    let (DataType::AggregateState(v0_meta), DataType::AggregateState(v1_meta)) = (&v0, &v1) else {
        unreachable!();
    };
    assert_eq!(v0_meta.state_type, v1_meta.state_type);
    assert_eq!(
        call("sum_merge_state", std::slice::from_ref(&v0))?
            .signature()
            .return_type,
        v0
    );
    assert!(call("sum_merge_state", std::slice::from_ref(&v1)).is_err());
    assert!(call("sum_merge", &[v0_meta.state_type.as_ref().clone()]).is_ok());

    // A NULL-only SUM has a fixed state layout: Latest does not create a new format.
    let null_args = [DataType::Null];
    assert_eq!(
        call("sum", &null_args)?.state().state_version(),
        EXECUTION_ONLY_STATE_VERSION
    );
    let null_v0 = call("sum_state", &null_args)?
        .signature()
        .return_type
        .clone();
    let null_latest = AGGR_REGISTRY
        .resolve_with_state_policy(
            RawAggregateCall {
                name: "sum_state",
                params: &[],
                args_type: &null_args,
                distinct: false,
                order_by: &[],
            },
            AggregateStateWritePolicy::Latest,
        )?
        .signature()
        .return_type
        .clone();
    assert_eq!(null_latest, null_v0);
    let DataType::AggregateState(null_meta) = &null_latest else {
        unreachable!();
    };
    assert_eq!(null_meta.state_version, 0);
    let null_merge_state = AGGR_REGISTRY.resolve_with_state_policy(
        RawAggregateCall {
            name: "sum_merge_state",
            params: &[],
            args_type: std::slice::from_ref(&null_latest),
            distinct: false,
            order_by: &[],
        },
        AggregateStateWritePolicy::Latest,
    )?;
    assert_eq!(null_merge_state.signature().return_type, null_v0);

    // An older NULL state tagged v1 has the same payload and can be rewritten as v0.
    let mut null_v1_meta = (**null_meta).clone();
    null_v1_meta.state_version = 1;
    assert_eq!(
        call("sum_merge_state", &[DataType::AggregateState(Box::new(
            null_v1_meta
        ))])?
        .signature()
        .return_type,
        null_v0
    );

    let mut unsupported = (**v1_meta).clone();
    unsupported.state_version = 2;
    assert!(
        call("sum_merge", &[DataType::AggregateState(Box::new(
            unsupported.clone()
        ))])
        .is_err()
    );
    // The internal-only marker is not a persisted format that can be read.
    unsupported.state_version = EXECUTION_ONLY_STATE_VERSION;
    assert!(
        call("sum_merge", &[DataType::AggregateState(Box::new(
            unsupported
        ))])
        .is_err()
    );
    Ok(())
}

/// v0/v1 here name two layouts selected by the registry, not historical samples.
#[test]
fn test_nullable_sum_v0_to_v1_state() -> Result<()> {
    let int64 = Int64Type::data_type();
    let args = [DataType::Nullable(Box::new(int64.clone()))];
    let make_state = |version: u64, values: Vec<Option<i64>>| -> Result<(Scalar, DataType)> {
        let function = AGGR_REGISTRY.resolve_with_state_policy(
            RawAggregateCall {
                name: "sum_state",
                params: &[],
                args_type: &args,
                distinct: false,
                order_by: &[],
            },
            if version == 0 {
                AggregateStateWritePolicy::Compatible
            } else {
                AggregateStateWritePolicy::Latest
            },
        )?;
        let owner = AggregateStateOwner::new(vec![function.clone()])?;
        let input = [Int64Type::from_opt_data(values).into()];
        function.accumulate(owner.state(0), (&input).into())?;
        let ty = function.signature().return_type.clone();
        let mut builder = ColumnBuilder::with_capacity(&ty, 1);
        function.merge_result(owner.state(0), &mut builder)?;
        Ok((builder.build().index(0).unwrap().to_owned(), ty))
    };

    let merge = |name: &str,
                 state_type: &DataType,
                 values: &[Scalar],
                 version: u64|
     -> Result<(Column, DataType)> {
        let types = [state_type.clone()];
        let function = AGGR_REGISTRY.resolve_with_state_policy(
            RawAggregateCall {
                name,
                params: &[],
                args_type: &types,
                distinct: false,
                order_by: &[],
            },
            if version == 0 {
                AggregateStateWritePolicy::Compatible
            } else {
                AggregateStateWritePolicy::Latest
            },
        )?;
        let owner = AggregateStateOwner::new(vec![function.clone()])?;
        for value in values {
            let entry = [BlockEntry::new_const_column(
                state_type.clone(),
                value.clone(),
                1,
            )];
            function.accumulate(owner.state(0), (&entry).into())?;
        }
        let return_type = function.signature().return_type.clone();
        let mut builder = ColumnBuilder::with_capacity(&return_type, 1);
        function.merge_result(owner.state(0), &mut builder)?;
        Ok((builder.build(), return_type))
    };

    let cases = [
        (vec![], Scalar::Null),
        (vec![None, None], Scalar::Null),
        (
            vec![Some(2), None, Some(2), Some(5), Some(9)],
            Scalar::Number(NumberScalar::Int64(18)),
        ),
    ];
    let mut migrated_mixed = None;
    for (values, expected) in cases {
        let (old, old_type) = make_state(0, values.clone())?;
        let DataType::AggregateState(old_metadata) = &old_type else {
            panic!("v0 sum_state must return an AggregateState");
        };
        assert_eq!(old_metadata.state_version, 0);
        assert_eq!(
            old_metadata.state_type.as_ref(),
            &DataType::Tuple(vec![int64.clone(), DataType::Boolean, DataType::Boolean])
        );

        let (converted, new_type) = merge("sum_merge_state", &old_type, &[old], 1)?;
        let DataType::AggregateState(new_metadata) = &new_type else {
            panic!("migration must return an AggregateState");
        };
        assert_eq!(new_metadata.state_version, 1);
        assert_eq!(
            new_metadata.state_type.as_ref(),
            &DataType::Tuple(vec![int64.clone(), DataType::Boolean])
        );
        let converted = converted.index(0).unwrap().to_owned();
        let (fresh, fresh_type) = make_state(1, values)?;
        assert_eq!(new_type, fresh_type);
        assert_eq!(converted, fresh);
        let (result, _) = merge("sum_merge", &new_type, std::slice::from_ref(&converted), 1)?;
        assert_eq!(result.index(0).unwrap().to_owned(), expected);
        if expected == Scalar::Number(NumberScalar::Int64(18)) {
            migrated_mixed = Some((converted, new_type));
        }
    }

    // Once converted, a v0 state can share a target with a new v1 state.
    let (converted, v1_type) = migrated_mixed.unwrap();
    let (fresh, fresh_type) = make_state(1, vec![Some(7), None])?;
    assert_eq!(v1_type, fresh_type);
    let (result, _) = merge("sum_merge", &v1_type, &[converted, fresh], 1)?;
    assert_eq!(
        result.index(0).unwrap().to_owned(),
        Scalar::Number(NumberScalar::Int64(25))
    );
    Ok(())
}

#[test]
fn test_v2_sum_merge_nullable_state() -> Result<()> {
    let entries = [UInt64Type::from_opt_data(vec![Some(1), None, Some(3)]).into()];
    let state = eval_v2_aggr("sum_state", &entries, 3, false)?;
    let DataType::AggregateState(metadata) = &state.1 else {
        panic!("sum_state should return an AggregateState type");
    };
    assert_eq!(metadata.physical_type(), &state.0.data_type());

    let merged = eval_v2_state_merge("sum_merge", &[], &state)?;
    assert_eq!(
        unsafe { merged.0.index_unchecked(0) },
        ScalarRef::Number(NumberScalar::UInt64(4))
    );
    Ok(())
}

#[test]
fn test_v2_sum_merge_null_state_and_const_state() -> Result<()> {
    let null_entries = [BlockEntry::new_const_column(
        DataType::Null,
        Scalar::Null,
        4,
    )];
    let null_state = eval_v2_aggr("sum_state", &null_entries, 4, false)?;
    let merged_null_state = eval_v2_state_merge("sum_merge_state", &[], &null_state)?;
    assert_eq!(merged_null_state.1, null_state.1);
    let merged_null = eval_v2_state_merge("sum_merge", &[], &null_state)?;
    assert_eq!(unsafe { merged_null.0.index_unchecked(0) }, ScalarRef::Null);

    let DataType::AggregateState(state_metadata) = &null_state.1 else {
        unreachable!()
    };
    assert_eq!(state_metadata.physical_type(), &null_state.0.data_type());

    let sum0_state = eval_v2_aggr("sum0_state", &null_entries, 4, false)?;
    let merged_sum0 = eval_v2_state_merge("sum0_merge", &[], &sum0_state)?;
    assert_eq!(
        unsafe { merged_sum0.0.index_unchecked(0) },
        ScalarRef::Number(NumberScalar::UInt64(0))
    );

    let entries = [UInt64Type::from_data(vec![1, 2, 3, 4]).into()];
    let state = eval_v2_aggr("sum_state", &entries, 4, false)?;
    let state_scalar = unsafe { state.0.index_unchecked(0) }.to_owned();
    let const_state = BlockEntry::new_const_column(state.1.clone(), state_scalar, 2);
    let merged = eval_v2_state_merge_entry("sum_merge", &[], &state.1, const_state)?;
    assert_eq!(
        unsafe { merged.0.index_unchecked(0) },
        ScalarRef::Number(NumberScalar::UInt64(20))
    );
    Ok(())
}

#[test]
fn test_v2_sum_merge_keys_skips_nullable_states() -> Result<()> {
    let left = eval_v2_aggr(
        "sum_state",
        &[UInt64Type::from_data(vec![1, 2]).into()],
        2,
        false,
    )?;
    let right = eval_v2_aggr(
        "sum_state",
        &[UInt64Type::from_data(vec![3, 4]).into()],
        2,
        false,
    )?;
    assert_eq!(left.1, right.1);

    let mut state_builder = ColumnBuilder::with_capacity(&left.1, 2);
    state_builder.push(unsafe { left.0.index_unchecked(0) });
    state_builder.push(unsafe { right.0.index_unchecked(0) });
    let states = state_builder
        .build()
        .wrap_nullable(Some(Bitmap::from([true, false])));

    let nullable_state_type = DataType::Nullable(Box::new(left.1));
    let function = AGGR_REGISTRY.resolve(RawAggregateCall {
        name: "sum_merge",
        params: &[],
        args_type: &[nullable_state_type],
        distinct: false,
        order_by: &[],
    })?;
    let first = AggregateStateOwner::new(vec![function.clone()])?;
    let second = AggregateStateOwner::new(vec![function.clone()])?;
    let places = [first.state(0).addr, second.state(0).addr];
    let entries = [BlockEntry::from(states)];
    function.accumulate_keys(
        AggregateStateSet::new(&places, first.state(0).loc),
        (&entries).into(),
    )?;

    for (owner, expected) in [(&first, Some(3)), (&second, None)] {
        let mut builder = ColumnBuilder::with_capacity(&function.signature().return_type, 1);
        function.merge_result(owner.state(0), &mut builder)?;
        let result = builder.build();
        let expected = expected.map_or(ScalarRef::Null, |value| {
            ScalarRef::Number(NumberScalar::UInt64(value))
        });
        assert_eq!(unsafe { result.index_unchecked(0) }, expected);
    }
    Ok(())
}

#[test]
fn test_v2_merge_rejects_mismatched_state_function() -> Result<()> {
    let entries = [UInt64Type::from_data(vec![1, 2, 3, 4]).into()];
    let (_, state_type) = eval_v2_aggr("sum_state", &entries, 4, false)?;
    let error = match AGGR_REGISTRY.resolve(RawAggregateCall {
        name: "avg_merge",
        params: &[],
        args_type: &[state_type],
        distinct: false,
        order_by: &[],
    }) {
        Ok(_) => panic!("avg_merge should reject sum state metadata"),
        Err(error) => error,
    };
    assert_eq!(error.code(), 1010);
    assert!(error.message().contains("cannot be merged"));
    Ok(())
}

/// Legacy states carry no metadata. Migrated aggregates recover a short list of
/// concrete signatures from their own state layout, while the merge layer still
/// verifies that rebuilding the signature reproduces that layout.
#[test]
fn test_v2_merge_resolves_legacy_physical_state() -> Result<()> {
    for (case, state_name, merge_name, entry) in [
        (
            "unsigned sum",
            "sum_state",
            "sum_merge",
            UInt64Type::from_data(vec![1, 2, 3, 4]).into(),
        ),
        (
            "signed sum",
            "sum_state",
            "sum_merge",
            Int64Type::from_data(vec![-4, 3, -2, 1]).into(),
        ),
        (
            "float sum",
            "sum_state",
            "sum_merge",
            Float64Type::from_data(vec![1.25, -2.5, 3.75, 4.5]).into(),
        ),
        (
            "interval sum",
            "sum_state",
            "sum_merge",
            IntervalType::from_data(vec![
                months_days_micros::new(1, 2, 3),
                months_days_micros::new(0, 3, 4),
                months_days_micros::new(2, 0, 5),
                months_days_micros::new(0, 1, 6),
            ])
            .into(),
        ),
        (
            "sum merge state",
            "sum_state",
            "sum_merge_state",
            UInt64Type::from_data(vec![1, 2, 3, 4]).into(),
        ),
        (
            "count",
            "count_state",
            "count_merge",
            UInt64Type::from_data(vec![1, 2, 3, 4]).into(),
        ),
        (
            "max string",
            "max_state",
            "max_merge",
            StringType::from_data(vec!["delta", "bravo", "charlie", "alpha"]).into(),
        ),
        (
            "min string",
            "min_state",
            "min_merge",
            StringType::from_data(vec!["delta", "bravo", "charlie", "alpha"]).into(),
        ),
    ] {
        let entries = [entry];
        let (state_column, state_type) = eval_v2_aggr(state_name, &entries, 4, false)?;
        let DataType::AggregateState(metadata) = &state_type else {
            panic!("{state_name} should return an AggregateState type");
        };

        // Strip the metadata to emulate a pre-v182 column, then merge it.
        let physical_type = metadata.physical_type().clone();
        let legacy_merge = AGGR_REGISTRY.resolve(RawAggregateCall {
            name: merge_name,
            params: &[],
            args_type: std::slice::from_ref(&physical_type),
            distinct: false,
            order_by: &[],
        })?;
        assert_eq!(
            legacy_merge.state().state_version(),
            if merge_name.ends_with("_merge_state") {
                0
            } else {
                EXECUTION_ONLY_STATE_VERSION
            },
            "{case}"
        );
        let merged = eval_v2_state_merge_entry(
            merge_name,
            &[],
            &physical_type,
            BlockEntry::from(state_column.clone()),
        )?;
        // And confirm the metadata-carrying column resolves to the same result.
        let merged_with_metadata = eval_v2_state_merge_entry(
            merge_name,
            &[],
            &state_type,
            BlockEntry::from(state_column),
        )?;
        assert_eq!(
            unsafe { merged.0.index_unchecked(0) },
            unsafe { merged_with_metadata.0.index_unchecked(0) },
            "{case}: {merge_name} disagreed between legacy and metadata-carrying state"
        );
    }
    Ok(())
}

/// NULL implementations must enter the MERGE combinator just like typed kernels.
#[test]
fn test_merge_null_implementations() -> Result<()> {
    let entries = [BlockEntry::new_const_column(
        DataType::Null,
        Scalar::Null,
        4,
    )];
    for name in ["sum", "count", "array_agg", "json_array_agg"] {
        let (expected, expected_type) = eval_v2_aggr(name, &entries, 4, false)?;
        let (column, state_type) = eval_v2_aggr(&format!("{name}_state"), &entries, 4, false)?;
        let merged = eval_v2_state_merge_entry(
            &format!("{name}_merge"),
            &[],
            &state_type,
            column.clone().into(),
        )?;
        assert_eq!(merged.0, expected, "{name}");
        assert_eq!(merged.1, expected_type, "{name}");
        let merged_state = eval_v2_state_merge_entry(
            &format!("{name}_merge_state"),
            &[],
            &state_type,
            column.clone().into(),
        )?;
        assert_eq!(merged_state.0, column, "{name}");
        assert_eq!(merged_state.1, state_type, "{name}");

        let DataType::AggregateState(mut mismatched) = state_type else {
            unreachable!();
        };
        mismatched.state_type = Box::new(DataType::Tuple(vec![DataType::String]));
        let invalid_type = DataType::AggregateState(mismatched);
        for suffix in ["merge", "merge_state"] {
            let error = match AGGR_REGISTRY.resolve(RawAggregateCall {
                name: &format!("{name}_{suffix}"),
                params: &[],
                args_type: std::slice::from_ref(&invalid_type),
                distinct: false,
                order_by: &[],
            }) {
                Ok(_) => panic!("{name}_{suffix} accepted a mismatched state layout"),
                Err(error) => error,
            };
            assert!(error.message().contains("state layout"));
        }
    }
    Ok(())
}

/// Once an aggregate supplies a precise resolver, an empty candidate set is a
/// definitive refusal. In particular, a decimal sum state retains its scale
/// and storage width but not the original precision, so merge must not fall
/// back to guessing the accumulator type as the original argument.
#[test]
fn test_v2_sum_merge_does_not_fallback_after_precise_resolver() -> Result<()> {
    let entries = [Decimal64Type::from_opt_data_with_size(
        vec![Some(110), Some(220), None, Some(330)],
        Some(DecimalSize::new_unchecked(15, 2)),
    )
    .into()];
    let (_, state_type) = eval_v2_aggr("sum_state", &entries, 4, false)?;
    let DataType::AggregateState(metadata) = state_type else {
        panic!("sum_state should return an AggregateState type");
    };
    let physical_type = metadata.physical_type().clone();

    let error = match AGGR_REGISTRY.resolve(RawAggregateCall {
        name: "sum_merge",
        params: &[],
        args_type: std::slice::from_ref(&physical_type),
        distinct: false,
        order_by: &[],
    }) {
        Ok(_) => panic!("sum_merge should reject an ambiguous legacy decimal state"),
        Err(error) => error,
    };
    assert_eq!(error.code(), 1010);
    assert!(error.message().contains("Cannot infer"));
    Ok(())
}

/// States whose physical layout maps to no concrete signature must still be
/// refused rather than silently resolving to some unrelated signature.
#[test]
fn test_v2_merge_rejects_unrecoverable_legacy_state() -> Result<()> {
    for state_type in [
        // A layout no aggregate serializes to.
        DataType::Tuple(vec![DataType::String, DataType::String, DataType::String]),
        // Bare, non-tuple layouts are never produced by serialization.
        UInt64Type::data_type(),
    ] {
        let error = match AGGR_REGISTRY.resolve(RawAggregateCall {
            name: "sum_merge",
            params: &[],
            args_type: std::slice::from_ref(&state_type),
            distinct: false,
            order_by: &[],
        }) {
            Ok(_) => panic!("sum_merge should reject state type {state_type}"),
            Err(error) => error,
        };
        assert_eq!(error.code(), 1010);
        assert!(error.message().contains("Cannot infer"));
    }
    Ok(())
}

/// Intervals keep months, days and microseconds as separate components, so both
/// accumulating rows and merging peer states add them component-wise rather than
/// folding through `total_micros` (which would normalise a month to 30 days).
/// A negative total must survive a merge without gaining `-1 month -1 day`.
#[test]
fn test_v2_sum_interval_accumulates_component_wise() -> Result<()> {
    const HOUR: i64 = 3_600_000_000;
    for (values, expected) in [
        (
            vec![
                months_days_micros::new(1, 2, 3),
                months_days_micros::new(0, 3, 4),
                months_days_micros::new(2, 0, 5),
                months_days_micros::new(0, 1, 6),
            ],
            (3, 6, 18),
        ),
        (vec![months_days_micros::new(0, 0, -HOUR)], (0, 0, -HOUR)),
        (
            vec![
                months_days_micros::new(0, 0, -HOUR),
                months_days_micros::new(-1, 2, HOUR / 2),
                months_days_micros::new(0, -3, -HOUR),
            ],
            (-1, -1, -3 * HOUR / 2),
        ),
    ] {
        let num_rows = values.len();
        let entries = [IntervalType::from_data(values).into()];
        // Without and with a round trip through serialization, which merges peer
        // states.
        for with_merge in [false, true] {
            let (column, _) = eval_v2_aggr("sum", &entries, num_rows, with_merge)?;
            let ScalarRef::Interval(total) = (unsafe { column.index_unchecked(0) }) else {
                panic!("sum(interval) should return an interval");
            };
            assert_eq!(
                (total.months(), total.days(), total.microseconds()),
                expected,
                "with_merge = {with_merge}"
            );
        }
    }
    Ok(())
}

/// A component that leaves its range is an error, whether rows or peer states are
/// added.
#[test]
fn test_v2_sum_interval_overflow() -> Result<()> {
    for values in [
        vec![
            months_days_micros::new(0, 0, i64::MAX),
            months_days_micros::new(0, 0, 1),
        ],
        vec![
            months_days_micros::new(0, i32::MIN, 0),
            months_days_micros::new(0, -1, 0),
        ],
        vec![
            months_days_micros::new(i32::MAX, 0, 0),
            months_days_micros::new(1, 0, 0),
        ],
    ] {
        let num_rows = values.len();
        let entries = [IntervalType::from_data(values).into()];
        let error = eval_v2_aggr("sum", &entries, num_rows, false).unwrap_err();
        assert_eq!(error.code(), ErrorCode::OVERFLOW);
    }

    // Each state fits on its own, and only the merge of the two overflows.
    let half = [IntervalType::from_data(vec![months_days_micros::new(0, 0, i64::MAX)]).into()];
    let state = eval_v2_aggr("sum_state", &half, 1, false)?;
    let state_scalar = unsafe { state.0.index_unchecked(0) }.to_owned();
    let const_state = BlockEntry::new_const_column(state.1.clone(), state_scalar, 2);
    let error = eval_v2_state_merge_entry("sum_merge", &[], &state.1, const_state).unwrap_err();
    assert_eq!(error.code(), ErrorCode::OVERFLOW);
    Ok(())
}

// sum.rs: signed/unsigned/float accumulators, interval, and each decimal width.
// One nullable input covers the outer presence flag; sum_zero has its own result policy.
#[test]
fn test_state_baselines() {
    use databend_common_expression::FromData;
    use databend_common_expression::types::Int64Type;

    use super::support::Case;
    use super::support::MergeResult;
    use super::support::Sample;
    use super::support::int64;
    use super::support::tuple;

    super::support::check_state_baselines(vec![
        Case::Metadata {
            expression: "sum(x0)",
            arguments: vec!["Float64"],
            result: "Nullable(Float64)",
            state: "Tuple(Float64, Boolean)",
        },
        Case::Metadata {
            expression: "sum(x0)",
            arguments: vec!["Int64"],
            result: "Nullable(Int64)",
            state: "Tuple(Int64, Boolean)",
        },
        Case::Metadata {
            expression: "sum(x0)",
            arguments: vec!["Interval"],
            result: "Nullable(Interval)",
            state: "Tuple(Interval, Boolean)",
        },
        Case::Metadata {
            expression: "sum(x0)",
            arguments: vec!["UInt64"],
            result: "Nullable(UInt64)",
            state: "Tuple(UInt64, Boolean)",
        },
        Case::Metadata {
            expression: "sum(x0)",
            arguments: vec!["Decimal(15, 2)"],
            result: "Nullable(Decimal(18, 2))",
            state: "Tuple(Decimal(18, 2), Boolean)",
        },
        Case::Metadata {
            expression: "sum(x0)",
            arguments: vec!["Decimal(38, 6)"],
            result: "Nullable(Decimal(38, 6))",
            state: "Tuple(Decimal(38, 6), Boolean)",
        },
        Case::Metadata {
            expression: "sum(x0)",
            arguments: vec!["Decimal(76, 12)"],
            result: "Nullable(Decimal(76, 12))",
            state: "Tuple(Decimal(76, 12), Boolean)",
        },
        Case::Metadata {
            expression: "sum_zero(x0)",
            arguments: vec!["UInt64"],
            result: "UInt64",
            state: "Tuple(UInt64)",
        },
        Case::Metadata {
            expression: "sum_zero(x0)",
            arguments: vec!["Nullable(UInt64)"],
            result: "UInt64",
            state: "Tuple(UInt64)",
        },
        Case::Samples {
            expression: "sum(x0)",
            arguments: vec!["Nullable(Int64)"],
            result: "Nullable(Int64)",
            state: "Tuple(Int64, Boolean, Boolean)",
            samples: vec![
                Sample {
                    label: "empty",
                    inputs: vec![Int64Type::from_opt_data(Vec::<Option<i64>>::new())],
                    state: tuple(vec![
                        int64(0),
                        Scalar::Boolean(false),
                        Scalar::Boolean(false),
                    ]),
                    result: Scalar::Null,
                    merge_result: MergeResult::Skip,
                },
                Sample {
                    label: "all_null",
                    inputs: vec![Int64Type::from_opt_data(vec![None::<i64>; 2])],
                    state: tuple(vec![
                        int64(0),
                        Scalar::Boolean(false),
                        Scalar::Boolean(true),
                    ]),
                    result: Scalar::Null,
                    merge_result: MergeResult::Skip,
                },
                Sample {
                    label: "mixed",
                    inputs: vec![Int64Type::from_opt_data(vec![
                        Some(2),
                        None,
                        Some(2),
                        Some(5),
                        Some(9),
                    ])],
                    state: tuple(vec![
                        int64(18),
                        Scalar::Boolean(true),
                        Scalar::Boolean(true),
                    ]),
                    result: int64(18),
                    merge_result: MergeResult::Skip,
                },
            ],
        },
    ]);
}
