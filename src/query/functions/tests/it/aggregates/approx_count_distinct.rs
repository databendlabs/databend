use std::io::Write;

use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::FromData;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::StateSerdeItem;
use databend_common_expression::aggregate_function::AggregateStateOwner;
use databend_common_expression::aggregate_function::RawAggregateCall;
use databend_common_expression::types::*;
use databend_common_functions::aggregates::AGGR_REGISTRY;
use goldenfile::Mint;
use simple_hll::HyperLogLog;

use super::support::AggregationSimulator;
use super::support::eval_aggregate;
use super::support::eval_v2_aggr_with_params;
use super::support::simulate_two_groups_group_by;
use super::support::write_aggregate_expr_case;

fn run_approx_count_distinct_cases(file: &mut impl Write, simulator: impl AggregationSimulator) {
    let columns = [
        ("a", Int64Type::from_data(vec![4i64, 3, 2, 1]).into()),
        ("b", UInt64Type::from_data(vec![1u64, 2, 3, 4]).into()),
        (
            "x_null",
            UInt64Type::from_data_with_validity(vec![1u64, 2, 2, 3], vec![true, false, true, true])
                .into(),
        ),
        ("s", StringType::from_data(vec!["a", "b", "a", "c"]).into()),
        ("date_col", DateType::from_data(vec![1, 2, 1, 3]).into()),
        ("ts", TimestampType::from_data(vec![10, 20, 10, 30]).into()),
        (
            "json",
            StringType::from_data(vec![r#"{"k":1}"#, r#"{"k":2}"#, r#"{"k":1}"#, r#"null"#]).into(),
        ),
        (
            "all_null",
            UInt64Type::from_data_with_validity(vec![1u64, 2, 3, 4], vec![
                false, false, false, false,
            ])
            .into(),
        ),
    ];
    let columns = columns.as_slice();
    write_aggregate_expr_case(file, "approx_count_distinct(a)", columns, simulator, vec![]);
    write_aggregate_expr_case(
        file,
        "approx_count_distinct(to_float64(0.5))(a)",
        columns,
        simulator,
        vec![],
    );
    write_aggregate_expr_case(file, "approx_count_distinct(b)", columns, simulator, vec![]);
    write_aggregate_expr_case(file, "approx_count_distinct(s)", columns, simulator, vec![]);
    write_aggregate_expr_case(
        file,
        "approx_count_distinct(date_col)",
        columns,
        simulator,
        vec![],
    );
    write_aggregate_expr_case(
        file,
        "approx_count_distinct(ts)",
        columns,
        simulator,
        vec![],
    );
    write_aggregate_expr_case(
        file,
        "approx_count_distinct(parse_json(json))",
        columns,
        simulator,
        vec![],
    );
    write_aggregate_expr_case(
        file,
        "approx_count_distinct(null)",
        columns,
        simulator,
        vec![],
    );
    write_aggregate_expr_case(
        file,
        "approx_count_distinct(x_null)",
        columns,
        simulator,
        vec![],
    );
    write_aggregate_expr_case(
        file,
        "approx_count_distinct(all_null)",
        columns,
        simulator,
        vec![],
    );
}

#[test]
fn test_approx_count_distinct() {
    let mut mint = Mint::new("tests/it/aggregates/testdata");
    let file = &mut mint.new_goldenfile("approx_count_distinct.txt").unwrap();
    run_approx_count_distinct_cases(file, eval_aggregate);
}

#[test]
fn test_approx_count_distinct_group_by() {
    let mut mint = Mint::new("tests/it/aggregates/testdata");
    let file = &mut mint
        .new_goldenfile("approx_count_distinct_group_by.txt")
        .unwrap();
    run_approx_count_distinct_cases(file, simulate_two_groups_group_by);
}

#[test]
fn test_approx_count_distinct_accepts_decimal_error_rate() -> Result<()> {
    let entries = [UInt64Type::from_data(vec![1, 2, 3, 4]).into()];
    let params = [Scalar::Decimal(DecimalScalar::Decimal64(
        2,
        DecimalSize::new_unchecked(1, 1),
    ))];
    eval_v2_aggr_with_params("approx_count_distinct", &params, &entries, 4, false)?;
    Ok(())
}

// approx_count_distinct.rs: typed numeric/string/date/timestamp hashes and
// the AnyType fallback; precision parameters are outside this capture stage.
#[test]
fn test_state_baselines() {
    use super::support::Case;
    use super::support::MergeResult;
    use super::support::Sample;
    use super::support::tuple;
    use super::support::uint64;

    let mut cases = vec![
        Case::Metadata {
            expression: "approx_count_distinct(x0)",
            arguments: vec!["Date"],
            result: "UInt64",
            state: "Tuple(Binary)",
        },
        Case::Metadata {
            expression: "approx_count_distinct(x0)",
            arguments: vec!["Float64"],
            result: "UInt64",
            state: "Tuple(Binary)",
        },
        Case::Metadata {
            expression: "approx_count_distinct(x0)",
            arguments: vec!["Timestamp"],
            result: "UInt64",
            state: "Tuple(Binary)",
        },
        Case::Metadata {
            expression: "approx_count_distinct(x0)",
            arguments: vec!["Nullable(Int64)"],
            result: "UInt64",
            state: "Tuple(Binary)",
        },
        Case::Metadata {
            expression: "approx_count_distinct(x0)",
            arguments: vec!["Tuple(String, Int64)"],
            result: "UInt64",
            state: "Tuple(Binary)",
        },
    ];

    // Captured from both official Linux v1.2.980-nightly packages (6274634f43,
    // simple_hll 0.0.4), x86_64 native and aarch64 via QEMU. Each returned the
    // same bytes in the single Binary field of its AggregateState tuple.
    // SELECT approx_count_distinct_state(number),
    //        approx_count_distinct_state(to_int64(number) - 3),
    //        approx_count_distinct_state(if(number = 0, '', concat('a-', to_string(number))))
    // FROM numbers(8);
    let release_states = [
        (
            "UInt64",
            UInt64Type::from_data((0u64..8).collect::<Vec<_>>()),
            "AQgAAAAAAwEzCgJ0CgQLEgHHIAGZJwJjLQS8MAE=",
        ),
        (
            "Int64",
            Int64Type::from_data((-3i64..5).collect::<Vec<_>>()),
            "AQgAAACTAQHLAwEzCgJ0CgQLEgHHIAGZJwLSMAM=",
        ),
        (
            "String",
            StringType::from_data(vec!["", "a-1", "a-2", "a-3", "a-4", "a-5", "a-6", "a-7"]),
            "AQgAAAArAALnAQh+CAHDFAIPHgFyIQEnJwLINAY=",
        ),
    ];
    for (argument, input, encoded) in release_states {
        let old_bytes = super::support::bytes(encoded);
        assert_eq!(
            approx_count_distinct_state_bytes(input.clone().into()).unwrap(),
            old_bytes,
            "{argument}: differs from the official v1.2.980-nightly HLL state"
        );
        cases.push(Case::Samples {
            expression: "approx_count_distinct(x0)",
            arguments: vec![argument],
            result: "UInt64",
            state: "Tuple(Binary)",
            samples: vec![Sample {
                label: "v1.2.980-nightly (x86_64 and aarch64)",
                inputs: vec![input],
                state: tuple(vec![Scalar::Binary(old_bytes)]),
                result: uint64(8),
                merge_result: MergeResult::SameAsResult,
            }],
        });
    }
    super::support::check_state_baselines(cases);
}

fn approx_count_distinct_state_bytes(entry: BlockEntry) -> Result<Vec<u8>> {
    let function = AGGR_REGISTRY.resolve(RawAggregateCall {
        name: "approx_count_distinct",
        params: &[],
        args_type: &[entry.data_type()],
        distinct: false,
        order_by: &[],
    })?;
    let owner = AggregateStateOwner::new(vec![function.clone()])?;
    let columns = [entry];
    function.accumulate(owner.state(0), columns.as_slice().into())?;

    let [StateSerdeItem::Binary(_)] = function.state().serde_items() else {
        unreachable!("approx_count_distinct state is a single binary item")
    };
    let mut builders = vec![ColumnBuilder::with_capacity(&DataType::Binary, 1)];
    function.serialize(owner.state_set(0), &mut builders)?;
    let column = builders.remove(0).build();
    let ScalarRef::Binary(bytes) = column.index(0).unwrap() else {
        unreachable!()
    };
    Ok(bytes.to_vec())
}

fn simple_hll_bytes<T: std::hash::Hash>(values: impl IntoIterator<Item = T>) -> Vec<u8> {
    let mut hll = HyperLogLog::<14>::default();
    values.into_iter().for_each(|v| hll.add_object(&v));
    borsh::to_vec(&hll).unwrap()
}

// `approx_count_distinct` states are persisted (`AggregateState` columns), so the update
// hash must stay the hash of the owned scalar (`String`, `Scalar`) even though rows are
// hashed borrowed.
#[test]
fn test_approx_count_distinct_state_hashes_owned_scalars() -> Result<()> {
    let strings = ["a", "bb", "", "a", "ccc"];
    assert_eq!(
        approx_count_distinct_state_bytes(StringType::from_data(strings.to_vec()).into())?,
        simple_hll_bytes(strings.iter().map(|s| s.to_string()))
    );

    // Variant takes the generic `AnyType` path.
    let variants: Vec<Vec<u8>> = [r#"{"k":1}"#, "[1,2]", r#""s""#, r#"{"k":1}"#]
        .iter()
        .map(|s| jsonb::parse_value(s.as_bytes()).unwrap().to_vec().unwrap())
        .collect();
    assert_eq!(
        approx_count_distinct_state_bytes(VariantType::from_data(variants.clone()).into())?,
        simple_hll_bytes(variants.into_iter().map(Scalar::Variant))
    );
    Ok(())
}
