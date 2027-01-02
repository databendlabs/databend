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

use databend_common_column::types::timestamp_tz;
use databend_common_expression::ColumnRef;
use databend_common_expression::DataBlock;
use databend_common_expression::Evaluator;
use databend_common_expression::Expr;
use databend_common_expression::FromData;
use databend_common_expression::FunctionContext;
use databend_common_expression::RawExpr;
use databend_common_expression::Scalar;
use databend_common_expression::filter_helper::FilterHelpers;
use databend_common_expression::type_check;
use databend_common_expression::types::timestamp_tz::TimestampTzType;
use databend_common_expression::types::*;
use databend_common_expression_test_support::parse_raw_expr;
use databend_common_functions::BUILTIN_FUNCTIONS;
use goldenfile::Mint;
use jsonb::OwnedJsonb;

use crate::scalars::run_ast;

fn checked_function_to_cast(
    name: &str,
    params: &[Scalar],
    argument_type: DataType,
) -> Option<DataType> {
    let argument = Expr::ColumnRef(ColumnRef {
        span: None,
        id: 0,
        data_type: argument_type.clone(),
        display_name: "arg".to_string(),
    });
    let checked = type_check::check_function(
        None,
        name,
        params,
        vec![argument.clone()],
        &BUILTIN_FUNCTIONS,
    )
    .unwrap();
    checked.as_function_call().and_then(|call| {
        type_check::function_call_to_cast(
            &call.id,
            &argument_type,
            &call.return_type,
            &BUILTIN_FUNCTIONS,
        )
    })
}

#[test]
fn test_eq_normalizes_only_fitting_raw_integer_literals() {
    let small = DataType::Number(NumberDataType::Int16);
    let wide = DataType::Number(NumberDataType::Int32);
    for value in [12456i32, 100000] {
        let operand = RawExpr::ColumnRef {
            span: None,
            id: 0usize,
            data_type: small.clone(),
            display_name: "c".into(),
        };
        let literal = RawExpr::Constant {
            span: None,
            scalar: Scalar::Number(value.into()),
            data_type: None,
        };
        let args = vec![operand, literal];
        let typed = args
            .iter()
            .cloned()
            .map(|arg| type_check::check(arg, &BUILTIN_FUNCTIONS).unwrap())
            .collect();
        let direct =
            type_check::check_function(None, "eq", &[], typed, &BUILTIN_FUNCTIONS).unwrap();
        assert_eq!(
            direct.as_function_call().unwrap().args[1].data_type(),
            &wide
        );
        let raw = RawExpr::FunctionCall {
            span: None,
            name: "eq".into(),
            params: vec![],
            args,
        };
        let checked = type_check::check(raw, &BUILTIN_FUNCTIONS).unwrap();
        let expected = if value == 12456 { &small } else { &wide };
        for arg in &checked.as_function_call().unwrap().args {
            assert_eq!(arg.data_type(), expected);
        }
    }
}

#[test]
fn test_cast_plan_context_independence() {
    for (source, dest, independent) in [
        // Timestamp -> Int64 -> UInt64 uses no session settings in either step.
        (
            DataType::Timestamp,
            DataType::Number(NumberDataType::UInt64),
            true,
        ),
        (DataType::Variant.wrap_nullable(), DataType::String, true),
        (
            DataType::Variant.wrap_nullable(),
            DataType::Timestamp,
            false,
        ),
        (DataType::String, DataType::Variant, false),
        // A NULL cast, such as the implicit one of `if(c, id, NULL)`, reads no settings.
        (
            DataType::Null,
            DataType::Number(NumberDataType::Int32).wrap_nullable(),
            true,
        ),
        (DataType::Null, DataType::Timestamp.wrap_nullable(), true),
    ] {
        let arg = Expr::ColumnRef(ColumnRef {
            span: None,
            id: 0,
            data_type: source.clone(),
            display_name: "arg".to_string(),
        });
        for is_try in [false, true] {
            let cast = type_check::check_cast(None, is_try, arg.clone(), &dest, &BUILTIN_FUNCTIONS)
                .unwrap();
            assert_eq!(
                cast.is_context_independent(&BUILTIN_FUNCTIONS),
                independent,
                "{source} -> {dest}, is_try={is_try}"
            );
        }
    }
}

#[test]
fn test_function_call_to_cast_uses_resolved_cast_function() {
    let cast = checked_function_to_cast("to_int64", &[], DataType::String).unwrap();
    assert_eq!(cast, DataType::Number(NumberDataType::Int64));

    // `try_to_*` is an ordinary function, not a cast.
    assert!(checked_function_to_cast("try_to_int64", &[], DataType::String).is_none());

    // Aliases are accepted because check_function resolves them to the same FunctionID.
    assert!(checked_function_to_cast("date", &[], DataType::String).is_some());

    // Typed as literal params are, e.g. `to_decimal(10, 2)(x)`.
    let decimal_params = [
        Scalar::Number(NumberScalar::UInt8(10)),
        Scalar::Number(NumberScalar::UInt8(2)),
    ];
    let cast = checked_function_to_cast(
        "to_numeric",
        &decimal_params,
        DataType::Number(NumberDataType::Int64),
    )
    .unwrap();
    assert_eq!(cast, DataType::Decimal(DecimalSize::new(10, 2).unwrap()));

    // Factory params must match those reconstructed by Expr::Cast.
    let mismatched_decimal_params = [
        Scalar::Number(NumberScalar::UInt8(11)),
        Scalar::Number(NumberScalar::UInt8(2)),
    ];
    let mismatched = type_check::check_function(
        None,
        "to_decimal",
        &mismatched_decimal_params,
        vec![Expr::ColumnRef(ColumnRef {
            span: None,
            id: 0,
            data_type: DataType::Number(NumberDataType::Int64),
            display_name: "arg".to_string(),
        })],
        &BUILTIN_FUNCTIONS,
    )
    .unwrap();
    assert!(
        type_check::function_call_to_cast(
            &mismatched.as_function_call().unwrap().id,
            &DataType::Number(NumberDataType::Int64),
            &DataType::Decimal(DecimalSize::new(10, 2).unwrap()),
            &BUILTIN_FUNCTIONS,
        )
        .is_none()
    );

    // CAST(String AS Variant) executes parse_json, not to_variant.
    assert!(checked_function_to_cast("parse_json", &[], DataType::String).is_some());
    assert!(checked_function_to_cast("to_variant", &[], DataType::String).is_none());
    assert!(
        checked_function_to_cast("to_variant", &[], DataType::Number(NumberDataType::Int64))
            .is_some()
    );

    // The same return type is insufficient: Cast dispatch must select the same canonical function.
    assert!(checked_function_to_cast("length", &[], DataType::String).is_none());
}

#[test]
fn test_nullable_function_call_to_cast_uses_complete_cast_resolution() {
    let nullable = |ty| DataType::Nullable(Box::new(ty));
    // Typed as literal params are, e.g. `to_decimal(10, 2)(x)`.
    let decimal_params = [
        Scalar::Number(NumberScalar::UInt8(10)),
        Scalar::Number(NumberScalar::UInt8(2)),
    ];

    // Keep this table explicit: every function selected by Expr::Cast must prove that its checked
    // nullable overload is also accepted by function_call_to_cast, while its `try_to_*`
    // counterpart stays an ordinary function.
    let cases = [
        (
            "to_boolean",
            Some("try_to_boolean"),
            vec![],
            nullable(DataType::String),
        ),
        (
            "to_binary",
            Some("try_to_binary"),
            vec![],
            nullable(DataType::String),
        ),
        (
            "to_string",
            Some("try_to_string"),
            vec![],
            nullable(DataType::Number(NumberDataType::Int64)),
        ),
        (
            "to_uint8",
            Some("try_to_uint8"),
            vec![],
            nullable(DataType::String),
        ),
        (
            "to_uint16",
            Some("try_to_uint16"),
            vec![],
            nullable(DataType::String),
        ),
        (
            "to_uint32",
            Some("try_to_uint32"),
            vec![],
            nullable(DataType::String),
        ),
        (
            "to_uint64",
            Some("try_to_uint64"),
            vec![],
            nullable(DataType::String),
        ),
        (
            "to_int8",
            Some("try_to_int8"),
            vec![],
            nullable(DataType::String),
        ),
        (
            "to_int16",
            Some("try_to_int16"),
            vec![],
            nullable(DataType::String),
        ),
        (
            "to_int32",
            Some("try_to_int32"),
            vec![],
            nullable(DataType::String),
        ),
        (
            "to_int64",
            Some("try_to_int64"),
            vec![],
            nullable(DataType::String),
        ),
        (
            "to_float32",
            Some("try_to_float32"),
            vec![],
            nullable(DataType::String),
        ),
        (
            "to_float64",
            Some("try_to_float64"),
            vec![],
            nullable(DataType::String),
        ),
        (
            "to_timestamp",
            Some("try_to_timestamp"),
            vec![],
            nullable(DataType::String),
        ),
        (
            "to_timestamp_tz",
            Some("try_to_timestamp_tz"),
            vec![],
            nullable(DataType::String),
        ),
        (
            "to_timestamp_ntz",
            Some("try_to_timestamp_ntz"),
            vec![],
            nullable(DataType::String),
        ),
        (
            "to_string",
            Some("try_to_string"),
            vec![],
            nullable(DataType::TimestampNtz),
        ),
        (
            "to_interval",
            Some("try_to_interval"),
            vec![],
            nullable(DataType::String),
        ),
        (
            "to_date",
            Some("try_to_date"),
            vec![],
            nullable(DataType::String),
        ),
        (
            "to_variant",
            Some("try_to_variant"),
            vec![],
            nullable(DataType::Number(NumberDataType::Int64)),
        ),
        (
            "to_decimal",
            Some("try_to_decimal"),
            decimal_params.to_vec(),
            nullable(DataType::Number(NumberDataType::Int64)),
        ),
        ("to_bitmap", None, vec![], nullable(DataType::String)),
        (
            "to_geometry",
            Some("try_to_geometry"),
            vec![],
            nullable(DataType::String),
        ),
        (
            "to_geography",
            Some("try_to_geography"),
            vec![],
            nullable(DataType::String),
        ),
        (
            "parse_json",
            Some("try_parse_json"),
            vec![],
            nullable(DataType::String),
        ),
    ];

    for (name, try_name, params, argument_type) in cases {
        assert!(
            checked_function_to_cast(name, &params, argument_type.clone()).is_some(),
            "{name}({argument_type}) must be rewritten from the function selected by Expr::Cast"
        );

        if let Some(try_name) = try_name {
            assert!(
                checked_function_to_cast(try_name, &params, argument_type.clone()).is_none(),
                "{try_name}({argument_type}) is an ordinary function, not a cast"
            );
        }
    }
}

#[test]
fn test_type_check() {
    let mut mint = Mint::new("tests/it/type_check/testdata");
    let json = "{}".parse::<OwnedJsonb>().unwrap().to_vec();

    let columns = [
        ("s", StringType::from_data(vec!["s"])),
        ("n_s", StringType::from_data(vec!["s"]).wrap_nullable(None)),
        ("i8", Int8Type::from_data(vec![0])),
        ("n_i8", Int8Type::from_data(vec![0]).wrap_nullable(None)),
        ("u8", UInt8Type::from_data(vec![0])),
        ("n_u8", UInt8Type::from_data(vec![0]).wrap_nullable(None)),
        ("i16", Int16Type::from_data(vec![0])),
        ("n_i16", Int16Type::from_data(vec![0]).wrap_nullable(None)),
        ("u16", UInt16Type::from_data(vec![0])),
        ("n_u16", UInt16Type::from_data(vec![0]).wrap_nullable(None)),
        ("i32", Int32Type::from_data(vec![0])),
        ("n_i32", Int32Type::from_data(vec![0]).wrap_nullable(None)),
        ("u32", UInt32Type::from_data(vec![0])),
        ("n_u32", UInt32Type::from_data(vec![0]).wrap_nullable(None)),
        ("i64", Int64Type::from_data(vec![0])),
        ("n_i64", Int64Type::from_data(vec![0]).wrap_nullable(None)),
        ("u64", UInt64Type::from_data(vec![0])),
        ("n_u64", UInt64Type::from_data(vec![0]).wrap_nullable(None)),
        ("f32", Float32Type::from_data(vec![0.0])),
        (
            "n_f32",
            Float32Type::from_data(vec![0.0]).wrap_nullable(None),
        ),
        ("f64", Float64Type::from_data(vec![0.0])),
        (
            "n_f64",
            Float64Type::from_data(vec![0.0]).wrap_nullable(None),
        ),
        ("b", BooleanType::from_data(vec![true])),
        (
            "n_b",
            BooleanType::from_data(vec![true]).wrap_nullable(None),
        ),
        ("d", DateType::from_data(vec![0])),
        ("n_d", DateType::from_data(vec![0]).wrap_nullable(None)),
        ("ts", TimestampType::from_data(vec![0])),
        (
            "n_ts",
            TimestampType::from_data(vec![0]).wrap_nullable(None),
        ),
        (
            "ts_tz",
            TimestampTzType::from_data(vec![timestamp_tz::default()]),
        ),
        (
            "n_ts_tz",
            TimestampTzType::from_data(vec![timestamp_tz::default()]).wrap_nullable(None),
        ),
        ("j", VariantType::from_data(vec![json.clone()])),
        (
            "n_j",
            VariantType::from_data(vec![json.clone()]).wrap_nullable(None),
        ),
        (
            "d128",
            Decimal128Type::from_data_with_size(vec![0_i128], None),
        ),
        (
            "n_d128",
            Decimal128Type::from_opt_data_with_size(vec![Some(0_i128)], None),
        ),
        (
            "d256",
            Decimal256Type::from_data_with_size(vec![i256::ZERO], None),
        ),
        (
            "n_d256",
            Decimal256Type::from_opt_data_with_size(vec![Some(i256::ZERO)], None),
        ),
    ];

    // 8 and 16 are just smaller 32.
    let size = ["32", "64"];

    let signed = size.iter().map(|s| format!("i{}", s)).collect::<Vec<_>>();
    let unsigned = size.iter().map(|s| format!("u{}", s)).collect::<Vec<_>>();
    let nullable_signed = size.iter().map(|s| format!("n_i{}", s)).collect::<Vec<_>>();
    let nullable_unsigned = size.iter().map(|s| format!("n_u{}", s)).collect::<Vec<_>>();
    let float = size
        .iter()
        .flat_map(|s| [format!("f{s}"), format!("n_f{s}")].into_iter())
        .collect::<Vec<_>>();
    let decimal = ["d128", "n_d128", "d256", "n_d256"]
        .into_iter()
        .map(String::from)
        .collect::<Vec<_>>();

    let all_num = signed
        .iter()
        .chain(unsigned.iter())
        .chain(nullable_signed.iter())
        .chain(nullable_unsigned.iter())
        .chain(float.iter())
        .chain(decimal.iter())
        .collect::<Vec<_>>();

    for (name, types) in [
        ("signed", &signed),
        ("unsigned", &unsigned),
        ("nullable_signed", &nullable_signed),
        ("nullable_unsigned", &nullable_unsigned),
        ("float", &float),
        ("decimal", &decimal),
    ] {
        let file = &mut mint.new_goldenfile(format!("{name}.txt")).unwrap();
        let pair = types
            .iter()
            .flat_map(|lhs| all_num.iter().map(move |rhs| (lhs, *rhs)))
            .collect::<Vec<_>>();
        for (lhs, rhs) in pair {
            run_ast(file, format!("{lhs} > {rhs}"), &columns);
            run_ast(file, format!("{lhs} = {rhs}"), &columns);
        }

        for ty in types {
            run_ast(file, format!("{ty} > 1"), &columns);
            run_ast(file, format!("{ty} = 1"), &columns);
            run_ast(file, format!("1 > {ty}"), &columns);
            run_ast(file, format!("1 = {ty}"), &columns);

            run_ast(file, format!("{ty} > 1.0"), &columns);
            run_ast(file, format!("{ty} = 1.0"), &columns);
            run_ast(file, format!("1.0 > {ty}"), &columns);
            run_ast(file, format!("1.0 = {ty}"), &columns);

            run_ast(file, format!("{ty} > '1'"), &columns);
            run_ast(file, format!("{ty} = '1'"), &columns);
            run_ast(file, format!("'1' > {ty}"), &columns);
            run_ast(file, format!("'1' = {ty}"), &columns);

            run_ast(file, format!("{ty} > 1::uint64"), &columns);
            run_ast(file, format!("{ty} = 1::uint64"), &columns);
            run_ast(file, format!("1::uint64 > {ty}"), &columns);
            run_ast(file, format!("1::uint64 = {ty}"), &columns);
            run_ast(file, format!("{ty} = true"), &columns);
        }
    }
}

#[test]
fn test_find_leveled_eq_filters() {
    let cases = vec![
        (
            "database = 'a' or database = 'b'",
            vec![],
            vec![
                Scalar::String("a".to_string()),
                Scalar::String("b".to_string()),
            ],
            vec![],
        ),
        ("database = 'a' or c like 'xxb'", vec![], vec![], vec![]),
        (
            "catalog = 'x' and database = 'a' and table = 'b' and c like '%xxxx%'",
            vec![Scalar::String("x".to_string())],
            vec![Scalar::String("a".to_string())],
            vec![Scalar::String("b".to_string())],
        ),
        (
            "catalog = 'x' and (database = 'a' or database = 'b') and table = 'b' and c like '%xxxx%'",
            vec![Scalar::String("x".to_string())],
            vec![
                Scalar::String("a".to_string()),
                Scalar::String("b".to_string()),
            ],
            vec![Scalar::String("b".to_string())],
        ),
        (
            "catalog = 'x' and (database = 'a' or database = 'b' or table = 'b') and c like '%xxxx%'",
            vec![Scalar::String("x".to_string())],
            vec![],
            vec![],
        ),
        (
            "catalog = 'x' and (database = 'a' or database = 'b' or table = 'b') and c like '%xxxx%'",
            vec![Scalar::String("x".to_string())],
            vec![],
            vec![],
        ),
        (
            "catalog = 'x' and (database = 'a' or database = 'b') and database = 'c' and c like '%xxxx%'",
            vec![Scalar::String("x".to_string())],
            vec![Scalar::String("c".to_string())],
            vec![],
        ),
        ("not (database = 'default')", vec![], vec![], vec![]),
        (
            "not (database = 'default' or database = 'abcd')",
            vec![],
            vec![],
            vec![],
        ),
        // An equality compared with another value does not require the column to equal it.
        ("(database = 'a') = (c = 'x')", vec![], vec![], vec![]),
        ("not (database = 'a' and c = 'x')", vec![], vec![], vec![]),
        (
            "(database = 'a' or database = 'b') = (c = 'x')",
            vec![],
            vec![],
            vec![],
        ),
    ];

    let cols = vec![
        ("catalog", DataType::String),
        ("database", DataType::String),
        ("table", DataType::String),
        ("c", DataType::String),
    ];

    for (text, expected_catalog, expected_database, expected_table) in cases {
        let raw_expr = parse_raw_expr(text, &cols, &BUILTIN_FUNCTIONS);

        let expr = type_check::check(raw_expr, &BUILTIN_FUNCTIONS).unwrap();
        let expr = type_check::rewrite_function_to_cast(expr, &BUILTIN_FUNCTIONS);
        let expr = expr
            .project_column_ref(|i| Ok(cols[*i].0.to_string()))
            .unwrap();

        let func_ctx = FunctionContext::default();
        let scalars = FilterHelpers::find_leveled_eq_filters(
            &expr,
            &["catalog", "database", "table"],
            &func_ctx,
            &BUILTIN_FUNCTIONS,
        )
        .unwrap();

        assert_eq!(scalars, vec![
            expected_catalog,
            expected_database,
            expected_table
        ]);
    }
}

/// Known divergence: the comparison and the equality reasoning of the planner use different
/// common types for `UInt64` and `Int64`. The comparison casts to `Int64` and fails on values
/// above `i64::MAX`, while the reasoning takes `Decimal(20, 0)`, lossless on both sides.
#[test]
fn test_comparison_and_conversion_common_types_differ() {
    use databend_common_expression::conversion::ConversionClass;
    use databend_common_expression::conversion::common_super_type_with_conversion;
    use databend_common_expression::type_check::common_super_type;

    let uint64 = DataType::Number(NumberDataType::UInt64);
    let int64 = DataType::Number(NumberDataType::Int64);
    assert_eq!(
        common_super_type(
            uint64.clone(),
            int64.clone(),
            BUILTIN_FUNCTIONS.comparison_cast_rules()
        ),
        Some(int64.clone())
    );
    let conversion = common_super_type_with_conversion(&uint64, &int64).unwrap();
    assert_eq!(
        conversion.common_type,
        DataType::Decimal(DecimalSize::new(20, 0).unwrap())
    );
    assert_eq!(conversion.left, ConversionClass::LosslessInjective);
    assert_eq!(conversion.right, ConversionClass::LosslessInjective);

    let raw_expr = parse_raw_expr("a = b", &[("a", uint64), ("b", int64)], &BUILTIN_FUNCTIONS);
    let expr = type_check::check(raw_expr, &BUILTIN_FUNCTIONS).unwrap();
    let block = DataBlock::new_from_columns(vec![
        UInt64Type::from_data(vec![u64::MAX]),
        Int64Type::from_data(vec![-1]),
    ]);
    let func_ctx = FunctionContext::default();
    let err = Evaluator::new(&block, &func_ctx, &BUILTIN_FUNCTIONS)
        .run(&expr)
        .unwrap_err();
    assert!(err.message().contains("number overflowed"), "{err}");
}
