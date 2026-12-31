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

use std::borrow::Cow;
use std::io::Write;

use databend_common_expression::ConstantFolder;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::FunctionContext;
use databend_common_expression::filter::FilterExecutor;
use databend_common_expression::type_check;
use databend_common_expression::types::*;
use databend_common_functions::BUILTIN_FUNCTIONS;
use goldenfile::Mint;

use super::run_ast;

#[test]
fn test_comparison() {
    let mut mint = Mint::new("tests/it/scalars/testdata");
    let file = &mut mint.new_goldenfile("comparison.txt").unwrap();

    test_eq(file);
    test_noteq(file);
    test_singleton_domain_equality(file);
    test_lt(file);
    test_lte(file);
    test_gt(file);
    test_gte(file);
    test_like(file);
    test_regexp(file);
    test_decimal(file);
    test_compare_empty_string(file);
    test_binary(file);
}

fn test_compare_empty_string(file: &mut impl Write) {
    let columns = &[
        (
            "a",
            StringType::from_data(vec!["", "x", "a value longer than twelve bytes", " ", ""]),
        ),
        (
            "b",
            StringType::from_data_with_validity(vec!["", "", "y", "z", ""], vec![
                true, false, true, true, false,
            ]),
        ),
    ];
    for expr in [
        "a = ''", "a <> ''", "a > ''", "a >= ''", "a < ''", "a <= ''", "'' = a", "'' < a",
        "'' >= a", "b = ''", "b <> ''",
    ] {
        run_ast(file, expr, columns);
    }
}

fn test_singleton_domain_equality(file: &mut impl Write) {
    let numeric = [
        ("lhs", UInt8Type::from_data(vec![7u8, 7])),
        ("rhs", UInt8Type::from_data(vec![7u8, 7])),
    ];
    run_ast(file, "lhs = rhs", &numeric);
    run_ast(file, "lhs != rhs", &numeric);

    let strings = [
        ("lhs", StringType::from_data(vec!["databend", "databend"])),
        ("rhs", StringType::from_data(vec!["databend", "databend"])),
    ];
    run_ast(file, "lhs = rhs", &strings);
    run_ast(file, "lhs != rhs", &strings);

    let nullable = [
        ("lhs", Int64Type::from_opt_data(vec![Some(7), None])),
        ("rhs", Int64Type::from_opt_data(vec![Some(7), None])),
    ];
    run_ast(file, "lhs = rhs", &nullable);
    run_ast(file, "lhs != rhs", &nullable);
}

fn test_eq(file: &mut impl Write) {
    run_ast(file, "'1'='2'", &[]);
    run_ast(file, "null=null", &[]);
    run_ast(file, "1=2", &[]);
    run_ast(file, "1.0=1", &[]);
    run_ast(file, "2.222=2.11", &[]);
    run_ast(file, "true=null", &[]);
    run_ast(file, "true=false", &[]);
    run_ast(file, "false=false", &[]);
    run_ast(file, "true=true", &[]);
    run_ast(file, "10='10'", &[]);
    run_ast(file, "'3.1'=3", &[]);
    run_ast(file, "'3.a'=5", &[]);
    // Strings that are not numbers in the rows that `if` does not evaluate are not parsed.
    let columns = &[
        ("s", StringType::from_data(vec!["3", "x", "5", "y"])),
        ("a", Int64Type::from_data(vec![1i64, 0, 1, 0])),
    ];
    run_ast(file, "if(a = 1, s = 3, false)", columns);
    run_ast(file, "if(a = 1, s = 3::Float64, false)", columns);
    run_ast(file, "[]=[]", &[]);
    run_ast(file, "[1, 2]=[1, 2]", &[]);
    run_ast(file, "[true]=[]", &[]);
    run_ast(file, "(1, 'a') = (1,)", &[]);
    run_ast(file, "(1, 'a') = (1, 'a')", &[]);
    run_ast(file, "(1, 'a') = (1, 'b')", &[]);
    run_ast(file, "today()='2020-01-01'", &[]);
    run_ast(
        file,
        "to_interval('1 hour')=to_interval('3600 seconds')",
        &[],
    );
    run_ast(
        file,
        "to_timestamp(-315360000000000)=to_timestamp(-100)",
        &[],
    );
    run_ast(
        file,
        "to_timestamp_tz('2021-12-20 17:01:01.000000 +0800')=to_timestamp_tz('2021-12-20 17:01:01.000000 +0800')",
        &[],
    );
    run_ast(
        file,
        "to_timestamp_tz('2021-12-20 18:01:01.000000 +0900')=to_timestamp_tz('2021-12-20 17:01:01.000000 +0800')",
        &[],
    );

    run_ast(file, "lhs = rhs", &[
        (
            "lhs",
            UInt8Type::from_data(vec![0u8, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]),
        ),
        (
            "rhs",
            Int64Type::from_data(vec![0i64, -1, 2, 3, 4, 5, 6, 7, 8, 9, 10]),
        ),
    ]);
    run_ast(file, "1.1=1.1", &[]);
    run_ast(
        file,
        r#"parse_json('[1,2,3,["a","b","c"]]') = parse_json('[1,2,3,["a","b","c"]]')"#,
        &[],
    );
    let table = [
        (
            "lhs",
            StringType::from_data(vec![
                r#"null"#,
                r#"true"#,
                r#"9223372036854775807"#,
                r#"-32768"#,
                r#"1234.5678"#,
                r#"{"k":"v","a":"b"}"#,
                r#"[1,2,3,["a","b","c"]]"#,
            ]),
        ),
        (
            "rhs",
            StringType::from_data(vec![
                r#"null"#,
                r#"true"#,
                r#"9223372036854775807"#,
                r#"-32768"#,
                r#"1234.5678"#,
                r#"{"k":"v","a":"d"}"#,
                r#"[1,2,3,["a","b","c"]]"#,
            ]),
        ),
    ];
    run_ast(file, "parse_json(lhs) = parse_json(rhs)", &table);
    run_ast(file, "lhs = rhs", &table);

    run_ast(
        file,
        "build_bitmap([3, 7, 9]) = build_bitmap([3, 7, 9])",
        &[],
    );
    run_ast(
        file,
        "build_bitmap([3, 7, 9]) = build_bitmap([3, 7, 10])",
        &[],
    );
    run_ast(file, "null = build_bitmap([3, 7, 10])", &[]);
}

fn test_noteq(file: &mut impl Write) {
    run_ast(file, "'1'!='2'", &[]);
    run_ast(file, "1!=2", &[]);
    run_ast(file, "1.1!=1.1", &[]);
    run_ast(file, "true != true", &[]);
    run_ast(file, "true != null", &[]);
    run_ast(file, "true != false", &[]);
    run_ast(file, "10 != '10'", &[]);
    run_ast(file, "'3.1' != 3", &[]);
    run_ast(file, "'3.a' != 5", &[]);
    run_ast(file, "[] != []", &[]);
    run_ast(file, "['a'] != ['a']", &[]);
    run_ast(file, "['a'] != ['b']", &[]);
    run_ast(file, "(1, 'a') != (1,)", &[]);
    run_ast(file, "(1, 'a') != (1, 'a')", &[]);
    run_ast(file, "(1, 'a') != (1, 'b')", &[]);
    run_ast(
        file,
        "to_interval('1 hour')!=to_interval('3600 seconds')",
        &[],
    );
    run_ast(
        file,
        "to_timestamp(-315360000000000)!=to_timestamp(-100)",
        &[],
    );
    run_ast(
        file,
        "to_timestamp_tz('2021-12-20 17:01:01.000000 +0800')!=to_timestamp_tz('2021-12-20 17:01:01.000000 +0700')",
        &[],
    );
    run_ast(
        file,
        "to_timestamp_tz('2021-12-20 16:01:01.000000 +0800')!=to_timestamp_tz('2021-12-20 17:01:01.000000 +0800')",
        &[],
    );
    run_ast(
        file,
        r#"parse_json('"databend"') != parse_json('"databend"')"#,
        &[],
    );
    let table = [
        (
            "lhs",
            StringType::from_data(vec![
                r#"null"#,
                r#"true"#,
                r#"9223372036854775807"#,
                r#"[1,2,3,["a","b","c"]]"#,
            ]),
        ),
        (
            "rhs",
            StringType::from_data(vec![
                r#"null"#,
                r#"true"#,
                r#"9223372036854775807"#,
                r#"[1,2,3,["a","b","c"]]"#,
            ]),
        ),
    ];
    run_ast(file, "parse_json(lhs) != parse_json(rhs)", &table);
    run_ast(file, "lhs != rhs", &table);

    run_ast(
        file,
        "build_bitmap([3, 7, 9]) != build_bitmap([3, 7, 9])",
        &[],
    );
    run_ast(
        file,
        "build_bitmap([3, 7, 9]) != build_bitmap([3, 7, 10])",
        &[],
    );
    run_ast(file, "null != build_bitmap([3, 7, 10])", &[]);
}

fn test_lt(file: &mut impl Write) {
    run_ast(file, "'1'<'2'", &[]);
    run_ast(file, "3<2", &[]);
    run_ast(file, "1.1<1.1", &[]);
    run_ast(file, "true < true", &[]);
    run_ast(file, "true < null", &[]);
    run_ast(file, "true < false", &[]);
    run_ast(file, "10 < '10'", &[]);
    run_ast(file, "'3.1' < 3", &[]);
    run_ast(file, "'3.a' < 5", &[]);
    run_ast(file, "[] < []", &[]);
    run_ast(file, "[1, 2] < [2, 3]", &[]);
    run_ast(file, "(1, 'b') < (1, 'a')", &[]);
    run_ast(file, "(1, 'a') < (1, 'b')", &[]);
    run_ast(file, "(1, 'a') < (2, 'a')", &[]);
    run_ast(file, "to_interval('29 days')<to_interval('1 month')", &[]);
    run_ast(
        file,
        "to_timestamp(-315360000000000)<to_timestamp(-100)",
        &[],
    );
    run_ast(
        file,
        "to_timestamp_tz('2021-12-20 17:01:01.000000 +0800')<to_timestamp_tz('2021-12-20 17:01:01.000000 +0700')",
        &[],
    );
    run_ast(
        file,
        "to_timestamp_tz('2021-12-20 16:01:01.000000 +0800')<to_timestamp_tz('2021-12-20 17:01:01.000000 +0800')",
        &[],
    );
    run_ast(file, r#"parse_json('"true"') < parse_json('"false"')"#, &[]);
    let table = [
        (
            "lhs",
            StringType::from_data(vec![
                r#"null"#,
                r#"true"#,
                r#"9223372036854775807"#,
                r#"-32768"#,
                r#"1234.5678"#,
                r#"1.912e2"#,
                r#"[1,2,3,["a","b","c"]]"#,
            ]),
        ),
        (
            "rhs",
            StringType::from_data(vec![
                r#"null"#,
                r#"true"#,
                r#"9223372036854775800"#,
                r#"-33768"#,
                r#"1234.5678"#,
                r#"1.912e2"#,
                r#"[0,2,3,["a","b","c"]]"#,
            ]),
        ),
    ];
    run_ast(file, "parse_json(lhs) >= parse_json(rhs)", &table);
    run_ast(file, "lhs < rhs", &table);
}

fn test_lte(file: &mut impl Write) {
    run_ast(file, "'5'<='2'", &[]);
    run_ast(file, "1<=2", &[]);
    run_ast(file, "1.1<=2.1", &[]);
    run_ast(file, "true <= true", &[]);
    run_ast(file, "true <= null", &[]);
    run_ast(file, "true <= false", &[]);
    run_ast(file, "10 <= '10'", &[]);
    run_ast(file, "'3.1' <= 3", &[]);
    run_ast(file, "'3.a' <= 5", &[]);
    run_ast(file, "[] <= []", &[]);
    run_ast(file, "[1, 2] <= [2, 3]", &[]);
    run_ast(file, "(1, 'b') <= (1, 'a')", &[]);
    run_ast(file, "(1, 'a') <= (1, 'b')", &[]);
    run_ast(file, "(1, 'a') <= (2, 'a')", &[]);
    run_ast(file, "parse_json('null') <= parse_json('null')", &[]);
    run_ast(file, "to_interval('29 days')<=to_interval('1 month')", &[]);
    run_ast(
        file,
        "to_timestamp(-315360000000000)<=to_timestamp(-100)",
        &[],
    );
    run_ast(
        file,
        "to_timestamp(-315360000000000)<=to_timestamp(-315360000000000)",
        &[],
    );
    run_ast(
        file,
        "to_timestamp_tz('2021-12-20 17:01:01.000000 +0800')<=to_timestamp_tz('2021-12-20 17:01:01.000000 +0800')",
        &[],
    );
    run_ast(
        file,
        "to_timestamp_tz('2021-12-20 17:01:01.000000 +0800')<=to_timestamp_tz('2021-12-20 17:01:01.000000 +0700')",
        &[],
    );
    run_ast(
        file,
        "to_timestamp_tz('2021-12-20 16:01:01.000000 +0800')<=to_timestamp_tz('2021-12-20 17:01:01.000000 +0800')",
        &[],
    );
    let table = [
        (
            "lhs",
            StringType::from_data(vec![
                r#""databend""#,
                r#"{"k":"v","a":"b"}"#,
                r#"[1,2,3,["a","b","c"]]"#,
            ]),
        ),
        (
            "rhs",
            StringType::from_data(vec![
                r#""databend""#,
                r#"{"k":"a","a":"d"}"#,
                r#"[0,2,3,["a","b","c"]]"#,
            ]),
        ),
    ];
    run_ast(file, "parse_json(lhs) <= parse_json(rhs)", &table);
    run_ast(file, "lhs <= rhs", &table);
}

fn test_gt(file: &mut impl Write) {
    run_ast(file, "'3'>'2'", &[]);
    run_ast(file, "1>2", &[]);
    run_ast(file, "1.2>1.1", &[]);
    run_ast(file, "2.222>2.11", &[]);
    run_ast(file, "true > true", &[]);
    run_ast(file, "true > null", &[]);
    run_ast(file, "true > false", &[]);
    run_ast(file, "10 > '10'", &[]);
    run_ast(file, "'3.1' > 3", &[]);
    run_ast(file, "'3.a' > 5", &[]);
    run_ast(file, "[] > []", &[]);
    run_ast(file, "[1, 2] > [2, 3]", &[]);
    run_ast(file, "(1, 'b') > (1, 'a')", &[]);
    run_ast(file, "(1, 'a') > (1, 'b')", &[]);
    run_ast(file, "(1, 'a') > (2, 'a')", &[]);
    run_ast(file, "to_interval('29 days')>to_interval('1 month')", &[]);
    run_ast(
        file,
        "to_timestamp(-315360000000000)>to_timestamp(-100)",
        &[],
    );
    run_ast(
        file,
        "to_timestamp(-315360000000000)>to_timestamp(-315360000000000)",
        &[],
    );
    run_ast(
        file,
        "to_timestamp_tz('2021-12-20 17:01:01.000000 +0800')>to_timestamp_tz('2021-12-20 17:01:01.000000 +0900')",
        &[],
    );
    run_ast(
        file,
        "to_timestamp_tz('2021-12-20 18:01:01.000000 +0800')>to_timestamp_tz('2021-12-20 17:01:01.000000 +0800')",
        &[],
    );
    run_ast(
        file,
        r#"parse_json('{"k":"v","a":"b"}') > parse_json('{"k":"v","a":"d"}')"#,
        &[],
    );
    let table = [
        (
            "lhs",
            StringType::from_data(vec![
                r#"null"#,
                r#"true"#,
                r#"9223372036854775807"#,
                r#"-32768"#,
                r#"1234.5678"#,
            ]),
        ),
        (
            "rhs",
            StringType::from_data(vec![
                r#"null"#,
                r#"true"#,
                r#"9223372036854775806"#,
                r#"-32768"#,
                r#"1234.5678"#,
            ]),
        ),
    ];
    run_ast(file, "parse_json(lhs) > parse_json(rhs)", &table);
    run_ast(file, "lhs > rhs", &table);
    let table = [("col", StringType::from_data(vec![r#"bcd"#, r#"efg"#]))];
    run_ast(file, "col > 'efg'", &table);
}

fn test_gte(file: &mut impl Write) {
    run_ast(file, "'2'>='1'", &[]);
    run_ast(file, "1>=2", &[]);
    run_ast(file, "1.1>=1.1", &[]);
    run_ast(file, "true >= true", &[]);
    run_ast(file, "true >= null", &[]);
    run_ast(file, "true >= false", &[]);
    run_ast(file, "10 >= '10'", &[]);
    run_ast(file, "'3.1' >= 3", &[]);
    run_ast(file, "'3.a' >= 5", &[]);
    run_ast(file, "[] >= []", &[]);
    run_ast(file, "[1, 2] >= [2, 3]", &[]);
    run_ast(file, "(1, 'b') >= (1, 'a')", &[]);
    run_ast(file, "(1, 'a') >= (1, 'b')", &[]);
    run_ast(file, "(1, 'a') >= (2, 'a')", &[]);
    run_ast(file, "to_interval('29 days')>=to_interval('1 month')", &[]);
    run_ast(
        file,
        "to_timestamp(-315360000000000)>=to_timestamp(-100)",
        &[],
    );
    run_ast(
        file,
        "to_timestamp(-315360000000000)>=to_timestamp(-315360000000000)",
        &[],
    );
    run_ast(
        file,
        "to_timestamp_tz('2021-12-20 17:01:01.000000 +0800')>=to_timestamp_tz('2021-12-20 17:01:01.000000 +0800')",
        &[],
    );
    run_ast(
        file,
        "to_timestamp_tz('2021-12-20 17:01:01.000000 +0800')>=to_timestamp_tz('2021-12-20 17:01:01.000000 +0900')",
        &[],
    );
    run_ast(
        file,
        "to_timestamp_tz('2021-12-20 18:01:01.000000 +0800')>=to_timestamp_tz('2021-12-20 17:01:01.000000 +0800')",
        &[],
    );
    run_ast(file, "parse_json('1.912e2') >= parse_json('1.912e2')", &[]);
    let table = [
        (
            "lhs",
            StringType::from_data(vec![
                r#"9223372036854775807"#,
                r#"-32768"#,
                r#"1234.5678"#,
                r#"1.912e2"#,
                r#""\\\"abc\\\"""#,
                r#"{"k":"v","a":"b"}"#,
                r#"[1,2,3,["a","b","d"]]"#,
            ]),
        ),
        (
            "rhs",
            StringType::from_data(vec![
                r#"9223372036854775806"#,
                r#"-32768"#,
                r#"1234.5678"#,
                r#"1.912e2"#,
                r#""\\\"abc\\\"""#,
                r#"{"k":"v","a":"d"}"#,
                r#"[1,2,3,["a","b","c"]]"#,
            ]),
        ),
    ];
    run_ast(file, "parse_json(lhs) >= parse_json(rhs)", &table);
    run_ast(file, "lhs >= rhs", &table);
}

#[test]
fn test_like_filter_operand_order() -> databend_common_exception::Result<()> {
    let values = vec![
        Some(""),
        Some("%"),
        Some("_"),
        Some("abc"),
        None,
        Some("a%"),
    ];
    let column = StringType::from_opt_data(values.clone());
    let block = DataBlock::new_from_columns(vec![column.clone()]);
    let cases: &[(&str, &[usize])] = &[
        ("'' LIKE s", &[0, 1]),
        ("is_true('' LIKE s)", &[0, 1]),
        ("NOT ('' LIKE s)", &[2, 3, 5]),
        ("'a' LIKE s", &[1, 2, 5]),
        ("NOT ('a' LIKE s)", &[0, 3]),
        ("s LIKE ''", &[0]),
        ("NOT (s LIKE '')", &[1, 2, 3, 5]),
        ("s LIKE '%'", &[0, 1, 2, 3, 5]),
        ("NOT (s LIKE '%')", &[]),
        ("'' LIKE s OR s IS NULL", &[0, 1, 4]),
        ("NOT ('' LIKE s OR s IS NULL)", &[2, 3, 5]),
        ("'' LIKE s AND s LIKE '%'", &[0, 1]),
        ("NOT ('' LIKE s AND s LIKE '%')", &[2, 3, 5]),
    ];

    for (sql, expected_indices) in cases {
        let raw_expr = super::parser::parse_raw_expr(
            &format!("is_true({sql})"),
            &[("s", column.data_type())],
            &BUILTIN_FUNCTIONS,
        );
        let expr = type_check::check(raw_expr, &BUILTIN_FUNCTIONS)?;
        let (expr, _) = ConstantFolder::fold(
            Cow::Owned(expr),
            &FunctionContext::default(),
            &BUILTIN_FUNCTIONS,
        );
        // Exercise both selector and evaluator paths against hand-computed results.
        for enable_selector in [true, false] {
            let mut executor = FilterExecutor::new(
                expr.clone().into_owned(),
                FunctionContext {
                    enable_selector_executor: enable_selector,
                    ..Default::default()
                },
                block.num_rows(),
                None,
                &BUILTIN_FUNCTIONS,
                true,
            );
            let actual = executor.filter(block.clone())?;
            let expected =
                StringType::from_opt_data(expected_indices.iter().map(|&idx| values[idx]));
            assert_eq!(actual.num_rows(), expected_indices.len(), "{sql}");
            assert_eq!(
                actual.get_by_offset(0).as_column().unwrap(),
                &expected,
                "{sql}, enable_selector={enable_selector}"
            );
        }
    }
    Ok(())
}

#[test]
fn test_empty_string_filter() -> databend_common_exception::Result<()> {
    let values = vec![
        Some(""),
        Some("a"),
        None,
        Some("a value longer than twelve bytes"),
        Some("\0"),
        Some(""),
    ];
    let column = StringType::from_opt_data(values.clone());
    let block = DataBlock::new_from_columns(vec![column.clone()]);
    let cases: &[(&str, &[usize])] = &[
        ("s = ''", &[0, 5]),
        ("s <> ''", &[1, 3, 4]),
        ("s > ''", &[1, 3, 4]),
        ("s <= ''", &[0, 5]),
        ("s >= ''", &[0, 1, 3, 4, 5]),
        ("s < ''", &[]),
        ("'' = s", &[0, 5]),
        ("'' < s", &[1, 3, 4]),
        ("'' >= s", &[0, 5]),
        ("NOT (s <> '')", &[0, 5]),
        ("s <> '' AND s <> 'a'", &[3, 4]),
        ("s = 'a' OR s = ''", &[0, 1, 5]),
        ("s <> 'a' AND s <> ''", &[3, 4]),
    ];

    for (sql, expected_indices) in cases {
        let raw_expr = super::parser::parse_raw_expr(
            &format!("is_true({sql})"),
            &[("s", column.data_type())],
            &BUILTIN_FUNCTIONS,
        );
        let expr = type_check::check(raw_expr, &BUILTIN_FUNCTIONS)?;
        let (expr, _) = ConstantFolder::fold(
            Cow::Owned(expr),
            &FunctionContext::default(),
            &BUILTIN_FUNCTIONS,
        );
        for enable_selector in [true, false] {
            let mut executor = FilterExecutor::new(
                expr.clone().into_owned(),
                FunctionContext {
                    enable_selector_executor: enable_selector,
                    ..Default::default()
                },
                block.num_rows(),
                None,
                &BUILTIN_FUNCTIONS,
                true,
            );
            let actual = executor.filter(block.clone())?;
            let expected =
                StringType::from_opt_data(expected_indices.iter().map(|&idx| values[idx]));
            assert_eq!(
                actual.get_by_offset(0).as_column().unwrap(),
                &expected,
                "{sql}, enable_selector={enable_selector}"
            );
        }
    }
    Ok(())
}

// typos:off
fn test_like(file: &mut impl Write) {
    run_ast(file, "'1' like '2'", &[]);
    run_ast(file, "'hello\n' like 'h%'", &[]);
    run_ast(file, "'h\n' like 'h_'", &[]);
    run_ast(file, r#"'%' like '\%'"#, &[]);
    run_ast(file, r#"'v%xx' like '_\%%'"#, &[]);
    run_ast(file, r#""like"('alpha_beta', 'alpha$_beta', '$')"#, &[]);
    run_ast(file, r#""like"('alphaXbeta', 'alpha$_beta', '$')"#, &[]);

    let columns = [(
        "lhs",
        StringType::from_data(vec!["abc", "abd", "abe", "abf"]),
    )];
    run_ast(file, "lhs like 'a%'", &columns);
    run_ast(file, "lhs like 'b%'", &columns);
    run_ast(file, "lhs like 'ab%'", &columns);
    run_ast(file, "lhs like 'c'", &columns);

    let columns = [
        (
            "lhs",
            StringType::from_data(vec!["abc", "abd", "abe", "abf"]),
        ),
        ("rhs", StringType::from_data(vec!["a%", "_b_", "abe", "a"])),
    ];
    run_ast(file, "lhs like rhs", &columns);

    let columns = [
        ("lhs", StringType::from_data(vec!["x", "", "x"])),
        ("rhs", StringType::from_data(vec!["", "", "%"])),
    ];
    run_ast(file, "lhs like rhs", &columns);

    run_ast(file, "parse_json('\"hello\"') like 'h%'", &[]);
    run_ast(file, "parse_json('{\"abc\":1,\"def\":22}') like '%e%'", &[]);
    run_ast(
        file,
        "parse_json('{\"k1\":\"abc\",\"k2\":\"def\"}') like '%e%'",
        &[],
    );
    run_ast(
        file,
        r#"parse_json('{"name":"alpha_beta"}') like 'alpha\_beta'"#,
        &[],
    );
    run_ast(
        file,
        r#"parse_json('["alpha_beta_tail"]') like 'alpha\_beta%'"#,
        &[],
    );
    run_ast(
        file,
        r#"parse_json('{"name":"head_alpha_beta"}') like '%alpha\_beta'"#,
        &[],
    );
    run_ast(
        file,
        r#""like"(parse_json('{"name":"alpha_beta"}'), 'alpha$_beta', '$')"#,
        &[],
    );
    run_ast(
        file,
        r#"parse_json('{"name":"alphabeta"}') like 'alphabeta'"#,
        &[],
    );

    let columns = [(
        "lhs",
        StringType::from_data(vec!["\"abc\"", "{\"abd\":12}", "[\"abe\",\"abf\"]"]),
    )];
    run_ast(file, "parse_json(lhs) like 'a%'", &columns);
    run_ast(file, "parse_json(lhs) like '%ab%'", &columns);

    run_ast(file, r#""ilike"('Databend', 'data%')"#, &[]);
    run_ast(file, r#""ilike"('ab', 'aA%', 'A')"#, &[]);
    run_ast(file, r#""ilike"('a%', 'aA%', 'A')"#, &[]);
    run_ast(file, r#""ilike_any"('ab', ('z%', 'aA%'), 'A')"#, &[]);
    let columns = [
        ("lhs", StringType::from_data(vec!["ab", "a%"])),
        ("rhs", StringType::from_data(vec!["aA%", "aA%"])),
    ];
    run_ast(file, r#""ilike"(lhs, rhs, 'A')"#, &columns);

    let columns = [
        (
            "cond",
            BooleanType::from_data(vec![true, false, true, false, true, false]),
        ),
        (
            "lhs",
            StringType::from_data_with_validity(
                vec!["alpha", "", "beta", "zeta", "", "omega"],
                vec![true, false, true, true, false, true],
            ),
        ),
    ];
    run_ast(file, "if(cond, lhs like '%', not(lhs like '%'))", &columns);
    run_ast(
        file,
        "not(if(cond, lhs like '%', not(lhs like '%')))",
        &columns,
    );
    run_ast(
        file,
        "is_true(if(cond, lhs like '%', not(lhs like '%')))",
        &columns,
    );
    run_ast(
        file,
        // The SQL binder lowers COALESCE(nullable, fallback) to this guarded form.
        "if(is_not_null(if(cond, lhs like '%', not(lhs like '%'))), \
         assume_not_null(if(cond, lhs like '%', not(lhs like '%'))), false)",
        &columns,
    );
    run_ast(
        file,
        "if(cond, if(is_not_null(lhs like '%'), assume_not_null(lhs like '%'), false), \
         is_true(not(lhs like '%')))",
        &columns,
    );
}

fn test_regexp(file: &mut impl Write) {
    let columns = [
        (
            "lhs",
            StringType::from_data(vec!["abc", "abd", "abe", "abf", "abc", ""]),
        ),
        (
            "rhs",
            StringType::from_data(vec!["^a", "^b", "abe", "a", "", ""]),
        ),
    ];

    run_ast(file, "lhs regexp rhs", &columns);
    run_ast(file, "lhs rlike rhs", &columns);
}
// typos:on

fn test_decimal(file: &mut impl Write) {
    run_ast(file, "92233720368547758000000 > 5::decimal(38,37)", &[]);
    run_ast(file, "92233720368547758000000 < 5::decimal(38,37)", &[]);
    run_ast(file, "92233720368547758000000 >= 5::decimal(38,37)", &[]);
    run_ast(file, "92233720368547758000000 <= 5::decimal(38,37)", &[]);
    run_ast(file, "92233720368547758000000 = 5::decimal(38,37)", &[]);
    run_ast(file, "92233720368547758000000 != 5::decimal(38,37)", &[]);

    run_ast(file, "5000::decimal(4,0) > 5::decimal(38,37)", &[]);
    run_ast(file, "5000::decimal(4,0) < 5::decimal(38,37)", &[]);
    run_ast(file, "5000::decimal(4,0) >= 5::decimal(38,37)", &[]);
    run_ast(file, "5000::decimal(4,0) <= 5::decimal(38,37)", &[]);
    run_ast(file, "5000::decimal(4,0) = 5::decimal(38,37)", &[]);
    run_ast(file, "5000::decimal(4,0) != 5::decimal(38,37)", &[]);

    run_ast(file, "-5000::decimal(4,0) > -5::decimal(38,37)", &[]);
    run_ast(file, "-5000::decimal(4,0) < -5::decimal(38,37)", &[]);
    run_ast(file, "-5000::decimal(4,0) >= -5::decimal(38,37)", &[]);
    run_ast(file, "-5000::decimal(4,0) <= -5::decimal(38,37)", &[]);
    run_ast(file, "-5000::decimal(4,0) = -5::decimal(38,37)", &[]);
    run_ast(file, "-5000::decimal(4,0) != -5::decimal(38,37)", &[]);

    run_ast(file, "5000::decimal(4,0) > 5000::decimal(38,34)", &[]);
    run_ast(file, "5000::decimal(4,0) < 5000::decimal(38,34)", &[]);
    run_ast(file, "5000::decimal(4,0) >= 5000::decimal(38,34)", &[]);
    run_ast(file, "5000::decimal(4,0) <= 5000::decimal(38,34)", &[]);
    run_ast(file, "5000::decimal(4,0) = 5000::decimal(38,34)", &[]);
    run_ast(file, "5000::decimal(4,0) != 5000::decimal(38,34)", &[]);

    let data_a = vec![0i128, 1, -1, 123456789, -987654321, 1];
    let data_b = vec![
        i256::zero(),
        2.into(),
        (-2).into(),
        123456780.into(),
        (-987654320).into(),
        10.into(),
    ];
    let decimals = &[
        (
            "a",
            Decimal128Type::from_data_with_size(&data_a, Some(DecimalSize::new_unchecked(10, 2))),
        ),
        (
            "b",
            Decimal256Type::from_data_with_size(&data_b, Some(DecimalSize::new_unchecked(10, 2))),
        ),
        (
            "c",
            Decimal256Type::from_data_with_size(&data_b, Some(DecimalSize::new_unchecked(10, 3))),
        ),
    ];
    run_ast(file, "a > b", decimals);
    run_ast(file, "a < b", decimals);
    run_ast(file, "a >= b", decimals);
    run_ast(file, "a <= b", decimals);
    run_ast(file, "a = b", decimals);
    run_ast(file, "a != b", decimals);

    run_ast(file, "b > a", decimals);
    run_ast(file, "b < a", decimals);
    run_ast(file, "b >= a", decimals);
    run_ast(file, "b <= a", decimals);
    run_ast(file, "b = a", decimals);
    run_ast(file, "b != a", decimals);

    run_ast(file, "a > c", decimals);
    run_ast(file, "a < c", decimals);
    run_ast(file, "a >= c", decimals);
    run_ast(file, "a <= c", decimals);
    run_ast(file, "a = c", decimals);
    run_ast(file, "a != c", decimals);
}

fn test_binary(file: &mut impl Write) {
    // Scalar comparisons including empty bytes, unsigned byte ordering (0x7f < 0x80 < 0xff),
    // NULL propagation, and implicit String -> Binary auto-cast.
    for expr in [
        "from_hex('61') = from_hex('61')",
        "from_hex('61') = from_hex('62')",
        "from_hex('61') != from_hex('62')",
        "from_hex('61') != from_hex('61')",
        "from_hex('') < from_hex('00')",
        "from_hex('') <= from_hex('')",
        "from_hex('7f') < from_hex('80')",
        "from_hex('80') < from_hex('ff')",
        "from_hex('ff') > from_hex('80')",
        "from_hex('6162') > from_hex('61')",
        "from_hex('6162') >= from_hex('6162')",
        "from_hex('61') = null",
        "null = from_hex('61')",
        "from_hex('61') = 'a'",
        "'a' = from_hex('61')",
    ] {
        run_ast(file, expr, &[]);
    }

    let columns = &[
        (
            "lhs",
            BinaryType::from_data(vec![
                b"".as_slice(),
                &[0x00],
                &[0x7f],
                &[0x80],
                &[0xff],
                b"ab1",
            ]),
        ),
        (
            "rhs",
            BinaryType::from_data(vec![
                b"".as_slice(),
                b"".as_slice(),
                &[0x80],
                &[0x7f],
                &[0xff],
                b"ab2",
            ]),
        ),
        (
            "lhs_null",
            BinaryType::from_opt_data(vec![
                Some(b"a".as_slice()),
                Some(&[0xff]),
                None,
                None,
                Some(b"".as_slice()),
                Some(&[0x00, 0x80]),
            ]),
        ),
        (
            "rhs_null",
            BinaryType::from_opt_data(vec![
                Some(b"a".as_slice()),
                None,
                Some(&[0xff]),
                None,
                Some(&[0x00]),
                Some(&[0x00, 0x80]),
            ]),
        ),
    ];

    for expr in [
        "lhs = rhs",
        "lhs != rhs",
        "lhs < rhs",
        "lhs <= rhs",
        "lhs > rhs",
        "lhs >= rhs",
        "lhs = from_hex('80')",
        "from_hex('80') < lhs",
        "lhs_null = rhs_null",
        "lhs_null != rhs_null",
        "lhs_null < rhs_null",
        "lhs_null <= rhs_null",
        "lhs_null > rhs_null",
        "lhs_null >= rhs_null",
        "lhs_null = from_hex('61')",
    ] {
        run_ast(file, expr, columns);
    }
}
