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

use std::io::Write;

use databend_common_expression::ContextDep;
use databend_common_expression::ContextDeps;
use databend_common_expression::EvaluationStability;
use databend_common_expression::Expr;
use databend_common_expression::FromData;
use databend_common_expression::type_check;
use databend_common_expression::types::BooleanType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::Float32Type;
use databend_common_expression::types::Float64Type;
use databend_common_expression::types::Int64Type;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::StringType;
use databend_common_expression::types::UInt8Type;
use databend_common_expression::types::UInt16Type;
use databend_common_functions::BUILTIN_FUNCTIONS;
use goldenfile::Mint;

use super::parser;
use super::run_ast;

#[test]
fn test_evaluation_stability() {
    use EvaluationStability::*;

    let registry = &BUILTIN_FUNCTIONS;
    let columns = [
        ("seed", DataType::Number(NumberDataType::UInt64)),
        ("ts", DataType::Timestamp),
    ];
    let clock = QueryStable(ContextDeps::EMPTY);
    let date = QueryStable(ContextDep::CurrentDate | ContextDep::Timezone);
    for (sql, stability, deterministic, context_dependent) in [
        ("abs(seed)", Repeatable, true, false),
        ("rand()", Volatile, false, false),
        ("rand(seed)", Volatile, false, false),
        ("uuid()", Volatile, false, false),
        ("current_timestamp()", clock, false, true),
        ("today()", date, false, true),
        ("age(ts)", clock, false, true),
        ("age(ts, ts)", clock, false, true),
        ("to_hour(ts)", Repeatable, true, true),
        ("running_difference(seed::BIGINT)", Repeatable, false, false),
    ] {
        let raw_expr = parser::parse_raw_expr(sql, &columns, registry);
        let expr = type_check::check(raw_expr, registry).unwrap();
        let Expr::FunctionCall(call) = &expr else {
            panic!("expected a function call: {sql}");
        };
        let property = registry
            .get_property(&call.function.signature.name)
            .unwrap();
        assert_eq!(property.evaluation_stability(), stability, "{sql}");
        assert_eq!(expr.is_deterministic(registry), deterministic, "{sql}");
        assert_eq!(
            registry.is_context_dependent(&call.id),
            context_dependent,
            "{sql}"
        );
    }
}

#[test]
fn test_other() {
    let mut mint = Mint::new("tests/it/scalars/testdata");
    let file = &mut mint.new_goldenfile("other.txt").unwrap();

    test_run_diff(file);
    test_humanize(file);
    test_typeof(file);
    test_ignore(file);
    test_assume_not_null(file);
    test_sanitize_nullable(file);
    test_inet_aton(file);
    test_try_inet_aton(file);
    test_inet_ntoa(file);
    test_try_inet_ntoa(file);
}

#[test]
fn test_is_topk_count_candidate() {
    let mut mint = Mint::new("tests/it/scalars/testdata");
    let file = &mut mint.new_goldenfile("topk_count.txt").unwrap();

    let columns = &[
        (
            "a",
            Int64Type::from_data_with_validity(vec![3, 4, 0, 5], vec![true, true, false, true]),
        ),
        (
            "s",
            StringType::from_data_with_validity(vec!["ab", "cd", ""], vec![true, true, false]),
        ),
    ];
    // NULL and an encoded `None` keep every row.
    run_ast(file, "is_topk_count_candidate(NULL, a)", &columns[..1]);
    run_ast(
        file,
        "is_topk_count_candidate(from_hex('00'), a)",
        &columns[..1],
    );
    // The candidates 3 and 5 keep their rows and the NULL rows.
    run_ast(
        file,
        "is_topk_count_candidate(from_hex('010200000003000000000000000500000000000000'), a)",
        &columns[..1],
    );
    run_ast(
        file,
        "is_topk_count_candidate(from_hex('0100000000'), 5::Int64)",
        &[],
    );
    // The candidate 'ab'.
    run_ast(
        file,
        "is_topk_count_candidate(from_hex('0101000000020000006162'), s)",
        &columns[1..],
    );
}

#[test]
fn test_num_to_char() {
    let mut mint = Mint::new("tests/it/scalars/testdata");
    let file = &mut mint.new_goldenfile("num_to_char.txt").unwrap();

    for column in [
        Int64Type::from_data(vec![-12, 0, 34]),
        Float32Type::from_data(vec![-12.5, 0.0, 34.25]),
        Float64Type::from_data(vec![-12.5, 0.0, 34.25]),
    ] {
        let columns = &[
            ("n", column),
            ("a", Int64Type::from_data(vec![1, 0, 1])),
            (
                "fmt",
                StringType::from_data(vec!["FM999.00", "FM000", "FM999.0"]),
            ),
            (
                "bad_fmt",
                StringType::from_data(vec!["FM999.00", "9.9.9", "FM999.0"]),
            ),
            (
                "null_fmt",
                StringType::from_data_with_validity(vec!["FM999.00", "9.9.9", "FM999.0"], vec![
                    true, false, true,
                ]),
            ),
        ];
        for expr in [
            "to_char(n, 'FM999.00')",
            "to_string(n, 'FM999.00')",
            "to_char(n, fmt)",
            "to_char(n, '9.9.9')",
            "to_char(n, bad_fmt)",
            "to_char(n, null_fmt)",
            "to_char(n, NULL)",
            "if(a = 0, 'skipped', to_char(n, bad_fmt))",
            "if(a >= 0, 'skipped', to_char(n, '9.9.9'))",
            "if(a = 0, 'skipped', to_char(n, '9.9.9'))",
        ] {
            run_ast(file, expr, columns);
        }
    }

    for column in [
        Int64Type::from_data_with_validity(vec![-12, 0, 34], vec![true, false, true]),
        Float32Type::from_data_with_validity(vec![-12.5, 0.0, 34.25], vec![true, false, true]),
        Float64Type::from_data_with_validity(vec![-12.5, 0.0, 34.25], vec![true, false, true]),
    ] {
        let columns = &[("n", column), ("a", Int64Type::from_data(vec![1, 0, 1]))];
        run_ast(file, "to_char(n, 'FM999.00')", columns);
        // The only selected row is NULL: the cached parse error must not escape.
        run_ast(file, "if(a = 1, 'skipped', to_char(n, '9.9.9'))", columns);
        run_ast(file, "to_char(if(a >= 0, NULL, n), '9.9.9')", columns);
    }

    for ty in ["Int64", "Float32", "Float64"] {
        run_ast(file, format!("to_char(12::{ty}, 'FM999.00')"), &[]);
        run_ast(file, format!("to_char(12::{ty}, fmt)"), &[(
            "fmt",
            StringType::from_data(vec!["FM999.00", "FM000", "FM999.0"]),
        )]);
        run_ast(file, format!("to_char(NULL::Nullable({ty}), '9.9.9')"), &[]);
        run_ast(
            file,
            format!("if(a >= 0, 'skipped', to_char(12::{ty}, '9.9.9'))"),
            &[("a", Int64Type::from_data(vec![1, 0, 1]))],
        );
    }
}

fn test_run_diff(file: &mut impl Write) {
    run_ast(file, "running_difference(-1)", &[]);
    run_ast(file, "running_difference(0.2)", &[]);
    run_ast(file, "running_difference(to_datetime(10000))", &[]);
    run_ast(file, "running_difference(to_date(10000))", &[]);
    run_ast(file, "running_difference(a)", &[(
        "a",
        UInt16Type::from_data(vec![224u16, 384, 512]),
    )]);
    run_ast(file, "running_difference(a)", &[(
        "a",
        Float64Type::from_data(vec![37.617673, 38.617673, 39.617673]),
    )]);
}

fn test_humanize(file: &mut impl Write) {
    run_ast(file, "humanize_size(100)", &[]);
    run_ast(file, "humanize_size(1024.33)", &[]);
    run_ast(file, "humanize_number(100)", &[]);
    run_ast(file, "humanize_number(1024.33)", &[]);
}

fn test_typeof(file: &mut impl Write) {
    run_ast(file, "typeof(humanize_size(100))", &[]);
    run_ast(file, "typeof(a)", &[(
        "a",
        Float64Type::from_data(vec![37.617673, 38.617673, 39.617673]),
    )]);
}

fn test_ignore(file: &mut impl Write) {
    run_ast(file, "typeof(ignore(100))", &[]);
    run_ast(file, "ignore(100)", &[]);
    run_ast(file, "ignore(100, 'str')", &[]);
}

fn test_assume_not_null(file: &mut impl Write) {
    run_ast(file, "assume_not_null(a2)", &[(
        "a2",
        UInt8Type::from_data_with_validity(vec![1u8, 2, 3], vec![true, true, false]),
    )]);
}

fn test_sanitize_nullable(file: &mut impl Write) {
    run_ast(file, "__sanitize_nullable(a)", &[(
        "a",
        StringType::from_data_with_validity(
            vec!["shown", "hidden, longer than an inlined view"],
            vec![true, false],
        ),
    )]);
    // The rows outside the validity of the call hold the masked value when the policy returns
    // its first branch for all the rows the outer `if` selects.
    let columns = [
        ("id", UInt8Type::from_data(vec![1u8, 2, 3, 4])),
        (
            "visible",
            BooleanType::from_data(vec![true, false, true, false]),
        ),
        (
            "secret",
            StringType::from_data(vec![
                "shown, longer than an inlined view",
                "hidden, longer than an inlined view",
                "short",
                "hidden",
            ]),
        ),
    ];
    run_ast(
        file,
        "assume_not_null(if(id % 2 = 1, __sanitize_nullable(if(visible, secret, NULL)), NULL))",
        &columns,
    );
    run_ast(
        file,
        "assume_not_null(if(id % 2 = 1, __sanitize_nullable(if(visible, secret, '***')), NULL))",
        &columns,
    );
}

fn test_inet_aton(file: &mut impl Write) {
    run_ast(file, "inet_aton('1.2.3.4')", &[]);
}

fn test_try_inet_aton(file: &mut impl Write) {
    run_ast(file, "try_inet_aton('10.0.5.9000')", &[]);
    run_ast(file, "try_inet_aton('10.0.5.9')", &[]);
}

fn test_inet_ntoa(file: &mut impl Write) {
    run_ast(file, "inet_ntoa(16909060)", &[]);
}

fn test_try_inet_ntoa(file: &mut impl Write) {
    run_ast(file, "try_inet_ntoa(121211111111111)", &[]);
}
