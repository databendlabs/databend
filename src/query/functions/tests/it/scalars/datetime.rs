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

use std::borrow::Cow;
use std::io::Write;

use chrono::DateTime;
use chrono::NaiveDate;
use chrono::Utc;
use chrono_tz::Tz;
use databend_common_expression::Domain;
use databend_common_expression::FromData;
use databend_common_expression::FunctionContext;
use databend_common_expression::types::NumberDomain;
use databend_common_expression::types::date::DATE_MAX;
use databend_common_expression::types::date::DATE_MIN;
use databend_common_expression::types::nullable::NullableDomain;
use databend_common_expression::types::number::SimpleDomain;
use databend_common_expression::types::string::StringDomain;
use databend_common_expression::types::*;
use databend_common_expression::utils::auto_detect_datetime::auto_detect_date;
use databend_common_expression::utils::auto_detect_datetime::auto_detect_timestamp;
use databend_common_expression::utils::auto_detect_datetime::auto_detect_timestamp_tz;
use databend_common_expression::utils::auto_detect_datetime::parse_epoch_str;
use databend_common_functions::BUILTIN_FUNCTIONS;
use goldenfile::Mint;

use super::TestContext;
use super::run_ast;
use super::run_ast_with_context;

#[test]
fn test_datetime() {
    let mut mint = Mint::new("tests/it/scalars/testdata");
    let file = &mut mint.new_goldenfile("datetime.txt").unwrap();

    test_to_timestamp(file);
    test_to_date(file);
    test_date_add_subtract(file);
    test_timestamp_add_subtract(file);
    test_string_time_add_subtract(file);
    test_date_date_add_sub(file);
    test_timestamp_date_add_sub(file);
    test_date_arith(file);
    test_timestamp_arith(file);
    test_date_domain_overflow(file);
    test_to_number(file);
    test_clock_fields_in_timezones(file);
    test_rounder_functions(file);
    test_date_date_diff(file);
    test_current_time(file);
    test_date_from_parts(file);
    test_timestamp_from_parts(file);
    test_timezone_argument(file);
}

fn test_to_timestamp(file: &mut impl Write) {
    run_ast(file, "to_timestamp(-30610224000000001)", &[]);
    run_ast(file, "to_timestamp(-315360000000000)", &[]);
    run_ast(file, "to_timestamp(-315360000000)", &[]);
    run_ast(file, "to_timestamp(-100)", &[]);
    run_ast(file, "to_timestamp(-0)", &[]);
    run_ast(file, "to_timestamp(0)", &[]);
    run_ast(file, "to_timestamp(100)", &[]);
    run_ast(file, "to_timestamp(315360000000)", &[]);
    run_ast(file, "to_timestamp('2023-01-11')", &[]);
    run_ast(file, "to_timestamp('2023-01-11')::int64::timestamp", &[]);
    run_ast(file, "to_timestamp(315360000000000)", &[]);
    run_ast(file, "to_timestamp(253402300800000000)", &[]);
    run_ast(file, "to_timestamp(a)", &[(
        "a",
        Int64Type::from_data(vec![
            -315360000000000i64,
            315360000000,
            -100,
            0,
            100,
            315360000000,
            315360000000000,
        ]),
    )]);

    run_ast(file, "to_timestamp(a) > '2020-01-01'", &[(
        "a",
        Int64Type::from_data(vec![i64::MIN, i64::MAX]),
    )]);

    run_ast(file, "to_timestamp(b)", &[(
        "b",
        StringType::from_data(vec!["2020-01-01", "2020-01-02", "2020-01-03", "2029-01-01"]),
    )]);

    // Both numeric overloads retain clamp-to-MIN, including TRY. Include valid
    // interior values so endpoint clamping cannot hide their domains.
    let inputs = [(
        "n",
        Int64Type::from_data(vec![
            i64::MIN,
            timestamp::TIMESTAMP_MIN - 1,
            timestamp::TIMESTAMP_MIN,
            0,
            timestamp::TIMESTAMP_MAX,
            timestamp::TIMESTAMP_MAX + 1,
            i64::MAX,
        ]),
    )];
    for expression in [
        "to_timestamp(n)",
        "to_timestamp(n, 6)",
        "to_timestamp(n, 0)",
        "try_to_timestamp(n)",
        "try_to_timestamp(n, 6)",
        "try_to_timestamp(n, 0)",
    ] {
        run_ast(file, expression, &inputs);
    }
    let inputs = [(
        "s",
        StringType::from_data(vec![
            "0000-12-31 00:00:00.000000 +0000",
            "0001-01-01 00:00:00.000000 +1400",
            "+10000-01-01 07:59:59.999999 +0800",
        ]),
    )];
    for expression in [
        "to_timestamp(s)::string::timestamp = to_timestamp(s)",
        "to_timestamp(s, '%Y-%m-%d %H:%M:%S%.f %z') = to_timestamp(s)",
        "to_timestamp_tz(to_timestamp_tz(s)::string) = to_timestamp_tz(s)",
    ] {
        run_ast(file, expression, &inputs);
    }
}

#[test]
fn test_string_to_timestamp_domain() {
    use std::collections::HashMap;

    use databend_common_expression::ConstantFolder;
    use databend_common_expression::expr::ColumnRef;
    use databend_common_expression::expr::Expr;
    use databend_common_expression::type_check::check_function;

    let expr = check_function(
        None,
        "to_timestamp",
        &[],
        vec![Expr::ColumnRef(ColumnRef {
            span: None,
            id: 0,
            data_type: DataType::String,
            display_name: "a".to_string(),
        })],
        &BUILTIN_FUNCTIONS,
    )
    .unwrap();

    for (min, max) in [
        // An interior value, "2024-01-01 23:00:00", exceeds both parsed endpoints.
        ("2024-01-01 00:00:00", Some("2024-01-01T01:00:00")),
        // Offsets can also reverse the ordering of parsed timestamps.
        (
            "2024-01-01 00:00:00-12:00",
            Some("2024-01-01 01:00:00+14:00"),
        ),
        // Valid endpoints do not imply that all interior strings can be parsed.
        ("2024-01-01", Some("2024-01-03")),
        // Truncated and unbounded statistics must not yield timestamp bounds.
        ("2024-01-01", Some("2024-01-03 00:0�")),
        ("2024-01-01", None),
    ] {
        let input = HashMap::from([(
            0,
            Domain::String(StringDomain {
                min: min.to_string(),
                max: max.map(str::to_string),
            }),
        )]);
        let (folded, domain) = ConstantFolder::fold_with_domain(
            Cow::Borrowed(&expr),
            &input,
            &FunctionContext::default(),
            &BUILTIN_FUNCTIONS,
        );
        assert_eq!(domain, None, "{min:?}..{max:?} may fail to parse");
        assert!(!matches!(folded.as_ref(), Expr::Constant(_)));
    }
}

fn test_to_date(file: &mut impl Write) {
    run_ast(file, "to_date(-354286)", &[]);
    run_ast(file, "to_date(-354285)", &[]);
    run_ast(file, "to_date(-100)", &[]);
    run_ast(file, "to_date(-0)", &[]);
    run_ast(file, "to_date(0)", &[]);
    run_ast(file, "to_date('2023-01-11')", &[]);
    run_ast(file, "to_int32(to_date('2023-01-11'))::date", &[]);
    run_ast(file, "to_date(100)", &[]);
    run_ast(file, "to_date(2932896)", &[]);
    run_ast(file, "to_date(2932897)", &[]);
    run_ast(file, "to_date(a)", &[(
        "a",
        Int32Type::from_data(vec![-354285, -100, 0, 100, DATE_MAX]),
    )]);
    run_ast(file, "to_date(b)", &[(
        "b",
        StringType::from_data(vec!["2020-01-01", "2020-01-02", "2020-01-03", "2029-01-01"]),
    )]);
}

fn test_date_add_subtract(file: &mut impl Write) {
    run_ast(file, "add_years(to_date(0), 10000)", &[]); // failed
    run_ast(file, "add_years(to_date(0), 100)", &[]);
    run_ast(file, "add_months(to_date(0), 100)", &[]);
    run_ast(file, "add_days(to_date(0), 100)", &[]);
    run_ast(file, "add(to_date(0), 100)", &[]);
    run_ast(file, "add(to_date(0), 10000000)", &[]);
    run_ast(file, "subtract_years(to_date(0), 100)", &[]);
    run_ast(file, "subtract_quarters(to_date(0), 100)", &[]);
    run_ast(file, "subtract_months(to_date(0), 100)", &[]);
    run_ast(file, "subtract_days(to_date(0), 100)", &[]);
    run_ast(file, "subtract(to_date(0), 100)", &[]);
    run_ast(file, "subtract(to_date(0), 10000000)", &[]);
    run_ast(file, "add_years(a, b)", &[
        ("a", DateType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "add_quarters(a, b)", &[
        ("a", DateType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "add_months(a, b)", &[
        ("a", DateType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "add_days(a, b)", &[
        ("a", DateType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "subtract_years(a, b)", &[
        ("a", DateType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "subtract_quarters(a, b)", &[
        ("a", DateType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "subtract_months(a, b)", &[
        ("a", DateType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "subtract_days(a, b)", &[
        ("a", DateType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
}

fn test_timestamp_add_subtract(file: &mut impl Write) {
    run_ast(file, "add_years(to_timestamp(0), 10000)", &[]); // failed
    run_ast(file, "add_years(to_timestamp(0), 100)", &[]);
    run_ast(file, "add_quarters(to_timestamp(0), 100)", &[]);
    run_ast(file, "add_months(to_timestamp(0), 100)", &[]);
    run_ast(file, "add_days(to_timestamp(0), 100)", &[]);
    run_ast(file, "add_hours(to_timestamp(0), 100)", &[]);
    run_ast(file, "add_minutes(to_timestamp(0), 100)", &[]);
    run_ast(file, "add_seconds(to_timestamp(0), 100)", &[]);
    run_ast(file, "add(to_timestamp(0), 100000000000000)", &[]);
    run_ast(file, "add(to_timestamp(0), 1000000000000000000)", &[]);
    run_ast(file, "subtract_years(to_timestamp(0), 100)", &[]);
    run_ast(file, "subtract_quarters(to_timestamp(0), 100)", &[]);
    run_ast(file, "subtract_months(to_timestamp(0), 100)", &[]);
    run_ast(file, "subtract_days(to_timestamp(0), 100)", &[]);
    run_ast(file, "subtract_hours(to_timestamp(0), 100)", &[]);
    run_ast(file, "subtract_minutes(to_timestamp(0), 100)", &[]);
    run_ast(file, "subtract_seconds(to_timestamp(0), 100)", &[]);
    run_ast(file, "subtract(to_timestamp(0), 100000000000000)", &[]);
    run_ast(file, "subtract(to_timestamp(0), 1000000000000000000)", &[]);
    run_ast(file, "add_years(a, b)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "add_quarters(a, b)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "add_months(a, b)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "add_days(a, b)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "add_hours(a, b)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "add_minutes(a, b)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "add_seconds(a, b)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "subtract_years(a, b)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "subtract_quarters(a, b)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "subtract_months(a, b)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "subtract_days(a, b)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "subtract_hours(a, b)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "subtract_minutes(a, b)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "subtract_seconds(a, b)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
}

// String inputs for hour/minute/second arithmetic must resolve to the Timestamp
// overload so the time component is preserved. Day-based arithmetic keeps the
// Date overload, since its semantics are whole days.
fn test_string_time_add_subtract(file: &mut impl Write) {
    run_ast(file, "add_hours('2026-09-26 08:34:00', 1)", &[]);
    run_ast(file, "add_minutes('2026-09-26 08:34:00', 1)", &[]);
    run_ast(file, "add_seconds('2026-09-26 08:34:00', 1)", &[]);
    run_ast(file, "subtract_hours('2026-09-26 08:34:00', 1)", &[]);
    run_ast(file, "subtract_minutes('2026-09-26 08:34:00', 1)", &[]);
    run_ast(file, "subtract_seconds('2026-09-26 08:34:00', 1)", &[]);
    run_ast(file, "subtract_minutes('2026-09-26', 5)", &[]);
    run_ast(file, "add_days('2026-09-26 08:34:00', 1)", &[]);
    run_ast(file, "add_hours(a, b)", &[
        (
            "a",
            StringType::from_data(vec!["2026-09-26 08:34:00", "2026-09-26"]),
        ),
        ("b", Int32Type::from_data(vec![1, 2])),
    ]);
    run_ast(file, "subtract_seconds(a, b)", &[
        (
            "a",
            StringType::from_data(vec!["2026-09-26 08:34:00", "2026-09-26"]),
        ),
        ("b", Int32Type::from_data(vec![1, 2])),
    ]);
}

fn test_date_date_add_sub(file: &mut impl Write) {
    run_ast(file, "date_add(year, 10000, to_date(0))", &[]); // failed
    run_ast(file, "date_add(year, 100, to_date(0))", &[]);
    run_ast(file, "date_add(quarter, 100, to_date(0))", &[]);
    run_ast(file, "date_add(month, 100, to_date(0))", &[]);
    run_ast(file, "date_add(day, 100, to_date(0))", &[]);
    run_ast(file, "date_sub(year, 100, to_date(0))", &[]);
    run_ast(file, "date_sub(quarter, 100, to_date(0))", &[]);
    run_ast(file, "date_sub(month, 100, to_date(0))", &[]);
    run_ast(file, "date_sub(day, 100, to_date(0))", &[]);
    run_ast(file, "date_add(year, b, a)", &[
        ("a", DateType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "date_add(quarter, b, a)", &[
        ("a", DateType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "date_add(month, b, a)", &[
        ("a", DateType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "date_add(day, b, a)", &[
        ("a", DateType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "date_sub(year, b, a)", &[
        ("a", DateType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "date_sub(quarter, b, a)", &[
        ("a", DateType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "date_sub(month, b, a)", &[
        ("a", DateType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "date_sub(day, b, a)", &[
        ("a", DateType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
}

fn test_timestamp_date_add_sub(file: &mut impl Write) {
    run_ast(file, "date_add(year, 10000, to_timestamp(0))", &[]); // failed
    run_ast(file, "date_add(year, 100, to_timestamp(0))", &[]);
    run_ast(file, "date_add(quarter, 100, to_timestamp(0))", &[]);
    run_ast(file, "date_add(month, 100, to_timestamp(0))", &[]);
    run_ast(file, "date_add(day, 100, to_timestamp(0))", &[]);
    run_ast(file, "date_add(hour, 100, to_timestamp(0))", &[]);
    run_ast(file, "date_add(minute, 100, to_timestamp(0))", &[]);
    run_ast(file, "date_add(second, 100, to_timestamp(0))", &[]);
    run_ast(file, "date_sub(year, 100, to_timestamp(0))", &[]);
    run_ast(file, "date_sub(quarter, 100, to_timestamp(0))", &[]);
    run_ast(file, "date_sub(month, 100, to_timestamp(0))", &[]);
    run_ast(file, "date_sub(day, 100, to_timestamp(0))", &[]);
    run_ast(file, "date_sub(hour, 100, to_timestamp(0))", &[]);
    run_ast(file, "date_sub(minute, 100, to_timestamp(0))", &[]);
    run_ast(file, "date_sub(second, 100, to_timestamp(0))", &[]);
    run_ast(file, "date_add(year, b, a)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "date_add(quarter, b, a)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "date_add(month, b, a)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "date_add(day, b, a)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "date_add(hour, b, a)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "date_add(minute, b, a)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "date_add(second, b, a)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "date_sub(year, b, a)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "date_sub(quarter, b, a)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "date_sub(month, b, a)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "date_sub(day, b, a)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "date_sub(hour, b, a)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "date_sub(minute, b, a)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "date_sub(second, b, a)", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
}

fn test_date_arith(file: &mut impl Write) {
    run_ast(file, "to_date(0) + interval 10000 year", &[]); // failed
    run_ast(file, "to_date(0) + interval 100 year", &[]);
    run_ast(file, "to_date(0) + interval 100 quarter", &[]);
    run_ast(file, "to_date(0) + interval 100 month", &[]);
    run_ast(file, "to_date(0) + interval 100 day", &[]);
    run_ast(file, "to_date(0) - interval 100 year", &[]);
    run_ast(file, "to_date(0) - interval 100 quarter", &[]);
    run_ast(file, "to_date(0) - interval 100 month", &[]);
    run_ast(file, "to_date(0) - interval 100 day", &[]);
    run_ast(file, "a + interval b year", &[
        ("a", DateType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "a + interval b quarter", &[
        ("a", DateType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "a + interval b month", &[
        ("a", DateType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "a + interval b day", &[
        ("a", DateType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "a - interval b year", &[
        ("a", DateType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "a - interval b quarter", &[
        ("a", DateType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "a - interval b month", &[
        ("a", DateType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "a - interval b day", &[
        ("a", DateType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
}

fn test_timestamp_arith(file: &mut impl Write) {
    run_ast(file, "to_timestamp(0) + interval 10000 year", &[]); // failed
    run_ast(file, "to_timestamp(0) + interval 100 year", &[]);
    run_ast(file, "to_timestamp(0) + interval 100 quarter", &[]);
    run_ast(file, "to_timestamp(0) + interval 100 month", &[]);
    run_ast(file, "to_timestamp(0) + interval 100 day", &[]);
    run_ast(file, "to_timestamp(0) + interval 100 hour", &[]);
    run_ast(file, "to_timestamp(0) + interval 100 minute", &[]);
    run_ast(file, "to_timestamp(0) + interval 100 second", &[]);
    run_ast(file, "to_timestamp(0) - interval 100 year", &[]);
    run_ast(file, "to_timestamp(0) - interval 100 quarter", &[]);
    run_ast(file, "to_timestamp(0) - interval 100 month", &[]);
    run_ast(file, "to_timestamp(0) - interval 100 day", &[]);
    run_ast(file, "to_timestamp(0) - interval 100 hour", &[]);
    run_ast(file, "to_timestamp(0) - interval 100 minute", &[]);
    run_ast(file, "to_timestamp(0) - interval 100 second", &[]);
    run_ast(file, "a + interval b year", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "a + interval b quarter", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "a + interval b month", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "a + interval b day", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "a + interval b hour", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "a + interval b minute", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "a + interval b second", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "a - interval b year", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "a - interval b quarter", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "a - interval b month", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "a - interval b day", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "a - interval b hour", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "a - interval b minute", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
    run_ast(file, "a - interval b second", &[
        ("a", TimestampType::from_data(vec![-100, 0, 100])),
        ("b", Int32Type::from_data(vec![1, 2, 3])),
    ]);
}

// Regression test for issue #20134: date/timestamp domain calculation with overflow
fn test_date_domain_overflow(file: &mut impl Write) {
    // Date plus: domain crosses upper valid date range
    run_ast_with_context(file, "a + b", TestContext {
        entries: &[
            ("a", DateType::from_data(vec![1, 1, 1]).into()),
            ("b", Int64Type::from_data(vec![-1, 0, 2147483647]).into()),
        ],
        input_domains: Some(&[
            ("a", Domain::Date(SimpleDomain { min: 1, max: 1 })),
            (
                "b",
                Domain::Number(NumberDomain::Int64(SimpleDomain {
                    min: -1,
                    max: 2147483647,
                })),
            ),
        ]),
        func_ctx: FunctionContext::default(),
        strict_eval: true,
    });

    // Date plus: domain entirely above valid range
    run_ast_with_context(file, "a + b", TestContext {
        entries: &[
            ("a", DateType::from_data(vec![100]).into()),
            (
                "b",
                Int64Type::from_data(vec![i64::from(DATE_MAX) + 1]).into(),
            ),
        ],
        input_domains: Some(&[
            ("a", Domain::Date(SimpleDomain { min: 100, max: 100 })),
            (
                "b",
                Domain::Number(NumberDomain::Int64(SimpleDomain {
                    min: i64::from(DATE_MAX) + 1,
                    max: i64::from(DATE_MAX) + 1,
                })),
            ),
        ]),
        func_ctx: FunctionContext::default(),
        strict_eval: true,
    });

    // Date minus: domain crosses lower valid date range
    run_ast_with_context(file, "a - b", TestContext {
        entries: &[
            ("a", DateType::from_data(vec![0, 0, 0]).into()),
            ("b", Int64Type::from_data(vec![-1, 0, 2147483647]).into()),
        ],
        input_domains: Some(&[
            ("a", Domain::Date(SimpleDomain { min: 0, max: 0 })),
            (
                "b",
                Domain::Number(NumberDomain::Int64(SimpleDomain {
                    min: -1,
                    max: 2147483647,
                })),
            ),
        ]),
        func_ctx: FunctionContext::default(),
        strict_eval: true,
    });

    // Timestamp plus: domain crosses upper valid range
    run_ast_with_context(file, "a + b", TestContext {
        entries: &[
            ("a", TimestampType::from_data(vec![0, 0, 0]).into()),
            ("b", Int64Type::from_data(vec![-1, 0, i64::MAX]).into()),
        ],
        input_domains: Some(&[
            ("a", Domain::Timestamp(SimpleDomain { min: 0, max: 0 })),
            (
                "b",
                Domain::Number(NumberDomain::Int64(SimpleDomain {
                    min: -1,
                    max: i64::MAX,
                })),
            ),
        ]),
        func_ctx: FunctionContext::default(),
        strict_eval: true,
    });

    // Timestamp minus: domain crosses lower valid range
    run_ast_with_context(file, "a - b", TestContext {
        entries: &[
            ("a", TimestampType::from_data(vec![0, 0, 0]).into()),
            ("b", Int64Type::from_data(vec![-1, 0, i64::MAX]).into()),
        ],
        input_domains: Some(&[
            ("a", Domain::Timestamp(SimpleDomain { min: 0, max: 0 })),
            (
                "b",
                Domain::Number(NumberDomain::Int64(SimpleDomain {
                    min: -1,
                    max: i64::MAX,
                })),
            ),
        ]),
        func_ctx: FunctionContext::default(),
        strict_eval: true,
    });

    // Date plus: domain includes integer underflow, even though the row is valid.
    run_ast_with_context(file, "a + b", TestContext {
        entries: &[
            ("a", DateType::from_data(vec![DATE_MIN]).into()),
            ("b", Int64Type::from_data(vec![-DATE_MIN as _]).into()),
        ],
        input_domains: Some(&[
            (
                "a",
                Domain::Date(SimpleDomain {
                    min: DATE_MIN,
                    max: DATE_MIN,
                }),
            ),
            (
                "b",
                Domain::Number(NumberDomain::Int64(SimpleDomain {
                    min: i64::MIN,
                    max: 719162,
                })),
            ),
        ]),
        func_ctx: FunctionContext::default(),
        strict_eval: true,
    });

    // Date minus: domain includes integer underflow, even though the row is valid.
    run_ast_with_context(file, "a - b", TestContext {
        entries: &[
            ("a", DateType::from_data(vec![DATE_MIN]).into()),
            ("b", Int64Type::from_data(vec![0]).into()),
        ],
        input_domains: Some(&[
            (
                "a",
                Domain::Date(SimpleDomain {
                    min: DATE_MIN,
                    max: DATE_MIN,
                }),
            ),
            (
                "b",
                Domain::Number(NumberDomain::Int64(SimpleDomain {
                    min: 0,
                    max: i64::MAX,
                })),
            ),
        ]),
        func_ctx: FunctionContext::default(),
        strict_eval: true,
    });
}

fn test_to_number(file: &mut impl Write) {
    // date
    run_ast(file, "to_yyyymm(to_date(18875))", &[]);
    run_ast(file, "to_yyyymmdd(to_date(18875))", &[]);
    run_ast(file, "to_yyyymmddhhmmss(to_date(18875))", &[]);
    run_ast(file, "to_year(to_date(18875))", &[]);
    run_ast(file, "to_quarter(to_date(18875))", &[]);
    run_ast(file, "to_month(to_date(18875))", &[]);
    run_ast(file, "to_day_of_year(to_date(18875))", &[]);
    run_ast(file, "to_day_of_month(to_date(18875))", &[]);
    run_ast(file, "to_day_of_week(to_date(18875))", &[]);
    run_ast(file, "to_week_of_year(to_date(18875))", &[]);
    run_ast(file, "to_yyyymm(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN, -100, 0, 100, DATE_MAX]),
    )]);
    run_ast(file, "to_yyyymmdd(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN, -100, 0, 100, DATE_MAX]),
    )]);
    run_ast(file, "to_yyyymmddhhmmss(a)", &[(
        "a",
        DateType::from_data(vec![-100, 0, 100]),
    )]);
    run_ast(file, "to_year(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN, -100, 0, 100, DATE_MAX]),
    )]);
    run_ast(file, "to_iso_year(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN, -100, 0, 100, DATE_MAX]),
    )]);
    run_ast(file, "to_quarter(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN, -100, 0, 100, DATE_MAX]),
    )]);
    run_ast(file, "to_month(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN, -100, 0, 100, DATE_MAX]),
    )]);
    run_ast(file, "to_day_of_year(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN, -100, 0, 100, DATE_MAX]),
    )]);
    run_ast(file, "to_day_of_month(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN, -100, 0, 100, DATE_MAX]),
    )]);
    run_ast(file, "to_day_of_week(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN, -100, 0, 100, DATE_MAX]),
    )]);
    run_ast(file, "dayofweek(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN, -100, 0, 100, DATE_MAX]),
    )]);
    run_ast(file, "yearweek(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN, -100, 0, 100, DATE_MAX]),
    )]);
    run_ast(file, "millennium(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN, -100, 0, 100, DATE_MAX]),
    )]);
    let millennium_days = [999, 1000, 1001, 1999, 2000, 2001].map(|year| {
        NaiveDate::from_ymd_opt(year, 1, 1)
            .unwrap()
            .signed_duration_since(NaiveDate::from_ymd_opt(1970, 1, 1).unwrap())
            .num_days() as i32
    });
    run_ast(file, "millennium(a)", &[(
        "a",
        DateType::from_data(millennium_days.to_vec()),
    )]);
    run_ast(file, "millennium(a)", &[(
        "a",
        TimestampType::from_data(
            millennium_days
                .map(|days| days as i64 * 86_400_000_000)
                .to_vec(),
        ),
    )]);
    run_ast(file, "to_week_of_year(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN, -100, 0, 100, DATE_MAX]),
    )]);

    // timestamp
    run_ast(file, "to_yyyymm(to_timestamp(1630812366))", &[]);
    run_ast(file, "to_yyyymmdd(to_timestamp(1630812366))", &[]);
    run_ast(file, "to_yyyymmddhhmmss(to_timestamp(1630812366))", &[]);
    run_ast(file, "to_year(to_timestamp(1630812366))", &[]);
    run_ast(file, "to_quarter(to_timestamp(1630812366))", &[]);
    run_ast(file, "to_month(to_timestamp(1630812366))", &[]);
    run_ast(file, "to_day_of_year(to_timestamp(1630812366))", &[]);
    run_ast(file, "to_day_of_month(to_timestamp(1630812366))", &[]);
    run_ast(file, "to_day_of_week(to_timestamp(1630812366))", &[]);
    run_ast(file, "to_week_of_year(to_timestamp(1630812366))", &[]);
    run_ast(file, "to_hour(to_timestamp(1630812366))", &[]);
    run_ast(file, "to_minute(to_timestamp(1630812366))", &[]);
    run_ast(file, "to_second(to_timestamp(1630812366))", &[]);
    run_ast(file, "to_yyyymm(a)", &[(
        "a",
        TimestampType::from_data(vec![-100, 0, 100]),
    )]);
    run_ast(file, "to_yyyymmdd(a)", &[(
        "a",
        TimestampType::from_data(vec![-100, 0, 100]),
    )]);
    run_ast(file, "to_yyyymmddhhmmss(a)", &[(
        "a",
        TimestampType::from_data(vec![-100, 0, 100]),
    )]);
    run_ast(file, "to_year(a)", &[(
        "a",
        TimestampType::from_data(vec![-100, 0, 100]),
    )]);
    run_ast(file, "to_quarter(a)", &[(
        "a",
        TimestampType::from_data(vec![-100, 0, 100]),
    )]);
    run_ast(file, "to_month(a)", &[(
        "a",
        TimestampType::from_data(vec![-100, 0, 100]),
    )]);
    run_ast(file, "to_day_of_year(a)", &[(
        "a",
        TimestampType::from_data(vec![-100, 0, 100]),
    )]);
    run_ast(file, "to_day_of_month(a)", &[(
        "a",
        TimestampType::from_data(vec![-100, 0, 100]),
    )]);
    run_ast(file, "to_day_of_week(a)", &[(
        "a",
        TimestampType::from_data(vec![-100, 0, 100]),
    )]);
    run_ast(file, "to_week_of_year(a)", &[(
        "a",
        TimestampType::from_data(vec![-100, 0, 100]),
    )]);
    run_ast(file, "to_hour(a)", &[(
        "a",
        TimestampType::from_data(vec![-100, 0, 100]),
    )]);
    run_ast(file, "to_minute(a)", &[(
        "a",
        TimestampType::from_data(vec![-100, 0, 100]),
    )]);
    run_ast(file, "to_second(a)", &[(
        "a",
        TimestampType::from_data(vec![-100, 0, 100]),
    )]);
    run_ast(file, "to_unix_timestamp(a)", &[(
        "a",
        TimestampType::from_data(vec![-1_000_001, -1, 0, 1, 1_000_001]),
    )]);
}

/// `to_hour`, `to_minute` and `to_second` of columns with one UTC offset, computed from the
/// offset, and of columns whose offset changes, resolved per row.
fn test_clock_fields_in_timezones(file: &mut impl Write) {
    const S: i64 = 1_000_000;
    let columns = [
        // Asia/Kathmandu: +05:45 throughout, and +05:30 before 1986.
        ("Asia/Kathmandu", vec![
            1_630_812_366 * S,
            1_630_812_366 * S + 59_999_999,
        ]),
        ("Asia/Kathmandu", vec![504_900_000 * S, 504_920_000 * S]),
        // America/St_Johns fell back at 2009-11-01T02:31Z: one segment, then across it.
        ("America/St_Johns", vec![
            1_257_044_400 * S,
            1_257_047_999 * S,
        ]),
        ("America/St_Johns", vec![
            1_257_040_800 * S,
            1_257_044_400 * S,
        ]),
        ("UTC", vec![-100, 0, 100, -86_400 * S - 1]),
    ];
    for (tz, values) in columns {
        let ctx = FunctionContext {
            tz: tz.parse::<Tz>().unwrap(),
            ..FunctionContext::default()
        };
        let mut validity = vec![true; values.len()];
        validity[0] = false;
        let entries = [
            ("a", TimestampType::from_data(values.clone()).into()),
            (
                "n",
                TimestampType::from_data_with_validity(values, validity).into(),
            ),
        ];
        for func in ["to_hour", "to_minute", "to_second"] {
            for arg in ["a", "n"] {
                run_ast_with_context(file, format!("{func}({arg})"), TestContext {
                    entries: &entries,
                    func_ctx: ctx.clone(),
                    ..TestContext::default()
                });
            }
        }
    }
}

fn test_rounder_functions(file: &mut impl Write) {
    run_ast(file, "to_monday(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN, -100, 0, 100, DATE_MAX]),
    )]);
    run_ast(file, "to_start_of_week(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN + 7, -100, 0, 100, DATE_MAX]),
    )]);
    run_ast(file, "to_start_of_month(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN, -100, 0, 100, DATE_MAX]),
    )]);
    run_ast(file, "to_start_of_quarter(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN, -100, 0, 100, DATE_MAX]),
    )]);
    run_ast(file, "to_start_of_year(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN, -100, 0, 100, DATE_MAX]),
    )]);
    run_ast(file, "to_start_of_iso_year(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN, -100, 0, 100, DATE_MAX]),
    )]);
    run_ast(file, "to_last_of_week(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN, -100, 0, 100, DATE_MAX - 7]),
    )]);
    run_ast(file, "to_last_of_month(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN, -100, 0, 100, DATE_MAX]),
    )]);
    run_ast(file, "to_last_of_quarter(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN, -100, 0, 100, DATE_MAX]),
    )]);
    run_ast(file, "to_last_of_year(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN, -100, 0, 100, DATE_MAX]),
    )]);
    run_ast(file, "to_previous_monday(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN, -100, 0, 100, DATE_MAX]),
    )]);
    run_ast(file, "to_next_monday(a)", &[(
        "a",
        DateType::from_data(vec![DATE_MIN, -100, 0, 100, DATE_MAX]),
    )]);

    run_ast(file, "to_start_of_second(to_timestamp(1630812366))", &[]);
    run_ast(file, "to_start_of_minute(to_timestamp(1630812366))", &[]);
    run_ast(
        file,
        "to_start_of_five_minutes(to_timestamp(1630812366))",
        &[],
    );
    run_ast(
        file,
        "to_start_of_ten_minutes(to_timestamp(1630812366))",
        &[],
    );
    run_ast(
        file,
        "to_start_of_fifteen_minutes(to_timestamp(1630812366))",
        &[],
    );
    run_ast(file, "to_start_of_hour(to_timestamp(1630812366))", &[]);
    run_ast(file, "to_start_of_day(to_timestamp(1630812366))", &[]);
    run_ast(file, "to_start_of_day(order_time)", &[(
        "order_time",
        TimestampType::from_data(vec![0, 86_400_000_001]),
    )]);
    run_ast(file, "time_slot(to_timestamp(1630812366))", &[]);
    run_ast(file, "to_monday(to_timestamp(1630812366))", &[]);
    run_ast(file, "to_start_of_week(to_timestamp(1630812366))", &[]);
    run_ast(file, "to_start_of_week(to_timestamp(1630812366))", &[]);
    run_ast(file, "to_start_of_week(to_timestamp(1630812366), 1)", &[]);
    run_ast(file, "to_start_of_month(to_timestamp(1630812366))", &[]);
    run_ast(file, "to_start_of_quarter(to_timestamp(1630812366))", &[]);
    run_ast(file, "to_start_of_year(to_timestamp(1630812366))", &[]);
    run_ast(file, "to_start_of_iso_year(to_timestamp(1630812366))", &[]);

    run_ast(file, "date_trunc(year, to_timestamp(1630812366))", &[]);
    run_ast(file, "date_trunc(quarter, to_timestamp(1630812366))", &[]);
    run_ast(file, "date_trunc(month, to_timestamp(1630812366))", &[]);
    run_ast(file, "date_trunc(day, to_timestamp(1630812366))", &[]);
    run_ast(file, "date_trunc(hour, to_timestamp(1630812366))", &[]);
    run_ast(file, "date_trunc(minute, to_timestamp(1630812366))", &[]);
    run_ast(file, "date_trunc(second, to_timestamp(1630812366))", &[]);

    run_ast(file, "last_day(to_timestamp(1630812366), year)", &[]);
    run_ast(file, "last_day(to_timestamp(1630812366), quarter)", &[]);
    run_ast(file, "last_day(to_timestamp(1630812366), month)", &[]);
    run_ast(file, "last_day(to_timestamp(1630812366), week)", &[]);

    run_ast(file, "previous_day(to_timestamp(1630812366), monday)", &[]);
    run_ast(file, "previous_day(to_timestamp(1630812366), tuesday)", &[]);
    run_ast(
        file,
        "previous_day(to_timestamp(1630812366), wednesday)",
        &[],
    );
    run_ast(file, "previous_day(to_timestamp(1630812366), thursday)", &[
    ]);
    run_ast(file, "previous_day(to_timestamp(1630812366), friday)", &[]);
    run_ast(file, "previous_day(to_timestamp(1630812366), saturday)", &[
    ]);
    run_ast(file, "previous_day(to_timestamp(1630812366), sunday)", &[]);

    run_ast(file, "next_day(to_timestamp(1630812366), monday)", &[]);
    run_ast(file, "next_day(to_timestamp(1630812366), tuesday)", &[]);
    run_ast(file, "next_day(to_timestamp(1630812366), wednesday)", &[]);
    run_ast(file, "next_day(to_timestamp(1630812366), thursday)", &[]);
    run_ast(file, "next_day(to_timestamp(1630812366), friday)", &[]);
    run_ast(file, "next_day(to_timestamp(1630812366), saturday)", &[]);
    run_ast(file, "next_day(to_timestamp(1630812366), sunday)", &[]);
}

fn test_date_date_diff(file: &mut impl Write) {
    run_ast(file, "date_diff(year, to_date(0), to_date(10000))", &[]);
    run_ast(file, "date_diff(year, to_date(10000), to_date(0))", &[]);
    run_ast(
        file,
        "date_diff(year, to_date('2000-01-01'), to_date('2024-12-31'))",
        &[],
    );
    run_ast(
        file,
        "date_diff(year, to_date('2023-12-31'), to_date('2024-01-01'))",
        &[],
    );
    run_ast(
        file,
        "date_diff(year, to_date('2024-01-01'), to_date('2023-12-31'))",
        &[],
    );
    run_ast(
        file,
        "date_diff(year, to_timestamp('2023-11-12 09:38:18.165575'), to_timestamp('2025-03-27 21:01:35.423179'))",
        &[],
    );
    run_ast(
        file,
        "date_diff(year, to_timestamp('2020-02-29 23:59:59.165575'), to_timestamp('2019-02-28 23:59:59.423179'))",
        &[],
    );
    run_ast(file, "date_diff(month, to_date(0), to_date(10000))", &[]);
    run_ast(file, "date_diff(month, to_date(10000), to_date(0))", &[]);
    run_ast(
        file,
        "date_diff(month, to_date('2000-01-01'), to_date('2024-12-31'))",
        &[],
    );
    run_ast(
        file,
        "date_diff(month, to_timestamp('2023-11-12 09:38:18.165575'), to_timestamp('2025-03-27 21:01:35.423179'))",
        &[],
    );
    run_ast(
        file,
        "date_diff(month, to_timestamp('2020-02-29 23:59:59.165575'), to_timestamp('2019-02-28 23:59:59.423179'))",
        &[],
    );
    run_ast(file, "date_diff(day, to_date(0), to_date(10000))", &[]);
    run_ast(file, "date_diff(day, to_date(10000), to_date(0))", &[]);
    run_ast(
        file,
        "date_diff(day, to_date('2000-01-01'), to_date('2024-12-31'))",
        &[],
    );
    run_ast(
        file,
        "date_diff(day, to_timestamp('2023-11-12 09:38:18.165575'), to_timestamp('2025-03-27 21:01:35.423179'))",
        &[],
    );
    run_ast(
        file,
        "date_diff(day, to_timestamp('2020-02-29 23:59:59.165575'), to_timestamp('2019-02-28 23:59:59.423179'))",
        &[],
    );
    run_ast(
        file,
        "date_diff(hour, to_timestamp('2023-11-12 09:38:18.165575'), to_timestamp('2025-03-27 21:01:35.423179'))",
        &[],
    );
    run_ast(
        file,
        "date_diff(hour, to_timestamp('2020-02-29 23:59:59.165575'), to_timestamp('2019-02-28 23:59:59.423179'))",
        &[],
    );
    run_ast(
        file,
        "date_diff(minute, to_timestamp('2023-11-12 09:38:18.165575'), to_timestamp('2025-03-27 21:01:35.423179'))",
        &[],
    );
    run_ast(
        file,
        "date_diff(minute, to_timestamp('2020-02-29 23:59:59.165575'), to_timestamp('2019-02-28 23:59:59.423179'))",
        &[],
    );
    run_ast(
        file,
        "date_diff(second, to_timestamp('2023-11-12 09:38:18.165575'), to_timestamp('2025-03-27 21:01:35.423179'))",
        &[],
    );
    run_ast(
        file,
        "date_diff(second, to_timestamp('2020-02-29 23:59:59.165575'), to_timestamp('2019-02-28 23:59:59.423179'))",
        &[],
    );
    run_ast(
        file,
        "date_diff(second, to_timestamp('2020-02-29 23:59:59'), to_timestamp('2019-02-28 23:59:59'))",
        &[],
    );
}

fn test_current_time(file: &mut impl Write) {
    let tz = Tz::UTC;
    let now = DateTime::parse_from_rfc3339("2024-02-03T04:05:06.789123Z")
        .unwrap()
        .with_timezone(&Utc);
    let func_ctx = FunctionContext {
        tz,
        now,
        ..FunctionContext::default()
    };
    let ctx = TestContext {
        func_ctx,
        ..TestContext::default()
    };

    run_ast_with_context(file, "typeof(current_time())", ctx.clone());
    run_ast_with_context(file, "current_time()", ctx.clone());
    run_ast_with_context(file, "current_time(3)", ctx.clone());
    run_ast_with_context(file, "current_time(10)", ctx);
}

fn test_date_from_parts(file: &mut impl Write) {
    // Basic date construction
    run_ast(file, "date_from_parts(1977, 8, 7)", &[]);
    // Alias
    run_ast(file, "datefromparts(2023, 1, 15)", &[]);
    // Day overflow: 100th day from Jan 1, 2010
    run_ast(file, "date_from_parts(2010, 1, 100)", &[]);
    // Month overflow: +24 months from Jan 2010
    run_ast(file, "date_from_parts(2010, 25, 1)", &[]);
    // Zero month: Dec of previous year
    run_ast(file, "date_from_parts(2004, 0, 1)", &[]);
    // Negative month: Nov of previous year
    run_ast(file, "date_from_parts(2004, -1, 1)", &[]);
    // Zero day: one day before 1st
    run_ast(file, "date_from_parts(2004, 2, 0)", &[]);
    // Negative day
    run_ast(file, "date_from_parts(2004, 2, -1)", &[]);
    // Both negative
    run_ast(file, "date_from_parts(2004, -1, -1)", &[]);
}

fn test_timestamp_from_parts(file: &mut impl Write) {
    // Basic 6-arg timestamp
    run_ast(file, "timestamp_from_parts(2013, 4, 5, 12, 0, 0)", &[]);
    // 7-arg with nanoseconds
    run_ast(
        file,
        "timestamp_from_parts(2013, 4, 5, 12, 0, 0, 987654321)",
        &[],
    );
    // Alias
    run_ast(file, "timestampfromparts(2013, 4, 5, 12, 0, 0)", &[]);
    // Negative seconds (overflow handling)
    run_ast(file, "timestamp_from_parts(2013, 4, 5, 12, 0, -3600)", &[]);
}

fn test_timezone_argument(file: &mut impl Write) {
    run_ast(file, "to_yyyymmdd(to_timestamp(0), 'UTC')", &[]);
    // An invalid time zone of a call on constants fails the whole call.
    run_ast(file, "to_yyyymmdd(to_timestamp(0), 'Mars/Base')", &[]);
    run_ast(file, "to_yyyymmdd(a, 'Mars/Base')", &[(
        "a",
        TimestampType::from_data(vec![0, 86_400_000_000]),
    )]);
    // A NULL timestamp skips its row, so its invalid time zone does not fail.
    run_ast(file, "to_yyyymmdd(a, tz)", &[
        (
            "a",
            TimestampType::from_data_with_validity(vec![0, 0, 86_400_000_000], vec![
                true, false, true,
            ]),
        ),
        (
            "tz",
            StringType::from_data(vec!["UTC", "Mars/Base", "Asia/Shanghai"]),
        ),
    ]);
    run_ast(file, "to_yyyymmdd(a, tz)", &[
        ("a", TimestampType::from_data(vec![0, 86_400_000_000])),
        ("tz", StringType::from_data(vec!["UTC", "Mars/Base"])),
    ]);
}

// ===================================================================
// Unit tests for AUTO datetime format detection
// ===================================================================

#[test]
fn test_auto_detect_date() {
    // DD-MON-YYYY
    assert_eq!(auto_detect_date("17-DEC-1980"), Some(4003));
    assert_eq!(auto_detect_date("01-JAN-2000"), Some(10957));

    // DD-MON-YYYY lowercase
    assert_eq!(auto_detect_date("17-dec-1980"), Some(4003));
    assert_eq!(auto_detect_date("01-jan-2000"), Some(10957));
    assert_eq!(auto_detect_date("29-feb-2024"), Some(19782));

    // MM/DD/YYYY
    assert_eq!(auto_detect_date("12/17/1980"), Some(4003));
    assert_eq!(auto_detect_date("3/05/2023"), Some(19421));

    // Leap year
    assert_eq!(auto_detect_date("29-FEB-2024"), Some(19782));
    assert_eq!(auto_detect_date("02/29/2024"), Some(19782));

    // Month > 12 rejected
    assert_eq!(auto_detect_date("13/01/2024"), None);

    // Numeric strings are no longer handled by auto_detect_date (caller's job)
    assert_eq!(auto_detect_date("57600"), None);
    assert_eq!(auto_detect_date("1487654321"), None);
    assert_eq!(auto_detect_date("-86400"), None);

    // Invalid
    assert_eq!(auto_detect_date("not-a-date"), None);
    assert_eq!(auto_detect_date(""), None);
}

#[test]
fn test_auto_detect_timestamp() {
    let tz = Tz::UTC;

    let detect = |value| auto_detect_timestamp(value, &tz).unwrap();

    // DD-MON-YYYY
    assert!(detect("17-DEC-1980 10:30:00").is_some());
    assert!(detect("01-JAN-2000 23:59:59.123456").is_some());

    // DD-MON-YYYY lowercase
    assert_eq!(
        detect("17-dec-1980 10:30:00"),
        detect("17-DEC-1980 10:30:00")
    );

    // MM/DD/YYYY
    assert!(detect("12/17/1980 10:30:00").is_some());
    assert!(detect("2/18/2008 02:36:48").is_some());
    assert!(detect("2/18/2008 02:36:48.123").is_some());

    // RFC 2822 (24h, with tz) — should convert +0200 to UTC
    let ts = detect("Thu, 21 Dec 2000 16:01:07 +0200").unwrap();
    let ts_no_tz = detect("Thu, 21 Dec 2000 14:01:07").unwrap();
    assert_eq!(ts, ts_no_tz); // 16:01:07+0200 == 14:01:07 UTC

    // RFC 2822 (24h, no tz)
    assert!(detect("Thu, 21 Dec 2000 16:01:07").is_some());
    assert!(detect("Thu, 21 Dec 2000 16:01:07.999").is_some());

    // RFC 2822 (12h AM/PM, with tz)
    let ts_12h = detect("Thu, 21 Dec 2000 04:01:07 PM +0200").unwrap();
    assert_eq!(ts_12h, ts); // same as 24h version

    // RFC 2822 (12h AM/PM, no tz)
    assert!(detect("Thu, 21 Dec 2000 04:01:07 PM").is_some());
    assert!(detect("Thu, 21 Dec 2000 11:30:00 AM").is_some());

    // AM/PM boundary: 12:00 AM = midnight, 12:00 PM = noon
    let midnight = detect("Thu, 21 Dec 2000 12:00:00 AM").unwrap();
    let noon = detect("Thu, 21 Dec 2000 12:00:00 PM").unwrap();
    let zero_h = detect("Thu, 21 Dec 2000 00:00:00").unwrap();
    let twelve_h = detect("Thu, 21 Dec 2000 12:00:00").unwrap();
    assert_eq!(midnight, zero_h);
    assert_eq!(noon, twelve_h);

    // Leap year
    assert!(detect("29-FEB-2024 12:00:00").is_some());
    assert!(detect("02/29/2024 12:00:00").is_some());

    // Unix date
    assert!(detect("Mon Jul 08 18:09:51 +0000 2013").is_some());

    // Epoch is no longer handled by auto_detect_timestamp (caller's job)
    assert_eq!(detect("1487654321"), None);
    assert_eq!(detect("1487654321321"), None);
    assert_eq!(detect("20240305"), None);
    assert_eq!(detect("-86400"), None);

    // Invalid
    assert_eq!(detect("not-a-timestamp"), None);
    assert_eq!(detect(""), None);
}

#[test]
fn test_auto_detect_timestamp_tz_unit() {
    let tz = Tz::UTC;

    // RFC 2822 with offset — offset should be preserved
    let ts_tz = auto_detect_timestamp_tz("Thu, 21 Dec 2000 16:01:07 +0200", &tz)
        .unwrap()
        .unwrap();
    assert_eq!(ts_tz.seconds_offset(), 7200); // +0200 = 7200s

    // No offset — should use session tz (UTC → 0)
    let ts_tz = auto_detect_timestamp_tz("17-DEC-1980 10:30:00", &tz)
        .unwrap()
        .unwrap();
    assert_eq!(ts_tz.seconds_offset(), 0);
}

#[test]
fn test_calendar_monotonicity_check() {
    // America/St_Johns fell back at 2009-11-01 00:01 NDT to 10-31 23:01 NST
    // (02:31 UTC): a range straddling that transition sees the wall clock
    // rewind across a day (and month) boundary.
    let st_johns = FunctionContext {
        tz: "America/St_Johns".parse::<Tz>().unwrap(),
        ..FunctionContext::default()
    };
    let utc = FunctionContext::default();

    // [2009-11-01T02:00Z, 2009-11-01T03:00Z] straddles the fallback.
    let crossing = Domain::Timestamp(SimpleDomain {
        min: 1_257_040_800_000_000,
        max: 1_257_044_400_000_000,
    });
    // [2009-11-01T03:00Z, 2009-11-01T04:00Z] lies inside one offset segment.
    let clear = Domain::Timestamp(SimpleDomain {
        min: 1_257_044_400_000_000,
        max: 1_257_048_000_000_000,
    });
    // Date inputs ignore the session time zone entirely.
    let dates = Domain::Date(SimpleDomain { min: 0, max: 20000 });
    // Nullable domains are judged by their non-null range.
    let nullable_crossing = Domain::Nullable(NullableDomain {
        has_null: true,
        value: Some(Box::new(crossing.clone())),
    });
    let nullable_clear = Domain::Nullable(NullableDomain {
        has_null: true,
        value: Some(Box::new(clear.clone())),
    });
    let all_null = Domain::Nullable(NullableDomain {
        has_null: true,
        value: None,
    });

    for name in [
        "to_start_of_day",
        "to_monday",
        "to_start_of_week",
        "to_start_of_month",
        "to_start_of_quarter",
        "to_start_of_year",
        "to_start_of_iso_year",
        "to_yyyymm",
        "to_yyyymmdd",
    ] {
        let property = BUILTIN_FUNCTIONS.get_property(name).unwrap();
        assert!(
            !property.monotonicity,
            "{name}: time-zone-sensitive monotonicity must not be a global flag"
        );
        let check = property
            .monotonicity_check
            .unwrap_or_else(|| panic!("{name}: expected a monotonicity check"));
        assert_eq!(check(&utc, std::slice::from_ref(&crossing)), Some(0));
        assert_eq!(
            check(&st_johns, std::slice::from_ref(&crossing)),
            None,
            "{name}: must fail open when the range crosses a DST fallback"
        );
        assert_eq!(check(&st_johns, std::slice::from_ref(&clear)), Some(0));
        assert_eq!(check(&st_johns, std::slice::from_ref(&dates)), Some(0));
        assert_eq!(
            check(&st_johns, std::slice::from_ref(&nullable_crossing)),
            None,
            "{name}: nullable wrapper must not bypass the transition check"
        );
        assert_eq!(
            check(&st_johns, std::slice::from_ref(&nullable_clear)),
            Some(0)
        );
        assert_eq!(
            check(&st_johns, std::slice::from_ref(&all_null)),
            Some(0),
            "{}: an all-NULL domain projects to one value",
            name
        );
    }

    // Sub-day rounders rebuild a local wall-clock time inside the day; every
    // DST fallback breaks them, so they expose no monotonicity at all.
    for name in [
        "to_start_of_second",
        "to_start_of_minute",
        "to_start_of_five_minutes",
        "to_start_of_ten_minutes",
        "to_start_of_fifteen_minutes",
        "to_start_of_hour",
    ] {
        let property = BUILTIN_FUNCTIONS.get_property(name).unwrap();
        assert!(
            !property.monotonicity && property.monotonicity_check.is_none(),
            "{name}: sub-day rounder must not be exposed as monotonic"
        );
    }
}

#[test]
fn test_calendar_domain_fails_open_across_tz_fallback() {
    use std::collections::HashMap;

    use databend_common_expression::ConstantFolder;
    use databend_common_expression::expr::ColumnRef;
    use databend_common_expression::expr::Expr;
    use databend_common_expression::type_check::check_function;

    let st_johns = FunctionContext {
        tz: "America/St_Johns".parse::<Tz>().unwrap(),
        ..FunctionContext::default()
    };
    let utc = FunctionContext::default();
    let crossing = Domain::Timestamp(SimpleDomain {
        min: 1_257_040_800_000_000, // 2009-11-01T02:00Z = 10-31 23:30 NDT
        max: 1_257_044_400_000_000, // 2009-11-01T03:00Z = 10-31 23:30 NST
    });

    for (name, return_type) in [
        // Exact `calc_domain`, guarded by the session time zone.
        ("to_yyyymmdd", DataType::Number(NumberDataType::UInt32)),
        // MayThrow calc_domain: exercises the fold's safe monotonic end-point
        // path, which consumes monotonicity_check.
        ("to_start_of_day", DataType::Timestamp),
    ] {
        let expr = check_function(
            None,
            name,
            &[],
            vec![Expr::ColumnRef(ColumnRef {
                span: None,
                id: 0,
                data_type: DataType::Timestamp,
                display_name: "ts".to_string(),
            })],
            &BUILTIN_FUNCTIONS,
        )
        .unwrap();
        let input = HashMap::from([(0, crossing.clone())]);

        // Both end points map to October 31, but the range internally touches
        // November 1: any domain narrower than `Full` would exclude reachable
        // outputs and let pruning drop live rows.
        let (_, domain) = ConstantFolder::fold_with_domain(
            Cow::Borrowed(&expr),
            &input,
            &st_johns,
            &BUILTIN_FUNCTIONS,
        );
        let expected_domain = if name == "to_start_of_day" {
            // Rounders can now throw at SQL boundaries. Without a safe
            // monotonic segment they must retain MayThrow, not just Full.
            None
        } else {
            Some(Domain::full(&return_type))
        };
        assert_eq!(domain, expected_domain, "{name}");

        // Under a fixed offset the same range is a single segment: the
        // projection collapses to one day and folds to a constant.
        let (folded, _) =
            ConstantFolder::fold_with_domain(Cow::Owned(expr), &input, &utc, &BUILTIN_FUNCTIONS);
        assert!(
            matches!(folded.as_ref(), Expr::Constant(_)),
            "{name}: expected constant fold under UTC, got {folded:?}"
        );
    }
}

#[test]
fn test_parse_epoch_str_unit() {
    // seconds
    assert_eq!(parse_epoch_str("1487654321"), Some(1_487_654_321_000_000));
    // milliseconds (> 31536000000)
    assert_eq!(
        parse_epoch_str("1487654321321"),
        Some(1_487_654_321_321_000)
    );
    // boundary: sec vs ms
    assert_eq!(parse_epoch_str("31535999999"), Some(31_535_999_999_000_000));
    assert_eq!(parse_epoch_str("31536000001"), Some(31_536_000_001_000));
    // negative
    assert_eq!(parse_epoch_str("-86400"), Some(-86_400_000_000));
    // not a number
    assert_eq!(parse_epoch_str("abc"), None);
    assert_eq!(parse_epoch_str(""), None);
}

#[test]
fn test_timezone_argument_functions() {
    use databend_common_expression::Constant;
    use databend_common_expression::Expr;
    use databend_common_expression::Scalar;
    use databend_common_expression::expr::ColumnRef;
    use databend_common_expression::type_check::check_function;
    use databend_common_functions::scalars::dt_func::TIMEZONE_ARGUMENT_FUNCTIONS;

    // Each listed function has an exact `(Timestamp, String)` overload that does not read
    // the session, so a partition key can name its time zone.
    let args = [
        Expr::ColumnRef(ColumnRef {
            span: None,
            id: 0,
            data_type: DataType::Timestamp,
            display_name: String::new(),
        }),
        Expr::Constant(Constant {
            span: None,
            scalar: Scalar::String("UTC".to_string()),
            data_type: DataType::String,
        }),
    ];
    for name in TIMEZONE_ARGUMENT_FUNCTIONS {
        let call = check_function(None, name, &[], args.to_vec(), &BUILTIN_FUNCTIONS)
            .unwrap_or_else(|err| panic!("{name}: {err}"))
            .into_function_call()
            .unwrap_or_else(|_| panic!("{name} is not a function call"));
        assert_eq!(
            call.function.signature.args_type,
            [DataType::Timestamp, DataType::String],
            "{name}"
        );
        assert!(!BUILTIN_FUNCTIONS.is_context_dependent(&call.id), "{name}");
    }
}

#[test]
fn test_timestamp_context_dependence() {
    use databend_common_expression::Expr;
    use databend_common_expression::expr::ColumnRef;
    use databend_common_expression::type_check::check_function;

    // Seconds since the epoch are read from UTC microseconds, while calendar fields are
    // read in the session time zone.
    for (name, context_dependent) in [
        ("to_unix_timestamp", false),
        ("epoch", false),
        ("to_yyyymm", true),
        ("to_hour", true),
    ] {
        for data_type in [DataType::Timestamp, DataType::Timestamp.wrap_nullable()] {
            let arg = Expr::ColumnRef(ColumnRef {
                span: None,
                id: 0,
                data_type: data_type.clone(),
                display_name: String::new(),
            });
            let call = check_function(None, name, &[], vec![arg], &BUILTIN_FUNCTIONS)
                .unwrap_or_else(|err| panic!("{name}({data_type}): {err}"))
                .into_function_call()
                .unwrap_or_else(|_| panic!("{name}({data_type}) is not a function call"));
            assert_eq!(
                BUILTIN_FUNCTIONS.is_context_dependent(&call.id),
                context_dependent,
                "{name}({data_type})"
            );
        }
    }
}
