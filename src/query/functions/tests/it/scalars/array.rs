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

use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::FromData;
use databend_common_expression::ScalarRef;
use databend_common_expression::types::*;
use goldenfile::Mint;

use super::run_ast;

/// Build a Nullable<Array<T>> column from Vec<Option<Column>>
fn nullable_array_column<T: ValueType + ArgType>(arrays: Vec<Option<T::Column>>) -> Column {
    let inner_type = T::data_type();
    let data_type = DataType::Array(Box::new(inner_type)).wrap_nullable();
    let mut builder = ColumnBuilder::with_capacity(&data_type, arrays.len());
    for arr in arrays {
        match arr {
            None => builder.push(ScalarRef::Null),
            Some(col) => builder.push(ScalarRef::Array(T::upcast_column(col))),
        }
    }
    builder.build()
}

/// Build an EmptyArray column with n rows
fn empty_array_column(n: usize) -> Column {
    let mut builder = ColumnBuilder::with_capacity(&DataType::EmptyArray, n);
    for _ in 0..n {
        builder.push(ScalarRef::EmptyArray);
    }
    builder.build()
}

/// Build a Nullable<EmptyArray> column
fn nullable_empty_array_column(nulls: Vec<bool>) -> Column {
    let data_type = DataType::EmptyArray.wrap_nullable();
    let mut builder = ColumnBuilder::with_capacity(&data_type, nulls.len());
    for is_null in nulls {
        if is_null {
            builder.push(ScalarRef::Null);
        } else {
            builder.push(ScalarRef::EmptyArray);
        }
    }
    builder.build()
}

#[test]
fn test_array() {
    let mut mint = Mint::new("tests/it/scalars/testdata");
    let file = &mut mint.new_goldenfile("array.txt").unwrap();

    test_create(file);
    test_length(file);
    test_range(file);
    test_get(file);
    test_slice(file);
    test_contains(file);
    test_array_remove_first(file);
    test_array_remove_last(file);
    test_array_concat(file);
    test_array_prepend(file);
    test_array_append(file);
    test_array_indexof(file);
    test_array_unique(file);
    test_array_distinct_intersection(file);
    test_array_sum(file);
    test_array_avg(file);
    test_array_count(file);
    test_array_max(file);
    test_array_min(file);
    test_array_any(file);
    test_array_stddev_samp(file);
    test_array_stddev_pop(file);
    test_array_median(file);
    test_array_approx_count_distinct(file);
    test_array_kurtosis(file);
    test_array_skewness(file);
    test_array_sort(file);
    test_arrays_zip(file);
    test_array_compact(file);
    test_array_except(file);
    test_array_overlap(file);
    test_array_remove(file);
    test_array_reverse(file);
}

fn test_create(file: &mut impl Write) {
    run_ast(file, "[]", &[]);
    run_ast(file, "['a', 1]", &[]);
    run_ast(file, "[-1, true]", &[]);
    run_ast(file, "[NULL, 8, -10]", &[]);
    run_ast(file, "[['a', 'b'], []]", &[]);
    run_ast(file, r#"['a', 1, parse_json('{"foo":"bar"}')]"#, &[]);
    run_ast(
        file,
        r#"[parse_json('[]'), parse_json('{"foo":"bar"}')]"#,
        &[],
    );
}

fn test_length(file: &mut impl Write) {
    run_ast(file, "length([])", &[]);
    run_ast(file, "length([1, 2, 3])", &[]);
    run_ast(file, "length([true, false])", &[]);
    run_ast(file, "length(['a', 'b', 'c', 'd'])", &[]);
    run_ast(file, "array_size(['a', 'b', 'c', 'd'])", &[]);
    run_ast(file, "array_length(['a', 'b', 'c', 'd'])", &[]);
}

fn test_range(file: &mut impl Write) {
    run_ast(file, "range(10, 20)", &[]);
    run_ast(file, "range(10, 500000011)", &[]);
    run_ast(file, "range(10, 20, 3)", &[]);
    run_ast(file, "range(-1, -10, -2)", &[]);
}

#[test]
fn test_range_overflow() {
    let mut mint = Mint::new("tests/it/scalars/testdata");
    let file = &mut mint.new_goldenfile("range_overflow.txt").unwrap();

    for expr in [
        "range(10, 20, 9223372036854775806)",
        "range(10, 20, 9223372036854775798)",
        "range(-10, -20, -9223372036854775806)",
        "array_generate_range(10, 20, 9223372036854775806)",
        "range(10, 20, 9223372036854775797)",
        "range(10, 20, 100)",
        "range(0, 9223372036854775807, 4611686018427387904)",
        "range(0, -9223372036854775808, -4611686018427387904)",
        "range(-9223372036854775808, 9223372036854775807, 9223372036854775807)",
        "range(9223372036854775807, -9223372036854775808, -9223372036854775808)",
        "range(0, -9223372036854775808, -9223372036854775808)",
        "range(-9223372036854775808, 0, -1)",
        "range(9223372036854775807, -9223372036854775808)",
        "range(9223372036854775807, -9223372036854775808, 1)",
        "range(1, 1, -9223372036854775808)",
        "range(0, 1, 0)",
        "range(-9223372036854775808, 9223372036854775807)",
        "range(-9223372036854775808, 9223372036854775807, 1)",
        "range(9223372036854775807, -9223372036854775808, -1)",
        "range(-9223372036854775808, 0, 1)",
        "range(0, -9223372036854775808, -1)",
        // The limit applies to the actual length, not the truncated quotient.
        "range(0, 1000000001, 2)",
        "range(0, -1000000001, -2)",
    ] {
        run_ast(file, expr, &[]);
    }

    let columns = &[
        ("a", Int64Type::from_data(vec![10, -10, i64::MIN, i64::MAX])),
        ("b", Int64Type::from_data(vec![20, -20, i64::MAX, i64::MIN])),
        (
            "c",
            Int64Type::from_data(vec![i64::MAX - 1, i64::MIN + 2, i64::MAX, i64::MIN]),
        ),
    ];
    run_ast(file, "range(a, b, c)", columns);
    run_ast(file, "array_generate_range(a, b, c)", columns);
}

fn test_get(file: &mut impl Write) {
    run_ast(file, "[1, 2]['a']", &[]);
    run_ast(file, "[][1]", &[]);
    run_ast(file, "[][NULL]", &[]);
    run_ast(file, "[NULL][0]", &[]);
    run_ast(file, "[true, false][1]", &[]);
    run_ast(file, "['a', 'b', 'c'][2]", &[]);
    run_ast(file, "[1, 2, 3][1]", &[]);
    run_ast(file, "[1, 2, 3][3]", &[]);
    run_ast(file, "[1, null, 3][1]", &[]);
    run_ast(file, "[1, null, 3][2]", &[]);
    run_ast(file, "[1, 2, 3][4]", &[]);
    run_ast(file, "[a, b][idx]", &[
        ("a", Int16Type::from_data(vec![0i16, 1, 2])),
        ("b", Int16Type::from_data(vec![3i16, 4, 5])),
        ("idx", UInt16Type::from_data(vec![1u16, 2, 3])),
    ]);
}

fn test_slice(file: &mut impl Write) {
    run_ast(file, "slice([], 1)", &[]);
    run_ast(file, "slice([0, 1, 2, 3], 2)", &[]);
    run_ast(file, "slice(['a', 'b', 'c', 'd'], 3)", &[]);
    run_ast(file, "slice([a, b, c], 2)", &[
        ("a", Int16Type::from_data(vec![0i16, 1, 2])),
        ("b", Int16Type::from_data(vec![3i16, 4, 5])),
        ("c", Int16Type::from_data(vec![7i16, 8, 9])),
    ]);

    run_ast(file, "slice([], 1, 2)", &[]);
    run_ast(file, "slice([1], 1, 2)", &[]);
    run_ast(file, "slice([NULL, 1, 2, 3], 0, 2)", &[]);
    run_ast(file, "slice([0, 1, 2, 3], 1, 2)", &[]);
    run_ast(file, "slice([0, 1, 2, 3], 1, 5)", &[]);
    run_ast(file, "slice(['a', 'b', 'c', 'd'], 0, 2)", &[]);
    run_ast(file, "slice(['a', 'b', 'c', 'd'], 1, 4)", &[]);
    run_ast(file, "slice(['a', 'b', 'c', 'd'], -3, -1)", &[]);
    run_ast(file, "slice([a, b, c], 1, 2)", &[
        ("a", Int16Type::from_data(vec![0i16, 1, 2])),
        ("b", Int16Type::from_data(vec![3i16, 4, 5])),
        ("c", Int16Type::from_data(vec![7i16, 8, 9])),
    ]);
}

fn test_array_remove_first(file: &mut impl Write) {
    run_ast(file, "array_remove_first([])", &[]);
    run_ast(file, "array_remove_first([1])", &[]);
    run_ast(file, "array_remove_first([0, 1, 2, NULL])", &[]);
    run_ast(file, "array_remove_first([0, 1, 2, 3])", &[]);
    run_ast(file, "array_remove_first(['a', 'b', 'c', 'd'])", &[]);
    run_ast(file, "array_remove_first([a, b])", &[
        ("a", Int16Type::from_data(vec![0i16, 1, 2])),
        ("b", Int16Type::from_data(vec![3i16, 4, 5])),
    ]);
}

fn test_array_remove_last(file: &mut impl Write) {
    run_ast(file, "array_remove_last([])", &[]);
    run_ast(file, "array_remove_last([1])", &[]);
    run_ast(file, "array_remove_last([0, 1, 2, NULL])", &[]);
    run_ast(file, "array_remove_last([0, 1, 2, 3])", &[]);
    run_ast(file, "array_remove_last(['a', 'b', 'c', 'd'])", &[]);
    run_ast(file, "array_remove_last([a, b])", &[
        ("a", Int16Type::from_data(vec![0i16, 1, 2])),
        ("b", Int16Type::from_data(vec![3i16, 4, 5])),
    ]);
}

fn test_contains(file: &mut impl Write) {
    run_ast(file, "false in (false, true)", &[]);
    run_ast(file, "'33' in ('1', '33', '23', '33')", &[]);
    run_ast(file, "contains([1,2,3], 2)", &[]);
    for expr in [
        "contains(NULL, NULL)",
        "array_contains(NULL, NULL)",
        "contains([1.5::FLOAT64], '1.5')",
        "array_contains(['1.5'], 2.5::FLOAT64)",
        "contains([1.5::FLOAT32], '1.5')",
        "contains([['1.5']], [1.5::FLOAT64])",
        "contains([parse_json('1')], try_to_int64('1'))",
        "contains([parse_json('1')], try_to_int64('2'))",
    ] {
        run_ast(file, expr, &[]);
    }

    let columns = [
        ("int8_col", Int8Type::from_data(vec![1i8, 2, 7, 8])),
        (
            "string_col",
            StringType::from_data(vec![r#"1"#, r#"2"#, r#"5"#, r#"1234"#]),
        ),
        (
            "nullable_col",
            Int64Type::from_data_with_validity(vec![9i64, 10, 11, 12], vec![
                true, true, false, false,
            ]),
        ),
    ];

    run_ast(file, "int8_col not in (1, 2, 3, 4, 5, null)", &columns);
    run_ast(
        file,
        "contains(['5000', '6000', '7000'], string_col)",
        &columns,
    );

    run_ast(file, "contains(['1', '5'], string_col)", &columns);

    run_ast(
        file,
        "contains(['15000', '6000', '7000'], string_col)",
        &columns,
    );

    run_ast(file, "contains([1,2,null], nullable_col)", &columns);
    run_ast(
        file,
        "contains([(1,'2', 3, false), (1,'2', 4, true), null], (1,'2', 3, false))",
        &columns,
    );
    run_ast(file, "nullable_col in (null, 9, 10, 12)", &columns);
    run_ast(
        file,
        "nullable_col in (1, '9', 3, 10, 12, true, [1,2,3])",
        &columns,
    );
}

fn test_array_concat(file: &mut impl Write) {
    run_ast(file, "array_concat([], [])", &[]);
    run_ast(file, "array_concat([], [1,2])", &[]);
    run_ast(file, "array_concat([false, true], [])", &[]);
    run_ast(file, "array_concat([false, true], [1,2])", &[]);
    run_ast(file, "array_concat([false, true], [true, false])", &[]);
    run_ast(file, "array_concat([1,2,3], ['s', null])", &[]);

    let columns = [
        ("int8_col", Int8Type::from_data(vec![1i8, 2, 7, 8])),
        (
            "nullable_col",
            Int64Type::from_data_with_validity(vec![9i64, 10, 11, 12], vec![
                true, true, false, false,
            ]),
        ),
    ];

    run_ast(
        file,
        "array_concat([1, 2, 3, 4, 5, null], [nullable_col])",
        &columns,
    );
    run_ast(file, "array_concat([1,2,null], [int8_col])", &columns);
}

fn test_array_prepend(file: &mut impl Write) {
    run_ast(file, "array_prepend(1, [])", &[]);
    run_ast(file, "array_prepend(1, [2, 3, NULL, 4])", &[]);
    run_ast(file, "array_prepend('a', ['b', NULL, NULL, 'c', 'd'])", &[]);
    run_ast(
        file,
        "array_prepend(NULL, CAST([2, 3] AS Array(INT8 NULL) NULL))",
        &[],
    );
    run_ast(
        file,
        "array_prepend(1, CAST([2, 3] AS Array(INT8 NULL) NULL))",
        &[],
    );
    run_ast(file, "array_prepend(a, [b, c])", &[
        ("a", Int16Type::from_data(vec![0i16, 1, 2])),
        ("b", Int16Type::from_data(vec![3i16, 4, 5])),
        ("c", Int16Type::from_data(vec![6i16, 7, 8])),
    ]);
}

fn test_array_append(file: &mut impl Write) {
    run_ast(file, "array_append([], 1)", &[]);
    run_ast(file, "array_append([2, 3, NULL, 4], 5)", &[]);
    run_ast(file, "array_append(['b', NULL, NULL, 'c', 'd'], 'e')", &[]);
    run_ast(
        file,
        "array_append(CAST([1, 2] AS Array(INT8 NULL) NULL), NULL)",
        &[],
    );
    run_ast(
        file,
        "array_append(CAST([1, 2] AS Array(INT8 NULL) NULL), 3)",
        &[],
    );
    run_ast(file, "array_append([b, c], a)", &[
        ("a", Int16Type::from_data(vec![0i16, 1, 2])),
        ("b", Int16Type::from_data(vec![3i16, 4, 5])),
        ("c", Int16Type::from_data(vec![6i16, 7, 8])),
    ]);
}

fn test_array_indexof(file: &mut impl Write) {
    run_ast(file, "array_indexof([], NULL)", &[]);
    run_ast(file, "array_indexof(NULL, NULL)", &[]);
    run_ast(file, "array_indexof([false, true], false)", &[]);
    run_ast(file, "array_indexof([], false)", &[]);
    run_ast(file, "array_indexof([false, true], null)", &[]);
    run_ast(file, "array_indexof([false, true], 0)", &[]);
    run_ast(file, "array_indexof([1,2,3,'s'], 's')", &[]);
    run_ast(
        file,
        "array_indexof([1::VARIANT,2::VARIANT,3::VARIANT,4::VARIANT], 2::VARIANT)",
        &[],
    );

    let columns = [
        ("int8_col", Int8Type::from_data(vec![1i8, 2, 7, 8])),
        (
            "nullable_col",
            Int64Type::from_data_with_validity(vec![9i64, 10, 11, 12], vec![
                true, true, false, false,
            ]),
        ),
    ];

    run_ast(
        file,
        "array_indexof([1, 2, 3, 4, 5, null], nullable_col)",
        &columns,
    );
    run_ast(file, "array_indexof([9,10,null], int8_col)", &columns);
}

fn test_array_unique(file: &mut impl Write) {
    run_ast(file, "array_unique([])", &[]);
    run_ast(file, "array_unique([1, 1, 2, 2, 3, NULL])", &[]);
    run_ast(
        file,
        "array_unique(['a', NULL, 'a', 'b', NULL, 'c', 'd'])",
        &[],
    );

    run_ast(file, "array_unique([a, b, c, d])", &[
        ("a", Int16Type::from_data(vec![1i16, 1, 2, 4])),
        ("b", Int16Type::from_data(vec![2i16, 1, 2, 4])),
        ("c", Int16Type::from_data(vec![3i16, 1, 3, 4])),
        ("d", Int16Type::from_data(vec![4i16, 2, 3, 4])),
    ]);
}

fn test_array_distinct_intersection(file: &mut impl Write) {
    run_ast(file, "array_distinct([])", &[]);
    run_ast(file, "array_distinct([1, 1, 2, 2, 3, NULL])", &[]);
    run_ast(
        file,
        "array_distinct(['a', NULL, 'a', 'b', NULL, 'c', 'd'])",
        &[],
    );

    run_ast(file, "array_distinct([a, b, c, d])", &[
        ("a", Int16Type::from_data(vec![1i16, 1, 2, 4])),
        ("b", Int16Type::from_data(vec![2i16, 1, 2, 4])),
        ("c", Int16Type::from_data(vec![3i16, 1, 3, 4])),
        ("d", Int16Type::from_data(vec![4i16, 2, 3, 4])),
    ]);

    run_ast(
        file,
        "array_intersection(['a', NULL, 'a', 'b', NULL, 'c', 'd'], ['a', 'd'])",
        &[],
    );
}

fn test_array_sum(file: &mut impl Write) {
    run_ast(file, "array_sum([])", &[]);
    run_ast(file, "array_sum([1, 2, 3, 4, 5, 6, 7])", &[]);
    run_ast(file, "array_sum([1, 2, 3, 4, 5, NULL, 6])", &[]);
    run_ast(file, "array_sum([1.2, 3.4, 5.6, 7.8])", &[]);
    run_ast(file, "array_sum([1.2, NULL, 3.4, 5.6, NULL])", &[]);

    run_ast(file, "array_sum([a, b, c, d])", &[
        ("a", Int16Type::from_data(vec![1i16, 5, 8, 3])),
        ("b", Int16Type::from_data(vec![2i16, 6, 1, 2])),
        ("c", Int16Type::from_data(vec![3i16, 7, 7, 6])),
        ("d", Int16Type::from_data(vec![4i16, 8, 1, 9])),
    ]);

    run_ast(file, "array_sum([a, b, c, d])", &[
        (
            "a",
            UInt64Type::from_data_with_validity(vec![1u64, 2, 0, 4], vec![true, true, false, true]),
        ),
        (
            "b",
            UInt64Type::from_data_with_validity(vec![2u64, 0, 5, 6], vec![true, false, true, true]),
        ),
        (
            "c",
            UInt64Type::from_data_with_validity(vec![3u64, 7, 8, 9], vec![true, true, true, true]),
        ),
        (
            "d",
            UInt64Type::from_data_with_validity(vec![4u64, 6, 5, 0], vec![true, true, true, false]),
        ),
    ]);
}

fn test_array_avg(file: &mut impl Write) {
    run_ast(file, "array_avg([])", &[]);
    run_ast(file, "array_avg([1, 2, 3, 4, 5, 6, 7])", &[]);
    run_ast(file, "array_avg([1, 2, 3, 4, 5, NULL, 6])", &[]);
    run_ast(file, "array_avg([1.2, 3.4, 5.6, 7.8])", &[]);
    run_ast(file, "array_avg([1.2, NULL, 3.4, 5.6, NULL])", &[]);

    run_ast(file, "array_avg([a, b, c, d])", &[
        ("a", Int16Type::from_data(vec![1i16, 5, 8, 3])),
        ("b", Int16Type::from_data(vec![2i16, 6, 1, 2])),
        ("c", Int16Type::from_data(vec![3i16, 7, 7, 6])),
        ("d", Int16Type::from_data(vec![4i16, 8, 1, 9])),
    ]);

    run_ast(file, "array_avg([a, b, c, d])", &[
        (
            "a",
            UInt64Type::from_data_with_validity(vec![1u64, 2, 0, 4], vec![true, true, false, true]),
        ),
        (
            "b",
            UInt64Type::from_data_with_validity(vec![2u64, 0, 5, 6], vec![true, false, true, true]),
        ),
        (
            "c",
            UInt64Type::from_data_with_validity(vec![3u64, 7, 8, 9], vec![true, true, true, true]),
        ),
        (
            "d",
            UInt64Type::from_data_with_validity(vec![4u64, 6, 5, 0], vec![true, true, true, false]),
        ),
    ]);
}

fn test_array_count(file: &mut impl Write) {
    run_ast(file, "array_count([])", &[]);
    run_ast(file, "array_count([1, 2, 3, 4, 5, 6, 7])", &[]);
    run_ast(file, "array_count([1, 2, 3, 4, 5, NULL, 6])", &[]);
    run_ast(file, "array_count([1.2, 3.4, 5.6, 7.8])", &[]);
    run_ast(file, "array_count([1.2, NULL, 3.4, 5.6, NULL])", &[]);
    run_ast(file, "array_count(['a', 'b', 'c', 'd', 'e'])", &[]);
    run_ast(file, "array_count(['a', 'b', NULL, 'c', 'd', NULL])", &[]);
    run_ast(
        file,
        "array_count(CAST(NULL AS Nullable(Array(Int64))))",
        &[],
    );

    run_ast(file, "array_count([a, b, c, d])", &[
        ("a", Int16Type::from_data(vec![1i16, 5, 8, 3])),
        ("b", Int16Type::from_data(vec![2i16, 6, 1, 2])),
        ("c", Int16Type::from_data(vec![3i16, 7, 7, 6])),
        ("d", Int16Type::from_data(vec![4i16, 8, 1, 9])),
    ]);

    {
        let column = nullable_array_column::<Int16Type>(vec![
            None,
            Some(Int16Type::column_from_iter([1, 5, 8, 3].into_iter(), &[])),
            Some(Int16Type::column_from_iter([1, 5].into_iter(), &[])),
            None,
        ]);
        run_ast(file, "array_count(a)", &[("a", column)]);
    }

    run_ast(file, "array_count([a, b, c, d])", &[
        (
            "a",
            UInt64Type::from_opt_data(vec![Some(1), Some(2), None, Some(4)]),
        ),
        (
            "b",
            UInt64Type::from_opt_data(vec![Some(2), None, Some(5), Some(6)]),
        ),
        (
            "c",
            UInt64Type::from_opt_data(vec![Some(3), Some(7), Some(8), Some(9)]),
        ),
        (
            "d",
            UInt64Type::from_opt_data(vec![Some(4), Some(6), Some(5), None]),
        ),
    ]);

    // Test with variant type
    run_ast(file, "array_count(parse_json('[1, 2, 3, 4, 5]'))", &[]);
    run_ast(file, "array_count(parse_json('[1, 2, null, 4, 5]'))", &[]);
    run_ast(file, "array_count(parse_json('[1.2, 3.4, 5.6, 7.8]'))", &[]);

    {
        let column = empty_array_column(3);
        run_ast(file, "array_count(a)", &[("a", column)]);
    }

    {
        let column = nullable_empty_array_column(vec![true, false, true]);
        run_ast(file, "array_count(a)", &[("a", column)]);
    }
}

fn test_array_max(file: &mut impl Write) {
    run_ast(file, "array_max([])", &[]);
    run_ast(file, "array_max([1, 2, 3, 4, 5, 6, 7])", &[]);
    run_ast(file, "array_max([1, 2, 3, 4, 5, NULL, 6])", &[]);
    run_ast(file, "array_max([1.2, 3.4, 5.6, 7.8])", &[]);
    run_ast(file, "array_max([1.2, NULL, 3.4, 5.6, NULL])", &[]);
    run_ast(file, "array_max(['a', 'b', 'c', 'd', 'e'])", &[]);
    run_ast(file, "array_max(['a', 'b', NULL, 'c', 'd', NULL])", &[]);
    run_ast(file, "array_max(CAST(NULL AS Nullable(Array(Int64))))", &[]);

    run_ast(file, "array_max(a)", &[(
        "a",
        nullable_array_column::<Int16Type>(vec![
            None,
            Some(Int16Type::column_from_iter([1, 5, 8, 3].into_iter(), &[])),
            Some(Int16Type::column_from_iter([1, 5].into_iter(), &[])),
            None,
        ]),
    )]);

    run_ast(file, "array_max([a, b, c, d])", &[
        ("a", Int16Type::from_data(vec![1i16, 5, 8, 3])),
        ("b", Int16Type::from_data(vec![2i16, 6, 1, 2])),
        ("c", Int16Type::from_data(vec![3i16, 7, 7, 6])),
        ("d", Int16Type::from_data(vec![4i16, 8, 1, 9])),
    ]);

    run_ast(file, "array_max([a, b, c, d])", &[
        (
            "a",
            UInt64Type::from_data_with_validity(vec![1u64, 2, 0, 4], vec![true, true, false, true]),
        ),
        (
            "b",
            UInt64Type::from_data_with_validity(vec![2u64, 0, 5, 6], vec![true, false, true, true]),
        ),
        (
            "c",
            UInt64Type::from_data_with_validity(vec![3u64, 7, 8, 9], vec![true, true, true, true]),
        ),
        (
            "d",
            UInt64Type::from_data_with_validity(vec![4u64, 6, 5, 0], vec![true, true, true, false]),
        ),
    ]);

    // Test with variant type
    run_ast(file, "array_max(parse_json('[1, 2, 3, 4, 5]'))", &[]);
    run_ast(file, "array_max(parse_json('[1, 2, null, 4, 5]'))", &[]);
    run_ast(
        file,
        "array_max(parse_json('[\"a\", \"b\", \"c\", \"d\"]'))",
        &[],
    );

    run_ast(file, "array_max(a)", &[("a", empty_array_column(2))]);

    run_ast(file, "array_max(a)", &[(
        "a",
        nullable_empty_array_column(vec![true, false, false]),
    )]);
}

fn test_array_min(file: &mut impl Write) {
    run_ast(file, "array_min([])", &[]);
    run_ast(file, "array_min([1, 2, 3, 4, 5, 6, 7])", &[]);
    run_ast(file, "array_min([1, 2, 3, 4, 5, NULL, 6])", &[]);
    run_ast(file, "array_min([1.2, 3.4, 5.6, 7.8])", &[]);
    run_ast(file, "array_min([1.2, NULL, 3.4, 5.6, NULL])", &[]);
    run_ast(file, "array_min(['a', 'b', 'c', 'd', 'e'])", &[]);
    run_ast(file, "array_min(['a', 'b', NULL, 'c', 'd', NULL])", &[]);

    run_ast(file, "array_min([a, b, c, d])", &[
        ("a", Int16Type::from_data(vec![1i16, 5, 8, 3])),
        ("b", Int16Type::from_data(vec![2i16, 6, 1, 2])),
        ("c", Int16Type::from_data(vec![3i16, 7, 7, 6])),
        ("d", Int16Type::from_data(vec![4i16, 8, 1, 9])),
    ]);

    run_ast(file, "array_min([a, b, c, d])", &[
        (
            "a",
            UInt64Type::from_data_with_validity(vec![1u64, 2, 0, 4], vec![true, true, false, true]),
        ),
        (
            "b",
            UInt64Type::from_data_with_validity(vec![2u64, 0, 5, 6], vec![true, false, true, true]),
        ),
        (
            "c",
            UInt64Type::from_data_with_validity(vec![3u64, 7, 8, 9], vec![true, true, true, true]),
        ),
        (
            "d",
            UInt64Type::from_data_with_validity(vec![4u64, 6, 5, 0], vec![true, true, true, false]),
        ),
    ]);

    // Test with variant type
    run_ast(file, "array_min(parse_json('[1, 2, 3, 4, 5]'))", &[]);
    run_ast(file, "array_min(parse_json('[1, 2, null, 4, 5]'))", &[]);
    run_ast(
        file,
        "array_min(parse_json('[\"a\", \"b\", \"c\", \"d\"]'))",
        &[],
    );
}

fn test_array_any(file: &mut impl Write) {
    run_ast(file, "array_any([])", &[]);
    run_ast(file, "array_any([1, 2, 3])", &[]);
    run_ast(file, "array_any([NULL, 3, 2, 1])", &[]);
    run_ast(file, "array_any(['a', 'b', 'c'])", &[]);
    run_ast(file, "array_any([NULL, 'x', 'y', 'z'])", &[]);

    run_ast(file, "array_any([a, b, c, d])", &[
        ("a", Int16Type::from_data(vec![1i16, 5, 8, 3])),
        ("b", Int16Type::from_data(vec![2i16, 6, 1, 2])),
        ("c", Int16Type::from_data(vec![3i16, 7, 7, 6])),
        ("d", Int16Type::from_data(vec![4i16, 8, 1, 9])),
    ]);

    run_ast(file, "array_any([a, b, c, d])", &[
        (
            "a",
            UInt64Type::from_data_with_validity(vec![1u64, 2, 0, 4], vec![true, true, false, true]),
        ),
        (
            "b",
            UInt64Type::from_data_with_validity(vec![2u64, 0, 5, 6], vec![true, false, true, true]),
        ),
        (
            "c",
            UInt64Type::from_data_with_validity(vec![3u64, 7, 8, 9], vec![true, true, true, true]),
        ),
        (
            "d",
            UInt64Type::from_data_with_validity(vec![4u64, 6, 5, 0], vec![true, true, true, false]),
        ),
    ]);

    // Test with variant type
    run_ast(file, "array_any(parse_json('[1, 2, 3]'))", &[]);
    run_ast(file, "array_any(parse_json('[null, 2, 3]'))", &[]);
    run_ast(file, "array_any(parse_json('[\"a\", \"b\", \"c\"]'))", &[]);
}

fn test_array_stddev_samp(file: &mut impl Write) {
    run_ast(file, "array_stddev_samp([])", &[]);
    run_ast(file, "array_stddev_samp([1, 2, 3])", &[]);
    run_ast(file, "array_stddev_samp([NULL, 3, 2, 1])", &[]);

    run_ast(file, "array_stddev_samp([a, b, c, d])", &[
        ("a", Int16Type::from_data(vec![1i16, 5, 8, 3])),
        ("b", Int16Type::from_data(vec![2i16, 6, 1, 2])),
        ("c", Int16Type::from_data(vec![3i16, 7, 7, 6])),
        ("d", Int16Type::from_data(vec![4i16, 8, 1, 9])),
    ]);
}

fn test_array_stddev_pop(file: &mut impl Write) {
    run_ast(file, "array_stddev_pop([])", &[]);
    run_ast(file, "array_stddev_pop([1, 2, 3])", &[]);
    run_ast(file, "array_stddev_pop([NULL, 3, 2, 1])", &[]);

    run_ast(file, "array_stddev_pop([a, b, c, d])", &[
        ("a", Int16Type::from_data(vec![1i16, 5, 8, 3])),
        ("b", Int16Type::from_data(vec![2i16, 6, 1, 2])),
        ("c", Int16Type::from_data(vec![3i16, 7, 7, 6])),
        ("d", Int16Type::from_data(vec![4i16, 8, 1, 9])),
    ]);
}

fn test_array_median(file: &mut impl Write) {
    run_ast(file, "array_median([])", &[]);
    run_ast(file, "array_median([1, 2, 3])", &[]);
    run_ast(file, "array_median([NULL, 3, 2, 1])", &[]);

    run_ast(file, "array_median([a, b, c, d])", &[
        ("a", Int16Type::from_data(vec![1i16, 5, 8, 3])),
        ("b", Int16Type::from_data(vec![2i16, 6, 1, 2])),
        ("c", Int16Type::from_data(vec![3i16, 7, 7, 6])),
        ("d", Int16Type::from_data(vec![4i16, 8, 1, 9])),
    ]);
}

fn test_array_approx_count_distinct(file: &mut impl Write) {
    run_ast(file, "array_approx_count_distinct([])", &[]);
    run_ast(file, "array_approx_count_distinct([1, 2, 3])", &[]);
    run_ast(file, "array_approx_count_distinct([NULL, 3, 2, 1])", &[]);
    run_ast(file, "array_approx_count_distinct(['a', 'b', 'c'])", &[]);
    run_ast(
        file,
        "array_approx_count_distinct([NULL, 'x', 'y', 'z'])",
        &[],
    );

    run_ast(file, "array_approx_count_distinct([a, b, c, d])", &[
        ("a", Int16Type::from_data(vec![1i16, 5, 8, 3])),
        ("b", Int16Type::from_data(vec![2i16, 6, 1, 2])),
        ("c", Int16Type::from_data(vec![3i16, 7, 7, 6])),
        ("d", Int16Type::from_data(vec![4i16, 8, 1, 9])),
    ]);

    run_ast(file, "array_approx_count_distinct([a, b, c, d])", &[
        (
            "a",
            UInt64Type::from_data_with_validity(vec![1u64, 2, 0, 4], vec![true, true, false, true]),
        ),
        (
            "b",
            UInt64Type::from_data_with_validity(vec![2u64, 0, 5, 6], vec![true, false, true, true]),
        ),
        (
            "c",
            UInt64Type::from_data_with_validity(vec![3u64, 7, 8, 9], vec![true, true, true, true]),
        ),
        (
            "d",
            UInt64Type::from_data_with_validity(vec![4u64, 6, 5, 0], vec![true, true, true, false]),
        ),
    ]);
}

fn test_array_kurtosis(file: &mut impl Write) {
    run_ast(file, "array_kurtosis([])", &[]);
    run_ast(file, "array_kurtosis([1, 2, 3])", &[]);
    run_ast(file, "array_kurtosis([NULL, 3, 2, 1])", &[]);

    run_ast(file, "array_kurtosis([a, b, c, d])", &[
        ("a", Int16Type::from_data(vec![1i16, 5, 8, 3])),
        ("b", Int16Type::from_data(vec![2i16, 6, 1, 2])),
        ("c", Int16Type::from_data(vec![3i16, 7, 7, 6])),
        ("d", Int16Type::from_data(vec![4i16, 8, 1, 9])),
    ]);

    run_ast(file, "array_kurtosis([a, b, c, d])", &[
        (
            "a",
            UInt64Type::from_data_with_validity(vec![1u64, 2, 0, 4], vec![true, true, false, true]),
        ),
        (
            "b",
            UInt64Type::from_data_with_validity(vec![2u64, 0, 5, 6], vec![true, false, true, true]),
        ),
        (
            "c",
            UInt64Type::from_data_with_validity(vec![3u64, 7, 8, 9], vec![true, true, true, true]),
        ),
        (
            "d",
            UInt64Type::from_data_with_validity(vec![4u64, 6, 5, 0], vec![true, true, true, false]),
        ),
    ]);
}

fn test_array_skewness(file: &mut impl Write) {
    run_ast(file, "array_skewness([])", &[]);
    run_ast(file, "array_skewness([1, 2, 3])", &[]);
    run_ast(file, "array_skewness([NULL, 3, 2, 1])", &[]);

    run_ast(file, "array_skewness([a, b, c, d])", &[
        ("a", Int16Type::from_data(vec![1i16, 5, 8, 3])),
        ("b", Int16Type::from_data(vec![2i16, 6, 1, 2])),
        ("c", Int16Type::from_data(vec![3i16, 7, 7, 6])),
        ("d", Int16Type::from_data(vec![4i16, 8, 1, 9])),
    ]);

    run_ast(file, "array_skewness([a, b, c, d])", &[
        (
            "a",
            UInt64Type::from_data_with_validity(vec![1u64, 2, 0, 4], vec![true, true, false, true]),
        ),
        (
            "b",
            UInt64Type::from_data_with_validity(vec![2u64, 0, 5, 6], vec![true, false, true, true]),
        ),
        (
            "c",
            UInt64Type::from_data_with_validity(vec![3u64, 7, 8, 9], vec![true, true, true, true]),
        ),
        (
            "d",
            UInt64Type::from_data_with_validity(vec![4u64, 6, 5, 0], vec![true, true, true, false]),
        ),
    ]);
}

fn test_array_sort(file: &mut impl Write) {
    run_ast(file, "array_sort_asc_null_first([])", &[]);
    run_ast(file, "array_sort_desc_null_first([])", &[]);
    run_ast(file, "array_sort_asc_null_first(NULL)", &[]);
    run_ast(file, "array_sort_asc_null_first([NULL, NULL, NULL])", &[]);
    run_ast(file, "array_sort_desc_null_first([[], [], []])", &[]);
    run_ast(file, "array_sort_asc_null_first([{}, {}, {}])", &[]);
    run_ast(
        file,
        "array_sort_asc_null_first([8, 20, 1, 2, 3, 4, 5, 6, 7])",
        &[],
    );
    run_ast(
        file,
        "array_sort_asc_null_last([8, 20, 1, 2, 3, 4, 5, 6, 7])",
        &[],
    );
    run_ast(
        file,
        "array_sort_desc_null_first([8, 20, 1, 2, 3, 4, 5, 6, 7])",
        &[],
    );
    run_ast(
        file,
        "array_sort_desc_null_last([8, 20, 1, 2, 3, 4, 5, 6, 7])",
        &[],
    );
    run_ast(
        file,
        "array_sort_asc_null_first([1.2, NULL, 3.4, 5.6, '2.2', NULL])",
        &[],
    );
    run_ast(
        file,
        "array_sort_asc_null_last([1.2, NULL, 3.4, 5.6, '2.2', NULL])",
        &[],
    );
    run_ast(
        file,
        "array_sort_desc_null_first([1.2, NULL, 3.4, 5.6, '2.2', NULL])",
        &[],
    );
    run_ast(
        file,
        "array_sort_desc_null_last([1.2, NULL, 3.4, 5.6, '2.2', NULL])",
        &[],
    );
}

fn test_arrays_zip(file: &mut impl Write) {
    run_ast(file, "arrays_zip(NULL, NULL)", &[]);
    run_ast(file, "arrays_zip(1, 2, 'a')", &[]);
    run_ast(file, "arrays_zip([1,2,3], ['a','b','c'], 10)", &[]);
    run_ast(file, "arrays_zip([1,2,3], ['a','b'], 10)", &[]);
}

fn test_array_compact(file: &mut impl Write) {
    // Test with arrays containing nulls
    run_ast(file, "array_compact([])", &[]);
    run_ast(file, "array_compact([1, NULL, 2, NULL, 3])", &[]);
    run_ast(file, "array_compact([NULL, NULL, NULL])", &[]);

    // Test with array without nulls
    run_ast(file, "array_compact([1, 2, 3])", &[]);

    // Test with column data
    run_ast(file, "array_compact([a, b, c])", &[
        (
            "a",
            Int16Type::from_data_with_validity(vec![1i16, 2, 3], vec![true, false, true]),
        ),
        (
            "b",
            Int16Type::from_data_with_validity(vec![4i16, 5, 6], vec![false, true, false]),
        ),
        (
            "c",
            Int16Type::from_data_with_validity(vec![7i16, 8, 9], vec![true, true, true]),
        ),
    ]);

    // Test with variant type
    run_ast(
        file,
        "array_compact(parse_json('[1, null, 2, null, 3]'))",
        &[],
    );
    run_ast(file, "array_compact(parse_json('[null, null]'))", &[]);
    run_ast(file, "array_compact(parse_json('[1, 2, 3]'))", &[]);
}

fn test_array_except(file: &mut impl Write) {
    // Test with simple arrays
    run_ast(file, "array_except([], [])", &[]);
    run_ast(file, "array_except([1, 2, 3], [2, 3, 4])", &[]);
    run_ast(file, "array_except([1, 2, 3], [4, 5, 6])", &[]);
    run_ast(file, "array_except([1, 2, 3], [1, 2, 3])", &[]);

    // Test with nulls
    run_ast(file, "array_except([1, NULL, 2, 3], [2, 3])", &[]);
    run_ast(file, "array_except([1, 2, 3], [NULL, 2, 3])", &[]);
    run_ast(file, "array_except([NULL, NULL], [NULL])", &[]);

    // Test with column data
    run_ast(file, "array_except([a, b], [c, d])", &[
        ("a", Int16Type::from_data(vec![1i16, 2, 3])),
        ("b", Int16Type::from_data(vec![4i16, 5, 6])),
        ("c", Int16Type::from_data(vec![4i16, 5, 7])),
        ("d", Int16Type::from_data(vec![8i16, 9, 10])),
    ]);

    // Test with variant type
    run_ast(
        file,
        "array_except(parse_json('[1, 2, 3]'), parse_json('[2, 3, 4]'))",
        &[],
    );
    run_ast(
        file,
        "array_except(parse_json('[1, 2, 3]'), parse_json('[4, 5, 6]'))",
        &[],
    );
}

fn test_array_overlap(file: &mut impl Write) {
    // Test with simple arrays
    run_ast(file, "array_overlap([], [])", &[]);
    run_ast(file, "array_overlap([1, 2, 3], [2, 3, 4])", &[]);
    run_ast(file, "array_overlap([1, 2, 3], [4, 5, 6])", &[]);
    run_ast(file, "array_overlap([1, 2, 3], [1, 2, 3])", &[]);

    // Test with nulls
    run_ast(file, "array_overlap([1, NULL, 2, 3], [2, 3])", &[]);
    run_ast(file, "array_overlap([1, 2, 3], [NULL, 2, 3])", &[]);
    run_ast(file, "array_overlap([NULL, NULL], [NULL])", &[]);

    // Test with column data
    run_ast(file, "array_overlap([a, b], [c, d])", &[
        ("a", Int16Type::from_data(vec![1i16, 2, 3])),
        ("b", Int16Type::from_data(vec![4i16, 5, 6])),
        ("c", Int16Type::from_data(vec![4i16, 5, 7])),
        ("d", Int16Type::from_data(vec![8i16, 9, 10])),
    ]);

    // Test with variant type
    run_ast(
        file,
        "array_overlap(parse_json('[1, 2, 3]'), parse_json('[2, 3, 4]'))",
        &[],
    );
    run_ast(
        file,
        "array_overlap(parse_json('[1, 2, 3]'), parse_json('[4, 5, 6]'))",
        &[],
    );
}

fn test_array_remove(file: &mut impl Write) {
    // Test with simple arrays
    run_ast(file, "array_remove([], 1)", &[]);
    run_ast(file, "array_remove([1, 2, 3, 2], 2)", &[]);
    run_ast(file, "array_remove([1, 2, 3], 4)", &[]);

    // Test with strings
    run_ast(file, "array_remove(['a', 'b', 'c', 'b'], 'b')", &[]);

    // Test with nulls
    run_ast(file, "array_remove([1, NULL, 2, 3], NULL)", &[]);
    run_ast(file, "array_remove([1, NULL, 2, 3], 2)", &[]);

    // Test with column data
    run_ast(file, "array_remove([a, b, c], d)", &[
        ("a", Int16Type::from_data(vec![1i16, 2, 3])),
        ("b", Int16Type::from_data(vec![4i16, 5, 6])),
        ("c", Int16Type::from_data(vec![7i16, 8, 9])),
        ("d", Int16Type::from_data(vec![4i16, 5, 7])),
    ]);

    // Test with variant type
    run_ast(file, "array_remove(parse_json('[1, 2, 3, 2]'), 2)", &[]);
    run_ast(
        file,
        "array_remove(parse_json('[\"a\", \"b\", \"c\", \"b\"]'), 'b')",
        &[],
    );
}

fn test_array_reverse(file: &mut impl Write) {
    // Test with simple arrays
    run_ast(file, "array_reverse([])", &[]);
    run_ast(file, "array_reverse([1, 2, 3])", &[]);
    run_ast(file, "array_reverse([1])", &[]);

    // Test with strings
    run_ast(file, "array_reverse(['a', 'b', 'c'])", &[]);

    // Test with nulls
    run_ast(file, "array_reverse([1, NULL, 2, 3])", &[]);

    // Test with column data
    run_ast(file, "array_reverse([a, b, c])", &[
        ("a", Int16Type::from_data(vec![1i16, 2, 3])),
        ("b", Int16Type::from_data(vec![4i16, 5, 6])),
        ("c", Int16Type::from_data(vec![7i16, 8, 9])),
    ]);

    // Test with variant type
    run_ast(file, "array_reverse(parse_json('[1, 2, 3]'))", &[]);
    run_ast(
        file,
        "array_reverse(parse_json('[\"a\", \"b\", \"c\"]'))",
        &[],
    );
}

#[test]
fn test_contains_overload_stability_and_domains() {
    use std::collections::HashMap;

    use databend_common_column::types::timestamp_tz;
    use databend_common_expression::ColumnRef;
    use databend_common_expression::Constant;
    use databend_common_expression::ConstantFolder;
    use databend_common_expression::Domain;
    use databend_common_expression::Expr;
    use databend_common_expression::FunctionContext;
    use databend_common_expression::Scalar;
    use databend_common_expression::type_check;
    use databend_common_expression::types::nullable::NullableDomain;
    use databend_common_expression::types::timestamp_tz::TimestampTzType;
    use databend_common_functions::BUILTIN_FUNCTIONS;
    use itertools::Itertools;

    let registry = &*BUILTIN_FUNCTIONS;
    let u8_ty = DataType::Number(NumberDataType::UInt8);
    let dec_ty = DataType::Decimal(DecimalSize::new_unchecked(15, 2));
    let samples = [
        DataType::Null,
        DataType::Variant,
        DataType::Variant.wrap_nullable(),
        DataType::Boolean,
        DataType::String,
        DataType::Binary,
        DataType::Date,
        DataType::Timestamp,
        DataType::TimestampTz,
        DataType::Number(NumberDataType::Int64),
        DataType::Number(NumberDataType::UInt64),
        DataType::Number(NumberDataType::Float32),
        DataType::Number(NumberDataType::Float64),
        dec_ty.clone(),
        dec_ty.clone().wrap_nullable(),
        DataType::EmptyArray,
        DataType::EmptyArray.wrap_nullable(),
        DataType::EmptyMap,
        u8_ty.clone(),
        u8_ty.clone().wrap_nullable(),
        DataType::Array(Box::new(u8_ty.clone().wrap_nullable())),
        DataType::Array(Box::new(u8_ty.clone())),
        DataType::Array(Box::new(u8_ty)).wrap_nullable(),
        DataType::Array(Box::new(dec_ty.clone())),
        DataType::Array(Box::new(DataType::Null)),
    ];

    let col_expr = |id: usize, ty: &DataType| {
        Expr::ColumnRef(ColumnRef {
            span: None,
            id,
            data_type: ty.clone(),
            display_name: format!("c{id}"),
        })
    };
    let const_expr = |ty: &DataType| {
        Expr::Constant(Constant {
            span: None,
            scalar: Scalar::default_value(ty),
            data_type: ty.clone(),
        })
    };

    // 1. Overload selection for `contains` / `array_contains` must depend on argument types
    //    alone (never switching overload or return type between constant and column operands).
    let family = registry.family("contains");
    let auto_cast = registry.get_auto_cast_rules("contains");
    let dynamic_cast = registry.get_dynamic_cast_rules("contains");
    for (left, right) in samples.iter().cartesian_product(&samples) {
        let probe_args = [col_expr(0, left), col_expr(1, right)];
        let types = [left, right];
        let candidates = family.candidates(&[], types.into_iter());
        let matches = candidates
            .iter()
            .filter_map(|candidate| {
                let f = &candidate.1;
                let checked = type_check::try_check_function(
                    types.into_iter(),
                    &f.signature,
                    auto_cast,
                    dynamic_cast,
                    registry,
                )?;
                Some((&f.signature, checked.arg_casts))
            })
            .collect::<Vec<_>>();
        if let Some(((first_sig, first_casts), rest)) = matches.split_first() {
            for (other_sig, other_casts) in rest {
                for i in 0..2 {
                    assert!(
                        !(first_casts[i].dest_type.is_some() && other_casts[i].dest_type.is_none()),
                        "contains({left}, {right}): {other_sig} avoids cast on arg {} required by {first_sig}",
                        i + 1
                    );
                }
            }
        }

        let all_cols =
            type_check::check_function(None, "contains", &[], probe_args.to_vec(), registry);
        for args in [
            vec![const_expr(left), col_expr(1, right)],
            vec![col_expr(0, left), const_expr(right)],
            vec![const_expr(left), const_expr(right)],
        ] {
            let res = type_check::check_function(None, "contains", &[], args, registry);
            assert_eq!(res.is_ok(), all_cols.is_ok(), "contains({left}, {right})");
            if let (Ok(Expr::FunctionCall(a)), Ok(Expr::FunctionCall(b))) = (&all_cols, &res) {
                assert_eq!(a.id, b.id, "contains({left}, {right})");
                assert_eq!(a.return_type, b.return_type, "contains({left}, {right})");
            }
        }
    }

    // 2. `check_nullable_arguments` must adapt both 3VL and nullable-element 2VL calls.
    for (arr_ty, elem_ty, expected_nullable_ret) in [
        (
            DataType::Array(Box::new(dec_ty.clone())),
            dec_ty.clone(),
            DataType::Boolean.wrap_nullable(),
        ),
        (
            DataType::Array(Box::new(dec_ty.clone().wrap_nullable())),
            dec_ty.clone(),
            DataType::Boolean,
        ),
    ] {
        let base_expr = type_check::check_function(
            None,
            "contains",
            &[],
            vec![col_expr(0, &arr_ty), col_expr(1, &elem_ty)],
            registry,
        )
        .unwrap();
        let call = base_expr.as_function_call().unwrap();
        let widened = type_check::check_nullable_arguments(
            call,
            vec![
                col_expr(0, &arr_ty.clone().wrap_nullable()),
                col_expr(1, &elem_ty.wrap_nullable()),
            ],
            registry,
        )
        .unwrap();
        assert_eq!(widened.data_type(), &expected_nullable_ret);
    }

    // 3. Domain pruning (`ConstantFolder::fold_with_domain`) must fold disjoint Decimal,
    //    TimestampTz, and nullable-element ranges to `false`.
    let func_ctx = FunctionContext::default();
    let dec_size = DecimalSize::new_unchecked(15, 2);
    let dec_arr = Expr::Constant(Constant {
        span: None,
        scalar: Scalar::Array(Column::Decimal(DecimalColumn::Decimal64(
            vec![1000i64, 2000i64].into(),
            dec_size,
        ))),
        data_type: DataType::Array(Box::new(DataType::Decimal(dec_size))),
    });
    let dec_expr = type_check::check_function(
        None,
        "contains",
        &[],
        vec![dec_arr, col_expr(0, &DataType::Decimal(dec_size))],
        registry,
    )
    .unwrap();
    let disjoint_dec_domain = HashMap::from([(
        0usize,
        Domain::Decimal(DecimalDomain::Decimal64(
            SimpleDomain { min: 10, max: 500 },
            dec_size,
        )),
    )]);
    let (folded, _) = ConstantFolder::fold_with_domain(
        std::borrow::Cow::Borrowed(&dec_expr),
        &disjoint_dec_domain,
        &func_ctx,
        registry,
    );
    assert_eq!(
        folded.as_constant().map(|c| &c.scalar),
        Some(&Scalar::Boolean(false))
    );

    let tz_arr = Expr::Constant(Constant {
        span: None,
        scalar: Scalar::Array(TimestampTzType::from_data(vec![timestamp_tz::new(
            10_000, 0,
        )])),
        data_type: DataType::Array(Box::new(DataType::TimestampTz)),
    });
    let tz_expr = type_check::check_function(
        None,
        "contains",
        &[],
        vec![tz_arr, col_expr(0, &DataType::TimestampTz)],
        registry,
    )
    .unwrap();
    let disjoint_tz_domain = HashMap::from([(
        0usize,
        Domain::TimestampTz(SimpleDomain {
            min: timestamp_tz::new(1_000, 8 * 3600),
            max: timestamp_tz::new(5_000, 8 * 3600),
        }),
    )]);
    let (folded_tz, _) = ConstantFolder::fold_with_domain(
        std::borrow::Cow::Borrowed(&tz_expr),
        &disjoint_tz_domain,
        &func_ctx,
        registry,
    );
    assert_eq!(
        folded_tz.as_constant().map(|c| &c.scalar),
        Some(&Scalar::Boolean(false))
    );

    let nullable_elem_arr = Expr::Constant(Constant {
        span: None,
        scalar: Scalar::Array(Int64Type::from_opt_data(vec![Some(100), None, Some(200)])),
        data_type: DataType::Array(Box::new(
            DataType::Number(NumberDataType::Int64).wrap_nullable(),
        )),
    });
    let nullable_elem_expr = type_check::check_function(
        None,
        "contains",
        &[],
        vec![
            nullable_elem_arr,
            col_expr(0, &DataType::Number(NumberDataType::Int64).wrap_nullable()),
        ],
        registry,
    )
    .unwrap();
    // Non-null runtime domain `{1..=50}` (has_null = false) cannot match `{100..=200} U {NULL}`.
    let non_null_disjoint = HashMap::from([(
        0usize,
        Domain::Nullable(NullableDomain {
            has_null: false,
            value: Some(Box::new(Domain::Number(NumberDomain::Int64(
                SimpleDomain { min: 1, max: 50 },
            )))),
        }),
    )]);
    let (folded_nullable, _) = ConstantFolder::fold_with_domain(
        std::borrow::Cow::Borrowed(&nullable_elem_expr),
        &non_null_disjoint,
        &func_ctx,
        registry,
    );
    assert_eq!(
        folded_nullable.as_constant().map(|c| &c.scalar),
        Some(&Scalar::Boolean(false))
    );
}
