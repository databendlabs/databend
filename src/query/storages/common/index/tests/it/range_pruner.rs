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
use std::collections::HashMap;
use std::io::Write;
use std::sync::Arc;

use databend_common_base::base::OrderedFloat;
use databend_common_expression::Cast;
use databend_common_expression::ColumnRef;
use databend_common_expression::Constant;
use databend_common_expression::ConstantFolder;
use databend_common_expression::Domain;
use databend_common_expression::Expr;
use databend_common_expression::FromData;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::type_check::check_function;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::Int32Type;
use databend_common_expression::types::Int64Type;
use databend_common_expression::types::NumberDataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_storages_common_index::RangeIndex;
use databend_storages_common_index::VirtualColumnStat;
use databend_storages_common_index::VirtualColumnStatsOfNames;
use databend_storages_common_index::eliminate_cast;
use databend_storages_common_table_meta::meta::ColumnStatistics;
use databend_storages_common_table_meta::meta::SpatialStatistics;
use databend_storages_common_table_meta::meta::StatisticsOfColumns;
use databend_storages_common_table_meta::meta::StatisticsOfSpatialColumns;
use goldenfile::Mint;

use super::eliminate_cast::parse_expr;

#[test]
fn test_range_index() -> anyhow::Result<()> {
    let mut mint = Mint::new("tests/it/testdata");
    let file = &mut mint.new_goldenfile("test_range_indies.txt").unwrap();

    fn n(n: i32) -> Scalar {
        Scalar::Number(n.into())
    }

    let domains = &[("a", n(-2), n(3)), ("b", n(-2), n(3))];

    run_text(file, "a = 2 and b = 41", domains);
    run_text(file, "a = 2 and b < 7", domains);

    // test not keep
    run_text(file, "a > 2 and a < 1", domains);
    run_text(file, "a = 2 and a < 1", domains);
    run_text(file, "a < 2 and a > 2", domains);

    run_text(file, "a >= 3 and a < 2", domains);
    run_text(file, "a <= 1 and a > 3", domains);
    run_text(file, "a = 5 and a = 7", domains);
    run_text(file, "a > 10 and a < 5", domains);
    run_text(file, "a >= 5 and a <= 2", domains);

    // test keep - non-mutual exclusion cases
    run_text(file, "a > 1 and a < 3", domains);
    run_text(file, "a >= 2 and a <= 2", domains);
    run_text(file, "a >= 1 and a < 3", domains);
    run_text(file, "a > 1 and a <= 2", domains);
    run_text(file, "a > 2 and a = 2", domains);
    run_text(file, "a < 5 and a = 2", domains);
    run_text(file, "a = 2 and a < 5", domains);
    run_text(file, "a > 1 and a = 2", domains);

    // test complex expressions with multiple columns
    run_text(file, "a > 2 and a < 1 and b = 1", domains);
    run_text(file, "a = 2 and b > 5 and b < 3", domains);

    // test edge cases
    run_text(file, "a > 2 and a <= 2", domains);
    run_text(file, "a < 2 and a >= 2", domains);
    run_text(file, "a = 5 and a != 5", domains);

    run_text(file, "to_string(a) = '4'", domains);
    run_text(file, "to_string(a) = 'a'", domains);
    run_text(file, "to_int8(a) = 3", domains);
    run_text(file, "to_int8(a) = 4", domains);
    run_text(file, "to_uint8(a) = 3::int64", domains);
    run_text(file, "to_uint8(a) = 4::int64", domains);
    run_text(file, "to_int16(a::int8) = 3", domains);
    run_text(file, "to_int16(a::int8) = 4", domains);

    Ok(())
}

#[test]
fn test_range_index_prunes_integer_column_eq_numeric_string_literal() {
    fn n(n: i32) -> Scalar {
        Scalar::Number(n.into())
    }

    let func_ctx = FunctionContext::default();
    let schema = Arc::new(TableSchema::new(vec![TableField::new(
        "a",
        TableDataType::Number(NumberDataType::Int32),
    )]));
    let stats = create_stats(&[("a", n(-2), n(3))], &schema);
    let expr = parse_expr("a = '4'", &[("a", Int32Type::data_type())]);
    let index = RangeIndex::try_create(func_ctx, &expr, schema, Default::default()).unwrap();

    assert!(!index.apply(&stats, None, None, None, |_| false).unwrap());
}

#[test]
fn test_range_index_prunes_nullable_integer_column_eq_numeric_string_literal() {
    fn n(n: i32) -> Scalar {
        Scalar::Number(n.into())
    }

    let func_ctx = FunctionContext::default();
    let schema = Arc::new(TableSchema::new(vec![TableField::new(
        "a",
        TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int32))),
    )]));
    let stats = create_stats(&[("a", n(-2), n(3))], &schema);
    let expr = parse_expr("a = '4'", &[("a", Int32Type::data_type().wrap_nullable())]);
    let index = RangeIndex::try_create(func_ctx, &expr, schema, Default::default()).unwrap();

    assert!(!index.apply(&stats, None, None, None, |_| false).unwrap());
}

/// `fold` tells the blocks where a filter is true for every row from those where it is false for
/// every row, and from the others.
#[test]
fn test_range_index_folds_string_comparisons_with_empty_string() {
    let s = |s: &str| Scalar::String(s.to_string());
    let func_ctx = FunctionContext::default();
    let schema = Arc::new(TableSchema::new(vec![
        TableField::new("u", TableDataType::String),
        TableField::new(
            "n",
            TableDataType::Nullable(Box::new(TableDataType::String)),
        ),
    ]));
    let columns = [
        ("u", DataType::String),
        ("n", DataType::String.wrap_nullable()),
    ];
    let fold = |filter: &str, u: (&str, &str), null_count: u64| {
        let mut stats = create_stats(&[("u", s(u.0), s(u.1)), ("n", s(u.0), s(u.1))], &schema);
        for stat in stats.values_mut() {
            stat.null_count = null_count;
        }
        let expr = parse_expr(filter, &columns);
        let index =
            RangeIndex::try_create(func_ctx.clone(), &expr, schema.clone(), Default::default())
                .unwrap();
        index.fold(&stats, None, None, None, |_| false).unwrap()
    };

    // Without an empty string in the block, `<> ''` and `> ''` hold for every row.
    for filter in ["u <> ''", "u > ''", "'' <> u", "'' < u", "u >= 'a'"] {
        assert_eq!(fold(filter, ("a", "z"), 0), Some(true), "{filter}");
        assert_eq!(fold(filter, ("", "z"), 0), None, "{filter}");
    }
    assert_eq!(fold("u = ''", ("a", "z"), 0), Some(false));
    assert_eq!(fold("u = ''", ("", ""), 0), Some(true));
    assert_eq!(fold("u <> ''", ("", ""), 0), Some(false));
    // A null row fails the filter.
    assert_eq!(fold("n <> ''", ("a", "z"), 0), Some(true));
    assert_eq!(fold("n <> ''", ("a", "z"), 3), None);
    // So do the lengths: positive when the min is not empty, exact for a single value.
    for filter in ["octet_length(u) > 0", "length(u) > 0", "length(u) >= 1"] {
        assert_eq!(fold(filter, ("a", "z"), 0), Some(true), "{filter}");
        assert_eq!(fold(filter, ("", "z"), 0), None, "{filter}");
    }
    assert_eq!(fold("octet_length(u) = 0", ("a", "z"), 0), Some(false));
    assert_eq!(fold("length(u) = 0", ("", "z"), 0), None);
    assert_eq!(
        fold("octet_length(u) = 3", ("数据", "数据"), 0),
        Some(false)
    );
    assert_eq!(fold("octet_length(u) = 6", ("数据", "数据"), 0), Some(true));
    assert_eq!(fold("length(u) = 2", ("数据", "数据"), 0), Some(true));
    assert_eq!(fold("length(u) > 5", ("a", "z"), 0), None);
    assert_eq!(fold("length(n) > 0", ("a", "z"), 3), None);
    // Every conjunct must hold.
    assert_eq!(fold("u <> '' and u < 'zz'", ("a", "z"), 0), Some(true));
    assert_eq!(fold("u <> '' and u < 'm'", ("a", "z"), 0), None);
}

/// `CAST(column AS type) = constant` is folded as `column = constant`, with the constant
/// converted to the type of the column, only when the conversion keeps the constant: `2.4` and
/// `'02'` convert to `2`, but no integer casts to them. Otherwise a block whose only value is
/// the converted constant would select every row, and its negation none.
#[test]
fn test_range_index_folds_cast_comparisons_with_exact_constants_only() {
    let func_ctx = FunctionContext::default();
    let schema = Arc::new(TableSchema::new(vec![
        TableField::new("a", TableDataType::Number(NumberDataType::Int32)),
        TableField::new("d", TableDataType::Date),
    ]));
    let columns = [("a", Int32Type::data_type()), ("d", DataType::Date)];
    // Every row of the block has `a = 2` and `d = '2020-01-01'`.
    let date = Scalar::Date(18262);
    let stats = create_stats(
        &[
            (
                "a",
                Scalar::Number(2i32.into()),
                Scalar::Number(2i32.into()),
            ),
            ("d", date.clone(), date),
        ],
        &schema,
    );
    let fold = |filter: &str| {
        // The planner folds the constants of a filter before it reaches the scan.
        let expr = parse_expr(filter, &columns);
        let (expr, _) = ConstantFolder::fold(Cow::Owned(expr), &func_ctx, &BUILTIN_FUNCTIONS);
        let index =
            RangeIndex::try_create(func_ctx.clone(), &expr, schema.clone(), Default::default())
                .unwrap();
        index.fold(&stats, None, None, None, |_| false).unwrap()
    };

    // The conversion keeps these constants.
    for filter in [
        "a::string = '2'",
        "a = 2.0",
        "a::int64 = 2",
        "d = '2020-01-01 00:00:00'::timestamp",
    ] {
        assert_eq!(fold(filter), Some(true), "{filter}");
        assert_eq!(fold(&format!("not({filter})")), Some(false), "{filter}");
    }
    // No value of the column casts to these: they are false on every row.
    for filter in [
        "a = 2.4",
        "a::string = '02'",
        "a::string = '+2'",
        "a::string = ' 2'",
        "d = '2020-01-01 12:00:00'::timestamp",
    ] {
        assert_ne!(fold(filter), Some(true), "{filter}");
        assert_ne!(fold(&format!("not({filter})")), Some(false), "{filter}");
    }

    // The rewrite itself. An implicit cast keeps the nullability of the column.
    let rewrites = |filter: &str, data_type: &DataType| {
        let expr = parse_expr(filter, &[("a", data_type.clone())]);
        let (expr, _) = ConstantFolder::fold(Cow::Owned(expr), &func_ctx, &BUILTIN_FUNCTIONS);
        let domains = HashMap::from([("a".to_string(), Domain::full(data_type))]);
        eliminate_cast(&expr, domains, &func_ctx).is_some()
    };
    let int = Int32Type::data_type();
    let nullable = int.wrap_nullable();
    for (filter, data_type, rewritten) in [
        ("a::string = '2'", &int, true),
        ("a::string = '02'", &int, false),
        ("a = 2.0", &int, true),
        ("a = 2.4", &int, false),
        ("a = 2.0", &nullable, true),
        ("a = 2.4", &nullable, false),
    ] {
        assert_eq!(
            rewrites(filter, data_type),
            rewritten,
            "{filter} {data_type}"
        );
    }
}

/// The statistics of a nested column are those of its leaves: a block whose arrays or maps are
/// all empty, or hold only nulls, has no min and max, but its arrays and maps are not null.
#[test]
fn test_range_index_keeps_blocks_of_empty_arrays_and_maps() {
    let func_ctx = FunctionContext::default();
    let int = TableDataType::Number(NumberDataType::Int32);
    let nullable_int = int.wrap_nullable();
    let map = |value: &TableDataType| {
        TableDataType::Map(Box::new(TableDataType::Tuple {
            fields_name: vec!["key".to_string(), "value".to_string()],
            fields_type: vec![TableDataType::String, value.clone()],
        }))
    };
    let schema = Arc::new(TableSchema::new(vec![
        TableField::new("arr", TableDataType::Array(Box::new(int.clone()))),
        TableField::new(
            "n_arr",
            TableDataType::Array(Box::new(nullable_int.clone())).wrap_nullable(),
        ),
        TableField::new("mp", map(&int)),
        TableField::new("n_mp", map(&nullable_int).wrap_nullable()),
    ]));
    let columns: Vec<(&str, DataType)> = schema
        .fields()
        .iter()
        .map(|field| (field.name().as_str(), DataType::from(field.data_type())))
        .collect();
    // No leaf has a non-null value.
    let stats: StatisticsOfColumns = schema
        .leaf_fields()
        .iter()
        .map(|field| {
            let stat = ColumnStatistics::new(Scalar::Null, Scalar::Null, 0, 0, None);
            (field.column_id(), stat)
        })
        .collect();
    for filter in [
        "length(arr) = 0",
        "arr = []",
        "arr is not null",
        "length(n_arr) = 0",
        "n_arr is not null",
        "n_arr is null",
        "map_size(mp) = 0",
        "mp is not null",
        "mp['k'] is null",
        "map_size(n_mp) = 0",
        "n_mp is not null",
        "n_mp is null",
    ] {
        let expr = parse_expr(filter, &columns);
        let index =
            RangeIndex::try_create(func_ctx.clone(), &expr, schema.clone(), Default::default())
                .unwrap();
        assert!(
            index.apply(&stats, Some(1), None, None, |_| false).unwrap(),
            "{filter}"
        );
    }
}

#[test]
fn test_range_index_prunes_by_virtual_column_statistics() {
    fn n(value: i32) -> Scalar {
        Scalar::Number(value.into())
    }

    // The virtual column is intentionally absent from the table schema. Its
    // statistics are supplied separately by the Fuse block metadata path.
    let schema = Arc::new(TableSchema::new(vec![TableField::new(
        "v",
        TableDataType::Variant,
    )]));
    let expr = parse_expr(r#""v.a" > 20"#, &[("v.a", Int32Type::data_type())]);
    let index = RangeIndex::try_create(
        FunctionContext::default(),
        &expr,
        schema,
        Default::default(),
    )
    .unwrap();
    let stats = VirtualColumnStatsOfNames::from([("v.a".to_string(), VirtualColumnStat {
        query_column_id: 3_000_000_000,
        min: n(1),
        max: n(10),
        null_count: 0,
        data_type: TableDataType::Number(NumberDataType::Int32),
    })]);

    assert!(
        !index
            .apply(&Default::default(), None, None, Some(&stats), |_| false)
            .unwrap()
    );
}

#[test]
fn test_range_index_prunes_typed_virtual_column_with_converted_statistics() {
    let schema = Arc::new(TableSchema::new(vec![TableField::new(
        "v",
        TableDataType::Variant,
    )]));
    // Typed virtual-column pushdown removes the outer Cast from the filter. The
    // expression therefore sees Int64 directly while block statistics retain
    // the materialized UInt64 physical type.
    let expr = parse_expr(r#""v.a" > 20"#, &[(
        "v.a",
        DataType::Number(NumberDataType::Int64),
    )]);
    let index = RangeIndex::try_create(
        FunctionContext::default(),
        &expr,
        schema,
        Default::default(),
    )
    .unwrap();
    let stats = VirtualColumnStatsOfNames::from([("v.a".to_string(), VirtualColumnStat {
        query_column_id: 3_000_000_000,
        min: Scalar::Number(1_u64.into()),
        max: Scalar::Number(10_u64.into()),
        null_count: 0,
        data_type: TableDataType::Number(NumberDataType::UInt64),
    })]);

    assert!(
        !index
            .apply(&Default::default(), None, None, Some(&stats), |_| false)
            .unwrap()
    );
}

#[test]
fn test_range_index_keeps_typed_virtual_column_when_statistics_cast_overflows() {
    let schema = Arc::new(TableSchema::new(vec![TableField::new(
        "v",
        TableDataType::Variant,
    )]));
    let expr = parse_expr(r#""v.a" < 0"#, &[(
        "v.a",
        DataType::Number(NumberDataType::Int64),
    )]);
    let index = RangeIndex::try_create(
        FunctionContext::default(),
        &expr,
        schema,
        Default::default(),
    )
    .unwrap();
    let stats = VirtualColumnStatsOfNames::from([("v.a".to_string(), VirtualColumnStat {
        query_column_id: 3_000_000_000,
        min: Scalar::Number((i64::MAX as u64).into()),
        max: Scalar::Number((i64::MAX as u64 + 1).into()),
        null_count: 0,
        data_type: TableDataType::Number(NumberDataType::UInt64),
    })]);

    assert!(
        index
            .apply(&Default::default(), None, None, Some(&stats), |_| false)
            .unwrap()
    );
}

#[test]
fn test_range_index_prunes_try_cast_virtual_column_by_physical_type() {
    fn n(value: u64) -> Scalar {
        Scalar::Number(value.into())
    }

    let schema = Arc::new(TableSchema::new(vec![TableField::new(
        "v",
        TableDataType::Variant,
    )]));
    let expr = parse_expr(r#"is_true(try_cast("v.a" as uint8) = 100)"#, &[(
        "v.a",
        DataType::Variant.wrap_nullable(),
    )]);
    let index = RangeIndex::try_create(
        FunctionContext::default(),
        &expr,
        schema,
        Default::default(),
    )
    .unwrap();
    let stats = VirtualColumnStatsOfNames::from([("v.a".to_string(), VirtualColumnStat {
        query_column_id: 3_000_000_000,
        min: n(1),
        max: n(8),
        null_count: 0,
        data_type: TableDataType::Number(NumberDataType::UInt64),
    })]);

    assert!(
        !index
            .apply(&Default::default(), None, None, Some(&stats), |_| false)
            .unwrap()
    );
}

#[test]
fn test_range_index_keeps_variant_function_with_typed_virtual_column_statistics() {
    fn n(value: u64) -> Scalar {
        Scalar::Number(value.into())
    }

    let schema = Arc::new(TableSchema::new(vec![TableField::new(
        "v",
        TableDataType::Variant,
    )]));
    let expr = parse_expr(r#"json_typeof("v.a") = 'string'"#, &[(
        "v.a",
        DataType::Variant.wrap_nullable(),
    )]);
    let index = RangeIndex::try_create(
        FunctionContext::default(),
        &expr,
        schema,
        Default::default(),
    )
    .unwrap();
    let stats = VirtualColumnStatsOfNames::from([("v.a".to_string(), VirtualColumnStat {
        query_column_id: 3_000_000_000,
        min: n(1),
        max: n(8),
        null_count: 0,
        data_type: TableDataType::Number(NumberDataType::UInt64),
    })]);

    assert!(
        index
            .apply(&Default::default(), None, None, Some(&stats), |_| false)
            .unwrap()
    );
}

#[test]
fn test_range_index_keeps_mixed_cast_and_variant_function_virtual_column_references() {
    fn n(value: u64) -> Scalar {
        Scalar::Number(value.into())
    }

    let schema = Arc::new(TableSchema::new(vec![TableField::new(
        "v",
        TableDataType::Variant,
    )]));
    let expr = parse_expr(
        r#"is_true(try_cast("v.a" as uint8) = 100) AND json_typeof("v.a") = 'string'"#,
        &[("v.a", DataType::Variant.wrap_nullable())],
    );
    let index = RangeIndex::try_create(
        FunctionContext::default(),
        &expr,
        schema,
        Default::default(),
    )
    .unwrap();
    let stats = VirtualColumnStatsOfNames::from([("v.a".to_string(), VirtualColumnStat {
        query_column_id: 3_000_000_000,
        min: n(1),
        max: n(8),
        null_count: 0,
        data_type: TableDataType::Number(NumberDataType::UInt64),
    })]);

    assert!(
        index
            .apply(&Default::default(), None, None, Some(&stats), |_| false)
            .unwrap()
    );
}

#[test]
fn test_range_index_keeps_without_virtual_column_statistics() {
    let schema = Arc::new(TableSchema::new(vec![TableField::new(
        "v",
        TableDataType::Variant,
    )]));
    let expr = parse_expr(r#""v.a" > 20"#, &[("v.a", Int32Type::data_type())]);
    let index = RangeIndex::try_create(
        FunctionContext::default(),
        &expr,
        schema,
        Default::default(),
    )
    .unwrap();

    assert!(
        index
            .apply(&Default::default(), None, None, None, |_| false)
            .unwrap()
    );
}

#[test]
fn test_range_index_keeps_nullable_boolean_cast_under_is_true() {
    let func_ctx = FunctionContext::default();
    let schema = Arc::new(TableSchema::new(vec![TableField::new(
        "b",
        TableDataType::Boolean,
    )]));
    let stats = create_stats(
        &[("b", Scalar::Boolean(false), Scalar::Boolean(true))],
        &schema,
    );
    let nullable_boolean = DataType::Boolean.wrap_nullable();
    let column = Expr::ColumnRef(ColumnRef {
        span: None,
        id: "b".to_string(),
        data_type: DataType::Boolean,
        display_name: "b".to_string(),
    });
    let cast = Expr::Cast(Cast {
        span: None,
        is_try: false,
        expr: Box::new(column),
        dest_type: nullable_boolean.clone(),
    });
    let constant = Expr::Constant(Constant {
        span: None,
        scalar: Scalar::Boolean(true),
        data_type: nullable_boolean,
    });
    let eq_expr =
        check_function(None, "eq", &[], vec![cast, constant], &BUILTIN_FUNCTIONS).unwrap();
    let expr = check_function(None, "is_true", &[], vec![eq_expr], &BUILTIN_FUNCTIONS).unwrap();
    let inverted_expr =
        check_function(None, "not", &[], vec![expr.clone()], &BUILTIN_FUNCTIONS).unwrap();
    let input_domains = [("b".to_string(), Domain::full(&DataType::Boolean))]
        .into_iter()
        .collect();

    let rewritten_expr = eliminate_cast(&expr, input_domains, &FunctionContext::default()).unwrap();
    assert_eq!(rewritten_expr.data_type(), &DataType::Boolean);
    let index = RangeIndex::try_create(func_ctx.clone(), &expr, schema.clone(), Default::default())
        .unwrap();

    assert!(index.apply(&stats, None, None, None, |_| false).unwrap());

    let inverted_index =
        RangeIndex::try_create(func_ctx, &inverted_expr, schema, Default::default()).unwrap();
    assert!(
        inverted_index
            .apply(&stats, None, None, None, |_| false)
            .unwrap()
    );
}

#[test]
fn test_range_index_plain_predicate_without_rewrite_candidates() {
    // `site_code = '2815' and contains([1, 5, 9], account)` contains no
    // cast-elimination candidate, so `apply` runs without the rewrite pass;
    // pruning decisions must stay identical to the general path.
    let func_ctx = FunctionContext::default();
    let schema = Arc::new(TableSchema::new(vec![
        TableField::new("site_code", TableDataType::String),
        TableField::new("account", TableDataType::Number(NumberDataType::Int64)),
    ]));

    let site_code = Expr::ColumnRef(ColumnRef {
        span: None,
        id: "site_code".to_string(),
        data_type: DataType::String,
        display_name: "site_code".to_string(),
    });
    let account = Expr::ColumnRef(ColumnRef {
        span: None,
        id: "account".to_string(),
        data_type: DataType::Number(NumberDataType::Int64),
        display_name: "account".to_string(),
    });
    let target = Expr::Constant(Constant {
        span: None,
        scalar: Scalar::String("2815".to_string()),
        data_type: DataType::String,
    });
    let in_list = Expr::Constant(Constant {
        span: None,
        scalar: Scalar::Array(Int64Type::from_data(vec![1i64, 5, 9])),
        data_type: DataType::Array(Box::new(DataType::Number(NumberDataType::Int64))),
    });
    let eq = check_function(None, "eq", &[], vec![site_code, target], &BUILTIN_FUNCTIONS).unwrap();
    let contains = check_function(
        None,
        "contains",
        &[],
        vec![in_list, account],
        &BUILTIN_FUNCTIONS,
    )
    .unwrap();
    let expr = check_function(
        None,
        "and_filters",
        &[],
        vec![eq, contains],
        &BUILTIN_FUNCTIONS,
    )
    .unwrap();

    let index =
        RangeIndex::try_create(func_ctx, &expr, schema.clone(), Default::default()).unwrap();

    let site_code_id = schema.leaf_columns_of(&"site_code".to_string())[0];
    let account_id = schema.leaf_columns_of(&"account".to_string())[0];
    let make_stats = |site_min: &str, site_max: &str, account_min: i64, account_max: i64| {
        let mut stats = StatisticsOfColumns::default();
        stats.insert(
            site_code_id,
            ColumnStatistics::new(
                Scalar::String(site_min.to_string()),
                Scalar::String(site_max.to_string()),
                0,
                0,
                None,
            ),
        );
        stats.insert(
            account_id,
            ColumnStatistics::new(
                Scalar::Number(account_min.into()),
                Scalar::Number(account_max.into()),
                0,
                0,
                None,
            ),
        );
        stats
    };

    // Pruned by the first conjunct: '2815' is outside [3000, 3100].
    let stats = make_stats("3000", "3100", 0, 100);
    assert!(!index.apply(&stats, None, None, None, |_| false).unwrap());
    // Kept: both conjuncts overlap the block ranges.
    let stats = make_stats("2800", "2900", 0, 100);
    assert!(index.apply(&stats, None, None, None, |_| false).unwrap());
    // Pruned by the second conjunct: [1000, 2000] misses every in-list value.
    let stats = make_stats("2800", "2900", 1000, 2000);
    assert!(!index.apply(&stats, None, None, None, |_| false).unwrap());
}

#[test]
fn test_range_index_rewrites_candidates_nested_under_and() {
    // The rewrite candidates sit below `and`; the candidate detection must
    // find them so the rewrite pass still runs and prunes the block.
    fn n(n: i32) -> Scalar {
        Scalar::Number(n.into())
    }

    let fields = vec![
        TableField::new("a", TableDataType::Number(NumberDataType::Int32)),
        TableField::new("b", TableDataType::Number(NumberDataType::Int32)),
    ];
    let schema = Arc::new(TableSchema::new(fields));
    let stats = create_stats(&[("a", n(-2), n(3)), ("b", n(-2), n(3))], &schema);
    let columns = [("a", Int32Type::data_type()), ("b", Int32Type::data_type())];

    // `a = '4'` rewrites to `a = 4`, which is outside [-2, 3].
    for text in ["b = 1 and a = '4'", "b = 1 and to_string(a) = '4'"] {
        let expr = parse_expr(text, &columns);
        let index = RangeIndex::try_create(
            FunctionContext::default(),
            &expr,
            schema.clone(),
            Default::default(),
        )
        .unwrap();
        assert!(
            !index.apply(&stats, None, None, None, |_| false).unwrap(),
            "{text} should prune the block"
        );
    }
}

#[test]
fn test_range_index_int_column_string_literal_with_contains() {
    // Production shape: Int32 `site_code` compared against a String literal
    // (a cast-elimination rewrite candidate, hoisted at creation) combined
    // with `contains` over an in-list.
    fn n(n: i32) -> Scalar {
        Scalar::Number(n.into())
    }

    let func_ctx = FunctionContext::default();
    let schema = Arc::new(TableSchema::new(vec![
        TableField::new("site_code", TableDataType::Number(NumberDataType::Int32)),
        TableField::new("account", TableDataType::Number(NumberDataType::Int64)),
    ]));

    let site_code = Expr::ColumnRef(ColumnRef {
        span: None,
        id: "site_code".to_string(),
        data_type: DataType::Number(NumberDataType::Int32),
        display_name: "site_code".to_string(),
    });
    let account = Expr::ColumnRef(ColumnRef {
        span: None,
        id: "account".to_string(),
        data_type: DataType::Number(NumberDataType::Int64),
        display_name: "account".to_string(),
    });
    let target = Expr::Constant(Constant {
        span: None,
        scalar: Scalar::String("2815".to_string()),
        data_type: DataType::String,
    });
    let in_list = Expr::Constant(Constant {
        span: None,
        scalar: Scalar::Array(Int64Type::from_data(vec![1i64, 5, 9])),
        data_type: DataType::Array(Box::new(DataType::Number(NumberDataType::Int64))),
    });
    let eq = check_function(None, "eq", &[], vec![site_code, target], &BUILTIN_FUNCTIONS).unwrap();
    let contains = check_function(
        None,
        "contains",
        &[],
        vec![in_list, account],
        &BUILTIN_FUNCTIONS,
    )
    .unwrap();
    let expr = check_function(
        None,
        "and_filters",
        &[],
        vec![eq, contains],
        &BUILTIN_FUNCTIONS,
    )
    .unwrap();

    let index =
        RangeIndex::try_create(func_ctx, &expr, schema.clone(), Default::default()).unwrap();

    let site_code_id = schema.leaf_columns_of(&"site_code".to_string())[0];
    let account_id = schema.leaf_columns_of(&"account".to_string())[0];
    let make_stats = |site_min: i32, site_max: i32, account_min: i64, account_max: i64| {
        let mut stats = StatisticsOfColumns::default();
        stats.insert(
            site_code_id,
            ColumnStatistics::new(n(site_min), n(site_max), 0, 0, None),
        );
        stats.insert(
            account_id,
            ColumnStatistics::new(
                Scalar::Number(account_min.into()),
                Scalar::Number(account_max.into()),
                0,
                0,
                None,
            ),
        );
        stats
    };

    // Pruned by the first conjunct: 2815 is outside [3000, 3100].
    let stats = make_stats(3000, 3100, 0, 100);
    assert!(!index.apply(&stats, None, None, None, |_| false).unwrap());
    // Kept: both conjuncts overlap the block ranges.
    let stats = make_stats(2800, 2900, 0, 100);
    assert!(index.apply(&stats, None, None, None, |_| false).unwrap());
    // Pruned by the second conjunct: [1000, 2000] misses every in-list value.
    let stats = make_stats(2800, 2900, 1000, 2000);
    assert!(!index.apply(&stats, None, None, None, |_| false).unwrap());
}

#[test]
fn test_range_index_dates() -> anyhow::Result<()> {
    let mut mint = Mint::new("tests/it/testdata");
    let file = &mut mint.new_goldenfile("test_range_index_dates.txt").unwrap();

    // Date scalar helper
    fn date_scalar(days: i32) -> Scalar {
        Scalar::Date(days)
    }

    // Timestamp scalar helper
    fn timestamp_scalar(micros: i64) -> Scalar {
        Scalar::Timestamp(micros)
    }

    // Test date ranges
    let date_domains = &[
        ("dt", date_scalar(18000), date_scalar(18010)), // ~2019-04-26 to 2019-05-06
    ];

    run_text_with_schema(
        file,
        "dt > '2019-05-01' and dt < '2019-04-30'",
        date_domains,
        vec![TableField::new("dt", TableDataType::Date)],
    );

    run_text_with_schema(
        file,
        "dt = '2019-05-01' and dt < '2019-04-30'",
        date_domains,
        vec![TableField::new("dt", TableDataType::Date)],
    );

    run_text_with_schema(
        file,
        "dt >= '2019-05-02' and dt <= '2019-05-01'",
        date_domains,
        vec![TableField::new("dt", TableDataType::Date)],
    );

    // Non-mutual exclusion cases
    run_text_with_schema(
        file,
        "dt >= '2019-04-28' and dt <= '2019-05-03'",
        date_domains,
        vec![TableField::new("dt", TableDataType::Date)],
    );

    // Test timestamp ranges
    let ts_domains = &[
        (
            "ts",
            timestamp_scalar(1556668800000000),
            timestamp_scalar(1556755200000000),
        ), // 2019-05-01 to 2019-05-02
    ];

    run_text_with_schema(
        file,
        "ts > '2019-05-01 12:00:00' and ts < '2019-05-01 06:00:00'",
        ts_domains,
        vec![TableField::new("ts", TableDataType::Timestamp)],
    );

    run_text_with_schema(
        file,
        "ts = '2019-05-01 12:00:00' and ts != '2019-05-01 12:00:00'",
        ts_domains,
        vec![TableField::new("ts", TableDataType::Timestamp)],
    );

    Ok(())
}

#[test]
fn test_range_index_strings() -> anyhow::Result<()> {
    let mut mint = Mint::new("tests/it/testdata");
    let file = &mut mint.new_goldenfile("test_range_index_strings.txt").unwrap();

    // String scalar helper
    fn string_scalar(s: &str) -> Scalar {
        Scalar::String(s.to_string())
    }

    // Test date ranges
    let string_domains = &[("s", string_scalar("aaefg"), string_scalar("zzefg"))];
    run_text_with_schema(file, "s > 'efg' and s = 'efg'", string_domains, vec![
        TableField::new("s", TableDataType::String),
    ]);

    run_text_with_schema(file, "s > 'aaefg' and s < 'zzefg'", string_domains, vec![
        TableField::new("s", TableDataType::String),
    ]);
    Ok(())
}

#[test]
fn test_range_index_spatial() -> anyhow::Result<()> {
    let mut mint = Mint::new("tests/it/testdata");
    let file = &mut mint.new_goldenfile("test_range_index_spatial.txt").unwrap();

    let schema = Arc::new(TableSchema::new(vec![TableField::new(
        "g",
        TableDataType::Geometry,
    )]));
    let spatial_stats = build_spatial_stats(&schema, 0.0, 0.0, 10.0, 10.0, 0, false);

    run_text_spatial(
        file,
        "st_intersects(g, to_geometry('POLYGON((20 20, 20 30, 30 30, 30 20, 20 20))'))",
        schema.clone(),
        Some(spatial_stats.clone()),
    );
    run_text_spatial(
        file,
        "st_intersects(g, to_geometry('POLYGON((5 5, 5 15, 15 15, 15 5, 5 5))'))",
        schema.clone(),
        Some(spatial_stats.clone()),
    );
    run_text_spatial(
        file,
        "st_contains(g, to_geometry('POLYGON((-1 -1, -1 12, 12 12, 12 -1, -1 -1))'))",
        schema.clone(),
        Some(spatial_stats.clone()),
    );
    run_text_spatial(
        file,
        "st_contains(g, to_geometry('POLYGON((1 1, 1 2, 2 2, 2 1, 1 1))'))",
        schema.clone(),
        Some(spatial_stats.clone()),
    );
    run_text_spatial(
        file,
        "st_within(g, to_geometry('POLYGON((-1 -1, -1 12, 12 12, 12 -1, -1 -1))'))",
        schema.clone(),
        Some(spatial_stats.clone()),
    );
    run_text_spatial(
        file,
        "st_within(g, to_geometry('POLYGON((1 1, 1 12, 12 12, 12 1, 1 1))'))",
        schema.clone(),
        Some(spatial_stats.clone()),
    );
    run_text_spatial(
        file,
        "st_within(g, to_geometry('POLYGON((0 0, 0 10, 10 10, 10 0, 0 0))'))",
        schema.clone(),
        Some(spatial_stats.clone()),
    );
    run_text_spatial(
        file,
        "st_within(g, to_geometry('POINT(1 1)'))",
        schema.clone(),
        Some(spatial_stats.clone()),
    );
    run_text_spatial(
        file,
        "st_covers(g, to_geometry('POLYGON((-1 -1, -1 12, 12 12, 12 -1, -1 -1))'))",
        schema.clone(),
        Some(spatial_stats.clone()),
    );
    run_text_spatial(
        file,
        "st_covers(g, to_geometry('POLYGON((1 1, 1 2, 2 2, 2 1, 1 1))'))",
        schema.clone(),
        Some(spatial_stats.clone()),
    );
    run_text_spatial(
        file,
        "st_coveredby(g, to_geometry('POLYGON((-1 -1, -1 12, 12 12, 12 -1, -1 -1))'))",
        schema.clone(),
        Some(spatial_stats.clone()),
    );
    run_text_spatial(
        file,
        "st_coveredby(g, to_geometry('POLYGON((1 1, 1 12, 12 12, 12 1, 1 1))'))",
        schema.clone(),
        Some(spatial_stats.clone()),
    );
    run_text_spatial(
        file,
        "st_dwithin(g, to_geometry('POINT(20 20)'), 9.9)",
        schema.clone(),
        Some(spatial_stats.clone()),
    );
    run_text_spatial(
        file,
        "st_dwithin(g, to_geometry('POINT(20 20)'), 10.2)",
        schema.clone(),
        Some(spatial_stats.clone()),
    );
    run_text_spatial(
        file,
        "st_dwithin(g, to_geometry('LINESTRING(12 2, 12 8)'), 1.9)",
        schema.clone(),
        Some(spatial_stats.clone()),
    );
    run_text_spatial(
        file,
        "st_dwithin(g, to_geometry('LINESTRING(12 2, 12 8)'), 2.0)",
        schema.clone(),
        Some(spatial_stats.clone()),
    );
    run_text_spatial(
        file,
        "st_dwithin(g, to_geometry('POLYGON((20 0, 22 0, 22 2, 20 2, 20 0))'), 9.9)",
        schema.clone(),
        Some(spatial_stats.clone()),
    );
    run_text_spatial(
        file,
        "st_dwithin(g, to_geometry('POLYGON((20 0, 22 0, 22 2, 20 2, 20 0))'), 10.0)",
        schema.clone(),
        Some(spatial_stats.clone()),
    );

    let spatial_stats_4326 = build_spatial_stats(&schema, 0.0, 0.0, 10.0, 10.0, 4326, false);
    run_text_spatial(
        file,
        "st_intersects(g, to_geometry('POINT(1 1)'))",
        schema.clone(),
        Some(spatial_stats_4326),
    );

    Ok(())
}

fn run_text_with_schema(
    file: &mut impl Write,
    text: &str,
    domains: &[(&str, Scalar, Scalar)],
    fields: Vec<TableField>,
) {
    let func_ctx = FunctionContext::default();
    let schema = Arc::new(TableSchema::new(fields.clone()));
    let stats = create_stats(domains, &schema);

    let columns: Vec<(&str, DataType)> = fields
        .iter()
        .map(|f| (f.name().as_str(), f.data_type().into()))
        .collect();

    let expr = parse_expr(text, &columns);
    let index = RangeIndex::try_create(func_ctx, &expr, schema, Default::default()).unwrap();

    writeln!(file, "text      : {text}").unwrap();
    writeln!(file, "expr      : {expr}").unwrap();

    match index.apply(&stats, None, None, None, |_| false) {
        Err(err) => {
            writeln!(file, "err       : {err}").unwrap();
        }
        Ok(keep) => {
            writeln!(file, "keep      : {keep}").unwrap();
        }
    };
    writeln!(file).unwrap();
}

fn create_stats(domains: &[(&str, Scalar, Scalar)], schema: &TableSchema) -> StatisticsOfColumns {
    domains
        .iter()
        .map(|(name, min, max)| {
            (
                schema.leaf_columns_of(&name.to_string())[0],
                ColumnStatistics {
                    min: min.clone(),
                    max: max.clone(),
                    null_count: 0,
                    in_memory_size: 1000,
                    distinct_of_values: None,
                },
            )
        })
        .collect()
}

fn run_text(file: &mut impl Write, text: &str, domains: &[(&str, Scalar, Scalar)]) {
    let func_ctx = FunctionContext::default();

    let schema = Arc::new(TableSchema::new(vec![
        TableField::new("a", TableDataType::Number(NumberDataType::Int32)),
        TableField::new("b", TableDataType::Number(NumberDataType::Int32)),
    ]));

    let stats = create_stats(domains, &schema);

    let columns = [("a", Int32Type::data_type()), ("b", Int32Type::data_type())];
    let expr = parse_expr(text, &columns);

    let index = RangeIndex::try_create(func_ctx, &expr, schema, Default::default()).unwrap();

    writeln!(file, "text      : {text}").unwrap();
    writeln!(file, "expr      : {expr}").unwrap();

    match index.apply(&stats, None, None, None, |_| false) {
        Err(err) => {
            writeln!(file, "err       : {err}").unwrap();
        }

        Ok(keep) => {
            writeln!(file, "keep      : {keep}").unwrap();
        }
    };
    writeln!(file).unwrap();
}

fn run_text_spatial(
    file: &mut impl Write,
    text: &str,
    schema: Arc<TableSchema>,
    spatial_stats: Option<StatisticsOfSpatialColumns>,
) {
    let func_ctx = FunctionContext::default();
    let stats = HashMap::new();

    let columns = [("g", DataType::Geometry)];
    let expr = parse_expr(text, &columns);
    let (folded_expr, _) =
        ConstantFolder::fold(Cow::Borrowed(&expr), &func_ctx, &BUILTIN_FUNCTIONS);
    let index = RangeIndex::try_create(func_ctx, &folded_expr, schema, Default::default()).unwrap();

    writeln!(file, "text      : {text}").unwrap();
    writeln!(file, "expr      : {expr}").unwrap();
    writeln!(file, "spatial   : {spatial_stats:?}").unwrap();

    match index.apply(&stats, None, spatial_stats.as_ref(), None, |_| false) {
        Err(err) => {
            writeln!(file, "err       : {err}").unwrap();
        }
        Ok(keep) => {
            writeln!(file, "keep      : {keep}").unwrap();
        }
    };
    writeln!(file).unwrap();
}

fn build_spatial_stats(
    schema: &TableSchema,
    min_x: f64,
    min_y: f64,
    max_x: f64,
    max_y: f64,
    srid: i32,
    has_null: bool,
) -> StatisticsOfSpatialColumns {
    let column_id = schema.column_id_of("g").unwrap();
    let stats = SpatialStatistics {
        min_x: OrderedFloat(min_x),
        min_y: OrderedFloat(min_y),
        max_x: OrderedFloat(max_x),
        max_y: OrderedFloat(max_y),
        srid,
        has_null,
        has_empty_rect: false,
        is_valid: true,
    };
    [(column_id, stats)].into_iter().collect()
}

fn column_stats(min: Scalar, max: Scalar, null_count: u64) -> ColumnStatistics {
    ColumnStatistics::new(min, max, null_count, 0, None)
}

/// Whether `text` may hold over `row_count` rows of a column `a` of type `ty`
/// whose only leaf has the statistics `stats`. As in a pushed-down filter, a
/// comparison of a nullable column has to be wrapped in `is_true`: only an
/// expression that folds to false rules the rows out.
fn keeps(text: &str, ty: &TableDataType, stats: ColumnStatistics, row_count: Option<u64>) -> bool {
    let schema = Arc::new(TableSchema::new(vec![TableField::new("a", ty.clone())]));
    let leaf = schema.leaf_columns_of(&"a".to_string())[0];
    let expr = parse_expr(text, &[("a", ty.into())]);
    let index = RangeIndex::try_create(
        FunctionContext::default(),
        &expr,
        schema,
        Default::default(),
    )
    .unwrap();
    index
        .apply(
            &HashMap::from([(leaf, stats)]),
            row_count,
            None,
            None,
            |_| false,
        )
        .unwrap()
}

#[test]
fn test_range_index_tells_all_null_by_null_count() {
    let ty = TableDataType::Number(NumberDataType::Int32).wrap_nullable();
    let null_bounds = || column_stats(Scalar::Null, Scalar::Null, 10);

    // Every row is null.
    assert!(!keeps("is_true(a = 1)", &ty, null_bounds(), Some(10)));
    assert!(!keeps("a is not null", &ty, null_bounds(), Some(10)));
    assert!(keeps("a is null", &ty, null_bounds(), Some(10)));

    // Null bounds over rows that are not all null, or over an unknown number
    // of rows, are unknown bounds: the rows may hold any value.
    for row_count in [Some(11), None] {
        assert!(keeps("is_true(a = 1)", &ty, null_bounds(), row_count));
        assert!(keeps("a is not null", &ty, null_bounds(), row_count));
        assert!(keeps("a is null", &ty, null_bounds(), row_count));
    }
}

#[test]
fn test_range_index_string_without_upper_bound() {
    for ty in [TableDataType::String, TableDataType::String.wrap_nullable()] {
        for row_count in [Some(5), None] {
            let open = || column_stats(Scalar::String("b".to_string()), Scalar::Null, 0);
            // Nothing bounds the values from above.
            assert!(keeps("a > 'zzz'", &ty, open(), row_count));
            assert!(keeps("a = 'c'", &ty, open(), row_count));
            // The lower bound still holds.
            assert!(!keeps("a < 'b'", &ty, open(), row_count));
            assert!(!keeps("a = 'a'", &ty, open(), row_count));
        }
    }
}

#[test]
fn test_range_index_null_bounds_of_non_nullable_column() {
    let unknown = || column_stats(Scalar::Null, Scalar::Null, 0);
    let int = TableDataType::Number(NumberDataType::Int32);
    assert!(keeps("a = 1", &int, unknown(), Some(3)));
    assert!(keeps("a = 'x'", &TableDataType::String, unknown(), Some(3)));
}

#[test]
fn test_range_index_nested_leaf_does_not_tell_row_nulls() {
    let int = TableDataType::Number(NumberDataType::Int32);
    let n = |n: i32| Scalar::Number(n.into());

    // The leaf of an array describes elements. A row holding `[]` has no
    // element at all, and a row holding `[NULL]` has as many null elements as
    // there are rows; neither makes the array itself null.
    let array = TableDataType::Array(Box::new(int.wrap_nullable())).wrap_nullable();
    for element_nulls in [0, 1] {
        let elements = column_stats(Scalar::Null, Scalar::Null, element_nulls);
        assert!(keeps("a is not null", &array, elements.clone(), Some(1)));
        assert!(keeps("a is null", &array, elements, Some(1)));
    }

    // The leaf of a tuple does not see the nulls of the tuple: a null field
    // does not make the tuple null, and a field without nulls does not make
    // the tuple non-null.
    let tuple = |field: TableDataType| {
        TableDataType::Tuple {
            fields_name: vec!["x".to_string()],
            fields_type: vec![field],
        }
        .wrap_nullable()
    };
    let null_field = column_stats(Scalar::Null, Scalar::Null, 1);
    assert!(keeps(
        "a is not null",
        &tuple(int.wrap_nullable()),
        null_field,
        Some(1)
    ));
    let no_nulls = column_stats(n(0), n(0), 0);
    assert!(keeps("a is null", &tuple(int), no_nulls, Some(1)));
}

#[test]
fn test_range_index_default_of_absent_column() {
    let ty = TableDataType::Number(NumberDataType::Int32).wrap_nullable();
    let schema = Arc::new(TableSchema::new(vec![TableField::new("a", ty.clone())]));
    // The rows of a block that does not store the column read as its default.
    let keeps_rows = |text: &str, default: Scalar, row_count: Option<u64>| {
        let expr = parse_expr(text, &[("a", (&ty).into())]);
        let default_stats = HashMap::from([(0, column_stats(default.clone(), default, 0))]);
        let index = RangeIndex::try_create(
            FunctionContext::default(),
            &expr,
            schema.clone(),
            default_stats,
        )
        .unwrap();
        index
            .apply(&HashMap::new(), row_count, None, None, |_| true)
            .unwrap()
    };
    let keeps = |text: &str, default: Scalar| keeps_rows(text, default, Some(3));

    assert!(!keeps("a is not null", Scalar::Null));
    assert!(!keeps("is_true(a = 7)", Scalar::Null));
    assert!(keeps("a is null", Scalar::Null));

    let seven = Scalar::Number(7_i32.into());
    assert!(keeps("is_true(a = 7)", seven.clone()));
    assert!(!keeps("is_true(a = 8)", seven.clone()));
    assert!(!keeps("a is null", seven.clone()));

    // Without a row count a NULL default gives the column no statistics:
    // nothing shows how many rows read as NULL, and nothing is pruned.
    assert!(keeps_rows("a is null", Scalar::Null, None));
    assert!(keeps_rows("a is not null", Scalar::Null, None));
    assert!(keeps_rows("is_true(a = 7)", Scalar::Null, None));
    // Another default bounds the column whatever the number of rows.
    assert!(!keeps_rows("is_true(a = 8)", seven.clone(), None));
    assert!(!keeps_rows("a is null", seven, None));
}

#[test]
fn test_range_index_contains_cast_int64_and_gap_pruning() {
    let func_ctx = FunctionContext::default();
    let schema = Arc::new(TableSchema::new(vec![
        TableField::new("cust_id", TableDataType::Number(NumberDataType::Int64)),
        TableField::new(
            "cust_id_null",
            TableDataType::Number(NumberDataType::Int64).wrap_nullable(),
        ),
    ]));
    let columns = [
        ("cust_id", DataType::Number(NumberDataType::Int64)),
        (
            "cust_id_null",
            DataType::Number(NumberDataType::Int64).wrap_nullable(),
        ),
    ];

    for sql in [
        "contains(split('100,500000,900000', ','), CAST(cust_id AS STRING))",
        "contains(split('100,500000,900000', ','), to_string(cust_id))",
        "is_true(contains(split('100,500000,900000', ','), CAST(cust_id_null AS STRING NULL)))",
    ] {
        let raw = parse_expr(sql, &columns);
        let (expr, _) =
            ConstantFolder::fold(std::borrow::Cow::Owned(raw), &func_ctx, &BUILTIN_FUNCTIONS);
        let index =
            RangeIndex::try_create(func_ctx.clone(), &expr, schema.clone(), Default::default())
                .unwrap();

        let col_name = if sql.contains("cust_id_null") {
            "cust_id_null"
        } else {
            "cust_id"
        };
        let col_id = schema.leaf_columns_of(&col_name.to_string())[0];
        let eval_range = |min: i64, max: i64, null_count: u64, row_count: Option<u64>| {
            let mut stats = StatisticsOfColumns::default();
            stats.insert(
                col_id,
                column_stats(
                    Scalar::Number(min.into()),
                    Scalar::Number(max.into()),
                    null_count,
                ),
            );
            index
                .apply(&stats, row_count, None, None, |_| false)
                .unwrap()
        };

        // Below minimum -> pruned.
        assert!(!eval_range(10, 50, 0, Some(100)), "{sql}: [10,50]");
        // Gap between 100 and 500000 -> pruned by sorted binary-search range pruning!
        assert!(
            !eval_range(200, 400000, 0, Some(100)),
            "{sql}: [200,400000]"
        );
        // Overlaps 500000 -> kept.
        assert!(
            eval_range(499999, 500001, 0, Some(100)),
            "{sql}: [499999,500001]"
        );
        // Gap between 500000 and 900000 -> pruned!
        assert!(
            !eval_range(500001, 899999, 10, Some(100)),
            "{sql}: [500001,899999]"
        );
        // Above maximum -> pruned.
        assert!(
            !eval_range(1000000, 2000000, 0, Some(100)),
            "{sql}: [1M,2M]"
        );

        if col_name == "cust_id_null" {
            // All-NULL block -> pruned!
            let mut stats = StatisticsOfColumns::default();
            stats.insert(col_id, column_stats(Scalar::Null, Scalar::Null, 100));
            assert!(
                !index
                    .apply(&stats, Some(100), None, None, |_| false)
                    .unwrap(),
                "{sql}: all-null block"
            );
        }
    }
}

#[test]
fn test_range_index_contains_cast_decimal_to_string() {
    use databend_common_expression::types::DecimalDataType;
    use databend_common_expression::types::DecimalScalar;
    use databend_common_expression::types::DecimalSize;

    let func_ctx = FunctionContext::default();
    let dec_scale0 = DecimalSize::new(38, 0).unwrap();
    let dec_scale9 = DecimalSize::new(38, 9).unwrap();

    let schema = Arc::new(TableSchema::new(vec![
        TableField::new(
            "d0",
            TableDataType::Decimal(DecimalDataType::Decimal128(dec_scale0)),
        ),
        TableField::new(
            "d9",
            TableDataType::Decimal(DecimalDataType::Decimal128(dec_scale9)),
        ),
        TableField::new(
            "d0_null",
            TableDataType::Decimal(DecimalDataType::Decimal128(dec_scale0)).wrap_nullable(),
        ),
    ]));
    let columns = [
        ("d0", DataType::Decimal(dec_scale0)),
        ("d9", DataType::Decimal(dec_scale9)),
        ("d0_null", DataType::Decimal(dec_scale0).wrap_nullable()),
    ];

    // 1. Decimal(38, 0): integer strings round-trip cleanly and prune gaps!
    let raw = parse_expr(
        "contains(split('100,500000,900000', ','), CAST(d0 AS STRING))",
        &columns,
    );
    let (expr, _) =
        ConstantFolder::fold(std::borrow::Cow::Owned(raw), &func_ctx, &BUILTIN_FUNCTIONS);
    let index = RangeIndex::try_create(func_ctx.clone(), &expr, schema.clone(), Default::default())
        .unwrap();
    let d0_id = schema.leaf_columns_of(&"d0".to_string())[0];
    let eval_d0 = |min: i128, max: i128| {
        let mut stats = StatisticsOfColumns::default();
        stats.insert(
            d0_id,
            column_stats(
                Scalar::Decimal(DecimalScalar::Decimal128(min, dec_scale0)),
                Scalar::Decimal(DecimalScalar::Decimal128(max, dec_scale0)),
                0,
            ),
        );
        index
            .apply(&stats, Some(100), None, None, |_| false)
            .unwrap()
    };
    assert!(!eval_d0(200, 400000));
    assert!(eval_d0(400000, 600000));
    assert!(!eval_d0(600000, 800000));

    // 2. Nullable Decimal(38, 0): works with is_true(...) wrapper.
    let raw_null = parse_expr(
        "is_true(contains(split('100,500000', ','), CAST(d0_null AS STRING NULL)))",
        &columns,
    );
    let (expr_null, _) = ConstantFolder::fold(
        std::borrow::Cow::Owned(raw_null),
        &func_ctx,
        &BUILTIN_FUNCTIONS,
    );
    let idx_null = RangeIndex::try_create(
        func_ctx.clone(),
        &expr_null,
        schema.clone(),
        Default::default(),
    )
    .unwrap();
    let d0_null_id = schema.leaf_columns_of(&"d0_null".to_string())[0];
    let mut gap_stats = StatisticsOfColumns::default();
    gap_stats.insert(
        d0_null_id,
        column_stats(
            Scalar::Decimal(DecimalScalar::Decimal128(200, dec_scale0)),
            Scalar::Decimal(DecimalScalar::Decimal128(400000, dec_scale0)),
            5,
        ),
    );
    assert!(
        !idx_null
            .apply(&gap_stats, Some(100), None, None, |_| false)
            .unwrap()
    );

    // 3. Decimal(38, 9): formatted strings with 9 decimals round-trip and prune gaps;
    //    bare integer strings without '.000000000' cannot match CAST(Decimal(38,9) AS STRING)
    //    so all blocks are pruned!
    let raw_d9_match = parse_expr(
        "contains(split('100.000000000,500.000000000', ','), CAST(d9 AS STRING))",
        &columns,
    );
    let (expr_d9_match, _) = ConstantFolder::fold(
        std::borrow::Cow::Owned(raw_d9_match),
        &func_ctx,
        &BUILTIN_FUNCTIONS,
    );
    let idx_d9 = RangeIndex::try_create(
        func_ctx.clone(),
        &expr_d9_match,
        schema.clone(),
        Default::default(),
    )
    .unwrap();
    let d9_id = schema.leaf_columns_of(&"d9".to_string())[0];
    let scale = 1_000_000_000_i128;
    let eval_d9 = |idx: &RangeIndex, min: i128, max: i128| {
        let mut stats = StatisticsOfColumns::default();
        stats.insert(
            d9_id,
            column_stats(
                Scalar::Decimal(DecimalScalar::Decimal128(min * scale, dec_scale9)),
                Scalar::Decimal(DecimalScalar::Decimal128(max * scale, dec_scale9)),
                0,
            ),
        );
        idx.apply(&stats, Some(100), None, None, |_| false).unwrap()
    };
    assert!(!eval_d9(&idx_d9, 200, 400));
    assert!(eval_d9(&idx_d9, 450, 550));

    let raw_d9_no_match = parse_expr(
        "contains(split('100,500', ','), CAST(d9 AS STRING))",
        &columns,
    );
    let (expr_d9_no_match, _) = ConstantFolder::fold(
        std::borrow::Cow::Owned(raw_d9_no_match),
        &func_ctx,
        &BUILTIN_FUNCTIONS,
    );
    let idx_d9_empty =
        RangeIndex::try_create(func_ctx, &expr_d9_no_match, schema, Default::default()).unwrap();
    assert!(!eval_d9(&idx_d9_empty, 100, 500));
}

#[test]
fn test_range_index_contains_edge_cases() {
    let func_ctx = FunctionContext::default();
    let schema = Arc::new(TableSchema::new(vec![
        TableField::new("a", TableDataType::Number(NumberDataType::Int64)),
        TableField::new(
            "a_null",
            TableDataType::Number(NumberDataType::Int64).wrap_nullable(),
        ),
    ]));
    let columns = [
        ("a", DataType::Number(NumberDataType::Int64)),
        (
            "a_null",
            DataType::Number(NumberDataType::Int64).wrap_nullable(),
        ),
    ];
    let a_id = schema.leaf_columns_of(&"a".to_string())[0];
    let a_null_id = schema.leaf_columns_of(&"a_null".to_string())[0];

    let fold_parse = |sql: &str| {
        let raw = parse_expr(sql, &columns);
        ConstantFolder::fold(std::borrow::Cow::Owned(raw), &func_ctx, &BUILTIN_FUNCTIONS)
            .0
            .into_owned()
    };

    // Non-canonical '0123' and non-numeric 'abc' are dropped; '500' is kept.
    let expr = fold_parse("contains(split('abc,0123,500', ','), CAST(a AS STRING))");
    let idx = RangeIndex::try_create(func_ctx.clone(), &expr, schema.clone(), Default::default())
        .unwrap();
    let mut stats_123 = StatisticsOfColumns::default();
    stats_123.insert(
        a_id,
        column_stats(
            Scalar::Number(100_i64.into()),
            Scalar::Number(200_i64.into()),
            0,
        ),
    );
    // Even though 123 is inside [100, 200], CAST(123 AS STRING) is '123' != '0123' -> pruned!
    assert!(
        !idx.apply(&stats_123, Some(10), None, None, |_| false)
            .unwrap()
    );
    let mut stats_500 = StatisticsOfColumns::default();
    stats_500.insert(
        a_id,
        column_stats(
            Scalar::Number(400_i64.into()),
            Scalar::Number(600_i64.into()),
            0,
        ),
    );
    assert!(
        idx.apply(&stats_500, Some(10), None, None, |_| false)
            .unwrap()
    );

    // All non-numeric strings -> prunes every block.
    let expr_bad = fold_parse("contains(split('abc,xyz', ','), CAST(a AS STRING))");
    let idx_bad = RangeIndex::try_create(
        func_ctx.clone(),
        &expr_bad,
        schema.clone(),
        Default::default(),
    )
    .unwrap();
    assert!(
        !idx_bad
            .apply(&stats_500, Some(10), None, None, |_| false)
            .unwrap()
    );

    // Array containing NULL element with nullable column MUST NOT prune blocks with NULLs.
    let expr_null_elem = fold_parse("contains([100, NULL], a_null)");
    let idx_null_elem = RangeIndex::try_create(
        func_ctx.clone(),
        &expr_null_elem,
        schema.clone(),
        Default::default(),
    )
    .unwrap();
    let mut stats_with_null = StatisticsOfColumns::default();
    stats_with_null.insert(
        a_null_id,
        column_stats(
            Scalar::Number(200_i64.into()),
            Scalar::Number(300_i64.into()),
            1,
        ),
    );
    assert!(
        idx_null_elem
            .apply(&stats_with_null, Some(10), None, None, |_| false)
            .unwrap()
    );

    // Negated `NOT contains([100, 500], a)` on gap block [200, 300] folds to Some(true) -> kept!
    let expr_not = fold_parse("NOT contains([100, 500], a)");
    let idx_not = RangeIndex::try_create(func_ctx, &expr_not, schema, Default::default()).unwrap();
    let mut stats_gap = StatisticsOfColumns::default();
    stats_gap.insert(
        a_id,
        column_stats(
            Scalar::Number(200_i64.into()),
            Scalar::Number(300_i64.into()),
            0,
        ),
    );
    assert_eq!(
        idx_not
            .fold(&stats_gap, Some(10), None, None, |_| false)
            .unwrap(),
        Some(true)
    );
}
