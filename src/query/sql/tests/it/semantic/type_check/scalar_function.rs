use databend_common_catalog::table_context::TableContextSettings;
use databend_common_sql::optimizer::OptimizerContext;
use databend_common_sql::optimizer::optimize;
use databend_common_sql::plans::Plan;

use super::*;
use crate::framework::LiteTableContext;

/// Internal parity while `preserve_column` families still exist (see `check_binary_overload_conflicts`).
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_column_sensitive_return_type_after_refresh() -> Result<()> {
    init_testing_globals();
    let mut context = test_bind_context(ExprContext::Unknown);
    let byte = DataType::Number(NumberDataType::UInt8).wrap_nullable();
    add_test_column(&mut context, 7, "idx", byte);
    add_test_column(&mut context, 8, "v", DataType::Variant);
    add_test_column(
        &mut context,
        9,
        "amount",
        DataType::Decimal(databend_common_expression::types::DecimalSize::new_unchecked(15, 2)),
    );
    for sql in [
        "subtract(parse_json('7'), idx)",
        "minus(v, idx)",
        "minus(parse_json('7'), to_nullable(to_uint8(number)))",
        "array_get(NULL, idx)",
        "array_contains([to_uint8(1)], amount)",
    ] {
        let adapter = TestTypeCheckAdapter::new(Settings::create(Tenant::new_literal("default")));
        let (expr, ty) = resolve_type_check_sql(sql, adapter, &mut context)?;
        assert_eq!(expr.as_expr()?.data_type(), &ty, "{sql}");
        if sql == "array_get(NULL, idx)" {
            assert_eq!(ty, DataType::Null);
            continue;
        }
        let ScalarExpr::FunctionCall(mut call) = expr else {
            panic!("expected a call: {sql}")
        };
        call.refresh_return_type()?;
        assert_eq!(*call.return_type, ty, "{sql}");
    }
    Ok(())
}

/// Optimizer rewrites must keep the plan type-consistent with binding, whichever overload was chosen.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_column_sensitive_overload_survives_optimizer_rewrites() -> Result<()> {
    init_testing_globals();
    let ctx = LiteTableContext::create().await?;
    ctx.register_setup_sql(
        "CREATE TABLE t(v VARIANT NOT NULL, i UInt8 NULL, d DECIMAL(15, 2) NOT NULL)",
    )
    .await?;
    ctx.get_settings()
        .set_setting("grouping_sets_to_union".to_string(), "1".to_string())?;

    for sql in [
        "SELECT v - i FROM (SELECT parse_json('[10, 20]') AS v, i FROM (SELECT i FROM t LIMIT 2))",
        "SELECT array_get(a, (SELECT i FROM t LIMIT 1)) FROM (SELECT NULL AS a FROM (SELECT i FROM t LIMIT 2))",
        "SELECT array_contains(arr, d) FROM (SELECT [to_uint8(1)] AS arr, d FROM (SELECT d FROM t LIMIT 2))",
        "SELECT v - i FROM (SELECT parse_json('[10, 20]') AS v, i FROM t LIMIT 2) GROUP BY GROUPING SETS ((v, i), (i))",
        "SELECT i FROM (SELECT to_nullable(to_uint8(d)) AS i FROM t) WHERE SUBTRACT(parse_json('7'), i) = 6",
        "SELECT v - i FROM t WHERE v = parse_json('[10, 20]') AND (v - i) = parse_json('[10]')",
    ] {
        let raw = ctx.bind_sql(sql).await?;
        let Plan::Query { metadata, .. } = &raw else {
            unreachable!()
        };
        let opt_ctx =
            OptimizerContext::new(ctx.clone(), metadata.clone(), ctx.get_function_context()?)
                .with_settings(&ctx.get_settings())?;
        let planned = optimize(opt_ctx, raw.clone()).await?;
        assert_eq!(raw.schema(), planned.schema(), "{sql}");
        let Plan::Query {
            s_expr, metadata, ..
        } = &planned
        else {
            unreachable!()
        };
        s_expr.planned()?.expr().validate_types(metadata)?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_type_check_scalar_function_rules() -> Result<()> {
    let cases = [
        SqlTestCase {
            name: "conversion_through_implicit_cast_binds_one_cast",
            description: "`to_int8(date)` checks as `to_int8(CAST(date AS Int64))`; the plan of `CAST(date AS Int8)` converts through Int64, so the two casts bind as one.",
            setup_sqls: &[],
            sql: "to_int8(date)",
        },
        SqlTestCase {
            name: "decimal_division_error_keeps_checked_argument_types",
            description: "Failed parent folding must not shrink its checked Decimal arguments into integers and select another overload.",
            setup_sqls: &[],
            sql: "1::DECIMAL(38,0) / 0::DECIMAL(38,0)",
        },
        SqlTestCase {
            name: "decimal_round_overflow_keeps_checked_argument_types",
            description: "A rounding overflow remains a Decimal call rather than a stale Decimal return type on a Float64 overload.",
            setup_sqls: &[],
            sql: "round(99::DECIMAL(2,0), -2)",
        },
        SqlTestCase {
            name: "decimal_constant_argument_keeps_precision",
            description: "Folding a constant Decimal argument must not change the precision used to resolve a nonconstant division.",
            setup_sqls: &[],
            sql: "1::DECIMAL(38,0) / number::DECIMAL(38,0)",
        },
        SqlTestCase {
            name: "mixed_numeric_decimal_error_keeps_checked_argument_types",
            description: "The integer argument of a Decimal-valued call also contributes to its inferred precision.",
            setup_sqls: &[],
            sql: "1::UInt64 / 0::DECIMAL(38,0)",
        },
        SqlTestCase {
            name: "unknown_function_keeps_suggestion",
            description: "Unknown scalar functions should keep the suggestion-oriented error.",
            setup_sqls: &[],
            sql: "abss(number)",
        },
        SqlTestCase {
            name: "scalar_parameter_must_be_constant",
            description: "Parameterized scalar functions should reject non-constant parameters before scalar resolution.",
            setup_sqls: &[],
            sql: "to_decimal(number, number)",
        },
        SqlTestCase {
            name: "identity_cast_preserves_complete_argument",
            description: "An eliminated identity cast must not remap an inner function argument onto the original call.",
            setup_sqls: &[],
            sql: "to_int64(100000000 + ((854435761::UInt64 * number + 123456789) % 900000000))",
        },
        SqlTestCase {
            name: "direct_cast_function",
            description: "A function is rewritten when Expr::Cast directly resolves to the same checked FunctionCall.",
            setup_sqls: &[],
            sql: "to_int64(assume_not_null(text))",
        },
        SqlTestCase {
            name: "direct_try_cast_function",
            description: "TRY_CAST equivalence comes from its resolved function instead of the function-name prefix.",
            setup_sqls: &[],
            sql: "try_to_int64(assume_not_null(text))",
        },
        SqlTestCase {
            name: "decimal_cast_factory_params",
            description: "Literal decimal params match the params that Expr::Cast reconstructs, so the call is a cast.",
            setup_sqls: &[],
            sql: "to_decimal(10, 2)(assume_not_null(number))",
        },
        SqlTestCase {
            name: "variant_function_differs_from_string_cast",
            description: "to_variant(String) must stay a call because CAST(String AS Variant) executes parse_json.",
            setup_sqls: &[],
            sql: "to_variant(assume_not_null(text))",
        },
        SqlTestCase {
            name: "parse_json_matches_string_cast",
            description: "parse_json(String) is rewritten because it is the function selected by Expr::Cast.",
            setup_sqls: &[],
            sql: "parse_json(assume_not_null(text))",
        },
        SqlTestCase {
            name: "nullable_cast_function",
            description: "A nullable function is rewritten when Expr::Cast resolves the same complete nullable call.",
            setup_sqls: &[],
            sql: "to_int64(text)",
        },
        SqlTestCase {
            name: "nullable_number_to_variant",
            description: "CAST of a nullable number resolves the same nullable to_variant call.",
            setup_sqls: &[],
            sql: "to_variant(number)",
        },
        SqlTestCase {
            name: "partially_folded_if_keeps_argument_alignment",
            description: "Removing constant IF branches must preserve alignment with planner arguments.",
            setup_sqls: &[],
            sql: "if(false, 1, number > 0, 2, 3)",
        },
        SqlTestCase {
            name: "partially_folded_if_with_nested_cast",
            description: "A nested cast selected by constant folding must not be treated as a top-level cast rewrite.",
            setup_sqls: &[],
            sql: "if(true, CAST(number AS BIGINT), 0)",
        },
        SqlTestCase {
            name: "conversion_to_own_type_keeps_value",
            description: "`to_x(a)` of a value of type X has no overload; the binder keeps `a`, nullable or not.",
            setup_sqls: &[],
            sql: "to_int64(number)",
        },
        SqlTestCase {
            name: "conversion_alias_to_own_type_keeps_value",
            description: "An alias of a conversion function, here of `to_string`, keeps a value of its own type too.",
            setup_sqls: &[],
            sql: "to_varchar(assume_not_null(text))",
        },
        SqlTestCase {
            name: "try_conversion_to_own_type_is_nullable",
            description: "For compatibility, `try_to_x(a)` of a value of type X keeps `a` as `X NULL`.",
            setup_sqls: &[],
            sql: "try_to_int64(assume_not_null(number))",
        },
        SqlTestCase {
            name: "try_conversion_to_own_nullable_type_keeps_value",
            description: "`try_to_x(a)` of a value of type `X NULL` keeps `a`.",
            setup_sqls: &[],
            sql: "try_to_string(text)",
        },
        SqlTestCase {
            name: "try_conversion_to_own_type_rejected",
            description: "The try functions that earlier versions rejected for their own type still reject it.",
            setup_sqls: &[],
            sql: "try_to_boolean(flag)",
        },
    ];

    run_type_check_cases("scalar_function.txt", &cases).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_checked_decimal_constant_types_survive_partial_folding() -> Result<()> {
    init_testing_globals();
    for sql in [
        "1::DECIMAL(38,0) / 0::DECIMAL(38,0)",
        "round(99::DECIMAL(2,0), -2)",
        "1::DECIMAL(38,0) / number::DECIMAL(38,0)",
        "1::UInt64 / 0::DECIMAL(38,0)",
        "1::Int64 / number::DECIMAL(38,0)",
    ] {
        let settings = Settings::create(Tenant::new_literal("default"));
        let adapter = TestTypeCheckAdapter::new(settings);
        let mut context = test_bind_context(ExprContext::Unknown);
        let (scalar, stored_type) = resolve_type_check_sql(sql, adapter, &mut context)?;
        assert_eq!(stored_type, *scalar.as_expr()?.data_type(), "{sql}");
    }
    Ok(())
}
