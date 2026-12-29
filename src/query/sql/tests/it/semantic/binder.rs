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

use databend_common_exception::Result;
use databend_common_sql::binder::MutationStrategy;
use databend_common_sql::optimizer::ir::SExpr;
use databend_common_sql::plans::Plan;
use databend_common_sql::plans::RelOperator;
use databend_common_sql::plans::ScalarExpr;

use crate::framework::golden::SqlTestCase;
use crate::framework::golden::SqlTestOutcome;
use crate::framework::golden::open_golden_file;
use crate::framework::golden::setup_context;
use crate::framework::golden::write_case_header;
use crate::framework::golden::write_case_outcome;

mod alias_resolution;

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_window_input_reuse_preserves_nondeterministic_expressions() -> Result<()> {
    let case = SqlTestCase {
        name: "window_input_reuse_preserves_nondeterministic_expressions",
        description: "Only deterministic window inputs may replace SELECT expressions.",
        setup_sqls: &["CREATE TABLE t(number UInt64)"],
        sql: "SELECT number + 1 AS n, rand() AS r, \
              row_number() OVER (PARTITION BY number + 1 ORDER BY rand()) FROM t",
    };
    let ctx = setup_context(&case).await?;
    let Plan::Query {
        s_expr,
        bind_context,
        ..
    } = ctx.bind_sql(case.sql).await?
    else {
        panic!("expected query plan");
    };
    let RelOperator::EvalScalar(projection) = s_expr.logical()?.plan() else {
        panic!("expected SELECT projection");
    };
    for (name, reused) in [("n", true), ("r", false)] {
        let column = bind_context
            .columns
            .iter()
            .find(|column| column.column_name == name)
            .unwrap();
        let item = projection
            .items
            .iter()
            .find(|item| item.index == column.index)
            .unwrap();
        assert_eq!(
            matches!(item.scalar, ScalarExpr::BoundColumnRef(_)),
            reused,
            "projection {name}"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_recursive_cte_subquery() -> Result<()> {
    run_binder_cases(
        "binder_recursive_cte_subquery.txt",
        &[
            SqlTestCase {
                name: "recursive_reference_in_filter",
                description: "IN subqueries must scan the active recursive CTE, not expand it again.",
                setup_sqls: &[],
                sql: "WITH RECURSIVE m(n) AS (SELECT 0 UNION ALL \
                      SELECT m.n + 1 FROM m WHERE m.n < 3 AND m.n IN (SELECT n FROM m)) \
                      SELECT count(*) FROM m",
            },
            SqlTestCase {
                name: "recursive_reference_in_projection",
                description: "Aliased recursive references in CASE/NOT IN inherit the recursive scope.",
                setup_sqls: &[],
                sql: "WITH RECURSIVE m(n, v) AS (SELECT 0, 1::BIGINT UNION ALL \
                      SELECT m.n + 1, CASE WHEN m.v + 1 NOT IN (SELECT m2.v FROM m m2) \
                      THEN m.v + 2 ELSE m.v + 1 END FROM m WHERE m.n < 3) \
                      SELECT count(*), max(v) FROM m",
            },
            SqlTestCase {
                name: "recursive_reference_in_derived_table",
                description: "Derived tables inside scalar subqueries preserve the recursive scope.",
                setup_sqls: &[],
                sql: "WITH RECURSIVE m(n) AS (SELECT 0 UNION ALL \
                      SELECT x.n + 1 FROM (SELECT n FROM m) x WHERE x.n < 3 AND x.n IN \
                      (SELECT n FROM (SELECT n FROM m) nested)) SELECT count(*) FROM m",
            },
            SqlTestCase {
                name: "recursive_reference_in_cte",
                description: "A non-recursive CTE inside a scalar subquery can scan the recursive step.",
                setup_sqls: &[],
                sql: "WITH RECURSIVE m(n) AS (SELECT 0 UNION ALL \
                      SELECT n + 1 FROM m WHERE n < 3 AND n IN \
                      (WITH q AS (SELECT n FROM m) SELECT n FROM q)) SELECT count(*) FROM m",
            },
            SqlTestCase {
                name: "independent_recursive_cte_in_subquery",
                description: "An independent recursive CTE must bind its own definition and restore the outer scope.",
                setup_sqls: &[],
                sql: "WITH RECURSIVE m(n) AS (SELECT 0 UNION ALL \
                      SELECT n + 1 FROM m WHERE n < 3 AND \
                      (WITH RECURSIVE other(x) AS (SELECT 1 UNION ALL \
                      SELECT x + 1 FROM other WHERE x < 2) SELECT max(x) FROM other) = 2 \
                      AND n IN (SELECT n FROM m)) SELECT count(*) FROM m",
            },
            SqlTestCase {
                name: "recursive_cte_reused_in_main_query",
                description: "Leaving a recursive member must restore the main query's binding scope.",
                setup_sqls: &[],
                sql: "WITH RECURSIVE m(n) AS (SELECT 0 UNION ALL \
                      SELECT n + 1 FROM m WHERE n < 3 AND n IN (SELECT n FROM m)) \
                      SELECT (SELECT count(*) FROM m), count(*) FROM m",
            },
        ],
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_recursive_cte_materialized_reference() -> Result<()> {
    let case = SqlTestCase {
        name: "recursive_cte_materialized_reference",
        description: "Explicit materialization cannot capture the active recursive generation.",
        setup_sqls: &[],
        sql: "SELECT 1",
    };
    let ctx = setup_context(&case).await?;
    for query in [
        "WITH q AS MATERIALIZED (SELECT n FROM m) SELECT n FROM q",
        "WITH q AS MATERIALIZED (SELECT (SELECT n FROM m) AS n) SELECT n FROM q",
        "WITH q AS (SELECT n FROM m), r AS MATERIALIZED (SELECT n FROM q) SELECT n FROM r",
    ] {
        let sql = format!(
            "WITH RECURSIVE m(n) AS (SELECT 0 UNION ALL \
             SELECT n + 1 FROM m WHERE n < 3 AND n IN ({query})) SELECT n FROM m"
        );
        let err = ctx.bind_sql(&sql).await.unwrap_err();
        assert_eq!(err.code(), 1002);
        assert_eq!(
            err.message(),
            "AS MATERIALIZED CTEs cannot reference the active recursive CTE"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_recursive_cte_reference_in_anchor() -> Result<()> {
    let case = SqlTestCase {
        name: "recursive_cte_reference_in_anchor",
        description: "A self reference in the anchor must not expand the CTE again.",
        setup_sqls: &[],
        sql: "SELECT 1",
    };
    let ctx = setup_context(&case).await?;
    for anchor in [
        "SELECT n FROM m",
        "SELECT 0 WHERE 0 NOT IN (SELECT n FROM m)",
        "SELECT n FROM (SELECT n FROM m) t",
        "(WITH q AS (SELECT n FROM m) SELECT n FROM q)",
        "SELECT x FROM (WITH RECURSIVE o(x) AS (SELECT n FROM m UNION ALL \
         SELECT x + 1 FROM o WHERE x < 1) SELECT x FROM o) t",
        "SELECT x FROM (WITH RECURSIVE o(x) AS (SELECT 0 UNION ALL \
         SELECT x + 1 FROM o, m WHERE x < 1) SELECT x FROM o) t",
    ] {
        let sql = format!(
            "WITH RECURSIVE m(n) AS ({anchor} UNION ALL \
             SELECT n + 1 FROM m WHERE n < 3) SELECT n FROM m"
        );
        let err = ctx.bind_sql(&sql).await.unwrap_err();
        assert_eq!(err.code(), 1065, "{sql}: {}", err.message());
        assert_eq!(
            err.message(),
            "recursive reference to query 'm' must not appear within its non-recursive term",
            "{sql}"
        );
    }

    // Members after the first UNION ALL are bound inside the anchor's set operation,
    // but they are recursive members and keep scanning the current generation.
    ctx.bind_sql(
        "WITH RECURSIVE m(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM m WHERE n < 2 \
         UNION ALL SELECT n + 10 FROM m WHERE n = 0) SELECT n FROM m",
    )
    .await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_recursive_cte_reference_in_nested_recursive_cte() -> Result<()> {
    let case = SqlTestCase {
        name: "recursive_cte_reference_in_nested_recursive_cte",
        description: "A nested recursive CTE must not expand the enclosing recursive CTE again.",
        setup_sqls: &[],
        sql: "SELECT 1",
    };
    let ctx = setup_context(&case).await?;
    for inner in [
        // Reference from the nested member.
        "WITH RECURSIVE o(x) AS (SELECT 0 UNION ALL \
         SELECT o.x + 1 FROM o, m WHERE o.x < m.n) SELECT x FROM o",
        // Reference from the nested anchor.
        "WITH RECURSIVE o(x) AS (SELECT n FROM m UNION ALL \
         SELECT x + 1 FROM o WHERE x < 1) SELECT x FROM o",
        // Reference from a subquery in the nested member.
        "WITH RECURSIVE o(x) AS (SELECT 0 UNION ALL \
         SELECT x + 1 FROM o WHERE x < (SELECT max(n) FROM m)) SELECT x FROM o",
    ] {
        let sql = format!(
            "WITH RECURSIVE m(n) AS (SELECT 0 UNION ALL \
             SELECT n + 1 FROM m WHERE n < 3 AND n IN ({inner})) SELECT n FROM m"
        );
        let err = ctx.bind_sql(&sql).await.unwrap_err();
        assert_eq!(err.code(), 1002, "{sql}: {}", err.message());
        assert_eq!(
            err.message(),
            "recursive reference to query 'm' inside a nested recursive CTE is not supported",
            "{sql}"
        );
    }

    // The nested recursive CTE still scans its own generation, and the outer member
    // scans its own generation after the nested CTE is bound.
    ctx.bind_sql(
        "WITH RECURSIVE m(n) AS (SELECT 0 UNION ALL \
         SELECT n + 1 FROM m WHERE n < 3 AND n IN (WITH RECURSIVE o(x) AS \
         (SELECT 0 UNION ALL SELECT x + 1 FROM o WHERE x < 3) SELECT x FROM o) \
         AND n IN (SELECT n FROM m)) SELECT n FROM m",
    )
    .await?;
    Ok(())
}

#[test]
fn test_deep_left_join_binding() -> Result<()> {
    // Leave room for AST cloning without letting the debug query runtime's larger
    // stack hide unguarded recursion in the binder.
    std::thread::Builder::new()
        .name("deep_left_join_binding".to_string())
        .stack_size(8 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_all()
                .build()
                .expect("create test runtime")
                .block_on(async {
                    let case = SqlTestCase {
                        name: "deep_left_join_binding",
                        description: "Deep left JOIN chains must not overflow the binder stack.",
                        setup_sqls: &["CREATE TABLE t(e INTEGER)"],
                        sql: "SELECT 1",
                    };
                    let ctx = setup_context(&case).await?;

                    for count in [60, 512] {
                        let joins = (0..count)
                            .map(|i| format!(" LEFT JOIN t a{i}"))
                            .collect::<String>();
                        let sql = format!("SELECT * FROM t{joins} ON e{joins}");
                        let err = ctx.bind_sql(&sql).await.unwrap_err();
                        assert_eq!(err.code(), 1065);
                        assert_eq!(err.message(), "outer join should contain join conditions");
                    }

                    // Valid conditions must still traverse the deep tree, even if missing
                    // conditions are rejected earlier in the future.
                    let mut sql = "SELECT a0.e FROM t a0".to_string();
                    for i in 1..=256 {
                        sql.push_str(&format!(" LEFT JOIN t a{i} ON a0.e = a{i}.e"));
                    }
                    let plan = ctx.bind_sql(&sql).await?;
                    assert!(matches!(plan, Plan::Query { .. }));
                    Ok(())
                })
        })
        .expect("spawn small-stack binder thread")
        .join()
        .expect("small-stack binder thread panicked")
}

const TEST_UDAF_SQL: &str = r#"
CREATE OR REPLACE FUNCTION weighted_avg (a INT, b INT) STATE { sum INT, weight INT } RETURNS FLOAT
LANGUAGE javascript AS $$
export function create_state() {
    return {sum: 0, weight: 0};
}
export function accumulate(state, value, weight) {
    state.sum += value * weight;
    state.weight += weight;
    return state;
}
export function retract(state, value, weight) {
    state.sum -= value * weight;
    state.weight -= weight;
    return state;
}
export function merge(state1, state2) {
    state1.sum += state2.sum;
    state1.weight += state2.weight;
    return state1;
}
export function finish(state) {
    return state.sum / state.weight;
}
$$
"#;

const TEST_SCRIPT_UDF_SQL: &str = r#"
CREATE OR REPLACE FUNCTION add_one (INT) RETURNS INT
LANGUAGE javascript HANDLER = 'add_one' AS $$
export function add_one(v) {
    return v + 1;
}
$$
"#;

const TEST_LAMBDA_WRAPPING_SCRIPT_UDF_SQL: &str =
    "CREATE OR REPLACE FUNCTION wrap_add_one AS (x) -> add_one(x)";

const TEST_SCALAR_WRAPPING_SCRIPT_UDF_SQL: &str =
    "CREATE OR REPLACE FUNCTION scalar_wrap_add_one (x INT) RETURNS INT AS $$ add_one(x) $$";

async fn bind_case(case: &SqlTestCase) -> Result<SqlTestOutcome> {
    let ctx = setup_context(case).await?;
    let outcome = match ctx.bind_sql(case.sql).await {
        Ok(plan) => {
            SqlTestOutcome::Plan(plan.format_indent(Default::default(), &ctx.stat_context()?)?)
        }
        Err(err) => SqlTestOutcome::Error {
            code: err.code(),
            message: err.message(),
        },
    };
    Ok(outcome)
}

async fn bind_case_with_commercial_license(case: &SqlTestCase) -> Result<SqlTestOutcome> {
    let ctx = setup_context(case).await?;
    ctx.enable_commercial_license_for_test();
    let outcome = match ctx.bind_sql(case.sql).await {
        Ok(plan) => {
            SqlTestOutcome::Plan(plan.format_indent(Default::default(), &ctx.stat_context()?)?)
        }
        Err(err) => SqlTestOutcome::Error {
            code: err.code(),
            message: err.message(),
        },
    };
    Ok(outcome)
}

async fn run_binder_cases(file_name: &str, cases: &[SqlTestCase]) -> Result<()> {
    let mut file = open_golden_file("semantic", file_name)?;

    for case in cases {
        write_case_header(&mut file, case)?;
        let outcome = bind_case(case).await?;
        write_case_outcome(&mut file, &outcome)?;
    }

    Ok(())
}

async fn run_binder_cases_with_commercial_license(
    file_name: &str,
    cases: &[SqlTestCase],
) -> Result<()> {
    let mut file = open_golden_file("semantic", file_name)?;

    for case in cases {
        write_case_header(&mut file, case)?;
        let outcome = bind_case_with_commercial_license(case).await?;
        write_case_outcome(&mut file, &outcome)?;
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_binder_clauses_and_ordering() -> Result<()> {
    let cases = [
        SqlTestCase {
            name: "simple_aggregate_query_binds",
            description: "A plain aggregate query should bind successfully.",
            setup_sqls: &["CREATE TABLE t(number UInt64)"],
            sql: "SELECT avg(number) FROM t",
        },
        SqlTestCase {
            name: "where_rejects_udaf",
            description: "A UDAF in WHERE must be rejected like any other aggregate.",
            setup_sqls: &["CREATE TABLE t(a UInt64, b UInt64)", TEST_UDAF_SQL],
            sql: "SELECT a FROM t WHERE weighted_avg(a, b) > 0",
        },
        SqlTestCase {
            name: "qualify_rejects_direct_aggregate",
            description: "A raw aggregate expression must be rejected directly in QUALIFY.",
            setup_sqls: &["CREATE TABLE t(number UInt64)"],
            sql: "SELECT number FROM t QUALIFY sum(number) > 0",
        },
        SqlTestCase {
            name: "having_aggregate_does_not_make_scalar_projection_valid",
            description: "Introducing an aggregate in HAVING must not make a non-aggregated SELECT list valid.",
            setup_sqls: &["CREATE TABLE t(number UInt64)"],
            sql: "SELECT number FROM t HAVING count(*) > 0",
        },
        SqlTestCase {
            name: "having_aggregate_reuses_select_alias_name_as_input_column",
            description: "A HAVING aggregate argument should resolve to the input column even when a SELECT aggregate has the same alias.",
            setup_sqls: &[
                "CREATE TABLE t(creative_name String, impressions UInt64, clicks UInt64, cost UInt64, installs UInt64)",
            ],
            sql: "SELECT creative_name, sum(cost) AS cost FROM t GROUP BY creative_name HAVING sum(impressions) > 0 OR sum(clicks) > 0 OR sum(cost) > 0 OR sum(installs) > 0",
        },
        SqlTestCase {
            name: "order_by_can_introduce_aggregate_in_aggregate_query",
            description: "ORDER BY may introduce a new aggregate expression when the query is already aggregated.",
            setup_sqls: &["CREATE TABLE t(number UInt64)"],
            sql: "SELECT count(*) FROM t ORDER BY sum(number)",
        },
        SqlTestCase {
            name: "order_by_aggregate_does_not_make_scalar_projection_valid",
            description: "Introducing an aggregate in ORDER BY must not make a non-aggregated SELECT list valid.",
            setup_sqls: &["CREATE TABLE t(number UInt64)"],
            sql: "SELECT number FROM t ORDER BY sum(number)",
        },
        SqlTestCase {
            name: "order_by_count_does_not_make_scalar_projection_valid",
            description: "The sqllogictest ORDER BY count(*) pattern must still reject a scalar projection.",
            setup_sqls: &["CREATE TABLE t(number UInt64)"],
            sql: "SELECT number FROM t ORDER BY count(*) + 1",
        },
        SqlTestCase {
            name: "distinct_order_by_reuses_same_aggregate_select_item",
            description: "SELECT DISTINCT should still accept an ORDER BY aggregate expression when it is already present in the select list.",
            setup_sqls: &["CREATE TABLE t(number UInt64)"],
            sql: "SELECT DISTINCT sum(number) FROM t ORDER BY sum(number)",
        },
        SqlTestCase {
            name: "distinct_order_by_reuses_same_window_select_item",
            description: "SELECT DISTINCT should still accept an ORDER BY window expression when it is already present in the select list.",
            setup_sqls: &["CREATE TABLE t(number UInt64)"],
            sql: "SELECT DISTINCT row_number() OVER (ORDER BY number) FROM t ORDER BY row_number() OVER (ORDER BY number)",
        },
        SqlTestCase {
            name: "table_function_named_arguments_require_fat_arrow",
            description: "A table function named argument written with '=' should produce a direct hint to use '=>'.",
            setup_sqls: &[],
            sql: "SELECT * FROM infer_schema(location = '@data/parquet/int96.parquet')",
        },
        SqlTestCase {
            name: "obfuscate_named_arguments_require_fat_arrow",
            description: "OBFUSCATE should surface the same '=>' hint when a named argument is written with '='.",
            setup_sqls: &["CREATE TABLE t1(a String)"],
            sql: "SELECT * FROM obfuscate(t1, seed = 20)",
        },
    ];

    run_binder_cases("binder_clauses.txt", &cases).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_binder_mutation_internal_column_strategy() -> Result<()> {
    let cases = [
        (
            "UPDATE t SET b = to_string(_row_id) WHERE a = 1",
            MutationStrategy::MatchedOnly,
        ),
        (
            "UPDATE t SET b = to_string(a) WHERE a = 1",
            MutationStrategy::Direct,
        ),
    ];

    for (sql, expected_strategy) in cases {
        let case = SqlTestCase {
            name: "update_internal_column_strategy",
            description: "UPDATE strategy is selected after assignment expressions are bound.",
            setup_sqls: &["CREATE TABLE t(a INT, b STRING)"],
            sql,
        };
        let ctx = setup_context(&case).await?;
        let plan = ctx.bind_sql(sql).await?;
        let Plan::DataMutation { s_expr, .. } = plan else {
            panic!("expected mutation plan for {sql}");
        };
        let RelOperator::Mutation(mutation) = s_expr.logical()?.plan() else {
            panic!("expected mutation operator for {sql}");
        };
        assert_eq!(mutation.strategy, expected_strategy, "sql: {sql}");
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_binder_mutation_udf() -> Result<()> {
    let cases = [
        SqlTestCase {
            name: "update_where_accepts_script_udf",
            description: "A mutation filter should allow script UDFs and rewrite them before the filter is evaluated.",
            setup_sqls: &["CREATE TABLE t(a INT, b INT)", TEST_SCRIPT_UDF_SQL],
            sql: "UPDATE t SET b = a WHERE add_one(a) > 1",
        },
        SqlTestCase {
            name: "delete_where_accepts_script_udf",
            description: "DELETE should allow script UDFs in the mutation filter.",
            setup_sqls: &["CREATE TABLE t(a INT, b INT)", TEST_SCRIPT_UDF_SQL],
            sql: "DELETE FROM t WHERE add_one(a) > 1",
        },
        SqlTestCase {
            name: "merge_matched_condition_accepts_script_udf",
            description: "MERGE matched conditions should allow script UDFs.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                "CREATE TABLE s(a INT, b INT)",
                TEST_SCRIPT_UDF_SQL,
            ],
            sql: "MERGE INTO t USING s ON t.a = s.a WHEN MATCHED AND add_one(s.b) > 1 THEN UPDATE SET b = add_one(s.b)",
        },
        SqlTestCase {
            name: "merge_unmatched_accepts_script_udf",
            description: "MERGE unmatched conditions and insert values should allow script UDFs.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                "CREATE TABLE s(a INT, b INT)",
                TEST_SCRIPT_UDF_SQL,
            ],
            sql: "MERGE INTO t USING s ON t.a = s.a WHEN NOT MATCHED AND add_one(s.b) > 1 THEN INSERT (a, b) VALUES (s.a, add_one(s.b))",
        },
    ];

    run_binder_cases("binder_mutation_udf.txt", &cases).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_binder_nested_udf_rewrite() -> Result<()> {
    let cases = [
        SqlTestCase {
            name: "lambda_udf_wrapping_script_udf_is_rewritten",
            description: "A script UDF called from a lambda UDF body must still be rewritten into a UdfScript node.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                TEST_SCRIPT_UDF_SQL,
                TEST_LAMBDA_WRAPPING_SCRIPT_UDF_SQL,
            ],
            sql: "SELECT wrap_add_one(a) FROM t",
        },
        SqlTestCase {
            name: "sql_scalar_udf_wrapping_script_udf_is_rewritten",
            description: "A script UDF called from a SQL scalar UDF body must still be rewritten into a UdfScript node.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                TEST_SCRIPT_UDF_SQL,
                TEST_SCALAR_WRAPPING_SCRIPT_UDF_SQL,
            ],
            sql: "SELECT scalar_wrap_add_one(a) FROM t",
        },
        SqlTestCase {
            name: "lambda_udf_wrapping_script_udf_in_filter_is_rewritten",
            description: "A script UDF reached through a lambda UDF inside WHERE must be rewritten before the filter is evaluated.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                TEST_SCRIPT_UDF_SQL,
                TEST_LAMBDA_WRAPPING_SCRIPT_UDF_SQL,
            ],
            sql: "SELECT a FROM t WHERE wrap_add_one(a) > 1",
        },
        SqlTestCase {
            name: "script_udf_inside_sql_lambda_body_is_rejected",
            description: "A script UDF cannot be lifted out of a SQL lambda body, so it must be rejected with a clear error instead of leaking an internal column id.",
            setup_sqls: &["CREATE TABLE t(a INT, b INT)", TEST_SCRIPT_UDF_SQL],
            sql: "SELECT array_transform([a], x -> add_one(x)) FROM t",
        },
        SqlTestCase {
            name: "lambda_udf_wrapping_script_udf_inside_sql_lambda_body_is_rejected",
            description: "The same rejection must apply when the script UDF is reached indirectly through a lambda UDF.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                TEST_SCRIPT_UDF_SQL,
                TEST_LAMBDA_WRAPPING_SCRIPT_UDF_SQL,
            ],
            sql: "SELECT array_transform([a], x -> wrap_add_one(x)) FROM t",
        },
        SqlTestCase {
            name: "udaf_script_inside_sql_lambda_body_is_rejected",
            description: "A UDAF script is built outside the aggregate resolution path, so the lambda body check must reject it too.",
            setup_sqls: &["CREATE TABLE t(a UInt64, b UInt64)", TEST_UDAF_SQL],
            sql: "SELECT array_transform([a], x -> weighted_avg(x, b)) FROM t",
        },
        SqlTestCase {
            name: "pure_sql_lambda_udf_inside_sql_lambda_body_is_allowed",
            description: "A lambda UDF whose body is pure SQL is inlined, so it must remain usable inside a SQL lambda body.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                "CREATE OR REPLACE FUNCTION sql_add_one AS (x) -> x + 1",
            ],
            sql: "SELECT array_transform([a], x -> sql_add_one(x)) FROM t",
        },
        SqlTestCase {
            name: "sql_udf_with_subquery_inside_sql_lambda_body_is_rejected",
            description: "The body of a SQL UDF called in a lambda body is a part of it, so a subquery in it is rejected like one in the lambda body, instead of leaking an internal column id.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                "CREATE OR REPLACE FUNCTION sql_add_subquery AS (x) -> x + (SELECT 1)",
            ],
            sql: "SELECT array_transform([a], x -> sql_add_subquery(x)) FROM t",
        },
        SqlTestCase {
            name: "sql_udf_with_long_in_list_inside_sql_lambda_body_keeps_the_list",
            description: "A long IN list in the body of a SQL UDF called in a lambda body is kept, as in the lambda body, rather than turned into a subquery.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                "CREATE OR REPLACE FUNCTION sql_in_list AS (x) -> x IN (1, 2, 3)",
            ],
            sql: "SETTINGS (inlist_to_join_threshold = 2) SELECT array_transform([a], x -> sql_in_list(x)) FROM t",
        },
        SqlTestCase {
            name: "aggregating_sql_udf_argument_is_not_captured_by_body_lambda",
            description: "The body of a SQL UDF that aggregates names only its parameters: the lambda parameter `a` of the body does not capture the argument `a`, which the body reads as bound where the call is.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                "CREATE OR REPLACE FUNCTION sql_capture AS (x, y) -> sum(x) + array_transform([0], a -> y)[1]",
            ],
            sql: "SELECT a, sql_capture(a, a) FROM t GROUP BY a",
        },
        SqlTestCase {
            name: "aggregating_sql_udf_argument_in_body_lambda_reads_key",
            description: "An argument read in a lambda of the body, after the aggregate, reads the key output, a capture of the lambda.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                "CREATE OR REPLACE FUNCTION sql_capture AS (x, y) -> sum(x) + array_transform([0], a -> y)[1]",
            ],
            sql: "SELECT b, sql_capture(b, b) FROM t GROUP BY b",
        },
        SqlTestCase {
            name: "aggregating_sql_udf_argument_with_its_own_lambda",
            description: "An argument with a lambda of its own is bound where the call is.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                "CREATE OR REPLACE FUNCTION sql_capture AS (x, y) -> sum(x) + array_transform([0], a -> y)[1]",
            ],
            sql: "SELECT b, sql_capture(b, array_sum(array_transform([b], a -> a + 1))) FROM t GROUP BY b",
        },
        SqlTestCase {
            name: "sql_udf_rejects_parameter_read_in_both_phases",
            description: "A parameter cannot be read in both phases, even when the argument is grouped.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                "CREATE OR REPLACE FUNCTION sql_mix AS (x) -> sum(x) + x",
            ],
            sql: "SELECT a, sql_mix(a) FROM t GROUP BY a",
        },
        SqlTestCase {
            name: "aggregating_sql_udf_argument_after_aggregate_must_be_grouped",
            description: "Read after the aggregate, the argument must be grouped, as written where the call is.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                "CREATE OR REPLACE FUNCTION sql_mix AS (x, y) -> sum(x) + y",
            ],
            sql: "SELECT sql_mix(a, b) FROM t GROUP BY a",
        },
        SqlTestCase {
            name: "nested_sql_udf_reads_selected_phases",
            description: "Only the phases used by the nested call count as reads of the outer parameters.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                "CREATE OR REPLACE FUNCTION sql_mix AS (x, y) -> sum(x) + y",
                "CREATE OR REPLACE FUNCTION sql_mix_twice AS (x, y) -> sql_mix(x, y) * 2",
            ],
            sql: "SELECT a, sql_mix_twice(b, a) FROM t GROUP BY ROLLUP(a)",
        },
        SqlTestCase {
            name: "nested_sql_udf_rejects_parameter_read_in_both_phases",
            description: "Passing one parameter for both phases of a nested call is also rejected.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                "CREATE OR REPLACE FUNCTION sql_mix AS (x, y) -> sum(x) + y",
                "CREATE OR REPLACE FUNCTION sql_mix_twice AS (z) -> sql_mix(z, z)",
            ],
            sql: "SELECT sql_mix_twice(a) FROM t GROUP BY a",
        },
        SqlTestCase {
            name: "sql_udf_rejects_mixed_phase_through_subquery",
            description: "A parameter referenced in a body subquery is read at the phase of that subquery.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                "CREATE OR REPLACE FUNCTION sql_mix AS (x) -> sum(x) + (SELECT x)",
            ],
            sql: "SELECT sql_mix(a) FROM t GROUP BY a",
        },
        SqlTestCase {
            name: "sql_udf_body_rejects_grouping",
            description: "A definition body cannot read the calling SELECT's grouping bits.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                "CREATE OR REPLACE FUNCTION sql_grouping AS (x) -> grouping(x)",
            ],
            sql: "SELECT sql_grouping(a) FROM t GROUP BY ROLLUP(a)",
        },
        SqlTestCase {
            name: "sql_udf_having_uses_input_column_with_same_name_as_alias",
            description: "An argument consumed before aggregation in HAVING uses the input column, even if a different SELECT item has that alias.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                "CREATE OR REPLACE FUNCTION sql_sum AS (x) -> sum(x)",
            ],
            sql: "SELECT b AS a FROM t GROUP BY b HAVING sql_sum(a + 1) > 0",
        },
        SqlTestCase {
            name: "sql_udf_having_rejects_alias_without_same_named_input",
            description: "A pre-aggregate argument in HAVING cannot read an alias without a same-named input column.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                "CREATE OR REPLACE FUNCTION sql_sum AS (x) -> sum(x)",
            ],
            sql: "SELECT a AS k FROM t GROUP BY a HAVING sql_sum(k) > 0",
        },
        SqlTestCase {
            name: "sql_udf_unused_argument_must_bind",
            description: "A constant body still checks the argument in the caller's scope.",
            setup_sqls: &["CREATE OR REPLACE FUNCTION sql_constant(x INT) RETURNS INT AS $$ 1 $$"],
            sql: "SELECT sql_constant(missing_arg)",
        },
        SqlTestCase {
            name: "sql_udf_unused_argument_with_aggregate",
            description: "Only the unused argument must bind in the current phase; the aggregate input need not be grouped.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                "CREATE OR REPLACE FUNCTION sql_first(x INT, y INT) RETURNS BIGINT AS $$ sum(x) $$",
            ],
            sql: "SELECT sql_first(b, missing_arg) FROM t GROUP BY a",
        },
        SqlTestCase {
            name: "sql_udf_order_by_argument_phases",
            description: "Through a nested UDF, ORDER BY reads the input column inside sum and the SELECT alias outside it.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                "CREATE OR REPLACE FUNCTION sql_sum AS (x) -> sum(x)",
                "CREATE OR REPLACE FUNCTION sql_mix AS (x, y) -> sql_sum(x) + y",
            ],
            sql: "SELECT a AS b FROM t GROUP BY a ORDER BY sql_mix(b, b)",
        },
        SqlTestCase {
            name: "sql_udf_body_cannot_read_a_table",
            description: "A subquery in a SQL UDF cannot bind a catalog table, including when the body aggregates.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                "CREATE OR REPLACE FUNCTION sql_sum_sub AS (x) -> sum(x) + (SELECT count(*) FROM t)",
            ],
            sql: "SELECT sql_sum_sub(a) FROM t",
        },
        SqlTestCase {
            name: "aggregating_sql_udf_in_lambda_body_is_rejected",
            description: "A lambda body is evaluated per element, so a SQL UDF that aggregates cannot be called in one.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                "CREATE OR REPLACE FUNCTION sql_mix AS (x) -> sum(x) + x",
            ],
            sql: "SELECT array_transform([a], z -> sql_mix(z)) FROM t",
        },
        SqlTestCase {
            name: "scalar_sql_udf_argument_is_not_captured_by_body_lambda",
            description: "A scalar SQL UDF binds its arguments before its body, so a lambda parameter of the body cannot shadow a column of the argument.",
            setup_sqls: &[
                "CREATE TABLE t(a INT, b INT)",
                "CREATE OR REPLACE FUNCTION sql_scalar_capture AS (x) -> array_transform([0], a -> x)[1]",
            ],
            sql: "SELECT sql_scalar_capture(a) FROM t",
        },
    ];

    run_binder_cases("binder_nested_udf.txt", &cases).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_binder_window_core_paths() -> Result<()> {
    let cases = [
        SqlTestCase {
            name: "window_aggregate_does_not_become_group_aggregate",
            description: "An aggregate used as a window function should stay in the window phase rather than becoming a group aggregate.",
            setup_sqls: &["CREATE TABLE t(number UInt64)"],
            sql: "SELECT sum(number) OVER () FROM t",
        },
        SqlTestCase {
            name: "window_partition_rejects_new_aggregate",
            description: "A window PARTITION BY clause must not introduce a new aggregate expression.",
            setup_sqls: &["CREATE TABLE t(number UInt64)"],
            sql: "SELECT row_number() OVER (PARTITION BY sum(number)) FROM t",
        },
        SqlTestCase {
            name: "window_order_rejects_new_aggregate",
            description: "A window ORDER BY clause must not introduce a new aggregate expression.",
            setup_sqls: &["CREATE TABLE t(number UInt64)"],
            sql: "SELECT row_number() OVER (ORDER BY sum(number)) FROM t",
        },
        SqlTestCase {
            name: "window_order_reuses_having_aggregate",
            description: "A window ORDER BY clause should be able to reuse an aggregate introduced later by HAVING.",
            setup_sqls: &["CREATE TABLE t(number UInt64)"],
            sql: "SELECT row_number() OVER (ORDER BY sum(number)) FROM t HAVING sum(number) > 0",
        },
        SqlTestCase {
            name: "window_order_reuses_having_udaf",
            description: "A window ORDER BY clause should be able to reuse a UDAF introduced later by HAVING.",
            setup_sqls: &["CREATE TABLE t(a UInt64, b UInt64)", TEST_UDAF_SQL],
            sql: "SELECT row_number() OVER (ORDER BY weighted_avg(a, b)) FROM t HAVING weighted_avg(a, b) > 0",
        },
        SqlTestCase {
            name: "window_order_reuses_order_by_aggregate",
            description: "A window ORDER BY clause should be able to reuse an aggregate introduced later by ORDER BY.",
            setup_sqls: &["CREATE TABLE t(number UInt64)"],
            sql: "SELECT row_number() OVER (ORDER BY sum(number)) FROM t ORDER BY sum(number)",
        },
        SqlTestCase {
            name: "window_order_reuses_order_by_udaf",
            description: "A window ORDER BY clause should be able to reuse a UDAF introduced later by ORDER BY.",
            setup_sqls: &["CREATE TABLE t(a UInt64, b UInt64)", TEST_UDAF_SQL],
            sql: "SELECT row_number() OVER (ORDER BY weighted_avg(a, b)) FROM t ORDER BY weighted_avg(a, b)",
        },
        SqlTestCase {
            name: "duplicate_window_expression_reuses_window_binding",
            description: "Repeated identical window expressions should reuse the registered window binding.",
            setup_sqls: &["CREATE TABLE t(number UInt64)"],
            sql: "SELECT row_number() OVER (ORDER BY number), row_number() OVER (ORDER BY number) FROM t",
        },
        SqlTestCase {
            name: "multiple_window_expressions_use_window_group",
            description: "Multiple distinct window expressions should bind through WindowGroup instead of nested Window nodes.",
            setup_sqls: &["CREATE TABLE t(number UInt64)"],
            sql: "SELECT row_number() OVER (ORDER BY number), rank() OVER (PARTITION BY number % 3 ORDER BY number) FROM t",
        },
        SqlTestCase {
            name: "laglead_window_from_sqllogictest_binds",
            description: "A sqllogictest LEAD window pattern should still bind through the lag/lead rewrite path.",
            setup_sqls: &["CREATE TABLE t(number UInt64)"],
            sql: "SELECT lead(number, 1, 0) OVER (PARTITION BY number % 3 ORDER BY number + 1) FROM t",
        },
        SqlTestCase {
            name: "nth_value_window_binds",
            description: "An NTH_VALUE window expression should still bind through the dedicated nth_value rewrite path.",
            setup_sqls: &["CREATE TABLE t(number UInt64)"],
            sql: "SELECT nth_value(number, 2) OVER (ORDER BY number) FROM t",
        },
        SqlTestCase {
            name: "within_group_window_aggregate_binds",
            description: "A WITHIN GROUP window aggregate should bind its sort descriptors without turning into a grouped aggregate.",
            setup_sqls: &["CREATE TABLE empsalary(depname String, empno UInt64, salary UInt64)"],
            sql: "SELECT listagg(cast(salary as varchar), '|') WITHIN GROUP (ORDER BY empno DESC) OVER (PARTITION BY depname ORDER BY empno) FROM empsalary",
        },
    ];

    run_binder_cases("binder_window_core.txt", &cases).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_many_window_expressions_bind_as_flat_window_group() -> Result<()> {
    let case = SqlTestCase {
        name: "many_window_expressions_bind_as_flat_window_group",
        description: "Many distinct window expressions should bind as one flat WindowGroup instead of a deep Window chain.",
        setup_sqls: &["CREATE TABLE t(number UInt64)"],
        sql: "SELECT 1",
    };
    let ctx = setup_context(&case).await?;

    let window_count = 128;
    let select_items = (0..window_count)
        .map(|i| format!("lead(number, {i}, number) OVER (ORDER BY number) AS w{i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT {select_items} FROM t");

    let plan = ctx.bind_sql(&sql).await?;
    let Plan::Query { s_expr, .. } = plan else {
        panic!("expected query plan");
    };

    let mut stats = WindowPlanStats::default();
    collect_window_plan_stats(s_expr.logical()?, &mut stats);

    assert_eq!(stats.window_group_nodes, 1);
    assert_eq!(stats.window_nodes, 0);
    assert_eq!(stats.window_group_windows, window_count);
    assert!(
        stats.max_depth < 16,
        "window plan should stay shallow, got depth {}",
        stats.max_depth
    );

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_mixed_partition_windows_bind_as_partitioned_window_groups() -> Result<()> {
    let case = SqlTestCase {
        name: "mixed_partition_windows_bind_as_partitioned_window_groups",
        description: "Window expressions with different partition requirements should bind as separate WindowGroup nodes.",
        setup_sqls: &["CREATE TABLE t(number UInt64, value UInt64)"],
        sql: "SELECT row_number() OVER (ORDER BY value) AS w0, rank() OVER (PARTITION BY number % 3 ORDER BY value) AS w1, dense_rank() OVER (PARTITION BY number % 3 ORDER BY value DESC) AS w2 FROM t",
    };
    let ctx = setup_context(&case).await?;

    let plan = ctx.bind_sql(case.sql).await?;
    let Plan::Query { s_expr, .. } = plan else {
        panic!("expected query plan");
    };

    let mut stats = WindowPlanStats::default();
    collect_window_plan_stats(s_expr.logical()?, &mut stats);

    assert_eq!(stats.window_group_nodes, 2);
    assert_eq!(stats.window_nodes, 0);
    assert_eq!(stats.window_group_windows, 3);
    assert!(
        stats.max_depth < 8,
        "window plan should stay shallow, got depth {}",
        stats.max_depth
    );

    Ok(())
}

#[derive(Default)]
struct WindowPlanStats {
    window_group_nodes: usize,
    window_group_windows: usize,
    window_nodes: usize,
    max_depth: usize,
}

fn collect_window_plan_stats(s_expr: &SExpr, stats: &mut WindowPlanStats) {
    collect_window_plan_stats_inner(s_expr, stats, 1);
}

fn collect_window_plan_stats_inner(s_expr: &SExpr, stats: &mut WindowPlanStats, depth: usize) {
    stats.max_depth = stats.max_depth.max(depth);
    match s_expr.plan() {
        RelOperator::Window(_) => {
            stats.window_nodes += 1;
        }
        RelOperator::WindowGroup(window_group) => {
            stats.window_group_nodes += 1;
            stats.window_group_windows += window_group.windows.len();
        }
        _ => {}
    }

    for child in s_expr.children() {
        collect_window_plan_stats_inner(child, stats, depth + 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_binder_named_window_paths() -> Result<()> {
    let cases = [
        SqlTestCase {
            name: "named_window_from_sqllogictest_binds",
            description: "A named WINDOW clause from sqllogictests should bind as a normal window specification.",
            setup_sqls: &["CREATE TABLE empsalary(depname String, empno UInt64, salary UInt64)"],
            sql: "SELECT depname, empno, salary, sum(salary) OVER w FROM empsalary WINDOW w AS (PARTITION BY depname ORDER BY empno)",
        },
        SqlTestCase {
            name: "named_window_aggregate_order_by_existing_group_aggregate_binds",
            description: "A grouped query should be able to introduce an aggregate inside a named window clause and reuse it across the window aggregate and ORDER BY.",
            setup_sqls: &["CREATE TABLE empsalary(depname String, salary UInt64)"],
            sql: "SELECT depname, sum(sum(salary)) OVER w FROM empsalary GROUP BY depname WINDOW w AS (PARTITION BY 1 ORDER BY sum(salary))",
        },
        SqlTestCase {
            name: "named_window_aggregate_inside_nested_window_expression_binds",
            description: "A named window aggregate introduced from a referenced window spec must still bind when the window expression is nested inside a larger select expression.",
            setup_sqls: &["CREATE TABLE empsalary(depname String, salary UInt64)"],
            sql: "SELECT depname, sum(sum(salary)) OVER w + 1 FROM empsalary GROUP BY depname WINDOW w AS (PARTITION BY 1 ORDER BY sum(salary))",
        },
        SqlTestCase {
            name: "inherited_named_window_from_sqllogictest_binds",
            description: "An inherited named WINDOW specification should bind without losing the base partition spec.",
            setup_sqls: &["CREATE TABLE empsalary(depname String, salary UInt64)"],
            sql: "SELECT rank() OVER w1, dense_rank() OVER w2 FROM empsalary WINDOW w1 AS (PARTITION BY depname), w2 AS (w1 ORDER BY salary DESC)",
        },
        SqlTestCase {
            name: "recursive_named_window_chain_binds",
            description: "A recursive chain of named WINDOW references should resolve inherited partition and order specs.",
            setup_sqls: &["CREATE TABLE empsalary(depname String, salary UInt64)"],
            sql: "SELECT rank() OVER w3 FROM empsalary WINDOW w1 AS (PARTITION BY depname ORDER BY salary), w2 AS (w1), w3 AS (w2)",
        },
        SqlTestCase {
            name: "missing_named_window_in_select_prebind_errors",
            description: "A missing named window referenced from a select-item window expression must fail during prebinding instead of being silently ignored.",
            setup_sqls: &["CREATE TABLE empsalary(depname String, salary UInt64)"],
            sql: "SELECT depname, sum(sum(salary)) OVER w FROM empsalary GROUP BY depname",
        },
        SqlTestCase {
            name: "named_window_rejects_duplicate_name",
            description: "A WINDOW clause must reject duplicate names instead of silently keeping the later definition.",
            setup_sqls: &["CREATE TABLE empsalary(depname String, salary UInt64)"],
            sql: "SELECT rank() OVER w FROM empsalary WINDOW w AS (PARTITION BY depname), W AS (ORDER BY salary)",
        },
        SqlTestCase {
            name: "inherited_named_window_rejects_partition_override",
            description: "Referencing a named window must not add a new PARTITION BY clause.",
            setup_sqls: &["CREATE TABLE empsalary(depname String, salary UInt64)"],
            sql: "SELECT rank() OVER w2 FROM empsalary WINDOW w1 AS (ORDER BY salary), w2 AS (w1 PARTITION BY depname)",
        },
        SqlTestCase {
            name: "inherited_named_window_rejects_duplicate_order_by",
            description: "Referencing a named window with ORDER BY must not specify another ORDER BY.",
            setup_sqls: &["CREATE TABLE empsalary(depname String, salary UInt64)"],
            sql: "SELECT rank() OVER w2 FROM empsalary WINDOW w1 AS (ORDER BY salary), w2 AS (w1 ORDER BY depname)",
        },
        SqlTestCase {
            name: "inherited_named_window_rejects_base_frame",
            description: "Referencing a named window that already contains a frame specification must be rejected.",
            setup_sqls: &["CREATE TABLE empsalary(salary UInt64)"],
            sql: "SELECT sum(salary) OVER w2 FROM empsalary WINDOW w1 AS (ORDER BY salary ROWS CURRENT ROW), w2 AS (w1)",
        },
    ];

    run_binder_cases("binder_window_named.txt", &cases).await
}

/// Plans of grouped SELECT statements and set-returning functions whose shape
/// is their correctness: whether the SELECT is grouped, how often an
/// aggregate is computed, which side of the Aggregate a set-returning
/// function or a subquery is on, and whether an expression reads a key output
/// or is computed again. Results and errors are in sqllogictests, see
/// `query/grouping_sets/README.md`, `03_0003_select_group_by` and
/// `03_0047_select_udaf`; name resolution is in the `group_by_alias`
/// alias-resolution matrix.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_binder_grouping_and_srf_paths() -> Result<()> {
    const T: &[&str] = &["CREATE TABLE t(a Int32 NOT NULL, b Int32 NOT NULL)"];
    const T_U: &[&str] = &[
        "CREATE TABLE t(a Int32 NOT NULL, b Int32 NOT NULL)",
        "CREATE TABLE u(n Int32)",
    ];
    const V: &[&str] = &["CREATE TABLE v(j Variant)"];
    const T_AGG_UDF: &[&str] = &[
        "CREATE TABLE t(a Int32 NOT NULL, b Int32 NOT NULL)",
        "CREATE OR REPLACE FUNCTION agg_udf AS (x) -> sum(x)",
        "CREATE OR REPLACE FUNCTION agg_udf2 AS (x, y) -> sum(x) + y",
    ];
    const T_SCRIPT_UDF: &[&str] = &[
        "CREATE TABLE t(a Int32 NOT NULL, b Int32 NOT NULL)",
        TEST_SCRIPT_UDF_SQL,
    ];
    let cases = [
        // Whether the SELECT is grouped: an Aggregate is built.
        SqlTestCase {
            name: "window_argument_aggregate_makes_select_grouped",
            description: "An aggregate in a window argument makes the SELECT grouped: the Aggregate is below the Window.",
            setup_sqls: T,
            sql: "SELECT sum(sum(a)) OVER () FROM t",
        },
        SqlTestCase {
            name: "sql_udf_aggregate_makes_select_grouped",
            description: "A SQL UDF whose body aggregates makes the SELECT that calls it grouped, and the Aggregate computes its sum.",
            setup_sqls: T_AGG_UDF,
            sql: "SELECT agg_udf(a) FROM t",
        },
        // How often an aggregate is computed.
        SqlTestCase {
            name: "aggregate_shared_by_select_and_having",
            description: "The same aggregate in the SELECT list and HAVING is one aggregate function.",
            setup_sqls: T,
            sql: "SELECT count(*) FROM t HAVING count(*) > 0",
        },
        SqlTestCase {
            name: "qualify_window_argument_reuses_aggregate",
            description: "An aggregate in a QUALIFY window argument that the SELECT list has is not computed again.",
            setup_sqls: T,
            sql: "SELECT b, sum(a) FROM t GROUP BY b QUALIFY sum(sum(a)) OVER () > 0",
        },
        SqlTestCase {
            name: "order_by_expression_over_aggregate_alias_reuses_aggregate",
            description: "An ORDER BY expression over an aggregate alias reads the aggregate output.",
            setup_sqls: T,
            sql: "SELECT b, sum(a) AS s FROM t GROUP BY b ORDER BY s + 1",
        },
        // Which side of the Aggregate a set-returning function or a subquery is on, and
        // how often a set-returning function is evaluated.
        SqlTestCase {
            name: "srf_over_aggregate_is_above_aggregate",
            description: "A set-returning function over an aggregate is evaluated in a ProjectSet above the aggregate.",
            setup_sqls: &[],
            sql: "SELECT unnest(max([11, 12]))",
        },
        SqlTestCase {
            name: "srf_output_reuses_constant_key",
            description: "A constant set-returning function matching a key reads its output, without a second ProjectSet above the aggregate.",
            setup_sqls: T,
            sql: "SELECT unnest([1, 2]), count(*) FROM t GROUP BY unnest([1, 2])",
        },
        SqlTestCase {
            name: "multiple_constant_srf_keys_share_input_project_set",
            description: "Two constant set-returning keys expand together below the aggregate; both SELECT expressions read key outputs.",
            setup_sqls: T,
            sql: "SELECT unnest([1, 2]), unnest([10, 20, 30]), count(*) FROM t GROUP BY unnest([1, 2]), unnest([10, 20, 30])",
        },
        SqlTestCase {
            name: "constant_srf_key_and_nonkey_output_have_separate_project_sets",
            description: "A matching constant SRF reads the key, while a different output SRF expands above the aggregate.",
            setup_sqls: T,
            sql: "SELECT unnest([1, 2]), unnest([10, 20, 30]), count(*) FROM t GROUP BY unnest([1, 2])",
        },
        SqlTestCase {
            name: "composite_constant_srf_key_written_again_reads_key_output",
            description: "A composite key with a constant SRF, written the same in the SELECT list, reads the key output instead of expanding the SRF again above the aggregate.",
            setup_sqls: T,
            sql: "SELECT unnest([1, 2]) + 10, count(*) FROM t GROUP BY unnest([1, 2]) + 10",
        },
        SqlTestCase {
            name: "order_by_srf_inside_composite_key_cannot_expand_again",
            description: "An ORDER BY-only SRF cannot re-expand an input used inside a composite key.",
            setup_sqls: T,
            sql: "SELECT count(*) FROM t GROUP BY unnest([1, 2]) + 10 ORDER BY unnest([1, 2])",
        },
        SqlTestCase {
            name: "srf_inside_key_with_subquery_cannot_expand_again",
            description: "A key with a subquery has no identity, but the SRF inside it is still a part of it: written again, it cannot be expanded again after the aggregate, wherever the subquery is in the key.",
            setup_sqls: T,
            sql: "SELECT unnest([1, 2]) FROM t GROUP BY (SELECT 1) + unnest([1, 2])",
        },
        SqlTestCase {
            name: "srf_inside_aliased_key_with_subquery_cannot_expand_again",
            description: "The same for a key that GROUP BY names by the alias of its SELECT item.",
            setup_sqls: T,
            sql: "SELECT unnest([1, 2]) + (SELECT 1) AS k, unnest([1, 2]) FROM t GROUP BY k",
        },
        SqlTestCase {
            name: "grouping_sets_item_with_subquery_rejects_srf",
            description: "A subquery in a SELECT item that GROUP BY names is allowed in a key of grouping sets, but lets in no other node out of the domain, such as an SRF.",
            setup_sqls: T,
            sql: "SELECT (SELECT 1) + unnest([a]) AS k FROM t GROUP BY ROLLUP(k)",
        },
        SqlTestCase {
            name: "srf_left_of_in_subquery_key_cannot_expand_again",
            description: "The left operand of `x IN (SELECT ..)` is written in the SELECT of the key: the SRF in it is a part of the key, and cannot be expanded again after the aggregate.",
            setup_sqls: T,
            sql: "SELECT unnest([1, 2]) FROM t GROUP BY unnest([1, 2]) IN (SELECT 1)",
        },
        SqlTestCase {
            name: "grouping_sets_item_rejects_srf_left_of_in_subquery",
            description: "The SRF in the left operand of `x IN (SELECT ..)` is out of the domain of the keys of grouping sets, as anywhere in a SELECT item that GROUP BY names.",
            setup_sqls: T,
            sql: "SELECT unnest([a]) IN (SELECT 1) AS k FROM t GROUP BY ROLLUP(k)",
        },
        SqlTestCase {
            name: "composite_srf_key_by_alias_reads_key_output",
            description: "A SELECT item used as a key by alias still reads the whole key output.",
            setup_sqls: T,
            sql: "SELECT unnest([1, 2]) + 10 AS x, count(*) FROM t GROUP BY x",
        },
        SqlTestCase {
            name: "composite_srf_key_by_position_reads_key_output",
            description: "A SELECT item used as a key by position still reads the whole key output.",
            setup_sqls: T,
            sql: "SELECT unnest([1, 2]) + 10, count(*) FROM t GROUP BY 1",
        },
        SqlTestCase {
            name: "nonkey_srf_after_composite_key_stays_above_aggregate",
            description: "A different SRF may still expand above an aggregate with a composite SRF key.",
            setup_sqls: T,
            sql: "SELECT unnest([3, 4]), count(*) FROM t GROUP BY unnest([1, 2]) + 10",
        },
        SqlTestCase {
            name: "where_alias_of_srf_key_is_above_project_set",
            description: "WHERE over the alias of a set-returning key is above the ProjectSet below the aggregate.",
            setup_sqls: T,
            sql: "SELECT unnest([a, a + 10]) AS s, count(*) FROM t WHERE s > 2 GROUP BY s",
        },
        SqlTestCase {
            name: "where_alias_of_grouping_sets_key_is_the_key",
            description: "An alias in WHERE binds the pre-aggregate form of its item first, which is the key the item names in ROLLUP, folded as every expression is.",
            setup_sqls: T,
            sql: "SELECT a + (1 + 1) AS k, count(*) FROM t WHERE k > 0 GROUP BY ROLLUP(k)",
        },
        SqlTestCase {
            name: "subquery_in_aggregate_argument_is_below_aggregate",
            description: "A subquery in an aggregate argument is evaluated below the aggregate.",
            setup_sqls: T_U,
            sql: "SELECT b FROM t GROUP BY b HAVING sum((SELECT max(n) FROM u)) > 0",
        },
        SqlTestCase {
            name: "correlated_subquery_in_aggregate_argument_is_below_aggregate",
            description: "A correlated subquery in an aggregate argument reads the input below the aggregate, not the key output.",
            setup_sqls: T,
            sql: "SELECT b, sum((SELECT t.a * 10)) FROM t GROUP BY ROLLUP(b)",
        },
        SqlTestCase {
            name: "duplicate_srf_is_one_project_set_function",
            description: "Repeated identical set-returning functions are one ProjectSet function.",
            setup_sqls: &[],
            sql: "SELECT unnest([1, 2, 3]), unnest([1, 2, 3])",
        },
        SqlTestCase {
            name: "duplicate_srf_over_aggregate_is_one_project_set_function",
            description: "Repeated set-returning functions over the same aggregate share its output symbol, so they are one ProjectSet function.",
            setup_sqls: T,
            sql: "SELECT unnest([sum(a)]), unnest([sum(a)]) + 1 FROM t",
        },
        SqlTestCase {
            name: "order_by_srf_of_select_list_is_its_output",
            description: "An ORDER BY set-returning function that is in the SELECT list sorts by the output of the same ProjectSet function.",
            setup_sqls: T,
            sql: "SELECT unnest([a, b]) AS u FROM t ORDER BY unnest([a, b])",
        },
        SqlTestCase {
            name: "order_by_srf_over_aggregate_is_its_output",
            description: "An ORDER BY set-returning function over an aggregate is the function in the ProjectSet above the aggregate.",
            setup_sqls: T,
            sql: "SELECT unnest([sum(a)]) FROM t ORDER BY unnest([sum(a)])",
        },
        SqlTestCase {
            name: "order_by_only_srf_is_below_where",
            description: "A set-returning function only in ORDER BY joins the ProjectSet of the SELECT list, below the WHERE that refers to an SRF alias.",
            setup_sqls: T,
            sql: "SELECT unnest([a]) AS u FROM t WHERE u > 1 ORDER BY unnest([b])",
        },
        SqlTestCase {
            name: "order_by_only_srf_in_grouped_select_is_above_aggregate",
            description: "A set-returning function only in the ORDER BY of a grouped SELECT is in the ProjectSet above the aggregate.",
            setup_sqls: T,
            sql: "SELECT b FROM t GROUP BY b ORDER BY unnest([b, 1])",
        },
        // Whether an expression reads a key output or is computed again.
        SqlTestCase {
            name: "ordinary_key_output_is_read_after_aggregate",
            description: "An expression that is an ordinary key reads the key output above the aggregate instead of computing it again.",
            setup_sqls: T,
            sql: "SELECT a + 1, sum(b) FROM t GROUP BY a + 1",
        },
        SqlTestCase {
            name: "ordinary_key_is_folded",
            description: "An ordinary key folds like any expression, here to a constant.",
            setup_sqls: T,
            sql: "SELECT a IS NULL, count(*) FROM t GROUP BY a IS NULL",
        },
        SqlTestCase {
            name: "constant_grouping_set_key_is_read_as_its_output",
            description: "`1 + 1` reads the output of the grouping-set key `1 + 1`, which is NULL in the sets without it, and `coalesce(1 + 1, 100)` is an expression over that output, though the key folds to 2. The literal `2` is a constant above the aggregate.",
            setup_sqls: T,
            sql: "SELECT 2, 1 + 1, coalesce(1 + 1, 100), count(*) FROM t GROUP BY ROLLUP(1 + 1)",
        },
        SqlTestCase {
            name: "literal_grouping_set_key_is_read_as_its_output",
            description: "A literal that is a grouping-set key reads the key output, alone, in `grouping()` and inside another expression.",
            setup_sqls: T,
            sql: "SELECT 'x', grouping('x'), concat('x', 'y'), count(*) FROM t GROUP BY GROUPING SETS (('x'), ())",
        },
        SqlTestCase {
            name: "dependent_key_is_pruned",
            description: "A key over another key, `a + 1` over `a`, is not a group item of its own and is computed above the aggregate.",
            setup_sqls: T,
            sql: "SELECT a, a + 1 AS k, sum(b) FROM t GROUP BY 1, 2",
        },
        SqlTestCase {
            name: "folded_dependent_key_keeps_its_group_item",
            description: "`(a + (1 + 1)) * 3` reads the key `a + 2` once folded, but not as written, so it is not pruned: the SELECT item written as it reads its own key output.",
            setup_sqls: T,
            sql: "SELECT (a + (1 + 1)) * 3 FROM t GROUP BY a + 2, (a + (1 + 1)) * 3",
        },
        SqlTestCase {
            name: "cast_over_tuple_access_key_allocates_no_extra_symbol",
            description: "Matching `s.2::INT` to the key `s.2` binds the tuple access once: the plan has one symbol for it and no other.",
            setup_sqls: T,
            sql: "SELECT s.2::INT, count(*) FROM (SELECT (a, b) AS s FROM t) d GROUP BY s.2",
        },
        SqlTestCase {
            name: "sql_udf_argument_outside_aggregate_reads_key_output",
            description: "The argument of a SQL UDF used outside the aggregate in its body reads the key output.",
            setup_sqls: T_AGG_UDF,
            sql: "SELECT agg_udf2(a, b) FROM t GROUP BY ROLLUP(b)",
        },
        SqlTestCase {
            name: "in_list_key_stays_a_list",
            description: "An IN list that is a key is not rewritten to a join, so the SELECT item matches the key.",
            setup_sqls: T,
            sql: "SETTINGS (inlist_to_join_threshold = 2) SELECT a IN (1, 2, 3), count(*) FROM t GROUP BY ROLLUP(a IN (1, 2, 3))",
        },
        SqlTestCase {
            name: "in_list_join_over_key_reads_key_output",
            description: "An IN list over a key that is rewritten to a join reads the key output above the aggregate.",
            setup_sqls: T,
            sql: "SETTINGS (inlist_to_join_threshold = 2) SELECT a, a IN (1, 2, 3) FROM t GROUP BY ROLLUP(a)",
        },
        SqlTestCase {
            name: "script_udf_key_reads_key_output",
            description: "A script UDF call that is an ordinary key is read as the key output, not called again.",
            setup_sqls: T_SCRIPT_UDF,
            sql: "SELECT add_one(a), count(*) FROM t GROUP BY add_one(a)",
        },
        SqlTestCase {
            name: "nondeterministic_key_reads_key_output",
            description: "A non-deterministic key is read as the key output, so the SELECT item has the value grouped by.",
            setup_sqls: T,
            sql: "SELECT rand(), count(*) FROM t GROUP BY rand()",
        },
        SqlTestCase {
            name: "lambda_key_reads_key_output",
            description: "A lambda function that is an ordinary key is read as the key output: its body refers to the parameter by position, so the SELECT item equals the key.",
            setup_sqls: T,
            sql: "SELECT array_transform([a], x -> x + 1), count(*) FROM t GROUP BY array_transform([a], x -> x + 1)",
        },
        SqlTestCase {
            name: "internal_column_key_reads_key_output",
            description: "An internal column that is a key is read as the key output.",
            setup_sqls: T,
            sql: "SELECT _row_id, count(*) FROM t GROUP BY ROLLUP(_row_id)",
        },
        // Which nodes are keys of grouping sets: those written as a key.
        SqlTestCase {
            name: "grouping_sets_key_with_qualified_names_is_the_key",
            description: "Names resolve to columns before keys are compared, so `t.a + 1` is the key `a + 1`, while `1 + a` is `1` plus the key `a`.",
            setup_sqls: T,
            sql: "SELECT t.a + 1, 1 + a, count(*) FROM t GROUP BY GROUPING SETS ((a + 1), (a))",
        },
        SqlTestCase {
            name: "grouping_sets_key_folds",
            description: "A key of grouping sets folds like any expression: the shift amount `1 - 1` folds to a UInt8, which bit_shift_left takes, and the key reads as its output.",
            setup_sqls: T,
            sql: "SELECT bit_shift_left(1, 1 - 1) AS k, count(*) FROM t GROUP BY ROLLUP(k)",
        },
        SqlTestCase {
            name: "grouping_sets_key_with_folded_constant_argument",
            description: "The sort order of `array_sort` folds to a constant in a key of grouping sets too.",
            setup_sqls: T,
            sql: "SELECT array_sort([2, 1], concat('A', 'SC')) FROM t GROUP BY ROLLUP(array_sort([2, 1], concat('A', 'SC')))",
        },
        SqlTestCase {
            name: "unrelated_projection_binds_after_aggregate",
            description: "A projection that is no key is bound after the aggregate only.",
            setup_sqls: T,
            sql: "SELECT array_sort([2, 1], concat('A', 'SC')) FROM t GROUP BY ROLLUP(a)",
        },
        SqlTestCase {
            name: "star_column_is_the_key_that_is_the_column",
            description: "A column expanded from `*` reads the output of the key that is the column.",
            setup_sqls: T,
            sql: "SELECT * FROM t GROUP BY ROLLUP(a, b)",
        },
        SqlTestCase {
            name: "having_alias_of_same_name_column_is_the_column",
            description: "HAVING sees aliases first, and the alias of the item `a AS a` stands for the column, so `a + 1` is the key `a + 1`.",
            setup_sqls: T,
            sql: "SELECT a AS a, a + 1 FROM t GROUP BY ROLLUP(a + 1), a HAVING a + 1 > 0",
        },
        SqlTestCase {
            name: "outer_key_is_read_through_global_aggregate",
            description: "A subquery that aggregates without keys has no key to match, so `t.a + 1` after its aggregate is the key of the enclosing SELECT, and its own columns are still checked.",
            setup_sqls: T_U,
            sql: "SELECT a + 1, (SELECT count(*) + (t.a + 1) FROM u) FROM t GROUP BY a + 1",
        },
        SqlTestCase {
            name: "outer_composite_key_is_read_in_subquery",
            description: "`t.a + 1` in a correlated subquery is the key `a + 1` of the enclosing SELECT, NULL in the sets without it, rather than the key `a` plus one.",
            setup_sqls: T_U,
            sql: "SELECT a, (SELECT max(n) FROM u WHERE n = t.a + 1) FROM t GROUP BY ROLLUP(a + 1), a",
        },
        SqlTestCase {
            name: "subquery_item_named_by_position_is_the_key",
            description: "A SELECT item that GROUP BY names by position is the key though it holds a subquery: the subquery is evaluated below the aggregate, and the item reads the key output.",
            setup_sqls: T_U,
            sql: "SELECT (SELECT max(n) FROM u) AS m, a, grouping(m) FROM t GROUP BY ROLLUP(1, a)",
        },
        SqlTestCase {
            name: "constant_is_no_key_of_enclosing_select",
            description: "`1 + 1` in a subquery does not refer to the enclosing SELECT, so it is not its key `1 + 1`.",
            setup_sqls: T_U,
            sql: "SELECT 1 + 1, (SELECT 1 + 1 FROM u LIMIT 1), count(*) FROM t GROUP BY ROLLUP(1 + 1)",
        },
        SqlTestCase {
            name: "window_partition_by_grouping_reads_key_outputs",
            description: "A window partitioned by `grouping()` and a CASE over a key reads the key outputs, as in TPC-DS Q70.",
            setup_sqls: T,
            sql: "SELECT a, b, sum(a), rank() OVER (PARTITION BY grouping(a) + grouping(b), CASE WHEN grouping(b) = 0 THEN a END ORDER BY sum(a) DESC) FROM t GROUP BY ROLLUP(a, b)",
        },
        SqlTestCase {
            name: "grouping_alias_of_item_written_as_key",
            description: "A bare alias in `grouping()` names its SELECT item as GROUP BY would; the item `t.a + 1` is written as the key `a + 1`, though GROUP BY does not name it, so `grouping(k)` reads the bit of that key, in HAVING and ORDER BY too.",
            setup_sqls: T,
            sql: "SELECT t.a + 1 AS k, grouping(k), count(*) FROM t GROUP BY ROLLUP(a + 1) HAVING grouping(k) >= 0 ORDER BY grouping(k)",
        },
        SqlTestCase {
            name: "grouping_alias_item_names_resolve_as_in_group_by",
            description: "The names in the item of a `grouping()` alias resolve as in GROUP BY, a column first, though HAVING sees the alias `a` of `b` first: the item `a + 1` is the key `a + 1`.",
            setup_sqls: T,
            sql: "SELECT b AS a, a + 1 AS k, grouping(k), count(*) FROM t GROUP BY ROLLUP(a + 1, b) HAVING grouping(k) = 0",
        },
        SqlTestCase {
            name: "grouping_name_is_column_first",
            description: "In `grouping()`, as in GROUP BY, a name is an input column first: `a` is the key `a`, not the item aliased `a`.",
            setup_sqls: T,
            sql: "SELECT b AS a, grouping(a) FROM t GROUP BY ROLLUP(a, b)",
        },
        SqlTestCase {
            name: "access_below_access_key_reads_its_output",
            description: "An access that extends the paths of a key that is an access reads the key output and takes the rest of its paths from it, rather than the key `j`.",
            setup_sqls: V,
            sql: "SELECT j['x']['y'] FROM v GROUP BY GROUPING SETS ((j['x']), (j))",
        },
        SqlTestCase {
            name: "colon_access_below_access_key_reads_its_output",
            description: "`:` writes the same access as brackets.",
            setup_sqls: V,
            sql: "SELECT j:x:y FROM v GROUP BY ROLLUP(j['x'])",
        },
        SqlTestCase {
            name: "cast_over_access_below_key_reads_its_output",
            description: "A cast is bound over its argument, an access below the key, which reads the key output.",
            setup_sqls: V,
            sql: "SELECT j['x']['y']::INT FROM v GROUP BY ROLLUP(j['x'])",
        },
        SqlTestCase {
            name: "longer_access_that_is_a_key_reads_its_output",
            description: "A longer access that is a key itself is that key.",
            setup_sqls: V,
            sql: "SELECT j['x']['y'] FROM v GROUP BY GROUPING SETS ((j['x']), (j['x']['y']))",
        },
        SqlTestCase {
            name: "access_over_column_key_reads_its_output",
            description: "A key that is a column is no access, so an access over it reads its output.",
            setup_sqls: V,
            sql: "SELECT j['x']['y'] FROM v GROUP BY ROLLUP(j)",
        },
        SqlTestCase {
            name: "get_chain_over_get_key_reads_its_output",
            description: "`get` is an ordinary call: the inner call is the key `get(j, 'x')`, whose output the outer call reads, NULL in the sets without it, rather than the key `j`.",
            setup_sqls: V,
            sql: "SELECT get(get(j, 'x'), 'y') FROM v GROUP BY GROUPING SETS ((get(j, 'x')), (j))",
        },
        SqlTestCase {
            name: "get_over_access_key_reads_its_output",
            description: "A call over the key `j['x']`, `get` or `get_by_keypath`, reads its output.",
            setup_sqls: V,
            sql: "SELECT get(j['x'], 'y'), j['x'] -> 'y', get_by_keypath(j['x'], '{\"y\"}') FROM v GROUP BY ROLLUP(j['x'])",
        },
        SqlTestCase {
            name: "variant_cast_over_key_reads_key_output",
            description: "A cast over a variant path key is the cast of the key output.",
            setup_sqls: V,
            sql: "SELECT j['a']::INT, count(*) FROM v GROUP BY ROLLUP(j['a'])",
        },
    ];

    run_binder_cases("binder_grouping.txt", &cases).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_clause_prepass_skips_subquery_metadata_side_effects() -> Result<()> {
    let cases = [
        SqlTestCase {
            name: "having_subquery_prepass_metadata",
            description: "",
            setup_sqls: &["CREATE TABLE t(number UInt64)"],
            sql: "SELECT sum(number) FROM t HAVING EXISTS (SELECT 1 FROM t AS inner_t WHERE inner_t.number > 0)",
        },
        SqlTestCase {
            name: "order_by_subquery_prepass_metadata",
            description: "",
            setup_sqls: &["CREATE TABLE t(number UInt64)"],
            sql: "SELECT number FROM t ORDER BY (SELECT max(number) FROM t AS inner_t)",
        },
    ];

    for case in cases {
        let ctx = setup_context(&case).await?;
        let plan = ctx.bind_sql(case.sql).await?;
        let Plan::Query { metadata, .. } = plan else {
            panic!("expected query plan for {}", case.name);
        };

        let table_count = metadata.read().tables().len();
        assert_eq!(
            table_count, 2,
            "{} should only keep metadata for the outer query and the final subquery bind",
            case.name
        );
    }

    Ok(())
}

/// The SELECT list of a GROUPING SETS query is bound after the keys are known.
/// Before that, only the items GROUP BY, WHERE or key matching refer to are
/// bound, so a subquery elsewhere in the SELECT list is bound once.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_grouping_sets_binds_select_subqueries_once() -> Result<()> {
    let setup_sqls: &[&str] = &[
        "CREATE TABLE t1(a Int32)",
        "CREATE TABLE t2(b Int32)",
        "CREATE TABLE t3(n Int32)",
    ];
    let cases = [
        (
            "correlated_select_subquery",
            "SELECT a, (SELECT max(n) FROM t3 WHERE n <= t1.a) FROM t1 GROUP BY ROLLUP(a)",
            2,
        ),
        // Binding every SELECT item twice would bind t3 twice and t2 four times.
        (
            "nested_grouping_sets",
            "SELECT a, (SELECT (SELECT max(b) FROM t2) FROM t3 GROUP BY ROLLUP(n) LIMIT 1) FROM t1 GROUP BY ROLLUP(a)",
            3,
        ),
        (
            "order_by_alias_of_subquery",
            "SELECT a, (SELECT max(n) FROM t3) AS m FROM t1 GROUP BY ROLLUP(a) ORDER BY m",
            2,
        ),
        (
            "having_alias_of_subquery",
            "SELECT a, (SELECT max(n) FROM t3) AS m FROM t1 GROUP BY ROLLUP(a) HAVING m > 0",
            2,
        ),
    ];

    for (name, sql, tables) in cases {
        let case = SqlTestCase {
            name,
            description: "",
            setup_sqls,
            sql,
        };
        let ctx = setup_context(&case).await?;
        let plan = ctx.bind_sql(case.sql).await?;
        let Plan::Query { metadata, .. } = plan else {
            panic!("expected query plan for {name}");
        };
        assert_eq!(metadata.read().tables().len(), tables, "{name}");
    }

    Ok(())
}

/// The sets of the grouping-sets Aggregate in a plan, as the positions of
/// their keys among its group items.
fn grouping_sets_by_key_position(s_expr: &SExpr) -> Option<Vec<Vec<usize>>> {
    if let RelOperator::Aggregate(aggregate) = s_expr.plan()
        && let Some(grouping_sets) = &aggregate.grouping_sets
    {
        let position = |index| {
            aggregate
                .group_items
                .iter()
                .position(|item| item.index == index)
                .unwrap()
        };
        return Some(
            grouping_sets
                .sets
                .iter()
                .map(|set| set.iter().map(|index| position(*index)).collect())
                .collect(),
        );
    }
    s_expr.children().find_map(grouping_sets_by_key_position)
}

/// A GROUP BY item that ROLLUP or CUBE repeats in sets is the same key in
/// each, as is the same key written elsewhere, by alias, position or
/// expression.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_grouping_sets_members_are_keys() -> Result<()> {
    let case = SqlTestCase {
        name: "grouping_sets_members_are_keys",
        description: "",
        setup_sqls: &["CREATE TABLE t(a Int32 NOT NULL, b Int32 NOT NULL)"],
        sql: "SELECT a + 1 AS k, b, count(*) FROM t GROUP BY CUBE(k, 2), ROLLUP(a + 1)",
    };
    let ctx = setup_context(&case).await?;
    let Plan::Query { s_expr, .. } = ctx.bind_sql(case.sql).await? else {
        panic!("expected a query plan");
    };
    // CUBE(k, 2) times ROLLUP(a + 1), where `k` and `a + 1` are one key.
    assert_eq!(
        grouping_sets_by_key_position(s_expr.logical()?),
        Some(vec![vec![0], vec![], vec![0, 1], vec![1]])
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_materialized_cte_virtual_column_rewrite() -> Result<()> {
    const CREATE_VIRTUAL_COLUMN_TABLE: &str =
        "CREATE TABLE t(v JSON NULL) storage_format = 'parquet' enable_virtual_column = true";
    const CREATE_NON_VIRTUAL_COLUMN_TABLE: &str =
        "CREATE TABLE t_no_vc(v JSON NULL) storage_format = 'parquet'";
    const CREATE_OTHER_MESSAGE_TABLE: &str =
        "CREATE TABLE other_table(message JSON NULL) storage_format = 'parquet'";

    const SQL_WITH_CTE: &str = r#"
    settings (enable_experimental_virtual_column = 1, enable_auto_materialize_cte = 1) 
    WITH logs AS (SELECT v['message'] AS message FROM t) 
        SELECT message['attribute']['user_id'] FROM logs 
        UNION ALL SELECT message['attribute']['account_id'] FROM logs;
"#;

    const SQL_WITH_CHAINED_CTE: &str = r#"
    settings (enable_experimental_virtual_column = 1, enable_auto_materialize_cte = 1) 
    WITH logs AS (SELECT v['message'] AS message FROM t), 
        attrs AS (SELECT message['attribute'] AS attr FROM logs),
        users AS (SELECT attr['user_id'] AS user_id, attr['name'] AS name FROM attrs)
        SELECT user_id, name FROM users;
"#;

    const SQL_WITH_CTE_MULTI_FIELDS: &str = r#"
    settings (enable_experimental_virtual_column = 1, enable_auto_materialize_cte = 1) 
    WITH logs AS (SELECT v['message'] AS message, v['response'] AS response FROM t),
        base AS (SELECT message['attribute']['user_id']::Int32 AS user_id, 
            message['attribute']['trace_id']::Int32 AS trace_id, 
            message['attribute']['level']::String AS level,
            response['status_code']::Int64 AS status_code,
            response['error_message']::String AS error_message FROM logs)
        SELECT user_id, trace_id, level, status_code, error_message FROM base
"#;

    const SQL_WITHOUT_TABLE_VIRTUAL_COLUMNS: &str = r#"
    settings (enable_experimental_virtual_column = 1, enable_auto_materialize_cte = 1)
    WITH logs AS (SELECT v['message'] AS message FROM t_no_vc)
        SELECT message['attribute']['user_id'] FROM logs
        UNION ALL SELECT message['attribute']['account_id'] FROM logs;
    "#;

    const SQL_WITH_AMBIGUOUS_UNQUALIFIED_COLUMN: &str = r#"
    settings (enable_experimental_virtual_column = 1, enable_auto_materialize_cte = 1)
    WITH logs AS (SELECT v['message'] AS message FROM t)
        SELECT message['attribute']['user_id'] FROM logs, other_table
        UNION ALL SELECT message['attribute']['account_id'] FROM logs, other_table;
    "#;

    let cases = [
        SqlTestCase {
            name: "materialized_cte_virtual_column_rewrites",
            description: "A materialized CTE consumer should still expose the full base-table JSON path when virtual-column rewrite is enabled.",
            setup_sqls: &[CREATE_VIRTUAL_COLUMN_TABLE],
            sql: SQL_WITH_CTE,
        },
        SqlTestCase {
            name: "materialized_cte_virtual_column_rewrites_chained_ctes",
            description: "A chained materialized CTE should preserve the original base-table JSON path across multiple CTE layers.",
            setup_sqls: &[CREATE_VIRTUAL_COLUMN_TABLE],
            sql: SQL_WITH_CHAINED_CTE,
        },
        SqlTestCase {
            name: "materialized_cte_virtual_column_rewrites_multi_fields",
            description: "Multiple downstream CTE fields reading the same materialized source CTE should push their JSON path requirements back to the source.",
            setup_sqls: &[CREATE_VIRTUAL_COLUMN_TABLE],
            sql: SQL_WITH_CTE_MULTI_FIELDS,
        },
        SqlTestCase {
            name: "materialized_cte_static_json_paths_without_table_virtual_columns",
            description: "A materialized CTE should still precompute static JSON paths inside the producer even when the source table has no Fuse virtual columns.",
            setup_sqls: &[CREATE_NON_VIRTUAL_COLUMN_TABLE],
            sql: SQL_WITHOUT_TABLE_VIRTUAL_COLUMNS,
        },
        SqlTestCase {
            name: "materialized_cte_unqualified_column_preserves_ambiguity",
            description: "An unqualified materialized CTE output should not be rewritten before binder can reject an ambiguous column reference.",
            setup_sqls: &[CREATE_VIRTUAL_COLUMN_TABLE, CREATE_OTHER_MESSAGE_TABLE],
            sql: SQL_WITH_AMBIGUOUS_UNQUALIFIED_COLUMN,
        },
    ];

    run_binder_cases_with_commercial_license("binder_materialized_cte_virtual_column.txt", &cases)
        .await
}
