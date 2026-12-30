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

use std::io::Write;

use databend_common_exception::Result;

use crate::framework::golden::SqlTestCase;
use crate::framework::golden::open_golden_file;
use crate::framework::golden::setup_context;
use crate::framework::golden::write_case_header;

const T: &str = "CREATE TABLE t(x DECIMAL(15, 2), k INT NOT NULL, v STRING NOT NULL)";
const U: &str = "CREATE TABLE u(k INT NOT NULL, v STRING NOT NULL)";

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_filter_constant_substitution() -> Result<()> {
    let mut file = open_golden_file("optimizer", "constant_substitution.txt")?;
    let cases = [
        SqlTestCase {
            name: "scan_substitutes_exact_decimal_with_column_scale",
            description: "The Scan can evaluate the string conversion at 5.00, not at 5 or 5.0, regardless of conjunct order.",
            setup_sqls: &[T],
            sql: "SELECT k FROM t WHERE to_string(x) = v AND x = 5.0",
        },
        SqlTestCase {
            name: "scan_reverses_integer_to_decimal_widening",
            description: "The Decimal equality identifies the original integer value without rounding.",
            setup_sqls: &[T],
            sql: "SELECT k FROM t WHERE CAST(k AS DECIMAL(12, 2)) = 5.00 AND to_string(k) = v",
        },
        SqlTestCase {
            name: "scan_reverses_widened_range",
            description: "A reversed bound through exact widening becomes a direct lower bound on k.",
            setup_sqls: &[T],
            sql: "SELECT k FROM t WHERE 2.00 < CAST(CAST(k AS BIGINT) AS DECIMAL(22, 2))",
        },
        SqlTestCase {
            name: "scan_does_not_round_the_comparison_literal",
            description: "The literal 5.001 does not identify any value at the column's scale.",
            setup_sqls: &[T],
            sql: "SELECT k FROM t WHERE x = 5.001 AND to_string(x) = v",
        },
        SqlTestCase {
            name: "scan_ignores_equality_through_lossy_cast",
            description: "The equality cannot determine x because multiple values round to 5.",
            setup_sqls: &[T],
            sql: "SELECT k FROM t WHERE CAST(x AS DECIMAL(15, 0)) = 5 AND to_string(x) = v",
        },
        SqlTestCase {
            name: "scan_ignores_equality_inside_or",
            description: "The first OR arm does not prove x equals 5 on every row kept by the filter.",
            setup_sqls: &[T],
            sql: "SELECT k FROM t WHERE (x = 5 OR k = 2) AND to_string(x) = v",
        },
        SqlTestCase {
            name: "scan_leaves_a_fallible_consumer_unchanged",
            description: "The cast from String can fail on rows that have not yet been checked against k = 5.",
            setup_sqls: &[T],
            sql: "SELECT k FROM t WHERE k = 5 AND CAST(v AS INT) > k",
        },
        SqlTestCase {
            name: "scan_does_not_substitute_signed_zero",
            description: "Floating-point equality does not prove the sign bit of zero.",
            setup_sqls: &["CREATE TABLE t(x DOUBLE NOT NULL, v DOUBLE NOT NULL)"],
            sql: "SELECT x FROM t WHERE x = 0.0::DOUBLE AND NOT same_stored_value(x, v)",
        },
        SqlTestCase {
            name: "inner_join_substitutes_before_classifying_the_predicate",
            description: "The mixed comparison becomes a predicate on u without changing the Decimal scale or the join key.",
            setup_sqls: &[T, U],
            sql: "SELECT t.k FROM t JOIN u ON t.k = u.k WHERE x = 5 AND to_string(x) > u.v",
        },
    ];

    for case in &cases {
        let ctx = setup_context(case).await?;
        let plan = ctx.optimize_plan(ctx.bind_sql(case.sql).await?).await?;
        write_case_header(&mut file, case)?;
        writeln!(
            file,
            "optimized_plan:\n{}\n",
            plan.format_indent(Default::default(), &ctx.stat_context()?)?
        )?;
    }
    Ok(())
}
