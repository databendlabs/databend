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
use std::sync::Arc;

use databend_common_catalog::table_context::TableContextSettings;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_sql::optimizer::ir::ExprVisitor;
use databend_common_sql::optimizer::ir::PExpr;
use databend_common_sql::optimizer::ir::PVisitAction as VisitAction;
use databend_common_sql::optimizer::ir::Physical;
use databend_common_sql::plans::PhysicalRelOperator;
use databend_common_sql::plans::Plan;

use crate::framework::LiteTableContext;
use crate::framework::golden::SqlTestCase;
use crate::framework::golden::open_golden_file;
use crate::framework::golden::write_case_header;

const SETUP_SQLS: &[&str] = &[
    "CREATE TABLE p (a BIGINT, s STRING)",
    "CREATE TABLE b (k BIGINT, s STRING)",
];

/// The number of equi conditions of each join, in visit order.
fn equi_condition_counts(expr: &PExpr) -> Result<Vec<usize>> {
    struct Counts(Vec<usize>);
    impl ExprVisitor<Physical> for Counts {
        fn visit(&mut self, expr: &PExpr) -> Result<VisitAction> {
            if let PhysicalRelOperator::Join(join) = expr.plan() {
                self.0.push(join.join().equi_conditions.len());
            }
            Ok(VisitAction::Continue)
        }
    }
    let mut counts = Counts(vec![]);
    expr.accept(&mut counts)?;
    Ok(counts.0)
}

async fn plan(sql: &str) -> Result<(Arc<LiteTableContext>, Plan)> {
    let ctx = LiteTableContext::create().await?;
    ctx.set_table_warehouse_distribution(true);
    ctx.set_cluster_node_num(2);
    ctx.get_settings()
        .set_setting("disable_join_reorder".to_string(), "1".to_string())?;
    for setup_sql in SETUP_SQLS {
        ctx.register_setup_sql(setup_sql).await?;
    }
    let raw = ctx.bind_sql(sql).await?;
    let planned = ctx.optimize_plan(raw).await?;
    Ok((ctx, planned))
}

// A join evaluates its keys more than once, so an equality of non-deterministic expressions
// remains a join condition, evaluated once for each pair of rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_non_deterministic_equality_is_not_a_join_key() -> Result<()> {
    let mut file = open_golden_file("optimizer", "non_deterministic_join_keys.txt")?;
    let description = "An equality of expressions that give a new value at each evaluation, such as rand(), is a join condition, not a join key. Functions such as now() give one value within a query and stay in keys.";
    for (name, sql, expected) in [
        (
            "on_clause",
            "SELECT * FROM p JOIN b ON p.a = b.k + CAST(rand() * 2 AS BIGINT)",
            vec![0],
        ),
        (
            "on_clause_with_deterministic_key",
            "SELECT * FROM p LEFT JOIN b ON p.s = b.s AND p.a = b.k + CAST(rand() * 2 AS BIGINT)",
            vec![1],
        ),
        (
            "where_clause",
            "SELECT * FROM p, b WHERE concat(b.s, if(rand() < 0.5, 'x', 'y')) = p.s",
            vec![0],
        ),
        (
            "full_join",
            "SELECT * FROM p FULL JOIN b ON p.a = b.k + CAST(rand() * 2 AS BIGINT)",
            vec![0],
        ),
        (
            "correlated_exists",
            "SELECT * FROM b WHERE EXISTS (SELECT 1 FROM p WHERE p.a = b.k + CAST(rand() * 2 AS BIGINT))",
            vec![0],
        ),
        (
            "per_query_function_on_clause",
            "SELECT * FROM p JOIN b ON p.a = b.k + (to_unix_timestamp(now()) - to_unix_timestamp(now()))",
            vec![1],
        ),
        (
            "per_query_function_in_subquery",
            "SELECT * FROM b WHERE b.k + (to_yyyymmdd(today()) - to_yyyymmdd(today())) IN (SELECT a FROM p)",
            vec![1],
        ),
    ] {
        let case = SqlTestCase {
            name,
            description,
            setup_sqls: SETUP_SQLS,
            sql,
        };
        let (ctx, planned) = plan(sql).await?;
        let Plan::Query { s_expr, .. } = &planned else {
            unreachable!()
        };
        assert_eq!(
            equi_condition_counts(s_expr.planned()?.expr())?,
            expected,
            "{name}"
        );
        write_case_header(&mut file, &case)?;
        writeln!(
            file,
            "optimized_plan:\n{}",
            planned.format_indent(Default::default(), &ctx.stat_context()?)?
        )?;
    }
    Ok(())
}

// ANY JOIN and IN subqueries have no join condition to fall back to, and a key that depends on
// the preceding rows of its input would change its result as one.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_non_deterministic_join_keys_are_rejected() -> Result<()> {
    for sql in [
        "SELECT * FROM p INNER ANY JOIN b ON p.a = b.k + CAST(rand() * 2 AS BIGINT)",
        "SELECT * FROM p LEFT ANY JOIN b ON p.s = b.s AND p.a = b.k + CAST(rand() * 2 AS BIGINT)",
        "SELECT * FROM b WHERE b.k + CAST(rand() * 2 AS BIGINT) IN (SELECT a FROM p)",
        "SELECT * FROM b WHERE b.k + CAST(rand() * 2 AS BIGINT) IN (SELECT a FROM p WHERE p.s = b.s)",
        "SELECT b.k + CAST(rand() * 2 AS BIGINT) > ANY (SELECT a FROM p) FROM b",
        "SELECT * FROM p JOIN b ON running_difference(p.a) = b.k",
    ] {
        let error = plan(sql).await.err().unwrap_or_else(|| panic!("{sql}"));
        assert_eq!(
            error.code(),
            ErrorCode::SemanticError("").code(),
            "{sql}: {error}"
        );
    }
    Ok(())
}
