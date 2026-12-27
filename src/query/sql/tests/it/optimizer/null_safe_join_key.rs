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

use std::collections::HashMap;
use std::io::Write;

use databend_common_exception::Result;
use databend_common_sql::MetadataRef;
use databend_common_sql::optimizer::ir::PExpr;
use databend_common_sql::plans::PhysicalRelOperator;
use databend_common_sql::plans::Plan;

use super::table_statistics;
use crate::framework::LiteTableContext;
use crate::framework::golden::open_golden_file;
use crate::framework::golden::write_case_title;

struct NullSafeJoinKeyCase {
    name: &'static str,
    description: &'static str,
    sql: &'static str,
}

const TABLES: [(&str, u64); 3] = [
    (
        "CREATE TABLE ns_a (k INT NULL, g INT NULL, v INT NULL, j VARIANT NULL)",
        1_000_000,
    ),
    (
        "CREATE TABLE ns_b (k INT NULL, g INT NULL, v INT NULL, j VARIANT NULL, id INT NOT NULL)",
        1_000,
    ),
    ("CREATE TABLE ns_c (g INT NULL)", 1_000),
];

/// `IS NOT DISTINCT FROM` between the two sides of a join is a join key.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_null_safe_join_keys() -> Result<()> {
    let cases = [
        NullSafeJoinKeyCase {
            name: "equality_implies_null_safe_equality",
            description: "`=` implies the NULL-safe condition on the same columns, so only `=` is kept.",
            sql: "SELECT a.v FROM ns_a a JOIN ns_b b
ON a.k IS NOT DISTINCT FROM b.k AND a.g = b.g AND a.k = b.k",
        },
        NullSafeJoinKeyCase {
            name: "where_condition",
            description: "In WHERE, across a comma join. The other condition stays a filter.",
            sql: "SELECT a.v FROM ns_a a, ns_b b WHERE b.k IS NOT DISTINCT FROM a.k AND a.v < b.v",
        },
        NullSafeJoinKeyCase {
            name: "side_without_null",
            description: "A side without NULL makes it an ordinary key.",
            sql: "SELECT a.v FROM ns_a a JOIN ns_b b ON a.k IS NOT DISTINCT FROM b.id",
        },
        NullSafeJoinKeyCase {
            name: "full_join",
            description: "An outer join uses the key too.",
            sql: "SELECT a.v FROM ns_a a FULL JOIN ns_b b ON a.k IS NOT DISTINCT FROM b.k",
        },
        NullSafeJoinKeyCase {
            name: "not_exists",
            description: "The condition of a correlated NOT EXISTS is a key.",
            sql: "SELECT a.v FROM ns_a a
WHERE NOT EXISTS (SELECT 1 FROM ns_b b WHERE b.k IS NOT DISTINCT FROM a.k)",
        },
        NullSafeJoinKeyCase {
            name: "insert_only_merge",
            description: "The ON condition of MERGE is a key.",
            sql: "MERGE INTO ns_a a USING ns_b b
ON a.k IS NOT DISTINCT FROM b.k AND a.g IS NOT DISTINCT FROM b.g
WHEN NOT MATCHED THEN INSERT (k) VALUES (b.k)",
        },
        NullSafeJoinKeyCase {
            name: "variant_stays_filter",
            description: "Equal variants can be encoded differently, so a variant is not a key.",
            sql: "SELECT a.v FROM ns_a a JOIN ns_b b ON a.j IS NOT DISTINCT FROM b.j",
        },
        NullSafeJoinKeyCase {
            name: "distinct_from_stays_filter",
            description: "A negated comparison is not a key.",
            sql: "SELECT a.v FROM ns_a a JOIN ns_b b ON a.k IS DISTINCT FROM b.k",
        },
        NullSafeJoinKeyCase {
            name: "constant_on_equal_key",
            description: "A NULL-safe key does not stop a constant from reaching both sides of the `=` key.",
            sql: "SELECT a.v FROM ns_a a JOIN ns_b b
ON a.k IS NOT DISTINCT FROM b.k AND a.g = b.g WHERE a.g = 5",
        },
        NullSafeJoinKeyCase {
            name: "constant_side",
            description: "A join with a constant row becomes a filter.",
            sql: "SELECT a.v FROM ns_a a JOIN (SELECT 5 AS k) x ON a.k IS NOT DISTINCT FROM x.k",
        },
        NullSafeJoinKeyCase {
            name: "correlated_intersect",
            description: "The key of INTERSECT stays NULL-safe when its subquery is decorrelated.",
            sql: "SELECT a.v, (
    SELECT count(*) FROM (SELECT k FROM ns_b b WHERE b.g = a.g INTERSECT SELECT g FROM ns_c) x
) FROM ns_a a",
        },
        NullSafeJoinKeyCase {
            name: "join_order",
            description: "Join reordering sees the keys, so the small tables b and c are not cross joined.",
            sql: "SELECT a.v FROM ns_b b, ns_c c, ns_a a
WHERE a.k IS NOT DISTINCT FROM b.k AND a.g IS NOT DISTINCT FROM c.g",
        },
    ];

    let mut file = open_golden_file("optimizer", "null_safe_join_key.txt")?;
    for case in &cases {
        let ctx = LiteTableContext::create().await?;
        ctx.configure_for_optimizer_case(false)?;
        for (sql, rows) in TABLES {
            ctx.register_table_sql_with_stats(
                sql,
                Some(table_statistics(rows)),
                HashMap::new(),
                HashMap::new(),
            )
            .await?;
        }
        let plan = ctx.optimize_plan(ctx.bind_sql(case.sql).await?).await?;
        write_case_title(&mut file, case.name, case.description)?;
        writeln!(file, "sql: {}", case.sql)?;
        match &plan {
            Plan::Query {
                s_expr, metadata, ..
            } => write_joins(&mut file, s_expr.planned()?.expr(), metadata, 0)?,
            Plan::DataMutation {
                s_expr, metadata, ..
            } => write_joins(&mut file, s_expr.planned()?, metadata, 0)?,
            _ => unreachable!(),
        }
        writeln!(file)?;
    }
    Ok(())
}

fn write_joins(
    file: &mut impl Write,
    s_expr: &PExpr,
    metadata: &MetadataRef,
    depth: usize,
) -> Result<()> {
    let indent = "  ".repeat(depth);
    let mut child_depth = depth;
    match s_expr.plan() {
        PhysicalRelOperator::Join(join) => {
            writeln!(file, "{indent}{:?} join", join.join_type)?;
            for condition in &join.equi_conditions {
                writeln!(
                    file,
                    "{indent}  key: {} {} {}",
                    condition.left.as_expr()?.sql_display(),
                    if condition.is_null_equal { "<=>" } else { "=" },
                    condition.right.as_expr()?.sql_display(),
                )?;
            }
            for condition in &join.non_equi_conditions {
                writeln!(
                    file,
                    "{indent}  filter: {}",
                    condition.as_expr()?.sql_display()
                )?;
            }
            child_depth += 1;
        }
        PhysicalRelOperator::Scan(scan) => {
            let metadata = metadata.read();
            writeln!(
                file,
                "{indent}scan {}",
                metadata.table(scan.table_index).name()
            )?;
        }
        _ => {}
    }
    for child in s_expr.children() {
        write_joins(file, child, metadata, child_depth)?;
    }
    Ok(())
}
