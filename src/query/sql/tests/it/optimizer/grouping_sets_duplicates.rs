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

use databend_common_catalog::table_context::TableContextSettings;
use databend_common_exception::Result;

use crate::framework::LiteTableContext;
use crate::framework::golden::SqlTestCase;
use crate::framework::golden::open_golden_file;
use crate::framework::golden::write_case_title;

const TABLE: &str = "CREATE TABLE t(a INT, b INT)";

const QUERIES: [&str; 4] = [
    "SELECT n FROM (SELECT sum(a) AS n FROM t GROUP BY GROUPING SETS (())) g",
    "SELECT count(*), count(DISTINCT n) FROM (SELECT sum(a) AS n FROM t GROUP BY GROUPING SETS ((), ())) g",
    "SELECT a, b, grouping(a, b), count(*) FROM t GROUP BY GROUPING SETS ((a, b), (b, a), (b), ())",
    "SELECT a, count(*) OVER () FROM t GROUP BY GROUPING SETS ((a), (a), ())",
];

async fn write_optimized_case(
    file: &mut impl std::io::Write,
    case: &SqlTestCase,
    union: &str,
) -> Result<()> {
    let ctx = LiteTableContext::create().await?;
    ctx.set_cluster_node_num(3);
    ctx.set_table_warehouse_distribution(true);
    for setup_sql in case.setup_sqls {
        ctx.register_setup_sql(setup_sql).await?;
    }
    ctx.get_settings()
        .set_setting("grouping_sets_to_union".to_string(), union.to_string())?;

    let raw_plan = ctx.bind_sql(case.sql).await?;
    let optimized_plan = ctx.optimize_plan(raw_plan.clone()).await?;

    write_case_title(
        file,
        &format!("{}_union_{union}", case.name),
        case.description,
    )?;
    writeln!(file, "sql: {}", case.sql)?;
    writeln!(file, "nodes: 3")?;
    writeln!(file, "grouping_sets_to_union: {union}")?;
    writeln!(file, "raw_plan:")?;
    writeln!(
        file,
        "{}",
        raw_plan.format_indent(Default::default(), &ctx.stat_context()?)?
    )?;
    writeln!(file, "optimized_plan:")?;
    writeln!(
        file,
        "{}",
        optimized_plan.format_indent(Default::default(), &ctx.stat_context()?)?
    )?;
    writeln!(file)?;

    Ok(())
}

/// A grouping-sets aggregate whose sets are all empty, such as
/// `GROUPING SETS ((), ())`, groups only by `_grouping_id`. The expansion before
/// the partial aggregate computes it, so a distributed plan must not hash the
/// aggregate input by it. Repeating duplicate sets also reads it above the
/// aggregate.
#[tokio::test(flavor = "multi_thread")]
async fn test_grouping_sets_without_keys_plan_in_cluster() -> Result<()> {
    for union in ["0", "1"] {
        for nodes in [1, 3] {
            let ctx = LiteTableContext::create().await?;
            ctx.set_cluster_node_num(nodes);
            ctx.set_table_warehouse_distribution(true);
            ctx.register_setup_sql(TABLE).await?;
            ctx.get_settings()
                .set_setting("grouping_sets_to_union".to_string(), union.to_string())?;
            for sql in QUERIES {
                let plan = ctx.bind_sql(sql).await?;
                ctx.optimize_plan(plan).await.map_err(|e| {
                    e.add_message_back(format!(
                        " (grouping_sets_to_union={union}, nodes={nodes}, sql={sql})"
                    ))
                })?;
            }
        }
    }
    Ok(())
}

/// Record the 3-node optimized plans so the exchange key and the `ProjectSet`
/// above the aggregate stay asserted, not only that optimization returns `Ok`.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_grouping_sets_duplicates_optimizer_plans() -> Result<()> {
    let mut file = open_golden_file("optimizer", "grouping_sets_duplicates.txt")?;
    let cases = [
        SqlTestCase {
            name: "empty_grouping_set",
            description: "A single empty grouping set has no hash keys, so a 3-node plan must shuffle the aggregate by a constant.",
            setup_sqls: &[TABLE],
            sql: QUERIES[0],
        },
        SqlTestCase {
            name: "duplicate_empty_grouping_sets",
            description: "Duplicate empty grouping sets expand above the aggregate; the 3-node plan must keep that ProjectSet and the constant exchange key.",
            setup_sqls: &[TABLE],
            sql: QUERIES[1],
        },
        SqlTestCase {
            name: "duplicate_reordered_keys",
            description: "Duplicate grouping sets spelled in a different key order still expand above the aggregate after the distributed merge.",
            setup_sqls: &[TABLE],
            sql: QUERIES[2],
        },
        SqlTestCase {
            name: "duplicate_sets_with_window",
            description: "A window over duplicate grouping sets runs after the ProjectSet that repeats each occurrence.",
            setup_sqls: &[TABLE],
            sql: QUERIES[3],
        },
    ];
    for union in ["0", "1"] {
        for case in &cases {
            write_optimized_case(&mut file, case, union).await?;
        }
    }
    Ok(())
}
