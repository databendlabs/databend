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

use databend_common_catalog::table_context::TableContextSettings;
use databend_common_exception::Result;

use super::table_statistics;
use crate::framework::LiteTableContext;
use crate::framework::golden::SqlTestCase;
use crate::framework::golden::open_golden_file;
use crate::framework::golden::write_case_header;

async fn write_distributed_case(
    file: &mut impl std::io::Write,
    case: &SqlTestCase,
    probe_rows: u64,
    build_rows: u64,
) -> Result<()> {
    let ctx = LiteTableContext::create().await?;
    ctx.set_cluster_node_num(2);
    ctx.set_table_warehouse_distribution(true);
    let settings = ctx.get_settings();
    settings.set_setting("disable_join_reorder".to_string(), "1".to_string())?;
    ctx.register_table_sql_with_stats(
        BIG_TABLE,
        Some(table_statistics(probe_rows)),
        HashMap::new(),
        HashMap::new(),
    )
    .await?;
    ctx.register_table_sql_with_stats(
        SMALL_TABLE,
        Some(table_statistics(build_rows)),
        HashMap::new(),
        HashMap::new(),
    )
    .await?;

    let raw_plan = ctx.bind_sql(case.sql).await?;
    let optimized_plan = ctx.optimize_plan(raw_plan.clone()).await?;

    write_case_header(file, case)?;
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

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_serial_build_distribution() -> Result<()> {
    let mut file = open_golden_file("optimizer", "distributed_join.txt")?;
    let cases = [
        (
            SqlTestCase {
                name: "small_serial_build_is_broadcast",
                description: "A small scalar aggregate on the build side should be broadcast without merging the distributed probe.",
                setup_sqls: &[],
                sql: "SELECT b.k, s.max_k
FROM big_table AS b
LEFT JOIN (SELECT max(k) AS max_k FROM small_table) AS s
ON b.k = s.max_k",
            },
            227_000_000,
            24,
        ),
        (
            SqlTestCase {
                name: "cross_join_small_serial_build_is_broadcast",
                description: "A small scalar aggregate should also be broadcast for a cross join without merging the distributed probe.",
                setup_sqls: &[],
                sql: "SELECT b.k, s.max_k
FROM big_table AS b
CROSS JOIN (SELECT max(k) AS max_k FROM small_table) AS s",
            },
            227_000_000,
            24,
        ),
        (
            SqlTestCase {
                name: "constant_serial_build_is_broadcast",
                description: "A constant Serial source should be broadcast while source partitioning keeps it single-produced.",
                setup_sqls: &[],
                sql: "SELECT b.k, c.x
FROM big_table AS b
CROSS JOIN (SELECT 1 AS x) AS c",
            },
            227_000_000,
            24,
        ),
        (
            SqlTestCase {
                name: "small_sorted_serial_build_is_broadcast",
                description: "A small build made Serial by a global window sort should be broadcast without merging the distributed probe.",
                setup_sqls: &[],
                sql: "SELECT b.k, s.k
FROM big_table AS b
LEFT JOIN (
    SELECT k, row_number() OVER (ORDER BY k) AS row_num
    FROM small_table
) AS s
ON b.k = s.k AND s.row_num <= 10",
            },
            227_000_000,
            24,
        ),
        (
            SqlTestCase {
                name: "large_serial_build_remains_serial",
                description: "A Serial build that is not smaller than the probe should not be broadcast unconditionally.",
                setup_sqls: &[],
                sql: "SELECT b.k, s.k
FROM big_table AS b
LEFT JOIN (
    SELECT k, row_number() OVER () AS row_num
    FROM small_table
) AS s
ON b.k = s.k",
            },
            1_000,
            1_000,
        ),
    ];

    for (case, probe_rows, build_rows) in &cases {
        write_distributed_case(&mut file, case, *probe_rows, *build_rows).await?;
    }

    Ok(())
}

const BIG_TABLE: &str = "CREATE TABLE big_table (k BIGINT)";
const SMALL_TABLE: &str = "CREATE TABLE small_table (k BIGINT)";

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_non_equi_serial_subquery_and_right_outer_byte_budget() -> Result<()> {
    let ctx = LiteTableContext::create().await?;
    ctx.set_cluster_node_num(4);
    ctx.set_table_warehouse_distribution(true);
    let s = ctx.get_settings();
    s.set_setting("disable_join_reorder".into(), "1".into())?;
    s.set_setting("enable_cbo".into(), "0".into())?;
    for (ddl, r, w) in [
        (BIG_TABLE, 500_000_000, 0),
        (SMALL_TABLE, 100, 0),
        ("CREATE TABLE pb (k BIGINT, v VARCHAR)", 2_000_000_000, 64),
        ("CREATE TABLE bw (k BIGINT, p VARIANT)", 17_000_000, 16_384),
        ("CREATE TABLE bm (k BIGINT, v VARCHAR)", 164_000, 256),
    ] {
        let mut ts = table_statistics(r);
        ts.data_size = (w > 0).then_some(r * w);
        ctx.register_table_sql_with_stats(ddl, Some(ts), HashMap::new(), HashMap::new())
            .await?;
    }
    let c = &ctx;
    let plan = |sql| async move {
        let p = c.optimize_plan(c.bind_sql(sql).await?).await?;
        p.format_indent(Default::default(), &c.stat_context()?)
    };
    let f =
        plan("SELECT b.k FROM big_table b WHERE b.k >= (SELECT min(k) FROM small_table)").await?;
    assert!(f.contains("Exchange(Broadcast)") && f.matches("Exchange(Merge)").count() <= 2);
    s.set_setting("enable_cbo".into(), "1".into())?;
    let h = plan("SELECT p.k, b.p FROM pb p RIGHT OUTER JOIN bw b ON p.k = b.k").await?;
    assert!(!h.contains("Exchange(Broadcast)") && h.contains("Exchange(Hash)"));
    let m = plan("SELECT p.k, b.v FROM pb p RIGHT OUTER JOIN bm b ON p.k = b.k").await?;
    assert!(m.contains("Exchange(Broadcast)"));

    // Broadcast RIGHT OUTER / RIGHT ANTI with LIMIT must not push a local `Limit` below `Exchange(Merge)`.
    let lim_right =
        plan("SELECT p.k, b.v FROM pb p RIGHT OUTER JOIN bm b ON p.k = b.k LIMIT 2 OFFSET 1")
            .await?;
    assert!(lim_right.contains("Exchange(Broadcast)"));
    assert!(
        lim_right.contains("└── Exchange(Merge)\n    └── Join(Right)"),
        "unexpected local Limit between Exchange(Merge) and Join(Right):\n{lim_right}"
    );
    let lim_anti = plan("SELECT b.k FROM pb p RIGHT ANTI JOIN bm b ON p.k = b.k LIMIT 2").await?;
    assert!(lim_anti.contains("Exchange(Broadcast)"));
    assert_eq!(lim_anti.matches("Limit").count(), 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_large_equi_build_prefers_hash_shuffle_and_nullable_grouped_semi_reorders()
-> Result<()> {
    let ctx = LiteTableContext::create().await?;
    ctx.set_cluster_node_num(2);
    ctx.set_table_warehouse_distribution(true);
    for (ddl, rows, row_bytes) in [
        (
            "CREATE TABLE lineitem_fact (l_orderkey BIGINT NULL, l_suppkey BIGINT NULL, l_qty BIGINT NULL)",
            180_000_000_u64,
            48_u64,
        ),
        (
            "CREATE TABLE orders_fact (o_orderkey BIGINT NULL, o_custkey BIGINT NULL)",
            45_000_000_u64,
            32_u64,
        ),
        (
            "CREATE TABLE supplier_dim (s_suppkey BIGINT NULL, s_region BIGINT NULL)",
            300_000_u64,
            24_u64,
        ),
    ] {
        let mut ts = table_statistics(rows);
        ts.data_size = Some(rows * row_bytes);
        ctx.register_table_sql_with_stats(ddl, Some(ts), HashMap::new(), HashMap::new())
            .await?;
    }

    let c = &ctx;
    let plan = |sql| async move {
        let p = c.optimize_plan(c.bind_sql(sql).await?).await?;
        p.format_indent(Default::default(), &c.stat_context()?)
    };

    // 180M probe vs 45M build (4:1) on a 2-node cluster must shard via GlobalHash rather than
    // broadcasting all 45M build rows onto every node.
    let large_join = plan(
        "SELECT l.l_qty, o.o_custkey FROM lineitem_fact l JOIN orders_fact o ON l.l_orderkey = o.o_orderkey",
    )
    .await?;
    assert!(
        !large_join.contains("Exchange(Broadcast)") && large_join.contains("Exchange(Hash)"),
        "expected GlobalHash shuffle for 180M x 45M equi-join, got:\n{large_join}"
    );

    // 180M probe vs 300K dimension build still broadcasts the small dimension table.
    let dim_join = plan(
        "SELECT l.l_qty, s.s_region FROM lineitem_fact l JOIN supplier_dim s ON l.l_suppkey = s.s_suppkey",
    )
    .await?;
    assert!(
        dim_join.contains("Exchange(Broadcast)"),
        "expected Broadcast for 300K dimension build, got:\n{dim_join}"
    );

    // Nullable `IN (SELECT k FROM ... GROUP BY k HAVING ...)` rewrites `LeftSemi -> Inner`.
    let semi_q18 = plan(
        "SELECT o.o_orderkey, sum(l.l_qty)
         FROM orders_fact o, lineitem_fact l
         WHERE o.o_orderkey IN (
             SELECT l2.l_orderkey FROM lineitem_fact l2 GROUP BY l2.l_orderkey HAVING sum(l2.l_qty) > 300
         )
         AND o.o_orderkey = l.l_orderkey
         GROUP BY o.o_orderkey",
    )
    .await?;
    assert!(
        !semi_q18.contains("Join(LeftSemi)")
            && !semi_q18.contains("Join(RightSemi)")
            && semi_q18.contains("Join(Inner)"),
        "expected nullable grouped semi-join to rewrite to Inner, got:\n{semi_q18}"
    );

    Ok(())
}
