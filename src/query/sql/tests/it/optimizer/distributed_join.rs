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

use super::column_stat;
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
    s.set_setting("enable_experimental_new_join".into(), "1".into())?;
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
async fn test_broadcast_budget_prunes_unused_build_columns() -> Result<()> {
    let ctx = LiteTableContext::create().await?;
    ctx.set_cluster_node_num(2);
    ctx.set_table_warehouse_distribution(true);
    let s = ctx.get_settings();
    s.set_setting("disable_join_reorder".into(), "1".into())?;
    s.set_setting("enable_cbo".into(), "1".into())?;
    s.set_setting("enable_experimental_new_join".into(), "1".into())?;
    // 25 GiB node memory limit (comparable to a 32 GiB warehouse node).
    s.set_setting("max_memory_usage".into(), (25_u64 << 30).to_string())?;

    for (ddl, r, w, col_stats) in [
        (
            "CREATE TABLE probe_big (k BIGINT, v VARCHAR)",
            6_000_000_000_u64,
            200_u64,
            vec![],
        ),
        (
            "CREATE TABLE build_wide (k BIGINT, tag VARCHAR, pad1 VARCHAR, pad2 VARCHAR, pad3 VARCHAR, payload VARIANT)",
            45_000_000_u64,
            16_384_u64,
            vec![],
        ),
        (
            "CREATE TABLE dim_wide (k BIGINT, nm VARCHAR, c1 VARCHAR, c2 VARCHAR, c3 VARCHAR, c4 VARCHAR, c5 VARCHAR, c6 VARCHAR)",
            150_000_000_u64,
            240_u64,
            vec![(
                "k",
                r#"{"min": 1, "max": 150000000, "ndv": 150000000, "null_count": 0}"#,
            )],
        ),
        (
            "CREATE TABLE fact_mid (ok BIGINT, ck BIGINT, s1 VARCHAR, s2 VARCHAR, s3 VARCHAR, s4 VARCHAR, s5 VARCHAR, s6 VARCHAR)",
            45_000_000_u64,
            170_u64,
            vec![(
                "ck",
                r#"{"min": 1, "max": 150000000, "ndv": 45000000, "null_count": 0}"#,
            )],
        ),
    ] {
        let mut ts = table_statistics(r);
        ts.data_size = Some(r.saturating_mul(w));
        let stats: HashMap<String, _> = col_stats
            .into_iter()
            .map(|(col, json)| Ok((col.to_string(), column_stat(json, r)?)))
            .collect::<Result<_>>()?;
        ctx.register_table_sql_with_stats(ddl, Some(ts), stats, HashMap::new())
            .await?;
    }

    let c = &ctx;
    let plan = |sql| async move {
        let p = c.optimize_plan(c.bind_sql(sql).await?).await?;
        p.format_indent(Default::default(), &c.stat_context()?)
    };

    // 1) Projected VARIANT column on 45M-row build (45M * 16 KiB ≈ 686 GiB) must still be rejected.
    let with_variant =
        plan("SELECT p.k, b.payload FROM probe_big p INNER JOIN build_wide b ON p.k = b.k").await?;
    assert!(
        !with_variant.contains("Exchange(Broadcast)") && with_variant.contains("Exchange(Hash)"),
        "expected Hash shuffle when VARIANT column is projected:\n{with_variant}"
    );

    // 2) Unused VARIANT column must NOT block broadcasting the narrow join key (45M * 24 B ≈ 1 GiB).
    let without_variant =
        plan("SELECT count(*) FROM probe_big p INNER JOIN build_wide b ON p.k = b.k").await?;
    assert!(
        without_variant.contains("Exchange(Broadcast)"),
        "expected Broadcast when wide VARIANT column is unreferenced:\n{without_variant}"
    );

    // 3) Multi-table join subtree with many unreferenced columns (TPC-H Q5 SF1000 shape):
    //    only 2-3 scalar columns survive into the broadcast builds, so both joins stay Broadcast.
    let multi_narrow = plan(
        "SELECT d.nm, p.v \
         FROM probe_big p \
         INNER JOIN ( \
             SELECT f.ok, d.nm \
             FROM fact_mid f \
             INNER JOIN dim_wide d ON f.ck = d.k \
         ) d ON p.k = d.ok",
    )
    .await?;
    assert!(
        multi_narrow.matches("Exchange(Broadcast)").count() >= 2,
        "expected Broadcast for narrow projected multi-table builds:\n{multi_narrow}"
    );
    Ok(())
}
