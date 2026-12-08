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
async fn test_non_equi_serial_scalar_subquery_broadcasts_without_merge() -> Result<()> {
    let ctx = LiteTableContext::create().await?;
    ctx.set_cluster_node_num(4);
    ctx.set_table_warehouse_distribution(true);
    let settings = ctx.get_settings();
    settings.set_setting("enable_cbo".to_string(), "0".to_string())?;
    settings.set_setting("disable_join_reorder".to_string(), "1".to_string())?;
    ctx.register_table_sql_with_stats(
        BIG_TABLE,
        Some(table_statistics(500_000_000)),
        HashMap::new(),
        HashMap::new(),
    )
    .await?;
    ctx.register_table_sql_with_stats(
        SMALL_TABLE,
        Some(table_statistics(100)),
        HashMap::new(),
        HashMap::new(),
    )
    .await?;

    let sql = "SELECT b.k FROM big_table AS b WHERE b.k >= (SELECT min(k) FROM small_table)";
    let raw_plan = ctx.bind_sql(sql).await?;
    let optimized_plan = ctx.optimize_plan(raw_plan).await?;
    let formatted = optimized_plan.format_indent(Default::default(), &ctx.stat_context()?)?;
    // The 1-row Serial scalar aggregate build side must be broadcast rather than merging
    // the distributed 500M-row probe table.
    assert!(
        formatted.contains("Exchange(Broadcast)"),
        "expected Broadcast exchange for small Serial non-equi scalar subquery, got:\n{formatted}"
    );
    let merge_count = formatted.matches("Exchange(Merge)").count();
    assert!(
        merge_count <= 2,
        "expected no Merge exchange inserted on the big probe table, got {merge_count} merges:\n{formatted}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_right_outer_broadcast_byte_budget_guard() -> Result<()> {
    use databend_common_catalog::table::TableStatistics;

    let ctx = LiteTableContext::create().await?;
    ctx.set_cluster_node_num(4);
    ctx.set_table_warehouse_distribution(true);
    let settings = ctx.get_settings();
    settings.set_setting("disable_join_reorder".to_string(), "1".to_string())?;
    settings.set_setting("enable_experimental_new_join".to_string(), "1".to_string())?;

    ctx.register_table_sql_with_stats(
        "CREATE TABLE probe_big (k BIGINT, v VARCHAR)",
        Some(TableStatistics {
            num_rows: Some(2_000_000_000),
            data_size: Some(2_000_000_000_u64 * 64),
            ..Default::default()
        }),
        HashMap::new(),
        HashMap::new(),
    )
    .await?;
    ctx.register_table_sql_with_stats(
        "CREATE TABLE build_huge_wide (k BIGINT, payload VARIANT)",
        Some(TableStatistics {
            num_rows: Some(17_000_000),
            data_size: Some(17_000_000_u64 * 16_384),
            ..Default::default()
        }),
        HashMap::new(),
        HashMap::new(),
    )
    .await?;
    ctx.register_table_sql_with_stats(
        "CREATE TABLE build_medium (k BIGINT, v VARCHAR)",
        Some(TableStatistics {
            num_rows: Some(164_000),
            data_size: Some(164_000_u64 * 256),
            ..Default::default()
        }),
        HashMap::new(),
        HashMap::new(),
    )
    .await?;

    // Huge wide build (17M x 16 KiB = ~278 GiB) in non-spillable RIGHT OUTER must use Hash shuffle.
    let huge_sql = "SELECT p.k, b.payload FROM probe_big AS p RIGHT OUTER JOIN build_huge_wide AS b ON p.k = b.k";
    let huge_plan = ctx.optimize_plan(ctx.bind_sql(huge_sql).await?).await?;
    let huge_fmt = huge_plan.format_indent(Default::default(), &ctx.stat_context()?)?;
    assert!(
        !huge_fmt.contains("Exchange(Broadcast)"),
        "17M x 16 KiB VARIANT RIGHT OUTER build must NOT use non-spillable Broadcast:\n{huge_fmt}"
    );
    assert!(
        huge_fmt.contains("Exchange(Hash)"),
        "17M x 16 KiB VARIANT RIGHT OUTER build must fall back to Hash shuffle:\n{huge_fmt}"
    );

    // Medium build (164K x 256 B = ~42 MiB) in RIGHT OUTER must still choose Broadcast.
    let med_sql =
        "SELECT p.k, b.v FROM probe_big AS p RIGHT OUTER JOIN build_medium AS b ON p.k = b.k";
    let med_plan = ctx.optimize_plan(ctx.bind_sql(med_sql).await?).await?;
    let med_fmt = med_plan.format_indent(Default::default(), &ctx.stat_context()?)?;
    assert!(
        med_fmt.contains("Exchange(Broadcast)"),
        "164K medium RIGHT OUTER build must still choose Broadcast:\n{med_fmt}"
    );
    Ok(())
}
