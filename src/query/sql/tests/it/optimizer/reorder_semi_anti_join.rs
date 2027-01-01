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
use std::sync::Arc;

use databend_common_catalog::BasicColumnStatistics;
use databend_common_exception::Result;
use databend_common_statistics::Datum;
use databend_common_statistics::NdvEstimate;

use super::table_statistics;
use crate::framework::LiteTableContext;
use crate::framework::golden::open_golden_file;
use crate::framework::golden::write_case_title;

struct ReorderCase {
    name: &'static str,
    description: &'static str,
    sql: &'static str,
}

fn int_col_stat(min: i64, max: i64, ndv: NdvEstimate, rows: u64) -> BasicColumnStatistics {
    BasicColumnStatistics::new(
        Some(Datum::Int(min)),
        Some(Datum::Int(max)),
        0,
        rows * 8,
        ndv,
        Some(rows),
    )
    .unwrap()
}

async fn setup_context() -> Result<Arc<LiteTableContext>> {
    let ctx = LiteTableContext::create().await?;

    // TPC-H Q21-like lineitem table (6M rows, 1.5M orderkeys, 10k suppkeys).
    ctx.register_table_sql_with_stats(
        "CREATE TABLE li (l_orderkey BIGINT NOT NULL, l_suppkey BIGINT NOT NULL, l_commitdate INT NOT NULL, l_receiptdate INT NOT NULL)",
        Some(table_statistics(6_000_000)),
        HashMap::from([
            (
                "l_orderkey".to_string(),
                int_col_stat(1, 6_000_000, NdvEstimate::new(1_500_000.0, 6_000_000.0), 6_000_000),
            ),
            (
                "l_suppkey".to_string(),
                int_col_stat(1, 10_000, NdvEstimate::new(10_000.0, 10_000.0), 6_000_000),
            ),
            (
                "l_commitdate".to_string(),
                int_col_stat(1, 2500, NdvEstimate::new(2500.0, 2500.0), 6_000_000),
            ),
            (
                "l_receiptdate".to_string(),
                int_col_stat(1, 2500, NdvEstimate::new(2500.0, 2500.0), 6_000_000),
            ),
        ]),
        HashMap::new(),
    )
    .await?;

    ctx.register_table_sql_with_stats(
        "CREATE TABLE ord (o_orderkey BIGINT NOT NULL, o_status INT NOT NULL)",
        Some(table_statistics(1_500_000)),
        HashMap::from([
            (
                "o_orderkey".to_string(),
                int_col_stat(
                    1,
                    6_000_000,
                    NdvEstimate::new(1_500_000.0, 1_500_000.0),
                    1_500_000,
                ),
            ),
            (
                "o_status".to_string(),
                int_col_stat(1, 3, NdvEstimate::new(3.0, 3.0), 1_500_000),
            ),
        ]),
        HashMap::new(),
    )
    .await?;

    ctx.register_table_sql_with_stats(
        "CREATE TABLE supp (s_suppkey BIGINT NOT NULL, s_nationkey INT NOT NULL)",
        Some(table_statistics(10_000)),
        HashMap::from([
            (
                "s_suppkey".to_string(),
                int_col_stat(1, 10_000, NdvEstimate::new(10_000.0, 10_000.0), 10_000),
            ),
            (
                "s_nationkey".to_string(),
                int_col_stat(1, 25, NdvEstimate::new(25.0, 25.0), 10_000),
            ),
        ]),
        HashMap::new(),
    )
    .await?;

    ctx.register_table_sql_with_stats(
        "CREATE TABLE big_probe (k BIGINT NOT NULL, v BIGINT NOT NULL)",
        Some(table_statistics(100_000)),
        HashMap::from([
            (
                "k".to_string(),
                int_col_stat(1, 100_000, NdvEstimate::exact(100_000.0), 100_000),
            ),
            (
                "v".to_string(),
                int_col_stat(0, 1000, NdvEstimate::exact(1001.0), 100_000),
            ),
        ]),
        HashMap::new(),
    )
    .await?;

    ctx.register_table_sql_with_stats(
        "CREATE TABLE wide_sub (k BIGINT NOT NULL, tag INT NOT NULL)",
        Some(table_statistics(100_000)),
        HashMap::from([
            (
                "k".to_string(),
                int_col_stat(1, 100_000, NdvEstimate::exact(100_000.0), 100_000),
            ),
            (
                "tag".to_string(),
                int_col_stat(1, 100, NdvEstimate::exact(100.0), 100_000),
            ),
        ]),
        HashMap::new(),
    )
    .await?;

    ctx.register_table_sql_with_stats(
        "CREATE TABLE narrow_sub (k BIGINT NOT NULL, tag INT NOT NULL)",
        Some(table_statistics(500)),
        HashMap::from([
            (
                "k".to_string(),
                int_col_stat(1, 500, NdvEstimate::exact(500.0), 500),
            ),
            (
                "tag".to_string(),
                int_col_stat(1, 100, NdvEstimate::exact(100.0), 500),
            ),
        ]),
        HashMap::new(),
    )
    .await?;

    ctx.register_table_sql_with_stats(
        "CREATE TABLE tie_sub_a (k BIGINT NOT NULL)",
        Some(table_statistics(50_000)),
        HashMap::from([(
            "k".to_string(),
            int_col_stat(1, 100_000, NdvEstimate::exact(50_000.0), 50_000),
        )]),
        HashMap::new(),
    )
    .await?;

    ctx.register_table_sql_with_stats(
        "CREATE TABLE tie_sub_b (k BIGINT NOT NULL)",
        Some(table_statistics(50_000)),
        HashMap::from([(
            "k".to_string(),
            int_col_stat(1, 100_000, NdvEstimate::exact(50_000.0), 50_000),
        )]),
        HashMap::new(),
    )
    .await?;

    Ok(ctx)
}

async fn write_case(file: &mut impl Write, case: &ReorderCase) -> Result<()> {
    let ctx = setup_context().await?;
    let raw_plan = ctx.bind_sql(case.sql).await?;
    let optimized_plan = ctx.optimize_plan(raw_plan).await?;

    write_case_title(file, case.name, case.description)?;
    writeln!(file, "sql: {}", case.sql)?;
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
async fn test_reorder_semi_anti_join() -> Result<()> {
    let mut file = open_golden_file("optimizer", "reorder_semi_anti_join.txt")?;

    let cases = [
        ReorderCase {
            name: "tpch_q21_not_exists_before_exists",
            description: "Filtered NOT EXISTS (l3 with l_receiptdate > l_commitdate) moves ahead of unfiltered EXISTS (l2) so ~90% of rows are dropped before building the l2 hash table and runtime filter.",
            sql: "SELECT s.s_suppkey, COUNT(*) FROM supp s JOIN li l1 ON s.s_suppkey = l1.l_suppkey JOIN ord o ON o.o_orderkey = l1.l_orderkey WHERE s.s_nationkey = 1 AND o.o_status = 1 AND l1.l_receiptdate > l1.l_commitdate AND EXISTS (SELECT 1 FROM li l2 WHERE l2.l_orderkey = l1.l_orderkey AND l2.l_suppkey <> l1.l_suppkey) AND NOT EXISTS (SELECT 1 FROM li l3 WHERE l3.l_orderkey = l1.l_orderkey AND l3.l_suppkey <> l1.l_suppkey AND l3.l_receiptdate > l3.l_commitdate) GROUP BY s.s_suppkey",
        },
        ReorderCase {
            name: "selective_exists_moves_ahead_of_wide_exists",
            description: "Between two EXISTS subqueries, the smaller and more selective subquery executes first.",
            sql: "SELECT p.k FROM big_probe p WHERE EXISTS (SELECT 1 FROM wide_sub w WHERE w.k = p.k) AND EXISTS (SELECT 1 FROM narrow_sub n WHERE n.k = p.k)",
        },
        ReorderCase {
            name: "tie_preserves_written_order",
            description: "Equal-gain adjacent EXISTS subqueries keep their original written order (tie_sub_a before tie_sub_b).",
            sql: "SELECT p.k FROM big_probe p WHERE EXISTS (SELECT 1 FROM tie_sub_a a WHERE a.k = p.k) AND EXISTS (SELECT 1 FROM tie_sub_b b WHERE b.k = p.k)",
        },
        ReorderCase {
            name: "fallible_predicate_not_reordered",
            description: "An EXISTS join with a cross-side fallible division predicate stays after an earlier EXISTS join.",
            sql: "SELECT p.k FROM big_probe p WHERE EXISTS (SELECT 1 FROM wide_sub w WHERE w.k = p.k) AND EXISTS (SELECT 1 FROM narrow_sub n WHERE n.k = p.k AND 100 / (p.v - n.tag) > 0)",
        },
        ReorderCase {
            name: "nondeterministic_predicate_not_reordered",
            description: "An EXISTS join with a cross-side volatile rand() predicate is not reordered.",
            sql: "SELECT p.k FROM big_probe p WHERE EXISTS (SELECT 1 FROM wide_sub w WHERE w.k = p.k) AND EXISTS (SELECT 1 FROM narrow_sub n WHERE n.k = p.k AND p.v + rand() > n.tag)",
        },
        ReorderCase {
            name: "exists_stays_above_filter_on_mark_join",
            description: "An OR-ed EXISTS becomes a filter over a mark join. The filter ends the chain, so the selective EXISTS above it is not moved below.",
            sql: "SELECT p.k FROM big_probe p WHERE (EXISTS (SELECT 1 FROM wide_sub w WHERE w.k = p.k) OR p.v = 1) AND EXISTS (SELECT 1 FROM narrow_sub n WHERE n.k = p.k)",
        },
    ];

    for case in &cases {
        write_case(&mut file, case).await?;
    }
    Ok(())
}
