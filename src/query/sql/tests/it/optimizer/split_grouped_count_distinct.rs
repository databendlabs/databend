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

use databend_common_catalog::BasicColumnStatistics;
use databend_common_catalog::TableStatistics;
use databend_common_exception::Result;
use databend_common_statistics::Datum;
use databend_common_statistics::NdvEstimate;

use crate::framework::LiteTableContext;
use crate::framework::golden::open_golden_file;
use crate::framework::golden::write_case_title;

const NUM_ROWS: u64 = 1_000_000;

fn column(ndv: u64, null_count: u64) -> BasicColumnStatistics {
    BasicColumnStatistics::new(
        Some(Datum::Int(0)),
        Some(Datum::Int(ndv as i64 - 1)),
        null_count,
        8 * NUM_ROWS,
        NdvEstimate::exact(ndv as f64),
        Some(NUM_ROWS),
    )
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn test_split_grouped_count_distinct() -> Result<()> {
    let mut file = open_golden_file("optimizer", "split_grouped_count_distinct.txt")?;
    let ctx = LiteTableContext::create().await?;
    ctx.register_table_sql_with_stats(
        "CREATE TABLE t(g BIGINT NOT NULL, h BIGINT NOT NULL, x BIGINT NULL, y DECIMAL(38, 0) NULL, b BITMAP NULL)",
        Some(TableStatistics {
            num_rows: Some(NUM_ROWS),
            number_of_blocks: Some(1),
            number_of_segments: Some(1),
            ..Default::default()
        }),
        HashMap::from([
            ("g".to_string(), column(10, 0)),
            ("h".to_string(), column(100_000, 0)),
            ("x".to_string(), column(1000, 100)),
            ("y".to_string(), column(5000, 50)),
        ]),
        HashMap::new(),
    )
    .await?;
    // Below `MIN_ROWS_PER_GROUP` rows, an ungrouped aggregate keeps its small sets.
    ctx.register_table_sql_with_stats(
        "CREATE TABLE small(x BIGINT NULL)",
        Some(TableStatistics {
            num_rows: Some(50),
            number_of_blocks: Some(1),
            number_of_segments: Some(1),
            ..Default::default()
        }),
        HashMap::new(),
        HashMap::new(),
    )
    .await?;
    // One more distinct key than `MAX_GROUPING_KEYS`.
    let wide_columns: Vec<String> = (0..33).map(|i| format!("c{i}")).collect();
    ctx.register_table_sql_with_stats(
        &format!(
            "CREATE TABLE wide({})",
            wide_columns
                .iter()
                .map(|c| format!("{c} BIGINT NULL"))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Some(TableStatistics {
            num_rows: Some(NUM_ROWS),
            number_of_blocks: Some(1),
            number_of_segments: Some(1),
            ..Default::default()
        }),
        HashMap::new(),
        HashMap::new(),
    )
    .await?;
    let too_many_keys_sql = format!(
        "SELECT {} FROM wide",
        wide_columns
            .iter()
            .map(|c| format!("count(DISTINCT {c})"))
            .collect::<Vec<_>>()
            .join(", ")
    );

    for (name, description, sql) in [
        (
            "few_groups",
            "10 groups over 1M rows: deduplicate (g, x) first, then count x, which skips NULL.",
            "SELECT g, count(DISTINCT x) FROM t GROUP BY g",
        ),
        (
            "many_groups",
            "100K groups over 1M rows keep small sets: unchanged.",
            "SELECT h, count(DISTINCT x) FROM t GROUP BY h",
        ),
        (
            "other_aggregate",
            "Decomposable companion count(*) is pre-aggregated per (g, x) and rolled up via sum0.",
            "SELECT g, count(DISTINCT x), count(*) FROM t GROUP BY g",
        ),
        (
            "bitmap_argument",
            "Group keys compare legacy bitmaps by their raw bytes, unlike the distinct set: unchanged.",
            "SELECT g, count(DISTINCT b) FROM t GROUP BY g",
        ),
        (
            "companion_sum_and_avg",
            "Companion SUM and binder-lowered AVG split alongside COUNT(DISTINCT).",
            "SELECT g, count(DISTINCT x), sum(x), avg(x) FROM t GROUP BY g",
        ),
        (
            "composite_nullable_distinct",
            "Composite COUNT(DISTINCT x, y) with nullable columns deduplicates (x, y) and counts non-null pairs.",
            "SELECT count(DISTINCT x, y), sum(g) FROM t",
        ),
        (
            "multi_distinct_global",
            "Ungrouped multi-column COUNT(DISTINCT x), COUNT(DISTINCT y) + SUM splits via GroupingSets.",
            "SELECT count(DISTINCT x), count(DISTINCT y), sum(g) FROM t",
        ),
        (
            "multi_distinct_few_groups",
            "Few groups with multiple COUNT(DISTINCT) calls split via GroupingSets and roll up companions.",
            "SELECT g, count(DISTINCT x), count(DISTINCT y), min(h), count(*) FROM t GROUP BY g",
        ),
        (
            "multi_distinct_many_groups",
            "High-cardinality GROUP BY skips multi-distinct expansion to avoid row amplification.",
            "SELECT h, count(DISTINCT x), count(DISTINCT y) FROM t GROUP BY h",
        ),
        (
            "decimal128_single_distinct",
            "Decimal128 single COUNT(DISTINCT y) splits into two-stage GROUP BY (g, y) -> count(y).",
            "SELECT g, count(DISTINCT y) FROM t GROUP BY g",
        ),
        (
            "canonical_set_and_group_overlap",
            "Permuted composite keys share one inner GROUP BY, and group-key prefixes reduce to extra keys.",
            "SELECT g, count(DISTINCT x, y), count(DISTINCT y, x), count(DISTINCT g, x, y) FROM t GROUP BY g",
        ),
        (
            "global_companions",
            "Ungrouped count(*), sum0-backed count, sum, min and max all roll up over the deduplicated x.",
            "SELECT count(*), count(DISTINCT x), count(x), sum(x), min(x), max(x) FROM t",
        ),
        (
            "composite_non_nullable_distinct",
            "Composite COUNT(DISTINCT g, h) without nullable keys counts the deduplicated rows: count().",
            "SELECT count(DISTINCT g, h) FROM t",
        ),
        (
            "composite_one_nullable_distinct",
            "Composite COUNT(DISTINCT x, h) with one nullable key counts that key, which skips NULL.",
            "SELECT count(DISTINCT x, h) FROM t",
        ),
        (
            "group_key_only_distinct",
            "COUNT(DISTINCT g) over GROUP BY g has no extra key to split; normalization folds it to 1.",
            "SELECT g, count(DISTINCT g) FROM t GROUP BY g",
        ),
        (
            "unsupported_companion",
            "A companion that does not decompose (stddev_pop) keeps the aggregate unchanged.",
            "SELECT g, count(DISTINCT x), stddev_pop(x) FROM t GROUP BY g",
        ),
        (
            "small_table",
            "An ungrouped aggregate over fewer than 100 rows: unchanged.",
            "SELECT count(DISTINCT x) FROM small",
        ),
        (
            "too_many_grouping_keys",
            "33 distinct key sets exceed MAX_GROUPING_KEYS (32): unchanged.",
            too_many_keys_sql.as_str(),
        ),
    ] {
        let raw_plan = ctx.bind_sql(sql).await?;
        let optimized_plan = ctx.optimize_plan(raw_plan.clone()).await?;
        write_case_title(&mut file, name, description)?;
        writeln!(file, "sql: {sql}")?;
        writeln!(
            file,
            "raw_plan:\n{}",
            raw_plan.format_indent(Default::default(), &ctx.stat_context()?)?
        )?;
        writeln!(
            file,
            "optimized_plan:\n{}",
            optimized_plan.format_indent(Default::default(), &ctx.stat_context()?)?
        )?;
    }
    Ok(())
}
