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

//! Window queries with PARTITION BY give the same rows however their input is grouped,
//! sorted and spilled.

use std::sync::Arc;

use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_query::sessions::QueryContext;
use databend_query::sessions::TableContextSettings;
use databend_query::test_kits::TestFixture;
use databend_query::test_kits::config_with_spill;
use databend_query::test_kits::execute_query;
use futures_util::TryStreamExt;

async fn query_rows(ctx: Arc<QueryContext>, sql: &str) -> Result<Vec<Column>> {
    let blocks = execute_query(ctx, sql)
        .await?
        .try_collect::<Vec<DataBlock>>()
        .await?;
    if blocks.is_empty() {
        return Ok(vec![]);
    }
    let block = DataBlock::concat(&blocks)?;
    Ok((0..block.num_columns())
        .map(|i| block.get_by_offset(i).to_column())
        .collect())
}

async fn explain_pipeline(ctx: Arc<QueryContext>, sql: &str) -> Result<String> {
    let rows = query_rows(ctx, &format!("EXPLAIN PIPELINE {sql}")).await?;
    Ok((0..rows[0].len())
        .map(|i| rows[0].index(i).unwrap().to_string())
        .collect::<Vec<_>>()
        .join("\n"))
}

/// Window queries give the same rows grouped on one thread, on several with small
/// blocks, and spilled.
#[tokio::test(flavor = "multi_thread")]
async fn test_window_partition_results() -> anyhow::Result<()> {
    let fixture = TestFixture::setup_with_config(&config_with_spill()).await?;
    let select = "SELECT number, \
            if(number % 11 = 0, NULL, number % 37)::INT AS k, \
            (number % 5)::STRING AS s, \
            if(number % 3 = 0, -(number % 4)::DOUBLE, (number % 4)::DOUBLE) AS f, \
            (number % 13)::DECIMAL(15, 2) AS d, \
            parse_json(if(number % 2 = 0, '1', '1.0')) AS v, \
            (number * 7919 % 1000)::INT AS o, \
            repeat('x', 40 + number % 3) AS pad \
        FROM numbers(400000)";
    // A view, as the debug parser runs out of stack on deeply nested queries.
    let ctx = fixture.new_query_ctx().await?;
    query_rows(ctx, &format!("CREATE VIEW window_src AS {select}")).await?;
    let source = "SELECT * FROM window_src";
    let queries = [
        "row_number() OVER (PARTITION BY k ORDER BY o DESC, number)",
        "rank() OVER (PARTITION BY k, s ORDER BY o)",
        "dense_rank() OVER (PARTITION BY f ORDER BY o)",
        "sum(number) OVER (PARTITION BY k)",
        "sum(number) OVER (PARTITION BY d ORDER BY number ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)",
        "count(*) OVER (PARTITION BY v)",
        "lag(number, 3) OVER (PARTITION BY s, k ORDER BY number)",
        "ntile(4) OVER (PARTITION BY k ORDER BY number)",
        // Aggregates over whole partitions, computed without sorting.
        "avg(o) OVER (PARTITION BY s, k)",
        "max(pad) OVER (PARTITION BY f)",
        "count(DISTINCT o) OVER (PARTITION BY k)",
        // Streams that aggregate and streams that gather by shard, with the same values
        // in the same partitions.
        "count(DISTINCT o) OVER (PARTITION BY if(number < 200000, number % 1000, number % 100003))",
        "sum(o) OVER (PARTITION BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)",
        "min(pad) OVER (PARTITION BY d)",
        // More partitions than a stream aggregates: its rows are aggregated by shard.
        "sum(o) OVER (PARTITION BY number % 100003)",
        // Streams of few partitions and of many, as the input ranges split by stream.
        "sum(o) OVER (PARTITION BY if(number < 200000, number % 1000, number)) AS a, \
         count(*) OVER (PARTITION BY if(number < 200000, number % 1000, number))",
        // Several aggregates over the same partitions, in one pass.
        "sum(o) OVER (PARTITION BY k) AS a, count(*) OVER (PARTITION BY k) AS b, max(pad) OVER (PARTITION BY k)",
        // An aggregate and a ranking over the same partitions.
        "sum(o) OVER (PARTITION BY k) AS a, row_number() OVER (PARTITION BY k ORDER BY number)",
        "sum(o) OVER (PARTITION BY k ORDER BY number ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)",
    ];
    for window in queries {
        // `pad` widens the rows the window groups, so they spill.
        let sql = format!("SELECT number, pad, {window} AS w FROM ({source}) ORDER BY number");
        let mut queries = vec![(sql, true)];
        if window.contains("rank()") || window.contains("row_number()") {
            // A ranking window filtered by its rank keeps a few rows of each partition.
            let top_n = format!(
                "SELECT number, w FROM (SELECT number, {window} AS w FROM ({source})) \
                 WHERE w <= 3 ORDER BY number"
            );
            queries.push((top_n, false));
        }
        for (sql, spills) in queries {
            let ctx = fixture.new_query_ctx().await?;
            ctx.get_settings().set_max_threads(1)?;
            let expected = query_rows(ctx, &sql).await?;
            assert!(expected.first().is_some_and(|c| c.len() > 0), "{sql}");

            let ctx = fixture.new_query_ctx().await?;
            ctx.get_settings().set_max_threads(8)?;
            ctx.get_settings()
                .set_setting("max_block_size".into(), "1000".into())?;
            assert_eq!(query_rows(ctx, &sql).await?, expected, "{sql}");

            let ctx = fixture.new_query_ctx().await?;
            let settings = ctx.get_settings();
            settings.set_max_threads(2)?;
            settings.set_setting("force_window_data_spill".into(), "1".into())?;
            settings.set_setting("sort_spilling_batch_bytes".into(), "1048576".into())?;
            // A sort checks whether to spill as a block comes in, so it needs a few.
            settings.set_setting("max_block_size".into(), "4096".into())?;
            assert_eq!(query_rows(ctx.clone(), &sql).await?, expected, "{sql}");
            assert!(
                !spills || ctx.get_total_spill_progress().bytes > 0,
                "window sort did not spill: {sql}"
            );
        }
    }

    // Keys that compare equal are one partition, also inside nested keys: the variants
    // `1` and `1.0` are equal, so `v` adds no partitions to `k`. A nested key is not
    // aggregated without sorting.
    for (window, reference) in [
        (
            "count(*) OVER (PARTITION BY [v], k)",
            "count(*) OVER (PARTITION BY k)",
        ),
        (
            "row_number() OVER (PARTITION BY (v, k) ORDER BY number)",
            "row_number() OVER (PARTITION BY k ORDER BY number)",
        ),
    ] {
        let sql = |window| format!("SELECT number, {window} AS w FROM ({source}) ORDER BY number");
        let ctx = fixture.new_query_ctx().await?;
        let expected = query_rows(ctx, &sql(reference)).await?;
        for (threads, spill) in [(1, false), (8, false), (2, true)] {
            let ctx = fixture.new_query_ctx().await?;
            let settings = ctx.get_settings();
            settings.set_max_threads(threads)?;
            if spill {
                settings.set_setting("force_window_data_spill".into(), "1".into())?;
                settings.set_setting("sort_spilling_batch_bytes".into(), "1048576".into())?;
                settings.set_setting("max_block_size".into(), "4096".into())?;
            }
            assert_eq!(query_rows(ctx, &sql(window)).await?, expected, "{window}");
        }
    }

    // No rows, and an output that stops early, on one thread and on several.
    for (sql, rows) in [
        (
            "SELECT sum(o) OVER (PARTITION BY k) FROM window_src WHERE number > 1000000",
            0,
        ),
        (
            "SELECT sum(o) OVER (PARTITION BY number % 100003) FROM window_src LIMIT 10",
            10,
        ),
        (
            "SELECT sum(o) OVER (PARTITION BY k) FROM window_src LIMIT 10",
            10,
        ),
    ] {
        for threads in [1, 8] {
            let ctx = fixture.new_query_ctx().await?;
            ctx.get_settings().set_max_threads(threads)?;
            let columns = query_rows(ctx, sql).await?;
            assert_eq!(columns.first().map_or(0, |c| c.len()), rows, "{sql}");
        }
    }

    // Keys read as encoded columns.
    let ctx = fixture.new_query_ctx().await?;
    query_rows(
        ctx,
        "CREATE TABLE encoded_keys AS SELECT (number % 10)::INT AS k, number AS o \
         FROM numbers(100000)",
    )
    .await?;
    let sql = "SELECT o, sum(o) OVER (PARTITION BY k) AS w FROM encoded_keys ORDER BY o";
    let ctx = fixture.new_query_ctx().await?;
    let expected = query_rows(ctx, sql).await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings()
        .set_setting("enable_encoded_columns".into(), "1".into())?;
    assert_eq!(query_rows(ctx, sql).await?, expected);
    Ok(())
}

/// Windows computed in the sort of their partitions give what the window transform
/// gives, and a ranking window filtered by its rank keeps the same rows as when its
/// rows are not dropped early.
#[tokio::test(flavor = "multi_thread")]
async fn test_fused_windows_match_window_transform() -> anyhow::Result<()> {
    let fixture = TestFixture::setup_with_config(&config_with_spill()).await?;
    let select = "SELECT number, \
            if(number % 11 = 0, NULL, number % 37)::INT AS k, \
            (number % 5)::STRING AS s, \
            if(number % 3 = 0, -(number % 4)::DOUBLE, (number % 4)::DOUBLE) AS f, \
            (number % 13)::DECIMAL(15, 2) AS d, \
            parse_json(if(number % 2 = 0, '1', '1.0')) AS v, \
            (number * 7919 % 1000)::INT AS o, \
            repeat('x', 40 + number % 3) AS pad \
        FROM numbers(200000)";
    // A table, as the debug parser runs out of stack on deeply nested queries.
    let ctx = fixture.new_query_ctx().await?;
    query_rows(ctx, &format!("CREATE TABLE fused_src AS {select}")).await?;
    let source = "SELECT * FROM fused_src";

    // Each fused query, the processor that shows it is computed as planned, and the
    // query it must agree with.
    let mut pairs = Vec::new();
    // Aggregates over whole partitions are computed without sorting; with an ORDER BY
    // and a frame over the whole partition they are not.
    let whole = [
        ("sum(o)", "number % 100003"),
        ("max(pad)", "if(number < 100000, number % 1000, number)"),
        ("avg(d)", "k, s"),
        (
            "count(DISTINCT o)",
            "if(number < 100000, number % 1000, number % 100003)",
        ),
    ];
    for (agg, partition) in whole {
        pairs.push((
            format!(
                "SELECT number, {agg} OVER (PARTITION BY {partition}) AS w FROM ({source}) \
                 ORDER BY number"
            ),
            None,
            format!(
                "SELECT number, {agg} OVER (PARTITION BY {partition} ORDER BY number \
                 ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS w \
                 FROM ({source}) ORDER BY number"
            ),
        ));
    }
    let ranked = [
        "row_number() OVER (PARTITION BY k ORDER BY o DESC, number)",
        "row_number() OVER (PARTITION BY number % 1009 ORDER BY f, number)",
        "rank() OVER (PARTITION BY s, k ORDER BY o)",
        "dense_rank() OVER (PARTITION BY d ORDER BY f DESC)",
    ];
    for window in ranked {
        for top in [1, 3] {
            // A filter of more than the rank does not drop rows early.
            let filtered = |filter: &str| {
                format!(
                    "SELECT number, w FROM (SELECT number, pad, {window} AS w FROM ({source})) \
                     WHERE {filter} ORDER BY number"
                )
            };
            pairs.push((
                filtered(&format!("w <= {top}")),
                Some("TransformWindowTopNCompact"),
                filtered(&format!("w <= {top} OR pad = 'none'")),
            ));
        }
    }

    for (fused, processor, reference) in pairs {
        let ctx = fixture.new_query_ctx().await?;
        let plan = explain_pipeline(ctx, &fused).await?;
        assert!(!plan.contains("Transform Window\""), "{plan}");
        assert!(processor.is_none_or(|p| plan.contains(p)), "{plan}");
        let ctx = fixture.new_query_ctx().await?;
        let expected = query_rows(ctx, &reference).await?;
        assert!(expected.first().is_some_and(|c| c.len() > 0), "{reference}");
        for (threads, block_size) in [(1, 65536), (8, 1000), (3, 777)] {
            let ctx = fixture.new_query_ctx().await?;
            ctx.get_settings().set_max_threads(threads)?;
            ctx.get_settings()
                .set_setting("max_block_size".into(), block_size.to_string())?;
            assert_eq!(
                query_rows(ctx, &fused).await?,
                expected,
                "threads {threads} block {block_size}: {fused}"
            );
        }
    }
    Ok(())
}

/// A window above another window over the same partition reads the lower window's
/// output in the order of their shared input, as after decorrelating a correlated
/// `LIMIT`: the lower aggregate must then keep that order.
#[tokio::test(flavor = "multi_thread")]
async fn test_stacked_windows_keep_order() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let sql = "SELECT (SELECT sum(t1.a + t2.b) OVER () FROM (VALUES (10), (20)) t2(b) LIMIT 1) AS v \
               FROM (VALUES (1), (2)) t1(a) ORDER BY v";
    for (threads, block_size) in [(1, 65536), (2, 2), (8, 1)] {
        let ctx = fixture.new_query_ctx().await?;
        ctx.get_settings().set_max_threads(threads)?;
        ctx.get_settings()
            .set_setting("max_block_size".into(), block_size.to_string())?;
        let rows = query_rows(ctx, sql).await?;
        let values = (0..rows[0].len())
            .map(|i| rows[0].index(i).unwrap().to_string())
            .collect::<Vec<_>>();
        assert_eq!(
            values,
            vec!["32", "34"],
            "threads {threads} block {block_size}"
        );
    }
    Ok(())
}

/// Aggregates over whole partitions are not computed without sorting where that gives
/// other values: an aggregate that adds rows otherwise than it merges states, and a
/// window whose output a window above reads in order, also through other operators.
#[tokio::test(flavor = "multi_thread")]
async fn test_whole_partition_aggregates_fall_back() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;

    // `sum` keeps the months of intervals as it adds them, but not as it merges them.
    let interval = |over: &str| {
        format!(
            "SELECT k, ('2024-01-31'::DATE + sum(i) OVER ({over}))::DATE::STRING AS w \
             FROM (SELECT number AS k, to_months(1) AS i FROM numbers(3)) ORDER BY k"
        )
    };
    let ctx = fixture.new_query_ctx().await?;
    let sql = interval("PARTITION BY k");
    let plan = explain_pipeline(ctx, &sql).await?;
    assert!(!plan.contains("TransformWindowAggregate"), "{plan}");
    let ctx = fixture.new_query_ctx().await?;
    let rows = query_rows(ctx, &sql).await?;
    assert_eq!(rows[1].index(0).unwrap().to_string(), "'2024-02-29'");
    let ctx = fixture.new_query_ctx().await?;
    let reference = interval(
        "PARTITION BY k ORDER BY k ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING",
    );
    assert_eq!(rows, query_rows(ctx, &reference).await?);

    // The upper window reads the lower one's output in order through a filter or a
    // projection, so the partitions `0, 1, 0, 1` must come out of it grouped. A view,
    // as the debug parser runs out of stack on deeply nested queries.
    let ctx = fixture.new_query_ctx().await?;
    query_rows(
        ctx,
        "CREATE VIEW stacked_lower AS SELECT k, x, sum(x) OVER (PARTITION BY k) AS s \
         FROM (VALUES (0, 1), (1, 2), (0, 3), (1, 4)) t(k, x)",
    )
    .await?;
    let stacked = |inner: &str, upper: &str| {
        format!(
            "SELECT x, s, count(*) OVER (PARTITION BY {upper}) AS c \
             FROM (SELECT k, x, {inner} FROM stacked_lower) WHERE x > 1 ORDER BY x"
        )
    };
    // Through a projection, and through a window over all rows, which keeps their order.
    for inner in ["s", "s + 1 AS s", "s, count(*) OVER () AS a"] {
        let sql = stacked(inner, "k");
        let ctx = fixture.new_query_ctx().await?;
        let plan = query_rows(ctx, &format!("EXPLAIN {sql}")).await?;
        let plan = (0..plan[0].len())
            .map(|i| plan[0].index(i).unwrap().to_string())
            .collect::<Vec<_>>()
            .join("\n");
        // The upper window does not sort: the lower one's sort serves all.
        assert_eq!(plan.matches("WindowPartition").count(), 1, "{plan}");
        assert!(plan.contains("Filter"), "{plan}");
        // A partition the optimizer does not see as the same one sorts again.
        let ctx = fixture.new_query_ctx().await?;
        let expected = query_rows(ctx, &stacked(inner, "k + 0")).await?;
        assert_eq!(expected[2].len(), 3);
        for threads in [1, 4] {
            let ctx = fixture.new_query_ctx().await?;
            ctx.get_settings().set_max_threads(threads)?;
            assert_eq!(query_rows(ctx, &sql).await?, expected, "{sql}");
        }
    }

    // The settings of the window partition before it grouped rows into fixed buckets
    // are still accepted.
    for sql in [
        "SET window_num_partitions = 8",
        "SET window_spill_unit_size_mb = 1",
    ] {
        let ctx = fixture.new_query_ctx().await?;
        query_rows(ctx, sql).await?;
    }
    Ok(())
}
