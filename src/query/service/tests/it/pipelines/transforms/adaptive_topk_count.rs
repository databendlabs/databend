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

use databend_common_base::base::tokio;
use databend_common_catalog::table_context::TableContextProgress;
use databend_common_catalog::table_context::TableContextSettings;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_query::test_kits::TestFixture;
use futures_util::TryStreamExt;

async fn run_with_mem(
    fixture: &TestFixture,
    sql: &str,
    enabled: &str,
    threads: u64,
    max_query_memory_usage: Option<u64>,
) -> Result<(Vec<Vec<Scalar>>, usize)> {
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_max_threads(threads)?;
    ctx.get_settings()
        .set_setting("enable_heavy_hitter_aggregate".into(), enabled.into())?;
    if let Some(mem) = max_query_memory_usage {
        ctx.get_settings()
            .set_setting("max_query_memory_usage".into(), mem.to_string())?;
    }
    let blocks = TestFixture::execute_query_with_ctx(ctx.clone(), sql)
        .await?
        .try_collect::<Vec<DataBlock>>()
        .await?;
    let mut rows = vec![];
    for block in blocks {
        for row in 0..block.num_rows() {
            rows.push(
                block
                    .columns()
                    .iter()
                    .map(|column| column.index(row).unwrap().to_owned())
                    .collect(),
            );
        }
    }
    Ok((rows, ctx.get_scan_progress_value().rows))
}

async fn run(
    fixture: &TestFixture,
    sql: &str,
    enabled: &str,
    threads: u64,
) -> Result<(Vec<Vec<Scalar>>, usize)> {
    run_with_mem(fixture, sql, enabled, threads, None).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_adaptive_topk_count_cached_single_scan_and_early_abort() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    fixture
        .execute_command(&format!("create table {db}.hot(k bigint null)"))
        .await?;
    fixture.execute_command(&format!(
        "insert into {db}.hot select if(number % 4 = 0, null, if(number % 4 = 1, 0, number)) from numbers(100000)"
    )).await?;
    fixture
        .execute_command(&format!(
            "create table {db}.uniq(k bigint not null) row_per_block = 10000"
        ))
        .await?;
    fixture
        .execute_command(&format!(
            "insert into {db}.uniq select number from numbers(1000000)"
        ))
        .await?;

    for threads in [1, 4] {
        // Both hot groups (NULL and 0) tie at 25000 and the entire post-filter
        // input fits in the Pass-1 in-memory cache: Pass 2 must replay from RAM
        // with ZERO second source scan (1.0x scanned rows).
        for suffix in ["limit 1", "limit 1 offset 1", "limit 2"] {
            let sql = format!(
                "select k, count(*) c from {db}.hot group by k order by c desc, k {suffix}"
            );
            let baseline = run(&fixture, &sql, "0", threads).await?;
            let adaptive = run(&fixture, &sql, "2", threads).await?;
            assert_eq!(baseline.0, adaptive.0);
            assert_eq!(baseline.1, 100000);
            assert_eq!(
                adaptive.1, 100000,
                "cached Pass-1 input must avoid a second source scan, read {}",
                adaptive.1
            );
        }

        // Uniform unique keys must abort Pass 1 early, discard partial cache,
        // and run the exact FUSE fallback.
        let sql =
            format!("select k, count(*) c from {db}.uniq group by k order by c desc, k limit 3");
        let baseline = run(&fixture, &sql, "0", threads).await?;
        let adaptive = run(&fixture, &sql, "2", threads).await?;
        assert_eq!(baseline.0, adaptive.0);
        assert!(
            adaptive.1 > 1000000 && adaptive.1 <= 2000000,
            "uniform unique input must abort Pass 1 early and run fallback, read {}",
            adaptive.1
        );
    }
    Ok(())
}

/// One of four workers reads the block of unique keys and signals a flat sample, which is too few
/// to abort Pass 1. The rows it signals on must still be replayed from the cache.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_adaptive_topk_count_caches_flat_sample_block() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    let table = format!("{db}.one_flat_block");
    fixture
        .execute_command(&format!(
            "create table {table}(k bigint not null) row_per_block = 150000"
        ))
        .await?;
    // 20 hot keys: 5000 rows of each in every hot block. The unique block has one row of each per
    // 10000 rows, too few to stand out of its sample, but some in every part of the block.
    for key in [
        "if(number % 10000 < 20, number % 10000, number + 100000)",
        "number % 20",
        "number % 20",
        "number % 20",
    ] {
        // One thread and one input block write one table block, which one worker reads.
        let writer = fixture.new_query_ctx().await?;
        writer.get_settings().set_max_threads(1)?;
        writer.get_settings().set_max_block_size(1000000)?;
        TestFixture::execute_query_with_ctx(
            writer,
            &format!("insert into {table} select {key} from numbers(100000)"),
        )
        .await?
        .try_collect::<Vec<DataBlock>>()
        .await?;
    }

    let layout = format!("select row_count from fuse_block('{db}', 'one_flat_block')");
    assert_eq!(
        run(&fixture, &layout, "0", 1).await?.0,
        vec![vec![Scalar::Number(100000_u64.into())]; 4],
        "a worker must sample the whole unique block"
    );

    // `limit 3` settles in Pass 2. `limit 50` needs keys that occur once, so it falls back.
    for limit in [3, 50] {
        let sql = format!(
            "select k, count(*) c from {table} group by k order by c desc, k limit {limit}"
        );
        let baseline = run(&fixture, &sql, "0", 4).await?;
        let adaptive = run(&fixture, &sql, "2", 4).await?;
        assert_eq!(adaptive.0, baseline.0, "limit {limit}");
        assert_eq!(adaptive.0.len(), limit);
        assert_eq!(adaptive.0[0][1], Scalar::Number(15010_u64.into()));
        assert_eq!((baseline.1, adaptive.1), (400000, 400000), "limit {limit}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_adaptive_topk_count_multi_key_cached_single_scan() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    fixture
        .execute_command(&format!(
            "create table {db}.hits_small(se smallint null, phrase string null, ip int not null) row_per_block = 16384"
        ))
        .await?;
    // Mixes dictionary-friendly hot strings, NULLs, empty strings, and a long tail.
    fixture
        .execute_command(&format!(
            "insert into {db}.hits_small \
             select \
               if(number % 20 = 0, null, (number % 5)::smallint), \
               if(number % 10 = 0, '', if(number % 15 = 1, null, if(number % 3 = 0, concat('hot_', ((number / 3) % 12)::string), concat('tail_', number::string)))), \
               if(number % 4 = 0, (100000 + number % 15)::int, (100000 + number)::int) \
             from numbers(150000)"
        ))
        .await?;

    let queries = [
        // Single-key dictionary string with filter (ClickBench Q13 shape).
        format!(
            "select phrase, count(*) c from {db}.hits_small where phrase <> '' group by phrase order by c desc, phrase limit 10"
        ),
        // Two-key (Int, String) with filter and NULLs (ClickBench Q15 shape).
        format!(
            "select se, phrase, count(*) c from {db}.hits_small where phrase <> '' group by se, phrase order by c desc, se nulls first, phrase nulls first limit 10"
        ),
        // Two-key with OFFSET and no secondary sort (primary COUNT(*) DESC only).
        format!(
            "select se, phrase, count(*) c from {db}.hits_small group by se, phrase order by c desc limit 5 offset 2"
        ),
        // Two-key (Int, Int) with computed key.
        format!(
            "select ip, ip - 1 as ip1, count(*) c from {db}.hits_small group by ip, ip1 order by c desc, ip limit 8 offset 2"
        ),
    ];

    for threads in [1, 4] {
        for (idx, sql) in queries.iter().enumerate() {
            let baseline = run(&fixture, sql, "0", threads).await?;
            let adaptive = run(&fixture, sql, "2", threads).await?;
            if idx == 2 {
                // Primary-only ORDER BY: counts must match exactly (ties may reorder).
                let b_counts: Vec<_> = baseline.0.iter().map(|r| r.last().unwrap()).collect();
                let a_counts: Vec<_> = adaptive.0.iter().map(|r| r.last().unwrap()).collect();
                assert_eq!(b_counts, a_counts, "query {idx} threads={threads}");
            } else {
                assert_eq!(baseline.0, adaptive.0, "query {idx} threads={threads}");
            }
            // Post-filter blocks fit in the Pass-1 cache: ZERO second source scan (1.0x I/O).
            assert_eq!(
                adaptive.1, baseline.1,
                "cached query {idx} must read source only once (baseline={}, adaptive={})",
                baseline.1, adaptive.1
            );
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_adaptive_topk_count_cache_overflow_rescans_fuse() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    fixture
        .execute_command(&format!(
            "create table {db}.overflow_t(se smallint not null, payload string not null) row_per_block = 16384"
        ))
        .await?;
    // 200k rows with ~48-byte strings (> 10 MiB in RAM): fits in the default cache,
    // but overflows when max_query_memory_usage = 32 MiB (cache budget = 4 MiB).
    fixture
        .execute_command(&format!(
            "insert into {db}.overflow_t \
             select \
               (number % 4)::smallint, \
               if(number % 3 = 0, \
                  concat('hot_prefix_padding_0123456789abcdef_', ((number / 3) % 12)::string), \
                  concat('tail_prefix_padding_0123456789abcdef_', number::string)) \
             from numbers(200000)"
        ))
        .await?;

    let sql = format!(
        "select se, payload, count(*) c from {db}.overflow_t group by se, payload order by c desc, se, payload limit 10"
    );
    for threads in [1, 4] {
        let baseline = run(&fixture, &sql, "0", threads).await?;

        // Default memory limit -> Pass-1 cache holds all chunks -> 1.0x source scan.
        let cached = run(&fixture, &sql, "2", threads).await?;
        assert_eq!(cached.0, baseline.0);
        assert_eq!(
            cached.1, baseline.1,
            "within-budget input must replay Pass 2 from RAM (threads={threads})"
        );

        // Tight max_query_memory_usage (32 MiB -> 4 MiB cache budget) -> Pass-1 cache
        // overflows, clears RAM immediately, and Pass 2 rescans FUSE (2.0x source scan).
        let overflowed = run_with_mem(&fixture, &sql, "2", threads, Some(32 * 1024 * 1024)).await?;
        assert_eq!(overflowed.0, baseline.0);
        assert_eq!(
            overflowed.1,
            baseline.1 * 2,
            "cache overflow must drop cache and rescan FUSE in Pass 2 (threads={threads})"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_adaptive_topk_count_boundary_ties_cached_fallback_and_edge_cases() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();

    // 1. Tie-breaking boundary: one winner (300 rows) + 6000 tied keys (10 rows each).
    // With secondary ORDER BY k ASC LIMIT 2, k-th count (10) ties unselected buckets ->
    // strict `>` rejects Pass 2 and falls back to full aggregation, STILL replaying from
    // the in-memory Pass-1 cache (1.0x source scan even on fallback!).
    fixture
        .execute_command(&format!("create table {db}.tied_boundary(k int not null)"))
        .await?;
    fixture
        .execute_command(&format!(
            "insert into {db}.tied_boundary select 999999 from numbers(300) \
             union all select (number % 6000)::int from numbers(60000)"
        ))
        .await?;
    for threads in [1, 4] {
        let sql = format!(
            "select k, count(*) c from {db}.tied_boundary group by k order by c desc, k asc limit 2"
        );
        let baseline = run(&fixture, &sql, "0", threads).await?;
        let adaptive = run(&fixture, &sql, "2", threads).await?;
        assert_eq!(baseline.0, adaptive.0);
        assert_eq!(adaptive.0[0][0], Scalar::Number(999999_i32.into()));
        assert_eq!(adaptive.0[1][0], Scalar::Number(0_i32.into()));
        assert_eq!(
            adaptive.1, baseline.1,
            "cached unsettled Pass-2 fallback must also avoid a second source scan"
        );
    }

    // 2. Empty table: Pass 1 sees 0 rows and returns empty immediately.
    fixture
        .execute_command(&format!(
            "create table {db}.empty_t(k int null, s string null)"
        ))
        .await?;
    let sql =
        format!("select k, s, count(*) c from {db}.empty_t group by k, s order by c desc limit 10");
    let baseline = run(&fixture, &sql, "0", 2).await?;
    let adaptive = run(&fixture, &sql, "2", 2).await?;
    assert!(baseline.0.is_empty());
    assert!(adaptive.0.is_empty());
    assert_eq!(adaptive.1, 0);

    // 3. Fewer distinct groups than LIMIT (with NULLs): cached fallback runs in 1.0x scan.
    fixture
        .execute_command(&format!(
            "create table {db}.few_groups(k int null, s string null)"
        ))
        .await?;
    fixture
        .execute_command(&format!(
            "insert into {db}.few_groups select if(number % 3 = 0, null, (number % 3)::int), if(number % 3 = 0, null, 'x') from numbers(900)"
        ))
        .await?;
    for threads in [1, 4] {
        let sql = format!(
            "select k, s, count(*) c from {db}.few_groups group by k, s order by c desc, k nulls first limit 10"
        );
        let baseline = run(&fixture, &sql, "0", threads).await?;
        let adaptive = run(&fixture, &sql, "2", threads).await?;
        assert_eq!(baseline.0, adaptive.0);
        assert_eq!(adaptive.0.len(), 3);
        assert_eq!(adaptive.1, baseline.1);
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_adaptive_topk_count_validates_late_hot_keys() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    fixture
        .execute_command(&format!(
            "create table {db}.late_hot(k bigint null) row_per_block = 1000000"
        ))
        .await?;
    let writer = fixture.new_query_ctx().await?;
    writer.get_settings().set_max_threads(1)?;
    writer.get_settings().set_max_block_size(1000000)?;
    TestFixture::execute_query_with_ctx(
        writer,
        &format!(
            "insert into {db}.late_hot select if(number % 5 = 0, null, \
             if(number < 300000, number, 999999999)) from numbers(500000)"
        ),
    )
    .await?
    .try_collect::<Vec<DataBlock>>()
    .await?;
    for threads in [1, 4] {
        for suffix in ["limit 1", "limit 2", "limit 1 offset 1"] {
            let sql = format!(
                "select k,count(*) c from {db}.late_hot group by k order by c desc,k {suffix}"
            );
            let baseline = run(&fixture, &sql, "0", threads).await?;
            let adaptive = run(&fixture, &sql, "2", threads).await?;
            assert_eq!(
                adaptive.0, baseline.0,
                "late hot keys must be validated identically"
            );
            assert_eq!(
                adaptive.1, 500000,
                "cached input must settle with a single source scan: {threads} workers, {suffix}"
            );
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_adaptive_topk_count_stale_frequency_hint_is_cost_only() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let table = format!("{}.stale_frequency", fixture.default_db_name());
    fixture
        .execute_command(&format!(
            "create table {table}(k bigint not null) row_per_block = 10000 \
             analyze_frequency_columns = 'k' analyze_top_n_size = 10"
        ))
        .await?;
    fixture
        .execute_command(&format!(
            "insert into {table} select if(number % 5 = 0, number, 0) from numbers(100000)"
        ))
        .await?;
    let analyzer = fixture.new_query_ctx().await?;
    analyzer.get_settings().set_enable_table_snapshot_stats(1)?;
    TestFixture::execute_query_with_ctx(analyzer, &format!("analyze table {table}"))
        .await?
        .try_collect::<Vec<DataBlock>>()
        .await?;
    fixture
        .execute_command(&format!(
            "insert into {table} select number + 100000 from numbers(100000)"
        ))
        .await?;
    for threads in [1, 4] {
        let sql = format!("select k,count(*) c from {table} group by k order by c desc,k limit 1");
        let baseline = run(&fixture, &sql, "0", threads).await?;
        let adaptive = run(&fixture, &sql, "2", threads).await?;
        assert_eq!(adaptive.0, baseline.0);
        assert_eq!(
            adaptive.1, 200000,
            "positive cost hint completes Pass 1 and replays Pass 2 from RAM, read {}",
            adaptive.1
        );
    }
    // Now a new key wins. Stale ANALYZE statistics must never lose this winner.
    fixture
        .execute_command(&format!(
            "insert into {table} select 999999999 from numbers(200000)"
        ))
        .await?;
    for threads in [1, 4] {
        for limit in [1, 2] {
            let sql = format!(
                "select k,count(*) c from {table} group by k order by c desc,k limit {limit}"
            );
            assert_eq!(
                run(&fixture, &sql, "2", threads).await?.0,
                run(&fixture, &sql, "0", threads).await?.0
            );
        }
    }
    Ok(())
}
