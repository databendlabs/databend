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

use std::collections::HashSet;

use databend_common_base::base::ProgressValues;
use databend_common_base::base::tokio;
use databend_common_catalog::catalog::CATALOG_DEFAULT;
use databend_common_catalog::table_context::TableContextProgress;
use databend_common_catalog::table_context::TableContextSettings;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::SegmentInfoReader;
use databend_query::physical_plans::AggregateFinal;
use databend_query::physical_plans::AggregatePartial;
use databend_query::physical_plans::Exchange;
use databend_query::physical_plans::FuseBlockRead;
use databend_query::physical_plans::IPhysicalPlan;
use databend_query::physical_plans::PhysicalPlan;
use databend_query::physical_plans::PhysicalPlanBuilder;
use databend_query::physical_plans::PhysicalPlanCast;
use databend_query::physical_plans::TableScan;
use databend_query::physical_plans::optimize_distributed_fuse_pruning;
use databend_query::pipelines::processors::transforms::aggregator::MetadataAggPlan;
use databend_query::sessions::TableContextTableAccess;
use databend_query::sql::Planner;
use databend_query::sql::plans::Plan;
use databend_query::test_kits::TestFixture;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::Reader;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::SegmentInfo;
use databend_storages_common_table_meta::meta::Versioned;
use futures_util::TryStreamExt;

async fn query_blocks(
    fixture: &TestFixture,
    sql: &str,
    enable_prune_pipeline: bool,
) -> Result<(Vec<DataBlock>, ProgressValues)> {
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_setting(
        "enable_prune_pipeline".to_string(),
        u64::from(enable_prune_pipeline).to_string(),
    )?;
    ctx.get_settings()
        .set_setting("enable_query_result_cache".to_string(), "0".to_string())?;
    let stream = TestFixture::execute_query_with_ctx(ctx.clone(), sql).await?;
    let blocks = stream.try_collect::<Vec<DataBlock>>().await?;
    Ok((blocks, ctx.get_scan_progress_value()))
}

async fn query_single_row(
    fixture: &TestFixture,
    sql: &str,
    enable_prune_pipeline: bool,
) -> Result<(Vec<String>, ProgressValues)> {
    let (blocks, progress) = query_blocks(fixture, sql, enable_prune_pipeline).await?;
    let non_empty: Vec<_> = blocks.into_iter().filter(|b| b.num_rows() > 0).collect();
    assert_eq!(non_empty.len(), 1, "expected 1 output block for `{sql}`");
    let block = &non_empty[0];
    assert_eq!(block.num_rows(), 1, "expected 1 scalar row for `{sql}`");
    let row = (0..block.num_columns())
        .map(|col| block.get_by_offset(col).index(0).unwrap().to_string())
        .collect();
    Ok((row, progress))
}

/// Corrupts the Parquet bytes of every block of `table_name` for which `should_corrupt` returns
/// true. Any query that attempts to read those blocks will fail with a Parquet decode error,
/// proving zero data I/O when metadata folding skips them.
async fn corrupt_matching_blocks(
    fixture: &TestFixture,
    table_name: &str,
    should_corrupt: impl Fn(&BlockMeta) -> bool,
) -> Result<usize> {
    let table = fixture
        .new_query_ctx()
        .await?
        .get_catalog(CATALOG_DEFAULT)
        .await?
        .get_table(
            &fixture.default_tenant(),
            &fixture.default_db_name(),
            table_name,
        )
        .await?;
    let fuse = FuseTable::try_from_table(table.as_ref())?;
    let snapshot = fuse
        .read_table_snapshot()
        .await?
        .expect("table snapshot must exist");
    let seg_reader = SegmentInfoReader::new(fuse.get_operator(), table.schema());

    let mut corrupted = 0;
    for (seg_loc, _) in &snapshot.segments {
        let compact = seg_reader
            .read(
                &(seg_loc.clone(), SegmentInfo::VERSION),
                &CachePolicy::BYPASS,
            )
            .await?;
        let segment = SegmentInfo::try_from(compact)?;
        for block in &segment.blocks {
            if should_corrupt(block) {
                fuse.get_operator()
                    .write(&block.location.0, b"CORRUPTED_PARQUET_BLOCK".to_vec())
                    .await?;
                for group in &block.column_groups {
                    fuse.get_operator()
                        .write(&group.location.0, b"CORRUPTED_PARQUET_BLOCK".to_vec())
                        .await?;
                }
                corrupted += 1;
            }
        }
    }
    Ok(corrupted)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_metadata_agg_all_true_mixed_and_boundary_blocks() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    let table = "meta_agg_main";

    fixture
        .execute_command(&format!(
            "CREATE TABLE {db}.{table} (\
                k INT NOT NULL, \
                a INT NULL, \
                b INT NOT NULL, \
                d DATE NOT NULL, \
                s STRING NOT NULL, \
                dec DECIMAL(10, 2) NOT NULL\
            )"
        ))
        .await?;

    // Block 1: k in [0, 9] (boundary block — stays intact).
    fixture
        .execute_command(&format!(
            "INSERT INTO {db}.{table} \
             SELECT number, \
                    CASE WHEN number % 2 = 0 THEN number * 10 ELSE NULL END, \
                    number + 100, \
                    add_days(to_date('2024-01-01'), number), \
                    'b1_' || to_string(number), \
                    CAST(number + 1 AS DECIMAL(10, 2)) \
             FROM numbers(10)"
        ))
        .await?;

    // Block 2: k in [100, 109], partially nullable `a` (interior AllTrue — will be corrupted).
    fixture
        .execute_command(&format!(
            "INSERT INTO {db}.{table} \
             SELECT 100 + number, \
                    CASE WHEN number < 6 THEN 1000 + number ELSE NULL END, \
                    1000 + number, \
                    add_days(to_date('2024-02-01'), number), \
                    'b2_' || to_string(number), \
                    CAST(100 + number AS DECIMAL(10, 2)) \
             FROM numbers(10)"
        ))
        .await?;

    // Block 3: k in [200, 209], ALL-NULL `a` (interior AllTrue — will be corrupted).
    fixture
        .execute_command(&format!(
            "INSERT INTO {db}.{table} \
             SELECT 200 + number, \
                    NULL, \
                    2000 + number, \
                    add_days(to_date('2024-03-01'), number), \
                    'b3_' || to_string(number), \
                    CAST(200 + number AS DECIMAL(10, 2)) \
             FROM numbers(10)"
        ))
        .await?;

    // Block 4: k in [300, 309] (boundary block — stays intact).
    fixture
        .execute_command(&format!(
            "INSERT INTO {db}.{table} \
             SELECT 300 + number, \
                    3000 + number, \
                    3000 + number, \
                    add_days(to_date('2024-04-01'), number), \
                    'b4_' || to_string(number), \
                    CAST(300 + number AS DECIMAL(10, 2)) \
             FROM numbers(10)"
        ))
        .await?;

    // Corrupt interior Blocks 2 and 3 (k min == 100 or 200).
    let corrupted = corrupt_matching_blocks(&fixture, table, |block| {
        let stat = &block.col_stats[&0];
        let min = stat.min().as_number().unwrap().as_int32().copied().unwrap();
        min == 100 || min == 200
    })
    .await?;
    assert_eq!(corrupted, 2);

    // Sanity check: reading raw data from the corrupted blocks fails.
    assert!(
        query_blocks(
            &fixture,
            &format!("SELECT SUM(b) FROM {db}.{table} WHERE k >= 100 AND k <= 250"),
            true,
        )
        .await
        .is_err()
    );

    for enable_prune_pipeline in [true, false] {
        // 1. Pure AllTrue blocks (Blocks 2 & 3 only): 0 decoded bytes and corrupted blocks untouched.
        let (row, progress) = query_single_row(
            &fixture,
            &format!(
                "SELECT COUNT(*), COUNT(1), COUNT(NULL), COUNT(a), COUNT(b), \
                        MIN(a), MAX(a), MIN(b), MAX(b), \
                        MIN(d), MAX(d), MIN(s), MAX(s), MIN(dec), MAX(dec) \
                 FROM {db}.{table} \
                 WHERE k >= 100 AND k <= 250"
            ),
            enable_prune_pipeline,
        )
        .await?;
        assert_eq!(progress.bytes, 0, "pure AllTrue must not decode Parquet");
        assert_eq!(progress.rows, 20);
        assert_eq!(row, vec![
            "20",
            "20",
            "0",
            "6",
            "20",
            "1000",
            "1005",
            "1000",
            "2009",
            "'2024-02-01'",
            "'2024-03-10'",
            "'b2_0'",
            "'b3_9'",
            "100.00",
            "209.00",
        ]);

        // 2. All-NULL AllTrue block only (Block 3): COUNT(*) = 10, COUNT(a) = 0, MIN/MAX(a) = NULL.
        let (row, progress) = query_single_row(
            &fixture,
            &format!(
                "SELECT COUNT(*), COUNT(a), MIN(a), MAX(a), MIN(b), MAX(b) \
                 FROM {db}.{table} \
                 WHERE k >= 200 AND k <= 209"
            ),
            enable_prune_pipeline,
        )
        .await?;
        assert_eq!(progress.bytes, 0);
        assert_eq!(row, vec!["10", "0", "NULL", "NULL", "2000", "2009"]);

        // 3. Mixed AllTrue (Blocks 2 & 3, corrupted) + KeepSome boundary (Blocks 1 & 4, intact).
        // Block 1 matches k in 5..=9 (5 rows: a=[NULL,60,NULL,80,NULL] -> 2 non-null, 60..=80; b=105..=109).
        // Block 2 matches all 10 rows (a: 6 non-null, 1000..=1005; b: 1000..=1009).
        // Block 3 matches all 10 rows (a: 0 non-null; b: 2000..=2009).
        // Block 4 matches k in 300..=305 (6 rows: a: 6 non-null, 3000..=3005; b: 3000..=3005).
        let (row, progress) = query_single_row(
            &fixture,
            &format!(
                "SELECT COUNT(*), COUNT(a), MIN(a), MAX(a), MIN(b), MAX(b) \
                 FROM {db}.{table} \
                 WHERE k >= 5 AND k <= 305"
            ),
            enable_prune_pipeline,
        )
        .await?;
        assert!(progress.bytes > 0, "boundary blocks must be scanned");
        assert_eq!(row, vec!["31", "14", "60", "3005", "105", "3005"]);

        // 4. Not-equal filter (`k <> 5`): Block 1 is KeepSome (9 rows), Blocks 2, 3, 4 are AllTrue.
        let (row, _) = query_single_row(
            &fixture,
            &format!(
                "SELECT COUNT(*), COUNT(a), MIN(a), MAX(a), MIN(b), MAX(b) \
                 FROM {db}.{table} \
                 WHERE k <> 5"
            ),
            enable_prune_pipeline,
        )
        .await?;
        assert_eq!(row, vec!["39", "21", "0", "3009", "100", "3009"]);

        // 5. All KeepSome blocks (only Block 1 survives, partially matched).
        let (row, _) = query_single_row(
            &fixture,
            &format!(
                "SELECT COUNT(*), COUNT(a), MIN(b), MAX(b) \
                 FROM {db}.{table} \
                 WHERE k >= 2 AND k <= 4"
            ),
            enable_prune_pipeline,
        )
        .await?;
        assert_eq!(row, vec!["3", "2", "102", "104"]);

        // 6. Zero-matching-row filter (pruned to 0 blocks AND boundary-only 0 matching rows).
        for pred in ["k >= 9999", "k = 5 AND b = -1"] {
            let (row, _) = query_single_row(
                &fixture,
                &format!(
                    "SELECT COUNT(*), COUNT(a), MIN(b), MAX(b) \
                     FROM {db}.{table} \
                     WHERE {pred}"
                ),
                enable_prune_pipeline,
            )
            .await?;
            assert_eq!(row, vec!["0", "0", "NULL", "NULL"]);
        }

        // 7. Non-foldable queries on intact Block 1 still return exact results.
        let (row, _) = query_single_row(
            &fixture,
            &format!(
                "SELECT COUNT(DISTINCT a), COUNT_IF(b >= 105), MIN(b + 1), MAX(b + 1) \
                 FROM {db}.{table} \
                 WHERE k >= 0 AND k <= 9"
            ),
            enable_prune_pipeline,
        )
        .await?;
        assert_eq!(row, vec!["5", "5", "101", "110"]);
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_metadata_agg_empty_table() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();

    fixture
        .execute_command(&format!(
            "CREATE TABLE {db}.meta_agg_empty (k INT NOT NULL, a INT NULL, b INT NOT NULL)"
        ))
        .await?;

    let (row, progress) = query_single_row(
        &fixture,
        &format!("SELECT COUNT(*), COUNT(a), MIN(b), MAX(b) FROM {db}.meta_agg_empty WHERE k >= 0"),
        true,
    )
    .await?;
    assert_eq!(progress.bytes, 0);
    assert_eq!(row, vec!["0", "0", "NULL", "NULL"]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_metadata_agg_nullable_filter_column_is_not_all_true() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    let table = "meta_agg_nullable_filter";

    fixture
        .execute_command(&format!(
            "CREATE TABLE {db}.{table} (k INT NULL, v INT NOT NULL)"
        ))
        .await?;

    // Block 1: non-null k values are all >= 10, but one row has k = NULL with v = -999.
    // Under SQL three-valued logic, `k >= 5` filters out the NULL row, so Block 1 MUST NOT
    // be treated as AllTrue (otherwise COUNT(*) would be 4 and MIN(v) would be -999).
    fixture
        .execute_command(&format!(
            "INSERT INTO {db}.{table} VALUES (10, 10), (20, 20), (NULL, -999), (30, 30)"
        ))
        .await?;

    // Block 2: k has no NULLs and all values >= 40 -> truly AllTrue (corrupted on disk).
    fixture
        .execute_command(&format!(
            "INSERT INTO {db}.{table} VALUES (40, 40), (50, 50)"
        ))
        .await?;

    // Block 3: all-NULL k -> AllTrue for `k IS NULL`, pruned for `k >= 5` and `k IS NOT NULL`.
    fixture
        .execute_command(&format!(
            "INSERT INTO {db}.{table} VALUES (NULL, 100), (NULL, 200)"
        ))
        .await?;

    let corrupted = corrupt_matching_blocks(&fixture, table, |block| {
        let stat = &block.col_stats[&0];
        stat.null_count == 0
            && stat
                .min()
                .as_number()
                .and_then(|n| n.as_int32())
                .is_some_and(|&v| v == 40)
    })
    .await?;
    assert_eq!(corrupted, 1);

    // Block 1 scanned (3 rows match, v=-999 excluded); Block 2 folded from metadata (2 rows);
    // Block 3 pruned.
    let (row, _) = query_single_row(
        &fixture,
        &format!("SELECT COUNT(*), COUNT(k), MIN(v), MAX(v) FROM {db}.{table} WHERE k >= 5"),
        true,
    )
    .await?;
    assert_eq!(row, vec!["5", "5", "10", "50"]);

    // `k IS NOT NULL`: Block 1 scanned (3 rows), Block 2 folded (2 rows), Block 3 pruned.
    let (row, _) = query_single_row(
        &fixture,
        &format!("SELECT COUNT(*), MIN(v), MAX(v) FROM {db}.{table} WHERE k IS NOT NULL"),
        true,
    )
    .await?;
    assert_eq!(row, vec!["5", "10", "50"]);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_metadata_agg_truncated_strings_and_float_nan_fallback() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    let table = "meta_agg_trunc_nan";

    fixture
        .execute_command(&format!(
            "CREATE TABLE {db}.{table} (k INT NOT NULL, s STRING NOT NULL, f DOUBLE NOT NULL)"
        ))
        .await?;

    // Block 1: short strings (< 16 chars) and finite floats -> safe to fold (corrupted on disk).
    fixture
        .execute_command(&format!(
            "INSERT INTO {db}.{table} VALUES (1, 'aaa', 1.5), (2, 'bbb', 2.5)"
        ))
        .await?;

    // Block 2: strings longer than STATS_STRING_PREFIX_LEN (16) -> truncated stats;
    // must NOT fold MIN(s)/MAX(s), must fall back to Parquet scan and return exact full strings.
    fixture
        .execute_command(&format!(
            "INSERT INTO {db}.{table} VALUES \
             (101, 'xxxxxxxxxxxxxxxxxxxx_min', 3.5), \
             (102, 'xxxxxxxxxxxxxxxxxxxx_zzz', 4.5)"
        ))
        .await?;

    // Block 3: float column contains NaN -> must NOT fold MIN(f)/MAX(f), must fall back to scan.
    fixture
        .execute_command(&format!(
            "INSERT INTO {db}.{table} VALUES \
             (201, 'ccc', 5.5), \
             (202, 'ddd', CAST('NaN' AS DOUBLE))"
        ))
        .await?;

    // Corrupt Block 1 only.
    let corrupted = corrupt_matching_blocks(&fixture, table, |block| {
        let stat = &block.col_stats[&0];
        stat.min().as_number().unwrap().as_int32().copied().unwrap() == 1
    })
    .await?;
    assert_eq!(corrupted, 1);

    // Block 1 folds from metadata (corrupted file untouched); Block 2 falls back to Parquet scan
    // and returns the exact untruncated 24-char string max.
    let (row, progress) = query_single_row(
        &fixture,
        &format!("SELECT COUNT(*), MIN(s), MAX(s) FROM {db}.{table} WHERE k >= 1 AND k <= 150"),
        true,
    )
    .await?;
    assert!(progress.bytes > 0, "truncated-string block must be scanned");
    assert_eq!(row, vec!["4", "'aaa'", "'xxxxxxxxxxxxxxxxxxxx_zzz'"]);

    // Block 1 & Block 2 fold from metadata; Block 3 (with NaN) falls back to Parquet scan and
    // returns exact MIN(f) = 1.5 and MAX(f) = NaN.
    let (row, progress) = query_single_row(
        &fixture,
        &format!("SELECT COUNT(*), MIN(f), MAX(f) FROM {db}.{table} WHERE k >= 1 AND k <= 250"),
        true,
    )
    .await?;
    assert!(progress.bytes > 0, "NaN-containing block must be scanned");
    assert_eq!(row, vec!["6", "1.5", "NaN"]);

    // COUNT(*) / COUNT(s) / COUNT(f) are exact even with truncated strings and float NaN -> 0 bytes!
    let (row, progress) = query_single_row(
        &fixture,
        &format!("SELECT COUNT(*), COUNT(s), COUNT(f) FROM {db}.{table} WHERE k >= 1 AND k <= 250"),
        true,
    )
    .await?;
    assert_eq!(
        progress.bytes, 0,
        "COUNT must fold all AllTrue blocks with 0 bytes"
    );
    assert_eq!(row, vec!["6", "6", "6"]);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_metadata_agg_schema_evolution_fallback_and_distributed_plan() -> Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    let table = "meta_agg_evolve";

    fixture
        .execute_command(&format!("CREATE TABLE {db}.{table} (k INT NOT NULL)"))
        .await?;
    // Legacy block written before ADD COLUMN `v` (stays intact — must fall back for `v`).
    fixture
        .execute_command(&format!("INSERT INTO {db}.{table} VALUES (1), (2), (3)"))
        .await?;

    fixture
        .execute_command(&format!(
            "ALTER TABLE {db}.{table} ADD COLUMN v INT NULL DEFAULT 42"
        ))
        .await?;
    // New block written after ADD COLUMN `v` (will be corrupted — folds from metadata).
    fixture
        .execute_command(&format!(
            "INSERT INTO {db}.{table} VALUES (100, 7), (101, NULL), (102, 99)"
        ))
        .await?;

    let corrupted = corrupt_matching_blocks(&fixture, table, |block| {
        let stat = &block.col_stats[&0];
        stat.min().as_number().unwrap().as_int32().copied().unwrap() == 100
    })
    .await?;
    assert_eq!(corrupted, 1);

    // Block 1 lacks `v` in columns_meta -> falls back to Parquet scan (fills default 42).
    // Block 2 has `v` stats -> folded from metadata without touching its corrupted Parquet file.
    let (row, _) = query_single_row(
        &fixture,
        &format!("SELECT COUNT(*), COUNT(v), MIN(v), MAX(v) FROM {db}.{table} WHERE k >= 1"),
        true,
    )
    .await?;
    assert_eq!(row, vec!["6", "5", "7", "99"]);

    // Verify MetadataAggPlan also matches distributed FuseBlockRead plans.
    let ctx = fixture.new_query_ctx().await?;
    let sql = format!("SELECT COUNT(*), MIN(v), MAX(v) FROM {db}.{table} WHERE k >= 100");
    let (plan, _) = Planner::new(ctx.clone()).plan_sql(&sql).await?;
    let Plan::Query {
        s_expr,
        metadata,
        bind_context,
        ..
    } = plan
    else {
        unreachable!("expected Query plan");
    };
    let required = bind_context.columns.iter().map(|col| col.index).collect();
    let mut plan_builder = PhysicalPlanBuilder::new(metadata, ctx.clone(), false);
    let physical = plan_builder
        .build_query(s_expr.planned()?, required)
        .await?;

    fn find_partial(plan: &PhysicalPlan) -> Option<&AggregatePartial> {
        if let Some(partial) = AggregatePartial::from_physical_plan(plan) {
            return Some(partial);
        }
        plan.children().find_map(find_partial)
    }

    let partial = find_partial(&physical).expect("query must build AggregatePartial");
    assert!(
        MetadataAggPlan::try_create(partial).is_some(),
        "standalone TableScan scalar aggregate must match MetadataAggPlan"
    );

    // Simulate distributed Fuse pruning wrapping the scan inside an Exchange + FuseBlockRead.
    fn find_scan_id(plan: &PhysicalPlan) -> Option<usize> {
        if let Some(scan) = TableScan::from_physical_plan(plan) {
            return Some(scan.scan_id);
        }
        plan.children().find_map(find_scan_id)
    }

    let scan_id = find_scan_id(&physical).expect("must contain TableScan");
    let agg_final = AggregateFinal::from_physical_plan(&physical)
        .or_else(|| {
            physical
                .children()
                .find_map(AggregateFinal::from_physical_plan)
        })
        .expect("must contain AggregateFinal");
    let distributed_root = PhysicalPlan::new(Exchange {
        meta: agg_final.get_meta().clone(),
        input: agg_final.input.clone(),
        kind: databend_common_sql::executor::physical_plans::FragmentKind::Merge,
        keys: vec![],
        ignore_exchange: false,
        allow_adjust_parallelism: true,
    });
    let distributed =
        optimize_distributed_fuse_pruning(&distributed_root, &HashSet::from([scan_id]));
    let dist_partial = find_partial(&distributed).expect("distributed plan has AggregatePartial");
    let has_block_read = FuseBlockRead::check_physical_plan(&dist_partial.input)
        || dist_partial
            .input
            .children()
            .any(FuseBlockRead::check_physical_plan);
    assert!(has_block_read, "scan should be rewritten to FuseBlockRead");
    assert!(
        MetadataAggPlan::try_create(dist_partial).is_some(),
        "distributed FuseBlockRead scalar aggregate must also match MetadataAggPlan"
    );

    Ok(())
}
