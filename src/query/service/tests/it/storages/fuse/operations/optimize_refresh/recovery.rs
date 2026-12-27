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

use std::sync::Arc;

use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_sql::parse_to_filters;
use databend_common_sql::plans::RefreshComponentFilter;
use databend_common_storages_fuse::io::FuseCaches;
use databend_common_storages_fuse::io::SegmentInfoReader;
use databend_common_storages_fuse::operations::RefreshPlanOptions;
use databend_common_storages_fuse::operations::plan_unified_refresh;
use databend_query::sessions::TableContextQueryState;
use databend_query::sessions::TableContextTableAccess;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::Reader;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::CompactSegmentInfo;
use databend_storages_common_table_meta::meta::MetaCompression;
use databend_storages_common_table_meta::meta::MetaEncoding;
use databend_storages_common_table_meta::meta::SegmentInfo;
use databend_storages_common_table_meta::meta::SpatialStatistics;
use databend_storages_common_table_meta::meta::Versioned;

use super::fixture::fuse_table;
use super::fixture::optimize_rows;
use super::fixture::segment_blocks;
use super::fixture::setup_fixture;
use super::fixture::snapshot_segments;

#[tokio::test(flavor = "multi_thread")]
async fn test_optimize_reports_each_action() -> anyhow::Result<()> {
    let (fixture, _) = setup_fixture().await?;
    fixture
        .execute_command(
            "CREATE TABLE t (id INT, body STRING) CLUSTER BY (id) ROW_PER_BLOCK = 1000",
        )
        .await?;
    // Two overlapping full blocks, two small blocks merged by COMPACT, and one disjoint full block
    // left exclusively for REFRESH.
    for (rows, first) in [(1000, 0), (1000, 0), (100, 3000), (100, 4000), (1000, 9000)] {
        fixture
            .execute_command(&format!(
                "INSERT INTO t SELECT number + {first}, concat('w', to_string(number)) FROM numbers({rows})"
            ))
            .await?;
    }
    fixture
        .execute_command("CREATE ASYNC INVERTED INDEX idx ON t(body)")
        .await?;

    let rows = optimize_rows(&fixture, "OPTIMIZE TABLE t").await?;
    let summary: Vec<_> = rows
        .iter()
        .map(|r| {
            (
                r.action.as_str(),
                r.status.as_str(),
                (r.blocks_before, r.blocks_after),
            )
        })
        .collect();
    assert_eq!(summary, [
        ("COMPACT", "DONE", (5, 3)),
        ("RECLUSTER", "DONE", (3, 3)),
        ("REFRESH", "DONE", (3, 3)),
    ]);
    assert_eq!(rows[2].refreshed_blocks, 1);
    assert!(rows.iter().all(|r| r.read_bytes > 0 && r.written_bytes > 0));

    let clean = optimize_rows(&fixture, "OPTIMIZE TABLE t").await?;
    assert_eq!(clean.len(), 3);
    assert!(clean.iter().all(|r| r.status == "CLEAN"), "{clean:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_batch_reports_a_failed_table_and_refreshes_the_others() -> anyhow::Result<()> {
    let (fixture, db) = setup_fixture().await?;
    for sql in [
        "CREATE TABLE t_broken (id INT, body STRING)",
        "INSERT INTO t_broken VALUES (1, 'alpha')",
        "CREATE ASYNC INVERTED INDEX idx_broken ON t_broken(body)",
        "CREATE TABLE t_healthy (id INT, body STRING, v VARIANT) ENABLE_VIRTUAL_COLUMN = TRUE",
        "INSERT INTO t_healthy VALUES (1, 'beta', '{\"k\": 42}')",
        "CREATE ASYNC INVERTED INDEX idx_healthy ON t_healthy(body)",
    ] {
        fixture.execute_command(sql).await?;
    }
    let (_, broken) = fuse_table(&fixture, &db, "t_broken").await?;
    let segs = snapshot_segments(&broken).await?;
    let block = segment_blocks(&broken, &segs[0]).await?.remove(0);
    broken.get_operator().delete(&block.location.0).await?;

    let batch_sql = format!("OPTIMIZE TABLES FROM {db} REFRESH");
    let mut rows = optimize_rows(&fixture, &batch_sql).await?;
    rows.sort_by(|a, b| a.table.cmp(&b.table));
    assert_eq!(rows.len(), 2);
    assert_eq!(
        (
            rows[0].table.as_str(),
            rows[0].components.as_str(),
            rows[0].refreshed_blocks,
            rows[0].status.as_str()
        ),
        ("t_broken", "-", 0, "FAILED")
    );
    assert!(rows[0].error.is_some());
    assert_eq!(
        (
            rows[1].table.as_str(),
            rows[1].components.as_str(),
            rows[1].refreshed_blocks,
            rows[1].status.as_str()
        ),
        ("t_healthy", "index+virtual", 1, "DONE")
    );
    assert!(rows[1].error.is_none());
    assert!(rows[1].read_bytes > 0 && rows[1].written_bytes > 0);

    // Clean ledger skips t_healthy on retry; only t_broken is retried.
    let retry = optimize_rows(&fixture, &batch_sql).await?;
    assert_eq!(retry.len(), 1);
    assert_eq!(retry[0].table, "t_broken");

    let healthy = optimize_rows(&fixture, "OPTIMIZE TABLE t_healthy REFRESH").await?;
    assert_eq!(healthy.len(), 1);
    assert_eq!(healthy[0].status, "CLEAN");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_refresh_builds_a_lost_index_file_again() -> anyhow::Result<()> {
    let (fixture, db) = setup_fixture().await?;
    for sql in [
        "CREATE TABLE t (id INT, body STRING) ROW_PER_BLOCK = 1",
        "INSERT INTO t SELECT number, concat('doc_', to_string(number)) FROM numbers(4)",
        "CREATE ASYNC INVERTED INDEX idx ON t(body)",
    ] {
        fixture.execute_command(sql).await?;
    }

    let r1 = &optimize_rows(&fixture, "OPTIMIZE TABLE t REFRESH LIMIT 3").await?[0];
    assert_eq!(
        (
            r1.components.as_str(),
            r1.refreshed_blocks,
            r1.status.as_str()
        ),
        ("index", 3, "PARTIAL_LIMIT")
    );
    let r2 = &optimize_rows(&fixture, "OPTIMIZE TABLE t REFRESH LIMIT 1").await?[0];
    assert_eq!(
        (
            r2.components.as_str(),
            r2.refreshed_blocks,
            r2.status.as_str()
        ),
        ("index", 1, "DONE")
    );

    let (_, table) = fuse_table(&fixture, &db, "t").await?;
    let segs = snapshot_segments(&table).await?;
    let block = segment_blocks(&table, &segs[0]).await?[3].clone();
    let index_loc = &block.inverted_index_metas.as_ref().unwrap()[0].location.0;
    table.get_operator().delete(index_loc).await?;

    let rebuilt = &optimize_rows(&fixture, "OPTIMIZE TABLE t REFRESH INDEX (idx)").await?[0];
    assert_eq!(
        (
            rebuilt.components.as_str(),
            rebuilt.refreshed_blocks,
            rebuilt.status.as_str()
        ),
        ("index", 1, "DONE")
    );
    let clean = &optimize_rows(&fixture, "OPTIMIZE TABLE t REFRESH INDEX (idx)").await?[0];
    assert_eq!(clean.status, "CLEAN");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_refresh_planning_stops_on_abort() -> anyhow::Result<()> {
    let (fixture, db) = setup_fixture().await?;
    for sql in [
        "CREATE TABLE t (id INT, body STRING)",
        "INSERT INTO t VALUES (1, 'alpha')",
        "CREATE ASYNC INVERTED INDEX idx ON t(body)",
    ] {
        fixture.execute_command(sql).await?;
    }
    let (ctx, table) = fuse_table(&fixture, &db, "t").await?;
    ctx.get_abort_notify().notify_waiters();
    let error = plan_unified_refresh(
        ctx,
        &table,
        &RefreshComponentFilter::All,
        RefreshPlanOptions::default(),
    )
    .await
    .err()
    .unwrap();
    assert_eq!(error.code(), ErrorCode::ABORTED_QUERY);
    Ok(())
}

/// Segment summary statistics prune non-matching segments before their block metas are decoded.
#[tokio::test(flavor = "multi_thread")]
async fn test_selection_does_not_decode_the_blocks_of_other_segments() -> anyhow::Result<()> {
    let (fixture, db) = setup_fixture().await?;
    fixture
        .execute_command("CREATE TABLE t (id INT, body STRING)")
        .await?;
    for id in 1..=3 {
        fixture
            .execute_command(&format!("INSERT INTO t VALUES ({id}, 'doc{id}')"))
            .await?;
    }
    fixture
        .execute_command("CREATE ASYNC INVERTED INDEX idx ON t(body)")
        .await?;

    let (ctx, fuse) = fuse_table(&fixture, &db, "t").await?;
    let table_arc: Arc<dyn Table> = ctx.get_table("default", &db, "t").await?;
    let operator = fuse.get_operator();
    let oldest_seg_path = snapshot_segments(&fuse).await?.pop().unwrap().0;
    let intact = operator.read(&oldest_seg_path).await?.to_vec();
    let metas = CompactSegmentInfo::from_reader(intact.as_slice())?
        .raw_block_metas
        .bytes;
    let offset = intact
        .windows(metas.len())
        .position(|w| w == &*metas)
        .unwrap();
    let mut corrupted = intact.clone();
    corrupted[offset..offset + metas.len()].fill(0xFF);
    assert!(
        CompactSegmentInfo::from_reader(corrupted.as_slice())?
            .block_metas()
            .is_err()
    );
    operator.write(&oldest_seg_path, corrupted).await?;
    FuseCaches::instance().segments.evict(&oldest_seg_path);

    let push_down = PushDownInfo {
        filters: Some(parse_to_filters(ctx.clone(), table_arc, "id = 3")?),
        ..Default::default()
    };
    let plan = plan_unified_refresh(
        ctx,
        &fuse,
        &RefreshComponentFilter::All,
        RefreshPlanOptions {
            push_down: Some(push_down),
            ..Default::default()
        },
    )
    .await?
    .plan
    .unwrap();
    assert_eq!(plan.parts.len(), 1);
    Ok(())
}

/// Legacy segments serialized before `SpatialStatistics::is_valid` existed deserialize with
/// `is_valid == false` and must still be indexed rather than mistaken for empty geometry blocks.
#[tokio::test(flavor = "multi_thread")]
async fn test_refresh_indexes_blocks_with_legacy_spatial_statistics() -> anyhow::Result<()> {
    let (fixture, db) = setup_fixture().await?;
    for sql in [
        "CREATE TABLE t (id INT, g GEOMETRY NULL)",
        "INSERT INTO t VALUES (1, to_geometry('POINT(0 0)'))",
        "CREATE ASYNC SPATIAL INDEX idx ON t(g)",
    ] {
        fixture.execute_command(sql).await?;
    }

    let (_, fuse) = fuse_table(&fixture, &db, "t").await?;
    let operator = fuse.get_operator();
    let location = snapshot_segments(&fuse).await?.remove(0);
    let segment: SegmentInfo = SegmentInfoReader::new(operator.clone(), fuse.schema())
        .read(&location, &CachePolicy::BYPASS)
        .await?
        .try_into()?;
    let strip_valid = |json: String| {
        json.replace(",\"has_empty_rect\":false,\"is_valid\":true", "")
            .into_bytes()
    };
    let blocks = strip_valid(serde_json::to_string(&segment.blocks)?);
    let summary = strip_valid(serde_json::to_string(&segment.summary)?);
    let mut bytes = Vec::from(SegmentInfo::VERSION.to_le_bytes());
    bytes.extend([MetaEncoding::Json as u8, MetaCompression::None as u8]);
    bytes.extend((blocks.len() as u64).to_le_bytes());
    bytes.extend((summary.len() as u64).to_le_bytes());
    bytes.extend(blocks);
    bytes.extend(summary);
    operator.write(&location.0, bytes).await?;
    FuseCaches::instance().segments.evict(&location.0);

    let spatial_stat = |block: &BlockMeta| {
        block
            .spatial_stats
            .as_ref()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .clone()
    };
    let legacy_block = segment_blocks(&fuse, &location).await?.remove(0);
    assert_eq!(spatial_stat(&legacy_block), SpatialStatistics::default());

    let row = &optimize_rows(&fixture, "OPTIMIZE TABLE t REFRESH").await?[0];
    assert_eq!(
        (
            row.components.as_str(),
            row.refreshed_blocks,
            row.status.as_str()
        ),
        ("index", 1, "DONE")
    );
    let (_, refreshed_fuse) = fuse_table(&fixture, &db, "t").await?;
    let refreshed_segs = snapshot_segments(&refreshed_fuse).await?;
    let refreshed_block = segment_blocks(&refreshed_fuse, &refreshed_segs[0])
        .await?
        .remove(0);
    assert!(
        refreshed_block.spatial_index_location.is_some() && spatial_stat(&refreshed_block).is_valid
    );
    Ok(())
}

/// When an `OPTIMIZE TABLES REFRESH LIMIT N` target commits an early bounded round and fails on
/// a later round, its `FAILED` report preserves the committed block count and deducts those blocks
/// from the batch-wide `LIMIT` before continuing to subsequent tables.
#[tokio::test(flavor = "multi_thread")]
async fn test_batch_failure_preserves_committed_progress_and_respects_limit() -> anyhow::Result<()>
{
    let (fixture, db) = setup_fixture().await?;
    for sql in [
        "CREATE TABLE a_partial_fail (id INT NOT NULL, body STRING NOT NULL) ROW_PER_BLOCK = 1 BLOCK_PER_SEGMENT = 1",
        "INSERT INTO a_partial_fail VALUES (1, 'old_corrupt')",
        "INSERT INTO a_partial_fail VALUES (2, 'mid_ok')",
        "INSERT INTO a_partial_fail VALUES (3, 'new_ok')",
        "CREATE ASYNC INVERTED INDEX inv_fail ON a_partial_fail(body)",
        "CREATE TABLE b_next (id INT NOT NULL, body STRING NOT NULL) ROW_PER_BLOCK = 1 BLOCK_PER_SEGMENT = 1",
        "INSERT INTO b_next VALUES (1, 'padding_for_larger_size_row_1_xxxxxxxxxxxxxxxxxxxx')",
        "INSERT INTO b_next VALUES (2, 'padding_for_larger_size_row_2_xxxxxxxxxxxxxxxxxxxx')",
        "INSERT INTO b_next VALUES (3, 'padding_for_larger_size_row_3_xxxxxxxxxxxxxxxxxxxx')",
        "CREATE ASYNC INVERTED INDEX inv_next ON b_next(body)",
    ] {
        fixture.execute_command(sql).await?;
    }

    let (_, fail_fuse) = fuse_table(&fixture, &db, "a_partial_fail").await?;
    let fail_segs = snapshot_segments(&fail_fuse).await?;
    assert_eq!(fail_segs.len(), 3);
    let oldest_block = segment_blocks(&fail_fuse, &fail_segs[2]).await?.remove(0);
    fail_fuse
        .get_operator()
        .delete(&oldest_block.location.0)
        .await?;

    fixture
        .execute_command("SET compact_max_block_selection = 2")
        .await?;
    let rows = optimize_rows(
        &fixture,
        &format!("OPTIMIZE TABLES FROM {db} REFRESH LIMIT 3"),
    )
    .await?;
    fixture
        .execute_command("UNSET compact_max_block_selection")
        .await?;

    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(
        (
            rows[0].table.as_str(),
            rows[0].status.as_str(),
            rows[0].refreshed_blocks
        ),
        ("a_partial_fail", "FAILED", 2)
    );
    assert!(rows[0].error.is_some());
    assert_eq!(
        (
            rows[1].table.as_str(),
            rows[1].status.as_str(),
            rows[1].refreshed_blocks
        ),
        ("b_next", "PARTIAL_LIMIT", 1)
    );
    assert!(rows[1].error.is_none());
    Ok(())
}

/// Vector index blocks below `vector_index_build_threshold` inspect as `Clean`, and lowering
/// `vector_index_build_threshold` alters the handler's `hash_config` digest so `OPTIMIZE TABLES`
/// re-discovers the table instead of skipping it from `RefreshCleanLedger`.
#[tokio::test(flavor = "multi_thread")]
async fn test_vector_threshold_clean_state_and_ledger_config_digest() -> anyhow::Result<()> {
    let (fixture, db) = setup_fixture().await?;
    for sql in [
        "SET vector_index_build_threshold = 1000",
        "CREATE TABLE t_vec (id INT NOT NULL, emb VECTOR(4) NOT NULL)",
        "INSERT INTO t_vec VALUES (1, [1.0, 0.0, 0.0, 0.0]::VECTOR(4)), (2, [0.0, 1.0, 0.0, 0.0]::VECTOR(4))",
        "CREATE ASYNC VECTOR INDEX v_idx ON t_vec(emb) distance = 'l2'",
    ] {
        fixture.execute_command(sql).await?;
    }

    let below = &optimize_rows(&fixture, "OPTIMIZE TABLE t_vec REFRESH").await?[0];
    assert_eq!(
        (below.status.as_str(), below.refreshed_blocks),
        ("CLEAN", 0)
    );

    let batch_sql = format!("OPTIMIZE TABLES FROM {db} REFRESH");
    assert!(optimize_rows(&fixture, &batch_sql).await?.is_empty());

    let (_, before_fuse) = fuse_table(&fixture, &db, "t_vec").await?;
    let before_segs = snapshot_segments(&before_fuse).await?;
    assert!(
        segment_blocks(&before_fuse, &before_segs[0]).await?[0]
            .vector_index_size
            .is_none()
    );

    fixture
        .execute_command("SET vector_index_build_threshold = 0")
        .await?;
    let built = optimize_rows(&fixture, &batch_sql).await?;
    fixture
        .execute_command("UNSET vector_index_build_threshold")
        .await?;

    assert_eq!(built.len(), 1);
    assert_eq!(
        (
            built[0].table.as_str(),
            built[0].components.as_str(),
            built[0].refreshed_blocks,
            built[0].status.as_str(),
        ),
        ("t_vec", "index", 1, "DONE")
    );
    assert!(optimize_rows(&fixture, &batch_sql).await?.is_empty());

    let (_, after_fuse) = fuse_table(&fixture, &db, "t_vec").await?;
    let after_segs = snapshot_segments(&after_fuse).await?;
    assert!(
        segment_blocks(&after_fuse, &after_segs[0]).await?[0]
            .vector_index_size
            .is_some()
    );
    Ok(())
}
