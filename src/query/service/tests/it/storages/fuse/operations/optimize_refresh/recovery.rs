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

use databend_common_catalog::plan::PushDownInfo;
use databend_common_exception::ErrorCode;
use databend_common_sql::parse_to_filters;
use databend_common_storages_fuse::io::FuseCaches;
use databend_common_storages_fuse::io::SegmentInfoReader;
use databend_query::sessions::TableContextQueryState;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::Reader;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::CompactSegmentInfo;
use databend_storages_common_table_meta::meta::MetaCompression;
use databend_storages_common_table_meta::meta::MetaEncoding;
use databend_storages_common_table_meta::meta::SegmentInfo;
use databend_storages_common_table_meta::meta::SpatialStatistics;
use databend_storages_common_table_meta::meta::Versioned;

use super::Env;
use super::Result;
use super::blocks_of;
use super::fuse;
use super::plan_all;
use super::segments;

#[tokio::test(flavor = "multi_thread")]
async fn test_optimize_reports_each_action() -> Result {
    let env = Env::setup().await?;
    env.run(&["CREATE TABLE t (id INT, body STRING) CLUSTER BY (id) ROW_PER_BLOCK = 1000"])
        .await?;
    // Two full blocks that overlap, two small ones that are merged into one of them, and a full
    // one that only the refresh touches.
    for (rows, first) in [(1000, 0), (1000, 0), (100, 3000), (100, 4000), (1000, 9000)] {
        env.run(&[&format!(
            "INSERT INTO t SELECT number + {first}, concat('w', to_string(number)) FROM numbers({rows})"
        )])
        .await?;
    }
    env.run(&["CREATE ASYNC INVERTED INDEX idx ON t(body)"])
        .await?;

    let rows = env.rows("OPTIMIZE TABLE t").await?;
    let actions: Vec<_> = rows
        .iter()
        .map(|row| (row.action.as_str(), row.status.as_str(), row.blocks))
        .collect();
    assert_eq!(actions, [
        ("COMPACT", "DONE", (5, 3)),
        ("RECLUSTER", "DONE", (3, 3)),
        ("REFRESH", "DONE", (3, 3)),
    ]);
    assert_eq!(rows[2].refreshed_blocks, 1);
    assert!(
        rows.iter()
            .all(|row| row.read_bytes > 0 && row.written_bytes > 0)
    );

    let rows = env.rows("OPTIMIZE TABLE t").await?;
    assert_eq!(rows.len(), 3);
    assert!(rows.iter().all(|row| row.status == "CLEAN"), "{rows:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_batch_reports_a_failed_table_and_refreshes_the_others() -> Result {
    let env = Env::setup().await?;
    env.run(&[
        "CREATE TABLE t_broken (id INT, body STRING)",
        "INSERT INTO t_broken VALUES (1, 'alpha')",
        "CREATE ASYNC INVERTED INDEX idx_broken ON t_broken(body)",
        "CREATE TABLE t_healthy (id INT, body STRING, v VARIANT) ENABLE_VIRTUAL_COLUMN = TRUE",
        "INSERT INTO t_healthy VALUES (1, 'beta', '{\"k\": 42}')",
        "CREATE ASYNC INVERTED INDEX idx_healthy ON t_healthy(body)",
    ])
    .await?;
    let (_, broken) = env.table("t_broken").await?;
    let block = env.first_block("t_broken").await?;
    fuse(&broken)
        .get_operator()
        .delete(&block.location.0)
        .await?;

    let batch = format!("OPTIMIZE TABLES FROM {} REFRESH", env.database);
    let mut rows = env.rows(&batch).await?;
    rows.sort_by(|a, b| a.table.cmp(&b.table));
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].summary(), ("t_broken", "-", 0, "FAILED"));
    assert!(rows[0].error.is_some());
    assert_eq!(rows[1].summary(), ("t_healthy", "index+virtual", 1, "DONE"));
    assert!(rows[1].error.is_none());
    assert!(rows[1].read_bytes > 0 && rows[1].written_bytes > 0);

    // Only the failed table is tried again.
    let row = env.row(&batch).await?;
    assert_eq!(row.table, "t_broken");
    let row = env.row("OPTIMIZE TABLE t_healthy REFRESH").await?;
    assert_eq!(row.summary(), ("t_healthy", "-", 0, "CLEAN"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_refresh_builds_a_lost_index_file_again() -> Result {
    let env = Env::setup().await?;
    env.run(&[
        "CREATE TABLE t (id INT, body STRING) ROW_PER_BLOCK = 1",
        "INSERT INTO t SELECT number, concat('doc_', to_string(number)) FROM numbers(4)",
        "CREATE ASYNC INVERTED INDEX idx ON t(body)",
    ])
    .await?;
    assert_eq!(
        env.row("OPTIMIZE TABLE t REFRESH LIMIT 3").await?.summary(),
        ("t", "index", 3, "PARTIAL_LIMIT")
    );
    assert_eq!(
        env.row("OPTIMIZE TABLE t REFRESH LIMIT 1").await?.summary(),
        ("t", "index", 1, "DONE")
    );

    let (_, table) = env.table("t").await?;
    let table = fuse(&table);
    let block = blocks_of(table, &segments(table).await?[0]).await?[3].clone();
    let index = &block.inverted_index_metas.as_ref().unwrap()[0].location.0;
    table.get_operator().delete(index).await?;
    assert_eq!(
        env.row("OPTIMIZE TABLE t REFRESH INDEX (idx)")
            .await?
            .summary(),
        ("t", "index", 1, "DONE")
    );
    assert_eq!(
        env.row("OPTIMIZE TABLE t REFRESH INDEX (idx)")
            .await?
            .summary(),
        ("t", "-", 0, "CLEAN")
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_refresh_planning_stops_on_abort() -> Result {
    let env = Env::setup().await?;
    env.run(&[
        "CREATE TABLE t (id INT, body STRING)",
        "INSERT INTO t VALUES (1, 'alpha')",
        "CREATE ASYNC INVERTED INDEX idx ON t(body)",
    ])
    .await?;
    let (ctx, table) = env.table("t").await?;
    ctx.get_abort_notify().notify_waiters();
    let error = plan_all(ctx, fuse(&table), None).await.err().unwrap();
    assert_eq!(error.code(), ErrorCode::ABORTED_QUERY);
    Ok(())
}

/// The statistics in the header of a segment rule it out before its blocks are decoded.
#[tokio::test(flavor = "multi_thread")]
async fn test_selection_does_not_decode_the_blocks_of_other_segments() -> Result {
    let env = Env::setup().await?;
    env.run(&["CREATE TABLE t (id INT, body STRING)"]).await?;
    for id in 1..=3 {
        env.run(&[&format!("INSERT INTO t VALUES ({id}, 'doc{id}')")])
            .await?;
    }
    env.run(&["CREATE ASYNC INVERTED INDEX idx ON t(body)"])
        .await?;
    let (ctx, table) = env.table("t").await?;
    let operator = fuse(&table).get_operator();
    // The newest segment comes first, so the last one holds the row of ID 1.
    let path = segments(fuse(&table)).await?.pop().unwrap().0;
    let intact = operator.read(&path).await?.to_vec();
    let metas = CompactSegmentInfo::from_reader(intact.as_slice())?
        .raw_block_metas
        .bytes;
    let offset = intact
        .windows(metas.len())
        .position(|window| window == &*metas)
        .unwrap();
    let mut corrupted = intact.clone();
    corrupted[offset..offset + metas.len()].fill(0xFF);
    assert!(
        CompactSegmentInfo::from_reader(corrupted.as_slice())?
            .block_metas()
            .is_err()
    );
    operator.write(&path, corrupted).await?;
    FuseCaches::instance().segments.evict(&path);

    let push_down = PushDownInfo {
        filters: Some(parse_to_filters(ctx.clone(), table.clone(), "id = 3")?),
        ..Default::default()
    };
    let plan = plan_all(ctx, fuse(&table), Some(push_down)).await?.unwrap();
    assert_eq!(plan.parts.len(), 1);
    Ok(())
}

/// Segments written before the statistics had `is_valid` read as all-zero bounds, which must
/// not pass for a block that has nothing to index.
#[tokio::test(flavor = "multi_thread")]
async fn test_refresh_indexes_blocks_with_legacy_spatial_statistics() -> Result {
    let env = Env::setup().await?;
    env.run(&[
        "CREATE TABLE t (id INT, g GEOMETRY NULL)",
        "INSERT INTO t VALUES (1, to_geometry('POINT(0 0)'))",
        "CREATE ASYNC SPATIAL INDEX idx ON t(g)",
    ])
    .await?;
    let (_, table) = env.table("t").await?;
    let operator = fuse(&table).get_operator();
    let location = segments(fuse(&table)).await?.remove(0);
    let segment: SegmentInfo = SegmentInfoReader::new(operator.clone(), table.schema())
        .read(&location, &CachePolicy::BYPASS)
        .await?
        .try_into()?;
    let to_legacy_json = |json: String| {
        json.replace(",\"has_empty_rect\":false,\"is_valid\":true", "")
            .into_bytes()
    };
    let blocks = to_legacy_json(serde_json::to_string(&segment.blocks)?);
    let summary = to_legacy_json(serde_json::to_string(&segment.summary)?);
    let mut bytes = Vec::from(SegmentInfo::VERSION.to_le_bytes());
    bytes.extend([MetaEncoding::Json as u8, MetaCompression::None as u8]);
    bytes.extend((blocks.len() as u64).to_le_bytes());
    bytes.extend((summary.len() as u64).to_le_bytes());
    bytes.extend(blocks);
    bytes.extend(summary);
    operator.write(&location.0, bytes).await?;
    FuseCaches::instance().segments.evict(&location.0);

    let statistics = |block: &BlockMeta| {
        block
            .spatial_stats
            .as_ref()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .clone()
    };
    let block = blocks_of(fuse(&table), &location).await?.remove(0);
    assert_eq!(statistics(&block), SpatialStatistics::default());

    assert_eq!(
        env.row("OPTIMIZE TABLE t REFRESH").await?.summary(),
        ("t", "index", 1, "DONE")
    );
    let block = env.first_block("t").await?;
    assert!(block.spatial_index_location.is_some() && statistics(&block).is_valid);
    Ok(())
}

/// When an `OPTIMIZE TABLES REFRESH LIMIT N` target commits an early bounded round and fails on
/// a later round, its `FAILED` report preserves the committed block count and deducts those blocks
/// from the batch-wide `LIMIT` before continuing to subsequent tables.
#[tokio::test(flavor = "multi_thread")]
async fn test_batch_failure_preserves_committed_progress_and_respects_limit() -> Result {
    let env = Env::setup().await?;
    env.run(&[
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
    ])
    .await?;

    // Delete the oldest segment's data block (last in newest-first snapshot order) so round 1
    // refreshes and commits the 2 newer blocks cleanly, then round 2 fails reading the 3rd block.
    let (_, fail_tbl) = env.table("a_partial_fail").await?;
    let fail_segs = segments(fuse(&fail_tbl)).await?;
    assert_eq!(fail_segs.len(), 3);
    let oldest_block = blocks_of(fuse(&fail_tbl), &fail_segs[2]).await?.remove(0);
    fuse(&fail_tbl)
        .get_operator()
        .delete(&oldest_block.location.0)
        .await?;

    env.run(&["SET compact_max_block_selection = 2"]).await?;
    let rows = env
        .rows(&format!(
            "OPTIMIZE TABLES FROM {} REFRESH LIMIT 3",
            env.database
        ))
        .await?;
    env.run(&["UNSET compact_max_block_selection"]).await?;

    assert_eq!(rows.len(), 2, "{rows:?}");
    assert_eq!(rows[0].table, "a_partial_fail");
    assert_eq!(rows[0].status, "FAILED");
    assert_eq!(rows[0].refreshed_blocks, 2);
    assert!(rows[0].error.is_some());

    assert_eq!(rows[1].table, "b_next");
    assert_eq!(rows[1].status, "PARTIAL_LIMIT");
    assert_eq!(rows[1].refreshed_blocks, 1);
    assert!(rows[1].error.is_none());
    Ok(())
}
