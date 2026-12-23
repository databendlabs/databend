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

//! Automatic maintenance of the hidden table of a SECONDARY index after REFRESH INDEX:
//! rewrites of the table drop the index rows of blocks the directory no longer covers.

use std::sync::Arc;

use databend_common_catalog::table::Table;
use databend_common_exception::Result;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::FuseCaches;
use databend_common_storages_fuse::io::TableMetaLocationGenerator;
use databend_common_storages_fuse::io::snapshot_history;
use databend_common_storages_fuse::secondary_index::bind_index_table;
use databend_query::sessions::TableContextTableAccess;
use databend_query::test_kits::TestFixture;
use databend_storages_common_table_meta::meta::TableSnapshot;
use futures::TryStreamExt;

/// `default.t` with index `idx_b` on `b`, refreshed after each of `blocks` inserts, so the
/// hidden table has a block for each, of the 3 keys `1`, `100 + k`, `NULL` of insert `k`:
/// the blocks overlap in their key ranges. Maintenance is off until the caller sets the
/// threshold.
async fn indexed_blocks(blocks: i32) -> Result<TestFixture> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let settings = fixture.default_session().get_settings();
    settings.set_setting("enable_compact_after_write".to_string(), "1".to_string())?;
    settings.set_auto_compaction_imperfect_blocks_threshold(0)?;
    fixture
        .execute_command("CREATE TABLE default.t (a INT, b INT)")
        .await?;
    fixture
        .execute_command("CREATE INDEX idx_b ON default.t (b)")
        .await?;
    for k in 1..=blocks {
        fixture
            .execute_command(&format!(
                "INSERT INTO default.t VALUES ({k}, 1), ({k}, 1), ({k}, {}), ({k}, NULL)",
                100 + k
            ))
            .await?;
        fixture
            .execute_command("REFRESH INDEX idx_b ON default.t")
            .await?;
    }
    assert_eq!(
        index_snapshot(&fixture).await?.summary.block_count,
        blocks as u64
    );
    Ok(fixture)
}

async fn index_table(fixture: &TestFixture) -> Result<Arc<dyn Table>> {
    let ctx = fixture.new_query_ctx().await?;
    let base = ctx.get_table("default", "default", "t").await?;
    let base = FuseTable::try_from_table(base.as_ref())?;
    let index = &base.get_table_info().meta.indexes["idx_b"];
    bind_index_table(ctx.as_ref(), base, index).await
}

async fn index_snapshot(fixture: &TestFixture) -> Result<Arc<TableSnapshot>> {
    let table = index_table(fixture).await?;
    Ok(FuseTable::try_from_table(table.as_ref())?
        .read_table_snapshot()
        .await?
        .unwrap())
}

/// A refresh that only removes deleted blocks from the directory still commits, and the
/// compaction it triggers drops their index rows, keeping duplicates of other blocks.
#[tokio::test(flavor = "multi_thread")]
async fn test_compact_after_refresh_drops_stale_index_rows() -> anyhow::Result<()> {
    let fixture = indexed_blocks(4).await?;
    assert_eq!(index_snapshot(&fixture).await?.summary.row_count, 12);
    fixture
        .execute_command("DELETE FROM default.t WHERE a <= 2")
        .await?;

    let settings = fixture.default_session().get_settings();
    settings.set_auto_compaction_imperfect_blocks_threshold(3)?;
    let refresh = "REFRESH INDEX idx_b ON default.t";
    fixture.execute_command(refresh).await?;
    let snapshot = index_snapshot(&fixture).await?;
    assert_eq!(snapshot.summary.block_count, 1);
    assert_eq!(snapshot.summary.row_count, 6);
    // A no-op refresh must not publish another snapshot.
    fixture.execute_command(refresh).await?;
    assert_eq!(
        index_snapshot(&fixture).await?.snapshot_id,
        snapshot.snapshot_id
    );
    Ok(())
}

/// Once the base table has no block, the compaction writes no block, and still removes the
/// blocks it read.
#[tokio::test(flavor = "multi_thread")]
async fn test_compact_after_refresh_drops_all_stale_index_rows() -> anyhow::Result<()> {
    let fixture = indexed_blocks(2).await?;
    fixture.execute_command("DELETE FROM default.t").await?;

    let settings = fixture.default_session().get_settings();
    settings.set_auto_compaction_imperfect_blocks_threshold(2)?;
    let original = index_snapshot(&fixture).await?;
    let refresh = "REFRESH INDEX idx_b ON default.t";
    fixture.execute_command("BEGIN").await?;
    fixture.execute_command(refresh).await?;
    let buffered = index_snapshot(&fixture).await?;
    assert_ne!(buffered.snapshot_id, original.snapshot_id);
    assert_eq!(buffered.summary.row_count, 6);
    fixture.execute_command("ROLLBACK").await?;
    assert_eq!(
        index_snapshot(&fixture).await?.snapshot_id,
        original.snapshot_id
    );

    fixture.execute_command("BEGIN").await?;
    fixture.execute_command(refresh).await?;
    fixture.execute_command("COMMIT").await?;
    let snapshot = index_snapshot(&fixture).await?;
    assert!(snapshot.segments.is_empty());
    assert_eq!(snapshot.summary.row_count, 0);
    assert!(snapshot.block_directory.is_some());

    fixture
        .execute_command("INSERT INTO default.t VALUES (9, 1)")
        .await?;
    fixture.execute_command(refresh).await?;
    assert_eq!(index_snapshot(&fixture).await?.summary.row_count, 1);
    Ok(())
}

/// Only the newest blocks fit in the auto-compact budget. Recluster then rewrites
/// the overlapping blocks left behind, including a stale one.
#[tokio::test(flavor = "multi_thread")]
async fn test_recluster_after_compact_drops_stale_index_rows() -> anyhow::Result<()> {
    // Leave enough overlapping blocks to exceed depth four after the first compaction.
    let fixture = indexed_blocks(10).await?;
    fixture
        .execute_command("DELETE FROM default.t WHERE a = 1")
        .await?;
    let before = index_snapshot(&fixture).await?;
    fixture
        .default_session()
        .get_settings()
        .set_auto_compaction_imperfect_blocks_threshold(1)?;
    fixture
        .execute_command("REFRESH INDEX idx_b ON default.t")
        .await?;

    let hidden = index_table(&fixture).await?;
    let table = FuseTable::try_from_table(hidden.as_ref())?;
    let location = table.snapshot_loc().unwrap();
    let version = TableMetaLocationGenerator::snapshot_version(&location);
    let history: Vec<_> = snapshot_history(
        &FuseCaches::instance().snapshots,
        table.get_operator(),
        location,
        version,
        table.meta_location_generator().clone(),
    )
    .try_collect()
    .await?;
    // Zone map publication can add a snapshot without changing the data segments.
    let mut history = history
        .into_iter()
        .map(|(snapshot, _)| snapshot)
        .collect::<Vec<_>>();
    history.dedup_by(|a, b| a.segments == b.segments && a.block_directory == b.block_directory);
    let recluster = &history[0];
    let compact = &history[1];
    let refresh = &history[2];
    assert_eq!(history[3].snapshot_id, before.snapshot_id);
    assert!(compact.summary.block_count < refresh.summary.block_count);
    assert_eq!(compact.summary.row_count, 30);
    assert_eq!(recluster.summary.row_count, 27);
    assert_eq!(compact.block_directory, refresh.block_directory);
    assert_eq!(recluster.block_directory, refresh.block_directory);
    Ok(())
}
