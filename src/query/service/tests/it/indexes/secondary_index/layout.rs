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

//! Layout of the hidden table of a SECONDARY index: REFRESH INDEX writes full blocks whose
//! `index_key` ranges do not overlap, and the maintenance after a refresh whose rows overlap
//! the rows already indexed reclusters them, though no block is imperfect.

use std::collections::HashMap;
use std::sync::Arc;

use databend_common_catalog::table::Table;
use databend_common_exception::Result;
use databend_common_expression::Scalar;
use databend_common_meta_app::schema::UpsertTableOptionReq;
use databend_common_storages_fuse::FUSE_OPT_KEY_ROW_PER_BLOCK;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::FuseCaches;
use databend_common_storages_fuse::io::SegmentsIO;
use databend_common_storages_fuse::io::TableMetaLocationGenerator;
use databend_common_storages_fuse::io::snapshot_history;
use databend_common_storages_fuse::secondary_index::bind_index_table;
use databend_meta_client::types::MatchSeq;
use databend_query::sessions::TableContextTableAccess;
use databend_query::test_kits::TestFixture;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::SegmentInfo;
use databend_storages_common_table_meta::meta::TableSnapshot;
use futures::TryStreamExt;

/// Rows of a block of the hidden table in these tests.
const ROWS_PER_BLOCK: &str = "8";
/// Base blocks each insert round adds, and the keys of each.
const BLOCKS_PER_ROUND: i32 = 4;
const KEYS_PER_BLOCK: i32 = 10;

/// How the tests write key `n` of column `b`.
#[derive(Clone, Copy)]
enum Key {
    Int,
    /// A string whose prefix, all a string cluster key keeps, tells keys apart.
    String,
}

impl Key {
    fn column_type(self) -> &'static str {
        match self {
            Key::Int => "INT",
            Key::String => "VARCHAR",
        }
    }

    fn literal(self, n: i32) -> String {
        match self {
            Key::Int => n.to_string(),
            Key::String => format!("'{n:04}-index-key'"),
        }
    }
}

/// `default.t` with index `idx_b` on `b` of keys `key`, whose hidden table writes blocks of
/// [`ROWS_PER_BLOCK`] rows, so that the blocks of a refresh are full. Maintenance after a
/// write only follows overlap: the threshold of imperfect blocks is out of reach.
async fn indexed_table(key: Key) -> Result<TestFixture> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let settings = fixture.default_session().get_settings();
    settings.set_setting("enable_compact_after_write".to_string(), "1".to_string())?;
    settings.set_auto_compaction_imperfect_blocks_threshold(1000)?;
    fixture
        .execute_command(&format!(
            "CREATE TABLE default.t (a INT, b {})",
            key.column_type()
        ))
        .await?;
    fixture
        .execute_command("CREATE INDEX idx_b ON default.t (b)")
        .await?;

    let hidden = index_table(&fixture).await?;
    let ctx = fixture.new_query_ctx().await?;
    let catalog = ctx.get_catalog("default").await?;
    let req = UpsertTableOptionReq {
        table_id: hidden.get_id(),
        seq: MatchSeq::Exact(hidden.get_table_info().ident.seq),
        options: HashMap::from([(
            FUSE_OPT_KEY_ROW_PER_BLOCK.to_string(),
            Some(ROWS_PER_BLOCK.to_string()),
        )]),
    };
    catalog
        .upsert_table_option(&ctx.get_tenant(), "default", req)
        .await?;
    Ok(fixture)
}

/// Inserts round `round` of [`BLOCKS_PER_ROUND`] base blocks, `a` telling them apart. With
/// `interleaved`, the keys of every block of every round of `rounds` spread over one range;
/// otherwise the keys of a round are above those of the rounds before.
async fn insert_round(
    fixture: &TestFixture,
    key: Key,
    round: i32,
    rounds: i32,
    interleaved: bool,
) -> Result<()> {
    for block in 0..BLOCKS_PER_ROUND {
        let a = round * BLOCKS_PER_ROUND + block;
        let values = (0..KEYS_PER_BLOCK)
            .map(|i| {
                let b = match interleaved {
                    true => (i * rounds + round) * BLOCKS_PER_ROUND + block,
                    false => (round * KEYS_PER_BLOCK + i) * BLOCKS_PER_ROUND + block,
                };
                format!("({a}, {})", key.literal(b))
            })
            .collect::<Vec<_>>()
            .join(", ");
        fixture
            .execute_command(&format!("INSERT INTO default.t VALUES {values}"))
            .await?;
    }
    Ok(())
}

async fn refresh(fixture: &TestFixture) -> Result<()> {
    fixture
        .execute_command("REFRESH INDEX idx_b ON default.t")
        .await
}

async fn index_table(fixture: &TestFixture) -> Result<Arc<dyn Table>> {
    let ctx = fixture.new_query_ctx().await?;
    let base = ctx.get_table("default", "default", "t").await?;
    let base = FuseTable::try_from_table(base.as_ref())?;
    let index = &base.get_table_info().meta.indexes["idx_b"];
    bind_index_table(ctx.as_ref(), base, index).await
}

/// The snapshots of the hidden table, newest first.
async fn index_history(fixture: &TestFixture) -> Result<Vec<Arc<TableSnapshot>>> {
    let hidden = index_table(fixture).await?;
    let table = FuseTable::try_from_table(hidden.as_ref())?;
    let Some(location) = table.snapshot_loc() else {
        return Ok(Vec::new());
    };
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
    Ok(history.into_iter().map(|(snapshot, _)| snapshot).collect())
}

async fn index_blocks(fixture: &TestFixture) -> Result<Vec<Arc<BlockMeta>>> {
    let ctx = fixture.new_query_ctx().await?;
    let hidden = index_table(fixture).await?;
    let table = FuseTable::try_from_table(hidden.as_ref())?;
    let snapshot = table.read_table_snapshot().await?.unwrap();
    let segments = SegmentsIO::create(ctx, table.get_operator(), table.schema())
        .read_segments::<SegmentInfo>(&snapshot.segments, CachePolicy::READ_ONLY)
        .await?;
    let mut blocks = Vec::new();
    for segment in segments {
        blocks.extend(segment?.blocks);
    }
    Ok(blocks)
}

/// The `index_key` range of each block, by its cluster statistics, sorted.
fn key_ranges(blocks: &[Arc<BlockMeta>]) -> Vec<(Scalar, Scalar)> {
    let mut ranges = blocks
        .iter()
        .map(|block| {
            let stats = block.cluster_stats.as_ref().expect("cluster statistics");
            (stats.min[0].clone(), stats.max[0].clone())
        })
        .collect::<Vec<_>>();
    ranges.sort();
    ranges
}

/// The most blocks whose ranges hold one key.
fn max_depth(ranges: &[(Scalar, Scalar)]) -> usize {
    ranges
        .iter()
        .map(|(point, _)| {
            ranges
                .iter()
                .filter(|(min, max)| min <= point && point <= max)
                .count()
        })
        .max()
        .unwrap_or(0)
}

/// The `index_key` range of each block, by its column statistics, sorted.
fn column_ranges(blocks: &[Arc<BlockMeta>]) -> Vec<(Scalar, Scalar)> {
    let mut ranges = blocks
        .iter()
        .map(|block| {
            let stats = &block.col_stats[&0];
            (stats.min().clone(), stats.max().clone())
        })
        .collect::<Vec<_>>();
    ranges.sort();
    ranges
}

/// The values of `a` of the rows of `default.t` with `b` the key `n`.
async fn lookup(fixture: &TestFixture, key: Key, n: i32) -> Result<Vec<String>> {
    let blocks = fixture
        .execute_query(&format!(
            "SELECT a FROM default.t WHERE b = {} ORDER BY a",
            key.literal(n)
        ))
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let mut values = Vec::new();
    for block in blocks {
        let entry = block.get_by_offset(0);
        values.extend((0..block.num_rows()).map(|row| entry.index(row).unwrap().to_string()));
    }
    Ok(values)
}

/// The index rows of base blocks whose keys interleave come out as full blocks of
/// consecutive key ranges, and a refresh into an empty hidden table needs no maintenance.
async fn refresh_writes_blocks_of_disjoint_key_ranges(key: Key) -> anyhow::Result<()> {
    let fixture = indexed_table(key).await?;
    insert_round(&fixture, key, 0, 1, true).await?;
    let before = index_history(&fixture).await?.len();
    refresh(&fixture).await?;

    let history = index_history(&fixture).await?;
    assert_eq!(
        history.len(),
        before + 1,
        "no maintenance after a single run"
    );
    let summary = &history[0].summary;
    assert_eq!(
        summary.row_count,
        (BLOCKS_PER_ROUND * KEYS_PER_BLOCK) as u64
    );
    assert_eq!(summary.block_count, 5);
    assert_eq!(summary.perfect_block_count, 5);

    let blocks = index_blocks(&fixture).await?;
    assert!(blocks.iter().all(|block| block.row_count == 8));
    for ranges in [key_ranges(&blocks), column_ranges(&blocks)] {
        for pair in ranges.windows(2) {
            assert!(pair[0].1 < pair[1].0, "overlapping blocks: {ranges:?}");
        }
    }
    assert_eq!(lookup(&fixture, key, 13).await?, vec!["1"]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_refresh_writes_blocks_of_disjoint_int_ranges() -> anyhow::Result<()> {
    refresh_writes_blocks_of_disjoint_key_ranges(Key::Int).await
}

/// A string cluster key keeps a prefix of `index_key`, which the hidden table evaluates as
/// it writes.
#[tokio::test(flavor = "multi_thread")]
async fn test_refresh_writes_blocks_of_disjoint_string_ranges() -> anyhow::Result<()> {
    refresh_writes_blocks_of_disjoint_key_ranges(Key::String).await
}

/// Each refresh adds a sorted run of full blocks over the key range of the runs before. Two
/// runs are within the recluster depth of the hidden table; the third run is reclustered,
/// and the recluster drops the index rows of a deleted block.
#[tokio::test(flavor = "multi_thread")]
async fn test_overlapping_refreshes_are_reclustered() -> anyhow::Result<()> {
    let key = Key::String;
    let fixture = indexed_table(key).await?;
    let rounds = 3;
    insert_round(&fixture, key, 0, rounds, true).await?;
    refresh(&fixture).await?;
    insert_round(&fixture, key, 1, rounds, true).await?;
    refresh(&fixture).await?;
    assert_eq!(max_depth(&key_ranges(&index_blocks(&fixture).await?)), 2);
    let before = index_history(&fixture).await?[0].clone();
    assert_eq!(before.summary.perfect_block_count, 10);

    // The keys of base block `a = 0`, of the first round, become stale.
    fixture
        .execute_command("DELETE FROM default.t WHERE a = 0")
        .await?;
    insert_round(&fixture, key, 2, rounds, true).await?;
    refresh(&fixture).await?;

    let history = index_history(&fixture).await?;
    let position = history
        .iter()
        .position(|snapshot| snapshot.snapshot_id == before.snapshot_id)
        .unwrap();
    assert!(position >= 2, "the refresh is followed by maintenance");
    let refreshed = &history[position - 1];
    assert_eq!(refreshed.summary.row_count, 120);
    assert_eq!(refreshed.summary.perfect_block_count, 15);
    let latest = &history[0];
    assert_eq!(latest.block_directory, refreshed.block_directory);
    // The recluster passes over every overlapping block, dropping the stale rows.
    assert_eq!(latest.summary.row_count, 110);
    let depth = max_depth(&key_ranges(&index_blocks(&fixture).await?));
    assert!(depth <= 2, "depth {depth} after the recluster");

    // Key 0 belonged to the deleted block; key 5 is of block `a = 5`, of the second round.
    assert!(lookup(&fixture, key, 0).await?.is_empty());
    assert_eq!(lookup(&fixture, key, 5).await?, vec!["5"]);
    Ok(())
}

/// A refresh whose keys are all above the keys indexed before leaves the blocks disjoint,
/// and needs no maintenance.
#[tokio::test(flavor = "multi_thread")]
async fn test_refresh_above_indexed_keys_skips_maintenance() -> anyhow::Result<()> {
    let key = Key::Int;
    let fixture = indexed_table(key).await?;
    insert_round(&fixture, key, 0, 2, false).await?;
    refresh(&fixture).await?;
    insert_round(&fixture, key, 1, 2, false).await?;
    let before = index_history(&fixture).await?.len();
    refresh(&fixture).await?;

    assert_eq!(index_history(&fixture).await?.len(), before + 1);
    let ranges = key_ranges(&index_blocks(&fixture).await?);
    assert_eq!(ranges.len(), 10);
    assert_eq!(max_depth(&ranges), 1);
    Ok(())
}
