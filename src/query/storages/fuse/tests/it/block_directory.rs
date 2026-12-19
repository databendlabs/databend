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
use std::sync::Arc;

use chrono::Duration;
use databend_common_catalog::plan::block_id_from_location;
use databend_common_exception::Result;
use databend_common_expression::TableSchema;
use databend_common_storages_fuse::block_directory::BlockDirectory;
use databend_common_storages_fuse::io::SegmentInfoReader;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::Compression;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::SegmentInfo;
use databend_storages_common_table_meta::meta::Statistics;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::meta::TableSnapshot;
use opendal::Operator;
use opendal::services::Memory;
use uuid::Uuid;

fn snapshot(segments: Vec<Location>, block_count: u64) -> Result<TableSnapshot> {
    TableSnapshot::try_new(
        None,
        None,
        TableSchema::empty(),
        Statistics {
            block_count,
            ..Default::default()
        },
        segments,
        None,
        None,
        TableMetaTimestamps::new(None, Duration::hours(1)),
    )
}

async fn segment(op: &Operator, path: &str, ids: &[u128]) -> Result<Location> {
    let blocks = ids
        .iter()
        .map(|id| {
            Arc::new(BlockMeta::new(
                1,
                0,
                0,
                Default::default(),
                Default::default(),
                None,
                (format!("_b/h{id:032x}_v2.parquet"), 2),
                None,
                0,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                Compression::Lz4,
                None,
            ))
        })
        .collect();
    let info = SegmentInfo::new(blocks, Statistics {
        block_count: ids.len() as u64,
        ..Default::default()
    });
    op.write(path, info.to_bytes()?).await?;
    Ok(info.location(path.to_string()))
}

async fn build(
    reader: &SegmentInfoReader,
    snapshot: &TableSnapshot,
    previous: Option<&BlockDirectory>,
) -> Result<(BlockDirectory, Vec<(usize, i128)>)> {
    let mut added = Vec::new();
    let directory = BlockDirectory::build(
        snapshot,
        previous,
        reader,
        CachePolicy::DEFAULT,
        2,
        |idx, block| {
            added.push((idx, block_id_from_location(&block.location.0)?));
            Ok(())
        },
    )
    .await?;
    Ok((directory, added))
}

#[tokio::test]
async fn refresh_and_prune_across_segment_rewrites() -> Result<()> {
    let op = Operator::new(Memory::default())?.finish();
    let reader = SegmentInfoReader::new(op.clone(), Arc::new(TableSchema::empty()));
    let g1 = segment(&op, "g1", &[1, 2]).await?;
    let g3 = segment(&op, "g3", &[7, 8, 9]).await?;
    let base = snapshot(vec![g1.clone(), g3], 5)?;
    let (initial, added) = build(&reader, &base, None).await?;
    assert_eq!(added, [(0, 1), (0, 2), (1, 7), (1, 8), (1, 9)]);
    initial.write(&op, "base.parquet").await?;
    let old = BlockDirectory::read(&op, "base.parquet", &base).await?;

    // Neither a retained nor a removed segment should need a read.
    op.delete("g1").await?;
    op.delete("g3").await?;
    let g5 = segment(&op, "g5", &[7, 13, 9]).await?;
    let target = snapshot(vec![g5, g1], 5)?;
    assert!(
        BlockDirectory::read(&op, "base.parquet", &target)
            .await
            .is_err()
    );

    let hits = HashSet::from([Uuid::from_u128(7), Uuid::from_u128(8)]);
    let none = HashSet::new();
    assert_eq!(old.candidate_segments(&target.segments, &hits), [0]);
    assert_eq!(old.candidate_segments(&target.segments, &none), [0]);
    assert!(old.keep_block(&Uuid::from_u128(7), &hits));
    assert!(!old.keep_block(&Uuid::from_u128(9), &hits));
    assert!(old.keep_block(&Uuid::from_u128(13), &none));

    let (refresh, added) = build(&reader, &target, Some(&old)).await?;
    assert_eq!(added, [(0, 13)]);
    refresh.write(&op, "target.parquet").await?;
    let new = BlockDirectory::read(&op, "target.parquet", &target).await?;
    assert!(new.contains(&Uuid::from_u128(13)));
    assert!(!new.contains(&Uuid::from_u128(8)));
    assert!(new.candidate_segments(&target.segments, &none).is_empty());
    assert_eq!(new.candidate_segments(&target.segments, &hits), [0]);
    let retained = HashSet::from([Uuid::from_u128(1)]);
    assert_eq!(new.candidate_segments(&target.segments, &retained), [1]);
    assert!(
        new.candidate_segments(&target.segments, &HashSet::from([Uuid::from_u128(8)]))
            .is_empty()
    );
    Ok(())
}

#[tokio::test]
async fn reject_incomplete_or_ambiguous_coverage() -> Result<()> {
    let op = Operator::new(Memory::default())?.finish();
    let reader = SegmentInfoReader::new(op.clone(), Arc::new(TableSchema::empty()));
    let empty = snapshot(vec![], 0)?;
    let (built, _) = build(&reader, &empty, None).await?;
    built.write(&op, "empty.parquet").await?;
    let old = BlockDirectory::read(&op, "empty.parquet", &empty).await?;
    let g1 = segment(&op, "g1", &[1]).await?;
    let g2 = segment(&op, "g2", &[1]).await?;
    for segments in [vec![g1.clone()], vec![g1, g2]] {
        let invalid = snapshot(segments, 2)?;
        assert!(build(&reader, &invalid, Some(&old)).await.is_err());
    }
    Ok(())
}
