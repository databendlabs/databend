//  Copyright 2022 Datafuse Labs.
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

use std::collections::HashSet;
use std::sync::Arc;

use databend_common_catalog::plan::PartInfoType;
use databend_common_catalog::plan::Partitions;
use databend_common_exception::Result;
use databend_common_expression::BlockThresholds;
use databend_common_storages_fuse::io::SegmentsIO;
use databend_common_storages_fuse::operations::BlockCompactMutator;
use databend_common_storages_fuse::operations::CompactBlockPartInfo;
use databend_common_storages_fuse::operations::CompactOptions;
use databend_common_storages_fuse::statistics::reducers::merge_statistics_mut;
use databend_query::sessions::TableContextSettings;
use databend_query::sessions::TableContextTableAccess;
use databend_query::test_kits::*;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_table_meta::meta::ClusterKeyInfo;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::SegmentInfo;
use databend_storages_common_table_meta::meta::Statistics;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::table::ClusterType;
use opendal::Operator;
use rand::Rng;
use rand::thread_rng;

use crate::storages::fuse::operations::mutation::segments_compact_mutator::CompactSegmentTestFixture;

#[tokio::test(flavor = "multi_thread")]
async fn test_safety() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    let operator = ctx.get_application_level_data_operator()?.operator();
    let settings = ctx.get_settings();
    settings.set_max_threads(2)?;
    settings.set_max_storage_io_requests(4)?;

    let threshold = BlockThresholds::new(5, 1024, 100, 10);

    let schema = TestFixture::default_table_schema();
    let mut rand = thread_rng();

    for _ in 1..10 {
        let number_of_segments: usize = rand.gen_range(1..10);

        let mut block_number_of_segments = Vec::with_capacity(number_of_segments);
        let mut rows_per_blocks = Vec::with_capacity(number_of_segments);

        for _ in 0..number_of_segments {
            block_number_of_segments.push(rand.gen_range(1..25));
            rows_per_blocks.push(rand.gen_range(1..8));
        }

        let number_of_blocks: usize = block_number_of_segments.iter().sum();
        if number_of_blocks < 2 {
            continue;
        }

        let cluster_key_id = if number_of_segments.is_multiple_of(2) {
            Some(0)
        } else {
            None
        };

        let (locations, _, segment_infos) = CompactSegmentTestFixture::gen_segments(
            ctx.clone(),
            block_number_of_segments,
            rows_per_blocks,
            threshold,
            cluster_key_id,
            false,
        )
        .await?;

        let mut summary = Statistics::default();
        for seg in &segment_infos {
            merge_statistics_mut(&mut summary, &seg.summary, None);
        }

        let snapshot = TableSnapshot::try_new(
            None,
            None,
            schema.as_ref().clone(),
            summary,
            locations.clone(),
            None,
            None,
            TestFixture::default_table_meta_timestamps(),
        )?;

        let limit: usize = rand.gen_range(1..15);
        let compact_params = CompactOptions {
            base_snapshot: Arc::new(snapshot),
            block_per_seg: 10,
            num_segment_limit: Some(limit),
            num_block_limit: None,
        };

        let mut block_compact_mutator = BlockCompactMutator::new(
            ctx.clone(),
            threshold,
            compact_params,
            operator.clone(),
            cluster_key_id
                .map(|id| ClusterKeyInfo::new((id, "(id)".to_string()), ClusterType::Linear)),
            Default::default(),
        );
        let (selections, _) = block_compact_mutator.target_select().await?;
        if selections.is_empty() {
            continue;
        }
        verify_compact_tasks(operator.clone(), selections, locations).await?;
    }

    Ok(())
}

async fn verify_compact_tasks(
    dal: Operator,
    parts: Partitions,
    locations: Vec<Location>,
) -> Result<()> {
    assert!(parts.partitions_type() != PartInfoType::LazyLevel);

    let mut actual_blocks_number = 0;
    let mut compact_segment_indices = HashSet::new();
    let mut actual_block_ids = HashSet::new();
    for part in parts.partitions.into_iter() {
        let part = CompactBlockPartInfo::from_part(&part)?;
        match part {
            CompactBlockPartInfo::CompactExtraInfo(extra) => {
                compact_segment_indices.insert(extra.segment_index);
                compact_segment_indices.extend(extra.removed_segment_indexes.iter());
                actual_blocks_number += extra.unchanged_blocks.len();
                for (_, b) in &extra.unchanged_blocks {
                    actual_block_ids.insert(b.block_meta.location.clone());
                }
            }
            CompactBlockPartInfo::CompactTaskInfo(task) => {
                compact_segment_indices.extend(task.outputs.iter().map(|index| index.segment_idx));
                actual_blocks_number += task.blocks.len();
                for b in &task.blocks {
                    actual_block_ids.insert(b.location.clone());
                }
            }
        }
    }

    let mut expected_blocks_number = 0;
    let mut expected_block_ids = HashSet::new();
    for idx in compact_segment_indices.into_iter() {
        let loc = locations.get(idx).unwrap();
        let compact_segment = SegmentsIO::read_compact_segment(
            dal.clone(),
            loc.clone(),
            TestFixture::default_table_schema(),
            CachePolicy::READ_ONLY,
        )
        .await?;
        let segment = SegmentInfo::try_from(compact_segment)?;
        expected_blocks_number += segment.blocks.len();
        for b in &segment.blocks {
            expected_block_ids.insert(b.location.clone());
        }
    }
    assert_eq!(expected_blocks_number, actual_blocks_number);
    assert_eq!(expected_block_ids, actual_block_ids);
    Ok(())
}
