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

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use chrono::Duration;
use chrono::Utc;
use databend_common_base::runtime::Runtime;
use databend_common_catalog::catalog::CATALOG_DEFAULT;
use databend_common_catalog::plan::ClusterLevelLogStats;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table::Table;
use databend_common_expression::BlockThresholds;
use databend_common_expression::ColumnRef;
use databend_common_expression::DataBlock;
use databend_common_expression::Expr;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::types::DataType;
use databend_common_expression::types::F32;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::VectorDataType;
use databend_common_sql::parse_to_filters;
use databend_common_storages_fuse::FUSE_OPT_KEY_BLOCK_PER_SEGMENT;
use databend_common_storages_fuse::FUSE_OPT_KEY_ROW_PER_BLOCK;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::MetaWriter;
use databend_common_storages_fuse::io::SegmentInfoReader;
use databend_common_storages_fuse::io::TableMetaLocationGenerator;
use databend_common_storages_fuse::operations::ProbedWindowContext;
use databend_common_storages_fuse::operations::ReclusterCarry;
use databend_common_storages_fuse::operations::ReclusterGroup;
use databend_common_storages_fuse::operations::ReclusterMode;
use databend_common_storages_fuse::operations::ReclusterMode::Aggressive;
use databend_common_storages_fuse::operations::ReclusterMode::Conservative;
use databend_common_storages_fuse::operations::ReclusterRoundPlan;
use databend_common_storages_fuse::operations::ReclusterScanner;
use databend_common_storages_fuse::operations::SelectedReclusterSegment;
use databend_common_storages_fuse::operations::build_task_selection;
use databend_common_storages_fuse::operations::recluster::CandidateScore;
use databend_common_storages_fuse::operations::recluster::ReclusterBlockStats;
use databend_common_storages_fuse::operations::recluster::range::planner::HotspotScan;
use databend_common_storages_fuse::operations::recluster::range::planner::can_reuse_scalar_stats;
use databend_common_storages_fuse::operations::recluster::select_scalar_segments;
use databend_common_storages_fuse::operations::recluster::vector::VectorReclusterPlanner;
use databend_common_storages_fuse::operations::recluster::vector::can_reuse_vector_stats;
use databend_common_storages_fuse::pruning::SegmentLocation;
use databend_common_storages_fuse::pruning::create_segment_location_vector;
use databend_common_storages_fuse::statistics::VectorClusterInfo;
use databend_common_storages_fuse::statistics::reducers::reduce_block_metas;
use databend_query::interpreters::CreateTableInterpreter;
use databend_query::interpreters::Interpreter;
use databend_query::sessions::TableContext;
use databend_query::sessions::TableContextSettings;
use databend_query::sessions::TableContextTableAccess;
use databend_query::test_kits::*;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::Reader;
use databend_storages_common_table_meta::meta;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::ClusterKeyInfo;
use databend_storages_common_table_meta::meta::ClusterStatistics;
use databend_storages_common_table_meta::meta::ColumnStatistics;
use databend_storages_common_table_meta::meta::CompactSegmentInfo;
use databend_storages_common_table_meta::meta::PartitionStatistics;
use databend_storages_common_table_meta::meta::SegmentInfo;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::meta::VectorColumnStatistics;
use databend_storages_common_table_meta::meta::VectorDistanceType;
use databend_storages_common_table_meta::meta::Versioned;
use databend_storages_common_table_meta::table::ClusterType;
use futures::TryStreamExt;
use rand::Rng;
use rand::SeedableRng;
use rand::rngs::StdRng;
use tokio::sync::Semaphore;
use uuid::Uuid;

use crate::storages::fuse::operations::mutation::CompactSegmentTestFixture;

fn test_cluster_key_expr() -> Expr<usize> {
    Expr::ColumnRef(ColumnRef {
        span: None,
        data_type: DataType::Number(NumberDataType::Int32),
        id: 0,
        display_name: "c0".to_string(),
    })
}

fn cluster_key_info(id: u32) -> ClusterKeyInfo {
    ClusterKeyInfo::new((id, "(c0)".to_string()), ClusterType::Linear)
}

fn make_recluster_block(
    cluster_key_id: u32,
    min: i32,
    max: i32,
    level: i32,
    row_count: u64,
    block_size: u64,
    file_size: u64,
) -> Arc<BlockMeta> {
    let block_id = Uuid::new_v4().simple().to_string();
    Arc::new(BlockMeta::new(
        row_count,
        block_size,
        file_size,
        HashMap::default(),
        HashMap::default(),
        Some(ClusterStatistics::new(
            cluster_key_id,
            vec![Scalar::from(min)],
            vec![Scalar::from(max)],
            level,
        )),
        (block_id, DataBlock::VERSION),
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
        meta::Compression::Lz4Raw,
        Some(Utc::now()),
    ))
}

fn with_partition(mut block: Arc<BlockMeta>, partition: i32) -> Arc<BlockMeta> {
    Arc::make_mut(&mut block).partition_stats =
        Some(PartitionStatistics::new(0, vec![Scalar::from(partition)]));
    block
}

type PrunedSegment = (SegmentLocation, Arc<CompactSegmentInfo>);

struct ReclusterFixture {
    ctx: Arc<dyn TableContext>,
    operator: opendal::Operator,
    _fixture: TestFixture,
}

impl ReclusterFixture {
    async fn setup(task_bytes: u64) -> anyhow::Result<Self> {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        ctx.get_settings().set_recluster_block_size(task_bytes)?;
        let operator = ctx.get_application_level_data_operator()?.operator();
        Ok(Self {
            ctx,
            operator,
            _fixture: fixture,
        })
    }

    fn scalar_scanner(
        &self,
        thresholds: BlockThresholds,
        cluster_key_id: u32,
        partition_key_count: usize,
        max_tasks: usize,
        mode: ReclusterMode,
    ) -> anyhow::Result<ReclusterScanner> {
        Ok(ReclusterScanner::new(
            self.ctx.clone(),
            self.operator.clone(),
            TestFixture::default_table_schema(),
            vec![test_cluster_key_expr()],
            1.0,
            thresholds,
            cluster_key_info(cluster_key_id),
            partition_key_count,
            (partition_key_count > 0).then_some(0),
            max_tasks,
            mode,
        )?)
    }

    async fn prune(
        &self,
        schema: TableSchemaRef,
        locations: Vec<meta::Location>,
    ) -> anyhow::Result<Vec<PrunedSegment>> {
        let (pruning_ctx, segment_pruner, max_concurrency) =
            FuseTable::create_recluster_segment_pruner(
                &self.ctx,
                Default::default(),
                schema,
                self.operator.clone(),
                &None,
            )?;
        Ok(FuseTable::segment_pruning(
            pruning_ctx,
            segment_pruner,
            max_concurrency,
            create_segment_location_vector(locations, None),
        )
        .await?)
    }

    async fn write_and_prune(
        &self,
        schema: TableSchemaRef,
        segments: impl IntoIterator<Item = Vec<Arc<BlockMeta>>>,
        thresholds: BlockThresholds,
        cluster_key_id: u32,
    ) -> anyhow::Result<Vec<PrunedSegment>> {
        let generator = TableMetaLocationGenerator::new("_prefix".to_owned());
        let key = cluster_key_info(cluster_key_id);
        let mut locations = Vec::new();
        for blocks in segments {
            let refs = blocks.iter().map(Arc::as_ref).collect::<Vec<_>>();
            let statistics = reduce_block_metas(&refs, thresholds, Some(&key))?;
            let segment = SegmentInfo::new(blocks, statistics);
            let path = generator
                .gen_segment_info_location(TestFixture::default_table_meta_timestamps(), false);
            segment.write_meta(&self.operator, &path).await?;
            locations.push((path, SegmentInfo::VERSION));
        }
        self.prune(schema, locations).await
    }

    async fn prune_ranges(
        &self,
        ranges: &[Vec<(i32, i32)>],
        thresholds: BlockThresholds,
    ) -> anyhow::Result<Vec<PrunedSegment>> {
        let segments = ranges.iter().map(|ranges| {
            ranges
                .iter()
                .map(|&(min, max)| make_recluster_block(0, min, max, 0, 1000, 100, 100))
                .collect()
        });
        self.write_and_prune(TestFixture::default_table_schema(), segments, thresholds, 0)
            .await
    }
}

fn assert_window_coverage(
    windows: &[Vec<SelectedReclusterSegment>],
    expected: impl IntoIterator<Item = usize>,
) {
    let mut covered = HashSet::new();
    for segment in windows.iter().flatten() {
        let idx = segment.loc.segment_idx;
        assert!(covered.insert(idx), "duplicate segment {idx}");
    }
    assert_eq!(covered, expected.into_iter().collect::<HashSet<_>>());
}

fn assert_partition_isolated(windows: &[Vec<SelectedReclusterSegment>], expected_segments: usize) {
    assert_window_coverage(windows, 0..expected_segments);
    for window in windows {
        let partitions = window
            .iter()
            .map(|segment| {
                &segment
                    .info
                    .summary
                    .partition_stats
                    .as_ref()
                    .unwrap()
                    .values
            })
            .collect::<HashSet<_>>();
        assert_eq!(partitions.len(), 1);
    }
}

fn window_sizes(windows: &[Vec<SelectedReclusterSegment>]) -> Vec<usize> {
    windows.iter().map(Vec::len).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn test_recluster_limit_skips_empty_range() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_max_threads(1)?;

    let mut create_table_plan = fixture.default_create_table_plan();
    create_table_plan
        .options
        .insert(FUSE_OPT_KEY_ROW_PER_BLOCK.to_owned(), "2".to_owned());
    create_table_plan
        .options
        .insert(FUSE_OPT_KEY_BLOCK_PER_SEGMENT.to_owned(), "1".to_owned());
    let interpreter = CreateTableInterpreter::try_create(ctx.clone(), create_table_plan)?;
    let _ = interpreter.execute(ctx.clone()).await?;

    let table = fixture.latest_default_table().await?;
    let blocks = TestFixture::gen_sample_blocks_stream_ex(4, 2, 100)
        .try_collect()
        .await?;
    fixture
        .append_commit_blocks(table.clone(), blocks, false, true)
        .await?;

    let table = fixture.latest_default_table().await?;
    let blocks = TestFixture::gen_sample_blocks_stream_ex(32, 2, 0)
        .try_collect()
        .await?;
    fixture
        .append_commit_blocks(table.clone(), blocks, false, true)
        .await?;

    let table = fixture.latest_default_table().await?;
    let fuse_table = FuseTable::try_from_table(table.as_ref())?;
    let snapshot = fuse_table.read_table_snapshot().await?.unwrap();
    assert_eq!(snapshot.segments.len(), 36);
    let claimed_location = snapshot.segments[32].clone();
    let claimed_segments = HashSet::from([claimed_location.0.clone()]);

    let push_downs = PushDownInfo {
        filters: Some(parse_to_filters(ctx.clone(), table.clone(), "id > 90")?),
        ..Default::default()
    };
    let mut carry = ReclusterCarry::default();
    let round_plan = fuse_table
        .plan_recluster(
            ctx.clone(),
            Some(push_downs),
            Some(2),
            ReclusterMode::Conservative,
            &mut carry,
            &claimed_segments,
            None,
        )
        .await?
        .expect("recluster should advance past pruned segments to the matching scan range");

    let ReclusterRoundPlan::Range(range_plan) = round_plan else {
        anyhow::bail!("expected scalar RangeReclusterPlan");
    };
    assert!(range_plan.total_input_blocks() > 0);
    assert!(
        range_plan
            .commit
            .removed_segment_indexes
            .iter()
            .all(|segment_idx| *segment_idx >= 32)
    );
    assert!(
        !range_plan
            .commit
            .removed_segment_indexes
            .iter()
            .any(|segment_idx| snapshot.segments[*segment_idx] == claimed_location)
    );

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_sort_blocks_single_round_final_and_local_single_placement() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let name = format!(
        "{}.{}",
        fixture.default_db_name(),
        fixture.default_table_name()
    );
    fixture
        .default_session()
        .get_settings()
        .set_setting("enable_compact_after_write".to_string(), "0".to_string())?;
    fixture
        .execute_command(&format!(
            "create table {name}(id int not null) row_per_block=5 block_per_segment=2"
        ))
        .await?;
    for values in ["(6),(1),(5),(3)", "(2),(4),(9),(7)", "(8)"] {
        fixture
            .execute_command(&format!("insert into {name} values {values}"))
            .await?;
    }
    fixture
        .execute_command(&format!("alter table {name} cluster by(id)"))
        .await?;
    let table = fixture.latest_default_table().await?;
    let fuse = FuseTable::try_from_table(table.as_ref())?;
    let before = fuse.read_table_snapshot().await?.unwrap();
    assert_eq!(before.summary.block_count, 3);

    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_max_threads(2)?;
    execute_command(ctx, &format!("alter table {name} recluster")).await?;

    let table = fixture.latest_default_table().await?;
    let fuse = FuseTable::try_from_table(table.as_ref())?;
    let snapshot = fuse.read_table_snapshot().await?.unwrap();
    assert_eq!(
        snapshot.prev_snapshot_id.map(|(id, _)| id),
        Some(before.snapshot_id),
        "ordinary RECLUSTER must commit exactly one snapshot"
    );
    assert_eq!(snapshot.summary.row_count, before.summary.row_count);
    let key_id = fuse.cluster_key_id().unwrap();
    for location in &snapshot.segments {
        let segment = SegmentInfoReader::new(fuse.get_operator(), fuse.schema())
            .read(&(location.0.clone(), location.1), &CachePolicy::BYPASS)
            .await?;
        for block in segment.block_metas()? {
            assert!(
                block
                    .cluster_stats
                    .as_ref()
                    .is_some_and(|stats| stats.cluster_key_id == key_id)
            );
        }
    }

    fixture
        .execute_command(&format!("alter table {name} recluster final"))
        .await?;
    let table = fixture.latest_default_table().await?;
    let fuse = FuseTable::try_from_table(table.as_ref())?;
    let snapshot = fuse.read_table_snapshot().await?.unwrap();
    assert_eq!(snapshot.summary.row_count, 9);

    // A single placement / multi-node descriptor without Flight endpoints must stay local.
    for sql in [
        format!("TRUNCATE TABLE {name}"),
        format!("INSERT INTO {name} VALUES (1),(2),(3)"),
        format!("ALTER TABLE {name} CLUSTER BY(-id)"),
    ] {
        fixture.execute_command(&sql).await?;
    }
    let ctx = fixture
        .new_query_ctx_with_cluster(
            ClusterDescriptor::new()
                .with_node_info("node-a", "", "cluster", "warehouse")
                .with_node_info("node-b", "", "cluster", "warehouse")
                .with_local_id("node-a"),
        )
        .await?;
    let table = fixture.latest_default_table().await?;
    let fuse = FuseTable::try_from_table(table.as_ref())?;
    let before = fuse.read_table_snapshot().await?.unwrap();
    let planned = fuse
        .plan_recluster(
            ctx.clone(),
            None,
            None,
            ReclusterMode::Conservative,
            &mut ReclusterCarry::default(),
            &HashSet::new(),
            None,
        )
        .await?
        .expect("obsolete cluster key requires one range sort round");
    let ReclusterRoundPlan::Range(range_plan) = planned else {
        anyhow::bail!("expected scalar RangeReclusterPlan");
    };
    assert!(range_plan.is_local);
    assert_eq!(range_plan.total_input_blocks(), 1);

    execute_command(ctx, &format!("ALTER TABLE {name} RECLUSTER")).await?;
    let table = fixture.latest_default_table().await?;
    let after = FuseTable::try_from_table(table.as_ref())?
        .read_table_snapshot()
        .await?
        .unwrap();
    assert_eq!(after.prev_snapshot_id.unwrap().0, before.snapshot_id);
    assert_eq!(after.summary.row_count, 3);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_repack_window_and_conservative_unordered_repack() -> anyhow::Result<()> {
    let fixture = ReclusterFixture::setup(1000).await?;
    fixture.ctx.get_settings().set_max_threads(2)?;
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);

    // 3 disjoint single-block segments with `block_per_segment = 10` need metadata repack.
    let segments = fixture
        .prune_ranges(
            &[[(1, 2)], [(3, 4)], [(5, 6)]].map(|r| r.to_vec()),
            thresholds,
        )
        .await?;
    let scanner = fixture.scalar_scanner(thresholds, 0, 0, 1, Conservative)?;
    let windows = scanner.select_partitioned_windows(&segments, 8, |segs, win| {
        select_scalar_segments(&scanner, segs, win)
    })?;
    assert_eq!(windows.len(), 1);
    let rt = Arc::new(Runtime::with_worker_threads(2, None)?);
    let sem = Arc::new(Semaphore::new(4));
    let blocks_by_seg = scanner
        .gather_blocks(&windows[0], rt.clone(), sem.clone(), can_reuse_scalar_stats)
        .await?;
    assert!(scanner.window_needs_repack(&windows[0], &blocks_by_seg));

    // Out-of-order blocks in a single full segment repack only in Conservative mode.
    let full_thresholds = BlockThresholds::new(1000, 100, 100, 2);
    let out_of_order = fixture
        .prune_ranges(&[vec![(3, 4), (1, 2)]], full_thresholds)
        .await?;
    let agg_scanner = fixture.scalar_scanner(full_thresholds, 0, 0, 1, Aggressive)?;
    let con_scanner = fixture.scalar_scanner(full_thresholds, 0, 0, 1, Conservative)?;
    let agg_win = select_scalar_segments(&agg_scanner, &out_of_order, 8)?;
    let agg_blocks = agg_scanner
        .gather_blocks(&agg_win[0], rt.clone(), sem.clone(), can_reuse_scalar_stats)
        .await?;
    assert!(!agg_scanner.window_needs_repack(&agg_win[0], &agg_blocks));
    assert!(con_scanner.window_needs_repack(&agg_win[0], &agg_blocks));
    Ok(())
}

/// A range with min > max was written by an unsorted block: it is rebuilt from the column
/// statistics, so the block is sorted again and its window keeps a valid depth scan.
#[tokio::test(flavor = "multi_thread")]
async fn test_inverted_block_range_is_not_reused() -> anyhow::Result<()> {
    let fixture = ReclusterFixture::setup(1000).await?;
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);
    let blocks = [(100, 1), (1, 100), (1, 100)].map(|(min, max)| {
        let mut block = make_recluster_block(0, min, max, 0, 1000, 100, 100);
        Arc::make_mut(&mut block).col_stats.insert(
            0,
            ColumnStatistics::new(Scalar::from(1i32), Scalar::from(100i32), 0, 4, None),
        );
        vec![block]
    });
    let segments = fixture
        .write_and_prune(TestFixture::default_table_schema(), blocks, thresholds, 0)
        .await?;
    let scanner = fixture.scalar_scanner(thresholds, 0, 0, 1, Aggressive)?;
    let windows = select_scalar_segments(&scanner, &segments, 8)?;
    assert_window_coverage(&windows, 0..3);
    let rt = Arc::new(Runtime::with_worker_threads(2, None)?);
    let decoded = scanner
        .gather_blocks(
            &windows[0],
            rt,
            Arc::new(Semaphore::new(4)),
            can_reuse_scalar_stats,
        )
        .await?;
    let candidates = scanner.candidate_blocks(&decoded);
    let normalized = candidates
        .iter()
        .filter(|block| matches!(block.stats, ReclusterBlockStats::Normalized(_)))
        .count();
    assert_eq!(normalized, 1);
    for block in &candidates {
        assert_eq!(block.stats().min(), &vec![Scalar::from(1i32)]);
        assert_eq!(block.stats().max(), &vec![Scalar::from(100i32)]);
    }
    let indices = (0..candidates.len()).collect::<Vec<_>>();
    let scan = HotspotScan::scan_hotspots(
        &scanner.properties,
        ReclusterGroup::Level(0),
        &indices,
        &candidates,
    )
    .expect("the window has a depth hotspot");
    assert_eq!(scan.peaks.iter().map(|peak| peak.1).max(), Some(3));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_select_segments_covers_candidates_and_partition_isolation() -> anyhow::Result<()> {
    let fixture = ReclusterFixture::setup(1000).await?;
    fixture.ctx.get_settings().set_max_threads(2)?;
    let thresholds = BlockThresholds::new(1000, 100, 100, 2);
    let segments = fixture
        .prune_ranges(
            &[
                vec![(1, 10)],
                vec![(2, 9)],
                vec![(20, 30)],
                vec![(21, 29)],
                vec![(40, 41)],
                vec![(50, 51)],
                vec![(60, 61)],
            ],
            thresholds,
        )
        .await?;
    let scanner = fixture.scalar_scanner(thresholds, 0, 0, 1, Aggressive)?;
    let windows = scanner.select_partitioned_windows(&segments, 3, |segs, win| {
        select_scalar_segments(&scanner, segs, win)
    })?;
    assert_eq!(windows.len(), 2);
    assert_window_coverage(&windows, 0..7);

    // Equal starts stay together until the hard cap (128), then split evenly.
    let oversized_segments = (0..129)
        .map(|segment_idx| {
            (
                SegmentLocation {
                    segment_idx,
                    location: (
                        format!("oversized-segment-{segment_idx}"),
                        SegmentInfo::VERSION,
                    ),
                    snapshot_loc: None,
                },
                segments[0].1.clone(),
            )
        })
        .collect::<Vec<_>>();
    for (count, expected) in [(128, vec![128]), (129, vec![65, 64])] {
        let windows =
            scanner.select_partitioned_windows(&oversized_segments[..count], 32, |segs, win| {
                select_scalar_segments(&scanner, segs, win)
            })?;
        assert_eq!(window_sizes(&windows), expected);
        assert_window_coverage(&windows, 0..count);
    }

    // Partition isolation: overlapping cluster keys in distinct partitions never share a window.
    let part_thresholds = BlockThresholds::new(1000, 100, 100, 1);
    let blocks = [(1, 1, 10), (2, 1, 10), (1, 2, 9), (2, 2, 9)].map(|(partition, min, max)| {
        vec![with_partition(
            make_recluster_block(0, min, max, 0, 1000, 100, 100),
            partition,
        )]
    });
    let part_segments = fixture
        .write_and_prune(
            TestFixture::default_table_schema(),
            blocks,
            part_thresholds,
            0,
        )
        .await?;
    let part_scanner = fixture.scalar_scanner(part_thresholds, 0, 1, 1, Aggressive)?;
    let part_windows =
        part_scanner.select_partitioned_windows(&part_segments, 8, |segs, win| {
            select_scalar_segments(&part_scanner, segs, win)
        })?;
    assert_eq!(window_sizes(&part_windows), vec![2, 2]);
    assert_partition_isolated(&part_windows, 4);

    // Conservative truncates to the highest-priority single window.
    let ten_segs = fixture
        .prune_ranges(
            &[
                vec![(1, 2)],
                vec![(1, 2)],
                vec![(1, 2)],
                vec![(1, 2)],
                vec![(10, 11)],
                vec![(10, 11)],
                vec![(10, 11)],
                vec![(20, 21)],
                vec![(20, 21)],
                vec![(30, 31)],
            ],
            thresholds,
        )
        .await?;
    let agg_win = scanner.select_partitioned_windows(&ten_segs, 2, |segs, win| {
        select_scalar_segments(&scanner, segs, win)
    })?;
    assert_eq!(window_sizes(&agg_win), vec![4, 3, 3]);
    let con_scanner = fixture.scalar_scanner(thresholds, 0, 0, 1, Conservative)?;
    let con_win = con_scanner.select_partitioned_windows(&ten_segs, 2, |segs, win| {
        select_scalar_segments(&con_scanner, segs, win)
    })?;
    assert_eq!(window_sizes(&con_win), vec![4]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_small_block_compaction_and_low_maturity_levels() -> anyhow::Result<()> {
    let fixture = ReclusterFixture::setup(1000).await?;
    let thresholds = BlockThresholds::new(3, 1 << 30, 1 << 30, 1000);
    let blocks = [(1, 3), (2, 4), (4, 5)]
        .map(|(min, max)| vec![make_recluster_block(0, min, max, 0, 1, 1, 1)]);
    let segments = fixture
        .write_and_prune(TestFixture::default_table_schema(), blocks, thresholds, 0)
        .await?;
    let scanner = fixture.scalar_scanner(thresholds, 0, 0, 1, Conservative)?;
    let win = select_scalar_segments(&scanner, &segments, 8)?;
    let rt = Arc::new(Runtime::with_worker_threads(2, None)?);
    let sem = Arc::new(Semaphore::new(4));
    let decoded = scanner
        .gather_blocks(&win[0], rt.clone(), sem.clone(), can_reuse_scalar_stats)
        .await?;
    let cands = scanner.candidate_blocks(&decoded);
    assert!(scanner.merges_small_blocks(ReclusterGroup::Level(0), &[0, 1, 2], &cands));

    // LowMaturity base_level block-size ratio + terminal level 32 exclusion.
    let reg_thresholds = BlockThresholds::new(1000, 100, 100, 10);
    let agg_scanner = fixture.scalar_scanner(reg_thresholds, 0, 0, 1, Aggressive)?;
    for (level_sizes, expected_output_level) in [
        ([(1, 100), (1, 100), (3, 100)], 3),
        ([(1, 100), (3, 100), (3, 100)], 4),
        ([(1, 100), (2, 100), (3, 100)], 3),
        ([(1, 100), (1, 100), (3, 199)], 3),
        ([(1, 100), (1, 100), (3, 200)], 4),
    ] {
        let seg_blks = level_sizes
            .into_iter()
            .map(|(lv, sz)| vec![make_recluster_block(0, 1, 100, lv, 1000, sz, sz / 2)]);
        let segs = fixture
            .write_and_prune(
                TestFixture::default_table_schema(),
                seg_blks,
                reg_thresholds,
                0,
            )
            .await?;
        let win = select_scalar_segments(&agg_scanner, &segs, 8)?;
        let dec = agg_scanner
            .gather_blocks(&win[0], rt.clone(), sem.clone(), can_reuse_scalar_stats)
            .await?;
        let cands = agg_scanner.candidate_blocks(&dec);
        let binned = agg_scanner.bin_blocks_into_groups(&cands);
        assert_eq!(binned.len(), 1);
        let ((group, _), idxs) = binned.into_iter().next().unwrap();
        assert_eq!(group, ReclusterGroup::LowMaturity);
        let sel = build_task_selection(group, CandidateScore::default(), &idxs, &cands);
        assert_eq!(sel.level + 1, expected_output_level);
        if level_sizes == [(1, 100), (1, 100), (3, 200)] {
            assert_eq!(sel.input_level_stats, vec![
                ClusterLevelLogStats {
                    level: Some(1),
                    block_count: 2,
                    row_count: 2000,
                    block_size: 200,
                    file_size: 100,
                },
                ClusterLevelLogStats {
                    level: Some(3),
                    block_count: 1,
                    row_count: 1000,
                    block_size: 200,
                    file_size: 100,
                },
            ]);
        }
    }

    // Terminal level 32 blocks are excluded from binning.
    let lv32 = fixture
        .write_and_prune(
            TestFixture::default_table_schema(),
            [vec![make_recluster_block(0, 1, 100, 32, 1000, 100, 50)]],
            reg_thresholds,
            0,
        )
        .await?;
    let win32 = select_scalar_segments(&agg_scanner, &lv32, 8)?;
    let dec32 = agg_scanner
        .gather_blocks(&win32[0], rt, sem, can_reuse_scalar_stats)
        .await?;
    let cands32 = agg_scanner.candidate_blocks(&dec32);
    assert!(agg_scanner.bin_blocks_into_groups(&cands32).is_empty());
    Ok(())
}

fn vector_recluster_schema() -> TableSchemaRef {
    TableSchemaRef::new(TableSchema::new_from_column_ids(
        vec![
            TableField::new_from_column_id(
                "tenant",
                TableDataType::Number(NumberDataType::Int32),
                0,
            ),
            TableField::new_from_column_id(
                "embedding",
                TableDataType::Vector(VectorDataType::Float32(2)),
                1,
            ),
        ],
        Default::default(),
        2,
    ))
}

type VectorBlockStatsSpec = (i32, i32, [f32; 2], f32);

impl ReclusterFixture {
    async fn vector_segments(
        &self,
        blocks_by_segment: &[Vec<VectorBlockStatsSpec>],
        partitions: Option<&[i32]>,
        scalar_cluster_stats: bool,
        thresholds: BlockThresholds,
        level: i32,
    ) -> anyhow::Result<Vec<PrunedSegment>> {
        let mut segments = Vec::new();
        for (idx, specs) in blocks_by_segment.iter().enumerate() {
            let mut blocks = Vec::new();
            for &(min, max, centroid, radius) in specs {
                let mut block = make_recluster_block(0, min, max, level, 1000, 100, 100);
                let meta = Arc::make_mut(&mut block);
                if !scalar_cluster_stats {
                    meta.cluster_stats = Some(ClusterStatistics::new(0, vec![], vec![], level));
                }
                meta.col_stats.insert(
                    0,
                    ColumnStatistics::new(Scalar::from(min), Scalar::from(max), 0, 4, Some(1)),
                );
                meta.vector_stats = Some(HashMap::from([(
                    (1, VectorDistanceType::L2),
                    VectorColumnStatistics {
                        centroid: centroid.into_iter().map(F32::from).collect(),
                        radius: F32::from(radius),
                        row_count: 1,
                    },
                )]));
                blocks.push(match partitions {
                    Some(partitions) => with_partition(block, partitions[idx]),
                    None => block,
                });
            }
            segments.push(blocks);
        }
        self.write_and_prune(vector_recluster_schema(), segments, thresholds, 0)
            .await
    }

    fn vector_scanner_and_planner(
        &self,
        thresholds: BlockThresholds,
        cluster_key_id: u32,
        partition_key_count: usize,
        mode: ReclusterMode,
        with_scalar_key: bool,
    ) -> anyhow::Result<(ReclusterScanner, VectorReclusterPlanner)> {
        let mut exprs = Vec::new();
        if with_scalar_key {
            exprs.push(test_cluster_key_expr());
        }
        exprs.push(Expr::ColumnRef(ColumnRef {
            span: None,
            data_type: DataType::Vector(VectorDataType::Float32(2)),
            id: 1,
            display_name: "embedding".to_string(),
        }));
        let scanner = ReclusterScanner::new(
            self.ctx.clone(),
            self.operator.clone(),
            vector_recluster_schema(),
            exprs,
            1.0,
            thresholds,
            cluster_key_info(cluster_key_id),
            partition_key_count,
            (partition_key_count > 0).then_some(0),
            1,
            mode,
        )?;
        let planner = VectorReclusterPlanner::new(VectorClusterInfo {
            key_index: usize::from(with_scalar_key),
            column_id: 1,
            column_name: "embedding".to_string(),
            dimension: 2,
            distance_type: VectorDistanceType::L2,
        });
        Ok((scanner, planner))
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_vector_mixed_and_vector_only_overlap_selection() -> anyhow::Result<()> {
    let fixture = ReclusterFixture::setup(1000).await?;
    fixture.ctx.get_settings().set_max_threads(2)?;
    let thresholds = BlockThresholds::new(1000, 100, 100, 1);
    let rt = Arc::new(Runtime::with_worker_threads(2, None)?);
    let sem = Arc::new(Semaphore::new(4));

    let segments = fixture
        .vector_segments(
            &[
                vec![(1, 1, [0.0, 0.0], 1.0)],
                vec![(1, 1, [0.5, 0.0], 1.0)],
                vec![(2, 2, [0.5, 0.0], 1.0)],
                vec![(1, 1, [10.0, 0.0], 1.0)],
            ],
            None,
            true,
            thresholds,
            0,
        )
        .await?;
    for (current_key_id, th) in [
        (0, thresholds),
        (1, thresholds),
        (0, BlockThresholds::new(10000, 10000, 10000, 1)),
    ] {
        let (scanner, planner) =
            fixture.vector_scanner_and_planner(th, current_key_id, 0, Conservative, true)?;
        let windows = scanner.select_partitioned_windows(&segments, 8, |segs, win| {
            planner.select_segments(&scanner, segs, win)
        })?;
        let win = windows
            .into_iter()
            .find(|w| {
                w.len() == 2
                    && w.iter().map(|s| s.loc.segment_idx).collect::<HashSet<_>>()
                        == HashSet::from([0, 1])
            })
            .expect("overlapping spheres must form a 2-segment window");
        let dec = scanner
            .gather_blocks(&win, rt.clone(), sem.clone(), can_reuse_vector_stats)
            .await?;
        let cands = scanner.candidate_blocks(&dec);
        let wctx = ProbedWindowContext {
            scanner: &scanner,
            segments: &win,
            blocks_by_seg: &dec,
            candidates: &cands,
        };
        let tasks = planner.select_window_tasks(&wctx, 1)?;
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].block_indices.len(), 2);
    }

    // Vector-only full pass vs non-final level >= 1 skip + partition isolation.
    for (level, full_pass) in [(0, false), (1, false), (2, false), (1, true), (2, true)] {
        let segs = fixture
            .vector_segments(
                &[
                    vec![(1, 1, [0.0, 0.0], 1.0)],
                    vec![(2, 2, [0.5, 0.0], 1.0)],
                    vec![(3, 3, [10.0, 0.0], 1.0)],
                ],
                None,
                false,
                thresholds,
                level,
            )
            .await?;
        let full_pass_blocks = if full_pass {
            let mut set = HashSet::new();
            for (_, seg) in &segs {
                for blk in seg.block_metas()? {
                    set.insert(blk.location.0.clone());
                }
            }
            Some(Arc::new(set))
        } else {
            None
        };
        let (scanner, planner) = fixture.vector_scanner_and_planner(
            BlockThresholds::new(10000, 10000, 10000, 1),
            0,
            0,
            Aggressive,
            false,
        )?;
        let scanner = scanner.with_vector_full_pass(full_pass_blocks);
        let windows = scanner
            .select_partitioned_windows(&segs, 8, |s, w| planner.select_segments(&scanner, s, w))?;
        let win = windows.into_iter().find(|w| {
            w.len() == 2
                && w.iter().map(|s| s.loc.segment_idx).collect::<HashSet<_>>()
                    == HashSet::from([0, 1])
        });
        if level > 0 && !full_pass {
            if let Some(w) = win {
                let dec = scanner
                    .gather_blocks(&w, rt.clone(), sem.clone(), can_reuse_vector_stats)
                    .await?;
                let cands = scanner.candidate_blocks(&dec);
                let wctx = ProbedWindowContext {
                    scanner: &scanner,
                    segments: &w,
                    blocks_by_seg: &dec,
                    candidates: &cands,
                };
                assert!(planner.select_window_tasks(&wctx, 1)?.is_empty());
            }
        } else {
            let w = win.expect("expected overlapping vector window");
            let dec = scanner
                .gather_blocks(&w, rt.clone(), sem.clone(), can_reuse_vector_stats)
                .await?;
            let cands = scanner.candidate_blocks(&dec);
            let wctx = ProbedWindowContext {
                scanner: &scanner,
                segments: &w,
                blocks_by_seg: &dec,
                candidates: &cands,
            };
            let tasks = planner.select_window_tasks(&wctx, 1)?;
            assert_eq!(tasks.len(), 1);
            assert_eq!(tasks[0].block_indices.len(), 2);
            assert_eq!(tasks[0].level, if full_pass { 1 } else { 0 });
        }
    }

    let part_segs = fixture
        .vector_segments(
            &[
                vec![(1, 1, [0.0, 0.0], 1.0)],
                vec![(1, 1, [0.5, 0.0], 1.0)],
                vec![(1, 1, [0.25, 0.0], 1.0)],
                vec![(1, 1, [100.0, 0.0], 1.0)],
                vec![(1, 1, [200.0, 0.0], 1.0)],
            ],
            Some(&[1, 1, 2, 1, 2]),
            false,
            thresholds,
            0,
        )
        .await?;
    let (part_scanner, part_planner) =
        fixture.vector_scanner_and_planner(thresholds, 0, 1, Aggressive, false)?;
    let part_windows = part_scanner.select_partitioned_windows(&part_segs, 8, |s, w| {
        part_planner.select_segments(&part_scanner, s, w)
    })?;
    assert_partition_isolated(&part_windows, 5);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_hilbert_and_range_core_execution_with_lineage_and_in_mem_sort() -> anyhow::Result<()>
{
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    let db = fixture.default_db_name();
    fixture
        .default_session()
        .get_settings()
        .set_setting("enable_compact_after_write".to_string(), "0".to_string())?;

    // 1. Hilbert clustering end-to-end.
    let h_tbl = format!("{db}.t_hilbert_core");
    fixture
        .execute_command(&format!(
            "CREATE TABLE {h_tbl}(x INT NOT NULL, y INT NOT NULL, v STRING) CLUSTER BY HILBERT(x, y) row_per_block=25 recluster_depth=2"
        ))
        .await?;
    for b in 0..10 {
        fixture
            .execute_command(&format!(
                "INSERT INTO {h_tbl} SELECT (number * 17 + {b}) % 100, (number * 31 + {b}) % 100, concat('h', number::STRING) FROM numbers(50)"
            ))
            .await?;
    }
    fixture
        .execute_command(&format!("ALTER TABLE {h_tbl} RECLUSTER FINAL"))
        .await?;
    let h_table = fixture
        .new_query_ctx()
        .await?
        .get_table(CATALOG_DEFAULT, &db, "t_hilbert_core")
        .await?;
    let h_snap = FuseTable::try_from_table(h_table.as_ref())?
        .read_table_snapshot()
        .await?
        .unwrap();
    assert_eq!(h_snap.summary.row_count, 500);

    // 2. Range wide-table Lineage Gather + Inverted Index Merge + in-memory bucket sort on key change.
    let r_tbl = format!("{db}.t_range_lineage_fts");
    fixture
        .execute_command(&format!(
            "CREATE TABLE {r_tbl}(k INT NOT NULL, doc STRING NOT NULL, pad STRING NOT NULL, INVERTED INDEX idx_doc(doc)) CLUSTER BY (k) row_per_block=60 data_page_rows=7"
        ))
        .await?;
    for run in 0..3 {
        fixture
            .execute_command(&format!(
                "INSERT INTO {r_tbl} SELECT number * 3 + {run}, concat('term_', (number % 25)::STRING, ' common'), repeat('w', 512) FROM numbers(120)"
            ))
            .await?;
    }
    fixture
        .execute_command(&format!("ALTER TABLE {r_tbl} RECLUSTER FINAL"))
        .await?;
    let r_table = fixture
        .new_query_ctx()
        .await?
        .get_table(CATALOG_DEFAULT, &db, "t_range_lineage_fts")
        .await?;
    let r_snap = FuseTable::try_from_table(r_table.as_ref())?
        .read_table_snapshot()
        .await?
        .unwrap();
    assert_eq!(r_snap.summary.row_count, 360);

    fixture
        .execute_command(&format!("ALTER TABLE {r_tbl} CLUSTER BY (-k)"))
        .await?;
    fixture
        .execute_command(&format!("ALTER TABLE {r_tbl} RECLUSTER FINAL"))
        .await?;
    let r_table = fixture
        .new_query_ctx()
        .await?
        .get_table(CATALOG_DEFAULT, &db, "t_range_lineage_fts")
        .await?;
    let r_snap2 = FuseTable::try_from_table(r_table.as_ref())?
        .read_table_snapshot()
        .await?
        .unwrap();
    assert_eq!(r_snap2.summary.row_count, 360);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_safety_source_conservation_across_random_layouts() -> anyhow::Result<()> {
    let fixture = ReclusterFixture::setup(300).await?;
    let thresholds = BlockThresholds::new(5, 1024, 100, 5);
    let mut rand = StdRng::seed_from_u64(0x5eed);
    let rt = Arc::new(Runtime::with_worker_threads(2, None)?);
    let sem = Arc::new(Semaphore::new(4));

    for round in 1..10 {
        let number_of_segments: usize = rand.gen_range(1..10);
        let mut block_counts = Vec::new();
        let mut rows_per_block = Vec::new();
        for _ in 0..number_of_segments {
            block_counts.push(rand.gen_range(1..8));
            rows_per_block.push(rand.gen_range(1..8));
        }
        if block_counts.iter().sum::<usize>() < 2 {
            continue;
        }
        let (locations, _, segment_infos) = CompactSegmentTestFixture::gen_segments(
            fixture.ctx.clone(),
            block_counts,
            rows_per_block,
            thresholds,
            Some(0),
            rand.r#gen(),
        )
        .await?;
        let segments = fixture
            .prune(TestFixture::default_table_schema(), locations.clone())
            .await?;
        let scanner = fixture.scalar_scanner(thresholds, 0, 0, 2, Aggressive)?;
        let windows = scanner.select_partitioned_windows(&segments, 8, |segs, win| {
            select_scalar_segments(&scanner, segs, win)
        })?;
        let expected_segs = segments.iter().filter_map(|(loc, info)| {
            let full = info.summary.block_count as usize >= thresholds.block_per_segment;
            let constant = info
                .summary
                .cluster_stats
                .as_ref()
                .is_some_and(|stats| stats.cluster_key_id == 0 && stats.level < 0);
            (!(full && constant)).then_some(loc.segment_idx)
        });
        assert_window_coverage(&windows, expected_segs);

        let fake_snap = Arc::new(TableSnapshot::try_new(
            None,
            None,
            (*TestFixture::default_table_schema()).clone(),
            Default::default(),
            locations,
            Some(cluster_key_info(0)),
            None,
            TableMetaTimestamps::new(None, Duration::hours(1)),
        )?);

        for win in windows {
            let dec = scanner
                .gather_blocks(&win, rt.clone(), sem.clone(), can_reuse_scalar_stats)
                .await?;
            let mut selected_by_win: BTreeMap<usize, HashSet<usize>> = BTreeMap::new();
            let mut selected_locs = HashSet::new();
            for (wpos, seg_blks) in dec.iter().enumerate().take(1) {
                for (bidx, blk) in seg_blks.iter().enumerate().take(1) {
                    selected_by_win.entry(wpos).or_default().insert(bidx);
                    selected_locs.insert(blk.meta.location.0.clone());
                }
            }
            let commit = scanner
                .materialize_commit_meta(
                    fake_snap.clone(),
                    &win,
                    &dec,
                    &selected_by_win,
                    false,
                    Vec::new(),
                )
                .await?;
            let mut expected_all = HashSet::new();
            for &idx in &commit.removed_segment_indexes {
                for block in &segment_infos[idx].blocks {
                    assert!(
                        expected_all.insert(block.location.0.clone()),
                        "duplicate input in round {round}"
                    );
                }
            }
            let mut actual_all = selected_locs;
            for retained in &commit.remained_blocks {
                assert!(
                    actual_all.insert(retained.block_meta.location.0.clone()),
                    "duplicate retained block in round {round}"
                );
            }
            assert_eq!(actual_all, expected_all, "round {round}");
        }
    }
    Ok(())
}
