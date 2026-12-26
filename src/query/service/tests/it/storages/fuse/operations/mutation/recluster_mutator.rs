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

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use chrono::Utc;
use databend_common_base::runtime::Runtime;
use databend_common_catalog::plan::ClusterLevelLogStats;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::ReclusterParts;
use databend_common_catalog::plan::ReclusterTask;
use databend_common_catalog::plan::ReclusterTaskKind;
use databend_common_catalog::table::Table;
use databend_common_expression::BlockThresholds;
use databend_common_expression::ColumnRef;
use databend_common_expression::DataBlock;
use databend_common_expression::Expr;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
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
use databend_common_storages_fuse::FuseBlockPartInfo;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::MetaWriter;
use databend_common_storages_fuse::io::SegmentInfoReader;
use databend_common_storages_fuse::io::TableMetaLocationGenerator;
use databend_common_storages_fuse::operations::ReclusterFinalCarry;
use databend_common_storages_fuse::operations::ReclusterMode;
use databend_common_storages_fuse::operations::ReclusterMode::Aggressive;
use databend_common_storages_fuse::operations::ReclusterMode::Conservative;
use databend_common_storages_fuse::operations::ReclusterMutator;
use databend_common_storages_fuse::operations::SelectedReclusterSegment;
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
    // Drop the test guard after the context.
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

    fn scalar_mutator(
        &self,
        thresholds: BlockThresholds,
        cluster_key_id: u32,
        max_tasks: usize,
        mode: ReclusterMode,
    ) -> ReclusterMutator {
        ReclusterMutator::new(
            self.ctx.clone(),
            self.operator.clone(),
            TestFixture::default_table_schema(),
            vec![test_cluster_key_expr()],
            1.0,
            thresholds,
            cluster_key_info(cluster_key_id),
            0,
            max_tasks,
            mode,
            None,
        )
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

    /// One segment per entry, with 1000-row, 100-byte level-0 blocks.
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

    /// These scalar cases fit in a single window. Do not silently ignore other windows.
    async fn plan_scalar(
        &self,
        segments: &[PrunedSegment],
        thresholds: BlockThresholds,
        cluster_key_id: u32,
        max_tasks: usize,
        mode: ReclusterMode,
    ) -> anyhow::Result<(u64, ReclusterParts)> {
        let mutator = self.scalar_mutator(thresholds, cluster_key_id, max_tasks, mode);
        let mut windows = mutator.select_segments(segments, 1000)?;
        assert_eq!(windows.len(), 1);
        assert_window_coverage(&windows, segments.iter().map(|(loc, _)| loc.segment_idx));
        self.materialize_window(&mutator, windows.remove(0), max_tasks)
            .await
    }

    async fn materialize_window(
        &self,
        mutator: &ReclusterMutator,
        segments: Vec<SelectedReclusterSegment>,
        task_budget: usize,
    ) -> anyhow::Result<(u64, ReclusterParts)> {
        let live_segments = segments
            .iter()
            .map(|segment| (&segment.loc.location, segment.loc.segment_idx))
            .collect();
        let window = mutator
            .probe_candidate_window(
                segments.clone(),
                task_budget,
                Arc::new(Runtime::with_worker_threads(2, None)?),
                Arc::new(Semaphore::new(4)),
            )
            .await?;
        let count = window.task_count();
        assert!(
            count <= task_budget,
            "{count} candidates for {task_budget} slots"
        );
        if count == 0 {
            return Ok((0, ReclusterParts::default()));
        }

        // Compare tasks in score order, without trimming an over-budget plan.
        let mut selected = (0..count).collect::<Vec<_>>();
        selected.sort_by(|&a, &b| window.task_score(b).cmp_desc(&window.task_score(a)));
        let score = window.task_score(0);
        let (blocks, parts) = mutator
            .materialize_task_candidates(&live_segments, vec![(window, selected)])
            .await?;
        if parts.tasks.is_empty() {
            // A repack has one zero-cost candidate and retains all of its inputs.
            assert_eq!(count, 1);
            assert_eq!(score.selected_total_bytes, 0);
            assert_eq!(score.max_depth, 0);
            assert_eq!(score.average_depth, 0.0);
            assert!(blocks > 0);
            assert_eq!(parts.removed_segment_indexes.len(), segments.len());
            assert_eq!(blocks, parts.remained_blocks.len() as u64);
        } else {
            assert_eq!(parts.tasks.len(), count);
            let task_bytes = self.ctx.get_settings().get_recluster_block_size()? as usize;
            for task in &parts.tasks {
                assert!(task.total_bytes <= task_bytes);
            }
            assert_eq!(
                blocks,
                parts
                    .tasks
                    .iter()
                    .map(|t| t.parts.len() as u64)
                    .sum::<u64>()
            );
        }
        Ok((blocks, parts))
    }
}

fn task_part_counts(parts: &ReclusterParts) -> Vec<usize> {
    parts.tasks.iter().map(|task| task.parts.len()).collect()
}

/// Each source occurs exactly once, whether rewritten or retained.
fn source_locations(parts: &ReclusterParts) -> anyhow::Result<HashSet<&str>> {
    let mut sources = HashSet::new();
    for task in &parts.tasks {
        for part in &task.parts.partitions {
            let path = FuseBlockPartInfo::from_part(part)?.location.as_str();
            assert!(sources.insert(path), "duplicate rewrite source: {path}");
        }
    }
    for block in &parts.remained_blocks {
        let path = block.block_meta.location.0.as_str();
        assert!(sources.insert(path), "duplicate retained source: {path}");
    }
    Ok(sources)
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

#[tokio::test(flavor = "multi_thread")]
async fn test_recluster_joint_gain_selection() -> anyhow::Result<()> {
    let fixture = ReclusterFixture::setup(1000).await?;
    let thresholds = BlockThresholds::default();
    // Identical ranges, original-order sizes 600,600,400,400 and budget 1000:
    // joint-gain selection finds two pairs in either mode, including after
    // preparation separates a block with obsolete cluster-key statistics.
    for prepared in [false, true] {
        let cluster_key_id = u32::from(prepared);
        let mut blocks = Vec::new();
        if prepared {
            let mut old = make_recluster_block(0, 1, 100, 0, 1000, 100, 50);
            Arc::make_mut(&mut old).col_stats.insert(
                0,
                ColumnStatistics::new(Scalar::from(1i32), Scalar::from(100i32), 0, 100, None),
            );
            blocks.push(old);
        }
        blocks.extend([600, 600, 400, 400].into_iter().map(|size| {
            make_recluster_block(
                cluster_key_id,
                1,
                100,
                i32::from(prepared),
                1000,
                size,
                size / 2,
            )
        }));
        let segments = fixture
            .write_and_prune(
                TestFixture::default_table_schema(),
                [blocks],
                thresholds,
                cluster_key_id,
            )
            .await?;
        for mode in [Aggressive, Conservative] {
            let max_tasks = if prepared { 3 } else { 2 };
            let (block_count, parts) = fixture
                .plan_scalar(&segments, thresholds, cluster_key_id, max_tasks, mode)
                .await?;
            let case = format!("prepared={prepared}, mode={mode:?}");
            let expected_counts = if prepared { vec![2, 2, 1] } else { vec![2, 2] };
            assert_eq!(task_part_counts(&parts), expected_counts, "{case}");
            assert_eq!(block_count, if prepared { 5 } else { 4 }, "{case}");
            assert!(
                parts.tasks[..2]
                    .iter()
                    .all(|task| task.kind == ReclusterTaskKind::MergeBlocks),
                "{case}"
            );
            if prepared {
                assert_eq!(parts.tasks[2].kind, ReclusterTaskKind::SortBlocks, "{case}");
            }
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_recluster_does_not_fall_back_after_non_positive_gain() -> anyhow::Result<()> {
    let fixture = ReclusterFixture::setup(200).await?;
    // A chain of three ranges has avg depth 2. Only one pair fits in a task,
    // and merging either pair leaves its output overlapping the third block:
    // avg depth is still 2. Do not fall back to packing a zero-gain pair.
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);
    let segments = fixture
        .prune_ranges(&[vec![(1, 10), (5, 15), (14, 20)]], thresholds)
        .await?;
    for mode in [Aggressive, Conservative] {
        let (count, parts) = fixture
            .plan_scalar(&segments, thresholds, 0, 1, mode)
            .await?;
        assert_eq!(count, 0);
        assert!(parts.is_empty());
    }
    Ok(())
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

    // Newer append segments are prepended to the snapshot. Write matching data
    // first, then write 32 pruned segments so LIMIT scans an empty range first.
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
    let mut carry = ReclusterFinalCarry::default();
    let (parts, _) = fuse_table
        .do_recluster(
            ctx.clone(),
            Some(push_downs),
            Some(2),
            ReclusterMode::Conservative,
            &mut carry,
            &claimed_segments,
            None,
        )
        .await?
        .expect("recluster should read the later matching scan range");

    assert!(!parts.tasks.is_empty());
    assert!(
        parts
            .removed_segment_indexes
            .iter()
            .all(|segment_idx| *segment_idx >= 32)
    );
    assert!(
        !parts
            .removed_segment_indexes
            .iter()
            .any(|segment_idx| snapshot.segments[*segment_idx] == claimed_location)
    );

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_removed_segments_match_selected_blocks() -> anyhow::Result<()> {
    let fixture = ReclusterFixture::setup(1000).await?;
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);
    let segments = fixture
        .prune_ranges(
            &[
                vec![(1, 10), (2, 9), (12, 13)],
                vec![(20, 21), (22, 23)],
                vec![(30, 31), (32, 33)],
            ],
            thresholds,
        )
        .await?;
    assert_eq!(segments.len(), 3);
    let (block_num, parts) = fixture
        .plan_scalar(&segments, thresholds, 0, 1, Conservative)
        .await?;
    assert_eq!(block_num, 2);
    assert_eq!(task_part_counts(&parts), vec![2]);
    assert_eq!(parts.removed_segment_indexes, vec![0]);
    assert_eq!(parts.remained_blocks.len(), 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_compact_window_segments_repacks_untouched_segments() -> anyhow::Result<()> {
    let fixture = ReclusterFixture::setup(1000).await?;
    fixture.ctx.get_settings().set_setting(
        "enable_recluster_compact_window_segments".into(),
        "1".into(),
    )?;
    let ranges = [
        vec![(1, 10), (2, 9), (12, 13)],
        vec![(20, 21), (22, 23)],
        vec![(30, 31), (32, 33)],
    ];

    // (block_per_segment, removed segments, retained blocks). The task rewrites the
    // two overlapping blocks of segment 0. 7 blocks fit in 1 segment of 10 blocks,
    // so the untouched segments 1 and 2 are repacked too; with 3 blocks per segment
    // they need 3 segments, so only the touched segment is removed.
    for (block_per_segment, removed, retained) in [(10, vec![2, 1, 0], 5), (3, vec![0], 1)] {
        let thresholds = BlockThresholds::new(1000, 100, 100, block_per_segment);
        let segments = fixture.prune_ranges(&ranges, thresholds).await?;
        let (block_num, parts) = fixture
            .plan_scalar(&segments, thresholds, 0, 1, Aggressive)
            .await?;

        assert_eq!(block_num, 2, "block_per_segment={block_per_segment}");
        assert_eq!(task_part_counts(&parts), vec![2]);
        assert_eq!(
            parts.removed_segment_indexes, removed,
            "block_per_segment={block_per_segment}"
        );
        assert_eq!(
            parts.remained_blocks.len(),
            retained,
            "block_per_segment={block_per_segment}"
        );
    }

    Ok(())
}

/// Makes the default table, clustered by `a`, of `segments` segments of one block of two
/// rows each, then sets `block_per_segment` to 100: the blocks fit in a few segments.
async fn create_underfull_segments(fixture: &TestFixture, segments: usize) -> anyhow::Result<()> {
    fixture.create_default_database().await?;
    // Each segment stays as written.
    fixture
        .default_session()
        .get_settings()
        .set_setting("enable_compact_after_write".to_string(), "0".to_string())?;
    let table = format!(
        "{}.{}",
        fixture.default_db_name(),
        fixture.default_table_name()
    );
    for sql in [
        format!(
            "create table {table}(a int) cluster by (a) row_per_block = 2 block_per_segment = 1 \
             aggressive_recluster = 1"
        ),
        format!(
            "insert into {table} select number from numbers({})",
            segments * 2
        ),
        format!("alter table {table} set options(block_per_segment = 100)"),
    ] {
        fixture.execute_command(&sql).await?;
    }
    let table = fixture.latest_default_table().await?;
    let snapshot = FuseTable::try_from_table(table.as_ref())?
        .read_table_snapshot()
        .await?
        .unwrap();
    assert_eq!(snapshot.segments.len(), segments);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_compact_window_segments_repacks_every_window_of_the_range() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    create_underfull_segments(&fixture, 300).await?;
    let table = fixture.latest_default_table().await?;
    let fuse_table = FuseTable::try_from_table(table.as_ref())?;

    // The blocks do not overlap and are full, so there is no rewrite task. Without the
    // setting, one window is repacked as a repack-only candidate; with it, every window
    // of the scan range is, beyond the segments of one claim.
    for (setting, all_removed) in [("0", false), ("1", true)] {
        let ctx = fixture.new_query_ctx().await?;
        ctx.get_settings().set_setting(
            "enable_recluster_compact_window_segments".into(),
            setting.into(),
        )?;
        let ctx: Arc<dyn TableContext> = ctx;
        let (parts, _) = fuse_table
            .do_recluster(
                ctx,
                None,
                None,
                ReclusterMode::Aggressive,
                &mut ReclusterFinalCarry::default(),
                &HashSet::new(),
                None,
            )
            .await?
            .expect("the table has a snapshot");
        assert!(parts.tasks.is_empty(), "setting={setting}");
        let removed = parts.removed_segment_indexes.len();
        assert_eq!(
            removed == 300,
            all_removed,
            "setting={setting} removed={removed}"
        );
        assert!(
            all_removed || removed <= 128,
            "setting={setting} removed={removed}"
        );
        assert_eq!(parts.remained_blocks.len(), removed, "setting={setting}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_compact_window_segments_scans_when_carry_reaches_early_accept() -> anyhow::Result<()>
{
    let fixture = TestFixture::setup().await?;
    create_underfull_segments(&fixture, 96).await?;
    let table = format!(
        "{}.{}",
        fixture.default_db_name(),
        fixture.default_table_name()
    );
    // The 32 blocks of 2 rows of each window add up to one full block, which recluster
    // merges into one task as deep as its blocks, an early accept once the task bytes
    // reach 3/4 of the memory. Level-0 blocks that do not add up to a full block are left
    // to compaction.
    fixture
        .execute_command(&format!(
            "alter table {table} set options(row_per_block = 64)"
        ))
        .await?;
    let table = fixture.latest_default_table().await?;
    let fuse_table = FuseTable::try_from_table(table.as_ref())?;
    let summary = fuse_table
        .read_table_snapshot()
        .await?
        .unwrap()
        .summary
        .clone();
    let window_bytes = summary.uncompressed_byte_size / summary.block_count * 32;

    let round = |compact: &'static str| {
        let fixture = &fixture;
        async move {
            let ctx = fixture.new_query_ctx().await?;
            let settings = ctx.get_settings();
            // Two windows probed at once.
            settings.set_max_threads(8)?;
            settings.set_recluster_block_size(window_bytes)?;
            settings.set_setting(
                "enable_recluster_compact_window_segments".into(),
                compact.into(),
            )?;
            anyhow::Ok(ctx as Arc<dyn TableContext>)
        }
    };
    // The first round selects the task of one window and carries the other probed one,
    // whose task is an early accept.
    let mut carry = ReclusterFinalCarry::default();
    let (parts, _) = fuse_table
        .do_recluster(
            round("0").await?,
            None,
            None,
            ReclusterMode::Aggressive,
            &mut carry,
            &HashSet::new(),
            None,
        )
        .await?
        .expect("the table has a snapshot");
    assert_eq!(parts.tasks.len(), 1);
    assert_eq!(parts.removed_segment_indexes.len(), 32);

    // The carried task reaches the early accept target, so nothing is probed; the range
    // is scanned all the same, and its other windows are repacked.
    let (parts, _) = fuse_table
        .do_recluster(
            round("1").await?,
            None,
            None,
            ReclusterMode::Aggressive,
            &mut carry,
            &HashSet::new(),
            None,
        )
        .await?
        .expect("the table has a snapshot");
    assert_eq!(parts.tasks.len(), 1);
    assert_eq!(parts.removed_segment_indexes.len(), 96);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_compact_window_segments_final_claims_more_than_one_claim() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    create_underfull_segments(&fixture, 300).await?;
    fixture.default_session().get_settings().set_setting(
        "enable_recluster_compact_window_segments".to_string(),
        "1".to_string(),
    )?;
    let table = format!(
        "{}.{}",
        fixture.default_db_name(),
        fixture.default_table_name()
    );
    // The first round repacks all 300 segments: three segment claims.
    fixture
        .execute_command(&format!("alter table {table} recluster final"))
        .await?;

    let blocks: Vec<DataBlock> = fixture
        .execute_query(&format!(
            "select count(*) = 600 and sum(a) = 179700 from {table}"
        ))
        .await?
        .try_collect()
        .await?;
    assert_eq!(
        blocks[0].get_by_offset(0).index(0),
        Some(ScalarRef::Boolean(true))
    );
    let table = fixture.latest_default_table().await?;
    let snapshot = FuseTable::try_from_table(table.as_ref())?
        .read_table_snapshot()
        .await?
        .unwrap();
    assert_eq!(snapshot.summary.block_count, 300);
    assert_eq!(snapshot.segments.len(), 3);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_compacts_small_overlaps() -> anyhow::Result<()> {
    let fixture = ReclusterFixture::setup(1000).await?;
    // Three one-row blocks add up to a full block (3 rows), which recluster writes from
    // small level-0 blocks; fewer rows are left to compaction.
    let thresholds = BlockThresholds::new(3, 1 << 30, 1 << 30, 1000);
    let blocks = [(1, 3), (2, 4), (4, 5)]
        .map(|(min, max)| vec![make_recluster_block(0, min, max, 0, 1, 1, 1)]);
    let segments = fixture
        .write_and_prune(TestFixture::default_table_schema(), blocks, thresholds, 0)
        .await?;
    let (_, parts) = fixture
        .plan_scalar(&segments, thresholds, 0, 1, Conservative)
        .await?;
    assert_eq!(task_part_counts(&parts), vec![3]);
    assert_eq!(parts.tasks[0].kind, ReclusterTaskKind::MergeBlocks);
    // Compaction ranks all three blocks together, but at most two cover any key.
    assert_eq!(parts.tasks[0].overlap_depth, 2);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_recluster_task_kinds() -> anyhow::Result<()> {
    use ReclusterTaskKind::MergeBlocks;
    use ReclusterTaskKind::SortBlocks;

    let fixture = ReclusterFixture::setup(1000).await?;
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);
    // The old cluster key has valid physical column statistics but does not
    // certify row order under the current key. Include missing cluster stats too.
    for (case, key_ids, rows, bytes, budget, expected) in [
        ("ordered_small", vec![Some(1), Some(1)], 1, 1, 4, vec![(
            MergeBlocks,
            2,
        )]),
        ("mixed_small", vec![Some(0), Some(1)], 1, 1, 4, vec![(
            SortBlocks, 2,
        )]),
        ("old_singleton", vec![Some(0)], 1000, 100, 4, vec![(
            SortBlocks, 1,
        )]),
        ("missing_singleton", vec![None], 1000, 100, 4, vec![(
            SortBlocks, 1,
        )]),
        ("wrong_arity", vec![Some(1)], 1000, 100, 4, vec![(
            SortBlocks, 1,
        )]),
        // A range with min > max was written by an unsorted block: it is sorted again
        // instead of failing the depth calculation of its window.
        ("inverted_range", vec![Some(1)], 1000, 100, 4, vec![(
            SortBlocks, 1,
        )]),
        // Every inverted block of the window is found at once and packed into one task.
        (
            "inverted_ranges_with_ordered",
            vec![Some(1), Some(1), Some(1), Some(1)],
            1000,
            100,
            1,
            vec![(SortBlocks, 2)],
        ),
        (
            "mixed_large",
            vec![Some(0), None, Some(0), None, Some(1), Some(1)],
            1000,
            100,
            2,
            vec![(SortBlocks, 2), (SortBlocks, 2)],
        ),
        (
            "task_budget",
            vec![Some(0), None, Some(0)],
            1000,
            100,
            1,
            vec![(SortBlocks, 3)],
        ),
        (
            "task_byte_budget",
            vec![Some(0), None, Some(0)],
            1000,
            400,
            1,
            vec![(SortBlocks, 2)],
        ),
        ("over_memory", vec![Some(0)], 1000, 1001, 4, vec![]),
    ] {
        let mut blocks = Vec::new();
        for (index, key_id) in key_ids.into_iter().enumerate() {
            let mut block = make_recluster_block(key_id.unwrap_or(0), 1, 100, 0, rows, bytes, 50);
            let meta = Arc::make_mut(&mut block);
            if key_id.is_none() {
                meta.cluster_stats = None;
            } else if case == "wrong_arity" {
                meta.cluster_stats = Some(ClusterStatistics::new(1, vec![], vec![], 0));
            } else if case == "inverted_range"
                || case == "inverted_ranges_with_ordered" && index < 2
            {
                meta.cluster_stats = Some(ClusterStatistics::new(
                    1,
                    vec![Scalar::from(100i32)],
                    vec![Scalar::from(1i32)],
                    0,
                ));
            }
            meta.col_stats.insert(
                0,
                ColumnStatistics::new(Scalar::from(1i32), Scalar::from(100i32), 0, bytes, None),
            );
            blocks.push(block);
        }
        let segments = fixture
            .write_and_prune(
                TestFixture::default_table_schema(),
                [blocks.clone()],
                thresholds,
                1,
            )
            .await?;
        let (_, parts) = fixture
            .plan_scalar(&segments, thresholds, 1, budget, Conservative)
            .await?;
        let actual = parts
            .tasks
            .iter()
            .map(|task| (task.kind, task.parts.len()))
            .collect::<Vec<_>>();
        assert_eq!(actual, expected, "{case}");
        if !parts.is_empty() {
            let sources = blocks
                .iter()
                .map(|b| b.location.0.as_str())
                .collect::<HashSet<_>>();
            assert_eq!(source_locations(&parts)?, sources, "{case}");
        }
        for task in &parts.tasks {
            let decoded: ReclusterTask = serde_json::from_slice(&serde_json::to_vec(task)?)?;
            assert_eq!(decoded.kind, task.kind, "{case}");
            assert_eq!(decoded.parts, task.parts, "{case}");
            assert_eq!(decoded.total_rows, task.total_rows, "{case}");
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_sort_blocks_single_round_and_final() -> anyhow::Result<()> {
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
    // Two full blocks and a tail exceed the small-group limit.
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
    let mut block_rows = Vec::new();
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
            block_rows.push(block.row_count);
        }
    }
    block_rows.sort_unstable();
    assert_eq!(block_rows, [4, 5]);

    fixture
        .execute_command(&format!("alter table {name} recluster final"))
        .await?;
    let table = fixture.latest_default_table().await?;
    let fuse = FuseTable::try_from_table(table.as_ref())?;
    let snapshot = fuse.read_table_snapshot().await?.unwrap();
    assert_eq!(snapshot.summary.row_count, 9);
    for location in &snapshot.segments {
        let segment = SegmentInfoReader::new(fuse.get_operator(), fuse.schema())
            .read(&(location.0.clone(), location.1), &CachePolicy::BYPASS)
            .await?;
        assert!(segment.block_metas()?.iter().all(|block| {
            block
                .cluster_stats
                .as_ref()
                .is_some_and(|stats| stats.cluster_key_id == key_id)
        }));
    }
    fixture
        .execute_command(&format!("alter table {name} recluster final"))
        .await?;

    // A single placement must stay local even in a multi-node cluster. Assign
    // both nodes to a warehouse for SQL execution, but leave Flight endpoints
    // unset so an unnecessary Exchange fails.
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
    let (parts, before) = fuse
        .do_recluster(
            ctx.clone(),
            None,
            None,
            ReclusterMode::Conservative,
            &mut ReclusterFinalCarry::default(),
            &HashSet::new(),
            None,
        )
        .await?
        .expect("the obsolete cluster key requires one sort task");
    assert_eq!(parts.tasks.len(), 1);
    assert_eq!(parts.tasks[0].kind, ReclusterTaskKind::SortBlocks);
    assert_eq!(parts.task_batches, Some(vec![vec![0]]));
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
async fn test_repack_window_without_rewrite() -> anyhow::Result<()> {
    let fixture = ReclusterFixture::setup(1000).await?;
    fixture.ctx.get_settings().set_max_threads(2)?;
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);
    // Disjoint blocks need no rewrite; nested ones do, but no pair fits in 150 bytes.
    for (case, ranges, task_bytes, max_tasks) in [
        ("disjoint", [(1, 2), (3, 4), (5, 6)], 1000, 1),
        ("no_pair_fits", [(1, 10), (2, 9), (3, 8)], 150, 2),
    ] {
        fixture
            .ctx
            .get_settings()
            .set_recluster_block_size(task_bytes)?;
        let segments = fixture
            .prune_ranges(&ranges.map(|r| vec![r]), thresholds)
            .await?;
        let (blocks, parts) = fixture
            .plan_scalar(&segments, thresholds, 0, max_tasks, Conservative)
            .await?;
        assert_eq!(blocks, 3, "{case}");
        assert!(parts.tasks.is_empty(), "{case}");
        assert_eq!(parts.remained_blocks.len(), 3, "{case}");
        assert_eq!(parts.removed_segment_indexes.len(), 3, "{case}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_conservative_repack_unordered_window_without_rewrite() -> anyhow::Result<()> {
    let fixture = ReclusterFixture::setup(1000).await?;
    let thresholds = BlockThresholds::new(1000, 100, 100, 2);
    let segments = fixture
        .prune_ranges(&[vec![(3, 4), (1, 2)]], thresholds)
        .await?;
    let (_, parts) = fixture
        .plan_scalar(&segments, thresholds, 0, 1, Aggressive)
        .await?;
    assert!(parts.is_empty());

    let (blocks, parts) = fixture
        .plan_scalar(&segments, thresholds, 0, 1, Conservative)
        .await?;
    assert_eq!(blocks, 2);
    assert!(parts.tasks.is_empty());
    assert_eq!(parts.remained_blocks.len(), 2);
    assert_eq!(parts.removed_segment_indexes.len(), 1);
    Ok(())
}

fn window_sizes(windows: &[Vec<SelectedReclusterSegment>]) -> Vec<usize> {
    windows.iter().map(Vec::len).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn test_select_segments_covers_candidates() -> anyhow::Result<()> {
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
    let mutator = fixture.scalar_mutator(thresholds, 0, 1, Aggressive);
    // The trailing window is folded into the previous one, so a window may hold
    // more than the requested size.
    let windows = mutator.select_segments(&segments, 3)?;
    assert_eq!(windows.len(), 2);
    assert_window_coverage(&windows, 0..7);

    // Equal starts stay together until the hard cap, then split evenly.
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
        let windows = mutator.select_segments(&oversized_segments[..count], 32)?;
        assert_eq!(window_sizes(&windows), expected);
        assert_window_coverage(&windows, 0..count);
    }

    // RECLUSTER LIMIT 1 with distinct starts.
    let windows = mutator.select_segments(&segments, 1)?;
    assert_eq!(window_sizes(&windows), vec![1; 7]);
    assert_window_coverage(&windows, 0..7);

    let identical = fixture
        .prune_ranges(&[(1, 2); 4].map(|r| vec![r]), thresholds)
        .await?;
    let windows = mutator.select_segments(&identical, 2)?;
    assert_eq!(window_sizes(&windows), vec![4]);
    assert_window_coverage(&windows, 0..4);

    // The tail fold puts all five nested segments into a single window.
    let thresholds = BlockThresholds::new(1000, 100, 100, 1);
    let nested = [(1, 10), (2, 9), (3, 8), (4, 7), (5, 6)].map(|r| vec![r]);
    let segments = fixture.prune_ranges(&nested, thresholds).await?;
    let mutator = fixture.scalar_mutator(thresholds, 0, 1, Aggressive);
    let windows = mutator.select_segments(&segments, 3)?;
    assert_eq!(window_sizes(&windows), vec![5]);
    assert_window_coverage(&windows, 0..5);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_scalar_segment_selection_does_not_cross_partitions() -> anyhow::Result<()> {
    let fixture = ReclusterFixture::setup(1000).await?;
    let thresholds = BlockThresholds::new(1000, 100, 100, 1);
    let blocks = [(1, 1, 10), (2, 1, 10), (1, 2, 9), (2, 2, 9)].map(|(partition, min, max)| {
        vec![with_partition(
            make_recluster_block(0, min, max, 0, 1000, 100, 100),
            partition,
        )]
    });
    let segments = fixture
        .write_and_prune(TestFixture::default_table_schema(), blocks, thresholds, 0)
        .await?;
    let mutator = ReclusterMutator::new(
        fixture.ctx.clone(),
        fixture.operator.clone(),
        TestFixture::default_table_schema(),
        vec![test_cluster_key_expr()],
        1.0,
        thresholds,
        cluster_key_info(0),
        1,
        1,
        Aggressive,
        None,
    );
    let windows = mutator.select_segments(&segments, 8)?;
    assert_eq!(window_sizes(&windows), vec![2, 2]);
    assert_partition_isolated(&windows, 4);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_select_segments_normal_conservative() -> anyhow::Result<()> {
    let fixture = ReclusterFixture::setup(1000).await?;
    fixture.ctx.get_settings().set_max_threads(2)?;
    let thresholds = BlockThresholds::new(1000, 100, 100, 2);
    let segments = fixture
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
    let aggressive = fixture.scalar_mutator(thresholds, 0, 1, Aggressive);
    let windows = aggressive.select_segments(&segments, 2)?;
    assert_eq!(window_sizes(&windows), vec![4, 3, 3]);
    assert_window_coverage(&windows, 0..10);

    let conservative = fixture.scalar_mutator(thresholds, 0, 1, Conservative);
    let windows = conservative.select_segments(&segments, 2)?;
    assert_eq!(window_sizes(&windows), vec![4]);
    assert_window_coverage(&windows, 0..4);

    let segments = fixture
        .prune_ranges(&[vec![(1, 2)], vec![(3, 4)], vec![(5, 6)]], thresholds)
        .await?;
    let windows = conservative.select_segments(&segments, 2)?;
    assert_eq!(window_sizes(&windows), vec![3]);
    assert_window_coverage(&windows, 0..3);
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
    /// Each block has tenant stats and an L2 sphere on the embedding.
    async fn vector_segments(
        &self,
        blocks_by_segment: &[Vec<VectorBlockStatsSpec>],
        partitions: Option<&[i32]>,
        scalar_cluster_stats: bool,
        thresholds: BlockThresholds,
        level: i32,
    ) -> anyhow::Result<Vec<PrunedSegment>> {
        if let Some(partitions) = partitions {
            assert_eq!(partitions.len(), blocks_by_segment.len());
        }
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

    fn vector_mutator(
        &self,
        thresholds: BlockThresholds,
        cluster_key_id: u32,
        partition_key_count: usize,
        mode: ReclusterMode,
        with_scalar_key: bool,
    ) -> ReclusterMutator {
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
        ReclusterMutator::new(
            self.ctx.clone(),
            self.operator.clone(),
            vector_recluster_schema(),
            exprs,
            1.0,
            thresholds,
            cluster_key_info(cluster_key_id),
            partition_key_count,
            1,
            mode,
            Some(VectorClusterInfo {
                key_index: usize::from(with_scalar_key),
                column_id: 1,
                column_name: "embedding".to_string(),
                dimension: 2,
                distance_type: VectorDistanceType::L2,
            }),
        )
    }
}

fn vector_overlap_window(
    mutator: &ReclusterMutator,
    segments: &[PrunedSegment],
) -> anyhow::Result<Option<Vec<SelectedReclusterSegment>>> {
    let windows = mutator.select_segments(segments, 8)?;
    Ok(windows.into_iter().find(|window| {
        window.len() == 2
            && window
                .iter()
                .map(|s| s.loc.segment_idx)
                .collect::<HashSet<_>>()
                == HashSet::from([0, 1])
    }))
}

#[tokio::test(flavor = "multi_thread")]
async fn test_recluster_mutator_vector_mixed_key_overlap_selection() -> anyhow::Result<()> {
    let fixture = ReclusterFixture::setup(1000).await?;
    fixture.ctx.get_settings().set_max_threads(2)?;
    let thresholds = BlockThresholds::new(1000, 100, 100, 1);
    let segments = fixture
        .vector_segments(
            &[
                vec![(1, 1, [0.0, 0.0], 1.0)],
                vec![(1, 1, [0.5, 0.0], 1.0)],
                // Vector sphere overlaps with segment 0/1, but scalar range does not.
                vec![(2, 2, [0.5, 0.0], 1.0)],
                // Scalar range overlaps with segment 0/1, but vector sphere does not.
                vec![(1, 1, [10.0, 0.0], 1.0)],
            ],
            None,
            true,
            thresholds,
            0,
        )
        .await?;

    // Cover both vector overlap and shared small-block compaction, with current
    // and obsolete cluster-key stats. Never split into scalar singleton sorts.
    for (current_key_id, thresholds) in [
        (0, thresholds),
        (1, thresholds),
        (0, BlockThresholds::new(10000, 10000, 10000, 1)),
    ] {
        let mutator = fixture.vector_mutator(thresholds, current_key_id, 0, Conservative, true);
        let window = vector_overlap_window(&mutator, &segments)?.expect("overlapping spheres");
        let (block_num, parts) = fixture.materialize_window(&mutator, window, 1).await?;
        assert_eq!(block_num, 2);
        assert_eq!(task_part_counts(&parts), vec![2]);
        assert_eq!(parts.tasks[0].kind, ReclusterTaskKind::SortBlocks);
    }

    // Same scalar range, disjoint spheres in ONE segment: scalar joint gain
    // must not bypass the vector strategy.
    let segments = fixture
        .vector_segments(
            &[vec![
                (1, 1, [0.0, 0.0], 1.0),
                (1, 1, [10.0, 0.0], 1.0),
                (1, 1, [20.0, 0.0], 1.0),
            ]],
            None,
            true,
            thresholds,
            0,
        )
        .await?;
    let mutator = fixture.vector_mutator(thresholds, 0, 0, Aggressive, true);
    let mut windows = mutator.select_segments(&segments, 8)?;
    assert_eq!(window_sizes(&windows), vec![1]);
    let (block_num, parts) = fixture
        .materialize_window(&mutator, windows.remove(0), 1)
        .await?;
    assert_eq!(block_num, 0);
    assert!(parts.is_empty());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_recluster_mutator_vector_only_overlap_selection() -> anyhow::Result<()> {
    let fixture = ReclusterFixture::setup(1000).await?;
    fixture.ctx.get_settings().set_max_threads(2)?;
    let thresholds = BlockThresholds::new(1000, 100, 100, 1);

    // (level, full pass of RECLUSTER FINAL)
    for (level, full_pass) in [(0, false), (1, false), (2, false), (1, true), (2, true)] {
        let segments = fixture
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
            let mut blocks = HashSet::new();
            for (_, segment) in &segments {
                for block in segment.block_metas()? {
                    blocks.insert(block.location.0.clone());
                }
            }
            Some(Arc::new(blocks))
        } else {
            None
        };

        // Vector output can be small: level >= 1 must be skipped by both
        // overlap selection and the shared compaction shortcut outside FINAL.
        let large = BlockThresholds::new(10000, 10000, 10000, 1);
        for (mutator_thresholds, mode) in [
            (thresholds, Conservative),
            (large, Conservative),
            (thresholds, Aggressive),
            (large, Aggressive),
        ] {
            let mutator = fixture
                .vector_mutator(mutator_thresholds, 0, 0, mode, false)
                .with_vector_full_pass(full_pass_blocks.clone());
            let vector_window = vector_overlap_window(&mutator, &segments)?;
            if level > 0 && !full_pass {
                if let Some(window) = vector_window {
                    let (_, parts) = fixture.materialize_window(&mutator, window, 1).await?;
                    assert!(parts.tasks.is_empty());
                }
                continue;
            }
            let case = format!("level {level}, full pass {full_pass}, mode {mode:?}");
            let (block_num, parts) = fixture
                .materialize_window(&mutator, vector_window.expect(&case), 1)
                .await?;
            // Also two blocks at level 2, which recluster otherwise leaves alone.
            assert_eq!(block_num, 2, "{case}");
            assert_eq!(task_part_counts(&parts), vec![2], "{case}");
            assert_eq!(parts.tasks[0].kind, ReclusterTaskKind::SortBlocks);
            // The full pass uses level-1 input regardless of the original levels,
            // so its output stays bounded at level 2.
            assert_eq!(
                parts.tasks[0].level,
                if full_pass { 1 } else { 0 },
                "{case}"
            );
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_vector_segment_selection_does_not_cross_partitions() -> anyhow::Result<()> {
    let fixture = ReclusterFixture::setup(1000).await?;
    let thresholds = BlockThresholds::new(1000, 100, 100, 1);
    let segments = fixture
        .vector_segments(
            &[
                vec![(1, 1, [0.0, 0.0], 1.0)],
                vec![(1, 1, [0.5, 0.0], 1.0)],
                // This sphere overlaps segments 0 and 1, but belongs to another partition.
                vec![(1, 1, [0.25, 0.0], 1.0)],
                // These two are handled by the non-overlap window path.
                vec![(1, 1, [100.0, 0.0], 1.0)],
                vec![(1, 1, [200.0, 0.0], 1.0)],
            ],
            Some(&[1, 1, 2, 1, 2]),
            false,
            thresholds,
            0,
        )
        .await?;
    let mutator = fixture.vector_mutator(thresholds, 0, 1, Aggressive, false);
    let windows = mutator.select_segments(&segments, 8)?;
    assert_partition_isolated(&windows, 5);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_hotspot_task_shapes() -> anyhow::Result<()> {
    struct HotspotCase {
        name: &'static str,
        // One (min, max, bytes) entry per block, grouped by segment.
        segments: Vec<Vec<(i32, i32, u64)>>,
        task_bytes: u64,
        thresholds: BlockThresholds,
        max_tasks: usize,
        // Sorted (block count, logical bytes, overlap depth) per task.
        expected: Vec<(usize, usize, usize)>,
    }

    let fixture = ReclusterFixture::setup(1000).await?;
    let single = |blocks: &[(i32, i32, u64)]| blocks.iter().map(|&b| vec![b]).collect();
    let side_and_hotspot = |count| {
        let mut segments = vec![vec![(1, 39, 15)], vec![(2, 39, 15)]];
        segments.extend(vec![vec![(40, 60, 20)]; count]);
        segments.extend([vec![(61, 90, 15)], vec![(61, 89, 15)]]);
        segments
    };
    let regular = BlockThresholds::new(1000, 100, 100, 1);
    let small = BlockThresholds::new(1000, 10, 100, 1000);
    for case in [
        // Select the deepest peak and the independent pair, not the (20, 30) side block.
        HotspotCase {
            name: "independent peaks",
            segments: single(&[
                (1, 39, 100),
                (2, 10, 100),
                (3, 9, 100),
                (20, 30, 100),
                (50, 60, 100),
                (51, 59, 100),
            ]),
            task_bytes: 1000,
            thresholds: regular,
            max_tasks: 2,
            expected: vec![(2, 200, 2), (3, 300, 3)],
        },
        // Each block overlaps only its neighbours, so depth stays at two.
        HotspotCase {
            name: "chain",
            segments: (0..6).map(|i| vec![(10 * i, 10 * i + 11, 100)]).collect(),
            task_bytes: 1000,
            thresholds: regular,
            max_tasks: 1,
            expected: vec![(6, 600, 2)],
        },
        HotspotCase {
            name: "three full tasks despite four slots",
            segments: vec![vec![(1, 100, 10); 10]; 30],
            task_bytes: 1000,
            thresholds: BlockThresholds::new(1000, 10, 10, 1000),
            max_tasks: 4,
            expected: vec![(100, 1000, 100); 3],
        },
        HotspotCase {
            name: "skip 90-byte singleton to fit 40 + 40 + 20",
            segments: single(&[(1, 10, 40), (2, 9, 40), (3, 8, 90), (4, 7, 20)]),
            task_bytes: 100,
            thresholds: BlockThresholds::new(1000, 100, 100, 10),
            max_tasks: 2,
            expected: vec![(3, 100, 3)],
        },
        // A side block fits but would widen the output range and lose gain.
        HotspotCase {
            name: "no side expansion",
            segments: side_and_hotspot(4),
            task_bytes: 100,
            thresholds: small,
            max_tasks: 2,
            expected: vec![(4, 80, 4)],
        },
        // The last block joins the plateau after the first peak at 20.
        HotspotCase {
            name: "keep the whole plateau",
            segments: single(&[(10, 20, 30), (10, 40, 30), (20, 40, 20), (30, 50, 10)]),
            task_bytes: 100,
            thresholds: small,
            max_tasks: 2,
            expected: vec![(4, 90, 3)],
        },
        // Two full runs win on joint gain. A spare slot need not take the tail.
        HotspotCase {
            name: "leave hotspot tail for later",
            segments: side_and_hotspot(11),
            task_bytes: 100,
            thresholds: small,
            max_tasks: 3,
            expected: vec![(5, 100, 5); 2],
        },
    ] {
        fixture
            .ctx
            .get_settings()
            .set_recluster_block_size(case.task_bytes)?;
        let blocks = case.segments.into_iter().map(|segment| {
            segment
                .into_iter()
                .map(|(min, max, bytes)| make_recluster_block(0, min, max, 0, 1000, bytes, bytes))
                .collect()
        });
        let segments = fixture
            .write_and_prune(
                TestFixture::default_table_schema(),
                blocks,
                case.thresholds,
                0,
            )
            .await?;
        for mode in [Aggressive, Conservative] {
            let (count, parts) = fixture
                .plan_scalar(&segments, case.thresholds, 0, case.max_tasks, mode)
                .await?;
            let label = format!("{}, {mode:?}", case.name);
            let mut tasks = parts
                .tasks
                .iter()
                .map(|task| {
                    assert_eq!(task.kind, ReclusterTaskKind::MergeBlocks, "{label}");
                    (task.parts.len(), task.total_bytes, task.overlap_depth)
                })
                .collect::<Vec<_>>();
            tasks.sort_unstable();
            assert_eq!(tasks, case.expected, "{label}");
            assert_eq!(source_locations(&parts)?.len(), count as usize, "{label}");
        }
    }
    Ok(())
}

/// Each (level, logical bytes) pair describes a single-block segment.
async fn plan_levels(
    fixture: &ReclusterFixture,
    level_sizes: impl IntoIterator<Item = (i32, u64)>,
    max_tasks: usize,
    mode: ReclusterMode,
) -> anyhow::Result<(u64, ReclusterParts)> {
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);
    let blocks = level_sizes.into_iter().map(|(level, bytes)| {
        vec![make_recluster_block(
            0,
            1,
            100,
            level,
            1000,
            bytes,
            bytes / 2,
        )]
    });
    let segments = fixture
        .write_and_prune(TestFixture::default_table_schema(), blocks, thresholds, 0)
        .await?;
    fixture
        .plan_scalar(&segments, thresholds, 0, max_tasks, mode)
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_level_groups() -> anyhow::Result<()> {
    let fixture = ReclusterFixture::setup(1000).await?;
    // Inputs: (level, block count). Expected: (output level, block count) in
    // score order. An empty task list means the whole window is repacked.
    for (mode, inputs, max_tasks, expected) in [
        // The lone level-0 block has no partner; the deepest group wins the slot.
        (Conservative, vec![(0, 1), (1, 3), (2, 10)], 1, vec![(
            3, 10,
        )]),
        (Conservative, vec![(1, 3), (2, 4)], 2, vec![(3, 4), (2, 3)]),
        // Level 0 stays isolated. Level 2 owns exactly half the merged bytes.
        (Aggressive, vec![(0, 1), (1, 1), (2, 1)], 1, vec![(3, 2)]),
        // Low maturity gets the candidate budget before a tied high level.
        (Aggressive, vec![(1, 8), (4, 8)], 1, vec![(2, 8)]),
        (Aggressive, vec![(2, 2)], 1, vec![]),
        (Aggressive, vec![(3, 3), (4, 3)], 2, vec![(4, 3), (5, 3)]),
        (Aggressive, vec![(4, 3), (8, 3)], 2, vec![(5, 3), (9, 3)]),
        (Aggressive, vec![(32, 3)], 1, vec![]),
    ] {
        let label = format!("{mode:?}, levels={inputs:?}, max_tasks={max_tasks}");
        let level_sizes = inputs
            .iter()
            .flat_map(|&(level, count)| std::iter::repeat_n((level, 100), count));
        let (blocks, parts) = plan_levels(&fixture, level_sizes, max_tasks, mode).await?;
        let mut tasks = parts
            .tasks
            .iter()
            .map(|task| (task.level + 1, task.parts.len()))
            .collect::<Vec<_>>();
        // Tied high levels can be returned in either order.
        if mode == Aggressive {
            tasks.sort_unstable();
        }
        assert_eq!(tasks, expected, "{label}");
        if expected.is_empty() {
            let total = inputs.iter().map(|(_, count)| count).sum::<usize>();
            assert_eq!(blocks, total as u64, "{label}");
            assert_eq!(parts.remained_blocks.len(), total, "{label}");
            assert_eq!(parts.removed_segment_indexes.len(), total, "{label}");
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_final_low_maturity_level_uses_block_size_ratio() -> anyhow::Result<()> {
    let fixture = ReclusterFixture::setup(1000).await?;
    for (level_sizes, expected_output_level) in [
        ([(1, 100), (1, 100), (3, 100)], 3),
        ([(1, 100), (3, 100), (3, 100)], 4),
        ([(1, 100), (2, 100), (3, 100)], 3),
        // Below half versus exactly half; block count is unchanged.
        ([(1, 100), (1, 100), (3, 199)], 3),
        ([(1, 100), (1, 100), (3, 200)], 4),
    ] {
        let (block_num, parts) = plan_levels(&fixture, level_sizes, 1, Aggressive).await?;
        assert_eq!(block_num, 3);
        assert_eq!(parts.tasks.len(), 1);
        assert_eq!(
            parts.tasks[0].level + 1,
            expected_output_level,
            "{level_sizes:?}"
        );

        // One representative check is enough for the input IO distribution.
        if level_sizes == [(1, 100), (1, 100), (3, 200)] {
            assert_eq!(parts.tasks[0].input_level_stats, vec![
                ClusterLevelLogStats {
                    level: Some(1),
                    block_count: 2,
                    row_count: 2000,
                    block_size: 200,
                    file_size: 100
                },
                ClusterLevelLogStats {
                    level: Some(3),
                    block_count: 1,
                    row_count: 1000,
                    block_size: 200,
                    file_size: 100
                },
            ]);
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_max_level_blocks_are_never_rewritten() -> anyhow::Result<()> {
    let fixture = ReclusterFixture::setup(1000).await?;
    // min_rows_per_block = 800, min_bytes_per_block = 80.
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);
    // Terminal-level blocks stay excluded regardless of size. Narrow-table
    // blocks (rows just below the minimum, bytes far below it) and tiny
    // fragments both used to be reselected by size-based exceptions, and
    // rewriting them produced blocks of the same shape, so RECLUSTER FINAL
    // looped until timeout.
    for (row_count, block_size, file_size) in [(780, 50, 50), (100, 10, 10)] {
        let blocks = (0..3).map(|_| {
            vec![make_recluster_block(
                0, 1, 100, 32, row_count, block_size, file_size,
            )]
        });
        let segments = fixture
            .write_and_prune(TestFixture::default_table_schema(), blocks, thresholds, 0)
            .await?;
        let (_, parts) = fixture
            .plan_scalar(&segments, thresholds, 0, 1, Aggressive)
            .await?;
        assert!(
            parts.tasks.is_empty(),
            "{row_count} rows, {block_size} bytes"
        );
        assert_eq!(parts.remained_blocks.len(), 3);
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_safety_for_recluster() -> anyhow::Result<()> {
    let fixture = ReclusterFixture::setup(300).await?;
    let thresholds = BlockThresholds::new(5, 1024, 100, 5);
    let mut rand = StdRng::seed_from_u64(0x5eed);
    for round in 1..10 {
        let number_of_segments: usize = rand.gen_range(1..10);
        let max_tasks: usize = rand.gen_range(1..5);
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
            .prune(TestFixture::default_table_schema(), locations)
            .await?;
        let aggressive = fixture.scalar_mutator(thresholds, 0, max_tasks, Aggressive);
        let conservative = fixture.scalar_mutator(thresholds, 0, max_tasks, Conservative);
        let windows = aggressive.select_segments(&segments, 8)?;
        // Only full segments of constant-key blocks are excluded.
        let expected = segments.iter().filter_map(|(loc, info)| {
            let full = info.summary.block_count as usize >= thresholds.block_per_segment;
            let constant = info
                .summary
                .cluster_stats
                .as_ref()
                .is_some_and(|stats| stats.cluster_key_id == 0 && stats.level < 0);
            (!(full && constant)).then_some(loc.segment_idx)
        });
        assert_window_coverage(&windows, expected);

        for window in windows {
            for mutator in [&aggressive, &conservative] {
                let (_, parts) = fixture
                    .materialize_window(mutator, window.clone(), max_tasks)
                    .await?;
                let mut expected = HashSet::new();
                for &idx in &parts.removed_segment_indexes {
                    for block in &segment_infos[idx].blocks {
                        assert!(
                            expected.insert(block.location.0.as_str()),
                            "duplicate input in round {round}"
                        );
                    }
                }
                assert_eq!(source_locations(&parts)?, expected, "round {round}");
            }
        }
    }
    Ok(())
}
