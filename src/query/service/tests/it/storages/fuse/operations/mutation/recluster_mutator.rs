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
use databend_common_expression::FromData;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::types::DataType;
use databend_common_expression::types::F32;
use databend_common_expression::types::Int32Type;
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
use databend_common_storages_fuse::operations::ReclusterCandidateWindow;
use databend_common_storages_fuse::operations::ReclusterFinalCarry;
use databend_common_storages_fuse::operations::ReclusterMode;
use databend_common_storages_fuse::operations::ReclusterMutator;
use databend_common_storages_fuse::operations::ReclusterTaskBudget;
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

fn test_cluster_key_exprs() -> Vec<Expr<usize>> {
    vec![test_cluster_key_expr()]
}

fn test_cluster_schema() -> TableSchemaRef {
    TestFixture::default_table_schema()
}

fn new_test_mutator(
    ctx: Arc<dyn TableContext>,
    data_accessor: opendal::Operator,
    schema: TableSchemaRef,
    thresholds: BlockThresholds,
    cluster_key_id: u32,
    max_tasks: usize,
    mode: ReclusterMode,
) -> ReclusterMutator {
    ReclusterMutator::new(
        ctx,
        data_accessor,
        schema,
        test_cluster_key_exprs(),
        1.0,
        thresholds,
        ClusterKeyInfo::new((cluster_key_id, "(c0)".to_string()), ClusterType::Linear),
        0,
        max_tasks,
        mode,
        None,
    )
}

async fn segment_pruning(
    ctx: &Arc<dyn TableContext>,
    schema: TableSchemaRef,
    data_accessor: opendal::Operator,
    locations: Vec<meta::Location>,
) -> anyhow::Result<Vec<(SegmentLocation, Arc<CompactSegmentInfo>)>> {
    let (pruning_ctx, segment_pruner, max_concurrency) =
        FuseTable::create_recluster_segment_pruner(
            ctx,
            Default::default(),
            schema,
            data_accessor,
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

async fn write_recluster_segment(
    data_accessor: &opendal::Operator,
    location_generator: &TableMetaLocationGenerator,
    blocks: Vec<Arc<BlockMeta>>,
    thresholds: BlockThresholds,
    cluster_key_id: u32,
) -> anyhow::Result<meta::Location> {
    let block_refs = blocks
        .iter()
        .map(|block| block.as_ref())
        .collect::<Vec<_>>();
    let cluster_key_info =
        ClusterKeyInfo::new((cluster_key_id, "(c0)".to_string()), ClusterType::Linear);
    let statistics = reduce_block_metas(&block_refs, thresholds, Some(&cluster_key_info))?;
    let segment = SegmentInfo::new(blocks, statistics);
    let segment_location = location_generator
        .gen_segment_info_location(TestFixture::default_table_meta_timestamps(), false);
    segment.write_meta(data_accessor, &segment_location).await?;
    Ok((segment_location, SegmentInfo::VERSION))
}

/// Writes one segment per entry of `segments`: level-0 blocks of `rows` rows and
/// `bytes` bytes over the given ranges of cluster key 0.
async fn write_segments(
    data_accessor: &opendal::Operator,
    segments: &[Vec<(i32, i32)>],
    rows: u64,
    bytes: u64,
    thresholds: BlockThresholds,
) -> anyhow::Result<Vec<meta::Location>> {
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());
    let mut locations = Vec::with_capacity(segments.len());
    for ranges in segments {
        let blocks = ranges
            .iter()
            .map(|&(min, max)| make_recluster_block(0, min, max, 0, rows, bytes, bytes))
            .collect();
        locations.push(
            write_recluster_segment(data_accessor, &location_generator, blocks, thresholds, 0)
                .await?,
        );
    }
    Ok(locations)
}

/// `write_segments` with blocks of 1000 rows and 100 bytes.
async fn write_ranges(
    data_accessor: &opendal::Operator,
    segments: &[Vec<(i32, i32)>],
    thresholds: BlockThresholds,
) -> anyhow::Result<Vec<meta::Location>> {
    write_segments(data_accessor, segments, 1000, 100, thresholds).await
}

async fn prune_ranges(
    ctx: &Arc<dyn TableContext>,
    data_accessor: &opendal::Operator,
    segments: &[Vec<(i32, i32)>],
    thresholds: BlockThresholds,
) -> anyhow::Result<Vec<(SegmentLocation, Arc<CompactSegmentInfo>)>> {
    let locations = write_ranges(data_accessor, segments, thresholds).await?;
    segment_pruning(ctx, test_cluster_schema(), data_accessor.clone(), locations).await
}

fn test_vector_cluster_key_expr() -> Expr<usize> {
    Expr::ColumnRef(ColumnRef {
        span: None,
        data_type: DataType::Vector(VectorDataType::Float32(2)),
        id: 1,
        display_name: "embedding".to_string(),
    })
}

fn vector_column_stats(centroid: [f32; 2], radius: f32) -> VectorColumnStatistics {
    VectorColumnStatistics {
        centroid: centroid.into_iter().map(F32::from).collect(),
        radius: F32::from(radius),
        row_count: 1,
    }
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
type VectorSegmentStatsSpec = Vec<VectorBlockStatsSpec>;

/// Writes one segment per entry of 1000-row, 100-byte blocks with tenant stats and an
/// L2 sphere on the embedding.
async fn gen_recluster_segments_by_vector_stats(
    data_accessor: &opendal::Operator,
    blocks_by_segment: &[VectorSegmentStatsSpec],
    partitions: Option<&[i32]>,
    scalar_cluster_stats: bool,
    thresholds: BlockThresholds,
    level: i32,
) -> anyhow::Result<Vec<meta::Location>> {
    if let Some(partitions) = partitions {
        assert_eq!(partitions.len(), blocks_by_segment.len());
    }
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());
    let mut segment_locations = Vec::with_capacity(blocks_by_segment.len());
    for (segment_index, blocks_spec) in blocks_by_segment.iter().enumerate() {
        let mut blocks = Vec::with_capacity(blocks_spec.len());
        for &(tenant_min, tenant_max, centroid, radius) in blocks_spec {
            let mut block = make_recluster_block(0, tenant_min, tenant_max, level, 1000, 100, 100);
            let meta = Arc::make_mut(&mut block);
            if !scalar_cluster_stats {
                meta.cluster_stats = Some(ClusterStatistics::new(0, vec![], vec![], level));
            }
            meta.col_stats.insert(
                0,
                ColumnStatistics::new(
                    Scalar::from(tenant_min),
                    Scalar::from(tenant_max),
                    0,
                    4,
                    Some(1),
                ),
            );
            meta.vector_stats = Some(HashMap::from([(
                (1, VectorDistanceType::L2),
                vector_column_stats(centroid, radius),
            )]));
            blocks.push(match partitions {
                Some(partitions) => with_partition(block, partitions[segment_index]),
                None => block,
            });
        }
        segment_locations.push(
            write_recluster_segment(data_accessor, &location_generator, blocks, thresholds, 0)
                .await?,
        );
    }
    Ok(segment_locations)
}

/// A mutator on the embedding, keyed after the tenant when `with_scalar_key`.
fn new_vector_mutator(
    ctx: Arc<dyn TableContext>,
    data_accessor: opendal::Operator,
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
    exprs.push(test_vector_cluster_key_expr());
    ReclusterMutator::new(
        ctx,
        data_accessor,
        vector_recluster_schema(),
        exprs,
        1.0,
        thresholds,
        ClusterKeyInfo::new((cluster_key_id, "(c0)".to_string()), ClusterType::Linear),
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

/// Plans single-block segments of `(level, count)` blocks of 100 bytes each.
async fn materialize_segments_by_level_with_mode(
    level_counts: &[(i32, usize)],
    thresholds: BlockThresholds,
    max_tasks: usize,
    mode: ReclusterMode,
) -> anyhow::Result<(u64, ReclusterParts)> {
    let level_sizes = level_counts
        .iter()
        .flat_map(|&(level, count)| std::iter::repeat_n((level, 100), count))
        .collect::<Vec<_>>();
    materialize_segments_by_level_and_size(&level_sizes, thresholds, max_tasks, mode).await
}

/// Plans one single-block segment of 1000 rows per `(level, block_size)`.
async fn materialize_segments_by_level_and_size(
    level_sizes: &[(i32, u64)],
    thresholds: BlockThresholds,
    max_tasks: usize,
    mode: ReclusterMode,
) -> anyhow::Result<(u64, ReclusterParts)> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_recluster_block_size(1000)?;
    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());
    let mut segment_locations = Vec::with_capacity(level_sizes.len());
    for &(level, block_size) in level_sizes {
        let block = make_recluster_block(0, 1, 100, level, 1000, block_size, block_size / 2);
        segment_locations.push(
            write_recluster_segment(
                &data_accessor,
                &location_generator,
                vec![block],
                thresholds,
                0,
            )
            .await?,
        );
    }
    let (_, block_num, parts) = materialize_segment_locations_with_mode(
        ctx,
        data_accessor,
        segment_locations,
        thresholds,
        0,
        max_tasks,
        1000,
        mode,
    )
    .await?;
    Ok((block_num, parts))
}

async fn materialize_segment_locations_with_mode(
    ctx: Arc<dyn TableContext>,
    data_accessor: opendal::Operator,
    segment_locations: Vec<meta::Location>,
    thresholds: BlockThresholds,
    cluster_key_id: u32,
    max_tasks: usize,
    max_segments: usize,
    mode: ReclusterMode,
) -> anyhow::Result<(usize, u64, ReclusterParts)> {
    let schema = test_cluster_schema();
    let compact_segments = segment_pruning(
        &ctx,
        schema.clone(),
        data_accessor.clone(),
        segment_locations,
    )
    .await?;

    let mutator = new_test_mutator(
        ctx.clone(),
        data_accessor.clone(),
        schema.clone(),
        thresholds,
        cluster_key_id,
        max_tasks,
        mode,
    );

    let segment_windows = mutator.select_segments(&compact_segments, max_segments)?;
    let mut selected_segments = 0;
    let mut block_num = 0;
    let mut parts = ReclusterParts::default();
    for selected_segs in segment_windows {
        selected_segments = selected_segs.len();
        let (candidate_block_num, candidate_parts) =
            materialize_candidate_window(&mutator, selected_segs, max_tasks).await?;
        if !candidate_parts.is_empty() {
            block_num = candidate_block_num;
            parts = candidate_parts;
            break;
        }
    }
    Ok((selected_segments, block_num, parts))
}

async fn probe(
    mutator: &ReclusterMutator,
    selected_segs: Vec<SelectedReclusterSegment>,
    task_budget: usize,
) -> anyhow::Result<ReclusterCandidateWindow> {
    let decode_runtime = Arc::new(Runtime::with_worker_threads(2, None)?);
    let decode_semaphore = Arc::new(Semaphore::new(4));
    Ok(mutator
        .probe_candidate_window(selected_segs, task_budget, decode_runtime, decode_semaphore)
        .await?)
}

async fn materialize_candidate_window(
    mutator: &ReclusterMutator,
    selected_segs: Vec<SelectedReclusterSegment>,
    task_budget: usize,
) -> anyhow::Result<(u64, ReclusterParts)> {
    let segment_indexes = selected_segs
        .iter()
        .map(|segment| (segment.loc.location.clone(), segment.loc.segment_idx))
        .collect::<HashMap<_, _>>();
    let window = probe(mutator, selected_segs, task_budget).await?;
    if window.task_count() == 0 {
        return Ok((0, ReclusterParts::default()));
    }

    let live_segments = segment_indexes
        .iter()
        .map(|(location, segment_idx)| (location, *segment_idx))
        .collect::<HashMap<_, _>>();
    let mut selected = (0..window.task_count())
        .map(|task_idx| (task_idx, window.task_score(task_idx)))
        .collect::<Vec<_>>();
    selected.sort_by(|left, right| right.1.cmp_desc(&left.1).then_with(|| left.0.cmp(&right.0)));
    let selected = selected
        .into_iter()
        .take(task_budget)
        .map(|(task_idx, _)| task_idx)
        .collect::<Vec<_>>();

    Ok(mutator
        .materialize_task_candidates(&live_segments, vec![(window, selected)])
        .await?)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_recluster_joint_gain_selection() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_recluster_block_size(1000)?;
    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());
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
        let location = write_recluster_segment(
            &data_accessor,
            &location_generator,
            blocks,
            thresholds,
            cluster_key_id,
        )
        .await?;
        for mode in [ReclusterMode::Aggressive, ReclusterMode::Conservative] {
            let (_, block_count, parts) = materialize_segment_locations_with_mode(
                ctx.clone(),
                data_accessor.clone(),
                vec![location.clone()],
                thresholds,
                cluster_key_id,
                if prepared { 3 } else { 2 },
                8,
                mode,
            )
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
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_recluster_block_size(200)?;
    let operator = ctx.get_application_level_data_operator()?.operator();
    let locations = TableMetaLocationGenerator::new("_no_gain".to_owned());
    // A chain of three ranges, one pair per task. At 500 rows a pair becomes one block
    // still overlapping the third: no gain. At 1000 rows it becomes two blocks and only
    // the upper one overlaps the third: a gain.
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);
    for (rows, expected) in [(500, vec![]), (1000, vec![2])] {
        let blocks = [(1, 10), (5, 15), (14, 20)]
            .into_iter()
            .map(|(min, max)| make_recluster_block(0, min, max, 0, rows, 100, 50))
            .collect();
        let location =
            write_recluster_segment(&operator, &locations, blocks, thresholds, 0).await?;
        for mode in [ReclusterMode::Aggressive, ReclusterMode::Conservative] {
            let (_, _, parts) = materialize_segment_locations_with_mode(
                ctx.clone(),
                operator.clone(),
                vec![location.clone()],
                thresholds,
                0,
                1,
                8,
                mode,
            )
            .await?;
            assert_eq!(
                task_part_counts(&parts),
                expected,
                "rows={rows}, mode={mode:?}"
            );
        }
    }
    Ok(())
}

fn task_part_counts(parts: &ReclusterParts) -> Vec<usize> {
    parts
        .tasks
        .iter()
        .map(|task| task.parts.len())
        .collect::<Vec<_>>()
}

fn assert_partition_isolated(windows: &[Vec<SelectedReclusterSegment>], expected_segments: usize) {
    let mut selected_segments = HashSet::new();
    for window in windows {
        let partitions = window
            .iter()
            .map(|segment| {
                selected_segments.insert(segment.loc.segment_idx);
                segment
                    .info
                    .summary
                    .partition_stats
                    .as_ref()
                    .unwrap()
                    .values
                    .clone()
            })
            .collect::<HashSet<_>>();
        assert_eq!(partitions.len(), 1);
    }
    assert_eq!(selected_segments.len(), expected_segments);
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
async fn test_recluster_window_grows_over_interleaved_hotspots() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    // One lane keeps the appended blocks in order, two to a segment.
    fixture
        .default_session()
        .get_settings()
        .set_max_threads(1)?;
    let name = format!(
        "{}.{}",
        fixture.default_db_name(),
        fixture.default_table_name()
    );
    fixture
        .execute_command(&format!(
            "CREATE TABLE {name}(k INT NOT NULL) CLUSTER BY (k) \
             ROW_PER_BLOCK = 10 BLOCK_PER_SEGMENT = 2 RECLUSTER_DEPTH = 10"
        ))
        .await?;

    // Segment s: a single-key block at s, then a block in hotspot s % 4. Sorted by min,
    // segments interleave the hotspots: a window of 32 holds 8 per hotspot, under the
    // depth threshold of 10; one of 64 holds 16.
    let block = |keys: Vec<i32>| DataBlock::new_from_columns(vec![Int32Type::from_data(keys)]);
    let blocks = (0..64)
        .flat_map(|s| {
            let hotspot = 1_000_000 * (1 + s % 4);
            [
                block(vec![s; 10]),
                block((10..20).map(|i| hotspot + i).collect()),
            ]
        })
        .collect();
    let table = fixture.latest_default_table().await?;
    fixture
        .append_commit_blocks(table, blocks, false, true)
        .await?;
    let table = fixture.latest_default_table().await?;
    let fuse_table = FuseTable::try_from_table(table.as_ref())?;
    let snapshot = fuse_table.read_table_snapshot().await?.unwrap();
    assert_eq!(snapshot.segments.len(), 64);
    assert_eq!(snapshot.summary.block_count, 128);

    let ctx = fixture.new_query_ctx().await?;
    let (parts, _) = fuse_table
        .do_recluster(
            ctx,
            None,
            None,
            ReclusterMode::Aggressive,
            &mut ReclusterFinalCarry::default(),
            &HashSet::new(),
        )
        .await?
        .expect("the first round should plan work");
    assert!(!parts.tasks.is_empty());
    assert!(
        parts
            .tasks
            .iter()
            .all(|task| task.kind == ReclusterTaskKind::MergeBlocks)
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_removed_segments_match_selected_blocks() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_recluster_block_size(1000)?;

    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let cluster_key_id = 0;
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);

    let segment_locations = write_ranges(
        &data_accessor,
        &[
            vec![(1, 10), (2, 9), (12, 13)],
            vec![(20, 21), (22, 23)],
            vec![(30, 31), (32, 33)],
        ],
        thresholds,
    )
    .await?;

    let ctx: Arc<dyn TableContext> = ctx.clone();
    let (selected_segments, block_num, parts) = materialize_segment_locations_with_mode(
        ctx,
        data_accessor,
        segment_locations,
        thresholds,
        cluster_key_id,
        1,
        1000,
        ReclusterMode::Conservative,
    )
    .await?;

    assert_eq!(selected_segments, 3);
    assert_eq!(block_num, 2);
    assert_eq!(parts.tasks.len(), 1);
    assert_eq!(task_part_counts(&parts), vec![2]);
    assert_eq!(parts.removed_segment_indexes, vec![0]);
    assert_eq!(parts.remained_blocks.len(), 1);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_compacts_small_overlaps() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;

    let data_accessor = ctx.get_application_level_data_operator()?.operator();

    let cluster_key_id = 0;
    let thresholds = BlockThresholds::default();
    let segment_locations = write_segments(
        &data_accessor,
        &[vec![(1, 3)], vec![(2, 4)], vec![(4, 5)]],
        1,
        1,
        thresholds,
    )
    .await?;

    let ctx: Arc<dyn TableContext> = ctx.clone();
    let (_, _, parts) = materialize_segment_locations_with_mode(
        ctx,
        data_accessor,
        segment_locations,
        thresholds,
        cluster_key_id,
        1,
        8,
        ReclusterMode::Conservative,
    )
    .await?;
    assert!(!parts.is_empty());
    assert_eq!(parts.tasks.len(), 1);
    assert_eq!(parts.tasks[0].kind, ReclusterTaskKind::MergeBlocks);
    assert_eq!(task_part_counts(&parts), vec![3]);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_recluster_task_kinds() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_recluster_block_size(1000)?;
    let operator = ctx.get_application_level_data_operator()?.operator();
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);
    let locations = TableMetaLocationGenerator::new("_task_kinds".to_owned());

    // The old cluster key has valid physical column statistics but does not
    // certify row order under the current key. Include missing cluster stats too.
    for (case, key_ids, rows, bytes, budget, expected) in [
        ("ordered_small", vec![Some(1), Some(1)], 1, 1, 4, vec![(
            ReclusterTaskKind::MergeBlocks,
            2,
        )]),
        ("mixed_small", vec![Some(0), Some(1)], 1, 1, 4, vec![(
            ReclusterTaskKind::SortBlocks,
            2,
        )]),
        ("old_singleton", vec![Some(0)], 1000, 100, 4, vec![(
            ReclusterTaskKind::SortBlocks,
            1,
        )]),
        ("missing_singleton", vec![None], 1000, 100, 4, vec![(
            ReclusterTaskKind::SortBlocks,
            1,
        )]),
        ("wrong_arity", vec![Some(1)], 1000, 100, 4, vec![(
            ReclusterTaskKind::SortBlocks,
            1,
        )]),
        (
            "mixed_large",
            vec![Some(0), None, Some(0), None, Some(1), Some(1)],
            1000,
            100,
            2,
            vec![
                (ReclusterTaskKind::SortBlocks, 2),
                (ReclusterTaskKind::SortBlocks, 2),
            ],
        ),
        (
            "task_budget",
            vec![Some(0), None, Some(0)],
            1000,
            100,
            1,
            vec![(ReclusterTaskKind::SortBlocks, 3)],
        ),
        (
            "task_byte_budget",
            vec![Some(0), None, Some(0)],
            1000,
            400,
            1,
            vec![(ReclusterTaskKind::SortBlocks, 2)],
        ),
        ("over_memory", vec![Some(0)], 1000, 1001, 4, vec![]),
    ] {
        let mut blocks = Vec::new();
        for key_id in key_ids {
            let mut block = make_recluster_block(key_id.unwrap_or(0), 1, 100, 0, rows, bytes, 50);
            let meta = Arc::make_mut(&mut block);
            if key_id.is_none() {
                meta.cluster_stats = None;
            } else if case == "wrong_arity" {
                meta.cluster_stats = Some(ClusterStatistics::new(1, vec![], vec![], 0));
            }
            meta.col_stats.insert(
                0,
                ColumnStatistics::new(Scalar::from(1i32), Scalar::from(100i32), 0, bytes, None),
            );
            blocks.push(block);
        }
        let source_count = blocks.len();
        let location =
            write_recluster_segment(&operator, &locations, blocks, thresholds, 1).await?;
        let (_, _, parts) = materialize_segment_locations_with_mode(
            ctx.clone(),
            operator.clone(),
            vec![location],
            thresholds,
            1,
            budget,
            1000,
            ReclusterMode::Conservative,
        )
        .await?;
        let actual = parts
            .tasks
            .iter()
            .map(|task| (task.kind, task.parts.len()))
            .collect::<Vec<_>>();
        assert_eq!(actual, expected, "{case}");
        if !parts.is_empty() {
            let rewritten = parts
                .tasks
                .iter()
                .map(|task| task.parts.len())
                .sum::<usize>();
            assert_eq!(
                rewritten + parts.remained_blocks.len(),
                source_count,
                "{case}"
            );
            let mut source_locations = HashSet::new();
            for task in &parts.tasks {
                assert!(task.total_bytes <= 1000, "{case}");
                let decoded: ReclusterTask = serde_json::from_slice(&serde_json::to_vec(task)?)?;
                assert_eq!(decoded.kind, task.kind);
                assert_eq!(decoded.parts, task.parts);
                assert_eq!(decoded.total_rows, task.total_rows);
                for part in &task.parts.partitions {
                    let part = FuseBlockPartInfo::from_part(part)?;
                    assert!(
                        source_locations.insert(part.location.clone()),
                        "duplicate source in {case}"
                    );
                }
            }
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
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);
    let ctx: Arc<dyn TableContext> = ctx;
    // Disjoint blocks need no rewrite; nested ones do, but no pair fits in 150 bytes.
    // Either way the window is only repacked.
    for (case, ranges, task_bytes, max_tasks) in [
        ("disjoint", [(1, 2), (3, 4), (5, 6)], 1000, 1),
        ("no_pair_fits", [(1, 10), (2, 9), (3, 8)], 150, 2),
    ] {
        ctx.get_settings().set_recluster_block_size(task_bytes)?;
        let segments = ranges.map(|range| vec![range]);
        let segment_locations = write_ranges(&data_accessor, &segments, thresholds).await?;
        let (_, block_num, parts) = materialize_segment_locations_with_mode(
            ctx.clone(),
            data_accessor.clone(),
            segment_locations,
            thresholds,
            0,
            max_tasks,
            8,
            ReclusterMode::Conservative,
        )
        .await?;
        assert_eq!(block_num, 3, "{case}");
        assert!(parts.tasks.is_empty(), "{case}");
        assert_eq!(parts.remained_blocks.len(), 3, "{case}");
        assert_eq!(parts.removed_segment_indexes.len(), 3, "{case}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_conservative_repack_unordered_window_without_rewrite() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_recluster_block_size(1000)?;

    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let cluster_key_id = 0;
    let thresholds = BlockThresholds::new(1000, 100, 100, 2);
    let segment_locations =
        write_ranges(&data_accessor, &[vec![(3, 4), (1, 2)]], thresholds).await?;

    let schema = test_cluster_schema();
    let ctx: Arc<dyn TableContext> = ctx.clone();
    let compact_segments = segment_pruning(
        &ctx,
        schema.clone(),
        data_accessor.clone(),
        segment_locations.clone(),
    )
    .await?;

    let aggressive_mutator = new_test_mutator(
        ctx.clone(),
        data_accessor.clone(),
        schema.clone(),
        thresholds,
        cluster_key_id,
        1,
        ReclusterMode::Aggressive,
    );
    let conservative_mutator = new_test_mutator(
        ctx.clone(),
        data_accessor.clone(),
        schema.clone(),
        thresholds,
        cluster_key_id,
        1,
        ReclusterMode::Conservative,
    );

    let selected_segs = aggressive_mutator
        .select_segments(&compact_segments, 2)?
        .into_iter()
        .next()
        .expect("unordered single-segment window should be selected");
    let aggressive_window = probe(&aggressive_mutator, selected_segs.clone(), 1).await?;
    assert_eq!(aggressive_window.task_count(), 0);

    let conservative_window = probe(&conservative_mutator, selected_segs, 1).await?;
    assert_eq!(conservative_window.task_count(), 1);
    let score = conservative_window.task_score(0);
    assert_eq!(score.selected_total_bytes, 0);
    assert_eq!(score.max_depth, 0);
    assert_eq!(score.average_depth, 0.0);

    let (_, block_num, parts) = materialize_segment_locations_with_mode(
        ctx,
        data_accessor,
        segment_locations,
        thresholds,
        cluster_key_id,
        1,
        2,
        ReclusterMode::Conservative,
    )
    .await?;

    assert_eq!(block_num, 2);
    assert!(parts.tasks.is_empty());
    assert_eq!(parts.remained_blocks.len(), 2);
    assert_eq!(parts.removed_segment_indexes.len(), 1);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_select_segments_covers_candidates() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_max_threads(2)?;

    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let cluster_key_id = 0;
    let thresholds = BlockThresholds::new(1000, 100, 100, 2);

    let segment_locations = write_ranges(
        &data_accessor,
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

    let schema = test_cluster_schema();
    let ctx: Arc<dyn TableContext> = ctx.clone();
    let compact_segments = segment_pruning(
        &ctx,
        schema.clone(),
        data_accessor.clone(),
        segment_locations,
    )
    .await?;

    let mutator = new_test_mutator(
        ctx.clone(),
        data_accessor.clone(),
        schema.clone(),
        thresholds,
        cluster_key_id,
        1,
        ReclusterMode::Aggressive,
    );

    let segment_windows = mutator.select_segments(&compact_segments, 3)?;
    let window_index_sets = segment_windows
        .iter()
        .map(|window| {
            window
                .iter()
                .map(|segment| segment.loc.segment_idx)
                .collect::<HashSet<_>>()
        })
        .collect::<Vec<_>>();
    // Windows are segment-disjoint and together cover every candidate segment.
    // The trailing window is folded into the previous one, so a window may hold
    // more than the cap.
    assert_eq!(window_index_sets.len(), 2);
    let mut covered = HashSet::new();
    let mut total = 0;
    for window in &window_index_sets {
        total += window.len();
        covered.extend(window.iter().copied());
    }
    assert_eq!(total, covered.len());
    assert_eq!(covered.len(), 7);

    let compact_segment = compact_segments[0].1.clone();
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
                compact_segment.clone(),
            )
        })
        .collect::<Vec<_>>();

    let windows = mutator.select_segments(&oversized_segments[..128], 32)?;
    assert_eq!(windows.len(), 1);
    assert_eq!(windows[0].len(), 128);

    let windows = mutator.select_segments(&oversized_segments, 32)?;
    assert_eq!(windows.len(), 2);
    assert_eq!(windows[0].len(), 65);
    assert_eq!(windows[1].len(), 64);

    // `RECLUSTER LIMIT 1`: each window holds at most one segment (segments on
    // distinct cluster-key points are never grouped), so the limit is honored.
    let limit_one_windows = mutator.select_segments(&compact_segments, 1)?;
    for window in &limit_one_windows {
        assert_eq!(window.len(), 1);
    }

    let thresholds = BlockThresholds::new(1000, 100, 100, 1);
    let segment_locations = write_ranges(
        &data_accessor,
        &[
            vec![(1, 10)],
            vec![(2, 9)],
            vec![(3, 8)],
            vec![(4, 7)],
            vec![(5, 6)],
        ],
        thresholds,
    )
    .await?;
    let compact_segments = segment_pruning(
        &ctx,
        schema.clone(),
        data_accessor.clone(),
        segment_locations,
    )
    .await?;
    let mutator = new_test_mutator(
        ctx.clone(),
        data_accessor.clone(),
        schema.clone(),
        thresholds,
        cluster_key_id,
        1,
        ReclusterMode::Aggressive,
    );
    let segment_windows = mutator.select_segments(&compact_segments, 3)?;
    let window_sizes = segment_windows
        .iter()
        .map(|window| window.len())
        .collect::<Vec<_>>();
    // The trailing window is folded into the previous one, so all five nested
    // segments end up in a single window.
    assert_eq!(window_sizes, vec![5]);
    let selected = segment_windows
        .iter()
        .flat_map(|window| window.iter().map(|segment| segment.loc.segment_idx))
        .collect::<HashSet<_>>();
    assert_eq!(selected.len(), 5);

    // Four segments sharing the identical range [1, 2] start at the same sweep
    // point, so they are never split and stay in one window even with a cap of 2.
    let thresholds = BlockThresholds::new(1000, 100, 100, 2);
    let segment_locations = write_ranges(
        &data_accessor,
        &[vec![(1, 2)], vec![(1, 2)], vec![(1, 2)], vec![(1, 2)]],
        thresholds,
    )
    .await?;
    let compact_segments = segment_pruning(
        &ctx,
        schema.clone(),
        data_accessor.clone(),
        segment_locations,
    )
    .await?;
    let mutator = new_test_mutator(
        ctx.clone(),
        data_accessor.clone(),
        schema.clone(),
        thresholds,
        cluster_key_id,
        1,
        ReclusterMode::Aggressive,
    );
    let segment_windows = mutator.select_segments(&compact_segments, 2)?;
    assert_eq!(segment_windows.len(), 1);
    assert_eq!(segment_windows[0].len(), 4);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_scalar_segment_selection_does_not_cross_partitions() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());
    let cluster_key_id = 0;
    let thresholds = BlockThresholds::new(1000, 100, 100, 1);

    let mut segment_locations = Vec::new();
    for (partition, min, max) in [(1, 1, 10), (2, 1, 10), (1, 2, 9), (2, 2, 9)] {
        let block = with_partition(
            make_recluster_block(cluster_key_id, min, max, 0, 1000, 100, 100),
            partition,
        );
        segment_locations.push(
            write_recluster_segment(
                &data_accessor,
                &location_generator,
                vec![block],
                thresholds,
                cluster_key_id,
            )
            .await?,
        );
    }

    let schema = test_cluster_schema();
    let ctx: Arc<dyn TableContext> = ctx;
    let compact_segments = segment_pruning(
        &ctx,
        schema.clone(),
        data_accessor.clone(),
        segment_locations,
    )
    .await?;
    let mutator = ReclusterMutator::new(
        ctx,
        data_accessor,
        schema,
        test_cluster_key_exprs(),
        1.0,
        thresholds,
        ClusterKeyInfo::new((cluster_key_id, "(c0)".to_string()), ClusterType::Linear),
        1,
        1,
        ReclusterMode::Aggressive,
        None,
    );

    let windows = mutator.select_segments(&compact_segments, 8)?;
    assert_eq!(windows.len(), 2);
    assert!(windows.iter().all(|window| window.len() == 2));
    assert_partition_isolated(&windows, 4);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_select_segments_normal_conservative() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_max_threads(2)?;

    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let cluster_key_id = 0;
    let thresholds = BlockThresholds::new(1000, 100, 100, 2);

    let segment_locations = write_ranges(
        &data_accessor,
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

    let schema = test_cluster_schema();
    let ctx: Arc<dyn TableContext> = ctx.clone();
    let compact_segments = segment_pruning(
        &ctx,
        schema.clone(),
        data_accessor.clone(),
        segment_locations,
    )
    .await?;

    let aggressive_mutator = new_test_mutator(
        ctx.clone(),
        data_accessor.clone(),
        schema.clone(),
        thresholds,
        cluster_key_id,
        1,
        ReclusterMode::Aggressive,
    );
    let aggressive_windows = aggressive_mutator.select_segments(&compact_segments, 2)?;
    assert_eq!(
        aggressive_windows
            .iter()
            .map(|window| window.len())
            .collect::<Vec<_>>(),
        vec![4, 3, 3]
    );

    let conservative_mutator = new_test_mutator(
        ctx.clone(),
        data_accessor.clone(),
        schema.clone(),
        thresholds,
        cluster_key_id,
        1,
        ReclusterMode::Conservative,
    );
    let conservative_windows = conservative_mutator.select_segments(&compact_segments, 2)?;
    assert_eq!(
        conservative_windows
            .iter()
            .map(|window| window.len())
            .collect::<Vec<_>>(),
        vec![4]
    );

    // Six overlapping segments in windows of 3: both windows rank at their 3 segments,
    // and the tie goes to the later window, whose sweep point is deeper.
    let ranges = (0..6).map(|i| vec![(i, 100 + i)]).collect::<Vec<_>>();
    let segments = prune_ranges(&ctx, &data_accessor, &ranges, thresholds).await?;
    let windows = conservative_mutator.select_segments(&segments, 3)?;
    let selected = windows
        .iter()
        .flatten()
        .map(|segment| segment.loc.segment_idx)
        .collect::<Vec<_>>();
    assert_eq!(selected, vec![3, 4, 5]);

    let segment_locations = write_ranges(
        &data_accessor,
        &[vec![(1, 2)], vec![(3, 4)], vec![(5, 6)]],
        thresholds,
    )
    .await?;

    let compact_segments = segment_pruning(&ctx, schema, data_accessor, segment_locations).await?;
    let conservative_windows = conservative_mutator.select_segments(&compact_segments, 2)?;
    assert_eq!(conservative_windows.len(), 1);
    assert_eq!(conservative_windows[0].len(), 3);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_recluster_mutator_vector_mixed_key_overlap_selection() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_max_threads(2)?;
    ctx.get_settings().set_recluster_block_size(1000)?;

    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let cluster_key_id = 0;
    let thresholds = BlockThresholds::new(1000, 100, 100, 1);

    let segment_locations = gen_recluster_segments_by_vector_stats(
        &data_accessor,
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

    let schema = vector_recluster_schema();
    let ctx: Arc<dyn TableContext> = ctx.clone();
    let compact_segments = segment_pruning(
        &ctx,
        schema.clone(),
        data_accessor.clone(),
        segment_locations,
    )
    .await?;

    // Cover both the vector overlap strategy and the shared small-block shortcut,
    // with current and obsolete cluster-key statistics. Vector inputs must never
    // be split into scalar singleton sort tasks.
    for (current_key_id, thresholds, disjoint) in [
        (cluster_key_id, thresholds, false),
        (cluster_key_id + 1, thresholds, false),
        (
            cluster_key_id,
            BlockThresholds::new(10000, 10000, 10000, 1),
            false,
        ),
        (cluster_key_id, thresholds, true),
    ] {
        let case_segments = if disjoint {
            // Same scalar range, disjoint vector spheres in ONE segment:
            // Scalar joint-gain selection must not bypass the vector strategy.
            let locations = gen_recluster_segments_by_vector_stats(
                &data_accessor,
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
            segment_pruning(&ctx, schema.clone(), data_accessor.clone(), locations).await?
        } else {
            compact_segments.clone()
        };
        let mode = if disjoint {
            ReclusterMode::Aggressive
        } else {
            ReclusterMode::Conservative
        };
        let mutator = new_vector_mutator(
            ctx.clone(),
            data_accessor.clone(),
            thresholds,
            current_key_id,
            0,
            mode,
            true,
        );

        let segment_windows = mutator.select_segments(&case_segments, 8)?;
        let vector_window = segment_windows
            .into_iter()
            .find(|window| {
                if disjoint {
                    window.len() == 1
                } else {
                    window
                        .iter()
                        .map(|segment| segment.loc.segment_idx)
                        .collect::<HashSet<_>>()
                        == HashSet::from([0, 1])
                }
            })
            .unwrap();
        let (block_num, parts) = materialize_candidate_window(&mutator, vector_window, 1).await?;
        if disjoint {
            assert_eq!(block_num, 0);
            assert!(parts.is_empty());
        } else {
            assert_eq!(block_num, 2);
            assert_eq!(parts.tasks.len(), 1);
            assert_eq!(parts.tasks[0].kind, ReclusterTaskKind::SortBlocks);
            assert_eq!(task_part_counts(&parts), vec![2]);
        }
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_recluster_mutator_vector_only_overlap_selection() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_max_threads(2)?;
    ctx.get_settings().set_recluster_block_size(1000)?;

    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let cluster_key_id = 0;
    let thresholds = BlockThresholds::new(1000, 100, 100, 1);

    // (level, full pass of RECLUSTER FINAL)
    for (level, full_pass) in [(0, false), (1, false), (2, false), (1, true), (2, true)] {
        let segment_locations = gen_recluster_segments_by_vector_stats(
            &data_accessor,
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

        let schema = vector_recluster_schema();
        let query_ctx: Arc<dyn TableContext> = ctx.clone();
        let compact_segments = segment_pruning(
            &query_ctx,
            schema.clone(),
            data_accessor.clone(),
            segment_locations,
        )
        .await?;

        // Selected by overlap, and with larger thresholds by the shared small-block
        // compaction: vector recluster output may stay below them, so level >= 1
        // blocks must not be compacted either. FINAL runs in the aggressive mode on
        // tables with the `aggressive_recluster` option, whose groups differ.
        let large = BlockThresholds::new(10000, 10000, 10000, 1);
        for (mutator_thresholds, mode) in [
            (thresholds, ReclusterMode::Conservative),
            (large, ReclusterMode::Conservative),
            (thresholds, ReclusterMode::Aggressive),
            (large, ReclusterMode::Aggressive),
        ] {
            let mutator = new_vector_mutator(
                query_ctx.clone(),
                data_accessor.clone(),
                mutator_thresholds,
                cluster_key_id,
                0,
                mode,
                false,
            );
            let mutator = if full_pass {
                let mut blocks = HashSet::new();
                for (_, segment) in &compact_segments {
                    for block in segment.block_metas()? {
                        blocks.insert(block.location.0.clone());
                    }
                }
                mutator.with_vector_full_pass(Some(Arc::new(blocks)))
            } else {
                mutator
            };

            let segment_windows = mutator.select_segments(&compact_segments, 8)?;
            let vector_window = segment_windows.into_iter().find(|window| {
                window
                    .iter()
                    .map(|segment| segment.loc.segment_idx)
                    .collect::<HashSet<_>>()
                    == HashSet::from([0, 1])
            });
            if level > 0 && !full_pass {
                // Blocks already written by a vector recluster task are not selected again,
                // even though their spheres overlap.
                if let Some(window) = vector_window {
                    let (_, parts) = materialize_candidate_window(&mutator, window, 1).await?;
                    assert!(parts.tasks.is_empty());
                }
                continue;
            }
            let case = format!("level {level}, full pass {full_pass}, mode {mode:?}");
            let (block_num, parts) =
                materialize_candidate_window(&mutator, vector_window.expect(&case), 1).await?;
            // Also two blocks at level 2, which recluster otherwise leaves alone.
            assert_eq!(block_num, 2, "{case}");
            assert_eq!(parts.tasks.len(), 1, "{case}");
            assert_eq!(parts.tasks[0].kind, ReclusterTaskKind::SortBlocks);
            assert_eq!(task_part_counts(&parts), vec![2]);
            // Level-0 blocks are rewritten as level-0 input (output level 1). The full
            // pass rewrites its blocks as level-1 input whatever their level and the
            // mode, so its output is level 2, the mixed level, and levels stay bounded.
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
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_recluster_block_size(1000)?;

    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let cluster_key_id = 0;
    let thresholds = BlockThresholds::new(1000, 100, 100, 1);
    let segment_locations = gen_recluster_segments_by_vector_stats(
        &data_accessor,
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

    let schema = vector_recluster_schema();
    let ctx: Arc<dyn TableContext> = ctx;
    let compact_segments = segment_pruning(
        &ctx,
        schema.clone(),
        data_accessor.clone(),
        segment_locations,
    )
    .await?;
    let mutator = new_vector_mutator(
        ctx,
        data_accessor,
        thresholds,
        cluster_key_id,
        1,
        ReclusterMode::Aggressive,
        false,
    );

    let windows = mutator.select_segments(&compact_segments, 8)?;
    assert_partition_isolated(&windows, 5);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_hotspot_task_shapes() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx: Arc<dyn TableContext> = fixture.new_query_ctx().await?;
    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let locations = TableMetaLocationGenerator::new("_prefix".to_owned());
    let single = |blocks: &[((i32, i32), u64)]| blocks.iter().map(|&b| vec![b]).collect();
    let side_and_hotspot = |hotspot: usize| {
        let mut segments: Vec<Vec<_>> = [(1, 39), (2, 39), (61, 90), (61, 89)]
            .into_iter()
            .map(|range| vec![(range, 15)])
            .collect();
        segments.extend(vec![vec![((40, 60), 20)]; hotspot]);
        segments
    };
    let peaks = BlockThresholds::new(1000, 100, 100, 1);
    let small = BlockThresholds::new(1000, 10, 100, 1000);
    // (case, segments of ((min, max), bytes) blocks, task bytes, block thresholds,
    // max tasks, sorted (blocks, bytes, overlap depth) of the tasks).
    #[allow(clippy::type_complexity)]
    let cases: Vec<(
        &str,
        Vec<Vec<((i32, i32), u64)>>,
        u64,
        BlockThresholds,
        usize,
        Vec<(usize, usize, usize)>,
    )> = vec![
        // Take deepest peak A and independent peak C, not peak B to fill bytes.
        (
            "independent peaks",
            single(&[
                ((1, 39), 100),
                ((2, 10), 100),
                ((3, 9), 100),
                ((20, 30), 100),
                ((50, 60), 100),
                ((51, 59), 100),
            ]),
            1000,
            peaks,
            2,
            vec![(2, 200, 2), (3, 300, 3)],
        ),
        // Each block overlaps only its neighbours: no key is under more than two.
        (
            "chain",
            single(&[
                ((0, 11), 100),
                ((10, 21), 100),
                ((20, 31), 100),
                ((30, 41), 100),
                ((40, 51), 100),
                ((50, 61), 100),
            ]),
            1000,
            peaks,
            1,
            vec![(6, 600, 2)],
        ),
        // 3000 bytes over a 1000-byte task: three full tasks though four fit.
        (
            "split by memory",
            vec![vec![((1, 100), 10); 10]; 30],
            1000,
            BlockThresholds::new(1000, 10, 10, 1000),
            4,
            vec![(100, 1000, 100); 3],
        ),
        // Skip-fill takes 40 + 40 + 20; the 90-byte block pairs with nothing.
        (
            "singleton over memory",
            single(&[((1, 10), 40), ((2, 9), 40), ((3, 8), 90), ((4, 7), 20)]),
            100,
            BlockThresholds::new(1000, 100, 100, 10),
            2,
            vec![(3, 100, 3)],
        ),
        // 15-byte side blocks widen the output and lose gain: 4 hotspot blocks leave
        // 20 bytes unused; 11 make two full runs and leave one block.
        (
            "4 hotspot blocks between side blocks",
            side_and_hotspot(4),
            100,
            small,
            2,
            vec![(4, 80, 4)],
        ),
        (
            "11 hotspot blocks between side blocks",
            side_and_hotspot(11),
            100,
            small,
            3,
            vec![(5, 100, 5); 2],
        ),
        // Points 20, 30 and 40 share the max depth; the last block joins only through
        // the plateau, not the first max point.
        (
            "plateau",
            single(&[
                ((10, 20), 30),
                ((10, 40), 30),
                ((20, 40), 20),
                ((30, 50), 10),
            ]),
            100,
            small,
            2,
            vec![(4, 90, 3)],
        ),
        // (10, 20) and (20, 40) share key 20 in one run; without that contact the
        // plateau is [10, 40] and keeps (25, 40).
        (
            "run contact",
            single(&[
                ((0, 20), 100),
                ((10, 20), 100),
                ((20, 40), 100),
                ((25, 40), 100),
            ]),
            1000,
            BlockThresholds::new(1000, 100, 100, 10),
            1,
            vec![(4, 400, 3)],
        ),
    ];
    for (case, segments, task_bytes, thresholds, max_tasks, expected) in cases {
        ctx.get_settings().set_recluster_block_size(task_bytes)?;
        let mut segment_locations = Vec::new();
        for blocks in segments {
            let blocks = blocks
                .into_iter()
                .map(|((min, max), bytes)| make_recluster_block(0, min, max, 0, 1000, bytes, bytes))
                .collect();
            segment_locations.push(
                write_recluster_segment(&data_accessor, &locations, blocks, thresholds, 0).await?,
            );
        }
        let (_, _, parts) = materialize_segment_locations_with_mode(
            ctx.clone(),
            data_accessor.clone(),
            segment_locations,
            thresholds,
            0,
            max_tasks,
            1000,
            ReclusterMode::Conservative,
        )
        .await?;
        let mut tasks = parts
            .tasks
            .iter()
            .map(|task| {
                assert_eq!(task.kind, ReclusterTaskKind::MergeBlocks, "{case}");
                (task.parts.len(), task.total_bytes, task.overlap_depth)
            })
            .collect::<Vec<_>>();
        tasks.sort_unstable();
        assert_eq!(tasks, expected, "{case}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_level_groups() -> anyhow::Result<()> {
    use ReclusterMode::Aggressive;
    use ReclusterMode::Conservative;
    // (case, (level, blocks) inputs, max tasks, mode, (output level, blocks) per task).
    // A case without tasks repacks every block.
    for (case, level_counts, max_tasks, mode, expected) in [
        // The single defer slot goes to the first non-empty small group, so the larger
        // level-2 group gets the only task.
        (
            "defer_skips_empty_group",
            vec![(0, 1), (1, 3), (2, 10)],
            1,
            Conservative,
            vec![(3, 10)],
        ),
        (
            "next_task_fills_budget",
            vec![(1, 3), (2, 4)],
            2,
            Conservative,
            vec![(2, 3), (3, 4)],
        ),
        // Levels 1 and 2 share the low-maturity group; level 2 owns half the bytes, so the
        // output is level 3.
        (
            "final_low_maturity_group",
            vec![(0, 1), (1, 1), (2, 1)],
            1,
            Aggressive,
            vec![(3, 2)],
        ),
        (
            "final_low_maturity_first",
            vec![(1, 8), (4, 8)],
            1,
            Aggressive,
            vec![(2, 8)],
        ),
        (
            "final_two_mature_blocks_stop",
            vec![(2, 2)],
            1,
            Aggressive,
            vec![],
        ),
        (
            "final_high_levels_3_4",
            vec![(3, 3), (4, 3)],
            2,
            Aggressive,
            vec![(4, 3), (5, 3)],
        ),
        (
            "final_high_levels_4_8",
            vec![(4, 3), (8, 3)],
            2,
            Aggressive,
            vec![(5, 3), (9, 3)],
        ),
        ("max_level_repacks", vec![(32, 3)], 1, Aggressive, vec![]),
    ] {
        let thresholds = BlockThresholds::new(1000, 100, 100, 10);
        let (_, parts) =
            materialize_segments_by_level_with_mode(&level_counts, thresholds, max_tasks, mode)
                .await?;
        let mut tasks = parts
            .tasks
            .iter()
            .map(|task| (task.level + 1, task.parts.len()))
            .collect::<Vec<_>>();
        tasks.sort_unstable();
        assert_eq!(tasks, expected, "{case}");
        if expected.is_empty() {
            let blocks = level_counts.iter().map(|(_, count)| count).sum::<usize>();
            assert_eq!(parts.remained_blocks.len(), blocks, "{case}");
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_final_low_maturity_level_uses_block_size_ratio() -> anyhow::Result<()> {
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);
    for (level_sizes, expected_output_level) in [
        ([(1, 100), (1, 100), (3, 100)], 3),
        ([(1, 100), (3, 100), (3, 100)], 4),
        ([(1, 100), (2, 100), (3, 100)], 3),
        // Below half versus exactly half; block count is unchanged.
        ([(1, 100), (1, 100), (3, 199)], 3),
        ([(1, 100), (1, 100), (3, 200)], 4),
    ] {
        let (block_num, parts) = materialize_segments_by_level_and_size(
            &level_sizes,
            thresholds,
            1,
            ReclusterMode::Aggressive,
        )
        .await?;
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
async fn test_safety_for_recluster() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    let operator = ctx.get_application_level_data_operator()?.operator();

    let recluster_block_size = 300;
    ctx.get_settings()
        .set_recluster_block_size(recluster_block_size as u64)?;

    let cluster_key_id = 0;
    let threshold = BlockThresholds::new(5, 1024, 100, 5);

    let data_accessor = operator.clone();
    let schema = test_cluster_schema();
    let mut rand = StdRng::seed_from_u64(0x5eed);

    for _ in 1..10 {
        let number_of_segments: usize = rand.gen_range(1..10);
        let max_tasks: usize = rand.gen_range(1..5);

        let mut block_number_of_segments = Vec::with_capacity(number_of_segments);
        let mut rows_per_blocks = Vec::with_capacity(number_of_segments);

        for _ in 0..number_of_segments {
            block_number_of_segments.push(rand.gen_range(1..8));
            rows_per_blocks.push(rand.gen_range(1..8));
        }

        let number_of_blocks: usize = block_number_of_segments.iter().sum();
        if number_of_blocks < 2 {
            continue;
        }

        let unclustered: bool = rand.r#gen();
        let (locations, _, segment_infos) = CompactSegmentTestFixture::gen_segments(
            ctx.clone(),
            block_number_of_segments,
            rows_per_blocks,
            threshold,
            Some(cluster_key_id),
            unclustered,
        )
        .await?;

        let ctx: Arc<dyn TableContext> = ctx.clone();
        let segment_locations = locations.clone();
        let compact_segments = segment_pruning(
            &ctx,
            schema.clone(),
            data_accessor.clone(),
            segment_locations,
        )
        .await?;

        let mut parts = ReclusterParts::default();
        let select_mutator = new_test_mutator(
            ctx.clone(),
            data_accessor.clone(),
            schema.clone(),
            threshold,
            cluster_key_id,
            max_tasks,
            ReclusterMode::Aggressive,
        );
        let mutator = new_test_mutator(
            ctx.clone(),
            data_accessor.clone(),
            schema.clone(),
            threshold,
            cluster_key_id,
            max_tasks,
            ReclusterMode::Conservative,
        );
        let segment_windows = select_mutator.select_segments(&compact_segments, 8)?;
        // `select_segments` only skips large unclustered segments (level < 0 and
        // block_count >= block_per_segment). Every other candidate segment must
        // land in exactly one window, with no duplicates across windows.
        let expected_segments = compact_segments
            .iter()
            .filter(|(_, info)| {
                let level = info
                    .summary
                    .cluster_stats
                    .as_ref()
                    .filter(|stats| stats.cluster_key_id == cluster_key_id)
                    .map_or(0, |stats| stats.level);
                !(level < 0 && info.summary.block_count as usize >= threshold.block_per_segment)
            })
            .count();
        let total_windowed: usize = segment_windows.iter().map(|window| window.len()).sum();
        assert_eq!(expected_segments, total_windowed);

        // select the blocks with the highest depth.
        for selected_segs in segment_windows {
            let (_, candidate_parts) =
                materialize_candidate_window(&mutator, selected_segs, max_tasks).await?;
            if !candidate_parts.is_empty() {
                parts = candidate_parts;
                break;
            }
        }

        if !parts.is_empty() {
            let ReclusterParts {
                tasks,
                remained_blocks,
                removed_segment_indexes,
                ..
            } = parts;
            assert!(tasks.len() <= max_tasks);
            let mut blocks = Vec::new();
            for task in tasks.into_iter() {
                let parts = task.parts.partitions;
                assert!(task.total_bytes <= recluster_block_size);
                for part in parts.into_iter() {
                    let fuse_part = FuseBlockPartInfo::from_part(&part)?;
                    blocks.push(fuse_part.location.clone());
                }
            }

            for remain in remained_blocks {
                blocks.push(remain.block_meta.location.0.clone());
            }

            let block_ids_after_recluster = HashSet::from_iter(blocks.into_iter());

            let mut origin_blocks_ids = HashSet::new();
            for idx in &removed_segment_indexes {
                for b in &segment_infos[*idx].blocks {
                    origin_blocks_ids.insert(b.location.0.clone());
                }
            }
            assert_eq!(block_ids_after_recluster, origin_blocks_ids);
        }
    }

    Ok(())
}

/// A mutator under a shared budget of `nodes` nodes of `recluster_block_size` bytes,
/// and the only window it selects.
fn shared_window(
    ctx: &Arc<dyn TableContext>,
    data_accessor: &opendal::Operator,
    segments: &[(SegmentLocation, Arc<CompactSegmentInfo>)],
    thresholds: BlockThresholds,
    nodes: usize,
) -> anyhow::Result<(ReclusterMutator, Vec<SelectedReclusterSegment>)> {
    let mutator = new_test_mutator(
        ctx.clone(),
        data_accessor.clone(),
        test_cluster_schema(),
        thresholds,
        0,
        nodes,
        ReclusterMode::Aggressive,
    )
    .with_task_budget(nodes);
    let mut windows = mutator.select_segments(segments, 1000)?;
    assert_eq!(windows.len(), 1);
    Ok((mutator, windows.remove(0)))
}

/// Probes the only window under a shared budget of `nodes` nodes; returns each task's
/// input bytes and the scored prefixes.
async fn probe_shared_window(
    ctx: &Arc<dyn TableContext>,
    data_accessor: &opendal::Operator,
    segments: &[(SegmentLocation, Arc<CompactSegmentInfo>)],
    thresholds: BlockThresholds,
    nodes: usize,
) -> anyhow::Result<(Vec<usize>, Vec<usize>)> {
    let (mutator, window) = shared_window(ctx, data_accessor, segments, thresholds, nodes)?;
    let window = probe(&mutator, window, ReclusterTaskBudget::MAX_TASKS_PER_NODE).await?;
    let sizes = (0..window.task_count())
        .map(|task_idx| window.task_score(task_idx).selected_total_bytes)
        .collect();
    Ok((sizes, window.batch_prefixes().to_vec()))
}

#[tokio::test(flavor = "multi_thread")]
async fn test_shared_budget_window_chains_disjoint_hotspots() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx: Arc<dyn TableContext> = fixture.new_query_ctx().await?;
    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);

    // Six disjoint hotspots of three blocks, kept apart by a lone block.
    let ranges = (0..6)
        .flat_map(|hotspot| {
            (0..3)
                .map(move |_| vec![(100 * hotspot, 100 * hotspot + 9)])
                .chain([vec![(100 * hotspot + 50, 100 * hotspot + 60)]])
        })
        .collect::<Vec<_>>();
    let segments = prune_ranges(&ctx, &data_accessor, &ranges, thresholds).await?;

    for (bytes_per_node, expected_tasks) in [(10_000, 6), (600, 2)] {
        ctx.get_settings()
            .set_recluster_block_size(bytes_per_node)?;
        let (sizes, prefixes) =
            probe_shared_window(&ctx, &data_accessor, &segments, thresholds, 1).await?;
        // Each task is one whole hotspot; each prefix was scored.
        assert_eq!(sizes, vec![300; expected_tasks], "{bytes_per_node}");
        let expected_prefixes = (1..=expected_tasks).collect::<Vec<_>>();
        assert_eq!(prefixes, expected_prefixes, "{bytes_per_node}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_shared_budget_window_takes_covered_hotspot_whole() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_recluster_block_size(450)?;
    let ctx: Arc<dyn TableContext> = ctx;
    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);

    // Four hotspots of twelve blocks, four per task: a hotspot needs all three nodes.
    // Four blocks from each of three hotspots gain about as much but leave overlap the
    // per-level depth gate never returns to.
    let ranges = (0..4)
        .flat_map(|hotspot| {
            (0..12)
                .map(move |i| vec![(1000 * hotspot + i, 1000 * hotspot + 500 + i)])
                .chain([vec![(1000 * hotspot + 800, 1000 * hotspot + 900)]])
        })
        .collect::<Vec<_>>();
    let segments = prune_ranges(&ctx, &data_accessor, &ranges, thresholds).await?;
    let (sizes, prefixes) =
        probe_shared_window(&ctx, &data_accessor, &segments, thresholds, 3).await?;
    // One hotspot in three tasks, taken whole.
    assert_eq!(sizes, vec![400; 3]);
    assert_eq!(prefixes, [3]);

    // No contiguous run covers 200, 250, 50, 200 and 50 bytes: the first block pairs
    // with neither neighbour. Skip-fill takes it with both 50-byte ones.
    ctx.get_settings().set_recluster_block_size(300)?;
    let locations = TableMetaLocationGenerator::new("_prefix".to_owned());
    let mut segment_locations = Vec::new();
    for ((min, max), bytes) in [
        ((0, 100), 200),
        ((10, 20), 250),
        ((15, 90), 50),
        ((30, 40), 200),
        ((50, 60), 50),
    ] {
        let block = make_recluster_block(0, min, max, 0, 1000, bytes, bytes / 2);
        segment_locations.push(
            write_recluster_segment(&data_accessor, &locations, vec![block], thresholds, 0).await?,
        );
    }
    let segments = segment_pruning(
        &ctx,
        test_cluster_schema(),
        data_accessor.clone(),
        segment_locations,
    )
    .await?;
    for nodes in [2, 3] {
        let (sizes, prefixes) =
            probe_shared_window(&ctx, &data_accessor, &segments, thresholds, nodes).await?;
        assert_eq!((sizes, prefixes), (vec![300], vec![1]), "{nodes} nodes");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_adaptive_windows_keep_deep_overlap_together() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx: Arc<dyn TableContext> = fixture.new_query_ctx().await?;
    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);
    let mutator = |mode| {
        new_test_mutator(
            ctx.clone(),
            data_accessor.clone(),
            test_cluster_schema(),
            thresholds,
            0,
            1,
            mode,
        )
    };
    let window_sizes = |windows: Vec<Vec<SelectedReclusterSegment>>| {
        let mut sizes = windows.iter().map(Vec::len).collect::<Vec<_>>();
        sizes.sort_unstable();
        sizes
    };

    // Segments [i, 1000 + i]: one deep overlap. Adaptive windows grow to the cap, and
    // the tail does not fold into a full window.
    let wide = (0..40).map(|i| vec![(i, 1000 + i)]).collect::<Vec<_>>();
    let wide = prune_ranges(&ctx, &data_accessor, &wide, thresholds).await?;
    let adaptive = mutator(ReclusterMode::Aggressive).with_adaptive_windows(16);
    let capped = adaptive.select_segments(&wide, 8)?;
    assert_eq!(window_sizes(capped), vec![8, 16, 16]);

    // Disjoint segments: adaptive windows keep the minimum length.
    let narrow = (0..40)
        .map(|i| vec![(10 * i, 10 * i + 5)])
        .collect::<Vec<_>>();
    let narrow = prune_ranges(&ctx, &data_accessor, &narrow, thresholds).await?;
    let adaptive = mutator(ReclusterMode::Aggressive).with_adaptive_windows(128);
    let windows = adaptive.select_segments(&narrow, 8)?;
    assert_eq!(window_sizes(windows), vec![8, 8, 8, 8, 8]);

    // Conservative mode probes only the deepest window: the full one, not the one-segment
    // tail under it.
    let deep = (0..129).map(|i| vec![(i, 100_000 + i)]).collect::<Vec<_>>();
    let deep = prune_ranges(&ctx, &data_accessor, &deep, thresholds).await?;
    let conservative = mutator(ReclusterMode::Conservative).with_adaptive_windows(128);
    let windows = conservative.select_segments(&deep, 32)?;
    assert_eq!(window_sizes(windows), vec![128]);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_shared_budget_window_mixes_sorted_loads() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_recluster_block_size(2000)?;
    let ctx: Arc<dyn TableContext> = ctx;
    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let thresholds = BlockThresholds::new(1000, 100, 100, 100);

    // Two sorted loads over one key range, adjacent blocks sharing a boundary key. A task
    // holds one load; rewriting a load alone changes nothing.
    let locations = TableMetaLocationGenerator::new("_prefix".to_owned());
    let mut segment_locations = Vec::new();
    let mut first_load = HashSet::new();
    for offset in [0, 10] {
        let blocks = (0..20)
            .map(|i| {
                make_recluster_block(0, 20 * i + offset, 20 * i + 20 + offset, 0, 1000, 100, 100)
            })
            .collect::<Vec<_>>();
        if offset == 0 {
            first_load.extend(blocks.iter().map(|block| block.location.0.clone()));
        }
        segment_locations.push(
            write_recluster_segment(&data_accessor, &locations, blocks, thresholds, 0).await?,
        );
    }
    let segments = segment_pruning(
        &ctx,
        test_cluster_schema(),
        data_accessor.clone(),
        segment_locations,
    )
    .await?;
    let (mutator, window) = shared_window(&ctx, &data_accessor, &segments, thresholds, 2)?;
    let (_, parts) =
        materialize_candidate_window(&mutator, window, ReclusterTaskBudget::MAX_TASKS_PER_NODE)
            .await?;
    assert!(!parts.tasks.is_empty());
    for task in &parts.tasks {
        let mut loads = HashSet::new();
        for part in &task.parts.partitions {
            loads.insert(first_load.contains(&FuseBlockPartInfo::from_part(part)?.location));
        }
        assert_eq!(loads.len(), 2, "a task rewrites one sorted load alone");
    }
    Ok(())
}
