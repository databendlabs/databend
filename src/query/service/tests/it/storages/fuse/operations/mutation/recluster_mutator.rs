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
    segment_locations: Vec<SegmentLocation>,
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
        segment_locations,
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

async fn gen_recluster_segments(
    data_accessor: &opendal::Operator,
    location_generator: &TableMetaLocationGenerator,
    num_segments: usize,
    blocks_per_segment: usize,
    row_count: u64,
    block_size: u64,
    file_size: u64,
    thresholds: BlockThresholds,
    cluster_key_id: u32,
) -> anyhow::Result<Vec<meta::Location>> {
    let mut segment_locations = Vec::with_capacity(num_segments);
    for _ in 0..num_segments {
        let blocks = (0..blocks_per_segment)
            .map(|_| {
                make_recluster_block(cluster_key_id, 1, 100, 0, row_count, block_size, file_size)
            })
            .collect::<Vec<_>>();
        segment_locations.push(
            write_recluster_segment(
                data_accessor,
                location_generator,
                blocks,
                thresholds,
                cluster_key_id,
            )
            .await?,
        );
    }
    Ok(segment_locations)
}

async fn gen_recluster_segments_by_level(
    data_accessor: &opendal::Operator,
    location_generator: &TableMetaLocationGenerator,
    level_counts: &[(i32, usize)],
    row_count: u64,
    block_size: u64,
    file_size: u64,
    thresholds: BlockThresholds,
    cluster_key_id: u32,
) -> anyhow::Result<Vec<meta::Location>> {
    let total_segments = level_counts.iter().map(|(_, count)| *count).sum();
    let mut segment_locations = Vec::with_capacity(total_segments);
    for &(level, count) in level_counts {
        for _ in 0..count {
            let block = make_recluster_block(
                cluster_key_id,
                1,
                100,
                level,
                row_count,
                block_size,
                file_size,
            );
            segment_locations.push(
                write_recluster_segment(
                    data_accessor,
                    location_generator,
                    vec![block],
                    thresholds,
                    cluster_key_id,
                )
                .await?,
            );
        }
    }
    Ok(segment_locations)
}

async fn gen_recluster_segments_by_ranges(
    data_accessor: &opendal::Operator,
    location_generator: &TableMetaLocationGenerator,
    ranges_by_segment: &[Vec<(i32, i32)>],
    row_count: u64,
    block_size: u64,
    file_size: u64,
    thresholds: BlockThresholds,
    cluster_key_id: u32,
) -> anyhow::Result<Vec<meta::Location>> {
    let mut segment_locations = Vec::with_capacity(ranges_by_segment.len());
    for ranges in ranges_by_segment {
        let blocks = ranges
            .iter()
            .map(|&(min, max)| {
                make_recluster_block(
                    cluster_key_id,
                    min,
                    max,
                    0,
                    row_count,
                    block_size,
                    file_size,
                )
            })
            .collect::<Vec<_>>();
        segment_locations.push(
            write_recluster_segment(
                data_accessor,
                location_generator,
                blocks,
                thresholds,
                cluster_key_id,
            )
            .await?,
        );
    }
    Ok(segment_locations)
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

async fn gen_recluster_segments_by_vector_stats(
    data_accessor: &opendal::Operator,
    location_generator: &TableMetaLocationGenerator,
    blocks_by_segment: &[VectorSegmentStatsSpec],
    partitions: Option<&[i32]>,
    scalar_cluster_stats: bool,
    row_count: u64,
    block_size: u64,
    file_size: u64,
    thresholds: BlockThresholds,
    cluster_key_id: u32,
    level: i32,
) -> anyhow::Result<Vec<meta::Location>> {
    if let Some(partitions) = partitions {
        assert_eq!(partitions.len(), blocks_by_segment.len());
    }
    let mut segment_locations = Vec::with_capacity(blocks_by_segment.len());
    for (segment_index, blocks_spec) in blocks_by_segment.iter().enumerate() {
        let mut blocks = Vec::with_capacity(blocks_spec.len());
        for &(tenant_min, tenant_max, centroid, radius) in blocks_spec {
            let block_id = Uuid::new_v4().simple().to_string();
            let location = (block_id, DataBlock::VERSION);
            let mut col_stats = HashMap::new();
            col_stats.insert(
                0,
                ColumnStatistics::new(
                    Scalar::from(tenant_min),
                    Scalar::from(tenant_max),
                    0,
                    4,
                    Some(1),
                ),
            );

            let mut vector_stats = HashMap::new();
            vector_stats.insert(
                (1, VectorDistanceType::L2),
                vector_column_stats(centroid, radius),
            );

            let mut block = BlockMeta::new(
                row_count,
                block_size,
                file_size,
                col_stats,
                HashMap::default(),
                Some(ClusterStatistics::new(
                    cluster_key_id,
                    if scalar_cluster_stats {
                        vec![Scalar::from(tenant_min)]
                    } else {
                        vec![]
                    },
                    if scalar_cluster_stats {
                        vec![Scalar::from(tenant_max)]
                    } else {
                        vec![]
                    },
                    level,
                )),
                location,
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
            );
            block.vector_stats = Some(vector_stats);
            let block = Arc::new(block);
            blocks.push(if let Some(partitions) = partitions {
                with_partition(block, partitions[segment_index])
            } else {
                block
            });
        }

        segment_locations.push(
            write_recluster_segment(
                data_accessor,
                location_generator,
                blocks,
                thresholds,
                cluster_key_id,
            )
            .await?,
        );
    }
    Ok(segment_locations)
}

async fn materialize_segments_by_level_with_mode(
    level_counts: &[(i32, usize)],
    thresholds: BlockThresholds,
    max_tasks: usize,
    mode: ReclusterMode,
) -> anyhow::Result<(u64, ReclusterParts)> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_recluster_block_size(1000)?;

    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());
    let cluster_key_id = 0;
    let segment_locations = gen_recluster_segments_by_level(
        &data_accessor,
        &location_generator,
        level_counts,
        1000,
        100,
        100,
        thresholds,
        cluster_key_id,
    )
    .await?;

    let ctx: Arc<dyn TableContext> = ctx.clone();
    let (_, block_num, parts) = materialize_segment_locations_with_mode(
        ctx,
        data_accessor,
        segment_locations,
        thresholds,
        cluster_key_id,
        max_tasks,
        1000,
        mode,
    )
    .await?;
    Ok((block_num, parts))
}

async fn materialize_segments_by_level_and_size(
    level_sizes: &[(i32, u64)],
    thresholds: BlockThresholds,
) -> anyhow::Result<(u64, ReclusterParts)> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_recluster_block_size(1000)?;

    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());
    let cluster_key_id = 0;
    let mut segment_locations = Vec::with_capacity(level_sizes.len());
    for &(level, block_size) in level_sizes {
        let block = make_recluster_block(
            cluster_key_id,
            1,
            100,
            level,
            1000,
            block_size,
            block_size / 2,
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

    let ctx: Arc<dyn TableContext> = ctx;
    let (_, block_num, parts) = materialize_segment_locations_with_mode(
        ctx,
        data_accessor,
        segment_locations,
        thresholds,
        cluster_key_id,
        1,
        1000,
        ReclusterMode::Aggressive,
    )
    .await?;
    Ok((block_num, parts))
}

async fn materialize_terminal_blocks(
    row_count: u64,
    block_size: u64,
    file_size: u64,
    block_count: usize,
    thresholds: BlockThresholds,
) -> anyhow::Result<ReclusterParts> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_recluster_block_size(1000)?;

    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());
    let cluster_key_id = 0;
    let segment_locations = gen_recluster_segments_by_level(
        &data_accessor,
        &location_generator,
        &[(32, block_count)],
        row_count,
        block_size,
        file_size,
        thresholds,
        cluster_key_id,
    )
    .await?;

    let ctx: Arc<dyn TableContext> = ctx;
    let (_, _, parts) = materialize_segment_locations_with_mode(
        ctx,
        data_accessor,
        segment_locations,
        thresholds,
        cluster_key_id,
        1,
        1000,
        ReclusterMode::Aggressive,
    )
    .await?;
    Ok(parts)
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
    let segment_locations = create_segment_location_vector(segment_locations, None);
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

async fn materialize_candidate_window(
    mutator: &ReclusterMutator,
    selected_segs: Vec<SelectedReclusterSegment>,
    task_budget: usize,
) -> anyhow::Result<(u64, ReclusterParts)> {
    let segment_indexes = selected_segs
        .iter()
        .map(|segment| (segment.loc.location.clone(), segment.loc.segment_idx))
        .collect::<HashMap<_, _>>();
    let decode_runtime = Arc::new(Runtime::with_worker_threads(
        2,
        Some("recluster-block-meta-test-worker".to_owned()),
    )?);
    let decode_semaphore = Arc::new(Semaphore::new(4));
    let window = mutator
        .probe_candidate_window(selected_segs, task_budget, decode_runtime, decode_semaphore)
        .await?;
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
    // A chain of three ranges has avg depth 2. Only one pair fits in a task,
    // and merging either pair leaves its output overlapping the third block:
    // avg depth is still 2. Do not fall back to packing a zero-gain pair.
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);
    let blocks = [(1, 10), (5, 15), (14, 20)]
        .into_iter()
        .map(|(min, max)| make_recluster_block(0, min, max, 0, 1000, 100, 50))
        .collect();
    let location = write_recluster_segment(&operator, &locations, blocks, thresholds, 0).await?;
    for mode in [ReclusterMode::Aggressive, ReclusterMode::Conservative] {
        let (_, count, parts) = materialize_segment_locations_with_mode(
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
        assert_eq!(count, 0);
        assert!(parts.is_empty());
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
async fn test_removed_segments_match_selected_blocks() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_recluster_block_size(1000)?;

    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());
    let cluster_key_id = 0;
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);

    let segment_locations = gen_recluster_segments_by_ranges(
        &data_accessor,
        &location_generator,
        &[
            vec![(1, 10), (2, 9), (12, 13)],
            vec![(20, 21), (22, 23)],
            vec![(30, 31), (32, 33)],
        ],
        1000,
        100,
        100,
        thresholds,
        cluster_key_id,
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
async fn test_compact_window_segments_repacks_untouched_segments() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_recluster_block_size(1000)?;
    ctx.get_settings().set_setting(
        "enable_recluster_compact_window_segments".into(),
        "1".into(),
    )?;

    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());
    let cluster_key_id = 0;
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
        let segment_locations = gen_recluster_segments_by_ranges(
            &data_accessor,
            &location_generator,
            &ranges,
            1000,
            100,
            100,
            thresholds,
            cluster_key_id,
        )
        .await?;

        let ctx: Arc<dyn TableContext> = ctx.clone();
        let (_, block_num, parts) = materialize_segment_locations_with_mode(
            ctx,
            data_accessor.clone(),
            segment_locations,
            thresholds,
            cluster_key_id,
            1,
            1000,
            ReclusterMode::Aggressive,
        )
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
    // Blocks this small are compacted: the 32 blocks of each window make one task as
    // deep as its blocks, an early accept once the task bytes reach 3/4 of the memory.
    fixture
        .execute_command(&format!(
            "alter table {table} set options(row_per_block = 100000)"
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
async fn test_tail_rounds_repack_the_tail() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    // 76 segments behind the 1024 of the head range.
    create_underfull_segments(&fixture, 1100).await?;
    let table = fixture.latest_default_table().await?;
    let fuse_table = FuseTable::try_from_table(table.as_ref())?;

    for (tail_rounds, second_round_in_tail) in [("0", false), ("1", true)] {
        let mut carry = ReclusterFinalCarry::default();
        let mut removed = Vec::new();
        // Nothing is committed: the head range has the same repack in each round.
        for _ in 0..2 {
            let ctx = fixture.new_query_ctx().await?;
            let settings = ctx.get_settings();
            settings.set_max_threads(8)?;
            settings.set_setting(
                "enable_recluster_compact_window_segments".into(),
                "1".into(),
            )?;
            settings.set_setting("enable_recluster_tail_rounds".into(), tail_rounds.into())?;
            let (parts, _) = fuse_table
                .do_recluster(
                    ctx,
                    None,
                    None,
                    ReclusterMode::Aggressive,
                    &mut carry,
                    &HashSet::new(),
                )
                .await?
                .expect("the table has a snapshot");
            assert!(parts.tasks.is_empty());
            removed.push(parts.removed_segment_indexes);
        }
        // The first round goes to the head. The head has no task, so the second one goes
        // to the tail, and repacks it.
        assert_eq!(removed[0].len(), 1024, "tail_rounds={tail_rounds}");
        assert!(removed[0].iter().all(|idx| *idx < 1024));
        if second_round_in_tail {
            assert_eq!(removed[1].len(), 76);
            assert!(removed[1].iter().all(|idx| *idx >= 1024));
        } else {
            assert_eq!(removed[1], removed[0]);
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_tail_rounds_end_final_with_shallow_head_tasks() -> anyhow::Result<()> {
    for (tail_rounds, reclustered) in [("0", true), ("1", false)] {
        let fixture = TestFixture::setup().await?;
        fixture.create_default_database().await?;
        let settings = fixture.default_session().get_settings();
        settings.set_setting("enable_compact_after_write".into(), "0".into())?;
        settings.set_setting("enable_recluster_tail_rounds".into(), tail_rounds.into())?;
        let table = format!(
            "{}.{}",
            fixture.default_db_name(),
            fixture.default_table_name()
        );
        // Two overlapping blocks: a task of depth 2, below 4 times the depth threshold
        // of 1 of a small table. The table has no segment behind the head range.
        for sql in [
            format!("create table {table}(a int) cluster by (a) aggressive_recluster = 1"),
            format!("insert into {table} values (1), (3)"),
            format!("insert into {table} values (2), (4)"),
            format!("alter table {table} recluster final"),
        ] {
            fixture.execute_command(&sql).await?;
        }
        let table = fixture.latest_default_table().await?;
        let snapshot = FuseTable::try_from_table(table.as_ref())?
            .read_table_snapshot()
            .await?
            .unwrap();
        assert_eq!(
            snapshot.summary.block_count == 1,
            reclustered,
            "tail_rounds={tail_rounds}"
        );
        assert_eq!(snapshot.summary.row_count, 4);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_compacts_small_overlaps() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());

    let data_accessor = ctx.get_application_level_data_operator()?.operator();

    let cluster_key_id = 0;
    let thresholds = BlockThresholds::default();
    let segment_locations = gen_recluster_segments_by_ranges(
        &data_accessor,
        &location_generator,
        &[vec![(1, 3)], vec![(2, 4)], vec![(4, 5)]],
        1,
        1,
        1,
        thresholds,
        cluster_key_id,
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
        // A range with min > max was written by an unsorted block: it is sorted again
        // instead of failing the depth calculation of its window.
        ("inverted_range", vec![Some(1)], 1000, 100, 4, vec![(
            ReclusterTaskKind::SortBlocks,
            1,
        )]),
        // Every inverted block of the window is found at once and packed into one task.
        (
            "inverted_ranges_with_ordered",
            vec![Some(1), Some(1), Some(1), Some(1)],
            1000,
            100,
            1,
            vec![(ReclusterTaskKind::SortBlocks, 2)],
        ),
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
async fn test_recluster_after_cluster_key_change() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    fixture.create_default_database().await?;
    for mode in [0, 1] {
        let table = format!("{}.cluster_key_change_{mode}", fixture.default_db_name());
        for sql in [
            format!(
                "CREATE TABLE {table}(a INT, b INT) CLUSTER BY (a) ROW_PER_BLOCK=2 BLOCK_PER_SEGMENT=2 AGGRESSIVE_RECLUSTER={mode}"
            ),
            format!("INSERT INTO {table} SELECT number, 31-number FROM numbers(32)"),
            format!("ALTER TABLE {table} RECLUSTER FINAL"),
            format!("ALTER TABLE {table} CLUSTER BY (b, a)"),
            format!("INSERT INTO {table} SELECT number, number FROM numbers(8)"),
            format!("ALTER TABLE {table} RECLUSTER FINAL"),
        ] {
            fixture.execute_command(&sql).await?;
        }
        let blocks: Vec<DataBlock> = fixture
            .execute_query(&format!(
                "SELECT count()=40 AND sum(a)=524 AND sum(b)=524 FROM {table}"
            ))
            .await?
            .try_collect()
            .await?;
        assert_eq!(blocks.len(), 1);
        assert_eq!(
            blocks[0].get_by_offset(0).index(0),
            Some(ScalarRef::Boolean(true))
        );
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
    ctx.get_settings().set_max_threads(2)?;

    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());

    let cluster_key_id = 0;
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);
    let segment_locations = gen_recluster_segments_by_ranges(
        &data_accessor,
        &location_generator,
        &[vec![(1, 2)], vec![(3, 4)], vec![(5, 6)]],
        1000,
        100,
        100,
        thresholds,
        cluster_key_id,
    )
    .await?;

    let schema = test_cluster_schema();
    let ctx: Arc<dyn TableContext> = ctx.clone();
    let compact_segments = segment_pruning(
        &ctx,
        schema.clone(),
        data_accessor.clone(),
        create_segment_location_vector(segment_locations.clone(), None),
    )
    .await?;
    let mutator = new_test_mutator(
        ctx.clone(),
        data_accessor.clone(),
        schema.clone(),
        thresholds,
        cluster_key_id,
        1,
        ReclusterMode::Conservative,
    );
    let selected_segs = mutator
        .select_segments(&compact_segments, 8)?
        .into_iter()
        .next()
        .expect("repack-only window should be selected");
    let decode_runtime = Arc::new(Runtime::with_worker_threads(
        2,
        Some("recluster-block-meta-test-worker".to_owned()),
    )?);
    let decode_semaphore = Arc::new(Semaphore::new(4));
    let window = mutator
        .probe_candidate_window(selected_segs, 1, decode_runtime, decode_semaphore)
        .await?;
    assert_eq!(window.task_count(), 1);
    let score = window.task_score(0);
    assert_eq!(score.selected_total_bytes, 0);
    assert_eq!(score.max_depth, 0);
    assert_eq!(score.average_depth, 0.0);

    let ctx: Arc<dyn TableContext> = ctx.clone();
    let (_, block_num, parts) = materialize_segment_locations_with_mode(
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

    assert_eq!(block_num, 3);
    assert!(parts.tasks.is_empty());
    assert_eq!(parts.remained_blocks.len(), 3);
    assert_eq!(parts.removed_segment_indexes.len(), 3);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_conservative_repack_unordered_window_without_rewrite() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_recluster_block_size(1000)?;

    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());
    let cluster_key_id = 0;
    let thresholds = BlockThresholds::new(1000, 100, 100, 2);
    let segment_locations = gen_recluster_segments_by_ranges(
        &data_accessor,
        &location_generator,
        &[vec![(3, 4), (1, 2)]],
        1000,
        100,
        100,
        thresholds,
        cluster_key_id,
    )
    .await?;

    let schema = test_cluster_schema();
    let ctx: Arc<dyn TableContext> = ctx.clone();
    let compact_segments = segment_pruning(
        &ctx,
        schema.clone(),
        data_accessor.clone(),
        create_segment_location_vector(segment_locations.clone(), None),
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
    let decode_runtime = Arc::new(Runtime::with_worker_threads(
        2,
        Some("recluster-block-meta-test-worker".to_owned()),
    )?);
    let decode_semaphore = Arc::new(Semaphore::new(4));
    let aggressive_window = aggressive_mutator
        .probe_candidate_window(
            selected_segs.clone(),
            1,
            decode_runtime.clone(),
            decode_semaphore.clone(),
        )
        .await?;
    assert_eq!(aggressive_window.task_count(), 0);

    let conservative_window = conservative_mutator
        .probe_candidate_window(selected_segs, 1, decode_runtime, decode_semaphore)
        .await?;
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
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());
    let cluster_key_id = 0;
    let thresholds = BlockThresholds::new(1000, 100, 100, 2);

    let segment_locations = gen_recluster_segments_by_ranges(
        &data_accessor,
        &location_generator,
        &[
            vec![(1, 10)],
            vec![(2, 9)],
            vec![(20, 30)],
            vec![(21, 29)],
            vec![(40, 41)],
            vec![(50, 51)],
            vec![(60, 61)],
        ],
        1000,
        100,
        100,
        thresholds,
        cluster_key_id,
    )
    .await?;

    let schema = test_cluster_schema();
    let ctx: Arc<dyn TableContext> = ctx.clone();
    let segment_locations = create_segment_location_vector(segment_locations, None);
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
    let segment_locations = gen_recluster_segments_by_ranges(
        &data_accessor,
        &location_generator,
        &[
            vec![(1, 10)],
            vec![(2, 9)],
            vec![(3, 8)],
            vec![(4, 7)],
            vec![(5, 6)],
        ],
        1000,
        100,
        100,
        thresholds,
        cluster_key_id,
    )
    .await?;
    let segment_locations = create_segment_location_vector(segment_locations, None);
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
    let segment_locations = gen_recluster_segments_by_ranges(
        &data_accessor,
        &location_generator,
        &[vec![(1, 2)], vec![(1, 2)], vec![(1, 2)], vec![(1, 2)]],
        1000,
        100,
        100,
        thresholds,
        cluster_key_id,
    )
    .await?;
    let segment_locations = create_segment_location_vector(segment_locations, None);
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
        create_segment_location_vector(segment_locations, None),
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
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());
    let cluster_key_id = 0;
    let thresholds = BlockThresholds::new(1000, 100, 100, 2);

    let segment_locations = gen_recluster_segments_by_ranges(
        &data_accessor,
        &location_generator,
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
        1000,
        100,
        100,
        thresholds,
        cluster_key_id,
    )
    .await?;

    let schema = test_cluster_schema();
    let ctx: Arc<dyn TableContext> = ctx.clone();
    let compact_segments = segment_pruning(
        &ctx,
        schema.clone(),
        data_accessor.clone(),
        create_segment_location_vector(segment_locations, None),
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

    let segment_locations = gen_recluster_segments_by_ranges(
        &data_accessor,
        &TableMetaLocationGenerator::new("_prefix_disjoint".to_owned()),
        &[vec![(1, 2)], vec![(3, 4)], vec![(5, 6)]],
        1000,
        100,
        100,
        thresholds,
        cluster_key_id,
    )
    .await?;

    let compact_segments = segment_pruning(
        &ctx,
        schema,
        data_accessor,
        create_segment_location_vector(segment_locations, None),
    )
    .await?;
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
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());
    let cluster_key_id = 0;
    let thresholds = BlockThresholds::new(1000, 100, 100, 1);

    let segment_locations = gen_recluster_segments_by_vector_stats(
        &data_accessor,
        &location_generator,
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
        1000,
        100,
        100,
        thresholds,
        cluster_key_id,
        0,
    )
    .await?;

    let schema = vector_recluster_schema();
    let ctx: Arc<dyn TableContext> = ctx.clone();
    let compact_segments = segment_pruning(
        &ctx,
        schema.clone(),
        data_accessor.clone(),
        create_segment_location_vector(segment_locations, None),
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
                &location_generator,
                &[vec![
                    (1, 1, [0.0, 0.0], 1.0),
                    (1, 1, [10.0, 0.0], 1.0),
                    (1, 1, [20.0, 0.0], 1.0),
                ]],
                None,
                true,
                1000,
                100,
                100,
                thresholds,
                cluster_key_id,
                0,
            )
            .await?;
            segment_pruning(
                &ctx,
                schema.clone(),
                data_accessor.clone(),
                create_segment_location_vector(locations, None),
            )
            .await?
        } else {
            compact_segments.clone()
        };
        let vector_cluster_info = VectorClusterInfo {
            key_index: 1,
            column_id: 1,
            column_name: "embedding".to_string(),
            dimension: 2,
            distance_type: VectorDistanceType::L2,
        };
        let mutator = ReclusterMutator::new(
            ctx.clone(),
            data_accessor.clone(),
            schema.clone(),
            vec![test_cluster_key_expr(), test_vector_cluster_key_expr()],
            1.0,
            thresholds,
            ClusterKeyInfo::new((current_key_id, "(c0)".to_string()), ClusterType::Linear),
            0,
            1,
            if disjoint {
                ReclusterMode::Aggressive
            } else {
                ReclusterMode::Conservative
            },
            Some(vector_cluster_info),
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
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());
    let cluster_key_id = 0;
    let thresholds = BlockThresholds::new(1000, 100, 100, 1);

    // (level, full pass of RECLUSTER FINAL)
    for (level, full_pass) in [(0, false), (1, false), (2, false), (1, true), (2, true)] {
        let segment_locations = gen_recluster_segments_by_vector_stats(
            &data_accessor,
            &location_generator,
            &[
                vec![(1, 1, [0.0, 0.0], 1.0)],
                vec![(2, 2, [0.5, 0.0], 1.0)],
                vec![(3, 3, [10.0, 0.0], 1.0)],
            ],
            None,
            false,
            1000,
            100,
            100,
            thresholds,
            cluster_key_id,
            level,
        )
        .await?;

        let schema = vector_recluster_schema();
        let query_ctx: Arc<dyn TableContext> = ctx.clone();
        let compact_segments = segment_pruning(
            &query_ctx,
            schema.clone(),
            data_accessor.clone(),
            create_segment_location_vector(segment_locations, None),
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
            let vector_cluster_info = VectorClusterInfo {
                key_index: 0,
                column_id: 1,
                column_name: "embedding".to_string(),
                dimension: 2,
                distance_type: VectorDistanceType::L2,
            };
            let mutator = ReclusterMutator::new(
                query_ctx.clone(),
                data_accessor.clone(),
                schema.clone(),
                vec![test_vector_cluster_key_expr()],
                1.0,
                mutator_thresholds,
                ClusterKeyInfo::new((cluster_key_id, "(c0)".to_string()), ClusterType::Linear),
                0,
                1,
                mode,
                Some(vector_cluster_info),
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
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());
    let cluster_key_id = 0;
    let thresholds = BlockThresholds::new(1000, 100, 100, 1);
    let segment_locations = gen_recluster_segments_by_vector_stats(
        &data_accessor,
        &location_generator,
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
        1000,
        100,
        100,
        thresholds,
        cluster_key_id,
        0,
    )
    .await?;

    let schema = vector_recluster_schema();
    let ctx: Arc<dyn TableContext> = ctx;
    let compact_segments = segment_pruning(
        &ctx,
        schema.clone(),
        data_accessor.clone(),
        create_segment_location_vector(segment_locations, None),
    )
    .await?;
    let vector_cluster_info = VectorClusterInfo {
        key_index: 0,
        column_id: 1,
        column_name: "embedding".to_string(),
        dimension: 2,
        distance_type: VectorDistanceType::L2,
    };
    let mutator = ReclusterMutator::new(
        ctx,
        data_accessor,
        schema,
        vec![test_vector_cluster_key_expr()],
        1.0,
        thresholds,
        ClusterKeyInfo::new((cluster_key_id, "(c0)".to_string()), ClusterType::Linear),
        1,
        1,
        ReclusterMode::Aggressive,
        Some(vector_cluster_info),
    );

    let windows = mutator.select_segments(&compact_segments, 8)?;
    assert_partition_isolated(&windows, 5);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_builds_multiple_peaks_in_one_window() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_recluster_block_size(1000)?;

    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());
    let cluster_key_id = 0;
    let thresholds = BlockThresholds::new(1000, 100, 100, 1);

    // Peak A is the deepest. Select its three blocks and the two at independent
    // Peak C without expanding into Peak B just to fill the byte budget.
    let segment_locations = gen_recluster_segments_by_ranges(
        &data_accessor,
        &location_generator,
        &[
            vec![(1, 39)],
            vec![(2, 10)],
            vec![(3, 9)],
            vec![(20, 30)],
            vec![(50, 60)],
            vec![(51, 59)],
        ],
        1000,
        100,
        100,
        thresholds,
        cluster_key_id,
    )
    .await?;

    let schema = test_cluster_schema();
    let ctx: Arc<dyn TableContext> = ctx.clone();
    let segment_locations = create_segment_location_vector(segment_locations, None);
    let compact_segments = segment_pruning(
        &ctx,
        schema.clone(),
        data_accessor.clone(),
        segment_locations,
    )
    .await?;
    let mutator = new_test_mutator(
        ctx.clone(),
        data_accessor,
        schema,
        thresholds,
        cluster_key_id,
        2,
        ReclusterMode::Conservative,
    );

    let mut segment_windows = mutator.select_segments(&compact_segments, 1000)?;
    assert_eq!(segment_windows.len(), 1);
    let (_, parts) = materialize_candidate_window(&mutator, segment_windows.remove(0), 2).await?;

    assert_eq!(parts.tasks.len(), 2);

    let mut selected_locations = HashSet::new();
    let mut selected_count = 0;
    for task in &parts.tasks {
        for part in &task.parts.partitions {
            let fuse_part = FuseBlockPartInfo::from_part(part)?;
            selected_count += 1;
            assert!(selected_locations.insert(fuse_part.location.clone()));
        }
    }
    assert_eq!(selected_count, 5);
    let mut counts = task_part_counts(&parts);
    counts.sort_unstable();
    assert_eq!(counts, vec![2, 3]);
    // Every block of a peak overlaps the others: the depth is the block count.
    for task in &parts.tasks {
        assert_eq!(task.overlap_depth, task.parts.len());
    }

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_task_overlap_depth_of_a_chain() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_recluster_block_size(1000)?;

    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());
    let cluster_key_id = 0;
    let thresholds = BlockThresholds::new(1000, 100, 100, 1);

    // Each block overlaps only its neighbours, so no key is covered by more than two
    // blocks, however many blocks the task selects.
    let segment_locations = gen_recluster_segments_by_ranges(
        &data_accessor,
        &location_generator,
        &[
            vec![(0, 11)],
            vec![(10, 21)],
            vec![(20, 31)],
            vec![(30, 41)],
            vec![(40, 51)],
            vec![(50, 61)],
        ],
        1000,
        100,
        100,
        thresholds,
        cluster_key_id,
    )
    .await?;

    let schema = test_cluster_schema();
    let ctx: Arc<dyn TableContext> = ctx.clone();
    let compact_segments = segment_pruning(
        &ctx,
        schema.clone(),
        data_accessor.clone(),
        create_segment_location_vector(segment_locations, None),
    )
    .await?;
    let mutator = new_test_mutator(
        ctx.clone(),
        data_accessor,
        schema,
        thresholds,
        cluster_key_id,
        1,
        ReclusterMode::Conservative,
    );

    let mut segment_windows = mutator.select_segments(&compact_segments, 1000)?;
    assert_eq!(segment_windows.len(), 1);
    let (_, parts) = materialize_candidate_window(&mutator, segment_windows.remove(0), 1).await?;

    assert_eq!(parts.tasks.len(), 1);
    let task = &parts.tasks[0];
    assert_eq!(task.kind, ReclusterTaskKind::MergeBlocks);
    assert!(task.parts.len() > 2, "selected {} blocks", task.parts.len());
    assert_eq!(task.overlap_depth, 2);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_splits_hotspot_by_memory() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_recluster_block_size(1000)?;

    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());
    let cluster_key_id = 0;
    let thresholds = BlockThresholds::new(1000, 10, 10, 1000);

    // 300 small blocks are 3000 bytes total. With a 1000-byte task memory
    // threshold they should be packed into three full hotspot tasks, even when
    // four workers are available.
    let segment_locations = gen_recluster_segments(
        &data_accessor,
        &location_generator,
        30,
        10,
        1000,
        10,
        10,
        thresholds,
        cluster_key_id,
    )
    .await?;

    let ctx: Arc<dyn TableContext> = ctx.clone();
    let (_, block_num, parts) = materialize_segment_locations_with_mode(
        ctx,
        data_accessor,
        segment_locations,
        thresholds,
        cluster_key_id,
        4,
        1000,
        ReclusterMode::Conservative,
    )
    .await?;

    assert_eq!(block_num, 300);
    assert_eq!(parts.tasks.len(), 3);
    assert_eq!(task_part_counts(&parts), vec![100, 100, 100]);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_repacks_when_min_task_over_memory() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_recluster_block_size(150)?;

    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());
    let cluster_key_id = 0;
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);

    let segment_locations = gen_recluster_segments_by_ranges(
        &data_accessor,
        &location_generator,
        &[vec![(1, 10)], vec![(2, 9)], vec![(3, 8)]],
        1000,
        100,
        100,
        thresholds,
        cluster_key_id,
    )
    .await?;

    let ctx: Arc<dyn TableContext> = ctx.clone();
    let (_, block_num, parts) = materialize_segment_locations_with_mode(
        ctx,
        data_accessor,
        segment_locations,
        thresholds,
        cluster_key_id,
        2,
        1000,
        ReclusterMode::Conservative,
    )
    .await?;

    assert_eq!(block_num, 3);
    assert!(parts.tasks.is_empty());
    assert_eq!(parts.remained_blocks.len(), 3);
    assert_eq!(parts.removed_segment_indexes.len(), 3);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_skips_singleton_over_memory() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_recluster_block_size(100)?;

    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());
    let cluster_key_id = 0;
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);

    // In source order [40, 40, 90, 20], skip-fill combines 40+40+20.
    // The 90-byte source cannot join that task or form a singleton merge.
    let mut segment_locations = Vec::new();
    for (range, block_size) in [((1, 10), 40), ((2, 9), 40), ((3, 8), 90), ((4, 7), 20)] {
        segment_locations.extend(
            gen_recluster_segments_by_ranges(
                &data_accessor,
                &location_generator,
                &[vec![range]],
                1000,
                block_size,
                100,
                thresholds,
                cluster_key_id,
            )
            .await?,
        );
    }

    let ctx: Arc<dyn TableContext> = ctx.clone();
    let (_, block_num, parts) = materialize_segment_locations_with_mode(
        ctx,
        data_accessor,
        segment_locations,
        thresholds,
        cluster_key_id,
        2,
        1000,
        ReclusterMode::Conservative,
    )
    .await?;

    assert_eq!(block_num, 3);
    assert_eq!(parts.tasks.len(), 1);
    assert_eq!(task_part_counts(&parts), vec![3]);
    assert_eq!(parts.tasks[0].total_bytes, 100);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_prefers_hotspot_without_side_expansion() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_recluster_block_size(100)?;

    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());
    let cluster_key_id = 0;
    let thresholds = BlockThresholds::new(1000, 10, 100, 1000);

    let mut segment_locations = Vec::new();
    segment_locations.extend(
        gen_recluster_segments_by_ranges(
            &data_accessor,
            &location_generator,
            &[vec![(1, 39)], vec![(2, 39)]],
            1000,
            15,
            15,
            thresholds,
            cluster_key_id,
        )
        .await?,
    );
    let hotspot_ranges = vec![vec![(40, 60)]; 4];
    segment_locations.extend(
        gen_recluster_segments_by_ranges(
            &data_accessor,
            &location_generator,
            &hotspot_ranges,
            1000,
            20,
            20,
            thresholds,
            cluster_key_id,
        )
        .await?,
    );
    segment_locations.extend(
        gen_recluster_segments_by_ranges(
            &data_accessor,
            &location_generator,
            &[vec![(61, 90)], vec![(61, 89)]],
            1000,
            15,
            15,
            thresholds,
            cluster_key_id,
        )
        .await?,
    );

    let ctx: Arc<dyn TableContext> = ctx.clone();
    let (_, block_num, parts) = materialize_segment_locations_with_mode(
        ctx,
        data_accessor,
        segment_locations,
        thresholds,
        cluster_key_id,
        2,
        1000,
        ReclusterMode::Conservative,
    )
    .await?;

    // The four central blocks offer more gain per byte than pulling a side
    // block into the output range just to fill the remaining 20 bytes.
    assert_eq!(block_num, 4);
    assert_eq!(parts.tasks.len(), 1);
    assert_eq!(task_part_counts(&parts), vec![4]);
    assert_eq!(parts.tasks[0].total_bytes, 80);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_keeps_hotspot_plateau() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_recluster_block_size(100)?;

    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());
    let cluster_key_id = 0;
    let thresholds = BlockThresholds::new(1000, 10, 100, 1000);

    // Points 20, 30, and 40 all have the same max depth. The last block enters
    // the plateau after the first max point, so selecting only max_point would
    // leave it out once the first max-point task is already 80% full.
    let mut segment_locations = Vec::new();
    for (range, block_size) in [
        ((10, 20), 30),
        ((10, 40), 30),
        ((20, 40), 20),
        ((30, 50), 10),
    ] {
        segment_locations.extend(
            gen_recluster_segments_by_ranges(
                &data_accessor,
                &location_generator,
                &[vec![range]],
                1000,
                block_size,
                block_size,
                thresholds,
                cluster_key_id,
            )
            .await?,
        );
    }

    let ctx: Arc<dyn TableContext> = ctx.clone();
    let (_, block_num, parts) = materialize_segment_locations_with_mode(
        ctx,
        data_accessor,
        segment_locations,
        thresholds,
        cluster_key_id,
        2,
        1000,
        ReclusterMode::Conservative,
    )
    .await?;

    assert_eq!(block_num, 4);
    assert_eq!(parts.tasks.len(), 1);
    assert_eq!(task_part_counts(&parts), vec![4]);
    assert_eq!(parts.tasks[0].total_bytes, 90);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_joint_gain_can_leave_hotspot_tail_for_later() -> anyhow::Result<()> {
    let fixture = TestFixture::setup().await?;
    let ctx = fixture.new_query_ctx().await?;
    ctx.get_settings().set_recluster_block_size(100)?;

    let data_accessor = ctx.get_application_level_data_operator()?.operator();
    let location_generator = TableMetaLocationGenerator::new("_prefix".to_owned());
    let cluster_key_id = 0;
    let thresholds = BlockThresholds::new(1000, 10, 100, 1000);

    let mut segment_locations = Vec::new();
    segment_locations.extend(
        gen_recluster_segments_by_ranges(
            &data_accessor,
            &location_generator,
            &[vec![(1, 39)], vec![(2, 39)]],
            1000,
            15,
            15,
            thresholds,
            cluster_key_id,
        )
        .await?,
    );
    let hotspot_ranges = vec![vec![(40, 60)]; 11];
    segment_locations.extend(
        gen_recluster_segments_by_ranges(
            &data_accessor,
            &location_generator,
            &hotspot_ranges,
            1000,
            20,
            20,
            thresholds,
            cluster_key_id,
        )
        .await?,
    );
    segment_locations.extend(
        gen_recluster_segments_by_ranges(
            &data_accessor,
            &location_generator,
            &[vec![(61, 90)], vec![(61, 89)]],
            1000,
            15,
            15,
            thresholds,
            cluster_key_id,
        )
        .await?,
    );

    let ctx: Arc<dyn TableContext> = ctx.clone();
    let (_, block_num, parts) = materialize_segment_locations_with_mode(
        ctx,
        data_accessor,
        segment_locations,
        thresholds,
        cluster_key_id,
        3,
        1000,
        ReclusterMode::Conservative,
    )
    .await?;

    // Two full runs win on joint gain. Selecting the remaining hotspot block
    // together with its sides would enlarge the output range without winning
    // the gain comparison; an available task slot need not be filled.
    assert_eq!(block_num, 10);
    assert_eq!(parts.tasks.len(), 2);
    assert_eq!(task_part_counts(&parts), vec![5, 5]);
    assert!(parts.tasks.iter().all(|task| task.total_bytes == 100));

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_defers_after_empty_group() -> anyhow::Result<()> {
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);
    let (block_num, parts) = materialize_segments_by_level_with_mode(
        &[(0, 1), (1, 3), (2, 10)],
        thresholds,
        1,
        ReclusterMode::Conservative,
    )
    .await?;

    // Empty groups must not consume the single defer slot. The first real small
    // group is deferred, so a later larger group can use the only task slot.
    assert_eq!(block_num, 10);
    assert_eq!(parts.tasks.len(), 1);
    assert_eq!(parts.tasks[0].level, 2);
    assert_eq!(task_part_counts(&parts), vec![10]);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_fills_budget_with_next_task() -> anyhow::Result<()> {
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);
    let (block_num, parts) = materialize_segments_by_level_with_mode(
        &[(1, 3), (2, 4)],
        thresholds,
        2,
        ReclusterMode::Conservative,
    )
    .await?;

    assert_eq!(block_num, 7);
    assert_eq!(parts.tasks.len(), 2);
    assert_eq!(
        parts
            .tasks
            .iter()
            .map(|task| task.level)
            .collect::<Vec<_>>(),
        vec![2, 1]
    );
    assert_eq!(task_part_counts(&parts), vec![4, 3]);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_final_groups_only_low_maturity_levels() -> anyhow::Result<()> {
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);
    // Levels 1 and 2 share the low-maturity group; level 0 stays isolated.
    let (block_num, parts) = materialize_segments_by_level_with_mode(
        &[(0, 1), (1, 1), (2, 1)],
        thresholds,
        1,
        ReclusterMode::Aggressive,
    )
    .await?;

    assert_eq!(block_num, 2);
    assert_eq!(parts.tasks.len(), 1);
    // Level 2 owns exactly half of the logical bytes, so the actual output is level 3.
    assert_eq!(parts.tasks[0].level + 1, 3);
    assert_eq!(task_part_counts(&parts), vec![2]);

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
        let (block_num, parts) =
            materialize_segments_by_level_and_size(&level_sizes, thresholds).await?;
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
async fn test_final_low_maturity_gets_candidate_budget_before_high_levels() -> anyhow::Result<()> {
    let (_, parts) = materialize_segments_by_level_with_mode(
        &[(1, 8), (4, 8)],
        BlockThresholds::new(1000, 100, 100, 10),
        1,
        ReclusterMode::Aggressive,
    )
    .await?;
    assert_eq!(parts.tasks.len(), 1);
    assert_eq!(parts.tasks[0].level + 1, 2);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_final_two_mature_blocks_still_stop() -> anyhow::Result<()> {
    let (_, parts) = materialize_segments_by_level_with_mode(
        &[(2, 2)],
        BlockThresholds::new(1000, 100, 100, 10),
        1,
        ReclusterMode::Aggressive,
    )
    .await?;
    assert!(parts.tasks.is_empty());
    assert_eq!(parts.remained_blocks.len(), 2);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_final_high_level_boundaries() -> anyhow::Result<()> {
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);
    for levels in [[3, 4], [4, 8]] {
        let (block_num, parts) = materialize_segments_by_level_with_mode(
            &[(levels[0], 3), (levels[1], 3)],
            thresholds,
            2,
            ReclusterMode::Aggressive,
        )
        .await?;
        assert_eq!(block_num, 6);
        assert_eq!(parts.tasks.len(), 2);
        let mut output_levels = parts
            .tasks
            .iter()
            .map(|task| task.level + 1)
            .collect::<Vec<_>>();
        output_levels.sort_unstable();
        assert_eq!(output_levels, levels.map(|level| level + 1));
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_repacks_max_level_without_rewrite() -> anyhow::Result<()> {
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);
    let (block_num, parts) = materialize_segments_by_level_with_mode(
        &[(32, 3)],
        thresholds,
        1,
        ReclusterMode::Aggressive,
    )
    .await?;

    assert_eq!(block_num, 3);
    assert!(parts.tasks.is_empty());
    assert_eq!(parts.remained_blocks.len(), 3);
    assert_eq!(parts.removed_segment_indexes.len(), 3);

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn test_max_level_blocks_are_never_rewritten() -> anyhow::Result<()> {
    // min_rows_per_block = 800, min_bytes_per_block = 80.
    let thresholds = BlockThresholds::new(1000, 100, 100, 10);
    // Terminal-level blocks stay excluded regardless of size. Narrow-table
    // blocks (rows just below the minimum, bytes far below it) and tiny
    // fragments both used to be reselected by size-based exceptions, and
    // rewriting them produced blocks of the same shape, so RECLUSTER FINAL
    // looped until timeout.
    for (row_count, block_size, file_size) in [(780, 50, 50), (100, 10, 10)] {
        let parts =
            materialize_terminal_blocks(row_count, block_size, file_size, 3, thresholds).await?;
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

    // for r in 1..100 { // <- use this at home
    for r in 1..10 {
        eprintln!("round {}", r);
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
            eprintln!("number_of_blocks must large than 1");
            continue;
        }
        eprintln!(
            "generating segments number of segments {},  number of blocks {}",
            number_of_segments, number_of_blocks,
        );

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

        eprintln!("data ready");

        let ctx: Arc<dyn TableContext> = ctx.clone();
        let segment_locations = create_segment_location_vector(locations.clone(), None);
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
            eprintln!("need_recluster");
            let ReclusterParts {
                tasks,
                remained_blocks,
                removed_segment_indexes,
                ..
            } = parts;
            assert!(tasks.len() <= max_tasks);
            eprintln!("tasks_num: {}, max_tasks: {}", tasks.len(), max_tasks);
            let mut blocks = Vec::new();
            for task in tasks.into_iter() {
                let parts = task.parts.partitions;
                assert!(task.total_bytes <= recluster_block_size);
                for part in parts.into_iter() {
                    let fuse_part = FuseBlockPartInfo::from_part(&part)?;
                    blocks.push(fuse_part.location.clone());
                }
            }

            eprintln!(
                "selected segments number {}, selected blocks number {}, remained blocks number {}",
                removed_segment_indexes.len(),
                blocks.len(),
                remained_blocks.len()
            );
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
