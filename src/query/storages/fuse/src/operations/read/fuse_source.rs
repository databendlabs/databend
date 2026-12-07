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

databend_common_tracing::register_module_tag!("[FUSE-SOURCE]");

use std::collections::VecDeque;
use std::sync::Arc;

use async_channel::Receiver;
use databend_common_catalog::plan::DataSourceInfo;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::PartInfoType;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::StealablePartitions;
use databend_common_catalog::runtime_filter_info::RuntimeLimitFilter;
use databend_common_catalog::runtime_filter_info::RuntimeScanFilters;
use databend_common_catalog::runtime_filter_info::RuntimeScanStatistics;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::TableSchema;
use databend_common_meta_app::schema::TableInfo;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::core::SourcePipeBuilder;
use log::info;

use super::block_format::FuseParquetBlockFormat;
use super::progressive_limit_gate::ProgressiveLimitGate;
use super::progressive_limit_gate::should_use_progressive_limit;
use super::read_block_context::ReadBlockContext;
use super::read_data_transform::ReadDataTransform;
use crate::FuseStorageFormat;
use crate::FuseTable;
use crate::fuse_part::FuseBlockPartInfo;
use crate::io::BlockReader;
use crate::io::VirtualColumnReader;
use crate::operations::read::DeserializeDataTransform;
use crate::operations::read::partition_stream::PartitionStream;
use crate::operations::read::partition_stream::PartitionStreamSource;
use crate::operations::read::partition_stream::ReceiverPartitionStream;
use crate::operations::read::partition_stream::StealPartitionStream;

#[allow(clippy::too_many_arguments)]
pub fn build_fuse_source_pipeline(
    ctx: Arc<dyn TableContext>,
    storage_format: FuseStorageFormat,
    table_schema: Arc<TableSchema>,
    pipeline: &mut Pipeline,
    block_reader: Arc<BlockReader>,
    max_threads: usize,
    plan: &DataSourcePlan,
    max_io_requests: usize,
    virtual_reader: Arc<Option<VirtualColumnReader>>,
    receiver: Option<Receiver<Result<PartInfoPtr>>>,
) -> Result<()> {
    build_fuse_source_pipeline_with_drop_filter(
        ctx,
        storage_format,
        table_schema,
        pipeline,
        block_reader,
        max_threads,
        plan,
        max_io_requests,
        virtual_reader,
        receiver,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_fuse_source_pipeline_with_drop_filter(
    ctx: Arc<dyn TableContext>,
    storage_format: FuseStorageFormat,
    table_schema: Arc<TableSchema>,
    pipeline: &mut Pipeline,
    block_reader: Arc<BlockReader>,
    mut max_threads: usize,
    plan: &DataSourcePlan,
    mut max_io_requests: usize,
    virtual_reader: Arc<Option<VirtualColumnReader>>,
    receiver: Option<Receiver<Result<PartInfoPtr>>>,
    receiver_drop_filter: Option<Arc<RuntimeLimitFilter>>,
) -> Result<()> {
    let original_max_io_requests = max_io_requests;
    (max_threads, max_io_requests) = adjust_threads_and_request(max_threads, max_io_requests, plan);

    let batch_size = ctx.get_settings().get_storage_fetch_part_num()? as usize;
    let runtime_scan_filters = ctx.get_runtime_scan_filters(plan.scan_id);
    let source_batch_size = if receiver.is_some() || runtime_scan_filters.row_limit().is_some() {
        1
    } else {
        batch_size
    };
    build_fuse_partitions_source_pipeline(
        ctx.clone(),
        pipeline,
        plan,
        max_io_requests,
        receiver,
        receiver_drop_filter,
        source_batch_size,
    )?;

    build_fuse_read_transform_pipeline(
        ctx,
        storage_format,
        table_schema,
        pipeline,
        block_reader,
        max_threads,
        max_io_requests,
        original_max_io_requests,
        plan,
        virtual_reader,
        false,
    )
}

pub(crate) fn build_fuse_partitions_source_pipeline(
    ctx: Arc<dyn TableContext>,
    pipeline: &mut Pipeline,
    plan: &DataSourcePlan,
    max_io_requests: usize,
    receiver: Option<Receiver<Result<PartInfoPtr>>>,
    receiver_drop_filter: Option<Arc<RuntimeLimitFilter>>,
    batch_size: usize,
) -> Result<()> {
    let waker = pipeline.get_waker();
    let stream: Arc<dyn PartitionStream> = match receiver {
        Some(rx) => Arc::new(ReceiverPartitionStream::with_batch_size_and_drop_filter(
            rx,
            batch_size,
            receiver_drop_filter,
        )),
        None => {
            let partitions = dispatch_partitions(ctx.clone(), plan, max_io_requests);
            let partitions = StealablePartitions::new(partitions, ctx.clone());

            Arc::new(StealPartitionStream::new(partitions, batch_size))
        }
    };

    let mut source_builder = SourcePipeBuilder::create();
    for i in 0..max_io_requests {
        let output = OutputPort::create();
        source_builder.add_source(
            output.clone(),
            PartitionStreamSource::create(
                i,
                waker.clone(),
                output,
                stream.clone(),
                ctx.clone(),
                plan.scan_id,
            )?,
        );
    }
    pipeline.add_pipe(source_builder.finalize());

    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_fuse_read_transform_pipeline(
    ctx: Arc<dyn TableContext>,
    storage_format: FuseStorageFormat,
    table_schema: Arc<TableSchema>,
    pipeline: &mut Pipeline,
    block_reader: Arc<BlockReader>,
    max_threads: usize,
    max_io_requests: usize,
    original_max_io_requests: usize,
    plan: &DataSourcePlan,
    virtual_reader: Arc<Option<VirtualColumnReader>>,
    record_partitions: bool,
) -> Result<()> {
    pipeline.try_resize(max_io_requests)?;

    let block_format = match storage_format {
        FuseStorageFormat::Parquet => FuseParquetBlockFormat::create(),
        FuseStorageFormat::Unsupported => {
            return Err(crate::unsupported_storage_format_error());
        }
    };

    let read_block_context = ReadBlockContext::create(
        ctx.clone(),
        storage_format,
        block_reader.read_context(),
        block_format,
        virtual_reader.clone(),
    )?;
    let prewhere_info = plan
        .push_downs
        .as_ref()
        .and_then(|push_downs| push_downs.prewhere.as_ref());
    // The output columns, read where the prewhere filter is true for every row. Virtual columns
    // are read apart from the block, see `DeserializeDataTransform`.
    let all_true_read_block_context = match prewhere_info {
        Some(prewhere_info) if virtual_reader.is_none() => Some(ReadBlockContext::create(
            ctx.clone(),
            storage_format,
            block_reader
                .change_projection(prewhere_info.output_columns.clone())?
                .read_context(),
            FuseParquetBlockFormat::create(),
            virtual_reader.clone(),
        )?),
        _ => None,
    };

    let outputs_columns = virtual_reader.is_some() || {
        let mut output_schema = plan.schema().as_ref().clone();
        output_schema.remove_internal_fields();
        !output_schema.fields().is_empty()
    };
    // Both lazy segment pruning and the block-meta exchange feed this reader.
    // Decide coverage per incoming block, not when choosing how to prune segments.
    // `enable_top_n = 0` keeps the ordinary scan as a differential baseline.
    let index_score = if !outputs_columns
        && block_reader.schema().fields().is_empty()
        && plan.block_meta_options.query_internal_columns
        && !plan.block_meta_options.update_stream_columns
        && !plan.block_meta_options.reserve_block_index
        && ctx.get_settings().get_enable_top_n()?
    {
        plan.push_downs
            .as_ref()
            .and_then(PushDownInfo::index_top_k_score)
    } else {
        None
    };
    let runtime_scan_filters = ctx.get_runtime_scan_filters(plan.scan_id);
    let progressive_limit_gate = should_use_progressive_limit(&runtime_scan_filters, false)
        .then(|| ProgressiveLimitGate::new(1, max_io_requests, runtime_scan_filters.row_limit()));
    pipeline.add_transform(|input, output| {
        ReadDataTransform::create(
            plan.scan_id,
            index_score.clone(),
            ctx.clone(),
            table_schema.clone(),
            block_reader.clone(),
            read_block_context.clone(),
            all_true_read_block_context.clone(),
            record_partitions,
            prewhere_info,
            outputs_columns,
            progressive_limit_gate.clone(),
            input,
            output,
        )
    })?;

    let original_output_streams = pipeline.output_len();
    pipeline.try_resize(std::cmp::min(max_threads, max_io_requests))?;
    let output_streams = pipeline.output_len();

    if output_streams != original_output_streams {
        info!(
            event = "fuse_source.configured",
            original_max_io_requests,
            max_io_requests,
            original_output_streams,
            output_streams;
            "Block read pipeline configuration adjusted"
        );
    }

    match storage_format {
        FuseStorageFormat::Parquet => {
            pipeline.add_transform(|transform_input, transform_output| {
                DeserializeDataTransform::create(
                    ctx.clone(),
                    block_reader.clone(),
                    plan,
                    transform_input,
                    transform_output,
                    virtual_reader.clone(),
                )
            })?;
        }
        FuseStorageFormat::Unsupported => {
            return Err(crate::unsupported_storage_format_error());
        }
    }

    Ok(())
}

pub fn dispatch_partitions(
    ctx: Arc<dyn TableContext>,
    plan: &DataSourcePlan,
    max_streams: usize,
) -> Vec<VecDeque<PartInfoPtr>> {
    let mut results = Vec::with_capacity(max_streams);
    // Lazy part, we can dispatch them now.
    if plan.parts.partitions_type() == PartInfoType::LazyLevel {
        return results;
    }

    results = vec![VecDeque::new(); max_streams];
    const BATCH_SIZE: usize = 64;
    let mut partitions = Vec::with_capacity(BATCH_SIZE);
    loop {
        let p = ctx.get_partitions(BATCH_SIZE);
        if p.is_empty() {
            break;
        }
        partitions.extend(p);
    }

    // that means the partition is lazy
    if partitions.is_empty() {
        return results;
    }

    // Under runtime TopN (`enable_top_n`), read the most promising blocks
    // first so the shared boundary converges early and prunes the rest.
    let runtime_scan_filters = ctx.get_runtime_scan_filters(plan.scan_id);
    front_load_parts_for_runtime_top_n(
        &mut partitions,
        &runtime_scan_filters,
        max_streams.saturating_mul(16).max(1024),
    );

    for (i, part) in partitions.iter().enumerate() {
        results[i % max_streams].push_back(part.clone());
    }
    results
}

/// Move the `head` most promising parts to the front (sorted) so they are
/// read first. The tail is left unordered on purpose: once the head blocks
/// tighten the shared boundary, tail blocks are pruned at read time anyway,
/// so an O(n log n) sort over a potentially huge part list is avoided.
fn front_load_parts_for_runtime_top_n(
    parts: &mut [PartInfoPtr],
    filters: &RuntimeScanFilters,
    head: usize,
) {
    let Some((_, order)) = filters.preferred_filter() else {
        return;
    };
    let head = head.max(1);
    let compare = |left: &PartInfoPtr, right: &PartInfoPtr| {
        let left_info = FuseBlockPartInfo::from_part(left).ok();
        let left_stats = left_info.and_then(|info| info.columns_stat.as_ref());
        let left_virtual_stats = left_info
            .and_then(|info| info.block_meta_index.as_ref())
            .and_then(|index| index.virtual_block_meta.as_ref())
            .map(|meta| &meta.virtual_column_stats);
        let right_info = FuseBlockPartInfo::from_part(right).ok();
        let right_stats = right_info.and_then(|info| info.columns_stat.as_ref());
        let right_virtual_stats = right_info
            .and_then(|info| info.block_meta_index.as_ref())
            .and_then(|index| index.virtual_block_meta.as_ref())
            .map(|meta| &meta.virtual_column_stats);
        order.compare_ranks(
            &order.rank(RuntimeScanStatistics::new(left_stats, left_virtual_stats)),
            &order.rank(RuntimeScanStatistics::new(right_stats, right_virtual_stats)),
        )
    };

    if parts.len() > head {
        parts.select_nth_unstable_by(head - 1, compare);
        parts[..head].sort_unstable_by(compare);
    } else {
        parts.sort_unstable_by(compare);
    }
}

pub fn adjust_threads_and_request(
    mut max_threads: usize,
    mut max_io_requests: usize,
    plan: &DataSourcePlan,
) -> (usize, usize) {
    let blocks = match (plan.parts.partitions_type(), &plan.source_info) {
        (PartInfoType::BlockLevel, _) => Some(plan.parts.len().max(1)),
        (_, DataSourceInfo::TableSource(info))
            if plan
                .push_downs
                .as_ref()
                .and_then(PushDownInfo::index_top_k_score)
                .is_some() =>
        {
            lazy_index_scan_blocks(info, plan.parts.len())
        }
        _ => None,
    };
    if let Some(blocks) = blocks {
        max_threads = max_threads.min(blocks);
        max_io_requests = max_io_requests.min(blocks);
    }
    (max_threads, max_io_requests)
}

/// The block count of a table whose segments are pruned lazily, from table
/// metadata: the coordinator does not open segments to size the scan. A lazy
/// part is a segment of one block or more, so a stale count never cuts the
/// scan below `lazy_parts`. Attached tables refresh only the snapshot location
/// of their metadata, not its statistics; they keep the configured width.
fn lazy_index_scan_blocks(info: &TableInfo, lazy_parts: usize) -> Option<usize> {
    if FuseTable::is_table_attached(&info.meta.options) {
        return None;
    }
    let blocks = usize::try_from(info.meta.statistics.number_of_blocks?).ok()?;
    Some(blocks.max(lazy_parts)).filter(|&blocks| blocks > 0)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use databend_common_catalog::runtime_filter_info::RuntimeTopNBoundary;
    use databend_common_catalog::runtime_filter_info::RuntimeTopNFilter;
    use databend_common_expression::ColumnId;
    use databend_common_expression::Scalar;
    use databend_common_expression::types::NumberScalar;
    use databend_storages_common_pruner::BlockMetaIndex;
    use databend_storages_common_pruner::VirtualBlockMetaIndex;
    use databend_storages_common_table_meta::meta::ColumnStatistics;
    use databend_storages_common_table_meta::meta::Compression;

    use super::*;

    fn top_n_filter(column_id: u32, asc: bool, nulls_first: bool) -> Arc<RuntimeTopNFilter> {
        let boundary = Arc::new(RuntimeTopNBoundary::new(asc, nulls_first));
        Arc::new(RuntimeTopNFilter::new(column_id, boundary))
    }

    fn int64(value: i64) -> Scalar {
        Scalar::Number(NumberScalar::Int64(value))
    }

    fn stats(min: i64, max: i64, null_count: u64) -> ColumnStatistics {
        ColumnStatistics::new(int64(min), int64(max), null_count, 0, None)
    }

    fn part_with_stats(location: &str, min_max: Option<(i64, i64)>) -> PartInfoPtr {
        part_with_nullable_stats(location, min_max.map(|(min, max)| (min, max, 0)))
    }

    fn part_with_nullable_stats(
        location: &str,
        min_max_nulls: Option<(i64, i64, u64)>,
    ) -> PartInfoPtr {
        FuseBlockPartInfo::create(
            location.to_string(),
            None,
            0,
            1,
            HashMap::new(),
            min_max_nulls.map(|(min, max, nulls)| HashMap::from([(3, stats(min, max, nulls))])),
            Compression::Lz4Raw,
            None,
            None,
            None,
            vec![],
        )
    }

    fn part_with_virtual_stats(
        location: &str,
        query_column_id: ColumnId,
        min: i64,
        max: i64,
    ) -> PartInfoPtr {
        let block_meta_index = BlockMetaIndex {
            virtual_block_meta: Some(VirtualBlockMetaIndex {
                virtual_column_stats: HashMap::from([(query_column_id, stats(min, max, 0))]),
                ..Default::default()
            }),
            ..Default::default()
        };
        FuseBlockPartInfo::create(
            location.to_string(),
            None,
            0,
            1,
            HashMap::new(),
            None,
            Compression::Lz4Raw,
            None,
            Some(block_meta_index),
            None,
            vec![],
        )
    }

    fn part_locations(parts: &[PartInfoPtr]) -> Vec<&str> {
        parts
            .iter()
            .map(|part| {
                FuseBlockPartInfo::from_part(part)
                    .unwrap()
                    .location
                    .as_str()
            })
            .collect()
    }

    #[test]
    fn test_front_load_parts_schedules_promising_blocks_first() {
        let mut parts = vec![
            part_with_stats("mid", Some((4, 40))),
            part_with_stats("no_stats", None),
            part_with_stats("high", Some((7, 70))),
            part_with_stats("low", Some((1, 10))),
        ];

        let no_filters = RuntimeScanFilters::default();
        front_load_parts_for_runtime_top_n(&mut parts, &no_filters, 1024);
        assert_eq!(part_locations(&parts), vec![
            "mid", "no_stats", "high", "low"
        ]);

        let mut asc = RuntimeScanFilters::default();
        asc.push(top_n_filter(3, true, false));
        front_load_parts_for_runtime_top_n(&mut parts, &asc, 1024);
        assert_eq!(part_locations(&parts), vec![
            "low", "mid", "high", "no_stats"
        ]);

        let mut desc = RuntimeScanFilters::default();
        desc.push(top_n_filter(3, false, false));
        front_load_parts_for_runtime_top_n(&mut parts, &desc, 1024);
        assert_eq!(part_locations(&parts), vec![
            "high", "mid", "low", "no_stats"
        ]);

        front_load_parts_for_runtime_top_n(&mut parts, &asc, 2);
        assert_eq!(part_locations(&parts)[..2], ["low", "mid"]);
        let mut tail = part_locations(&parts)[2..].to_vec();
        tail.sort_unstable();
        assert_eq!(tail, vec!["high", "no_stats"]);
    }

    #[test]
    fn test_front_load_parts_uses_virtual_column_statistics() {
        let query_column_id = 3_000_000_000;
        let mut filters = RuntimeScanFilters::default();
        filters.push(top_n_filter(query_column_id, true, false));
        let mut parts = vec![
            part_with_virtual_stats("high", query_column_id, 30, 39),
            part_with_stats("no_virtual_stats", Some((1, 2))),
            part_with_virtual_stats("low", query_column_id, 10, 19),
        ];

        front_load_parts_for_runtime_top_n(&mut parts, &filters, 1024);
        assert_eq!(part_locations(&parts), vec![
            "low",
            "high",
            "no_virtual_stats"
        ]);
    }

    #[test]
    fn test_front_load_ranks_null_bearing_blocks_best_under_nulls_first() {
        let mut nulls_first = RuntimeScanFilters::default();
        nulls_first.push(top_n_filter(3, true, true));
        let mut parts = vec![
            part_with_stats("low", Some((1, 10))),
            part_with_nullable_stats("with_nulls", Some((50, 60, 2))),
            part_with_stats("no_stats", None),
        ];

        front_load_parts_for_runtime_top_n(&mut parts, &nulls_first, 1024);
        assert_eq!(part_locations(&parts), vec![
            "with_nulls",
            "low",
            "no_stats"
        ]);

        let mut nulls_last = RuntimeScanFilters::default();
        nulls_last.push(top_n_filter(3, true, false));
        front_load_parts_for_runtime_top_n(&mut parts, &nulls_last, 1024);
        assert_eq!(part_locations(&parts), vec![
            "low",
            "with_nulls",
            "no_stats"
        ]);
    }

    #[test]
    fn test_lazy_index_scan_blocks_from_table_statistics() {
        let table = |blocks: Option<u64>, attached: bool| {
            let mut info = TableInfo::default();
            info.meta.statistics.number_of_blocks = blocks;
            if attached {
                info.meta.options.insert(
                    databend_storages_common_table_meta::table::OPT_KEY_TABLE_ATTACHED_DATA_URI
                        .to_string(),
                    "s3://bucket/table/".to_string(),
                );
            }
            info
        };
        // Four blocks in three surviving segments: four readers suffice.
        assert_eq!(lazy_index_scan_blocks(&table(Some(4), false), 3), Some(4));
        // A count below the surviving segments is stale; each segment has a block.
        assert_eq!(lazy_index_scan_blocks(&table(Some(2), false), 5), Some(5));
        // No statistics: keep the configured width.
        assert_eq!(lazy_index_scan_blocks(&table(None, false), 3), None);
        assert_eq!(lazy_index_scan_blocks(&table(Some(0), false), 0), None);
        // Attached tables do not refresh these statistics.
        assert_eq!(lazy_index_scan_blocks(&table(Some(4), true), 3), None);
    }
}
