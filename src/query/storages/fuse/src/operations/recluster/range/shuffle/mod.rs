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

//! Range recluster Phase-A/B execution: scatter routing, spill-capable bucket sort,
//! and sink pipeline construction (covering Lineage Gather, Bucket Sort, and exotic-key
//! `ReclusterSortRunner` fallback).

pub mod bucket_sort;
pub mod scatter;

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

pub use bucket_sort::NodeBucketSortState;
pub use bucket_sort::ReclusterBucketSortProcessor;
pub use bucket_sort::ShuffleFrameCodec;
pub use bucket_sort::compute_balanced_output_slices;
use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::BlockThresholds;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchemaRef;
use databend_common_expression::LimitType;
use databend_common_expression::RemoteExpr;
use databend_common_expression::TableDataType;
use databend_common_meta_app::schema::is_materialized_view_engine;
use databend_common_metrics::storage::metrics_inc_recluster_block_bytes_to_read;
use databend_common_metrics::storage::metrics_inc_recluster_block_nums_to_read;
use databend_common_metrics::storage::metrics_inc_recluster_row_nums_to_read;
use databend_common_pipeline::basic::create_resize_item;
use databend_common_pipeline::core::Pipe;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline_transforms::MemorySettings;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_pipeline_transforms::build_ordered_compact_pipeline;
use databend_common_pipeline_transforms::processors::Transform;
use databend_common_pipeline_transforms::sorts::TransformSortPartial;
use databend_common_pipeline_transforms::sorts::core::SortKeyDescription;
use databend_common_pipeline_transforms::traits::DataBlockSpill;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
pub use scatter::RangeDeletedRows;
pub use scatter::RangePartitionRouter;
pub use scatter::SliceWideBlocks;
pub use scatter::bucket_to_local_channel;
pub use scatter::build_bucket_to_partition;
pub use scatter::build_range_shuffle_source_pipeline;
pub use scatter::compute_split_keys;
pub use scatter::contiguous_bucket_runs;
pub use scatter::encode_bucket_ids;
pub use scatter::route_and_scatter_rows;
pub use scatter::route_key_to_bucket;
pub use scatter::scatter_by_ids;

use crate::FuseBlockPartInfo;
use crate::FuseTable;
use crate::operations::TransformTtlFilter;
use crate::operations::add_aggregate_state_reaggregate_transform;
use crate::operations::recluster::base::ReclusterIndexMergeInputs;
use crate::operations::recluster::base::ReclusterIndexMergeState;
use crate::operations::recluster::base::ReclusterSortRunner;
use crate::operations::recluster::base::append_recluster_serialize_and_index_merge;
use crate::operations::recluster::base::current_node_memory_budget;
use crate::operations::recluster::base::recommended_recluster_serializers;
use crate::operations::recluster::base::table_has_sync_inverted_index;
use crate::operations::recluster::range::lineage::mount_recluster_lineage_source;
use crate::operations::recluster::range::planner::NodeTightBlocks;
use crate::statistics::ClusterStatsGenerator;

/// Captures `RangeDeletedRows` sideband meta blocks before `SortPipelineBuilder` drops empty blocks.
#[derive(Clone)]
struct DrainRangeDeletedRows {
    deleted_rows: Arc<AtomicU64>,
}

impl Transform for DrainRangeDeletedRows {
    const NAME: &'static str = "DrainRangeDeletedRows";
    const SKIP_EMPTY_DATA_BLOCK: bool = false;

    fn transform(&mut self, mut block: DataBlock) -> Result<DataBlock> {
        if let Some(meta) = block.take_meta() {
            if let Some(rows) = RangeDeletedRows::downcast_ref_from(&meta) {
                self.deleted_rows.fetch_add(rows.0, Ordering::Relaxed);
            } else {
                block = block.add_meta(Some(meta))?;
            }
        }
        Ok(block)
    }
}

/// Mounts the key-first streaming Lineage Gather + IndexMerge + Serialize tail onto `pipeline`.
#[allow(clippy::too_many_arguments)]
pub fn build_range_lineage_sink_pipeline(
    ctx: Arc<dyn TableContext>,
    pipeline: &mut Pipeline,
    table: &FuseTable,
    stats_gen: ClusterStatsGenerator,
    local_tight: &NodeTightBlocks,
    key_fields: Vec<usize>,
    total_bytes: usize,
    total_compressed: usize,
    out_thresholds: BlockThresholds,
    bytes_per_block: usize,
    max_threads: usize,
    virtual_column_layout: Option<VirtualColumnLayout>,
    table_meta_timestamps: TableMetaTimestamps,
    ttl: Option<&RemoteExpr<String>>,
) -> Result<()> {
    let settings = ctx.get_settings();
    let local_bytes: u64 = local_tight.spans.iter().map(|(_, _, sz)| *sz).sum();
    let local_rows: u64 = local_tight
        .parts
        .partitions
        .iter()
        .filter_map(|p| FuseBlockPartInfo::from_part(p).ok())
        .map(|b| b.nums_rows as u64)
        .sum();
    metrics_inc_recluster_block_nums_to_read(local_tight.parts.len() as u64);
    metrics_inc_recluster_block_bytes_to_read(local_bytes);
    metrics_inc_recluster_row_nums_to_read(local_rows);

    let max_io = max_threads.max(settings.get_max_storage_io_requests()? as usize);
    let ttl_filter = ttl
        .map(|expr| {
            TransformTtlFilter::try_create(stats_gen.func_ctx.clone(), expr, &table.schema())
        })
        .transpose()?;
    let deleted_rows = ttl_filter.as_ref().map(TransformTtlFilter::deleted_rows);
    let ratio = settings.get_sort_spilling_memory_ratio()?;
    let lineage_budget = current_node_memory_budget(&ctx, ratio, 1)?;
    let mut index_merge = None;
    if settings.get_enable_recluster_inverted_index_merge()?
        && !table
            .schema()
            .fields()
            .iter()
            .any(|f| matches!(f.data_type(), TableDataType::AggregateState { .. }))
        && let Some(inputs) = ReclusterIndexMergeInputs::try_create_from_parts(
            table,
            &local_tight.parts,
            &local_tight.inverted_index_sources,
            None,
            settings.get_vector_index_build_threshold()? as usize,
        )?
    {
        let max_live_writer_bytes = (lineage_budget / 2).max(256 << 20);
        index_merge = Some(ReclusterIndexMergeState::create(
            ctx.clone(),
            table,
            inputs,
            max_threads,
            max_live_writer_bytes,
            table_meta_timestamps,
        ));
    }

    let key_range = if local_tight.key_range_lo.is_some() || local_tight.key_range_hi.is_some() {
        Some((
            local_tight.key_range_lo.clone(),
            local_tight.key_range_hi.clone(),
        ))
    } else {
        None
    };
    mount_recluster_lineage_source(
        ctx.clone(),
        pipeline,
        table,
        &local_tight.parts,
        total_bytes,
        total_compressed,
        &stats_gen,
        key_fields,
        out_thresholds,
        bytes_per_block,
        max_threads,
        max_io,
        lineage_budget,
        virtual_column_layout.is_some(),
        index_merge.clone(),
        ttl_filter,
        key_range,
    )?;
    append_recluster_serialize_and_index_merge(
        ctx,
        pipeline,
        table,
        stats_gen,
        virtual_column_layout,
        table_meta_timestamps,
        index_merge,
        deleted_rows,
    )
}

/// Mounts the spill-capable Phase-A/B Bucket Sort (or `ReclusterSortRunner` exotic-key fallback),
/// optional `AggregatingFuse` MV re-aggregation, and Serialize tail onto `pipeline`.
#[allow(clippy::too_many_arguments)]
pub fn build_range_sort_sink_pipeline<S: DataBlockSpill, C: ShuffleFrameCodec>(
    ctx: Arc<dyn TableContext>,
    pipeline: &mut Pipeline,
    table: &FuseTable,
    codec: C,
    stats_gen: ClusterStatsGenerator,
    sort_schema: DataSchemaRef,
    key_desc: Option<SortKeyDescription>,
    split_keys: Vec<Vec<u8>>,
    local_tight: NodeTightBlocks,
    node_idx: usize,
    buckets_per_node: usize,
    out_thresholds: BlockThresholds,
    bytes_per_block: usize,
    wave_total_bytes: usize,
    max_threads: usize,
    is_local: bool,
    virtual_column_layout: Option<VirtualColumnLayout>,
    table_meta_timestamps: TableMetaTimestamps,
    ttl: Option<&RemoteExpr<String>>,
    spiller: S,
    memory_settings: MemorySettings,
    sorter: &dyn ReclusterSortRunner,
) -> Result<()> {
    let deleted_rows = if let Some(key_desc) = key_desc {
        if is_local && pipeline.output_len() != max_threads {
            let src_len = pipeline.output_len();
            pipeline.add_pipe(Pipe::create(src_len, max_threads, vec![
                create_resize_item(src_len, max_threads),
            ]));
        }
        let num_workers = pipeline.output_len().max(1);
        let deterministic_ties = is_materialized_view_engine(table.engine());
        let shared = NodeBucketSortState::try_new(
            ctx.clone(),
            table,
            codec,
            stats_gen.clone(),
            key_desc,
            split_keys,
            deterministic_ties,
            local_tight,
            ttl,
            node_idx,
            buckets_per_node.max(1),
            out_thresholds.max_rows_per_block,
            out_thresholds.min_rows_per_block,
            bytes_per_block,
            wave_total_bytes,
            num_workers,
            is_local,
            memory_settings,
        )?;
        let items: Vec<_> = (0..num_workers)
            .map(|w| ReclusterBucketSortProcessor::create_item(w, shared.clone(), spiller.clone()))
            .collect::<Result<_>>()?;
        pipeline.add_pipe(Pipe::create(num_workers, num_workers, items));

        let num_ser = recommended_recluster_serializers(
            shared.spill_limit,
            shared.bytes_per_block,
            num_workers,
            virtual_column_layout.is_some(),
            table_has_sync_inverted_index(table),
        );
        if num_workers != num_ser {
            pipeline.add_pipe(Pipe::create(num_workers, num_ser, vec![
                create_resize_item(num_workers, num_ser),
            ]));
        }
        shared
            .ttl_filter
            .as_ref()
            .map(TransformTtlFilter::deleted_rows)
    } else {
        // Exotic cluster key DataType (`Array`, `Tuple`, etc.) not supported by `VariableRowConverter`:
        // run single-node `FallbackRows` global sort + ordered block compact.
        let deleted = ttl.map(|_| Arc::new(AtomicU64::new(0)));
        if let Some(counter) = &deleted {
            let drain = DrainRangeDeletedRows {
                deleted_rows: counter.clone(),
            };
            pipeline.add_transformer(move || drain.clone());
        }
        let sort_descs: Arc<[_]> = stats_gen.sort_descs().into();
        sorter.build_global_sort(
            pipeline,
            sort_schema,
            sort_descs,
            out_thresholds.max_rows_per_block,
            max_threads,
        )?;
        build_ordered_compact_pipeline(
            pipeline,
            out_thresholds,
            max_threads,
            stats_gen.extra_key_num,
        )?;
        deleted
    };

    let reaggregated = add_aggregate_state_reaggregate_transform(
        pipeline,
        table.engine(),
        table.schema().as_ref(),
    )?;
    if reaggregated {
        let resort_descs: Arc<[_]> = stats_gen.sort_descs().into();
        if !resort_descs.is_empty() {
            pipeline.add_transformer(move || {
                TransformSortPartial::new(LimitType::None, resort_descs.clone())
            });
        }
    }

    append_recluster_serialize_and_index_merge(
        ctx,
        pipeline,
        table,
        stats_gen,
        virtual_column_layout,
        table_meta_timestamps,
        None,
        deleted_rows,
    )
}
