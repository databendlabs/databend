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

//! Local execution pipeline builder for a single Vector recluster task.

use std::sync::Arc;

use databend_common_base::runtime::GLOBAL_MEM_STAT;
use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::plan::BlockMetaOptions;
use databend_common_catalog::plan::DataSourceInfo;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockThresholds;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::LimitType;
use databend_common_expression::RemoteExpr;
use databend_common_metrics::storage::metrics_inc_recluster_block_bytes_to_read;
use databend_common_metrics::storage::metrics_inc_recluster_block_nums_to_read;
use databend_common_metrics::storage::metrics_inc_recluster_row_nums_to_read;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline_transforms::MemorySettings;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_pipeline_transforms::blocks::CompoundBlockOperator;
use databend_common_pipeline_transforms::build_ordered_compact_pipeline;
use databend_common_pipeline_transforms::columns::TransformAddStreamColumns;
use databend_common_pipeline_transforms::sorts::TransformSortPartial;
use databend_common_spill::Spiller;
use databend_common_sql::StreamContext;
use databend_storages_common_index::RegionSize;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;

use super::regions::add_vector_region_stages;
use super::regions::vector_global_read_parallelism;
use super::transform::SharedVectorLayout;
use super::transform::TransformVectorCluster;
use crate::FUSE_OPT_KEY_VECTOR_BLOCK_SIZE;
use crate::FuseTable;
use crate::operations::TransformTtlFilter;
use crate::operations::add_aggregate_state_reaggregate_transform;
use crate::operations::recluster::base::NodeTaskPlan;
use crate::operations::recluster::base::ReclusterSortRunner;
use crate::operations::recluster::base::append_recluster_serialize_and_index_merge;

/// Builds the full local execution pipeline for a single Vector recluster task.
#[allow(clippy::too_many_arguments)]
pub fn build_vector_task_pipeline(
    ctx: Arc<dyn TableContext>,
    pipeline: &mut Pipeline,
    table: &FuseTable,
    task: &NodeTaskPlan,
    ttl: Option<&RemoteExpr<String>>,
    table_meta_timestamps: TableMetaTimestamps,
    max_threads: usize,
    max_io_requests: usize,
    spiller: Spiller,
    memory_settings: MemorySettings,
    sorter: &dyn ReclusterSortRunner,
) -> Result<()> {
    if task.parts.is_empty() {
        return Err(ErrorCode::Internal(
            "Vector recluster task must have source blocks",
        ));
    }
    let settings = ctx.get_settings();
    // A table-wide task runs without spill only if its rows fit in memory.
    if !task.vector_global && !ctx.get_enable_sort_spill() {
        let max_memory_usage = settings.get_max_memory_usage()? as usize;
        if max_memory_usage != 0 {
            let global_used = GLOBAL_MEM_STAT.get_memory_usage();
            let memory_budget = max_memory_usage.saturating_sub(global_used) * 30 / 100;
            if task.total_bytes > memory_budget {
                return Err(ErrorCode::MemoryExceedsLimit(format!(
                    "Not enough memory to execute Vector recluster task on this node: task_bytes = {}, global_used = {}, max_memory_usage = {}.",
                    task.total_bytes, global_used, max_memory_usage
                )));
            }
        }
    }

    let block_thresholds = table.get_block_thresholds();
    let schema = table.schema_with_stream();
    let ttl_filter = ttl
        .filter(|_| task.ttl_filter)
        .map(|expr| TransformTtlFilter::try_create(ctx.get_function_context()?, expr, &schema))
        .transpose()?;
    let ttl_deleted_rows = ttl_filter.as_ref().map(TransformTtlFilter::deleted_rows);
    let cluster_stats_gen = table.get_cluster_stats_gen(
        ctx.clone(),
        task.level + 1,
        block_thresholds,
        DataSchema::from(schema.clone()).into(),
    )?;
    let table_info = table.get_table_info();
    let (rows_per_block, bytes_per_block) = block_thresholds.calc_rows_for_recluster(
        task.total_rows,
        task.total_bytes,
        task.total_compressed,
    );
    let vector_targets = cluster_stats_gen.vector_operator().and_then(|_| {
        let block_size = table_info
            .options()
            .get(FUSE_OPT_KEY_VECTOR_BLOCK_SIZE)
            .and_then(|size| size.parse::<usize>().ok());
        BlockThresholds::vector_block_targets(block_size)
    });
    let (output_rows, output_bytes) = BlockThresholds::raise_recluster_targets(
        task.total_rows,
        task.total_bytes,
        (rows_per_block, bytes_per_block),
        vector_targets,
    );
    let compact_thresholds =
        block_thresholds.recluster_output_thresholds(output_rows, output_bytes);

    let plan = DataSourcePlan {
        source_info: DataSourceInfo::TableSource(table_info.clone()),
        output_schema: schema.clone(),
        parts: task.parts.clone(),
        statistics: task.stats.clone(),
        description: task.stats.get_description(&table_info.desc),
        tbl_args: table.table_args(),
        push_downs: None,
        internal_columns: None,
        base_block_ids: None,
        block_meta_options: BlockMetaOptions::default()
            .set_update_stream_columns(table.change_tracking_enabled()),
        table_index: usize::MAX,
        scan_id: usize::MAX,
    };

    metrics_inc_recluster_block_nums_to_read(task.parts.len() as u64);
    metrics_inc_recluster_block_bytes_to_read(task.total_bytes as u64);
    metrics_inc_recluster_row_nums_to_read(task.total_rows as u64);

    let (read_threads, read_io) = if task.vector_global {
        vector_global_read_parallelism(&ctx, task, max_threads, max_io_requests)?
    } else {
        (max_threads, max_io_requests)
    };
    ctx.set_partitions(plan.parts.clone())?;
    table.read_data_with_parallelism(
        ctx.clone(),
        &plan,
        pipeline,
        CachePolicy::READ_ONLY,
        read_threads,
        read_io,
    )?;

    let num_input_columns = schema.fields().len();
    if table.change_tracking_enabled() {
        let stream_ctx = StreamContext::try_create(
            ctx.get_function_context()?,
            schema,
            table_info.ident.seq,
            false,
            false,
        )?;
        pipeline.add_transformer(move || TransformAddStreamColumns::new(stream_ctx.clone()));
    }
    if let Some(filter) = ttl_filter {
        pipeline.add_transformer(move || filter.clone());
    }
    if task.vector_global {
        add_vector_region_stages(
            &ctx,
            pipeline,
            table,
            task,
            num_input_columns,
            &cluster_stats_gen,
            RegionSize::new(output_rows, output_bytes),
            max_threads,
            spiller,
            memory_settings,
        )?;
    } else {
        if !cluster_stats_gen.eval_operators.is_empty() {
            let ops = cluster_stats_gen.eval_operators.clone();
            let fctx = cluster_stats_gen.func_ctx.clone();
            pipeline.add_transformer(move || {
                CompoundBlockOperator::new(ops.clone(), fctx.clone(), num_input_columns)
            });
        }

        if let Some(vector_operator) = cluster_stats_gen.vector_operator() {
            let vector_column_input_offset = vector_operator.vector_column_input_offset;
            let dimension = vector_operator.info.dimension;
            let distance_type = vector_operator.info.distance_type;
            let layout = SharedVectorLayout::create(dimension, distance_type, rows_per_block);
            pipeline.try_resize(1)?;
            pipeline.add_accumulating_transformer(move || {
                TransformVectorCluster::new(vector_column_input_offset, layout.clone())
            });
            pipeline.try_resize(max_threads)?;
        }

        let sort_schema = DataSchemaRefExt::create(cluster_stats_gen.out_fields.clone());
        let sort_descs: Arc<[_]> = cluster_stats_gen.sort_descs().into();
        sorter.build_global_sort(
            pipeline,
            sort_schema,
            sort_descs,
            rows_per_block,
            max_threads,
        )?;
        build_ordered_compact_pipeline(
            pipeline,
            compact_thresholds,
            max_threads,
            cluster_stats_gen.extra_key_num,
        )?;
    }

    let reaggregated = add_aggregate_state_reaggregate_transform(
        pipeline,
        table.engine(),
        table.schema().as_ref(),
    )?;
    if reaggregated {
        let resort_descs: Arc<[_]> = cluster_stats_gen.sort_descs().into();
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
        cluster_stats_gen,
        task.virtual_column_layout.clone(),
        table_meta_timestamps,
        None,
        ttl_deleted_rows,
    )
}
