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

//! Self-contained vertical module for `CLUSTER BY HILBERT(...)` planning and pipeline execution.

pub mod exchange;
pub mod planner;
pub mod transform;

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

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
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::LimitType;
use databend_common_expression::RemoteExpr;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_metrics::storage::metrics_inc_recluster_block_bytes_to_read;
use databend_common_metrics::storage::metrics_inc_recluster_block_nums_to_read;
use databend_common_metrics::storage::metrics_inc_recluster_row_nums_to_read;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline_transforms::MemorySettings;
use databend_common_pipeline_transforms::OrderedBlockCompactBuilder;
use databend_common_pipeline_transforms::TransformCompactBlock;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_pipeline_transforms::blocks::CompoundBlockOperator;
use databend_common_pipeline_transforms::columns::TransformAddStreamColumns;
use databend_common_pipeline_transforms::sorts::TransformSortPartial;
use databend_common_pipeline_transforms::traits::DataBlockSpill;
use databend_common_sql::StreamContext;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
pub use exchange::HilbertRangeExchange;
pub use planner::can_reuse_hilbert_stats;
pub use planner::plan_hilbert_round;
pub use planner::select_hilbert_group_tasks;
pub use planner::select_hilbert_segments;
pub use planner::select_hilbert_window_tasks;
pub use transform::TransformHilbertCluster;

use crate::FuseTable;
use crate::operations::TransformTtlFilter;
use crate::operations::add_aggregate_state_reaggregate_transform;
use crate::operations::recluster::base::NodeTaskPlan;
use crate::operations::recluster::base::ReclusterSortRunner;
use crate::operations::recluster::base::append_recluster_serialize_and_index_merge;

/// Builds the full local execution pipeline for a single Hilbert recluster task.
#[allow(clippy::too_many_arguments)]
pub fn build_hilbert_task_pipeline<S: DataBlockSpill>(
    ctx: Arc<dyn TableContext>,
    pipeline: &mut Pipeline,
    table: &FuseTable,
    task: &NodeTaskPlan,
    ttl: Option<&RemoteExpr<String>>,
    table_meta_timestamps: TableMetaTimestamps,
    max_threads: usize,
    max_io_requests: usize,
    spiller: S,
    memory_settings: MemorySettings,
    sorter: &dyn ReclusterSortRunner,
) -> Result<()> {
    if task.parts.is_empty() {
        return Err(ErrorCode::Internal(
            "Hilbert recluster task must have source blocks",
        ));
    }
    let settings = ctx.get_settings();
    if !ctx.get_enable_sort_spill() {
        let max_memory_usage = settings.get_max_memory_usage()? as usize;
        if max_memory_usage != 0 {
            let global_used = GLOBAL_MEM_STAT.get_memory_usage();
            let memory_budget = max_memory_usage.saturating_sub(global_used) * 30 / 100;
            if task.total_bytes > memory_budget {
                return Err(ErrorCode::MemoryExceedsLimit(format!(
                    "Not enough memory to execute Hilbert recluster task on this node: task_bytes = {}, global_used = {}, max_memory_usage = {}.",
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
    let mut cluster_stats_gen = table.get_cluster_stats_gen(
        ctx.clone(),
        task.level + 1,
        block_thresholds,
        DataSchema::from(schema.clone()).into(),
    )?;
    let (rows_per_block, bytes_per_block) = block_thresholds.calc_rows_for_recluster(
        task.total_rows,
        task.total_bytes,
        task.total_compressed,
    );
    let (output_rows, output_bytes) = BlockThresholds::raise_recluster_targets(
        task.total_rows,
        task.total_bytes,
        (rows_per_block, bytes_per_block),
        None,
    );
    let compact_thresholds =
        block_thresholds.recluster_output_thresholds(output_rows, output_bytes);

    let table_info = table.get_table_info();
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

    ctx.set_partitions(plan.parts.clone())?;
    table.read_data_with_parallelism(
        ctx.clone(),
        &plan,
        pipeline,
        CachePolicy::READ_ONLY,
        max_threads,
        max_io_requests,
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
    if !cluster_stats_gen.eval_operators.is_empty() {
        let ops = cluster_stats_gen.eval_operators.clone();
        let fctx = cluster_stats_gen.func_ctx.clone();
        pipeline.add_transformer(move || {
            CompoundBlockOperator::new(ops.clone(), fctx.clone(), num_input_columns)
        });
    }

    let dimension_offsets = cluster_stats_gen.hilbert_dimension_offsets()?;
    let worker_count = pipeline.output_len().max(1);
    let target_blocks = task.total_rows.div_ceil(rows_per_block.max(1)).max(1);
    let num_collectors = max_threads
        .min(target_blocks)
        .clamp(1, u8::MAX as usize + 1);
    let exchange = HilbertRangeExchange::create(
        dimension_offsets,
        task.total_rows,
        rows_per_block,
        worker_count,
        num_collectors,
    );

    let worker_id = AtomicUsize::new(0);
    let range_exchange = exchange.clone();
    pipeline.add_transform(move |input, output| {
        let id = worker_id.fetch_add(1, Ordering::Relaxed);
        Ok(ProcessorPtr::create(TransformHilbertCluster::create(
            input,
            output,
            exchange.clone(),
            id,
            spiller.clone(),
            memory_settings.clone(),
        )))
    })?;
    pipeline.try_resize(num_collectors)?;
    pipeline.exchange(num_collectors, range_exchange)?;

    let mut sort_fields = cluster_stats_gen.out_fields.clone();
    let hilbert_value_offset = sort_fields.len();
    sort_fields.push(DataField::new(
        "_task_hilbert_value",
        DataType::Number(NumberDataType::UInt32),
    ));
    let sort_schema = DataSchemaRefExt::create(sort_fields);
    let sort_desc = Arc::from(vec![SortColumnDescription {
        offset: hilbert_value_offset,
        asc: true,
        nulls_first: false,
    }]);
    sorter.build_local_sort(pipeline, sort_schema, sort_desc, rows_per_block)?;

    cluster_stats_gen.extra_key_num += 1;
    let extra_key_num = cluster_stats_gen.extra_key_num;
    pipeline.add_accumulating_transformer(move || {
        OrderedBlockCompactBuilder::new(compact_thresholds, extra_key_num)
    });
    pipeline.add_block_meta_transformer(|| TransformCompactBlock);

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
