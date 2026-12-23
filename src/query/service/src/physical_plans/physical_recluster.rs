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

databend_common_tracing::register_module_tag!("[FUSE-RECLUSTER]");

use std::any::Any;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_base::runtime::GLOBAL_MEM_STAT;
use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::plan::BlockMetaOptions;
use databend_common_catalog::plan::DataSourceInfo;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::ReclusterTask;
use databend_common_catalog::plan::ReclusterTaskKind;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockThresholds;
use databend_common_expression::ComputedExpr;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::DataSchemaRefExt;
use databend_common_expression::LimitType;
use databend_common_expression::RemoteExpr;
use databend_common_expression::SortColumnDescription;
use databend_common_expression::TableDataType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::is_materialized_view_engine;
use databend_common_metrics::storage::metrics_inc_recluster_block_bytes_to_read;
use databend_common_metrics::storage::metrics_inc_recluster_block_nums_to_read;
use databend_common_metrics::storage::metrics_inc_recluster_row_nums_to_read;
use databend_common_pipeline::core::Pipeline;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::sources::EmptySource;
use databend_common_pipeline_transforms::OrderedBlockCompactBuilder;
use databend_common_pipeline_transforms::TransformCompactBlock;
use databend_common_pipeline_transforms::TransformPipelineHelper;
use databend_common_pipeline_transforms::blocks::CompoundBlockOperator;
use databend_common_pipeline_transforms::build_ordered_compact_pipeline;
use databend_common_pipeline_transforms::columns::TransformAddStreamColumns;
use databend_common_pipeline_transforms::sorts::TransformSortPartial;
use databend_common_sql::StreamContext;
use databend_common_storages_fuse::FUSE_OPT_KEY_RECLUSTER_DEPTH;
use databend_common_storages_fuse::FUSE_OPT_KEY_VECTOR_BLOCK_SIZE;
use databend_common_storages_fuse::FuseBlockPartInfo;
use databend_common_storages_fuse::FuseStorageFormat;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::HilbertRangeExchange;
use databend_common_storages_fuse::operations::ReclusterIndexMergeInputs;
use databend_common_storages_fuse::operations::ReclusterIndexMergeState;
use databend_common_storages_fuse::operations::ReclusterTaskBudget;
use databend_common_storages_fuse::operations::SharedVectorLayout;
use databend_common_storages_fuse::operations::TransformHilbertCluster;
use databend_common_storages_fuse::operations::TransformTtlFilter;
use databend_common_storages_fuse::operations::TransformVectorCluster;
use databend_common_storages_fuse::operations::add_aggregate_state_reaggregate_transform;
use databend_common_storages_fuse::operations::index_merge_writer_budget;
use databend_common_storages_fuse::statistics::ClusterStatsGenerator;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;

use crate::physical_plans::physical_plan::IPhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlan;
use crate::physical_plans::physical_plan::PhysicalPlanMeta;
use crate::pipelines::PipelineBuilder;
use crate::pipelines::builders::SortPipelineBuilder;
use crate::pipelines::processors::horizontal_recluster::HorizontalReclusterSource;
use crate::pipelines::processors::horizontal_recluster::TransformPrepareReclusterIndex;
use crate::pipelines::processors::horizontal_recluster::TransformReclusterOutputOrder;
use crate::pipelines::processors::recluster_lineage::append_recluster_serialize_and_index_merge;
use crate::pipelines::processors::recluster_lineage::compute_lineage_index_merge_cost;
use crate::pipelines::processors::recluster_lineage::current_lineage_memory_budget;
use crate::pipelines::processors::recluster_lineage::evaluate_lineage_working_set;
use crate::pipelines::processors::recluster_lineage::has_unmaterialized_stored_column;
use crate::pipelines::processors::recluster_lineage::mount_recluster_lineage_source;
use crate::pipelines::processors::recluster_lineage::resolve_lineage_key_fields;
use crate::sessions::QueryContext;
use crate::sessions::TableContextPartitionStats;
use crate::sessions::TableContextSettings;
use crate::spillers::ReclusterSpiller;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Recluster {
    pub meta: PhysicalPlanMeta,
    pub tasks: Vec<ReclusterTask>,
    /// Shared-budget executor groups before distribution; each worker receives
    /// one group with task indices remapped to its local `tasks`. None denotes
    /// an unbatched strategy or a singleton maintenance task.
    #[serde(default)]
    pub task_batches: Option<Vec<Vec<usize>>>,
    pub table_info: TableInfo,
    pub table_meta_timestamps: TableMetaTimestamps,
    /// The TTL predicate of the tasks marked `ttl_filter`.
    pub ttl: Option<RemoteExpr<String>>,
    #[serde(default)]
    pub lineage_disabled: bool,
}

#[typetag::serde]
impl IPhysicalPlan for Recluster {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn get_meta(&self) -> &PhysicalPlanMeta {
        &self.meta
    }

    fn get_meta_mut(&mut self) -> &mut PhysicalPlanMeta {
        &mut self.meta
    }

    fn derive(&self, children: Vec<PhysicalPlan>) -> PhysicalPlan {
        assert!(children.is_empty());
        PhysicalPlan::new(Recluster {
            meta: self.meta.clone(),
            tasks: self.tasks.clone(),
            task_batches: self.task_batches.clone(),
            table_info: self.table_info.clone(),
            table_meta_timestamps: self.table_meta_timestamps,
            ttl: self.ttl.clone(),
            lineage_disabled: self.lineage_disabled,
        })
    }

    /// The flow of Pipeline is as follows:
    // ┌──────────┐     ┌───────────────┐     ┌─────────┐
    // │FuseSource├────►│CompoundBlockOp├────►│SortMerge├────┐
    // └──────────┘     └───────────────┘     └─────────┘    │
    // ┌──────────┐     ┌───────────────┐     ┌─────────┐    │     ┌──────────────┐     ┌─────────┐
    // │FuseSource├────►│CompoundBlockOp├────►│SortMerge├────┤────►│MultiSortMerge├────►│Resize(N)├───┐
    // └──────────┘     └───────────────┘     └─────────┘    │     └──────────────┘     └─────────┘   │
    // ┌──────────┐     ┌───────────────┐     ┌─────────┐    │                                        │
    // │FuseSource├────►│CompoundBlockOp├────►│SortMerge├────┘                                        │
    // └──────────┘     └───────────────┘     └─────────┘                                             │
    // ┌──────────────────────────────────────────────────────────────────────────────────────────────┘
    // │         ┌──────────────┐
    // │    ┌───►│SerializeBlock├───┐
    // │    │    └──────────────┘   │
    // │    │    ┌──────────────┐   │    ┌─────────┐    ┌────────────────┐     ┌─────────────┐     ┌──────────┐
    // └───►│───►│SerializeBlock├───┤───►│Resize(1)├───►│SerializeSegment├────►│ReclusterAggr├────►│CommitSink│
    //      │    └──────────────┘   │    └─────────┘    └────────────────┘     └─────────────┘     └──────────┘
    //      │    ┌──────────────┐   │
    //      └───►│SerializeBlock├───┘
    //           └──────────────┘
    fn build_pipeline2(&self, builder: &mut PipelineBuilder) -> Result<()> {
        if self.tasks.is_empty() {
            return builder.main_pipeline.add_source(EmptySource::create, 1);
        }
        let settings = builder.ctx.get_settings();
        let threads = settings.get_max_threads()? as usize;
        let io_requests = threads.max(settings.get_max_storage_io_requests()? as usize);
        if self.tasks.len() == 1 && self.task_batches.is_none() {
            return self.build_task_pipeline(
                builder,
                &self.tasks[0],
                threads,
                io_requests,
                0,
                true,
            );
        }
        let bytes = self.validate_node_batch(&builder.ctx)?;
        log::info!(
            event = "recluster.node_batch_planned",
            tasks = self.tasks.len(), input_bytes = bytes,
            threads, io_requests;
            "Building isolated recluster branches with node-local concurrency limits"
        );
        if self.tasks.len() == 1 {
            return self.build_task_pipeline(
                builder,
                &self.tasks[0],
                threads,
                io_requests,
                0,
                true,
            );
        }
        let sequential = self.tasks.len() > threads;
        let active_tasks = if sequential { 1 } else { self.tasks.len() };
        let mut groups = Vec::new();
        let mut outputs = Vec::new();
        for (idx, task) in self.tasks.iter().enumerate() {
            let task_threads = threads / active_tasks + usize::from(idx < threads % active_tasks);
            let task_io =
                io_requests / active_tasks + usize::from(idx < io_requests % active_tasks);
            let child_ctx = QueryContext::create_from(&builder.ctx);
            // Copy already-validated effective settings as well as shared state:
            // create_from alone does not inherit context-local overrides.
            unsafe {
                child_ctx
                    .get_settings()
                    .unchecked_apply_changes(settings.changes());
            }
            let parent_ctx = std::mem::replace(&mut builder.ctx, child_ctx);
            // Restore the parent even if constructing this branch fails.
            let result =
                self.build_task_pipeline(builder, task, task_threads, task_io, idx, !sequential);
            builder.ctx = parent_ctx;
            result?;
            let sinks = builder.main_pipeline.take_sinks();
            groups.push((sinks.len(), false));
            outputs.extend(sinks);
        }
        // Merge only serialized mutation output, never the task-local sorted rows.
        builder.main_pipeline.extend_sinks(outputs);
        if sequential {
            // Pull only the current task's serialized output. Later branches stay idle.
            builder.main_pipeline.sequence_group(groups, 1)
        } else {
            builder.main_pipeline.try_resize(1)
        }
    }
}

impl Recluster {
    fn validate_node_batch(&self, ctx: &QueryContext) -> Result<usize> {
        let settings = ctx.get_settings();
        let assigned_batch = self.task_batches.as_ref().is_some_and(|batches| {
            let mut seen = HashSet::new();
            batches.len() == 1
                && batches[0].len() == self.tasks.len()
                && batches[0]
                    .iter()
                    .all(|&idx| idx < self.tasks.len() && seen.insert(idx))
        });
        // Threads bound parallelism, not batch size. Oversubscribed batches run sequentially.
        if self.tasks.len() > ReclusterTaskBudget::MAX_TASKS_PER_NODE
            || !assigned_batch
            || self.tasks.len() > 1
                && self
                    .tasks
                    .iter()
                    .any(|task| task.kind != ReclusterTaskKind::MergeBlocks)
        {
            return Err(ErrorCode::Internal(
                "Unsupported recluster executor task batch",
            ));
        }
        let mut bytes = 0usize;
        let mut inputs = HashSet::new();
        for task in &self.tasks {
            bytes = bytes
                .checked_add(task.total_bytes)
                .ok_or_else(|| ErrorCode::Internal("Recluster task batch byte count overflow"))?;
            for part in &task.parts.partitions {
                let part = FuseBlockPartInfo::from_part(part)?;
                if !inputs.insert(&part.location) {
                    return Err(ErrorCode::Internal(
                        "Shared input in recluster executor task batch",
                    ));
                }
            }
        }
        let max_memory = settings.get_max_memory_usage()? as usize;
        if max_memory != 0
            && self.tasks.len() > 1
            && self.tasks.len() <= settings.get_max_threads()? as usize
            && !ctx.get_enable_sort_spill()
        {
            let table = ctx.build_table_by_table_info(&self.table_info, None)?;
            let table = FuseTable::try_from_table(table.as_ref())?;
            let multiway_merge =
                settings.get_enable_recluster_multiway_merge()?
                    && matches!(table.get_storage_format(), FuseStorageFormat::Parquet)
                    && !table.schema().fields().iter().any(|field| {
                        matches!(field.computed_expr(), Some(ComputedExpr::Virtual(_)))
                    })
                    && !self.tasks.iter().any(|task| {
                        has_unmaterialized_stored_column(table.schema().as_ref(), &task.parts)
                    });
            if !multiway_merge {
                // Only concurrent, non-streaming tasks without spill need a joint
                // live-memory guard. Sequential tasks retain the per-task guard below.
                let used = GLOBAL_MEM_STAT.get_memory_usage();
                let budget = max_memory.saturating_sub(used) * 30 / 100;
                if bytes > budget {
                    return Err(ErrorCode::MemoryExceedsLimit(format!(
                        "Not enough memory for recluster executor batch: input_bytes = {bytes}, budget = {budget}."
                    )));
                }
            }
        }
        Ok(bytes)
    }

    fn build_task_pipeline(
        &self,
        builder: &mut PipelineBuilder,
        task: &ReclusterTask,
        max_threads: usize,
        max_io_requests: usize,
        task_index: usize,
        index_merge_allowed: bool,
    ) -> Result<()> {
        let table = builder
            .ctx
            .build_table_by_table_info(&self.table_info, None)?;
        let table = FuseTable::try_from_table(table.as_ref())?;

        if task.parts.is_empty() {
            return Err(ErrorCode::Internal(
                "recluster task must have source blocks",
            ));
        }
        let settings = builder.ctx.get_settings();
        let multiway_merge = task.kind == ReclusterTaskKind::MergeBlocks
            && settings.get_enable_recluster_multiway_merge()?
            && matches!(table.get_storage_format(), FuseStorageFormat::Parquet)
            && !table
                .schema()
                .fields()
                .iter()
                .any(|field| matches!(field.computed_expr(), Some(ComputedExpr::Virtual(_))))
            && !has_unmaterialized_stored_column(table.schema().as_ref(), &task.parts);
        let block_thresholds = table.get_block_thresholds();
        let schema = table.schema_with_stream();
        // Expired rows are removed before any layout, which sizes its output by the rows
        // it receives.
        let ttl_filter = self
            .ttl
            .as_ref()
            .filter(|_| task.ttl_filter)
            .map(|ttl| {
                TransformTtlFilter::try_create(builder.ctx.get_function_context()?, ttl, &schema)
            })
            .transpose()?;
        let add_ttl_filter = |pipeline: &mut Pipeline| {
            if let Some(filter) = &ttl_filter {
                pipeline.add_transformer(|| filter.clone());
            }
        };
        let mut cluster_stats_gen = table.get_cluster_stats_gen(
            builder.ctx.clone(),
            task.level + 1,
            block_thresholds,
            DataSchema::from(schema.clone()).into(),
        )?;
        let blockwise_sort = task.kind == ReclusterTaskKind::SortBlocks
            && cluster_stats_gen.is_linear()
            && !is_materialized_view_engine(table.engine());

        // Blockwise sort cannot spill, so recheck the worker's input budget
        // even when sort spilling is enabled. Multiway merge manages its own budget.
        if !multiway_merge && (blockwise_sort || !builder.ctx.get_enable_sort_spill()) {
            let max_memory_usage = settings.get_max_memory_usage()? as usize;
            // `max_memory_usage == 0` means memory usage is unlimited.
            if max_memory_usage != 0 {
                let global_used = GLOBAL_MEM_STAT.get_memory_usage();
                let memory_budget = max_memory_usage.saturating_sub(global_used) * 30 / 100;
                if task.total_bytes > memory_budget {
                    return Err(ErrorCode::MemoryExceedsLimit(format!(
                        "Not enough memory to execute recluster task on this node: task_bytes = {}, global_used = {}, max_memory_usage = {}.",
                        task.total_bytes, global_used, max_memory_usage
                    )));
                }
            }
        }
        let recluster_block_nums = task.parts.len();
        let table_info = table.get_table_info();
        let (rows_per_block, bytes_per_block) = block_thresholds.calc_rows_for_recluster(
            task.total_rows,
            task.total_bytes,
            task.total_compressed,
        );
        // Only the ordinary linear merge of MergeBlocks may write several sorted outputs.
        // Multiway merge, Hilbert, vector and re-aggregating tables keep their layouts.
        let sorted_outputs = if task.kind == ReclusterTaskKind::MergeBlocks
            && !multiway_merge
            && !self.lineage_disabled
            && cluster_stats_gen.is_linear()
            && !is_materialized_view_engine(table.engine())
        {
            recluster_sorted_outputs(
                settings.get_recluster_depth_reduction()?,
                task.overlap_depth.min(recluster_block_nums),
                task.total_rows.div_ceil(rows_per_block.max(1)),
                max_threads,
                table_info
                    .options()
                    .get(FUSE_OPT_KEY_RECLUSTER_DEPTH)
                    .and_then(|depth| depth.parse::<u64>().ok()),
            )
        } else {
            1
        };
        let description = task.stats.get_description(&table_info.desc);
        let plan = DataSourcePlan {
            source_info: DataSourceInfo::TableSource(table_info.clone()),
            output_schema: schema.clone(),
            parts: task.parts.clone(),
            statistics: task.stats.clone(),
            description,
            tbl_args: table.table_args(),
            push_downs: None,
            internal_columns: None,
            base_block_ids: None,
            block_meta_options: BlockMetaOptions::default()
                .set_update_stream_columns(table.change_tracking_enabled()),
            table_index: usize::MAX,
            scan_id: usize::MAX,
        };

        {
            metrics_inc_recluster_block_nums_to_read(recluster_block_nums as u64);
            metrics_inc_recluster_block_bytes_to_read(task.total_bytes as u64);
            metrics_inc_recluster_row_nums_to_read(task.total_rows as u64);

            // Keep all effective input levels in one event per task pipeline build.
            log::info!(
                event = "recluster.input_planned",
                table_id = table.get_id(),
                task_index,
                node_tasks = self.tasks.len(),
                task_bytes = task.total_bytes,
                max_threads,
                max_io_requests,
                task_kind :? = task.kind,
                cluster_layout = cluster_stats_gen.layout_name(),
                input_blocks = recluster_block_nums,
                overlap_depth = task.overlap_depth,
                sorted_outputs,
                input_levels :serde = task.input_level_stats;
                "Recluster input planned"
            );
        }

        // Cut lines never drop below the table thresholds, so every output block,
        // including a constant-key one, is large enough to be judged complete.
        // The layout pipelines keep the task-scaled `rows_per_block`: Hilbert sizes
        // its partitions and vector clustering sizes its layout model with it.
        // A vector cluster key raises the cut lines only, to blocks of
        // `vector_block_size` bytes: a larger model budget would give coarser leaves.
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

        if task.kind == ReclusterTaskKind::MergeBlocks && !cluster_stats_gen.is_linear() {
            return Err(ErrorCode::Internal(
                "MergeBlocks requires linear cluster keys",
            ));
        }

        let active_tasks = if index_merge_allowed {
            self.tasks.len().max(1)
        } else {
            1
        };
        let lineage_budget = current_lineage_memory_budget(&builder.ctx, active_tasks)?;
        let bytes_per_output_block = output_bytes.max(compact_thresholds.min_bytes_per_block);

        let candidate_lineage_keys = if task.kind == ReclusterTaskKind::MergeBlocks
            && !multiway_merge
            && !self.lineage_disabled
            && sorted_outputs == 1
            && cluster_stats_gen.is_linear()
        {
            resolve_lineage_key_fields(table, &task.parts, &cluster_stats_gen)
        } else {
            None
        };

        // The index merge opens its sources as soon as the pipeline starts, which a sequential
        // node batch cannot hold back, so such a batch rebuilds the indexes instead.
        let candidate_index_merge = match (multiway_merge || candidate_lineage_keys.is_some())
            && index_merge_allowed
        {
            true if settings.get_enable_recluster_inverted_index_merge()?
                && !table.schema().fields().iter().any(|field| {
                    matches!(field.data_type(), TableDataType::AggregateState { .. })
                }) =>
            {
                let vector_build_threshold = settings.get_vector_index_build_threshold()? as usize;
                ReclusterIndexMergeInputs::try_create(table, task, vector_build_threshold)?
            }
            _ => None,
        };

        let max_live_writer_bytes = index_merge_writer_budget(
            settings.get_max_memory_usage().unwrap_or(0) as usize,
            self.tasks.len(),
        );
        let index_merge_cost = candidate_index_merge.as_ref().map(|inputs| {
            compute_lineage_index_merge_cost(
                inputs,
                &task.inverted_index_sources,
                task.total_rows,
                task.total_bytes,
                output_rows,
                bytes_per_output_block,
                max_live_writer_bytes,
            )
        });

        let enable_fixed_rows = settings.get_enable_fixed_rows_sort()?;
        let (lineage_keys, allow_lineage_index_merge, runtime_hub_budget) =
            match candidate_lineage_keys {
                Some(key_fields) => {
                    let adm = evaluate_lineage_working_set(
                        table,
                        &task.parts,
                        task.overlap_depth,
                        task.total_rows,
                        task.total_bytes,
                        task.total_compressed,
                        &key_fields,
                        &cluster_stats_gen,
                        enable_fixed_rows,
                        ttl_filter.as_ref(),
                        bytes_per_output_block,
                        task.virtual_column_layout.is_some(),
                        index_merge_cost,
                        lineage_budget,
                    );
                    (
                        adm.allow_lineage.then_some(key_fields),
                        adm.allow_index_merge,
                        adm.runtime_hub_budget,
                    )
                }
                None => (None, false, lineage_budget),
            };

        let allow_multiway_index_merge = multiway_merge
            && index_merge_cost.is_some_and(|c| {
                task.total_rows
                    .saturating_mul(28)
                    .saturating_add(c.resident_source_bytes)
                    .saturating_add(c.writer_bytes)
                    <= lineage_budget
            });
        let index_merge = if allow_multiway_index_merge || allow_lineage_index_merge {
            candidate_index_merge
        } else {
            None
        };
        let index_merge = index_merge.map(|inputs| {
            ReclusterIndexMergeState::create(
                builder.ctx.clone(),
                table,
                inputs,
                max_threads,
                max_live_writer_bytes,
                self.table_meta_timestamps,
            )
        });
        let ttl_deleted_rows = ttl_filter.as_ref().map(TransformTtlFilter::deleted_rows);

        if let Some(key_fields) = lineage_keys {
            mount_recluster_lineage_source(
                builder.ctx.clone(),
                &mut builder.main_pipeline,
                table,
                &task.parts,
                task.total_bytes,
                task.total_compressed,
                &cluster_stats_gen,
                key_fields,
                compact_thresholds,
                bytes_per_output_block,
                max_threads,
                max_io_requests,
                runtime_hub_budget,
                task.virtual_column_layout.is_some(),
                index_merge.clone(),
                ttl_filter,
            )?;
        } else {
            if multiway_merge {
                // The merge removes the expired rows as it reads its inputs.
                HorizontalReclusterSource::build_pipeline(
                    builder.ctx.clone(),
                    &mut builder.main_pipeline,
                    table.clone(),
                    task,
                    &cluster_stats_gen,
                    index_merge.is_some(),
                    max_threads,
                    ttl_filter.clone(),
                )?;
            } else {
                builder.ctx.set_partitions(plan.parts.clone())?;

                table.read_data_with_parallelism(
                    builder.ctx.clone(),
                    &plan,
                    &mut builder.main_pipeline,
                    CachePolicy::READ_ONLY,
                    max_threads,
                    max_io_requests,
                )?;

                let num_input_columns = schema.fields().len();
                if table.change_tracking_enabled() {
                    let stream_ctx = StreamContext::try_create(
                        builder.ctx.get_function_context()?,
                        schema,
                        table_info.ident.seq,
                        false,
                        false,
                    )?;

                    builder
                        .main_pipeline
                        .add_transformer(|| TransformAddStreamColumns::new(stream_ctx.clone()));
                }
                add_ttl_filter(&mut builder.main_pipeline);

                if blockwise_sort {
                    // Compact across read streams before sorting each output block.
                    let output_len = builder.main_pipeline.output_len();
                    build_ordered_compact_pipeline(
                        &mut builder.main_pipeline,
                        block_thresholds,
                        output_len,
                        0,
                    )?;
                }
                if !cluster_stats_gen.eval_operators.is_empty() {
                    let eval_operators = cluster_stats_gen.eval_operators.clone();
                    let func_ctx2 = cluster_stats_gen.func_ctx.clone();
                    builder.main_pipeline.add_transformer(move || {
                        CompoundBlockOperator::new(
                            eval_operators.clone(),
                            func_ctx2.clone(),
                            num_input_columns,
                        )
                    });
                }
            }
            if index_merge.is_some() {
                builder
                    .main_pipeline
                    .add_transformer(|| TransformReclusterOutputOrder { next_row: 0 });
            }

            if blockwise_sort {
                let sort_descs: Arc<[_]> = cluster_stats_gen.sort_descs().into();
                builder.main_pipeline.add_transformer(move || {
                    TransformSortPartial::new(LimitType::None, sort_descs.clone())
                });
            } else if multiway_merge {
                let extra_key_num = cluster_stats_gen.extra_key_num;
                builder.main_pipeline.add_accumulating_transformer(move || {
                    OrderedBlockCompactBuilder::new(compact_thresholds, extra_key_num)
                });
                builder.main_pipeline.try_resize(max_threads)?;
                builder
                    .main_pipeline
                    .add_block_meta_transformer(|| TransformCompactBlock);
            } else if cluster_stats_gen.is_hilbert() {
                Self::build_hilbert_layout_pipeline(
                    builder,
                    task,
                    &mut cluster_stats_gen,
                    rows_per_block,
                    compact_thresholds,
                    max_threads,
                )?;
            } else {
                self.build_regular_layout_pipeline(
                    builder,
                    task,
                    &cluster_stats_gen,
                    rows_per_block,
                    compact_thresholds,
                    max_threads,
                    sorted_outputs,
                )?;
            }

            let reaggregated = add_aggregate_state_reaggregate_transform(
                &mut builder.main_pipeline,
                table.engine(),
                table.schema().as_ref(),
            )?;
            // Re-aggregation flushes rows in hash-table order, which
            // breaks the ordering the merge sort just established.
            // Re-sort each block before serialization: serialize-time
            // cluster statistics read the first and last rows of a
            // sorted block. Compact relies on the partial sort inside
            // `cluster_gen_for_append` for the same guarantee.
            if reaggregated {
                let resort_descs: Arc<[_]> = cluster_stats_gen.sort_descs().into();
                if !resort_descs.is_empty() {
                    builder.main_pipeline.add_transformer(move || {
                        TransformSortPartial::new(LimitType::None, resort_descs.clone())
                    });
                }
            }

            if let Some(index_merge) = &index_merge {
                let merged_names = index_merge.inputs.merged_names();
                builder
                    .main_pipeline
                    .add_transformer(move || TransformPrepareReclusterIndex {
                        merged_names: merged_names.clone(),
                    });
            }
        }
        append_recluster_serialize_and_index_merge(
            builder.ctx.clone(),
            &mut builder.main_pipeline,
            table,
            cluster_stats_gen,
            task.virtual_column_layout.clone(),
            self.table_meta_timestamps,
            index_merge,
            ttl_deleted_rows,
        )
    }
}

impl Recluster {
    fn build_hilbert_layout_pipeline(
        builder: &mut PipelineBuilder,
        task: &ReclusterTask,
        cluster_stats_gen: &mut ClusterStatsGenerator,
        rows_per_block: usize,
        compact_thresholds: BlockThresholds,
        max_threads: usize,
    ) -> Result<()> {
        let dimension_offsets = cluster_stats_gen.hilbert_dimension_offsets()?;
        let worker_count = builder.main_pipeline.output_len().max(1);
        let target_blocks = task.total_rows.div_ceil(rows_per_block).max(1);
        let num_collectors = max_threads.min(target_blocks);
        let num_collectors = num_collectors.clamp(1, u8::MAX as usize + 1);
        let exchange = HilbertRangeExchange::create(
            dimension_offsets,
            task.total_rows,
            rows_per_block,
            worker_count,
            num_collectors,
        );

        // The barrier uses the complete sort spill policy, including the sort-spill enable switch;
        // the configured sort batch size controls each oldest-first spill unit.
        let spiller = ReclusterSpiller::create(builder.ctx.clone())?;

        // Every input stream samples locally, then all streams replay against one immutable task-local
        // weighted range plan.
        let worker_id = AtomicUsize::new(0);
        let range_exchange = exchange.clone();
        let pipeline = &mut builder.main_pipeline;
        pipeline.add_transform(move |input, output| {
            let id = worker_id.fetch_add(1, Ordering::Relaxed);
            let memory_settings = spiller.memory_settings().clone();
            Ok(ProcessorPtr::create(TransformHilbertCluster::create(
                input,
                output,
                exchange.clone(),
                id,
                spiller.clone(),
                memory_settings,
            )))
        })?;

        pipeline.try_resize(num_collectors)?;
        pipeline.exchange(num_collectors, range_exchange)?;

        // Each collector owns a disjoint Hilbert-key interval. Sort only inside that interval, then
        // compact locally so every output block covers a continuous key range without a global merge.
        let mut sort_fields = cluster_stats_gen.out_fields.clone();
        let hilbert_value_offset = sort_fields.len();
        sort_fields.push(DataField::new(
            "_task_hilbert_value",
            DataType::Number(NumberDataType::UInt32),
        ));
        let sort_schema = DataSchemaRefExt::create(sort_fields);
        let sort_desc = vec![SortColumnDescription {
            offset: hilbert_value_offset,
            asc: true,
            nulls_first: false,
        }];
        SortPipelineBuilder::create(
            builder.ctx.clone(),
            sort_schema,
            sort_desc.into(),
            None,
            builder.ctx.get_settings().get_enable_fixed_rows_sort()?,
        )?
        .with_block_size_hit(rows_per_block)
        .build_local_full_sort_pipeline(pipeline, false)?;

        // The ordinary cluster statistics generator removes all trailing temporary columns before
        // serialization; include the task-local Hilbert sort key.
        cluster_stats_gen.extra_key_num += 1;
        let extra_key_num = cluster_stats_gen.extra_key_num;
        pipeline.add_accumulating_transformer(move || {
            OrderedBlockCompactBuilder::new(compact_thresholds, extra_key_num)
        });
        pipeline.add_block_meta_transformer(|| TransformCompactBlock);
        Ok(())
    }

    fn build_recluster_sort_pipeline(
        kind: ReclusterTaskKind,
        sort: SortPipelineBuilder,
        pipeline: &mut Pipeline,
    ) -> Result<()> {
        match kind {
            ReclusterTaskKind::SortBlocks => {
                // Establish order in the input fragments, then merge them using the
                // existing full-sort builder, including its spill support.
                sort.build_full_sort_pipeline(pipeline, false)
            }
            ReclusterTaskKind::MergeBlocks => {
                // Each source block is already ordered. A stream may contain several
                // overlapping blocks, so retain local and cross-stream run merges,
                // without sorting rows inside an input block.
                sort.build_merge_sort_pipeline(pipeline, false, false)
            }
        }
    }

    fn build_regular_layout_pipeline(
        &self,
        builder: &mut PipelineBuilder,
        task: &ReclusterTask,
        cluster_stats_gen: &ClusterStatsGenerator,
        rows_per_block: usize,
        compact_thresholds: BlockThresholds,
        max_threads: usize,
        sorted_outputs: usize,
    ) -> Result<()> {
        if let Some(vector_operator) = cluster_stats_gen.vector_operator() {
            let vector_column_input_offset = vector_operator.vector_column_input_offset;
            let dimension = vector_operator.info.dimension;
            let distance_type = vector_operator.info.distance_type;
            let layout = SharedVectorLayout::create(dimension, distance_type, rows_per_block);
            builder.main_pipeline.try_resize(1)?;
            builder.main_pipeline.add_accumulating_transformer(move || {
                TransformVectorCluster::new(vector_column_input_offset, layout.clone())
            });
            builder.main_pipeline.try_resize(max_threads)?;
        }

        // Linear and vector clustering use their regular global row-sort pipeline. The
        // shared vector layout model gives comparable keys to every batch.
        let schema = DataSchemaRefExt::create(cluster_stats_gen.out_fields.clone());
        let sort_descs = cluster_stats_gen.sort_descs();
        let sort_pipeline_builder = SortPipelineBuilder::create(
            builder.ctx.clone(),
            schema,
            sort_descs.into(),
            None,
            builder.ctx.get_settings().get_enable_fixed_rows_sort()?,
        )?
        .with_block_size_hit(rows_per_block)
        .with_max_threads(max_threads);
        if sorted_outputs > 1 {
            debug_assert_eq!(task.kind, ReclusterTaskKind::MergeBlocks);
            // Mergers also emit at the bytes that make an output block large enough, so
            // wide rows reach the compactors without waiting for a full row batch.
            sort_pipeline_builder.build_merge_sort_without_combiner_pipeline(
                &mut builder.main_pipeline,
                sorted_outputs,
                Some(compact_thresholds.min_bytes_per_block),
            )?;
            // Each output is sorted, so compacting it on its own cuts blocks over contiguous
            // key ranges. The outputs overlap one another: that is the depth the task gives
            // up for writing without one global order. Blocks of all outputs then serialize
            // in parallel.
            let extra_key_num = cluster_stats_gen.extra_key_num;
            builder.main_pipeline.add_accumulating_transformer(move || {
                OrderedBlockCompactBuilder::new(compact_thresholds, extra_key_num)
            });
            builder.main_pipeline.try_resize(max_threads)?;
            builder
                .main_pipeline
                .add_block_meta_transformer(|| TransformCompactBlock);
            return Ok(());
        }
        // If runtime lineage gather fell back (`lineage_disabled`, e.g. session-dependent
        // `to_date(ts)` under a different timezone), source blocks may not be ordered under the
        // current session's key evaluation, so run a full row sort rather than merge-only sort.
        let sort_kind = if self.lineage_disabled {
            ReclusterTaskKind::SortBlocks
        } else {
            task.kind
        };
        Self::build_recluster_sort_pipeline(
            sort_kind,
            sort_pipeline_builder,
            &mut builder.main_pipeline,
        )?;

        build_ordered_compact_pipeline(
            &mut builder.main_pipeline,
            compact_thresholds,
            max_threads,
            cluster_stats_gen.extra_key_num,
        )
    }
}

/// Each sorted output cuts at least this many blocks, so its last, partial block stays a
/// small share of it.
const MIN_BLOCKS_PER_SORTED_OUTPUT: usize = 4;
/// Fewer sorted outputs than this narrow the k-way merge more than they gain.
const MIN_PARALLEL_SORTED_OUTPUTS: usize = 4;

/// Sorted outputs a MergeBlocks task writes in parallel; 1 keeps the merge into one global
/// order.
///
/// `overlap_depth` is the most input blocks that overlap at one key, `k`. It is not the
/// number of inputs: a chain of many blocks may be only a few deep, and more outputs than
/// its depth would leave more overlap than the task started with.
///
/// `depth_reduction` is the percentage of that depth the task must still remove. With `r`
/// outputs, `r` blocks overlap where `k` did, which removes `(k - r) / (k - 1)` of the
/// depth, so the largest `r` it allows is `1 + (1 - depth_reduction) * (k - 1)`: it grows
/// with the depth and shrinks to 1 for a shallow task. The count is also bounded by the
/// output blocks, the threads and the table option `recluster_depth`, the depth the table
/// accepts.
///
/// Each output merges on one thread while the global merge uses them all, so fewer
/// outputs than `MIN_PARALLEL_SORTED_OUTPUTS` or half the threads keep the global merge.
fn recluster_sorted_outputs(
    depth_reduction: u64,
    overlap_depth: usize,
    output_blocks: usize,
    threads: usize,
    recluster_depth: Option<u64>,
) -> usize {
    if depth_reduction == 0 || overlap_depth < 2 {
        return 1;
    }
    let lost_percent = 100 - depth_reduction.min(100) as usize;
    let mut outputs = 1 + lost_percent * (overlap_depth - 1) / 100;
    outputs = outputs
        .min(output_blocks / MIN_BLOCKS_PER_SORTED_OUTPUT)
        .min(threads);
    if let Some(depth) = recluster_depth {
        outputs = outputs.min(usize::try_from(depth).unwrap_or(usize::MAX));
    }
    if outputs < MIN_PARALLEL_SORTED_OUTPUTS.max(threads.div_ceil(2)) {
        return 1;
    }
    outputs
}

#[cfg(test)]
mod tests {
    use databend_common_catalog::plan::ReclusterInfoSideCar;
    use databend_common_expression::Scalar;
    use databend_common_expression::ScalarRef;
    use databend_common_sql::executor::physical_plans::FragmentKind;
    use databend_common_sql::executor::physical_plans::MutationKind;
    use databend_common_storage::ColumnNodes;
    use databend_common_storages_fuse::io::SegmentInfoReader;
    use databend_storages_common_cache::Reader;
    use futures::TryStreamExt;

    use super::*;
    use crate::physical_plans::CommitSink;
    use crate::physical_plans::CommitType;
    use crate::physical_plans::Exchange;
    use crate::physical_plans::ExchangeSink;
    use crate::physical_plans::PhysicalPlanCast;
    use crate::schedulers::Fragmenter;
    use crate::schedulers::QueryFragmentsActions;
    use crate::test_kits::ClusterDescriptor;
    use crate::test_kits::TestFixture;
    use crate::test_kits::execute_pipeline;

    #[tokio::test(flavor = "multi_thread")]
    async fn test_recluster_sort_pipeline_boundary() -> anyhow::Result<()> {
        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        for width in [1, 2] {
            for kind in [
                ReclusterTaskKind::SortBlocks,
                ReclusterTaskKind::MergeBlocks,
            ] {
                let kind: ReclusterTaskKind = serde_json::from_str(&serde_json::to_string(&kind)?)?;
                let schema = DataSchemaRefExt::create(vec![DataField::new(
                    "k",
                    DataType::Number(NumberDataType::Int32),
                )]);
                let sort = SortPipelineBuilder::create(
                    ctx.clone(),
                    schema,
                    vec![SortColumnDescription {
                        offset: 0,
                        asc: true,
                        nulls_first: false,
                    }]
                    .into(),
                    None,
                    false,
                )?;
                let mut pipeline = Pipeline::create();
                pipeline.add_source(EmptySource::create, width)?;
                Recluster::build_recluster_sort_pipeline(kind, sort, &mut pipeline)?;
                let partial_sorts = pipeline
                    .graph
                    .node_weights()
                    .filter(|node| unsafe { node.proc.name() }.contains("SortPartialTransform"))
                    .count();
                assert_eq!(
                    partial_sorts,
                    if kind == ReclusterTaskKind::SortBlocks {
                        width
                    } else {
                        0
                    }
                );
            }
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_recluster_batch_pipeline() -> anyhow::Result<()> {
        let fixture = TestFixture::setup().await?;
        fixture.create_default_database().await?;
        let name = format!(
            "{}.{}",
            fixture.default_db_name(),
            fixture.default_table_name()
        );
        fixture.execute_command(&format!(
            "CREATE TABLE {name}(id INT NOT NULL) CLUSTER BY(id) ROW_PER_BLOCK=4 BLOCK_PER_SEGMENT=2"
        )).await?;
        for (multiway, local_id, threads, blocks_per_task) in [
            (false, "node-b", 2, 4),
            (true, "node-c", 2, 4),
            (false, "node-b", 2, 2),
            (true, "node-c", 2, 2),
            (false, "node-b", 1, 2),
            (true, "node-c", 1, 2),
            (false, "node-b", 3, 1),
            (true, "node-c", 3, 1),
        ] {
            fixture
                .default_session()
                .get_settings()
                .set_max_threads(threads)?;
            fixture
                .execute_command(&format!("TRUNCATE TABLE {name}"))
                .await?;
            for start in [0, 2, 4, 6] {
                fixture
                    .execute_command(&format!(
                        "INSERT INTO {name} VALUES ({start}),({})",
                        start + 1
                    ))
                    .await?;
            }
            let ctx = fixture.new_query_ctx().await?;
            ctx.get_settings().set_setting(
                "enable_recluster_multiway_merge".to_string(),
                u64::from(multiway).to_string(),
            )?;
            let table = fixture.latest_default_table().await?;
            let fuse = FuseTable::try_from_table(table.as_ref())?;
            let snapshot = fuse.read_table_snapshot().await?.unwrap();
            let mut blocks = Vec::new();
            for location in &snapshot.segments {
                let segment = SegmentInfoReader::new(fuse.get_operator(), fuse.schema())
                    .read(location, &CachePolicy::BYPASS)
                    .await?;
                blocks.extend(segment.block_metas()?.iter().cloned());
            }
            assert_eq!(blocks.len(), 4);
            let schema = fuse.schema();
            let column_nodes = ColumnNodes::new_from_schema(&schema.as_ref().into(), Some(&schema));
            let tasks = blocks
                .chunks(blocks_per_task)
                .enumerate()
                .map(|(idx, blocks)| {
                    let metas = blocks
                        .iter()
                        .map(|block| (None, block.clone()))
                        .collect::<Vec<_>>();
                    let (stats, parts) =
                        FuseTable::to_partitions(Some(&schema), &metas, &column_nodes, None, None);
                    ReclusterTask {
                        parts,
                        stats,
                        total_rows: blocks.iter().map(|block| block.row_count as usize).sum(),
                        total_bytes: blocks.iter().map(|block| block.block_size as usize).sum(),
                        total_compressed: blocks.iter().map(|block| block.file_size as usize).sum(),
                        level: 0,
                        input_level_stats: vec![],
                        kind: ReclusterTaskKind::MergeBlocks,
                        overlap_depth: blocks.len(),
                        virtual_column_layout: None,
                        ttl_filter: idx % 2 == 0,
                        inverted_index_sources: vec![],
                    }
                })
                .collect::<Vec<_>>();
            let task_count = tasks.len();
            let table_meta_timestamps = TestFixture::default_table_meta_timestamps();
            let ttl = RemoteExpr::Constant {
                span: None,
                scalar: Scalar::Boolean(false),
                data_type: DataType::Boolean,
            };
            let source = Recluster {
                meta: PhysicalPlanMeta::new("Recluster"),
                tasks,
                task_batches: Some(vec![(0..task_count).rev().collect()]),
                table_info: table.get_table_info().clone(),
                table_meta_timestamps,
                ttl: Some(ttl),
                lineage_disabled: false,
            };

            // Placement already checked the coordinator's input bound. A smaller
            // worker-local setting must not reject that plan or change its parallelism.
            ctx.get_settings()
                .set_setting("recluster_block_size".to_string(), "1".to_string())?;

            // Streaming/spilling batches must not acquire a new live-memory rejection.
            // A one-byte limit makes the local 30% budget zero without global mutation.
            let max_memory = ctx.get_settings().get_max_memory_usage()?;
            ctx.get_settings().set_max_memory_usage(1)?;
            ctx.set_enable_sort_spill(true);
            source.validate_node_batch(&ctx)?;
            ctx.set_enable_sort_spill(false);
            if !multiway && task_count > 1 && task_count <= threads as usize {
                assert_eq!(
                    source.validate_node_batch(&ctx).unwrap_err().code(),
                    ErrorCode::MemoryExceedsLimit("").code(),
                );
            } else {
                source.validate_node_batch(&ctx)?;
            }
            if !multiway {
                // Sequential batches still retain the existing per-task no-spill guard.
                let mut builder = PipelineBuilder::create(
                    ctx.get_function_context()?,
                    ctx.get_settings(),
                    ctx.clone(),
                );
                assert_eq!(
                    source.build_pipeline2(&mut builder).unwrap_err().code(),
                    ErrorCode::MemoryExceedsLimit("").code(),
                );
                if task_count == 1 {
                    ctx.set_enable_sort_spill(true);
                    let mut task = source.tasks[0].clone();
                    task.kind = ReclusterTaskKind::SortBlocks;
                    let err = source
                        .build_task_pipeline(&mut builder, &task, 1, 1, 0, true)
                        .unwrap_err();
                    assert_eq!(err.code(), ErrorCode::MEMORY_EXCEEDS_LIMIT);
                }
            }
            ctx.set_enable_sort_spill(true);
            ctx.get_settings().set_max_memory_usage(max_memory)?;
            let input_bytes: usize = source.tasks.iter().map(|task| task.total_bytes).sum();
            assert!(input_bytes > 1);
            assert_eq!(source.validate_node_batch(&ctx)?, input_bytes);

            // A whole batch follows either coordinator; worker indices are local
            // even when planning-time task indices arrive in reverse order.
            let cluster_ctx = fixture
                .new_query_ctx_with_cluster(
                    ClusterDescriptor::new()
                        .with_node("node-c", "")
                        .with_node("node-a", "")
                        .with_node("node-b", "")
                        .with_local_id(local_id),
                )
                .await?;
            let mut plan = PhysicalPlan::new(Exchange {
                meta: PhysicalPlanMeta::new("Exchange"),
                input: PhysicalPlan::new(source.clone()),
                kind: FragmentKind::Merge,
                keys: vec![],
                allow_adjust_parallelism: true,
                ignore_exchange: false,
            });
            plan.adjust_plan_id(&mut 0);
            let mut actions = QueryFragmentsActions::create(cluster_ctx.clone());
            for fragment in Fragmenter::try_create(cluster_ctx.clone())?.build_fragment(&plan)? {
                fragment.get_actions(cluster_ctx.clone(), &mut actions)?;
            }
            let assigned = actions
                .fragments_actions
                .iter()
                .flat_map(|fragment| fragment.get_actions())
                .filter_map(|action| {
                    let sink = ExchangeSink::from_physical_plan(&action.physical_plan)?;
                    let recluster = Recluster::from_physical_plan(&sink.input)?;
                    (!recluster.tasks.is_empty()).then_some((&action.executor, recluster))
                })
                .collect::<Vec<_>>();
            assert_eq!(assigned.len(), 1);
            let (executor, worker) = assigned[0];
            assert_eq!(executor, local_id);
            assert_eq!(worker.tasks.len(), task_count);
            assert_eq!(worker.task_batches, Some(vec![(0..task_count).collect()]));
            assert_eq!(worker.ttl, source.ttl);
            for (task, original) in worker.tasks.iter().zip(source.tasks.iter().rev()) {
                assert_eq!(task.ttl_filter, original.ttl_filter);
                assert_eq!(
                    FuseBlockPartInfo::from_part(&task.parts.partitions[0])?.location,
                    FuseBlockPartInfo::from_part(&original.parts.partitions[0])?.location,
                );
            }

            let mut plan = PhysicalPlan::new(CommitSink {
                meta: PhysicalPlanMeta::new("CommitSink"),
                input: PhysicalPlan::new(worker.clone()),
                snapshot: Some(snapshot.clone()),
                table_info: table.get_table_info().clone(),
                commit_type: CommitType::Mutation {
                    kind: MutationKind::Recluster,
                    merge_meta: false,
                },
                update_stream_meta: vec![],
                table_meta_timestamps,
                recluster_info: Some(ReclusterInfoSideCar {
                    removed_segment_indexes: (0..snapshot.segments.len()).collect(),
                    removed_statistics: snapshot.summary.clone(),
                    ..Default::default()
                }),
                expected_ttl: None,
            });
            plan.adjust_plan_id(&mut 0);
            let pipeline = PipelineBuilder::create(
                ctx.get_function_context()?,
                ctx.get_settings(),
                ctx.clone(),
            )
            .finalize(&plan)?;
            assert!(
                !pipeline
                    .main_pipeline
                    .graph
                    .node_weights()
                    .any(|node| unsafe { node.proc.name().contains("SortPartialTransform") })
            );
            assert_eq!(
                pipeline
                    .main_pipeline
                    .graph
                    .node_weights()
                    .filter(|node| unsafe { node.proc.name() == "SequenceGroup" })
                    .count(),
                usize::from(task_count > threads as usize),
            );
            assert_eq!(
                pipeline
                    .main_pipeline
                    .graph
                    .node_weights()
                    .filter(|node| unsafe {
                        node.proc.name() == "HorizontalMultiwayReclusterSource"
                    })
                    .count(),
                if multiway {
                    task_count.max(threads as usize).min(blocks.len())
                } else {
                    0
                },
            );
            execute_pipeline(ctx, pipeline).await?;
            let table = fixture.latest_default_table().await?;
            let next = FuseTable::try_from_table(table.as_ref())?
                .read_table_snapshot()
                .await?
                .unwrap();
            assert_eq!(next.prev_snapshot_id.unwrap().0, snapshot.snapshot_id);
            assert_eq!(next.summary.row_count, 8);
            if task_count == 1 {
                // Parallel compaction can leave one or two blocks for the singleton.
                assert!((1..=threads).contains(&next.summary.block_count));
            } else {
                assert_eq!(next.summary.block_count, task_count as u64);
            }
            let result: Vec<_> = fixture.execute_query(&format!(
                "SELECT count()=8 AND count(distinct id)=8 AND min(id)=0 AND max(id)=7 FROM {name}"
            )).await?.try_collect().await?;
            assert_eq!(
                result[0].get_by_offset(0).index(0),
                Some(ScalarRef::Boolean(true))
            );
        }
        Ok(())
    }

    #[test]
    fn test_recluster_sorted_outputs() {
        // Disabled, or a task that removes all of its depth, keeps one global order.
        assert_eq!(recluster_sorted_outputs(0, 3000, 1000, 16, None), 1);
        assert_eq!(recluster_sorted_outputs(100, 3000, 1000, 16, None), 1);
        assert_eq!(recluster_sorted_outputs(87, 1, 1000, 16, None), 1);

        // An unmeasured depth, or a chain of many blocks that is three deep, stays one order.
        assert_eq!(recluster_sorted_outputs(87, 0, 1000, 16, None), 1);
        assert_eq!(recluster_sorted_outputs(87, 3, 1000, 16, None), 1);

        // A deep task grows to the threads; a shallower one shrinks with 13% of its depth.
        assert_eq!(recluster_sorted_outputs(87, 3000, 1000, 16, None), 16);
        assert_eq!(recluster_sorted_outputs(87, 64, 1000, 16, None), 9);
        // Below half the threads, the global merge keeps all of them.
        assert_eq!(recluster_sorted_outputs(87, 40, 1000, 16, None), 1);
        assert_eq!(recluster_sorted_outputs(87, 40, 1000, 8, None), 6);
        // Fewer than four parallel outputs never pay off, even with few threads.
        assert_eq!(recluster_sorted_outputs(87, 24, 1000, 4, None), 1);
        assert_eq!(recluster_sorted_outputs(87, 25, 1000, 4, None), 4);

        // Every output cuts at least four blocks.
        assert_eq!(recluster_sorted_outputs(87, 3000, 20, 16, None), 1);
        assert_eq!(recluster_sorted_outputs(87, 3000, 20, 8, None), 5);

        // The table option `recluster_depth` bounds the depth left behind.
        assert_eq!(recluster_sorted_outputs(87, 3000, 1000, 8, Some(4)), 4);
        assert_eq!(recluster_sorted_outputs(87, 3000, 1000, 8, Some(1)), 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_linear_merge_blocks_uses_lineage_and_index_merge_and_falls_back_to_full_sort()
    -> anyhow::Result<()> {
        use std::collections::BTreeMap;
        use std::collections::HashMap;

        use databend_common_catalog::plan::PartStatistics;
        use databend_common_catalog::plan::Partitions;
        use databend_common_catalog::plan::PartitionsShuffleKind;
        use databend_common_expression::TableField;
        use databend_common_expression::TableSchema;
        use databend_common_meta_app::schema::TableIndex;
        use databend_common_meta_app::schema::TableIndexType;
        use databend_storages_common_table_meta::meta::BlockIndexMeta;
        use databend_storages_common_table_meta::meta::ColumnMeta;
        use databend_storages_common_table_meta::meta::ColumnMetaV0;
        use databend_storages_common_table_meta::meta::Compression;

        let fixture = TestFixture::setup().await?;
        let ctx = fixture.new_query_ctx().await?;
        let schema = Arc::new(TableSchema::new(vec![
            TableField::new("k", TableDataType::Number(NumberDataType::Int32)),
            TableField::new("doc", TableDataType::String),
        ]));
        let mut table_info = TableInfo::simple("default", "t", schema.clone());
        table_info.meta.engine = "FUSE".to_string();
        table_info.meta.cluster_key_v2 = Some((0, "(k)".to_string()));
        table_info
            .meta
            .options
            .insert("database_id".to_string(), "1".to_string());
        table_info
            .meta
            .options
            .insert("storage_format".to_string(), "parquet".to_string());
        table_info
            .meta
            .indexes
            .insert("idx_doc".to_string(), TableIndex {
                index_type: TableIndexType::Inverted,
                name: "idx_doc".to_string(),
                column_ids: vec![schema.fields()[1].column_id()],
                sync_creation: true,
                version: "v1".to_string(),
                options: BTreeMap::new(),
            });

        let col_metas: HashMap<u32, ColumnMeta> = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| {
                (
                    f.column_id(),
                    ColumnMeta::Parquet(ColumnMetaV0 {
                        offset: (i as u64) * 64,
                        len: 64,
                        num_values: 4,
                    }),
                )
            })
            .collect();
        let parts: Vec<_> = (0..2)
            .map(|i| {
                FuseBlockPartInfo::create(
                    format!("1/2/_b/b{i}.parquet"),
                    None,
                    128,
                    4,
                    col_metas.clone(),
                    None,
                    Compression::Zstd,
                    None,
                    None,
                    None,
                    vec![],
                )
            })
            .collect();
        let idx_sources: Vec<_> = (0..2)
            .map(|i| {
                vec![BlockIndexMeta {
                    index_name: "idx_doc".to_string(),
                    location: (format!("1/2/_i/i{i}.idx"), 1),
                    size: 256,
                    index_version: "v1".to_string(),
                }]
            })
            .collect();
        let task = ReclusterTask {
            parts: Partitions::create(PartitionsShuffleKind::Seq, parts),
            stats: PartStatistics::new_exact(8, 256, 2, 2),
            total_rows: 8,
            total_bytes: 256,
            total_compressed: 128,
            level: 0,
            input_level_stats: vec![],
            kind: ReclusterTaskKind::MergeBlocks,
            overlap_depth: 2,
            virtual_column_layout: None,
            ttl_filter: false,
            inverted_index_sources: idx_sources,
        };
        let proc_names = |lineage_disabled: bool| -> Result<Vec<String>> {
            let plan = PhysicalPlan::new(Recluster {
                meta: PhysicalPlanMeta::new("Recluster"),
                tasks: vec![task.clone()],
                task_batches: None,
                table_info: table_info.clone(),
                table_meta_timestamps: TestFixture::default_table_meta_timestamps(),
                ttl: None,
                lineage_disabled,
            });
            let built = PipelineBuilder::create(
                ctx.get_function_context()?,
                ctx.get_settings(),
                ctx.clone(),
            )
            .finalize(&plan)?;
            Ok(built
                .main_pipeline
                .graph
                .node_weights()
                .map(|n| unsafe { n.proc.name() })
                .collect())
        };

        let names = proc_names(false)?;
        assert!(names.iter().any(|n| n == "ReclusterLineageIo"));
        assert!(names.iter().any(|n| n == "ReclusterLineageWorker"));
        assert!(
            names
                .iter()
                .any(|n| n.contains("TransformReclusterIndexMerge"))
        );

        let fb_names = proc_names(true)?;
        assert!(!fb_names.iter().any(|n| n == "ReclusterLineageIo"));
        assert!(fb_names.iter().any(|n| n.contains("SortPartialTransform")));

        // High-row-count narrow task whose upfront lineage planning state exceeds the memory
        // budget must skip lineage gather and keep the spill-capable MergeBlocks sort route.
        let narrow_ctx = fixture.new_query_ctx().await?;
        narrow_ctx.get_settings().set_max_memory_usage(256 << 20)?;
        let narrow_parts: Vec<_> = (0..2)
            .map(|i| {
                FuseBlockPartInfo::create(
                    format!("1/2/_b/n{i}.parquet"),
                    None,
                    10 << 20,
                    10_000_000,
                    col_metas.clone(),
                    None,
                    Compression::Zstd,
                    None,
                    None,
                    None,
                    vec![],
                )
            })
            .collect();
        let narrow_task = ReclusterTask {
            parts: Partitions::create(PartitionsShuffleKind::Seq, narrow_parts),
            stats: PartStatistics::new_exact(20_000_000, 20 << 20, 2, 2),
            total_rows: 20_000_000,
            total_bytes: 20 << 20,
            total_compressed: 10 << 20,
            ..task.clone()
        };
        let narrow_plan = PhysicalPlan::new(Recluster {
            meta: PhysicalPlanMeta::new("Recluster"),
            tasks: vec![narrow_task],
            task_batches: None,
            table_info: table_info.clone(),
            table_meta_timestamps: TestFixture::default_table_meta_timestamps(),
            ttl: None,
            lineage_disabled: false,
        });
        let narrow_built = PipelineBuilder::create(
            narrow_ctx.get_function_context()?,
            narrow_ctx.get_settings(),
            narrow_ctx.clone(),
        )
        .finalize(&narrow_plan)?;
        let narrow_names: Vec<String> = narrow_built
            .main_pipeline
            .graph
            .node_weights()
            .map(|n| unsafe { n.proc.name() })
            .collect();
        assert!(!narrow_names.iter().any(|n| n == "ReclusterLineageIo"));
        assert!(
            !narrow_names
                .iter()
                .any(|n| n.contains("SortPartialTransform"))
        );

        // Wide computed cluster key (`CLUSTER BY(CAST(k AS DECIMAL(76, 0)))`) over 15M narrow
        // UInt64 rows under a 1 GiB memory limit must account for evaluated + encoded Decimal256
        // keys and fall back cleanly to the spill-capable MergeBlocks sort route.
        let dec_ctx = fixture.new_query_ctx().await?;
        dec_ctx.get_settings().set_max_memory_usage(1 << 30)?;
        let dec_schema = Arc::new(TableSchema::new(vec![TableField::new(
            "k",
            TableDataType::Number(NumberDataType::UInt64),
        )]));
        let mut dec_info = TableInfo::simple("default", "t_dec", dec_schema.clone());
        dec_info.meta.engine = "FUSE".to_string();
        dec_info.meta.cluster_key_v2 = Some((0, "(CAST(k AS DECIMAL(76, 0)))".to_string()));
        dec_info
            .meta
            .options
            .insert("database_id".to_string(), "1".to_string());
        dec_info
            .meta
            .options
            .insert("storage_format".to_string(), "parquet".to_string());
        let dec_col_metas: HashMap<u32, ColumnMeta> = [(
            dec_schema.fields()[0].column_id(),
            ColumnMeta::Parquet(ColumnMetaV0 {
                offset: 0,
                len: 10 << 20,
                num_values: 7_500_000,
            }),
        )]
        .into_iter()
        .collect();
        let dec_parts: Vec<_> = (0..2)
            .map(|i| {
                FuseBlockPartInfo::create(
                    format!("1/2/_b/d{i}.parquet"),
                    None,
                    60 << 20,
                    7_500_000,
                    dec_col_metas.clone(),
                    None,
                    Compression::Zstd,
                    None,
                    None,
                    None,
                    vec![],
                )
            })
            .collect();
        let dec_task = ReclusterTask {
            parts: Partitions::create(PartitionsShuffleKind::Seq, dec_parts),
            stats: PartStatistics::new_exact(15_000_000, 120 << 20, 2, 2),
            total_rows: 15_000_000,
            total_bytes: 120 << 20,
            total_compressed: 20 << 20,
            inverted_index_sources: vec![],
            ..task.clone()
        };
        let dec_plan = PhysicalPlan::new(Recluster {
            meta: PhysicalPlanMeta::new("Recluster"),
            tasks: vec![dec_task],
            task_batches: None,
            table_info: dec_info,
            table_meta_timestamps: TestFixture::default_table_meta_timestamps(),
            ttl: None,
            lineage_disabled: false,
        });
        let dec_built = PipelineBuilder::create(
            dec_ctx.get_function_context()?,
            dec_ctx.get_settings(),
            dec_ctx.clone(),
        )
        .finalize(&dec_plan)?;
        let dec_names: Vec<String> = dec_built
            .main_pipeline
            .graph
            .node_weights()
            .map(|n| unsafe { n.proc.name() })
            .collect();
        assert!(!dec_names.iter().any(|n| n == "ReclusterLineageIo"));

        // Interleaved runs with wide multi-leaf `MAP(VARCHAR, VARCHAR)` columns where one output
        // block fits under a 1 GiB limit (512 MiB budget), but decoding 16 whole `MAP` fields
        // (`16 * 50 MiB = 800 MiB`) exceeds budget: must reject lineage gather and keep the
        // spill-capable MergeBlocks sort route.
        let map_ctx = fixture.new_query_ctx().await?;
        map_ctx.get_settings().set_max_memory_usage(1 << 30)?;
        let map_schema = Arc::new(TableSchema::new(vec![
            TableField::new("k", TableDataType::Number(NumberDataType::Int32)),
            TableField::new(
                "m",
                TableDataType::Map(Box::new(TableDataType::Tuple {
                    fields_name: vec!["key".to_string(), "value".to_string()],
                    fields_type: vec![TableDataType::String, TableDataType::String],
                })),
            ),
        ]));
        let mut map_info = TableInfo::simple("default", "t_map", map_schema.clone());
        map_info.meta.engine = "FUSE".to_string();
        map_info.meta.cluster_key_v2 = Some((0, "(k)".to_string()));
        map_info
            .meta
            .options
            .insert("database_id".to_string(), "1".to_string());
        map_info
            .meta
            .options
            .insert("storage_format".to_string(), "parquet".to_string());
        let map_leaves = map_schema.fields()[1].leaf_column_ids();
        assert_eq!(map_leaves.len(), 2);
        let mut map_col_metas = HashMap::new();
        map_col_metas.insert(
            map_schema.fields()[0].column_id(),
            ColumnMeta::Parquet(ColumnMetaV0 {
                offset: 0,
                len: 64 << 10,
                num_values: 16_000,
            }),
        );
        for (li, &cid) in map_leaves.iter().enumerate() {
            map_col_metas.insert(
                cid,
                ColumnMeta::Parquet(ColumnMetaV0 {
                    offset: (1 + li as u64) * (10 << 20),
                    len: 10 << 20,
                    num_values: 16_000,
                }),
            );
        }
        let map_parts: Vec<_> = (0..16)
            .map(|i| {
                FuseBlockPartInfo::create(
                    format!("1/2/_b/m{i}.parquet"),
                    None,
                    20 << 20,
                    16_000,
                    map_col_metas.clone(),
                    None,
                    Compression::Zstd,
                    None,
                    None,
                    None,
                    vec![],
                )
            })
            .collect();
        let map_task = ReclusterTask {
            parts: Partitions::create(PartitionsShuffleKind::Seq, map_parts),
            stats: PartStatistics::new_exact(256_000, 800 << 20, 16, 16),
            total_rows: 256_000,
            total_bytes: 800 << 20,
            total_compressed: 320 << 20,
            overlap_depth: 16,
            inverted_index_sources: vec![],
            ..task.clone()
        };
        let map_plan = PhysicalPlan::new(Recluster {
            meta: PhysicalPlanMeta::new("Recluster"),
            tasks: vec![map_task],
            task_batches: None,
            table_info: map_info,
            table_meta_timestamps: TestFixture::default_table_meta_timestamps(),
            ttl: None,
            lineage_disabled: false,
        });
        let map_built = PipelineBuilder::create(
            map_ctx.get_function_context()?,
            map_ctx.get_settings(),
            map_ctx.clone(),
        )
        .finalize(&map_plan)?;
        let map_names: Vec<String> = map_built
            .main_pipeline
            .graph
            .node_weights()
            .map(|n| unsafe { n.proc.name() })
            .collect();
        assert!(!map_names.iter().any(|n| n == "ReclusterLineageIo"));
        assert!(map_names.iter().any(|n| n.contains("SortPartialTransform")));

        // Large resident `.fast`/`.term` source index bundles exceeding a 512 MiB lineage budget
        // while base lineage gather + per-block index rebuild fits: keeps `ReclusterLineageIo`
        // and omits `TransformReclusterIndexMerge` so indexes rebuild per output block!
        let big_idx_ctx = fixture.new_query_ctx().await?;
        big_idx_ctx.get_settings().set_max_memory_usage(1 << 30)?;
        let big_idx_sources: Vec<_> = (0..2)
            .map(|i| {
                vec![BlockIndexMeta {
                    index_name: "idx_doc".to_string(),
                    location: (format!("1/2/_i/big{i}.idx"), 1),
                    size: 320 << 20,
                    index_version: "v1".to_string(),
                }]
            })
            .collect();
        let big_idx_task = ReclusterTask {
            inverted_index_sources: big_idx_sources,
            ..task
        };
        let big_idx_plan = PhysicalPlan::new(Recluster {
            meta: PhysicalPlanMeta::new("Recluster"),
            tasks: vec![big_idx_task],
            task_batches: None,
            table_info: table_info.clone(),
            table_meta_timestamps: TestFixture::default_table_meta_timestamps(),
            ttl: None,
            lineage_disabled: false,
        });
        let big_idx_built = PipelineBuilder::create(
            big_idx_ctx.get_function_context()?,
            big_idx_ctx.get_settings(),
            big_idx_ctx.clone(),
        )
        .finalize(&big_idx_plan)?;
        let big_idx_names: Vec<String> = big_idx_built
            .main_pipeline
            .graph
            .node_weights()
            .map(|n| unsafe { n.proc.name() })
            .collect();
        assert!(big_idx_names.iter().any(|n| n == "ReclusterLineageIo"));
        assert!(
            !big_idx_names
                .iter()
                .any(|n| n.contains("TransformReclusterIndexMerge"))
        );
        Ok(())
    }
}
