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

use std::sync::Arc;

use async_trait::async_trait;
use databend_common_catalog::plan::PartitionsShuffleKind;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_sql::BindContext;
use databend_common_sql::DefinitionScope;
use databend_common_sql::MetadataRef;
use databend_common_sql::Planner;
use databend_common_sql::Symbol;
use databend_common_sql::optimizer::ir::PlannedQuery;
use databend_common_sql::optimizer::ir::QueryPlan;
use databend_common_sql::planner::QueryExecutor;
use databend_common_sql::plans::Plan;
use futures_util::TryStreamExt;
use parking_lot::RwLock;

use crate::interpreters::Accessor;
use crate::interpreters::InterpreterFactory;
use crate::interpreters::common::QueryFinishHooks;
use crate::physical_plans::PhysicalPlan;
use crate::physical_plans::PhysicalPlanBuilder;
use crate::physical_plans::build_broadcast_plans;
use crate::pipelines::PipelineBuildResult;
use crate::pipelines::PipelineBuilder;
use crate::pipelines::attach_runtime_filter_logger;
use crate::pipelines::executor::ExecutorSettings;
use crate::pipelines::executor::PipelinePullingExecutor;
use crate::schedulers::Fragmenter;
use crate::schedulers::QueryFragmentsActions;
use crate::sessions::QueryContext;
use crate::sessions::TableContextCluster;
use crate::sessions::TableContextRuntimeFilter;
use crate::sessions::TableContextSettings;
use crate::sql::ColumnBinding;
use crate::stream::PullingExecutorStream;

/// Planning-time execution only runs plans that read at most this much after pruning.
const MAX_PLANNING_READ_PARTITIONS: usize = 16;
const MAX_PLANNING_READ_ROWS: usize = 1_000_000;
const MAX_PLANNING_READ_BYTES: usize = 64 * 1024 * 1024;

tokio::task_local! {
    // EXPLAIN PIPELINE builds through the normal interpreter but never starts
    // the deferred inputs. Nested queries use their own QueryContext.
    pub(crate) static EXPLAIN_PIPELINE_CTX: Arc<QueryContext>;
}

fn publish_pipeline_stats(ctx: &Arc<QueryContext>, plan: &PhysicalPlan) {
    if EXPLAIN_PIPELINE_CTX
        .try_with(|outer| Arc::ptr_eq(outer, ctx))
        .unwrap_or(false)
    {
        plan.publish_explain_stats(ctx.as_ref());
    } else {
        plan.publish_pruning_stats(ctx.as_ref());
    }
}

/// Build query pipeline from physical plan.
/// If plan is distributed plan it will build_distributed_pipeline
/// else build_local_pipeline.
#[async_backtrace::framed]
pub async fn build_query_pipeline(
    ctx: &Arc<QueryContext>,
    result_columns: &[ColumnBinding],
    plan: &PhysicalPlan,
    ignore_result: bool,
) -> Result<PipelineBuildResult> {
    let mut build_res = build_query_pipeline_without_render_result_set(ctx, plan).await?;
    let input_schema = plan.output_schema()?;

    PipelineBuilder::build_result_projection(
        &ctx.get_function_context()?,
        input_schema,
        result_columns,
        &mut build_res.main_pipeline,
        ignore_result,
    )?;
    Ok(build_res)
}

#[async_backtrace::framed]
pub async fn build_query_pipeline_without_render_result_set(
    ctx: &Arc<QueryContext>,
    plan: &PhysicalPlan,
) -> Result<PipelineBuildResult> {
    let mut build_res = if !plan.is_distributed_plan() {
        build_local_pipeline(ctx, plan).await
    } else {
        if plan.is_warehouse_distributed_plan() {
            ctx.set_cluster(ctx.get_warehouse_cluster().await?);
        }

        build_distributed_pipeline(ctx, plan).await
    }?;
    attach_runtime_filter_logger(ctx.clone(), &mut build_res.main_pipeline);
    Ok(build_res)
}

/// Build local pipeline.
#[async_backtrace::framed]
pub async fn build_local_pipeline(
    ctx: &Arc<QueryContext>,
    plan: &PhysicalPlan,
) -> Result<PipelineBuildResult> {
    publish_pipeline_stats(ctx, plan);
    let pipeline =
        PipelineBuilder::create(ctx.get_function_context()?, ctx.get_settings(), ctx.clone());
    let mut build_res = pipeline.finalize(plan)?;
    ctx.check_materialized_cte_receivers_taken()?;

    let settings = ctx.get_settings();
    build_res.set_max_threads(settings.get_max_threads()? as usize);
    Ok(build_res)
}

/// Build distributed pipeline via fragment and actions.
#[async_backtrace::framed]
pub async fn build_distributed_pipeline(
    ctx: &Arc<QueryContext>,
    plan: &PhysicalPlan,
) -> Result<PipelineBuildResult> {
    // Count once on the coordinator, before splitting the plan across workers.
    publish_pipeline_stats(ctx, plan);
    let mut fragments_actions = QueryFragmentsActions::create(ctx.clone());
    for plan in build_broadcast_plans(ctx.as_ref())?
        .iter()
        .chain(std::iter::once(plan))
    {
        let fragmenter = Fragmenter::try_create(ctx.clone())?;
        let fragments = fragmenter.build_fragment(plan)?;

        for fragment in fragments {
            fragment.get_actions(ctx.clone(), &mut fragments_actions)?;
        }
    }

    let exchange_manager = ctx.get_exchange_manager();

    match exchange_manager
        .commit_actions(ctx.clone(), fragments_actions)
        .await
    {
        Ok(mut build_res) => {
            let settings = ctx.get_settings();
            build_res.set_max_threads(settings.get_max_threads()? as usize);
            Ok(build_res)
        }
        Err(error) => {
            exchange_manager.on_finished_query(&ctx.get_exchange_query_id(), Some(error.clone()));
            Err(error)
        }
    }
}
pub struct ServiceQueryExecutor {
    ctx: Arc<QueryContext>,
}

impl ServiceQueryExecutor {
    pub fn new(ctx: Arc<QueryContext>) -> Self {
        Self { ctx }
    }
}

impl ServiceQueryExecutor {
    pub async fn execute_query_with_physical_plan(
        &self,
        plan: &PhysicalPlan,
    ) -> Result<Vec<DataBlock>> {
        let result = async {
            let build_res = build_query_pipeline_without_render_result_set(&self.ctx, plan).await?;
            let settings = ExecutorSettings::try_create(self.ctx.clone())?;
            let pulling_executor = PipelinePullingExecutor::from_pipelines(build_res, settings)?;
            self.ctx.set_executor(pulling_executor.get_inner())?;

            PullingExecutorStream::create(pulling_executor)?
                .try_collect::<Vec<DataBlock>>()
                .await
        }
        .await;

        self.ctx.clear_runtime_filter();
        result
    }
}

#[async_trait]
impl QueryExecutor for ServiceQueryExecutor {
    async fn execute_query_with_sql_string(&self, query_sql: &str) -> Result<Vec<DataBlock>> {
        self.execute_query_in_scope(query_sql, DefinitionScope::session())
            .await
    }

    async fn execute_query_in_scope(
        &self,
        query_sql: &str,
        scope: DefinitionScope,
    ) -> Result<Vec<DataBlock>> {
        if self.ctx.is_nested_execution_forbidden() {
            // A replayed submission was approved by its syntax, which allows no
            // construct that runs SQL while planning. Refuse rather than run it.
            return Err(ErrorCode::QuerySubmissionOutcomeUnknown(
                "Query submission outcome unknown: a replayed statement may not run SQL while planning",
            ));
        }
        let result = async {
            let mut planner = Planner::new(self.ctx.clone()).with_definition_scope(scope);
            let (plan, _) = planner.plan_sql(query_sql).await?;
            let interpreter = InterpreterFactory::get(self.ctx.clone(), &plan).await?;
            let stream = interpreter
                .execute_with_hooks(self.ctx.clone(), QueryFinishHooks::nested_with_hooks())
                .await?;
            let blocks = stream.try_collect::<Vec<_>>().await?;
            Ok(blocks)
        }
        .await;

        self.ctx.clear_runtime_filter();
        result
    }

    async fn execute_planned_query(
        &self,
        planned: PlannedQuery,
        metadata: MetadataRef,
        output_columns: &[Symbol],
    ) -> Result<Option<Vec<DataBlock>>> {
        if self.ctx.is_nested_execution_forbidden() {
            return Ok(None);
        }
        let ctx = QueryContext::create_from(&self.ctx);
        let query = Plan::Query {
            s_expr: Box::new(QueryPlan::Planned(planned.clone())),
            metadata: metadata.clone(),
            bind_context: Box::new(BindContext::new()),
            rewrite_kind: None,
            formatted_ast: None,
            ignore_result: false,
        };
        Accessor::create(ctx.clone()).check(&query).await?;

        let metadata = Arc::new(RwLock::new(metadata.read().clone()));
        let mut builder = PhysicalPlanBuilder::new(metadata, ctx.clone(), false);
        let required = output_columns.iter().copied().collect();
        let plan = builder.build_query(&planned, required).await?;
        if !within_planning_read_budget(&plan) {
            return Ok(None);
        }

        let schema = plan.output_schema()?;
        let offsets = output_columns
            .iter()
            .map(|column| schema.index_of(&column.to_string()))
            .collect::<Result<Vec<_>>>()?;
        let blocks = ServiceQueryExecutor::new(ctx)
            .execute_query_with_physical_plan(&plan)
            .await?;
        let blocks = blocks
            .into_iter()
            .map(|block| {
                let entries = offsets
                    .iter()
                    .map(|&i| block.get_by_offset(i).clone())
                    .collect();
                DataBlock::new(entries, block.num_rows())
            })
            .collect();
        Ok(Some(blocks))
    }
}

fn within_planning_read_budget(plan: &PhysicalPlan) -> bool {
    if plan.is_distributed_plan() {
        return false;
    }
    let mut sources = Vec::new();
    plan.get_all_data_source(&mut sources);
    let (mut parts, mut rows, mut bytes) = (0usize, 0usize, 0usize);
    for (_, source) in &sources {
        if matches!(
            source.parts.kind,
            PartitionsShuffleKind::BroadcastCluster | PartitionsShuffleKind::BroadcastWarehouse
        ) {
            return false;
        }
        parts = parts.saturating_add(source.parts.len().max(source.statistics.partitions_scanned));
        rows = rows.saturating_add(source.statistics.read_rows);
        bytes = bytes.saturating_add(source.statistics.read_bytes);
    }
    parts <= MAX_PLANNING_READ_PARTITIONS
        && rows <= MAX_PLANNING_READ_ROWS
        && bytes <= MAX_PLANNING_READ_BYTES
}
