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

use databend_common_exception::Result;

use crate::physical_plans::PhysicalPlan;
use crate::physical_plans::build_broadcast_plans;
use crate::pipelines::PipelineBuildResult;
use crate::pipelines::PipelineBuilder;
use crate::pipelines::attach_runtime_filter_logger;
use crate::schedulers::Fragmenter;
use crate::schedulers::QueryFragmentsActions;
use crate::sessions::QueryContext;
use crate::sessions::TableContextCluster;
use crate::sessions::TableContextSettings;
use crate::sql::ColumnBinding;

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
