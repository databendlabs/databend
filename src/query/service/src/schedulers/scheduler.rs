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
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_common_sql::BindContext;
use databend_common_sql::ColumnSet;
use databend_common_sql::DefinitionScope;
use databend_common_sql::IndexType;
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
use crate::sessions::TableContext;
use crate::sessions::TableContextCluster;
use crate::sessions::TableContextPartitionStats;
use crate::sessions::TableContextProgress;
use crate::sessions::TableContextQueryState;
use crate::sessions::TableContextRuntimeFilter;
use crate::sessions::TableContextSettings;
use crate::sql::ColumnBinding;
use crate::stream::PullingExecutorStream;

const MAX_SCALAR_SUBQUERY_PARTITIONS: usize = 16;
const MAX_SCALAR_SUBQUERY_ROWS: usize = 1_000_000;
const MAX_SCALAR_SUBQUERY_BYTES: usize = 64 * 1024 * 1024;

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

    async fn execute_scalar_subquery(
        &self,
        planned: PlannedQuery,
        metadata: MetadataRef,
        output_column: Symbol,
        source_tables: &[IndexType],
    ) -> Result<Option<Scalar>> {
        let sub_ctx = QueryContext::create_from(&self.ctx);

        // Enforce privilege checks scoped to the subquery's tables before reading storage.
        let rbac_plan = Plan::Query {
            s_expr: Box::new(QueryPlan::Planned(planned.clone())),
            metadata: metadata.read().subset_tables(source_tables),
            bind_context: Box::new(BindContext::new()),
            rewrite_kind: None,
            formatted_ast: None,
            ignore_result: false,
        };
        if Accessor::create(sub_ctx.clone())
            .check(&rbac_plan)
            .await
            .is_err()
        {
            return Ok(None);
        }

        {
            let meta = metadata.read();
            for &idx in source_tables {
                if let Some(table) = meta.tables().get(idx) {
                    sub_ctx.attach_table(
                        table.catalog(),
                        table.database(),
                        table.name(),
                        table.table(),
                    );
                }
            }
        }

        let prev_shas = sub_ctx.result_cache_state().partitions_shas();
        let prev_extras = sub_ctx.result_cache_state().cache_key_extras();
        let prev_cacheable = sub_ctx.result_cache_state().cacheable();
        let prev_total_scan = sub_ctx.get_total_scan_value();

        let rollback_all = |restore_scan: bool| {
            sub_ctx
                .result_cache_state()
                .replace_partitions_shas(prev_shas.clone());
            sub_ctx
                .result_cache_state()
                .replace_cache_key_extras(prev_extras.clone());
            sub_ctx.result_cache_state().set_cacheable(prev_cacheable);
            sub_ctx.clear_pruned_partitions_stats();
            if restore_scan {
                sub_ctx.set_total_scan_value(prev_total_scan.clone());
            }
        };

        let exec_metadata = Arc::new(RwLock::new(metadata.read().clone()));
        let mut builder = PhysicalPlanBuilder::new(exec_metadata, sub_ctx.clone(), false);
        let physical_plan = match builder
            .build_query(&planned, ColumnSet::from([output_column]))
            .await
        {
            Ok(plan) => plan,
            Err(_) => {
                rollback_all(true);
                if let Err(err) = sub_ctx.check_aborting() {
                    return Err(err.with_context("scalar subquery aborted"));
                }
                return Ok(None);
            }
        };

        // Always restore `partitions_shas`: folded source tables register their snapshot
        // invalidation key consistently via `DummyTableScan` on both plan-cache miss and hit.
        sub_ctx
            .result_cache_state()
            .replace_partitions_shas(prev_shas.clone());
        sub_ctx.clear_pruned_partitions_stats();

        if physical_plan.is_distributed_plan() {
            rollback_all(true);
            return Ok(None);
        }

        let mut sources = Vec::new();
        physical_plan.get_all_data_source(&mut sources);
        let (mut total_parts, mut total_rows, mut total_bytes) = (0usize, 0usize, 0usize);
        for (_, source) in &sources {
            total_parts = total_parts
                .saturating_add(source.parts.len().max(source.statistics.partitions_scanned));
            total_rows = total_rows.saturating_add(source.statistics.read_rows);
            total_bytes = total_bytes.saturating_add(source.statistics.read_bytes);
        }
        if total_parts > MAX_SCALAR_SUBQUERY_PARTITIONS
            || total_rows > MAX_SCALAR_SUBQUERY_ROWS
            || total_bytes > MAX_SCALAR_SUBQUERY_BYTES
        {
            rollback_all(true);
            return Ok(None);
        }

        let Ok(output_schema) = physical_plan.output_schema() else {
            rollback_all(true);
            return Ok(None);
        };
        let Ok(col_idx) = output_schema.index_of(&output_column.to_string()) else {
            rollback_all(true);
            return Ok(None);
        };

        let blocks = match ServiceQueryExecutor::new(sub_ctx.clone())
            .execute_query_with_physical_plan(&physical_plan)
            .await
        {
            Ok(blocks) => blocks,
            Err(_) => {
                rollback_all(false);
                if let Err(err) = sub_ctx.check_aborting() {
                    return Err(err.with_context("scalar subquery aborted"));
                }
                return Ok(None);
            }
        };

        match extract_single_scalar(&blocks, col_idx) {
            Some(scalar) => Ok(Some(scalar)),
            None => {
                rollback_all(false);
                Ok(None)
            }
        }
    }
}

fn extract_single_scalar(blocks: &[DataBlock], col_idx: usize) -> Option<Scalar> {
    let mut total_rows = 0usize;
    let mut first_non_empty: Option<&DataBlock> = None;
    for block in blocks {
        let rows = block.num_rows();
        if rows == 0 {
            continue;
        }
        total_rows += rows;
        if total_rows > 1 {
            return None;
        }
        first_non_empty = Some(block);
    }
    match first_non_empty {
        None => Some(Scalar::Null),
        Some(block) => block
            .columns()
            .get(col_idx)?
            .index(0)
            .map(|scalar| scalar.to_owned()),
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::BlockEntry;
    use databend_common_expression::Column;
    use databend_common_expression::DataBlock;
    use databend_common_expression::Scalar;
    use databend_common_expression::types::NumberScalar;
    use databend_common_expression::types::number::NumberColumn;

    use super::extract_single_scalar;

    fn i64_block(values: &[i64]) -> DataBlock {
        let col = Column::Number(NumberColumn::Int64(values.to_vec().into()));
        DataBlock::new(vec![BlockEntry::Column(col)], values.len())
    }

    #[test]
    fn test_extract_single_scalar() {
        assert_eq!(extract_single_scalar(&[], 0), Some(Scalar::Null));
        assert_eq!(
            extract_single_scalar(&[i64_block(&[])], 0),
            Some(Scalar::Null)
        );
        assert_eq!(
            extract_single_scalar(&[i64_block(&[]), i64_block(&[42])], 0),
            Some(Scalar::Number(NumberScalar::Int64(42)))
        );
        assert_eq!(extract_single_scalar(&[i64_block(&[1, 2])], 0), None);
        assert_eq!(
            extract_single_scalar(&[i64_block(&[1]), i64_block(&[2])], 0),
            None
        );
        assert_eq!(extract_single_scalar(&[i64_block(&[42])], 1), None);
    }
}
