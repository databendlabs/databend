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

mod scalar_subquery;

use std::sync::Arc;

use async_trait::async_trait;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_common_sql::DefinitionScope;
use databend_common_sql::IndexType;
use databend_common_sql::MetadataRef;
use databend_common_sql::Planner;
use databend_common_sql::Symbol;
use databend_common_sql::optimizer::ir::PlannedQuery;
use databend_common_sql::planner::QueryExecutor;
use futures_util::TryStreamExt;

use crate::interpreters::InterpreterFactory;
use crate::interpreters::common::QueryFinishHooks;
use crate::interpreters::query_executor::scalar_subquery::eval_scalar_subquery;
use crate::physical_plans::PhysicalPlan;
use crate::pipelines::executor::ExecutorSettings;
use crate::pipelines::executor::PipelinePullingExecutor;
use crate::schedulers::build_query_pipeline_without_render_result_set;
use crate::sessions::QueryContext;
use crate::sessions::TableContextRuntimeFilter;
use crate::stream::PullingExecutorStream;

pub struct ServiceQueryExecutor {
    ctx: Arc<QueryContext>,
}

impl ServiceQueryExecutor {
    pub fn new(ctx: Arc<QueryContext>) -> Self {
        Self { ctx }
    }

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

    async fn execute_scalar_subquery(
        &self,
        planned: PlannedQuery,
        metadata: MetadataRef,
        output_column: Symbol,
        source_tables: &[IndexType],
    ) -> Result<Option<Scalar>> {
        eval_scalar_subquery(&self.ctx, planned, metadata, output_column, source_tables).await
    }
}
