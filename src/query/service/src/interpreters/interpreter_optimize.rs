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
use databend_common_sql::plans::OptimizePlan;

use crate::interpreters::Interpreter;
use crate::interpreters::InterpreterFactory;
use crate::interpreters::common::table_maintenance::execute_pipeline;
use crate::pipelines::PipelineBuildResult;
use crate::sessions::QueryContext;
use crate::sessions::TableContextCluster;
use crate::sessions::TableContextQueryState;
use crate::sessions::TableContextTableManagement;

/// Runs the stages of an `OPTIMIZE TABLE` in order. Each commits on its own, so that a
/// conflict or an abort of a later stage keeps what the earlier ones did.
pub struct OptimizeInterpreter {
    ctx: Arc<QueryContext>,
    plan: OptimizePlan,
}

impl OptimizeInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: OptimizePlan) -> Result<Self> {
        Ok(Self { ctx, plan })
    }

    /// Lets the next stage plan on the snapshot that the last one committed.
    fn start_next_stage(&self) -> Result<()> {
        let OptimizePlan {
            catalog,
            database,
            table,
            ..
        } = &self.plan;
        self.ctx.evict_table_from_cache(catalog, database, table)?;
        self.ctx.clear_table_meta_timestamps_cache();
        if !self.ctx.get_cluster().is_empty() {
            self.ctx.next_exchange_generation();
        }
        self.ctx
            .check_aborting()
            .map_err(|e| e.with_context("optimizing table"))
    }
}

#[async_trait::async_trait]
impl Interpreter for OptimizeInterpreter {
    fn name(&self) -> &str {
        "OptimizeInterpreter"
    }

    fn is_maintenance(&self) -> bool {
        true
    }

    fn is_ddl(&self) -> bool {
        true
    }

    #[async_backtrace::framed]
    fn execute2(&self) -> futures::future::BoxFuture<'_, Result<PipelineBuildResult>> {
        Box::pin(async move {
            // The statement was authorized for all stages before the first one runs.
            let mut last = PipelineBuildResult::create();
            for stage in &self.plan.stages {
                if !last.main_pipeline.is_empty() {
                    execute_pipeline(&self.ctx, last).await?;
                }
                self.start_next_stage()?;
                last = InterpreterFactory::get_inner(self.ctx.clone(), stage)?
                    .execute2()
                    .await?;
            }
            Ok(last)
        })
    }
}
