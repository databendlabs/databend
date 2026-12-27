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

use databend_common_catalog::lock::LockTableOption;
use databend_common_catalog::table::TableExt;
use databend_common_exception::Result;
use databend_common_sql::plans::OptimizeCompactSegmentPlan;

use crate::interpreters::Interpreter;
use crate::interpreters::common::check_expected_table_id;
use crate::pipelines::PipelineBuildResult;
use crate::sessions::QueryContext;
use crate::sessions::TableContextTableAccess;

pub struct OptimizeCompactSegmentInterpreter {
    ctx: Arc<QueryContext>,
    plan: OptimizeCompactSegmentPlan,
}

impl OptimizeCompactSegmentInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: OptimizeCompactSegmentPlan) -> Result<Self> {
        Ok(OptimizeCompactSegmentInterpreter { ctx, plan })
    }
}

#[async_trait::async_trait]
impl Interpreter for OptimizeCompactSegmentInterpreter {
    fn name(&self) -> &str {
        "OptimizeCompactSegmentInterpreter"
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
            let lock_guard = self
                .ctx
                .clone()
                .acquire_table_lock(
                    &self.plan.catalog,
                    &self.plan.database,
                    &self.plan.table,
                    &LockTableOption::LockWithRetry,
                )
                .await?;

            let catalog = self.ctx.get_catalog(&self.plan.catalog).await?;
            let table = catalog
                .get_table(
                    &self.ctx.get_tenant(),
                    &self.plan.database,
                    &self.plan.table,
                )
                .await?;
            check_expected_table_id(table.get_id(), self.plan.expected_table_id)?;
            table.check_mutable_for_maintenance()?;

            let mut build_res = PipelineBuildResult::create();
            table
                .compact_segments(
                    self.ctx.clone(),
                    &mut build_res.main_pipeline,
                    self.plan.num_segment_limit,
                )
                .await?;

            if build_res.main_pipeline.is_empty() {
                drop(lock_guard);
            } else {
                build_res.main_pipeline.add_lock_guard(lock_guard);
            }
            Ok(build_res)
        })
    }
}
