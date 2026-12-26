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

//! Unified `REFRESH` interpreter, filter resolver, Cost-DRR DAG scheduler, and live telemetry.

mod filter;
mod scheduler;
mod telemetry;

use std::sync::Arc;

use databend_common_exception::Result;
use databend_common_metrics::storage::metrics_dec_refresh_active_jobs;
use databend_common_metrics::storage::metrics_inc_refresh_active_jobs;
use databend_common_sql::plans::RefreshPlan;
pub(crate) use filter::is_pure_location_refresh_selection;
pub(crate) use filter::validate_refresh_data_predicate;

use crate::interpreters::Interpreter;
use crate::pipelines::PipelineBuildResult;
use crate::sessions::QueryContext;

struct ActiveRefreshJobGuard;

impl ActiveRefreshJobGuard {
    fn acquire() -> Self {
        metrics_inc_refresh_active_jobs();
        Self
    }
}

impl Drop for ActiveRefreshJobGuard {
    fn drop(&mut self) {
        metrics_dec_refresh_active_jobs();
    }
}

pub struct RefreshInterpreter {
    ctx: Arc<QueryContext>,
    plan: RefreshPlan,
}

impl RefreshInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: RefreshPlan) -> Result<Self> {
        Ok(Self { ctx, plan })
    }
}

#[async_trait::async_trait]
impl Interpreter for RefreshInterpreter {
    fn name(&self) -> &str {
        "RefreshInterpreter"
    }

    fn is_maintenance(&self) -> bool {
        true
    }

    fn is_ddl(&self) -> bool {
        false
    }

    #[async_backtrace::framed]
    fn execute2(&self) -> futures::future::BoxFuture<'_, Result<PipelineBuildResult>> {
        Box::pin(async move {
            let _job_guard = ActiveRefreshJobGuard::acquire();
            scheduler::execute_refresh(&self.ctx, &self.plan).await
        })
    }
}
