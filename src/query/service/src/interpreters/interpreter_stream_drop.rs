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
use databend_common_license::license::Feature;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_sql::plans::DropStreamPlan;
use databend_enterprise_stream_handler::get_stream_handler;

use crate::interpreters::Interpreter;
use crate::interpreters::common::revoke_table_ownership;
use crate::pipelines::PipelineBuildResult;
use crate::sessions::QueryContext;
use crate::sessions::TableContextLicense;
use crate::sessions::TableContextTableAccess;

pub struct DropStreamInterpreter {
    ctx: Arc<QueryContext>,
    plan: DropStreamPlan,
}

impl DropStreamInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: DropStreamPlan) -> Result<Self> {
        Ok(DropStreamInterpreter { ctx, plan })
    }
}

#[async_trait::async_trait]
impl Interpreter for DropStreamInterpreter {
    fn name(&self) -> &str {
        "DropStreamInterpreter"
    }

    fn is_ddl(&self) -> bool {
        true
    }

    #[async_backtrace::framed]
    fn execute2(&self) -> futures::future::BoxFuture<'_, Result<PipelineBuildResult>> {
        Box::pin(async move {
            LicenseManagerSwitch::instance()
                .check_enterprise_enabled(self.ctx.get_license_key(), Feature::Stream)?;

            let plan = &self.plan;
            if let Some(stream) = get_stream_handler()
                .do_drop_stream(self.ctx.clone(), plan)
                .await?
            {
                revoke_table_ownership(
                    &self.ctx.get_tenant(),
                    &plan.catalog,
                    stream.db_id,
                    stream.table_id,
                )
                .await?;
            }

            Ok(PipelineBuildResult::create())
        })
    }
}
