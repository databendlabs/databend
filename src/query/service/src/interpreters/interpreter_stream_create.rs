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
use databend_common_sql::plans::CreateStreamPlan;
use databend_enterprise_stream_handler::get_stream_handler;

use crate::interpreters::Interpreter;
use crate::interpreters::common::grant_table_ownership;
use crate::pipelines::PipelineBuildResult;
use crate::sessions::QueryContext;
use crate::sessions::TableContextLicense;
use crate::sessions::TableContextTableAccess;

pub struct CreateStreamInterpreter {
    ctx: Arc<QueryContext>,
    plan: CreateStreamPlan,
}

impl CreateStreamInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: CreateStreamPlan) -> Result<Self> {
        Ok(CreateStreamInterpreter { ctx, plan })
    }
}

#[async_trait::async_trait]
impl Interpreter for CreateStreamInterpreter {
    fn name(&self) -> &str {
        "CreateStreamInterpreter"
    }

    fn is_ddl(&self) -> bool {
        true
    }

    #[async_backtrace::framed]
    fn execute2(&self) -> futures::future::BoxFuture<'_, Result<PipelineBuildResult>> {
        Box::pin(async move {
            LicenseManagerSwitch::instance()
                .check_enterprise_enabled(self.ctx.get_license_key(), Feature::Stream)?;

            // This query binds one table per name: the access check saw this same source.
            let plan = &self.plan;
            let source = self
                .ctx
                .get_table(&plan.catalog, &plan.table_database, &plan.table_name)
                .await?;
            let source_database_id = self
                .ctx
                .get_resolved_database_id(&plan.catalog, &plan.table_database);
            let handler = get_stream_handler();
            let reply = handler
                .do_create_stream(self.ctx.clone(), plan, source, source_database_id)
                .await?;
            // CREATE OR REPLACE drops the ownership of the replaced stream with it.
            if reply.new_table || plan.create_option.is_overriding() {
                grant_table_ownership(&self.ctx, &plan.catalog, reply.db_id, reply.table_id)
                    .await?;
            }

            Ok(PipelineBuildResult::create())
        })
    }
}
