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
use databend_common_license::license::Feature::Vacuum;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_meta_app::schema::CatalogType;
use databend_common_sql::plans::VacuumTablePlan;

use crate::interpreters::Interpreter;
use crate::pipelines::PipelineBuildResult;
use crate::sessions::QueryContext;
use crate::sessions::TableContext;
use crate::sessions::TableContextLicense;
use crate::sessions::TableContextTableAccess;
use crate::table_functions::fuse_vacuum2::vacuum_table;

pub struct VacuumTableInterpreter {
    ctx: Arc<QueryContext>,
    plan: VacuumTablePlan,
}

impl VacuumTableInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: VacuumTablePlan) -> Result<Self> {
        Ok(VacuumTableInterpreter { ctx, plan })
    }
}

#[async_trait::async_trait]
impl Interpreter for VacuumTableInterpreter {
    fn name(&self) -> &str {
        "VacuumTableInterpreter"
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
            let catalog = self.ctx.get_catalog(&self.plan.catalog).await?;
            if catalog.info().catalog_type() == CatalogType::Iceberg {
                let table = self
                    .ctx
                    .get_table(&self.plan.catalog, &self.plan.database, &self.plan.table)
                    .await?;
                let iceberg_table =
                    databend_common_storages_iceberg::IcebergTable::try_from_table(table.as_ref())?;
                iceberg_table.expire_snapshots_and_purge().await?;
                return Ok(PipelineBuildResult::create());
            }

            LicenseManagerSwitch::instance()
                .check_enterprise_enabled(self.ctx.get_license_key(), Vacuum)?;

            let table_ctx: Arc<dyn TableContext> = self.ctx.clone();
            vacuum_table(
                &table_ctx,
                catalog.as_ref(),
                &self.plan.database,
                &self.plan.table,
                false,
            )
            .await?;

            Ok(PipelineBuildResult::create())
        })
    }
}
