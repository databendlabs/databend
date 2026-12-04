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

use std::collections::HashSet;
use std::sync::Arc;

use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::table::TableExt;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_api::MaterializedViewApi;
use databend_common_meta_app::schema::SwapTableReq;
use databend_common_meta_app::schema::TableNameIdent;
use databend_common_sql::plans::SwapTablePlan;
use databend_common_users::UserApiProvider;

use crate::interpreters::Interpreter;
use crate::interpreters::common::MVSourceChange;
use crate::interpreters::common::update_materialized_view_validity;
use crate::pipelines::PipelineBuildResult;
use crate::sessions::QueryContext;
use crate::sessions::TableContextTableAccess;

pub struct SwapTableInterpreter {
    ctx: Arc<QueryContext>,
    plan: SwapTablePlan,
}

impl SwapTableInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: SwapTablePlan) -> Result<Self> {
        Ok(SwapTableInterpreter { ctx, plan })
    }
}

#[async_trait::async_trait]
impl Interpreter for SwapTableInterpreter {
    fn name(&self) -> &str {
        "SwapTableInterpreter"
    }

    fn is_ddl(&self) -> bool {
        true
    }

    #[async_backtrace::framed]
    fn execute2(&self) -> futures::future::BoxFuture<'_, Result<PipelineBuildResult>> {
        Box::pin(async move {
            let catalog = self.ctx.get_catalog(&self.plan.catalog).await?;
            let tenant = self.plan.tenant.clone();
            let db_name = self.plan.database.clone();
            let table_name = self.plan.table.clone();
            let target_table_name = self.plan.target_table.clone();
            let origin_table = catalog.get_table(&tenant, &db_name, &table_name).await?;
            let target_table = catalog
                .get_table(&tenant, &db_name, &target_table_name)
                .await?;
            if origin_table.is_temp() || target_table.is_temp() {
                return Err(ErrorCode::AlterTableError("Can not swap temp table"));
            }
            origin_table.check_mutable()?;
            target_table.check_mutable()?;
            let is_mv_source = !catalog.is_external();
            // Listed before the swap: an MV created after it binds to the swapped table.
            let mut mv_ids = HashSet::new();
            if is_mv_source {
                let client = UserApiProvider::instance().get_meta_store_client();
                for table in [&origin_table, &target_table] {
                    if let Ok(mvs) = client
                        .list_mvs_by_source_table_id(&self.ctx.get_tenant(), table.get_id())
                        .await
                    {
                        mv_ids.extend(mvs.into_iter().map(|mv| mv.mv_id));
                    }
                }
            }
            catalog
                .swap_table(SwapTableReq {
                    if_exists: self.plan.if_exists,
                    origin_table: TableNameIdent {
                        tenant: self.plan.tenant.clone(),
                        db_name: self.plan.database.clone(),
                        table_name: self.plan.table.clone(),
                    },
                    target_table_name: self.plan.target_table.clone(),
                })
                .await?;
            // A swap puts each table under the other's name: the MVs of both are final invalid.
            // SWAP IF EXISTS returns Ok without swapping when a name is gone, and a concurrent
            // rename may swap other tables: mark only if these two now have each other's name.
            if !mv_ids.is_empty()
                && name_swapped(catalog.as_ref(), origin_table.get_id(), &target_table_name).await
                && name_swapped(catalog.as_ref(), target_table.get_id(), &table_name).await
            {
                for table in [&origin_table, &target_table] {
                    update_materialized_view_validity(
                        &self.ctx,
                        table.get_id(),
                        MVSourceChange::Swapped { mv_ids: &mv_ids },
                    )
                    .await;
                }
            }

            Ok(PipelineBuildResult::create())
        })
    }
}

async fn name_swapped(catalog: &dyn Catalog, table_id: u64, name: &str) -> bool {
    matches!(catalog.get_table_name_by_id(table_id).await, Ok(Some(current)) if current == name)
}
