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

use databend_common_ast::ast;
use databend_common_catalog::plan::Filters;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableExt;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::types::UInt64Type;
use databend_common_functions::local_fn;
use databend_common_license::license::Feature::ComputedColumn;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_sql::NameResolutionContext;
use databend_common_sql::TypeChecker;
use databend_common_sql::bind_table;
use databend_common_sql::executor::cast_expr_to_non_null_boolean;
use databend_common_sql::plans::RefreshSelection;
use databend_common_sql::plans::RefreshStoredColumnPlan;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::plan_refresh_stored_column;

use crate::interpreters::Interpreter;
use crate::physical_plans::RefreshKind;
use crate::physical_plans::build_refresh_physical_plan;
use crate::pipelines::PipelineBuildResult;
use crate::schedulers::build_query_pipeline_without_render_result_set;
use crate::sessions::QueryContext;
use crate::sessions::TableContextLicense;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTableAccess;

pub struct RefreshStoredColumnInterpreter {
    ctx: Arc<QueryContext>,
    plan: RefreshStoredColumnPlan,
}

impl RefreshStoredColumnInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: RefreshStoredColumnPlan) -> Result<Self> {
        Ok(Self { ctx, plan })
    }

    fn bind_selection(&self, table: &Arc<dyn Table>, expr: &ast::Expr) -> Result<PushDownInfo> {
        let settings = self.ctx.get_settings();
        let (mut bind_context, metadata) = bind_table(table.clone())?;
        let name_resolution_ctx = NameResolutionContext::try_from(settings.as_ref())?;
        let mut type_checker = TypeChecker::try_create(
            &mut bind_context,
            self.ctx.clone(),
            &name_resolution_ctx,
            metadata,
            &[],
            true,
        )?;
        let (scalar, _) = *type_checker.resolve(expr)?;
        let filter =
            cast_expr_to_non_null_boolean(scalar.as_expr_with(&|col| col.column_name.clone())?)?;
        let inverted_filter = local_fn!("not").call(vec![filter.clone()])?;
        Ok(PushDownInfo {
            filters: Some(Filters {
                filter: filter.as_remote_expr(),
                inverted_filter: inverted_filter.as_remote_expr(),
            }),
            ..PushDownInfo::default()
        })
    }
}

#[async_trait::async_trait]
impl Interpreter for RefreshStoredColumnInterpreter {
    fn name(&self) -> &str {
        "RefreshStoredColumnInterpreter"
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
            LicenseManagerSwitch::instance()
                .check_enterprise_enabled(self.ctx.get_license_key(), ComputedColumn)?;

            let table = self
                .ctx
                .get_table(&self.plan.catalog, &self.plan.database, &self.plan.table)
                .await?;
            table.check_mutable()?;
            let fuse_table = FuseTable::try_from_table(table.as_ref())?;

            // Treat `WHERE block_location = '...'` / `segment_location = '...'` as a physical
            // location filter unless the target table actually has a column with that name.
            let schema = table.schema();
            let location_selection = self.plan.location_selection.as_ref().and_then(|sel| {
                let col_name = match sel {
                    RefreshSelection::BlockLocation(_) => "block_location",
                    RefreshSelection::SegmentLocation(_) => "segment_location",
                };
                schema
                    .column_with_name(col_name)
                    .is_none()
                    .then(|| sel.clone())
            });
            let push_down = if location_selection.is_some() {
                None
            } else if let Some(expr) = &self.plan.selection {
                Some(self.bind_selection(&table, expr)?)
            } else {
                None
            };

            let Some(planned) = plan_refresh_stored_column(
                self.ctx.clone(),
                fuse_table,
                &self.plan.columns,
                push_down,
                location_selection,
                self.plan.limit,
                self.plan.overwrite,
            )
            .await?
            else {
                let result_block =
                    DataBlock::new_from_columns(vec![UInt64Type::from_data(vec![0])]);
                return PipelineBuildResult::from_blocks(vec![result_block]);
            };

            let refreshed_blocks = planned.parts.len() as u64;
            let physical_plan = build_refresh_physical_plan(
                &self.ctx,
                fuse_table,
                planned.snapshot,
                planned.parts,
                RefreshKind::StoredColumn {
                    table_meta_timestamps: planned.table_meta_timestamps,
                },
                vec![],
                planned.expected_stored_columns,
                planned.table_meta_timestamps,
            )?;
            let commit_res =
                build_query_pipeline_without_render_result_set(&self.ctx, &physical_plan).await?;

            let result_block =
                DataBlock::new_from_columns(vec![UInt64Type::from_data(vec![refreshed_blocks])]);
            if commit_res.main_pipeline.is_empty() {
                return PipelineBuildResult::from_blocks(vec![result_block]);
            }

            let mut result_res = PipelineBuildResult::from_blocks(vec![result_block])?;
            result_res
                .sources_pipelines
                .extend(commit_res.sources_pipelines);
            result_res.sources_pipelines.push(commit_res.main_pipeline);
            Ok(result_res)
        })
    }
}
