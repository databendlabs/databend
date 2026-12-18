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
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::types::UInt64Type;
use databend_common_sql::plans::RefreshSelection;
use databend_common_sql::plans::RefreshStoredColumnPlan;
use databend_common_sql::plans::RefreshVirtualColumnPlan;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::plan_refresh_stored_column;
use databend_common_storages_fuse::operations::plan_refresh_virtual_column;

use crate::interpreters::Interpreter;
use crate::interpreters::common::check_expected_table_id;
use crate::physical_plans::RefreshKind;
use crate::physical_plans::build_refresh_physical_plan;
use crate::pipelines::PipelineBuildResult;
use crate::schedulers::build_query_pipeline_without_render_result_set;
use crate::sessions::QueryContext;
use crate::sessions::TableContextLicense;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTableAccess;
use crate::sessions::TableContextTableManagement;

pub struct RefreshVirtualColumnInterpreter {
    ctx: Arc<QueryContext>,
    plan: RefreshVirtualColumnPlan,
}

impl RefreshVirtualColumnInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: RefreshVirtualColumnPlan) -> Result<Self> {
        Ok(Self { ctx, plan })
    }
}

#[async_trait::async_trait]
impl Interpreter for RefreshVirtualColumnInterpreter {
    fn name(&self) -> &str {
        "RefreshVirtualColumnInterpreter"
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
            let mut table = self
                .ctx
                .get_table(&self.plan.catalog, &self.plan.database, &self.plan.table)
                .await?;
            table.check_mutable()?;
            let _ = FuseTable::try_from_table(table.as_ref())?;
            let is_temp = table.is_temp();
            let expected_table_id = table.get_id();

            // Pin the maintenance target by table ID and hold its lock from before
            // planning/sidecar uploads through snapshot commit so concurrent vacuum
            // cannot sweep newly uploaded `_vb_v2` files and concurrent rename/replace
            // cannot redirect refresh to an unlocked table.
            let mut lock_guard = None;
            if !is_temp {
                drop(table);
                lock_guard = self
                    .ctx
                    .clone()
                    .acquire_table_lock_by_id(
                        &self.plan.catalog,
                        expected_table_id,
                        &LockTableOption::LockWithRetry,
                    )
                    .await?;
                self.ctx.evict_table_from_cache(
                    &self.plan.catalog,
                    &self.plan.database,
                    &self.plan.table,
                )?;
                table = self
                    .ctx
                    .get_table(&self.plan.catalog, &self.plan.database, &self.plan.table)
                    .await?;
                check_expected_table_id(table.get_id(), Some(expected_table_id))?;
                table.check_mutable()?;
            }
            let fuse_table = FuseTable::try_from_table(table.as_ref())?;

            let Some(planned) = plan_refresh_virtual_column(
                self.ctx.clone(),
                fuse_table,
                self.plan.limit,
                self.plan.overwrite,
                self.plan.selection.clone(),
            )
            .await?
            else {
                let result_block =
                    DataBlock::new_from_columns(vec![UInt64Type::from_data(vec![0])]);
                return PipelineBuildResult::from_blocks(vec![result_block]);
            };

            let refreshed_blocks = planned.parts.len() as u64;
            let table_meta_timestamps = self
                .ctx
                .get_table_meta_timestamps(fuse_table, Some(planned.snapshot.clone()))?;
            let physical_plan = build_refresh_physical_plan(
                &self.ctx,
                fuse_table,
                planned.snapshot,
                planned.parts,
                RefreshKind::VirtualColumn {
                    segment_layouts: planned.segment_layouts,
                    presampled_blocks: planned.presampled_blocks,
                    table_meta_timestamps: Some(table_meta_timestamps),
                },
                vec![],
                vec![],
                table_meta_timestamps,
            )?;
            let mut commit_res =
                build_query_pipeline_without_render_result_set(&self.ctx, &physical_plan).await?;

            let result_block =
                DataBlock::new_from_columns(vec![UInt64Type::from_data(vec![refreshed_blocks])]);
            if commit_res.main_pipeline.is_empty() {
                return PipelineBuildResult::from_blocks(vec![result_block]);
            }
            commit_res.main_pipeline.add_lock_guard(lock_guard);

            let mut result_res = PipelineBuildResult::from_blocks(vec![result_block])?;
            result_res
                .sources_pipelines
                .extend(commit_res.sources_pipelines);
            result_res.sources_pipelines.push(commit_res.main_pipeline);
            Ok(result_res)
        })
    }
}

pub struct RefreshStoredColumnInterpreter {
    ctx: Arc<QueryContext>,
    plan: RefreshStoredColumnPlan,
}

impl RefreshStoredColumnInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: RefreshStoredColumnPlan) -> Result<Self> {
        Ok(Self { ctx, plan })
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
        Box::pin(run_refresh_stored_column(&self.ctx, &self.plan))
    }
}

async fn run_refresh_stored_column(
    ctx: &Arc<QueryContext>,
    p: &RefreshStoredColumnPlan,
) -> Result<PipelineBuildResult> {
    use databend_common_catalog::plan as cplan;
    use databend_common_license::license::Feature::ComputedColumn;
    use databend_common_license::license_manager::LicenseManagerSwitch;
    use databend_common_sql as sql;

    LicenseManagerSwitch::instance()
        .check_enterprise_enabled(ctx.get_license_key(), ComputedColumn)?;
    let table = ctx.get_table(&p.catalog, &p.database, &p.table).await?;
    table.check_mutable()?;
    let fuse = FuseTable::try_from_table(table.as_ref())?;

    let loc_sel = p.location_selection.clone().filter(|sel| {
        let col = match sel {
            RefreshSelection::BlockLocation(_) => "block_location",
            RefreshSelection::SegmentLocation(_) => "segment_location",
        };
        table.schema().column_with_name(col).is_none()
    });
    let push_down = if loc_sel.is_none()
        && let Some(expr) = &p.selection
    {
        let (mut bctx, meta) = sql::bind_table(table.clone())?;
        let nc = sql::NameResolutionContext::try_from(ctx.get_settings().as_ref())?;
        let mut tc = sql::TypeChecker::try_create(&mut bctx, ctx.clone(), &nc, meta, &[], true)?;
        let (scalar, _) = *tc.resolve(expr)?;
        let e = scalar.as_expr_with(&|c| c.column_name.clone())?;
        let f = sql::executor::cast_expr_to_non_null_boolean(e)?;
        let inv = databend_common_functions::local_fn!("not").call(vec![f.clone()])?;
        let filters = cplan::Filters {
            filter: f.as_remote_expr(),
            inverted_filter: inv.as_remote_expr(),
        };
        Some(cplan::PushDownInfo {
            filters: Some(filters),
            ..Default::default()
        })
    } else {
        None
    };

    let planned = plan_refresh_stored_column(
        ctx.clone(),
        fuse,
        &p.columns,
        push_down,
        loc_sel,
        p.limit,
        p.overwrite,
    )
    .await?;
    let n = planned.as_ref().map_or(0, |r| r.parts.len() as u64);
    let blk = DataBlock::new_from_columns(vec![UInt64Type::from_data(vec![n])]);
    let mut res = PipelineBuildResult::from_blocks(vec![blk])?;
    if let Some(r) = planned {
        let kind = RefreshKind::StoredColumn {
            table_meta_timestamps: r.table_meta_timestamps,
        };
        let plan = build_refresh_physical_plan(
            ctx,
            fuse,
            r.snapshot,
            r.parts,
            kind,
            vec![],
            r.expected_stored_columns,
            r.table_meta_timestamps,
        )?;
        let commit = build_query_pipeline_without_render_result_set(ctx, &plan).await?;
        if !commit.main_pipeline.is_empty() {
            res.sources_pipelines.extend(commit.sources_pipelines);
            res.sources_pipelines.push(commit.main_pipeline);
        }
    }
    Ok(res)
}
