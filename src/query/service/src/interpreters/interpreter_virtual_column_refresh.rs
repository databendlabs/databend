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
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableExt;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::types::UInt64Type;
use databend_common_sql::executor::physical_plans::FragmentKind;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_sql::plans::RefreshVirtualColumnPlan;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::PlannedVirtualColumnRefresh;
use databend_common_storages_fuse::operations::plan_refresh_virtual_column;

use crate::interpreters::Interpreter;
use crate::interpreters::common::check_expected_table_id;
use crate::physical_plans::CommitSink;
use crate::physical_plans::CommitType;
use crate::physical_plans::Exchange;
use crate::physical_plans::PhysicalPlan;
use crate::physical_plans::PhysicalPlanMeta;
use crate::physical_plans::RefreshSource;
use crate::pipelines::PipelineBuildResult;
use crate::schedulers::build_query_pipeline_without_render_result_set;
use crate::sessions::QueryContext;
use crate::sessions::TableContextCluster;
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

    fn build_physical_plan(
        &self,
        fuse_table: &FuseTable,
        planned: PlannedVirtualColumnRefresh,
    ) -> Result<PhysicalPlan> {
        let table_info = fuse_table.get_table_info().clone();
        let table_meta_timestamps = self
            .ctx
            .get_table_meta_timestamps(fuse_table, Some(planned.snapshot.clone()))?;
        let is_distributed = !self.ctx.get_cluster().is_empty() && planned.parts.len() > 1;

        let mut root = PhysicalPlan::new(RefreshSource {
            meta: PhysicalPlanMeta::new("RefreshSource"),
            parts: planned.parts,
            table_info: table_info.clone(),
            segment_layouts: planned.segment_layouts,
            presampled_blocks: planned.presampled_blocks,
        });
        if is_distributed {
            root = PhysicalPlan::new(Exchange {
                input: root,
                kind: FragmentKind::Merge,
                keys: vec![],
                allow_adjust_parallelism: true,
                ignore_exchange: false,
                meta: PhysicalPlanMeta::new("Exchange"),
            });
        }
        let mut commit_plan = PhysicalPlan::new(CommitSink {
            input: root,
            table_info,
            snapshot: Some(planned.snapshot),
            commit_type: CommitType::Mutation {
                kind: MutationKind::Refresh,
                merge_meta: false,
            },
            update_stream_meta: vec![],
            recluster_info: None,
            table_meta_timestamps,
            meta: PhysicalPlanMeta::new("CommitSink"),
            expected_ttl: None,
        });
        commit_plan.adjust_plan_id(&mut 0);
        Ok(commit_plan)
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
            let physical_plan = self.build_physical_plan(fuse_table, planned)?;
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
