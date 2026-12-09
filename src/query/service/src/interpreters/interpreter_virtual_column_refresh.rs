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
use std::time::Duration;

use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableExt;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::types::UInt64Type;
use databend_common_pipeline::core::ExecutionInfo;
use databend_common_pipeline::core::always_callback;
use databend_common_sql::executor::physical_plans::FragmentKind;
use databend_common_sql::executor::physical_plans::MutationKind;
use databend_common_sql::plans::RefreshVirtualColumnPlan;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::PlannedVirtualColumnRefresh;
use databend_common_storages_fuse::operations::plan_refresh_virtual_column;
use log::info;
use log::warn;

use crate::interpreters::Interpreter;
use crate::physical_plans::CommitSink;
use crate::physical_plans::CommitType;
use crate::physical_plans::Exchange;
use crate::physical_plans::PhysicalPlan;
use crate::physical_plans::PhysicalPlanMeta;
use crate::physical_plans::SidecarRefreshSource;
use crate::pipelines::PipelineBuildResult;
use crate::pipelines::executor::ExecutorSettings;
use crate::pipelines::executor::PipelineCompleteExecutor;
use crate::schedulers::build_query_pipeline_without_render_result_set;
use crate::sessions::QueryContext;
use crate::sessions::TableContextCluster;
use crate::sessions::TableContextQueryState;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTableAccess;
use crate::sessions::TableContextTableManagement;

/// Commit in bounded segment-aligned rounds on large tables so progress is
/// checkpointed incrementally and memory stays strictly bounded.
const MAX_BLOCKS_PER_REFRESH_ROUND: usize = 4_000;
const MAX_REFRESH_CONFLICT_RETRIES: usize = 5;

pub struct RefreshVirtualColumnInterpreter {
    ctx: Arc<QueryContext>,
    plan: RefreshVirtualColumnPlan,
}

impl RefreshVirtualColumnInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: RefreshVirtualColumnPlan) -> Result<Self> {
        Ok(RefreshVirtualColumnInterpreter { ctx, plan })
    }

    fn build_physical_plan(
        &self,
        fuse_table: &FuseTable,
        planned: PlannedVirtualColumnRefresh,
    ) -> Result<PhysicalPlan> {
        let PlannedVirtualColumnRefresh {
            snapshot,
            parts,
            segment_layouts,
            presampled_blocks,
            ..
        } = planned;

        let table_info = fuse_table.get_table_info().clone();
        let table_meta_timestamps = self
            .ctx
            .get_table_meta_timestamps(fuse_table, Some(snapshot.clone()))?;

        let is_distributed = !self.ctx.get_cluster().is_empty() && parts.len() > 1;

        let mut root = PhysicalPlan::new(SidecarRefreshSource {
            meta: PhysicalPlanMeta::new("SidecarRefreshSource"),
            parts,
            table_info: table_info.clone(),
            segment_layouts,
            presampled_blocks,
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
            snapshot: Some(snapshot),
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
            let mut total_applied_blocks = 0u64;
            let mut refreshed_locations: HashSet<String> = HashSet::new();
            let mut conflict_retries = 0usize;
            let round_budget = self
                .plan
                .limit
                .is_none()
                .then_some(MAX_BLOCKS_PER_REFRESH_ROUND);

            loop {
                self.ctx
                    .check_aborting()
                    .map_err(|e| e.with_context("failed to execute"))?;
                self.ctx.evict_table_from_cache(
                    &self.plan.catalog,
                    &self.plan.database,
                    &self.plan.table,
                )?;
                let table = self
                    .ctx
                    .get_table(&self.plan.catalog, &self.plan.database, &self.plan.table)
                    .await?;
                table.check_mutable()?;
                let fuse_table = FuseTable::try_from_table(table.as_ref())?;

                let Some(planned) = plan_refresh_virtual_column(
                    self.ctx.clone(),
                    fuse_table,
                    self.plan.limit,
                    self.plan.overwrite,
                    self.plan.selection.clone(),
                    round_budget,
                    &refreshed_locations,
                )
                .await?
                else {
                    break;
                };

                let round_blocks = planned.parts.len() as u64;
                let has_more = planned.has_more;
                let planned_locations = planned.planned_block_locations.clone();
                let physical_plan = self.build_physical_plan(fuse_table, planned)?;

                let mut build_res =
                    build_query_pipeline_without_render_result_set(&self.ctx, &physical_plan)
                        .await?;
                {
                    let ctx = self.ctx.clone();
                    let catalog = self.plan.catalog.clone();
                    let database = self.plan.database.clone();
                    let table_name = self.plan.table.clone();
                    build_res.main_pipeline.set_on_finished(always_callback(
                        move |info: &ExecutionInfo| {
                            ctx.evict_table_from_cache(&catalog, &database, &table_name)?;
                            match &info.res {
                                Ok(_) => Ok(()),
                                Err(err) => Err(err.clone()),
                            }
                        },
                    ));
                }

                let max_threads = self.ctx.get_settings().get_max_threads()? as usize;
                build_res.set_max_threads(max_threads);
                let executor_settings = ExecutorSettings::try_create(self.ctx.clone())?;
                let mut pipelines = build_res.sources_pipelines;
                pipelines.push(build_res.main_pipeline);

                let complete_executor =
                    PipelineCompleteExecutor::from_pipelines(pipelines, executor_settings)?;
                self.ctx.set_executor(complete_executor.get_inner())?;
                let exec_res = complete_executor.execute().await;
                drop(complete_executor);

                match exec_res {
                    Ok(()) => {
                        conflict_retries = 0;
                        total_applied_blocks += round_blocks;
                        if self.plan.overwrite {
                            refreshed_locations.extend(planned_locations);
                        }
                        info!(
                            "Committed virtual column refresh round: round_blocks={}, total_applied_blocks={}",
                            round_blocks, total_applied_blocks
                        );
                        if !has_more || self.plan.limit.is_some() {
                            break;
                        }
                    }
                    Err(err)
                        if conflict_retries < MAX_REFRESH_CONFLICT_RETRIES
                            && matches!(
                                err.code(),
                                ErrorCode::LEASE_EXPIRED
                                    | ErrorCode::TABLE_ALREADY_LOCKED
                                    | ErrorCode::TABLE_VERSION_MISMATCHED
                                    | ErrorCode::UNRESOLVABLE_CONFLICT
                            ) =>
                    {
                        conflict_retries += 1;
                        warn!(
                            "Virtual column refresh round hit retryable conflict (attempt {}/{}): {:?}",
                            conflict_retries, MAX_REFRESH_CONFLICT_RETRIES, err
                        );
                        tokio::time::sleep(Duration::from_millis(20 * conflict_retries as u64))
                            .await;
                    }
                    Err(err) => return Err(err),
                }
            }

            let result_block = DataBlock::new_from_columns(vec![UInt64Type::from_data(vec![
                total_applied_blocks,
            ])]);
            PipelineBuildResult::from_blocks(vec![result_block])
        })
    }
}
