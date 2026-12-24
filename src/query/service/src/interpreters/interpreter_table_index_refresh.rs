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

use databend_common_catalog::table::TableExt;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::types::UInt64Type;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_meta_app::schema::is_materialized_view_engine;
use databend_common_sql::plans::RefreshTableIndexPlan;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::plan_refresh_table_index;

use crate::interpreters::Interpreter;
use crate::interpreters::common::check_materialized_view_license;
use crate::interpreters::common::refresh_secondary_index;
use crate::physical_plans::RefreshCommitSpec;
use crate::physical_plans::RefreshKind;
use crate::physical_plans::build_refresh_physical_plan;
use crate::pipelines::PipelineBuildResult;
use crate::schedulers::build_query_pipeline_without_render_result_set;
use crate::sessions::QueryContext;
use crate::sessions::TableContextTableAccess;

pub struct RefreshTableIndexInterpreter {
    ctx: Arc<QueryContext>,
    plan: RefreshTableIndexPlan,
}

impl RefreshTableIndexInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: RefreshTableIndexPlan) -> Result<Self> {
        Ok(RefreshTableIndexInterpreter { ctx, plan })
    }
}

#[async_trait::async_trait]
impl Interpreter for RefreshTableIndexInterpreter {
    fn name(&self) -> &str {
        "RefreshTableIndexInterpreter"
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
            let table = self
                .ctx
                .get_table(&self.plan.catalog, &self.plan.database, &self.plan.table)
                .await?;
            let expected_type = TableIndexType::from(self.plan.index_type);
            if expected_type == TableIndexType::Secondary
                && is_materialized_view_engine(table.engine())
            {
                check_materialized_view_license(&self.ctx, table.engine())?;
                table.check_mutable_for_maintenance()?;
            } else {
                table.check_mutable()?;
            }

            let index_name = self.plan.index_name.clone();
            let table_meta = &table.get_table_info().meta;
            let Some(index) = table_meta.indexes.get(&index_name) else {
                return Err(ErrorCode::RefreshIndexError(format!(
                    "{} index {} does not exist",
                    self.plan.index_type, index_name
                )));
            };
            if index.index_type != expected_type {
                return Err(ErrorCode::RefreshIndexError(format!(
                    "Index {index_name} is not a {expected_type} index"
                )));
            }
            if expected_type == TableIndexType::Secondary {
                let refreshed_blocks =
                    refresh_secondary_index(&self.ctx, table.clone(), &index_name).await?;
                let result_block = DataBlock::new_from_columns(vec![UInt64Type::from_data(vec![
                    refreshed_blocks,
                ])]);
                return PipelineBuildResult::from_blocks(vec![result_block]);
            }
            let table_schema = &table_meta.schema;
            let valid_columns = index
                .column_ids
                .iter()
                .all(|col_id| table_schema.fields.iter().any(|f| f.column_id() == *col_id));
            if !valid_columns {
                return Err(ErrorCode::RefreshIndexError(format!(
                    "{} index {} is invalid",
                    self.plan.index_type, index_name
                )));
            }

            let fuse_table = FuseTable::try_from_table(table.as_ref())?;
            let Some(planned) = plan_refresh_table_index(
                fuse_table,
                self.ctx.clone(),
                &[index_name],
                self.plan.segment_locs.clone(),
                self.plan.limit,
            )
            .await?
            else {
                let result_block =
                    DataBlock::new_from_columns(vec![UInt64Type::from_data(vec![0])]);
                return PipelineBuildResult::from_blocks(vec![result_block]);
            };

            let refreshed_blocks = planned.parts.len() as u64;
            let active_names = planned.indexes.iter().map(|idx| idx.name.clone()).collect();
            let physical_plan = build_refresh_physical_plan(
                &self.ctx,
                fuse_table,
                planned.snapshot,
                planned.parts,
                RefreshKind::TableIndex {
                    index_names: active_names,
                    table_meta_timestamps: planned.table_meta_timestamps,
                },
                RefreshCommitSpec {
                    expected_indexes: planned.indexes,
                    ..Default::default()
                },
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
