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

use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContextCluster;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_exception::StackTrace;
use databend_common_expression::TableSchemaRef;
use databend_common_meta_app::schema::TableInfo;
use databend_common_pipeline::core::ExecutionInfo;
use databend_common_sql::Planner;
use databend_common_sql::RewriteItem;
use databend_common_sql::plans::Plan;
use databend_common_storages_fuse::FuseTable;
use databend_storages_common_table_meta::meta::SnapshotId;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;

use crate::clusters::ClusterHelper;
use crate::interpreters::build_insert_select_physical_plan;
use crate::physical_plans::PhysicalPlan;
use crate::physical_plans::PhysicalPlanBuilder;
use crate::pipelines::PipelineBuildResult;
use crate::schedulers::build_query_pipeline_without_render_result_set;
use crate::sessions::QueryContext;
use crate::sessions::TableContextSettings;

/// Build the pipeline that rewrites `source`, a table of `database`, into the schema of
/// `table_info` and commits it as an overwrite of the base snapshot `prev_snapshot_id`.
pub(crate) async fn build_table_rewrite_pipeline(
    ctx: Arc<QueryContext>,
    source: Arc<dyn Table>,
    database: &str,
    items: Vec<RewriteItem>,
    table_info: TableInfo,
    new_schema: TableSchemaRef,
    prev_snapshot_id: Option<SnapshotId>,
    table_meta_timestamps: TableMetaTimestamps,
) -> Result<PipelineBuildResult> {
    let source_info = source.get_table_info();
    let hides_rows = source_info.meta.row_access_policy_columns_ids.is_some();
    let source_desc = source_info.desc.clone();
    let (mut insert_plan, new_table) = build_table_rewrite_physical_plan(
        ctx.clone(),
        source,
        database,
        items,
        table_info,
        new_schema,
        table_meta_timestamps,
    )
    .await?;

    let mut index = 0;
    insert_plan.adjust_plan_id(&mut index);
    let mut build_res = build_query_pipeline_without_render_result_set(&ctx, &insert_plan).await?;

    // commit new meta schema and snapshots
    new_table.commit_insertion(
        ctx.clone(),
        &mut build_res.main_pipeline,
        None,
        vec![],
        true,
        prev_snapshot_id,
        table_meta_timestamps,
    )?;

    if hides_rows {
        // The rewrite reads the rows a row access policy hides from this user. A failure,
        // e.g. of a cast, could quote their values: keep only the error code. Set last
        // because a failed callback skips the callbacks after it; the query log, an
        // always callback, records the replaced error.
        // TODO(zhyass): everyone gets the replaced error, also a role that may see every
        // row, such as the owner of the row access policy. Only the server log keeps the
        // cause. Return the cause to such roles, and show it in the query log only to them.
        build_res
            .main_pipeline
            .set_on_finished(move |info: &ExecutionInfo| match &info.res {
                Ok(()) => Ok(()),
                Err(cause) => Err(ErrorCode::create(
                    cause.code(),
                    cause.name(),
                    format!(
                        "Rewriting table {source_desc} failed. The cause is hidden because the table has a row access policy"
                    ),
                    String::new(),
                    None,
                    StackTrace::no_capture(),
                )),
            });
    }

    Ok(build_res)
}

/// Build the physical plan that rewrites a Fuse table with `new_schema`.
///
/// Reuses the INSERT SELECT plan builder: with a top Merge exchange, the schema
/// conversion and block writes are pushed down to every node, and only the
/// writer metas are merged back to the coordinator for the commit.
pub async fn build_table_rewrite_physical_plan(
    ctx: Arc<QueryContext>,
    source: Arc<dyn Table>,
    database: &str,
    items: Vec<RewriteItem>,
    table_info: TableInfo,
    new_schema: TableSchemaRef,
    table_meta_timestamps: TableMetaTimestamps,
) -> Result<(PhysicalPlan, Arc<dyn Table>)> {
    if items.len() != new_schema.num_fields() {
        return Err(ErrorCode::Internal(
            "Rewrite projection and insert schema differ",
        ));
    }
    let plan = Planner::new(ctx.clone())
        .plan_table_rewrite(source, database, items)
        .await?;
    let select_schema = plan.schema();

    let (select_plan, select_column_bindings) = match plan {
        Plan::Query {
            s_expr,
            metadata,
            bind_context,
            ..
        } => {
            let mut builder = PhysicalPlanBuilder::new(metadata.clone(), ctx.clone(), false);
            (
                builder
                    .build_query(s_expr.planned()?, bind_context.column_set())
                    .await?,
                bind_context.columns.clone(),
            )
        }
        _ => unreachable!(),
    };

    // The table carrying the new schema, used by the writers and the final commit.
    let new_table: Arc<dyn Table> = FuseTable::create_and_refresh_table_info(
        table_info,
        ctx.get_settings().get_s3_storage_class()?,
    )?
    .into();

    let distributed = ctx.get_cluster().get_nodes().len() > 1;
    let insert_plan = build_insert_select_physical_plan(
        select_plan,
        select_schema,
        select_column_bindings,
        Arc::new(new_schema.into()),
        new_table.clone(),
        true,
        false,
        table_meta_timestamps,
        distributed,
    )?;

    Ok((insert_plan, new_table))
}
