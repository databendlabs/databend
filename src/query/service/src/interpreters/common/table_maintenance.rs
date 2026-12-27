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

//! The statements that maintain the stored data of a table for an ALTER TABLE: a rewrite of
//! the table, and the UPDATE that fills a column.

use std::sync::Arc;

use databend_common_catalog::database::Database;
use databend_common_catalog::plan::Filters;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableExt;
use databend_common_catalog::table_context::TableContextCluster;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_exception::StackTrace;
use databend_common_expression::TableField;
use databend_common_expression::TableSchemaRef;
use databend_common_functions::local_fn;
use databend_common_meta_app::schema::TableInfo;
use databend_common_pipeline::core::ExecutionInfo;
use databend_common_pipeline::core::always_callback;
use databend_common_sql::DefaultExprBinder;
use databend_common_sql::Planner;
use databend_common_sql::RewriteItem;
use databend_common_sql::executor::cast_expr_to_non_null_boolean;
use databend_common_sql::plans::Mutation;
use databend_common_sql::plans::PinnedTableTarget;
use databend_common_sql::plans::Plan;
use databend_common_sql::plans::ScalarExpr;
use databend_common_storages_fuse::FuseTable;
use databend_storages_common_table_meta::meta::SnapshotId;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use futures::TryStreamExt;

use crate::clusters::ClusterHelper;
use crate::interpreters::Interpreter;
use crate::interpreters::MutationInterpreter;
use crate::interpreters::build_insert_select_physical_plan;
use crate::interpreters::common::QueryFinishHooks;
use crate::interpreters::common::check_expected_table_id;
use crate::physical_plans::PhysicalPlan;
use crate::physical_plans::PhysicalPlanBuilder;
use crate::pipelines::PipelineBuildResult;
use crate::pipelines::executor::ExecutorSettings;
use crate::pipelines::executor::PipelineCompleteExecutor;
use crate::schedulers::build_query_pipeline_without_render_result_set;
use crate::sessions::QueryContext;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTableAccess;
use crate::sessions::TableContextTableManagement;

/// Resolves `database` and verifies its ID matches `expected_id` if given.
pub(crate) async fn resolve_database(
    ctx: &Arc<QueryContext>,
    catalog: &str,
    database: &str,
    expected_id: Option<u64>,
) -> Result<Arc<dyn Database>> {
    let resolved = ctx
        .get_catalog(catalog)
        .await?
        .get_database(&ctx.get_tenant(), database)
        .await?;
    let id = resolved.get_db_info().database_id.db_id;
    match expected_id {
        Some(expected) if id != expected => Err(ErrorCode::InvalidOperation(format!(
            "Maintenance target changed: database '{database}' resolved to id {id}, expected {expected}"
        ))),
        _ => Ok(resolved),
    }
}

/// Verifies a loaded table still matches the target pinned at bind/hook or authorization time.
pub(crate) async fn verify_pinned_table(
    ctx: &Arc<QueryContext>,
    catalog: &str,
    database: &str,
    table: &dyn Table,
    pinned: Option<PinnedTableTarget>,
) -> Result<()> {
    let Some(pinned) = pinned else {
        return Ok(());
    };
    check_expected_table_id(table.get_id(), Some(pinned.table_id))?;
    if let Some(expected_temp) = pinned.is_temp
        && table.is_temp() != expected_temp
    {
        return Err(ErrorCode::InvalidOperation(format!(
            "Maintenance target changed: table '{database}.{}' changed temporary status",
            table.name()
        )));
    }
    if let Some(expected_db_id) = pinned.database_id {
        resolve_database(ctx, catalog, database, Some(expected_db_id)).await?;
    }
    Ok(())
}

/// Evicts cached metadata, loads `catalog.database.table`, and verifies its pinned target.
pub(crate) async fn load_maintenance_table(
    ctx: &Arc<QueryContext>,
    catalog: &str,
    database: &str,
    table: &str,
    pinned: Option<PinnedTableTarget>,
) -> Result<Arc<dyn Table>> {
    ctx.evict_table_from_cache(catalog, database, table)?;
    ctx.clear_table_meta_timestamps_cache();
    let tbl = ctx.get_table(catalog, database, table).await?;
    verify_pinned_table(ctx, catalog, database, tbl.as_ref(), pinned).await?;
    Ok(tbl)
}

/// Runs `build_res` to completion within the statement that built it, so that the statement
/// can act on the outcome.
pub(crate) async fn execute_pipeline(
    ctx: &Arc<QueryContext>,
    mut build_res: PipelineBuildResult,
) -> Result<()> {
    build_res.set_max_threads((ctx.get_settings().get_max_threads()? as usize).max(1));
    let executor_settings = ExecutorSettings::try_create(ctx.clone())?;
    build_res.main_pipeline.set_on_finished(always_callback(
        QueryFinishHooks::nested_with_hooks().into_callback(ctx.clone()),
    ));
    let mut pipelines = build_res.sources_pipelines;
    pipelines.push(build_res.main_pipeline);
    let executor = PipelineCompleteExecutor::from_pipelines(pipelines, executor_settings)?;
    let result = match ctx.set_executor(executor.get_inner()) {
        Ok(()) => executor.execute().await,
        Err(err) => Err(err),
    };
    drop(executor);
    ctx.clear_pending_round_error();
    result
}

/// Converts a bound boolean scalar predicate into a [`PushDownInfo`] filter pair for
/// storage-level pruning.
pub(crate) fn scalar_to_push_down(scalar: &ScalarExpr) -> Result<PushDownInfo> {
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

/// The error to return for a rewrite of `table` from the snapshot `base` that failed with
/// `err`. If another statement committed meanwhile, the commit fails with `StorageOther` for
/// a changed base snapshot, or with `TableVersionMismatched` for a changed table version, and
/// the error says so. The rewrite is not tried again: on a table that is written all the
/// time, each attempt would read and write every row again and most likely conflict again.
pub(crate) async fn rewrite_failure(
    ctx: &Arc<QueryContext>,
    table: &dyn Table,
    base: Option<SnapshotId>,
    err: ErrorCode,
) -> ErrorCode {
    if !matches!(
        err.code(),
        ErrorCode::TABLE_VERSION_MISMATCHED | ErrorCode::STORAGE_OTHER
    ) {
        return err;
    }
    let latest = match table.refresh(ctx.as_ref()).await {
        Ok(latest) => latest,
        Err(_) => return err,
    };
    let Ok(latest) = FuseTable::try_from_table(latest.as_ref()) else {
        return err;
    };
    match latest.read_table_snapshot().await {
        Ok(latest) if latest.as_ref().map(|snapshot| snapshot.snapshot_id) != base => err.add_message_back(
            ". Another statement changed the table while this statement rewrote it; run it again when no other statement writes to the table",
        ),
        _ => err,
    }
}

/// Sets the column `field` of every stored row of `table` to a value of its default, one per
/// row: the UPDATE of `Planner::plan_column_fill`, run within this statement, which holds the
/// table lock.
pub(crate) async fn fill_column(
    ctx: &Arc<QueryContext>,
    catalog: &str,
    database: &str,
    table: &str,
    field: &TableField,
) -> Result<()> {
    ctx.evict_table_from_cache(catalog, database, table)?;
    let default_expr = field
        .default_expr()
        .ok_or_else(|| ErrorCode::Internal("A filled column has no default"))?;
    let value = DefaultExprBinder::try_new(ctx.clone())?.parse(default_expr)?;
    let plan = Planner::new(ctx.clone())
        .plan_column_fill(catalog, database, table, field.name(), value)
        .await?;
    let Plan::DataMutation { s_expr, schema, .. } = plan else {
        return Err(ErrorCode::Internal("Filling a column needs an UPDATE plan"));
    };
    let mutation: Mutation = s_expr.mutation()?.clone();
    let interpreter = MutationInterpreter::try_create(
        ctx.clone(),
        (*s_expr).into_planned()?,
        schema,
        mutation.metadata.clone(),
    )?;
    let stream = interpreter
        .execute_with_hooks(ctx.clone(), QueryFinishHooks::nested_with_hooks())
        .await?;
    stream.try_collect::<Vec<_>>().await?;
    Ok(())
}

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
