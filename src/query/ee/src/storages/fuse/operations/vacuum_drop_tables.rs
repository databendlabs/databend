// Copyright 2023 Databend Cloud
//
// Licensed under the Elastic License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.elastic.co/licensing/elastic-license
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::HashSet;
use std::pin::pin;
use std::sync::Arc;
use std::time::Instant;

use databend_common_base::runtime::execute_futures_in_parallel;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_exception::ResultExt;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::parse_clone_group_id;
use databend_common_storage::AdaptiveConcurrencyConfig;
use databend_common_storage::AdaptiveDeleter;
use databend_common_storage::RetryStats;
use databend_common_storages_fuse::FuseTable;
use databend_enterprise_vacuum_handler::vacuum_handler::VacuumDropTablesResult;
use databend_storages_common_table_meta::table::is_fuse_backed_engine;
use log::error;
use log::info;
use opendal::Operator;

fn check_aborting(ctx: Option<&dyn TableContext>) -> Result<()> {
    if let Some(ctx) = ctx {
        ctx.check_aborting()
            .with_context(|| "vacuum drop table aborted")?;
    }
    Ok(())
}

#[async_backtrace::framed]
pub async fn do_vacuum_drop_table(
    ctx: Option<Arc<dyn TableContext>>,
    tables: Vec<(TableInfo, Operator)>,
) -> VacuumDropTablesResult {
    do_vacuum_drop_table_inner(ctx, tables, true).await
}

#[async_backtrace::framed]
async fn do_vacuum_drop_table_inner(
    ctx: Option<Arc<dyn TableContext>>,
    tables: Vec<(TableInfo, Operator)>,
    report_per_table_status: bool,
) -> VacuumDropTablesResult {
    let mut failed_tables = HashSet::new();
    for (table_info, operator) in tables {
        check_aborting(ctx.as_deref())?;
        match vacuum_drop_single_table(
            ctx.as_deref(),
            &table_info,
            operator,
            report_per_table_status,
        )
        .await
        {
            Ok(()) => {}
            Err(err) => {
                // Never swallow query abort into failed_tables; exit immediately so the caller
                // skips metadata GC and leaves un-vacuumed tables intact for the next run.
                if err.is_abort() {
                    return Err(err);
                }
                check_aborting(ctx.as_deref())?;
                let table_id = table_info.ident.table_id;
                failed_tables.insert(table_id);
            }
        }
    }
    Ok(failed_tables)
}

async fn vacuum_drop_single_table(
    ctx: Option<&dyn TableContext>,
    table_info: &TableInfo,
    operator: Operator,
    report_per_table_status: bool,
) -> Result<()> {
    let dir = format!(
        "{}/",
        FuseTable::parse_storage_prefix_from_table_info(table_info)?
    );

    if report_per_table_status {
        if let Some(ctx) = ctx {
            ctx.set_status_info(&format!(
                "Vacuuming dropped table {:?} dir {:?}",
                table_info.name, dir
            ));
        }
    }

    info!(
        "vacuum drop table {:?} dir {:?}, is_external_table:{:?}",
        table_info.name,
        dir,
        table_info.meta.storage_params.is_some()
    );

    let start = Instant::now();

    // Use single-request AdaptiveDeleter so each batch is deduplicated before OpenDAL's
    // Deleter without adding inner request concurrency on top of the outer worker pool.
    let deleter = AdaptiveDeleter::new(
        operator,
        Arc::new(RetryStats::default()),
        AdaptiveConcurrencyConfig {
            initial: 1,
            min: 1,
            max: 1,
            ..Default::default()
        },
    )
    .expect("single-request adaptive delete bounds must be valid");

    let remove_fut = deleter.remove_all(&dir);
    let res = if let Some(ctx) = ctx {
        let abort_notify = ctx.get_abort_notify();
        match futures::future::select(pin!(abort_notify.notified()), pin!(remove_fut)).await {
            futures::future::Either::Left(((), _)) => {
                check_aborting(Some(ctx))?;
                return Err(ErrorCode::aborting().with_context("vacuum drop table aborted"));
            }
            futures::future::Either::Right((res, _)) => res,
        }
    } else {
        remove_fut.await
    };

    res.inspect_err(|err| {
        error!("failed to remove all in directory {}: {}", dir, err);
    })?;

    info!(
        "vacuum drop table {:?} dir {:?}, cost:{:?}",
        table_info.name,
        dir,
        start.elapsed()
    );
    Ok(())
}

#[async_backtrace::framed]
pub async fn vacuum_drop_tables_by_table_info(
    ctx: Option<Arc<dyn TableContext>>,
    num_threads: usize,
    table_infos: Vec<(TableInfo, Operator)>,
) -> VacuumDropTablesResult {
    check_aborting(ctx.as_deref())?;
    let start = Instant::now();
    let num_tables = table_infos.len();

    // - for each vacuum task, the tables passed to it will be processed sequentially
    // - while removing one table's data, at most 1000 objects will be deleted (in batch)
    // - let's assume that the rate limit is 3500 (individual) objects per second:
    //   A parallelism degree of up to 3 appears to be safe.
    let num_threads = std::cmp::min(num_threads, 3);

    let batch_size = (num_tables / num_threads).clamp(1, 50);

    info!(
        "vacuum dropped tables, number of tables: {}, batch_size: {}, parallelism degree: {}",
        num_tables, batch_size, num_threads
    );

    let failed_tables = if batch_size >= table_infos.len() {
        do_vacuum_drop_table_inner(ctx, table_infos, true).await?
    } else {
        if let Some(ctx) = ctx.as_deref() {
            ctx.set_status_info(&format!(
                "Vacuuming dropped tables in parallel ({} tables)",
                num_tables
            ));
        }

        let mut chunks = table_infos.chunks(batch_size);
        let tasks = std::iter::from_fn(move || {
            chunks
                .next()
                .map(|tables| do_vacuum_drop_table_inner(ctx.clone(), tables.to_vec(), false))
        });

        let result = execute_futures_in_parallel(
            tasks,
            num_threads,
            num_threads * 2,
            "batch-vacuum-drop-tables-worker".to_owned(),
        )
        .await?;

        // Note that Errs should NOT be swallowed if any target is not successfully deleted.
        // Otherwise, the caller site may proceed to purge meta-data from meta-server with
        // some table data un-vacuumed, and the `vacuum` action of those dropped tables can no
        // longer be roll-forward.
        let mut failed_tables = HashSet::new();
        for res in result {
            failed_tables.extend(res?);
        }
        failed_tables
    };

    let (success_count, failed_count) = (num_tables - failed_tables.len(), failed_tables.len());
    info!(
        "vacuum {} dropped tables completed - success: {}, failed: {}, total_cost: {:?}",
        num_tables,
        success_count,
        failed_count,
        start.elapsed()
    );

    Ok(failed_tables)
}

/// Vacuum dropped table directories, allowing a clone-group member only when the caller has
/// verified that no existing group member directly depends on it.
///
/// Callers must compute `safe_clone_table_ids` from the current clone lineage. Passing an empty
/// set is safe but defers every clone-group member indefinitely, so it must be a deliberate
/// choice rather than a default.
#[async_backtrace::framed]
pub async fn vacuum_drop_tables(
    ctx: Arc<dyn TableContext>,
    threads_nums: usize,
    tables: Vec<TableInfo>,
    safe_clone_table_ids: HashSet<u64>,
) -> VacuumDropTablesResult {
    check_aborting(Some(ctx.as_ref()))?;
    let num_tables = tables.len();
    info!("vacuum_drop_tables {} tables", num_tables);

    let mut table_infos = Vec::with_capacity(num_tables);
    let mut failed_tables = HashSet::new();
    for table_info in tables {
        check_aborting(Some(ctx.as_ref()))?;
        // Attached/shared tables do not own their physical data. Materialized
        // views and dynamic tables do, even though they reject user mutations.
        if table_info.is_shared()
            || (table_info.meta.storage_params.is_some()
                && FuseTable::is_table_attached(table_info.options()))
        {
            continue;
        }
        match parse_clone_group_id(&table_info.meta.options) {
            Err(error) => {
                error!(
                    "defer vacuum of table {} with invalid clone_group_id: {}",
                    table_info.ident.table_id, error
                );
                failed_tables.insert(table_info.ident.table_id);
                continue;
            }
            Ok(Some(_)) if !safe_clone_table_ids.contains(&table_info.ident.table_id) => {
                info!(
                    "defer vacuum of clone-group table {} until it has no existing clone child",
                    table_info.ident.table_id
                );
                failed_tables.insert(table_info.ident.table_id);
                continue;
            }
            Ok(_) => {}
        }
        let operator = if is_fuse_backed_engine(table_info.engine()) {
            FuseTable::create_storage_operator(&table_info, None)
        } else {
            Err(ErrorCode::UnknownTableEngine(format!(
                "Cannot vacuum physical data for table engine {}",
                table_info.engine()
            )))
        };
        match operator {
            Ok(operator) => table_infos.push((table_info, operator)),
            Err(err) => {
                error!(
                    "failed to initialize storage for dropped table {} (id:{}): {}",
                    table_info.desc, table_info.ident.table_id, err
                );
                failed_tables.insert(table_info.ident.table_id);
            }
        }
    }

    let failed = vacuum_drop_tables_by_table_info(Some(ctx), threads_nums, table_infos).await?;
    failed_tables.extend(failed);
    Ok(failed_tables)
}
