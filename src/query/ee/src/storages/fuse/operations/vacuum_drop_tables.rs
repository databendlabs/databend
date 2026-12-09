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

use std::collections::BTreeMap;
use std::collections::HashSet;
use std::future::Future;
use std::time::Instant;

use databend_common_base::runtime::execute_futures_in_parallel;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_api::TableApi;
use databend_common_meta_api::kv_pb_api::KVPbApi;
use databend_common_meta_app::schema::TableIdToName;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::TableMeta;
use databend_common_meta_app::schema::parse_clone_group_id;
use databend_common_meta_app::storage::StorageParams;
use databend_common_storages_fuse::FuseTable;
use databend_common_users::UserApiProvider;
use databend_enterprise_vacuum_handler::vacuum_handler::VacuumDropTablesResult;
use databend_storages_common_table_meta::meta::parse_storage_prefix;
use databend_storages_common_table_meta::table::is_fuse_backed_engine;
use log::error;
use log::info;
use log::warn;
use opendal::ErrorKind;
use opendal::Operator;
use opendal::raw::build_abs_path;
use opendal::raw::normalize_path;
use opendal::raw::normalize_root;

use crate::meta_service_error;

#[async_backtrace::framed]
pub async fn do_vacuum_drop_table(tables: Vec<(TableInfo, Operator)>) -> VacuumDropTablesResult {
    let mut failed_tables = HashSet::new();
    for (table_info, operator) in tables {
        let result = vacuum_drop_single_table(&table_info, operator).await;
        if result.is_err() {
            let table_id = table_info.ident.table_id;
            failed_tables.insert(table_id);
        }
    }
    Ok(failed_tables)
}

async fn vacuum_drop_single_table(table_info: &TableInfo, operator: Operator) -> Result<()> {
    let dir = format!(
        "{}/",
        FuseTable::parse_storage_prefix_from_table_info(table_info)?
    );

    info!(
        "vacuum drop table {:?} dir {:?}, is_external_table:{:?}",
        table_info.name,
        dir,
        table_info.meta.storage_params.is_some()
    );

    let start = Instant::now();

    remove_dir_with_fallback(table_info, &dir, operator, || {
        current_table_operator(table_info)
    })
    .await?;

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
    num_threads: usize,
    table_infos: Vec<(TableInfo, Operator)>,
) -> VacuumDropTablesResult {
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
        do_vacuum_drop_table(table_infos).await?
    } else {
        let mut chunks = table_infos.chunks(batch_size);
        let tasks = std::iter::from_fn(move || {
            chunks
                .next()
                .map(|tables| do_vacuum_drop_table(tables.to_vec()))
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
    threads_nums: usize,
    tables: Vec<TableInfo>,
    safe_clone_table_ids: HashSet<u64>,
) -> VacuumDropTablesResult {
    let num_tables = tables.len();
    info!("vacuum_drop_tables {} tables", num_tables);

    let mut table_infos = Vec::with_capacity(num_tables);
    let mut failed_tables = HashSet::new();
    for table_info in tables {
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

    let failed = vacuum_drop_tables_by_table_info(threads_nums, table_infos).await?;
    failed_tables.extend(failed);
    Ok(failed_tables)
}

/// Remove `dir`. If access is denied, retry once with the operator returned by `fallback`, which
/// is called only in that case.
pub async fn remove_dir_with_fallback<F, Fut>(
    table_info: &TableInfo,
    dir: &str,
    operator: Operator,
    fallback: F,
) -> Result<()>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<Option<Operator>>>,
{
    let Err(err) = operator.remove_all(dir).await else {
        return Ok(());
    };
    if err.kind() == ErrorKind::PermissionDenied {
        match fallback().await {
            Ok(Some(fallback_operator)) => {
                warn!(
                    "failed to remove all in directory {} of dropped table {} (id:{}): {}; retrying with the credentials of the table that now has its name",
                    dir, table_info.desc, table_info.ident.table_id, err
                );
                return fallback_operator.remove_all(dir).await.map_err(|err| {
                    error!(
                        "failed to remove all in directory {} with fallback credentials: {}",
                        dir, err
                    );
                    err.into()
                });
            }
            Ok(None) => {}
            Err(fallback_err) => warn!(
                "failed to resolve fallback credentials for dropped table {} (id:{}): {}",
                table_info.desc, table_info.ident.table_id, fallback_err
            ),
        }
    }
    error!("failed to remove all in directory {}: {}", dir, err);
    Err(err.into())
}

/// An operator for the dropped table built from [`fallback_storage_params`] with the table that
/// now has the dropped table's name in the same database.
async fn current_table_operator(table_info: &TableInfo) -> Result<Option<Operator>> {
    if !matches!(table_info.meta.storage_params, Some(StorageParams::S3(_))) {
        return Ok(None);
    }
    let meta = UserApiProvider::instance().get_meta_store_client();
    let table_id = table_info.ident.table_id;
    let Some(name) = meta
        .get_pb(&TableIdToName { table_id })
        .await
        .map_err(meta_service_error)?
    else {
        return Ok(None);
    };
    let Some(current) = meta
        .get_table_in_db(&name.data)
        .await
        .map_err(meta_service_error)?
    else {
        return Ok(None);
    };
    let (_, current_id, current_meta) = current.unpack();
    let Some(params) = fallback_storage_params(table_info, current_id.table_id, &current_meta.data)
    else {
        return Ok(None);
    };
    let mut fallback_info = table_info.clone();
    fallback_info.meta.storage_params = Some(params);
    Ok(Some(FuseTable::create_storage_operator(
        &fallback_info,
        None,
    )?))
}

/// The dropped table's storage params with the whole credential group (AK, SK, token, role ARN,
/// external ID) taken from the current table, e.g. after `CREATE OR REPLACE` moved the table
/// from an AK/SK to an IAM role and the old AK/SK was deleted.
///
/// Returns `None` unless both tables are on S3 with the same bucket and endpoint, their data
/// directories do not overlap, and the credentials differ.
pub fn fallback_storage_params(
    dropped: &TableInfo,
    current_id: u64,
    current: &TableMeta,
) -> Option<StorageParams> {
    let Some(StorageParams::S3(dropped_s3)) = &dropped.meta.storage_params else {
        return None;
    };
    // A dropped database keeps its tables' name mappings, so the "current" table can be the
    // dropped table itself.
    if current_id == dropped.ident.table_id {
        return None;
    }
    let Some(StorageParams::S3(current_s3)) = &current.storage_params else {
        return None;
    };
    if current_s3.bucket != dropped_s3.bucket
        || current_s3.endpoint_url.trim_end_matches('/')
            != dropped_s3.endpoint_url.trim_end_matches('/')
    {
        return None;
    }
    let mut params = dropped_s3.clone();
    params.access_key_id = current_s3.access_key_id.clone();
    params.secret_access_key = current_s3.secret_access_key.clone();
    params.security_token = current_s3.security_token.clone();
    params.role_arn = current_s3.role_arn.clone();
    params.external_id = current_s3.external_id.clone();
    if params == *dropped_s3 {
        return None;
    }
    // The retry removes the dropped table's directory recursively. Do not let it reach the
    // current table's data, e.g. when the current table's location is inside it.
    let dropped_dir = data_dir(
        &dropped_s3.root,
        &dropped.meta.options,
        dropped.ident.table_id,
    )?;
    let current_dir = data_dir(&current_s3.root, &current.options, current_id)?;
    if current_dir.starts_with(&dropped_dir) || dropped_dir.starts_with(&current_dir) {
        warn!(
            "skip credential fallback for dropped table {}: its directory {} overlaps {} of current table {}",
            dropped.ident.table_id, dropped_dir, current_dir, current_id
        );
        return None;
    }
    Some(StorageParams::S3(params))
}

/// The data directory of a Fuse table in its bucket, as `a/b/c/`, normalized the way OpenDAL
/// resolves the path that vacuum removes.
fn data_dir(root: &str, options: &BTreeMap<String, String>, table_id: u64) -> Option<String> {
    let prefix = parse_storage_prefix(options, table_id).ok()?;
    let path = normalize_path(&format!("{prefix}/"));
    Some(build_abs_path(&normalize_root(root), &path))
}
