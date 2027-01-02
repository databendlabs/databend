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

use std::any::Any;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;

use databend_common_base::base::Progress;
use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::catalog::CatalogManager;
use databend_common_catalog::database::Database;
use databend_common_catalog::database::TableInfoFilter;
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableStatistics;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FunctionContext;
use databend_common_expression::TableSchemaRef;
use databend_common_meta_app::principal::OwnershipObject;
use databend_common_meta_app::schema::CatalogType;
use databend_common_meta_app::schema::TableIdent;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::TableMeta;
use databend_common_meta_app::tenant::Tenant;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::core::check_interrupt;
use databend_common_storages_basic::NullTable;
use databend_common_storages_fuse::FuseTable;
use databend_common_users::UserApiProvider;
use databend_common_users::is_invisible_history_table;
use futures::FutureExt;
use futures::StreamExt;
use futures::stream;
use log::trace;
use log::warn;
use tokio::sync::watch;

use super::block_builder::BatchOwners;
use super::block_builder::ReadyBatch;
use super::block_builder::build_batch_block;
use super::plan::TablesScanPlan;
use super::table::TablesTable;
use crate::table::record_system_scan_block;
use crate::util::NameFilter;
use crate::util::disable_catalog_refresh;
use crate::visibility::CatalogVisibility;
use crate::visibility::should_use_optimized_visibility_path;
use crate::work_queue::CatalogWorkItem;
use crate::work_queue::CatalogWorkQueue;
use crate::work_queue::clamp_catalog_workers;

pub(super) const BATCH_SIZE: usize = 1024;

#[derive(Clone)]
enum OwnerMode {
    None,
    BatchMget,
    Preloaded(Arc<HashMap<OwnershipObject, String>>),
}

struct DbTask {
    catalog: Arc<dyn Catalog>,
    catalog_name: String,
    db: Arc<dyn Database>,
    db_name: String,
    db_id: u64,
    refresh: bool,
}

enum ChunkTask {
    TableIds {
        catalog_name: String,
        db: Arc<dyn Database>,
        db_name: String,
        db_id: u64,
        ids: Vec<(String, u64)>,
        db_owned_in_optimized: Option<bool>,
        refresh: bool,
    },
    LoadedTables {
        catalog_name: String,
        db_name: String,
        db_id: u64,
        tables: Vec<Arc<dyn Table>>,
        refresh: bool,
    },
    ExternalTablesToLoad {
        catalog: Arc<dyn Catalog>,
        catalog_name: String,
        db_name: String,
        db_id: u64,
        names: Vec<String>,
        refresh: bool,
    },
    ExternalNames {
        catalog_name: String,
        db_name: String,
        engine: &'static str,
        names: Vec<String>,
    },
}

struct RuntimeMeta {
    visibility: CatalogVisibility,
    owners: OwnerMode,
    table_names: Vec<String>,
    stats_concurrency: usize,
}

pub(super) struct TablesScanShared<const WITH_HISTORY: bool, const WITHOUT_VIEW: bool> {
    ctx: Arc<dyn TableContext>,
    tenant: Tenant,
    catalog_name: String,
    schema: TableSchemaRef,
    func_ctx: FunctionContext,
    plan: TablesScanPlan,
    queue: Arc<CatalogWorkQueue<DbTask, ChunkTask, RuntimeMeta>>,
}

impl<const WITH_HISTORY: bool, const WITHOUT_VIEW: bool>
    TablesScanShared<WITH_HISTORY, WITHOUT_VIEW>
{
    pub fn new(
        ctx: Arc<dyn TableContext>,
        catalog_name: String,
        schema: TableSchemaRef,
        func_ctx: FunctionContext,
        plan: TablesScanPlan,
    ) -> Arc<Self> {
        let tenant = ctx.get_tenant();
        let queue = CatalogWorkQueue::new(plan.safe_limit);
        Arc::new(Self {
            ctx,
            tenant,
            catalog_name,
            schema,
            func_ctx,
            plan,
            queue,
        })
    }

    pub fn recommended_workers(&self) -> Result<usize> {
        if self
            .plan
            .safe_limit
            .is_some_and(|limit| limit <= BATCH_SIZE)
        {
            return Ok(1);
        }
        if self.plan.db_names.len() == 1
            && !self.plan.table_names.is_empty()
            && self.plan.table_names.len() <= BATCH_SIZE
        {
            return Ok(1);
        }
        clamp_catalog_workers(&self.ctx)
    }

    fn filter() -> TableInfoFilter {
        TablesTable::<WITH_HISTORY, WITHOUT_VIEW>::FILTER
    }

    fn name_filter(&self) -> Option<NameFilter<'_>> {
        self.plan
            .filter_expr
            .as_ref()
            .map(|filter| NameFilter::for_name(filter, &self.func_ctx))
    }

    async fn initialize(&self) -> Result<(RuntimeMeta, VecDeque<DbTask>, VecDeque<ChunkTask>)> {
        let stats_concurrency =
            (self.ctx.get_settings().get_max_storage_io_requests()? as usize).max(1);
        if self.plan.safe_limit == Some(0) {
            return Ok((
                RuntimeMeta {
                    visibility: CatalogVisibility::NoCheck,
                    owners: OwnerMode::None,
                    table_names: Vec::new(),
                    stats_concurrency,
                },
                VecDeque::new(),
                VecDeque::new(),
            ));
        }

        let catalog = CatalogManager::instance()
            .get_catalog(
                self.tenant.tenant_name(),
                &self.catalog_name,
                self.ctx.session_state()?,
            )
            .await?;

        // Only current system.tables rows resolve ATTACH schemas from the latest source snapshot.
        let refresh = !WITH_HISTORY
            && WITHOUT_VIEW
            && self.ctx.get_settings().get_enable_table_schema_refresh()?;
        let catalog = if refresh {
            catalog
        } else {
            disable_catalog_refresh(catalog)?
        };

        let ctl_name = catalog.name();
        if !self.plan.catalog_names.is_empty()
            && !self.plan.catalog_names.iter().any(|c| c == &ctl_name)
        {
            return Ok((
                RuntimeMeta {
                    visibility: CatalogVisibility::NoCheck,
                    owners: OwnerMode::None,
                    table_names: Vec::new(),
                    stats_concurrency,
                },
                VecDeque::new(),
                VecDeque::new(),
            ));
        }

        // Fast path for Iceberg/Paimon `SHOW TABLES FROM <catalog>.<db>`.
        if let Some((ext_ctl_name, ext_db_name)) = self.plan.external_show_tables_target(&catalog) {
            let ext_catalog = self.ctx.get_catalog(&ext_ctl_name).await?;
            let engine = external_catalog_engine_name(ext_catalog.info().catalog_type());
            let all_names = ext_catalog
                .list_tables_names(&self.tenant, &ext_db_name)
                .await?;
            let chunks = databend_common_base::runtime::GlobalQueryRuntime::run(
                "system.tables::chunk_external_show_names",
                async move {
                    let mut chunks = VecDeque::new();
                    let mut iter = all_names.into_iter();
                    loop {
                        let batch: Vec<String> = iter.by_ref().take(BATCH_SIZE).collect();
                        if batch.is_empty() {
                            break;
                        }
                        chunks.push_back(ChunkTask::ExternalNames {
                            catalog_name: ext_ctl_name.clone(),
                            db_name: ext_db_name.clone(),
                            engine,
                            names: batch,
                        });
                    }
                    Ok::<_, ErrorCode>(chunks)
                },
            )
            .await?;
            return Ok((
                RuntimeMeta {
                    visibility: CatalogVisibility::NoCheck,
                    owners: OwnerMode::None,
                    table_names: Vec::new(),
                    stats_concurrency,
                },
                VecDeque::new(),
                chunks,
            ));
        }

        let is_external = catalog.is_external();
        let mut table_names_set = self.plan.table_names.clone();
        if !is_external && !self.plan.table_ids.is_empty() {
            match catalog
                .mget_table_names_by_ids(&self.tenant, &self.plan.table_ids, WITH_HISTORY)
                .await
            {
                Ok(resolved) => {
                    table_names_set.extend(resolved.into_iter().flatten());
                }
                Err(err) => {
                    warn!("Failed to resolve table IDs: {}, {}", ctl_name, err);
                }
            }
        }

        let table_count = self.plan.table_names.len() + self.plan.table_ids.len();
        let bounded_filter =
            should_use_optimized_visibility_path(self.plan.db_names.len(), table_count);
        let visibility =
            CatalogVisibility::resolve(&self.ctx, &catalog, bounded_filter, !WITH_HISTORY).await?;
        let owners = if is_external || !self.plan.get_owner_field {
            OwnerMode::None
        } else if matches!(visibility, CatalogVisibility::Optimized { .. })
            || (matches!(visibility, CatalogVisibility::NoCheck) && bounded_filter && !WITH_HISTORY)
        {
            OwnerMode::BatchMget
        } else {
            let all_owners = UserApiProvider::instance()
                .list_ownerships(&self.tenant)
                .await
                .unwrap_or_default();
            OwnerMode::Preloaded(Arc::new(all_owners))
        };

        let dbs = visibility
            .resolve_databases(
                &self.ctx,
                &catalog,
                &self.tenant,
                &ctl_name,
                &self.plan.db_names,
                true,
            )
            .await?;

        let mut db_tasks = VecDeque::with_capacity(dbs.len());
        for db in dbs {
            let db_id = db.get_db_info().database_id.db_id;
            let db_name = db.name().to_string();
            if visibility.is_database_visible(&ctl_name, &db_name, db_id) {
                db_tasks.push_back(DbTask {
                    catalog: catalog.clone(),
                    catalog_name: ctl_name.clone(),
                    db,
                    db_name,
                    db_id,
                    refresh,
                });
            }
        }

        let table_names: Vec<String> = table_names_set.into_iter().collect();
        Ok((
            RuntimeMeta {
                visibility,
                owners,
                table_names,
                stats_concurrency,
            },
            db_tasks,
            VecDeque::new(),
        ))
    }

    async fn process_db_task(
        &self,
        db_task: DbTask,
        runtime: &RuntimeMeta,
    ) -> Result<Option<ReadyBatch>> {
        let is_iceberg_catalog = db_task.catalog.info().catalog_type() == CatalogType::Iceberg;
        let mock_table = db_task.catalog.is_external()
            && (self.plan.only_get_name || (is_iceberg_catalog && self.plan.iceberg_metadata_free));
        let default_catalog = db_task.catalog.info().catalog_type() == CatalogType::Default;

        // 1. Explicit table name filter path.
        if !runtime.table_names.is_empty() {
            let tables = if WITH_HISTORY {
                let mut tables = if default_catalog {
                    match db_task
                        .catalog
                        .mget_tables(&self.tenant, &db_task.db_name, &runtime.table_names)
                        .await
                    {
                        Ok(t) => t,
                        Err(err) => {
                            let msg = format!(
                                "Failed to get current tables in database: {}.{}, {}",
                                db_task.catalog_name, db_task.db_name, err
                            );
                            warn!("{}", msg);
                            self.ctx.push_warning(msg);
                            return Ok(None);
                        }
                    }
                } else {
                    Vec::new()
                };
                for table_name in &runtime.table_names {
                    match db_task
                        .catalog
                        .get_table_history(&self.tenant, &db_task.db_name, table_name)
                        .await
                    {
                        Ok(history) => {
                            tables.extend(history.into_iter().filter(|table| {
                                !default_catalog || table.get_table_info().meta.drop_on.is_some()
                            }));
                        }
                        Err(err) => {
                            warn!(
                                "Failed to get_table_history tables in database: {}.{}, {}",
                                db_task.catalog_name, db_task.db_name, err
                            );
                        }
                    }
                }
                tables
            } else {
                match db_task
                    .catalog
                    .mget_tables(&self.tenant, &db_task.db_name, &runtime.table_names)
                    .await
                {
                    Ok(t) => t,
                    Err(err) => {
                        let msg = format!(
                            "Failed to get tables in database: {}.{}, {}",
                            db_task.catalog_name, db_task.db_name, err
                        );
                        warn!("{}", msg);
                        self.ctx.push_warning(msg);
                        return Ok(None);
                    }
                }
            };

            return self
                .split_and_prepare_loaded_tables(
                    &db_task.catalog_name,
                    &db_task.db_name,
                    db_task.db_id,
                    db_task.refresh,
                    tables,
                    runtime,
                )
                .await;
        }

        // 2. Chunked ID-listing path for DefaultDatabase (`!WITH_HISTORY && !mock_table`):
        // splits large single-DB listings (e.g. 100k+ tables in 1 DB) into 1,024-table chunks
        // shared across all worker processors so neither memory nor IO-worker CPU spikes.
        if !WITH_HISTORY && !mock_table {
            match db_task.db.list_table_ids().await {
                Ok(Some(ids)) => {
                    if ids.is_empty() {
                        return Ok(None);
                    }
                    let db_owned_in_optimized = if ids.len() > BATCH_SIZE {
                        runtime
                            .visibility
                            .check_db_owned_in_optimized(&db_task.catalog_name, db_task.db_id)
                            .await?
                    } else {
                        None
                    };

                    let mut iter = ids.into_iter();
                    let first_ids: Vec<(String, u64)> = iter.by_ref().take(BATCH_SIZE).collect();
                    let mut rest_chunks = Vec::new();
                    loop {
                        let chunk: Vec<(String, u64)> = iter.by_ref().take(BATCH_SIZE).collect();
                        if chunk.is_empty() {
                            break;
                        }
                        rest_chunks.push(ChunkTask::TableIds {
                            catalog_name: db_task.catalog_name.clone(),
                            db: db_task.db.clone(),
                            db_name: db_task.db_name.clone(),
                            db_id: db_task.db_id,
                            ids: chunk,
                            db_owned_in_optimized,
                            refresh: db_task.refresh,
                        });
                    }
                    if !rest_chunks.is_empty() {
                        self.queue.enqueue_chunks(rest_chunks);
                    }

                    return self
                        .process_id_chunk(
                            db_task.catalog_name,
                            db_task.db,
                            db_task.db_name,
                            db_task.db_id,
                            first_ids,
                            db_owned_in_optimized,
                            db_task.refresh,
                            runtime,
                        )
                        .await;
                }
                Ok(None) => {}
                Err(err) => {
                    let msg = format!(
                        "Failed to list tables in database: {}.{}, {}",
                        db_task.catalog_name, db_task.db_name, err
                    );
                    warn!("{}", msg);
                    self.ctx.push_warning(msg);
                    return Ok(None);
                }
            }
        }

        // 3. Chunked external-catalog listing path: list lightweight table names first, push down
        // `NameFilter` (`LIKE` / name predicates) on `GlobalQueryRuntime` before touching object
        // storage, and either emit zero-IO `ReadyBatch::ExternalNames` chunks (for metadata-free
        // `mock_table` projections) or load bounded `BATCH_SIZE` chunks via `mget_tables`.
        if !WITH_HISTORY && db_task.catalog.is_external() {
            let names = match db_task
                .catalog
                .list_tables_names(&self.tenant, &db_task.db_name)
                .await
            {
                Ok(n) => n,
                Err(err) => {
                    let msg = format!(
                        "Failed to list tables in database: {}.{}, {}",
                        db_task.catalog_name, db_task.db_name, err
                    );
                    warn!("{}", msg);
                    self.ctx.push_warning(msg);
                    return Ok(None);
                }
            };
            let filtered_names = if let Some(name_filter) = self.name_filter() {
                name_filter.select_names(&db_task.db_name, names).await
            } else {
                names
            };
            if filtered_names.is_empty() {
                return Ok(None);
            }

            let engine = external_catalog_engine_name(db_task.catalog.info().catalog_type());
            let catalog_ref = db_task.catalog.clone();
            let ctl_name = db_task.catalog_name.clone();
            let db_name = db_task.db_name.clone();
            let db_id = db_task.db_id;
            let refresh = db_task.refresh;

            let (mut first_names, extra) = databend_common_base::runtime::GlobalQueryRuntime::run(
                "system.tables::chunk_external_names",
                async move {
                    let mut first = filtered_names;
                    let rest = if first.len() > BATCH_SIZE {
                        first.split_off(BATCH_SIZE)
                    } else {
                        Vec::new()
                    };
                    let mut extra = Vec::new();
                    if !rest.is_empty() {
                        let mut iter = rest.into_iter();
                        loop {
                            let chunk: Vec<String> = iter.by_ref().take(BATCH_SIZE).collect();
                            if chunk.is_empty() {
                                break;
                            }
                            if mock_table {
                                extra.push(ChunkTask::ExternalNames {
                                    catalog_name: ctl_name.clone(),
                                    db_name: db_name.clone(),
                                    engine,
                                    names: chunk,
                                });
                            } else {
                                extra.push(ChunkTask::ExternalTablesToLoad {
                                    catalog: catalog_ref.clone(),
                                    catalog_name: ctl_name.clone(),
                                    db_name: db_name.clone(),
                                    db_id,
                                    names: chunk,
                                    refresh,
                                });
                            }
                        }
                    }
                    Ok::<_, ErrorCode>((first, extra))
                },
            )
            .await?;

            if !extra.is_empty() {
                self.queue.enqueue_chunks(extra);
            }

            if mock_table {
                let claimed = self.queue.claim_rows(first_names.len());
                if claimed == 0 {
                    return Ok(None);
                }
                first_names.truncate(claimed);
                return Ok(Some(ReadyBatch::ExternalNames {
                    catalog_name: db_task.catalog_name,
                    db_name: db_task.db_name,
                    engine,
                    names: first_names,
                }));
            }

            let tables = db_task
                .catalog
                .mget_tables(&self.tenant, &db_task.db_name, &first_names)
                .await
                .unwrap_or_default();
            return self
                .split_and_prepare_loaded_tables(
                    &db_task.catalog_name,
                    &db_task.db_name,
                    db_task.db_id,
                    db_task.refresh,
                    tables,
                    runtime,
                )
                .await;
        }

        // 4. Full database table listing path (`system`/`information_schema`, `WITH_HISTORY`,
        // `SharedDatabase`, or metadata-free external mock tables).
        let listed = Self::list_all_tables_in_db(
            &db_task.catalog,
            &self.tenant,
            &db_task.db_name,
            mock_table,
            self.name_filter(),
        )
        .await;
        let tables = match listed {
            Ok(tables) => tables,
            Err(err) => {
                let msg = format!(
                    "Failed to list tables in database: {}.{}, {}",
                    db_task.catalog_name, db_task.db_name, err
                );
                warn!("{}", msg);
                self.ctx.push_warning(msg);
                return Ok(None);
            }
        };

        self.split_and_prepare_loaded_tables(
            &db_task.catalog_name,
            &db_task.db_name,
            db_task.db_id,
            db_task.refresh,
            tables,
            runtime,
        )
        .await
    }

    async fn list_all_tables_in_db(
        catalog: &Arc<dyn Catalog>,
        tenant: &Tenant,
        database_name: &str,
        mock_table: bool,
        name_filter: Option<NameFilter<'_>>,
    ) -> Result<Vec<Arc<dyn Table>>> {
        if !mock_table {
            if WITH_HISTORY {
                catalog.list_tables_history(tenant, database_name).await
            } else {
                catalog.list_tables(tenant, database_name).await
            }
        } else {
            let raw_names = catalog.list_tables_names(tenant, database_name).await?;
            let names: Vec<String> = if let Some(filter) = name_filter {
                filter.select_names(database_name, raw_names).await
            } else {
                raw_names
            };
            let engine = external_catalog_engine_name(catalog.info().catalog_type());
            if engine.is_empty() {
                return Err(ErrorCode::Internal(
                    "Catalog type is Default, can not mock table".to_string(),
                ));
            }

            let now = chrono::Utc::now();
            let mut res = Vec::with_capacity(names.len());
            for name in names {
                let info = TableInfo {
                    ident: TableIdent::new(0, 0),
                    desc: format!("{database_name}.{name}"),
                    name,
                    meta: TableMeta {
                        engine: engine.to_string(),
                        created_on: now,
                        ..Default::default()
                    },
                    ..Default::default()
                };
                res.push(Arc::from(NullTable::try_create(info)?));
            }
            Ok(res)
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn process_id_chunk(
        &self,
        catalog_name: String,
        db: Arc<dyn Database>,
        db_name: String,
        db_id: u64,
        mut ids: Vec<(String, u64)>,
        db_owned_in_optimized: Option<bool>,
        refresh: bool,
        runtime: &RuntimeMeta,
    ) -> Result<Option<ReadyBatch>> {
        if let Some(name_filter) = self.name_filter() {
            ids = name_filter.select(&db_name, ids).await;
        }
        if catalog_name == "default" && db_name.eq_ignore_ascii_case("system_history") {
            ids.retain(|(name, _)| !is_invisible_history_table(&catalog_name, &db_name, name));
        }
        if ids.is_empty() {
            return Ok(None);
        }

        ids = runtime
            .visibility
            .filter_table_ids(&catalog_name, &db_name, db_id, ids, db_owned_in_optimized)
            .await?;
        if ids.is_empty() {
            return Ok(None);
        }

        let mut tables = match db.list_tables_by_ids(ids, Self::filter()).await {
            Ok(tables) => tables,
            Err(err) => {
                let msg = format!(
                    "Failed to list tables in database: {}.{}, {}",
                    catalog_name, db_name, err
                );
                warn!("{}", msg);
                self.ctx.push_warning(msg);
                return Ok(None);
            }
        };
        if tables.is_empty() {
            return Ok(None);
        }

        let claimed = self.queue.claim_rows(tables.len());
        if claimed == 0 {
            return Ok(None);
        }
        tables.truncate(claimed);

        self.prepare_ready_tables_batch(catalog_name, db_name, db_id, tables, refresh, runtime)
            .await
            .map(Some)
    }

    async fn split_and_prepare_loaded_tables(
        &self,
        catalog_name: &str,
        db_name: &str,
        db_id: u64,
        refresh: bool,
        tables: Vec<Arc<dyn Table>>,
        runtime: &RuntimeMeta,
    ) -> Result<Option<ReadyBatch>> {
        let visible_tables = runtime
            .visibility
            .filter_loaded_tables(catalog_name, db_name, db_id, Self::filter(), tables)
            .await?;
        if visible_tables.is_empty() {
            return Ok(None);
        }

        let mut iter = visible_tables.into_iter();
        let mut first_batch: Vec<Arc<dyn Table>> = iter.by_ref().take(BATCH_SIZE).collect();
        let mut rest_chunks = Vec::new();
        loop {
            let chunk: Vec<Arc<dyn Table>> = iter.by_ref().take(BATCH_SIZE).collect();
            if chunk.is_empty() {
                break;
            }
            rest_chunks.push(ChunkTask::LoadedTables {
                catalog_name: catalog_name.to_string(),
                db_name: db_name.to_string(),
                db_id,
                tables: chunk,
                refresh,
            });
        }
        if !rest_chunks.is_empty() {
            self.queue.enqueue_chunks(rest_chunks);
        }

        let claimed = self.queue.claim_rows(first_batch.len());
        if claimed == 0 {
            return Ok(None);
        }
        first_batch.truncate(claimed);

        self.prepare_ready_tables_batch(
            catalog_name.to_string(),
            db_name.to_string(),
            db_id,
            first_batch,
            refresh,
            runtime,
        )
        .await
        .map(Some)
    }

    async fn prepare_ready_tables_batch(
        &self,
        catalog_name: String,
        db_name: String,
        db_id: u64,
        tables: Vec<Arc<dyn Table>>,
        refresh: bool,
        runtime: &RuntimeMeta,
    ) -> Result<ReadyBatch> {
        let owners = match &runtime.owners {
            OwnerMode::None => BatchOwners::None,
            OwnerMode::Preloaded(map) => BatchOwners::Preloaded(map.clone()),
            OwnerMode::BatchMget => {
                let objects: Vec<OwnershipObject> = tables
                    .iter()
                    .map(|t| OwnershipObject::Table {
                        catalog_name: catalog_name.clone(),
                        db_id,
                        table_id: t.get_id(),
                    })
                    .collect();
                let t = std::time::Instant::now();
                let ownerships = UserApiProvider::instance()
                    .mget_ownerships(&self.tenant, &objects)
                    .await?;
                trace!(
                    "system.tables batch mget_ownerships({}) took {:?}",
                    objects.len(),
                    t.elapsed()
                );
                BatchOwners::Fetched(ownerships.into_iter().map(|o| o.map(|i| i.role)).collect())
            }
        };

        let stats: Option<Vec<Option<TableStatistics>>> = if WITHOUT_VIEW && self.plan.get_stats {
            let ctx = self.ctx.clone();
            let fetched = stream::iter(&tables)
                .map(|tbl| {
                    let ctx = ctx.clone();
                    async move {
                        let require_fresh = refresh
                            && FuseTable::is_table_attached(&tbl.get_table_info().meta.options);
                        match tbl.table_statistics(ctx.clone(), require_fresh, None).await {
                            Ok(s) => s,
                            Err(err) => {
                                let msg = format!(
                                    "Unable to get table statistics on table {}: {}",
                                    tbl.name(),
                                    err
                                );
                                warn!("{}", msg);
                                ctx.push_warning(msg);
                                None
                            }
                        }
                    }
                })
                .buffered(runtime.stats_concurrency)
                .boxed()
                .collect::<Vec<_>>()
                .await;
            Some(fetched)
        } else {
            None
        };

        Ok(ReadyBatch::Tables {
            catalog_name,
            db_name,
            db_id,
            tables,
            owners,
            stats,
        })
    }
}

fn external_catalog_engine_name(catalog_type: CatalogType) -> &'static str {
    match catalog_type {
        CatalogType::Default => "",
        CatalogType::Iceberg => "iceberg",
        CatalogType::Paimon => "PAIMON",
        CatalogType::Hive => "Hive",
    }
}

enum SourceState {
    FetchAsync,
    BuildSync(ReadyBatch),
    PushOutput(DataBlock),
    Finished,
}

pub(super) struct TablesTableSource<const WITH_HISTORY: bool, const WITHOUT_VIEW: bool> {
    shared: Arc<TablesScanShared<WITH_HISTORY, WITHOUT_VIEW>>,
    watch_rx: watch::Receiver<u64>,
    output: Arc<OutputPort>,
    scan_progress: Arc<Progress>,
    state: SourceState,
}

impl<const WITH_HISTORY: bool, const WITHOUT_VIEW: bool>
    TablesTableSource<WITH_HISTORY, WITHOUT_VIEW>
{
    pub fn create(
        shared: Arc<TablesScanShared<WITH_HISTORY, WITHOUT_VIEW>>,
        output: Arc<OutputPort>,
        scan_progress: Arc<Progress>,
    ) -> Result<ProcessorPtr> {
        let watch_rx = shared.queue.subscribe();
        Ok(ProcessorPtr::create(Box::new(Self {
            shared,
            watch_rx,
            output,
            scan_progress,
            state: SourceState::FetchAsync,
        })))
    }
}

#[async_trait::async_trait]
impl<const WITH_HISTORY: bool, const WITHOUT_VIEW: bool> Processor
    for TablesTableSource<WITH_HISTORY, WITHOUT_VIEW>
{
    fn name(&self) -> String {
        TablesTable::<WITH_HISTORY, WITHOUT_VIEW>::TABLE_NAME.to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.state = SourceState::Finished;
            return Ok(Event::Finished);
        }

        match &self.state {
            SourceState::Finished => {
                self.output.finish();
                Ok(Event::Finished)
            }
            SourceState::PushOutput(_) => {
                if !self.output.can_push() {
                    return Ok(Event::NeedConsume);
                }
                let SourceState::PushOutput(block) =
                    std::mem::replace(&mut self.state, SourceState::FetchAsync)
                else {
                    unreachable!()
                };
                self.output.push_data(Ok(block));
                Ok(Event::NeedConsume)
            }
            SourceState::BuildSync(_) => Ok(Event::Sync),
            SourceState::FetchAsync => {
                if !self.output.can_push() {
                    return Ok(Event::NeedConsume);
                }
                Ok(Event::Async)
            }
        }
    }

    fn process(&mut self) -> Result<()> {
        check_interrupt()?;
        let SourceState::BuildSync(batch) =
            std::mem::replace(&mut self.state, SourceState::FetchAsync)
        else {
            return Ok(());
        };

        let block = build_batch_block(
            &self.shared.schema,
            &self.shared.plan.needed_cols,
            self.shared.plan.projection_empty,
            batch,
        )?;

        if block.is_empty() {
            return Ok(());
        }

        record_system_scan_block(&self.shared.schema, &self.scan_progress, &block);
        self.state = SourceState::PushOutput(block);
        Ok(())
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        loop {
            check_interrupt()?;
            if self.output.is_finished() {
                self.state = SourceState::Finished;
                return Ok(());
            }

            let shared = self.shared.clone();
            let Some((work, runtime)) = self
                .shared
                .queue
                .next_work(&mut self.watch_rx, move || {
                    let shared = shared.clone();
                    async move { shared.initialize().await }
                })
                .boxed()
                .await?
            else {
                self.state = SourceState::Finished;
                return Ok(());
            };

            let maybe_batch = match work {
                CatalogWorkItem::Db(db_task, _guard) => {
                    self.shared.process_db_task(db_task, &runtime).await?
                }
                CatalogWorkItem::Chunk(ChunkTask::TableIds {
                    catalog_name,
                    db,
                    db_name,
                    db_id,
                    ids,
                    db_owned_in_optimized,
                    refresh,
                }) => {
                    self.shared
                        .process_id_chunk(
                            catalog_name,
                            db,
                            db_name,
                            db_id,
                            ids,
                            db_owned_in_optimized,
                            refresh,
                            &runtime,
                        )
                        .await?
                }
                CatalogWorkItem::Chunk(ChunkTask::LoadedTables {
                    catalog_name,
                    db_name,
                    db_id,
                    mut tables,
                    refresh,
                }) => {
                    let claimed = self.shared.queue.claim_rows(tables.len());
                    if claimed == 0 {
                        None
                    } else {
                        tables.truncate(claimed);
                        Some(
                            self.shared
                                .prepare_ready_tables_batch(
                                    catalog_name,
                                    db_name,
                                    db_id,
                                    tables,
                                    refresh,
                                    &runtime,
                                )
                                .await?,
                        )
                    }
                }
                CatalogWorkItem::Chunk(ChunkTask::ExternalTablesToLoad {
                    catalog,
                    catalog_name,
                    db_name,
                    db_id,
                    names,
                    refresh,
                }) => {
                    let mut tables = catalog
                        .mget_tables(&self.shared.tenant, &db_name, &names)
                        .await
                        .unwrap_or_default();
                    let claimed = self.shared.queue.claim_rows(tables.len());
                    if claimed == 0 || tables.is_empty() {
                        None
                    } else {
                        tables.truncate(claimed);
                        Some(
                            self.shared
                                .prepare_ready_tables_batch(
                                    catalog_name,
                                    db_name,
                                    db_id,
                                    tables,
                                    refresh,
                                    &runtime,
                                )
                                .await?,
                        )
                    }
                }
                CatalogWorkItem::Chunk(ChunkTask::ExternalNames {
                    catalog_name,
                    db_name,
                    engine,
                    mut names,
                }) => {
                    let claimed = self.shared.queue.claim_rows(names.len());
                    if claimed == 0 {
                        None
                    } else {
                        names.truncate(claimed);
                        Some(ReadyBatch::ExternalNames {
                            catalog_name,
                            db_name,
                            engine,
                            names,
                        })
                    }
                }
            };

            if let Some(batch) = maybe_batch
                && batch.num_rows() > 0
            {
                self.state = SourceState::BuildSync(batch);
                return Ok(());
            }
        }
    }
}
