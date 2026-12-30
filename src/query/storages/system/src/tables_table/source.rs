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
use databend_common_base::base::ProgressValues;
use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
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
use databend_common_meta_app::principal::RoleInfo;
use databend_common_meta_app::schema::CatalogType;
use databend_common_meta_app::schema::TableIdent;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::TableMeta;
use databend_common_meta_app::schema::database_name_ident::DatabaseNameIdent;
use databend_common_meta_app::tenant::Tenant;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::core::check_interrupt;
use databend_common_storages_basic::NullTable;
use databend_common_storages_fuse::FuseTable;
use databend_common_users::GrantObjectVisibilityChecker;
use databend_common_users::Object;
use databend_common_users::TableVisibilityTarget;
use databend_common_users::UserApiProvider;
use databend_common_users::filter_db_tables_by_visibility;
use databend_common_users::has_table_name_grants;
use databend_common_users::is_invisible_history_table;
use databend_common_users::is_role_owner;
use futures::StreamExt;
use futures::stream;
use log::trace;
use log::warn;
use parking_lot::Mutex;
use tokio::sync::watch;

use super::block_builder::BatchOwners;
use super::block_builder::ReadyBatch;
use super::block_builder::build_batch_block;
use super::plan::TablesScanPlan;
use super::table::TablesTable;
use crate::util::NameFilter;
use crate::util::disable_catalog_refresh;
use crate::util::should_use_optimized_visibility_path;

pub(super) const BATCH_SIZE: usize = 1024;

#[derive(Clone)]
enum VisibilityMode {
    NoCheck,
    Preloaded(Arc<GrantObjectVisibilityChecker>),
    Optimized {
        grants_checker: Arc<GrantObjectVisibilityChecker>,
        effective_roles: Arc<Vec<RoleInfo>>,
        tenant: Tenant,
    },
}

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
    ExternalNames {
        catalog_name: String,
        db_name: String,
        names: Vec<String>,
    },
}

enum WorkItem {
    Db(DbTask),
    Chunk(ChunkTask),
}

enum InitState {
    Uninitialized,
    Initializing,
    Ready,
    Failed(ErrorCode),
}

struct RuntimeMeta {
    visibility: VisibilityMode,
    owners: OwnerMode,
    table_names: Vec<String>,
    stats_concurrency: usize,
}

struct QueueState {
    init: InitState,
    runtime: Option<Arc<RuntimeMeta>>,
    pending_dbs: VecDeque<DbTask>,
    pending_chunks: VecDeque<ChunkTask>,
    active_db_listers: usize,
    claimed_rows: usize,
    generation: u64,
}

pub(super) struct TablesScanShared<const WITH_HISTORY: bool, const WITHOUT_VIEW: bool> {
    ctx: Arc<dyn TableContext>,
    tenant: Tenant,
    catalog_name: String,
    schema: TableSchemaRef,
    func_ctx: FunctionContext,
    plan: TablesScanPlan,
    state: Mutex<QueueState>,
    watch_tx: watch::Sender<u64>,
    watch_rx: watch::Receiver<u64>,
}

struct ActiveDbListerGuard<'a, const WITH_HISTORY: bool, const WITHOUT_VIEW: bool> {
    shared: &'a TablesScanShared<WITH_HISTORY, WITHOUT_VIEW>,
}

impl<const WITH_HISTORY: bool, const WITHOUT_VIEW: bool> Drop
    for ActiveDbListerGuard<'_, WITH_HISTORY, WITHOUT_VIEW>
{
    fn drop(&mut self) {
        let mut state = self.shared.state.lock();
        state.active_db_listers = state.active_db_listers.saturating_sub(1);
        state.generation = state.generation.wrapping_add(1);
        let _ = self.shared.watch_tx.send(state.generation);
    }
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
        let (watch_tx, watch_rx) = watch::channel(0u64);
        let tenant = ctx.get_tenant();
        Arc::new(Self {
            ctx,
            tenant,
            catalog_name,
            schema,
            func_ctx,
            plan,
            state: Mutex::new(QueueState {
                init: InitState::Uninitialized,
                runtime: None,
                pending_dbs: VecDeque::new(),
                pending_chunks: VecDeque::new(),
                active_db_listers: 0,
                claimed_rows: 0,
                generation: 0,
            }),
            watch_tx,
            watch_rx,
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
        let settings = self.ctx.get_settings();
        let max_threads = (settings.get_max_threads()? as usize).max(1);
        let db_concurrency = (settings.get_system_tables_count_db_concurrency()? as usize).max(1);
        Ok(max_threads.min(db_concurrency).clamp(1, 16))
    }

    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.watch_rx.clone()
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

    fn claim_rows(&self, available: usize) -> usize {
        let Some(limit) = self.plan.safe_limit else {
            return available;
        };
        let mut state = self.state.lock();
        let remaining = limit.saturating_sub(state.claimed_rows);
        let claimed = available.min(remaining);
        state.claimed_rows += claimed;
        if state.claimed_rows >= limit {
            state.pending_dbs.clear();
            state.pending_chunks.clear();
            state.generation = state.generation.wrapping_add(1);
            let _ = self.watch_tx.send(state.generation);
        }
        claimed
    }

    fn limit_reached(state: &QueueState, safe_limit: Option<usize>) -> bool {
        safe_limit.is_some_and(|limit| state.claimed_rows >= limit)
    }

    fn enqueue_chunks(&self, chunks: impl IntoIterator<Item = ChunkTask>) {
        let mut state = self.state.lock();
        if Self::limit_reached(&state, self.plan.safe_limit) {
            return;
        }
        let mut added = false;
        for chunk in chunks {
            state.pending_chunks.push_back(chunk);
            added = true;
        }
        if added {
            state.generation = state.generation.wrapping_add(1);
            let _ = self.watch_tx.send(state.generation);
        }
    }

    async fn next_work(
        &self,
        watch_rx: &mut watch::Receiver<u64>,
    ) -> Result<Option<(WorkItem, Arc<RuntimeMeta>)>> {
        loop {
            check_interrupt()?;
            let mut should_init = false;
            let mut should_wait = false;

            {
                let mut state = self.state.lock();
                if Self::limit_reached(&state, self.plan.safe_limit) {
                    return Ok(None);
                }

                match &state.init {
                    InitState::Failed(err) => return Err(err.clone()),
                    InitState::Uninitialized => {
                        state.init = InitState::Initializing;
                        should_init = true;
                    }
                    InitState::Initializing => {
                        watch_rx.borrow_and_update();
                        should_wait = true;
                    }
                    InitState::Ready => {
                        let runtime = state
                            .runtime
                            .as_ref()
                            .expect("runtime initialized when Ready")
                            .clone();
                        if let Some(chunk) = state.pending_chunks.pop_front() {
                            return Ok(Some((WorkItem::Chunk(chunk), runtime)));
                        }
                        if let Some(db) = state.pending_dbs.pop_front() {
                            state.active_db_listers += 1;
                            return Ok(Some((WorkItem::Db(db), runtime)));
                        }
                        if state.active_db_listers == 0 {
                            return Ok(None);
                        }
                        watch_rx.borrow_and_update();
                        should_wait = true;
                    }
                }
            }

            if should_init {
                match self.initialize().await {
                    Ok((runtime, dbs, chunks)) => {
                        let mut state = self.state.lock();
                        state.runtime = Some(Arc::new(runtime));
                        state.pending_dbs = dbs;
                        state.pending_chunks = chunks;
                        state.init = InitState::Ready;
                        state.generation = state.generation.wrapping_add(1);
                        let _ = self.watch_tx.send(state.generation);
                    }
                    Err(err) => {
                        let mut state = self.state.lock();
                        state.init = InitState::Failed(err.clone());
                        state.generation = state.generation.wrapping_add(1);
                        let _ = self.watch_tx.send(state.generation);
                        return Err(err);
                    }
                }
                continue;
            }

            if should_wait {
                let _ = watch_rx.changed().await;
            }
        }
    }

    async fn initialize(&self) -> Result<(RuntimeMeta, VecDeque<DbTask>, VecDeque<ChunkTask>)> {
        let stats_concurrency =
            (self.ctx.get_settings().get_max_storage_io_requests()? as usize).max(1);
        if self.plan.safe_limit == Some(0) {
            return Ok((
                RuntimeMeta {
                    visibility: VisibilityMode::NoCheck,
                    owners: OwnerMode::None,
                    table_names: Vec::new(),
                    stats_concurrency,
                },
                VecDeque::new(),
                VecDeque::new(),
            ));
        }

        let catalog_mgr = CatalogManager::instance();
        let catalog = catalog_mgr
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
                    visibility: VisibilityMode::NoCheck,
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
            let all_names = ext_catalog
                .list_tables_names(&self.tenant, &ext_db_name)
                .await?;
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
                    names: batch,
                });
            }
            return Ok((
                RuntimeMeta {
                    visibility: VisibilityMode::NoCheck,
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
        let user_api = UserApiProvider::instance();

        let (visibility, owners) = if is_external {
            (VisibilityMode::NoCheck, OwnerMode::None)
        } else {
            let grants_checker = self.ctx.get_visibility_checker(true, Object::All).await?;
            if grants_checker.has_global_db_table_privilege() {
                let owner_mode = if !self.plan.get_owner_field {
                    OwnerMode::None
                } else if bounded_filter && !WITH_HISTORY {
                    OwnerMode::BatchMget
                } else {
                    let all_owners = user_api
                        .list_ownerships(&self.tenant)
                        .await
                        .unwrap_or_default();
                    OwnerMode::Preloaded(Arc::new(all_owners))
                };
                (VisibilityMode::NoCheck, owner_mode)
            } else {
                let effective_roles = self.ctx.get_all_effective_roles().await?;
                let can_use_optimized = !WITH_HISTORY
                    && bounded_filter
                    && !self.ctx.ownerships_listed()
                    && !has_table_name_grants(&self.ctx.get_current_user()?, &effective_roles);
                if can_use_optimized {
                    let owner_mode = if self.plan.get_owner_field {
                        OwnerMode::BatchMget
                    } else {
                        OwnerMode::None
                    };
                    (
                        VisibilityMode::Optimized {
                            grants_checker,
                            effective_roles: Arc::new(effective_roles),
                            tenant: self.tenant.clone(),
                        },
                        owner_mode,
                    )
                } else {
                    let checker = self.ctx.get_visibility_checker(false, Object::All).await?;
                    let owner_mode = if self.plan.get_owner_field {
                        let all_owners = user_api
                            .list_ownerships(&self.tenant)
                            .await
                            .unwrap_or_default();
                        OwnerMode::Preloaded(Arc::new(all_owners))
                    } else {
                        OwnerMode::None
                    };
                    (VisibilityMode::Preloaded(checker), owner_mode)
                }
            }
        };

        let dbs = self
            .resolve_databases(&catalog, &ctl_name, &visibility)
            .await?;

        let mut db_tasks = VecDeque::with_capacity(dbs.len());
        for db in dbs {
            let db_id = db.get_db_info().database_id.db_id;
            let db_name = db.name().to_string();
            let db_visible = match &visibility {
                VisibilityMode::NoCheck | VisibilityMode::Optimized { .. } => true,
                VisibilityMode::Preloaded(checker) => {
                    checker.check_database_visibility(&ctl_name, &db_name, db_id)
                }
            };
            if db_visible {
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

    async fn resolve_databases(
        &self,
        catalog: &Arc<dyn Catalog>,
        ctl_name: &str,
        visibility: &VisibilityMode,
    ) -> Result<Vec<Arc<dyn Database>>> {
        if !self.plan.db_names.is_empty() {
            let idents: Vec<DatabaseNameIdent> = self
                .plan
                .db_names
                .iter()
                .map(|name| DatabaseNameIdent::new(&self.tenant, name))
                .collect();
            return match catalog.mget_databases(&self.tenant, &idents).await {
                Ok(dbs) => Ok(dbs),
                Err(err) if catalog.is_external() => {
                    let msg = format!("Get databases failed on catalog {}: {}", ctl_name, err);
                    warn!("{}", msg);
                    self.ctx.push_warning(msg);
                    Ok(Vec::new())
                }
                Err(err) => Err(err),
            };
        }

        let default_catalog = catalog.info().catalog_type() == CatalogType::Default;
        if default_catalog {
            if let VisibilityMode::Preloaded(checker) = visibility {
                if let Some(catalog_dbs) = checker.get_visibility_database() {
                    let mut final_dbs = Vec::new();
                    for (vis_ctl_name, dbs) in catalog_dbs {
                        if ctl_name == vis_ctl_name {
                            let mut db_names: Vec<String> = dbs
                                .iter()
                                .filter_map(|(name, _)| (*name).map(str::to_string))
                                .collect();
                            let db_ids: Vec<u64> =
                                dbs.iter().filter_map(|(_, id)| (*id).copied()).collect();
                            if !db_ids.is_empty() {
                                match catalog
                                    .mget_database_names_by_ids(&self.tenant, &db_ids)
                                    .await
                                {
                                    Ok(resolved) => {
                                        db_names.extend(resolved.into_iter().flatten());
                                    }
                                    Err(_) => {
                                        warn!("Failed to get database name by id: {}", ctl_name);
                                    }
                                }
                            }
                            let idents: Vec<DatabaseNameIdent> = db_names
                                .iter()
                                .map(|name| DatabaseNameIdent::new(&self.tenant, name))
                                .collect();
                            final_dbs.extend(catalog.mget_databases(&self.tenant, &idents).await?);
                        }
                    }
                    return Ok(final_dbs);
                }
            }
        }

        match catalog.list_databases(&self.tenant).await {
            Ok(dbs) => Ok(dbs),
            Err(err) => {
                let msg = format!("List databases failed on catalog {}: {}", ctl_name, err);
                warn!("{}", msg);
                self.ctx.push_warning(msg);
                Ok(Vec::new())
            }
        }
    }

    async fn process_db_task(
        &self,
        db_task: DbTask,
        runtime: &RuntimeMeta,
    ) -> Result<Option<ReadyBatch>> {
        let _guard = ActiveDbListerGuard { shared: self };
        let mock_table = db_task.catalog.is_external() && self.plan.only_get_name;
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
                    let db_owned_in_optimized =
                        if ids.len() > BATCH_SIZE {
                            match &runtime.visibility {
                                VisibilityMode::Optimized {
                                    effective_roles,
                                    tenant,
                                    ..
                                } => {
                                    let db_ownership = UserApiProvider::instance()
                                        .get_ownership(tenant, &OwnershipObject::Database {
                                            catalog_name: db_task.catalog_name.clone(),
                                            db_id: db_task.db_id,
                                        })
                                        .await?;
                                    Some(db_ownership.is_some_and(|o| {
                                        is_role_owner(Some(&o.role), effective_roles)
                                    }))
                                }
                                _ => None,
                            }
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
                        self.enqueue_chunks(rest_chunks);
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

        // 3. Full database table listing path (`system`/`information_schema`, `WITH_HISTORY`,
        // `SharedDatabase`, or external catalogs).
        let listed = Self::list_all_tables_in_db(
            &db_task.catalog,
            &self.tenant,
            &db_task.db_name,
            mock_table,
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
    ) -> Result<Vec<Arc<dyn Table>>> {
        if !mock_table {
            if WITH_HISTORY {
                catalog.list_tables_history(tenant, database_name).await
            } else {
                catalog.list_tables(tenant, database_name).await
            }
        } else {
            let names = catalog.list_tables_names(tenant, database_name).await?;
            let engine = match catalog.info().catalog_type() {
                CatalogType::Default => {
                    return Err(ErrorCode::Internal(
                        "Catalog type is Default, can not mock table".to_string(),
                    ));
                }
                CatalogType::Iceberg => "Iceberg",
                CatalogType::Paimon => "Paimon",
                CatalogType::Hive => "Hive",
            };

            let mut res = Vec::with_capacity(names.len());
            for name in names {
                let info = TableInfo {
                    ident: TableIdent::new(0, 0),
                    desc: format!("'{}'.'{}'", database_name, name),
                    name,
                    meta: TableMeta {
                        engine: engine.to_string(),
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

        ids = self
            .filter_visible_ids(
                &catalog_name,
                &db_name,
                db_id,
                ids,
                db_owned_in_optimized,
                &runtime.visibility,
            )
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

        let claimed = self.claim_rows(tables.len());
        if claimed == 0 {
            return Ok(None);
        }
        tables.truncate(claimed);

        self.prepare_ready_tables_batch(catalog_name, db_name, db_id, tables, refresh, runtime)
            .await
            .map(Some)
    }

    async fn filter_visible_ids(
        &self,
        catalog_name: &str,
        db_name: &str,
        db_id: u64,
        mut ids: Vec<(String, u64)>,
        db_owned_in_optimized: Option<bool>,
        visibility: &VisibilityMode,
    ) -> Result<Vec<(String, u64)>> {
        match visibility {
            VisibilityMode::NoCheck => Ok(ids),
            VisibilityMode::Preloaded(checker) => {
                ids.retain(|(name, table_id)| {
                    checker.check_table_visibility(catalog_name, db_name, name, db_id, *table_id)
                });
                Ok(ids)
            }
            VisibilityMode::Optimized {
                grants_checker,
                effective_roles,
                tenant,
            } => {
                if db_owned_in_optimized == Some(true) {
                    return Ok(ids);
                }
                let targets: Vec<TableVisibilityTarget<'_>> = ids
                    .iter()
                    .map(|(name, id)| TableVisibilityTarget {
                        table_name: name,
                        table_id: *id,
                    })
                    .collect();

                if db_owned_in_optimized == Some(false) {
                    // DB ownership already checked false; check grants first, then batch table ownerships.
                    let mut visible_idx = Vec::with_capacity(targets.len());
                    let mut unresolved = Vec::new();
                    for (i, t) in targets.iter().enumerate() {
                        if grants_checker.check_table_visibility(
                            catalog_name,
                            db_name,
                            t.table_name,
                            db_id,
                            t.table_id,
                        ) {
                            visible_idx.push(i);
                        } else {
                            unresolved.push(i);
                        }
                    }
                    if !unresolved.is_empty() {
                        let objects: Vec<OwnershipObject> = unresolved
                            .iter()
                            .map(|&idx| OwnershipObject::Table {
                                catalog_name: catalog_name.to_string(),
                                db_id,
                                table_id: targets[idx].table_id,
                            })
                            .collect();
                        let ownerships = UserApiProvider::instance()
                            .mget_ownerships(tenant, &objects)
                            .await?;
                        for (idx, owner) in unresolved.into_iter().zip(ownerships) {
                            if owner.is_some_and(|o| is_role_owner(Some(&o.role), effective_roles))
                            {
                                visible_idx.push(idx);
                            }
                        }
                        visible_idx.sort_unstable();
                    }
                    Ok(visible_idx
                        .into_iter()
                        .map(|i| std::mem::take(&mut ids[i]))
                        .collect())
                } else {
                    let visible = filter_db_tables_by_visibility(
                        grants_checker,
                        effective_roles,
                        tenant,
                        catalog_name,
                        db_name,
                        db_id,
                        &targets,
                    )
                    .await?;
                    Ok(visible
                        .into_iter()
                        .map(|i| std::mem::take(&mut ids[i]))
                        .collect())
                }
            }
        }
    }

    async fn split_and_prepare_loaded_tables(
        &self,
        catalog_name: &str,
        db_name: &str,
        db_id: u64,
        refresh: bool,
        mut tables: Vec<Arc<dyn Table>>,
        runtime: &RuntimeMeta,
    ) -> Result<Option<ReadyBatch>> {
        let keep = Self::filter();
        tables.retain(|t| {
            keep.keep(t.get_table_info())
                && !is_invisible_history_table(catalog_name, db_name, t.name())
        });
        if tables.is_empty() {
            return Ok(None);
        }

        let visible_tables = match &runtime.visibility {
            VisibilityMode::NoCheck => tables,
            VisibilityMode::Preloaded(checker) => tables
                .into_iter()
                .filter(|t| {
                    checker.check_table_visibility(
                        catalog_name,
                        db_name,
                        t.name(),
                        db_id,
                        t.get_id(),
                    )
                })
                .collect(),
            VisibilityMode::Optimized {
                grants_checker,
                effective_roles,
                tenant,
            } => {
                let targets: Vec<TableVisibilityTarget<'_>> = tables
                    .iter()
                    .map(|t| TableVisibilityTarget {
                        table_name: t.name(),
                        table_id: t.get_id(),
                    })
                    .collect();
                let visible_idx = filter_db_tables_by_visibility(
                    grants_checker,
                    effective_roles,
                    tenant,
                    catalog_name,
                    db_name,
                    db_id,
                    &targets,
                )
                .await?;
                visible_idx.into_iter().map(|i| tables[i].clone()).collect()
            }
        };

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
            self.enqueue_chunks(rest_chunks);
        }

        let claimed = self.claim_rows(first_batch.len());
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
        let watch_rx = shared.subscribe();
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

        #[cfg(debug_assertions)]
        {
            use databend_common_expression::types::DataType;
            let data_types: Vec<DataType> = block.columns().iter().map(|v| v.data_type()).collect();
            let schema_types: Vec<DataType> = self
                .shared
                .schema
                .fields()
                .iter()
                .map(|f| f.data_type().into())
                .collect();
            assert_eq!(
                data_types, schema_types,
                "data_types: {:?}, schema_types: {:?}",
                data_types, schema_types
            );
        }

        let bytes = block.memory_size();
        self.scan_progress.incr(&ProgressValues {
            rows: block.num_rows(),
            bytes,
        });
        Profile::record_usize_profile(ProfileStatisticsName::ScanBytes, bytes);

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

            let Some((work, runtime)) = self.shared.next_work(&mut self.watch_rx).await? else {
                self.state = SourceState::Finished;
                return Ok(());
            };

            let maybe_batch = match work {
                WorkItem::Db(db_task) => self.shared.process_db_task(db_task, &runtime).await?,
                WorkItem::Chunk(ChunkTask::TableIds {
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
                WorkItem::Chunk(ChunkTask::LoadedTables {
                    catalog_name,
                    db_name,
                    db_id,
                    mut tables,
                    refresh,
                }) => {
                    let claimed = self.shared.claim_rows(tables.len());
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
                WorkItem::Chunk(ChunkTask::ExternalNames {
                    catalog_name,
                    db_name,
                    mut names,
                }) => {
                    let claimed = self.shared.claim_rows(names.len());
                    if claimed == 0 {
                        None
                    } else {
                        names.truncate(claimed);
                        Some(ReadyBatch::ExternalNames {
                            catalog_name,
                            db_name,
                            names,
                        })
                    }
                }
            };

            if let Some(batch) = maybe_batch {
                if batch.num_rows() > 0 {
                    self.state = SourceState::BuildSync(batch);
                    return Ok(());
                }
            }
        }
    }
}
