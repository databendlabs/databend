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
use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::catalog::CatalogManager;
use databend_common_catalog::database::Database;
use databend_common_catalog::database::TableInfoFilter;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FunctionContext;
use databend_common_expression::TableField;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::infer_table_schema;
use databend_common_meta_app::principal::OwnershipObject;
use databend_common_meta_app::principal::RoleInfo;
use databend_common_meta_app::schema::CatalogType;
use databend_common_meta_app::schema::database_name_ident::DatabaseNameIdent;
use databend_common_meta_app::tenant::Tenant;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_pipeline::core::check_interrupt;
use databend_common_sql::Planner;
use databend_common_storages_basic::view_table::QUERY;
use databend_common_storages_basic::view_table::VIEW_ENGINE;
use databend_common_storages_stream::stream_table::STREAM_ENGINE;
use databend_common_storages_stream::stream_table::StreamTable;
use databend_common_users::GrantObjectVisibilityChecker;
use databend_common_users::Object;
use databend_common_users::TableVisibilityTarget;
use databend_common_users::UserApiProvider;
use databend_common_users::filter_db_tables_by_visibility;
use databend_common_users::has_table_name_grants;
use databend_common_users::is_invisible_history_table;
use databend_common_users::is_role_owner;
use log::warn;
use parking_lot::Mutex;
use tokio::sync::watch;

use super::block_builder::ReadyColumnsBatch;
use super::block_builder::ResolvedTableColumns;
use super::block_builder::build_columns_batch_block;
use super::plan::ColumnsScanPlan;
use crate::util::NameFilter;
use crate::util::disable_catalog_refresh;
use crate::util::should_use_optimized_visibility_path;

/// Base tables loaded per chunk (~256 * 20 = ~5,120 columns per DataBlock).
const TABLE_CHUNK_SIZE: usize = 256;
/// Views bound per chunk so `LIMIT 100` over 50k+ views stops after <= 16 view binds.
const VIEW_CHUNK_SIZE: usize = 16;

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

struct DbTask {
    catalog: Arc<dyn Catalog>,
    catalog_name: String,
    db: Arc<dyn Database>,
    db_name: String,
    db_id: u64,
}

enum ChunkTask {
    TableIds {
        catalog: Arc<dyn Catalog>,
        catalog_name: String,
        db: Arc<dyn Database>,
        db_name: String,
        db_id: u64,
        ids: Vec<(String, u64)>,
        db_owned_in_optimized: Option<bool>,
    },
    LoadedTables {
        catalog: Arc<dyn Catalog>,
        catalog_name: String,
        db_name: String,
        tables: Vec<Arc<dyn Table>>,
    },
    Views {
        db_name: String,
        views: Vec<Arc<dyn Table>>,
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
    table_names: Vec<String>,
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

pub(super) struct ColumnsScanShared {
    ctx: Arc<dyn TableContext>,
    tenant: Tenant,
    catalog_name: String,
    pub(super) schema: TableSchemaRef,
    func_ctx: FunctionContext,
    pub(super) plan: ColumnsScanPlan,
    state: Mutex<QueueState>,
    watch_tx: watch::Sender<u64>,
    watch_rx: watch::Receiver<u64>,
}

struct ActiveDbListerGuard<'a> {
    shared: &'a ColumnsScanShared,
}

impl Drop for ActiveDbListerGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.shared.state.lock();
        state.active_db_listers = state.active_db_listers.saturating_sub(1);
        state.generation = state.generation.wrapping_add(1);
        let _ = self.shared.watch_tx.send(state.generation);
    }
}

impl ColumnsScanShared {
    pub fn new(
        ctx: Arc<dyn TableContext>,
        catalog_name: String,
        schema: TableSchemaRef,
        func_ctx: FunctionContext,
        plan: ColumnsScanPlan,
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
        if self.plan.table_only_filter
            && self
                .plan
                .pushed_limit
                .is_some_and(|limit| limit <= TABLE_CHUNK_SIZE)
        {
            return Ok(1);
        }
        if self.plan.db_names.len() == 1
            && !self.plan.table_names.is_empty()
            && self.plan.table_names.len() <= VIEW_CHUNK_SIZE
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

    fn name_filter(&self) -> Option<NameFilter<'_>> {
        self.plan
            .filter_expr
            .as_ref()
            .map(|filter| NameFilter::for_table(filter, &self.func_ctx))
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
                    Ok((runtime, dbs)) => {
                        let mut state = self.state.lock();
                        state.runtime = Some(Arc::new(runtime));
                        state.pending_dbs = dbs;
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

    async fn initialize(&self) -> Result<(RuntimeMeta, VecDeque<DbTask>)> {
        if self.plan.safe_limit == Some(0) {
            return Ok((
                RuntimeMeta {
                    visibility: VisibilityMode::NoCheck,
                    table_names: Vec::new(),
                },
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

        let refresh = self.ctx.get_settings().get_enable_table_schema_refresh()?;
        let catalog = if refresh {
            catalog
        } else {
            disable_catalog_refresh(catalog)?
        };
        let ctl_name = catalog.name();

        let visibility = if catalog.is_external() {
            VisibilityMode::NoCheck
        } else {
            let grants_checker = self.ctx.get_visibility_checker(true, Object::All).await?;
            if grants_checker.has_global_db_table_privilege() {
                VisibilityMode::NoCheck
            } else {
                let bounded_filter = should_use_optimized_visibility_path(
                    self.plan.db_names.len(),
                    self.plan.table_names.len(),
                );
                let effective_roles = self.ctx.get_all_effective_roles().await?;
                let can_use_optimized = bounded_filter
                    && !self.ctx.ownerships_listed()
                    && !has_table_name_grants(&self.ctx.get_current_user()?, &effective_roles);
                if can_use_optimized {
                    VisibilityMode::Optimized {
                        grants_checker,
                        effective_roles: Arc::new(effective_roles),
                        tenant: self.tenant.clone(),
                    }
                } else {
                    let checker = self.ctx.get_visibility_checker(false, Object::All).await?;
                    VisibilityMode::Preloaded(checker)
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
                });
            }
        }

        let table_names: Vec<String> = self.plan.table_names.iter().cloned().collect();
        Ok((
            RuntimeMeta {
                visibility,
                table_names,
            },
            db_tasks,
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
                    warn!("Get databases failed on catalog {}: {}", ctl_name, err);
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

        catalog.list_databases(&self.tenant).await
    }

    async fn process_db_task(
        &self,
        db_task: DbTask,
        runtime: &RuntimeMeta,
    ) -> Result<Option<ReadyColumnsBatch>> {
        let _guard = ActiveDbListerGuard { shared: self };

        // 1. Explicit table name filter path.
        if !runtime.table_names.is_empty() {
            let tables = match db_task
                .catalog
                .mget_tables(&self.tenant, &db_task.db_name, &runtime.table_names)
                .await
            {
                Ok(t) => t,
                Err(err) => {
                    warn!(
                        "Failed to get tables in database {}: {}",
                        db_task.db_name, err
                    );
                    return Ok(None);
                }
            };
            let visible = self
                .filter_visible_loaded_tables(
                    &db_task.catalog_name,
                    &db_task.db_name,
                    db_task.db_id,
                    tables,
                    runtime,
                )
                .await?;
            return self
                .split_and_resolve_tables(
                    &db_task.catalog,
                    &db_task.catalog_name,
                    &db_task.db_name,
                    visible,
                    runtime,
                )
                .await;
        }

        // 2. Chunked ID-listing path (`DefaultDatabase`): splits 100k+ tables/views into
        // bounded chunks so `LIMIT` and `LIKE` pre-filtering never load all 100k TableInfos.
        match db_task.db.list_table_ids().await {
            Ok(Some(ids)) => {
                if ids.is_empty() {
                    return Ok(None);
                }
                let db_owned_in_optimized = if ids.len() > TABLE_CHUNK_SIZE {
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
                            Some(
                                db_ownership
                                    .is_some_and(|o| is_role_owner(Some(&o.role), effective_roles)),
                            )
                        }
                        _ => None,
                    }
                } else {
                    None
                };

                let mut iter = ids.into_iter();
                let first_ids: Vec<(String, u64)> = iter.by_ref().take(TABLE_CHUNK_SIZE).collect();
                let mut rest_chunks = Vec::new();
                loop {
                    let chunk: Vec<(String, u64)> = iter.by_ref().take(TABLE_CHUNK_SIZE).collect();
                    if chunk.is_empty() {
                        break;
                    }
                    rest_chunks.push(ChunkTask::TableIds {
                        catalog: db_task.catalog.clone(),
                        catalog_name: db_task.catalog_name.clone(),
                        db: db_task.db.clone(),
                        db_name: db_task.db_name.clone(),
                        db_id: db_task.db_id,
                        ids: chunk,
                        db_owned_in_optimized,
                    });
                }
                if !rest_chunks.is_empty() {
                    self.enqueue_chunks(rest_chunks);
                }

                return self
                    .process_id_chunk(
                        db_task.catalog,
                        db_task.catalog_name,
                        db_task.db,
                        db_task.db_name,
                        db_task.db_id,
                        first_ids,
                        db_owned_in_optimized,
                        runtime,
                    )
                    .await;
            }
            Ok(None) => {}
            Err(err) => {
                warn!(
                    "Failed to get tables in database {}: {}",
                    db_task.db_name, err
                );
                return Ok(None);
            }
        }

        // 3. Full database table listing path (`system`, `information_schema`, `SharedDatabase`,
        // or external catalogs).
        let tables = match db_task
            .catalog
            .list_tables(&self.tenant, &db_task.db_name)
            .await
        {
            Ok(t) => t,
            Err(err) => {
                warn!(
                    "Failed to get tables in database {}: {}",
                    db_task.db_name, err
                );
                return Ok(None);
            }
        };
        let visible = self
            .filter_visible_loaded_tables(
                &db_task.catalog_name,
                &db_task.db_name,
                db_task.db_id,
                tables,
                runtime,
            )
            .await?;
        self.split_and_resolve_tables(
            &db_task.catalog,
            &db_task.catalog_name,
            &db_task.db_name,
            visible,
            runtime,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn process_id_chunk(
        &self,
        catalog: Arc<dyn Catalog>,
        catalog_name: String,
        db: Arc<dyn Database>,
        db_name: String,
        db_id: u64,
        mut ids: Vec<(String, u64)>,
        db_owned_in_optimized: Option<bool>,
        runtime: &RuntimeMeta,
    ) -> Result<Option<ReadyColumnsBatch>> {
        ids.retain(|(name, _)| !is_invisible_history_table(&catalog_name, &db_name, name));
        if ids.is_empty() {
            return Ok(None);
        }

        if let Some(name_filter) = self.name_filter() {
            ids = name_filter.select(&db_name, ids).await;
            if ids.is_empty() {
                return Ok(None);
            }
        }

        ids = self
            .filter_visible_ids(
                &catalog_name,
                &db_name,
                db_id,
                ids,
                db_owned_in_optimized,
                runtime,
            )
            .await?;
        if ids.is_empty() {
            return Ok(None);
        }

        let tables = match db.list_tables_by_ids(ids, TableInfoFilter::All).await {
            Ok(tables) => tables,
            Err(err) => {
                warn!("Failed to get tables in database {}: {}", db_name, err);
                return Ok(None);
            }
        };

        self.split_and_resolve_tables(&catalog, &catalog_name, &db_name, tables, runtime)
            .await
    }

    async fn filter_visible_ids(
        &self,
        catalog_name: &str,
        db_name: &str,
        db_id: u64,
        mut ids: Vec<(String, u64)>,
        db_owned_in_optimized: Option<bool>,
        runtime: &RuntimeMeta,
    ) -> Result<Vec<(String, u64)>> {
        match &runtime.visibility {
            VisibilityMode::NoCheck => Ok(ids),
            VisibilityMode::Preloaded(checker) => {
                ids.retain(|(name, id)| {
                    checker.check_table_visibility(catalog_name, db_name, name, db_id, *id)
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
                let targets: Vec<TableVisibilityTarget> = ids
                    .iter()
                    .map(|(name, id)| TableVisibilityTarget {
                        table_name: name.as_str(),
                        table_id: *id,
                    })
                    .collect();

                let visible_indices = if db_owned_in_optimized == Some(false) {
                    Self::filter_table_owners_only(
                        grants_checker,
                        effective_roles,
                        tenant,
                        catalog_name,
                        db_name,
                        db_id,
                        &targets,
                    )
                    .await?
                } else {
                    filter_db_tables_by_visibility(
                        grants_checker,
                        effective_roles,
                        tenant,
                        catalog_name,
                        db_name,
                        db_id,
                        &targets,
                    )
                    .await?
                };

                Ok(visible_indices
                    .into_iter()
                    .map(|i| std::mem::take(&mut ids[i]))
                    .collect())
            }
        }
    }

    async fn filter_table_owners_only(
        checker: &GrantObjectVisibilityChecker,
        effective_roles: &[RoleInfo],
        tenant: &Tenant,
        catalog_name: &str,
        db_name: &str,
        db_id: u64,
        targets: &[TableVisibilityTarget<'_>],
    ) -> Result<Vec<usize>> {
        let mut visible = Vec::with_capacity(targets.len());
        let mut unresolved = Vec::new();
        for (idx, t) in targets.iter().enumerate() {
            if checker.check_table_visibility(
                catalog_name,
                db_name,
                t.table_name,
                db_id,
                t.table_id,
            ) {
                visible.push(idx);
            } else {
                unresolved.push(idx);
            }
        }
        if unresolved.is_empty() {
            return Ok(visible);
        }

        let user_api = UserApiProvider::instance();
        for batch in unresolved.chunks(databend_common_users::MGET_OWNERSHIP_BATCH_SIZE) {
            let objects: Vec<OwnershipObject> = batch
                .iter()
                .map(|&idx| OwnershipObject::Table {
                    catalog_name: catalog_name.to_string(),
                    db_id,
                    table_id: targets[idx].table_id,
                })
                .collect();
            let ownerships = user_api.mget_ownerships(tenant, &objects).await?;
            for (&idx, ownership) in batch.iter().zip(ownerships) {
                if let Some(owner) = ownership
                    && is_role_owner(Some(&owner.role), effective_roles)
                {
                    visible.push(idx);
                }
            }
        }
        visible.sort_unstable();
        Ok(visible)
    }

    async fn filter_visible_loaded_tables(
        &self,
        catalog_name: &str,
        db_name: &str,
        db_id: u64,
        mut tables: Vec<Arc<dyn Table>>,
        runtime: &RuntimeMeta,
    ) -> Result<Vec<Arc<dyn Table>>> {
        tables.retain(|t| !is_invisible_history_table(catalog_name, db_name, t.name()));
        if tables.is_empty() {
            return Ok(tables);
        }
        match &runtime.visibility {
            VisibilityMode::NoCheck => Ok(tables),
            VisibilityMode::Preloaded(checker) => {
                tables.retain(|t| {
                    checker.check_table_visibility(
                        catalog_name,
                        db_name,
                        t.name(),
                        db_id,
                        t.get_id(),
                    )
                });
                Ok(tables)
            }
            VisibilityMode::Optimized {
                grants_checker,
                effective_roles,
                tenant,
            } => {
                let targets: Vec<TableVisibilityTarget> = tables
                    .iter()
                    .map(|t| TableVisibilityTarget {
                        table_name: t.name(),
                        table_id: t.get_id(),
                    })
                    .collect();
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
                Ok(visible.into_iter().map(|i| tables[i].clone()).collect())
            }
        }
    }

    /// Split `tables` into bounded base/stream chunks (`TABLE_CHUNK_SIZE`) and view chunks
    /// (`VIEW_CHUNK_SIZE`), enqueueing extra chunks for parallel consumption and returning the
    /// first non-empty resolved batch.
    async fn split_and_resolve_tables(
        &self,
        catalog: &Arc<dyn Catalog>,
        catalog_name: &str,
        db_name: &str,
        tables: Vec<Arc<dyn Table>>,
        runtime: &RuntimeMeta,
    ) -> Result<Option<ReadyColumnsBatch>> {
        if tables.is_empty() {
            return Ok(None);
        }

        let mut base_and_streams = Vec::new();
        let mut views = Vec::new();
        for table in tables {
            if table.engine() == VIEW_ENGINE {
                views.push(table);
            } else {
                base_and_streams.push(table);
            }
        }

        let mut extra_chunks = Vec::new();

        let first_non_views = if !base_and_streams.is_empty() {
            let mut iter = base_and_streams.into_iter();
            let first: Vec<Arc<dyn Table>> = iter.by_ref().take(TABLE_CHUNK_SIZE).collect();
            loop {
                let rest: Vec<Arc<dyn Table>> = iter.by_ref().take(TABLE_CHUNK_SIZE).collect();
                if rest.is_empty() {
                    break;
                }
                extra_chunks.push(ChunkTask::LoadedTables {
                    catalog: catalog.clone(),
                    catalog_name: catalog_name.to_string(),
                    db_name: db_name.to_string(),
                    tables: rest,
                });
            }
            Some(first)
        } else {
            None
        };

        let first_views = if !views.is_empty() {
            let mut iter = views.into_iter();
            let first = if first_non_views.is_none() {
                Some(
                    iter.by_ref()
                        .take(VIEW_CHUNK_SIZE)
                        .collect::<Vec<Arc<dyn Table>>>(),
                )
            } else {
                None
            };
            loop {
                let rest: Vec<Arc<dyn Table>> = iter.by_ref().take(VIEW_CHUNK_SIZE).collect();
                if rest.is_empty() {
                    break;
                }
                extra_chunks.push(ChunkTask::Views {
                    db_name: db_name.to_string(),
                    views: rest,
                });
            }
            first
        } else {
            None
        };

        if !extra_chunks.is_empty() {
            self.enqueue_chunks(extra_chunks);
        }

        if let Some(non_views) = first_non_views {
            return self
                .resolve_non_view_chunk(catalog, catalog_name, db_name, non_views, runtime)
                .await;
        }
        if let Some(view_batch) = first_views {
            return self
                .resolve_views_chunk(db_name.to_string(), view_batch, runtime)
                .await;
        }
        Ok(None)
    }

    async fn resolve_non_view_chunk(
        &self,
        catalog: &Arc<dyn Catalog>,
        catalog_name: &str,
        db_name: &str,
        tables: Vec<Arc<dyn Table>>,
        runtime: &RuntimeMeta,
    ) -> Result<Option<ReadyColumnsBatch>> {
        let has_streams = tables.iter().any(|t| t.engine() == STREAM_ENGINE);
        let stream_sources = if has_streams {
            self.collect_chunk_stream_sources(catalog, catalog_name, &tables, runtime)
                .await?
        } else {
            HashMap::new()
        };

        let mut resolved = Vec::with_capacity(tables.len());
        let mut total_cols = 0usize;
        for table in tables {
            if table.engine() == STREAM_ENGINE {
                if let Some(source) = stream_sources.get(&table.get_id()) {
                    let schema = source.schema();
                    total_cols += schema.fields().len();
                    resolved.push(ResolvedTableColumns::Stream {
                        database_name: db_name.to_string(),
                        table_name: table.name().to_string(),
                        source_schema: schema,
                    });
                }
            } else {
                total_cols += table.get_table_info().meta.schema.fields().len();
                resolved.push(ResolvedTableColumns::Table {
                    database_name: db_name.to_string(),
                    table,
                });
            }
        }

        if total_cols == 0 {
            return Ok(None);
        }
        let claimed = self.claim_rows(total_cols);
        if claimed == 0 {
            return Ok(None);
        }
        Ok(Some(ReadyColumnsBatch::new(resolved, Some(claimed))))
    }

    async fn collect_chunk_stream_sources(
        &self,
        catalog: &Arc<dyn Catalog>,
        catalog_name: &str,
        tables: &[Arc<dyn Table>],
        runtime: &RuntimeMeta,
    ) -> Result<HashMap<u64, Arc<dyn Table>>> {
        #[derive(Default)]
        struct Sources {
            tables: Vec<Arc<dyn Table>>,
            stream_ids: HashMap<u64, Vec<u64>>,
        }

        let mut groups = HashMap::<(String, u64), Sources>::new();
        for table in tables {
            if table.engine() != STREAM_ENGINE {
                continue;
            }
            let stream = StreamTable::try_from_table(table.as_ref())?;
            let (source, src_db_name, src_db_id) = match stream
                .source_table_with_database(self.ctx.clone(), catalog.as_ref())
                .await
            {
                Ok(src) => src,
                Err(e) => {
                    warn!(
                        "failed to get columns for {}: {}",
                        table.get_table_info().desc,
                        e
                    );
                    continue;
                }
            };
            let group = groups.entry((src_db_name, src_db_id)).or_default();
            group
                .stream_ids
                .entry(source.get_id())
                .or_insert_with(|| {
                    group.tables.push(source);
                    Vec::new()
                })
                .push(table.get_id());
        }

        let mut visible = HashMap::new();
        for ((src_db_name, src_db_id), group) in groups {
            let vis_sources = self
                .filter_visible_loaded_tables(
                    catalog_name,
                    &src_db_name,
                    src_db_id,
                    group.tables,
                    runtime,
                )
                .await?;
            for source in vis_sources {
                for &stream_id in &group.stream_ids[&source.get_id()] {
                    visible.insert(stream_id, source.clone());
                }
            }
        }
        Ok(visible)
    }

    /// Resolve a bounded chunk of `VIEW` definitions in parallel across `GlobalQueryRuntime`
    /// worker threads using `Planner::bind_sql` (skipping MV rewrite and cost-based optimization
    /// while producing the exact bound output schema, completely off `GlobalIORuntime`).
    async fn resolve_views_chunk(
        &self,
        db_name: String,
        views: Vec<Arc<dyn Table>>,
        _runtime: &RuntimeMeta,
    ) -> Result<Option<ReadyColumnsBatch>> {
        if views.is_empty() {
            return Ok(None);
        }

        let bound_views = match GlobalQueryRuntime::try_instance() {
            Some(rt) => {
                let mut handles = Vec::with_capacity(views.len());
                for table in views {
                    let ctx = self.ctx.clone();
                    handles.push(rt.runtime().spawn(bind_one_view(ctx, table)));
                }
                let mut results = Vec::with_capacity(handles.len());
                for handle in handles {
                    let item = handle.await.map_err(|err| {
                        ErrorCode::Internal(format!("system.columns view bind task failed: {err}"))
                    })??;
                    results.push(item);
                }
                results
            }
            None => {
                let mut results = Vec::with_capacity(views.len());
                for table in views {
                    results.push(bind_one_view(self.ctx.clone(), table).await?);
                }
                results
            }
        };

        let mut resolved = Vec::with_capacity(bound_views.len());
        let mut total_cols = 0usize;
        for (table_name, fields) in bound_views {
            if !fields.is_empty() {
                total_cols += fields.len();
                resolved.push(ResolvedTableColumns::View {
                    database_name: db_name.clone(),
                    table_name,
                    fields,
                });
            }
        }

        if total_cols == 0 {
            return Ok(None);
        }
        let claimed = self.claim_rows(total_cols);
        if claimed == 0 {
            return Ok(None);
        }
        Ok(Some(ReadyColumnsBatch::new(resolved, Some(claimed))))
    }
}

async fn bind_one_view(
    ctx: Arc<dyn TableContext>,
    table: Arc<dyn Table>,
) -> Result<(String, Vec<TableField>)> {
    let table_name = table.name().to_string();
    let options = table.options().clone();
    let Some(query) = options.get(QUERY).cloned() else {
        return Ok((table_name, Vec::new()));
    };
    let mut planner = Planner::new(ctx).with_stored_definition(&options);
    let fields = match planner.bind_sql(&query).await {
        Ok(plan) => infer_table_schema(&plan.schema())?.fields().clone(),
        Err(e) => {
            warn!(
                "failed to get columns for {}: {}",
                table.get_table_info().desc,
                e
            );
            Vec::new()
        }
    };
    Ok((table_name, fields))
}

enum SourceState {
    FetchAsync,
    BuildSync(ReadyColumnsBatch),
    PushOutput(DataBlock),
    Finished,
}

pub(super) struct ColumnsTableSource {
    shared: Arc<ColumnsScanShared>,
    watch_rx: watch::Receiver<u64>,
    output: Arc<OutputPort>,
    scan_progress: Arc<Progress>,
    state: SourceState,
}

impl ColumnsTableSource {
    pub fn create(
        shared: Arc<ColumnsScanShared>,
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
impl Processor for ColumnsTableSource {
    fn name(&self) -> String {
        "system.columns".to_string()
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

        let block = build_columns_batch_block(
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
            assert_eq!(data_types, schema_types);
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
                    catalog,
                    catalog_name,
                    db,
                    db_name,
                    db_id,
                    ids,
                    db_owned_in_optimized,
                }) => {
                    self.shared
                        .process_id_chunk(
                            catalog,
                            catalog_name,
                            db,
                            db_name,
                            db_id,
                            ids,
                            db_owned_in_optimized,
                            &runtime,
                        )
                        .await?
                }
                WorkItem::Chunk(ChunkTask::LoadedTables {
                    catalog,
                    catalog_name,
                    db_name,
                    tables,
                }) => {
                    self.shared
                        .resolve_non_view_chunk(&catalog, &catalog_name, &db_name, tables, &runtime)
                        .await?
                }
                WorkItem::Chunk(ChunkTask::Views { db_name, views }) => {
                    self.shared
                        .resolve_views_chunk(db_name, views, &runtime)
                        .await?
                }
            };

            if let Some(batch) = maybe_batch {
                if batch.row_count > 0 {
                    self.state = SourceState::BuildSync(batch);
                    return Ok(());
                }
            }
        }
    }
}
