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
use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::catalog::CatalogManager;
use databend_common_catalog::database::Database;
use databend_common_catalog::database::TableInfoFilter;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FunctionContext;
use databend_common_expression::TableField;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::infer_table_schema;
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
use databend_common_users::is_invisible_history_table;
use futures::FutureExt;
use log::warn;
use tokio::sync::watch;

use super::block_builder::ReadyColumnsBatch;
use super::block_builder::ResolvedTableColumns;
use super::block_builder::build_columns_batch_block;
use super::plan::ColumnsScanPlan;
use crate::table::record_system_scan_block;
use crate::util::NameFilter;
use crate::util::disable_catalog_refresh;
use crate::visibility::CatalogVisibility;
use crate::visibility::should_use_optimized_visibility_path;
use crate::work_queue::CatalogWorkItem;
use crate::work_queue::CatalogWorkQueue;
use crate::work_queue::clamp_catalog_workers;

/// Base tables loaded per chunk (~256 * 20 = ~5,120 columns per DataBlock).
const TABLE_CHUNK_SIZE: usize = 256;
/// Views bound per chunk so `LIMIT 100` over 50k+ views stops after <= 16 view binds.
const VIEW_CHUNK_SIZE: usize = 16;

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
    ExternalNamesToLoad {
        catalog: Arc<dyn Catalog>,
        catalog_name: String,
        db_name: String,
        db_id: u64,
        names: Vec<String>,
    },
    Views {
        db_name: String,
        views: Vec<Arc<dyn Table>>,
    },
}

struct RuntimeMeta {
    visibility: CatalogVisibility,
    table_names: Vec<String>,
}

pub(super) struct ColumnsScanShared {
    ctx: Arc<dyn TableContext>,
    tenant: Tenant,
    catalog_name: String,
    pub(super) schema: TableSchemaRef,
    func_ctx: FunctionContext,
    pub(super) plan: ColumnsScanPlan,
    queue: Arc<CatalogWorkQueue<DbTask, ChunkTask, RuntimeMeta>>,
}

impl ColumnsScanShared {
    pub fn new(
        ctx: Arc<dyn TableContext>,
        catalog_name: String,
        schema: TableSchemaRef,
        func_ctx: FunctionContext,
        plan: ColumnsScanPlan,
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
        clamp_catalog_workers(&self.ctx)
    }

    fn name_filter(&self) -> Option<NameFilter<'_>> {
        self.plan
            .filter_expr
            .as_ref()
            .map(|filter| NameFilter::for_table(filter, &self.func_ctx))
    }

    async fn initialize(&self) -> Result<(RuntimeMeta, VecDeque<DbTask>, VecDeque<ChunkTask>)> {
        if self.plan.safe_limit == Some(0) {
            return Ok((
                RuntimeMeta {
                    visibility: CatalogVisibility::NoCheck,
                    table_names: Vec::new(),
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
        let refresh = self.ctx.get_settings().get_enable_table_schema_refresh()?;
        let catalog = if refresh {
            catalog
        } else {
            disable_catalog_refresh(catalog)?
        };
        let ctl_name = catalog.name();

        let bounded_filter = should_use_optimized_visibility_path(
            self.plan.db_names.len(),
            self.plan.table_names.len(),
        );
        let visibility =
            CatalogVisibility::resolve(&self.ctx, &catalog, bounded_filter, true).await?;

        let dbs = visibility
            .resolve_databases(
                &self.ctx,
                &catalog,
                &self.tenant,
                &ctl_name,
                &self.plan.db_names,
                false,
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
            VecDeque::new(),
        ))
    }

    async fn process_db_task(
        &self,
        db_task: DbTask,
        runtime: &RuntimeMeta,
    ) -> Result<Option<ReadyColumnsBatch>> {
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
            let visible = runtime
                .visibility
                .filter_loaded_tables(
                    &db_task.catalog_name,
                    &db_task.db_name,
                    db_task.db_id,
                    TableInfoFilter::All,
                    tables,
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
                    runtime
                        .visibility
                        .check_db_owned_in_optimized(&db_task.catalog_name, db_task.db_id)
                        .await?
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
                    self.queue.enqueue_chunks(rest_chunks);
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

        // 3. Chunked external-catalog table-name path (`Iceberg`, `Paimon`): pre-filter by
        // `NameFilter` and load `TABLE_CHUNK_SIZE` chunks via `mget_tables` so `LIMIT` and `LIKE`
        // queries over 100K–1M external tables never download every `metadata.json` upfront.
        if db_task.catalog.is_external() {
            let names = match db_task
                .catalog
                .list_tables_names(&self.tenant, &db_task.db_name)
                .await
            {
                Ok(n) => n,
                Err(err) => {
                    warn!(
                        "Failed to list table names in database {}: {}",
                        db_task.db_name, err
                    );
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
            let ctl_ref = db_task.catalog.clone();
            let ctl_name = db_task.catalog_name.clone();
            let db_name = db_task.db_name.clone();
            let db_id = db_task.db_id;
            let (first_names, extra) = databend_common_base::runtime::GlobalQueryRuntime::run(
                "system.columns::chunk_external_names",
                async move {
                    let mut first = filtered_names;
                    let rest = if first.len() > TABLE_CHUNK_SIZE {
                        first.split_off(TABLE_CHUNK_SIZE)
                    } else {
                        Vec::new()
                    };
                    let mut extra = Vec::new();
                    if !rest.is_empty() {
                        let mut iter = rest.into_iter();
                        loop {
                            let chunk: Vec<String> = iter.by_ref().take(TABLE_CHUNK_SIZE).collect();
                            if chunk.is_empty() {
                                break;
                            }
                            extra.push(ChunkTask::ExternalNamesToLoad {
                                catalog: ctl_ref.clone(),
                                catalog_name: ctl_name.clone(),
                                db_name: db_name.clone(),
                                db_id,
                                names: chunk,
                            });
                        }
                    }
                    Ok::<_, databend_common_exception::ErrorCode>((first, extra))
                },
            )
            .await?;
            if !extra.is_empty() {
                self.queue.enqueue_chunks(extra);
            }
            return self
                .process_external_names_chunk(
                    db_task.catalog,
                    db_task.catalog_name,
                    db_task.db_name,
                    db_task.db_id,
                    first_names,
                    runtime,
                )
                .await;
        }

        // 4. Full database table listing path (`system`, `information_schema`, or `SharedDatabase`).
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
        let visible = runtime
            .visibility
            .filter_loaded_tables(
                &db_task.catalog_name,
                &db_task.db_name,
                db_task.db_id,
                TableInfoFilter::All,
                tables,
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

        ids = runtime
            .visibility
            .filter_table_ids(&catalog_name, &db_name, db_id, ids, db_owned_in_optimized)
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

    async fn process_external_names_chunk(
        &self,
        catalog: Arc<dyn Catalog>,
        catalog_name: String,
        db_name: String,
        db_id: u64,
        names: Vec<String>,
        runtime: &RuntimeMeta,
    ) -> Result<Option<ReadyColumnsBatch>> {
        let tables = match catalog.mget_tables(&self.tenant, &db_name, &names).await {
            Ok(t) => t,
            Err(err) => {
                warn!("Failed to get tables in database {}: {}", db_name, err);
                return Ok(None);
            }
        };
        let visible = runtime
            .visibility
            .filter_loaded_tables(&catalog_name, &db_name, db_id, TableInfoFilter::All, tables)
            .await?;
        self.split_and_resolve_tables(&catalog, &catalog_name, &db_name, visible, runtime)
            .await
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
            self.queue.enqueue_chunks(extra_chunks);
        }

        if let Some(non_views) = first_non_views {
            return self
                .resolve_non_view_chunk(catalog, catalog_name, db_name, non_views, runtime)
                .await;
        }
        if let Some(view_batch) = first_views {
            return self
                .resolve_views_chunk(db_name.to_string(), view_batch)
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
        let claimed = self.queue.claim_rows(total_cols);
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
            let vis_sources = runtime
                .visibility
                .filter_loaded_tables(
                    catalog_name,
                    &src_db_name,
                    src_db_id,
                    TableInfoFilter::All,
                    group.tables,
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
    ) -> Result<Option<ReadyColumnsBatch>> {
        if views.is_empty() {
            return Ok(None);
        }

        let ctx = self.ctx.clone();
        let tasks: Vec<_> = views
            .into_iter()
            .map(|table| bind_one_view(ctx.clone(), table).boxed())
            .collect();
        let bound_views = GlobalQueryRuntime::run_all("system.columns::bind_view", tasks).await?;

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
        let claimed = self.queue.claim_rows(total_cols);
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
                CatalogWorkItem::Chunk(ChunkTask::LoadedTables {
                    catalog,
                    catalog_name,
                    db_name,
                    tables,
                }) => {
                    self.shared
                        .resolve_non_view_chunk(&catalog, &catalog_name, &db_name, tables, &runtime)
                        .await?
                }
                CatalogWorkItem::Chunk(ChunkTask::ExternalNamesToLoad {
                    catalog,
                    catalog_name,
                    db_name,
                    db_id,
                    names,
                }) => {
                    self.shared
                        .process_external_names_chunk(
                            catalog,
                            catalog_name,
                            db_name,
                            db_id,
                            names,
                            &runtime,
                        )
                        .await?
                }
                CatalogWorkItem::Chunk(ChunkTask::Views { db_name, views }) => {
                    self.shared.resolve_views_chunk(db_name, views).await?
                }
            };

            if let Some(batch) = maybe_batch
                && batch.row_count > 0
            {
                self.state = SourceState::BuildSync(batch);
                return Ok(());
            }
        }
    }
}
