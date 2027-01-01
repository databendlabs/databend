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

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::catalog::CatalogManager;
use databend_common_catalog::database::Database;
use databend_common_catalog::database::TableInfoFilter;
use databend_common_catalog::database::is_system_database;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::ErrorCodeResultExt;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::TableSchemaRefExt;
use databend_common_expression::types::BooleanType;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::StringType;
use databend_common_expression::types::TimestampType;
use databend_common_expression::types::number::UInt64Type;
use databend_common_expression::utils::FromData;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_meta_app::principal::OwnershipObject;
use databend_common_meta_app::schema::CatalogInfo;
use databend_common_meta_app::schema::CatalogNameIdent;
use databend_common_meta_app::schema::TableIdent;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::TableMeta;
use databend_common_meta_app::tenant::Tenant;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_stream::stream_table::STREAM_ENGINE;
use databend_common_storages_stream::stream_table::StreamTable;
use databend_common_users::UserApiProvider;
use databend_storages_common_table_meta::table::OPT_KEY_DATABASE_ID;
use futures::StreamExt;
use futures::stream;
use log::warn;

use crate::table::AsyncOneBlockSystemTable;
use crate::table::AsyncSystemTable;
use crate::util::NameFilter;
use crate::util::disable_catalog_refresh;
use crate::util::extract_leveled_strings;
use crate::util::generate_default_catalog_meta;
use crate::util::is_projected;
use crate::util::prefilter_rows;
use crate::visibility::MAX_OWNERSHIP_KEYS_PER_REQUEST;
use crate::visibility::VisibilityStrategy;
use crate::visibility::filter_visible_tables;
use crate::visibility::is_database_visible;
use crate::visibility::list_visible_tables;
use crate::visibility::visibility_strategy;

pub type FullStreamsTable = StreamsTable<true>;
pub type TerseStreamsTable = StreamsTable<false>;

pub struct StreamsTable<const FULL: bool> {
    table_info: TableInfo,
}

/// The columns that read the source table or the ownership of each stream.
const COSTLY_COLUMNS: [&str; 3] = ["invalid_reason", "has_data", "owner"];

/// The values of `COSTLY_COLUMNS` for each stream.
struct CostlyColumns {
    owners: Vec<Option<String>>,
    /// `invalid_reason` and `has_data`.
    status: Vec<(String, bool)>,
}

#[async_trait::async_trait]
impl<const T: bool> AsyncSystemTable for StreamsTable<T> {
    const NAME: &'static str = "system.streams";

    fn get_table_info(&self) -> &TableInfo {
        &self.table_info
    }

    #[async_backtrace::framed]
    async fn get_full_data(
        &self,
        ctx: Arc<dyn TableContext>,
        push_downs: Option<PushDownInfo>,
    ) -> Result<DataBlock> {
        let tenant = ctx.get_tenant();
        let ctl = CatalogManager::instance()
            .get_catalog(
                tenant.tenant_name(),
                self.table_info.catalog(),
                ctx.session_state()?,
            )
            .await?;
        // Listing by name builds tables only to keep the streams, so do not refresh ATTACH tables.
        let ctl = disable_catalog_refresh(ctl)?;
        let ctl_name = ctl.name();

        let func_ctx = ctx.get_function_context()?;
        let filter = push_downs
            .as_ref()
            .and_then(|p| p.filters.as_ref())
            .map(|f| f.filter.as_expr(&BUILTIN_FUNCTIONS));
        let (db_names, stream_names) = match &filter {
            Some(expr) => extract_leveled_strings(expr, &["database", "name"], &func_ctx)?,
            None => (vec![], vec![]),
        };
        let name_filter = filter
            .as_ref()
            .map(|filter| NameFilter::for_name(filter, &func_ctx));

        let mut dbs = Vec::new();
        for db in &db_names {
            match ctl.get_database(&tenant, db.as_str()).await {
                Ok(database) => dbs.push(database),
                Err(err) => {
                    let msg = format!("Failed to get database: {}, {}", db, err);
                    warn!("{}", msg);
                    ctx.push_warning(msg);
                }
            }
        }
        // Named databases that do not exist leave no streams to list.
        if db_names.is_empty() {
            dbs = match ctl.list_databases(&tenant).await {
                Ok(dbs) => dbs,
                Err(err) => {
                    let msg = format!("List databases failed on catalog {}: {}", ctl.name(), err);
                    warn!("{}", msg);
                    ctx.push_warning(msg);

                    vec![]
                }
            }
        }

        let strategy =
            visibility_strategy(&ctx, &ctl, db_names.len(), stream_names.len(), true).await?;
        let concurrency = (ctx.get_settings().get_max_threads()? as usize).max(1);
        let visible_dbs = dbs.iter().filter(|db| {
            let db_id = db.get_db_info().database_id.db_id;
            is_database_visible(&strategy, &ctl_name, db.name(), db_id)
        });
        let (ctl_ref, tenant_ref, strategy_ref) = (&ctl, &tenant, &strategy);
        let names = &stream_names;
        let mut listings = stream::iter(visible_dbs)
            .map(move |db| async move {
                let listed =
                    list_visible_streams(ctl_ref, tenant_ref, strategy_ref, db, names, name_filter)
                        .await;
                (db, listed)
            })
            // Boxed, or the `Send` future of `get_full_data` fails to compile with "lifetime
            // bound not satisfied" (rust-lang/rust#100013).
            .buffered(concurrency)
            .boxed();
        let mut rows = Vec::new();
        while let Some((db, listed)) = listings.next().await {
            let db_name = db.name();
            let visible = match listed? {
                Ok(visible) => visible,
                Err(err) => {
                    // A misconfigured share must not hide streams from other databases.
                    let msg = format!("Failed to list tables in database: {}, {}", db_name, err);
                    warn!("{}", msg);
                    ctx.push_warning(msg);

                    continue;
                }
            };
            let db_id = db.get_db_info().database_id.db_id;
            for table in visible {
                rows.push(StreamRow::try_create(db_name, db_id, table)?);
            }
        }

        let schema = &self.table_info.meta.schema;
        let need_owners = T && is_projected(&push_downs, schema, "owner");
        let need_status = T
            && (is_projected(&push_downs, schema, "invalid_reason")
                || is_projected(&push_downs, schema, "has_data"));
        if need_status || is_projected(&push_downs, schema, "table_name") {
            resolve_missing_source_databases(&ctl, &mut rows).await;
            resolve_source_names(&ctl, &tenant, &mut rows).await?;
        }
        if !need_owners && !need_status {
            return Ok(Self::build_block(&ctl_name, &rows, None));
        }

        // Compute the costly columns only for the rows that can pass the filter.
        if let Some(filter) = &filter {
            let block = Self::build_block(&ctl_name, &rows, None);
            let column_index = |name: &str| {
                (!COSTLY_COLUMNS.contains(&name))
                    .then(|| schema.index_of(name).ok())
                    .flatten()
            };
            let selection = prefilter_rows(filter, block, column_index, &func_ctx).await;
            if let Some(selection) = selection {
                let mut index = 0;
                rows.retain(|_| {
                    index += 1;
                    selection.get(index - 1)
                });
            }
        }
        let owners = if need_owners {
            stream_owners(&tenant, &ctl_name, &rows).await
        } else {
            vec![None; rows.len()]
        };
        let status = if need_status {
            stream_status(&ctx, &ctl, &tenant, &rows).await?
        } else {
            vec![(String::new(), false); rows.len()]
        };
        let costly = CostlyColumns { owners, status };
        Ok(Self::build_block(&ctl_name, &rows, Some(costly)))
    }
}

/// Lists the visible streams of `db`. Unlike `Catalog::mget_tables`, neither path finds the
/// session's temporary tables, and the listing skips a table whose metadata cannot be decoded.
async fn list_visible_streams(
    ctl: &Arc<dyn Catalog>,
    tenant: &Tenant,
    strategy: &VisibilityStrategy,
    db: &Arc<dyn Database>,
    names: &[String],
    name_filter: Option<NameFilter<'_>>,
) -> Result<std::result::Result<Vec<Arc<dyn Table>>, ErrorCode>> {
    let keep = TableInfoFilter::Engine(STREAM_ENGINE);
    match names {
        // System databases are listed instead: `system` and `information_schema` cannot get a
        // table by name.
        [name] if !is_system_database(db.name()) => {
            let table = match db.get_table(name).await.or_unknown_table() {
                Ok(table) => table,
                Err(err) => return Ok(Err(err)),
            };
            let streams = table
                .into_iter()
                .filter(|table| keep.keep(table.get_table_info()))
                .collect();
            let db_id = db.get_db_info().database_id.db_id;
            filter_visible_tables(strategy, &ctl.name(), db.name(), db_id, streams)
                .await
                .map(Ok)
        }
        _ => list_visible_tables(ctl, tenant, strategy, db, &[], name_filter, keep).await,
    }
}

/// A visible stream with what the listing knows about its source.
struct StreamRow {
    database: String,
    db_id: u64,
    table: Arc<dyn Table>,
    mode: String,
    offset: Option<u64>,
    snapshot_location: Option<String>,
    source_db_id: Option<u64>,
    /// Older streams do not keep the source database id in their options.
    needs_source_db_lookup: bool,
    source_tb_id: Option<u64>,
    /// The names of the source database and table.
    source_name: Option<(String, String)>,
}

impl StreamRow {
    fn try_create(database: &str, db_id: u64, table: Arc<dyn Table>) -> Result<Self> {
        let stream = StreamTable::try_from_table(table.as_ref())?;
        let (source_db_id, needs_source_db_lookup) = match stream.source_database_id_option() {
            Ok(Some(id)) => (Some(id), false),
            Ok(None) => (None, true),
            Err(_) => (None, false),
        };
        Ok(StreamRow {
            database: database.to_string(),
            db_id,
            mode: stream.mode().to_string(),
            offset: stream.offset().ok(),
            snapshot_location: stream.snapshot_loc(),
            source_db_id,
            needs_source_db_lookup,
            source_tb_id: stream.source_table_id().ok(),
            source_name: None,
            table,
        })
    }

    fn stream(&self) -> &StreamTable {
        StreamTable::try_from_table(self.table.as_ref()).expect("checked in StreamRow::try_create")
    }

    fn table_name(&self) -> Option<String> {
        let (db, tb) = self.source_name.as_ref()?;
        Some(format!("{db}.{tb}"))
    }
}

/// Reads the source database id of older streams from their source tables, as
/// `StreamTable::source_database_id` does, in one batch.
async fn resolve_missing_source_databases(ctl: &Arc<dyn Catalog>, rows: &mut [StreamRow]) {
    let table_ids: Vec<u64> = rows
        .iter()
        .filter(|row| row.needs_source_db_lookup)
        .filter_map(|row| row.source_tb_id)
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    if table_ids.is_empty() {
        return;
    }
    let db_ids: HashMap<u64, u64> = match ctl.mget_table_metas_by_ids(&table_ids).await {
        Ok(metas) => metas
            .into_iter()
            .filter_map(|(table_id, meta)| {
                let db_id = meta?.data.options.get(OPT_KEY_DATABASE_ID)?.parse().ok()?;
                Some((table_id, db_id))
            })
            .collect(),
        Err(err) => {
            warn!("Failed to get the source tables of streams: {}", err);
            for row in rows.iter_mut().filter(|row| row.needs_source_db_lookup) {
                let db_id = row.stream().source_database_id(ctl.as_ref()).await.ok();
                row.source_db_id = db_id;
            }
            return;
        }
    };
    for row in rows.iter_mut().filter(|row| row.needs_source_db_lookup) {
        row.source_db_id = row.source_tb_id.and_then(|id| db_ids.get(&id).copied());
    }
}

async fn resolve_source_names(
    ctl: &Arc<dyn Catalog>,
    tenant: &Tenant,
    rows: &mut [StreamRow],
) -> Result<()> {
    let mut db_ids: Vec<u64> = rows
        .iter()
        .filter_map(|row| row.source_db_id)
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    db_ids.sort();
    let mut tb_ids: Vec<u64> = rows
        .iter()
        .filter_map(|row| row.source_tb_id)
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    tb_ids.sort();

    let db_names = match db_ids.is_empty() {
        true => vec![],
        false => ctl.mget_database_names_by_ids(tenant, &db_ids).await?,
    };
    let db_names: HashMap<u64, String> = db_ids
        .into_iter()
        .zip(db_names)
        .filter_map(|(id, name)| Some((id, name?)))
        .collect();
    let tb_names = match tb_ids.is_empty() {
        true => vec![],
        false => ctl.mget_table_names_by_ids(tenant, &tb_ids, false).await?,
    };
    let tb_names: HashMap<u64, String> = tb_ids
        .into_iter()
        .zip(tb_names)
        .filter_map(|(id, name)| Some((id, name?)))
        .collect();

    for row in rows {
        if let (Some(db_id), Some(tb_id)) = (row.source_db_id, row.source_tb_id) {
            if let (Some(db), Some(tb)) = (db_names.get(&db_id), tb_names.get(&tb_id)) {
                row.source_name = Some((db.clone(), tb.clone()));
            }
        }
    }
    Ok(())
}

/// The owner role of each stream.
async fn stream_owners(
    tenant: &Tenant,
    catalog_name: &str,
    rows: &[StreamRow],
) -> Vec<Option<String>> {
    let objects: Vec<OwnershipObject> = rows
        .iter()
        .map(|row| OwnershipObject::Table {
            catalog_name: catalog_name.to_string(),
            db_id: row.db_id,
            table_id: row.table.get_id(),
        })
        .collect();
    // One meta request either way: a lookup of these streams, or, for too many keys for one
    // request, a listing of all ownerships.
    let user_api = UserApiProvider::instance();
    let owners = if objects.len() <= MAX_OWNERSHIP_KEYS_PER_REQUEST {
        user_api
            .mget_ownerships(tenant, &objects)
            .await
            .map(|ownerships| ownerships.into_iter().map(|o| o.map(|o| o.role)).collect())
    } else {
        user_api
            .list_ownerships(tenant)
            .await
            .map(|all| objects.iter().map(|o| all.get(o).cloned()).collect())
    };
    owners.unwrap_or_else(|err| {
        warn!("Failed to get the owners of streams: {}", err);
        vec![None; rows.len()]
    })
}

/// `invalid_reason` and `has_data` of each stream, as `StreamTable::source_table` resolves its
/// source. The sources are read by name in one batch per database; a stream that the batch does
/// not settle calls `source_table` itself.
async fn stream_status(
    ctx: &Arc<dyn TableContext>,
    ctl: &Arc<dyn Catalog>,
    tenant: &Tenant,
    rows: &[StreamRow],
) -> Result<Vec<(String, bool)>> {
    let concurrency = (ctx.get_settings().get_max_threads()? as usize).max(1);
    // Each snapshot check is one storage request.
    let io_concurrency = (ctx.get_settings().get_max_storage_io_requests()? as usize).max(1);
    // Only `source_table` sees the source tables a transaction has changed.
    let in_txn = ctx.txn_mgr().lock().is_active();
    let mut sources: HashMap<u64, Arc<dyn Table>> = HashMap::new();
    if !in_txn {
        let mut names: HashMap<&str, HashSet<&str>> = HashMap::new();
        for row in rows {
            let shared = row.stream().source_shared_database_id();
            if let (Some((db, tb)), Ok(None)) = (&row.source_name, shared) {
                names.entry(db.as_str()).or_default().insert(tb.as_str());
            }
        }
        let mut lookups = stream::iter(names)
            .map(|(db, tables)| async move {
                let tables: Vec<String> = tables.into_iter().map(str::to_string).collect();
                // One table is read as `source_table` reads it, in one request once the table id
                // is cached. A batch also reads the database and costs more for one table.
                let result = match tables.as_slice() {
                    [table] => match ctl.get_table(tenant, db, table).await {
                        Ok(table) => Ok(vec![table]),
                        Err(err) if err.code() == ErrorCode::UNKNOWN_TABLE => Ok(vec![]),
                        Err(err) => Err(err),
                    },
                    _ => ctl.mget_tables(tenant, db, &tables).await,
                };
                (db, result)
            })
            .buffer_unordered(concurrency)
            .boxed();
        while let Some((db, result)) = lookups.next().await {
            match result {
                Ok(tables) => sources.extend(tables.into_iter().map(|t| (t.get_id(), t))),
                // `source_table` reports the error of each stream.
                Err(err) => warn!(
                    "Failed to get the source tables in database {}: {}",
                    db, err
                ),
            }
        }
    }

    let mut status = vec![(String::new(), false); rows.len()];
    let mut fallback = Vec::new();
    let mut snapshots: HashMap<&str, (&Arc<dyn Table>, Vec<usize>)> = HashMap::new();
    for (i, row) in rows.iter().enumerate() {
        let Some(source) = row.source_tb_id.and_then(|id| sources.get(&id)) else {
            fallback.push(i);
            continue;
        };
        if let Err(e) = row.stream().check_source(source.as_ref()) {
            status[i].0 = e.display_text();
            continue;
        }
        status[i].1 = row
            .offset
            .is_some_and(|ver| source.get_table_info().ident.seq != ver);
        if let Some(location) = &row.snapshot_location {
            let entry = snapshots
                .entry(location.as_str())
                .or_insert((source, vec![]));
            entry.1.push(i);
        }
    }

    let mut checks = stream::iter(snapshots)
        .map(|(location, (source, indexes))| async move {
            let result = match FuseTable::try_from_table(source.as_ref()) {
                Ok(fuse_table) => fuse_table.check_changes_offset_snapshot(location).await,
                Err(e) => Err(e),
            };
            result.map_err(|e| (e, indexes))
        })
        .buffer_unordered(io_concurrency)
        .boxed();
    while let Some(result) = checks.next().await {
        if let Err((e, indexes)) = result {
            for i in indexes {
                status[i].0 = e.display_text();
            }
        }
    }

    let mut lookups = stream::iter(fallback)
        .map(|i| async move { (i, fallback_status(ctx, &rows[i]).await) })
        .buffer_unordered(concurrency);
    while let Some((i, row_status)) = lookups.next().await {
        status[i] = row_status;
    }
    Ok(status)
}

/// `invalid_reason` and `has_data` of a stream through `StreamTable::source_table`.
async fn fallback_status(ctx: &Arc<dyn TableContext>, row: &StreamRow) -> (String, bool) {
    let source = match row.stream().source_table(ctx.clone()).await {
        Ok(source) => source,
        Err(e) => return (e.display_text(), false),
    };
    let has_data = row
        .offset
        .is_some_and(|ver| source.get_table_info().ident.seq != ver);
    let reason = match (
        &row.snapshot_location,
        FuseTable::try_from_table(source.as_ref()),
    ) {
        (Some(location), Ok(fuse_table)) => fuse_table
            .check_changes_offset_snapshot(location)
            .await
            .err()
            .map_or(String::new(), |e| e.display_text()),
        _ => String::new(),
    };
    (reason, has_data)
}

impl<const T: bool> StreamsTable<T> {
    fn build_block(catalog: &str, rows: &[StreamRow], costly: Option<CostlyColumns>) -> DataBlock {
        let catalogs = vec![catalog; rows.len()];
        let databases: Vec<&str> = rows.iter().map(|row| row.database.as_str()).collect();
        let names: Vec<&str> = rows.iter().map(|row| row.table.name()).collect();
        let modes: Vec<&str> = rows.iter().map(|row| row.mode.as_str()).collect();
        let table_names: Vec<Option<String>> = rows.iter().map(StreamRow::table_name).collect();
        if !T {
            return DataBlock::new_from_columns(vec![
                StringType::from_data(catalogs),
                StringType::from_data(databases),
                StringType::from_data(names),
                StringType::from_data(modes),
                StringType::from_opt_data(table_names),
            ]);
        }

        let infos: Vec<&TableInfo> = rows.iter().map(|row| row.table.get_table_info()).collect();
        let CostlyColumns { owners, status } = costly.unwrap_or_else(|| CostlyColumns {
            owners: vec![None; rows.len()],
            status: vec![(String::new(), false); rows.len()],
        });
        let (invalid_reasons, has_data): (Vec<String>, Vec<bool>) = status.into_iter().unzip();
        DataBlock::new_from_columns(vec![
            StringType::from_data(catalogs),
            StringType::from_data(databases),
            StringType::from_data(names),
            UInt64Type::from_data(infos.iter().map(|info| info.ident.table_id)),
            TimestampType::from_data(
                infos
                    .iter()
                    .map(|info| info.meta.created_on.timestamp_micros()),
            ),
            TimestampType::from_data(
                infos
                    .iter()
                    .map(|info| info.meta.updated_on.timestamp_micros()),
            ),
            StringType::from_data(modes),
            StringType::from_data(infos.iter().map(|info| info.meta.comment.as_str())),
            StringType::from_opt_data(table_names),
            UInt64Type::from_opt_data(rows.iter().map(|row| row.source_tb_id)),
            UInt64Type::from_opt_data(rows.iter().map(|row| row.offset)),
            StringType::from_opt_data(rows.iter().map(|row| row.snapshot_location.clone())),
            StringType::from_data(invalid_reasons),
            BooleanType::from_data(has_data),
            StringType::from_opt_data(owners),
        ])
    }

    pub fn schema() -> TableSchemaRef {
        if T {
            TableSchemaRefExt::create(vec![
                TableField::new("catalog", TableDataType::String),
                TableField::new("database", TableDataType::String),
                TableField::new("name", TableDataType::String),
                TableField::new("stream_id", TableDataType::Number(NumberDataType::UInt64)),
                TableField::new("created_on", TableDataType::Timestamp),
                TableField::new("updated_on", TableDataType::Timestamp),
                TableField::new("mode", TableDataType::String),
                TableField::new("comment", TableDataType::String),
                TableField::new(
                    "table_name",
                    TableDataType::Nullable(Box::new(TableDataType::String)),
                ),
                TableField::new(
                    "table_id",
                    TableDataType::Nullable(Box::new(TableDataType::Number(
                        NumberDataType::UInt64,
                    ))),
                ),
                TableField::new(
                    "table_version",
                    TableDataType::Nullable(Box::new(TableDataType::Number(
                        NumberDataType::UInt64,
                    ))),
                ),
                TableField::new(
                    "snapshot_location",
                    TableDataType::Nullable(Box::new(TableDataType::String)),
                ),
                TableField::new("invalid_reason", TableDataType::String),
                TableField::new("has_data", TableDataType::Boolean),
                TableField::new(
                    "owner",
                    TableDataType::Nullable(Box::new(TableDataType::String)),
                ),
            ])
        } else {
            TableSchemaRefExt::create(vec![
                TableField::new("catalog", TableDataType::String),
                TableField::new("database", TableDataType::String),
                TableField::new("name", TableDataType::String),
                TableField::new("mode", TableDataType::String),
                TableField::new(
                    "table_name",
                    TableDataType::Nullable(Box::new(TableDataType::String)),
                ),
            ])
        }
    }

    pub fn create(table_id: u64, ctl_name: &str) -> Arc<dyn Table> {
        let name = if T { "streams" } else { "streams_terse" };
        let table_info = TableInfo {
            desc: format!("'system'.'{name}'"),
            name: name.to_owned(),
            ident: TableIdent::new(table_id, 0),
            meta: TableMeta {
                schema: StreamsTable::<T>::schema(),
                engine: "SystemStreams".to_string(),
                ..Default::default()
            },
            catalog_info: Arc::new(CatalogInfo {
                name_ident: CatalogNameIdent::new(Tenant::new_literal("dummy"), ctl_name).into(),
                meta: generate_default_catalog_meta(),
                ..Default::default()
            }),
            ..Default::default()
        };
        AsyncOneBlockSystemTable::create(StreamsTable::<T> { table_info })
    }
}
