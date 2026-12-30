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

use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::database::Database;
use databend_common_catalog::database::TableInfoFilter;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::DataBlock;
use databend_common_expression::Evaluator;
use databend_common_expression::FunctionContext;
use databend_common_expression::TableSchema;
use databend_common_expression::expr::*;
use databend_common_expression::filter_helper::FilterHelpers;
use databend_common_expression::type_check::check_string;
use databend_common_expression::types::MutableBitmap;
use databend_common_expression::types::StringType;
use databend_common_expression::utils::FromData;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_meta_app::principal::GrantObject;
use databend_common_meta_app::principal::OwnershipInfo;
use databend_common_meta_app::principal::OwnershipObject;
use databend_common_meta_app::principal::UserPrivilegeType;
use databend_common_meta_app::schema::CatalogMeta;
use databend_common_meta_app::schema::CatalogOption;
use databend_common_meta_app::schema::database_name_ident::DatabaseNameIdent;
use databend_common_meta_app::tenant::Tenant;
use databend_common_users::GrantObjectVisibilityChecker;
use databend_common_users::Object;
use databend_common_users::TableVisibilityTarget;
use databend_common_users::UserApiProvider;
use databend_common_users::filter_db_tables_by_visibility;
use databend_common_users::is_invisible_history_table;
use databend_common_users::is_role_owner;
use log::trace;
use log::warn;

/// Whether the session holds the global GRANT privilege, which lets it see every user and
/// role of the tenant (`system.users`, `system.roles`, `SHOW GRANTS OF ROLE`).
pub async fn has_global_grant(ctx: &dyn TableContext) -> Result<bool> {
    match ctx
        .validate_privilege(&GrantObject::Global, UserPrivilegeType::Grant, false)
        .await
    {
        Ok(()) => Ok(true),
        Err(err) if err.code() == ErrorCode::PERMISSION_DENIED => Ok(false),
        Err(err) => Err(err),
    }
}

pub fn generate_default_catalog_meta() -> CatalogMeta {
    CatalogMeta {
        catalog_option: CatalogOption::Default,
        created_on: Default::default(),
    }
}

pub fn extract_leveled_strings(
    expr: &Expr<String>,
    level_names: &[&str],
    func_ctx: &FunctionContext,
) -> Result<(Vec<String>, Vec<String>)> {
    let mut res1 = vec![];
    let mut res2 = vec![];
    let leveld_results =
        FilterHelpers::find_leveled_eq_filters(expr, level_names, func_ctx, &BUILTIN_FUNCTIONS)?;

    for (i, scalars) in leveld_results.into_iter().enumerate() {
        for r in scalars {
            let data_type = r.as_ref().infer_data_type();
            let e = Expr::Constant(Constant {
                span: None,
                scalar: r,
                data_type,
            });

            if let Ok(s) = check_string::<usize>(None, func_ctx, e, &BUILTIN_FUNCTIONS) {
                match i {
                    0 => res1.push(s),
                    1 => res2.push(s),
                    _ => unreachable!(),
                }
            }
        }
    }
    Ok((res1, res2))
}

/// The top-level conjuncts of `filter`: a row passes `filter` only if it passes each of them.
fn conjuncts<'a>(filter: &'a Expr<String>, out: &mut Vec<&'a Expr<String>>) {
    match filter {
        Expr::FunctionCall(FunctionCall { function, args, .. })
            if matches!(function.signature.name.as_str(), "and" | "and_filters") =>
        {
            for arg in args {
                conjuncts(arg, out);
            }
        }
        _ => out.push(filter),
    }
}

/// Only deterministic top-level conjuncts on available columns can safely discard rows.
/// The scan still applies the full filter. `None` keeps every row.
/// Evaluate on the query runtime, not the system table's IO worker.
pub async fn prefilter_rows<F>(
    filter: &Expr<String>,
    block: DataBlock,
    column_index: F,
    func_ctx: &FunctionContext,
) -> Option<MutableBitmap>
where
    F: Fn(&str) -> Option<usize>,
{
    let mut parts = Vec::new();
    conjuncts(filter, &mut parts);
    let column_index = &column_index;
    let exprs: Vec<Expr> = parts
        .into_iter()
        .filter(|part| part.is_deterministic(&BUILTIN_FUNCTIONS))
        .filter_map(|part| {
            part.clone()
                .project_column_ref(|name| {
                    column_index(name).ok_or_else(|| ErrorCode::Internal("column not in the block"))
                })
                .ok()
        })
        .collect();
    if exprs.is_empty() {
        return None;
    }
    let func_ctx = func_ctx.clone();
    let evaluate = async move {
        let rows = block.num_rows();
        let evaluator = Evaluator::new(&block, &func_ctx, &BUILTIN_FUNCTIONS);
        let mut selection: Option<MutableBitmap> = None;
        for expr in &exprs {
            // A conjunct that fails to evaluate here is left to the scan.
            let Ok(value) = evaluator.run(expr) else {
                continue;
            };
            let accepted =
                FilterHelpers::filter_to_bitmap(FilterHelpers::decode_predicate(value), rows);
            selection = Some(match selection {
                None => accepted,
                Some(selected) => selected & &accepted.freeze(),
            });
        }
        selection
    };
    GlobalQueryRuntime::instance()
        .runtime()
        .spawn(evaluate)
        .await
        .ok()
        .flatten()
}

/// Filter on `database` and `table_column` (`name` or `table`) before reading table metadata.
#[derive(Clone, Copy)]
pub(crate) struct NameFilter<'a> {
    pub filter: &'a Expr<String>,
    pub func_ctx: &'a FunctionContext,
    pub table_column: &'static str,
}

impl<'a> NameFilter<'a> {
    pub(crate) fn for_name(filter: &'a Expr<String>, func_ctx: &'a FunctionContext) -> Self {
        Self {
            filter,
            func_ctx,
            table_column: "name",
        }
    }

    pub(crate) fn for_table(filter: &'a Expr<String>, func_ctx: &'a FunctionContext) -> Self {
        Self {
            filter,
            func_ctx,
            table_column: "table",
        }
    }

    pub(crate) async fn select(
        &self,
        db_name: &str,
        tables: Vec<(String, u64)>,
    ) -> Vec<(String, u64)> {
        if tables.is_empty() {
            return tables;
        }
        let rows = tables.len();
        let names: Vec<&str> = tables.iter().map(|(name, _)| name.as_str()).collect();
        let block = DataBlock::new(
            vec![
                BlockEntry::new_const_column_arg::<StringType>(db_name.to_string(), rows),
                StringType::from_data(names).into(),
            ],
            rows,
        );
        let table_column = self.table_column;
        let column_index = |name: &str| match name {
            "database" => Some(0),
            col if col == table_column => Some(1),
            _ => None,
        };
        match prefilter_rows(self.filter, block, column_index, self.func_ctx).await {
            Some(selection) => tables
                .into_iter()
                .enumerate()
                .filter(|(row, _)| selection.get(*row))
                .map(|(_, table)| table)
                .collect(),
            None => tables,
        }
    }
}

/// Whether the scan reads `column` of `schema`.
pub fn is_projected(push_downs: &Option<PushDownInfo>, schema: &TableSchema, column: &str) -> bool {
    match push_downs.as_ref().and_then(|p| p.projection.as_ref()) {
        Some(Projection::Columns(indexes)) => schema
            .index_of(column)
            .is_ok_and(|index| indexes.contains(&index)),
        _ => true,
    }
}

// ============================================================================
// Unified Table Visibility Collection
// ============================================================================

/// Database info with its tables for visibility checking.
pub struct DatabaseWithTables {
    pub name: String,
    pub tables: Vec<Arc<dyn Table>>,
}

/// Maximum number of db * table combinations for using optimized path.
/// This prevents excessive ownership checks for very large filters.
/// Example: 4 dbs * 5 tables = 20 (OK), 5 dbs * 5 tables = 25 (too many)
pub const MAX_OPTIMIZED_PATH_CHECKS: usize = 20;

/// Maximum number of databases for db-only filter optimized path.
/// When only database filter is specified (no table filter), each db requires
/// listing all its tables + per-db ownership check. Keep this small.
pub const MAX_OPTIMIZED_PATH_DB_ONLY: usize = 5;

/// Returns whether the filtered query should use the optimized visibility path.
///
/// Optimized path is only used when the ownership check count is bounded:
/// - db only (no table filter): db_count <= MAX_OPTIMIZED_PATH_DB_ONLY
/// - tables only (no db filter): table_count <= MAX_OPTIMIZED_PATH_CHECKS
/// - tables + dbs: db_count * table_count <= MAX_OPTIMIZED_PATH_CHECKS
///
/// Note: the two branches are intentionally split so the tables-only case never
/// falls through to `0 * table_count`, which would always be true.
#[inline]
pub fn should_use_optimized_visibility_path(db_count: usize, table_count: usize) -> bool {
    if table_count == 0 {
        // db-only filter: e.g. WHERE database = 'db1'
        // Each db needs listing all tables + per-db ownership check,
        // so limit to a small number of dbs.
        return db_count > 0 && db_count <= MAX_OPTIMIZED_PATH_DB_ONLY;
    }

    if db_count == 0 {
        table_count <= MAX_OPTIMIZED_PATH_CHECKS
    } else {
        db_count.saturating_mul(table_count) <= MAX_OPTIMIZED_PATH_CHECKS
    }
}

/// Unified visibility checker strategy.
pub(crate) enum VisibilityStrategy {
    /// External catalog, global privileges, or visibility checked by the caller.
    NoCheck,
    /// Check grants and ownerships loaded together.
    Preloaded(Arc<GrantObjectVisibilityChecker>),
    /// Check grants first and look up ownerships by key for unresolved tables.
    Optimized {
        grants_checker: Arc<GrantObjectVisibilityChecker>,
        effective_roles: Vec<databend_common_meta_app::principal::RoleInfo>,
        tenant: Tenant,
    },
    /// Check grants first. On the first miss, use the query's cached ownership checker, or for one
    /// database, look up the owners by key until the query lists all ownerships.
    GrantsThenPreloaded {
        grants_checker: Arc<GrantObjectVisibilityChecker>,
        ctx: Arc<dyn TableContext>,
        /// Only one database is listed, so one lookup of its owner and the owners of its tables
        /// costs one meta request, as a listing of all ownerships does.
        lookup_by_key: bool,
    },
}

/// At about 64 bytes per key, a lookup of this many ownerships stays far below the 32 MiB limit
/// of a meta request.
pub(crate) const MAX_OWNERSHIP_KEYS_PER_REQUEST: usize = 65536;

/// For bounded filters, check grants first. `preload_ownerships` selects a single listing, or for
/// one database a single lookup by key, instead of per-key lookups when grants alone do not decide
/// visibility. Other filters use `Preloaded`, and so does a filter that names no database when
/// `preload_ownerships` is set. External catalogs and users with global privileges skip the check.
pub(crate) async fn visibility_strategy(
    ctx: &Arc<dyn TableContext>,
    catalog: &Arc<dyn Catalog>,
    db_count: usize,
    table_count: usize,
    preload_ownerships: bool,
) -> Result<VisibilityStrategy> {
    if catalog.is_external() {
        return Ok(VisibilityStrategy::NoCheck);
    }
    // Global privileges come from grants alone, so check them before listing ownerships.
    let grants_checker = ctx.get_visibility_checker(true, Object::All).await?;
    if grants_checker.has_global_db_table_privilege() {
        return Ok(VisibilityStrategy::NoCheck);
    }
    // `GrantsThenPreloaded` cannot leave out a database before reading it, so a filter that names
    // no database would read every one. Listing all ownerships first leaves out the hidden ones.
    let grants_first = !ctx.ownerships_listed()
        && should_use_optimized_visibility_path(db_count, table_count)
        && !(preload_ownerships && db_count == 0);
    if grants_first {
        if preload_ownerships {
            return Ok(VisibilityStrategy::GrantsThenPreloaded {
                grants_checker,
                ctx: ctx.clone(),
                lookup_by_key: db_count == 1,
            });
        }
        let effective_roles = ctx.get_all_effective_roles().await?;
        return Ok(VisibilityStrategy::Optimized {
            grants_checker,
            effective_roles,
            tenant: ctx.get_tenant(),
        });
    }
    let visibility_checker = ctx.get_visibility_checker(false, Object::All).await?;
    Ok(VisibilityStrategy::Preloaded(visibility_checker))
}

/// Filter listed names by predicate and visibility before loading metadata. Return the
/// strategy too so callers can check related tables, such as stream sources.
pub(crate) async fn collect_visible_tables(
    ctx: &Arc<dyn TableContext>,
    catalog: &Arc<dyn Catalog>,
    filtered_db_names: &[String],
    filtered_table_names: &[String],
    name_filter: Option<NameFilter<'_>>,
    keep: TableInfoFilter,
) -> Result<(Vec<DatabaseWithTables>, VisibilityStrategy)> {
    let tenant = ctx.get_tenant();
    let strategy = visibility_strategy(
        ctx,
        catalog,
        filtered_db_names.len(),
        filtered_table_names.len(),
        false,
    )
    .await?;

    let catalog_name = catalog.name();

    let t = std::time::Instant::now();
    let databases = get_databases(catalog, &tenant, filtered_db_names).await?;
    trace!(
        "collect_visible_tables: get_databases({}) took {:?}",
        databases.len(),
        t.elapsed()
    );

    let mut result = Vec::with_capacity(databases.len());
    for db in databases {
        let db_name = db.name().to_string();
        let db_id = db.get_db_info().database_id.db_id;

        if !is_database_visible(&strategy, &catalog_name, &db_name, db_id) {
            continue;
        }

        let t = std::time::Instant::now();
        let listed = list_visible_tables(
            catalog,
            &tenant,
            &strategy,
            &db,
            filtered_table_names,
            name_filter,
            keep,
        )
        .await?;
        let mut tables = match listed {
            Ok(tables) => tables,
            Err(err) => {
                warn!("Failed to get tables in database {}: {}", db_name, err);
                continue;
            }
        };
        // Neither global privileges nor ownership reveals these, so drop them for every strategy.
        tables.retain(|table| !is_invisible_history_table(&catalog_name, &db_name, table.name()));
        trace!(
            "collect_visible_tables: list_visible_tables('{}', {}) took {:?}",
            db_name,
            tables.len(),
            t.elapsed()
        );

        if !tables.is_empty() {
            result.push(DatabaseWithTables {
                name: db_name,
                tables,
            });
        }
    }

    Ok((result, strategy))
}

/// Check if database is visible based on strategy.
pub(crate) fn is_database_visible(
    strategy: &VisibilityStrategy,
    catalog_name: &str,
    db_name: &str,
    db_id: u64,
) -> bool {
    match strategy {
        VisibilityStrategy::NoCheck => true,
        VisibilityStrategy::Preloaded(checker) => {
            checker.check_database_visibility(catalog_name, db_name, db_id)
        }
        // Grants alone cannot rule out database or table ownership.
        VisibilityStrategy::Optimized { .. } | VisibilityStrategy::GrantsThenPreloaded { .. } => {
            true
        }
    }
}

/// Filter visible tables based on strategy.
pub(crate) async fn filter_visible_tables(
    strategy: &VisibilityStrategy,
    catalog_name: &str,
    db_name: &str,
    db_id: u64,
    tables: Vec<Arc<dyn Table>>,
) -> Result<Vec<Arc<dyn Table>>> {
    let targets: Vec<TableVisibilityTarget> = tables
        .iter()
        .map(|t| TableVisibilityTarget {
            table_name: t.name(),
            table_id: t.get_id(),
        })
        .collect();
    let visible = visible_targets(strategy, catalog_name, db_name, db_id, &targets).await?;
    Ok(visible.into_iter().map(|i| tables[i].clone()).collect())
}

/// Indexes of the `targets` that `checker` shows.
fn visible_by_checker(
    checker: &GrantObjectVisibilityChecker,
    catalog_name: &str,
    db_name: &str,
    db_id: u64,
    targets: &[TableVisibilityTarget<'_>],
) -> Vec<usize> {
    (0..targets.len())
        .filter(|&i| {
            let t = &targets[i];
            checker.check_table_visibility(catalog_name, db_name, t.table_name, db_id, t.table_id)
        })
        .collect()
}

/// Indexes of the `targets` that the grants make `visible`, and of those the user owns, or all of
/// them for the owner of the database, in one lookup of the ownerships by key.
async fn visible_by_owner_keys(
    ctx: &Arc<dyn TableContext>,
    catalog_name: &str,
    db_id: u64,
    targets: &[TableVisibilityTarget<'_>],
    mut visible: Vec<usize>,
) -> Result<Vec<usize>> {
    let mut granted = vec![false; targets.len()];
    for &i in &visible {
        granted[i] = true;
    }
    let unresolved: Vec<usize> = (0..targets.len()).filter(|&i| !granted[i]).collect();
    let mut objects = vec![OwnershipObject::Database {
        catalog_name: catalog_name.to_string(),
        db_id,
    }];
    objects.extend(unresolved.iter().map(|&i| OwnershipObject::Table {
        catalog_name: catalog_name.to_string(),
        db_id,
        table_id: targets[i].table_id,
    }));
    let owners = UserApiProvider::instance()
        .mget_ownerships(&ctx.get_tenant(), &objects)
        .await?;
    let roles = ctx.get_all_effective_roles().await?;
    let owned = |owner: &Option<OwnershipInfo>| {
        is_role_owner(owner.as_ref().map(|o| o.role.as_str()), &roles)
    };
    if owners.first().is_some_and(owned) {
        return Ok((0..targets.len()).collect());
    }
    let owned_tables = unresolved.into_iter().zip(owners.iter().skip(1));
    visible.extend(
        owned_tables
            .filter(|&(_, owner)| owned(owner))
            .map(|(i, _)| i),
    );
    visible.sort_unstable();
    Ok(visible)
}

/// Indexes of the visible `targets`.
async fn visible_targets(
    strategy: &VisibilityStrategy,
    catalog_name: &str,
    db_name: &str,
    db_id: u64,
    targets: &[TableVisibilityTarget<'_>],
) -> Result<Vec<usize>> {
    match strategy {
        VisibilityStrategy::NoCheck => Ok((0..targets.len()).collect()),
        VisibilityStrategy::Preloaded(checker) => Ok(visible_by_checker(
            checker,
            catalog_name,
            db_name,
            db_id,
            targets,
        )),
        VisibilityStrategy::GrantsThenPreloaded {
            grants_checker,
            ctx,
            lookup_by_key,
        } => {
            let visible = visible_by_checker(grants_checker, catalog_name, db_name, db_id, targets);
            if visible.len() == targets.len() {
                return Ok(visible);
            }
            // Once the query has listed all ownerships, the checker costs no meta request.
            if *lookup_by_key
                && targets.len() < MAX_OWNERSHIP_KEYS_PER_REQUEST
                && !ctx.ownerships_listed()
            {
                return visible_by_owner_keys(ctx, catalog_name, db_id, targets, visible).await;
            }
            let checker = ctx.get_visibility_checker(false, Object::All).await?;
            Ok(visible_by_checker(
                &checker,
                catalog_name,
                db_name,
                db_id,
                targets,
            ))
        }
        VisibilityStrategy::Optimized {
            grants_checker,
            effective_roles,
            tenant,
        } => {
            filter_db_tables_by_visibility(
                grants_checker,
                effective_roles,
                tenant,
                catalog_name,
                db_name,
                db_id,
                targets,
            )
            .await
        }
    }
}

/// Get databases: use mget if filtered, list if not.
async fn get_databases(
    catalog: &Arc<dyn Catalog>,
    tenant: &Tenant,
    filtered_db_names: &[String],
) -> Result<Vec<Arc<dyn Database>>> {
    if filtered_db_names.is_empty() {
        catalog.list_databases(tenant).await
    } else {
        let db_idents: Vec<DatabaseNameIdent> = filtered_db_names
            .iter()
            .map(|name| DatabaseNameIdent::new(tenant, name))
            .collect();
        catalog.mget_databases(tenant, &db_idents).await
    }
}

/// The inner result lets callers skip a failed listing without swallowing visibility errors.
pub(crate) async fn list_visible_tables(
    catalog: &Arc<dyn Catalog>,
    tenant: &Tenant,
    strategy: &VisibilityStrategy,
    db: &Arc<dyn Database>,
    names: &[String],
    name_filter: Option<NameFilter<'_>>,
    keep: TableInfoFilter,
) -> Result<std::result::Result<Vec<Arc<dyn Table>>, ErrorCode>> {
    let catalog_name = catalog.name();
    let db_name = db.name();
    let db_id = db.get_db_info().database_id.db_id;
    let listed = if !names.is_empty() {
        // The catalog also finds the temporary tables of the session by name.
        catalog.mget_tables(tenant, db_name, names).await
    } else {
        match db.list_table_ids().await {
            Ok(Some(ids)) => {
                let ids = match name_filter {
                    Some(name_filter) => name_filter.select(db_name, ids).await,
                    None => ids,
                };
                return list_visible_tables_by_ids(strategy, &catalog_name, db, ids, keep).await;
            }
            Ok(None) => catalog.list_tables(tenant, db_name).await,
            Err(err) => Err(err),
        }
    };
    let mut tables = match listed {
        Ok(tables) => tables,
        Err(err) => return Ok(Err(err)),
    };
    tables.retain(|table| keep.keep(table.get_table_info()));
    filter_visible_tables(strategy, &catalog_name, db_name, db_id, tables)
        .await
        .map(Ok)
}

/// Checks the visibility of the listed tables `ids` before reading the metadata of the visible
/// ones.
async fn list_visible_tables_by_ids(
    strategy: &VisibilityStrategy,
    catalog_name: &str,
    db: &Arc<dyn Database>,
    mut ids: Vec<(String, u64)>,
    keep: TableInfoFilter,
) -> Result<std::result::Result<Vec<Arc<dyn Table>>, ErrorCode>> {
    if !matches!(strategy, VisibilityStrategy::NoCheck) {
        let db_id = db.get_db_info().database_id.db_id;
        let targets: Vec<_> = ids
            .iter()
            .map(|(name, id)| TableVisibilityTarget {
                table_name: name,
                table_id: *id,
            })
            .collect();
        let visible = visible_targets(strategy, catalog_name, db.name(), db_id, &targets).await?;
        ids = visible
            .into_iter()
            .map(|i| std::mem::take(&mut ids[i]))
            .collect();
    }
    Ok(db.list_tables_by_ids(ids, keep).await)
}

/// Disable table info refresh for catalog (for performance).
pub fn disable_catalog_refresh(catalog: Arc<dyn Catalog>) -> Result<Arc<dyn Catalog>> {
    catalog.disable_table_info_refresh()
}

pub(crate) async fn dump_tables(
    ctx: &Arc<dyn TableContext>,
    push_downs: Option<PushDownInfo>,
    catalog: &Arc<dyn Catalog>,
) -> Result<(Vec<DatabaseWithTables>, VisibilityStrategy)> {
    // An ATTACH table's current schema only exists in its source storage. Use the original catalog
    // when freshness is requested; otherwise avoid remote storage access and use the schema kept
    // in the meta server.
    let refresh = ctx.get_settings().get_enable_table_schema_refresh()?;
    let catalog = if refresh {
        catalog.clone()
    } else {
        disable_catalog_refresh(catalog.clone())?
    };

    let func_ctx = ctx.get_function_context()?;
    let filter_expr = push_downs
        .as_ref()
        .and_then(|p| p.filters.as_ref())
        .map(|f| f.filter.as_expr(&BUILTIN_FUNCTIONS));

    let (db_names, table_names) = match &filter_expr {
        Some(expr) => extract_leveled_strings(expr, &["database", "table"], &func_ctx)?,
        None => (vec![], vec![]),
    };
    let name_filter = filter_expr
        .as_ref()
        .map(|expr| NameFilter::for_table(expr, &func_ctx));

    collect_visible_tables(
        ctx,
        &catalog,
        &db_names,
        &table_names,
        name_filter,
        TableInfoFilter::All,
    )
    .await
}
