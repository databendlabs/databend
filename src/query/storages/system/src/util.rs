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

use std::borrow::Cow;
use std::collections::HashMap;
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
use databend_common_expression::ConstantFolder;
use databend_common_expression::DataBlock;
use databend_common_expression::Evaluator;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::expr::*;
use databend_common_expression::filter_helper::FilterHelpers;
use databend_common_expression::type_check::check_string;
use databend_common_expression::types::MutableBitmap;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_meta_app::principal::GrantObject;
use databend_common_meta_app::principal::UserPrivilegeType;
use databend_common_meta_app::schema::CatalogMeta;
use databend_common_meta_app::schema::CatalogOption;
use databend_common_meta_app::schema::database_name_ident::DatabaseNameIdent;
use databend_common_meta_app::tenant::Tenant;
use databend_common_users::GrantObjectVisibilityChecker;
use databend_common_users::Object;
use databend_common_users::TableVisibilityTarget;
use databend_common_users::filter_db_tables_by_visibility;
use databend_common_users::is_invisible_history_table;
use log::trace;
use log::warn;

pub(crate) async fn has_global_grant(ctx: &dyn TableContext) -> Result<bool> {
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

/// A prefix that every value of the string `column` passing `filter` starts with, or an empty
/// string. It comes from a required `LIKE` or from the range that `LIKE 'abc%'` plans as.
pub fn required_prefix(filter: &Expr<String>, column: &str, func_ctx: &FunctionContext) -> String {
    let literals = |func_name: &str| {
        let mut values = Vec::new();
        let mut reversed = Vec::new();
        filter.find_function_literals(func_name, &mut |id, scalar, column_is_left| {
            if id == column {
                match (column_is_left, scalar) {
                    (true, Scalar::String(s)) => values.push(s.clone()),
                    _ => reversed.push(scalar.clone()),
                }
            }
        });
        // Replacing a literal also replaces its uses with the column on the right.
        values.retain(|v| {
            !reversed.contains(&Scalar::String(v.clone()))
                && is_required(filter, func_name, column, v, func_ctx)
        });
        values
    };

    let mut prefixes: Vec<String> = literals("like")
        .iter()
        .map(|pattern| like_pattern_prefix(pattern))
        .collect();
    let lower_bounds = literals("gte");
    if !lower_bounds.is_empty() {
        for upper in literals("lt") {
            for lower in &lower_bounds {
                prefixes.push(range_prefix(lower, &upper));
            }
        }
    }
    prefixes
        .into_iter()
        .max_by_key(|p| p.len())
        .unwrap_or_default()
}

/// Whether `filter` is false once the calls of `func_name` on `column` and `value` are false.
fn is_required(
    filter: &Expr<String>,
    func_name: &str,
    column: &str,
    value: &str,
    func_ctx: &FunctionContext,
) -> bool {
    let value = Scalar::String(value.to_string());
    let replaced = filter.replace_function_literals(func_name, &mut |id, scalar, call| {
        (id == column && *scalar == value).then(|| {
            Expr::Constant(Constant {
                span: None,
                scalar: Scalar::Boolean(false),
                data_type: call.function.signature.return_type.clone(),
            })
        })
    });
    let (folded, _) = ConstantFolder::fold(Cow::Owned(replaced), func_ctx, &BUILTIN_FUNCTIONS);
    matches!(
        folded.as_ref(),
        Expr::Constant(Constant {
            scalar: Scalar::Boolean(false),
            ..
        })
    )
}

/// The literal text that LIKE `pattern` starts with, under its default `\` escape.
fn like_pattern_prefix(pattern: &str) -> String {
    let mut prefix = String::new();
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        match c {
            '%' | '_' => break,
            '\\' => match chars.next() {
                Some(escaped @ ('%' | '_' | '\\')) => prefix.push(escaped),
                _ => break,
            },
            c => prefix.push(c),
        }
    }
    prefix
}

/// A prefix of every string in `[lower, upper)` under byte order.
fn range_prefix(lower: &str, upper: &str) -> String {
    let (l, u) = (lower.as_bytes(), upper.as_bytes());
    // `LIKE 't1%'` plans as `['t1', 't2')`, whose strings all start with 't1'.
    if let (Some((last_l, head_l)), Some((last_u, head_u))) = (l.split_last(), u.split_last()) {
        if head_l == head_u && last_l.checked_add(1) == Some(*last_u) {
            return lower.to_string();
        }
    }
    // A string between the bounds keeps the bytes they share.
    let mut len = l.iter().zip(u).take_while(|(a, b)| a == b).count();
    while !lower.is_char_boundary(len) {
        len -= 1;
    }
    lower[..len].to_string()
}

/// The rows of `block` that can pass `filter`, so that a system table computes its costly
/// columns for them only. `block` follows `schema`, with placeholders in the `unavailable`
/// columns. `None` keeps every row, e.g., if `filter` reads an unavailable column. The scan
/// still applies `filter` afterwards, so this only skips work.
///
/// System tables run on the IO runtime, so the filter is evaluated on the query runtime.
pub async fn prefilter_rows(
    filter: Expr<String>,
    schema: TableSchemaRef,
    block: DataBlock,
    unavailable: &[&str],
    func_ctx: FunctionContext,
) -> Option<MutableBitmap> {
    if !filter.is_deterministic(&BUILTIN_FUNCTIONS)
        || filter
            .column_refs()
            .keys()
            .any(|name| unavailable.contains(&name.as_str()))
    {
        return None;
    }
    let expr = filter
        .project_column_ref(|name| schema.index_of(name))
        .ok()?;
    let evaluate = async move {
        let value = Evaluator::new(&block, &func_ctx, &BUILTIN_FUNCTIONS)
            .run(&expr)
            .ok()?;
        let predicate = FilterHelpers::decode_predicate(value);
        Some(FilterHelpers::filter_to_bitmap(predicate, block.num_rows()))
    };
    GlobalQueryRuntime::instance()
        .runtime()
        .spawn(evaluate)
        .await
        .ok()
        .flatten()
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
    pub id: u64,
    pub tables: Vec<Arc<dyn Table>>,
    /// Owner role by table id, for the tables found visible through their ownership.
    pub owners: HashMap<u64, String>,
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
    /// Check grants first. On the first miss, use the query's cached ownership checker.
    GrantsThenPreloaded {
        grants_checker: Arc<GrantObjectVisibilityChecker>,
        ctx: Arc<dyn TableContext>,
    },
}

/// For bounded filters, check grants first. `preload_ownerships` selects a single listing
/// instead of per-key lookups when grants alone do not decide visibility. Other filters use
/// `Preloaded`. External catalogs and users with global privileges skip the check.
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
    if should_use_optimized_visibility_path(db_count, table_count) {
        let grants_checker = ctx.get_visibility_checker(true, Object::All).await?;
        if grants_checker.has_global_db_table_privilege() {
            return Ok(VisibilityStrategy::NoCheck);
        }
        if preload_ownerships {
            return Ok(VisibilityStrategy::GrantsThenPreloaded {
                grants_checker,
                ctx: ctx.clone(),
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
    if visibility_checker.has_global_db_table_privilege() {
        return Ok(VisibilityStrategy::NoCheck);
    }
    Ok(VisibilityStrategy::Preloaded(visibility_checker))
}

/// Collects visible tables with unified permission checking logic, see `visibility_strategy`.
///
/// # Arguments
/// * `ctx` - Table context for getting user/roles info
/// * `catalog` - The catalog to query
/// * `filtered_db_names` - Database names from filter (empty = list all)
/// * `filtered_table_names` - Table names from filter (empty = list all)
/// * `name_prefix` - Prefix that every table name in the filter starts with
/// * `keep` - Which tables to return, decided from their metadata before they are built
///
/// # Returns
/// Visible tables and the strategy to reuse for related tables such as stream sources.
pub(crate) async fn collect_visible_tables(
    ctx: &Arc<dyn TableContext>,
    catalog: &Arc<dyn Catalog>,
    filtered_db_names: &[String],
    filtered_table_names: &[String],
    name_prefix: &str,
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

    // Get databases and tables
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
            name_prefix,
            keep,
        )
        .await?;
        let mut visible = match listed {
            Ok(visible) => visible,
            Err(err) => {
                warn!("Failed to get tables in database {}: {}", db_name, err);
                continue;
            }
        };
        // Neither global privileges nor ownership reveals these, so drop them for every strategy.
        visible
            .tables
            .retain(|table| !is_invisible_history_table(&catalog_name, &db_name, table.name()));
        trace!(
            "collect_visible_tables: list_visible_tables('{}', {}) took {:?}",
            db_name,
            visible.tables.len(),
            t.elapsed()
        );

        if !visible.tables.is_empty() {
            result.push(DatabaseWithTables {
                name: db_name,
                id: db_id,
                tables: visible.tables,
                owners: visible.owners,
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
        VisibilityStrategy::Optimized { .. } | VisibilityStrategy::GrantsThenPreloaded { .. } => {
            // For optimized path, we CANNOT filter databases early because:
            // 1. User might only have table-level ownership (no db grants)
            // 2. User might own the database (db ownership, no grants)
            // We must check at table level with full ownership info.
            true
        }
    }
}

/// Visible tables of one database, with the owner roles read while checking them.
#[derive(Default)]
pub(crate) struct VisibleTables {
    pub tables: Vec<Arc<dyn Table>>,
    /// Owner role by table id, for the tables found visible through their ownership.
    pub owners: HashMap<u64, String>,
}

/// Filter visible tables based on strategy.
pub(crate) async fn filter_visible_tables(
    strategy: &VisibilityStrategy,
    catalog_name: &str,
    db_name: &str,
    db_id: u64,
    tables: Vec<Arc<dyn Table>>,
) -> Result<VisibleTables> {
    if let VisibilityStrategy::NoCheck = strategy {
        return Ok(VisibleTables {
            tables,
            owners: HashMap::new(),
        });
    }
    let targets: Vec<TableVisibilityTarget> = tables
        .iter()
        .map(|t| TableVisibilityTarget {
            table_name: t.name(),
            table_id: t.get_id(),
        })
        .collect();
    let (visible, owners) =
        visible_targets(strategy, catalog_name, db_name, db_id, &targets).await?;
    Ok(VisibleTables {
        owners: owners
            .into_iter()
            .map(|(i, role)| (tables[i].get_id(), role))
            .collect(),
        tables: visible.into_iter().map(|i| tables[i].clone()).collect(),
    })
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

/// Indexes of the visible `targets`, with the owner roles read while checking them.
async fn visible_targets(
    strategy: &VisibilityStrategy,
    catalog_name: &str,
    db_name: &str,
    db_id: u64,
    targets: &[TableVisibilityTarget<'_>],
) -> Result<(Vec<usize>, Vec<(usize, String)>)> {
    match strategy {
        VisibilityStrategy::NoCheck => Ok(((0..targets.len()).collect(), vec![])),
        VisibilityStrategy::Preloaded(checker) => Ok((
            visible_by_checker(checker, catalog_name, db_name, db_id, targets),
            vec![],
        )),
        VisibilityStrategy::GrantsThenPreloaded {
            grants_checker,
            ctx,
        } => {
            let visible = visible_by_checker(grants_checker, catalog_name, db_name, db_id, targets);
            if visible.len() == targets.len() {
                return Ok((visible, vec![]));
            }
            let checker = ctx.get_visibility_checker(false, Object::All).await?;
            let visible = visible_by_checker(&checker, catalog_name, db_name, db_id, targets);
            Ok((visible, vec![]))
        }
        VisibilityStrategy::Optimized {
            grants_checker,
            effective_roles,
            tenant,
        } => {
            let result = filter_db_tables_by_visibility(
                grants_checker,
                effective_roles,
                tenant,
                catalog_name,
                db_name,
                db_id,
                targets,
            )
            .await?;
            Ok((result.visible_table_indexes, result.table_owners))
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

/// Lists the tables of `db` that `keep` accepts and the user can see.
///
/// Only the tables in `names` are read if it is not empty, otherwise only those whose name
/// starts with `name_prefix`. When the database lists table ids without metadata, visibility is
/// checked first and only the metadata of the visible tables is read. A failed listing is
/// returned inside, so that the caller can skip the database; a failed visibility check fails
/// the call.
pub(crate) async fn list_visible_tables(
    catalog: &Arc<dyn Catalog>,
    tenant: &Tenant,
    strategy: &VisibilityStrategy,
    db: &Arc<dyn Database>,
    names: &[String],
    name_prefix: &str,
    keep: TableInfoFilter,
) -> Result<std::result::Result<VisibleTables, ErrorCode>> {
    let catalog_name = catalog.name();
    let db_name = db.name();
    let db_id = db.get_db_info().database_id.db_id;
    let listed = if !names.is_empty() {
        // The catalog also finds the temporary tables of the session by name.
        catalog.mget_tables(tenant, db_name, names).await
    } else {
        match db.list_table_ids(name_prefix).await {
            Ok(Some(ids)) => {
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
    tables
        .retain(|table| table.name().starts_with(name_prefix) && keep.keep(table.get_table_info()));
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
) -> Result<std::result::Result<VisibleTables, ErrorCode>> {
    let mut owners = HashMap::new();
    if !matches!(strategy, VisibilityStrategy::NoCheck) {
        let db_id = db.get_db_info().database_id.db_id;
        let targets: Vec<_> = ids
            .iter()
            .map(|(name, id)| TableVisibilityTarget {
                table_name: name,
                table_id: *id,
            })
            .collect();
        let (visible, roles) =
            visible_targets(strategy, catalog_name, db.name(), db_id, &targets).await?;
        owners.extend(roles.into_iter().map(|(i, role)| (ids[i].1, role)));
        ids = visible
            .into_iter()
            .map(|i| std::mem::take(&mut ids[i]))
            .collect();
    }
    Ok(db
        .list_tables_by_ids(ids, keep)
        .await
        .map(|tables| VisibleTables { tables, owners }))
}

/// Disable table info refresh for catalog (for performance).
pub fn disable_catalog_refresh(catalog: Arc<dyn Catalog>) -> Result<Arc<dyn Catalog>> {
    catalog.disable_table_info_refresh()
}
