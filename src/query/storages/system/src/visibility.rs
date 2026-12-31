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

//! RBAC database and table visibility resolution for catalog-backed `system.*` tables.

use std::collections::BTreeSet;
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::database::Database;
use databend_common_catalog::database::TableInfoFilter;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::principal::OwnershipInfo;
use databend_common_meta_app::principal::OwnershipObject;
use databend_common_meta_app::principal::RoleInfo;
use databend_common_meta_app::schema::CatalogType;
use databend_common_meta_app::schema::database_name_ident::DatabaseNameIdent;
use databend_common_meta_app::tenant::Tenant;
use databend_common_users::GrantObjectVisibilityChecker;
use databend_common_users::MGET_OWNERSHIP_BATCH_SIZE;
use databend_common_users::Object;
use databend_common_users::TableVisibilityTarget;
use databend_common_users::UserApiProvider;
use databend_common_users::filter_db_tables_by_visibility;
use databend_common_users::has_table_name_grants;
use databend_common_users::is_invisible_history_table;
use databend_common_users::is_role_owner;
use log::trace;
use log::warn;

use crate::util::NameFilter;

/// Maximum number of db * table combinations for using optimized path.
pub const MAX_OPTIMIZED_PATH_CHECKS: usize = 20;

/// Maximum number of databases for db-only filter optimized path.
pub const MAX_OPTIMIZED_PATH_DB_ONLY: usize = 5;

/// At about 64 bytes per key, a lookup of this many ownerships stays far below the 32 MiB limit
/// of a meta request.
pub(crate) const MAX_OWNERSHIP_KEYS_PER_REQUEST: usize = 65536;

/// Returns whether the filtered query should use the optimized visibility path.
#[inline]
pub fn should_use_optimized_visibility_path(db_count: usize, table_count: usize) -> bool {
    if table_count == 0 {
        return db_count > 0 && db_count <= MAX_OPTIMIZED_PATH_DB_ONLY;
    }
    if db_count == 0 {
        table_count <= MAX_OPTIMIZED_PATH_CHECKS
    } else {
        db_count.saturating_mul(table_count) <= MAX_OPTIMIZED_PATH_CHECKS
    }
}

// ============================================================================
// Streaming Parallel Catalog Visibility (`system.columns`, `system.tables`, `system.views`)
// ============================================================================

#[derive(Clone)]
pub(crate) enum CatalogVisibility {
    NoCheck,
    Preloaded(Arc<GrantObjectVisibilityChecker>),
    Optimized {
        grants_checker: Arc<GrantObjectVisibilityChecker>,
        effective_roles: Arc<Vec<RoleInfo>>,
        tenant: Tenant,
    },
}

impl CatalogVisibility {
    pub async fn resolve(
        ctx: &Arc<dyn TableContext>,
        catalog: &Arc<dyn Catalog>,
        bounded_filter: bool,
        allow_optimized: bool,
    ) -> Result<Self> {
        if catalog.is_external() {
            return Ok(Self::NoCheck);
        }
        let grants_checker = ctx.get_visibility_checker(true, Object::All).await?;
        if grants_checker.has_global_db_table_privilege() {
            return Ok(Self::NoCheck);
        }
        if allow_optimized && bounded_filter && !ctx.ownerships_listed() {
            let effective_roles = ctx.get_all_effective_roles().await?;
            if !has_table_name_grants(&ctx.get_current_user()?, &effective_roles) {
                return Ok(Self::Optimized {
                    grants_checker,
                    effective_roles: Arc::new(effective_roles),
                    tenant: ctx.get_tenant(),
                });
            }
        }
        let checker = ctx.get_visibility_checker(false, Object::All).await?;
        Ok(Self::Preloaded(checker))
    }

    pub fn is_database_visible(&self, catalog_name: &str, db_name: &str, db_id: u64) -> bool {
        match self {
            Self::NoCheck | Self::Optimized { .. } => true,
            Self::Preloaded(checker) => {
                checker.check_database_visibility(catalog_name, db_name, db_id)
            }
        }
    }

    /// Resolves and deduplicates candidate databases for `catalog`.
    ///
    /// Deduplicating both the resolved `db_names` set and the returned `Database` handles prevents
    /// duplicate scans when a non-global user holds an ID-based grant on `system` (`db_id = 0`),
    /// where `get_visibility_database()` emits both `(Some("system"), None)` and `(None, Some(&0))`.
    pub async fn resolve_databases(
        &self,
        ctx: &Arc<dyn TableContext>,
        catalog: &Arc<dyn Catalog>,
        tenant: &Tenant,
        ctl_name: &str,
        explicit_db_names: &[String],
        push_warnings: bool,
    ) -> Result<Vec<Arc<dyn Database>>> {
        if !explicit_db_names.is_empty() {
            let unique_names: BTreeSet<&str> =
                explicit_db_names.iter().map(String::as_str).collect();
            let idents: Vec<DatabaseNameIdent> = unique_names
                .into_iter()
                .map(|name| DatabaseNameIdent::new(tenant, name))
                .collect();
            return match catalog.mget_databases(tenant, &idents).await {
                Ok(dbs) => Ok(dedup_databases(dbs)),
                Err(err) if catalog.is_external() => {
                    let msg = format!("Get databases failed on catalog {}: {}", ctl_name, err);
                    warn!("{}", msg);
                    if push_warnings {
                        ctx.push_warning(msg);
                    }
                    Ok(Vec::new())
                }
                Err(err) => Err(err),
            };
        }

        if catalog.info().catalog_type() == CatalogType::Default
            && let Self::Preloaded(checker) = self
            && let Some(catalog_dbs) = checker.get_visibility_database()
        {
            let mut final_dbs = Vec::new();
            for (vis_ctl_name, dbs) in catalog_dbs {
                if ctl_name == vis_ctl_name {
                    let mut db_names = collect_unique_db_names(
                        dbs.iter().filter_map(|(name, _)| *name),
                        std::iter::empty::<String>(),
                    );
                    let db_ids: Vec<u64> =
                        dbs.iter().filter_map(|(_, id)| (*id).copied()).collect();
                    if !db_ids.is_empty() {
                        match catalog.mget_database_names_by_ids(tenant, &db_ids).await {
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
                        .map(|name| DatabaseNameIdent::new(tenant, name))
                        .collect();
                    final_dbs.extend(catalog.mget_databases(tenant, &idents).await?);
                }
            }
            return Ok(dedup_databases(final_dbs));
        }

        match catalog.list_databases(tenant).await {
            Ok(dbs) => Ok(dedup_databases(dbs)),
            Err(err) if push_warnings => {
                let msg = format!("List databases failed on catalog {}: {}", ctl_name, err);
                warn!("{}", msg);
                ctx.push_warning(msg);
                Ok(Vec::new())
            }
            Err(err) => Err(err),
        }
    }

    pub async fn check_db_owned_in_optimized(
        &self,
        catalog_name: &str,
        db_id: u64,
    ) -> Result<Option<bool>> {
        match self {
            Self::Optimized {
                effective_roles,
                tenant,
                ..
            } => {
                let db_ownership = UserApiProvider::instance()
                    .get_ownership(tenant, &OwnershipObject::Database {
                        catalog_name: catalog_name.to_string(),
                        db_id,
                    })
                    .await?;
                Ok(Some(db_ownership.is_some_and(|o| {
                    is_role_owner(Some(&o.role), effective_roles)
                })))
            }
            _ => Ok(None),
        }
    }

    pub async fn filter_table_ids(
        &self,
        catalog_name: &str,
        db_name: &str,
        db_id: u64,
        mut ids: Vec<(String, u64)>,
        db_owned_in_optimized: Option<bool>,
    ) -> Result<Vec<(String, u64)>> {
        match self {
            Self::NoCheck => Ok(ids),
            Self::Preloaded(checker) => {
                ids.retain(|(name, id)| {
                    checker.check_table_visibility(catalog_name, db_name, name, db_id, *id)
                });
                Ok(ids)
            }
            Self::Optimized {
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
                        table_name: name.as_str(),
                        table_id: *id,
                    })
                    .collect();

                let visible_indices = if db_owned_in_optimized == Some(false) {
                    filter_table_owners_only(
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

    pub async fn filter_loaded_tables(
        &self,
        catalog_name: &str,
        db_name: &str,
        db_id: u64,
        keep: TableInfoFilter,
        mut tables: Vec<Arc<dyn Table>>,
    ) -> Result<Vec<Arc<dyn Table>>> {
        tables.retain(|t| {
            keep.keep(t.get_table_info())
                && !is_invisible_history_table(catalog_name, db_name, t.name())
        });
        if tables.is_empty() {
            return Ok(tables);
        }
        match self {
            Self::NoCheck => Ok(tables),
            Self::Preloaded(checker) => {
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
            Self::Optimized {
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
}

fn collect_unique_db_names<'a>(
    direct_names: impl IntoIterator<Item = &'a str>,
    resolved_names: impl IntoIterator<Item = String>,
) -> BTreeSet<String> {
    let mut set: BTreeSet<String> = direct_names.into_iter().map(str::to_string).collect();
    set.extend(resolved_names);
    set
}

fn dedup_databases(dbs: Vec<Arc<dyn Database>>) -> Vec<Arc<dyn Database>> {
    let mut seen = HashSet::with_capacity(dbs.len());
    dbs.into_iter()
        .filter(|db| seen.insert(db.name().to_string()))
        .collect()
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
        if checker.check_table_visibility(catalog_name, db_name, t.table_name, db_id, t.table_id) {
            visible.push(idx);
        } else {
            unresolved.push(idx);
        }
    }
    if unresolved.is_empty() {
        return Ok(visible);
    }

    let user_api = UserApiProvider::instance();
    for batch in unresolved.chunks(MGET_OWNERSHIP_BATCH_SIZE) {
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

// ============================================================================
// One-Block Table Visibility Collection (`system.statistics`, `system.streams`)
// ============================================================================

/// Database info with its tables for visibility checking.
pub(crate) struct DatabaseWithTables {
    pub name: String,
    pub tables: Vec<Arc<dyn Table>>,
}

/// Unified visibility checker strategy for one-block system tables.
pub(crate) enum VisibilityStrategy {
    /// External catalog, global privileges, or visibility checked by the caller.
    NoCheck,
    /// Check grants and ownerships loaded together.
    Preloaded(Arc<GrantObjectVisibilityChecker>),
    /// Check grants first and look up ownerships by key for unresolved tables.
    Optimized {
        grants_checker: Arc<GrantObjectVisibilityChecker>,
        effective_roles: Vec<RoleInfo>,
        tenant: Tenant,
    },
    /// Check grants first. On the first miss, use the query's cached ownership checker, or for one
    /// database, look up the owners by key until the query lists all ownerships.
    GrantsThenPreloaded {
        grants_checker: Arc<GrantObjectVisibilityChecker>,
        ctx: Arc<dyn TableContext>,
        lookup_by_key: bool,
    },
}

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
    let grants_checker = ctx.get_visibility_checker(true, Object::All).await?;
    if grants_checker.has_global_db_table_privilege() {
        return Ok(VisibilityStrategy::NoCheck);
    }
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
            true
        }
    }
}

pub(crate) async fn filter_visible_tables(
    strategy: &VisibilityStrategy,
    catalog_name: &str,
    db_name: &str,
    db_id: u64,
    tables: Vec<Arc<dyn Table>>,
) -> Result<Vec<Arc<dyn Table>>> {
    let targets: Vec<TableVisibilityTarget<'_>> = tables
        .iter()
        .map(|t| TableVisibilityTarget {
            table_name: t.name(),
            table_id: t.get_id(),
        })
        .collect();
    let visible = visible_targets(strategy, catalog_name, db_name, db_id, &targets).await?;
    Ok(visible.into_iter().map(|i| tables[i].clone()).collect())
}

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

async fn get_databases(
    catalog: &Arc<dyn Catalog>,
    tenant: &Tenant,
    filtered_db_names: &[String],
) -> Result<Vec<Arc<dyn Database>>> {
    if filtered_db_names.is_empty() {
        catalog.list_databases(tenant).await
    } else {
        let unique: BTreeSet<&str> = filtered_db_names.iter().map(String::as_str).collect();
        let db_idents: Vec<DatabaseNameIdent> = unique
            .into_iter()
            .map(|name| DatabaseNameIdent::new(tenant, name))
            .collect();
        catalog.mget_databases(tenant, &db_idents).await
    }
}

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_collect_unique_db_names_deduplicates_system_name_and_id_grant() {
        // When a non-global user holds an ID-based grant on `system.one` (`db_id = 0`),
        // `get_visibility_database()` yields both direct `"system"` and ID-resolved `"system"`.
        let names = collect_unique_db_names(["information_schema", "system"], vec![
            "system".to_string(),
            "app_db".to_string(),
        ]);
        assert_eq!(names.into_iter().collect::<Vec<_>>(), vec![
            "app_db",
            "information_schema",
            "system"
        ]);
    }

    #[test]
    fn test_should_use_optimized_visibility_path_bounds() {
        assert!(!should_use_optimized_visibility_path(0, 0));
        assert!(should_use_optimized_visibility_path(5, 0));
        assert!(!should_use_optimized_visibility_path(6, 0));
        assert!(should_use_optimized_visibility_path(0, 20));
        assert!(!should_use_optimized_visibility_path(0, 21));
        assert!(should_use_optimized_visibility_path(4, 5));
        assert!(!should_use_optimized_visibility_path(5, 5));
    }
}
