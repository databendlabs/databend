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
use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;

use databend_common_base::base::GlobalInstance;
use databend_common_catalog::catalog::CATALOG_DEFAULT;
use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::plan::DataSourceInfo;
use databend_common_catalog::table::Table;
use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_management::WarehouseInfo;
use databend_common_meta_api::DatamaskApi;
use databend_common_meta_api::RowAccessPolicyApi;
use databend_common_meta_app::data_mask::DataMaskNameIdent;
use databend_common_meta_app::principal::BUILTIN_ROLE_PUBLIC;
use databend_common_meta_app::principal::GetProcedureReq;
use databend_common_meta_app::principal::GrantObject;
use databend_common_meta_app::principal::OwnershipInfo;
use databend_common_meta_app::principal::OwnershipObject;
use databend_common_meta_app::principal::ProcedureNameIdent;
use databend_common_meta_app::principal::SENSITIVE_SYSTEM_RESOURCE;
use databend_common_meta_app::principal::SYSTEM_TABLES_ALLOW_LIST;
use databend_common_meta_app::principal::StageInfo;
use databend_common_meta_app::principal::StageType;
use databend_common_meta_app::principal::UserGrantSet;
use databend_common_meta_app::principal::UserPrivilegeSet;
use databend_common_meta_app::principal::UserPrivilegeType;
use databend_common_meta_app::row_access_policy::RowAccessPolicyNameIdent;
use databend_common_meta_app::schema::is_materialized_view_engine;
use databend_common_meta_app::tenant::Tenant;
use databend_common_settings::is_rbac_upgrade_setting;
use databend_common_sql::DefinitionScope;
use databend_common_sql::IndexType;
use databend_common_sql::Metadata;
use databend_common_sql::Planner;
use databend_common_sql::binder::MutationType;
use databend_common_sql::plans::AlterSharePlanAction;
use databend_common_sql::plans::CreateStreamPlan;
use databend_common_sql::plans::InsertInputSource;
use databend_common_sql::plans::MaintenanceTarget;
use databend_common_sql::plans::ModifyColumnAction;
use databend_common_sql::plans::OptimizeCompactBlock;
use databend_common_sql::plans::PresignAction;
use databend_common_sql::plans::RewriteKind;
use databend_common_sql::plans::SetScalarsOrQuery;
use databend_common_sql::plans::ShareGrantObject;
use databend_common_sql::plans::TagSetObject;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_stream::stream_table::StreamTable;
use databend_common_users::BUILTIN_ROLE_ACCOUNT_ADMIN;
use databend_common_users::MGET_OWNERSHIP_BATCH_SIZE;
use databend_common_users::RoleCacheManager;
use databend_common_users::UserApiProvider;
use databend_storages_common_table_meta::table::OPT_KEY_DATABASE_ID;
use databend_storages_common_table_meta::table::OPT_KEY_STORAGE_PREFIX;
use databend_storages_common_table_meta::table::OPT_KEY_TEMP_PREFIX;
use fastrace::Span;
use fastrace::future::FutureExt;
use parking_lot::Mutex;

use crate::ee_features::ResourcesManagement;
use crate::history_tables::session::get_history_log_user;
use crate::interpreters::access::AccessChecker;
use crate::meta_service_error;
use crate::sessions::QueryContext;
use crate::sessions::Session;
use crate::sessions::TableContextAuthorization;
use crate::sessions::TableContextCluster;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTableAccess;
use crate::share::share_mgr;
use crate::sql::plans::Plan;

pub struct PrivilegeAccess {
    ctx: Arc<QueryContext>,
    cache: QueryAccessCache,
}

/// Lookups memoized while one plan is checked.
///
/// `Accessor::create` builds a new `PrivilegeAccess` for every `InterpreterFactory::get`, so
/// entries never outlive the access check of a single statement. Only successful lookups are
/// stored; Meta errors are returned to the caller and retried on the next lookup.
#[derive(Default)]
struct QueryAccessCache {
    /// Keyed by `(catalog, database)` name.
    database_ids: Mutex<HashMap<(String, String), u64>>,
    /// Keyed by `(object, check_current_role_only)`; the two role scopes can disagree.
    ownerships: Mutex<HashMap<(OwnershipObject, bool), bool>>,
}

impl QueryAccessCache {
    async fn get_or_load_database_id<F, Fut>(
        &self,
        catalog_name: &str,
        database_name: &str,
        load: F,
    ) -> Result<u64>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<u64>>,
    {
        let key = (catalog_name.to_string(), database_name.to_string());
        let cached = self.database_ids.lock().get(&key).copied();
        if let Some(db_id) = cached {
            return Ok(db_id);
        }
        let db_id = load().await?;
        self.database_ids.lock().insert(key, db_id);
        Ok(db_id)
    }

    async fn get_or_load_ownership<F, Fut>(
        &self,
        object: &OwnershipObject,
        check_current_role_only: bool,
        load: F,
    ) -> Result<bool>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<bool>>,
    {
        let key = (object.clone(), check_current_role_only);
        let cached = self.ownerships.lock().get(&key).copied();
        if let Some(has_ownership) = cached {
            return Ok(has_ownership);
        }
        let has_ownership = load().await?;
        self.ownerships.lock().insert(key, has_ownership);
        Ok(has_ownership)
    }

    fn contains_ownership(&self, object: &OwnershipObject, check_current_role_only: bool) -> bool {
        self.ownerships
            .lock()
            .contains_key(&(object.clone(), check_current_role_only))
    }

    /// Stores prefetched answers, which are computed against all effective roles.
    fn insert_ownerships(&self, checks: Vec<(OwnershipObject, bool)>) {
        let mut ownerships = self.ownerships.lock();
        for (object, has_ownership) in checks {
            ownerships.insert((object, false), has_ownership);
        }
    }
}

/// A table whose explicit grants did not match; check table or database ownership.
struct PendingOwnership<'a> {
    catalog_name: &'a str,
    db_name: Cow<'a, str>,
    table_name: Cow<'a, str>,
    db_id: u64,
    table_id: u64,
}

impl PendingOwnership<'_> {
    fn table_owner(&self) -> OwnershipObject {
        OwnershipObject::Table {
            catalog_name: self.catalog_name.to_string(),
            db_id: self.db_id,
            table_id: self.table_id,
        }
    }

    fn database_owner(&self) -> OwnershipObject {
        OwnershipObject::Database {
            catalog_name: self.catalog_name.to_string(),
            db_id: self.db_id,
        }
    }
}

/// Meta lookups used by the ownership prefetch, separated so tests can observe and fail them.
#[async_trait::async_trait]
trait OwnershipLookup: Send + Sync {
    async fn load_ownerships(
        &self,
        tenant: &Tenant,
        objects: &[OwnershipObject],
    ) -> Result<Vec<Option<OwnershipInfo>>>;

    async fn role_exists(&self, tenant: &Tenant, role: &str) -> Result<bool>;
}

#[async_trait::async_trait]
impl OwnershipLookup for UserApiProvider {
    async fn load_ownerships(
        &self,
        tenant: &Tenant,
        objects: &[OwnershipObject],
    ) -> Result<Vec<Option<OwnershipInfo>>> {
        self.mget_ownerships(tenant, objects).await
    }

    async fn role_exists(&self, tenant: &Tenant, role: &str) -> Result<bool> {
        self.exists_role(tenant, role.to_string()).await
    }
}

/// Resolves whether any of `effective_roles` owns each object, with batched Meta reads.
///
/// Follows `UserApiProvider::get_ownership`: an object without an ownership record, or whose
/// owner role no longer exists, is owned by `account_admin`. The role existence lookup only
/// decides between the recorded owner and `account_admin`, so it is skipped when both give
/// the same answer. Nothing is returned unless every batch succeeds.
async fn load_ownership_checks(
    api: &dyn OwnershipLookup,
    tenant: &Tenant,
    objects: &[OwnershipObject],
    effective_roles: &HashSet<String>,
) -> Result<Vec<(OwnershipObject, bool)>> {
    let admin_is_effective = effective_roles.contains(BUILTIN_ROLE_ACCOUNT_ADMIN);
    let mut role_exists = HashMap::new();
    let mut checks = Vec::with_capacity(objects.len());
    for batch in objects.chunks(MGET_OWNERSHIP_BATCH_SIZE) {
        let ownerships = api.load_ownerships(tenant, batch).await?;
        if ownerships.len() != batch.len() {
            return Err(ErrorCode::Internal(format!(
                "ownership MGET expected {} responses, got {}",
                batch.len(),
                ownerships.len()
            )));
        }
        // Results are positional: a table ownership key does not encode `db_id`, so the
        // returned record is not compared against the requested object.
        for (object, ownership) in batch.iter().zip(ownerships) {
            let has_ownership = match ownership {
                None => admin_is_effective,
                Some(owner) => {
                    let owner_is_effective = effective_roles.contains(&owner.role);
                    if owner_is_effective == admin_is_effective {
                        owner_is_effective
                    } else {
                        let exists = match role_exists.get(&owner.role) {
                            Some(exists) => *exists,
                            None => {
                                let exists = api.role_exists(tenant, &owner.role).await?;
                                role_exists.insert(owner.role, exists);
                                exists
                            }
                        };
                        if exists {
                            owner_is_effective
                        } else {
                            admin_is_effective
                        }
                    }
                }
            };
            checks.push((object.clone(), has_ownership));
        }
    }
    Ok(checks)
}

// table functions that need `Super` privilege
const SYSTEM_TABLE_FUNCTIONS: &[&str] = &[
    "fuse_amend",
    "set_cache_capacity",
    "send_notification",
    "fuse_vacuum_drop_aggregating_index",
    "fuse_vacuum_drop_inverted_index",
    "fuse_vacuum2",
    "fuse_vacuum_temporary_table",
    "fuse_virtual_column_build",
    "fuse_time_travel_size",
];

fn is_system_table_function(table_func_name: &str) -> bool {
    SYSTEM_TABLE_FUNCTIONS
        .iter()
        .any(|x| x.eq_ignore_ascii_case(table_func_name))
}

pub(crate) async fn validate_stage_write_access(
    ctx: Arc<QueryContext>,
    stage: &StageInfo,
) -> Result<()> {
    PrivilegeAccess::new(ctx)
        .validate_stage_access(stage, UserPrivilegeType::Write)
        .await
}

pub(crate) async fn validate_share_management_for_connection(
    ctx: Arc<QueryContext>,
    connection: Option<&str>,
) -> Result<()> {
    PrivilegeAccess::new(ctx)
        .validate_share_management_access(connection)
        .await
}

pub(crate) async fn check_refresh_mv_source_access(
    ctx: Arc<QueryContext>,
    mv_table: &dyn Table,
) -> Result<()> {
    PrivilegeAccess::new(ctx)
        .validate_mv_source_access(mv_table)
        .await
}

pub(crate) async fn has_refresh_virtual_column_privilege(
    ctx: Arc<QueryContext>,
    catalog_name: &str,
    db_name: &str,
    table_name: &str,
) -> bool {
    PrivilegeAccess::new(ctx)
        .validate_table_access(
            catalog_name,
            db_name,
            table_name,
            UserPrivilegeType::Super,
            false,
            false,
        )
        .await
        .is_ok()
}

pub(crate) async fn validate_share_object_by_id(
    ctx: Arc<QueryContext>,
    database_id: u64,
    table_id: Option<u64>,
) -> Result<()> {
    let checker = PrivilegeAccess::new(ctx);
    let catalog = checker.ctx.get_default_catalog()?;
    let catalog_name = catalog.name();
    let (id_object, privilege) = match table_id {
        Some(table_id) => (
            GrantObject::TableById(catalog_name.clone(), database_id, table_id),
            UserPrivilegeType::Select,
        ),
        None => (
            GrantObject::DatabaseById(catalog_name.clone(), database_id),
            UserPrivilegeType::Usage,
        ),
    };
    match checker
        .validate_access(&id_object, privilege, false, false)
        .await
    {
        Ok(()) => return Ok(()),
        Err(err) if err.code() == ErrorCode::PERMISSION_DENIED => {}
        Err(err) => return Err(err),
    }

    let database = catalog.get_db_name_by_id(database_id).await?;
    match table_id {
        Some(table_id) => {
            let table = catalog
                .get_table_name_by_id(table_id)
                .await?
                .ok_or_else(|| {
                    ErrorCode::UnknownTable(format!("Unknown table id '{}'", table_id))
                })?;
            checker
                .validate_table_access(
                    &catalog_name,
                    &database,
                    &table,
                    UserPrivilegeType::Select,
                    false,
                    false,
                )
                .await
        }
        None => {
            checker
                .validate_db_access(&catalog_name, &database, UserPrivilegeType::Usage, false)
                .await
        }
    }
}

impl PrivilegeAccess {
    fn new(ctx: Arc<QueryContext>) -> Self {
        PrivilegeAccess {
            ctx,
            cache: QueryAccessCache::default(),
        }
    }

    pub fn create(ctx: Arc<QueryContext>) -> Box<dyn AccessChecker> {
        Box::new(PrivilegeAccess::new(ctx))
    }

    async fn get_database_id(
        &self,
        tenant: &Tenant,
        catalog: &Arc<dyn Catalog>,
        database_name: &str,
    ) -> Result<u64> {
        self.cache
            .get_or_load_database_id(&catalog.name(), database_name, || async {
                Ok(catalog
                    .get_database(tenant, database_name)
                    .await?
                    .get_db_info()
                    .database_id
                    .db_id)
            })
            .await
    }

    async fn has_ownership_cached(
        &self,
        session: &Arc<Session>,
        object: &OwnershipObject,
        check_current_role_only: bool,
    ) -> Result<bool> {
        self.cache
            .get_or_load_ownership(object, check_current_role_only, || {
                session.has_ownership(object, check_current_role_only)
            })
            .await
    }

    // PrivilegeAccess checks the privilege by names, we'd need to convert the GrantObject to
    // OwnerObject to check the privilege.
    // Currently we checks db/table ownerships by id, stage/udf ownerships by name.
    async fn convert_to_owner_object(
        &self,
        object: &GrantObject,
        disable_table_info_refresh: bool,
    ) -> Result<Option<OwnershipObject>> {
        let tenant = self.ctx.get_tenant();

        let object = match object {
            GrantObject::Database(catalog_name, db_name) => {
                if db_name.to_lowercase() == "system" {
                    return Ok(None);
                }
                let catalog = self.ctx.get_catalog(catalog_name).await?;
                let db_id = self.get_database_id(&tenant, &catalog, db_name).await?;
                OwnershipObject::Database {
                    catalog_name: catalog_name.clone(),
                    db_id,
                }
            }
            GrantObject::Table(catalog_name, db_name, table_name) => {
                if db_name.to_lowercase() == "system" {
                    return Ok(None);
                }
                let catalog = if !disable_table_info_refresh {
                    self.ctx.get_catalog(catalog_name).await?
                } else {
                    self.ctx
                        .get_catalog(catalog_name)
                        .await?
                        .disable_table_info_refresh()?
                };
                let db_id = self.get_database_id(&tenant, &catalog, db_name).await?;
                let table_id = if !disable_table_info_refresh {
                    self.ctx
                        .get_table(catalog_name, db_name, table_name)
                        .await?
                        .get_id()
                } else {
                    match self.ctx.get_table(catalog_name, db_name, table_name).await {
                        Ok(table) => table.get_id(),
                        // attach table issue_16121 xx, then vacuum drop table from issue_16121 , then drop table
                        // should disable catalog
                        Err(_) => {
                            let cat = catalog.disable_table_info_refresh()?;
                            cat.get_table(&tenant, db_name, table_name).await?.get_id()
                        }
                    }
                };
                OwnershipObject::Table {
                    catalog_name: catalog_name.clone(),
                    db_id,
                    table_id,
                }
            }
            GrantObject::DatabaseById(catalog_name, db_id) => OwnershipObject::Database {
                catalog_name: catalog_name.clone(),
                db_id: *db_id,
            },
            GrantObject::TableById(catalog_name, db_id, table_id) => OwnershipObject::Table {
                catalog_name: catalog_name.clone(),
                db_id: *db_id,
                table_id: *table_id,
            },
            GrantObject::Stage(name) => OwnershipObject::Stage {
                name: name.to_string(),
            },
            GrantObject::UDF(name) => OwnershipObject::UDF {
                name: name.to_string(),
            },
            GrantObject::Warehouse(id) => OwnershipObject::Warehouse { id: id.to_string() },
            GrantObject::Connection(name) => OwnershipObject::Connection {
                name: name.to_string(),
            },
            GrantObject::Sequence(name) => OwnershipObject::Sequence {
                name: name.to_string(),
            },
            GrantObject::Procedure(procedure_id) => OwnershipObject::Procedure {
                procedure_id: *procedure_id,
            },
            GrantObject::MaskingPolicy(policy_id) => OwnershipObject::MaskingPolicy {
                policy_id: *policy_id,
            },
            GrantObject::RowAccessPolicy(policy_id) => OwnershipObject::RowAccessPolicy {
                policy_id: *policy_id,
            },
            GrantObject::Global | GrantObject::Integration(_) => return Ok(None),
        };

        Ok(Some(object))
    }

    fn access_system_history(
        &self,
        catalog_name: Option<&str>,
        db_name: Option<&str>,
        stage_name: Option<&str>,
        privilege: UserPrivilegeType,
    ) -> Result<()> {
        let cluster = self.ctx.get_cluster();
        let cluster_id = cluster.get_cluster_id().unwrap_or_default();
        let tenant_id = GlobalConfig::instance().query.tenant_id.clone();
        if get_history_log_user(tenant_id.tenant_name(), &cluster_id).identity()
            == self.ctx.get_current_user()?.identity()
        {
            return Ok(());
        }
        match (catalog_name, db_name, stage_name) {
            (Some(catalog_name), Some(db_name), None) => {
                if catalog_name == CATALOG_DEFAULT
                    && db_name.eq_ignore_ascii_case(SENSITIVE_SYSTEM_RESOURCE)
                    && !matches!(
                        privilege,
                        UserPrivilegeType::Select | UserPrivilegeType::Drop
                    )
                {
                    return Err(ErrorCode::PermissionDenied(format!(
                        "Permission Denied: Operation '{:?}' on database 'default.system_history' is not allowed. This sensitive system resource only supports 'SELECT' and 'DROP'",
                        privilege
                    )));
                }
            }
            (None, None, Some(stage_name)) => {
                let config = GlobalConfig::instance();
                let sensitive_system_stage = config.log.history.stage_name.clone();

                return if stage_name.eq_ignore_ascii_case(&sensitive_system_stage) {
                    if let Some(current_role) = self.ctx.get_current_role() {
                        if current_role.name == BUILTIN_ROLE_ACCOUNT_ADMIN {
                            Ok(())
                        } else {
                            Err(ErrorCode::PermissionDenied(format!(
                                "Permission Denied: Operation '{:?}' on stage {sensitive_system_stage} is not allowed",
                                privilege
                            )))
                        }
                    } else {
                        Err(ErrorCode::PermissionDenied(format!(
                            "Permission Denied: Operation '{:?}' on stage {sensitive_system_stage} is not allowed",
                            privilege
                        )))
                    }
                } else {
                    Ok(())
                };
            }
            _ => unreachable!(),
        }

        Ok(())
    }

    /// SHOW can reuse the ownership listing after a database-owner miss. USE cannot.
    async fn check_db_tb_ownership(
        &self,
        identity: &str,
        catalog: &str,
        database: &str,
        db_id: u64,
        check_db_first: bool,
    ) -> Result<()> {
        let roles: HashSet<_> = self
            .ctx
            .get_all_effective_roles()
            .await?
            .into_iter()
            .map(|role| role.name)
            .collect();
        if roles.contains(BUILTIN_ROLE_ACCOUNT_ADMIN) {
            return Ok(());
        }

        if check_db_first && !self.ctx.ownerships_listed() {
            let object = OwnershipObject::Database {
                catalog_name: catalog.to_string(),
                db_id,
            };
            let owners = UserApiProvider::instance()
                .mget_ownerships(&self.ctx.get_tenant(), &[object])
                .await?;
            if owners
                .into_iter()
                .flatten()
                .any(|o| roles.contains(&o.role))
            {
                return Ok(());
            }
        }

        let ownerships = self.ctx.list_ownerships().await?;
        if ownerships.iter().any(|owner| {
            matches!(
                &owner.object,
                OwnershipObject::Database { catalog_name, db_id: id }
                    | OwnershipObject::Table { catalog_name, db_id: id, .. }
                    if catalog_name == catalog && *id == db_id
            ) && roles.contains(&owner.role)
        }) {
            return Ok(());
        }
        Err(ErrorCode::PermissionDenied(format!(
            "Permission denied: User {} does not have the required privileges for database '{}'",
            identity, database
        )))
    }

    async fn validate_db_access(
        &self,
        catalog_name: &str,
        db_name: &str,
        privileges: UserPrivilegeType,
        if_exists: bool,
    ) -> Result<()> {
        self.access_system_history(Some(catalog_name), Some(db_name), None, privileges)?;
        let tenant = self.ctx.get_tenant();
        let catalog = self.ctx.get_catalog(catalog_name).await?;
        if if_exists && !catalog.exists_database(&tenant, db_name).await? {
            return Ok(());
        }
        let check_current_role_only = match privileges {
            // create table/stream need check db's Create Privilege
            UserPrivilegeType::Create => true,
            _ => false,
        };
        match self
            .validate_access(
                &GrantObject::Database(catalog_name.to_string(), db_name.to_string()),
                privileges,
                check_current_role_only,
                false,
            )
            .await
        {
            Ok(_) => {
                return Ok(());
            }
            Err(_err) => {
                match self.get_database_id(&tenant, &catalog, db_name).await {
                    Ok(db_id) => {
                        if let Err(err) = self
                            .validate_access(
                                &GrantObject::DatabaseById(catalog_name.to_string(), db_id),
                                privileges,
                                check_current_role_only,
                                false,
                            )
                            .await
                        {
                            if err.code() != ErrorCode::PERMISSION_DENIED {
                                return Err(err);
                            }
                            let current_user = self.ctx.get_current_user()?;
                            let session = self.ctx.get_current_session();
                            let roles_name = if check_current_role_only {
                                // Roles name use to return err msg. If None no need to return Err
                                session
                                    .get_current_role()
                                    .map(|r| r.name)
                                    .unwrap_or_default()
                            } else {
                                session
                                    .get_all_effective_roles()
                                    .await?
                                    .iter()
                                    .map(|r| r.name.clone())
                                    .collect::<Vec<_>>()
                                    .join(",")
                            };

                            return Err(ErrorCode::PermissionDenied(format!(
                                "Permission denied: privilege [{:?}] is required on '{}'.'{}'.* for user {} with roles [{}]. \
                                Note: Please ensure that your current role have the appropriate permissions to create a new Object",
                                privileges,
                                catalog_name,
                                db_name,
                                current_user.identity().display(),
                                roles_name,
                            )));
                        }
                    }
                    Err(e) => match e.code() {
                        ErrorCode::UNKNOWN_DATABASE
                        | ErrorCode::UNKNOWN_TABLE
                        | ErrorCode::ILLEGAL_STREAM
                        | ErrorCode::UNKNOWN_CATALOG
                            if if_exists =>
                        {
                            return Ok(());
                        }
                        _ => return Err(e.add_message("error on validating database access")),
                    },
                }
            }
        }
        Ok(())
    }

    /// Whether the table this query resolved under the name is a temporary table.
    ///
    /// The queries of a session share its temporary tables, so the session may hold one under
    /// the name of the permanent table this query resolved. Only the resolved table decides the
    /// exemption, and resolving it here keeps the name on that table for the rest of the query.
    async fn is_resolved_temp_table(
        &self,
        catalog_name: &str,
        db_name: &str,
        table_name: &str,
    ) -> bool {
        self.ctx.is_temp_table(catalog_name, db_name, table_name)
            && self
                .ctx
                .get_table(catalog_name, db_name, table_name)
                .await
                .is_ok_and(|table| table.is_temp())
    }

    async fn validate_table_access(
        &self,
        catalog_name: &str,
        db_name: &str,
        table_name: &str,
        privilege: UserPrivilegeType,
        if_exists: bool,
        disable_table_info_refresh: bool,
    ) -> Result<()> {
        // skip checking the privilege on system tables.
        if ((db_name == "system" && SYSTEM_TABLES_ALLOW_LIST.iter().any(|x| x == &table_name))
            || db_name == "information_schema")
            && privilege == UserPrivilegeType::Select
        {
            return Ok(());
        }

        self.access_system_history(Some(catalog_name), Some(db_name), None, privilege)?;

        if self
            .is_resolved_temp_table(catalog_name, db_name, table_name)
            .await
        {
            return Ok(());
        }

        let tenant = self.ctx.get_tenant();

        match self.ctx.get_catalog(catalog_name).await {
            Ok(catalog) => {
                // Built-in table functions are bound in the system database. Ordinary
                // tables with the same name must still be checked against their grants.
                if db_name == "system" && catalog.exists_table_function(table_name) {
                    return self.validate_table_function_access(table_name).await;
                }
                // to keep compatibility with the legacy privileges which granted by table name,
                // we'd both check the privileges by name and id.
                // we'll completely move to the id side in the future.
                match self
                    .validate_access(
                        &GrantObject::Table(
                            catalog_name.to_string(),
                            db_name.to_string(),
                            table_name.to_string(),
                        ),
                        privilege,
                        false,
                        disable_table_info_refresh,
                    )
                    .await
                {
                    Ok(_) => return Ok(()),
                    Err(_err) => {
                        match self
                            .resolve_table_ids(
                                &tenant,
                                &catalog,
                                db_name,
                                table_name,
                                disable_table_info_refresh,
                            )
                            .await
                        {
                            Ok((db_id, table_id)) => {
                                if let Err(err) = self
                                    .validate_access(
                                        &GrantObject::TableById(
                                            catalog_name.to_string(),
                                            db_id,
                                            table_id,
                                        ),
                                        privilege,
                                        false,
                                        disable_table_info_refresh,
                                    )
                                    .await
                                {
                                    if err.code() != ErrorCode::PERMISSION_DENIED {
                                        return Err(err);
                                    }
                                    let current_user = self.ctx.get_current_user()?;
                                    let session = self.ctx.get_current_session();
                                    let roles_name = session
                                        .get_all_effective_roles()
                                        .await?
                                        .iter()
                                        .map(|r| r.name.clone())
                                        .collect::<Vec<_>>()
                                        .join(",");
                                    return Err(ErrorCode::PermissionDenied(format!(
                                        "Permission denied: privilege [{:?}] is required on '{}'.'{}'.'{}' for user {} with roles [{}]",
                                        privilege,
                                        catalog_name,
                                        db_name,
                                        table_name,
                                        current_user.identity().display(),
                                        roles_name,
                                    )));
                                }
                            }
                            Err(e) => match e.code() {
                                ErrorCode::UNKNOWN_DATABASE
                                | ErrorCode::UNKNOWN_TABLE
                                | ErrorCode::ILLEGAL_STREAM
                                | ErrorCode::UNKNOWN_CATALOG
                                    if if_exists =>
                                {
                                    return Ok(());
                                }

                                _ => return Err(e.add_message("error on validating table access")),
                            },
                        }
                    }
                }
            }
            Err(error) => {
                return if error.code() == ErrorCode::UNKNOWN_CATALOG && if_exists {
                    Ok(())
                } else {
                    Err(error)
                };
            }
        }

        Ok(())
    }

    /// Ordinary SELECT queries can satisfy either legacy name grants or ID grants without consulting
    /// ownership. Resolve IDs once and only use ownership as a fallback after both grant checks.
    ///
    /// Returns the resolved `(db_id, table_id)` when no explicit grant matched, so the caller can
    /// batch the ownership fallback of all such tables with
    /// [`Self::validate_table_ownership`].
    #[fastrace::trace(name = "Access.SelectTable")]
    async fn check_table_select_grants(
        &self,
        catalog_name: &str,
        db_name: &str,
        table_name: &str,
    ) -> Result<Option<(u64, u64)>> {
        // Keep special databases, temporary tables and external catalogs on their existing path.
        // Table functions are bound in `system`; a regular table with the same name is not one.
        if catalog_name != CATALOG_DEFAULT
            || matches!(db_name, "system" | "information_schema")
            || self
                .is_resolved_temp_table(catalog_name, db_name, table_name)
                .await
        {
            self.validate_table_access(
                catalog_name,
                db_name,
                table_name,
                UserPrivilegeType::Select,
                false,
                false,
            )
            .await?;
            return Ok(None);
        }

        let session = self.ctx.get_current_session();
        let privilege = UserPrivilegeType::Select;
        let name_object = GrantObject::Table(
            catalog_name.to_string(),
            db_name.to_string(),
            table_name.to_string(),
        );
        if session
            .has_privilege(&name_object, privilege, false)
            .in_span(Span::enter_with_local_parent("Access.NameGrant"))
            .await?
        {
            return Ok(None);
        }

        let (db_id, table_id) = self
            .bound_select_table_ids(catalog_name, db_name, table_name)
            .in_span(Span::enter_with_local_parent("Access.ResolveIdentity"))
            .await
            .map_err(|err| err.add_message("error on validating table access"))?;
        let id_object = GrantObject::TableById(catalog_name.to_string(), db_id, table_id);
        if session
            .has_privilege(&id_object, privilege, false)
            .in_span(Span::enter_with_local_parent("Access.IdGrant"))
            .await?
        {
            return Ok(None);
        }
        Ok(Some((db_id, table_id)))
    }

    /// A SELECT reads its bound table. Do not populate the name lookup cache with its
    /// database ID: DDL targets resolve the current database by name.
    async fn bound_select_table_ids(
        &self,
        catalog_name: &str,
        db_name: &str,
        table_name: &str,
    ) -> Result<(u64, u64)> {
        let table = self
            .ctx
            .get_table(catalog_name, db_name, table_name)
            .await?;
        Ok((
            self.bound_database_id(catalog_name, db_name).await?,
            table.get_id(),
        ))
    }

    async fn bound_database_id(&self, catalog_name: &str, db_name: &str) -> Result<u64> {
        match self.ctx.get_resolved_database_id(catalog_name, db_name) {
            Some(id) => Ok(id),
            None => {
                let catalog = self.ctx.get_catalog(catalog_name).await?;
                self.get_database_id(&self.ctx.get_tenant(), &catalog, db_name)
                    .await
            }
        }
    }

    /// Fetches, in batches, the table and database ownerships that
    /// [`Self::validate_table_ownership`] will consult for `pending`.
    async fn prefetch_select_ownerships(&self, pending: &[PendingOwnership<'_>]) -> Result<()> {
        let session = self.ctx.get_current_session();

        let mut seen = HashSet::new();
        let mut objects = Vec::new();
        for table in pending {
            for object in [table.table_owner(), table.database_owner()] {
                if !self.cache.contains_ownership(&object, false) && seen.insert(object.clone()) {
                    objects.push(object);
                }
            }
        }
        if objects.is_empty() {
            return Ok(());
        }

        let effective_roles = session
            .get_all_effective_roles()
            .await?
            .into_iter()
            .map(|role| role.name)
            .collect::<HashSet<_>>();
        let checks = load_ownership_checks(
            UserApiProvider::instance().as_ref(),
            &self.ctx.get_tenant(),
            &objects,
            &effective_roles,
        )
        .await?;
        self.cache.insert_ownerships(checks);
        Ok(())
    }

    /// Authorizes `privilege` on a table whose explicit grants did not match, by ownership of
    /// the table or its database.
    async fn validate_table_ownership(
        &self,
        table: &PendingOwnership<'_>,
        privilege: UserPrivilegeType,
    ) -> Result<()> {
        let PendingOwnership {
            catalog_name,
            ref db_name,
            ref table_name,
            db_id,
            table_id,
        } = *table;
        let session = self.ctx.get_current_session();
        let id_object = GrantObject::TableById(catalog_name.to_string(), db_id, table_id);
        if self
            .has_ownership(&session, &id_object, false, false)
            .await?
        {
            return Ok(());
        }

        let current_user = self.ctx.get_current_user()?;
        let roles_name = session
            .get_all_effective_roles()
            .await?
            .iter()
            .map(|role| role.name.as_str())
            .collect::<Vec<_>>()
            .join(",");
        Err(ErrorCode::PermissionDenied(format!(
            "Permission denied: privilege [{:?}] is required on '{}'.'{}'.'{}' for user {} with roles [{}]",
            privilege,
            catalog_name,
            db_name,
            table_name,
            current_user.identity().display(),
            roles_name,
        )))
    }

    /// Checks the grants on a table that a statement resolves by ID, such as the base table of a
    /// stream or materialized view: grants by ID first, then legacy grants by name. `names`
    /// resolves the current database and table names only when no grant by ID matches.
    ///
    /// Returns the table when no grant matched: ownership decides, see
    /// [`Self::validate_table_ownership`].
    async fn check_table_grants_by_id<'a, F, Fut>(
        &self,
        catalog_name: &'a str,
        db_id: u64,
        table_id: u64,
        privilege: UserPrivilegeType,
        names: F,
    ) -> Result<Option<PendingOwnership<'a>>>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<(String, String)>>,
    {
        let session = self.ctx.get_current_session();
        let id_object = GrantObject::TableById(catalog_name.to_string(), db_id, table_id);
        if session.has_privilege(&id_object, privilege, false).await? {
            return Ok(None);
        }
        let (db_name, table_name) = names().await?;
        let name_object = GrantObject::Table(
            catalog_name.to_string(),
            db_name.clone(),
            table_name.clone(),
        );
        if session
            .has_privilege(&name_object, privilege, false)
            .await?
        {
            return Ok(None);
        }
        Ok(Some(PendingOwnership {
            catalog_name,
            db_id,
            table_id,
            db_name: db_name.into(),
            table_name: table_name.into(),
        }))
    }

    /// Checks `privilege` on a table that a statement resolves by ID: grants, then ownership.
    async fn validate_table_access_by_id<F, Fut>(
        &self,
        catalog_name: &str,
        db_id: u64,
        table_id: u64,
        privilege: UserPrivilegeType,
        names: F,
    ) -> Result<()>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<(String, String)>>,
    {
        if let Some(table) = self
            .check_table_grants_by_id(catalog_name, db_id, table_id, privilege, names)
            .await?
        {
            self.validate_table_ownership(&table, privilege).await?;
        }
        Ok(())
    }

    /// Reading a stream reads its base table, so it needs SELECT on that table too: the table the
    /// stream records by ID, whatever its current name.
    async fn check_stream_source_grants<'a>(
        &self,
        catalog_name: &'a str,
        stream: &dyn Table,
    ) -> Result<Option<PendingOwnership<'a>>> {
        let stream = StreamTable::try_from_table(stream)?;
        let catalog = self.ctx.get_catalog(catalog_name).await?;
        let table_id = stream.source_table_id()?;
        let db_id = stream.source_database_id(catalog.as_ref()).await?;
        self.check_table_grants_by_id(
            catalog_name,
            db_id,
            table_id,
            UserPrivilegeType::Select,
            || async {
                // The binder read these names when it bound the stream to its base table.
                if let Some((db_name, table_name)) = stream.bound_source_name() {
                    return Ok((db_name.to_string(), table_name.to_string()));
                }
                let db_name = stream
                    .source_database_name(catalog.as_ref(), &self.ctx.get_tenant())
                    .await?;
                let table_name = stream.source_table_name(catalog.as_ref()).await?;
                Ok((db_name, table_name))
            },
        )
        .await
    }

    /// CREATE STREAM reads its base table and, when change tracking is off, turns it on. Check
    /// the table this query has resolved, the one the stream handler then uses: SELECT, plus
    /// ALTER to turn change tracking on, as `ALTER TABLE ... SET OPTIONS` requires.
    async fn validate_create_stream_source_access(&self, plan: &CreateStreamPlan) -> Result<()> {
        let catalog_name = plan.catalog.as_str();
        let db_name = plan.table_database.as_str();
        let table_name = plan.table_name.as_str();
        let source = self
            .ctx
            .get_table(catalog_name, db_name, table_name)
            .await?;
        // The stream handler rejects sources that are not FUSE tables.
        let Ok(fuse_table) = FuseTable::try_from_table(source.as_ref()) else {
            return Ok(());
        };
        // The handler also rejects temporary tables, which have no persistent grants.
        if source.is_temp() {
            return Ok(());
        }
        // A shared table is read-only: the stream handler refuses to turn change tracking on.
        let privileges: &[UserPrivilegeType] =
            if !fuse_table.change_tracking_enabled() && !source.get_table_info().is_shared() {
                &[UserPrivilegeType::Select, UserPrivilegeType::Alter]
            } else {
                &[UserPrivilegeType::Select]
            };
        let db_id = self.bound_database_id(catalog_name, db_name).await?;
        for &privilege in privileges {
            // `default.system_history` only supports SELECT and DROP. Its tables are created
            // without change tracking, and turning it on needs ALTER: CREATE STREAM on them fails
            // rather than alter a sensitive system table.
            self.access_system_history(Some(catalog_name), Some(db_name), None, privilege)?;
            self.validate_table_access_by_id(
                catalog_name,
                db_id,
                source.get_id(),
                privilege,
                || async { Ok((db_name.to_string(), table_name.to_string())) },
            )
            .await?;
        }
        Ok(())
    }

    /// Checks the privileges to read what `metadata` binds: SELECT on each table, READ on each
    /// stage, and for a stream also SELECT on its base table. `skip_table` is the table that a DML
    /// statement writes, which the statement checks itself.
    async fn validate_read_tables(
        &self,
        metadata: &Metadata,
        rewrite_kind: Option<&RewriteKind>,
        skip_table: Option<IndexType>,
    ) -> Result<()> {
        // A table bound several times (self join, UNION ALL) is checked once.
        let mut checked_tables = HashSet::new();
        let mut pending_ownerships = Vec::new();
        let mut streams = Vec::new();

        for table in metadata.tables() {
            if Some(table.index()) == skip_table {
                continue;
            }
            let catalog_table = table.table();
            if table.is_source_of_stage() {
                match catalog_table.get_data_source_info() {
                    DataSourceInfo::StageSource(stage_info) => {
                        self.validate_stage_access(&stage_info.stage_info, UserPrivilegeType::Read)
                            .await?;
                    }
                    DataSourceInfo::ParquetSource(stage_info) => {
                        self.validate_stage_access(&stage_info.stage_info, UserPrivilegeType::Read)
                            .await?;
                    }
                    DataSourceInfo::ORCSource(stage_info) => {
                        self.validate_stage_access(
                            &stage_info.stage_table_info.stage_info,
                            UserPrivilegeType::Read,
                        )
                        .await?;
                    }
                    DataSourceInfo::TableSource(_) | DataSourceInfo::ResultScanSource(_) => {}
                }
                // Stage reads require READ on the stage, not SELECT on a table function.
                continue;
            }
            // SHOW TAGS prints every column of system.tags and requires SUPER, checked above:
            // reading the table in its filter shows nothing more.
            let is_show_tags_table = matches!(rewrite_kind, Some(RewriteKind::ShowTags))
                && table.catalog() == CATALOG_DEFAULT
                && table.database() == "system"
                && table.name() == "tags";
            if is_show_tags_table || table.is_source_of_view() || catalog_table.is_temp() {
                continue;
            }

            let catalog_name = table.catalog();
            let db_name = table.database();
            let table_name = table.name();
            let bound_table_id = catalog_table.get_id();
            if !checked_tables.insert((catalog_name, db_name, table_name, bound_table_id)) {
                continue;
            }
            if let Some((db_id, table_id)) = self
                .check_table_select_grants(catalog_name, db_name, table_name)
                .await?
            {
                pending_ownerships.push(PendingOwnership {
                    catalog_name,
                    db_name: db_name.into(),
                    table_name: table_name.into(),
                    db_id,
                    table_id,
                });
            }
            if catalog_table.is_stream() {
                streams.push((catalog_name, catalog_table));
            }
        }

        for (catalog_name, stream) in streams {
            if let Some(source) = self
                .check_stream_source_grants(catalog_name, stream.as_ref())
                .await?
            {
                pending_ownerships.push(source);
            }
        }

        // Ownership is only a fallback for tables without a matching grant. Read it for
        // all of them at once instead of up to two Meta lookups per table.
        if !pending_ownerships.is_empty() {
            self.prefetch_select_ownerships(&pending_ownerships)
                .in_span(Span::enter_with_local_parent("Access.OwnershipPrefetch"))
                .await?;
        }
        for table in &pending_ownerships {
            self.validate_table_ownership(table, UserPrivilegeType::Select)
                .await?;
        }
        Ok(())
    }

    async fn validate_mv_source_access(&self, mv_table: &dyn Table) -> Result<()> {
        if !is_materialized_view_engine(mv_table.engine()) {
            return Err(ErrorCode::TableEngineNotSupported(format!(
                "'{}' is not a materialized view",
                mv_table.name()
            )));
        }

        let source_table_id = mv_table
            .get_table_info()
            .meta
            .materialized_view_source_table_id()?;
        // MV sources are restricted to persistent FUSE tables in the default catalog. Resolve the
        // current source name through catalog APIs so table renames preserve the privilege anchor.
        let source_catalog = self.ctx.get_catalog(CATALOG_DEFAULT).await?;
        let source_meta = source_catalog
            .get_table_meta_by_id(source_table_id)
            .await?
            .ok_or_else(|| {
                ErrorCode::InvalidMaterializedView(format!(
                    "source table id {source_table_id} does not exist"
                ))
            })?;
        let source_db_id = source_meta
            .data
            .options
            .get(OPT_KEY_DATABASE_ID)
            .ok_or_else(|| {
                ErrorCode::InvalidMaterializedView(format!(
                    "source table id {source_table_id} does not record its database id"
                ))
            })?
            .parse::<u64>()?;

        self.validate_table_access_by_id(
            CATALOG_DEFAULT,
            source_db_id,
            source_table_id,
            UserPrivilegeType::Select,
            || async {
                let db_name = source_catalog.get_db_name_by_id(source_db_id).await?;
                let table_name = source_catalog
                    .get_table_name_by_id(source_table_id)
                    .await?
                    .ok_or_else(|| {
                        ErrorCode::InvalidMaterializedView(format!(
                            "source table id {source_table_id} does not have a current name"
                        ))
                    })?;
                Ok((db_name, table_name))
            },
        )
        .await
    }

    async fn validate_table_index_access(
        &self,
        catalog_name: &str,
        db_name: &str,
        table_name: &str,
    ) -> Result<()> {
        self.access_system_history(
            Some(catalog_name),
            Some(db_name),
            None,
            UserPrivilegeType::Alter,
        )?;

        let table = self
            .ctx
            .get_table(catalog_name, db_name, table_name)
            .await?;
        if is_materialized_view_engine(table.engine()) {
            return self.validate_mv_source_access(table.as_ref()).await;
        }

        self.validate_table_index_alter_or_super_access(catalog_name, db_name, table_name)
            .await
    }

    async fn validate_drop_table_index_access(
        &self,
        catalog_name: &str,
        db_name: &str,
        table_name: &str,
    ) -> Result<()> {
        self.access_system_history(
            Some(catalog_name),
            Some(db_name),
            None,
            UserPrivilegeType::Drop,
        )?;

        let table = self
            .ctx
            .get_table(catalog_name, db_name, table_name)
            .await?;
        if is_materialized_view_engine(table.engine()) {
            return self.validate_mv_source_access(table.as_ref()).await;
        }

        match self
            .validate_table_index_alter_or_super_access(catalog_name, db_name, table_name)
            .await
        {
            Ok(()) => Ok(()),
            Err(err) if err.code() == ErrorCode::PERMISSION_DENIED => {
                match self
                    .validate_access(&GrantObject::Global, UserPrivilegeType::Drop, false, false)
                    .await
                {
                    Ok(()) => Ok(()),
                    Err(drop_err) if drop_err.code() == ErrorCode::PERMISSION_DENIED => Err(err),
                    Err(drop_err) => Err(drop_err),
                }
            }
            Err(err) => Err(err),
        }
    }

    async fn validate_table_index_alter_or_super_access(
        &self,
        catalog_name: &str,
        db_name: &str,
        table_name: &str,
    ) -> Result<()> {
        match self
            .validate_real_table_alter_access(catalog_name, db_name, table_name)
            .await
        {
            Ok(()) => Ok(()),
            Err(err) if err.code() == ErrorCode::PERMISSION_DENIED => {
                match self
                    .validate_access(&GrantObject::Global, UserPrivilegeType::Super, false, false)
                    .await
                {
                    Ok(()) => Ok(()),
                    Err(super_err) if super_err.code() == ErrorCode::PERMISSION_DENIED => Err(err),
                    Err(super_err) => Err(super_err),
                }
            }
            Err(err) => Err(err),
        }
    }

    async fn validate_real_table_alter_access(
        &self,
        catalog_name: &str,
        db_name: &str,
        table_name: &str,
    ) -> Result<()> {
        if self
            .is_resolved_temp_table(catalog_name, db_name, table_name)
            .await
        {
            return Ok(());
        }

        let tenant = self.ctx.get_tenant();
        let catalog = self.ctx.get_catalog(catalog_name).await?;

        match self
            .validate_access(
                &GrantObject::Table(
                    catalog_name.to_string(),
                    db_name.to_string(),
                    table_name.to_string(),
                ),
                UserPrivilegeType::Alter,
                false,
                false,
            )
            .await
        {
            Ok(()) => Ok(()),
            Err(err) if err.code() == ErrorCode::PERMISSION_DENIED => {
                match self
                    .resolve_table_ids(&tenant, &catalog, db_name, table_name, false)
                    .await
                {
                    Ok((db_id, table_id)) => {
                        match self
                            .validate_access(
                                &GrantObject::TableById(catalog_name.to_string(), db_id, table_id),
                                UserPrivilegeType::Alter,
                                false,
                                false,
                            )
                            .await
                        {
                            Ok(()) => Ok(()),
                            Err(err) if err.code() == ErrorCode::PERMISSION_DENIED => {
                                let current_user = self.ctx.get_current_user()?;
                                let session = self.ctx.get_current_session();
                                let roles_name = session
                                    .get_all_effective_roles()
                                    .await?
                                    .iter()
                                    .map(|r| r.name.clone())
                                    .collect::<Vec<_>>()
                                    .join(",");
                                Err(ErrorCode::PermissionDenied(format!(
                                    "Permission denied: privilege [{:?}] is required on '{}'.'{}'.'{}' for user {} with roles [{}]",
                                    UserPrivilegeType::Alter,
                                    catalog_name,
                                    db_name,
                                    table_name,
                                    current_user.identity().display(),
                                    roles_name,
                                )))
                            }
                            Err(err) => Err(err),
                        }
                    }
                    Err(err) => Err(err.add_message("error on validating table index access")),
                }
            }
            Err(err) => Err(err),
        }
    }

    async fn validate_warehouse_ownership(
        &self,
        warehouse: String,
        current_user: String,
    ) -> Option<Result<()>> {
        let session = self.ctx.get_current_session();
        let warehouse_mgr = GlobalInstance::get::<Arc<dyn ResourcesManagement>>();

        // Only check support_forward_warehouse_request privileges
        if !warehouse_mgr.support_forward_warehouse_request() {
            return Some(Ok(()));
        }

        match warehouse_mgr.list_warehouses().await {
            Ok(warehouses) => {
                if let Some(sw) = warehouses
                    .iter()
                    .filter_map(|w| {
                        if let WarehouseInfo::SystemManaged(sw) = w {
                            Some(sw)
                        } else {
                            None
                        }
                    })
                    .find(|sw| sw.id == warehouse.clone())
                {
                    let id = sw.role_id.to_string();
                    let grant_object = GrantObject::Warehouse(id);
                    match self
                        .has_ownership(&session, &grant_object, false, false)
                        .await
                    {
                        Ok(has) => {
                            if has {
                                Some(Ok(()))
                            } else {
                                Some(Err(ErrorCode::PermissionDenied(format!(
                                    "Permission denied: Ownership is required on WAREHOUSE '{}' for user {}",
                                    warehouse, current_user
                                ))))
                            }
                        }
                        Err(e) => Some(Err(e.add_message("error on checking warehouse ownership"))),
                    }
                } else {
                    None
                }
            }
            Err(e) => Some(Err(e.add_message("error on validating warehouse ownership"))),
        }
    }

    async fn validate_connection_access(
        &self,
        connection: String,
        privilege: UserPrivilegeType,
    ) -> Result<()> {
        if !self
            .ctx
            .get_settings()
            .get_enable_experimental_connection_privilege_check()?
        {
            return self
                .validate_access(&GrantObject::Global, UserPrivilegeType::Super, false, false)
                .await;
        }
        if self
            .ctx
            .get_current_session()
            .has_privilege(&GrantObject::Global, UserPrivilegeType::Super, false)
            .await?
        {
            return Ok(());
        }
        self.validate_access(
            &GrantObject::Connection(connection),
            privilege,
            false,
            false,
        )
        .await
    }

    async fn validate_share_management_access(&self, connection: Option<&str>) -> Result<()> {
        self.validate_access(&GrantObject::Global, UserPrivilegeType::Grant, false, false)
            .await?;

        if let Some(connection) = connection {
            self.validate_connection_access(
                connection.to_string(),
                UserPrivilegeType::AccessConnection,
            )
            .await?;
        }
        Ok(())
    }

    async fn validate_share_object_access(&self, object: &ShareGrantObject) -> Result<()> {
        let default_catalog_name = self.ctx.get_default_catalog()?.name();
        match object {
            ShareGrantObject::Database { database } => {
                self.validate_db_access(
                    &default_catalog_name,
                    database,
                    UserPrivilegeType::Usage,
                    false,
                )
                .await
            }
            ShareGrantObject::Table { database, table } => {
                let current_database;
                let database = match database.as_deref() {
                    Some(database) => database,
                    None => {
                        current_database = self.ctx.get_current_database();
                        current_database.as_str()
                    }
                };
                self.validate_table_access(
                    &default_catalog_name,
                    database,
                    table,
                    UserPrivilegeType::Select,
                    false,
                    false,
                )
                .await
            }
        }
    }

    async fn validate_tag_object_access(
        &self,
        object: &TagSetObject,
        tenant: &Tenant,
    ) -> Result<()> {
        match object {
            TagSetObject::Database(target) => {
                self.validate_db_access(
                    &target.catalog,
                    &target.database,
                    UserPrivilegeType::Alter,
                    target.if_exists,
                )
                .await
            }
            TagSetObject::Table(target) => {
                self.validate_table_access(
                    &target.catalog,
                    &target.database,
                    &target.table,
                    UserPrivilegeType::Alter,
                    target.if_exists,
                    false,
                )
                .await
            }
            TagSetObject::Stage(target) => {
                match UserApiProvider::instance()
                    .get_stage(tenant, &target.stage_name)
                    .await
                {
                    Ok(stage) => {
                        self.validate_stage_access(&stage, UserPrivilegeType::Write)
                            .await
                    }
                    Err(e) => {
                        if e.code() == ErrorCode::UNKNOWN_STAGE && target.if_exists {
                            Ok(())
                        } else {
                            Err(e.add_message("error on validating stage access"))
                        }
                    }
                }
            }
            TagSetObject::User(_) | TagSetObject::Role(_) => {
                self.validate_access(&GrantObject::Global, UserPrivilegeType::Alter, false, false)
                    .await
            }
            TagSetObject::Connection(target) => {
                self.validate_connection_access(
                    target.connection_name.clone(),
                    UserPrivilegeType::AccessConnection,
                )
                .await
            }
            TagSetObject::View(target) => {
                self.validate_table_access(
                    &target.catalog,
                    &target.database,
                    &target.view,
                    UserPrivilegeType::Alter,
                    target.if_exists,
                    false,
                )
                .await
            }
            TagSetObject::Stream(target) => {
                self.validate_table_access(
                    &target.catalog,
                    &target.database,
                    &target.stream,
                    UserPrivilegeType::Alter,
                    target.if_exists,
                    false,
                )
                .await
            }
            TagSetObject::UDF(_) | TagSetObject::Procedure(_) => {
                self.validate_access(&GrantObject::Global, UserPrivilegeType::Alter, false, false)
                    .await
            }
        }
    }

    async fn validate_seq_access(&self, seq: String) -> Result<()> {
        if !self
            .ctx
            .get_settings()
            .get_enable_experimental_sequence_privilege_check()?
        {
            return self
                .validate_access(&GrantObject::Global, UserPrivilegeType::Super, false, false)
                .await;
        }
        if self
            .ctx
            .get_current_session()
            .has_privilege(&GrantObject::Global, UserPrivilegeType::Super, false)
            .await?
        {
            return Ok(());
        }
        self.validate_access(
            &GrantObject::Sequence(seq),
            UserPrivilegeType::AccessSequence,
            false,
            false,
        )
        .await
    }

    async fn has_ownership(
        &self,
        session: &Arc<Session>,
        grant_object: &GrantObject,
        check_current_role_only: bool,
        disable_table_info_refresh: bool,
    ) -> Result<bool> {
        let owner_object = self
            .convert_to_owner_object(grant_object, disable_table_info_refresh)
            .await
            .or_else(|e| match e.code() {
                ErrorCode::UNKNOWN_DATABASE
                | ErrorCode::UNKNOWN_TABLE
                | ErrorCode::ILLEGAL_STREAM
                | ErrorCode::UNKNOWN_CATALOG => Ok(None),
                _ => Err(e.add_message("error on check has_ownership")),
            })?;
        if let Some(object) = &owner_object {
            if let OwnershipObject::Table {
                catalog_name,
                db_id,
                ..
            } = object
            {
                let database_owner = OwnershipObject::Database {
                    catalog_name: catalog_name.to_string(),
                    db_id: *db_id,
                };
                // If Table ownership check fails, check for Database ownership
                if self
                    .has_ownership_cached(session, object, check_current_role_only)
                    .in_span(Span::enter_with_local_parent("Access.TableOwnership"))
                    .await?
                    || self
                        .has_ownership_cached(session, &database_owner, check_current_role_only)
                        .in_span(Span::enter_with_local_parent("Access.DatabaseOwnership"))
                        .await?
                {
                    return Ok(true);
                }
            } else if self
                .has_ownership_cached(session, object, check_current_role_only)
                .await?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn validate_access(
        &self,
        grant_object: &GrantObject,
        privilege: UserPrivilegeType,
        check_current_role_only: bool,
        disable_table_info_refresh: bool,
    ) -> Result<()> {
        let session = self.ctx.get_current_session();

        let verify_ownership = match grant_object {
            GrantObject::Database(_, _)
            | GrantObject::Table(_, _, _)
            | GrantObject::DatabaseById(_, _)
            | GrantObject::UDF(_)
            | GrantObject::Stage(_)
            | GrantObject::Warehouse(_)
            | GrantObject::Connection(_)
            | GrantObject::Sequence(_)
            | GrantObject::Procedure(_)
            | GrantObject::TableById(_, _, _)
            | GrantObject::MaskingPolicy(_)
            | GrantObject::Integration(_)
            | GrantObject::RowAccessPolicy(_) => true,
            GrantObject::Global => false,
        };

        // Attaching storage data requires an explicit grant, even for database owners.
        if privilege != UserPrivilegeType::AttachTable
            && verify_ownership
            && self
                .has_ownership(
                    &session,
                    grant_object,
                    check_current_role_only,
                    disable_table_info_refresh,
                )
                .await?
        {
            return Ok(());
        }

        // wrap an user-facing error message with table/db names on cases like TableByID / DatabaseByID
        match session
            .validate_privilege(grant_object, privilege, check_current_role_only)
            .await
        {
            Ok(_) => Ok(()),
            Err(err) => {
                if err.code() != ErrorCode::PERMISSION_DENIED {
                    return Err(err);
                }
                let current_user = self.ctx.get_current_user()?;

                let roles_name = if check_current_role_only {
                    // Roles name use to return err msg. If None no need to return Err
                    session
                        .get_current_role()
                        .map(|r| r.name)
                        .unwrap_or_default()
                } else {
                    session
                        .get_all_effective_roles()
                        .await?
                        .iter()
                        .map(|r| r.name.clone())
                        .collect::<Vec<_>>()
                        .join(",")
                };

                match grant_object {
                    GrantObject::TableById(_, _, _) => Err(ErrorCode::PermissionDenied("")),
                    GrantObject::DatabaseById(_, _) => Err(ErrorCode::PermissionDenied("")),
                    GrantObject::Procedure(_) => Err(ErrorCode::PermissionDenied(format!(
                        "Permission denied: privilege [{:?}] is required on PROCEDURE for user {} with roles [{}]. \
                        Note: Please ensure that your current role have the appropriate permissions to create a new Object",
                        privilege,
                        current_user.identity().display(),
                        roles_name,
                    ))),
                    GrantObject::Global
                    | GrantObject::UDF(_)
                    | GrantObject::Warehouse(_)
                    | GrantObject::Connection(_)
                    | GrantObject::Sequence(_)
                    | GrantObject::Stage(_)
                    | GrantObject::Database(_, _)
                    | GrantObject::Table(_, _, _)
                    | GrantObject::MaskingPolicy(_)
                    | GrantObject::Integration(_)
                    | GrantObject::RowAccessPolicy(_) => Err(ErrorCode::PermissionDenied(format!(
                        "Permission denied: privilege [{:?}] is required on {} for user {} with roles [{}]. \
                        Note: Please ensure that your current role have the appropriate permissions to create a new Object",
                        privilege,
                        grant_object,
                        current_user.identity().display(),
                        roles_name,
                    ))),
                }
            }
        }
    }

    async fn validate_stage_access(
        &self,
        stage_info: &StageInfo,
        privilege: UserPrivilegeType,
    ) -> Result<()> {
        // skip check the temp stage from uri like `COPY INTO tbl FROM 'http://xxx'`
        if stage_info.is_temporary {
            return Ok(());
        }

        // every user can presign his own user stage like: `PRESIGN @~/tmp.txt`
        if stage_info.stage_type == StageType::User
            && stage_info.stage_name == self.ctx.get_current_user()?.name
        {
            return Ok(());
        }

        // The history stage has a separate protection that the legacy RBAC switch must not disable.
        self.access_system_history(None, None, Some(&stage_info.stage_name), privilege)?;
        if !self
            .ctx
            .get_settings()
            .get_enable_experimental_rbac_check()?
        {
            return Ok(());
        }

        // Note: validate_stage_access is not used for validate Create Stage privilege
        self.validate_access(
            &GrantObject::Stage(stage_info.stage_name.to_string()),
            privilege,
            false,
            false,
        )
        .await
    }

    async fn resolve_masking_policy_id_by_name(&self, policy_name: &str) -> Result<u64> {
        let meta_api = UserApiProvider::instance().get_meta_store_client();
        let ident = DataMaskNameIdent::new(self.ctx.get_tenant(), policy_name);
        if let Some(policy_id) = meta_api
            .get_data_mask_id(&ident)
            .await
            .map_err(meta_service_error)?
        {
            Ok(*policy_id.data)
        } else {
            Err(ErrorCode::UnknownDatamask(format!(
                "Unknown masking policy {}",
                policy_name
            )))
        }
    }

    async fn find_masking_policy_id_for_column(
        &self,
        catalog: &str,
        database: &str,
        table: &str,
        column: &str,
    ) -> Result<Option<u64>> {
        let tenant = self.ctx.get_tenant();
        let catalog = self.ctx.get_catalog(catalog).await?;
        let table_obj = catalog.get_table(&tenant, database, table).await?;
        let schema = table_obj.schema();
        if let Some((_, field)) = schema.column_with_name(column) {
            if let Some(policy) = table_obj
                .get_table_info()
                .meta
                .column_mask_policy_columns_ids
                .get(&field.column_id)
            {
                return Ok(Some(policy.policy_id));
            }
        }
        Ok(None)
    }

    async fn validate_masking_policy_access(
        &self,
        policy_id: u64,
        policy_name: &str,
    ) -> Result<()> {
        match self
            .validate_access(
                &GrantObject::Global,
                UserPrivilegeType::ApplyMaskingPolicy,
                false,
                false,
            )
            .await
        {
            Ok(_) => return Ok(()),
            Err(err) => {
                if err.code() != ErrorCode::PERMISSION_DENIED {
                    return Err(err);
                }
            }
        }

        match self
            .validate_access(
                &GrantObject::MaskingPolicy(policy_id),
                UserPrivilegeType::ApplyMaskingPolicy,
                false,
                false,
            )
            .await
        {
            Ok(_) => return Ok(()),
            Err(err) => {
                if err.code() != ErrorCode::PERMISSION_DENIED {
                    return Err(err);
                }
            }
        }

        let session = self.ctx.get_current_session();
        if self
            .has_ownership(
                &session,
                &GrantObject::MaskingPolicy(policy_id),
                false,
                false,
            )
            .await?
        {
            return Ok(());
        }

        let current_user = self.ctx.get_current_user()?;
        Err(ErrorCode::PermissionDenied(format!(
            "Permission denied: APPLY MASKING POLICY or OWNERSHIP is required on MASKING POLICY {} for user {}",
            policy_name,
            current_user.identity().display()
        )))
    }

    async fn validate_udf_access(&self, udf_names: HashSet<&String>) -> Result<()> {
        // Note: validate_udf_access is not used for validate Create UDF
        for udf in udf_names {
            self.validate_access(
                &GrantObject::UDF(udf.clone()),
                UserPrivilegeType::Usage,
                false,
                false,
            )
            .await?;
        }
        Ok(())
    }

    async fn resolve_row_access_policy_id_by_name(&self, policy_name: &str) -> Result<u64> {
        let meta_api = UserApiProvider::instance().get_meta_store_client();
        let ident = RowAccessPolicyNameIdent::new(self.ctx.get_tenant(), policy_name.to_string());
        if let Some((policy_id, _)) = meta_api
            .get_row_access_policy(&ident)
            .await
            .map_err(meta_service_error)?
        {
            Ok(*policy_id.data)
        } else {
            Err(ErrorCode::UnknownRowAccessPolicy(format!(
                "Unknown row access policy {}",
                policy_name
            )))
        }
    }

    async fn find_row_access_policy_for_table(
        &self,
        catalog: &str,
        database: &str,
        table: &str,
    ) -> Result<Option<u64>> {
        let tenant = self.ctx.get_tenant();
        let catalog = self.ctx.get_catalog(catalog).await?;
        let table_obj = catalog.get_table(&tenant, database, table).await?;
        Ok(table_obj
            .get_table_info()
            .meta
            .row_access_policy_columns_ids
            .as_ref()
            .map(|p| p.policy_id))
    }

    async fn validate_row_access_policy_access(
        &self,
        policy_id: u64,
        policy_name: &str,
    ) -> Result<()> {
        match self
            .validate_access(
                &GrantObject::Global,
                UserPrivilegeType::ApplyRowAccessPolicy,
                false,
                false,
            )
            .await
        {
            Ok(_) => return Ok(()),
            Err(err) => {
                if err.code() != ErrorCode::PERMISSION_DENIED {
                    return Err(err);
                }
            }
        }

        match self
            .validate_access(
                &GrantObject::RowAccessPolicy(policy_id),
                UserPrivilegeType::ApplyRowAccessPolicy,
                false,
                false,
            )
            .await
        {
            Ok(_) => return Ok(()),
            Err(err) => {
                if err.code() != ErrorCode::PERMISSION_DENIED {
                    return Err(err);
                }
            }
        }

        let session = self.ctx.get_current_session();
        if self
            .has_ownership(
                &session,
                &GrantObject::RowAccessPolicy(policy_id),
                false,
                false,
            )
            .await?
        {
            return Ok(());
        }

        let current_user = self.ctx.get_current_user()?;
        Err(ErrorCode::PermissionDenied(format!(
            "Permission denied: APPLY ROW ACCESS POLICY or OWNERSHIP is required on ROW ACCESS POLICY {} for user {}",
            policy_name,
            current_user.identity().display()
        )))
    }

    async fn validate_procedure_access(
        &self,
        tenant: &Tenant,
        name: &ProcedureNameIdent,
    ) -> Result<()> {
        if self
            .validate_access(&GrantObject::Global, UserPrivilegeType::Super, false, false)
            .await
            .is_ok()
        {
            return Ok(());
        }

        let req = GetProcedureReq {
            inner: name.clone(),
        };

        let procedure = UserApiProvider::instance()
            .procedure_api(tenant)
            .get_procedure(&req)
            .await
            .map_err(meta_service_error)?;

        match procedure {
            Some(procedure) => {
                self.validate_access(
                    &GrantObject::Procedure(procedure.id),
                    UserPrivilegeType::AccessProcedure,
                    false,
                    false,
                )
                .await
            }
            None => Err(ErrorCode::UnknownProcedure(format!(
                "Unknown procedure {}",
                name
            ))),
        }
    }

    async fn validate_table_function_access(&self, table_func_name: &str) -> Result<()> {
        if is_system_table_function(table_func_name) {
            // need Super privilege to invoke system table functions
            let privilege = UserPrivilegeType::Super;
            let session = self.ctx.get_current_session();
            let current_user = self.ctx.get_current_user()?;
            session
                .validate_privilege(&GrantObject::Global, privilege, true)
                .await.map_err(|err| {
                if err.code() != ErrorCode::PERMISSION_DENIED {
                    err
                } else {
                    let role_name = session.get_current_role().map(|r| r.name).unwrap_or_default();
                    ErrorCode::PermissionDenied(format!(
                        "Permission denied: privilege [{:?}] is required to invoke table function [{}] for user {} with roles [{}]",
                        privilege,
                        table_func_name,
                        current_user.identity().display(),
                        role_name,
                    ))
                }
            })
        } else {
            Ok(())
        }
    }

    async fn resolve_table_ids(
        &self,
        tenant: &Tenant,
        catalog: &Arc<dyn Catalog>,
        database_name: &str,
        table_name: &str,
        disable_table_info_refresh: bool,
    ) -> Result<(u64, u64)> {
        let db_id = self.get_database_id(tenant, catalog, database_name).await?;
        let table_id = if !disable_table_info_refresh {
            self.ctx
                .get_table(catalog.name().as_str(), database_name, table_name)
                .await?
                .get_id()
        } else {
            match self
                .ctx
                .get_table(catalog.name().as_str(), database_name, table_name)
                .await
            {
                Ok(table) => table.get_id(),
                // attach table issue_16121 xx, then vacuum drop table from issue_16121 , then drop table
                // should disable catalog
                Err(_) => catalog
                    .get_table(tenant, database_name, table_name)
                    .await?
                    .get_id(),
            }
        };
        Ok((db_id, table_id))
    }

    async fn validate_insert_source(
        &self,
        ctx: &Arc<QueryContext>,
        source: &InsertInputSource,
    ) -> Result<()> {
        match source {
            InsertInputSource::SelectPlan(plan) => {
                self.check(ctx, plan).await?;
            }
            InsertInputSource::Stage(plan) => {
                self.check(ctx, plan).await?;
            }
            InsertInputSource::Values(_) => {}
            InsertInputSource::StreamingLoad { .. } => {}
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl AccessChecker for PrivilegeAccess {
    #[async_backtrace::framed]
    async fn check(&self, ctx: &Arc<QueryContext>, plan: &Plan) -> Result<()> {
        if matches!(
            plan,
            Plan::CreateShare(_)
                | Plan::DropShare(_)
                | Plan::AlterShare(_)
                | Plan::ShowShares(_)
                | Plan::DescShare(_)
                | Plan::GrantShare(_)
                | Plan::RevokeShare(_)
                | Plan::CreateDatabaseFromShare(_)
        ) {
            share_mgr(ctx)?;
        }
        let user = self.ctx.get_current_user()?;
        if let Plan::AlterUser(plan) = plan {
            // Alter current user's password do not need to check privileges.
            if plan.user_info.name == user.name
                && !plan.change_user_option
                && plan.default_role.is_none()
            {
                return Ok(());
            }
        }
        // User need to change password first in two casese:
        // 1. set `MUST_CHANGE_PASSWORD` when create user or alter user password,
        //    and the user login first time.
        // 2. The password has not been changed within the maximum period
        //    specified in the password policy `MAX_AGE_DAYS`.
        let need_change = user.auth_info.get_need_change();
        if need_change {
            // If current user need change password, other operation is not allowed.
            return Err(ErrorCode::NeedChangePasswordDenied(
                "Must change password before execute other operations".to_string(),
            ));
        }
        let (identity, grant_set) = (user.identity().display().to_string(), user.grants);
        let enable_experimental_rbac_check = self
            .ctx
            .get_settings()
            .get_enable_experimental_rbac_check()?;

        let tenant = self.ctx.get_tenant();
        let ctl_name = self.ctx.get_current_catalog();

        match plan {
            Plan::Query {
                metadata,
                rewrite_kind,
                s_expr,
                ..
            } => {
                match rewrite_kind {
                    // Check the SHOW target here, then check every user-supplied reference below.
                    Some(RewriteKind::ShowTables(catalog, database)) => {
                        let ctl = self.ctx.get_catalog(catalog).await?;
                        let db_id = self.get_database_id(&tenant, &ctl, database).await?;
                        if !has_priv(&tenant, database, None, db_id, None, grant_set, false).await? {
                            self.check_db_tb_ownership(&identity, catalog, database, db_id, true).await?;
                        }
                    }
                    Some(RewriteKind::ShowStreams(database)) => {
                        let ctl = self.ctx.get_catalog(&ctl_name).await?;
                        let db_id = self.get_database_id(&tenant, &ctl, database).await?;
                        if !has_priv(&tenant, database, None, db_id, None, grant_set, true).await? {
                            self.check_db_tb_ownership(&identity, &ctl_name, database, db_id, true).await?;
                        }
                    }
                    Some(RewriteKind::ShowColumns(catalog_name, database, table)) => {
                        let session = self.ctx.get_current_session();
                        if !self.is_resolved_temp_table(catalog_name, database, table).await
                            && !self.has_ownership(&session, &GrantObject::Table(catalog_name.clone(), database.clone(), table.clone()), false, false).await?
                            && !self.has_ownership(&session, &GrantObject::Database(catalog_name.clone(), database.clone()), false, false).await?
                        {
                            let catalog = self.ctx.get_catalog(catalog_name).await?;
                            let (db_id, table_id) = self.resolve_table_ids(&tenant, &catalog, database, table, false).await?;
                            if !has_priv(&tenant, database, Some(table), db_id, Some(table_id), grant_set, false).await? {
                                return Err(ErrorCode::PermissionDenied(format!(
                                    "Permission denied: User {} does not have the required privileges for table '{}.{}'",
                                    identity, database, table
                                )));
                            }
                        }
                    }
                    Some(RewriteKind::ShowTags) => {
                        self.validate_access(
                            &GrantObject::Global,
                            UserPrivilegeType::Super,
                            false,
                            false,
                        )
                        .await?;
                    }
                    Some(RewriteKind::ShowSequences) => {
                        // will check privilege in show_sequences_table
                    }
                    _ => {}
                };
                if enable_experimental_rbac_check {
                    match s_expr.get_udfs() {
                        Ok(udfs) => {
                            if !udfs.is_empty() {
                                self.validate_udf_access(udfs).await?;
                            }
                        }
                        Err(err) => {
                            return Err(err.add_message("get udf error on validating access"));
                        }
                    }
                }

                let metadata = metadata.read().clone();
                self.validate_read_tables(&metadata, rewrite_kind.as_ref(), None).await?;
            }
            Plan::ExplainAnalyze { plan, .. } | Plan::Explain { plan, .. } => {
                self.check(ctx, plan).await?
            }
            Plan::ExplainPerf {..} => {}

            Plan::ReportIssue(_) => {}

            // Database.
            Plan::ShowCreateDatabase(plan) => {
                self.validate_db_access(&plan.catalog, &plan.database, UserPrivilegeType::Select, false).await?
            }
            Plan::CreateDatabase(plan) => {
                self.access_system_history(Some(&plan.catalog), Some(&plan.database), None, UserPrivilegeType::CreateDatabase)?;
                self.validate_access(&GrantObject::Global, UserPrivilegeType::CreateDatabase, true, false)
                    .await?;
            }
            Plan::CreateDatabaseFromShare(plan) => {
                self.access_system_history(Some(&plan.catalog), Some(&plan.database), None, UserPrivilegeType::CreateDatabase)?;
                self.validate_access(&GrantObject::Global, UserPrivilegeType::CreateDatabase, true, false)
                    .await?;
            }
            Plan::CreateShare(plan) => {
                self.validate_share_management_access(None).await?;
                let manager = share_mgr(ctx)?;
                let is_no_op = plan.create_option.if_not_exist()
                    && manager.exists(&plan.tenant, &plan.name).await?;
                if !is_no_op {
                    if let Some(connection) = &plan.connection {
                        self.validate_connection_access(
                            connection.clone(),
                            UserPrivilegeType::AccessConnection,
                        )
                        .await?;
                    }
                }
            }
            Plan::DropShare(_) => {
                self.validate_share_management_access(None).await?;
            }
            Plan::AlterShare(plan) => {
                self.validate_share_management_access(None).await?;
                let manager = share_mgr(ctx)?;
                let is_no_op =
                    plan.if_exists && !manager.exists(&plan.tenant, &plan.name).await?;
                if !is_no_op {
                    let connection = match &plan.action {
                        AlterSharePlanAction::Set {
                            connection: Some(connection),
                            ..
                        } => Some(connection.clone()),
                        AlterSharePlanAction::AddAccounts { .. }
                        | AlterSharePlanAction::Set {
                            accounts: Some(_),
                            connection: None,
                            ..
                        } => {
                            manager
                                .get_connection_name_if_exists(&plan.tenant, &plan.name)
                                .await?
                        }
                        _ => None,
                    };
                    if let Some(connection) = connection {
                        self.validate_connection_access(
                            connection,
                            UserPrivilegeType::AccessConnection,
                        )
                        .await?;
                    }
                }
            }
            Plan::ShowShares(_) | Plan::DescShare(_) => {}
            Plan::GrantShare(plan) => {
                self.validate_share_management_access(None).await?;
                self.validate_share_object_access(&plan.object).await?;
                if matches!(plan.object, ShareGrantObject::Table { .. }) {
                    let manager = share_mgr(ctx)?;
                    let connection = manager
                        .get_connection_name(&plan.tenant, &plan.share)
                        .await?;
                    self.validate_connection_access(
                        connection,
                        UserPrivilegeType::AccessConnection,
                    )
                    .await?;
                }
            }
            Plan::RevokeShare(_) => {
                self.validate_share_management_access(None).await?;
            }
            Plan::DropDatabase(plan) => {
                self.validate_db_access(&plan.catalog, &plan.database, UserPrivilegeType::Drop, plan.if_exists).await?;
            }
            Plan::UndropDatabase(_) => {
                // undroptable/db need convert name to id. But because of drop, can not find the id. Upgrade Object to Database.
                self.validate_access(&GrantObject::Global, UserPrivilegeType::Drop, false, false)
                    .await?;
            }
            Plan::DropTableIndex(plan) => {
                self.validate_drop_table_index_access(&plan.catalog, &plan.database, &plan.table)
                    .await?;
            }
            Plan::CreateStage(plan) => {
                self.access_system_history(None, None, Some(&plan.stage_info.stage_name), UserPrivilegeType::Write)?;
                self.validate_access(&GrantObject::Global, UserPrivilegeType::Super, true, false)
                    .await?;
            }
            Plan::CreateUDF(plan) => {
                self.validate_access(&GrantObject::Global, UserPrivilegeType::Super, true, false)
                    .await?;
                for name in plan.udf.definition.external_access_integrations() {
                    self.ctx.validate_privilege(&GrantObject::Integration(name.clone()), UserPrivilegeType::Usage, false).await?;
                }
            }
            Plan::AlterUDF(plan) => {
                self.validate_access(&GrantObject::Global, UserPrivilegeType::Alter, false, false)
                    .await?;
                for name in plan.udf.definition.external_access_integrations() {
                    self.ctx.validate_privilege(&GrantObject::Integration(name.clone()), UserPrivilegeType::Usage, false).await?;
                }
            }
            Plan::DropUDF(plan) => {
                let udf_name = &plan.udf;
                if !UserApiProvider::instance().exists_udf(&tenant, udf_name).await? && plan.if_exists {
                    return Ok(());
                }
                if enable_experimental_rbac_check {
                    let udf = HashSet::from([udf_name]);
                    self.validate_udf_access(udf).await?;
                } else {
                    self.validate_access(&GrantObject::Global, UserPrivilegeType::Drop, false, false)
                        .await?;
                }
            }
            Plan::DropStage(plan) => {
                match UserApiProvider::instance().get_stage(&tenant, &plan.name).await {
                    Ok(stage) => {
                        if enable_experimental_rbac_check {
                            for privilege in [UserPrivilegeType::Read, UserPrivilegeType::Write] {
                                self.validate_stage_access(&stage, privilege).await?;
                            }
                        } else {
                            self.access_system_history(None, None, Some(&stage.stage_name), UserPrivilegeType::Write)?;
                            self.validate_access(&GrantObject::Global, UserPrivilegeType::Super, false, false)
                                .await?;
                        }
                    }
                    Err(e) => {
                        return match e.code() {
                            ErrorCode::UNKNOWN_STAGE if plan.if_exists =>
                                {
                                    Ok(())
                                }
                            _ => Err(e.add_message("error on validating stage access")),
                        }
                    }
                }
            }
            Plan::AlterStage(plan) => {
                match UserApiProvider::instance()
                    .get_stage(&tenant, &plan.stage_name)
                    .await
                {
                    Ok(stage) => {
                        if enable_experimental_rbac_check {
                            for privilege in [UserPrivilegeType::Read, UserPrivilegeType::Write] {
                                self.validate_stage_access(&stage, privilege).await?;
                            }
                        } else {
                            self.access_system_history(None, None, Some(&stage.stage_name), UserPrivilegeType::Write)?;
                            self.validate_access(&GrantObject::Global, UserPrivilegeType::Super, false, false)
                                .await?;
                        }
                    }
                    Err(e) => {
                        return match e.code() {
                            ErrorCode::UNKNOWN_STAGE if plan.if_exists => Ok(()),
                            _ => Err(e.add_message("error on validating stage access")),
                        }
                    }
                }
            }
            Plan::UseDatabase(plan) => {
                let ctl = self.ctx.get_catalog(&ctl_name).await?;
                let db_id = self.get_database_id(&tenant, &ctl, &plan.database).await?;
                if !has_priv(&tenant, &plan.database, None, db_id, None, grant_set, true).await? {
                    self.check_db_tb_ownership(&identity, &ctl_name, &plan.database, db_id, false).await?;
                }
            }

            // Virtual Column.
            Plan::VacuumVirtualColumn(plan) => {
                self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Super, false, false).await?
            }
            // Unified Refresh.
            Plan::Refresh(plan) => {
                use databend_common_sql::plans::RefreshComponentFilter;
                use databend_common_sql::plans::RefreshScope;
                match &plan.scope {
                    RefreshScope::All { .. } => {
                        self.validate_access(&GrantObject::Global, UserPrivilegeType::Super, false, false).await?
                    }
                    RefreshScope::Database { catalog, database: db, pinned_db_id } => {
                        self.access_system_history(Some(catalog), Some(db), None, UserPrivilegeType::Alter)?;
                        let tenant = self.ctx.get_tenant();
                        let pre_db_id = if let Ok(cat) = self.ctx.get_catalog(catalog).await
                            && let Ok(db_before) = cat.get_database(&tenant, db).await
                        {
                            Some(db_before.get_db_info().database_id.db_id)
                        } else {
                            None
                        };
                        self.validate_db_access(catalog, db, UserPrivilegeType::Alter, false).await?;
                        let cat = self.ctx.get_catalog(catalog).await?;
                        let db_after = cat.get_database(&tenant, db).await?;
                        let after_db_id = db_after.get_db_info().database_id.db_id;
                        if pre_db_id != Some(after_db_id) {
                            return Err(ErrorCode::InvalidOperation(format!(
                                "Database maintenance target changed during authorization: '{db}'"
                            )));
                        }
                        pinned_db_id.set(after_db_id);
                    }
                    RefreshScope::Object { catalog, database, object, component, pinned_target } => {
                        let sys_hist_priv = match component {
                            RefreshComponentFilter::VirtualColumns { .. } => UserPrivilegeType::Super,
                            RefreshComponentFilter::StoredColumns { .. }
                            | RefreshComponentFilter::Indexes { .. }
                            | RefreshComponentFilter::All => UserPrivilegeType::Alter,
                        };
                        self.access_system_history(Some(catalog), Some(database), None, sys_hist_priv)?;
                        let is_temp = self.is_resolved_temp_table(catalog, database, object).await;
                        let tenant = self.ctx.get_tenant();
                        let pre_ids = if is_temp {
                            None
                        } else if let Ok(cat) = self.ctx.get_catalog(catalog).await
                            && let Ok(db_obj) = cat.get_database(&tenant, database).await
                            && let Ok(tbl_obj) = self.ctx.get_table(catalog, database, object).await
                        {
                            Some((db_obj.get_db_info().database_id.db_id, tbl_obj.get_id()))
                        } else {
                            None
                        };
                        match component {
                            RefreshComponentFilter::VirtualColumns { .. } => {
                                self.validate_table_access(catalog, database, object, UserPrivilegeType::Super, false, false).await?
                            }
                            RefreshComponentFilter::StoredColumns { .. } => {
                                self.validate_table_access(catalog, database, object, UserPrivilegeType::Alter, false, false).await?
                            }
                            RefreshComponentFilter::Indexes { .. } => {
                                self.validate_table_index_access(catalog, database, object).await?
                            }
                            RefreshComponentFilter::All => {
                                let table = self.ctx.get_table(catalog, database, object).await?;
                                if is_materialized_view_engine(table.engine()) {
                                    self.validate_mv_source_access(table.as_ref()).await?
                                } else if databend_common_storages_fuse::FuseTable::try_from_table(table.as_ref()).is_ok() {
                                    self.validate_table_index_alter_or_super_access(catalog, database, object).await?
                                } else {
                                    self.validate_table_access(catalog, database, object, UserPrivilegeType::Alter, false, false).await?
                                }
                            }
                        }
                        let tbl_after = self.ctx.get_table(catalog, database, object).await?;
                        if !is_temp {
                            let cat = self.ctx.get_catalog(catalog).await?;
                            let db_after = cat.get_database(&tenant, database).await?;
                            let after_ids = (db_after.get_db_info().database_id.db_id, tbl_after.get_id());
                            if pre_ids != Some(after_ids) {
                                return Err(ErrorCode::InvalidOperation(format!(
                                    "Maintenance target changed during authorization: '{database}.{object}'"
                                )));
                            }
                            pinned_target.set(after_ids);
                        }
                        if let Some(expr) = &plan.selection
                            && !is_materialized_view_engine(tbl_after.engine())
                            && databend_common_storages_fuse::FuseTable::try_from_table(tbl_after.as_ref()).is_ok()
                            && !crate::interpreters::refresh::is_pure_location_refresh_selection(
                                &self.ctx,
                                tbl_after.as_ref(),
                                &plan.location_selection,
                                &plan.selection,
                            )?
                        {
                            self.validate_table_access(catalog, database, object, UserPrivilegeType::Select, false, false).await?;
                            let scalar = crate::interpreters::refresh::validate_refresh_data_predicate(
                                &self.ctx,
                                &tbl_after,
                                expr,
                            )?;
                            if enable_experimental_rbac_check {
                                let udfs = scalar.get_udf_names()?;
                                if !udfs.is_empty() {
                                    self.validate_udf_access(udfs).await?;
                                }
                            }
                        }
                    }
                }
            }

            // Table.
            Plan::ShowCreateTable(plan) => {
                self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Select, false, false).await?
            }
            Plan::DescribeTable(plan) => {
                self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Select, false, false).await?;
                // A stream describes the columns of its base table.
                let table = self.ctx.get_table(&plan.catalog, &plan.database, &plan.table).await?;
                if table.is_stream()
                    && let Some(source) = self.check_stream_source_grants(&plan.catalog, table.as_ref()).await?
                {
                    self.validate_table_ownership(&source, UserPrivilegeType::Select).await?;
                }
            }
            Plan::CreateTable(plan) => {
                let is_attach = plan.options.contains_key(OPT_KEY_STORAGE_PREFIX);
                if is_attach || !plan.options.contains_key(OPT_KEY_TEMP_PREFIX) {
                    self.validate_db_access(&plan.catalog, &plan.database, UserPrivilegeType::Create, false).await?;
                }
                if let Some(clone) = &plan.clone {
                    // CLONE reads source snapshots directly rather than through as_select.
                    // Anchor authorization to the captured source ID, not the destination.
                    let source = &clone.table_info;
                    // `database_id` in TableMeta is the storage prefix, not necessarily the
                    // current database after a cross-database RENAME TABLE.
                    let db_id = clone.source_database_id;
                    let privilege = UserPrivilegeType::Select;
                    match self.validate_access(
                        &GrantObject::TableById(source.catalog().to_string(), db_id, source.ident.table_id),
                        privilege, false, false,
                    ).await {
                        Ok(()) => {}
                        Err(err) if err.code() == ErrorCode::PERMISSION_DENIED => {
                            // Use the name resolved by the binder, not the physical storage db
                            // or TableInfo.desc (database names may contain dots).
                            self.validate_access(
                                &GrantObject::Table(source.catalog().to_string(), clone.source_database.clone(), source.name.clone()),
                                privilege, false, false,
                            ).await?;
                        }
                        Err(err) => return Err(err),
                    }
                }
                if is_attach {
                    self.validate_db_access(&plan.catalog, &plan.database, UserPrivilegeType::AttachTable, false).await?;
                }
                if let Some(query) = &plan.as_select {
                    self.check(ctx, query).await?;
                }
                for dictionary in plan.index_user_dictionaries.iter().flatten().map(|(_, d)| d) {
                    self.validate_stage_access(&dictionary.stage_info, UserPrivilegeType::Read)
                        .await?;
                }
            }
            Plan::CreateMaterializedView(plan) => {
                self.validate_db_access(
                    &plan.table_plan.catalog,
                    &plan.table_plan.database,
                    UserPrivilegeType::Create,
                    false,
                )
                .await?;
                self.check(ctx, &plan.query_plan).await?;
            }
            Plan::DropTable(plan) => {
                // For attach table
                self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Drop, plan.if_exists, true).await?;
            }
            Plan::UndropTable(plan) => {
                // undroptable/db need convert name to id. But because of drop, can not find the id. Upgrade Object to Database.
                self.validate_db_access(&plan.catalog, &plan.database, UserPrivilegeType::Drop, false).await?;
            }
            Plan::RenameTable(plan) => {
                if self.is_resolved_temp_table(&plan.catalog, &plan.database, &plan.table).await {
                    return Ok(());
                }
                // You must have ALTER and DROP privileges for the original table,
                // and CREATE for the new db.
                let privileges = vec![UserPrivilegeType::Alter, UserPrivilegeType::Drop];
                for privilege in privileges {
                    self.validate_table_access(&plan.catalog, &plan.database, &plan.table, privilege, plan.if_exists, false).await?;
                }
                self.validate_db_access(&plan.catalog, &plan.new_database, UserPrivilegeType::Create, false).await?;
            }
            Plan::SwapTable(plan) => {
                // only the current role have OWNERSHIP privileges on the tables can execute swap.
                let session = self.ctx.get_current_session();
                let origin_table_owner = self.has_ownership(&session, &GrantObject::Table(plan.catalog.clone(), plan.database.clone(), plan.table.clone()), true, false).await?;
                let target_table_owner = self.has_ownership(&session, &GrantObject::Table(plan.catalog.clone(), plan.database.clone(), plan.target_table.clone()), true, false).await?;
                return if target_table_owner && origin_table_owner {
                    Ok(())
                } else {
                    Err(ErrorCode::PermissionDenied("Insufficient privileges: only the table owner can perform this operation"))
                }
            }
            Plan::SetOptions(plan) => {
                match &plan.target {
                    MaintenanceTarget::Table => self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Alter, false, false).await?,
                    MaintenanceTarget::MaterializedView { .. } => {
                        let table = self.ctx.get_table(&plan.catalog, &plan.database, &plan.table).await?;
                        self.validate_mv_source_access(table.as_ref()).await?
                    }
                }
            }
            Plan::UnsetOptions(plan) => {
                match &plan.target {
                    MaintenanceTarget::Table => self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Alter, false, false).await?,
                    MaintenanceTarget::MaterializedView { .. } => {
                        let table = self.ctx.get_table(&plan.catalog, &plan.database, &plan.table).await?;
                        self.validate_mv_source_access(table.as_ref()).await?
                    }
                }
            }
            Plan::AddTableColumn(plan) => {
                self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Alter, false, false).await?
            }
            Plan::RenameTableColumn(plan) => {
                self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Alter, false, false).await?
            }
            Plan::ModifyTableColumn(plan) => {
                self.validate_table_access(
                    &plan.catalog,
                    &plan.database,
                    &plan.table,
                    UserPrivilegeType::Alter,
                    false,
                    false,
                )
                .await?;

                match &plan.action {
                    ModifyColumnAction::SetMaskingPolicy(policy_name, _, _) => {
                        let policy_id = self
                            .resolve_masking_policy_id_by_name(policy_name)
                            .await?;
                        self.validate_masking_policy_access(policy_id, policy_name)
                            .await?;
                    }
                    ModifyColumnAction::UnsetMaskingPolicy(column) => {
                        if let Some(policy_id) = self
                            .find_masking_policy_id_for_column(
                                &plan.catalog,
                                &plan.database,
                                &plan.table,
                                column,
                            )
                            .await?
                        {
                            let policy_display = policy_id.to_string();
                            self.validate_masking_policy_access(policy_id, &policy_display)
                                .await?;
                        }
                    }
                    _ => {}
                }
            }
            Plan::ModifyTableComment(plan) => {
                match &plan.target {
                    MaintenanceTarget::Table => self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Alter, false, false).await?,
                    MaintenanceTarget::MaterializedView { .. } => {
                        let table = self.ctx.get_table(&plan.catalog, &plan.database, &plan.table).await?;
                        self.validate_mv_source_access(table.as_ref()).await?
                    }
                }
            }
            Plan::ModifyTableConnection(plan) => {
                self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Alter, false, false).await?
            }
            Plan::AddTableConstraint(plan) => {
                self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Alter, false, false).await?
            }
            Plan::DropTableConstraint(plan) => {
                self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Alter, false, false).await?
            }
            Plan::AddTableRowAccessPolicy(plan) => {
                self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Alter, false, false).await?;
                let policy_id = self
                    .resolve_row_access_policy_id_by_name(&plan.policy)
                    .await?;
                self.validate_row_access_policy_access(policy_id, &plan.policy)
                    .await?
            }
            Plan::DropTableRowAccessPolicy(plan) => {
                self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Alter, false, false).await?;
                let policy_id = self
                    .resolve_row_access_policy_id_by_name(&plan.policy)
                    .await?;
                self.validate_row_access_policy_access(policy_id, &plan.policy)
                    .await?
            }
            Plan::DropAllTableRowAccessPolicies(plan) => {
                self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Alter, false, false).await?;
                if let Some(policy_id) = self
                    .find_row_access_policy_for_table(
                        &plan.catalog,
                        &plan.database,
                        &plan.table,
                    )
                    .await?
                {
                    let policy_name = policy_id.to_string();
                    self.validate_row_access_policy_access(policy_id, &policy_name)
                        .await?;
                }
            }
            Plan::DropTableColumn(plan) => {
                self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Alter, false, false).await?
            }
            Plan::AlterTableClusterKey(plan) => {
                match &plan.target {
                    MaintenanceTarget::Table => self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Alter, false, false).await?,
                    MaintenanceTarget::MaterializedView { .. } => {
                        let table = self.ctx.get_table(&plan.catalog, &plan.database, &plan.table).await?;
                        self.validate_mv_source_access(table.as_ref()).await?
                    }
                }
            }
            Plan::AlterTablePartitionBy(plan) => {
                self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Alter, plan.if_exists, false).await?
            }
            Plan::DropTablePartitionKey(plan) => {
                self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Alter, plan.if_exists, false).await?
            }
            Plan::DropTableClusterKey(plan) => {
                match &plan.target {
                    MaintenanceTarget::Table => self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Alter, false, false).await?,
                    MaintenanceTarget::MaterializedView { .. } => {
                        let table = self.ctx.get_table(&plan.catalog, &plan.database, &plan.table).await?;
                        self.validate_mv_source_access(table.as_ref()).await?
                    }
                }
            }
            Plan::AlterTableTtl(plan) => {
                self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Alter, plan.if_exists, false).await?
            }
            Plan::CreateTableTag(plan) => {
                self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Alter, false, false).await?
            }
            Plan::DropTableTag(plan) => {
                self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Alter, false, false).await?
            }
            Plan::RefreshTableCache(_) | Plan::RefreshDatabaseCache(_) => {
                // Only Iceberg support this plan
                return Ok(())
            }
            Plan::ReclusterTable(plan) => {
                match &plan.target {
                    MaintenanceTarget::Table => self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Alter, false, false).await?,
                    MaintenanceTarget::MaterializedView { .. } => {
                        let table = self.ctx.get_table(&plan.catalog, &plan.database, &plan.table).await?;
                        self.validate_mv_source_access(table.as_ref()).await?
                    }
                }
            }
            Plan::TruncateTable(plan) => {
                self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Delete, false, false).await?
            }
            Plan::OptimizeCompactSegment(plan) => {
                self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Super, false, false).await?
            }
            Plan::OptimizeCompactBlock { s_expr, .. } => {
                let plan: OptimizeCompactBlock = s_expr.plan().clone().try_into()?;
                self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Super, false, false).await?
            }
            Plan::VacuumTable(plan) => {
                self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Super, false, false).await?
            }
            Plan::VacuumTables(plan) => {
                if let Some(database) = &plan.database {
                    self.validate_db_access(&plan.catalog, database, UserPrivilegeType::Super, false).await?
                } else {
                    self.validate_access(&GrantObject::Global, UserPrivilegeType::Super, false, false).await?
                }
            }
            Plan::VacuumAll(_) => {
                self.validate_access(&GrantObject::Global, UserPrivilegeType::Super, false, false).await?
            }
            Plan::VacuumDropTable(plan) => {
                if plan.database.is_empty() {
                    self.validate_access(&GrantObject::Global, UserPrivilegeType::Super, false, false).await?
                } else {
                    self.validate_db_access(&plan.catalog, &plan.database, UserPrivilegeType::Super, false).await?
                }
            }
            Plan::VacuumTemporaryFiles(_) => {
                self.validate_access(&GrantObject::Global, UserPrivilegeType::Super, false, false).await?
            }
            Plan::AnalyzeTable(plan) => {
                self.validate_table_access(&plan.catalog, &plan.database, &plan.table, UserPrivilegeType::Super, false, false).await?
            }
            // Others.
            Plan::Insert(plan) => {
                let target_table_privileges = if plan.overwrite {
                    vec![UserPrivilegeType::Insert, UserPrivilegeType::Delete]
                } else {
                    vec![UserPrivilegeType::Insert]
                };
                for privilege in target_table_privileges {
                    self.validate_table_access(&plan.catalog, &plan.database, &plan.table, privilege, false, false).await?;
                }
                self.validate_insert_source(ctx, &plan.source).await?;
            }
            Plan::InsertMultiTable(plan) => {
                let target_table_privileges = if plan.overwrite {
                    vec![UserPrivilegeType::Insert, UserPrivilegeType::Delete]
                } else {
                    vec![UserPrivilegeType::Insert]
                };
                // The unconditional form (INSERT ALL INTO ... SELECT ...) keeps its targets in `plan.intos`.
                for target in plan.whens.iter().flat_map(|when| when.intos.iter()).chain(plan.opt_else.as_ref().into_iter().flat_map(|e| e.intos.iter())).chain(plan.intos.iter()) {
                    for privilege in target_table_privileges.clone() {
                        self.validate_table_access(&target.catalog, &target.database, &target.table, privilege, false, false).await?;
                    }
                }
                self.check(ctx, &plan.input_source).await?;
            }
            Plan::Replace(plan) => {
                //plan.delete_when is Expr no need to check privileges.
                let privileges = vec![UserPrivilegeType::Insert, UserPrivilegeType::Delete];
                for privilege in privileges {
                    self.validate_table_access(&plan.catalog, &plan.database, &plan.table, privilege, false, false).await?;
                }
                self.validate_insert_source(ctx, &plan.source).await?;
            }
            Plan::DataMutation { s_expr, .. } => {
                let plan = s_expr.mutation()?;
                if enable_experimental_rbac_check {
                    match s_expr.input_udfs() {
                        Ok(udfs) => {
                            if !udfs.is_empty() {
                                self.validate_udf_access(udfs).await?;
                            }
                        }
                        Err(err) => {
                            return Err(err.add_message("get udf error on validating access"));
                        }
                    }
                    let matched_evaluators = &plan.matched_evaluators;
                    let unmatched_evaluators = &plan.unmatched_evaluators;
                    for matched_evaluator in matched_evaluators {
                        if let Some(condition) = &matched_evaluator.condition {
                            let udf = condition.get_udf_names()?;
                            self.validate_udf_access(udf).await?;
                        }
                        if let Some(updates) = &matched_evaluator.update {
                            for scalar in updates.values() {
                                let udf = scalar.get_udf_names()?;
                                self.validate_udf_access(udf).await?;
                            }
                        }
                    }
                    for unmatched_evaluator in unmatched_evaluators {
                        if let Some(condition) = &unmatched_evaluator.condition {
                            let udf = condition.get_udf_names()?;
                            self.validate_udf_access(udf).await?;
                        }
                        for value in &unmatched_evaluator.values {
                            let udf = value.get_udf_names()?;
                            self.validate_udf_access(udf).await?;
                        }
                    }
                }
                let privileges = if plan.expected_ttl.is_some() {
                    vec![UserPrivilegeType::Alter]
                } else {
                    match plan.mutation_type {
                        MutationType::Merge => vec![UserPrivilegeType::Insert, UserPrivilegeType::Update, UserPrivilegeType::Delete],
                        MutationType::Update => vec![UserPrivilegeType::Update],
                        MutationType::Delete => vec![UserPrivilegeType::Delete],
                    }
                };
                for privilege in privileges {
                    self.validate_table_access(&plan.catalog_name, &plan.database_name, &plan.table_name, privilege, false, false).await?;
                }
                // The sources and subqueries of a DML statement are read as in a query.
                let metadata = plan.metadata.read().clone();
                self.validate_read_tables(&metadata, None, Some(plan.target_table_index)).await?;
            }
            Plan::CreateView(plan) => {
                // Also covers CREATE OR REPLACE VIEW.
                self.access_system_history(Some(&plan.catalog), Some(&plan.database), None, UserPrivilegeType::Create)?;
                let mut planner = Planner::new(self.ctx.clone()).with_definition_scope(DefinitionScope::in_namespace(
                    plan.catalog.clone(),
                    plan.database.clone(),
                ));
                let (plan, _) = planner.plan_sql(&plan.subquery).await?;
                self.check(ctx, &plan).await?
            }
            Plan::AlterView(plan) => {
                self.validate_db_access(&plan.catalog, &plan.database, UserPrivilegeType::Alter, false).await?;
                let mut planner = Planner::new(self.ctx.clone());
                let (plan, _) = planner.plan_sql(&plan.subquery).await?;
                self.check(ctx, &plan).await?
            }
            Plan::DropView(plan) => {
                self.validate_db_access(&plan.catalog, &plan.database, UserPrivilegeType::Drop, plan.if_exists).await?
            }
            Plan::DescribeView(plan) => {
                self.validate_table_access(&plan.catalog, &plan.database, &plan.view_name, UserPrivilegeType::Select, false, false).await?
            }
            Plan::RefreshLineage(_) => {
                self.validate_access(&GrantObject::Global, UserPrivilegeType::Super, false, false)
                    .await?
            }
            Plan::ShowCreateMaterializedView(plan) => {
                let table = self.ctx.get_table(&plan.catalog, &plan.database, &plan.view_name).await?;
                self.validate_mv_source_access(table.as_ref()).await?
            }
            Plan::DropMaterializedView(plan) => {
                self.validate_db_access(
                    &plan.catalog,
                    &plan.database,
                    UserPrivilegeType::Drop,
                    plan.if_exists,
                )
                .await?
            }
            Plan::RefreshMaterializedView(plan) => {
                let table = self.ctx.get_table(&plan.catalog, &plan.database, &plan.view_name).await?;
                self.validate_mv_source_access(table.as_ref()).await?
            }
            Plan::CreateStream(plan) => {
                self.validate_db_access(&plan.catalog, &plan.database, UserPrivilegeType::Create, false).await?;
                self.validate_create_stream_source_access(plan).await?;
            }
            Plan::DropStream(plan) => {
                // Check the stream that the binder resolved, the one the handler drops.
                if let Some(stream) = plan.stream {
                    self.validate_table_access_by_id(
                        &plan.catalog,
                        stream.db_id,
                        stream.table_id,
                        UserPrivilegeType::Drop,
                        || async { Ok((plan.database.clone(), plan.stream_name.clone())) },
                    )
                    .await?;
                }
            }
            Plan::CreateDynamicTable(plan) => {
                self.validate_db_access(
                    &plan.table_plan.catalog,
                    &plan.table_plan.database,
                    UserPrivilegeType::Create,
                    false,
                )
                .await?;
                if let Some(select_plan) = &plan.table_plan.as_select {
                    self.check(ctx, select_plan).await?;
                }
            }
            Plan::RefreshDynamicTable(plan) => {
                self.validate_table_access(
                    &plan.catalog,
                    &plan.database,
                    &plan.table,
                    UserPrivilegeType::Select,
                    false,
                    false,
                )
                .await?;
            }
            Plan::CreateUser(plan) => {
                self.validate_access(
                    &GrantObject::Global,
                    UserPrivilegeType::CreateUser,
                    false,
                    false,
                )
                    .await?;
                if plan
                    .user_option
                    .default_role()
                    .is_some_and(|role| role != BUILTIN_ROLE_PUBLIC)
                {
                    self.validate_access(&GrantObject::Global, UserPrivilegeType::Grant, false, false)
                        .await?;
                }
            }
            Plan::DropUser(_) => {
                self.validate_access(
                    &GrantObject::Global,
                    UserPrivilegeType::DropUser,
                    false, false,
                )
                    .await?;
            }
            Plan::CreateRole(_) => {
                self.validate_access(
                    &GrantObject::Global,
                    UserPrivilegeType::CreateRole,
                    false,
                    false,
                )
                    .await?;
            }
            Plan::DropRole(_) => {
                self.validate_access(
                    &GrantObject::Global,
                    UserPrivilegeType::DropRole,
                    false, false,
                )
                    .await?;
            }
            Plan::GrantRole(_)
            | Plan::GrantPriv(_)
            | Plan::RevokePriv(_)
            | Plan::RevokeRole(_) => {
                self.validate_access(&GrantObject::Global, UserPrivilegeType::Grant, false, false)
                    .await?;
            }
            Plan::Set(plan) => {
                use databend_common_ast::ast::SetType;
                if let SetType::SettingsGlobal = plan.set_type {
                    plan.idents.iter()
                        .try_for_each(|setting| {
                            if setting.eq_ignore_ascii_case("network_policy") && !self.ctx.get_current_user()?.is_account_admin() {
                                return Err(ErrorCode::PermissionDenied("Permission Denied: Setting of network_policy is restricted to account_admin role".to_string()));
                            }
                            Ok(())
                        })?;
                    // For the upgrade switches, accept direct SUPER or SUPER on the current role only.
                    let current_role_only = plan.idents.iter().any(|setting| is_rbac_upgrade_setting(setting));
                    self.validate_access(&GrantObject::Global, UserPrivilegeType::Super, current_role_only, false)
                        .await?;
                }
                if let SetScalarsOrQuery::Query(query) = &plan.values {
                    self.check(ctx, query).await?;
                }
            }
            Plan::Unset(plan) => {
                use databend_common_ast::ast::SetType;
                if let SetType::SettingsGlobal = plan.unset_type {
                    plan.vars.iter()
                        .try_for_each(|setting| {
                            if setting.eq_ignore_ascii_case("network_policy") && !self.ctx.get_current_user()?.is_account_admin() {
                                    return Err(ErrorCode::PermissionDenied("Permission Denied: Setting of network_policy is restricted to account_admin role".to_string()));
                            }
                            Ok(())
                            }
                        )?;
                    let current_role_only = plan.vars.iter().any(|setting| is_rbac_upgrade_setting(setting));
                    self.validate_access(&GrantObject::Global, UserPrivilegeType::Super, current_role_only, false)
                        .await?;
                }
            }
            // KILL authorization depends on the target session and is checked at execution.
            Plan::Kill(_) => {}
            Plan::System(_) => {
                self.validate_access(&GrantObject::Global, UserPrivilegeType::Super, false, false)
                    .await?;
            }

            Plan::RenameDatabase(plan) => {
                for entity in &plan.entities {
                    self.access_system_history(Some(&entity.catalog), Some(&entity.new_database), None, UserPrivilegeType::Alter)?;
                }
                self.validate_access(&GrantObject::Global, UserPrivilegeType::Alter, false, false)
                    .await?;
            }
            Plan::RevertTable(_)
            | Plan::AlterRole(_)
            | Plan::AlterUser(_) => {
                self.validate_access(&GrantObject::Global, UserPrivilegeType::Alter, false, false)
                    .await?;
            }
            Plan::CopyIntoTable(plan) => {
                self.validate_stage_access(&plan.stage_table_info.stage_info, UserPrivilegeType::Read).await?;
                // INSERT OVERWRITE from a stage or a stage attachment is bound to CopyIntoTable instead of Insert.
                let target_table_privileges = if plan.write_mode.is_overwrite() {
                    vec![UserPrivilegeType::Insert, UserPrivilegeType::Delete]
                } else {
                    vec![UserPrivilegeType::Insert]
                };
                for privilege in target_table_privileges {
                    self.validate_table_access(plan.catalog_info.catalog_name(), &plan.database_name, &plan.table_name, privilege, false, false).await?;
                }
                if plan.enable_schema_evolution && plan.query.is_none() && !plan.no_file_to_copy {
                    self.validate_table_access(
                        plan.catalog_info.catalog_name(),
                        &plan.database_name,
                        &plan.table_name,
                        UserPrivilegeType::Alter,
                        false,
                        false,
                    )
                    .await?;
                }
                if let Some(query) = &plan.query {
                    self.check(ctx, query).await?;
                }
            }
            Plan::CopyIntoLocation(plan) => {
                self.validate_stage_access(&plan.info.stage, UserPrivilegeType::Write).await?;
                let from = plan.from.clone();
                return self.check(ctx, &from).await;
            }
            Plan::RemoveStage(plan) => {
                self.validate_stage_access(&plan.stage, UserPrivilegeType::Write).await?;
            }
            Plan::CreateConnection(_) => {
                if !self.ctx.get_settings().get_enable_experimental_connection_privilege_check()? {
                    self.validate_access(&GrantObject::Global, UserPrivilegeType::Super, false, false).await?;
                } else if !self.ctx.get_current_session().has_privilege(&GrantObject::Global, UserPrivilegeType::Super, false).await? {
                    self.validate_access(&GrantObject::Global, UserPrivilegeType::CreateConnection, true, false).await?;
                }
            }
            Plan::DescConnection(plan) => {
                self.validate_connection_access(plan.name.to_string(), UserPrivilegeType::AccessConnection)
                    .await?;
            }
            Plan::ShowCreateConnection(plan) => {
                self.validate_connection_access(plan.name.to_string(), UserPrivilegeType::AccessConnection)
                    .await?;
            }
            Plan::DropConnection(plan) => {
                self.validate_connection_access(plan.name.to_string(), UserPrivilegeType::AccessConnection)
                    .await?;
            }
            Plan::CreateSequence(_) => {
                if !self.ctx.get_settings().get_enable_experimental_sequence_privilege_check()? {
                    self.validate_access(&GrantObject::Global, UserPrivilegeType::Super, false, false).await?;
                } else if !self.ctx.get_current_session().has_privilege(&GrantObject::Global, UserPrivilegeType::Super, false).await? {
                    self.validate_access(&GrantObject::Global, UserPrivilegeType::CreateSequence, true, false).await?;
                }
            }
            Plan::DescSequence(plan) => {
                self.validate_seq_access(plan.ident.name().to_string())
                    .await?;
            }
            Plan::DropSequence(plan) => {
                self.validate_seq_access(plan.ident.name().to_string())
                    .await?;
            }
            Plan::SetObjectTags(plan) => {
                self.validate_tag_object_access(&plan.object, &tenant)
                    .await?;
            }
            Plan::UnsetObjectTags(plan) => {
                self.validate_tag_object_access(&plan.object, &tenant)
                    .await?;
            }
            Plan::ShowCreateCatalog(_)
            | Plan::CreateCatalog(_)
            | Plan::DropCatalog(_)
            | Plan::UseCatalog(_)
            | Plan::CreateFileFormat(_)
            | Plan::DropFileFormat(_)
            | Plan::ShowFileFormats(_)
            | Plan::CreateTag(_)
            | Plan::DropTag(_)
            | Plan::CreateNetworkPolicy(_)
            | Plan::AlterNetworkPolicy(_)
            | Plan::DropNetworkPolicy(_)
            | Plan::DescNetworkPolicy(_)
            | Plan::ShowNetworkPolicies(_)
            | Plan::CreatePasswordPolicy(_)
            | Plan::AlterPasswordPolicy(_)
            | Plan::DropPasswordPolicy(_)
            | Plan::DescPasswordPolicy(_)
            | Plan::CreateNotification(_)
            | Plan::DropNotification(_)
            | Plan::DescNotification(_)
            | Plan::AlterNotification(_)
            | Plan::DescUser(_)
            | Plan::ShowPublicKeys(_)
            | Plan::CreateTask(_)   // TODO: need to build ownership info for task
            | Plan::ShowTasks(_)    // TODO: need to build ownership info for task
            | Plan::DescribeTask(_) // TODO: need to build ownership info for task
            | Plan::ExecuteTask(_)  // TODO: need to build ownership info for task
            | Plan::DropTask(_)     // TODO: need to build ownership info for task
            | Plan::AlterTask(_)
            | Plan::CreateWorker(_)
            | Plan::AlterWorker(_)
            | Plan::DropWorker(_)
            | Plan::ExternalAccess(_)
            | Plan::ShowWorkers => {
                self.validate_access(&GrantObject::Global, UserPrivilegeType::Super, false, false)
                    .await?;
            }
            Plan::CreateTableIndex(plan) => {
                self.validate_table_index_access(&plan.catalog, &plan.database, &plan.table)
                    .await?;
                if let Some(dictionary) = &plan.user_dictionary {
                    self.validate_stage_access(&dictionary.stage_info, UserPrivilegeType::Read)
                        .await?;
                }
            }
            Plan::CreateDatamaskPolicy(_) => {
                self
                    .validate_access(
                        &GrantObject::Global,
                        UserPrivilegeType::CreateMaskingPolicy,
                        true,
                        false,
                    )
                    .await?;
            }
            Plan::CreateRowAccessPolicy(_) => {
                self.validate_access(
                    &GrantObject::Global,
                    UserPrivilegeType::CreateRowAccessPolicy,
                    false,
                    false,
                )
                .await?;
            }
            Plan::DropDatamaskPolicy(plan) => {
                if self
                    .validate_access(&GrantObject::Global, UserPrivilegeType::Super, false, false)
                    .await
                    .is_err()
                {
                    match self
                        .resolve_masking_policy_id_by_name(&plan.name)
                        .await
                    {
                        Ok(policy_id) => {
                            self.validate_masking_policy_access(policy_id, &plan.name)
                                .await?;
                        }
                        Err(err)
                            if err.code() == ErrorCode::UNKNOWN_DATAMASK && plan.if_exists => {}
                        Err(err) => return Err(err),
                    }
                }
            }
            Plan::DropRowAccessPolicy(plan) => {
                if self
                    .validate_access(&GrantObject::Global, UserPrivilegeType::Super, false, false)
                    .await
                    .is_err()
                {
                    match self
                        .resolve_row_access_policy_id_by_name(&plan.name)
                        .await
                    {
                        Ok(policy_id) => {
                            self.validate_row_access_policy_access(policy_id, &plan.name)
                                .await?;
                        }
                        Err(err)
                            if err.code() == ErrorCode::UNKNOWN_ROW_ACCESS_POLICY
                                && plan.if_exists => {}
                        Err(err) => return Err(err),
                    }
                }
            }
            // Note: No need to check privileges
            // SET ROLE & SHOW ROLES is a session-local statement (have same semantic with the SET ROLE in postgres), no need to check privileges
            Plan::SetRole(_) => {}
            Plan::SetSecondaryRoles(_) => {}
            Plan::Presign(plan) => {
                let privilege = match &plan.action {
                    PresignAction::Upload => UserPrivilegeType::Write,
                    PresignAction::Download => UserPrivilegeType::Read,
                };
                self.validate_stage_access(&plan.stage, privilege).await?;
            }
            Plan::ExplainAst { .. } => {}
            Plan::ExplainSyntax { .. } => {}
            // just used in clickhouse-sqlalchemy, no need to check
            Plan::ExistsTable(_) => {}
            Plan::DescDatamaskPolicy(plan) => {
                let policy_id = self
                    .resolve_masking_policy_id_by_name(&plan.name)
                    .await?;
                self.validate_masking_policy_access(policy_id, &plan.name)
                    .await?;
            }
            Plan::DescRowAccessPolicy(plan) => {
                let policy_id = self
                    .resolve_row_access_policy_id_by_name(&plan.name)
                    .await?;
                self.validate_row_access_policy_access(policy_id, &plan.name)
                    .await?;
            }
            Plan::Begin => {}
            Plan::CreateProcedure(_) => {
                if self
                    .validate_access(&GrantObject::Global, UserPrivilegeType::Super, true, false)
                    .await.is_err() {
                    self.validate_access(&GrantObject::Global, UserPrivilegeType::CreateProcedure, true, false)
                        .await?
                }
            }
            Plan::CallProcedure(plan) => {
                if self
                    .validate_access(&GrantObject::Global, UserPrivilegeType::Super, false, false)
                    .await
                    .is_err()
                {
                    self.validate_access(
                        &GrantObject::Procedure(plan.procedure_id),
                        UserPrivilegeType::AccessProcedure,
                        false,
                        false,
                    )
                        .await?
                }
            }
            Plan::DropProcedure(plan) => {
                self.validate_procedure_access(&tenant, &plan.name).await?
            }
            Plan::DescProcedure(plan) => {
                self.validate_procedure_access(&tenant, &plan.name).await?
            }
            Plan::ExecuteImmediate(_)
            /*| Plan::ShowCreateProcedure(_)
            | Plan::RenameProcedure(_)*/ => {
                self.validate_access(&GrantObject::Global, UserPrivilegeType::Super, false, false)
                    .await?;
            }
            Plan::Commit => {}
            Plan::Abort => {}
            Plan::ShowConnections(_) => {}
            Plan::ShowWarehouses => {
                // check privilege in interpreter
            }
            Plan::ShowOnlineNodes => {
                // todo: now no limit
            }
            Plan::DropWarehouse(plan) => {
                self.validate_warehouse_ownership(plan.warehouse.clone(), identity).await.transpose()?;
            }
            Plan::ResumeWarehouse(plan) => {
                self.validate_warehouse_ownership(plan.warehouse.clone(), identity).await.transpose()?;
            }
            Plan::SuspendWarehouse(plan) => {
                self.validate_warehouse_ownership(plan.warehouse.clone(), identity).await.transpose()?;
            }
            Plan::RenameWarehouse(plan) => {
                self.validate_warehouse_ownership(plan.warehouse.clone(), identity).await.transpose()?;
            }
            Plan::InspectWarehouse(plan) => {
                self.validate_warehouse_ownership(plan.warehouse.clone(), identity).await.transpose()?;
            }
            Plan::DropWarehouseCluster(plan) => {
                self.validate_warehouse_ownership(plan.warehouse.clone(), identity).await.transpose()?;
            }
            Plan::RenameWarehouseCluster(plan) => {
                self.validate_warehouse_ownership(plan.warehouse.clone(), identity).await.transpose()?;
            }
            Plan::UseWarehouse(plan) => {
                self.validate_warehouse_ownership(plan.warehouse.clone(), identity).await.transpose()?;
            }
            Plan::CreateWarehouse(_) => {
                let warehouse_mgr = GlobalInstance::get::<Arc<dyn ResourcesManagement>>();
                // Only check support_forward_warehouse_request privileges
                if !warehouse_mgr.support_forward_warehouse_request() {
                    return Ok(());
                }
                // only current role has global level create warehouse privilege, it will pass
                self.validate_access(&GrantObject::Global, UserPrivilegeType::CreateWarehouse, true, false)
                    .await?;
            }
            Plan::AddWarehouseCluster(plan) => {
                self.validate_warehouse_ownership(plan.warehouse.clone(), identity).await.transpose()?;
            }
            Plan::AssignWarehouseNodes(plan) => {
                self.validate_warehouse_ownership(plan.warehouse.clone(), identity).await.transpose()?;
            }
            Plan::UnassignWarehouseNodes(plan) => {
                self.validate_warehouse_ownership(plan.warehouse.clone(), identity).await.transpose()?;
            }
            // TODO: rbac for workload
            Plan::ShowWorkloadGroups => {}
            Plan::CreateWorkloadGroup(_) => {}
            Plan::DropWorkloadGroup(_) => {}
            Plan::RenameWorkloadGroup(_) => {}
            Plan::SetWorkloadGroupQuotas(_) => {}
            Plan::UnsetWorkloadGroupQuotas(_) => {}
            Plan::AlterDatabase(plan) => {
                self
                    .validate_db_access(
                        &plan.catalog,
                        &plan.database,
                        UserPrivilegeType::Alter,
                        plan.if_exists,
                    )
                    .await?;
            }
        }

        Ok(())
    }
}

// TODO(liyz): replace it with verify_access
async fn has_priv(
    tenant: &Tenant,
    db_name: &str,
    table_name: Option<&str>,
    db_id: u64,
    table_id: Option<u64>,
    grant_set: UserGrantSet,
    valid_usage_priv: bool,
) -> Result<bool> {
    if db_name.to_lowercase() == "information_schema" {
        return Ok(true);
    }
    if db_name.to_lowercase() == "system" {
        if let Some(table_name) = table_name {
            if SYSTEM_TABLES_ALLOW_LIST.contains(&table_name) {
                return Ok(true);
            }
        }
    }

    let grant_set_roles: Vec<String> = grant_set.roles_vec();
    Ok(RoleCacheManager::instance()
        .find_related_roles(tenant, &grant_set_roles)
        .await?
        .into_iter()
        .map(|role| role.grants)
        .fold(grant_set, |a, b| a | b)
        .entries()
        .iter()
        .any(|e| {
            let object = e.object();
            match object {
                GrantObject::Global => {
                    if db_name.to_lowercase() == "system" {
                        return true;
                    }
                    if valid_usage_priv {
                        e.privileges().iter().any(|privilege| {
                            UserPrivilegeSet::available_privileges_on_database(false)
                                .has_privilege(privilege)
                        })
                    } else {
                        !(e.privileges().len() == 1
                            && e.privileges().contains(UserPrivilegeType::Usage))
                            && e.privileges().iter().any(|privilege| {
                                UserPrivilegeSet::available_privileges_on_database(false)
                                    .has_privilege(privilege)
                            })
                    }
                }
                GrantObject::Database(_, ldb) => {
                    if valid_usage_priv {
                        *ldb == db_name
                    } else {
                        !(e.privileges().len() == 1
                            && e.privileges().contains(UserPrivilegeType::Usage))
                            && *ldb == db_name
                    }
                }
                GrantObject::DatabaseById(_, ldb) => {
                    if valid_usage_priv {
                        *ldb == db_id
                    } else {
                        !(e.privileges().len() == 1
                            && e.privileges().contains(UserPrivilegeType::Usage))
                            && *ldb == db_id
                    }
                }
                GrantObject::Table(_, ldb, ltab) => {
                    if let Some(table) = table_name {
                        *ldb == db_name && *ltab == table
                    } else {
                        *ldb == db_name
                    }
                }
                GrantObject::TableById(_, ldb, ltab) => {
                    if let Some(table) = table_id {
                        *ldb == db_id && *ltab == table
                    } else {
                        *ldb == db_id
                    }
                }
                _ => false,
            }
        }))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::collections::HashSet;

    use databend_common_exception::ErrorCode;
    use databend_common_exception::Result;
    use databend_common_meta_app::principal::OwnershipInfo;
    use databend_common_meta_app::principal::OwnershipObject;
    use databend_common_meta_app::tenant::Tenant;
    use databend_common_users::BUILTIN_ROLE_ACCOUNT_ADMIN;
    use databend_common_users::MGET_OWNERSHIP_BATCH_SIZE;
    use parking_lot::Mutex;

    use super::OwnershipLookup;
    use super::QueryAccessCache;
    use super::is_system_table_function;
    use super::load_ownership_checks;

    fn database(db_id: u64) -> OwnershipObject {
        OwnershipObject::Database {
            catalog_name: "default".to_string(),
            db_id,
        }
    }

    fn table(db_id: u64, table_id: u64) -> OwnershipObject {
        OwnershipObject::Table {
            catalog_name: "default".to_string(),
            db_id,
            table_id,
        }
    }

    fn roles(names: &[&str]) -> HashSet<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    /// Serves ownership records from memory and records every Meta call it receives.
    #[derive(Default)]
    struct MockLookup {
        owners: HashMap<OwnershipObject, String>,
        existing_roles: HashSet<String>,
        /// Return one record fewer than requested.
        short_response: bool,
        /// Fail the batch with this index.
        fail_batch: Option<usize>,
        batch_sizes: Mutex<Vec<usize>>,
        role_lookups: Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl OwnershipLookup for MockLookup {
        async fn load_ownerships(
            &self,
            _tenant: &Tenant,
            objects: &[OwnershipObject],
        ) -> Result<Vec<Option<OwnershipInfo>>> {
            let batch = {
                let mut batch_sizes = self.batch_sizes.lock();
                batch_sizes.push(objects.len());
                batch_sizes.len() - 1
            };
            if self.fail_batch == Some(batch) {
                return Err(ErrorCode::MetaServiceError("mget failed"));
            }
            let mut ownerships = objects
                .iter()
                .map(|object| {
                    self.owners.get(object).map(|role| OwnershipInfo {
                        object: object.clone(),
                        role: role.clone(),
                    })
                })
                .collect::<Vec<_>>();
            if self.short_response {
                ownerships.pop();
            }
            Ok(ownerships)
        }

        async fn role_exists(&self, _tenant: &Tenant, role: &str) -> Result<bool> {
            self.role_lookups.lock().push(role.to_string());
            Ok(self.existing_roles.contains(role))
        }
    }

    #[tokio::test]
    async fn test_query_access_cache_reuses_successes_and_isolates_keys() -> Result<()> {
        let cache = QueryAccessCache::default();
        let loads = Mutex::new(0);
        let load_db_id = |db_id: u64| {
            *loads.lock() += 1;
            async move { Ok(db_id) }
        };

        assert_eq!(
            cache
                .get_or_load_database_id("default", "db", || load_db_id(1))
                .await?,
            1
        );
        assert_eq!(
            cache
                .get_or_load_database_id("default", "db", || load_db_id(99))
                .await?,
            1
        );
        assert_eq!(
            cache
                .get_or_load_database_id("other", "db", || load_db_id(2))
                .await?,
            2
        );
        assert_eq!(
            cache
                .get_or_load_database_id("default", "db2", || load_db_id(3))
                .await?,
            3
        );
        assert_eq!(*loads.lock(), 3);

        // All effective roles and the current role alone are separate answers.
        let object = table(1, 10);
        assert!(
            cache
                .get_or_load_ownership(&object, false, || async { Ok(true) })
                .await?
        );
        assert!(
            !cache
                .get_or_load_ownership(&object, true, || async { Ok(false) })
                .await?
        );
        assert!(
            cache
                .get_or_load_ownership(&object, false, || async { Ok(false) })
                .await?
        );
        assert!(cache.contains_ownership(&object, true));
        assert!(!cache.contains_ownership(&table(1, 11), false));

        // Prefetched answers fill only the all-effective-roles scope.
        cache.insert_ownerships(vec![(database(1), true)]);
        assert!(cache.contains_ownership(&database(1), false));
        assert!(!cache.contains_ownership(&database(1), true));
        Ok(())
    }

    #[tokio::test]
    async fn test_query_access_cache_does_not_cache_errors() -> Result<()> {
        let cache = QueryAccessCache::default();
        let error = cache
            .get_or_load_database_id("default", "db", || async {
                Err(ErrorCode::MetaServiceError("get_database failed"))
            })
            .await
            .unwrap_err();
        assert_eq!(error.code(), ErrorCode::META_SERVICE_ERROR);
        assert_eq!(
            cache
                .get_or_load_database_id("default", "db", || async { Ok(7) })
                .await?,
            7
        );

        let object = database(7);
        let error = cache
            .get_or_load_ownership(&object, false, || async {
                Err(ErrorCode::MetaServiceError("get_ownership failed"))
            })
            .await
            .unwrap_err();
        assert_eq!(error.code(), ErrorCode::META_SERVICE_ERROR);
        assert!(!cache.contains_ownership(&object, false));
        assert!(
            cache
                .get_or_load_ownership(&object, false, || async { Ok(true) })
                .await?
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_load_ownership_checks_batches() -> Result<()> {
        let tenant = Tenant::new_literal("test");
        let objects = (0..MGET_OWNERSHIP_BATCH_SIZE * 2 + 1)
            .map(|db_id| database(db_id as u64))
            .collect::<Vec<_>>();
        let api = MockLookup::default();
        let checks = load_ownership_checks(&api, &tenant, &objects, &roles(&["r"])).await?;
        assert_eq!(*api.batch_sizes.lock(), vec![
            MGET_OWNERSHIP_BATCH_SIZE,
            MGET_OWNERSHIP_BATCH_SIZE,
            1
        ]);
        assert_eq!(
            checks
                .into_iter()
                .map(|(object, _)| object)
                .collect::<Vec<_>>(),
            objects
        );

        let api = MockLookup::default();
        assert!(
            load_ownership_checks(&api, &tenant, &[], &roles(&["r"]))
                .await?
                .is_empty()
        );
        assert!(api.batch_sizes.lock().is_empty());
        Ok(())
    }

    /// The prefetch must give the same answer as `Session::has_ownership`, which goes through
    /// `UserApiProvider::get_ownership`.
    #[tokio::test]
    async fn test_load_ownership_checks_follow_get_ownership_rules() -> Result<()> {
        let tenant = Tenant::new_literal("test");
        let no_record = table(1, 1);
        let owned = table(1, 2);
        let owned_by_other = table(1, 3);
        let owned_by_dropped = table(1, 4);
        let owned_by_admin = table(1, 5);
        let also_owned_by_dropped = database(1);
        let api = MockLookup {
            owners: HashMap::from([
                (owned.clone(), "owner".to_string()),
                (owned_by_other.clone(), "other".to_string()),
                (owned_by_dropped.clone(), "dropped".to_string()),
                (
                    owned_by_admin.clone(),
                    BUILTIN_ROLE_ACCOUNT_ADMIN.to_string(),
                ),
                (also_owned_by_dropped.clone(), "dropped".to_string()),
            ]),
            existing_roles: roles(&["owner", "other"]),
            ..Default::default()
        };
        let objects = vec![
            no_record.clone(),
            owned.clone(),
            owned_by_other.clone(),
            owned_by_dropped.clone(),
            owned_by_admin.clone(),
            also_owned_by_dropped.clone(),
        ];

        // A user holding the owner role but not account_admin.
        let checks = load_ownership_checks(&api, &tenant, &objects, &roles(&["owner"])).await?;
        assert_eq!(checks, vec![
            (no_record.clone(), false),
            (owned.clone(), true),
            (owned_by_other.clone(), false),
            (owned_by_dropped.clone(), false),
            (owned_by_admin.clone(), false),
            (also_owned_by_dropped.clone(), false),
        ]);
        // Only `owner` can change the answer; `other` and `dropped` cannot.
        assert_eq!(*api.role_lookups.lock(), vec!["owner".to_string()]);

        // account_admin owns objects without a record or whose owner role was dropped. The
        // existence of `dropped` is looked up once even though two objects reference it.
        api.role_lookups.lock().clear();
        let checks = load_ownership_checks(
            &api,
            &tenant,
            &objects,
            &roles(&[BUILTIN_ROLE_ACCOUNT_ADMIN]),
        )
        .await?;
        assert_eq!(checks, vec![
            (no_record, true),
            (owned, false),
            (owned_by_other, false),
            (owned_by_dropped, true),
            (owned_by_admin, true),
            (also_owned_by_dropped, true),
        ]);
        assert_eq!(*api.role_lookups.lock(), vec![
            "owner".to_string(),
            "other".to_string(),
            "dropped".to_string(),
        ]);
        Ok(())
    }

    #[tokio::test]
    async fn test_load_ownership_checks_errors() -> Result<()> {
        let tenant = Tenant::new_literal("test");
        let objects = (0..MGET_OWNERSHIP_BATCH_SIZE + 1)
            .map(|db_id| database(db_id as u64))
            .collect::<Vec<_>>();

        let api = MockLookup {
            short_response: true,
            ..Default::default()
        };
        let error = load_ownership_checks(&api, &tenant, &objects, &roles(&["r"]))
            .await
            .unwrap_err();
        assert_eq!(error.code(), ErrorCode::INTERNAL);

        // A failure in a later batch is returned rather than a partial result.
        let api = MockLookup {
            fail_batch: Some(1),
            ..Default::default()
        };
        let error = load_ownership_checks(&api, &tenant, &objects, &roles(&["r"]))
            .await
            .unwrap_err();
        assert_eq!(error.code(), ErrorCode::META_SERVICE_ERROR);
        assert_eq!(api.batch_sizes.lock().len(), 2);
        Ok(())
    }

    #[test]
    fn test_privileged_fuse_table_functions_require_super() {
        for func in [
            "fuse_vacuum2",
            "FUSE_VACUUM2",
            "fuse_vacuum_temporary_table",
            "fuse_virtual_column_build",
            "fuse_time_travel_size",
        ] {
            assert!(
                is_system_table_function(func),
                "expected `{func}` to require SUPER privilege"
            );
        }
        assert!(!is_system_table_function("numbers"));
    }
}
