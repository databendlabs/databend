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

use databend_common_base::base::GlobalInstance;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_management::RoleApi;
use databend_common_management::WarehouseInfo;
use databend_common_meta_app::principal::GrantObject;
use databend_common_meta_app::principal::OwnershipInfo;
use databend_common_meta_app::principal::OwnershipObject;
use databend_common_meta_app::principal::RoleInfo;
use databend_common_meta_app::principal::UserInfo;
use databend_common_meta_app::principal::UserPrivilegeType;
use databend_common_users::BUILTIN_ROLE_ACCOUNT_ADMIN;
use databend_common_users::BUILTIN_ROLE_PUBLIC;
use databend_common_users::GrantObjectVisibilityChecker;
use databend_common_users::Object;
use databend_common_users::RoleCacheManager;
use databend_common_users::UserApiProvider;
use databend_common_users::role_util::find_all_related_roles;
use log::debug;

use crate::ee_features::ResourcesManagement;
use crate::meta_service_error;
use crate::sessions::AuthRole;
use crate::sessions::SessionContext;

/// SessionPrivilegeManager handles all the things related to privieges in a session. On validating a privilege,
/// we have the following requirements:
///
/// - An user can have multiple privileges & roles assigned. Each privilege is related to a grant object,
///   which might be a database, table, stage, task, warehouse, etc.
/// - An role is a collection of the privileges, and each role can have multiple roles granted, which forms
///   an role hierarchy. The higher level role has all the privileges inherited from the lower level roles.
/// - There're two special roles in the role role hierarchy: PUBLIC and ACCOUNT_ADMIN. PUBLIC is by default
///   granted to every role, and ACCOUNT_ADMIN is by default have all the roles granted.
/// - Each grant object has an owner, which is a role. The owner role has all the privileges on the grant
///   object, and can grant the privileges to other roles. Each session have a CURRENT ROLE, in this session,
///   all the newly created objects (databases/tables) will have the CURRENT ROLE as the owner.
#[async_trait::async_trait]
pub trait SessionPrivilegeManager {
    fn get_current_user(&self) -> Result<UserInfo>;

    fn get_current_role(&self) -> Option<RoleInfo>;

    fn get_auth_role(&self) -> Option<AuthRole>;

    fn get_secondary_roles(&self) -> Option<Vec<String>>;

    async fn set_authed_user(&self, user: UserInfo, auth_role: Option<AuthRole>) -> Result<()>;

    /// Replaces the authenticated user with `user`, a newer copy of the same user.
    async fn reload_authed_user(&self, user: UserInfo) -> Result<()>;

    async fn set_current_role(&self, role: Option<String>) -> Result<()>;

    async fn set_secondary_roles(&self, secondary_roles: Option<Vec<String>>) -> Result<()>;

    async fn get_all_effective_roles(&self) -> Result<Vec<RoleInfo>>;

    async fn get_all_available_roles(&self) -> Result<Vec<RoleInfo>>;

    /// Checks explicit user and role grants, without checking ownership.
    /// A missing grant is `Ok(false)`; failures to evaluate grants remain errors.
    async fn has_privilege(
        &self,
        object: &GrantObject,
        privilege: UserPrivilegeType,
        check_current_role_only: bool,
    ) -> Result<bool>;

    async fn has_ownership(
        &self,
        object: &OwnershipObject,
        check_current_role_only: bool,
    ) -> Result<bool>;

    async fn validate_available_role(&self, role_name: &str) -> Result<RoleInfo>;

    async fn get_visibility_checker(
        &self,
        ignore_ownership: bool,
        object: Object,
    ) -> Result<Arc<GrantObjectVisibilityChecker>>;

    /// Returns a grant-only visibility checker (no ownership loaded).
    /// Equivalent to `get_visibility_checker(true, Object::All)` but with
    /// clearer intent — the caller will handle ownership lazily.
    async fn get_db_table_grant_checker(&self) -> Result<GrantObjectVisibilityChecker>;

    // fn show_grants(&self);
    async fn set_current_warehouse(&self, warehouse: Option<String>) -> Result<()>;
}

pub struct SessionPrivilegeManagerImpl<'a> {
    session_ctx: &'a SessionContext,
}

impl<'a> SessionPrivilegeManagerImpl<'a> {
    pub fn new(session_ctx: &'a SessionContext) -> Self {
        Self { session_ctx }
    }

    /// Splits `names` into the roles available to the session and the others.
    async fn split_available_roles(
        &self,
        names: Vec<String>,
    ) -> Result<(Vec<String>, Vec<String>)> {
        // Sorted by name, see `get_all_available_roles`.
        let roles = self.get_all_available_roles().await?;
        Ok(names.into_iter().partition(|name| {
            roles
                .binary_search_by(|r| r.name.as_str().cmp(name))
                .is_ok()
        }))
    }

    #[async_backtrace::framed]
    async fn ensure_current_role(&self) -> Result<()> {
        let available = self.get_all_available_roles().await?;
        self.select_current_role(&available);
        Ok(())
    }

    // Only an unavailable selection can fall back to PUBLIC. Failure to resolve
    // the authenticated root must propagate before we select a current role.
    fn select_current_role(&self, available: &[RoleInfo]) -> String {
        // if CURRENT ROLE is not set, take current session's AUTH ROLE
        let mut current_role_name = self.get_current_role().map(|r| r.name);
        if current_role_name.is_none() {
            current_role_name = self.session_ctx.get_auth_role().map(|role| role.name);
        }

        // if CURRENT ROLE and AUTH ROLE are not set, take current user's DEFAULT ROLE
        if current_role_name.is_none() {
            current_role_name = self
                .session_ctx
                .get_current_user()
                .map(|u| u.option.default_role().cloned())
                .unwrap_or(None)
        };

        // if CURRENT ROLE, AUTH ROLE and DEFAULT ROLE are not set, take PUBLIC role
        let current_role_name =
            current_role_name.unwrap_or_else(|| BUILTIN_ROLE_PUBLIC.to_string());

        let role = available
            .iter()
            .find(|r| r.name == current_role_name)
            .or_else(|| available.iter().find(|r| r.name == BUILTIN_ROLE_PUBLIC))
            .cloned()
            .unwrap_or_else(|| RoleInfo::new(BUILTIN_ROLE_PUBLIC, None));
        let name = role.name.clone();
        self.session_ctx.set_current_role(Some(role));
        name
    }
}

#[async_trait::async_trait]
impl SessionPrivilegeManager for SessionPrivilegeManagerImpl<'_> {
    // set_authed_user() is called after authentication is passed in various protocol handlers, like
    // HTTP handler, clickhouse query handler, mysql query handler. auth_role represents the role
    // granted by external authenticator, it will overwrite the current user's granted roles, and
    // becomes the CURRENT ROLE if not set session.role in the HTTP query.
    #[async_backtrace::framed]
    async fn set_authed_user(&self, user: UserInfo, auth_role: Option<AuthRole>) -> Result<()> {
        self.session_ctx.set_current_user(user);
        self.session_ctx.set_auth_role(auth_role);
        self.ensure_current_role().await?;
        Ok(())
    }

    /// The AUTH ROLE is kept. A current role no longer available falls back as on login, see
    /// `ensure_current_role`.
    #[async_backtrace::framed]
    async fn reload_authed_user(&self, mut user: UserInfo) -> Result<()> {
        let current = self.get_current_user()?;
        // Login sets `need_change` from the password policy in memory only: keep it until the
        // password changes, or reloading would lift MUST_CHANGE_PASSWORD and MAX_AGE_DAYS.
        if current.auth_info.get_need_change()
            && current.auth_info.get_password() == user.auth_info.get_password()
        {
            user.update_auth_need_change_password();
        }
        self.session_ctx.set_current_user(user);
        self.ensure_current_role().await
    }

    #[async_backtrace::framed]
    async fn set_current_role(&self, role_name: Option<String>) -> Result<()> {
        let role = match &role_name {
            Some(role_name) => Some(self.validate_available_role(role_name).await?),
            None => None,
        };
        self.session_ctx.set_current_role(role);
        Ok(())
    }

    /// `None` (the default, `SET SECONDARY ROLES ALL`) enables all available roles.
    /// `Some([])` (`NONE`) enables only the current role and its inherited roles.
    /// A non-empty list may only name roles available to the session when it is set; roles
    /// revoked later stay in the list but no longer take effect, see `get_all_effective_roles`.
    #[async_backtrace::framed]
    async fn set_secondary_roles(&self, secondary_roles: Option<Vec<String>>) -> Result<()> {
        if let Some(role_names) = &secondary_roles
            && !role_names.is_empty()
        {
            let (_, unavailable) = self.split_available_roles(role_names.clone()).await?;
            if let Some(role) = unavailable.first() {
                return Err(ErrorCode::InvalidRole(format!(
                    "Invalid secondary role {role} for current session"
                )));
            }
        }

        self.session_ctx.set_secondary_roles(secondary_roles);
        Ok(())
    }

    fn get_secondary_roles(&self) -> Option<Vec<String>> {
        self.session_ctx.get_secondary_roles()
    }

    fn get_current_user(&self) -> Result<UserInfo> {
        self.session_ctx
            .get_current_user()
            .ok_or_else(|| ErrorCode::AuthenticateFailure("unauthenticated"))
    }

    fn get_current_role(&self) -> Option<RoleInfo> {
        self.session_ctx.get_current_role()
    }
    fn get_auth_role(&self) -> Option<AuthRole> {
        self.session_ctx.get_auth_role()
    }

    #[async_backtrace::framed]
    async fn get_all_effective_roles(&self) -> Result<Vec<RoleInfo>> {
        let secondary_roles = self.session_ctx.get_secondary_roles();

        // SET SECONDARY ROLES ALL, return all the available roles
        if secondary_roles.is_none() {
            let available_roles = self.get_all_available_roles().await?;
            return Ok(available_roles);
        }

        // Expand a restricted selection only within the validated root's closure.
        // A second lookup by name could observe a different generation of the cache.
        if let Some(auth) = self.get_auth_role()
            && auth.expected_created_on.is_some()
        {
            let available = self.get_all_available_roles().await?;
            let current = self.select_current_role(&available);
            if current == auth.name {
                return Ok(available);
            }
            let roles: HashMap<_, _> = available.into_iter().map(|r| (r.name.clone(), r)).collect();
            let mut selected = secondary_roles.unwrap_or_default();
            selected.retain(|name| roles.contains_key(name));
            selected.push(current);
            return Ok(find_all_related_roles(&roles, &selected));
        }

        // the current role is always included in the effective roles.
        self.ensure_current_role().await?;
        let mut role_names = self
            .get_current_role()
            .map(|r| vec![r.name])
            .unwrap_or_default();

        // if secondary_roles is set to be Some([]), only return the current role and its related roles.
        // if the secondary_roles is set to be non-empty, return both current_role and the secondary_roles
        // and their related roles.
        let secondary_roles = secondary_roles.unwrap_or_default();
        if !secondary_roles.is_empty() {
            // The list may come from the client (HTTP session state) or predate a revoke, so
            // only the roles still available to the session take effect. HTTP requests and,
            // before each query, MySQL sessions reload the user whose grants the available
            // roles start from: see `Session::reload_authed_user`.
            let (available, unavailable) = self.split_available_roles(secondary_roles).await?;
            if !unavailable.is_empty() {
                debug!(
                    "Ignored secondary roles not available to the session: user: {}, roles: {}",
                    self.get_current_user()
                        .map(|u| u.identity().display().to_string())
                        .unwrap_or_else(|_| "unknown".to_string()),
                    unavailable.join(","),
                );
            }
            role_names.extend(available);
        }

        // find their related roles as the final effective roles
        let role_cache = RoleCacheManager::instance();
        let tenant = self.session_ctx.get_current_tenant();
        let effective_roles = role_cache.find_related_roles(&tenant, &role_names).await?;
        Ok(effective_roles)
    }

    async fn set_current_warehouse(&self, warehouse: Option<String>) -> Result<()> {
        let warehouse = match &warehouse {
            Some(warehouse) => {
                let warehouse_mgr = GlobalInstance::get::<Arc<dyn ResourcesManagement>>();
                let warehouses = warehouse_mgr.list_warehouses().await?;
                let user_warehouse: HashMap<String, String> = warehouses
                    .into_iter()
                    .filter_map(|w| match w {
                        WarehouseInfo::SystemManaged(sw) => Some((sw.role_id, sw.id)),
                        _ => None,
                    })
                    .collect();
                let effective_roles = self.get_all_effective_roles().await?;
                effective_roles.iter().find_map(|role| {
                    role.grants.entries().iter().find_map(|grant| {
                        let obj = grant.object();
                        if let GrantObject::Warehouse(rw) = obj {
                            user_warehouse.get(warehouse).and_then(|w| {
                                if w == rw {
                                    Some(warehouse.to_string())
                                } else {
                                    None
                                }
                            })
                        } else {
                            None
                        }
                    })
                })
            }
            None => None,
        };
        self.session_ctx.set_current_warehouse(warehouse);
        Ok(())
    }

    // Returns all the roles the current session has. If the user have been granted auth_role,
    // the other roles will be ignored.
    // On executing SET ROLE, the role have to be one of the available roles.
    #[async_backtrace::framed]
    async fn get_all_available_roles(&self) -> Result<Vec<RoleInfo>> {
        let auth = self.get_auth_role();
        let roles = match &auth {
            Some(role) => vec![role.name.clone()],
            None => {
                let current_user = self.get_current_user()?;
                // Not the current role: it was available when set, but may have been revoked
                // since, and must then fall back, see `ensure_current_role`.
                current_user.grants.roles_vec()
            }
        };

        let tenant = self.session_ctx.get_current_tenant();
        let mut related_roles = RoleCacheManager::instance()
            .find_related_roles(&tenant, &roles)
            .await?;
        // Check the root in the exact result used for authorization, including
        // when find_related_roles reloaded the tenant on a cache miss.
        if let Some(AuthRole {
            name,
            expected_created_on: Some(expected),
        }) = auth
            && !related_roles
                .iter()
                .any(|r| r.name == name && r.created_on == expected)
        {
            return Err(ErrorCode::InvalidRole(format!(
                "Authenticated role '{name}' no longer matches its bound instance"
            )));
        }
        related_roles.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(related_roles)
    }

    #[async_backtrace::framed]
    async fn has_privilege(
        &self,
        object: &GrantObject,
        privilege: UserPrivilegeType,
        check_current_role_only: bool,
    ) -> Result<bool> {
        // 1. check user's privilege set
        let current_user = self.get_current_user()?;
        if current_user.grants.verify_privilege(object, privilege) {
            return Ok(true);
        }

        // 2. check the user's roles' privilege set
        self.ensure_current_role().await?;
        let effective_roles = if check_current_role_only {
            if let Some(role) = self.get_current_role() {
                vec![role]
            } else {
                return Err(ErrorCode::InvalidRole(format!(
                    "Validate object {} privilege {} failed. Current role is None for current session.",
                    object, privilege
                )));
            }
        } else {
            self.get_all_effective_roles().await?
        };

        Ok(effective_roles
            .iter()
            .any(|r| r.grants.verify_privilege(object, privilege)))
    }

    #[async_backtrace::framed]
    async fn has_ownership(
        &self,
        object: &OwnershipObject,
        check_current_role_only: bool,
    ) -> Result<bool> {
        let role_mgr = RoleCacheManager::instance();
        let tenant = self.session_ctx.get_current_tenant();
        let owner_role_name = role_mgr
            .find_object_owner(&tenant, object)
            .await?
            .unwrap_or_else(|| BUILTIN_ROLE_ACCOUNT_ADMIN.to_string());

        let effective_roles = if check_current_role_only {
            if self
                .get_auth_role()
                .is_some_and(|r| r.expected_created_on.is_some())
            {
                self.ensure_current_role().await?;
            }
            if let Some(role) = self.get_current_role() {
                vec![role]
            } else {
                return Err(ErrorCode::InvalidRole(format!(
                    "Validate object {} ownership. Current role is None for current session.",
                    object
                )));
            }
        } else {
            self.get_all_effective_roles().await?
        };
        let exists = effective_roles.iter().any(|r| r.name == owner_role_name);
        return Ok(exists);
    }

    #[async_backtrace::framed]
    async fn validate_available_role(&self, role_name: &str) -> Result<RoleInfo> {
        let available_roles = self.get_all_available_roles().await?;
        let role = available_roles.iter().find(|r| r.name == role_name);
        match role {
            Some(role) => Ok(role.clone()),
            None => {
                let available_role_names = available_roles
                    .iter()
                    .map(|r| r.name.clone())
                    .collect::<Vec<_>>()
                    .join(",");
                let user_name = self
                    .get_current_user()
                    .map(|u| u.identity().display().to_string())
                    .unwrap_or_else(|_| "unknown".to_string());
                Err(ErrorCode::InvalidRole(format!(
                    "Invalid role {} for current session, user: {}, available: {}",
                    role_name, user_name, available_role_names,
                )))
            }
        }
    }

    #[async_backtrace::framed]
    async fn get_visibility_checker(
        &self,
        ignore_ownership: bool,
        object: Object,
    ) -> Result<Arc<GrantObjectVisibilityChecker>> {
        let roles = self.get_all_effective_roles().await?;

        if ignore_ownership || Self::is_account_admin(&roles) {
            return Ok(Arc::new(GrantObjectVisibilityChecker::new_from_grants(
                &self.get_current_user()?,
                &roles,
            )));
        }

        // Cache path: checkers that load ownerships and are requested repeatedly in a query.
        if let Some(shared) = self.session_ctx.get_query_context_shared() {
            let cell = match &object {
                Object::All => Some(&shared.visibility_checker_cache),
                Object::Sequence => Some(&shared.sequence_visibility_checker_cache),
                _ => None,
            };
            if let Some(cell) = cell {
                return cell
                    .get_or_try_init(|| async move {
                        let checker = self
                            .build_visibility_checker_with_roles(&roles, &object)
                            .await?;
                        Ok(Arc::new(checker))
                    })
                    .await
                    .cloned();
            }
        }

        // No query context shared available, or an uncached object: build directly.
        Ok(Arc::new(
            self.build_visibility_checker_with_roles(&roles, &object)
                .await?,
        ))
    }

    #[async_backtrace::framed]
    async fn get_db_table_grant_checker(&self) -> Result<GrantObjectVisibilityChecker> {
        let roles = self.get_all_effective_roles().await?;
        Ok(GrantObjectVisibilityChecker::new_from_grants(
            &self.get_current_user()?,
            &roles,
        ))
    }
}

impl<'a> SessionPrivilegeManagerImpl<'a> {
    /// All ownerships of the tenant, listed once in the current query.
    async fn list_ownerships(&self) -> Result<Arc<Vec<OwnershipInfo>>> {
        if let Some(shared) = self.session_ctx.get_query_context_shared() {
            return shared.list_ownerships().await;
        }
        let user_api = UserApiProvider::instance();
        let role_api = user_api.role_api(&self.session_ctx.get_current_tenant());
        let ownerships = role_api
            .list_ownerships()
            .await
            .map_err(meta_service_error)?;
        Ok(Arc::new(ownerships.into_iter().map(|o| o.data).collect()))
    }

    fn is_account_admin(roles: &[RoleInfo]) -> bool {
        roles
            .iter()
            .any(|role| role.name == BUILTIN_ROLE_ACCOUNT_ADMIN)
    }

    async fn build_visibility_checker_with_roles(
        &self,
        roles: &[RoleInfo],
        object: &Object,
    ) -> Result<GrantObjectVisibilityChecker> {
        let role_names: HashSet<&str> = roles.iter().map(|role| role.name.as_str()).collect();
        let owned = |o: &OwnershipInfo| role_names.contains(o.role.as_str());
        let ownership_infos: Vec<_> = match object.to_ownership_object() {
            Some(obj) => {
                let user_api = UserApiProvider::instance();
                let role_api = user_api.role_api(&self.session_ctx.get_current_tenant());
                let ownerships = role_api
                    .list_ownerships_by_owner_object(obj)
                    .await
                    .map_err(meta_service_error)?;
                ownerships.into_iter().filter(owned).collect()
            }
            None => {
                let ownerships = self.list_ownerships().await?;
                ownerships.iter().filter(|o| owned(o)).cloned().collect()
            }
        };

        Ok(GrantObjectVisibilityChecker::new(
            &self.get_current_user()?,
            roles,
            &ownership_infos,
        ))
    }
}
