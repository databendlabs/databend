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

use core::net::Ipv4Addr;

use chrono::DateTime;
use chrono::Utc;
use cidr::Ipv4Cidr;
use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_management::UserApi;
use databend_common_management::UserUpdateError;
use databend_common_management::errors::meta_service_error;
use databend_common_meta_app::principal::AuthInfo;
use databend_common_meta_app::principal::GrantObject;
use databend_common_meta_app::principal::StageInfo;
use databend_common_meta_app::principal::UserIdentity;
use databend_common_meta_app::principal::UserInfo;
use databend_common_meta_app::principal::UserPrivilegeSet;
use databend_common_meta_app::schema::CreateOption;
use databend_common_meta_app::tenant::Tenant;
use databend_meta_client::types::SeqV;

use crate::BUILTIN_ROLE_ACCOUNT_ADMIN;
use crate::UserApiProvider;

fn unknown_user(user: &UserIdentity) -> ErrorCode {
    ErrorCode::UnknownUser(format!("User {} does not exist.", user.display()))
}

impl UserApiProvider {
    // Get one user from by tenant.
    #[async_backtrace::framed]
    pub async fn get_user(&self, tenant: &Tenant, user: UserIdentity) -> Result<UserInfo> {
        match self.configured_user_info(&user) {
            Some(user_info) => Ok(user_info),
            None => Ok(self.get_meta_user(tenant, user).await?.data),
        }
    }

    fn configured_user_info(&self, user: &UserIdentity) -> Option<UserInfo> {
        self.get_configured_user(&user.username).map(|auth_info| {
            let mut user_info = UserInfo::new(&user.username, "%", auth_info.clone());
            user_info.grants.grant_privileges(
                &GrantObject::Global,
                UserPrivilegeSet::available_privileges_on_global(),
            );
            // Grant admin role to all configured users.
            user_info
                .grants
                .grant_role(BUILTIN_ROLE_ACCOUNT_ADMIN.to_string());
            user_info
                .option
                .set_default_role(Some(BUILTIN_ROLE_ACCOUNT_ADMIN.to_string()));
            user_info.option.set_all_flag();
            user_info
        })
    }

    pub async fn get_meta_user(
        &self,
        tenant: &Tenant,
        user: UserIdentity,
    ) -> Result<SeqV<UserInfo>> {
        let client = self.user_api(tenant);
        client
            .get_user(&user)
            .await
            .map_err(meta_service_error)?
            .ok_or_else(|| unknown_user(&user))
    }

    // Get one user and check client ip if has network policy.
    #[async_backtrace::framed]
    pub async fn get_user_with_client_ip(
        &self,
        tenant: &Tenant,
        user: UserIdentity,
        client_ip: Option<&str>,
    ) -> Result<UserInfo> {
        let user_info = self.get_user(tenant, user).await?;
        self.check_login(tenant, user_info, client_ip).await
    }

    /// Like `get_user_with_client_ip`, for a login that writes nothing back from the user it
    /// gets: the user comes from `get_auth_user`, and may lag a change by the watch delay.
    #[async_backtrace::framed]
    pub async fn get_login_user_with_client_ip(
        &self,
        tenant: &Tenant,
        user: UserIdentity,
        client_ip: Option<&str>,
    ) -> Result<UserInfo> {
        let user_info = self.get_auth_user(tenant, user).await?;
        self.check_login(tenant, user_info, client_ip).await
    }

    /// Reads the user for login. The user may come from the watched copy (`user` in
    /// `cache.meta_service_caches`) and lag a change by the watch delay. A user with a password
    /// policy is read from meta-service so that its login failures are all counted.
    #[async_backtrace::framed]
    pub async fn get_auth_user(&self, tenant: &Tenant, user: UserIdentity) -> Result<UserInfo> {
        match self.configured_user_info(&user) {
            Some(user_info) => Ok(user_info),
            None => self.get_auth_meta_user(tenant, user).await,
        }
    }

    /// A user of meta-service, for `get_auth_user`: from the watched copy if the users of the
    /// tenant are watched. A user with a password policy is read from meta-service then, so that
    /// its login failures are all counted.
    async fn get_auth_meta_user(&self, tenant: &Tenant, user: UserIdentity) -> Result<UserInfo> {
        let user_info = self
            .user_api(tenant)
            .get_watched_user(&user)
            .await
            .map_err(meta_service_error)?
            .ok_or_else(|| unknown_user(&user))?
            .data;
        if self.watches_users(tenant) && user_info.option.password_policy().is_some() {
            return Ok(self.get_meta_user(tenant, user).await?.data);
        }
        Ok(user_info)
    }

    async fn check_login(
        &self,
        tenant: &Tenant,
        user_info: UserInfo,
        client_ip: Option<&str>,
    ) -> Result<UserInfo> {
        Self::check_user_enabled(&user_info)?;

        if let Some(name) = user_info.option.network_policy() {
            self.enforce_network_policy(tenant, name, client_ip).await?;
        }
        Ok(user_info)
    }

    /// Fails if the user is disabled: on login, and before each query of a connection that
    /// authenticated before the user was disabled.
    pub fn check_user_enabled(user_info: &UserInfo) -> Result<()> {
        if user_info.option.disabled() == Some(&true) {
            return Err(ErrorCode::AuthenticateFailure(format!(
                "AuthenticateFailure: user {} is disabled. Not allowed to login",
                user_info.name
            )));
        }
        Ok(())
    }

    pub async fn enforce_network_policy(
        &self,
        tenant: &Tenant,
        policy: &str,
        client_ip: Option<&str>,
    ) -> Result<()> {
        let ip_addr: Ipv4Addr = match client_ip {
            Some(client_ip) => client_ip.parse()?,
            None => {
                return Err(ErrorCode::AuthenticateFailure("Unknown client ip"));
            }
        };

        let whitelist = &GlobalConfig::instance()
            .query
            .common
            .network_policy_whitelist;
        for whitelist_ip in whitelist {
            let cidr: Ipv4Cidr = whitelist_ip.parse()?;
            if cidr.contains(&ip_addr) {
                return Ok(());
            }
        }

        let network_policy = self.get_network_policy(tenant, policy).await?;
        for blocked_ip in network_policy.blocked_ip_list {
            let blocked_cidr: Ipv4Cidr = blocked_ip.parse()?;
            if blocked_cidr.contains(&ip_addr) {
                return Err(ErrorCode::AuthenticateFailure(format!(
                    "client ip `{}` is blocked",
                    ip_addr
                )));
            }
        }
        let mut allow = false;
        for allowed_ip in network_policy.allowed_ip_list {
            let allowed_cidr: Ipv4Cidr = allowed_ip.parse()?;
            if allowed_cidr.contains(&ip_addr) {
                allow = true;
                break;
            }
        }
        if !allow {
            return Err(ErrorCode::AuthenticateFailure(format!(
                "client ip `{}` is not allowed to login",
                ip_addr
            )));
        }

        Ok(())
    }

    // Get the tenant all users list.
    #[async_backtrace::framed]
    pub async fn get_users(&self, tenant: &Tenant) -> Result<Vec<UserInfo>> {
        let client = self.user_api(tenant);
        let seq_users_info = client
            .get_users()
            .await
            .map_err(|e| meta_service_error(e).add_message_back("(while get users)."))?;

        let res = seq_users_info.into_iter().map(|s| s.data).collect();
        Ok(res)
    }

    /// Read the tenant's persisted rollout setting, not a session or watched snapshot.
    pub async fn user_stage_instance_id_enabled(&self, tenant: &Tenant) -> Result<bool> {
        match self
            .setting_api(tenant)
            .get_setting("enable_stage_instance_id")
            .await?
        {
            // Higher rollout levels must keep user-stage IDs enabled.
            Some(setting) => Ok(setting.data.value.as_u64()? >= 1),
            None => Ok(false),
        }
    }

    async fn validate_new_user_info(&self, tenant: &Tenant, user_info: &UserInfo) -> Result<()> {
        // The user name is the directory of the user stage `@~` under the storage root.
        if !StageInfo::is_valid_prefix_name(&user_info.name) {
            return Err(ErrorCode::IllegalUser(format!(
                "Illegal Username: Illegal user name [{}], user name must not be empty, '.' or '..', and must not contain '/'",
                user_info.name
            )));
        }
        self.validate_key_pair_keys(&user_info.name, &user_info.auth_info)?;
        if let Some(name) = user_info.option.network_policy() {
            if self.get_network_policy(tenant, name).await.is_err() {
                return Err(ErrorCode::UnknownNetworkPolicy(format!(
                    "network policy `{}` is not exist",
                    name
                )));
            }
        }
        if let Some(name) = user_info.option.password_policy() {
            if self.get_password_policy(tenant, name).await.is_err() {
                return Err(ErrorCode::UnknownPasswordPolicy(format!(
                    "password policy `{}` is not exist",
                    name
                )));
            }
        }
        if self.get_configured_user(&user_info.name).is_some() {
            return Err(ErrorCode::UserAlreadyExists(format!(
                "Same name with configured user `{}`",
                user_info.name
            )));
        }
        Ok(())
    }

    async fn allocate_user_stage_id(&self, tenant: &Tenant) -> Result<Option<u64>> {
        if self.user_stage_instance_id_enabled(tenant).await? {
            Ok(Some(self.allocate_stage_id().await?))
        } else {
            Ok(None)
        }
    }

    /// Add a user, returning the previous account if its stage prefix was retired.
    #[async_backtrace::framed]
    pub async fn create_user(
        &self,
        tenant: &Tenant,
        mut user_info: UserInfo,
        create_option: &CreateOption,
    ) -> Result<Option<UserInfo>> {
        self.validate_new_user_info(tenant, &user_info).await?;
        user_info.stage_id = self.allocate_user_stage_id(tenant).await?;
        let stage_id = user_info.stage_id;
        let identity = user_info.identity();
        let res = self
            .user_api(tenant)
            .create_user(user_info, create_option.is_overriding())
            .await
            .map_err(meta_service_error)?;

        match (res, create_option) {
            (Ok(prev), _) => Ok(prev.filter(|prev| prev.stage_id != stage_id)),
            (Err(_), CreateOption::CreateIfNotExists) => Ok(None),
            (Err(_), _) => Err(ErrorCode::UserAlreadyExists(format!(
                "User {} already exists.",
                identity.display()
            ))),
        }
    }

    /// Upsert account metadata without changing the stage of an existing user.
    #[async_backtrace::framed]
    pub async fn upsert_user_preserving_stage(
        &self,
        tenant: &Tenant,
        mut user_info: UserInfo,
    ) -> Result<()> {
        const MAX_ATTEMPTS: usize = 8;

        self.validate_new_user_info(tenant, &user_info).await?;
        let identity = user_info.identity();
        let client = self.user_api(tenant);
        let created_on = user_info.created_on;
        for _ in 0..MAX_ATTEMPTS {
            let seq = match client
                .get_user(&identity)
                .await
                .map_err(meta_service_error)?
            {
                Some(current) => {
                    user_info.stage_id = current.data.stage_id;
                    user_info.created_on = current.data.created_on;
                    current.seq
                }
                None => {
                    user_info.stage_id = self.allocate_user_stage_id(tenant).await?;
                    user_info.created_on = created_on;
                    0
                }
            };
            // Re-read on conflict so we never attach a retired stage after DROP or replacement.
            if client
                .upsert_user_info(&user_info, seq)
                .await
                .map_err(meta_service_error)?
                .is_ok()
            {
                return Ok(());
            }
        }
        Err(ErrorCode::UnresolvableConflict(format!(
            "User {} changed while updating it",
            identity.display()
        )))
    }

    #[async_backtrace::framed]
    pub async fn grant_privileges_to_user(
        &self,
        tenant: &Tenant,
        user: UserIdentity,
        object: GrantObject,
        privileges: UserPrivilegeSet,
    ) -> Result<u64> {
        if self.get_configured_user(&user.username).is_some() {
            return Err(ErrorCode::UserAlreadyExists(format!(
                "Cannot grant privileges to built-in user `{}`",
                user.username
            )));
        }

        // Because of https://github.com/databendlabs/databend/pull/18400
        // We can allow grant connection|seq to user in 2026.07
        if matches!(
            object,
            GrantObject::Warehouse(_)
                | GrantObject::Integration(_)
                | GrantObject::Connection(_)
                | GrantObject::Sequence(_)
                | GrantObject::Procedure(_)
                | GrantObject::MaskingPolicy(_)
                | GrantObject::RowAccessPolicy(_)
        ) {
            return Err(ErrorCode::IllegalUser(format!(
                "Cannot grant Warehouse|Connection|Sequence|Procedure|MaskingPolicy|RowAccessPolicy privileges to user `{}`",
                user.username
            )));
        }
        let client = self.user_api(tenant);
        Ok(client
            .update_user_with(&user, |ui: &mut UserInfo| {
                ui.update_user_time();
                ui.grants.grant_privileges(&object, privileges)
            })
            .await
            .map_err(|e| meta_service_error(e).add_message_back("(while set user privileges)"))??)
    }

    #[async_backtrace::framed]
    pub async fn revoke_privileges_from_user(
        &self,
        tenant: &Tenant,
        user: UserIdentity,
        object: GrantObject,
        privileges: UserPrivilegeSet,
    ) -> Result<u64> {
        if self.get_configured_user(&user.username).is_some() {
            return Err(ErrorCode::UserAlreadyExists(format!(
                "Cannot revoke privileges from built-in user `{}`",
                user.username
            )));
        }
        if let GrantObject::Warehouse(_) = object {
            return Err(ErrorCode::IllegalUser(format!(
                "Cannot revoke warehouse privileges to user `{}`",
                user.username
            )));
        }
        let client = self.user_api(tenant);
        Ok(client
            .update_user_with(&user, |ui: &mut UserInfo| {
                ui.update_user_time();
                ui.grants.revoke_privileges(&object, privileges)
            })
            .await
            .map_err(|e| {
                meta_service_error(e).add_message_back("(while revoke user privileges)")
            })??)
    }

    #[async_backtrace::framed]
    pub async fn grant_role_to_user(
        &self,
        tenant: &Tenant,
        user: UserIdentity,
        grant_role: String,
    ) -> Result<u64> {
        if self.get_configured_user(&user.username).is_some() {
            return Err(ErrorCode::UserAlreadyExists(format!(
                "Cannot grant role to built-in user `{}`",
                user.username
            )));
        }
        let client = self.user_api(tenant);
        Ok(client
            .update_user_with(&user, |ui: &mut UserInfo| {
                ui.update_user_time();
                ui.grants.grant_role(grant_role.clone())
            })
            .await
            .map_err(|e| meta_service_error(e).add_message_back("(while grant role to user)"))??)
    }

    #[async_backtrace::framed]
    pub async fn revoke_role_from_user(
        &self,
        tenant: &Tenant,
        user: UserIdentity,
        revoke_role: String,
    ) -> Result<u64> {
        if self.get_configured_user(&user.username).is_some() {
            return Err(ErrorCode::UserAlreadyExists(format!(
                "Cannot revoke role from built-in user `{}`",
                user.username
            )));
        }
        let client = self.user_api(tenant);
        Ok(client
            .update_user_with(&user, |ui: &mut UserInfo| {
                ui.update_user_time();
                ui.grants.revoke_role(&revoke_role)
            })
            .await
            .map_err(|e| {
                meta_service_error(e).add_message_back("(while revoke role from user)")
            })??)
    }

    // Drop a user by name and hostname and return the removed record, if any.
    #[async_backtrace::framed]
    pub async fn drop_user(
        &self,
        tenant: &Tenant,
        user: UserIdentity,
        if_exists: bool,
    ) -> Result<Option<UserInfo>> {
        if self.get_configured_user(&user.username).is_some() {
            return Err(ErrorCode::UserAlreadyExists(format!(
                "Built-in user `{}` cannot be dropped",
                user.username
            )));
        }
        let client = self.user_api(tenant);
        let dropped = client.drop_user(&user).await.map_err(meta_service_error)?;

        match dropped {
            Ok(retired) => Ok(Some(retired)),
            Err(_) if if_exists => Ok(None),
            Err(_) => Err(unknown_user(&user)),
        }
    }

    #[async_backtrace::framed]
    pub async fn alter_user(&self, tenant: &Tenant, user_info: &UserInfo, seq: u64) -> Result<u64> {
        self.validate_key_pair_keys(&user_info.name, &user_info.auth_info)?;
        let user_option = &user_info.option;
        if let Some(name) = user_option.network_policy() {
            if self.get_network_policy(tenant, name).await.is_err() {
                return Err(ErrorCode::UnknownNetworkPolicy(format!(
                    "network policy `{}` is not exist",
                    name
                )));
            }
        }
        if let Some(name) = user_option.password_policy() {
            if self.get_password_policy(tenant, name).await.is_err() {
                return Err(ErrorCode::UnknownPasswordPolicy(format!(
                    "password policy `{}` is not exist",
                    name
                )));
            }
        }

        let client = self.user_api(tenant);
        Ok(client
            .upsert_user_info(user_info, seq)
            .await
            .map_err(|e| meta_service_error(e).add_message_back("(while alter user)."))??)
    }

    /// Validate all public keys in a KeyPair auth info are parseable.
    /// Also rejects key-pair auth for the root user.
    /// This is the persistence-level guard: no invalid key can be stored.
    fn validate_key_pair_keys(&self, username: &str, auth_info: &AuthInfo) -> Result<()> {
        if let AuthInfo::KeyPair { public_keys } = auth_info {
            if username == "root" {
                return Err(ErrorCode::InvalidArgument(
                    "key-pair authentication is not supported for the root user",
                ));
            }
            for entry in public_keys {
                crate::validate_public_key_pem(&entry.key)
                    .map_err(|e| ErrorCode::InvalidArgument(e.message()))?;
            }
        }
        Ok(())
    }

    // Update a user's default role after the caller has checked its grants.
    #[async_backtrace::framed]
    pub async fn update_user_default_role(
        &self,
        tenant: &Tenant,
        user: UserIdentity,
        default_role: Option<String>,
    ) -> Result<u64> {
        self.update_user_once(tenant, user, |ui| {
            ui.option.set_default_role(default_role);
            ui.update_user_time();
        })
        .await
        .map_err(|e| e.add_message_back("(while alter user)."))
    }

    // Do not replay decisions based on an earlier authorization or login check.
    async fn update_user_once(
        &self,
        tenant: &Tenant,
        user: UserIdentity,
        f: impl FnOnce(&mut UserInfo) + Send,
    ) -> Result<u64> {
        let mut current = self.get_meta_user(tenant, user).await?;
        f(&mut current.data);
        Ok(self
            .user_api(tenant)
            .upsert_user_info(&current.data, current.seq)
            .await
            .map_err(meta_service_error)??)
    }

    #[async_backtrace::framed]
    pub async fn update_user_login_result(
        &self,
        tenant: Tenant,
        user: UserIdentity,
        authed: bool,
        user_info: &UserInfo,
    ) -> Result<()> {
        if self.get_configured_user(&user.username).is_some()
            || user_info.option.password_policy().is_none()
        {
            return Ok(());
        }

        self.user_api(&tenant)
            .try_update_user_with(&user, |current| {
                // The password check cannot be replayed on another account or after
                // a change to the credentials or login policy used by the caller.
                if current.stage_id != user_info.stage_id
                    || current.created_on != user_info.created_on
                    || current.auth_info != user_info.auth_info
                    || current.password_update_on != user_info.password_update_on
                    || current.option.password_policy() != user_info.option.password_policy()
                    || current.option.network_policy() != user_info.option.network_policy()
                    || current.option.disabled() != user_info.option.disabled()
                    || (authed && current.lockout_time.is_some_and(|until| until > Utc::now()))
                {
                    return Err(UserUpdateError::Conflict(user.clone()));
                }
                if authed {
                    if current.password_fails.is_empty() && current.lockout_time.is_none() {
                        return Ok(false);
                    }
                    current.clear_login_fail_history();
                } else {
                    current.update_login_fail_history();
                }
                Ok(true)
            })
            .await
            .map_err(meta_service_error)
            .and_then(|result| result.map_err(ErrorCode::from))
            .map_err(|e| e.add_message_back("(while update user login result)."))?;
        Ok(())
    }

    #[async_backtrace::framed]
    pub async fn update_user_lockout_time(
        &self,
        tenant: &Tenant,
        user: UserIdentity,
        lockout_time: DateTime<Utc>,
    ) -> Result<()> {
        if self.get_configured_user(&user.username).is_some() {
            return Ok(());
        }
        self.update_user_once(tenant, user, |ui| {
            ui.update_lockout_time(lockout_time);
        })
        .await
        .map_err(|e| e.add_message_back("(while update user lockout time)."))?;
        Ok(())
    }
}
