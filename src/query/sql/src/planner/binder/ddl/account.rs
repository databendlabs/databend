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

use chrono::Utc;
use databend_common_ast::ast::AccountMgrLevel;
use databend_common_ast::ast::AccountMgrSource;
use databend_common_ast::ast::AlterUserStmt;
use databend_common_ast::ast::CreateUserStmt;
use databend_common_ast::ast::GrantObjectName;
use databend_common_ast::ast::GrantStmt;
use databend_common_ast::ast::PrincipalIdentity as AstPrincipalIdentity;
use databend_common_ast::ast::ProcedureIdentity as AstProcedureIdentity;
use databend_common_ast::ast::RevokeStmt;
use databend_common_ast::ast::ShowGranteesOfRoleStmt;
use databend_common_ast::ast::ShowObjectPrivilegesStmt;
use databend_common_ast::ast::ShowOptions;
use databend_common_ast::ast::UserOptionItem;
use databend_common_ast::ast::quote::QuotedString;
use databend_common_base::base::GlobalInstance;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_management::WorkloadMgr;
use databend_common_meta_api::RowAccessPolicyApi;
use databend_common_meta_api::data_mask_api::DatamaskApi;
use databend_common_meta_app::data_mask::DataMaskNameIdent;
use databend_common_meta_app::principal::AuthInfo;
use databend_common_meta_app::principal::GetProcedureReq;
use databend_common_meta_app::principal::GrantObject;
use databend_common_meta_app::principal::PrincipalIdentity;
use databend_common_meta_app::principal::ProcedureIdentity;
use databend_common_meta_app::principal::ProcedureNameIdent;
use databend_common_meta_app::principal::PublicKeyEntry;
use databend_common_meta_app::principal::UserIdentity;
use databend_common_meta_app::principal::UserOption;
use databend_common_meta_app::principal::UserPrivilegeSet;
use databend_common_meta_app::principal::UserPrivilegeType;
use databend_common_meta_app::principal::normalize_public_key;
use databend_common_meta_app::row_access_policy::RowAccessPolicyNameIdent;
use databend_common_meta_app::schema::is_materialized_view_engine;
use databend_common_users::UserApiProvider;
use databend_common_users::role_util::privilege_denied;
use databend_common_users::validate_public_key_pem;

use crate::BindContext;
use crate::Binder;
use crate::binder::show::get_show_options;
use crate::binder::util::illegal_ident_name;
use crate::meta_service_error;
use crate::planner::binder::ddl::procedure::generate_procedure_name_ident;
use crate::plans::AlterUserPlan;
use crate::plans::CreateUserPlan;
use crate::plans::GrantPrivilegePlan;
use crate::plans::GrantRolePlan;
use crate::plans::Plan;
use crate::plans::RevokePrivilegePlan;
use crate::plans::RevokeRolePlan;
use crate::plans::RewriteKind;

impl Binder {
    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_grant(
        &mut self,
        stmt: &GrantStmt,
    ) -> Result<Plan> {
        let GrantStmt { source, principal } = stmt;

        match source {
            AccountMgrSource::Role { role } => {
                let plan = GrantRolePlan {
                    principal: principal.clone().into(),
                    role: role.clone(),
                };
                Ok(Plan::GrantRole(Box::new(plan)))
            }
            AccountMgrSource::ALL { level } => {
                // ALL PRIVILEGES have different available privileges set on different grant objects
                // Now in this case all is always true.
                let grant_object = self.convert_to_grant_object(level).await?;
                let priv_types = grant_object.available_privileges(false);
                let plan: GrantPrivilegePlan = GrantPrivilegePlan {
                    principal: principal.clone().into(),
                    on: grant_object,
                    priv_types,
                };
                Ok(Plan::GrantPriv(Box::new(plan)))
            }
            AccountMgrSource::Privs { privileges, level } => {
                let grant_object = self.convert_to_grant_object(level).await?;
                let mut priv_types = UserPrivilegeSet::empty();
                for x in privileges {
                    priv_types.set_privilege(x.clone().into());
                }
                let plan = GrantPrivilegePlan {
                    principal: principal.clone().into(),
                    on: grant_object,
                    priv_types,
                };
                Ok(Plan::GrantPriv(Box::new(plan)))
            }
        }
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_revoke(
        &mut self,
        stmt: &RevokeStmt,
    ) -> Result<Plan> {
        let RevokeStmt { source, principal } = stmt;

        match source {
            AccountMgrSource::Role { role } => {
                let plan = RevokeRolePlan {
                    principal: principal.clone().into(),
                    role: role.clone(),
                };
                Ok(Plan::RevokeRole(Box::new(plan)))
            }
            AccountMgrSource::ALL { level } => {
                // ALL PRIVILEGES have different available privileges set on different grant objects
                // Now in this case all is always true.
                let grant_object = self.convert_to_revoke_grant_object(level).await?;
                // Note if old version `grant all on db.*/db.t to user`, the user will contain ownership privilege.
                // revoke all need to revoke it.
                let principal: PrincipalIdentity = principal.clone().into();
                let priv_types = match &principal {
                    PrincipalIdentity::User(_) => grant_object[0].available_privileges(true),
                    PrincipalIdentity::Role(_) => grant_object[0].available_privileges(false),
                };
                let plan = RevokePrivilegePlan {
                    principal,
                    on: grant_object,
                    priv_types,
                };
                Ok(Plan::RevokePriv(Box::new(plan)))
            }
            AccountMgrSource::Privs { privileges, level } => {
                let grant_object = self.convert_to_revoke_grant_object(level).await?;
                let mut priv_types = UserPrivilegeSet::empty();
                for x in privileges {
                    priv_types.set_privilege(x.clone().into());
                }
                let plan = RevokePrivilegePlan {
                    principal: principal.clone().into(),
                    on: grant_object,
                    priv_types,
                };
                Ok(Plan::RevokePriv(Box::new(plan)))
            }
        }
    }

    fn validate_grant_table_type(source: &AccountMgrLevel, table: &dyn Table) -> Result<()> {
        let explicit_mv = matches!(source, AccountMgrLevel::MaterializedView(..));
        let is_mv = is_materialized_view_engine(table.engine());
        if explicit_mv && !is_mv {
            return Err(ErrorCode::TableEngineNotSupported(format!(
                "'{}' is not a materialized view",
                table.name()
            )));
        }
        if !explicit_mv && is_mv {
            return Err(ErrorCode::TableEngineNotSupported(format!(
                "'{}' is a materialized view; use ON MATERIALIZED VIEW to grant or revoke privileges",
                table.name()
            )));
        }
        Ok(())
    }

    pub(in crate::planner::binder) async fn convert_to_grant_object(
        &self,
        source: &AccountMgrLevel,
    ) -> Result<GrantObject> {
        // TODO fetch real catalog
        let catalog_name = self.ctx.get_current_catalog();
        let tenant = self.ctx.get_tenant();
        let catalog = self.ctx.get_catalog(&catalog_name).await?;
        match source {
            AccountMgrLevel::Global => Ok(GrantObject::Global),
            AccountMgrLevel::Table(database_name, table_name)
            | AccountMgrLevel::MaterializedView(database_name, table_name) => {
                let database_name = database_name
                    .clone()
                    .unwrap_or_else(|| self.ctx.get_current_database());
                if self
                    .ctx
                    .is_temp_table(&catalog_name, &database_name, table_name)
                {
                    return Err(ErrorCode::StorageOther(format!(
                        "{}.{}.{} is a temporary table, cannot grant privileges on it",
                        catalog_name, database_name, table_name
                    )));
                }
                let db_id = catalog
                    .get_database(&tenant, &database_name)
                    .await?
                    .get_db_info()
                    .database_id
                    .db_id;
                let table = catalog
                    .get_table(&tenant, &database_name, table_name)
                    .await?;
                Self::validate_grant_table_type(source, table.as_ref())?;
                Ok(GrantObject::TableById(catalog_name, db_id, table.get_id()))
            }
            AccountMgrLevel::Database(database_name) => {
                let database_name = database_name
                    .clone()
                    .unwrap_or_else(|| self.ctx.get_current_database());
                let db_id = catalog
                    .get_database(&tenant, &database_name)
                    .await?
                    .get_db_info()
                    .database_id
                    .db_id;
                Ok(GrantObject::DatabaseById(catalog_name, db_id))
            }
            AccountMgrLevel::UDF(udf) => Ok(GrantObject::UDF(udf.clone())),
            AccountMgrLevel::Stage(stage) => Ok(GrantObject::Stage(stage.clone())),
            AccountMgrLevel::Warehouse(w) => Ok(GrantObject::Warehouse(w.clone())),
            AccountMgrLevel::Connection(c) => Ok(GrantObject::Connection(c.clone())),
            AccountMgrLevel::Integration(c) => {
                Ok(GrantObject::Integration(self.normalize_identifier(c).name))
            }
            AccountMgrLevel::Sequence(s) => Ok(GrantObject::Sequence(s.clone())),
            AccountMgrLevel::Procedure(p) => {
                let procedure_id = self.resolve_procedure_id(p).await?;
                Ok(GrantObject::Procedure(procedure_id))
            }
            AccountMgrLevel::MaskingPolicy(policy) => {
                let policy_id = self.resolve_masking_policy_id(policy).await?;
                Ok(GrantObject::MaskingPolicy(policy_id))
            }
            AccountMgrLevel::RowAccessPolicy(policy) => {
                let policy_id = self.resolve_row_access_policy_id(policy).await?;
                Ok(GrantObject::RowAccessPolicy(policy_id))
            }
        }
    }

    // Some old query version use GrantObject::Table store table name.
    // So revoke need compat the old version.
    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn convert_to_revoke_grant_object(
        &self,
        source: &AccountMgrLevel,
    ) -> Result<Vec<GrantObject>> {
        // TODO fetch real catalog
        let catalog_name = self.ctx.get_current_catalog();
        let tenant = self.ctx.get_tenant();
        let catalog = self.ctx.get_catalog(&catalog_name).await?;
        match source {
            AccountMgrLevel::Global => Ok(vec![GrantObject::Global]),
            AccountMgrLevel::Table(database_name, table_name)
            | AccountMgrLevel::MaterializedView(database_name, table_name) => {
                let database_name = database_name
                    .clone()
                    .unwrap_or_else(|| self.ctx.get_current_database());
                if self
                    .ctx
                    .is_temp_table(&catalog_name, &database_name, table_name)
                {
                    return Err(ErrorCode::StorageOther(format!(
                        "{}.{}.{} is a temporary table, cannot revoke privileges on it",
                        catalog_name, database_name, table_name
                    )));
                }
                let db_id = catalog
                    .get_database(&tenant, &database_name)
                    .await?
                    .get_db_info()
                    .database_id
                    .db_id;
                let table = catalog
                    .get_table(&tenant, &database_name, table_name)
                    .await?;
                Self::validate_grant_table_type(source, table.as_ref())?;
                Ok(vec![
                    GrantObject::TableById(catalog_name.clone(), db_id, table.get_id()),
                    GrantObject::Table(catalog_name.clone(), database_name, table_name.clone()),
                ])
            }
            AccountMgrLevel::Database(database_name) => {
                let database_name = database_name
                    .clone()
                    .unwrap_or_else(|| self.ctx.get_current_database());
                let db_id = catalog
                    .get_database(&tenant, &database_name)
                    .await?
                    .get_db_info()
                    .database_id
                    .db_id;
                Ok(vec![
                    GrantObject::DatabaseById(catalog_name.clone(), db_id),
                    GrantObject::Database(catalog_name.clone(), database_name),
                ])
            }
            AccountMgrLevel::UDF(udf) => Ok(vec![GrantObject::UDF(udf.clone())]),
            AccountMgrLevel::Stage(stage) => Ok(vec![GrantObject::Stage(stage.clone())]),
            AccountMgrLevel::Warehouse(w) => Ok(vec![GrantObject::Warehouse(w.clone())]),
            AccountMgrLevel::Connection(c) => Ok(vec![GrantObject::Connection(c.clone())]),
            AccountMgrLevel::Integration(c) => Ok(vec![GrantObject::Integration(
                self.normalize_identifier(c).name,
            )]),
            AccountMgrLevel::Sequence(s) => Ok(vec![GrantObject::Sequence(s.clone())]),
            AccountMgrLevel::Procedure(p) => {
                let procedure_id = self.resolve_procedure_id(p).await?;
                Ok(vec![GrantObject::Procedure(procedure_id)])
            }
            AccountMgrLevel::MaskingPolicy(policy) => {
                let policy_id = self.resolve_masking_policy_id(policy).await?;
                Ok(vec![GrantObject::MaskingPolicy(policy_id)])
            }
            AccountMgrLevel::RowAccessPolicy(policy) => {
                let policy_id = self.resolve_row_access_policy_id(policy).await?;
                Ok(vec![GrantObject::RowAccessPolicy(policy_id)])
            }
        }
    }

    async fn resolve_procedure_id(&self, identity: &AstProcedureIdentity) -> Result<u64> {
        let tenant = self.ctx.get_tenant();
        let normalized_ident = generate_procedure_name_ident(&tenant, identity)?;
        let legacy_ident =
            ProcedureNameIdent::new(&tenant, ProcedureIdentity::from(identity.clone()));
        let should_try_legacy = normalized_ident != legacy_ident;
        let procedure_api = UserApiProvider::instance().procedure_api(&tenant);

        let mut procedure = procedure_api
            .get_procedure(&GetProcedureReq {
                inner: normalized_ident,
            })
            .await
            .map_err(meta_service_error)?;

        if procedure.is_none() && should_try_legacy {
            procedure = procedure_api
                .get_procedure(&GetProcedureReq {
                    inner: legacy_ident,
                })
                .await
                .map_err(meta_service_error)?;
        }

        procedure
            .map(|p| p.id)
            .ok_or_else(|| ErrorCode::UnknownProcedure(format!("Unknown procedure {}", identity)))
    }

    async fn resolve_masking_policy_id(&self, policy: &str) -> Result<u64> {
        let meta_api = UserApiProvider::instance().get_meta_store_client();
        let ident = DataMaskNameIdent::new(self.ctx.get_tenant(), policy);
        if let Some(policy_id) = meta_api
            .get_data_mask_id(&ident)
            .await
            .map_err(meta_service_error)?
        {
            Ok(*policy_id.data)
        } else {
            Err(ErrorCode::UnknownDatamask(format!(
                "Unknown masking policy {}",
                policy
            )))
        }
    }

    async fn resolve_row_access_policy_id(&self, policy: &str) -> Result<u64> {
        let meta_api = UserApiProvider::instance().get_meta_store_client();
        let ident = RowAccessPolicyNameIdent::new(self.ctx.get_tenant(), policy.to_string());
        if let Some((policy_id, _)) = meta_api
            .get_row_access_policy(&ident)
            .await
            .map_err(meta_service_error)?
        {
            Ok(*policy_id.data)
        } else {
            Err(ErrorCode::UnknownRowAccessPolicy(format!(
                "Unknown row access policy {}",
                policy
            )))
        }
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_create_user(
        &mut self,
        stmt: &CreateUserStmt,
    ) -> Result<Plan> {
        let CreateUserStmt {
            create_option,
            user,
            auth_option,
            user_options,
        } = stmt;
        if illegal_ident_name(&user.username) {
            return Err(ErrorCode::IllegalUser(format!(
                "Illegal Username: Illegal user name [{}], not support username contain ' or \" \\b or \\f",
                user.username
            )));
        }
        let mut user_option = UserOption::default();
        for option in user_options {
            match option {
                UserOptionItem::AddPublicKey(_, _)
                | UserOptionItem::RemovePublicKeyByLabel(_)
                | UserOptionItem::RemovePublicKeyByFingerprint(_) => {
                    return Err(ErrorCode::BadArguments(
                        "ADD/REMOVE PUBLIC_KEY is not allowed in CREATE USER, use IDENTIFIED WITH key_pair BY '<pem>' instead",
                    ));
                }
                UserOptionItem::SetWorkloadGroup(name) => {
                    let workload_mgr = GlobalInstance::get::<Arc<WorkloadMgr>>();
                    let workload_group = workload_mgr.get_id_by_name(name).await?;
                    user_option.apply(&UserOptionItem::SetWorkloadGroup(workload_group));
                }
                _ => {
                    user_option.apply(option);
                }
            }
        }
        // Password policy only applies to password-based auth types.
        // None means no explicit auth type (inherits old type); key_pair users
        // are already blocked above, so None here is always a password change.
        let needs_password_policy = matches!(
            auth_option.auth_type,
            Some(databend_common_ast::ast::AuthType::Sha256Password)
                | Some(databend_common_ast::ast::AuthType::DoubleSha1Password)
                | None
        );
        if needs_password_policy {
            UserApiProvider::instance()
                .verify_password(
                    &self.ctx.get_tenant(),
                    &user_option,
                    auth_option,
                    None,
                    None,
                )
                .await?;
        }

        // Validate public key PEM for key_pair auth
        if let Some(databend_common_ast::ast::AuthType::KeyPair) = &auth_option.auth_type {
            if let Some(ref pem) = auth_option.password {
                validate_public_key_pem(pem)?;
            }
        }

        // if `must_change_password` is set, user need to change password first
        let need_change = user_option
            .must_change_password()
            .cloned()
            .unwrap_or_default();

        let plan = CreateUserPlan {
            create_option: create_option.clone().into(),
            user: user.clone().into(),
            auth_info: AuthInfo::create2(
                &auth_option.auth_type.clone().map(Into::into),
                &auth_option.password,
                need_change,
            )?,
            user_option,
            password_update_on: Some(Utc::now()),
        };
        Ok(Plan::CreateUser(Box::new(plan)))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_alter_user(
        &mut self,
        stmt: &AlterUserStmt,
    ) -> Result<Plan> {
        let AlterUserStmt {
            user,
            auth_option,
            user_options,
        } = stmt;

        let current_user = self.ctx.get_current_user()?.identity();
        let user_identity = if let Some(user) = user {
            UserIdentity::from(user.clone())
        } else {
            // None means current user
            current_user.clone()
        };

        // Altering another user requires ALTER on *.*. Check it before the target is read: the
        // rest of the binding validates the statement against the target's stored state.
        // Altering oneself is checked in `PrivilegeAccess`, which lets a user change their own
        // password without any privilege.
        if user_identity != current_user {
            if let Err(err) = self
                .ctx
                .validate_privilege(&GrantObject::Global, UserPrivilegeType::Alter, false)
                .await
            {
                if err.code() != ErrorCode::PERMISSION_DENIED {
                    return Err(err);
                }
                let roles_name = self
                    .ctx
                    .get_all_effective_roles()
                    .await?
                    .iter()
                    .map(|r| r.name.clone())
                    .collect::<Vec<_>>()
                    .join(",");
                return Err(privilege_denied(
                    &UserPrivilegeType::Alter,
                    &GrantObject::Global,
                    &current_user,
                    &roles_name,
                ));
            }
        }

        let user_api = UserApiProvider::instance();
        if user_api
            .get_configured_user(&user_identity.username)
            .is_some()
        {
            return Err(ErrorCode::IllegalUser(format!(
                "Can not alter built-in user `{}`",
                user_identity.username
            )));
        }

        let user_info = UserApiProvider::instance()
            .get_meta_user(&self.ctx.get_tenant(), user_identity)
            .await?;
        let seq = user_info.seq;
        let mut user_info = user_info.data;

        // TODO: Only user with OWNERSHIP privilege can change user options.
        let mut user_option = user_info.option.clone();
        let mut key_pair_changed = false;
        for option in user_options {
            if let UserOptionItem::SetWorkloadGroup(name) = &option {
                let workload_mgr = GlobalInstance::get::<Arc<WorkloadMgr>>();
                let workload_group = workload_mgr.get_id_by_name(name).await?;
                user_option.apply(&UserOptionItem::SetWorkloadGroup(workload_group));
            } else if let UserOptionItem::AddPublicKey(key_input, label) = &option {
                validate_public_key_pem(key_input)?;
                let max_keys = self.ctx.get_settings().get_max_public_keys_per_user()?;
                let current_count = user_info.auth_info.get_public_keys().len() as u64;
                if current_count >= max_keys {
                    return Err(ErrorCode::BadArguments(format!(
                        "cannot add public key: user already has {} keys (max: {})",
                        current_count, max_keys
                    )));
                }
                let label = label.as_deref().unwrap_or("").trim().to_string();
                if label.len() > 128 {
                    return Err(ErrorCode::BadArguments(
                        "public key label must be 128 characters or fewer",
                    ));
                }
                if !label.is_empty() {
                    let existing = user_info.auth_info.get_public_keys();
                    if existing.iter().any(|k| k.label == label) {
                        return Err(ErrorCode::BadArguments(format!(
                            "public key label '{}' already exists for this user",
                            label
                        )));
                    }
                }
                let entry = PublicKeyEntry {
                    key: normalize_public_key(key_input)?,
                    label,
                    created_at: Utc::now().timestamp(),
                };
                user_info.auth_info.add_public_key(entry)?;
                key_pair_changed = true;
            } else if let UserOptionItem::RemovePublicKeyByLabel(label) = &option {
                user_info.auth_info.remove_public_key_by_label(label)?;
                key_pair_changed = true;
            } else if let UserOptionItem::RemovePublicKeyByFingerprint(fp) = &option {
                user_info.auth_info.remove_public_key_by_fingerprint(fp)?;
                key_pair_changed = true;
            } else {
                user_option.apply(option);
            }
        }

        // If `must_change_password` is set, user need to change password first when login.
        let need_change = user_option
            .must_change_password()
            .cloned()
            .unwrap_or_default();

        // None means auth info is not changed.
        let new_auth_info = if let Some(auth_option) = &auth_option {
            // Guard for existing key-pair users:
            // - IDENTIFIED BY (no auth_type): inherits KeyPair, would rebuild single key
            // - IDENTIFIED WITH key_pair: would wipe all existing keys
            // Switching to another explicit auth type (e.g. double_sha1_password) is allowed.
            if matches!(user_info.auth_info, AuthInfo::KeyPair { .. }) {
                match &auth_option.auth_type {
                    None | Some(databend_common_ast::ast::AuthType::KeyPair) => {
                        return Err(ErrorCode::BadArguments(
                            "user already uses key-pair authentication, use ADD PUBLIC_KEY / REMOVE PUBLIC_KEY to manage keys, or switch to another auth type with IDENTIFIED WITH <auth_type>",
                        ));
                    }
                    _ => {}
                }
            }
            // Validate PEM when switching to key_pair auth
            if matches!(
                auth_option.auth_type,
                Some(databend_common_ast::ast::AuthType::KeyPair)
            ) {
                if let Some(ref pem) = auth_option.password {
                    validate_public_key_pem(pem)?;
                }
            }
            // If user is changing self password, always set `need_change` as false,
            // because after this operation, the password is changed.
            // And if user is changing other user's password,
            // set `need_change` same as `must_change_password` option.
            let need_change = if user.is_none() { false } else { need_change };
            let auth_info = user_info.auth_info.alter2(
                &auth_option.auth_type.clone().map(Into::into),
                &auth_option.password,
                need_change,
            )?;
            // Password policy only applies to password-based auth
            if let AuthInfo::Password { .. } = &auth_info {
                UserApiProvider::instance()
                    .verify_password(
                        &self.ctx.get_tenant(),
                        &user_option,
                        auth_option,
                        Some(&user_info),
                        Some(&auth_info),
                    )
                    .await?;
            }
            if user_info.auth_info == auth_info {
                None
            } else {
                Some(auth_info)
            }
        } else if need_change != user_info.auth_info.get_need_change() {
            // If password is not changed, set `need_change` same as `must_change_password` option.
            let new_auth_info = user_info.auth_info.create_with_need_change(need_change);
            Some(new_auth_info)
        } else {
            None
        };

        let default_role = user_options.iter().rev().find_map(|option| match option {
            UserOptionItem::DefaultRole(role) => Some(role.clone()),
            _ => None,
        });
        let change_auth = new_auth_info.is_some() || key_pair_changed;
        let change_user_option = user_option != user_info.option;
        let new_user_option = if change_user_option {
            Some(user_option)
        } else {
            None
        };

        user_info.update_auth_option(new_auth_info.clone(), new_user_option);
        user_info.update_user_time();
        user_info.update_auth_history(new_auth_info);

        let plan = AlterUserPlan {
            seq,
            user_info,
            change_auth,
            change_user_option,
            default_role,
        };

        Ok(Plan::AlterUser(Box::new(plan)))
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_show_account_grants(
        &mut self,
        bind_context: &mut BindContext,
        principal: &Option<AstPrincipalIdentity>,
        show_options: &Option<ShowOptions>,
    ) -> Result<Plan> {
        let query = if let Some(principal) = principal {
            match principal {
                AstPrincipalIdentity::User(user) => {
                    format!(
                        "SELECT * FROM show_grants('user', {})",
                        QuotedString(&user.username, '\'')
                    )
                }
                AstPrincipalIdentity::Role(role) => {
                    format!(
                        "SELECT * FROM show_grants('role', {})",
                        QuotedString(role, '\'')
                    )
                }
            }
        } else {
            let name = self.ctx.get_current_user()?.name;
            format!(
                "SELECT * FROM show_grants('user', {})",
                QuotedString(name, '\'')
            )
        };

        let (show_limit, limit_str) =
            get_show_options(show_options, Some("object_name".to_string()));
        let query = format!("{} {} {}", query, show_limit, limit_str,);

        self.bind_rewrite_to_query(bind_context, &query, RewriteKind::ShowGrants)
            .await
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_show_role_grantees(
        &mut self,
        bind_context: &mut BindContext,
        stmt: &ShowGranteesOfRoleStmt,
    ) -> Result<Plan> {
        let query = format!(
            "SELECT * FROM show_grants('role_grantee', {})",
            QuotedString(&stmt.name, '\'')
        );

        let (show_limit, limit_str) =
            get_show_options(&stmt.show_option, Some("grantee_name".to_string()));
        let query = format!("{} {} {}", query, show_limit, limit_str,);

        self.bind_rewrite_to_query(bind_context, &query, RewriteKind::ShowGrants)
            .await
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_show_object_privileges(
        &mut self,
        bind_context: &mut BindContext,
        stmt: &ShowObjectPrivilegesStmt,
    ) -> Result<Plan> {
        let ShowObjectPrivilegesStmt {
            object,
            show_option,
        } = stmt;

        let catalog = self.ctx.get_current_catalog();
        let query = match object {
            GrantObjectName::Database(db) => {
                format!(
                    "SELECT * FROM show_grants('database', {}, {})",
                    QuotedString(db, '\''),
                    QuotedString(&catalog, '\'')
                )
            }
            GrantObjectName::Table(db, tb) => {
                let db = if let Some(db) = db {
                    db.to_string()
                } else {
                    self.ctx.get_current_database()
                };
                format!(
                    "SELECT * FROM show_grants('table', {}, {}, {})",
                    QuotedString(tb, '\''),
                    QuotedString(&catalog, '\''),
                    QuotedString(&db, '\'')
                )
            }
            GrantObjectName::UDF(name) => {
                format!(
                    "SELECT * FROM show_grants('udf', {})",
                    QuotedString(name, '\'')
                )
            }
            GrantObjectName::Stage(name) => {
                format!(
                    "SELECT * FROM show_grants('stage', {})",
                    QuotedString(name, '\'')
                )
            }
            GrantObjectName::Warehouse(name) => {
                format!(
                    "SELECT * FROM show_grants('warehouse', {})",
                    QuotedString(name, '\'')
                )
            }
            GrantObjectName::Connection(name) => {
                format!(
                    "SELECT * FROM show_grants('connection', {})",
                    QuotedString(name, '\'')
                )
            }
            GrantObjectName::Sequence(name) => {
                format!(
                    "SELECT * FROM show_grants('sequence', {})",
                    QuotedString(name, '\'')
                )
            }
            GrantObjectName::Procedure(p) => {
                let procedure_id = self.resolve_procedure_id(p).await?;
                format!(
                    "SELECT * FROM show_grants('procedure', {})",
                    QuotedString(procedure_id.to_string(), '\'')
                )
            }
            GrantObjectName::MaskingPolicy(policy) => {
                let policy_id = self.resolve_masking_policy_id(policy).await?;
                format!(
                    "SELECT * FROM show_grants('masking_policy', {})",
                    QuotedString(policy_id.to_string(), '\'')
                )
            }
            GrantObjectName::RowAccessPolicy(policy) => {
                let policy_id = self.resolve_row_access_policy_id(policy).await?;
                format!(
                    "SELECT * FROM show_grants('row_access_policy', {})",
                    QuotedString(policy_id.to_string(), '\'')
                )
            }
        };

        let (show_limit, limit_str) = get_show_options(show_option, Some("name".to_string()));
        let query = format!("{} {} {}", query, show_limit, limit_str,);

        self.bind_rewrite_to_query(bind_context, &query, RewriteKind::ShowGrants)
            .await
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_show_roles(
        &mut self,
        bind_context: &mut BindContext,
        show_options: &Option<ShowOptions>,
    ) -> Result<Plan> {
        let (show_limit, limit_str) = get_show_options(show_options, None);
        let query = format!("SELECT * FROM show_roles() {} {}", show_limit, limit_str);
        self.bind_rewrite_to_query(bind_context, &query, RewriteKind::ShowRoles)
            .await
    }
}
