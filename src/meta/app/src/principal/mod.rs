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

//! Principal is a user or role that accesses an entity.

mod connection;
mod external_access;
pub use external_access::*;
mod file_format;
mod network_policy;
mod ownership_info;
mod password_policy;
mod principal_identity;
pub mod role_ident;
mod role_info;
mod stage_file_path;
pub mod udf_ident;
mod user_auth;
mod user_defined_file_format;
mod user_defined_function;
mod user_grant;
mod user_identity;
mod user_info;
mod user_privilege;
mod user_quota;
mod user_setting;
mod user_stage;

mod ownership_object;

mod auto_increment;

/// Built-in role name with full administrative privileges.
pub const BUILTIN_ROLE_ACCOUNT_ADMIN: &str = "account_admin";

/// Built-in role that every user inherits by default.
pub const BUILTIN_ROLE_PUBLIC: &str = "public";

pub mod client_session;
pub mod client_session_ident;
pub mod connection_ident;
pub mod network_policy_ident;
pub mod password_policy_ident;
pub mod procedure;
pub mod procedure_id_ident;
pub mod procedure_id_to_name;
pub mod procedure_identity;
pub mod procedure_name_ident;
pub mod stage_file_ident;
pub mod task;
pub mod task_ident;
pub mod task_message_ident;
pub mod tenant_ownership_object_ident;
pub mod tenant_user_ident;
pub mod user_defined_file_format_ident;
pub mod user_setting_ident;
pub mod user_stage_ident;
pub mod user_token;

pub use auto_increment::AutoIncrementKey;
pub use connection::*;
pub use file_format::*;
pub use network_policy::NetworkPolicy;
pub use network_policy_ident::NetworkPolicyIdent;
pub use ownership_info::OwnershipInfo;
pub use ownership_object::OwnershipObject;
pub use password_policy::PasswordPolicy;
pub use password_policy_ident::PasswordPolicyIdent;
pub use principal_identity::PrincipalIdentity;
pub use procedure::CreateProcedureReply;
pub use procedure::CreateProcedureReq;
pub use procedure::DropProcedureReply;
pub use procedure::DropProcedureReq;
pub use procedure::GetProcedureReply;
pub use procedure::GetProcedureReq;
pub use procedure::ListProcedureReq;
pub use procedure::ProcedureInfoFilter;
pub use procedure::ProcedureMeta;
pub use procedure::RenameProcedureReply;
pub use procedure::RenameProcedureReq;
pub use procedure_id_ident::ProcedureId;
pub use procedure_id_to_name::ProcedureIdToNameIdent;
pub use procedure_identity::ProcedureIdentity;
pub use procedure_name_ident::ProcedureNameIdent;
pub use role_ident::Resource;
pub use role_ident::RoleIdent;
pub use role_ident::RoleIdentRaw;
pub use role_info::RoleInfo;
pub use role_info::RoleInfoSerdeError;
pub use stage_file_ident::StageFileIdent;
pub use stage_file_path::StageFilePath;
pub use task::ScheduleOptions;
pub use task::ScheduleType;
pub use task::State;
pub use task::Status;
pub use task::Task;
pub use task::TaskMessage;
pub use task::TaskRun;
pub use task::TaskSql;
pub use task::WarehouseOptions;
pub use task_ident::TaskIdent;
pub use task_ident::TaskIdentRaw;
pub use tenant_ownership_object_ident::TenantOwnershipObjectIdent;
pub use tenant_user_ident::TenantUserIdent;
pub use udf_ident::UdfIdent;
pub use udf_ident::UdfIdentRaw;
pub use user_auth::AuthInfo;
pub use user_auth::AuthType;
pub use user_auth::PasswordHashMethod;
pub use user_auth::PublicKeyEntry;
pub use user_auth::normalize_public_key;
pub use user_auth::sha256_fingerprint;
pub use user_defined_file_format::UserDefinedFileFormat;
pub use user_defined_function::LambdaUDF;
pub use user_defined_function::ScalarUDF;
pub use user_defined_function::UDAFScript;
pub use user_defined_function::UDFDefinition;
pub use user_defined_function::UDFScript;
pub use user_defined_function::UDFServer;
pub use user_defined_function::UDTF;
pub use user_defined_function::UDTFServer;
pub use user_defined_function::UserDefinedFunction;
pub use user_defined_function::masked_headers_for_debug;
pub use user_grant::GrantEntry;
pub use user_grant::GrantObject;
pub use user_grant::SENSITIVE_SYSTEM_RESOURCE;
pub use user_grant::SYSTEM_TABLES_ALLOW_LIST;
pub use user_grant::UserGrantSet;
pub use user_identity::UserIdentity;
pub use user_info::UserInfo;
pub use user_info::UserOption;
pub use user_info::UserOptionFlag;
pub use user_privilege::UserPrivilegeSet;
pub use user_privilege::UserPrivilegeType;
pub use user_quota::UserQuota;
pub use user_setting::UserSetting;
pub use user_setting::UserSettingValue;
pub use user_setting_ident::SettingIdent;
pub use user_stage::*;
pub use user_stage_ident::StageIdent;
