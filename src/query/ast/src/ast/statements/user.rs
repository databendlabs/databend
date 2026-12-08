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

use databend_common_ast_visit_derive::Walk;
use databend_common_ast_visit_derive::WalkMut;
use databend_common_ast_visit_derive::write;
use derive_visitor::Drive;
use derive_visitor::DriveMut;

use crate::ast::AuthType;
use crate::ast::CreateOption;
use crate::ast::FormatResult;
use crate::ast::Identifier;
use crate::ast::PrincipalIdentity;
use crate::ast::ProcedureIdentity;
use crate::ast::ShowOptions;
use crate::ast::SqlFormat;
use crate::ast::SqlWriter;
use crate::ast::UserIdentity;
use crate::ast::UserPrivilegeType;
use crate::ast::format::impl_display_by_sql_format;
use crate::ast::quote::QuotedIdent;
use crate::ast::write_comma_separated_list;

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut)]
pub struct CreateUserStmt {
    pub create_option: CreateOption,
    pub user: UserIdentity,
    pub auth_option: AuthOption,
    pub user_options: Vec<UserOptionItem>,
}

impl SqlFormat for CreateUserStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "CREATE")?;
        if let CreateOption::CreateOrReplace = self.create_option {
            write!(f, " OR REPLACE")?;
        }
        write!(f, " USER")?;
        if let CreateOption::CreateIfNotExists = self.create_option {
            write!(f, " IF NOT EXISTS")?;
        }
        write!(f, " {} IDENTIFIED", self.user)?;
        write!(f, " {}", self.auth_option)?;
        if !self.user_options.is_empty() {
            write!(f, " WITH ")?;
            write_comma_separated_list(f, &self.user_options)?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Drive, DriveMut)]
pub struct AuthOption {
    pub auth_type: Option<AuthType>,
    pub password: Option<String>,
}

impl SqlFormat for AuthOption {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        if let Some(auth_type) = &self.auth_type {
            write!(f, "WITH {auth_type} ")?;
        }
        if let Some(password) = &self.password {
            write!(f, "BY '{password}'")?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut)]
pub struct AlterUserStmt {
    // None means current user
    pub user: Option<UserIdentity>,
    // None means no change to make
    pub auth_option: Option<AuthOption>,
    pub user_options: Vec<UserOptionItem>,
}

impl SqlFormat for AlterUserStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "ALTER USER")?;
        if let Some(user) = &self.user {
            write!(f, " {}", user)?;
        } else {
            write!(f, " USER()")?;
        }
        if let Some(auth_option) = &self.auth_option {
            write!(f, " IDENTIFIED {}", auth_option)?;
        }
        if !self.user_options.is_empty() {
            write!(f, " WITH ")?;
            write_comma_separated_list(f, &self.user_options)?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct GrantStmt {
    pub source: AccountMgrSource,
    pub principal: PrincipalIdentity,
}

impl SqlFormat for GrantStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "GRANT")?;
        write!(f, "{}", self.source)?;

        write!(f, " TO")?;
        write!(f, "{}", self.principal)
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct RevokeStmt {
    pub source: AccountMgrSource,
    pub principal: PrincipalIdentity,
}

impl SqlFormat for RevokeStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "REVOKE")?;
        write!(f, "{}", self.source)?;

        write!(f, " FROM")?;
        write!(f, "{}", self.principal)
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct ShowGranteesOfRoleStmt {
    pub name: String,
    pub show_option: Option<ShowOptions>,
}

impl SqlFormat for ShowGranteesOfRoleStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "SHOW GRANTS OF ROLE {}", self.name)?;

        if let Some(show_option) = &self.show_option {
            write!(f, " {show_option}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct ShowObjectPrivilegesStmt {
    pub object: GrantObjectName,
    pub show_option: Option<ShowOptions>,
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub enum GrantObjectName {
    Database(String),
    Table(Option<String>, String),
    UDF(String),
    Stage(String),
    Warehouse(String),
    Connection(String),
    Sequence(String),
    Procedure(ProcedureIdentity),
    MaskingPolicy(String),
    RowAccessPolicy(String),
}

impl SqlFormat for GrantObjectName {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            GrantObjectName::Database(database_name) => {
                write!(f, "DATABASE {database_name}")
            }
            GrantObjectName::Table(database_name, table_name) => {
                if let Some(database_name) = database_name {
                    write!(f, "TABLE {database_name}.{table_name}")
                } else {
                    write!(f, "TABLE {table_name}")
                }
            }
            GrantObjectName::UDF(udf) => write!(f, "UDF {udf}"),
            GrantObjectName::Stage(stage) => write!(f, "STAGE {stage}"),
            GrantObjectName::Warehouse(w) => write!(f, "WAREHOUSE {w}"),
            GrantObjectName::Connection(c) => write!(f, "CONNECTION {c}"),
            GrantObjectName::Sequence(s) => write!(f, "SEQUENCE {s}"),
            GrantObjectName::Procedure(p) => write!(f, "PROCEDURE {p}"),
            GrantObjectName::MaskingPolicy(policy) => write!(f, "MASKING POLICY {policy}"),
            GrantObjectName::RowAccessPolicy(policy) => write!(f, "ROW ACCESS POLICY {policy}"),
        }
    }
}

impl SqlFormat for ShowObjectPrivilegesStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "SHOW GRANTS ON {}", self.object)?;

        if let Some(show_option) = &self.show_option {
            write!(f, " {show_option}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub enum AccountMgrSource {
    Role {
        role: String,
    },
    Privs {
        privileges: Vec<UserPrivilegeType>,
        level: AccountMgrLevel,
    },
    ALL {
        level: AccountMgrLevel,
    },
}

impl SqlFormat for AccountMgrSource {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            AccountMgrSource::Role { role } => write!(f, " ROLE '{role}'")?,
            AccountMgrSource::Privs { privileges, level } => {
                if privileges.len() == 1
                    && privileges[0] == UserPrivilegeType::ApplyMaskingPolicy
                    && matches!(level, AccountMgrLevel::MaskingPolicy(_))
                    && let AccountMgrLevel::MaskingPolicy(policy) = level
                {
                    write!(f, " APPLY ON MASKING POLICY {policy}")?;
                    return Ok(());
                }
                if privileges.len() == 1
                    && privileges[0] == UserPrivilegeType::ApplyRowAccessPolicy
                    && matches!(level, AccountMgrLevel::RowAccessPolicy(_))
                    && let AccountMgrLevel::RowAccessPolicy(policy) = level
                {
                    write!(f, " APPLY ON ROW ACCESS POLICY {policy}")?;
                    return Ok(());
                }
                write!(f, " ")?;
                write_comma_separated_list(f, privileges)?;
                write!(f, " ON")?;
                write!(f, " {}", level)?;
            }
            AccountMgrSource::ALL { level, .. } => {
                write!(f, " ALL PRIVILEGES")?;
                write!(f, " ON")?;
                write!(f, " {}", level)?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub enum AccountMgrLevel {
    Integration(Identifier),
    Global,
    Database(Option<String>),
    Table(Option<String>, String),
    MaterializedView(Option<String>, String),
    UDF(String),
    Stage(String),
    Warehouse(String),
    Connection(String),
    Sequence(String),
    Procedure(ProcedureIdentity),
    MaskingPolicy(String),
    RowAccessPolicy(String),
}

impl SqlFormat for AccountMgrLevel {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            AccountMgrLevel::Global => write!(f, " *.*"),
            AccountMgrLevel::Database(database_name) => {
                if let Some(database_name) = database_name {
                    write!(f, " {database_name}.*")
                } else {
                    write!(f, " *")
                }
            }
            AccountMgrLevel::Table(database_name, table_name) => {
                if let Some(database_name) = database_name {
                    write!(f, " {database_name}.{table_name}")
                } else {
                    write!(f, " {table_name}")
                }
            }
            AccountMgrLevel::MaterializedView(database_name, view_name) => {
                write!(f, " MATERIALIZED VIEW ")?;
                if let Some(database_name) = database_name {
                    write!(f, "{}.", QuotedIdent(database_name, '"'))?;
                }
                write!(f, "{}", QuotedIdent(view_name, '"'))
            }
            AccountMgrLevel::UDF(udf) => write!(f, " UDF {udf}"),
            AccountMgrLevel::Stage(stage) => write!(f, " STAGE {stage}"),
            AccountMgrLevel::Warehouse(w) => write!(f, " WAREHOUSE {w}"),
            AccountMgrLevel::Connection(c) => write!(f, " CONNECTION {c}"),
            AccountMgrLevel::Integration(c) => write!(f, " INTEGRATION {c}"),
            AccountMgrLevel::Sequence(s) => write!(f, " SEQUENCE {s}"),
            AccountMgrLevel::Procedure(p) => write!(f, " PROCEDURE {p}"),
            AccountMgrLevel::MaskingPolicy(policy) => write!(f, " MASKING POLICY {policy}"),
            AccountMgrLevel::RowAccessPolicy(policy) => {
                write!(f, " ROW ACCESS POLICY {policy}")
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut)]
pub enum SecondaryRolesOption {
    None,
    All,
    SpecifyRole(Vec<String>),
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut)]
pub enum UserOptionItem {
    TenantSetting(bool),
    DefaultRole(String),
    DefaultWarehouse(String),
    Disabled(bool),
    SetNetworkPolicy(String),
    UnsetNetworkPolicy,
    SetPasswordPolicy(String),
    UnsetPasswordPolicy,
    MustChangePassword(bool),
    SetWorkloadGroup(String),
    UnsetWorkloadGroup,
    AddPublicKey(String, Option<String>), // (key, optional label)
    RemovePublicKeyByLabel(String),
    RemovePublicKeyByFingerprint(String),
}

impl SqlFormat for UserOptionItem {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            UserOptionItem::TenantSetting(true) => write!(f, "TENANTSETTING"),
            UserOptionItem::TenantSetting(false) => write!(f, "NOTENANTSETTING"),
            UserOptionItem::DefaultRole(v) => write!(f, "DEFAULT_ROLE = '{}'", v),
            UserOptionItem::DefaultWarehouse(v) => write!(f, "DEFAULT_WAREHOUSE = '{}'", v),
            UserOptionItem::SetNetworkPolicy(v) => write!(f, "SET NETWORK POLICY = '{}'", v),
            UserOptionItem::UnsetNetworkPolicy => write!(f, "UNSET NETWORK POLICY"),
            UserOptionItem::SetPasswordPolicy(v) => write!(f, "SET PASSWORD POLICY = '{}'", v),
            UserOptionItem::SetWorkloadGroup(v) => write!(f, "SET WORKLOAD GROUP = '{}'", v),
            UserOptionItem::UnsetWorkloadGroup => write!(f, "UNSET WORKLOAD GROUP"),
            UserOptionItem::UnsetPasswordPolicy => write!(f, "UNSET PASSWORD POLICY"),
            UserOptionItem::Disabled(v) => write!(f, "DISABLED = {}", v),
            UserOptionItem::MustChangePassword(v) => write!(f, "MUST_CHANGE_PASSWORD = {}", v),
            UserOptionItem::AddPublicKey(v, label) => match label {
                Some(l) => write!(f, "ADD PUBLIC_KEY = '{}' LABEL = '{}'", v, l),
                None => write!(f, "ADD PUBLIC_KEY = '{}'", v),
            },
            UserOptionItem::RemovePublicKeyByLabel(v) => {
                write!(f, "REMOVE PUBLIC_KEY LABEL = '{}'", v)
            }
            UserOptionItem::RemovePublicKeyByFingerprint(v) => {
                write!(f, "REMOVE PUBLIC_KEY FINGERPRINT = '{}'", v)
            }
        }
    }
}

impl_display_by_sql_format!(
    CreateUserStmt,
    AuthOption,
    AlterUserStmt,
    GrantStmt,
    RevokeStmt,
    ShowGranteesOfRoleStmt,
    GrantObjectName,
    ShowObjectPrivilegesStmt,
    AccountMgrSource,
    AccountMgrLevel,
    UserOptionItem,
);
