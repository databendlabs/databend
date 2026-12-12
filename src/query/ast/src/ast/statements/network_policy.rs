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

use databend_common_ast_visit_derive::write;
use derive_visitor::Drive;
use derive_visitor::DriveMut;

use crate::ast::CreateOption;
use crate::ast::FormatResult;
use crate::ast::SqlFormat;
use crate::ast::SqlWriter;
use crate::ast::format::impl_display_by_sql_format;
use crate::ast::quote::QuotedString;

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut)]
pub struct CreateNetworkPolicyStmt {
    pub create_option: CreateOption,
    pub name: String,
    pub allowed_ip_list: Vec<String>,
    pub blocked_ip_list: Option<Vec<String>>,
    pub comment: Option<String>,
}

impl SqlFormat for CreateNetworkPolicyStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "CREATE ")?;
        if let CreateOption::CreateOrReplace = self.create_option {
            write!(f, "OR REPLACE ")?;
        }
        write!(f, "NETWORK POLICY ")?;
        if let CreateOption::CreateIfNotExists = self.create_option {
            write!(f, "IF NOT EXISTS ")?;
        }
        write!(f, "{}", self.name)?;
        write!(f, " ALLOWED_IP_LIST = (")?;
        for (i, ip) in self.allowed_ip_list.iter().enumerate() {
            if i > 0 {
                write!(f, ",")?;
            }
            write!(f, "'{}'", ip)?;
        }
        write!(f, ")")?;
        if let Some(blocked_ip_list) = &self.blocked_ip_list {
            write!(f, " BLOCKED_IP_LIST = (")?;
            for (i, ip) in blocked_ip_list.iter().enumerate() {
                if i > 0 {
                    write!(f, ",")?;
                }
                write!(f, "'{}'", ip)?;
            }
            write!(f, ")")?;
        }
        if let Some(comment) = &self.comment {
            write!(f, " COMMENT = {}", QuotedString(comment, '\''))?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut)]
pub struct AlterNetworkPolicyStmt {
    pub if_exists: bool,
    pub name: String,
    pub allowed_ip_list: Option<Vec<String>>,
    pub blocked_ip_list: Option<Vec<String>>,
    pub comment: Option<String>,
}

impl SqlFormat for AlterNetworkPolicyStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "ALTER NETWORK POLICY ")?;
        if self.if_exists {
            write!(f, "IF EXISTS ")?;
        }
        write!(f, "{} SET ", self.name)?;

        if let Some(allowed_ip_list) = &self.allowed_ip_list {
            write!(f, " ALLOWED_IP_LIST = (")?;
            for (i, ip) in allowed_ip_list.iter().enumerate() {
                if i > 0 {
                    write!(f, ",")?;
                }
                write!(f, "'{}'", ip)?;
            }
            write!(f, ")")?;
        }
        if let Some(blocked_ip_list) = &self.blocked_ip_list {
            write!(f, " BLOCKED_IP_LIST = (")?;
            for (i, ip) in blocked_ip_list.iter().enumerate() {
                if i > 0 {
                    write!(f, ",")?;
                }
                write!(f, "'{}'", ip)?;
            }
            write!(f, ")")?;
        }
        if let Some(comment) = &self.comment {
            write!(f, " COMMENT = {}", QuotedString(comment, '\''))?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut)]
pub struct DropNetworkPolicyStmt {
    pub if_exists: bool,
    pub name: String,
}

impl SqlFormat for DropNetworkPolicyStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "DROP NETWORK POLICY ")?;
        if self.if_exists {
            write!(f, "IF EXISTS ")?;
        }
        write!(f, "{}", self.name)?;

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut)]
pub struct DescNetworkPolicyStmt {
    pub name: String,
}

impl SqlFormat for DescNetworkPolicyStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "DESCRIBE NETWORK POLICY {}", self.name)?;

        Ok(())
    }
}

impl_display_by_sql_format!(
    CreateNetworkPolicyStmt,
    AlterNetworkPolicyStmt,
    DropNetworkPolicyStmt,
    DescNetworkPolicyStmt,
);
