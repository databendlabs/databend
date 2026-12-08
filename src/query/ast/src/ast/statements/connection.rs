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

use std::collections::BTreeMap;

use databend_common_ast_visit_derive::Walk;
use databend_common_ast_visit_derive::WalkMut;
use databend_common_ast_visit_derive::write;
use derive_visitor::Drive;
use derive_visitor::DriveMut;

use crate::ast::CreateOption;
use crate::ast::FormatResult;
use crate::ast::Identifier;
use crate::ast::SqlFormat;
use crate::ast::SqlWriter;
use crate::ast::format::impl_display_by_sql_format;

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut)]
pub struct CreateConnectionStmt {
    pub name: Identifier,
    pub storage_type: String,
    pub storage_params: BTreeMap<String, String>,
    pub create_option: CreateOption,
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub struct DropConnectionStmt {
    pub if_exists: bool,
    pub name: Identifier,
}

impl SqlFormat for DropConnectionStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "DROP CONNECTION ")?;
        if self.if_exists {
            write!(f, "IF EXISTS ")?;
        }
        write!(f, "{} ", self.name)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub struct DescribeConnectionStmt {
    pub name: Identifier,
}

impl SqlFormat for CreateConnectionStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "CREATE")?;
        if let CreateOption::CreateOrReplace = self.create_option {
            write!(f, " OR REPLACE")?;
        }
        write!(f, " CONNECTION ")?;
        if let CreateOption::CreateIfNotExists = self.create_option {
            write!(f, "IF NOT EXISTS ")?;
        }
        write!(f, "{} ", self.name)?;
        write!(f, "STORAGE_TYPE = '{}'", self.storage_type)?;
        for (k, v) in &self.storage_params {
            write!(f, " {k} = '{v}'")?;
        }
        Ok(())
    }
}

impl SqlFormat for DescribeConnectionStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "DESCRIBE CONNECTION {} ", self.name)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub struct ShowCreateConnectionStmt {
    pub name: Identifier,
}

impl SqlFormat for ShowCreateConnectionStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "SHOW CREATE CONNECTION {}", self.name)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut)]
pub struct ShowConnectionsStmt {}

impl SqlFormat for ShowConnectionsStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "SHOW CONNECTIONS")
    }
}

impl_display_by_sql_format!(
    DropConnectionStmt,
    CreateConnectionStmt,
    DescribeConnectionStmt,
    ShowCreateConnectionStmt,
    ShowConnectionsStmt,
);
