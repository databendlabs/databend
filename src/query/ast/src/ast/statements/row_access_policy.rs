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

use crate::ast::Expr;
use crate::ast::FormatResult;
use crate::ast::Identifier;
use crate::ast::SqlFormat;
use crate::ast::SqlWriter;
use crate::ast::TypeName;
use crate::ast::format::impl_display_by_sql_format;
use crate::ast::write_comma_separated_list;

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct RowAccessPolicyType {
    pub name: String,
    pub data_type: TypeName,
}

impl SqlFormat for RowAccessPolicyType {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "{} {}", self.name, self.data_type)
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct RowAccessPolicyDefinition {
    pub parameters: Vec<RowAccessPolicyType>,
    pub definition: Box<Expr>,
}

impl SqlFormat for RowAccessPolicyDefinition {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "(")?;
        write_comma_separated_list(f, &self.parameters)?;
        write!(f, ")")?;
        write!(f, " RETURNS BOOLEAN ->")?;
        write!(f, " {}", self.definition)
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct CreateRowAccessPolicyStmt {
    pub if_not_exists: bool,
    pub name: Identifier,
    pub description: Option<String>,
    pub definition: RowAccessPolicyDefinition,
}

// CREATE ROW ACCESS POLICY [ IF NOT EXISTS ] <name> AS
// ( <arg_name> <arg_type> [ , ... ] ) RETURNS BOOLEAN -> <body>
// [ COMMENT = '<string_literal>' ]
impl SqlFormat for CreateRowAccessPolicyStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "CREATE ROW ACCESS POLICY")?;
        if self.if_not_exists {
            write!(f, " IF NOT EXISTS")?;
        }
        write!(f, " {} AS {}", self.name, self.definition)?;
        if let Some(description) = &self.description {
            write!(f, " COMMENT = '{description}'")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut)]
pub struct DropRowAccessPolicyStmt {
    pub if_exists: bool,
    pub name: String,
}

impl SqlFormat for DropRowAccessPolicyStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "DROP ROW ACCESS POLICY ")?;
        if self.if_exists {
            write!(f, "IF EXISTS ")?;
        }
        write!(f, "{}", self.name)?;

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut)]
pub struct DescRowAccessPolicyStmt {
    pub name: String,
}

impl SqlFormat for DescRowAccessPolicyStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "DESCRIBE ROW ACCESS POLICY {}", self.name)?;

        Ok(())
    }
}

impl_display_by_sql_format!(
    RowAccessPolicyType,
    RowAccessPolicyDefinition,
    CreateRowAccessPolicyStmt,
    DropRowAccessPolicyStmt,
    DescRowAccessPolicyStmt,
);
