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

use std::fmt::Formatter;

use databend_common_ast_visit_derive::Walk;
use databend_common_ast_visit_derive::WalkMut;
use databend_common_ast_visit_derive::write;
use derive_visitor::Drive;
use derive_visitor::DriveMut;

use crate::ast::CreateOption;
use crate::ast::Expr;
use crate::ast::FormatResult;
use crate::ast::Identifier;
use crate::ast::SqlFormat;
use crate::ast::SqlWriter;
use crate::ast::TypeName;
use crate::ast::format::impl_display_by_sql_format;
use crate::ast::write_comma_separated_list;

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct ExecuteImmediateStmt {
    pub script: Expr,
}

impl SqlFormat for ExecuteImmediateStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "EXECUTE IMMEDIATE {}", self.script)?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct ProcedureType {
    pub name: Option<String>,
    pub data_type: TypeName,
}

impl SqlFormat for ProcedureType {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        if let Some(name) = &self.name {
            write!(f, "{} {}", name, self.data_type)
        } else {
            write!(f, "{}", self.data_type)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub enum ProcedureLanguage {
    SQL,
}

impl SqlFormat for ProcedureLanguage {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            ProcedureLanguage::SQL => write!(f, "LANGUAGE SQL "),
        }
    }
}

#[derive(Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct ProcedureIdentity {
    pub name: String,
    pub args_type: Vec<TypeName>,
}

impl std::fmt::Debug for ProcedureIdentity {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProcedureIdentity")
            .field("name", &self.name)
            .field(
                "args_type",
                &self
                    .args_type
                    .iter()
                    .map(|t| t.to_string())
                    .collect::<Vec<_>>()
                    .join(","),
            )
            .finish()
    }
}

impl SqlFormat for ProcedureIdentity {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "{}(", self.name)?;
        for (i, arg_type) in self.args_type.iter().enumerate() {
            if i > 0 {
                write!(f, ",")?;
            }
            write!(f, "{}", arg_type)?;
        }
        write!(f, ")")
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct CreateProcedureStmt {
    pub create_option: CreateOption,
    pub name: ProcedureIdentity,
    pub language: ProcedureLanguage,
    // TODO(eason): Now args is alwarys none, but maybe we also need to consider arg name?
    pub args: Option<Vec<ProcedureType>>,
    pub return_type: Vec<ProcedureType>,
    pub comment: Option<String>,
    pub script: String,
}

impl SqlFormat for CreateProcedureStmt {
    // CREATE [ OR REPLACE ] PROCEDURE <name> ()
    // RETURNS { <result_data_type> }[ NOT NULL ]
    // LANGUAGE SQL
    // [ COMMENT = '<string_literal>' ] AS <procedure_definition>
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "CREATE")?;
        if let CreateOption::CreateOrReplace = self.create_option {
            write!(f, " OR REPLACE")?;
        }
        write!(f, " PROCEDURE")?;
        if let CreateOption::CreateIfNotExists = self.create_option {
            write!(f, " IF NOT EXISTS")?;
        }
        write!(f, " {}", self.name.name)?;
        if let Some(args) = &self.args {
            if args.is_empty() {
                write!(f, "()")?;
            } else {
                write!(f, "(")?;
                write_comma_separated_list(f, args.clone())?;
                write!(f, ")")?;
            }
        } else {
            write!(f, "()")?;
        }
        if self.return_type.len() == 1 {
            if let Some(name) = &self.return_type[0].name {
                write!(
                    f,
                    " RETURNS TABLE({} {})",
                    name, self.return_type[0].data_type
                )?;
            } else {
                write!(f, " RETURNS {}", self.return_type[0].data_type)?;
            }
        } else {
            write!(f, " RETURNS TABLE(")?;
            write_comma_separated_list(f, self.return_type.clone())?;
            write!(f, ")")?;
        }

        write!(f, " {}", self.language)?;
        if let Some(comment) = &self.comment {
            write!(f, " COMMENT='{}'", comment)?;
        }
        write!(f, " AS $$\n{}\n$$", self.script)?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct DropProcedureStmt {
    pub if_exists: bool,
    pub name: ProcedureIdentity,
}

impl SqlFormat for DropProcedureStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "DROP PROCEDURE ")?;
        if self.if_exists {
            write!(f, "IF EXISTS ")?;
        }
        write!(f, "{}", self.name)?;

        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct DescProcedureStmt {
    pub name: ProcedureIdentity,
}

impl SqlFormat for DescProcedureStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "DESCRIBE PROCEDURE {}", self.name)?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct CallProcedureStmt {
    pub name: Identifier,
    pub args: Vec<Expr>,
}

impl SqlFormat for CallProcedureStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        let CallProcedureStmt { name, args } = self;
        write!(f, "CALL PROCEDURE {}(", name)?;
        write_comma_separated_list(f, args)?;
        write!(f, ")")?;
        Ok(())
    }
}

impl_display_by_sql_format!(
    ExecuteImmediateStmt,
    ProcedureType,
    ProcedureLanguage,
    ProcedureIdentity,
    CreateProcedureStmt,
    DropProcedureStmt,
    DescProcedureStmt,
    CallProcedureStmt,
);
