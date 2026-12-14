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

use crate::ast::CreateOption;
use crate::ast::FormatResult;
use crate::ast::Identifier;
use crate::ast::ShowLimit;
use crate::ast::SqlFormat;
use crate::ast::SqlWriter;
use crate::ast::TimeTravelPoint;
use crate::ast::format::impl_display_by_sql_format;
use crate::ast::quote::QuotedString;
use crate::ast::write_dot_separated_list;

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct CreateStreamStmt {
    pub create_option: CreateOption,
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub stream: Identifier,
    pub table_database: Option<Identifier>,
    pub table: Identifier,
    pub travel_point: Option<TimeTravelPoint>,
    pub append_only: bool,
    pub comment: Option<String>,
}

impl SqlFormat for CreateStreamStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "CREATE ")?;
        if let CreateOption::CreateOrReplace = self.create_option {
            write!(f, "OR REPLACE ")?;
        }
        write!(f, "STREAM ")?;
        if let CreateOption::CreateIfNotExists = self.create_option {
            write!(f, "IF NOT EXISTS ")?;
        }
        write_dot_separated_list(
            f,
            self.catalog
                .iter()
                .chain(self.database.iter())
                .chain(Some(&self.stream)),
        )?;
        write!(f, " ON TABLE ")?;
        write_dot_separated_list(f, self.table_database.iter().chain(Some(&self.table)))?;
        if let Some(travel_point) = &self.travel_point {
            write!(f, " AT {}", travel_point)?;
        }
        if !self.append_only {
            write!(f, " APPEND_ONLY = false")?;
        }
        if let Some(comment) = &self.comment {
            write!(f, " COMMENT = {}", QuotedString(comment, '\''))?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct DropStreamStmt {
    pub if_exists: bool,
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub stream: Identifier,
}

impl SqlFormat for DropStreamStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "DROP STREAM ")?;
        if self.if_exists {
            write!(f, "IF EXISTS ")?;
        }
        write_dot_separated_list(
            f,
            self.catalog
                .iter()
                .chain(self.database.iter())
                .chain(Some(&self.stream)),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct ShowStreamsStmt {
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub full: bool,
    pub limit: Option<ShowLimit>,
}

impl SqlFormat for ShowStreamsStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "SHOW ")?;
        if self.full {
            write!(f, "FULL ")?;
        }
        write!(f, "STREAMS")?;
        if let Some(database) = &self.database {
            write!(f, " FROM ")?;
            if let Some(catalog) = &self.catalog {
                write!(f, "{catalog}.",)?;
            }
            write!(f, "{database}")?;
        }
        if let Some(limit) = &self.limit {
            write!(f, " {limit}")?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct DescribeStreamStmt {
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub stream: Identifier,
}

impl SqlFormat for DescribeStreamStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "DESCRIBE STREAM ")?;
        write_dot_separated_list(
            f,
            self.catalog
                .iter()
                .chain(self.database.iter().chain(Some(&self.stream))),
        )
    }
}

impl_display_by_sql_format!(
    CreateStreamStmt,
    DropStreamStmt,
    ShowStreamsStmt,
    DescribeStreamStmt,
);
