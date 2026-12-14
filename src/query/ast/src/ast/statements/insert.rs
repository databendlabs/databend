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
use crate::ast::FileFormatOptions;
use crate::ast::FormatResult;
use crate::ast::Hint;
use crate::ast::Identifier;
use crate::ast::Query;
use crate::ast::SqlFormat;
use crate::ast::SqlWriter;
use crate::ast::TableRef;
use crate::ast::With;
use crate::ast::format::impl_display_by_sql_format;
use crate::ast::write_comma_separated_list;

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct InsertStmt {
    pub hints: Option<Hint>,
    // With clause, common table expression
    pub with: Option<With>,
    pub table: TableRef,
    pub columns: Vec<Identifier>,
    pub source: InsertSource,
    pub overwrite: bool,
}

impl SqlFormat for InsertStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        if let Some(cte) = &self.with {
            write!(f, "WITH {} ", cte)?;
        }
        write!(f, "INSERT ")?;
        if let Some(hints) = &self.hints {
            write!(f, "{} ", hints)?;
        }
        if self.overwrite {
            write!(f, "OVERWRITE ")?;
        } else {
            write!(f, "INTO ")?;
        }
        write!(f, "{}", self.table)?;
        if !self.columns.is_empty() {
            write!(f, " (")?;
            write_comma_separated_list(f, &self.columns)?;
            write!(f, ")")?;
        }
        write!(f, " {}", self.source)
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub enum InsertSource {
    Values {
        rows: Vec<Vec<Expr>>,
    },
    RawValues {
        rest_str: String,
        start: usize,
    },
    Select {
        query: Box<Query>,
    },
    LoadFile {
        format_options: FileFormatOptions,
        value: Option<Vec<Expr>>,

        // A stage location, or a placeholder for the body of a streaming load request.
        location: String,
    },
}

impl SqlFormat for InsertSource {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            InsertSource::Values { rows } => {
                write!(f, "VALUES ")?;
                for (i, row) in rows.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "(")?;
                    write_comma_separated_list(f, row)?;
                    write!(f, ")")?;
                }
                Ok(())
            }
            InsertSource::RawValues { rest_str, .. } => write!(f, "VALUES {rest_str}"),
            InsertSource::Select { query } => write!(f, "{query}"),
            InsertSource::LoadFile {
                value,
                format_options,
                location,
            } => {
                if let Some(value) = value {
                    write!(f, "VALUES (")?;
                    write_comma_separated_list(f, value)?;
                    write!(f, ")")?;
                }
                write!(f, " FROM @{location}",)?;
                write!(f, " FILE_FORMAT = ({})", format_options)?;
                Ok(())
            }
        }
    }
}

impl_display_by_sql_format!(InsertStmt, InsertSource,);
