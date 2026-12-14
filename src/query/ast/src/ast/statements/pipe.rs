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

use crate::ast::CopyIntoTableStmt;
use crate::ast::FormatResult;
use crate::ast::SqlFormat;
use crate::ast::SqlWriter;
use crate::ast::format::impl_display_by_sql_format;

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct CreatePipeStmt {
    pub if_not_exists: bool,
    pub name: String,
    pub auto_ingest: bool,
    pub comments: String,
    pub copy_stmt: CopyIntoTableStmt,
}

impl SqlFormat for CreatePipeStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "CREATE PIPE")?;
        if self.if_not_exists {
            write!(f, " IF NOT EXISTS")?;
        }
        write!(f, " {}", self.name)?;

        if self.auto_ingest {
            write!(f, " AUTO_INGEST = TRUE")?;
        }

        if !self.comments.is_empty() {
            write!(f, " COMMENTS = '{}'", self.comments)?;
        }

        write!(f, " AS {}", self.copy_stmt)?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut)]
pub struct DropPipeStmt {
    pub if_exists: bool,
    pub name: String,
}

impl SqlFormat for DropPipeStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "DROP PIPE")?;
        if self.if_exists {
            write!(f, " IF EXISTS")?;
        }
        write!(f, " {}", self.name)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut)]
pub struct DescribePipeStmt {
    pub name: String,
}

impl SqlFormat for DescribePipeStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "DESCRIBE PIPE {}", self.name)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut)]
pub struct AlterPipeStmt {
    pub if_exists: bool,
    pub name: String,
    pub options: AlterPipeOptions,
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut)]
pub enum AlterPipeOptions {
    Set {
        execution_paused: Option<bool>,
        comments: Option<String>,
    },
    Refresh {
        prefix: Option<String>,
        modified_after: Option<String>,
    },
}

impl SqlFormat for AlterPipeOptions {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            AlterPipeOptions::Set {
                execution_paused,
                comments,
            } => {
                if let Some(execution_paused) = execution_paused {
                    write!(f, " SET PIPE_EXECUTION_PAUSED = {}", execution_paused)?;
                }
                if let Some(comments) = comments {
                    write!(f, " SET COMMENTS = '{}'", comments)?;
                }
                Ok(())
            }
            AlterPipeOptions::Refresh {
                prefix,
                modified_after,
            } => {
                write!(f, " REFRESH")?;
                if let Some(prefix) = prefix {
                    write!(f, " PREFIX = '{}'", prefix)?;
                }
                if let Some(modified_after) = modified_after {
                    write!(f, " MODIFIED_AFTER = '{}'", modified_after)?;
                }
                Ok(())
            }
        }
    }
}

impl SqlFormat for AlterPipeStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "ALTER PIPE")?;
        if self.if_exists {
            write!(f, " IF EXISTS")?;
        }
        write!(f, " {}", self.name)?;
        write!(f, "{}", self.options)?;
        Ok(())
    }
}

impl_display_by_sql_format!(
    CreatePipeStmt,
    DropPipeStmt,
    DescribePipeStmt,
    AlterPipeOptions,
    AlterPipeStmt,
);
