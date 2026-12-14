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
use crate::ast::DatabaseRef;
use crate::ast::FormatResult;
use crate::ast::Identifier;
use crate::ast::ShareRef;
use crate::ast::SqlFormat;
use crate::ast::SqlWriter;
use crate::ast::format::impl_display_by_sql_format;
use crate::ast::statements::show::ShowLimit;
use crate::ast::write_dot_separated_list;

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct ShowDatabasesStmt {
    pub catalog: Option<Identifier>,
    pub full: bool,
    pub limit: Option<ShowLimit>,
}

impl SqlFormat for ShowDatabasesStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "SHOW ")?;
        if self.full {
            write!(f, "FULL ")?;
        }
        write!(f, "DATABASES")?;
        if let Some(catalog) = &self.catalog {
            write!(f, " FROM {catalog}")?;
        }
        if let Some(limit) = &self.limit {
            write!(f, " {limit}")?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct ShowDropDatabasesStmt {
    pub catalog: Option<Identifier>,
    pub limit: Option<ShowLimit>,
}

impl SqlFormat for ShowDropDatabasesStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "SHOW DROP DATABASES")?;
        if let Some(catalog) = &self.catalog {
            write!(f, " FROM {catalog}")?;
        }
        if let Some(limit) = &self.limit {
            write!(f, " {limit}")?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub struct ShowCreateDatabaseStmt {
    pub catalog: Option<Identifier>,
    pub database: Identifier,
}

impl SqlFormat for ShowCreateDatabaseStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "SHOW CREATE DATABASE ")?;
        write_dot_separated_list(f, self.catalog.iter().chain(Some(&self.database)))?;

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub struct CreateDatabaseStmt {
    pub create_option: CreateOption,
    pub database: DatabaseRef,
    pub from_share: Option<ShareRef>,
    pub engine: Option<DatabaseEngine>,
    pub options: Vec<SQLProperty>,
}

impl SqlFormat for CreateDatabaseStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "CREATE ")?;
        if let CreateOption::CreateOrReplace = self.create_option {
            write!(f, "OR REPLACE ")?;
        }
        write!(f, "DATABASE ")?;
        if let CreateOption::CreateIfNotExists = self.create_option {
            write!(f, "IF NOT EXISTS ")?;
        }

        write!(f, "{}", self.database)?;

        if let Some(share) = &self.from_share {
            write!(f, " FROM SHARE {share}")?;
        }

        if let Some(engine) = &self.engine {
            write!(f, " ENGINE = {engine}")?;
        }

        if !self.options.is_empty() {
            write!(f, " OPTIONS (")?;
            for (i, option) in self.options.iter().enumerate() {
                if i > 0 {
                    write!(f, ", ")?;
                }
                write!(f, "{} = '{}'", option.name, option.value)?;
            }
            write!(f, ")")?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub struct DropDatabaseStmt {
    pub if_exists: bool,
    pub catalog: Option<Identifier>,
    pub database: Identifier,
}

impl SqlFormat for DropDatabaseStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "DROP DATABASE ")?;
        if self.if_exists {
            write!(f, "IF EXISTS ")?;
        }
        write_dot_separated_list(f, self.catalog.iter().chain(Some(&self.database)))?;

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub struct UndropDatabaseStmt {
    pub catalog: Option<Identifier>,
    pub database: Identifier,
}

impl SqlFormat for UndropDatabaseStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "UNDROP DATABASE ")?;
        write_dot_separated_list(f, self.catalog.iter().chain(Some(&self.database)))?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub struct AlterDatabaseStmt {
    pub if_exists: bool,
    pub catalog: Option<Identifier>,
    pub database: Identifier,
    pub action: AlterDatabaseAction,
}

impl SqlFormat for AlterDatabaseStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "ALTER DATABASE ")?;
        if self.if_exists {
            write!(f, "IF EXISTS ")?;
        }
        write_dot_separated_list(f, self.catalog.iter().chain(Some(&self.database)))?;
        match &self.action {
            AlterDatabaseAction::RenameDatabase { new_db } => {
                write!(f, " RENAME TO {new_db}")?;
            }
            AlterDatabaseAction::RefreshDatabaseCache => {
                write!(f, " REFRESH CACHE")?;
            }
            AlterDatabaseAction::SetOptions { options } => {
                write!(f, " SET OPTIONS (")?;
                for (i, option) in options.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{} = '{}'", option.name, option.value)?;
                }
                write!(f, ")")?;
            }
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub enum AlterDatabaseAction {
    RenameDatabase { new_db: Identifier },
    RefreshDatabaseCache,
    SetOptions { options: Vec<SQLProperty> },
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub enum DatabaseEngine {
    Default,
    Share,
}

impl SqlFormat for DatabaseEngine {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            DatabaseEngine::Default => write!(f, "DEFAULT"),
            DatabaseEngine::Share => write!(f, "SHARE"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub struct SQLProperty {
    pub name: String,
    pub value: String,
}

impl_display_by_sql_format!(
    ShowDatabasesStmt,
    ShowDropDatabasesStmt,
    ShowCreateDatabaseStmt,
    CreateDatabaseStmt,
    DropDatabaseStmt,
    UndropDatabaseStmt,
    AlterDatabaseStmt,
    DatabaseEngine,
);
