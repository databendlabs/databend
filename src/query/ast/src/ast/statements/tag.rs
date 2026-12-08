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
use crate::ast::Literal;
use crate::ast::SqlFormat;
use crate::ast::SqlWriter;
use crate::ast::TypeName;
use crate::ast::UserIdentity;
use crate::ast::format::impl_display_by_sql_format;
use crate::ast::quote::QuotedString;
use crate::ast::statements::show::ShowLimit;
use crate::ast::write_comma_separated_list;
use crate::ast::write_dot_separated_list;

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct CreateTagStmt {
    pub create_option: CreateOption,
    pub name: Identifier,
    pub allowed_values: Option<Vec<Literal>>,
    pub comment: Option<String>,
}

impl SqlFormat for CreateTagStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "CREATE ")?;
        write!(f, "TAG ")?;
        if let CreateOption::CreateIfNotExists = self.create_option {
            write!(f, "IF NOT EXISTS ")?;
        }
        write!(f, "{}", self.name)?;
        if let Some(values) = &self.allowed_values {
            write!(f, " ALLOWED_VALUES = (")?;
            for (i, v) in values.iter().enumerate() {
                if i > 0 {
                    write!(f, ", ")?;
                }
                write!(f, "{v}")?;
            }
            write!(f, ")")?;
        }
        if let Some(comment) = &self.comment {
            write!(f, " COMMENT = {}", QuotedString(comment, '\''))?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub struct TagSetItem {
    pub tag_name: Identifier,
    pub tag_value: String,
}

impl SqlFormat for TagSetItem {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(
            f,
            "{} = {}",
            self.tag_name,
            QuotedString(&self.tag_value, '\'')
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut)]
pub struct DropTagStmt {
    pub if_exists: bool,
    pub name: Identifier,
}

impl SqlFormat for DropTagStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "DROP TAG ")?;
        if self.if_exists {
            write!(f, "IF EXISTS ")?;
        }
        write!(f, "{}", self.name)?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct ShowTagsStmt {
    pub filter: Option<ShowLimit>,
    pub limit: Option<u64>,
}

impl SqlFormat for ShowTagsStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "SHOW TAGS")?;
        if let Some(filter) = &self.filter {
            write!(f, " {filter}")?;
        }
        if let Some(limit) = self.limit {
            write!(f, " LIMIT {limit}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct AlterObjectTagStmt {
    pub object: AlterObjectTagTarget,
    pub action: AlterObjectTagAction,
}

impl SqlFormat for AlterObjectTagStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "ALTER {}", self.object)?;
        write!(f, " {}", self.action)
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub enum AlterObjectTagTarget {
    Database {
        if_exists: bool,
        catalog: Option<Identifier>,
        database: Identifier,
    },
    Table {
        if_exists: bool,
        catalog: Option<Identifier>,
        database: Option<Identifier>,
        table: Identifier,
    },
    Stage {
        if_exists: bool,
        stage_name: String,
    },
    User {
        if_exists: bool,
        user: UserIdentity,
    },
    Role {
        if_exists: bool,
        role_name: String,
    },
    Connection {
        if_exists: bool,
        connection_name: Identifier,
    },
    View {
        if_exists: bool,
        catalog: Option<Identifier>,
        database: Option<Identifier>,
        view: Identifier,
    },
    Stream {
        if_exists: bool,
        catalog: Option<Identifier>,
        database: Option<Identifier>,
        stream: Identifier,
    },
    Function {
        if_exists: bool,
        udf_name: Identifier,
    },
    Procedure {
        if_exists: bool,
        name: Identifier,
        arg_types: Vec<TypeName>,
    },
}

impl SqlFormat for AlterObjectTagTarget {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            AlterObjectTagTarget::Database {
                if_exists,
                catalog,
                database,
            } => {
                write!(f, "DATABASE ")?;
                if *if_exists {
                    write!(f, "IF EXISTS ")?;
                }
                write_dot_separated_list(f, catalog.iter().chain(Some(database)))?;
            }
            AlterObjectTagTarget::Table {
                if_exists,
                catalog,
                database,
                table,
            } => {
                write!(f, "TABLE ")?;
                if *if_exists {
                    write!(f, "IF EXISTS ")?;
                }
                write_dot_separated_list(
                    f,
                    catalog.iter().chain(database.iter()).chain(Some(table)),
                )?;
            }
            AlterObjectTagTarget::Stage {
                if_exists,
                stage_name,
            } => {
                write!(f, "STAGE ")?;
                if *if_exists {
                    write!(f, "IF EXISTS ")?;
                }
                write!(f, "{stage_name}")?;
            }
            AlterObjectTagTarget::User { if_exists, user } => {
                write!(f, "USER ")?;
                if *if_exists {
                    write!(f, "IF EXISTS ")?;
                }
                write!(f, "{user}")?;
            }
            AlterObjectTagTarget::Role {
                if_exists,
                role_name,
            } => {
                write!(f, "ROLE ")?;
                if *if_exists {
                    write!(f, "IF EXISTS ")?;
                }
                write!(f, "{}", QuotedString(role_name, '\''))?;
            }
            AlterObjectTagTarget::Connection {
                if_exists,
                connection_name,
            } => {
                write!(f, "CONNECTION ")?;
                if *if_exists {
                    write!(f, "IF EXISTS ")?;
                }
                write!(f, "{connection_name}")?;
            }
            AlterObjectTagTarget::View {
                if_exists,
                catalog,
                database,
                view,
            } => {
                write!(f, "VIEW ")?;
                if *if_exists {
                    write!(f, "IF EXISTS ")?;
                }
                write_dot_separated_list(
                    f,
                    catalog.iter().chain(database.iter()).chain(Some(view)),
                )?;
            }
            AlterObjectTagTarget::Stream {
                if_exists,
                catalog,
                database,
                stream,
            } => {
                write!(f, "STREAM ")?;
                if *if_exists {
                    write!(f, "IF EXISTS ")?;
                }
                write_dot_separated_list(
                    f,
                    catalog.iter().chain(database.iter()).chain(Some(stream)),
                )?;
            }
            AlterObjectTagTarget::Function {
                if_exists,
                udf_name,
            } => {
                write!(f, "FUNCTION ")?;
                if *if_exists {
                    write!(f, "IF EXISTS ")?;
                }
                write!(f, "{udf_name}")?;
            }
            AlterObjectTagTarget::Procedure {
                if_exists,
                name,
                arg_types,
            } => {
                write!(f, "PROCEDURE ")?;
                if *if_exists {
                    write!(f, "IF EXISTS ")?;
                }
                write!(f, "{name}(")?;
                write_comma_separated_list(f, arg_types)?;
                write!(f, ")")?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub enum AlterObjectTagAction {
    Set { tags: Vec<TagSetItem> },
    Unset { tags: Vec<Identifier> },
}

impl SqlFormat for AlterObjectTagAction {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            AlterObjectTagAction::Set { tags } => {
                write!(f, "SET TAG ")?;
                if tags.len() == 1 {
                    write!(f, "{}", tags[0])?;
                } else {
                    write_comma_separated_list(f, tags)?;
                }
            }
            AlterObjectTagAction::Unset { tags } => {
                write!(f, "UNSET TAG ")?;
                if tags.len() == 1 {
                    write!(f, "{}", tags[0])?;
                } else {
                    write_comma_separated_list(f, tags)?;
                }
            }
        }
        Ok(())
    }
}

impl_display_by_sql_format!(
    CreateTagStmt,
    TagSetItem,
    DropTagStmt,
    ShowTagsStmt,
    AlterObjectTagStmt,
    AlterObjectTagTarget,
    AlterObjectTagAction,
);
