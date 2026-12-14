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

use crate::ast::AlterTableAction;
use crate::ast::ClusterOption;
use crate::ast::CreateOption;
use crate::ast::FormatResult;
use crate::ast::Identifier;
use crate::ast::Query;
use crate::ast::ShowLimit;
use crate::ast::SqlFormat;
use crate::ast::SqlWriter;
use crate::ast::format::impl_display_by_sql_format;
use crate::ast::quote::QuotedString;
use crate::ast::write_comma_separated_list;
use crate::ast::write_dot_separated_list;
use crate::ast::write_space_separated_string_map;

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct AlterMaterializedViewStmt {
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub view: Identifier,
    pub action: AlterTableAction,
}

impl SqlFormat for AlterMaterializedViewStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "ALTER MATERIALIZED VIEW ")?;
        write_dot_separated_list(
            f,
            self.catalog
                .iter()
                .chain(&self.database)
                .chain(Some(&self.view)),
        )?;
        write!(f, " {}", self.action)
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct CreateMaterializedViewStmt {
    pub create_option: CreateOption,
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub view: Identifier,
    pub columns: Vec<Identifier>,
    pub cluster_by: Option<ClusterOption>,
    pub comment: Option<String>,
    pub table_options: BTreeMap<String, String>,
    pub query: Box<Query>,
}

impl SqlFormat for CreateMaterializedViewStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "CREATE ")?;
        if let CreateOption::CreateOrReplace = self.create_option {
            write!(f, "OR REPLACE ")?;
        }
        write!(f, "MATERIALIZED VIEW ")?;
        if let CreateOption::CreateIfNotExists = self.create_option {
            write!(f, "IF NOT EXISTS ")?;
        }
        write_dot_separated_list(
            f,
            self.catalog
                .iter()
                .chain(&self.database)
                .chain(Some(&self.view)),
        )?;
        if !self.columns.is_empty() {
            write!(f, " (")?;
            write_comma_separated_list(f, &self.columns)?;
            write!(f, ")")?;
        }
        if let Some(cluster_by) = &self.cluster_by {
            write!(f, " {cluster_by}")?;
        }
        if let Some(comment) = &self.comment {
            write!(f, " COMMENT = {}", QuotedString(comment, '\''))?;
        }
        if !self.table_options.is_empty() {
            write!(f, " ")?;
            write_space_separated_string_map(f, &self.table_options)?;
        }
        write!(f, " AS {}", self.query)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub struct ShowCreateMaterializedViewStmt {
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub view: Identifier,
}

impl SqlFormat for ShowCreateMaterializedViewStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "SHOW CREATE MATERIALIZED VIEW ")?;
        write_dot_separated_list(
            f,
            self.catalog
                .iter()
                .chain(&self.database)
                .chain(Some(&self.view)),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub struct DropMaterializedViewStmt {
    pub if_exists: bool,
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub view: Identifier,
}

impl SqlFormat for DropMaterializedViewStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "DROP MATERIALIZED VIEW ")?;
        if self.if_exists {
            write!(f, "IF EXISTS ")?;
        }
        write_dot_separated_list(
            f,
            self.catalog
                .iter()
                .chain(&self.database)
                .chain(Some(&self.view)),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub struct RefreshMaterializedViewStmt {
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub view: Identifier,
    pub limit: Option<u64>,
}

impl SqlFormat for RefreshMaterializedViewStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "REFRESH MATERIALIZED VIEW ")?;
        write_dot_separated_list(
            f,
            self.catalog
                .iter()
                .chain(&self.database)
                .chain(Some(&self.view)),
        )?;
        if let Some(limit) = self.limit {
            write!(f, " LIMIT {limit}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct ShowMaterializedViewsStmt {
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub limit: Option<ShowLimit>,
}

impl SqlFormat for ShowMaterializedViewsStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "SHOW MATERIALIZED VIEWS")?;
        if self.catalog.is_some() || self.database.is_some() {
            write!(f, " FROM ")?;
            write_dot_separated_list(f, self.catalog.iter().chain(&self.database))?;
        }
        if let Some(limit) = &self.limit {
            write!(f, " {limit}")?;
        }
        Ok(())
    }
}

impl_display_by_sql_format!(
    AlterMaterializedViewStmt,
    CreateMaterializedViewStmt,
    ShowCreateMaterializedViewStmt,
    DropMaterializedViewStmt,
    RefreshMaterializedViewStmt,
    ShowMaterializedViewsStmt,
);
