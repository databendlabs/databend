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
use crate::ast::Hint;
use crate::ast::Identifier;
use crate::ast::MutationSource;
use crate::ast::MutationUpdateExpr;
use crate::ast::SqlFormat;
use crate::ast::SqlWriter;
use crate::ast::TableAlias;
use crate::ast::With;
use crate::ast::format::impl_display_by_sql_format;
use crate::ast::write_comma_separated_list;
use crate::ast::write_dot_separated_list;

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct UpdateStmt {
    pub hints: Option<Hint>,
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub table: Identifier,
    pub table_alias: Option<TableAlias>,
    pub update_list: Vec<MutationUpdateExpr>,
    pub from: Option<MutationSource>,
    pub selection: Option<Expr>,
    // With clause, common table expression
    pub with: Option<With>,
}

impl SqlFormat for UpdateStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        if let Some(cte) = &self.with {
            write!(f, "WITH {} ", cte)?;
        }
        write!(f, "UPDATE ")?;
        if let Some(hints) = &self.hints {
            write!(f, "{} ", hints)?;
        }
        write_dot_separated_list(
            f,
            self.catalog
                .iter()
                .chain(&self.database)
                .chain(Some(&self.table)),
        )?;
        if let Some(alias) = &self.table_alias {
            write!(f, " AS {}", alias)?;
        }
        write!(f, " SET ")?;
        write_comma_separated_list(f, &self.update_list)?;
        if let Some(from) = &self.from {
            write!(f, " FROM {} ", from)?;
        }
        if let Some(conditions) = &self.selection {
            write!(f, " WHERE {conditions}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct UpdateExpr {
    pub name: Identifier,
    pub expr: Expr,
}

impl SqlFormat for UpdateExpr {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "{} = {}", self.name, self.expr)
    }
}

impl_display_by_sql_format!(UpdateStmt, UpdateExpr,);
