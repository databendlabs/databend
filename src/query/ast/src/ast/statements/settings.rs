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

use crate::ast::FormatResult;
use crate::ast::Identifier;
use crate::ast::SetType;
use crate::ast::SetValues;
use crate::ast::SqlFormat;
use crate::ast::SqlWriter;
use crate::ast::format::impl_display_by_sql_format;

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct Settings {
    pub set_type: SetType,
    pub identifiers: Vec<Identifier>,
    pub values: SetValues,
}

impl SqlFormat for Settings {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self.set_type {
            SetType::SettingsGlobal => write!(f, "GLOBAL ")?,
            SetType::SettingsSession => write!(f, "SESSION ")?,
            SetType::Variable => write!(f, "VARIABLE ")?,
            SetType::SettingsQuery => write!(f, "")?,
        }

        if self.identifiers.len() > 1 {
            write!(f, "(")?;
        }
        for (idx, variable) in self.identifiers.iter().enumerate() {
            if idx > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{variable}")?;
        }
        if self.identifiers.len() > 1 {
            write!(f, ")")?;
        }

        match &self.values {
            SetValues::Expr(exprs) => {
                write!(f, " = ")?;
                if exprs.len() > 1 {
                    write!(f, "(")?;
                }

                for (idx, value) in exprs.iter().enumerate() {
                    if idx > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{value}")?;
                }
                if exprs.len() > 1 {
                    write!(f, ")")?;
                }
            }
            SetValues::Query(query) => {
                write!(f, " = {query}")?;
            }
            SetValues::None => {}
        }
        Ok(())
    }
}

impl_display_by_sql_format!(Settings,);
