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
use crate::ast::SqlFormat;
use crate::ast::SqlWriter;
use crate::ast::format::impl_display_by_sql_format;
use crate::ast::write_comma_separated_string_list;

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub struct CallStmt {
    pub name: Identifier,
    pub args: Vec<String>,
}

impl SqlFormat for CallStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "CALL {}(", self.name)?;
        write_comma_separated_string_list(f, self.args.clone())?;
        write!(f, ")")?;
        Ok(())
    }
}

impl_display_by_sql_format!(CallStmt,);
