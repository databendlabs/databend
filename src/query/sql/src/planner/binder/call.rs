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

use databend_common_ast::ast::CallStmt;
use databend_common_ast::ast::quote::QuotedString;
use databend_common_ast::parser::token::is_ident_or_keyword_token;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;

use crate::BindContext;
use crate::binder::Binder;
use crate::plans::Plan;

impl Binder {
    /// Rewrite call stmt to table functions
    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_call(
        &mut self,
        bind_context: &mut BindContext,
        stmt: &CallStmt,
    ) -> Result<Plan> {
        let function_name = &stmt.name.name;
        let table_function_name = function_name.split('$').next_back().unwrap();
        // The name is written into the query below: it must be read back as one token.
        if !is_ident_or_keyword_token(table_function_name) {
            return Err(ErrorCode::SemanticError(format!(
                "invalid table function name {}",
                QuotedString(table_function_name, '\'')
            ))
            .set_span(stmt.name.span));
        }

        let query = if table_function_name.eq_ignore_ascii_case("search_tables") {
            if stmt.args.len() != 1 {
                return Err(ErrorCode::NumberArgumentsNotMatch(format!(
                    "Incorrect number of arguments to function {}. Expected 1, got {}",
                    function_name,
                    stmt.args.len()
                )));
            }
            format!(
                "SELECT * FROM system.tables WHERE name like {} ORDER BY database, name",
                QuotedString(format!("%{}%", stmt.args[0]), '\'')
            )
        } else {
            format!(
                "SELECT * from {table_function_name}({})",
                stmt.args
                    .iter()
                    .map(|x| QuotedString(x, '\'').to_string())
                    .collect::<Vec<_>>()
                    .join(", "),
            )
        };

        self.bind_rewrite_to_query(bind_context, &query, crate::plans::RewriteKind::Call)
            .await
    }
}
