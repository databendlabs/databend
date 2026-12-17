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

use databend_common_ast::ast::RefreshStoredColumnStmt;
use databend_common_exception::Result;

use crate::binder::Binder;
use crate::normalize_identifier;
use crate::plans::Plan;
use crate::plans::RefreshStoredColumnPlan;

impl Binder {
    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_refresh_stored_column(
        &mut self,
        stmt: &RefreshStoredColumnStmt,
    ) -> Result<Plan> {
        let RefreshStoredColumnStmt {
            catalog,
            database,
            table,
            columns,
            selection,
            limit,
            overwrite,
        } = stmt;

        let (catalog, database, table) =
            self.normalize_object_identifier_triple(catalog, database, table);
        let columns = columns
            .iter()
            .map(|ident| normalize_identifier(ident, &self.name_resolution_ctx).name)
            .collect();

        let location_selection = selection
            .as_deref()
            .map(|expr| self.try_parse_refresh_location_selection(expr))
            .transpose()?
            .flatten();

        Ok(Plan::RefreshStoredColumn(Box::new(
            RefreshStoredColumnPlan {
                catalog,
                database,
                table,
                columns,
                location_selection,
                selection: selection.as_deref().cloned(),
                limit: *limit,
                overwrite: *overwrite,
            },
        )))
    }
}
