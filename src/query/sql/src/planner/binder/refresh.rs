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

use databend_common_ast::ast;
use databend_common_exception::Result;

use crate::binder::Binder;
use crate::normalize_identifier;
use crate::plans::*;

impl Binder {
    fn refresh_plan(
        &self,
        scope: RefreshScope,
        sel: Option<&ast::Expr>,
        limit: Option<u64>,
        scalar: bool,
    ) -> Result<Plan> {
        let loc = sel
            .map(|e| self.try_parse_refresh_location_selection(e))
            .transpose()?
            .flatten();
        Ok(Plan::Refresh(Box::new(RefreshPlan {
            scope,
            location_selection: loc,
            selection: sel.cloned(),
            limit,
            legacy_scalar_output: scalar,
        })))
    }

    fn obj_scope(
        &self,
        cat: &Option<ast::Identifier>,
        db: &Option<ast::Identifier>,
        tbl: &ast::Identifier,
        component: RefreshComponentFilter,
    ) -> RefreshScope {
        let (catalog, database, object) = self.normalize_object_identifier_triple(cat, db, tbl);
        RefreshScope::Object {
            catalog,
            database,
            object,
            component,
            pinned_target: Default::default(),
        }
    }

    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_refresh(
        &mut self,
        s: &ast::RefreshStmt,
    ) -> Result<Plan> {
        let nc = &self.name_resolution_ctx;
        let cur_cat = self.ctx.get_current_catalog();
        let scope = match &s.target {
            ast::RefreshTarget::All => RefreshScope::All { catalog: cur_cat },
            ast::RefreshTarget::Database { catalog, database } => RefreshScope::Database {
                catalog: catalog
                    .as_ref()
                    .map_or(cur_cat, |c| normalize_identifier(c, nc).name),
                database: normalize_identifier(database, nc).name,
                pinned_db_id: Default::default(),
            },
            ast::RefreshTarget::Object {
                catalog,
                database,
                name,
            } => self.obj_scope(catalog, database, name, RefreshComponentFilter::All),
        };
        self.refresh_plan(scope, s.selection.as_deref(), s.limit, false)
    }

    pub(in crate::planner::binder) fn bind_legacy_refresh_table_index(
        &self,
        s: &ast::RefreshTableIndexStmt,
    ) -> Plan {
        let (cat, db, tbl) =
            self.normalize_object_identifier_triple(&s.catalog, &s.database, &s.table);
        let idx = self.normalize_object_identifier(&s.index_name);
        Plan::Refresh(Box::new(RefreshPlan::legacy_table_index(
            s.index_type,
            cat,
            db,
            tbl,
            idx,
            None,
            s.limit,
        )))
    }

    pub(in crate::planner::binder) fn bind_legacy_refresh_virtual_column(
        &self,
        s: &ast::RefreshVirtualColumnStmt,
    ) -> Result<Plan> {
        let comp = RefreshComponentFilter::VirtualColumns {
            overwrite: s.overwrite,
        };
        let scope = self.obj_scope(&s.catalog, &s.database, &s.table, comp);
        self.refresh_plan(
            scope,
            s.selection.as_deref(),
            s.limit.filter(|&n| n > 0),
            true,
        )
    }

    pub(in crate::planner::binder) fn bind_legacy_refresh_stored_column(
        &self,
        s: &ast::RefreshStoredColumnStmt,
    ) -> Result<Plan> {
        let nc = &self.name_resolution_ctx;
        let columns = s
            .columns
            .iter()
            .map(|id| normalize_identifier(id, nc).name)
            .collect();
        let comp = RefreshComponentFilter::StoredColumns { columns };
        let scope = self.obj_scope(&s.catalog, &s.database, &s.table, comp);
        self.refresh_plan(scope, s.selection.as_deref(), s.limit, true)
    }
}
