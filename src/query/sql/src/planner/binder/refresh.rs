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

use databend_common_ast::ast::RefreshComponentClause;
use databend_common_ast::ast::RefreshStmt;
use databend_common_ast::ast::RefreshStoredColumnStmt;
use databend_common_ast::ast::RefreshTableIndexStmt;
use databend_common_ast::ast::RefreshTarget;
use databend_common_ast::ast::RefreshVirtualColumnStmt;
use databend_common_exception::Result;

use crate::binder::Binder;
use crate::normalize_identifier;
use crate::plans::Plan;
use crate::plans::RefreshComponentFilter;
use crate::plans::RefreshPlan;
use crate::plans::RefreshScope;

impl Binder {
    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_refresh(
        &mut self,
        stmt: &RefreshStmt,
    ) -> Result<Plan> {
        let scope = match &stmt.target {
            RefreshTarget::All => RefreshScope::All {
                catalog: self.ctx.get_current_catalog(),
            },
            RefreshTarget::Database { catalog, database } => {
                let catalog = match catalog {
                    Some(c) => normalize_identifier(c, &self.name_resolution_ctx).name,
                    None => self.ctx.get_current_catalog(),
                };
                let database = normalize_identifier(database, &self.name_resolution_ctx).name;
                RefreshScope::Database {
                    catalog,
                    database: Some(database),
                }
            }
            RefreshTarget::Tables { catalog, database } => {
                let catalog = match catalog {
                    Some(c) => normalize_identifier(c, &self.name_resolution_ctx).name,
                    None => self.ctx.get_current_catalog(),
                };
                let database = database
                    .as_ref()
                    .map(|d| normalize_identifier(d, &self.name_resolution_ctx).name);
                RefreshScope::Database { catalog, database }
            }
            RefreshTarget::Object {
                catalog,
                database,
                name,
                component,
            } => {
                let (catalog, database, object) =
                    self.normalize_object_identifier_triple(catalog, database, name);
                let component = match component {
                    RefreshComponentClause::All => RefreshComponentFilter::All,
                    RefreshComponentClause::StoredColumns { columns } => {
                        RefreshComponentFilter::StoredColumns {
                            columns: columns
                                .iter()
                                .map(|id| normalize_identifier(id, &self.name_resolution_ctx).name)
                                .collect(),
                        }
                    }
                    RefreshComponentClause::Indexes { names } => RefreshComponentFilter::Indexes {
                        names: names
                            .iter()
                            .map(|id| self.normalize_object_identifier(id))
                            .collect(),
                        expected_type: None,
                        segment_locs: None,
                    },
                    RefreshComponentClause::VirtualColumns { overwrite } => {
                        RefreshComponentFilter::VirtualColumns {
                            overwrite: *overwrite,
                        }
                    }
                };
                RefreshScope::Object {
                    catalog,
                    database,
                    object,
                    component,
                }
            }
        };

        let location_selection = stmt
            .selection
            .as_deref()
            .map(|e| self.try_parse_refresh_location_selection(e))
            .transpose()?
            .flatten();

        Ok(Plan::Refresh(Box::new(RefreshPlan {
            scope,
            location_selection,
            selection: stmt.selection.as_deref().cloned(),
            limit: stmt.limit,
            legacy_scalar_output: false,
        })))
    }

    pub(in crate::planner::binder) fn bind_legacy_refresh_table_index(
        &self,
        stmt: &RefreshTableIndexStmt,
    ) -> Plan {
        let (catalog, database, table) =
            self.normalize_object_identifier_triple(&stmt.catalog, &stmt.database, &stmt.table);
        Plan::Refresh(Box::new(RefreshPlan::legacy_table_index(
            stmt.index_type,
            catalog,
            database,
            table,
            self.normalize_object_identifier(&stmt.index_name),
            None,
            stmt.limit,
        )))
    }

    pub(in crate::planner::binder) fn bind_legacy_refresh_virtual_column(
        &self,
        stmt: &RefreshVirtualColumnStmt,
    ) -> Result<Plan> {
        let (catalog, database, object) =
            self.normalize_object_identifier_triple(&stmt.catalog, &stmt.database, &stmt.table);
        let location_selection = stmt
            .selection
            .as_deref()
            .map(|e| self.try_parse_refresh_location_selection(e))
            .transpose()?
            .flatten();
        // Legacy `REFRESH VIRTUAL COLUMN ... LIMIT 0` treated `0` as the unlimited sentinel.
        let limit = stmt.limit.filter(|&n| n > 0);
        Ok(Plan::Refresh(Box::new(RefreshPlan {
            scope: RefreshScope::Object {
                catalog,
                database,
                object,
                component: RefreshComponentFilter::VirtualColumns {
                    overwrite: stmt.overwrite,
                },
            },
            location_selection,
            selection: stmt.selection.as_deref().cloned(),
            limit,
            legacy_scalar_output: true,
        })))
    }

    pub(in crate::planner::binder) fn bind_legacy_refresh_stored_column(
        &self,
        stmt: &RefreshStoredColumnStmt,
    ) -> Result<Plan> {
        let (catalog, database, object) =
            self.normalize_object_identifier_triple(&stmt.catalog, &stmt.database, &stmt.table);
        let columns = stmt
            .columns
            .iter()
            .map(|id| normalize_identifier(id, &self.name_resolution_ctx).name)
            .collect();
        let location_selection = stmt
            .selection
            .as_deref()
            .map(|e| self.try_parse_refresh_location_selection(e))
            .transpose()?
            .flatten();
        Ok(Plan::Refresh(Box::new(RefreshPlan {
            scope: RefreshScope::Object {
                catalog,
                database,
                object,
                component: RefreshComponentFilter::StoredColumns { columns },
            },
            location_selection,
            selection: stmt.selection.as_deref().cloned(),
            limit: stmt.limit,
            legacy_scalar_output: true,
        })))
    }
}
