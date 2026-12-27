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

use std::sync::Arc;

use databend_common_ast::ast::CompactTarget;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::OptimizeTableAction;
use databend_common_ast::ast::OptimizeTableStmt;
use databend_common_ast::ast::OptimizeTablesStmt;
use databend_common_ast::ast::RefreshStoredColumnStmt;
use databend_common_ast::ast::RefreshTableIndexStmt;
use databend_common_ast::ast::RefreshTarget;
use databend_common_ast::ast::RefreshVirtualColumnStmt;
use databend_common_catalog::table::CompactionLimits;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::schema::is_materialized_view_engine;

use crate::binder::Binder;
use crate::optimizer::ir::SExpr;
use crate::plans::MaintenanceTarget;
use crate::plans::OptimizeCompactBlock;
use crate::plans::OptimizeCompactSegmentPlan;
use crate::plans::OptimizePlan;
use crate::plans::Plan;
use crate::plans::ReclusterPlan;
use crate::plans::RefreshComponentFilter;
use crate::plans::RefreshPlan;
use crate::plans::RefreshScope;
use crate::plans::RelOperator;

/// The table that the stages of one statement maintain.
struct OptimizeTarget {
    catalog: String,
    database: String,
    table: String,
    /// Set if later stages must not follow the name to another table.
    expected_table_id: Option<u64>,
}

impl Binder {
    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_optimize_table(
        &mut self,
        stmt: &OptimizeTableStmt,
    ) -> Result<Plan> {
        let (catalog, database, table) =
            self.normalize_object_identifier_triple(&stmt.catalog, &stmt.database, &stmt.table);
        let actions = if stmt.actions.is_empty() {
            let table = self.ctx.get_table(&catalog, &database, &table).await?;
            default_actions(table.cluster_key_meta().is_some())
        } else {
            order_actions(&stmt.actions)?
        };
        let expected_table_id = if actions.len() > 1 {
            let table = self.ctx.get_table(&catalog, &database, &table).await?;
            Some(table.get_id())
        } else {
            None
        };
        let target = OptimizeTarget {
            catalog,
            database,
            table,
            expected_table_id,
        };

        let mut stages = Vec::with_capacity(actions.len());
        for action in actions {
            stages.push(self.bind_optimize_action(&target, action).await?);
        }
        Ok(match stages.len() {
            1 => stages.remove(0),
            _ => Plan::Optimize(Box::new(OptimizePlan {
                catalog: target.catalog,
                database: target.database,
                table: target.table,
                stages,
            })),
        })
    }

    async fn bind_optimize_action(
        &self,
        target: &OptimizeTarget,
        action: OptimizeTableAction,
    ) -> Result<Plan> {
        let OptimizeTarget {
            catalog,
            database,
            table,
            expected_table_id,
        } = target;
        let (catalog, database, table, expected_table_id) = (
            catalog.clone(),
            database.clone(),
            table.clone(),
            *expected_table_id,
        );
        Ok(match action {
            OptimizeTableAction::Compact {
                target: CompactTarget::Block,
                limit,
            } => {
                let compact_block = RelOperator::CompactBlock(OptimizeCompactBlock {
                    catalog,
                    database,
                    table,
                    expected_table_id,
                    limit: CompactionLimits {
                        segment_limit: limit.map(|limit| limit as usize),
                        block_limit: None,
                    },
                });
                Plan::OptimizeCompactBlock {
                    s_expr: Box::new(SExpr::create_leaf(Arc::new(compact_block))),
                }
            }
            OptimizeTableAction::Compact {
                target: CompactTarget::Segment,
                limit,
            } => Plan::OptimizeCompactSegment(Box::new(OptimizeCompactSegmentPlan {
                catalog,
                database,
                table,
                expected_table_id,
                num_segment_limit: limit.map(|limit| limit as usize),
            })),
            OptimizeTableAction::Recluster {
                is_final,
                selection,
                limit,
            } => {
                let target_table = self.ctx.get_table(&catalog, &database, &table).await?;
                let target = if is_materialized_view_engine(target_table.engine()) {
                    self.check_materialized_view_license()?;
                    if selection.is_some() {
                        return Err(ErrorCode::Unimplemented(
                            "RECLUSTER WHERE is not supported for materialized views",
                        ));
                    }
                    MaintenanceTarget::MaterializedView {
                        table_id: target_table.get_id(),
                    }
                } else {
                    MaintenanceTarget::Table
                };
                Plan::ReclusterTable(Box::new(ReclusterPlan {
                    catalog,
                    database,
                    table,
                    target,
                    expected_table_id,
                    limit: limit.map(|limit| limit as usize),
                    selection: selection.map(|selection| *selection),
                    is_final,
                }))
            }
            OptimizeTableAction::Refresh {
                target,
                selection,
                limit,
            } => {
                let component = match target {
                    RefreshTarget::All => RefreshComponentFilter::All,
                    RefreshTarget::Index { names } => RefreshComponentFilter::Indexes {
                        names: self.normalize_object_identifiers(&names),
                        expected_type: None,
                        segment_locs: None,
                    },
                    RefreshTarget::StoredColumn { names } => {
                        RefreshComponentFilter::StoredColumns {
                            columns: self.normalize_object_identifiers(&names),
                        }
                    }
                    RefreshTarget::VirtualColumn { overwrite } => {
                        RefreshComponentFilter::VirtualColumns { overwrite }
                    }
                };
                self.refresh_table_plan(
                    (catalog, database, table),
                    component,
                    selection.as_deref(),
                    limit,
                    false,
                )?
            }
        })
    }

    pub(in crate::planner::binder) fn bind_optimize_tables(
        &self,
        stmt: &OptimizeTablesStmt,
    ) -> Plan {
        let normalize = |name: &Identifier| self.normalize_object_identifier(name);
        Plan::Refresh(Box::new(RefreshPlan {
            scope: RefreshScope::Tables {
                catalog: stmt
                    .catalog
                    .as_ref()
                    .map_or_else(|| self.ctx.get_current_catalog(), normalize),
                database: stmt.database.as_ref().map(normalize),
                pinned_db_id: Default::default(),
            },
            location_selection: None,
            selection: None,
            limit: stmt.limit,
            legacy_scalar_output: false,
        }))
    }

    pub(in crate::planner::binder) fn bind_refresh_table_index(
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

    pub(in crate::planner::binder) fn bind_refresh_virtual_column(
        &self,
        stmt: &RefreshVirtualColumnStmt,
    ) -> Result<Plan> {
        self.refresh_table_plan(
            self.normalize_object_identifier_triple(&stmt.catalog, &stmt.database, &stmt.table),
            RefreshComponentFilter::VirtualColumns {
                overwrite: stmt.overwrite,
            },
            stmt.selection.as_deref(),
            // This statement takes LIMIT 0 as no limit.
            stmt.limit.filter(|limit| *limit > 0),
            true,
        )
    }

    pub(in crate::planner::binder) fn bind_refresh_stored_column(
        &self,
        stmt: &RefreshStoredColumnStmt,
    ) -> Result<Plan> {
        self.refresh_table_plan(
            self.normalize_object_identifier_triple(&stmt.catalog, &stmt.database, &stmt.table),
            RefreshComponentFilter::StoredColumns {
                columns: self.normalize_object_identifiers(&stmt.columns),
            },
            stmt.selection.as_deref(),
            stmt.limit,
            true,
        )
    }

    fn refresh_table_plan(
        &self,
        (catalog, database, table): (String, String, String),
        component: RefreshComponentFilter,
        selection: Option<&Expr>,
        limit: Option<u64>,
        legacy_scalar_output: bool,
    ) -> Result<Plan> {
        let location_selection = match selection {
            Some(selection) => self.try_parse_refresh_location_selection(selection)?,
            None => None,
        };
        Ok(Plan::Refresh(Box::new(RefreshPlan {
            scope: RefreshScope::Table {
                catalog,
                database,
                table,
                component,
                pinned_target: Default::default(),
            },
            location_selection,
            selection: selection.cloned(),
            limit,
            legacy_scalar_output,
        })))
    }

    fn normalize_object_identifiers(&self, names: &[Identifier]) -> Vec<String> {
        names
            .iter()
            .map(|name| self.normalize_object_identifier(name))
            .collect()
    }
}

/// The actions of `OPTIMIZE TABLE <table>`: one pass over the layout, as after a write, then a
/// refresh of what the pass left alone.
///
/// A clustered table is compacted as well: a recluster picks blocks by the overlap of their
/// keys, so it never merges small blocks that were written in key order.
fn default_actions(is_clustered: bool) -> Vec<OptimizeTableAction> {
    let mut actions = vec![OptimizeTableAction::Compact {
        target: CompactTarget::Block,
        limit: None,
    }];
    if is_clustered {
        actions.push(OptimizeTableAction::Recluster {
            is_final: false,
            selection: None,
            limit: None,
        });
    }
    actions.push(OptimizeTableAction::Refresh {
        target: RefreshTarget::All,
        selection: None,
        limit: None,
    });
    actions
}

/// Puts the actions in the order they run in, whatever order they are written in: what a
/// rewrite builds, a refresh before it would build in vain.
fn order_actions(actions: &[OptimizeTableAction]) -> Result<Vec<OptimizeTableAction>> {
    let stage = |action: &OptimizeTableAction| match action {
        OptimizeTableAction::Compact { .. } => (0, "COMPACT"),
        OptimizeTableAction::Recluster { .. } => (1, "RECLUSTER"),
        OptimizeTableAction::Refresh { .. } => (2, "REFRESH"),
    };
    let mut actions = actions.to_vec();
    actions.sort_by_key(|action| stage(action).0);
    for pair in actions.windows(2) {
        if stage(&pair[0]) == stage(&pair[1]) {
            return Err(ErrorCode::BadArguments(format!(
                "OPTIMIZE TABLE takes {} at most once",
                stage(&pair[0]).1
            )));
        }
    }
    Ok(actions)
}

#[cfg(test)]
mod tests {
    use databend_common_ast::parser::Dialect;
    use databend_common_ast::parser::parse_sql;
    use databend_common_ast::parser::tokenize_sql;
    use itertools::Itertools;

    use super::*;

    fn order(actions: &str) -> Result<String> {
        let sql = format!("OPTIMIZE TABLE t {actions}");
        let (stmt, _) = parse_sql(&tokenize_sql(&sql)?, Dialect::PostgreSQL)?;
        let databend_common_ast::ast::Statement::OptimizeTable(stmt) = stmt else {
            unreachable!()
        };
        Ok(order_actions(&stmt.actions)?.iter().join(", "))
    }

    #[test]
    fn test_default_actions_follow_the_layout() {
        let actions = |is_clustered| default_actions(is_clustered).iter().join(", ");
        assert_eq!(actions(false), "COMPACT, REFRESH");
        assert_eq!(actions(true), "COMPACT, RECLUSTER, REFRESH");
    }

    #[test]
    fn test_rewrites_run_before_the_refresh() -> Result<()> {
        assert_eq!(
            order("REFRESH INDEX (a) LIMIT 1, RECLUSTER FINAL LIMIT 2, COMPACT SEGMENT LIMIT 3")?,
            "COMPACT SEGMENT LIMIT 3, RECLUSTER FINAL LIMIT 2, REFRESH INDEX (a) LIMIT 1"
        );
        for actions in [
            "COMPACT, COMPACT SEGMENT",
            "RECLUSTER, REFRESH, RECLUSTER FINAL",
            "REFRESH INDEX, REFRESH VIRTUAL COLUMN",
        ] {
            assert_eq!(order(actions).unwrap_err().code(), ErrorCode::BAD_ARGUMENTS);
        }
        Ok(())
    }
}
