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

use databend_common_ast::ast::BinaryOperator;
use databend_common_ast::ast::ColumnID;
use databend_common_ast::ast::ColumnRef;
use databend_common_ast::ast::CompactTarget;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::Literal;
use databend_common_ast::ast::OptimizeTableAction;
use databend_common_ast::ast::OptimizeTableStmt;
use databend_common_ast::ast::OptimizeTablesStmt;
use databend_common_ast::ast::RefreshStoredColumnStmt;
use databend_common_ast::ast::RefreshTableIndexStmt;
use databend_common_ast::ast::RefreshTarget;
use databend_common_ast::ast::RefreshVirtualColumnStmt;
use databend_common_catalog::table::CompactionLimits;
use databend_common_catalog::table::Table;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::schema::is_materialized_view_engine;

use crate::binder::Binder;
use crate::normalize_identifier;
use crate::plans::MaintenanceAuthPin;
use crate::plans::MaintenanceTarget;
use crate::plans::OptimizeCompactBlockPlan;
use crate::plans::OptimizeCompactSegmentPlan;
use crate::plans::OptimizePlan;
use crate::plans::PinnedTableTarget;
use crate::plans::Plan;
use crate::plans::ReclusterPlan;
use crate::plans::RefreshComponentFilter;
use crate::plans::RefreshPlan;
use crate::plans::RefreshScope;
use crate::plans::RefreshSelection;

impl Binder {
    #[async_backtrace::framed]
    pub(in crate::planner::binder) async fn bind_optimize_table(
        &mut self,
        stmt: &OptimizeTableStmt,
    ) -> Result<Plan> {
        let (catalog, database, table) =
            self.normalize_object_identifier_triple(&stmt.catalog, &stmt.database, &stmt.table);
        let mut loaded_table: Option<Arc<dyn Table>> = None;
        let actions = if stmt.actions.is_empty() {
            let tbl = self.ctx.get_table(&catalog, &database, &table).await?;
            let compact_blocks_only = tbl.optimize_table_compact_blocks_only();
            let is_clustered = tbl.cluster_key_meta().is_some();
            loaded_table = Some(tbl);
            if compact_blocks_only {
                vec![OptimizeTableAction::Compact {
                    target: CompactTarget::Block,
                    limit: None,
                }]
            } else {
                default_actions(is_clustered)
            }
        } else {
            order_actions(&stmt.actions)?
        };
        let needs_table = actions
            .iter()
            .any(|action| matches!(action, OptimizeTableAction::Recluster { .. }));
        if needs_table && loaded_table.is_none() {
            loaded_table = Some(self.ctx.get_table(&catalog, &database, &table).await?);
        }
        let pinned_target = MaintenanceAuthPin::default();

        let mut stages = Vec::with_capacity(actions.len());
        for action in actions {
            stages.push(self.bind_optimize_action(
                &catalog,
                &database,
                &table,
                pinned_target.clone(),
                loaded_table.as_deref(),
                action,
            )?);
        }
        Ok(match stages.len() {
            1 => stages.remove(0),
            _ => Plan::Optimize(Box::new(OptimizePlan {
                catalog,
                database,
                table,
                pinned_target,
                stages,
            })),
        })
    }

    fn bind_optimize_action(
        &self,
        catalog: &str,
        database: &str,
        table: &str,
        pinned_target: MaintenanceAuthPin<PinnedTableTarget>,
        loaded_table: Option<&dyn Table>,
        action: OptimizeTableAction,
    ) -> Result<Plan> {
        let (catalog, database, table) =
            (catalog.to_string(), database.to_string(), table.to_string());
        Ok(match action {
            OptimizeTableAction::Compact {
                target: CompactTarget::Block,
                limit,
            } => Plan::OptimizeCompactBlock(Box::new(OptimizeCompactBlockPlan {
                catalog,
                database,
                table,
                pinned_target,
                limit: CompactionLimits {
                    segment_limit: limit.map(|limit| limit as usize),
                    block_limit: None,
                },
            })),
            OptimizeTableAction::Compact {
                target: CompactTarget::Segment,
                limit,
            } => Plan::OptimizeCompactSegment(Box::new(OptimizeCompactSegmentPlan {
                catalog,
                database,
                table,
                pinned_target,
                num_segment_limit: limit.map(|limit| limit as usize),
            })),
            OptimizeTableAction::Recluster {
                is_final,
                selection,
                limit,
            } => {
                let target_table = loaded_table.ok_or_else(|| {
                    ErrorCode::Internal("RECLUSTER binding requires resolved target table")
                })?;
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
                    pinned_target,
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
                    pinned_target,
                    selection.as_deref(),
                    limit,
                    false,
                )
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
            stmt.limit,
        )))
    }

    pub(in crate::planner::binder) fn bind_refresh_virtual_column(
        &self,
        stmt: &RefreshVirtualColumnStmt,
    ) -> Plan {
        self.refresh_table_plan(
            self.normalize_object_identifier_triple(&stmt.catalog, &stmt.database, &stmt.table),
            RefreshComponentFilter::VirtualColumns {
                overwrite: stmt.overwrite,
            },
            Default::default(),
            stmt.selection.as_deref(),
            // This statement takes LIMIT 0 as no limit.
            stmt.limit.filter(|limit| *limit > 0),
            true,
        )
    }

    pub(in crate::planner::binder) fn bind_refresh_stored_column(
        &self,
        stmt: &RefreshStoredColumnStmt,
    ) -> Plan {
        self.refresh_table_plan(
            self.normalize_object_identifier_triple(&stmt.catalog, &stmt.database, &stmt.table),
            RefreshComponentFilter::StoredColumns {
                columns: self.normalize_object_identifiers(&stmt.columns),
            },
            Default::default(),
            stmt.selection.as_deref(),
            stmt.limit,
            true,
        )
    }

    fn refresh_table_plan(
        &self,
        (catalog, database, table): (String, String, String),
        component: RefreshComponentFilter,
        pinned_target: MaintenanceAuthPin<PinnedTableTarget>,
        selection: Option<&Expr>,
        limit: Option<u64>,
        legacy_scalar_output: bool,
    ) -> Plan {
        Plan::Refresh(Box::new(RefreshPlan {
            scope: RefreshScope::Table {
                catalog,
                database,
                table,
                component,
                pinned_target,
            },
            location_selection: selection.and_then(|s| self.parse_refresh_location_selection(s)),
            selection: selection.cloned(),
            limit,
            legacy_scalar_output,
        }))
    }

    fn parse_refresh_location_selection(&self, expr: &Expr) -> Option<RefreshSelection> {
        let Expr::BinaryOp {
            op: BinaryOperator::Eq,
            left,
            right,
            ..
        } = expr
        else {
            return None;
        };
        [
            (left.as_ref(), right.as_ref()),
            (right.as_ref(), left.as_ref()),
        ]
        .into_iter()
        .find_map(|(col, lit)| {
            let (
                Expr::ColumnRef {
                    column:
                        ColumnRef {
                            database: None,
                            table: None,
                            column: ColumnID::Name(ident),
                        },
                    ..
                },
                Expr::Literal {
                    value: Literal::String(val),
                    ..
                },
            ) = (col, lit)
            else {
                return None;
            };
            match normalize_identifier(ident, &self.name_resolution_ctx)
                .name
                .to_lowercase()
                .as_str()
            {
                "block_location" => Some(RefreshSelection::BlockLocation(val.clone())),
                "segment_location" => Some(RefreshSelection::SegmentLocation(val.clone())),
                _ => None,
            }
        })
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
