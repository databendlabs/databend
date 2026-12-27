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

use databend_common_ast::ast::FormatTreeNode;
use databend_common_catalog::lock::LockTableOption;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_sql::MetadataRef;
use databend_common_sql::plans::OptimizeCompactBlock;
use databend_common_sql::plans::Plan;
use futures::future::BoxFuture;

use super::OptimizeCompactBlockInterpreter;
use super::OptimizeCompactSegmentInterpreter;
use crate::interpreters::ReclusterTableInterpreter;
use crate::interpreters::RefreshInterpreter;
use crate::physical_plans::PhysicalPlan;
use crate::sessions::QueryContext;

/// Result of non-mutating `EXPLAIN` planning for a table maintenance statement or stage.
pub(crate) enum MaintenanceExplain {
    Physical(PhysicalPlan, MetadataRef),
    Tree(FormatTreeNode<String>),
}

impl MaintenanceExplain {
    fn into_tree(self) -> Result<FormatTreeNode<String>> {
        match self {
            Self::Physical(plan, metadata) => {
                let metadata = metadata.read();
                plan.format(&metadata, Default::default())
            }
            Self::Tree(tree) => Ok(tree),
        }
    }
}

pub(super) fn stage_action_name(stage: &Plan) -> Result<&'static str> {
    match stage {
        Plan::OptimizeCompactBlock { .. } => Ok("COMPACT"),
        Plan::OptimizeCompactSegment(_) => Ok("COMPACT SEGMENT"),
        Plan::ReclusterTable(_) => Ok("RECLUSTER"),
        Plan::Refresh(_) => Ok("REFRESH"),
        _ => Err(ErrorCode::Internal(format!(
            "OPTIMIZE has no stage for the plan {stage:?}"
        ))),
    }
}

/// Plans any maintenance statement (`OPTIMIZE TABLE`, `COMPACT`, `COMPACT SEGMENT`,
/// `RECLUSTER`, `REFRESH`, `OPTIMIZE TABLES`) for `EXPLAIN` without acquiring claims or writing
/// storage objects. Returns `Ok(None)` for non-maintenance plans.
pub(crate) fn explain_maintenance_plan<'a>(
    ctx: &'a Arc<QueryContext>,
    plan: &'a Plan,
) -> BoxFuture<'a, Result<Option<MaintenanceExplain>>> {
    Box::pin(async move {
        let explained = match plan {
            Plan::OptimizeCompactBlock { s_expr } => {
                let compact: OptimizeCompactBlock = s_expr.plan().clone().try_into()?;
                let interpreter = OptimizeCompactBlockInterpreter::try_create(
                    ctx.clone(),
                    compact,
                    LockTableOption::LockWithRetry,
                )?;
                match interpreter.explain_physical_plan().await? {
                    Some((physical_plan, metadata)) => {
                        MaintenanceExplain::Physical(physical_plan, metadata)
                    }
                    None => MaintenanceExplain::Tree(FormatTreeNode::new(
                        "CompactBlockNoOp".to_string(),
                    )),
                }
            }
            Plan::OptimizeCompactSegment(plan) => {
                let interpreter =
                    OptimizeCompactSegmentInterpreter::try_create(ctx.clone(), (**plan).clone())?;
                MaintenanceExplain::Tree(interpreter.explain_tree().await?)
            }
            Plan::ReclusterTable(plan) => {
                let interpreter =
                    ReclusterTableInterpreter::try_create(ctx.clone(), (**plan).clone(), false)?;
                match interpreter.explain_physical_plan().await? {
                    Some((physical_plan, metadata)) => {
                        MaintenanceExplain::Physical(physical_plan, metadata)
                    }
                    None => {
                        MaintenanceExplain::Tree(FormatTreeNode::new("ReclusterNoOp".to_string()))
                    }
                }
            }
            Plan::Refresh(plan) => {
                let interpreter = RefreshInterpreter::try_create(ctx.clone(), (**plan).clone())?;
                interpreter.explain_plan().await?
            }
            Plan::Optimize(plan) => {
                let total = plan.stages.len();
                let mut stage_nodes = Vec::with_capacity(total);
                for (index, stage) in plan.stages.iter().enumerate() {
                    let label = stage_action_name(stage)?;
                    let node = explain_maintenance_plan(ctx, stage)
                        .await?
                        .ok_or_else(|| {
                            ErrorCode::Internal(format!(
                                "OPTIMIZE has no stage for the plan {stage:?}"
                            ))
                        })?
                        .into_tree()?;
                    stage_nodes.push(FormatTreeNode::with_children(
                        format!("Stage {}/{total}: {label}", index + 1),
                        vec![node],
                    ));
                }
                MaintenanceExplain::Tree(FormatTreeNode::with_children(
                    format!("OptimizeTable: {}.{}", plan.database, plan.table),
                    stage_nodes,
                ))
            }
            _ => return Ok(None),
        };
        Ok(Some(explained))
    })
}
