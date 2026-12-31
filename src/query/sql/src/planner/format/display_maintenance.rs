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

use databend_common_ast::ast::FormatTreeNode;
use databend_common_exception::Result;

use super::display::FormatOptions;
use crate::optimizer::ir::StatContext;
use crate::plans::OptimizeCompactBlockPlan;
use crate::plans::OptimizeCompactSegmentPlan;
use crate::plans::OptimizePlan;
use crate::plans::ReclusterPlan;
use crate::plans::RefreshComponentFilter;
use crate::plans::RefreshPlan;
use crate::plans::RefreshScope;
use crate::plans::RefreshSelection;

fn format_plan_line(name: &str, target: &str, parts: &[String]) -> String {
    if parts.is_empty() {
        format!("{name}: {target}")
    } else {
        format!("{name}: {target} ({})", parts.join(", "))
    }
}

fn format_named_filter(prefix: &str, names: &[String]) -> String {
    if names.is_empty() {
        format!("{prefix} (ALL)")
    } else {
        format!("{prefix} ({})", names.join(", "))
    }
}

pub(super) fn format_optimize_plan(
    plan: &OptimizePlan,
    options: FormatOptions,
    stat_context: &StatContext,
) -> Result<String> {
    let total = plan.stages.len();
    let children = plan
        .stages
        .iter()
        .enumerate()
        .map(|(idx, stage)| {
            let desc = stage.format_indent(options.clone(), stat_context)?;
            Ok(FormatTreeNode::new(format!(
                "Stage {}/{total}: {desc}",
                idx + 1
            )))
        })
        .collect::<Result<Vec<_>>>()?;
    let root = FormatTreeNode::with_children(
        format!(
            "OptimizeTable: {}.{}.{}",
            plan.catalog, plan.database, plan.table
        ),
        children,
    );
    Ok(root.format_pretty()?.trim_end().to_string())
}

pub(super) fn format_compact_block_plan(plan: &OptimizeCompactBlockPlan) -> String {
    let mut parts = Vec::new();
    if let Some(limit) = plan.limit.segment_limit {
        parts.push(format!("segment_limit={limit}"));
    }
    if let Some(limit) = plan.limit.block_limit {
        parts.push(format!("block_limit={limit}"));
    }
    format_plan_line(
        "OptimizeCompactBlock",
        &format!("{}.{}.{}", plan.catalog, plan.database, plan.table),
        &parts,
    )
}

pub(super) fn format_compact_segment_plan(plan: &OptimizeCompactSegmentPlan) -> String {
    let parts: Vec<_> = plan
        .num_segment_limit
        .map(|limit| format!("limit={limit}"))
        .into_iter()
        .collect();
    format_plan_line(
        "OptimizeCompactSegment",
        &format!("{}.{}.{}", plan.catalog, plan.database, plan.table),
        &parts,
    )
}

pub(super) fn format_recluster_plan(plan: &ReclusterPlan) -> String {
    let mut parts = vec![format!("final={}", plan.is_final)];
    if let Some(selection) = &plan.selection {
        parts.push(format!("where={selection}"));
    }
    if let Some(limit) = plan.limit {
        parts.push(format!("limit={limit}"));
    }
    format_plan_line(
        "ReclusterTable",
        &format!("{}.{}.{}", plan.catalog, plan.database, plan.table),
        &parts,
    )
}

fn format_refresh_component(component: &RefreshComponentFilter) -> String {
    match component {
        RefreshComponentFilter::All => "ALL".to_string(),
        RefreshComponentFilter::StoredColumns { columns } => {
            format_named_filter("STORED COLUMN", columns)
        }
        RefreshComponentFilter::Indexes {
            names,
            expected_type,
        } => {
            let prefix = match expected_type {
                Some(index_type) => format!("{index_type} INDEX"),
                None => "INDEX".to_string(),
            };
            format_named_filter(&prefix, names)
        }
        RefreshComponentFilter::VirtualColumns { overwrite: true } => {
            "VIRTUAL COLUMN (overwrite=true)".to_string()
        }
        RefreshComponentFilter::VirtualColumns { overwrite: false } => "VIRTUAL COLUMN".to_string(),
    }
}

pub(super) fn format_refresh_plan(plan: &RefreshPlan) -> String {
    let target = plan.scope.display_target();
    match &plan.scope {
        RefreshScope::Table { component, .. } => {
            let mut parts = vec![format!(
                "components={}",
                format_refresh_component(component)
            )];
            if let Some(loc) = &plan.location_selection {
                match loc {
                    RefreshSelection::SegmentLocation(s) => {
                        parts.push(format!("location=segment('{s}')"));
                    }
                    RefreshSelection::BlockLocation(b) => {
                        parts.push(format!("location=block('{b}')"));
                    }
                }
            } else if let Some(selection) = &plan.selection {
                parts.push(format!("where={selection}"));
            }
            if let Some(limit) = plan.limit {
                parts.push(format!("limit={limit}"));
            }
            if plan.legacy_scalar_output {
                parts.push("output=legacy_scalar".to_string());
            }
            format_plan_line("Refresh", &target, &parts)
        }
        RefreshScope::Tables { .. } => {
            let parts: Vec<_> = plan
                .limit
                .map(|limit| format!("limit={limit}"))
                .into_iter()
                .collect();
            format_plan_line("RefreshTables", &target, &parts)
        }
    }
}
