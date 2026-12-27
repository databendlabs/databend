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
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;

use super::display::DefaultOperatorHumanizer;
use super::display::FormatOptions;
use super::display::IdHumanizer;
use super::display::MetadataIdHumanizer;
use super::display::TreeHumanizer;
use crate::optimizer::ir::PExpr;
use crate::optimizer::ir::SExpr;
use crate::optimizer::ir::StatContext;
use crate::plans::CreateTablePlan;
use crate::plans::OptimizeCompactBlock;
use crate::plans::OptimizeCompactSegmentPlan;
use crate::plans::Plan;
use crate::plans::ReclusterPlan;
use crate::plans::RefreshComponentFilter;
use crate::plans::RefreshPlan;
use crate::plans::RefreshScope;
use crate::plans::RefreshSelection;

impl SExpr {
    pub(crate) fn to_format_tree<I: IdHumanizer>(&self, ids: &I) -> Result<FormatTreeNode> {
        TreeHumanizer::new(ids, &DefaultOperatorHumanizer).humanize_expr(self)
    }

    pub fn pretty_format(&self, metadata: &crate::Metadata, stats: &StatContext) -> Result<String> {
        let ids = MetadataIdHumanizer::new(metadata, FormatOptions { verbose: false }, stats);
        Ok(self.to_format_tree(&ids)?.format_pretty()?)
    }
}

impl PExpr {
    pub(crate) fn to_format_tree<I: IdHumanizer>(&self, ids: &I) -> Result<FormatTreeNode> {
        TreeHumanizer::new(ids, &DefaultOperatorHumanizer).humanize_expr(self)
    }

    pub fn pretty_format(&self, metadata: &crate::Metadata, stats: &StatContext) -> Result<String> {
        let ids = MetadataIdHumanizer::new(metadata, FormatOptions { verbose: false }, stats);
        Ok(self.to_format_tree(&ids)?.format_pretty()?)
    }
}

impl crate::optimizer::ir::QueryPlan {
    pub(crate) fn to_format_tree<I: IdHumanizer>(&self, id: &I) -> Result<FormatTreeNode> {
        match self {
            Self::Logical(expr) => expr.to_format_tree(id),
            Self::Planned(plan) => plan.expr().to_format_tree(id),
        }
    }
}

impl crate::optimizer::ir::MutationPlan {
    pub(crate) fn to_format_tree<I: IdHumanizer>(&self, id: &I) -> Result<FormatTreeNode> {
        match self {
            Self::Logical(expr) => expr.to_format_tree(id),
            Self::Planned(plan) => plan.to_format_tree(id),
        }
    }
}

impl Plan {
    pub fn format_indent(
        &self,
        options: FormatOptions,
        stat_context: &StatContext,
    ) -> Result<String> {
        match self {
            Plan::Query {
                s_expr, metadata, ..
            } => {
                let metadata = &*metadata.read();
                let humanizer = MetadataIdHumanizer::new(metadata, options, stat_context);
                Ok(s_expr.to_format_tree(&humanizer)?.format_pretty()?)
            }
            Plan::Explain { kind, plan, .. } => {
                let result = plan.format_indent(options, stat_context)?;
                Ok(format!("{:?}:\n{}", kind, result))
            }
            Plan::ExplainAst { .. } => Ok("ExplainAst".to_string()),
            Plan::ExplainSyntax { .. } => Ok("ExplainSyntax".to_string()),
            Plan::ExplainAnalyze { .. } => Ok("ExplainAnalyze".to_string()),
            Plan::ExplainPerf { .. } => Ok("ExplainPerf".to_string()),

            Plan::ReportIssue { .. } => Ok("ReportOptimize".to_string()),

            Plan::CopyIntoTable(_) => Ok("CopyIntoTable".to_string()),
            Plan::CopyIntoLocation(_) => Ok("CopyIntoLocation".to_string()),

            // catalog
            Plan::ShowCreateCatalog(_) => Ok("ShowCreateCatalog".to_string()),
            Plan::CreateCatalog(_) => Ok("CreateCatalog".to_string()),
            Plan::DropCatalog(_) => Ok("DropCatalog".to_string()),
            Plan::UseCatalog(_) => Ok("UseCatalog".to_string()),

            // Databases
            Plan::ShowCreateDatabase(_) => Ok("ShowCreateDatabase".to_string()),
            Plan::CreateDatabase(_) => Ok("CreateDatabase".to_string()),
            Plan::CreateDatabaseFromShare(_) => Ok("CreateDatabaseFromShare".to_string()),
            Plan::DropDatabase(_) => Ok("DropDatabase".to_string()),
            Plan::UndropDatabase(_) => Ok("UndropDatabase".to_string()),
            Plan::RenameDatabase(_) => Ok("RenameDatabase".to_string()),
            Plan::RefreshDatabaseCache(_) => Ok("RefreshDatabaseCache".to_string()),
            Plan::CreateShare(_) => Ok("CreateShare".to_string()),
            Plan::DropShare(_) => Ok("DropShare".to_string()),
            Plan::AlterShare(_) => Ok("AlterShare".to_string()),
            Plan::GrantShare(_) => Ok("GrantShare".to_string()),
            Plan::RevokeShare(_) => Ok("RevokeShare".to_string()),
            Plan::ShowShares(_) => Ok("ShowShares".to_string()),
            Plan::DescShare(_) => Ok("DescShare".to_string()),

            // Tables
            Plan::CreateTable(create_table) => {
                format_create_table(create_table, options, stat_context)
            }
            Plan::ShowCreateTable(_) => Ok("ShowCreateTable".to_string()),
            Plan::DropTable(_) => Ok("DropTable".to_string()),
            Plan::UndropTable(_) => Ok("UndropTable".to_string()),
            Plan::DescribeTable(_) => Ok("DescribeTable".to_string()),
            Plan::RenameTable(_) => Ok("RenameTable".to_string()),
            Plan::SwapTable(_) => Ok("SwapTable".to_string()),
            Plan::ModifyTableComment(_) => Ok("ModifyTableComment".to_string()),
            Plan::ModifyTableConnection(_) => Ok("ModifyTableConnection".to_string()),
            Plan::SetOptions(_) => Ok("SetOptions".to_string()),
            Plan::UnsetOptions(_) => Ok("UnsetOptions".to_string()),
            Plan::RenameTableColumn(_) => Ok("RenameTableColumn".to_string()),
            Plan::AddTableColumn(_) => Ok("AddTableColumn".to_string()),
            Plan::ModifyTableColumn(_) => Ok("ModifyTableColumn".to_string()),
            Plan::DropTableColumn(_) => Ok("DropTableColumn".to_string()),
            Plan::AddTableConstraint(_) => Ok("AddTableConstraint".to_string()),
            Plan::DropTableConstraint(_) => Ok("DropTableConstraint".to_string()),
            Plan::AlterTableClusterKey(_) => Ok("AlterTableClusterKey".to_string()),
            Plan::AlterTablePartitionBy(_) => Ok("AlterTablePartitionBy".to_string()),
            Plan::DropTablePartitionKey(_) => Ok("DropTablePartitionKey".to_string()),
            Plan::DropTableClusterKey(_) => Ok("DropTableClusterKey".to_string()),
            Plan::AlterTableTtl(_) => Ok("AlterTableTtl".to_string()),
            Plan::RefreshTableCache(_) => Ok("RefreshTableCache".to_string()),
            Plan::ReclusterTable(plan) => Ok(format_recluster_plan(plan)),
            Plan::TruncateTable(_) => Ok("TruncateTable".to_string()),
            Plan::Optimize(plan) => {
                let verbose = options.verbose;
                let total = plan.stages.len();
                let children = plan
                    .stages
                    .iter()
                    .enumerate()
                    .map(|(idx, stage)| {
                        let desc = stage.format_indent(FormatOptions { verbose }, stat_context)?;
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
            Plan::OptimizeCompactSegment(plan) => Ok(format_compact_segment_plan(plan)),
            Plan::OptimizeCompactBlock { s_expr } => {
                let compact: OptimizeCompactBlock = s_expr.plan().clone().try_into()?;
                Ok(format_compact_block_plan(&compact))
            }
            Plan::VacuumTable(_) => Ok("VacuumTable".to_string()),
            Plan::VacuumTables(_) => Ok("VacuumTables".to_string()),
            Plan::VacuumAll(_) => Ok("VacuumAll".to_string()),
            Plan::VacuumDropTable(_) => Ok("VacuumDropTable".to_string()),
            Plan::VacuumTemporaryFiles(_) => Ok("VacuumTemporaryFiles".to_string()),
            Plan::AnalyzeTable(_) => Ok("AnalyzeTable".to_string()),
            Plan::ExistsTable(_) => Ok("ExistsTable".to_string()),
            Plan::AddTableRowAccessPolicy(_) => Ok("AddTableRowAccessPolicy".to_string()),
            Plan::DropTableRowAccessPolicy(_) => Ok("DropTableRowAccessPolicy".to_string()),
            Plan::DropAllTableRowAccessPolicies(_) => {
                Ok("DropAllTableRowAccessPolicies".to_string())
            }
            Plan::CreateTableTag(_) => Ok("CreateTableTag".to_string()),
            Plan::DropTableTag(_) => Ok("DropTableTag".to_string()),

            // Views
            Plan::CreateView(_) => Ok("CreateView".to_string()),
            Plan::AlterView(_) => Ok("AlterView".to_string()),
            Plan::DropView(_) => Ok("DropView".to_string()),
            Plan::DescribeView(_) => Ok("DescribeView".to_string()),
            Plan::RefreshLineage(_) => Ok("RefreshLineage".to_string()),

            // Materialized Views
            Plan::CreateMaterializedView(_) => Ok("CreateMaterializedView".to_string()),
            Plan::ShowCreateMaterializedView(_) => Ok("ShowCreateMaterializedView".to_string()),
            Plan::DropMaterializedView(_) => Ok("DropMaterializedView".to_string()),
            Plan::RefreshMaterializedView(_) => Ok("RefreshMaterializedView".to_string()),

            // Streams
            Plan::CreateStream(_) => Ok("CreateStream".to_string()),
            Plan::DropStream(_) => Ok("DropStream".to_string()),

            // Dynamic Tables
            Plan::CreateDynamicTable(_) => Ok("CreateDynamicTable".to_string()),
            Plan::RefreshDynamicTable(_) => Ok("RefreshDynamicTable".to_string()),

            // Indexes
            Plan::CreateTableIndex(_) => Ok("CreateTableIndex".to_string()),
            Plan::DropTableIndex(_) => Ok("DropTableIndex".to_string()),

            // Virtual Columns
            Plan::VacuumVirtualColumn(_) => Ok("VacuumVirtualColumn".to_string()),

            // Refresh
            Plan::Refresh(plan) => Ok(format_refresh_plan(plan)),

            // Insert
            Plan::Insert(_) => Ok("Insert".to_string()),
            Plan::InsertMultiTable(_) => Ok("InsertMultiTable".to_string()),
            Plan::Replace(_) => Ok("Replace".to_string()),
            Plan::DataMutation {
                s_expr, metadata, ..
            } => {
                let metadata = &*metadata.read();
                let humanizer = MetadataIdHumanizer::new(metadata, options, stat_context);
                Ok(format!(
                    "MergeInto:\n{}",
                    s_expr.to_format_tree(&humanizer)?.format_pretty()?
                ))
            }

            // Stages
            Plan::CreateStage(_) => Ok("CreateStage".to_string()),
            Plan::AlterStage(_) => Ok("AlterStage".to_string()),
            Plan::DropStage(_) => Ok("DropStage".to_string()),
            Plan::RemoveStage(_) => Ok("RemoveStage".to_string()),

            // Tags
            Plan::CreateTag(_) => Ok("CreateTag".to_string()),
            Plan::DropTag(_) => Ok("DropTag".to_string()),
            Plan::SetObjectTags(_) => Ok("SetObjectTags".to_string()),
            Plan::UnsetObjectTags(_) => Ok("UnsetObjectTags".to_string()),

            // FileFormat
            Plan::CreateFileFormat(_) => Ok("CreateFileFormat".to_string()),
            Plan::DropFileFormat(_) => Ok("DropFileFormat".to_string()),
            Plan::ShowFileFormats(_) => Ok("ShowFileFormats".to_string()),

            // Account
            Plan::GrantRole(_) => Ok("GrantRole".to_string()),
            Plan::GrantPriv(_) => Ok("GrantPrivilege".to_string()),
            Plan::RevokePriv(_) => Ok("RevokePrivilege".to_string()),
            Plan::RevokeRole(_) => Ok("RevokeRole".to_string()),
            Plan::CreateUser(_) => Ok("CreateUser".to_string()),
            Plan::DropUser(_) => Ok("DropUser".to_string()),
            Plan::CreateUDF(_) => Ok("CreateUDF".to_string()),
            Plan::AlterUDF(_) => Ok("AlterUDF".to_string()),
            Plan::DropUDF(_) => Ok("DropUDF".to_string()),
            Plan::AlterUser(_) => Ok("AlterUser".to_string()),
            Plan::DescUser(_) => Ok("DescUser".to_string()),
            Plan::ShowPublicKeys(_) => Ok("ShowPublicKeys".to_string()),
            Plan::CreateRole(_) => Ok("CreateRole".to_string()),
            Plan::DropRole(_) => Ok("DropRole".to_string()),
            Plan::Presign(_) => Ok("Presign".to_string()),

            Plan::Set(_) => Ok("Set".to_string()),
            Plan::Unset(_) => Ok("Unset".to_string()),
            Plan::SetRole(_) => Ok("SetRole".to_string()),
            Plan::SetSecondaryRoles(_) => Ok("SetSecondaryRoles".to_string()),
            Plan::UseDatabase(_) => Ok("UseDatabase".to_string()),
            Plan::Kill(_) => Ok("Kill".to_string()),

            Plan::RevertTable(_) => Ok("RevertTable".to_string()),

            // data mask
            Plan::CreateDatamaskPolicy(_) => Ok("CreateDatamaskPolicy".to_string()),
            Plan::DropDatamaskPolicy(_) => Ok("DropDatamaskPolicy".to_string()),
            Plan::DescDatamaskPolicy(_) => Ok("DescDatamaskPolicy".to_string()),

            // row policy
            Plan::CreateRowAccessPolicy(_) => Ok("CreateRowAccessPolicy".to_string()),
            Plan::DropRowAccessPolicy(_) => Ok("DropRowAccessPolicy".to_string()),
            Plan::DescRowAccessPolicy(_) => Ok("DescRowAccessPolicy".to_string()),

            // network policy
            Plan::CreateNetworkPolicy(_) => Ok("CreateNetworkPolicy".to_string()),
            Plan::AlterNetworkPolicy(_) => Ok("AlterNetworkPolicy".to_string()),
            Plan::DropNetworkPolicy(_) => Ok("DropNetworkPolicy".to_string()),
            Plan::DescNetworkPolicy(_) => Ok("DescNetworkPolicy".to_string()),
            Plan::ShowNetworkPolicies(_) => Ok("ShowNetworkPolicies".to_string()),

            // password policy
            Plan::CreatePasswordPolicy(_) => Ok("CreatePasswordPolicy".to_string()),
            Plan::AlterPasswordPolicy(_) => Ok("AlterPasswordPolicy".to_string()),
            Plan::DropPasswordPolicy(_) => Ok("DropPasswordPolicy".to_string()),
            Plan::DescPasswordPolicy(_) => Ok("DescPasswordPolicy".to_string()),

            // task
            Plan::CreateTask(_) => Ok("CreateTask".to_string()),
            Plan::DropTask(_) => Ok("DropTask".to_string()),
            Plan::AlterTask(_) => Ok("AlterTask".to_string()),
            Plan::DescribeTask(_) => Ok("DescribeTask".to_string()),
            Plan::ExecuteTask(_) => Ok("ExecuteTask".to_string()),
            Plan::ShowTasks(_) => Ok("ShowTasks".to_string()),

            // task
            Plan::ExternalAccess(stmt) => Ok(stmt.to_string()),
            Plan::CreateConnection(_) => Ok("CreateConnection".to_string()),
            Plan::DescConnection(_) => Ok("DescConnection".to_string()),
            Plan::DropConnection(_) => Ok("DropConnection".to_string()),
            Plan::ShowCreateConnection(_) => Ok("ShowCreateConnection".to_string()),
            Plan::ShowConnections(_) => Ok("ShowConnections".to_string()),
            Plan::Begin => Ok("Begin".to_string()),
            Plan::Commit => Ok("commit".to_string()),
            Plan::Abort => Ok("Abort".to_string()),

            // Notification
            Plan::CreateNotification(_) => Ok("CreateNotification".to_string()),
            Plan::DropNotification(_) => Ok("DropNotification".to_string()),
            Plan::DescNotification(_) => Ok("DescNotification".to_string()),
            Plan::AlterNotification(_) => Ok("AlterNotification".to_string()),

            // Stored procedures
            Plan::ExecuteImmediate(_) => Ok("ExecuteImmediate".to_string()),
            Plan::CreateProcedure(_) => Ok("CreateProcedure".to_string()),
            Plan::DropProcedure(_) => Ok("DropProcedure".to_string()),
            Plan::DescProcedure(_) => Ok("DescProcedure".to_string()),
            Plan::CallProcedure(_) => Ok("CallProcedure".to_string()),
            // Plan::ShowCreateProcedure(_) => Ok("ShowCreateProcedure".to_string()),
            // Plan::RenameProcedure(_) => Ok("ProcedureDatabase".to_string()),

            // sequence
            Plan::CreateSequence(_) => Ok("CreateSequence".to_string()),
            Plan::DropSequence(_) => Ok("DropSequence".to_string()),
            Plan::DescSequence(_) => Ok("DescSequence".to_string()),

            Plan::System(_) => Ok("System".to_string()),

            Plan::ShowWarehouses => Ok("ShowWarehouses".to_string()),
            Plan::ShowWorkers => Ok("ShowWorkers".to_string()),
            Plan::ShowOnlineNodes => Ok("ShowOnlineNodes".to_string()),
            Plan::DropWarehouse(_) => Ok("DropWarehouse".to_string()),
            Plan::DropWorker(_) => Ok("DropWorker".to_string()),
            Plan::ResumeWarehouse(_) => Ok("ResumeWarehouse".to_string()),
            Plan::SuspendWarehouse(_) => Ok("SuspendWarehouse".to_string()),
            Plan::RenameWarehouse(_) => Ok("RenameWarehouse".to_string()),
            Plan::InspectWarehouse(_) => Ok("InspectWarehouse".to_string()),
            Plan::DropWarehouseCluster(_) => Ok("DropWarehouseCluster".to_string()),
            Plan::RenameWarehouseCluster(_) => Ok("RenameWarehouseCluster".to_string()),
            Plan::CreateWarehouse(_) => Ok("CreateWarehouse".to_string()),
            Plan::CreateWorker(_) => Ok("CreateWorker".to_string()),
            Plan::UseWarehouse(_) => Ok("UseWarehouse".to_string()),
            Plan::AddWarehouseCluster(_) => Ok("AddWarehouseCluster".to_string()),
            Plan::AssignWarehouseNodes(_) => Ok("AddWarehouseClusterNode".to_string()),
            Plan::UnassignWarehouseNodes(_) => Ok("DropWarehouseClusterNode".to_string()),
            Plan::AlterWorker(_) => Ok("AlterWorker".to_string()),
            Plan::ShowWorkloadGroups => Ok("ShowWorkloadGroups".to_string()),
            Plan::CreateWorkloadGroup(_) => Ok("CreateWorkloadGroup".to_string()),
            Plan::DropWorkloadGroup(_) => Ok("DropWorkloadGroup".to_string()),
            Plan::RenameWorkloadGroup(_) => Ok("RenameWorkloadGroup".to_string()),
            Plan::SetWorkloadGroupQuotas(_) => Ok("SetWorkloadGroupQuotas".to_string()),
            Plan::UnsetWorkloadGroupQuotas(_) => Ok("UnsetWorkloadGroupQuotas".to_string()),
            Plan::AlterRole(_) => Ok("AlterRole".to_string()),
            Plan::AlterDatabase(_) => Ok("AlterDatabase".to_string()),
        }
    }
}

fn format_create_table(
    create_table: &CreateTablePlan,
    options: FormatOptions,
    stat_context: &StatContext,
) -> Result<String> {
    match &create_table.as_select {
        Some(plan) => match plan.as_ref() {
            Plan::Query {
                s_expr, metadata, ..
            } => {
                let metadata = &*metadata.read();
                let humanizer = MetadataIdHumanizer::new(metadata, options, stat_context);
                let res = s_expr.to_format_tree(&humanizer)?;
                Ok(
                    FormatTreeNode::with_children("CreateTableAsSelect".to_string(), vec![res])
                        .format_pretty()?,
                )
            }
            _ => Err(ErrorCode::Internal("Invalid create table plan")),
        },
        None => Ok("CreateTable".to_string()),
    }
}

fn format_compact_block_plan(plan: &OptimizeCompactBlock) -> String {
    let mut parts = Vec::new();
    if let Some(limit) = plan.limit.segment_limit {
        parts.push(format!("segment_limit={limit}"));
    }
    if let Some(limit) = plan.limit.block_limit {
        parts.push(format!("block_limit={limit}"));
    }
    let target = format!("{}.{}.{}", plan.catalog, plan.database, plan.table);
    if parts.is_empty() {
        format!("OptimizeCompactBlock: {target}")
    } else {
        format!("OptimizeCompactBlock: {target} ({})", parts.join(", "))
    }
}

fn format_compact_segment_plan(plan: &OptimizeCompactSegmentPlan) -> String {
    let target = format!("{}.{}.{}", plan.catalog, plan.database, plan.table);
    match plan.num_segment_limit {
        Some(limit) => format!("OptimizeCompactSegment: {target} (limit={limit})"),
        None => format!("OptimizeCompactSegment: {target}"),
    }
}

fn format_recluster_plan(plan: &ReclusterPlan) -> String {
    let mut parts = vec![format!("final={}", plan.is_final)];
    if let Some(selection) = &plan.selection {
        parts.push(format!("where={selection}"));
    }
    if let Some(limit) = plan.limit {
        parts.push(format!("limit={limit}"));
    }
    format!(
        "ReclusterTable: {}.{}.{} ({})",
        plan.catalog,
        plan.database,
        plan.table,
        parts.join(", ")
    )
}

fn format_refresh_component(component: &RefreshComponentFilter) -> String {
    match component {
        RefreshComponentFilter::All => "ALL".to_string(),
        RefreshComponentFilter::StoredColumns { columns } if columns.is_empty() => {
            "STORED COLUMN (ALL)".to_string()
        }
        RefreshComponentFilter::StoredColumns { columns } => {
            format!("STORED COLUMN ({})", columns.join(", "))
        }
        RefreshComponentFilter::Indexes {
            names,
            expected_type,
            ..
        } => {
            let prefix = match expected_type {
                Some(index_type) => format!("{index_type} INDEX"),
                None => "INDEX".to_string(),
            };
            if names.is_empty() {
                format!("{prefix} (ALL)")
            } else {
                format!("{prefix} ({})", names.join(", "))
            }
        }
        RefreshComponentFilter::VirtualColumns { overwrite: true } => {
            "VIRTUAL COLUMN (overwrite=true)".to_string()
        }
        RefreshComponentFilter::VirtualColumns { overwrite: false } => "VIRTUAL COLUMN".to_string(),
    }
}

fn format_refresh_plan(plan: &RefreshPlan) -> String {
    match &plan.scope {
        RefreshScope::Table {
            catalog,
            database,
            table,
            component,
            ..
        } => {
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
            format!(
                "Refresh: {catalog}.{database}.{table} ({})",
                parts.join(", ")
            )
        }
        RefreshScope::Tables {
            catalog, database, ..
        } => {
            let scope = match database {
                Some(db) => format!("{catalog}.{db}"),
                None => format!("{catalog}.*"),
            };
            match plan.limit {
                Some(limit) => format!("RefreshTables: {scope} (limit={limit})"),
                None => format!("RefreshTables: {scope}"),
            }
        }
    }
}
