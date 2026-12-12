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

use std::collections::BTreeMap;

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

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct ShowOnlineNodesStmt {}

impl SqlFormat for ShowOnlineNodesStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "SHOW ONLINE NODES")
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct ShowWarehousesStmt {}

impl SqlFormat for ShowWarehousesStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "SHOW WAREHOUSES")
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct UseWarehouseStmt {
    pub warehouse: Identifier,
}

impl SqlFormat for UseWarehouseStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "USE WAREHOUSE {}", self.warehouse)
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct CreateWarehouseStmt {
    pub warehouse: Identifier,
    pub node_list: Vec<(Option<String>, u64)>,
    pub options: BTreeMap<String, String>,
}

impl SqlFormat for CreateWarehouseStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "CREATE WAREHOUSE {}", self.warehouse)?;

        if !self.node_list.is_empty() {
            write!(f, "(")?;

            for (idx, (node_group, nodes)) in self.node_list.iter().enumerate() {
                if idx != 0 {
                    write!(f, ",")?;
                }

                write!(f, " ASSIGN {} NODES", nodes)?;

                if let Some(node_group) = node_group {
                    write!(f, " FROM '{}'", node_group)?;
                }
            }

            write!(f, ")")?;
        }

        if !self.options.is_empty() {
            write!(f, " WITH ")?;

            for (idx, (key, value)) in self.options.iter().enumerate() {
                if idx != 0 {
                    write!(f, ",")?;
                }

                write!(f, " {} = '{}'", key, value)?;
            }
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct DropWarehouseStmt {
    pub warehouse: Identifier,
}

impl SqlFormat for DropWarehouseStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "DROP WAREHOUSE {}", self.warehouse)
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct SuspendWarehouseStmt {
    pub warehouse: Identifier,
}

impl SqlFormat for SuspendWarehouseStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "SUSPEND WAREHOUSE {}", self.warehouse)
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct ResumeWarehouseStmt {
    pub warehouse: Identifier,
}

impl SqlFormat for ResumeWarehouseStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "RESUME WAREHOUSE {}", self.warehouse)
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct RenameWarehouseStmt {
    pub warehouse: Identifier,
    pub new_warehouse: Identifier,
}

impl SqlFormat for RenameWarehouseStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(
            f,
            "RENAME WAREHOUSE {} TO {}",
            self.warehouse, self.new_warehouse
        )
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct InspectWarehouseStmt {
    pub warehouse: Identifier,
}

impl SqlFormat for InspectWarehouseStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "INSPECT WAREHOUSE {}", self.warehouse)
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct AddWarehouseClusterStmt {
    pub warehouse: Identifier,
    pub cluster: Identifier,
    pub node_list: Vec<(Option<String>, u64)>,
    pub options: BTreeMap<String, String>,
}

impl SqlFormat for AddWarehouseClusterStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(
            f,
            "ALTER WAREHOUSE {} ADD CLUSTER {}",
            self.warehouse, self.cluster
        )?;

        if !self.node_list.is_empty() {
            write!(f, "(")?;

            for (idx, (node_group, nodes)) in self.node_list.iter().enumerate() {
                if idx != 0 {
                    write!(f, ",")?;
                }

                write!(f, " ASSIGN {} NODES", nodes)?;

                if let Some(node_group) = node_group {
                    write!(f, " FROM '{}'", node_group)?;
                }
            }

            write!(f, ")")?;
        }

        if !self.options.is_empty() {
            write!(f, " WITH ")?;

            for (idx, (key, value)) in self.options.iter().enumerate() {
                if idx != 0 {
                    write!(f, ",")?;
                }

                write!(f, " {} = '{}'", key, value)?;
            }
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct DropWarehouseClusterStmt {
    pub cluster: Identifier,
    pub warehouse: Identifier,
}

impl SqlFormat for DropWarehouseClusterStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(
            f,
            "ALTER WAREHOUSE {} DROP CLUSTER {}",
            self.warehouse, self.cluster
        )
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct RenameWarehouseClusterStmt {
    pub warehouse: Identifier,
    pub cluster: Identifier,
    pub new_cluster: Identifier,
}

impl SqlFormat for RenameWarehouseClusterStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(
            f,
            "ALTER WAREHOUSE {} RENAME CLUSTER {} TO {}",
            self.warehouse, self.cluster, self.new_cluster
        )
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct AssignWarehouseNodesStmt {
    pub warehouse: Identifier,
    pub node_list: Vec<(Identifier, Option<String>, u64)>,
}

impl SqlFormat for AssignWarehouseNodesStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "ALTER WAREHOUSE {} ASSIGN NODES (", self.warehouse)?;

        for (idx, (cluster, group, nodes)) in self.node_list.iter().enumerate() {
            if idx != 0 {
                write!(f, ", ")?;
            }

            write!(f, "ASSIGN {} NODES", nodes)?;

            if let Some(group) = group {
                write!(f, " FROM '{}'", group)?;
            }

            write!(f, " FOR {}", cluster)?;
        }

        write!(f, ")")?;

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct UnassignWarehouseNodesStmt {
    pub warehouse: Identifier,
    pub node_list: Vec<(Identifier, Option<String>, u64)>,
}

impl SqlFormat for UnassignWarehouseNodesStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "ALTER WAREHOUSE {} UNASSIGN NODES (", self.warehouse)?;

        for (idx, (cluster, group, nodes)) in self.node_list.iter().enumerate() {
            if idx != 0 {
                write!(f, ", ")?;
            }

            write!(f, "UNASSIGN {} NODES", nodes)?;

            if let Some(group) = group {
                write!(f, " FROM '{}'", group)?;
            }

            write!(f, " FOR {}", cluster)?;
        }

        write!(f, ")")?;

        Ok(())
    }
}

impl_display_by_sql_format!(
    ShowOnlineNodesStmt,
    ShowWarehousesStmt,
    UseWarehouseStmt,
    CreateWarehouseStmt,
    DropWarehouseStmt,
    SuspendWarehouseStmt,
    ResumeWarehouseStmt,
    RenameWarehouseStmt,
    InspectWarehouseStmt,
    AddWarehouseClusterStmt,
    DropWarehouseClusterStmt,
    RenameWarehouseClusterStmt,
    AssignWarehouseNodesStmt,
    UnassignWarehouseNodesStmt,
);
