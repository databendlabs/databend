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

use std::fmt::Display;
use std::fmt::Formatter;

use databend_common_ast_visit_derive::Walk;
use databend_common_ast_visit_derive::WalkMut;
use derive_visitor::Drive;
use derive_visitor::DriveMut;

use crate::ast::Expr;
use crate::ast::Identifier;
use crate::ast::write_comma_separated_list;
use crate::ast::write_dot_separated_list;

/// `OPTIMIZE TABLE <table> [<action> [, ...]]`.
#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct OptimizeTableStmt {
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub table: Identifier,
    /// Empty to choose the actions from the layout of the table.
    pub actions: Vec<OptimizeTableAction>,
}

impl Display for OptimizeTableStmt {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "OPTIMIZE TABLE ")?;
        write_dot_separated_list(
            f,
            self.catalog
                .iter()
                .chain(&self.database)
                .chain(Some(&self.table)),
        )?;
        if !self.actions.is_empty() {
            write!(f, " ")?;
            write_comma_separated_list(f, &self.actions)?;
        }
        Ok(())
    }
}

/// `OPTIMIZE TABLES [FROM <database>] REFRESH [LIMIT <n>]`.
///
/// Only the refresh applies to many tables at once: it never rewrites their data.
#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct OptimizeTablesStmt {
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub limit: Option<u64>,
}

impl Display for OptimizeTablesStmt {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "OPTIMIZE TABLES")?;
        if let Some(database) = &self.database {
            write!(f, " FROM ")?;
            write_dot_separated_list(f, self.catalog.iter().chain(Some(database)))?;
        }
        write!(f, " REFRESH")?;
        write_limit(f, self.limit)
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub enum OptimizeTableAction {
    /// Merges small blocks, or only the segments that list them.
    Compact {
        target: CompactTarget,
        limit: Option<u64>,
    },
    /// Rewrites blocks in the order of the cluster key.
    Recluster {
        is_final: bool,
        selection: Option<Box<Expr>>,
        limit: Option<u64>,
    },
    /// Builds the derived data that existing blocks miss, without rewriting them.
    Refresh {
        target: RefreshTarget,
        selection: Option<Box<Expr>>,
        limit: Option<u64>,
    },
}

impl Display for OptimizeTableAction {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        match self {
            OptimizeTableAction::Compact { target, limit } => {
                match target {
                    CompactTarget::Block => write!(f, "COMPACT")?,
                    CompactTarget::Segment => write!(f, "COMPACT SEGMENT")?,
                }
                write_limit(f, *limit)
            }
            OptimizeTableAction::Recluster {
                is_final,
                selection,
                limit,
            } => {
                write!(f, "RECLUSTER")?;
                if *is_final {
                    write!(f, " FINAL")?;
                }
                write_selection(f, selection)?;
                write_limit(f, *limit)
            }
            OptimizeTableAction::Refresh {
                target,
                selection,
                limit,
            } => {
                write!(f, "REFRESH{target}")?;
                write_selection(f, selection)?;
                write_limit(f, *limit)
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub enum CompactTarget {
    Block,
    Segment,
}

/// The derived data that a refresh builds. An empty name list selects all of the kind.
#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub enum RefreshTarget {
    All,
    Index { names: Vec<Identifier> },
    StoredColumn { names: Vec<Identifier> },
    VirtualColumn { overwrite: bool },
}

impl Display for RefreshTarget {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        let names = match self {
            RefreshTarget::All => return Ok(()),
            RefreshTarget::Index { names } => {
                write!(f, " INDEX")?;
                names
            }
            RefreshTarget::StoredColumn { names } => {
                write!(f, " STORED COLUMN")?;
                names
            }
            RefreshTarget::VirtualColumn { overwrite } => {
                write!(f, " VIRTUAL COLUMN")?;
                if *overwrite {
                    write!(f, " OVERWRITE")?;
                }
                return Ok(());
            }
        };
        if !names.is_empty() {
            write!(f, " (")?;
            write_comma_separated_list(f, names)?;
            write!(f, ")")?;
        }
        Ok(())
    }
}

fn write_selection(f: &mut Formatter, selection: &Option<Box<Expr>>) -> std::fmt::Result {
    match selection {
        Some(selection) => write!(f, " WHERE {selection}"),
        None => Ok(()),
    }
}

fn write_limit(f: &mut Formatter, limit: Option<u64>) -> std::fmt::Result {
    match limit {
        Some(limit) => write!(f, " LIMIT {limit}"),
        None => Ok(()),
    }
}
