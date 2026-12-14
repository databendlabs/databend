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
use std::time::Duration;

use databend_common_ast_visit_derive::Walk;
use databend_common_ast_visit_derive::WalkMut;
use databend_common_ast_visit_derive::write;
use derive_visitor::Drive;
use derive_visitor::DriveMut;

use crate::ast::CreateOption;
use crate::ast::Expr;
use crate::ast::FormatResult;
use crate::ast::Identifier;
use crate::ast::Query;
use crate::ast::SqlFormat;
use crate::ast::SqlWriter;
use crate::ast::TableIndexType;
use crate::ast::TableReference;
use crate::ast::TimeTravelPoint;
use crate::ast::TypeName;
use crate::ast::UriLocation;
use crate::ast::format::impl_display_by_sql_format;
use crate::ast::quote::QuotedString;
use crate::ast::statements::constraint::ConstraintType;
use crate::ast::statements::show::ShowLimit;
use crate::ast::write_comma_separated_list;
use crate::ast::write_comma_separated_string_map;
use crate::ast::write_dot_separated_list;
use crate::ast::write_space_separated_string_map;

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct ShowTablesStmt {
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub full: bool,
    pub limit: Option<ShowLimit>,
    pub with_history: bool,
}

impl SqlFormat for ShowTablesStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "SHOW")?;
        if self.full {
            write!(f, " FULL")?;
        }
        write!(f, " TABLES")?;
        if self.with_history {
            write!(f, " HISTORY")?;
        }
        if let Some(database) = &self.database {
            write!(f, " FROM ")?;
            if let Some(catalog) = &self.catalog {
                write!(f, "{catalog}.",)?;
            }
            write!(f, "{database}")?;
        }
        if let Some(limit) = &self.limit {
            write!(f, " {limit}")?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub struct ShowCreateTableStmt {
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub table: Identifier,
    pub with_quoted_ident: bool,
}

impl SqlFormat for ShowCreateTableStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "SHOW CREATE TABLE ")?;
        write_dot_separated_list(
            f,
            self.catalog
                .iter()
                .chain(&self.database)
                .chain(Some(&self.table)),
        )?;
        if self.with_quoted_ident {
            write!(f, " WITH QUOTED_IDENTIFIERS")?
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct ShowTablesStatusStmt {
    pub database: Option<Identifier>,
    pub limit: Option<ShowLimit>,
}

impl SqlFormat for ShowTablesStatusStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "SHOW TABLE STATUS")?;
        if let Some(database) = &self.database {
            write!(f, " FROM {database}")?;
        }
        if let Some(limit) = &self.limit {
            write!(f, " {limit}")?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct ShowDropTablesStmt {
    pub database: Option<Identifier>,
    pub limit: Option<ShowLimit>,
}

impl SqlFormat for ShowDropTablesStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "SHOW DROP TABLES")?;
        if let Some(database) = &self.database {
            write!(f, " FROM {database}")?;
        }
        if let Some(limit) = &self.limit {
            write!(f, " {limit}")?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub enum ClusterType {
    Linear,
    Hilbert,
}

impl SqlFormat for ClusterType {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            ClusterType::Linear => write!(f, "LINEAR"),
            ClusterType::Hilbert => write!(f, "HILBERT"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct ClusterOption {
    pub cluster_type: ClusterType,
    pub cluster_exprs: Vec<Expr>,
}

impl SqlFormat for ClusterOption {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self.cluster_type {
            ClusterType::Linear => write!(f, "CLUSTER BY (")?,
            ClusterType::Hilbert => write!(f, "CLUSTER BY HILBERT(")?,
        }
        write_comma_separated_list(f, &self.cluster_exprs)?;
        write!(f, ")")
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct CreateTableStmt {
    pub create_option: CreateOption,
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub table: Identifier,
    pub source: Option<CreateTableSource>,
    pub engine: Option<Engine>,
    pub uri_location: Option<UriLocation>,
    pub cluster_by: Option<ClusterOption>,
    /// Row-level TTL expression, e.g. `TTL event_time + INTERVAL 30 DAY`.
    pub ttl: Option<Expr>,
    pub table_options: BTreeMap<String, String>,
    pub partition_by: Option<Vec<Expr>>,
    pub table_properties: Option<BTreeMap<String, String>>,
    pub as_query: Option<Box<Query>>,
    pub table_type: TableType,
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub enum TableType {
    Normal,
    Transient,
    Temporary,
}

impl SqlFormat for CreateTableStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "CREATE")?;
        if let CreateOption::CreateOrReplace = self.create_option {
            write!(f, " OR REPLACE")?;
        }
        match self.table_type {
            TableType::Normal => {}
            TableType::Transient => write!(f, " TRANSIENT")?,
            TableType::Temporary => write!(f, " TEMPORARY")?,
        };
        write!(f, " TABLE")?;
        if let CreateOption::CreateIfNotExists = self.create_option {
            write!(f, " IF NOT EXISTS")?;
        }
        write!(f, " ")?;
        write_dot_separated_list(
            f,
            self.catalog
                .iter()
                .chain(&self.database)
                .chain(Some(&self.table)),
        )?;

        if let Some(source) = &self.source {
            write!(f, " {source}")?;
        }

        if let Some(engine) = &self.engine {
            write!(f, " ENGINE = {engine}")?;
        }

        if let Some(uri_location) = &self.uri_location {
            write!(f, " {uri_location}")?;
        }

        if let Some(partition_by) = &self.partition_by {
            write!(f, " PARTITION BY(")?;
            write_comma_separated_list(f, partition_by)?;
            write!(f, ")")?;
        }

        if let Some(cluster_by) = &self.cluster_by {
            write!(f, " {cluster_by}")?;
        }

        if let Some(ttl) = &self.ttl {
            write!(f, " TTL {ttl}")?;
        }

        // Format table options
        if !self.table_options.is_empty() {
            write!(f, " ")?;
            write_space_separated_string_map(f, &self.table_options)?;
        }

        if let Some(table_properties) = &self.table_properties {
            write!(f, " PROPERTIES(")?;
            write_space_separated_string_map(f, table_properties)?;
            write!(f, ")")?;
        }

        if let Some(as_query) = &self.as_query {
            write!(f, " AS {as_query}")?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct AttachTableStmt {
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub table: Identifier,
    pub columns_opt: Option<Vec<Identifier>>,
    pub uri_location: UriLocation,
}

impl SqlFormat for AttachTableStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "ATTACH TABLE ")?;
        write_dot_separated_list(
            f,
            self.catalog
                .iter()
                .chain(&self.database)
                .chain(Some(&self.table)),
        )?;

        if let Some(cols) = &self.columns_opt {
            write!(f, " (")?;
            write_comma_separated_list(f, cols.iter())?;
            write!(f, ")")?;
        }

        write!(f, " {}", self.uri_location)?;

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub enum CreateTableSource {
    Columns {
        columns: Vec<ColumnDefinition>,
        opt_table_indexes: Option<Vec<TableIndexDefinition>>,
        opt_column_constraints: Option<Vec<ConstraintDefinition>>,
        opt_table_constraints: Option<Vec<ConstraintDefinition>>,
    },
    Like {
        catalog: Option<Identifier>,
        database: Option<Identifier>,
        table: Identifier,
    },
    Clone {
        catalog: Option<Identifier>,
        database: Option<Identifier>,
        table: Identifier,
        travel_point: Option<TimeTravelPoint>,
    },
}

impl SqlFormat for CreateTableSource {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            // `column_constraints` are not displayed, but are displayed by column
            CreateTableSource::Columns {
                columns,
                opt_table_indexes,
                opt_column_constraints: _column_constraints,
                opt_table_constraints: table_constraints,
            } => {
                write!(f, "(")?;
                write_comma_separated_list(f, columns)?;
                if let Some(table_indexes) = opt_table_indexes {
                    write!(f, ", ")?;
                    write_comma_separated_list(f, table_indexes)?;
                }
                if let Some(constraints) = table_constraints {
                    write!(f, ", ")?;
                    write_comma_separated_list(f, constraints)?;
                }
                write!(f, ")")
            }
            CreateTableSource::Like {
                catalog,
                database,
                table,
            } => {
                write!(f, "LIKE ")?;
                write_dot_separated_list(f, catalog.iter().chain(database).chain(Some(table)))
            }
            CreateTableSource::Clone {
                catalog,
                database,
                table,
                travel_point,
            } => {
                write!(f, "CLONE ")?;
                write_dot_separated_list(f, catalog.iter().chain(database).chain(Some(table)))?;
                if let Some(point) = travel_point {
                    write!(f, " AT {point}")?;
                }
                Ok(())
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub struct DescribeTableStmt {
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub table: Identifier,
}

impl SqlFormat for DescribeTableStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "DESCRIBE ")?;
        write_dot_separated_list(
            f,
            self.catalog
                .iter()
                .chain(self.database.iter().chain(Some(&self.table))),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub struct DropTableStmt {
    pub if_exists: bool,
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub table: Identifier,
    pub all: bool,
}

impl SqlFormat for DropTableStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "DROP TABLE ")?;
        if self.if_exists {
            write!(f, "IF EXISTS ")?;
        }
        write_dot_separated_list(
            f,
            self.catalog
                .iter()
                .chain(&self.database)
                .chain(Some(&self.table)),
        )?;
        if self.all {
            write!(f, " ALL")?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub struct UndropTableStmt {
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub table: Identifier,
}

impl SqlFormat for UndropTableStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "UNDROP TABLE ")?;
        write_dot_separated_list(
            f,
            self.catalog
                .iter()
                .chain(&self.database)
                .chain(Some(&self.table)),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct AlterTableStmt {
    pub if_exists: bool,
    pub table_reference: TableReference,
    pub action: AlterTableAction,
}

impl SqlFormat for AlterTableStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "ALTER TABLE")?;
        if self.if_exists {
            write!(f, " IF EXISTS")?;
        }
        write!(f, " {}", self.table_reference)?;
        write!(f, " {}", self.action)
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub enum AlterTableAction {
    RenameTable {
        new_table: Identifier,
    },
    SwapWith {
        target_table: Identifier,
    },
    AddColumn {
        if_not_exists: bool,
        column: ColumnDefinition,
        option: AddColumnOption,
    },
    RenameColumn {
        old_column: Identifier,
        new_column: Identifier,
    },
    ModifyTableComment {
        new_comment: String,
    },
    ModifyColumn {
        action: ModifyColumnAction,
    },
    AddConstraint {
        constraint: ConstraintDefinition,
    },
    DropConstraint {
        constraint_name: Identifier,
    },
    // (column name id, policy name)
    AddRowAccessPolicy {
        columns: Vec<Identifier>,
        policy: Identifier,
    },
    // policy name
    DropRowAccessPolicy {
        policy: Identifier,
    },
    DropAllRowAccessPolicies,
    DropColumn {
        column: Identifier,
    },
    AlterTableClusterKey {
        cluster_by: ClusterOption,
    },
    AlterTablePartitionBy {
        partition_by: Vec<Expr>,
    },
    DropTablePartitionKey,
    DropTableClusterKey,
    /// `ALTER TABLE ... SET TTL <expr>` sets or replaces the TTL definition.
    SetTableTtl {
        ttl: Expr,
    },
    /// `ALTER TABLE ... REMOVE TTL`.
    ///
    /// `DROP TTL` is intentionally not accepted: `DROP <ident>` already means
    /// dropping a column, so it would be ambiguous with a column named `ttl`.
    RemoveTableTtl,
    /// Apply the current TTL definition to existing rows.
    MaterializeTableTtl,
    FlashbackTo {
        point: TimeTravelPoint,
    },
    SetOptions {
        set_options: BTreeMap<String, String>,
    },
    UnsetOptions {
        targets: Vec<Identifier>,
    },
    RefreshTableCache,
    ModifyConnection {
        new_connection: BTreeMap<String, String>,
    },
    CreateTableTag {
        spec: CreateTableRefSpec,
    },
    DropTableTag {
        tag_name: Identifier,
    },
}

impl SqlFormat for AlterTableAction {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            AlterTableAction::SetOptions { set_options } => {
                write!(f, "SET OPTIONS (")?;
                write_comma_separated_string_map(f, set_options)?;
                write!(f, ")")?;
            }
            AlterTableAction::RenameTable { new_table } => {
                write!(f, "RENAME TO {new_table}")?;
            }
            AlterTableAction::SwapWith { target_table } => {
                write!(f, "SWAP WITH {target_table}")?;
            }
            AlterTableAction::ModifyTableComment { new_comment } => {
                write!(f, "COMMENT={}", QuotedString(new_comment, '\''))?;
            }
            AlterTableAction::RenameColumn {
                old_column,
                new_column,
            } => {
                write!(f, "RENAME COLUMN {old_column} TO {new_column}")?;
            }
            AlterTableAction::AddColumn {
                if_not_exists,
                column,
                option,
            } => {
                write!(f, "ADD COLUMN ")?;
                if *if_not_exists {
                    write!(f, "IF NOT EXISTS ")?;
                }
                write!(f, "{column}{option}")?;
            }
            AlterTableAction::AddConstraint { constraint } => {
                write!(f, "ADD {}", constraint)?;
            }
            AlterTableAction::DropConstraint { constraint_name } => {
                write!(f, "DROP CONSTRAINT {}", constraint_name)?;
            }
            AlterTableAction::ModifyColumn { action } => {
                write!(f, "MODIFY COLUMN {action}")?;
            }
            AlterTableAction::DropColumn { column } => {
                write!(f, "DROP COLUMN {column}")?;
            }
            AlterTableAction::AlterTableClusterKey { cluster_by } => {
                write!(f, "{cluster_by}")?;
            }
            AlterTableAction::AlterTablePartitionBy { partition_by } => {
                write!(f, "PARTITION BY (")?;
                write_comma_separated_list(f, partition_by)?;
                write!(f, ")")?;
            }
            AlterTableAction::DropTablePartitionKey => {
                write!(f, "DROP PARTITION KEY")?;
            }
            AlterTableAction::DropTableClusterKey => {
                write!(f, "DROP CLUSTER KEY")?;
            }
            AlterTableAction::SetTableTtl { ttl } => {
                write!(f, "SET TTL {ttl}")?;
            }
            AlterTableAction::RemoveTableTtl => {
                write!(f, "REMOVE TTL")?;
            }
            AlterTableAction::MaterializeTableTtl => {
                write!(f, "MATERIALIZE TTL")?;
            }
            AlterTableAction::FlashbackTo { point } => {
                write!(f, "FLASHBACK TO {}", point)?;
            }
            AlterTableAction::UnsetOptions {
                targets: unset_targets,
            } => {
                write!(f, "UNSET OPTIONS ")?;
                if unset_targets.len() == 1 {
                    write!(f, "{}", unset_targets[0])?;
                } else {
                    write!(f, "(")?;
                    write_comma_separated_list(f, unset_targets)?;
                    write!(f, ")")?;
                }
            }
            AlterTableAction::RefreshTableCache => {
                write!(f, "REFRESH CACHE")?;
            }
            AlterTableAction::ModifyConnection { new_connection } => {
                write!(f, "CONNECTION=(")?;
                write_space_separated_string_map(f, new_connection)?;
                write!(f, ")")?;
            }
            AlterTableAction::AddRowAccessPolicy { columns, policy } => {
                write!(f, "ADD ROW ACCESS POLICY {} ON (", policy)?;
                write_comma_separated_list(f, columns)?;
                write!(f, ")")?
            }
            AlterTableAction::DropRowAccessPolicy { policy } => {
                write!(f, "DROP ROW ACCESS POLICY {}", policy)?
            }
            AlterTableAction::DropAllRowAccessPolicies => {
                write!(f, "DROP ALL ROW ACCESS POLICIES")?
            }
            AlterTableAction::CreateTableTag { spec } => {
                write!(f, "CREATE TAG {spec}")?;
            }
            AlterTableAction::DropTableTag { tag_name } => {
                write!(f, "DROP TAG {tag_name}")?;
            }
        };
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct CreateTableRefSpec {
    pub name: Identifier,
    pub travel_point: Option<TimeTravelPoint>,
    #[drive(skip)]
    pub retain: Option<Duration>,
}

impl SqlFormat for CreateTableRefSpec {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "{}", self.name)?;
        if let Some(travel_point) = &self.travel_point {
            write!(f, " AT {travel_point}")?;
        }
        if let Some(retain) = self.retain {
            let days = Duration::from_secs(60 * 60 * 24);
            if retain >= days {
                let days = retain.as_secs() / (60 * 60 * 24);
                write!(f, " RETAIN {days} DAYS")?;
            } else {
                let seconds = retain.as_secs();
                write!(f, " RETAIN {seconds} SECONDS")?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub enum AddColumnOption {
    End,
    First,
    After(Identifier),
}

impl SqlFormat for AddColumnOption {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            AddColumnOption::First => write!(f, " FIRST"),
            AddColumnOption::After(ident) => write!(f, " AFTER {ident}"),
            AddColumnOption::End => Ok(()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub struct RenameTableStmt {
    pub if_exists: bool,
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub table: Identifier,
    pub new_catalog: Option<Identifier>,
    pub new_database: Option<Identifier>,
    pub new_table: Identifier,
}

impl SqlFormat for RenameTableStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "RENAME TABLE ")?;
        if self.if_exists {
            write!(f, "IF EXISTS ")?;
        }
        write_dot_separated_list(
            f,
            self.catalog
                .iter()
                .chain(&self.database)
                .chain(Some(&self.table)),
        )?;
        write!(f, " TO ")?;
        write_dot_separated_list(
            f,
            self.new_catalog
                .iter()
                .chain(&self.new_database)
                .chain(Some(&self.new_table)),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct TruncateTableStmt {
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub table: Identifier,
}

impl SqlFormat for TruncateTableStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "TRUNCATE TABLE ")?;
        write_dot_separated_list(
            f,
            self.catalog
                .iter()
                .chain(&self.database)
                .chain(Some(&self.table)),
        )?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct VacuumTableStmt {
    pub database: Option<Identifier>,
    pub table: Identifier,
}

impl SqlFormat for VacuumTableStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "VACUUM TABLE ")?;
        write_dot_separated_list(f, self.database.iter().chain(Some(&self.table)))
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct VacuumTablesStmt {
    pub database: Option<Identifier>,
}

impl SqlFormat for VacuumTablesStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "VACUUM TABLES")?;
        if let Some(database) = &self.database {
            write!(f, " FROM {database}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct VacuumAllStmt;

impl SqlFormat for VacuumAllStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "VACUUM ALL")
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct VacuumDropTableStmt {
    pub database: Option<Identifier>,
}

impl SqlFormat for VacuumDropTableStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "VACUUM DROP TABLE")?;
        if let Some(database) = &self.database {
            write!(f, " FROM {database}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct VacuumTemporaryFiles {
    pub limit: Option<u64>,
    #[drive(skip)]
    pub retain: Option<Duration>,
}

impl SqlFormat for crate::ast::VacuumTemporaryFiles {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "VACUUM TEMPORARY FILES")?;
        if let Some(retain) = &self.retain {
            let days = Duration::from_secs(60 * 60 * 24);
            if retain >= &days {
                let days = retain.as_secs() / (60 * 60 * 24);
                write!(f, " RETAIN {days} DAYS")?;
            } else {
                let seconds = retain.as_secs();
                write!(f, " RETAIN {seconds} SECONDS")?;
            }
        }

        if let Some(limit) = &self.limit {
            write!(f, " LIMIT {limit}")?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct OptimizeTableStmt {
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub table: Identifier,
    pub action: OptimizeTableAction,
    pub limit: Option<u64>,
}

impl SqlFormat for OptimizeTableStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        self.fmt_with_target(f, "TABLE")
    }
}

impl OptimizeTableStmt {
    pub(super) fn fmt_with_target(&self, f: &mut SqlWriter<'_>, target: &str) -> FormatResult {
        write!(f, "OPTIMIZE {target} ")?;
        write_dot_separated_list(
            f,
            self.catalog
                .iter()
                .chain(&self.database)
                .chain(Some(&self.table)),
        )?;
        write!(f, " {}", self.action)?;
        if let Some(limit) = self.limit {
            write!(f, " LIMIT {limit}")?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct AnalyzeTableStmt {
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub table: Identifier,
    pub no_scan: bool,
    pub histogram_options: Option<AnalyzeHistogramOptions>,
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct AnalyzeHistogramOptions {
    pub algorithm: Option<String>,
    #[drive(skip)]
    pub error_rate: Option<f64>,
}

impl SqlFormat for AnalyzeTableStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "ANALYZE TABLE ")?;
        write_dot_separated_list(
            f,
            self.catalog
                .iter()
                .chain(&self.database)
                .chain(Some(&self.table)),
        )?;
        if self.no_scan {
            write!(f, " NOSCAN")?;
        }
        if let Some(options) = &self.histogram_options {
            write!(f, " WITH HISTOGRAM")?;
            let mut sep = " ";
            if let Some(algorithm) = &options.algorithm {
                write!(f, "{sep}ALGORITHM = '{algorithm}'")?;
                sep = ", ";
            }
            if let Some(error_rate) = options.error_rate {
                write!(f, "{sep}ERROR_RATE = {error_rate}")?;
            }
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub struct ExistsTableStmt {
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub table: Identifier,
}

impl SqlFormat for ExistsTableStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "EXISTS TABLE ")?;
        write_dot_separated_list(
            f,
            self.catalog
                .iter()
                .chain(&self.database)
                .chain(Some(&self.table)),
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Drive, DriveMut)]
pub enum Engine {
    Null,
    Memory,
    Fuse,
    MaterializedView,
    DynamicTable,
    View,
    Random,
    Iceberg,
    Paimon,
}

impl SqlFormat for Engine {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            Engine::Null => write!(f, "NULL"),
            Engine::Memory => write!(f, "MEMORY"),
            Engine::Fuse => write!(f, "FUSE"),
            Engine::MaterializedView => write!(f, "MATERIALIZED_VIEW"),
            Engine::DynamicTable => write!(f, "DYNAMIC_TABLE"),
            Engine::View => write!(f, "VIEW"),
            Engine::Random => write!(f, "RANDOM"),
            Engine::Iceberg => write!(f, "ICEBERG"),
            Engine::Paimon => write!(f, "PAIMON"),
        }
    }
}

impl From<&str> for Engine {
    fn from(s: &str) -> Self {
        match s.to_lowercase().as_str() {
            "null" => Engine::Null,
            "memory" => Engine::Memory,
            "fuse" => Engine::Fuse,
            "materialized_view" => Engine::MaterializedView,
            "dynamic_table" => Engine::DynamicTable,
            "view" => Engine::View,
            "random" => Engine::Random,
            "iceberg" => Engine::Iceberg,
            "paimon" => Engine::Paimon,
            _ => unreachable!("invalid engine: {}", s),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Drive, DriveMut, Walk, WalkMut)]
pub enum CompactTarget {
    Block,
    Segment,
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub enum OptimizeTableAction {
    Compact {
        target: CompactTarget,
    },
    Recluster {
        is_final: bool,
        selection: Option<Box<Expr>>,
    },
}

impl SqlFormat for OptimizeTableAction {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            OptimizeTableAction::Compact { target } => match target {
                CompactTarget::Block => write!(f, "COMPACT"),
                CompactTarget::Segment => write!(f, "COMPACT SEGMENT"),
            },
            OptimizeTableAction::Recluster {
                is_final,
                selection,
            } => {
                write!(f, "RECLUSTER")?;
                if *is_final {
                    write!(f, " FINAL")?;
                }
                if let Some(selection) = selection {
                    write!(f, " WHERE {selection}")?;
                }
                Ok(())
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub enum ColumnExpr {
    Default(Box<Expr>),
    Virtual(Box<Expr>),
    Stored(Box<Expr>),
    AutoIncrement {
        start: u64,
        step: i64,
        is_ordered: bool,
    },
}

impl SqlFormat for ColumnExpr {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            ColumnExpr::Default(expr) => {
                write!(f, " DEFAULT {expr}")?;
            }
            ColumnExpr::Virtual(expr) => {
                write!(f, " AS ({expr}) VIRTUAL")?;
            }
            ColumnExpr::Stored(expr) => {
                write!(f, " AS ({expr}) STORED")?;
            }
            ColumnExpr::AutoIncrement {
                start,
                step,
                is_ordered,
            } => {
                write!(f, " AUTOINCREMENT ({}, {}) ", start, step)?;
                if *is_ordered {
                    write!(f, "ORDER")?;
                } else {
                    write!(f, "NOORDER")?;
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub enum NullableConstraint {
    Null,
    NotNull,
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct ColumnDefinition {
    pub name: Identifier,
    pub data_type: TypeName,
    pub expr: Option<ColumnExpr>,
    pub check: Option<Expr>,
    pub comment: Option<String>,
    pub stats_truncate_len: Option<u64>,
}

impl SqlFormat for ColumnDefinition {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "{} {}", self.name, self.data_type)?;
        if let Some(expr) = &self.expr {
            write!(f, "{expr}")?;
        }
        if let Some(check_expr) = &self.check {
            write!(f, " CHECK ({check_expr})")?;
        }
        if let Some(comment) = &self.comment {
            write!(f, " COMMENT {}", QuotedString(comment, '\''))?;
        }
        if let Some(len) = self.stats_truncate_len {
            write!(f, " STATS_TRUNCATE_LEN {len}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct TableIndexDefinition {
    pub index_name: Identifier,
    pub index_type: TableIndexType,
    pub columns: Vec<Identifier>,
    pub sync_creation: bool,
    pub index_options: BTreeMap<String, String>,
}

impl SqlFormat for TableIndexDefinition {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        if !self.sync_creation {
            write!(f, "ASYNC ")?;
        }
        write!(f, "{} INDEX", self.index_type)?;
        write!(f, " {}", self.index_name)?;
        write!(f, " (")?;
        write_comma_separated_list(f, &self.columns)?;
        write!(f, ")")?;

        if !self.index_options.is_empty() {
            write!(f, " ")?;
            write_space_separated_string_map(f, &self.index_options)?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut)]
pub struct ConstraintDefinition {
    pub name: Option<Identifier>,
    pub constraint_type: ConstraintType,
}

impl SqlFormat for ConstraintDefinition {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        if let Some(constraint_name) = &self.name {
            write!(f, "CONSTRAINT {} ", constraint_name)?;
        }
        write!(f, "{}", self.constraint_type)
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub enum CreateDefinition {
    Column(ColumnDefinition),
    TableIndex(TableIndexDefinition),
    Constraint(ConstraintDefinition),
}

impl SqlFormat for CreateDefinition {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match self {
            CreateDefinition::Column(column_def) => {
                write!(f, "{}", column_def)?;
            }
            CreateDefinition::TableIndex(table_index_def) => {
                write!(f, "{}", table_index_def)?;
            }
            CreateDefinition::Constraint(constraint_def) => {
                write!(f, "{}", constraint_def)?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct ColumnComment {
    pub name: Identifier,
    pub comment: String,
}

impl SqlFormat for ColumnComment {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(
            f,
            "{} COMMENT {}",
            self.name,
            QuotedString(&self.comment, '\'')
        )?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub enum ModifyColumnAction {
    // Set masking policy on a column with optional USING clause
    // Syntax: ALTER TABLE ... MODIFY COLUMN <column> SET MASKING POLICY <policy_name> [USING (<columns>)]
    //
    // Fields:
    // - Identifier: The column name to apply the masking policy to
    // - String: The masking policy name
    // - Option<Vec<Identifier>>: Optional USING clause columns
    // - Option<bool>: Optional authorization to inspect original values in SELECT WHERE
    //
    // USING clause behavior (follows Snowflake semantics):
    // - First column: The column to mask/tokenize (must match the target column)
    // - Additional columns: Condition columns to evaluate for conditional masking
    // - If USING is omitted: Treats as normal (non-conditional) masking policy
    SetMaskingPolicy(Identifier, String, Option<Vec<Identifier>>, Option<bool>),
    // Unset masking policy from a column
    UnsetMaskingPolicy(Identifier),
    // vec<ColumnDefinition>
    SetDataType(Vec<ColumnDefinition>),
    // column name id
    ConvertStoredComputedColumn(Identifier),
    // (column name id, new comment)
    Comment(Vec<ColumnComment>),
}

impl SqlFormat for ModifyColumnAction {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        match &self {
            ModifyColumnAction::SetMaskingPolicy(
                column,
                name,
                using_columns,
                where_use_unmasked_value,
            ) => {
                if let Some(using_columns) = using_columns {
                    write!(f, "{} SET MASKING POLICY {} USING (", column, name)?;
                    write_comma_separated_list(f, using_columns)?;
                    write!(f, ")")?
                } else {
                    write!(f, "{} SET MASKING POLICY {}", column, name)?
                }
                if let Some(value) = where_use_unmasked_value {
                    write!(f, " OPTIONS (where_use_unmasked_value = {})", value)?;
                }
            }
            ModifyColumnAction::UnsetMaskingPolicy(column) => {
                write!(f, "{} UNSET MASKING POLICY", column)?
            }
            ModifyColumnAction::SetDataType(column_defs) => {
                write_comma_separated_list(f, column_defs)?
            }
            ModifyColumnAction::ConvertStoredComputedColumn(column) => {
                write!(f, "{} DROP STORED", column)?
            }
            ModifyColumnAction::Comment(columns) => write_comma_separated_list(f, columns)?,
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut, Default)]
pub struct ShowStatisticsStmt {
    pub catalog: Option<Identifier>,
    pub database: Option<Identifier>,
    pub target: ShowStatsTarget,
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut, Walk, WalkMut, Default)]
pub enum ShowStatsTarget {
    #[default]
    Database,
    Table(Identifier),
}

impl SqlFormat for ShowStatisticsStmt {
    fn fmt_sql(&self, f: &mut SqlWriter<'_>) -> FormatResult {
        write!(f, "SHOW STATISTICS")?;
        match &self.target {
            ShowStatsTarget::Database => {
                if let Some(database) = &self.database {
                    write!(f, " FROM DATABASE ")?;
                    if let Some(catalog) = &self.catalog {
                        write!(f, "{catalog}.",)?;
                    }
                    write!(f, "{database}")?;
                }
            }
            ShowStatsTarget::Table(table) => {
                write!(f, " FROM TABLE ")?;
                if let Some(database) = &self.database {
                    if let Some(catalog) = &self.catalog {
                        write!(f, "{catalog}.",)?;
                    }
                    write!(f, "{database}.")?;
                }
                write!(f, "{table}")?;
            }
        }
        Ok(())
    }
}

impl_display_by_sql_format!(
    ShowTablesStmt,
    ShowCreateTableStmt,
    ShowTablesStatusStmt,
    ShowDropTablesStmt,
    ClusterType,
    ClusterOption,
    CreateTableStmt,
    AttachTableStmt,
    CreateTableSource,
    DescribeTableStmt,
    DropTableStmt,
    UndropTableStmt,
    AlterTableStmt,
    AlterTableAction,
    CreateTableRefSpec,
    AddColumnOption,
    RenameTableStmt,
    TruncateTableStmt,
    VacuumTableStmt,
    VacuumTablesStmt,
    VacuumAllStmt,
    VacuumDropTableStmt,
    crate::ast::VacuumTemporaryFiles,
    OptimizeTableStmt,
    AnalyzeTableStmt,
    ExistsTableStmt,
    Engine,
    OptimizeTableAction,
    ColumnExpr,
    ColumnDefinition,
    TableIndexDefinition,
    ConstraintDefinition,
    CreateDefinition,
    ColumnComment,
    ModifyColumnAction,
    ShowStatisticsStmt,
);
