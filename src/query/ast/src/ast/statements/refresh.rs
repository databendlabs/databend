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

use derive_visitor::Drive;
use derive_visitor::DriveMut;

use crate::ast::Expr;
use crate::ast::Identifier;
use crate::ast::write_comma_separated_list;
use crate::ast::write_dot_separated_list;

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub enum RefreshComponentClause {
    All,
    StoredColumns { columns: Vec<Identifier> },
    Indexes { names: Vec<Identifier> },
    VirtualColumns { overwrite: bool },
}

impl Display for RefreshComponentClause {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        match self {
            Self::All => Ok(()),
            Self::StoredColumns { columns } => {
                write!(f, " STORED COLUMNS")?;
                if !columns.is_empty() {
                    write!(f, " ")?;
                    write_comma_separated_list(f, columns)?;
                }
                Ok(())
            }
            Self::Indexes { names } => {
                write!(f, " INDEXES")?;
                if !names.is_empty() {
                    write!(f, " ")?;
                    write_comma_separated_list(f, names)?;
                }
                Ok(())
            }
            Self::VirtualColumns { overwrite } => {
                write!(f, " VIRTUAL COLUMNS")?;
                if *overwrite {
                    write!(f, " OVERWRITE")?;
                }
                Ok(())
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub enum RefreshTarget {
    /// `REFRESH ALL`
    All,
    /// `REFRESH DATABASE [<catalog>.]<database>`
    Database {
        catalog: Option<Identifier>,
        database: Identifier,
    },
    /// `REFRESH TABLES [FROM [<catalog>.]<database>]`
    Tables {
        catalog: Option<Identifier>,
        database: Option<Identifier>,
    },
    /// `REFRESH [TABLE] [<catalog>.][<database>.]<object> [<component>]`
    Object {
        catalog: Option<Identifier>,
        database: Option<Identifier>,
        name: Identifier,
        component: RefreshComponentClause,
    },
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct RefreshStmt {
    pub target: RefreshTarget,
    pub selection: Option<Box<Expr>>,
    pub limit: Option<u64>,
}

impl Display for RefreshStmt {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        match &self.target {
            RefreshTarget::All => write!(f, "REFRESH ALL")?,
            RefreshTarget::Database { catalog, database } => {
                write!(f, "REFRESH DATABASE ")?;
                write_dot_separated_list(f, catalog.iter().chain(Some(database)))?;
            }
            RefreshTarget::Tables { catalog, database } => {
                write!(f, "REFRESH TABLES")?;
                if let Some(db) = database {
                    write!(f, " FROM ")?;
                    write_dot_separated_list(f, catalog.iter().chain(Some(db)))?;
                }
            }
            RefreshTarget::Object {
                catalog,
                database,
                name,
                component,
            } => {
                write!(f, "REFRESH TABLE ")?;
                write_dot_separated_list(f, catalog.iter().chain(database).chain(Some(name)))?;
                write!(f, "{component}")?;
            }
        }
        if let Some(sel) = &self.selection {
            write!(f, " WHERE {sel}")?;
        }
        if let Some(limit) = self.limit {
            write!(f, " LIMIT {limit}")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::ast::Statement;
    use crate::parser::Dialect;
    use crate::parser::parse_sql;
    use crate::parser::tokenize_sql;

    fn parse_one(sql: &str) -> Statement {
        let tokens =
            tokenize_sql(sql).unwrap_or_else(|e| panic!("tokenize failed for `{sql}`: {e}"));
        let (stmt, _) = parse_sql(&tokens, Dialect::PostgreSQL)
            .unwrap_or_else(|e| panic!("parse failed for `{sql}`: {e}"));
        stmt
    }

    #[test]
    fn test_unified_refresh_parse_and_display_roundtrip() {
        let cases = [
            ("REFRESH ALL", "REFRESH ALL"),
            ("REFRESH ALL LIMIT 100", "REFRESH ALL LIMIT 100"),
            ("REFRESH DATABASE sales", "REFRESH DATABASE sales"),
            (
                "REFRESH DATABASE main_ctl.sales LIMIT 25",
                "REFRESH DATABASE main_ctl.sales LIMIT 25",
            ),
            ("REFRESH TABLES", "REFRESH TABLES"),
            ("REFRESH TABLES FROM sales", "REFRESH TABLES FROM sales"),
            (
                "REFRESH TABLES IN main_ctl.sales LIMIT 10",
                "REFRESH TABLES FROM main_ctl.sales LIMIT 10",
            ),
            ("REFRESH orders", "REFRESH TABLE orders"),
            ("REFRESH TABLE sales.orders", "REFRESH TABLE sales.orders"),
            (
                "REFRESH TABLE orders WHERE id >= 10 LIMIT 5",
                "REFRESH TABLE orders WHERE id >= 10 LIMIT 5",
            ),
            (
                "REFRESH TABLE orders STORED COLUMNS LIMIT 5",
                "REFRESH TABLE orders STORED COLUMNS LIMIT 5",
            ),
            (
                "REFRESH TABLE orders STORED COLUMNS (s1, s2) WHERE id > 0 LIMIT 3",
                "REFRESH TABLE orders STORED COLUMNS s1, s2 WHERE id > 0 LIMIT 3",
            ),
            (
                "REFRESH TABLE orders INDEXES WHERE id > 0",
                "REFRESH TABLE orders INDEXES WHERE id > 0",
            ),
            (
                "REFRESH TABLE orders INDEXES (idx_a, idx_b) LIMIT 8",
                "REFRESH TABLE orders INDEXES idx_a, idx_b LIMIT 8",
            ),
            (
                "REFRESH TABLE orders VIRTUAL COLUMNS OVERWRITE WHERE block_location = '1/b.parquet'",
                "REFRESH TABLE orders VIRTUAL COLUMNS OVERWRITE WHERE block_location = '1/b.parquet'",
            ),
            // Unquoted keyword-adjacent table names must parse cleanly as object targets.
            ("REFRESH lineage", "REFRESH TABLE lineage"),
            ("REFRESH virtual", "REFRESH TABLE virtual"),
            ("REFRESH vector", "REFRESH TABLE vector"),
            ("REFRESH stored", "REFRESH TABLE stored"),
        ];

        for (input, expected_display) in cases {
            let stmt = parse_one(input);
            assert!(
                matches!(stmt, Statement::Refresh(_)),
                "expected Statement::Refresh for `{input}`, got {stmt:?}"
            );
            let rendered = stmt.to_string();
            assert_eq!(rendered, expected_display, "display mismatch for `{input}`");
            let reparsed = parse_one(&rendered);
            assert_eq!(
                reparsed.to_string(),
                expected_display,
                "roundtrip display mismatch for `{input}`"
            );
        }
    }

    #[test]
    fn test_legacy_refresh_syntaxes_remain_intact() {
        assert!(matches!(
            parse_one("REFRESH INVERTED INDEX idx1 ON db.t LIMIT 4"),
            Statement::RefreshTableIndex(_)
        ));
        assert!(matches!(
            parse_one("REFRESH VIRTUAL COLUMN FOR db.t LIMIT 2 OVERWRITE"),
            Statement::RefreshVirtualColumn(_)
        ));
        assert!(matches!(
            parse_one("REFRESH STORED COLUMN c1, c2 ON db.t WHERE id = 1 LIMIT 3"),
            Statement::RefreshStoredColumn(_)
        ));
        assert!(matches!(
            parse_one("REFRESH MATERIALIZED VIEW db.mv1"),
            Statement::RefreshMaterializedView(_)
        ));
        assert!(matches!(
            parse_one("REFRESH DYNAMIC TABLE db.dt1"),
            Statement::RefreshDynamicTable(_)
        ));
        assert!(matches!(
            parse_one("REFRESH LINEAGE FOR ALL VIEWS"),
            Statement::RefreshLineage(_)
        ));
    }
}
