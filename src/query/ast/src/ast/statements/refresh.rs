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

use std::fmt::*;

use derive_visitor::*;

use crate::ast::*;

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub enum RefreshTarget {
    All,
    Database {
        catalog: Option<Identifier>,
        database: Identifier,
    },
    Object {
        catalog: Option<Identifier>,
        database: Option<Identifier>,
        name: Identifier,
    },
}

#[derive(Debug, Clone, PartialEq, Drive, DriveMut)]
pub struct RefreshStmt {
    pub target: RefreshTarget,
    pub selection: Option<Box<Expr>>,
    pub limit: Option<u64>,
}

impl Display for RefreshStmt {
    fn fmt(&self, f: &mut Formatter) -> Result {
        match &self.target {
            RefreshTarget::All => write!(f, "REFRESH ALL")?,
            RefreshTarget::Database { catalog, database } => {
                write!(f, "REFRESH DATABASE ")?;
                write_dot_separated_list(f, catalog.iter().chain(Some(database)))?;
            }
            RefreshTarget::Object {
                catalog,
                database,
                name,
            } => {
                write!(f, "REFRESH TABLE ")?;
                write_dot_separated_list(f, catalog.iter().chain(database).chain(Some(name)))?;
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
    use crate::ast::Statement as S;
    use crate::parser::*;

    #[test]
    fn test_unified_and_legacy_refresh_parse_roundtrip() {
        let p = |s| {
            parse_sql(&tokenize_sql(s).unwrap(), Dialect::PostgreSQL)
                .unwrap()
                .0
        };
        let unified = "REFRESH ALL => REFRESH ALL ;; REFRESH ALL LIMIT 100 => REFRESH ALL LIMIT 100
            REFRESH DATABASE d => REFRESH DATABASE d ;; REFRESH DATABASE c.d LIMIT 5 => REFRESH DATABASE c.d LIMIT 5
            REFRESH t => REFRESH TABLE t ;; REFRESH TABLE d.t WHERE a = 1 LIMIT 5 => REFRESH TABLE d.t WHERE a = 1 LIMIT 5
            REFRESH lineage => REFRESH TABLE lineage ;; REFRESH virtual => REFRESH TABLE virtual
            REFRESH vector => REFRESH TABLE vector ;; REFRESH stored => REFRESH TABLE stored";
        for item in unified.lines().flat_map(|l| l.split(";;")) {
            let (inp, exp) = item.trim().split_once(" => ").unwrap();
            assert!(
                matches!(p(inp), S::Refresh(_))
                    && p(inp).to_string() == exp
                    && p(exp).to_string() == exp
            );
        }
        let legacy = "REFRESH INVERTED INDEX i ON d.t LIMIT 4 ;; REFRESH VIRTUAL COLUMN FOR d.t LIMIT 2 OVERWRITE ;; REFRESH STORED COLUMN c1, c2 ON d.t WHERE a = 1 LIMIT 3 ;; REFRESH MATERIALIZED VIEW d.mv1 ;; REFRESH DYNAMIC TABLE d.dt1 ;; REFRESH LINEAGE FOR ALL VIEWS";
        for leg in legacy.split(";;").map(str::trim) {
            assert!(!matches!(p(leg), S::Refresh(_)));
        }
    }
}
