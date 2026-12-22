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
use std::sync::Arc;

use databend_common_ast::ast::Expr;
use databend_common_ast::ast::Identifier;
use databend_storages_common_table_meta::table::stored_query_namespace;

/// How a table name is matched against the CTEs in scope.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CteResolution {
    /// Only an unqualified name can refer to a CTE; `db.t` always names a table.
    #[default]
    UnqualifiedOnly,
    /// A qualified name also refers to a same-named CTE, whatever its qualifier.
    ///
    /// Only for stored definitions written before namespace options existed: their
    /// writer qualified CTE references with the definition's database.
    IgnoreQualifier,
}

impl CteResolution {
    /// Whether a table name, qualified or not, may refer to a CTE.
    pub fn may_reference_cte(self, qualified: bool) -> bool {
        !qualified || self == CteResolution::IgnoreQualifier
    }
}

/// Where the SQL being bound was written: an ordinary statement, a statement
/// of a script, or a stored definition (view, dynamic table, ...) that must bind
/// as it did when created, independently of the session that reads it.
///
/// Constructors only produce the valid combinations: a stored namespace always
/// comes with [`CteResolution::UnqualifiedOnly`], and only a statement of a
/// script has script names.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DefinitionScope {
    namespace: Option<(String, String)>,
    cte_resolution: CteResolution,
    script_names: Option<ScriptNames>,
}

/// A name that a statement of a script may write for a value of the script,
/// as versions before SQL name resolution applied to nested SQL read it: a
/// bare name for a variable, or `r.col` for a column of the current row of the
/// row variable `r`. The name stands for the value only where SQL names
/// nothing by it, and is ambiguous where SQL names something too.
#[derive(Clone, Debug)]
pub struct ScriptName {
    /// The row variable of `r.col`, or `None` for a bare name.
    pub table: Option<String>,
    pub column: String,
    /// The value, as the script writes it for `:var`.
    pub value: Expr,
}

/// The script names of a statement. Two are equal if they are those of one
/// statement, which its scope is cloned with.
#[derive(Clone, Debug)]
struct ScriptNames(Arc<[ScriptName]>);

impl PartialEq for ScriptNames {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for ScriptNames {}

impl DefinitionScope {
    /// Ordinary SQL: unqualified tables resolve in the session's catalog and database.
    pub fn session() -> Self {
        Self::default()
    }

    /// A statement of a script that writes `names`, see [`ScriptName`]. Its
    /// tables resolve as in the session.
    pub fn script(names: Vec<ScriptName>) -> Self {
        DefinitionScope {
            script_names: (!names.is_empty()).then(|| ScriptNames(names.into())),
            ..Self::session()
        }
    }

    /// SQL written in `catalog.database`, e.g. a definition being created.
    pub fn in_namespace(catalog: String, database: String) -> Self {
        DefinitionScope {
            namespace: Some((catalog, database)),
            cte_resolution: CteResolution::UnqualifiedOnly,
            script_names: None,
        }
    }

    /// The scope of an existing stored definition, read from its table options.
    ///
    /// A definition without namespace options predates them. Its writer already
    /// qualified table references, so unqualified tables keep resolving in the
    /// session, and its qualified CTE references need
    /// [`CteResolution::IgnoreQualifier`].
    pub fn from_stored_options(options: &BTreeMap<String, String>) -> Self {
        match stored_query_namespace(options) {
            Some((catalog, database)) => Self::in_namespace(catalog, database),
            None => DefinitionScope {
                namespace: None,
                cte_resolution: CteResolution::IgnoreQualifier,
                script_names: None,
            },
        }
    }

    /// The catalog and database for unqualified tables, if not the session's.
    pub fn namespace(&self) -> Option<&(String, String)> {
        self.namespace.as_ref()
    }

    pub fn cte_resolution(&self) -> CteResolution {
        self.cte_resolution
    }

    /// The value that the column reference `table.column`, or `column` if
    /// unqualified, stands for if SQL names nothing by it, see [`ScriptName`].
    /// Names compare as the script wrote them.
    pub(crate) fn script_name(
        &self,
        table: Option<&Identifier>,
        column: &Identifier,
    ) -> Option<&Expr> {
        self.script_names
            .as_ref()?
            .0
            .iter()
            .find(|name| {
                name.table.as_deref() == table.map(|table| table.name.as_str())
                    && name.column == column.name
            })
            .map(|name| &name.value)
    }

    /// The scope of SQL that is no text of the statement although it binds in
    /// it, such as the expression of a virtual computed column: it writes no
    /// script name.
    pub(crate) fn without_script_names(&self) -> Self {
        DefinitionScope {
            script_names: None,
            ..self.clone()
        }
    }

    /// Whether identical SQL text binds as it would in the session. Caches keyed by
    /// SQL text and session state are only valid in that case: the values of script
    /// names are no part of the text.
    pub fn is_session(&self) -> bool {
        *self == Self::session()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_definition_scope_from_stored_options() {
        let legacy = DefinitionScope::from_stored_options(&BTreeMap::new());
        assert_eq!(legacy.namespace(), None);
        assert_eq!(legacy.cte_resolution(), CteResolution::IgnoreQualifier);
        assert!(!legacy.is_session());
        assert!(legacy.cte_resolution().may_reference_cte(true));

        let options = [
            (
                databend_storages_common_table_meta::table::OPT_KEY_QUERY_CATALOG.to_string(),
                "default".to_string(),
            ),
            (
                databend_storages_common_table_meta::table::OPT_KEY_QUERY_DATABASE.to_string(),
                "db".to_string(),
            ),
        ]
        .into();
        let stored = DefinitionScope::from_stored_options(&options);
        assert_eq!(
            stored,
            DefinitionScope::in_namespace("default".to_string(), "db".to_string())
        );
        assert_eq!(stored.cte_resolution(), CteResolution::UnqualifiedOnly);
        assert!(!stored.is_session());
        assert!(!stored.cte_resolution().may_reference_cte(true));
        assert!(stored.cte_resolution().may_reference_cte(false));

        assert!(DefinitionScope::session().is_session());
    }
}
