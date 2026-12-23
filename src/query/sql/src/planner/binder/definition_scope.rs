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

use databend_common_ast::ast::ColumnID;
use databend_common_ast::ast::ColumnRef;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::IdentifierType;
use databend_common_ast::ast::Pivot;
use databend_common_ast::ast::PivotValues;
use databend_common_ast::ast::Query;
use databend_common_ast::ast::Statement;
use databend_storages_common_table_meta::table::stored_query_namespace;
use derive_visitor::DriveMut;
use derive_visitor::VisitorMut;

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
    /// unqualified, stands for if SQL names nothing by it, see [`ScriptName`]:
    /// only a name that the statement writes, as marked by
    /// `mark_script_names`, stands for one.
    pub(crate) fn script_name(
        &self,
        table: Option<&Identifier>,
        column: &Identifier,
    ) -> Option<&Expr> {
        if !column.is_script_name() {
            return None;
        }
        self.find_script_name(table, column)
    }

    /// Mark the names of the column references of `stmt`, a statement of a
    /// script, that are script names, see [`ScriptName`]. Other SQL, such as
    /// a stored definition or what the binder builds, then writes none.
    pub(crate) fn mark_script_names(&self, stmt: &mut Statement) {
        if self.script_names.is_some() {
            stmt.drive_mut(&mut ScriptNameMarker { scope: self });
        }
    }

    /// Names compare as the script wrote them. A name written as
    /// `IDENTIFIER($v)` or `:v` is none.
    fn find_script_name(&self, table: Option<&Identifier>, column: &Identifier) -> Option<&Expr> {
        let written = |ident: &Identifier| {
            matches!(
                ident.ident_type,
                IdentifierType::None | IdentifierType::ScriptName
            )
        };
        if !written(column) || table.is_some_and(|table| !written(table)) {
            return None;
        }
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

    /// Whether identical SQL text binds as it would in the session. Caches keyed by
    /// SQL text and session state are only valid in that case: the values of script
    /// names are no part of the text.
    pub fn is_session(&self) -> bool {
        *self == Self::session()
    }

    /// Whether the SQL being bound is a stored definition, which binds where it
    /// was written rather than in the session, unlike a statement of a script.
    pub fn is_stored_definition(&self) -> bool {
        self.namespace.is_some() || self.cte_resolution != CteResolution::default()
    }
}

/// Marks the script names of a statement, see `DefinitionScope::mark_script_names`.
#[derive(VisitorMut)]
#[visitor(Query(enter), Pivot(enter), ColumnRef(enter))]
struct ScriptNameMarker<'a> {
    scope: &'a DefinitionScope,
}

impl ScriptNameMarker<'_> {
    /// LIMIT and OFFSET read no column, so SQL names nothing there: a script
    /// name there is the value.
    fn enter_query(&mut self, query: &mut Query) {
        for expr in query.limit.iter_mut().chain(query.offset.iter_mut()) {
            self.read_value(expr);
        }
    }

    /// The values of a PIVOT are literals, which SQL names nothing by: a
    /// script name there is the value.
    fn enter_pivot(&mut self, pivot: &mut Pivot) {
        if let PivotValues::ColumnValues(values) = &mut pivot.values {
            values.iter_mut().for_each(|value| self.read_value(value));
        }
    }

    /// Put the value of `expr` in its place if it is a script name.
    fn read_value(&self, expr: &mut Expr) {
        if let Expr::ColumnRef {
            column:
                ColumnRef {
                    database: None,
                    table,
                    column: ColumnID::Name(ident),
                },
            ..
        } = expr
            && let Some(value) = self.scope.find_script_name(table.as_ref(), ident)
        {
            *expr = value.clone();
        }
    }

    fn enter_column_ref(&mut self, column: &mut ColumnRef) {
        let ColumnRef {
            database: None,
            table,
            column: ColumnID::Name(ident),
        } = column
        else {
            return;
        };
        if self.scope.find_script_name(table.as_ref(), ident).is_some() {
            ident.ident_type = IdentifierType::ScriptName;
        }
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
        assert!(legacy.is_stored_definition());
        assert!(stored.is_stored_definition());

        assert!(DefinitionScope::session().is_session());
        assert!(!DefinitionScope::session().is_stored_definition());
        // A statement of a script binds in the session, though its script
        // names keep caches from sharing it.
        let script = DefinitionScope::script(vec![ScriptName {
            table: None,
            column: "n".to_string(),
            value: Expr::Literal {
                span: None,
                value: databend_common_ast::ast::Literal::UInt64(1),
            },
        }]);
        assert!(!script.is_session());
        assert!(!script.is_stored_definition());
    }
}
