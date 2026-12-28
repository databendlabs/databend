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
use databend_common_ast::ast::Pivot;
use databend_common_ast::ast::PivotValues;
use databend_common_ast::ast::Query;
use databend_common_ast::ast::Statement;
use databend_common_exception::Result;
use databend_common_expression::types::DataType;
use databend_storages_common_table_meta::table::stored_query_namespace;
use derive_visitor::DriveMut;
use derive_visitor::VisitorMut;
use parking_lot::Mutex;

use crate::plans::ScalarExpr;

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

/// Where the SQL being bound was written: an ordinary statement, or a stored
/// definition (view, dynamic table, ...) that must bind as it did when created,
/// independently of the session that reads it.
///
/// Constructors only produce the valid combinations: a stored namespace always
/// comes with [`CteResolution::UnqualifiedOnly`], and only a statement of a
/// script has script variable references.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DefinitionScope {
    namespace: Option<(String, String)>,
    cte_resolution: CteResolution,
    script_var_refs: Option<ScriptVarRefs>,
    udf_query: Option<UdfQueryScope>,
}

/// A bare name `x` or `r.col` that a script marks as a script variable reference.
/// It reads as `value` if SQL resolves nothing by it, and as ambiguous otherwise.
#[derive(Clone, Debug)]
pub struct ScriptVarRef {
    /// The row variable of `r.col`, or `None` for a bare name.
    pub table: Option<String>,
    pub column: String,
    /// The value, as the script writes it for `:var`.
    pub value: Expr,
}

/// Compared by identity: equal only for clones of one statement's scope.
#[derive(Clone, Debug)]
struct ScriptVarRefs(Arc<[ScriptVarRef]>);

impl PartialEq for ScriptVarRefs {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for ScriptVarRefs {}

/// The bound parameter values visible from a SQL UDF's subqueries.
#[derive(Clone, Debug)]
struct UdfQueryScope {
    args: Arc<[(String, Result<(ScalarExpr, DataType)>)]>,
    used_params: Arc<Mutex<Vec<usize>>>,
    depth: usize,
}

impl PartialEq for UdfQueryScope {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.args, &other.args)
    }
}

impl Eq for UdfQueryScope {}

impl DefinitionScope {
    /// Ordinary SQL: unqualified tables resolve in the session's catalog and database.
    pub fn session() -> Self {
        Self::default()
    }

    /// A statement of a script. Its tables resolve as in the session.
    pub fn script(names: Vec<ScriptVarRef>) -> Self {
        DefinitionScope {
            script_var_refs: (!names.is_empty()).then(|| ScriptVarRefs(names.into())),
            ..Self::session()
        }
    }

    /// SQL written in `catalog.database`, e.g. a definition being created.
    pub fn in_namespace(catalog: String, database: String) -> Self {
        DefinitionScope {
            namespace: Some((catalog, database)),
            cte_resolution: CteResolution::UnqualifiedOnly,
            ..Self::session()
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
                ..Self::session()
            },
        }
    }

    pub(crate) fn udf_query(
        args: Vec<(String, Result<(ScalarExpr, DataType)>)>,
        depth: usize,
    ) -> Self {
        Self {
            udf_query: Some(UdfQueryScope {
                args: args.into(),
                used_params: Default::default(),
                depth,
            }),
            ..Self::session()
        }
    }

    pub(crate) fn is_udf_query(&self) -> bool {
        self.udf_query.is_some()
    }

    pub(crate) fn sql_udf_depth(&self) -> usize {
        self.udf_query.as_ref().map_or(0, |scope| scope.depth)
    }

    pub(crate) fn udf_param_position(&self, name: &str) -> Option<usize> {
        self.udf_query
            .as_ref()?
            .args
            .iter()
            .position(|(param, _)| param == name)
    }

    pub(crate) fn udf_param_value(
        &self,
        position: usize,
    ) -> Option<&Result<(ScalarExpr, DataType)>> {
        let scope = self.udf_query.as_ref()?;
        let (_, value) = scope.args.get(position)?;
        scope.used_params.lock().push(position);
        Some(value)
    }

    pub(crate) fn udf_parameter_uses(&self) -> Option<&Mutex<Vec<usize>>> {
        self.udf_query
            .as_ref()
            .map(|scope| scope.used_params.as_ref())
    }

    /// The catalog and database for unqualified tables, if not the session's.
    pub fn namespace(&self) -> Option<&(String, String)> {
        self.namespace.as_ref()
    }

    pub fn cte_resolution(&self) -> CteResolution {
        self.cte_resolution
    }

    /// The value of the marked column reference `table.column`. Names compare as
    /// the script wrote them.
    pub(crate) fn script_var_ref(
        &self,
        table: Option<&Identifier>,
        column: &Identifier,
    ) -> Option<&Expr> {
        if !column.is_script_var_ref() {
            return None;
        }
        self.script_var_refs
            .as_ref()?
            .0
            .iter()
            .find(|name| {
                name.table.as_deref() == table.map(|table| table.name.as_str())
                    && name.column == column.name
            })
            .map(|name| &name.value)
    }

    pub(crate) fn has_script_var_refs(&self) -> bool {
        self.script_var_refs.is_some()
    }

    /// Replace script variable references with their values where SQL expects a literal.
    pub(crate) fn read_literal_script_var_refs(&self, stmt: &mut Statement) {
        if self.script_var_refs.is_some() {
            stmt.drive_mut(&mut LiteralScriptVarRefs { scope: self });
        }
    }

    /// Whether identical SQL text binds as it would in the session. Caches keyed by
    /// SQL text and session state are only valid in that case.
    pub fn is_session(&self) -> bool {
        *self == Self::session()
    }

    /// Whether the SQL being bound is a stored definition.
    pub fn is_stored_definition(&self) -> bool {
        self.namespace.is_some() || self.cte_resolution != CteResolution::default()
    }
}

#[derive(VisitorMut)]
#[visitor(Query(enter), Pivot(enter))]
struct LiteralScriptVarRefs<'a> {
    scope: &'a DefinitionScope,
}

impl LiteralScriptVarRefs<'_> {
    /// LIMIT and OFFSET read no column.
    fn enter_query(&mut self, query: &mut Query) {
        for expr in query.limit.iter_mut().chain(query.offset.iter_mut()) {
            self.read_value(expr);
        }
    }

    /// PIVOT values are literals.
    fn enter_pivot(&mut self, pivot: &mut Pivot) {
        if let PivotValues::ColumnValues(values) = &mut pivot.values {
            values.iter_mut().for_each(|value| self.read_value(value));
        }
    }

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
            && let Some(value) = self.scope.script_var_ref(table.as_ref(), ident)
        {
            *expr = value.clone();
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
        // A script statement binds in the session but must not share caches.
        let script = DefinitionScope::script(vec![ScriptVarRef {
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
