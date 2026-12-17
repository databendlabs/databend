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

//! Definitions: expressions written once with parameters, such as masking
//! policies, and bound where they are applied with what the parameters stand
//! for there.
//!
//! The body of a definition is lowered and its names resolved on their own,
//! see `CoreExprArena::resolve_definition`: a name in it is a lambda
//! parameter or a parameter of the definition, `ResolvedRef::Parameter`,
//! never a name of the query it is applied in. Applying it binds the body
//! with the values of its parameters, see `TypeChecker::apply_definition`;
//! nothing of the body is copied or rewritten.
//!
//! A definition is a scalar expression with parameters referred to by
//! position, applied with input columns as its arguments, which are read as
//! they are, or with the expressions of virtual computed columns, see
//! `DefinitionArgument`: masking policies, and the expressions of virtual
//! computed columns that they read, are the only definitions. It does not
//! evaluate arbitrary argument expressions, as a SQL UDF call would, nor
//! cache a definition across applications.
//!
//! A definition is lowered the same way where it is created and where it is
//! applied, see `CoreDefinition::lower`: where it is created, it is checked
//! to read only its parameters, see `CoreDefinition::validate`. A body reads
//! nothing but its parameters, no table either: a subquery in it is an error
//! wherever it is lowered, so that a definition stored before it was checked
//! is not applied.

use std::sync::Arc;

use databend_common_ast::Span;
use databend_common_ast::ast::ColumnRef;
use databend_common_ast::ast::Expr;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::aggregate_function::AggregateRegistry;
use databend_common_expression::types::DataType;

use super::AstPool;
use super::CoreExpr;
use super::CoreExprArena;
use super::CoreExprId;
use super::NameEnv;
use super::TypeCheckAdapter;
use super::TypeChecker;
use super::resolve_names::ImplicitParam;
use super::resolve_names::ImplicitParams;
use super::window::CoreWindow;
use crate::ColumnBinding;
use crate::NameResolutionContext;
use crate::binder::ParamId;
use crate::plans::BoundColumnRef;
use crate::plans::ScalarExpr;

/// What a definition declares, which its body and every application of it
/// share: its parameters, by normalized name and in order, and how it
/// normalizes its names, the rule of its kind, such as
/// `MASKING_POLICY_NAMES`, never that of the session that applies it.
#[derive(Clone)]
pub(crate) struct DefinitionSignature {
    /// What kind of definition it is, such as `masking policy`, for errors.
    kind: &'static str,
    params: Arc<[String]>,
    names: &'static NameResolutionContext,
    /// For a compatible definition, how the names of its body that are no
    /// parameter are normalized, which stand for the columns of the table it
    /// is applied to, see `ImplicitParams`.
    implicit_names: Option<NameResolutionContext>,
}

impl DefinitionSignature {
    pub(crate) fn new(
        kind: &'static str,
        params: Arc<[String]>,
        names: &'static NameResolutionContext,
    ) -> Self {
        Self {
            kind,
            params,
            names,
            implicit_names: None,
        }
    }

    /// The signature of a compatible definition, whose body may name the
    /// columns of the table it is applied to, normalized as `names`.
    pub(crate) fn with_implicit_params(self, names: NameResolutionContext) -> Self {
        Self {
            implicit_names: Some(names),
            ..self
        }
    }

    pub(super) fn implicit_names(&self) -> Option<&NameResolutionContext> {
        self.implicit_names.as_ref()
    }

    pub(super) fn params(&self) -> &[String] {
        &self.params
    }

    pub(super) fn names(&self) -> &'static NameResolutionContext {
        self.names
    }
}

/// The body of a definition, lowered, with its names resolved, see
/// `CoreExprArena::resolve_definition`.
pub(crate) struct CoreDefinition<'a> {
    arena: CoreExprArena<'a>,
    root: CoreExprId,
    signature: DefinitionSignature,
    /// The implicit parameters of a compatible definition, after the
    /// declared ones, see `ImplicitParams`.
    implicit: Vec<ImplicitParam>,
}

impl<'a> CoreDefinition<'a> {
    /// Lower `body`, the body of a definition with `signature`, and resolve
    /// its names. `week_start` and `aggregate_function_registry` lower it as
    /// where it is bound; they decide nothing of its names. A body with a
    /// subquery, which would read tables, or with an aggregate function,
    /// which a value of each row cannot be, is an error.
    pub(crate) fn lower(
        ast_pool: &'a AstPool,
        body: &'a Expr,
        signature: DefinitionSignature,
        week_start: u64,
        aggregate_function_registry: &'static AggregateRegistry,
    ) -> Result<Self> {
        let names = signature.names;
        let mut arena = CoreExprArena::with_aggregate_function_registry(
            ast_pool,
            week_start,
            aggregate_function_registry,
            names,
        );
        let root = arena.lower_ast_expr(body)?;
        if let Some(span) = arena.nodes.iter().find_map(|node| match node {
            CoreExpr::Subquery { span, .. } => Some(*span),
            _ => None,
        }) {
            return Err(ErrorCode::SemanticError(format!(
                "subqueries are not supported in the body of a {}: it reads only its parameters",
                signature.kind
            ))
            .set_span(span));
        }
        if let Some(span) = arena.nodes.iter().find_map(|node| match node {
            CoreExpr::AggregateFunction { span, .. } => Some(*span),
            _ => None,
        }) {
            return Err(aggregate_in_definition(signature.kind).set_span(span));
        }
        let implicit = arena.resolve_definition(
            root,
            &signature.params,
            signature.implicit_names().map(ImplicitParams::collect),
            Vec::new(),
            names,
        );
        Ok(Self {
            arena,
            root,
            signature,
            implicit,
        })
    }

    /// The implicit parameters of a compatible definition, which stand for
    /// the columns of the table it is applied to, after the declared ones.
    pub(crate) fn implicit_params(&self) -> &[ImplicitParam] {
        &self.implicit
    }

    /// Check that the body, of the definition `what`, reads only its
    /// parameters: every name in it is a parameter or a parameter of a lambda
    /// in it, and it names no window. It has no subquery, see `lower`.
    pub(crate) fn validate(&self, what: &str) -> Result<()> {
        for node in &self.arena.nodes {
            match node {
                CoreExpr::ColumnRef {
                    span,
                    column,
                    resolved: Some(resolved),
                } if resolved.is_err() => {
                    return Err(ErrorCode::SemanticError(format!(
                        "{column} in the body of {what} is not one of its parameters"
                    ))
                    .set_span(*span));
                }
                CoreExpr::AggregateWindowFunction { window, .. }
                | CoreExpr::GeneralWindowFunction { window, .. } => {
                    if let CoreWindow::Unresolved(err) = &window.window {
                        return Err(err.clone());
                    }
                }
                CoreExpr::CountAllWindowFunction {
                    window: CoreWindow::Unresolved(err),
                    ..
                } => return Err(err.clone()),
                _ => {}
            }
        }
        Ok(())
    }
}

/// What a type checker binds: where the names of the expressions it binds
/// come from and what the references in them stand for. The namespace of a
/// name, see `resolve_names.rs`, decides what it may refer to; the binding
/// scope gives the values of those references.
pub(super) struct BindingScope {
    pub(super) kind: ScopeKind,
    /// Where the node being bound is written, for the names of the
    /// expressions built while binding it, see `TypeChecker::with_name_env`.
    pub(super) written_at: Option<Arc<NameEnv>>,
}

pub(super) enum ScopeKind {
    /// An expression of a query, whose names are normalized as the session
    /// does and refer to its columns and SELECT items.
    Query,
    /// The body of a definition being applied, see `apply_definition`.
    Definition(DefinitionBinding),
}

/// The body of a definition being applied: the signature of the definition,
/// whose names the expressions built while binding the body resolve in, see
/// `TypeChecker::resolve_names_here`, and the arguments, the values of its
/// parameters by position.
pub(super) struct DefinitionBinding {
    pub(super) signature: DefinitionSignature,
    pub(super) implicit: Vec<ImplicitParam>,
    /// What the parameters stand for, not masked again, or the error finding
    /// one, reported where the parameter is bound.
    arguments: Vec<Result<DefinitionArgument>>,
}

/// What a parameter of a definition being applied stands for.
pub(super) enum DefinitionArgument {
    /// An input column, read as it is.
    Column(ColumnBinding),
    /// A value no input column has as it is, such as a virtual computed
    /// column, bound before the definition is applied.
    Expr(Box<(ScalarExpr, DataType)>),
}

impl BindingScope {
    pub(super) fn query() -> Self {
        Self {
            kind: ScopeKind::Query,
            written_at: None,
        }
    }

    /// The kind of the definition being applied, such as `masking policy`, if
    /// the scope is the body of one.
    pub(super) fn definition_kind(&self) -> Option<&'static str> {
        match &self.kind {
            ScopeKind::Definition(binding) => Some(binding.signature.kind),
            ScopeKind::Query => None,
        }
    }
}

/// An aggregate in the body of a definition of `kind`, which is evaluated for
/// each row where it is applied. An aggregating UDF called in the body is
/// found where the call is bound, see `TypeChecker::resolve_udf_call`.
pub(super) fn aggregate_in_definition(kind: &str) -> ErrorCode {
    ErrorCode::SemanticError(format!(
        "aggregate functions are not supported in the body of a {kind}: it is evaluated for each row"
    ))
}

impl<'a, A> TypeChecker<'a, A>
where A: TypeCheckAdapter
{
    /// Lower `body`, the body of a definition with `signature`, as this type
    /// checker binds expressions, see `CoreDefinition::lower`.
    pub(super) fn lower_definition<'p>(
        &self,
        ast_pool: &'p AstPool,
        body: &'p Expr,
        signature: DefinitionSignature,
    ) -> Result<CoreDefinition<'p>> {
        CoreDefinition::lower(
            ast_pool,
            body,
            signature,
            self.func_ctx.week_start as u64,
            self.adapter.aggregate_function_registry(),
        )
    }

    /// Bind `definition` with its parameters standing for `arguments`, by
    /// position.
    pub(super) fn apply_definition(
        &mut self,
        definition: &CoreDefinition<'_>,
        arguments: Vec<Result<DefinitionArgument>>,
    ) -> Result<Box<(ScalarExpr, DataType)>> {
        // The body, and the expressions built while binding it, are in the
        // definition, not where it is applied.
        let scope = BindingScope {
            kind: ScopeKind::Definition(DefinitionBinding {
                signature: definition.signature.clone(),
                implicit: definition.implicit.clone(),
                arguments,
            }),
            written_at: None,
        };
        let outer = std::mem::replace(&mut self.scope, scope);
        let result = self.resolve_checked_core(&definition.arena, definition.root);
        self.scope = outer;
        result
    }

    /// Bind `column_ref`, the parameter `param` of the definition being
    /// applied, to its argument, see `DefinitionBinding`.
    pub(super) fn bind_parameter(
        &mut self,
        span: Span,
        column_ref: &ColumnRef,
        param: ParamId,
    ) -> Result<(ScalarExpr, DataType)> {
        let argument = match &self.scope.kind {
            ScopeKind::Definition(binding) => binding.arguments.get(param.position()),
            ScopeKind::Query => None,
        };
        let column = match argument {
            Some(Ok(DefinitionArgument::Column(column))) => column.clone(),
            Some(Ok(DefinitionArgument::Expr(value))) => return Ok((**value).clone()),
            Some(Err(err)) => return Err(err.clone().set_span(span)),
            None => {
                return Err(ErrorCode::Internal(format!(
                    "{column_ref} is a parameter of a definition that is not applied"
                ))
                .set_span(span));
            }
        };
        self.check_grouping_column(span, &column)?;
        let data_type = *column.data_type.clone();
        Ok((BoundColumnRef { span, column }.into(), data_type))
    }
}

#[cfg(test)]
mod tests {
    use databend_common_ast::parser::Dialect;
    use databend_common_ast::parser::parse_expr;
    use databend_common_ast::parser::tokenize_sql;
    use databend_common_functions::aggregates::AGGR_REGISTRY;

    use super::*;
    use crate::planner::semantic::masking_policy_signature;

    /// A body stored before bodies were checked when a policy is created, as
    /// SQL can no longer write one, is not lowered where it is applied.
    #[test]
    fn rejects_a_stored_body_with_a_subquery() {
        let tokens = tokenize_sql("if(EXISTS (SELECT 1 FROM t), val, '***')").unwrap();
        let body = parse_expr(&tokens, Dialect::PostgreSQL).unwrap();
        let ast_pool = AstPool::new();
        let signature = masking_policy_signature(["val".to_string()]);
        let err = CoreDefinition::lower(&ast_pool, &body, signature, 0, &AGGR_REGISTRY)
            .err()
            .unwrap();
        assert!(
            err.message()
                .contains("subqueries are not supported in the body of a masking policy"),
            "{err}"
        );
    }
}
