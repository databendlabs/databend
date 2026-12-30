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
//! policies and SQL UDFs, and bound where they are applied with what the
//! parameters stand for there.
//!
//! The body of a definition is lowered and its names resolved on their own,
//! see `CoreExprArena::resolve_definition`: a name in it is a lambda
//! parameter or a parameter of the definition, `ResolvedRef::Parameter`,
//! never a name of the query it is applied in. Applying it binds the body
//! with its bound arguments, see `TypeChecker::apply_definition`, without
//! substituting argument ASTs into the body.
//!
//! A definition is a scalar expression with parameters referred to by
//! position, applied with input columns as its arguments, which are read as
//! they are, or with values bound before it is applied, see
//! `DefinitionArgument`: the expressions of virtual computed columns that a
//! masking policy reads, and the arguments of a SQL UDF call. The definitions
//! are masking policies, those expressions, and SQL UDFs. SQL UDF arguments
//! have a form for each evaluation phase; each parameter can use only one
//! form, see `DefinitionArgument::Phased`. The old AST expansion allowed
//! `sum(x) + x` by binding the two occurrences in different phases.
//!
//! Like SELECT aliases, SQL UDF parameters still stand for expressions, not
//! for values computed once and shared. Repeated references need not share
//! the result of a non-deterministic or stateful expression. A value-reference
//! model would need to define where and how often the value is computed.
//! A definition is not cached across applications.
//!
//! A definition is lowered the same way where it is created and where it is
//! applied, see `CoreDefinition::lower`: where a masking policy is created,
//! it is checked to read only its parameters, see `CoreDefinition::validate`.
//! A SQL UDF subquery has a query scope of its own and captures only the
//! definition's parameters. It cannot read a catalog table.

use std::fmt;
use std::sync::Arc;

use databend_common_ast::Span;
use databend_common_ast::ast::ColumnRef;
use databend_common_ast::ast::Expr;
use databend_common_ast::parser::Dialect;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::aggregate_function::AggregateRegistry;
use databend_common_expression::type_check::can_auto_cast_to;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_meta_app::principal::UserDefinedFunction;

use super::AstPool;
use super::CoreExpr;
use super::CoreExprArena;
use super::CoreExprId;
use super::NameEnv;
use super::TypeCheckAdapter;
use super::TypeChecker;
use super::resolve_names::ImplicitParam;
use super::resolve_names::ImplicitParams;
use crate::BindContext;
use crate::ColumnBinding;
use crate::DefinitionScope;
use crate::NameResolutionContext;
use crate::binder::ParamId;
use crate::plans::BoundColumnRef;
use crate::plans::CastExpr;
use crate::plans::ScalarExpr;
use crate::plans::UDFType;
use crate::plans::Visitor;
use crate::plans::walk_expr;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DefinitionKind {
    SqlUdf,
    MaskingPolicy,
    VirtualComputedColumn,
}

impl DefinitionKind {
    /// Row definitions cannot aggregate or contain subqueries, even through a SQL UDF.
    fn is_row(self) -> bool {
        match self {
            Self::SqlUdf => false,
            Self::MaskingPolicy | Self::VirtualComputedColumn => true,
        }
    }
}

impl fmt::Display for DefinitionKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::SqlUdf => "SQL UDF",
            Self::MaskingPolicy => "masking policy",
            Self::VirtualComputedColumn => "virtual computed column",
        })
    }
}

/// What a definition declares, which its body and every application of it
/// share: its parameters, by normalized name and in order, and how it
/// normalizes its names, the rule of its kind: that of a masking policy,
/// `MASKING_POLICY_NAMES`, whatever the session that applies it, and that of
/// the session for a SQL UDF, as where it is called.
#[derive(Clone)]
pub(crate) struct DefinitionSignature {
    kind: DefinitionKind,
    params: Arc<[String]>,
    names: NameResolutionContext,
    /// For a compatible definition, how the names of its body that are no
    /// parameter are normalized, which stand for the columns of the table it
    /// is applied to, see `ImplicitParams`.
    implicit_names: Option<NameResolutionContext>,
}

impl DefinitionSignature {
    pub(super) fn new(
        kind: DefinitionKind,
        params: Arc<[String]>,
        names: NameResolutionContext,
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

    pub(super) fn names(&self) -> &NameResolutionContext {
        &self.names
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
    /// subquery, which would read tables, is an error, and one with an
    /// aggregate function, which a value of each row cannot be, unless the
    /// signature allows it.
    pub(crate) fn lower(
        ast_pool: &'a AstPool,
        body: &'a Expr,
        signature: DefinitionSignature,
        week_start: u64,
        aggregate_function_registry: &'static AggregateRegistry,
    ) -> Result<Self> {
        let names = &signature.names;
        let mut arena = CoreExprArena::with_aggregate_function_registry(
            ast_pool,
            week_start,
            aggregate_function_registry,
            names,
        );
        let root = arena.lower_ast_expr(body)?;
        if signature.kind.is_row()
            && let Some(span) = arena.nodes.iter().find_map(|node| match node {
                CoreExpr::Subquery { span, .. } => Some(*span),
                _ => None,
            })
        {
            return Err(ErrorCode::SemanticError(format!(
                "subqueries are not supported in the body of a {}: it reads only its parameters",
                signature.kind
            ))
            .set_span(span));
        }
        if signature.kind.is_row()
            && let Some(span) = arena.nodes.iter().find_map(|node| match node {
                CoreExpr::AggregateFunction { span, .. } => Some(*span),
                _ => None,
            })
        {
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

    pub(super) fn aggregates(
        &self,
        cache: &super::UdfCache,
        name: &str,
        dialect: Dialect,
        load: &mut dyn FnMut(&str) -> Result<Option<UserDefinedFunction>>,
    ) -> Result<bool> {
        cache.aggregates(name, &self.arena, Some(self.root), dialect, load)
    }

    /// The implicit parameters of a compatible definition, which stand for
    /// the columns of the table it is applied to, after the declared ones.
    pub(crate) fn implicit_params(&self) -> &[ImplicitParam] {
        &self.implicit
    }

    /// Reject the nodes that a lambda body cannot hold, for a body applied
    /// in one, see `CoreExprArena::reject_lambda_body_nodes`.
    pub(super) fn reject_lambda_body_nodes(&self) -> Result<()> {
        self.arena.reject_lambda_body_nodes(0)
    }

    /// Check that the body, of the definition `what`, reads only its
    /// parameters: every name in it is a parameter or a parameter of a lambda
    /// in it, and it has no window function, whose value would depend on the
    /// other rows the query reads. It has no subquery nor aggregate function,
    /// see `lower`.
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
                CoreExpr::AggregateWindowFunction { span, .. }
                | CoreExpr::GeneralWindowFunction { span, .. }
                | CoreExpr::CountAllWindowFunction { span, .. } => {
                    return Err(ErrorCode::SemanticError(format!(
                        "window functions are not supported in the body of {what}: it is evaluated for each row"
                    ))
                    .set_span(*span));
                }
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
    /// A row definition's restrictions also apply inside the SQL UDFs it calls.
    row_definition: Option<DefinitionKind>,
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
    parameter_uses: Vec<ParameterUse>,
}

/// Relative to the call site, which may itself be inside an aggregate.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ArgumentPhase {
    Current,
    BeforeAggregate,
}

#[derive(Clone, Copy)]
struct ParameterUse {
    param: ParamId,
    phase: ArgumentPhase,
}

/// One bound form of a SQL UDF argument and the caller's parameters it reads.
/// Only the selected form contributes those reads to the caller's definition.
pub(super) struct PhasedArgument {
    value: Result<Box<(ScalarExpr, DataType)>>,
    parameter_uses: Vec<ParameterUse>,
}

/// What a parameter of a definition being applied stands for.
pub(super) enum DefinitionArgument {
    /// An input column, read as it is.
    Column(ColumnBinding),
    /// A value no input column has as it is, bound before the definition is
    /// applied, such as a virtual computed column or an argument of a SQL UDF
    /// call.
    Expr(Box<(ScalarExpr, DataType)>),
    /// A SQL UDF argument bound at the call site. A use in a grouped
    /// aggregate reads `before`; other uses read `current`. Only an
    /// aggregating body called outside an aggregate needs both forms.
    /// Unused arguments must still bind in the caller's current phase.
    Phased {
        before: Option<PhasedArgument>,
        current: PhasedArgument,
    },
}

impl DefinitionArgument {
    fn phased_value(&self, phase: ArgumentPhase) -> Option<&PhasedArgument> {
        match self {
            Self::Phased { before, current } => Some(match phase {
                ArgumentPhase::Current => current,
                ArgumentPhase::BeforeAggregate => before.as_ref().unwrap_or(current),
            }),
            _ => None,
        }
    }
}

impl DefinitionBinding {
    /// The query can correlate on parameters, not on names of the caller.
    pub(super) fn query_scope(
        &self,
        phase: ArgumentPhase,
        depth: usize,
    ) -> Result<DefinitionScope> {
        if self.signature.kind.is_row() {
            return Err(ErrorCode::Internal("subquery in a row definition"));
        }
        let args = self
            .signature
            .params
            .iter()
            .cloned()
            .zip(&self.arguments)
            .map(|(name, arg)| {
                let value = match arg {
                    Ok(arg) => arg
                        .phased_value(phase)
                        .expect("SQL UDF uses phased arguments")
                        .value
                        .clone()
                        .map(|value| *value),
                    Err(err) => Err(err.clone()),
                };
                (name, value)
            })
            .collect();
        Ok(DefinitionScope::udf_query(args, depth))
    }

    fn selected_argument_uses(&self) -> Result<Vec<ParameterUse>> {
        if self.signature.kind != DefinitionKind::SqlUdf {
            return Ok(Vec::new());
        }
        let mut phases = vec![None; self.signature.params.len()];
        for usage in &self.parameter_uses {
            let position = usage.param.position();
            if let Some(previous) = phases[position].replace(usage.phase)
                && previous != usage.phase
            {
                let name = &self.signature.params[position];
                return Err(ErrorCode::SemanticError(format!(
                    "SQL UDF parameter `{name}` cannot be used both before and after aggregation"
                )));
            }
        }
        let mut uses = Vec::new();
        for (argument, phase) in self.arguments.iter().zip(phases) {
            let argument = argument
                .as_ref()
                .map_err(Clone::clone)?
                .phased_value(phase.unwrap_or(ArgumentPhase::Current))
                .expect("SQL UDF uses phased arguments");
            if phase.is_some() {
                uses.extend_from_slice(&argument.parameter_uses);
            } else {
                // Validate an unused argument without recording a read of
                // any caller parameters it mentions.
                argument.value.as_ref().map_err(Clone::clone)?;
            }
        }
        Ok(uses)
    }
}

/// A body subquery rewrites its own plan. Captured arguments are already bound,
/// so their runtime calls won't go through the usual call resolvers here.
struct CapturedCalls<'a>(&'a mut BindContext);

impl<'a> Visitor<'a> for CapturedCalls<'_> {
    fn visit(&mut self, expr: &'a ScalarExpr) -> Result<()> {
        match expr {
            ScalarExpr::AsyncFunctionCall(_) => self.0.have_async_func = true,
            ScalarExpr::UDFCall(call) => match &call.udf_type {
                UDFType::Server(_) => self.0.have_udf_server = true,
                UDFType::Script(_) | UDFType::ScriptWithExternalAccess(_) => {
                    self.0.have_udf_script = true;
                }
            },
            ScalarExpr::UDAFCall(_) => self.0.have_udf_script = true,
            _ => {}
        }
        walk_expr(self, expr)
    }
}

impl BindingScope {
    pub(super) fn query() -> Self {
        Self {
            kind: ScopeKind::Query,
            row_definition: None,
            written_at: None,
        }
    }

    /// The kind of the definition being applied, such as `masking policy`, if
    /// the scope is the body of one.
    pub(super) fn definition_kind(&self) -> Option<DefinitionKind> {
        match &self.kind {
            ScopeKind::Definition(binding) => Some(binding.signature.kind),
            ScopeKind::Query => None,
        }
    }

    /// The enclosing row definition, including when inside a SQL UDF it calls.
    pub(super) fn row_definition(&self) -> Option<DefinitionKind> {
        self.row_definition
    }
}

/// An aggregate in the body of a definition of `kind`, which is evaluated for
/// each row where it is applied. An aggregating UDF called in the body is
/// found where the call is bound, see `TypeChecker::resolve_udf_call`.
pub(super) fn aggregate_in_definition(kind: DefinitionKind) -> ErrorCode {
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

    pub(super) fn argument_phase(&self) -> ArgumentPhase {
        if self.in_aggregate_argument() {
            ArgumentPhase::BeforeAggregate
        } else {
            ArgumentPhase::Current
        }
    }

    /// The declared cast belongs to the definition, not the caller's grouping
    /// expression. Prepare it once per form for all reads, including subqueries.
    /// Keep errors on the form: only the selected phase needs to be valid.
    pub(super) fn init_udf_parameter(
        &self,
        udf_name: &str,
        name: &str,
        target: Option<&DataType>,
        current: PhasedArgument,
        before: Option<PhasedArgument>,
    ) -> DefinitionArgument {
        let Some(target) = target else {
            return DefinitionArgument::Phased { before, current };
        };
        let cast = |bound: Box<(ScalarExpr, DataType)>| {
            if bound.1 == *target {
                return Ok(bound);
            }
            let (scalar, source) = *bound;
            let span = scalar.span();
            if !can_auto_cast_to(&source, target, BUILTIN_FUNCTIONS.default_cast_rules(), &[]) {
                return Err(ErrorCode::SemanticError(format!(
                    "Cannot implicitly cast argument `{name}` of SQL UDF `{udf_name}` from {source} to {target}"
                ))
                .set_span(span));
            }
            if let ScalarExpr::ConstantExpr(c) | ScalarExpr::TypedConstantExpr(c, _) = &scalar
                && let Some(value) = self.cast_constant(span, c.value.clone(), source, target)
            {
                return Ok(Self::folded_constant_of_type(span, value, target.clone()).into_pair());
            }
            let cast = CastExpr {
                span,
                is_try: false,
                argument: Box::new(scalar),
                target_type: Box::new(target.clone()),
            };
            Ok(Box::new((cast.into(), target.clone())))
        };
        let init = |mut arg: PhasedArgument| {
            arg.value = arg.value.and_then(cast);
            arg
        };
        DefinitionArgument::Phased {
            before: before.map(init),
            current: init(current),
        }
    }

    /// Keep reads made by this form separate until the callee selects it.
    pub(super) fn bind_argument_form(
        &mut self,
        bind: impl FnOnce(&mut Self) -> Result<Box<(ScalarExpr, DataType)>>,
    ) -> PhasedArgument {
        let ScopeKind::Definition(binding) = &mut self.scope.kind else {
            let scope = self.bind_context.definition_scope.clone();
            let Some(uses) = scope.udf_parameter_uses() else {
                return PhasedArgument {
                    value: bind(self),
                    parameter_uses: Vec::new(),
                };
            };
            let outer = std::mem::take(&mut *uses.lock());
            let value = bind(self);
            let selected = std::mem::replace(&mut *uses.lock(), outer);
            return PhasedArgument {
                value,
                parameter_uses: selected
                    .into_iter()
                    .map(|position| ParameterUse {
                        param: ParamId::new(position),
                        phase: ArgumentPhase::Current,
                    })
                    .collect(),
            };
        };
        let outer = std::mem::take(&mut binding.parameter_uses);
        let value = bind(self);
        let ScopeKind::Definition(binding) = &mut self.scope.kind else {
            unreachable!("binding an argument restores its caller's scope")
        };
        let parameter_uses = std::mem::replace(&mut binding.parameter_uses, outer);
        PhasedArgument {
            value,
            parameter_uses,
        }
    }

    pub(super) fn record_query_parameter_uses(
        &mut self,
        query_scope: &DefinitionScope,
        phase: ArgumentPhase,
    ) {
        if let ScopeKind::Definition(binding) = &mut self.scope.kind {
            let uses = query_scope
                .udf_parameter_uses()
                .expect("SQL UDF subquery scope");
            binding
                .parameter_uses
                .extend(uses.lock().iter().map(|&position| ParameterUse {
                    param: ParamId::new(position),
                    phase,
                }));
        }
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
        let kind = definition.signature.kind;
        let scope = BindingScope {
            kind: ScopeKind::Definition(DefinitionBinding {
                signature: definition.signature.clone(),
                implicit: definition.implicit.clone(),
                arguments,
                parameter_uses: Vec::new(),
            }),
            row_definition: self.scope.row_definition.or(kind.is_row().then_some(kind)),
            written_at: None,
        };
        let outer = std::mem::replace(&mut self.scope, scope);
        let result = self.resolve_checked_core(&definition.arena, definition.root);
        let scope = std::mem::replace(&mut self.scope, outer);
        let ScopeKind::Definition(binding) = scope.kind else {
            unreachable!("applying a definition leaves its scope in place")
        };
        let uses = binding.selected_argument_uses()?;
        let result = result?;
        match &mut self.scope.kind {
            ScopeKind::Definition(caller) => caller.parameter_uses.extend(uses),
            ScopeKind::Query => {
                if let Some(captures) = self.bind_context.definition_scope.udf_parameter_uses() {
                    captures
                        .lock()
                        .extend(uses.into_iter().map(|usage| usage.param.position()));
                }
            }
        }
        Ok(result)
    }

    /// Bind `column_ref`, the parameter `param` of the definition being
    /// applied, to its argument, see `DefinitionBinding`.
    pub(super) fn bind_parameter(
        &mut self,
        span: Span,
        column_ref: &ColumnRef,
        param: ParamId,
    ) -> Result<(ScalarExpr, DataType)> {
        let phase = self.argument_phase();
        let (argument, parameter_uses) = match &mut self.scope.kind {
            ScopeKind::Definition(binding) => (
                binding.arguments.get(param.position()),
                &mut binding.parameter_uses,
            ),
            ScopeKind::Query => {
                let value = self
                    .bind_context
                    .definition_scope
                    .udf_param_value(param.position())
                    .ok_or_else(|| ErrorCode::Internal("SQL UDF subquery parameter is missing"))?
                    .clone()
                    .map_err(|err| err.set_span(span))?;
                CapturedCalls(self.bind_context).visit(&value.0)?;
                return Ok(value);
            }
        };
        let column = match argument {
            Some(Ok(DefinitionArgument::Column(column))) => column.clone(),
            Some(Ok(DefinitionArgument::Expr(value))) => return Ok((**value).clone()),
            Some(Ok(arg @ DefinitionArgument::Phased { .. })) => {
                let arg = arg.phased_value(phase).unwrap();
                parameter_uses.push(ParameterUse { param, phase });
                return arg
                    .value
                    .clone()
                    .map(|value| *value)
                    .map_err(|err| err.set_span(span));
            }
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
