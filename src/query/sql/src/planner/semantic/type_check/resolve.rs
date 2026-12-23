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

use std::collections::BTreeSet;
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_ast::ast::ColumnRef;
use databend_common_ast::ast::Expr;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::FunctionKind;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_common_meta_app::principal::UDFDefinition;
use databend_common_meta_app::principal::UserDefinedFunction;
use unicase::Ascii;

use super::AstPool;
use super::CoreExpr;
use super::CoreExprArena;
use super::CoreExprId;
use super::NameEnv;
use super::TypeCheckAdapter;
use super::TypeChecker;
use super::definition::BindingScope;
use super::definition::ScopeKind;
use super::resolve_names::ClauseScope;
use super::resolve_names::ImplicitParams;
use super::rewrite_function;
use crate::BindContext;
use crate::MetadataRef;
use crate::NameResolutionContext;
use crate::binder::AliasLookup;
use crate::binder::GroupingScopeState;
use crate::binder::SelectItemId;
use crate::binder::VisibleAliases;
use crate::planner::semantic::normalize_identifier;
use crate::planner::semantic::rewrite_scalar_with_stored_columns;
use crate::plans::ScalarExpr;

impl<'a, A> TypeChecker<'a, A>
where A: TypeCheckAdapter
{
    pub fn try_create_with_adapter(
        bind_context: &'a mut BindContext,
        adapter: A,
        name_resolution_ctx: &'a NameResolutionContext,
        metadata: MetadataRef,
        aliases: &'a [(String, ScalarExpr)],
    ) -> Result<Self> {
        Self::try_create_with_adapter_and_aliases(
            bind_context,
            adapter,
            name_resolution_ctx,
            metadata,
            AliasLookup::all(aliases),
        )
    }

    pub fn try_create_with_adapter_and_aliases(
        bind_context: &'a mut BindContext,
        adapter: A,
        name_resolution_ctx: &'a NameResolutionContext,
        metadata: MetadataRef,
        aliases: AliasLookup<'a>,
    ) -> Result<Self> {
        let func_ctx = adapter.function_context()?;
        let dialect = adapter.sql_dialect()?;
        let item_values = aliases.values();
        let allow_stored_column_rewrite = adapter.allow_stored_column_rewrite();
        Ok(Self {
            bind_context,
            adapter,
            dialect,
            func_ctx,
            session_names: name_resolution_ctx,
            metadata,
            aliases,
            item_values,
            select_items: None,
            in_aggregate_function: false,
            in_window_function: false,
            apply_masking_policy: true,
            masking_where_aliases: None,
            resolving_masking_where_aliases: Vec::new(),
            forbid_virtual_computed_column: false,
            grouping_key: Default::default(),
            grouping_key_memo: Default::default(),
            lambda_params: Vec::new(),
            require_context_independent: false,
            pre_fold_expr_validator: None,
            binding_table_key: false,
            binding_udf_body: false,
            scope: BindingScope::query(),
            allow_stored_column_rewrite,
            stored_rewrite_depth: 0,
        })
    }

    /// Only maintenance bindings opt out; normal SELECT and DML use masking policies.
    pub(crate) fn set_apply_masking_policy(&mut self, apply: bool) {
        self.apply_masking_policy = apply;
    }

    /// Let an alias in a SELECT WHERE that uses unmasked values stand for
    /// the expression at its node in `arena`, bound in place.
    pub(crate) fn set_masking_where_aliases(
        &mut self,
        arena: &'a CoreExprArena<'a>,
        aliases: &'a [(SelectItemId, CoreExprId)],
    ) {
        self.masking_where_aliases = Some((arena, aliases));
    }

    pub(crate) fn set_forbid_virtual_computed_column(&mut self, forbid: bool) {
        self.forbid_virtual_computed_column = forbid;
    }

    /// Reject expressions whose value may depend on the session, including
    /// parts already folded to constants while binding.
    pub(crate) fn set_require_context_independent(&mut self, require: bool) {
        self.require_context_independent = require;
    }

    /// Validate every pre-fold checked scalar/cast expression (and reject session-reading
    /// core expressions) before bind-time constant folding can erase context dependence.
    pub(crate) fn set_pre_fold_expr_validator(
        &mut self,
        validator: Option<
            fn(
                &databend_common_expression::Expr,
                &databend_common_expression::FunctionContext,
            ) -> bool,
        >,
    ) {
        self.pre_fold_expr_validator = validator;
    }

    /// Bind a persisted partition or cluster key. The key is evaluated on each
    /// written block without a query plan, so it must bind the same way in every
    /// session and never to a subquery.
    pub(crate) fn set_binding_table_key(&mut self, binding: bool) {
        self.binding_table_key = binding;
    }

    /// An arena for expressions that this type checker binds, in a statement
    /// whose pool is `ast_pool`.
    pub(super) fn core_expr_arena<'p>(&self, ast_pool: &'p AstPool) -> CoreExprArena<'p> {
        CoreExprArena::with_aggregate_function_registry(
            ast_pool,
            self.func_ctx.week_start as u64,
            self.adapter.aggregate_function_registry(),
            self.column_names(),
        )
    }

    /// Resolve the node `root` of `arena`, which the caller lowered, maybe
    /// with the other clauses of its query.
    pub(crate) fn resolve_checked_core(
        &mut self,
        arena: &CoreExprArena<'_>,
        root: CoreExprId,
    ) -> Result<Box<(ScalarExpr, DataType)>> {
        self.adapter.check_core_expr_context(arena)?;
        self.record_context_deps(arena.context_deps);
        // The nodes below bind their values through the checks on scalar calls and
        // casts, and their children are nodes of the arena checked here too. A map
        // access becomes `get`-style calls or a virtual column, and a literal array
        // casts its constants without the session. Other nodes may fold values of
        // the session into constants, such as `timezone()`.
        if (self.require_context_independent || self.pre_fold_expr_validator.is_some())
            && (arena.reads_session_context
                || !arena.nodes.iter().all(|node| match node {
                    CoreExpr::ColumnRef { .. }
                    | CoreExpr::Literal { .. }
                    | CoreExpr::Array { .. }
                    | CoreExpr::Map { .. }
                    | CoreExpr::Tuple { .. }
                    | CoreExpr::Call { .. }
                    | CoreExpr::ScalarFunction { .. }
                    | CoreExpr::Cast { .. }
                    | CoreExpr::MapAccess { .. }
                    | CoreExpr::InList { .. } => true,
                    CoreExpr::LambdaFunction { .. } => !self.require_context_independent,
                    CoreExpr::SpecialFunction { function, .. } => {
                        function.binds_through_checked_calls()
                    }
                    _ => false,
                }))
        {
            return Err(ErrorCode::SemanticError(
                "The expression may depend on the session context",
            ));
        }
        self.stored_rewrite_depth += 1;
        let resolved =
            self.with_own_grouping_key_memo(|type_checker| type_checker.resolve_core(arena, root));
        self.stored_rewrite_depth -= 1;
        let mut pair = resolved?;
        if self.stored_rewrite_depth == 0 {
            self.try_rewrite_stored_columns(&mut pair.0, true)?;
        }
        Ok(pair)
    }

    pub(super) fn can_rewrite_stored_columns(&self) -> bool {
        if !self.allow_stored_column_rewrite
            || matches!(self.scope.kind, ScopeKind::Definition(_))
            || self.binding_table_key
            || self.binding_udf_body
            || self.forbid_virtual_computed_column
            || self.pre_fold_expr_validator.is_some()
        {
            return false;
        }
        if self.binding_item_form()
            && self
                .bind_context
                .grouping_scope_state()
                .is_some_and(GroupingScopeState::after_aggregate)
        {
            return false;
        }
        self.metadata.read().has_stored_table_indexes()
    }

    pub(super) fn try_rewrite_stored_columns(
        &self,
        scalar: &mut ScalarExpr,
        skip_aggregates: bool,
    ) -> Result<()> {
        if !self.can_rewrite_stored_columns() {
            return Ok(());
        }
        rewrite_scalar_with_stored_columns(
            scalar,
            self.bind_context,
            &self.metadata,
            &self.func_ctx,
            skip_aggregates,
        )
    }

    pub(super) fn can_lower_core_scalar_function(func_name: &str) -> bool {
        if TypeChecker::<()>::all_special_functions().contains(&Ascii::new(func_name))
            || rewrite_function::rewrite_function_name(func_name).is_some()
        {
            return false;
        }
        BUILTIN_FUNCTIONS
            .get_property(func_name)
            .map(|property| property.kind != FunctionKind::SRF)
            .unwrap_or(false)
    }

    #[recursive::recursive]
    pub fn resolve(&mut self, expr: &Expr) -> Result<Box<(ScalarExpr, DataType)>> {
        // An expression bound on its own, such as a DDL expression or a
        // masking policy, has a pool of its own.
        let ast_pool = AstPool::new();
        let mut arena = self.core_expr_arena(&ast_pool);
        let root = arena.lower_ast_expr(expr)?;
        self.resolve_names_here(&mut arena, root);
        self.resolve_checked_core(&arena, root)
    }

    /// How the names of columns, SELECT aliases and lambda parameters in
    /// what is being bound are normalized: as the session does for a query,
    /// as the definition does for its body, see `BindingScope`. A definition
    /// decides only the names in its own namespace, see `object_names`.
    pub(super) fn column_names(&self) -> &'a NameResolutionContext {
        match &self.scope.kind {
            ScopeKind::Query => self.session_names,
            ScopeKind::Definition(binding) => binding.signature.names(),
        }
    }

    /// How the names of the objects that an expression calls or reads are
    /// normalized, such as UDFs and sequences, and the body of a SQL UDF it
    /// calls: as the session does, in the body of a definition too. These are
    /// names of the catalog, not of the namespace of the expression, see
    /// `column_names`.
    pub(super) fn object_names(&self) -> &'a NameResolutionContext {
        self.session_names
    }

    /// Run `f`, which binds a node written at `env`, see `NameEnv`.
    pub(super) fn with_name_env<T>(
        &mut self,
        env: Option<&Arc<NameEnv>>,
        f: impl FnOnce(&mut Self) -> T,
    ) -> T {
        let env = std::mem::replace(&mut self.scope.written_at, env.cloned());
        let result = f(self);
        self.scope.written_at = env;
        result
    }

    /// Resolve the names under `root`, an expression that this type checker
    /// binds next, see `resolve_names.rs`. An expression built while binding
    /// a node resolves its names where the node is written, see `NameEnv`;
    /// one bound on its own in the clause this type checker binds, with the
    /// aliases it binds with.
    pub(super) fn resolve_names_here(&mut self, arena: &mut CoreExprArena<'_>, root: CoreExprId) {
        let env = self.name_env_here();
        // An expression built while binding the body of a definition, such
        // as the expanded body of a SQL UDF that it calls, is in the
        // definition, see `CoreExprArena::resolve_definition`.
        if let ScopeKind::Definition(binding) = &self.scope.kind {
            let signature = binding.signature.clone();
            let implicit = signature
                .implicit_names()
                .map(|names| ImplicitParams::known(names, binding.implicit.clone()));
            arena.resolve_definition(
                root,
                signature.params(),
                implicit,
                env.lambda_params.clone(),
                signature.names(),
            );
            return;
        }
        arena.lower_window_references(&self.bind_context.window_definitions, self.session_names);
        // Whether a UDF is a UDAF script decides only which aliases its
        // arguments see, so it is loaded only where they see some.
        let sees_aliases = match &env.aliases {
            VisibleAliases::None => false,
            VisibleAliases::All => true,
            VisibleAliases::Items { end, .. } => *end > 0,
        };
        let udaf_scripts = if env.order.prefers_aliases() && sees_aliases {
            self.udaf_scripts_called(arena, root)
        } else {
            HashSet::new()
        };
        self.with_clause_scope(&env, &udaf_scripts, |scope| {
            arena.resolve_names(root, scope)
        });
    }

    /// Where an expression being bound is written, see `resolve_names_here`.
    fn name_env_here(&self) -> Arc<NameEnv> {
        match &self.scope.written_at {
            Some(env) => env.clone(),
            None => Arc::new(NameEnv {
                order: self.bind_context.expr_context.name_order(),
                aliases: self.aliases.visible(),
                lambda_params: Vec::new(),
            }),
        }
    }

    /// Call `f` with the scope of the clause this type checker binds, where
    /// `env` says an expression is written, which calls the UDAF scripts
    /// `udaf_scripts`.
    fn with_clause_scope<T>(
        &self,
        env: &NameEnv,
        udaf_scripts: &HashSet<String>,
        f: impl FnOnce(&ClauseScope<'_>) -> T,
    ) -> T {
        let grouping_aliases = match &self.select_items {
            Some(items) => items.exprs().group_by_aliases(),
            None => AliasLookup::all(&[]),
        };
        f(&ClauseScope {
            input: self.bind_context,
            name_resolution_ctx: self.column_names(),
            order: env.order,
            aliases: self.aliases.restrict(&env.aliases),
            grouping_aliases,
            udaf_scripts,
            lambda_params: env.lambda_params.clone(),
        })
    }

    /// The value that `column` stands for where the expression being bound is
    /// written, if it is a script variable reference that SQL names nothing by there, see
    /// `ScriptVarRef`.
    pub(super) fn script_value_here(&self, column: &ColumnRef) -> Option<Expr> {
        if matches!(self.scope.kind, ScopeKind::Definition(_)) {
            return None;
        }
        let env = self.name_env_here();
        self.with_clause_scope(&env, &HashSet::new(), |scope| scope.script_value(column))
    }

    /// The UDAF scripts that the expression under `root` calls, by normalized
    /// name. A UDF that does not load is none: binding the call reports why.
    fn udaf_scripts_called(
        &mut self,
        arena: &CoreExprArena<'_>,
        root: CoreExprId,
    ) -> HashSet<String> {
        let names = arena
            .udf_call_names(root)
            .into_iter()
            .map(|name| normalize_identifier(name, self.object_names()).name)
            .collect::<BTreeSet<_>>();
        names
            .into_iter()
            .filter(|name| {
                matches!(
                    self.resolve_udf_from_cache(name),
                    Ok(Some(UserDefinedFunction {
                        definition: UDFDefinition::UDAFScript(_),
                        ..
                    }))
                )
            })
            .collect()
    }
}
