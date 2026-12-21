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

use databend_common_ast::ast::Expr;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::FunctionKind;
use databend_common_expression::types::DataType;
use databend_common_functions::BUILTIN_FUNCTIONS;
use unicase::Ascii;

use super::CoreExpr;
use super::CoreExprArena;
use super::CoreExprId;
use super::TypeCheckAdapter;
use super::TypeChecker;
use super::rewrite_function;
use crate::BindContext;
use crate::MetadataRef;
use crate::NameResolutionContext;
use crate::binder::AliasLookup;
use crate::binder::GroupingScopeState;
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
        let allow_stored_column_rewrite = adapter.allow_stored_column_rewrite();
        Ok(Self {
            bind_context,
            adapter,
            dialect,
            func_ctx,
            name_resolution_ctx,
            metadata,
            aliases,
            select_items: None,
            in_aggregate_function: false,
            in_window_function: false,
            in_masking_policy: false,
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
        aliases: &'a [(String, CoreExprId)],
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

    pub(super) fn core_expr_arena(&self) -> CoreExprArena<'a> {
        CoreExprArena::with_aggregate_function_registry(
            self.func_ctx.week_start as u64,
            self.adapter.aggregate_function_registry(),
            self.name_resolution_ctx,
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
            || self.in_masking_policy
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
        let mut arena = self.core_expr_arena();
        let root = arena.lower_ast_expr(expr)?;
        self.resolve_checked_core(&arena, root)
    }
}
