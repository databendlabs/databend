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

use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;

use databend_common_ast::Span;
use databend_common_ast::ast::ColumnRef;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::Literal;
use databend_common_ast::ast::Query;
use databend_common_ast::ast::TypeName;
use databend_common_ast::parser::Dialect;
use databend_common_catalog::catalog::CatalogManager;
use databend_common_catalog::table_context::TableContext;
use databend_common_cloud_control::cloud_api::CloudControlApiProvider;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ContextDep;
use databend_common_expression::ContextDeps;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::aggregate_function::AggregateRegistry;
use databend_common_expression::types::DataType;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_meta_app::principal::StageInfo;
use databend_common_meta_app::principal::UDFScript;
use databend_common_meta_app::principal::UDFServer;
use databend_common_meta_app::principal::UserDefinedFunction;
use databend_common_users::UserApiProvider;
use databend_common_users::security_policy_cache::CachedSecurityPolicy;
use databend_common_users::security_policy_cache::SecurityPolicyCacheManager;
use smallvec::SmallVec;
use tokio::runtime::Handle;

use super::AstPool;
use super::name_resolution::NameResolutionContext;
use crate::BindContext;
use crate::ColumnBinding;
use crate::MetadataRef;
use crate::binder::AliasLookup;
use crate::binder::ItemValues;
use crate::binder::ResolvedRef;
use crate::binder::SelectItemId;
use crate::binder::SelectItems;
use crate::optimizer::ir::SExpr;
use crate::planner::expression::UDFValidator;
use crate::planner::expression::UdfValidationConfig;
use crate::plans::DictGetFunctionArgument;

const DEFAULT_DECIMAL_PRECISION: u8 = 38;
const DEFAULT_DECIMAL_SCALE: u8 = 0;

mod adapter;
mod aggregate;
mod aggregate_facts;
pub(crate) use aggregate_facts::UdafNames;
pub(crate) use udf::sql_udf_aggregates;
pub(crate) use udf::sql_udf_body;
mod async_functions;
mod column;
mod core_expr;
mod date;
mod definition;
pub(crate) use date::AdjacentDayFunction;
pub(crate) use date::adjacent_day_function;
pub(crate) use date::extract_function;
pub(crate) use date::last_day_function;
pub(crate) use definition::CoreDefinition;
mod grouping_key;
mod in_list;
mod lambda;
mod literal;
mod masking;
pub(crate) use masking::column_masking_policy;
pub(crate) use masking::masking_policy_signature;
mod persisted;
mod pre_aggregate;
pub use grouping_key::GroupingKeyIdentities;
pub use persisted::PersistedTypeCheckAdapter;
mod resolve;
mod resolve_names;
pub(crate) use resolve_names::ClauseScope;
use resolve_names::NameEnv;
mod rewrite_function;
mod scalar_constant;
mod scalar_fold;
mod scalar_function;
mod scalar_rewrite;
mod search;
mod set_returning;
mod special_function;
pub(crate) use special_function::is_context_function;
pub(crate) use special_function::is_value_function;
mod string;
mod subquery;
mod udf;
mod variant;
mod vector;
pub(crate) use vector::is_vector_distance_function;
mod window;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct CoreExprId {
    index: usize,
}

type CoreExprArgs = SmallVec<[CoreExprId; 4]>;
type CoreMapEntries = SmallVec<[(Literal, CoreExprId); 4]>;
type CoreFunctionParams = SmallVec<[(String, CoreExprId); 4]>;
type CoreOrderByExprs = SmallVec<[CoreOrderByExpr; 4]>;
type CoreDisplayExprArg = (String, CoreExprId);
type CoreDisplayExprArgs = SmallVec<[CoreDisplayExprArg; 4]>;
type CoreUdfCallArgs = SmallVec<[(String, CoreExprId); 4]>;

/// The lowered expressions of a query block, or of a definition bound on its
/// own, such as the body of a SQL UDF.
pub struct CoreExprArena<'a> {
    /// The pool of the statement, which the binders of the subqueries in the
    /// nodes move the ASTs they build into.
    ast_pool: &'a AstPool,
    nodes: Vec<CoreExpr<'a>>,
    /// Where the nodes that bind expressions built while binding them are
    /// written, see `resolve_names::NameEnv`, by node.
    name_envs: Vec<Arc<NameEnv>>,
    node_envs: HashMap<CoreExprId, usize>,
    week_start: u64,
    /// Whether lowering read the session, such as `week_start` for `date_trunc(week, ...)`.
    reads_session_context: bool,
    /// The context lowering folded values of, see `ContextDeps`.
    context_deps: ContextDeps,
    pub(super) aggregate_function_registry: &'static AggregateRegistry,
    /// How identifiers are normalized, for the parameters of lambdas.
    name_resolution_ctx: NameResolutionContext,
}

enum CoreExpr<'a> {
    ColumnRef {
        span: Span,
        column: &'a ColumnRef,
        /// What the name refers to, once the names of the arena are resolved
        /// before it is bound, see `resolve_names.rs`.
        resolved: Option<Box<Result<ResolvedRef>>>,
    },
    Literal {
        span: Span,
        value: Scalar,
    },
    Array {
        span: Span,
        exprs: CoreExprArgs,
    },
    Map {
        span: Span,
        kvs: CoreMapEntries,
    },
    Tuple {
        span: Span,
        exprs: CoreExprArgs,
    },
    MapAccess {
        span: Span,
        expr_span: Span,
        expr: CoreExprId,
        paths: VecDeque<(Span, Literal)>,
    },
    Call {
        span: Span,
        func_name: &'static str,
        args: CoreExprArgs,
    },
    UdfCall {
        span: Span,
        name: &'a Identifier,
        args: CoreUdfCallArgs,
        /// The arguments as written, which a SQL UDF that aggregates is
        /// expanded with, see `udf.rs`.
        ast_args: &'a [Expr],
        /// Whether the call has an OVER clause, which no user-defined function
        /// supports.
        has_window: bool,
        // Carried through to UDF resolution, where scalar UDFs and UDAFs are
        // distinguished before a FILTER clause can be handled or rejected.
        filter: Option<&'a Expr>,
    },
    LambdaFunction {
        span: Span,
        func_name: &'static str,
        args: CoreExprArgs,
        /// The names of the parameters, normalized.
        lambda_params: Vec<String>,
        lambda_expr: CoreExprId,
    },
    SearchFunction {
        span: Span,
        function: search::CoreSearchFunction,
    },
    AsyncFunction {
        span: Span,
        function: async_functions::CoreAsyncFunction<'a>,
    },
    SetReturningFunction {
        span: Span,
        func_name: &'static str,
        args: CoreExprArgs,
    },
    ScalarFunction {
        span: Span,
        func_name: &'static str,
        params: CoreFunctionParams,
        args: CoreExprArgs,
    },
    InList {
        span: Span,
        expr: CoreExprId,
        list: CoreExprArgs,
        not: bool,
    },
    Subquery {
        span: Span,
        subquery: &'a Query,
        typ: crate::plans::SubqueryType,
        child_expr: Option<CoreExprId>,
        compare_op: Option<crate::plans::SubqueryComparisonOp>,
    },
    Cast {
        span: Span,
        is_try: bool,
        expr: CoreExprId,
        target_type: TypeName,
    },
    SpecialFunction {
        span: Span,
        function: special_function::SpecialFunction,
    },
    AggregateFunction {
        display_name: String,
        span: Span,
        func_name: String,
        distinct: bool,
        params: CoreFunctionParams,
        args: CoreExprArgs,
        remove_count_args: bool,
        order_by: CoreOrderByExprs,
    },
    AggregateWindowFunction {
        display_name: String,
        span: Span,
        func_name: String,
        distinct: bool,
        params: CoreFunctionParams,
        args: CoreExprArgs,
        remove_count_args: bool,
        order_by: CoreOrderByExprs,
        window: window::CoreWindowDesc<'a>,
    },
    CountAllWindowFunction {
        display_name: String,
        span: Span,
        window: window::CoreWindow<'a>,
    },
    GeneralWindowFunction {
        display_name: String,
        span: Span,
        func_name: &'static str,
        args: CoreExprArgs,
        order_by: CoreOrderByExprs,
        window: window::CoreWindowDesc<'a>,
    },
    StageLocation {
        span: Span,
        location: &'a str,
    },
}

struct CoreOrderByExpr {
    pub(super) expr: CoreExprId,
    pub(super) asc: Option<bool>,
    pub(super) nulls_first: Option<bool>,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct StageLocationParam {
    pub param_name: String,
    pub relative_path: String,
    pub stage_info: StageInfo,
}

#[derive(Clone, Copy)]
pub enum NamespaceFunction {
    CurrentCatalog,
    CurrentDatabase,
}

#[derive(Clone, Copy)]
pub enum SessionFunction<'a> {
    Version,
    ConnectionId,
    ClientSessionId,
    LastQueryId(i32),
    Variable(&'a str),
}

#[derive(Clone, Copy)]
pub enum AuthFunction {
    CurrentUser,
    CurrentRole,
    CurrentSecondaryRoles,
    CurrentAvailableRoles,
    CurrentTenantId,
}

impl NamespaceFunction {
    pub fn name(&self) -> &'static str {
        match self {
            NamespaceFunction::CurrentCatalog => "current_catalog()",
            NamespaceFunction::CurrentDatabase => "current_database()",
        }
    }

    /// The context the value of the function comes from, see `ContextDeps`.
    pub fn context_deps(&self) -> ContextDeps {
        match self {
            NamespaceFunction::CurrentCatalog => ContextDep::CurrentCatalog.into(),
            NamespaceFunction::CurrentDatabase => ContextDep::CurrentDatabase.into(),
        }
    }
}

impl SessionFunction<'_> {
    pub fn name(&self) -> &'static str {
        match self {
            SessionFunction::Version => "version()",
            SessionFunction::ConnectionId => "connection_id()",
            SessionFunction::ClientSessionId => "client_session_id()",
            SessionFunction::LastQueryId(_) => "last_query_id()",
            SessionFunction::Variable(_) => "getvariable()",
        }
    }

    /// The context the value of the function comes from, see `ContextDeps`. The id of an
    /// earlier query is not described: `RESULT_SCAN(last_query_id())` relies on the query
    /// result cache as it is.
    pub fn context_deps(&self) -> ContextDeps {
        match self {
            SessionFunction::Version => ContextDep::Version.into(),
            SessionFunction::ConnectionId => ContextDep::ConnectionId.into(),
            SessionFunction::ClientSessionId => ContextDep::ClientSessionId.into(),
            SessionFunction::LastQueryId(_) => ContextDeps::EMPTY,
            SessionFunction::Variable(_) => ContextDep::Variables.into(),
        }
    }
}

impl AuthFunction {
    pub fn name(&self) -> &'static str {
        match self {
            AuthFunction::CurrentUser => "current_user()",
            AuthFunction::CurrentRole => "current_role()",
            AuthFunction::CurrentSecondaryRoles => "current_secondary_roles()",
            AuthFunction::CurrentAvailableRoles => "current_available_roles()",
            AuthFunction::CurrentTenantId => "current_tenant_id()",
        }
    }

    /// The context the value of the function comes from, see `ContextDeps`.
    pub fn context_deps(&self) -> ContextDeps {
        match self {
            AuthFunction::CurrentUser => ContextDep::CurrentUser.into(),
            AuthFunction::CurrentRole => ContextDep::CurrentRole.into(),
            // The adapter binds the roles with their value in the result cache key, and keeps
            // the plan out of the plan cache: granting a role changes them.
            AuthFunction::CurrentSecondaryRoles | AuthFunction::CurrentAvailableRoles => {
                ContextDeps::EMPTY
            }
            AuthFunction::CurrentTenantId => ContextDep::Tenant.into(),
        }
    }
}

pub struct TypeCheckSubqueryPlan {
    pub s_expr: SExpr,
    pub output_context: BindContext,
}

pub struct TypeCheckDictionary {
    pub db_name: String,
    pub attr_type: DataType,
    pub primary_type: DataType,
    pub func_arg: DictGetFunctionArgument,
}

#[derive(Clone)]
pub struct FullTypeCheckAdapter {
    ctx: Arc<dyn TableContext>,
    dependencies: FullTypeCheckAdapterDependencies,
    forbid_udf: bool,
    skip_sequence_check: bool,
}

#[derive(Clone)]
struct FullTypeCheckAdapterDependencies {
    async_runtime_handle: fn() -> Result<Handle>,
    aggregate_function_registry: &'static AggregateRegistry,
    license_manager: Arc<LicenseManagerSwitch>,
    catalog_manager: Arc<CatalogManager>,
    user_api_provider: Arc<UserApiProvider>,
    storage_allow_insecure: bool,
    security_policy_cache_manager: Arc<SecurityPolicyCacheManager>,
    cloud_control_api_provider: Option<Arc<CloudControlApiProvider>>,
}

/// Attach a location to semantic diagnostics without changing runtime/access
/// errors or replacing a more precise location from a nested expression.
fn with_semantic_span(err: ErrorCode, span: Span) -> ErrorCode {
    if err.code() == ErrorCode::SemanticError("").code() && err.span().is_none() {
        err.set_span(span)
    } else {
        err
    }
}

fn missing_type_check_adapter_dependency(name: &str) -> ErrorCode {
    ErrorCode::SemanticError(format!("type check adapter does not provide {name}"))
}

fn unsupported_context_function(name: &str, hint: Option<&str>) -> ErrorCode {
    let hint = hint.map(|hint| format!("; {hint}")).unwrap_or_default();
    ErrorCode::SemanticError(format!(
        "`{name}` depends on the session or query context and is not allowed in persisted or storage-level expressions{hint}"
    ))
}

pub trait UdfAdapter: Clone {
    fn load_definition(&self, _udf_name: &str) -> Result<Option<UserDefinedFunction>> {
        Err(missing_type_check_adapter_dependency("definition loader"))
    }

    fn load_stage_locations(&self, _locations: &[String]) -> Result<Vec<(StageInfo, String)>> {
        Err(missing_type_check_adapter_dependency("stage loader"))
    }

    fn load_udf_code(&self, _code: String) -> Result<Vec<u8>> {
        Err(missing_type_check_adapter_dependency("code loader"))
    }

    fn fold_udf_server(
        &self,
        _name: &str,
        _args: impl Iterator<Item = Scalar>,
        _udf_definition: UDFServer,
    ) -> Result<Scalar> {
        Err(missing_type_check_adapter_dependency("udf server folding"))
    }

    fn validate_udf_server(&self, definition: &UDFServer) -> Result<()> {
        if !definition.external_access_integrations.is_empty() {
            return Err(missing_type_check_adapter_dependency(
                "external access validation",
            ));
        }
        UDFValidator::is_udf_server_allowed_with_config(
            &definition.address,
            &self.validation_config()?,
        )
    }

    fn validation_config(&self) -> Result<UdfValidationConfig> {
        Err(missing_type_check_adapter_dependency(
            "udf validation config",
        ))
    }

    fn apply_udf_cloud_script(
        &self,
        _resource_name: &str,
        _udf_definition: UDFScript,
    ) -> Result<UDFServer> {
        Err(missing_type_check_adapter_dependency("udf cloud script"))
    }
}

pub trait TypeCheckAdapter: Clone + Sized {
    type UdfAdapter: UdfAdapter;

    fn function_context(&self) -> Result<FunctionContext>;

    fn sql_dialect(&self) -> Result<Dialect>;

    fn inlist_to_join_threshold(&self) -> Result<usize>;

    fn max_inlist_to_or(&self) -> Result<u64>;

    fn enable_decimal_sum_widening(&self) -> Result<bool>;

    /// Gates `TIMESTAMP_NTZ` in SQL typed by a user. Expressions that are
    /// already persisted keep the default, so they stay readable after the
    /// setting is turned off.
    fn enable_timestamp_ntz(&self) -> Result<bool> {
        Ok(true)
    }

    fn timezone(&self) -> Result<String> {
        Err(unsupported_context_function("timezone()", None))
    }

    fn default_nulls_first(&self, _asc: bool) -> Result<bool> {
        Err(unsupported_context_function(
            "array_sort()",
            Some("specify NULLS FIRST or NULLS LAST explicitly"),
        ))
    }

    fn aggregate_function_registry(&self) -> &'static AggregateRegistry;

    fn udf_adapter(&self) -> Result<Self::UdfAdapter>;

    fn check_core_expr_context(&self, _arena: &CoreExprArena<'_>) -> Result<()> {
        Ok(())
    }

    fn forbid_udf(&self) -> bool {
        false
    }

    fn allow_stored_column_rewrite(&self) -> bool {
        false
    }

    fn validate_sequence(&self, _sequence_name: &str) -> Result<()> {
        Err(missing_type_check_adapter_dependency("sequence resolver"))
    }

    fn resolve_dictionary(
        &self,
        _db_name: Option<&str>,
        _dict_name: &str,
        _attr_name: &str,
    ) -> Result<TypeCheckDictionary> {
        Err(missing_type_check_adapter_dependency("dictionary resolver"))
    }

    fn resolve_read_file_stage_info(&self, _span: Span, _stage_name: &str) -> Result<StageInfo> {
        Err(missing_type_check_adapter_dependency("stage resolver"))
    }

    /// Bind `subquery`, whose ASTs built while binding are moved into
    /// `ast_pool`, the pool of the query that contains it.
    fn bind_subquery(
        &self,
        _ast_pool: &AstPool,
        _parent_context: &BindContext,
        _name_resolution_ctx: &NameResolutionContext,
        _metadata: MetadataRef,
        _subquery: &Query,
    ) -> Result<TypeCheckSubqueryPlan> {
        Err(missing_type_check_adapter_dependency("subquery planner"))
    }

    fn resolve_namespace_function(&self, function: NamespaceFunction) -> Result<Scalar> {
        Err(unsupported_context_function(function.name(), None))
    }

    fn resolve_session_function(&self, function: SessionFunction<'_>) -> Result<Scalar> {
        Err(unsupported_context_function(function.name(), None))
    }

    fn resolve_authorization_function(&self, function: AuthFunction) -> Result<Scalar> {
        Err(unsupported_context_function(function.name(), None))
    }

    fn resolve_effective_role_names(&self) -> Result<Vec<String>> {
        Err(unsupported_context_function("is_role_in_session()", None))
    }

    fn set_result_cache_uncacheable(&self) {}

    fn resolve_data_mask_policy(
        &self,
        _policy_id: u64,
    ) -> Result<Option<Arc<CachedSecurityPolicy>>> {
        Ok(None)
    }
}

/// A helper for type checking.
///
/// `TypeChecker::resolve` first lowers an AST `Expr` into a core expression tree,
/// then resolves the lowered tree into a typed expression `Scalar`. At the same
/// time, name resolution will be performed, which check validity of unbound
/// `ColumnRef` and try to replace it with qualified `BoundColumnRef`.
///
/// If failed, a `SemanticError` will be raised. This may caused by incompatible
/// argument types of expressions, or unresolvable columns.
pub struct TypeChecker<'a, A> {
    bind_context: &'a mut BindContext,
    adapter: A,
    dialect: Dialect,
    func_ctx: FunctionContext,
    /// How the session normalizes names, which those of a query follow, see
    /// `names`.
    session_names: &'a NameResolutionContext,
    metadata: MetadataRef,

    /// The SELECT aliases that a name not resolved before binding may resolve
    /// to, with their values, see `column_target`.
    aliases: AliasLookup<'a>,
    /// The values of the SELECT items that a name resolved before binding
    /// refers to, by item, see `resolve_names.rs`. Never looked up by name.
    item_values: ItemValues<'a>,
    // The SELECT items of a grouped query whose pre-aggregate forms the
    // aliases may resolve to, see `type_check/pre_aggregate.rs`.
    select_items: Option<SelectItems<'a>>,

    // true if current expr is inside an aggregate function.
    // This is used to check if there is nested aggregate function.
    in_aggregate_function: bool,

    // true if current expr is inside a window function.
    // This is used to allow aggregation function in window's aggregate function.
    in_window_function: bool,

    apply_masking_policy: bool,
    /// Only the ScalarBinder for a SELECT WHERE enables this. New binders used by
    /// subqueries, JOIN, HAVING, and policy expressions do not inherit it.
    masking_where_aliases: Option<(&'a CoreExprArena<'a>, &'a [(SelectItemId, CoreExprId)])>,
    resolving_masking_where_aliases: Vec<SelectItemId>,
    forbid_virtual_computed_column: bool,

    // Grouping-key matching state, see `grouping_key.rs`.
    grouping_key: grouping_key::GroupingKeyState,
    // Grouping-key matching work memoized for the arena being bound, see
    // `grouping_key.rs`.
    grouping_key_memo: grouping_key::GroupingKeyMemo,
    // The parameters of the lambdas whose bodies are being bound, the
    // innermost last, see `lambda.rs`.
    lambda_params: Vec<Vec<ColumnBinding>>,
    require_context_independent: bool,
    pre_fold_expr_validator: Option<
        fn(&databend_common_expression::Expr, &databend_common_expression::FunctionContext) -> bool,
    >,
    // Whether a persisted table key is being bound, see `set_binding_table_key`.
    binding_table_key: bool,
    // Whether the body of a SQL UDF is being bound, see `resolve_udf_definition`.
    binding_udf_body: bool,
    /// What is being bound, a query or the body of a definition, see
    /// `definition::BindingScope`.
    scope: definition::BindingScope,
    allow_stored_column_rewrite: bool,
    stored_rewrite_depth: usize,
}

#[cfg(test)]
mod masking_where_tests;

#[cfg(test)]
mod diagnostic_tests {
    use super::*;

    #[test]
    fn semantic_span_preserves_nested_locations_and_permission_errors() {
        let span = Some((0..10).into());
        let nested_span = Some((2..5).into());
        assert_eq!(
            with_semantic_span(ErrorCode::SemanticError("unsupported capability"), span).span(),
            span
        );
        assert_eq!(
            with_semantic_span(
                ErrorCode::SemanticError("nested context").set_span(nested_span),
                span,
            )
            .span(),
            nested_span
        );
        let permission = ErrorCode::PermissionDenied("ACCESS SEQUENCE is required");
        let unchanged = with_semantic_span(permission.clone(), span);
        assert_eq!(unchanged.span(), permission.span());
        assert_eq!(unchanged.code(), permission.code());
        assert_eq!(unchanged.message(), permission.message());
    }
}
