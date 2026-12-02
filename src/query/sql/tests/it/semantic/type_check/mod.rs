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
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use databend_common_ast::Span;
use databend_common_ast::parser::parse_expr;
use databend_common_ast::parser::tokenize_sql;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::aggregate_function::AggregateRegistry;
use databend_common_expression::types::DataType;
use databend_common_expression::types::NumberDataType;
use databend_common_functions::aggregates::AGGR_REGISTRY;
use databend_common_meta_app::principal::StageInfo;
use databend_common_meta_app::principal::UDFScript;
use databend_common_meta_app::principal::UDFServer;
use databend_common_meta_app::principal::UserDefinedFunction;
use databend_common_meta_app::principal::UserInfo;
use databend_common_meta_app::tenant::Tenant;
use databend_common_settings::Settings;
use databend_common_sql::AuthFunction;
use databend_common_sql::BindContext;
use databend_common_sql::ColumnBindingBuilder;
use databend_common_sql::Metadata;
use databend_common_sql::NameResolutionContext;
use databend_common_sql::NamespaceFunction;
use databend_common_sql::SessionFunction;
use databend_common_sql::Symbol;
use databend_common_sql::TypeCheckAdapter;
use databend_common_sql::TypeCheckDictionary;
use databend_common_sql::TypeChecker;
use databend_common_sql::UdfAdapter;
use databend_common_sql::UdfValidationConfig;
use databend_common_sql::Visibility;
use databend_common_sql::binder::ExprContext;
use databend_common_sql::format_scalar;
use databend_common_sql::plans::DictGetFunctionArgument;
use databend_common_sql::plans::DictionarySource;
use databend_common_sql::plans::RedisSource;
use databend_common_sql::plans::ScalarExpr;
use parking_lot::RwLock;

use crate::framework::golden::SqlTestCase;
use crate::framework::golden::SqlTestOutcome;
use crate::framework::golden::open_golden_file;
use crate::framework::golden::write_case_header;
use crate::framework::golden::write_case_outcome_body;
use crate::framework::init_testing_globals;

#[derive(Clone)]
struct TestTypeCheckAdapter {
    settings: Arc<Settings>,
    func_ctx: FunctionContext,
    udf_adapter: TestUdfAdapter,
    forbid_udf: bool,
    effective_role_names: Vec<String>,
    result_cache_uncacheable: Arc<AtomicBool>,
    result_cache_current_date: Arc<RwLock<Option<i32>>>,
}

impl TestTypeCheckAdapter {
    fn new(settings: Arc<Settings>) -> Self {
        Self {
            settings,
            func_ctx: FunctionContext::default(),
            udf_adapter: TestUdfAdapter::default(),
            forbid_udf: false,
            effective_role_names: vec!["analyst".to_string(), "reader".to_string()],
            result_cache_uncacheable: Arc::new(AtomicBool::new(false)),
            result_cache_current_date: Arc::new(RwLock::new(None)),
        }
    }

    fn with_udf_adapter(mut self, udf_adapter: TestUdfAdapter) -> Self {
        self.udf_adapter = udf_adapter;
        self
    }

    fn with_forbid_udf(mut self, forbid_udf: bool) -> Self {
        self.forbid_udf = forbid_udf;
        self
    }

    fn result_cache_uncacheable(&self) -> bool {
        self.result_cache_uncacheable.load(Ordering::Relaxed)
    }

    fn result_cache_current_date(&self) -> Option<i32> {
        *self.result_cache_current_date.read()
    }
}

#[derive(Clone, Default)]
struct TestUdfAdapter {
    definitions: Arc<HashMap<String, Option<UserDefinedFunction>>>,
    validation_config: UdfValidationConfig,
    definition_load_count: Arc<AtomicUsize>,
    code_load_count: Arc<AtomicUsize>,
    stage_load_count: Arc<AtomicUsize>,
    cloud_script_count: Arc<AtomicUsize>,
}

impl TestUdfAdapter {
    fn with_definitions(definitions: impl IntoIterator<Item = UserDefinedFunction>) -> Self {
        Self {
            definitions: Arc::new(
                definitions
                    .into_iter()
                    .map(|udf| (udf.name.clone(), Some(udf)))
                    .collect(),
            ),
            ..Default::default()
        }
    }

    fn with_enable_udf_sandbox(mut self) -> Self {
        self.validation_config.enable_udf_sandbox = true;
        self
    }

    fn definition_load_count(&self) -> usize {
        self.definition_load_count.load(Ordering::Relaxed)
    }

    fn code_load_count(&self) -> usize {
        self.code_load_count.load(Ordering::Relaxed)
    }

    fn stage_load_count(&self) -> usize {
        self.stage_load_count.load(Ordering::Relaxed)
    }

    fn cloud_script_count(&self) -> usize {
        self.cloud_script_count.load(Ordering::Relaxed)
    }
}

impl UdfAdapter for TestUdfAdapter {
    fn load_definition(&self, udf_name: &str) -> Result<Option<UserDefinedFunction>> {
        self.definition_load_count.fetch_add(1, Ordering::Relaxed);
        Ok(self.definitions.get(udf_name).cloned().unwrap_or(None))
    }

    fn load_stage_locations(&self, _locations: &[String]) -> Result<Vec<(StageInfo, String)>> {
        self.stage_load_count.fetch_add(1, Ordering::Relaxed);
        Ok(Vec::new())
    }

    fn load_udf_code(&self, code: String) -> Result<Vec<u8>> {
        self.code_load_count.fetch_add(1, Ordering::Relaxed);
        Ok(code.into_bytes())
    }

    fn validation_config(&self) -> Result<UdfValidationConfig> {
        Ok(self.validation_config.clone())
    }

    fn apply_udf_cloud_script(
        &self,
        _resource_name: &str,
        udf_definition: UDFScript,
    ) -> Result<UDFServer> {
        self.cloud_script_count.fetch_add(1, Ordering::Relaxed);
        let UDFScript {
            handler,
            language,
            arg_types,
            return_type,
            immutable,
            ..
        } = udf_definition;
        Ok(UDFServer {
            external_access_integrations: vec![],
            address: "http://127.0.0.1:8815".to_string(),
            handler,
            headers: Default::default(),
            language,
            arg_names: Vec::new(),
            arg_types,
            return_type,
            immutable,
        })
    }
}

impl TypeCheckAdapter for TestTypeCheckAdapter {
    type UdfAdapter = TestUdfAdapter;

    fn function_context(&self) -> Result<FunctionContext> {
        Ok(self.func_ctx.clone())
    }

    fn sql_dialect(&self) -> Result<databend_common_ast::parser::Dialect> {
        self.settings.get_sql_dialect()
    }

    fn inlist_to_join_threshold(&self) -> Result<usize> {
        self.settings.get_inlist_to_join_threshold()
    }

    fn max_inlist_to_or(&self) -> Result<u64> {
        self.settings.get_max_inlist_to_or()
    }

    fn enable_decimal_sum_widening(&self) -> Result<bool> {
        self.settings.get_enable_decimal_sum_widening()
    }

    fn timezone(&self) -> Result<String> {
        self.settings.get_timezone()
    }

    fn default_nulls_first(&self, asc: bool) -> Result<bool> {
        Ok(self.settings.get_nulls_first()(asc))
    }

    fn aggregate_function_registry(&self) -> &'static AggregateRegistry {
        &AGGR_REGISTRY
    }

    fn udf_adapter(&self) -> Result<Self::UdfAdapter> {
        Ok(self.udf_adapter.clone())
    }

    fn forbid_udf(&self) -> bool {
        self.forbid_udf
    }

    fn validate_sequence(&self, sequence_name: &str) -> Result<()> {
        if sequence_name == "seq" {
            Ok(())
        } else {
            Err(ErrorCode::SemanticError(format!(
                "unknown mock sequence {sequence_name}"
            )))
        }
    }

    fn resolve_dictionary(
        &self,
        db_name: Option<&str>,
        dict_name: &str,
        attr_name: &str,
    ) -> Result<TypeCheckDictionary> {
        if dict_name != "dict" {
            return Err(ErrorCode::SemanticError(format!(
                "unknown mock dictionary {dict_name}"
            )));
        }
        if attr_name != "field" {
            return Err(ErrorCode::SemanticError(format!(
                "unknown mock dictionary attribute {attr_name}"
            )));
        }
        Ok(TypeCheckDictionary {
            db_name: db_name.unwrap_or("default").to_string(),
            attr_type: DataType::String,
            primary_type: DataType::Number(NumberDataType::Int64),
            func_arg: DictGetFunctionArgument {
                dict_source: DictionarySource::Redis(RedisSource {
                    host: "127.0.0.1".to_string(),
                    port: 6379,
                    username: None,
                    password: None,
                    db_index: None,
                }),
                default_value: Scalar::String(String::new()),
            },
        })
    }

    fn resolve_read_file_stage_info(&self, _span: Span, stage_name: &str) -> Result<StageInfo> {
        Ok(StageInfo::new_user_stage(stage_name))
    }

    fn resolve_namespace_function(&self, function: NamespaceFunction) -> Result<Scalar> {
        match function {
            NamespaceFunction::CurrentCatalog | NamespaceFunction::CurrentDatabase => {
                Ok(Scalar::String("default".to_string()))
            }
        }
    }

    fn resolve_session_function(&self, function: SessionFunction<'_>) -> Result<Scalar> {
        match function {
            SessionFunction::Version => Ok(Scalar::String(String::new())),
            SessionFunction::ConnectionId => Ok(Scalar::String("lite-conn".to_string())),
            SessionFunction::ClientSessionId => Ok(Scalar::String(String::new())),
            SessionFunction::LastQueryId(_) | SessionFunction::Variable(_) => Ok(Scalar::Null),
        }
    }

    fn resolve_authorization_function(&self, function: AuthFunction) -> Result<Scalar> {
        match function {
            AuthFunction::CurrentUser => Ok(Scalar::String(
                UserInfo::new_no_auth("root", "%")
                    .identity()
                    .display()
                    .to_string(),
            )),
            AuthFunction::CurrentRole => Ok(Scalar::String(String::new())),
            AuthFunction::CurrentSecondaryRoles => Ok(Scalar::String(
                serde_json::json!({ "roles": "", "value": "ALL" }).to_string(),
            )),
            AuthFunction::CurrentAvailableRoles => Ok(Scalar::String("[]".to_string())),
            AuthFunction::CurrentTenantId => Ok(Scalar::String("test_tenant".to_string())),
        }
    }

    fn resolve_effective_role_names(&self) -> Result<Vec<String>> {
        Ok(self.effective_role_names.clone())
    }

    fn set_result_cache_uncacheable(&self) {
        self.result_cache_uncacheable.store(true, Ordering::Relaxed);
    }

    fn set_result_cache_current_date(&self, today: i32) {
        *self.result_cache_current_date.write() = Some(today);
    }
}

fn add_test_column(bind_context: &mut BindContext, index: usize, name: &str, data_type: DataType) {
    bind_context.add_column_binding(
        ColumnBindingBuilder::new(
            name.to_string(),
            Symbol::new(index),
            Box::new(data_type.wrap_nullable()),
            Visibility::Visible,
        )
        .column_position(Some(index + 1))
        .build(),
    );
}

fn test_bind_context(expr_context: ExprContext) -> BindContext {
    let mut bind_context = BindContext::new();
    add_test_column(
        &mut bind_context,
        0,
        "number",
        DataType::Number(NumberDataType::Int64),
    );
    add_test_column(&mut bind_context, 1, "text", DataType::String);
    add_test_column(&mut bind_context, 2, "pattern", DataType::String);
    add_test_column(
        &mut bind_context,
        3,
        "delta",
        DataType::Number(NumberDataType::Int32),
    );
    add_test_column(&mut bind_context, 4, "flag", DataType::Boolean);
    add_test_column(&mut bind_context, 5, "ts", DataType::Timestamp);
    add_test_column(&mut bind_context, 6, "date", DataType::Date);
    bind_context.expr_context = expr_context;
    bind_context
}

fn resolve_type_check_sql(
    sql: &str,
    adapter: TestTypeCheckAdapter,
    bind_context: &mut BindContext,
) -> Result<(ScalarExpr, DataType)> {
    resolve_type_check_sql_with_aliases(sql, adapter, bind_context, &[])
}

fn resolve_type_check_sql_with_aliases(
    sql: &str,
    adapter: TestTypeCheckAdapter,
    bind_context: &mut BindContext,
    aliases: &[(String, ScalarExpr)],
) -> Result<(ScalarExpr, DataType)> {
    init_testing_globals();
    let tokens = tokenize_sql(sql)?;
    let dialect = adapter.sql_dialect()?;
    let expr = parse_expr(&tokens, dialect)?;

    let name_resolution_ctx = NameResolutionContext::try_from(adapter.settings.as_ref())?;
    let metadata = Arc::new(RwLock::new(Metadata::default()));
    let mut type_checker = TypeChecker::try_create_with_adapter(
        bind_context,
        adapter,
        &name_resolution_ctx,
        metadata,
        aliases,
    )?;
    type_checker.resolve(&expr).map(|resolved| *resolved)
}

/// The outcome of binding `case`. The type returned with a bound expression,
/// the type it records, and the type it has once lowered must agree, so that
/// planning and execution see the same type.
fn type_check_outcome(
    case: &SqlTestCase,
    result: Result<(ScalarExpr, DataType)>,
) -> SqlTestOutcome {
    let (scalar, data_type) = match result {
        Ok(bound) => bound,
        Err(err) => {
            return SqlTestOutcome::Error {
                code: err.code(),
                message: err.message(),
            };
        }
    };
    assert_eq!(
        scalar.data_type().as_ref(),
        &data_type,
        "{}: recorded type differs from the returned type",
        case.name
    );
    if let Ok(expr) = scalar.as_expr() {
        assert_eq!(
            expr.data_type(),
            &data_type,
            "{}: lowered type differs from the returned type",
            case.name
        );
    }
    SqlTestOutcome::Plan(format!(
        "scalar: {}\ntype: {}",
        format_scalar(&scalar),
        data_type
    ))
}

async fn type_check_case_in_context(
    case: &SqlTestCase,
    expr_context: ExprContext,
) -> Result<SqlTestOutcome> {
    init_testing_globals();
    assert!(
        case.setup_sqls.is_empty(),
        "type_check tests use a dependency-only adapter and do not run setup SQL"
    );
    let settings = Settings::create(Tenant::new_literal("default"));
    let adapter = TestTypeCheckAdapter::new(settings);
    let mut bind_context = test_bind_context(expr_context);

    let result = resolve_type_check_sql(case.sql, adapter, &mut bind_context);
    Ok(type_check_outcome(case, result))
}

async fn type_check_case_with_settings(
    case: &SqlTestCase,
    settings: Arc<Settings>,
    expr_context: ExprContext,
) -> Result<SqlTestOutcome> {
    assert!(
        case.setup_sqls.is_empty(),
        "type_check tests use a dependency-only adapter and do not run setup SQL"
    );
    let adapter = TestTypeCheckAdapter::new(settings);
    let mut bind_context = test_bind_context(expr_context);

    let result = resolve_type_check_sql(case.sql, adapter, &mut bind_context);
    Ok(type_check_outcome(case, result))
}

async fn run_type_check_cases_in_context(
    file_name: &str,
    cases: &[SqlTestCase],
    expr_context: ExprContext,
) -> Result<()> {
    let mut file = open_golden_file("semantic/type_check", file_name)?;

    for (index, case) in cases.iter().enumerate() {
        if index > 0 {
            writeln!(file)?;
        }
        write_case_header(&mut file, case)?;
        let outcome = type_check_case_in_context(case, expr_context).await?;
        write_case_outcome_body(&mut file, &outcome)?;
    }

    Ok(())
}

async fn run_type_check_cases(file_name: &str, cases: &[SqlTestCase]) -> Result<()> {
    run_type_check_cases_in_context(file_name, cases, ExprContext::Unknown).await
}

async fn run_type_check_cases_with_settings(
    file_name: &str,
    cases: &[SqlTestCase],
    settings: Arc<Settings>,
    expr_context: ExprContext,
) -> Result<()> {
    let mut file = open_golden_file("semantic/type_check", file_name)?;

    for (index, case) in cases.iter().enumerate() {
        if index > 0 {
            writeln!(file)?;
        }
        write_case_header(&mut file, case)?;
        let outcome = type_check_case_with_settings(case, settings.clone(), expr_context).await?;
        write_case_outcome_body(&mut file, &outcome)?;
    }

    Ok(())
}

mod aggregate;
mod async_functions;
mod column;
mod core_expr;
mod date;
mod folding;
mod in_list;
mod lambda;
mod literal;
mod rewrite_function;
mod scalar_constant;
mod scalar_fold;
mod scalar_function;
mod scalar_rewrite;
mod search;
mod set_returning;
mod special_function;
mod string;
mod traversal;
mod udf;
mod variant;
mod variant_paths;
mod vector;
mod window;
