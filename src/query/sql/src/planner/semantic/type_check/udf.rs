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
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use databend_common_ast::Span;
use databend_common_ast::ast::ColumnID;
use databend_common_ast::ast::ColumnRef;
use databend_common_ast::ast::Expr;
use databend_common_ast::ast::FileLocation;
use databend_common_ast::ast::FunctionCall as ASTFunctionCall;
use databend_common_ast::ast::Identifier;
use databend_common_ast::ast::LambdaArgument;
use databend_common_ast::ast::Query;
use databend_common_ast::ast::SelectTarget;
use databend_common_ast::ast::SetExpr;
use databend_common_ast::ast::TypeName;
use databend_common_ast::ast::UriLocation;
use databend_common_ast::parser::Dialect;
use databend_common_ast::parser::parse_expr;
use databend_common_ast::parser::tokenize_sql;
use databend_common_ast::visit::VisitControl;
use databend_common_ast::visit::Visitor as AstVisitor;
use databend_common_ast::visit::VisitorMut as AstVisitorMut;
use databend_common_ast::visit::Walk;
use databend_common_ast::visit::WalkMut;
use databend_common_base::runtime::GLOBAL_MEM_STAT;
use databend_common_catalog::table_context::TableContext;
use databend_common_cloud_control::client_config::build_client_config;
use databend_common_cloud_control::client_config::make_request;
use databend_common_cloud_control::pb::CreateWorkerRequest;
use databend_common_compress::CompressAlgorithm;
use databend_common_compress::DecompressDecoder;
use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::FunctionContext;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::convert_to_type_name;
use databend_common_functions::GENERAL_LAMBDA_FUNCTIONS;
use databend_common_functions::is_builtin_function;
use databend_common_meta_app::principal::LambdaUDF;
use databend_common_meta_app::principal::ScalarUDF;
use databend_common_meta_app::principal::StageInfo;
use databend_common_meta_app::principal::StageType;
use databend_common_meta_app::principal::UDAFScript;
use databend_common_meta_app::principal::UDFDefinition;
use databend_common_meta_app::principal::UDFScript;
use databend_common_meta_app::principal::UDFServer;
use databend_common_meta_app::principal::UserDefinedFunction;
use databend_common_meta_app::storage::StorageParams;
use databend_common_storage::init_stage_operator;
use databend_common_users::UserApiProvider;
use itertools::Itertools;
use parking_lot::RwLock;
use serde_json::json;
use serde_json::to_string;
use unicase::Ascii;

use super::AstPool;
use super::CoreExpr;
use super::CoreExprArena;
use super::CoreExprId;
use super::CoreUdfCallArgs;
use super::FullTypeCheckAdapter;
use super::StageLocationParam;
use super::TypeChecker;
use super::UdafNames;
use super::UdfAdapter;
use super::definition::aggregate_in_definition;
use super::rewrite_function::rewrite_function_name;
use crate::BindContext;
use crate::ColumnBindingBuilder;
use crate::Metadata;
use crate::NameResolutionContext;
use crate::Symbol;
use crate::Visibility;
use crate::binder::StagePathAccess;
use crate::binder::StageResolver;
use crate::binder::wrap_cast;
use crate::planner::expression::UDFValidator;
use crate::planner::semantic::normalize_identifier;
use crate::plans::CastExpr;
use crate::plans::ConstantExpr;
use crate::plans::ScalarExpr;
use crate::plans::UDAFCall;
use crate::plans::UDFCall;
use crate::plans::UDFField;
use crate::plans::UDFLambdaCall;
use crate::plans::UDFLanguage;
use crate::plans::UDFScriptCode;
use crate::plans::UDFType;
use crate::plans::VisitorMut;
use crate::plans::walk_expr_mut;

#[derive(Debug, Clone)]
struct UdfAsset {
    location: String,
    url: String,
    headers: BTreeMap<String, String>,
}

impl<'a> CoreExprArena<'a> {
    pub(super) fn try_lower_udf_call(
        &mut self,
        span: Span,
        func_name: &str,
        func: &'a ASTFunctionCall,
    ) -> Result<Option<CoreExprId>> {
        if is_builtin_function(func_name)
            || TypeChecker::<()>::all_special_functions().contains(&Ascii::new(func_name))
            || rewrite_function_name(func_name).is_some()
        {
            return Ok(None);
        }

        if !func.order_by.is_empty() {
            return Err(ErrorCode::SemanticError(
                "only aggregate functions allowed in within group syntax",
            )
            .set_span(span));
        }

        // Whether the name is a scalar UDF or a UDAF is only known after loading
        // the definition, so carry the FILTER clause through and reject it during
        // resolution rather than here.
        let args = func
            .args
            .iter()
            .map(|arg| Ok::<_, ErrorCode>((format!("{}", arg), self.lower_ast_expr(arg)?)))
            .collect::<Result<CoreUdfCallArgs>>()?;
        Ok(Some(self.alloc(CoreExpr::UdfCall {
            span,
            name: &func.name,
            args,
            ast_args: &func.args,
            has_window: func.window.is_some(),
            filter: func.filter.as_deref(),
        })))
    }
}

// UDF server expects unsigned types in UINT* form instead of SQL unsigned names.
fn udf_type_string(data_type: &TableDataType) -> String {
    let sql_name = data_type.sql_name();
    match sql_name.as_str() {
        "TINYINT UNSIGNED" => "UINT8".to_string(),
        "SMALLINT UNSIGNED" => "UINT16".to_string(),
        "INT UNSIGNED" => "UINT32".to_string(),
        "BIGINT UNSIGNED" => "UINT64".to_string(),
        _ => sql_name,
    }
}

fn table_type_to_data_type(ty: &TableDataType) -> DataType {
    DataType::from(ty)
}

fn table_types_to_data_types(tys: &[TableDataType]) -> Vec<DataType> {
    tys.iter().map(table_type_to_data_type).collect()
}

fn build_udf_cloud_script(
    code: &str,
    handler: &str,
    imports: &[UdfAsset],
    packages: &[String],
    input_types: &[String],
    result_type: &str,
) -> Result<String> {
    const UDF_CLOUD_SCRIPT_TEMPLATE: &str = include_str!("udf_cloud_script.sh.tpl");
    const UDF_IMPORTS_BLOCK_TEMPLATE: &str = include_str!("udf_cloud_imports_block.sh.tpl");
    const UDF_IMPORT_DOWNLOADER_TEMPLATE: &str = include_str!("udf_import_downloader.sh.tpl");
    let server_stub = build_udf_cloud_server_stub(handler, input_types, result_type)?;
    let imports_json = if imports.is_empty() {
        None
    } else {
        let imports_payload = imports
            .iter()
            .map(|asset| {
                json!({
                    "location": asset.location.as_str(),
                    "url": asset.url.as_str(),
                    "headers": &asset.headers,
                })
            })
            .collect::<Vec<_>>();
        Some(to_string(&imports_payload)?)
    };
    let mut contents = vec![code, server_stub.as_str()];
    if let Some(json) = imports_json.as_ref() {
        contents.push(json);
    }
    let code_marker = unique_heredoc_marker("UDF_CODE", &contents);
    let server_marker = unique_heredoc_marker("UDF_SERVER", &contents);
    let imports_marker = imports_json
        .as_ref()
        .map(|_| unique_heredoc_marker("UDF_IMPORTS", &contents));

    let packages = packages
        .iter()
        .map(|pkg| pkg.trim())
        .filter(|pkg| !pkg.is_empty())
        .collect::<Vec<_>>();

    let packages_block = if packages.is_empty() {
        String::new()
    } else {
        let mut block = String::from("python -m pip install --no-cache-dir");
        for pkg in &packages {
            block.push(' ');
            block.push_str(pkg);
        }
        block
    };

    let imports_block = if let Some(json) = imports_json {
        let marker = imports_marker.expect("imports marker must exist");
        let mut replacements = BTreeMap::new();
        replacements.insert("IMPORTS_MARKER", marker);
        replacements.insert("IMPORTS_JSON", json);
        replacements.insert(
            "IMPORTS_DOWNLOADER",
            UDF_IMPORT_DOWNLOADER_TEMPLATE.to_string(),
        );
        render_template(UDF_IMPORTS_BLOCK_TEMPLATE, &replacements)?
    } else {
        String::new()
    };

    let mut replacements = BTreeMap::new();
    replacements.insert("PACKAGES_BLOCK", packages_block);
    replacements.insert("IMPORTS_BLOCK", imports_block);
    replacements.insert("CODE_MARKER", code_marker);
    replacements.insert("UDF_CODE", code.to_string());
    replacements.insert("SERVER_MARKER", server_marker);
    replacements.insert("SERVER_STUB", server_stub);
    render_template(UDF_CLOUD_SCRIPT_TEMPLATE, &replacements)
}

fn build_udf_cloud_server_stub(
    handler: &str,
    input_types: &[String],
    result_type: &str,
) -> Result<String> {
    const UDF_CLOUD_SERVER_STUB_TEMPLATE: &str = include_str!("udf_cloud_server_stub.py.tpl");
    let handler_literal = escape_python_double_quoted(handler);
    let input_types_literal = python_string_list(input_types);
    let result_type_literal = escape_python_double_quoted(result_type);
    let mut replacements = BTreeMap::new();
    replacements.insert("HANDLER_LITERAL", handler_literal);
    replacements.insert("INPUT_TYPES_LITERAL", input_types_literal);
    replacements.insert("RESULT_TYPE_LITERAL", result_type_literal);
    render_template(UDF_CLOUD_SERVER_STUB_TEMPLATE, &replacements)
}

fn render_template(template: &str, replacements: &BTreeMap<&str, String>) -> Result<String> {
    let mut output = String::with_capacity(template.len());
    let mut rest = template;
    while let Some(start) = rest.find("{{") {
        output.push_str(&rest[..start]);
        let after_start = &rest[start + 2..];
        if let Some(end) = after_start.find("}}") {
            let key = &after_start[..end];
            let value = replacements.get(key).ok_or_else(|| {
                ErrorCode::Internal(format!("missing template placeholder '{key}'"))
            })?;
            output.push_str(value);
            rest = &after_start[end + 2..];
        } else {
            output.push_str(rest);
            return Ok(output);
        }
    }
    output.push_str(rest);
    Ok(output)
}

fn python_string_list(values: &[String]) -> String {
    let items = values
        .iter()
        .map(|value| format!("\"{}\"", escape_python_double_quoted(value)))
        .collect::<Vec<_>>()
        .join(", ");
    format!("[{items}]")
}

fn escape_python_double_quoted(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"")
}

fn extract_script_metadata_deps(script: &str) -> Result<Vec<String>> {
    let mut ss = String::new();
    let mut meta_start = false;
    for line in script.lines() {
        if meta_start {
            if line.starts_with("# ///") {
                break;
            }
            ss.push_str(line.trim_start_matches('#').trim());
            ss.push('\n');
        }
        if !meta_start && line.starts_with("# /// script") {
            meta_start = true;
        }
    }

    let parsed = ss.parse::<toml::Value>().map_err(|err| {
        ErrorCode::SemanticError(format!(
            "Failed to parse UDF script metadata as TOML: {err}"
        ))
    })?;

    if parsed.get("dependencies").is_none() {
        return Ok(Vec::new());
    }

    let deps = if let Some(deps) = parsed["dependencies"].as_array() {
        deps.iter()
            .filter_map(|value| value.as_str().map(|item| item.to_string()))
            .collect()
    } else {
        Vec::new()
    };
    Ok(deps)
}

fn unique_heredoc_marker(base: &str, contents: &[&str]) -> String {
    let mut suffix = 0;
    let mut marker = base.to_string();
    while contents.iter().any(|content| content.contains(&marker)) {
        suffix += 1;
        marker = format!("{base}_{suffix}");
    }
    marker
}

impl FullTypeCheckAdapter {
    fn stage_resolver(&self) -> Result<StageResolver<Arc<dyn TableContext>>> {
        StageResolver::from_table_context(
            self.ctx.clone(),
            self.dependencies.user_api_provider.clone(),
            self.dependencies.storage_allow_insecure,
        )
    }

    fn build_udf_cloud_imports(&self, imports: &[String]) -> Result<Vec<UdfAsset>> {
        if imports.is_empty() {
            return Ok(Vec::new());
        }

        let stage_locations = self.load_stage_locations(imports)?;
        let expire = Duration::from_secs(
            self.ctx
                .get_settings()
                .get_udf_cloud_import_presign_expire_secs()?,
        );

        self.block_on(async move {
            let mut results = Vec::with_capacity(stage_locations.len());
            for ((stage_info, path), location) in stage_locations.into_iter().zip(imports.iter()) {
                let op = init_stage_operator(&stage_info).map_err(|err| {
                    ErrorCode::SemanticError(format!(
                        "Failed to get StageTable operator for UDF import '{}': {}",
                        location, err
                    ))
                })?;
                if !op.info().full_capability().presign {
                    return Err(ErrorCode::StorageUnsupported(
                        "storage doesn't support presign operation",
                    ));
                }
                op.stat(&path).await.map_err(|err| {
                    ErrorCode::SemanticError(format!(
                        "Failed to stat UDF import '{}': {}",
                        location, err
                    ))
                })?;
                let presigned = op.presign_read(&path, expire).await.map_err(|err| {
                    ErrorCode::SemanticError(format!(
                        "Failed to presign UDF import '{}': {}",
                        location, err
                    ))
                })?;
                let headers = presigned
                    .header()
                    .into_iter()
                    .map(|(name, value)| {
                        let value = value.to_str().map_err(|err| {
                            ErrorCode::SemanticError(format!(
                                "Failed to parse presigned header for UDF import '{}': {err}",
                                location
                            ))
                        })?;
                        Ok((name.as_str().to_string(), value.to_string()))
                    })
                    .collect::<Result<BTreeMap<_, _>>>()?;
                results.push(UdfAsset {
                    location: location.to_string(),
                    url: presigned.uri().to_string(),
                    headers,
                });
            }

            Ok(results)
        })
    }

    fn apply_udf_cloud_resource(
        &self,
        resource_name: &str,
        resource_type: &str,
        script: String,
    ) -> Result<(String, BTreeMap<String, String>)> {
        let Some(provider) = self.dependencies.cloud_control_api_provider.clone() else {
            return Err(ErrorCode::Unimplemented(
                "SandboxUDF requires cloud control enabled, please set cloud_control_grpc_server_address in config",
            ));
        };

        let tenant = self.ctx.get_tenant();
        let user = self
            .ctx
            .get_current_user()?
            .identity()
            .display()
            .to_string();
        let query_id = self.ctx.get_id();
        let mut cfg = build_client_config(
            tenant.tenant_name().to_string(),
            user,
            query_id,
            provider.get_timeout(),
        );
        cfg.add_worker_version_info();

        let req = CreateWorkerRequest {
            tenant_id: tenant.tenant_name().to_string(),
            name: resource_name.to_string(),
            if_not_exists: true,
            tags: Default::default(),
            options: Default::default(),
            r#type: resource_type.to_string(),
            script,
        };

        let resp = self.block_on(
            provider
                .get_worker_client()
                .create_worker(make_request(req, cfg)),
        )?;

        let endpoint = resp.endpoint;
        if endpoint.is_empty() {
            return Err(ErrorCode::CloudControlConnectError(
                "UDF cloud resource endpoint is empty".to_string(),
            ));
        }

        Ok((endpoint, resp.headers))
    }
}

impl UdfAdapter for FullTypeCheckAdapter {
    fn load_definition(&self, udf_name: &str) -> Result<Option<UserDefinedFunction>> {
        let tenant = self.ctx.get_tenant();
        self.block_on(async {
            self.dependencies
                .user_api_provider
                .get_udf(&tenant, udf_name)
                .await
                .map_err(ErrorCode::from)
        })
    }

    fn load_stage_locations(&self, locations: &[String]) -> Result<Vec<(StageInfo, String)>> {
        let stage_resolver = self.stage_resolver()?;
        self.block_on(stage_resolver.resolve_stage_locations(locations, StagePathAccess::Read))
    }

    fn load_udf_code(&self, code: String) -> Result<Vec<u8>> {
        let file_location = match code.strip_prefix('@') {
            Some(location) => FileLocation::Stage(location.to_string()),
            None => {
                let uri = UriLocation::from_uri(code.clone(), BTreeMap::default());

                match uri {
                    Ok(uri) => FileLocation::Uri(uri),
                    Err(_) => {
                        return Ok(code.into());
                    }
                }
            }
        };

        let stage_resolver = self.stage_resolver()?;
        let (stage_info, module_path) = self
            .block_on(stage_resolver.resolve_file_location(&file_location, StagePathAccess::Read))
            .map_err(|err| {
                ErrorCode::SemanticError(format!("Failed to resolve code location {code:?}: {err}"))
            })?;

        let op = init_stage_operator(&stage_info).map_err(|err| {
            ErrorCode::SemanticError(format!("Failed to get StageTable operator: {err}"))
        })?;

        let code_blob = self
            .block_on(async {
                op.read(&module_path).await.map_err(|err| {
                    ErrorCode::SemanticError(format!("Failed to read module {module_path}: {err}"))
                })
            })?
            .to_vec();

        let compress_algo = CompressAlgorithm::from_path(&module_path);
        log::trace!("Detecting compression algorithm for module: {module_path}");
        log::info!("Detected compression algorithm: {compress_algo:#?}");

        let code_blob = match compress_algo {
            Some(algo) => {
                log::trace!("Decompressing module using {algo:?} algorithm");
                if algo == CompressAlgorithm::Zip {
                    DecompressDecoder::decompress_all_zip(
                        &code_blob,
                        &module_path,
                        GLOBAL_MEM_STAT.get_limit() as usize,
                    )
                } else {
                    let mut decoder = DecompressDecoder::new(algo);
                    decoder.decompress_all(&code_blob)
                }
                .map_err(|err| {
                    let error_msg = format!("Failed to decompress module {module_path}: {err}");
                    log::error!("{error_msg}");
                    ErrorCode::SemanticError(error_msg)
                })?
            }
            None => code_blob,
        };

        Ok(code_blob)
    }

    fn fold_udf_server(
        &self,
        name: &str,
        args: impl Iterator<Item = Scalar>,
        udf_definition: UDFServer,
    ) -> Result<Scalar> {
        let block_entries = args
            .zip(
                udf_definition
                    .arg_types
                    .iter()
                    .filter(|ty| ty.remove_nullable() != TableDataType::StageLocation),
            )
            .map(|(arg, dest_type)| {
                BlockEntry::new_const_column(table_type_to_data_type(dest_type), arg, 1)
            })
            .collect::<Vec<_>>();

        let settings = self.ctx.get_settings();
        let connect_timeout = settings.get_external_server_connect_timeout_secs()?;
        let request_timeout = settings.get_external_server_request_timeout_secs()?;

        let handler = udf_definition.handler;
        let return_type = table_type_to_data_type(&udf_definition.return_type);
        let endpoint = databend_common_expression::udf_client::UDFFlightClient::build_endpoint(
            &udf_definition.address,
            connect_timeout,
            request_timeout,
            &self.ctx.get_version().udf_client_user_agent(),
        )?;

        let tenant_name = self.ctx.get_tenant().tenant_name().to_string();
        let query_id = self.ctx.get_id();
        let name = name.to_string();
        let headers = udf_definition.headers;
        self.block_on(async move {
            let num_rows = 1;
            let mut client = databend_common_expression::udf_client::UDFFlightClient::connect(
                &handler,
                endpoint,
                connect_timeout,
                num_rows,
            )
            .await?
            .with_tenant(&tenant_name)?
            .with_func_name(&name)?
            .with_handler_name(&handler)?
            .with_query_id(&query_id)?
            .with_headers(headers)?;

            let result = client
                .do_exchange(&name, &handler, Some(num_rows), block_entries, &return_type)
                .await?;

            let value = unsafe { result.get_by_offset(0).index_unchecked(0) };
            Ok::<_, ErrorCode>(value.to_owned())
        })
    }

    fn validate_udf_server(&self, definition: &UDFServer) -> Result<()> {
        let config = self.validation_config()?;
        if definition.external_access_integrations.is_empty() {
            UDFValidator::is_udf_server_allowed_with_config(&definition.address, &config)
        } else {
            UDFValidator::is_udf_server_policy_allowed_with_config(&definition.address, &config)?;
            self.block_on(UserApiProvider::instance().validate_external_access(
                &self.ctx.get_tenant(),
                &definition.address,
                &definition.external_access_integrations,
            ))
        }
    }

    fn validation_config(&self) -> Result<crate::planner::expression::UdfValidationConfig> {
        Ok(
            crate::planner::expression::UdfValidationConfig::from_inner_config(
                GlobalConfig::instance().as_ref(),
            ),
        )
    }

    fn apply_udf_cloud_script(
        &self,
        resource_name: &str,
        udf_definition: UDFScript,
    ) -> Result<UDFServer> {
        let UDFScript {
            external_access_integrations: _,
            code,
            imports,
            packages,
            handler,
            language,
            arg_types,
            return_type,
            runtime_version: _,
            immutable,
        } = udf_definition;
        let code_bytes = self.load_udf_code(code)?;
        let resolved_code = String::from_utf8(code_bytes).map_err(|err| {
            ErrorCode::SemanticError(format!("Failed to parse UDF code as utf-8: {err}"))
        })?;
        let import_assets = self.build_udf_cloud_imports(&imports)?;
        let mut merged_packages = extract_script_metadata_deps(&resolved_code)?;
        merged_packages.extend_from_slice(&packages);
        let input_types = arg_types.iter().map(udf_type_string).collect::<Vec<_>>();
        let result_type = udf_type_string(&return_type);
        let script = build_udf_cloud_script(
            &resolved_code,
            &handler,
            &import_assets,
            &merged_packages,
            &input_types,
            &result_type,
        )?;
        let (endpoint, headers) = self.apply_udf_cloud_resource(resource_name, "udf", script)?;
        Ok(UDFServer {
            external_access_integrations: Vec::new(),
            address: endpoint,
            handler,
            headers,
            language,
            arg_names: Vec::new(),
            arg_types,
            return_type,
            immutable,
        })
    }
}

struct UdfCallResolver<A: UdfAdapter> {
    udf_adapter: A,
    func_ctx: FunctionContext,
}

struct UdfArgument {
    display_name: String,
    scalar: ScalarExpr,
    data_type: DataType,
}

impl UdfArgument {
    /// The argument as a value of the declared type `dest_type`.
    fn cast_to(&self, dest_type: &DataType) -> ScalarExpr {
        if &self.data_type == dest_type {
            self.scalar.clone()
        } else {
            wrap_cast(&self.scalar, dest_type)
        }
    }
}

/// The arguments as values of the declared types `arg_types`.
fn cast_arguments(arguments: &[UdfArgument], arg_types: &[TableDataType]) -> Vec<ScalarExpr> {
    arguments
        .iter()
        .zip(arg_types)
        .map(|(argument, dest_type)| argument.cast_to(&table_type_to_data_type(dest_type)))
        .collect()
}

/// `name(arg, ...)` with the arguments as written.
fn display_call(name: &str, arguments: &[UdfArgument]) -> String {
    let args = arguments
        .iter()
        .map(|arg| arg.display_name.as_str())
        .join(", ");
    format!("{name}({args})")
}

enum UdfResolveResult {
    Expr(Box<(ScalarExpr, DataType)>),
    RuntimeServerExpr(Box<(ScalarExpr, DataType)>),
    RuntimeScriptExpr(Box<(ScalarExpr, DataType)>),
    LambdaDefinition {
        span: Span,
        func_name: String,
        definition: String,
        parameters: Vec<(String, DataType, ScalarExpr)>,
    },
    ScalarDefinition {
        span: Span,
        func_name: String,
        definition: String,
        parameters: Vec<(String, DataType, ScalarExpr)>,
        return_type: DataType,
    },
}

impl<'a, A> TypeChecker<'a, A>
where A: super::TypeCheckAdapter
{
    pub(super) fn resolve_udf_call(
        &mut self,
        arena: &CoreExprArena<'_>,
        span: Span,
        name: &Identifier,
        args: &CoreUdfCallArgs,
        ast_args: &[Expr],
        has_window: bool,
        filter: Option<&Expr>,
    ) -> Result<Box<(ScalarExpr, DataType)>> {
        let udf_name = normalize_identifier(name, self.object_names()).to_string();
        if self.adapter.forbid_udf() {
            return Err(self.unknown_function_error(span, &udf_name));
        }

        let udf = self
            .resolve_udf_from_cache(&udf_name)
            .map_err(|err| super::with_semantic_span(err, span))?;
        let Some(udf) = udf else {
            return Err(self.unknown_function_error(span, &udf_name));
        };

        // FILTER is only meaningful for aggregates. Scalar UDFs get the shared
        // error; UDAFs get a dedicated one since FILTER execution isn't wired up
        // yet (the parser accepts it for PostgreSQL compatibility).
        if filter.is_some() {
            if udf.definition.is_aggregate() {
                return Err(ErrorCode::Unimplemented(
                    "FILTER clause is not supported for aggregate UDFs yet",
                )
                .set_span(span));
            }
            return Err(ErrorCode::SemanticError(
                "FILTER clause is only supported for aggregate functions",
            )
            .set_span(span));
        }

        if has_window {
            return Err(ErrorCode::SemanticError(
                "window syntax is not supported for user-defined functions",
            )
            .set_span(span));
        }

        let aggregating_body = self.aggregating_sql_udf_body(&udf)?;
        if (aggregating_body.is_some() || udf.definition.is_aggregate())
            && let Some(kind) = self.scope.definition_kind()
        {
            return Err(aggregate_in_definition(kind).set_span(span));
        }
        if let Some(body) = aggregating_body {
            return self.resolve_aggregating_sql_udf(span, udf, body, ast_args);
        }

        let is_udaf = matches!(&udf.definition, UDFDefinition::UDAFScript(_));
        let suspended = udf.definition.is_aggregate() && self.suspend_grouping_key_scope();
        let arguments = args
            .iter()
            .map(|(display_name, arg)| {
                let deref!((scalar, data_type)) = if is_udaf {
                    self.in_aggregate_arguments(|this| this.resolve_core(arena, *arg))?
                } else {
                    self.resolve_core(arena, *arg)?
                };
                Ok(UdfArgument {
                    display_name: display_name.clone(),
                    scalar,
                    data_type,
                })
            })
            .collect::<Result<Vec<_>>>();
        self.resume_grouping_key_scope(suspended);
        let arguments = arguments?;
        let udf = {
            let mut udf_resolver = UdfCallResolver {
                udf_adapter: self.adapter.udf_adapter()?,
                func_ctx: self.func_ctx.clone(),
            };
            udf_resolver.resolve_udf(span, udf, &arguments)?
        };
        match udf {
            UdfResolveResult::Expr(expr) => Ok(expr),
            UdfResolveResult::RuntimeServerExpr(expr) => {
                self.bind_context.have_udf_server = true;
                self.adapter.set_result_cache_uncacheable();
                Ok(expr)
            }
            UdfResolveResult::RuntimeScriptExpr(expr) => {
                self.bind_context.have_udf_script = true;
                self.adapter.set_result_cache_uncacheable();
                Ok(expr)
            }
            UdfResolveResult::LambdaDefinition {
                span,
                func_name,
                definition,
                parameters,
            } => self.resolve_udf_definition(span, func_name, &definition, parameters, None),
            UdfResolveResult::ScalarDefinition {
                span,
                func_name,
                definition,
                parameters,
                return_type,
            } => self.resolve_udf_definition(
                span,
                func_name,
                &definition,
                parameters,
                Some(return_type),
            ),
        }
    }

    /// The body of `udf` if it is a SQL UDF that aggregates, see
    /// [`sql_udf_aggregates`].
    fn aggregating_sql_udf_body(&mut self, udf: &UserDefinedFunction) -> Result<Option<Expr>> {
        let dialect = self.adapter.sql_dialect()?;
        let Some(body) = sql_udf_body(udf, dialect)? else {
            return Ok(None);
        };
        let name_resolution_ctx = self.object_names();
        let aggregates = sql_udf_aggregates(
            &body,
            name_resolution_ctx,
            dialect,
            &mut |name| self.resolve_udf_from_cache(name),
            0,
        )?;
        Ok(aggregates.then_some(body))
    }

    /// Resolve a call of a SQL UDF that aggregates by expanding its body, with
    /// the arguments as written in place of the parameters, where the call
    /// is. A body bound on its own, with the arguments bound before, could not
    /// tell an argument of an aggregate function in it, evaluated before the
    /// aggregate, from one outside, evaluated after it. An argument used more
    /// than once is bound once for each use.
    fn resolve_aggregating_sql_udf(
        &mut self,
        span: Span,
        udf: UserDefinedFunction,
        body: Expr,
        args: &[Expr],
    ) -> Result<Box<(ScalarExpr, DataType)>> {
        let (parameters, return_type): (Vec<(String, Option<TypeName>)>, _) = match &udf.definition
        {
            UDFDefinition::LambdaUDF(LambdaUDF { parameters, .. }) => (
                parameters.iter().map(|name| (name.clone(), None)).collect(),
                None,
            ),
            UDFDefinition::ScalarUDF(ScalarUDF {
                arg_types,
                return_type,
                ..
            }) => (
                arg_types
                    .iter()
                    .map(|(name, data_type)| {
                        let data_type = table_type_to_data_type(data_type);
                        (name.clone(), Some(convert_to_type_name(&data_type)))
                    })
                    .collect(),
                Some(convert_to_type_name(&table_type_to_data_type(return_type))),
            ),
            _ => unreachable!("only SQL UDFs have a body"),
        };
        if parameters.len() != args.len() {
            return Err(ErrorCode::SyntaxException(format!(
                "Require {} parameters, but got: {}",
                parameters.len(),
                args.len()
            ))
            .set_span(span));
        }
        let arguments = parameters
            .into_iter()
            .zip(args)
            .map(|((name, target_type), arg)| {
                let mut arg = arg.clone();
                arg.walk_mut(&mut CallerScriptVarRefs {
                    script_value: |column: &ColumnRef, lambda_params: &[Vec<String>], hide| {
                        self.script_value_here(column, lambda_params, hide)
                    },
                    name_resolution_ctx: self.object_names(),
                    lambda_params: Vec::new(),
                    in_subquery: false,
                })?;
                let arg = match target_type {
                    Some(target_type) => Expr::Cast {
                        span: arg.span(),
                        expr: Box::new(arg),
                        target_type,
                        pg_style: false,
                    },
                    None => arg,
                };
                Ok((name, arg))
            })
            .collect::<Result<HashMap<_, _>>>()?;
        let mut expr = body;
        expr.walk_mut(&mut SqlUdfParameterSubstitution {
            arguments: &arguments,
            name_resolution_ctx: self.object_names(),
            lambda_params: Vec::new(),
            subquery_depth: 0,
            lenient: false,
        })?;
        if let Some(target_type) = return_type {
            expr = Expr::Cast {
                span,
                expr: Box::new(expr),
                target_type,
                pg_style: false,
            };
        }

        // The expanded body is bound on its own, see `SqlUdfParameterSubstitution`.
        let ast_pool = AstPool::new();
        let mut arena = self.core_expr_arena(&ast_pool);
        let root = arena.lower_ast_expr(&expr)?;
        if !self.lambda_params.is_empty() {
            arena.reject_lambda_body_nodes(0)?;
        }
        self.resolve_names_here(&mut arena, root);
        let deref!((scalar, data_type)) = self.resolve_checked_core(&arena, root)?;
        let scalar = UDFLambdaCall {
            span,
            func_name: udf.name,
            scalar: Box::new(scalar),
        }
        .into();
        Ok(Box::new((scalar, data_type)))
    }

    pub(super) fn resolve_udf_from_cache(
        &mut self,
        udf_name: &str,
    ) -> Result<Option<UserDefinedFunction>> {
        // A shared binding cache must not grant a capability the adapter lacks.
        let adapter = self.adapter.udf_adapter()?;
        if let Some(udf) = self.bind_context.udf_cache.read().get(udf_name).cloned() {
            return Ok(udf);
        }

        let udf = adapter.load_definition(udf_name)?;
        self.bind_context
            .udf_cache
            .write()
            .insert(udf_name.to_string(), udf.clone());
        Ok(udf)
    }

    fn resolve_udf_definition(
        &mut self,
        span: Span,
        func_name: String,
        definition: &str,
        parameters: Vec<(String, DataType, ScalarExpr)>,
        return_type: Option<DataType>,
    ) -> Result<Box<(ScalarExpr, DataType)>> {
        // TODO: UDF definitions are not validated thoroughly before expansion.
        // Recursive or mutually recursive UDFs can recurse during type checking and
        // overflow the stack; other unchecked definition risks may exist as well.
        let sql_tokens = tokenize_sql(definition)?;
        let expr = parse_expr(&sql_tokens, self.adapter.sql_dialect()?)?;

        let mut bind_context = BindContext::new();
        let mut metadata = Metadata::default();
        let mut replacements = HashMap::new();
        for (name, data_type, scalar) in parameters {
            let column_index = metadata.add_derived_column(name.clone(), data_type.clone());
            bind_context.add_column_binding(
                ColumnBindingBuilder::new(
                    name,
                    column_index,
                    Box::new(data_type),
                    Visibility::Visible,
                )
                .build(),
            );
            replacements.insert(column_index, scalar);
        }

        let name_resolution_ctx = NameResolutionContext {
            deny_column_reference: false,
            ..self.object_names().clone()
        };
        let mut type_checker = TypeChecker::try_create_with_adapter(
            &mut bind_context,
            self.adapter.clone(),
            &name_resolution_ctx,
            RwLock::new(metadata).into(),
            &[],
        )?;
        // The body is bound with a metadata of its own, which the query never
        // sees, so the tables and columns of a subquery in it would be unknown
        // to the plan. A subquery written in the body is rejected, and an IN
        // list is kept rather than turned into one. A UDF called in the body is
        // checked when it is bound.
        type_checker.binding_udf_body = true;
        let ast_pool = AstPool::new();
        let mut arena = type_checker.core_expr_arena(&ast_pool);
        let root = arena.lower_ast_expr(&expr)?;
        if arena.contains_subquery(root) {
            return Err(ErrorCode::SemanticError(format!(
                "subqueries are not supported in the body of SQL UDF `{func_name}`"
            ))
            .set_span(span));
        }
        // The body of a UDF called in a lambda body is a part of that body,
        // which must compile into the expression evaluated per element. The
        // nodes it cannot hold are rejected as in the lambda body, and an
        // empty frame of parameters tells the type checker of the UDF that it
        // binds a lambda body, with none of the parameters in scope: an IN
        // list is kept, an aggregate function is rejected, and the SQL UDFs
        // that the body calls are checked in turn.
        if !self.lambda_params.is_empty() {
            arena.reject_lambda_body_nodes(0)?;
            type_checker.lambda_params.push(Vec::new());
        }
        type_checker.resolve_names_here(&mut arena, root);
        let deref!((scalar, data_type)) = type_checker.resolve_checked_core(&arena, root)?;

        // The definition body is resolved with its own `BindContext`, so any runtime
        // rewrite requirement discovered there (script/server UDF calls, async
        // functions) is recorded on the inner context. Propagate it to the caller,
        // otherwise `rewrite_udf` / async function rewrite is skipped and the nested
        // call leaks into the plan as an unresolved dummy column reference.
        self.bind_context.have_udf_script |= bind_context.have_udf_script;
        self.bind_context.have_udf_server |= bind_context.have_udf_server;
        self.bind_context.have_async_func |= bind_context.have_async_func;

        let (scalar, data_type) = if let Some(return_type) = return_type {
            let expr = CastExpr {
                span,
                is_try: false,
                argument: Box::new(scalar),
                target_type: Box::new(return_type.clone()),
            };
            (expr.into(), return_type)
        } else {
            (scalar, data_type)
        };
        let mut scalar = UDFLambdaCall {
            span,
            func_name,
            scalar: Box::new(scalar),
        }
        .into();

        impl VisitorMut<'_> for HashMap<Symbol, ScalarExpr> {
            fn visit(&mut self, expr: &mut ScalarExpr) -> Result<()> {
                if let ScalarExpr::BoundColumnRef(column) = expr {
                    let Some(replacement) = self.get(&column.column.index) else {
                        return Err(ErrorCode::SemanticError(format!(
                            "UDF definition references unresolved column {}",
                            column.column.column_name
                        ))
                        .set_span(column.span));
                    };
                    *expr = replacement.clone();
                    Ok(())
                } else {
                    walk_expr_mut(self, expr)
                }
            }
        }

        let mut visitor = replacements;
        visitor.visit(&mut scalar)?;
        Ok(Box::new((scalar, data_type)))
    }
}

impl<A> UdfCallResolver<A>
where A: UdfAdapter
{
    fn resolve_udf(
        &mut self,
        span: Span,
        udf: UserDefinedFunction,
        arguments: &[UdfArgument],
    ) -> Result<UdfResolveResult> {
        let name = udf.name;

        match udf.definition {
            UDFDefinition::LambdaUDF(udf_def) => {
                self.resolve_lambda_udf(span, name, arguments, udf_def)
            }
            UDFDefinition::UDFServer(udf_def) => {
                self.resolve_udf_server(span, name, arguments, udf_def, true)
            }
            UDFDefinition::UDFScript(udf_def) => {
                self.resolve_udf_script(span, name, arguments, udf_def)
            }
            UDFDefinition::UDAFScript(udf_def) => {
                self.resolve_udaf_script(span, name, arguments, udf_def)
            }
            UDFDefinition::UDTF(_) => unreachable!(),
            UDFDefinition::UDTFServer(_) => unreachable!(),
            UDFDefinition::ScalarUDF(udf_def) => {
                self.resolve_scalar_udf(span, name, arguments, udf_def)
            }
        }
    }

    /// The script of a script UDF or UDAF, with its code and imports loaded.
    fn script_udf_type(
        &self,
        external_access_integrations: Vec<String>,
        language: UDFLanguage,
        runtime_version: String,
        code: String,
        imports: Vec<String>,
        packages: Vec<String>,
    ) -> Result<UDFType> {
        let code = self.udf_adapter.load_udf_code(code)?.into_boxed_slice();
        let imports_stage_info = self.udf_adapter.load_stage_locations(&imports)?;
        Ok(UDFType::script(UDFScriptCode {
            external_access_integrations,
            language,
            runtime_version,
            code: code.into(),
            imports_stage_info,
            imports,
            packages,
        }))
    }

    fn resolve_udf_server(
        &mut self,
        span: Span,
        name: String,
        arguments: &[UdfArgument],
        mut udf_definition: UDFServer,
        validate_address: bool,
    ) -> Result<UdfResolveResult> {
        if validate_address {
            self.udf_adapter.validate_udf_server(&udf_definition)?;
        }
        if arguments.len() != udf_definition.arg_types.len() {
            return Err(ErrorCode::InvalidArgument(format!(
                "Require {} parameters, but got: {}",
                udf_definition.arg_types.len(),
                arguments.len()
            ))
            .set_span(span));
        }

        let mut all_args_const = true;
        let mut args = Vec::with_capacity(arguments.len());
        let mut stage_locations = Vec::new();
        for (i, (argument, dest_type)) in arguments
            .iter()
            .zip(udf_definition.arg_types.iter())
            .enumerate()
        {
            let dest_type_no_nullable = dest_type.remove_nullable();
            let is_stage_location = dest_type_no_nullable == TableDataType::StageLocation;
            let dest_type_data = table_type_to_data_type(dest_type);
            let dest_type_no_nullable_data = table_type_to_data_type(&dest_type_no_nullable);

            // TODO: support cast constant
            if !matches!(argument.scalar, ScalarExpr::ConstantExpr(_))
                || (argument.data_type != dest_type_no_nullable_data && !is_stage_location)
            {
                all_args_const = false;
            }
            if is_stage_location {
                if udf_definition.arg_names.is_empty() {
                    return Err(ErrorCode::InvalidArgument(
                        "StageLocation must have a corresponding variable name",
                    ));
                }
                let Some(Scalar::String(location)) = argument
                    .scalar
                    .constant_value(&self.func_ctx)
                    .map(|(value, _)| value)
                else {
                    return Err(ErrorCode::SemanticError(format!(
                        "invalid parameter {argument} for udf function, expected constant string",
                        argument = argument.display_name
                    ))
                    .set_span(span));
                };
                let mut resolved = self
                    .udf_adapter
                    .load_stage_locations(std::slice::from_ref(&location))?;
                let (stage_info, relative_path) = resolved.pop().unwrap();

                if !matches!(stage_info.stage_type, StageType::External) {
                    return Err(ErrorCode::SemanticError(format!(
                        "stage {} type is {}, UDF only support External Stage",
                        stage_info.stage_name, stage_info.stage_type,
                    ))
                    .set_span(span));
                }
                if let StorageParams::S3(config) = &stage_info.stage_params.storage {
                    if !config.security_token.is_empty() || !config.role_arn.is_empty() {
                        return Err(ErrorCode::SemanticError(format!(
                            "StageLocation: @{} must use a separate credential",
                            location
                        )));
                    }
                }

                stage_locations.push(StageLocationParam {
                    param_name: udf_definition.arg_names[i].clone(),
                    relative_path,
                    stage_info,
                });
                continue;
            }
            args.push(argument.cast_to(&dest_type_data));
        }
        if !stage_locations.is_empty() {
            let stage_location_value = serde_json::to_string(&stage_locations)?;
            udf_definition
                .headers
                .insert("databend-stage-mapping".to_string(), stage_location_value);
        }
        let immutable = udf_definition.immutable.unwrap_or_default();
        // Keep policy-controlled calls in the execution plan so a cached plan
        // cannot bypass subsequent integration/rule changes.
        if immutable && all_args_const && udf_definition.external_access_integrations.is_empty() {
            let arg_scalars = args.iter().map(|arg| match arg {
                ScalarExpr::ConstantExpr(constant) => constant.value.clone(),
                ScalarExpr::CastExpr(cast) => {
                    ConstantExpr::try_from(*cast.argument.clone())
                        .unwrap()
                        .value
                }
                _ => unreachable!(),
            });
            let value = self.udf_adapter.fold_udf_server(
                name.as_str(),
                arg_scalars,
                udf_definition.clone(),
            )?;
            let return_type = table_type_to_data_type(&udf_definition.return_type);
            return Ok(UdfResolveResult::Expr(Box::new((
                ConstantExpr { span, value }.into(),
                return_type,
            ))));
        }

        let display_name = display_call(&udf_definition.handler, arguments);
        let arg_types = table_types_to_data_types(&udf_definition.arg_types);
        let return_type = table_type_to_data_type(&udf_definition.return_type);

        Ok(UdfResolveResult::RuntimeServerExpr(Box::new((
            UDFCall {
                span,
                name,
                handler: udf_definition.handler,
                headers: udf_definition.headers,
                display_name,
                external_access_integrations: udf_definition.external_access_integrations.clone(),
                udf_type: UDFType::Server(udf_definition.address.clone()),
                arg_types,
                return_type: Box::new(return_type.clone()),
                arguments: args,
            }
            .into(),
            return_type,
        ))))
    }

    fn resolve_udf_script(
        &mut self,
        span: Span,
        name: String,
        arguments: &[UdfArgument],
        udf_definition: UDFScript,
    ) -> Result<UdfResolveResult> {
        let language = udf_definition.language.parse()?;
        let config = self.udf_adapter.validation_config()?;
        if !udf_definition.external_access_integrations.is_empty() {
            UDFValidator::is_python_udf_external_access_allowed_with_config(&config)?;
        }
        let use_cloud = matches!(language, UDFLanguage::Python) && config.enable_udf_sandbox;
        if !udf_definition.external_access_integrations.is_empty()
            && (language != UDFLanguage::Python || use_cloud)
        {
            return Err(ErrorCode::InvalidArgument(
                "Script EXTERNAL_ACCESS_INTEGRATIONS requires local Python execution; the configured execution route is not supported",
            ));
        }
        if use_cloud {
            UDFValidator::is_udf_cloud_script_allowed_with_config(&language, &config)?;
            let udf_definition = self
                .udf_adapter
                .apply_udf_cloud_script(&name, udf_definition)?;
            return self.resolve_udf_server(span, name, arguments, udf_definition, false);
        }

        UDFValidator::is_udf_script_allowed_with_config(&language, &config)?;
        let UDFScript {
            external_access_integrations,
            code,
            handler,
            language: _,
            arg_types,
            return_type,
            runtime_version,
            imports,
            packages,
            immutable: _,
        } = udf_definition;
        let scalar_arguments = cast_arguments(arguments, &arg_types);
        let udf_type = self.script_udf_type(
            external_access_integrations,
            language,
            runtime_version,
            code,
            imports,
            packages,
        )?;
        let display_name = display_call(&handler, arguments);
        let arg_types = table_types_to_data_types(&arg_types);
        let return_type = table_type_to_data_type(&return_type);

        Ok(UdfResolveResult::RuntimeScriptExpr(Box::new((
            UDFCall {
                span,
                name,
                handler,
                headers: BTreeMap::default(),
                // Script bindings live in UDFScriptCode, which also selects the
                // fail-closed distributed-plan variant. This field is remote-only.
                external_access_integrations: Vec::new(),
                display_name,
                arg_types,
                return_type: Box::new(return_type.clone()),
                udf_type,
                arguments: scalar_arguments,
            }
            .into(),
            return_type,
        ))))
    }

    fn resolve_udaf_script(
        &mut self,
        span: Span,
        name: String,
        args: &[UdfArgument],
        udf_definition: UDAFScript,
    ) -> Result<UdfResolveResult> {
        let UDAFScript {
            external_access_integrations,
            code,
            language,
            arg_types,
            state_fields,
            return_type,
            runtime_version,
            imports,
            packages,
        } = udf_definition;
        let language = language.parse()?;
        let config = self.udf_adapter.validation_config()?;
        UDFValidator::is_udaf_script_allowed_with_config(&language, &config)?;
        if !external_access_integrations.is_empty() {
            UDFValidator::is_python_udf_external_access_allowed_with_config(&config)?;
        }
        if !external_access_integrations.is_empty() && language != UDFLanguage::Python {
            return Err(ErrorCode::InvalidArgument(
                "Script EXTERNAL_ACCESS_INTEGRATIONS requires Python execution",
            ));
        }
        let udf_type = self.script_udf_type(
            external_access_integrations,
            language,
            runtime_version,
            code,
            imports,
            packages,
        )?;
        let arguments = cast_arguments(args, &arg_types);
        let display_name = display_call(&name, args);
        let arg_types = table_types_to_data_types(&arg_types);
        let return_type = table_type_to_data_type(&return_type);

        Ok(UdfResolveResult::RuntimeScriptExpr(Box::new((
            UDAFCall {
                span,
                name,
                display_name,
                arg_types,
                state_fields: state_fields
                    .iter()
                    .map(|f| UDFField {
                        name: f.name().to_string(),
                        data_type: table_type_to_data_type(f.data_type()),
                    })
                    .collect(),
                return_type: Box::new(return_type.clone()),
                udf_type,
                arguments,
            }
            .into(),
            return_type,
        ))))
    }

    fn resolve_lambda_udf(
        &mut self,
        span: Span,
        func_name: String,
        arguments: &[UdfArgument],
        udf_definition: LambdaUDF,
    ) -> Result<UdfResolveResult> {
        let parameters = udf_definition.parameters;
        if parameters.len() != arguments.len() {
            return Err(ErrorCode::SyntaxException(format!(
                "Require {} parameters, but got: {}",
                parameters.len(),
                arguments.len()
            ))
            .set_span(span));
        }
        let mut resolved_arguments = Vec::with_capacity(arguments.len());
        let mut arg_types = Vec::with_capacity(arguments.len());
        for argument in arguments {
            resolved_arguments.push(argument.scalar.clone());
            arg_types.push(argument.data_type.clone());
        }
        let parameters = parameters
            .into_iter()
            .zip(arg_types)
            .zip(resolved_arguments)
            .map(|((name, data_type), scalar)| (name, data_type, scalar))
            .collect();
        Ok(UdfResolveResult::LambdaDefinition {
            span,
            func_name,
            definition: udf_definition.definition,
            parameters,
        })
    }

    fn resolve_scalar_udf(
        &mut self,
        span: Span,
        func_name: String,
        arguments: &[UdfArgument],
        udf_definition: ScalarUDF,
    ) -> Result<UdfResolveResult> {
        let arg_types = udf_definition.arg_types;
        if arg_types.len() != arguments.len() {
            return Err(ErrorCode::SyntaxException(format!(
                "Require {} parameters, but got: {}",
                arg_types.len(),
                arguments.len()
            ))
            .set_span(span));
        }
        let mut parameters = Vec::with_capacity(arg_types.len());
        for ((arg_name, dest_type), argument) in arg_types.iter().zip(arguments.iter()) {
            let dest_type = table_type_to_data_type(dest_type);
            let arg = if argument.data_type != dest_type {
                wrap_cast(&argument.scalar, &dest_type)
            } else {
                argument.scalar.clone()
            };
            parameters.push((arg_name.clone(), dest_type, arg));
        }
        Ok(UdfResolveResult::ScalarDefinition {
            span,
            func_name,
            definition: udf_definition.definition,
            parameters,
            return_type: table_type_to_data_type(&udf_definition.return_type),
        })
    }
}

/// The body of `udf` if it is a SQL UDF, i.e. defined by an expression.
pub(crate) fn sql_udf_body(udf: &UserDefinedFunction, dialect: Dialect) -> Result<Option<Expr>> {
    let definition = match &udf.definition {
        UDFDefinition::LambdaUDF(LambdaUDF { definition, .. })
        | UDFDefinition::ScalarUDF(ScalarUDF { definition, .. }) => definition,
        _ => return Ok(None),
    };
    let tokens = tokenize_sql(definition)?;
    Ok(Some(parse_expr(&tokens, dialect)?))
}

/// How deep SQL UDFs may call SQL UDFs. Deeper calls, e.g. of a UDF that
/// calls itself, are rejected: whether they aggregate is unknown, and
/// expanding them would overflow first.
const MAX_SQL_UDF_DEPTH: usize = 16;

/// Whether the body of a SQL UDF calls an aggregate function, as
/// [`CoreExprArena::contains_grouping_aggregate`] tells, also through the UDFs
/// it calls. `load` loads a UDF by normalized name. SQL UDFs nested deeper
/// than [`MAX_SQL_UDF_DEPTH`] are an error.
pub(crate) fn sql_udf_aggregates(
    body: &Expr,
    name_resolution_ctx: &NameResolutionContext,
    dialect: Dialect,
    load: &mut dyn FnMut(&str) -> Result<Option<UserDefinedFunction>>,
    depth: usize,
) -> Result<bool> {
    let ast_pool = AstPool::new();
    let mut arena = CoreExprArena::new(&ast_pool, 0, name_resolution_ctx);
    let root = arena.lower_ast_expr(body)?;
    let mut aggregating = HashSet::new();
    for name in arena.udf_call_names(root) {
        let name = normalize_identifier(name, name_resolution_ctx).name;
        let Some(udf) = load(&name)? else {
            continue;
        };
        let aggregates = match sql_udf_body(&udf, dialect)? {
            _ if udf.definition.is_aggregate() => true,
            Some(_) if depth >= MAX_SQL_UDF_DEPTH => {
                return Err(ErrorCode::SemanticError(format!(
                    "SQL UDF nesting exceeds the maximum depth of {MAX_SQL_UDF_DEPTH} at `{name}`, the UDFs may call each other recursively"
                )));
            }
            Some(nested) => {
                sql_udf_aggregates(&nested, name_resolution_ctx, dialect, load, depth + 1)?
            }
            None => false,
        };
        if aggregates {
            aggregating.insert(name);
        }
    }
    Ok(arena.contains_grouping_aggregate(root, &UdafNames {
        names: &aggregating,
        name_resolution_ctx,
    }))
}

/// Put the arguments of a SQL UDF call in place of its parameters. A name
/// of a lambda parameter in the body is not a parameter, and outside
/// subqueries, every other name must be one.
struct SqlUdfParameterSubstitution<'a> {
    arguments: &'a HashMap<String, Expr>,
    name_resolution_ctx: &'a NameResolutionContext,
    lambda_params: Vec<String>,
    subquery_depth: usize,
    /// Leave other names, in an expression that may not be the one bound.
    lenient: bool,
}

impl SqlUdfParameterSubstitution<'_> {
    fn unresolved(&self, span: Span, name: impl std::fmt::Display) -> Result<VisitControl> {
        if self.subquery_depth > 0 || self.lenient {
            return Ok(VisitControl::Continue);
        }
        Err(ErrorCode::SemanticError(format!(
            "UDF definition references unresolved column {name}"
        ))
        .set_span(span))
    }

    /// Reject `argument`, of the parameter `parameter`, if it is substituted
    /// in the body of a lambda whose parameters shadow a name in it: the name
    /// refers to a column of the caller, but would be bound to the lambda
    /// parameter, and change the result silently. The ambiguous reading of an
    /// arrow, which is lenient, is checked in its lambda reading.
    fn reject_captured_argument(&self, parameter: &str, argument: &Expr) -> Result<()> {
        if self.lambda_params.is_empty() {
            return Ok(());
        }
        let mut free_names = FreeNames {
            shadowing: &self.lambda_params,
            name_resolution_ctx: self.name_resolution_ctx,
            lambda_params: Vec::new(),
        };
        let VisitControl::Break((name, span)) = argument.walk(&mut free_names)? else {
            return Ok(());
        };
        Err(ErrorCode::SemanticError(format!(
            "the argument of SQL UDF parameter {parameter} refers to {name}, which a lambda parameter of the same name in the body of the UDF shadows; rename the column or the lambda parameter"
        ))
        .set_span(span))
    }

    fn walk_lambda_function(&mut self, func: &mut ASTFunctionCall) -> Result<()> {
        let mut lambda = func.lambda.take();
        // The last argument is the ordinary reading of an ambiguous lambda,
        // which only binds if the function takes no lambda.
        let ordinary = match &lambda {
            Some(LambdaArgument::Ambiguous(_)) => func.args.pop(),
            _ => None,
        };
        let mut result = func.walk_mut(self).map(|_| ());
        if let Some(mut ordinary) = ordinary {
            if result.is_ok() {
                let lenient = std::mem::replace(&mut self.lenient, true);
                result = ordinary.walk_mut(self).map(|_| ());
                self.lenient = lenient;
            }
            func.args.push(ordinary);
        }
        if result.is_ok()
            && let Some(LambdaArgument::Lambda(body) | LambdaArgument::Ambiguous(body)) =
                &mut lambda
        {
            let depth = self.lambda_params.len();
            self.lambda_params.extend(
                self.name_resolution_ctx
                    .normalize_lambda_params(&body.params),
            );
            result = body.expr.walk_mut(self).map(|_| ());
            self.lambda_params.truncate(depth);
        }
        func.lambda = lambda;
        result
    }
}

/// Resolves script variable references of a UDF argument at the call site,
/// before the argument moves into the body, whose scopes name other things.
struct CallerScriptVarRefs<'a, F> {
    script_value: F,
    name_resolution_ctx: &'a NameResolutionContext,
    lambda_params: Vec<Vec<String>>,
    in_subquery: bool,
}

impl<F> AstVisitorMut for CallerScriptVarRefs<'_, F>
where F: Fn(&ColumnRef, &[Vec<String>], bool) -> Result<Option<Expr>>
{
    type Error = ErrorCode;
    type Break = ();

    fn visit_expr(&mut self, expr: &mut Expr) -> Result<VisitControl> {
        match expr {
            Expr::ColumnRef { column, .. } => {
                // Lambda bodies and subqueries see no SELECT alias.
                let hide_aliases = self.in_subquery || !self.lambda_params.is_empty();
                if let Some(value) = (self.script_value)(column, &self.lambda_params, hide_aliases)?
                {
                    *expr = value;
                }
                Ok(VisitControl::SkipChildren)
            }
            Expr::FunctionCall { func, .. } if func.lambda.is_some() => {
                // Only the reading that `try_lower_lambda` picks.
                let ASTFunctionCall {
                    name, args, lambda, ..
                } = func;
                let (args, lambda) = match lambda {
                    Some(LambdaArgument::Lambda(lambda)) => (&mut args[..], Some(lambda)),
                    Some(LambdaArgument::Ambiguous(lambda))
                        if GENERAL_LAMBDA_FUNCTIONS.contains(&Ascii::new(name.name.as_str())) =>
                    {
                        let ordinary = args.len().saturating_sub(1);
                        (&mut args[..ordinary], Some(lambda))
                    }
                    _ => (&mut args[..], None),
                };
                for arg in args {
                    arg.walk_mut(self)?;
                }
                if let Some(lambda) = lambda {
                    self.lambda_params.push(
                        self.name_resolution_ctx
                            .normalize_lambda_params(&lambda.params),
                    );
                    let result = lambda.expr.walk_mut(self);
                    self.lambda_params.pop();
                    result?;
                }
                Ok(VisitControl::SkipChildren)
            }
            // `nextval` takes a sequence name.
            Expr::FunctionCall { func, .. } if func.name.name.eq_ignore_ascii_case("nextval") => {
                Ok(VisitControl::SkipChildren)
            }
            _ => Ok(VisitControl::Continue),
        }
    }

    fn visit_query(&mut self, query: &mut Query) -> Result<VisitControl> {
        if let Some(expr) = plain_select_expr(query) {
            let in_subquery = std::mem::replace(&mut self.in_subquery, true);
            let result = expr.walk_mut(self);
            self.in_subquery = in_subquery;
            result?;
        }
        Ok(VisitControl::SkipChildren)
    }
}

/// The item of `SELECT expr` alone, whose names all come from outer scopes.
fn plain_select_expr(query: &mut Query) -> Option<&mut Expr> {
    let SetExpr::Select(select) = &mut query.body else {
        return None;
    };
    let plain = query.with.is_none()
        && query.order_by.is_empty()
        && query.limit.is_empty()
        && query.offset.is_none()
        && select.from.is_empty()
        && select.selection.is_none()
        && select.group_by.is_none()
        && select.having.is_none()
        && select.window_list.is_none()
        && select.qualify.is_none();
    match select.select_list.as_mut_slice() {
        [SelectTarget::AliasedExpr { expr, alias: None }] if plain => Some(expr),
        _ => None,
    }
}

/// Finds the first unqualified name of an expression that is free in it and
/// one of `shadowing`, outside subqueries, which a lambda body cannot hold.
struct FreeNames<'a> {
    shadowing: &'a [String],
    name_resolution_ctx: &'a NameResolutionContext,
    /// The parameters of the lambdas of the expression, which bind names in
    /// their bodies.
    lambda_params: Vec<Vec<String>>,
}

impl AstVisitor for FreeNames<'_> {
    type Error = ErrorCode;
    type Break = (String, Span);

    fn visit_expr(&mut self, expr: &Expr) -> Result<VisitControl<Self::Break>> {
        if let Expr::ColumnRef {
            span,
            column:
                ColumnRef {
                    database: None,
                    table: None,
                    column: ColumnID::Name(ident),
                },
        } = expr
        {
            let name = normalize_identifier(ident, self.name_resolution_ctx).name;
            if self.shadowing.contains(&name)
                && !self
                    .lambda_params
                    .iter()
                    .flatten()
                    .any(|param| *param == name)
            {
                return Ok(VisitControl::Break((name, *span)));
            }
        }
        Ok(VisitControl::Continue)
    }

    fn visit_function_call(&mut self, func: &ASTFunctionCall) -> Result<VisitControl<Self::Break>> {
        // An ambiguous arrow is a lambda, without its ordinary reading, the
        // last argument, if the function takes one, as `try_lower_lambda`
        // decides, and that ordinary reading otherwise.
        let (args, body) = match &func.lambda {
            None => return Ok(VisitControl::Continue),
            Some(LambdaArgument::Lambda(body)) => (func.args.as_slice(), Some(body)),
            Some(LambdaArgument::Ambiguous(body))
                if GENERAL_LAMBDA_FUNCTIONS.contains(&Ascii::new(func.name.name.as_str())) =>
            {
                let args = func.args.split_last().map_or(&[][..], |(_, args)| args);
                (args, Some(body))
            }
            Some(LambdaArgument::Ambiguous(_)) => (func.args.as_slice(), None),
        };
        for arg in args {
            if let VisitControl::Break(found) = arg.walk(self)? {
                return Ok(VisitControl::Break(found));
            }
        }
        if let Some(body) = body {
            self.lambda_params.push(
                self.name_resolution_ctx
                    .normalize_lambda_params(&body.params),
            );
            let result = body.expr.walk(self);
            self.lambda_params.pop();
            if let VisitControl::Break(found) = result? {
                return Ok(VisitControl::Break(found));
            }
        }
        Ok(VisitControl::SkipChildren)
    }

    fn visit_query(&mut self, _query: &Query) -> Result<VisitControl<Self::Break>> {
        Ok(VisitControl::SkipChildren)
    }
}

impl AstVisitorMut for SqlUdfParameterSubstitution<'_> {
    type Error = ErrorCode;
    type Break = ();

    fn visit_expr(&mut self, expr: &mut Expr) -> Result<VisitControl> {
        match expr {
            Expr::ColumnRef {
                span,
                column:
                    ColumnRef {
                        database: None,
                        table: None,
                        column: ColumnID::Name(ident),
                    },
            } => {
                let name = normalize_identifier(ident, self.name_resolution_ctx).name;
                if self.lambda_params.contains(&name) {
                    return Ok(VisitControl::SkipChildren);
                }
                if let Some(argument) = self.arguments.get(&name) {
                    if !self.lenient {
                        self.reject_captured_argument(&name, argument)?;
                    }
                    *expr = argument.clone();
                    return Ok(VisitControl::SkipChildren);
                }
                let span = *span;
                self.unresolved(span, name)
                    .map(|_| VisitControl::SkipChildren)
            }
            Expr::ColumnRef { span, column } => {
                let (span, name) = (*span, column.to_string());
                self.unresolved(span, name)
                    .map(|_| VisitControl::SkipChildren)
            }
            Expr::FunctionCall { func, .. } if func.lambda.is_some() => {
                self.walk_lambda_function(func)?;
                Ok(VisitControl::SkipChildren)
            }
            _ => Ok(VisitControl::Continue),
        }
    }

    fn visit_query(&mut self, _query: &mut Query) -> Result<VisitControl> {
        self.subquery_depth += 1;
        Ok(VisitControl::Continue)
    }

    fn leave_query(&mut self, _query: &mut Query) -> Result<()> {
        self.subquery_depth -= 1;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::NumberDataType;

    use super::*;

    fn lambda_udf(name: &str, parameters: &[&str], body: &str) -> UserDefinedFunction {
        UserDefinedFunction::create_lambda_udf(
            name,
            parameters.iter().map(|p| p.to_string()).collect(),
            body,
            "",
        )
    }

    fn aggregates(body: &str, udfs: &[UserDefinedFunction]) -> Result<bool> {
        let body = parse_expr(&tokenize_sql(body)?, Dialect::PostgreSQL)?;
        let mut load = |name: &str| Ok(udfs.iter().find(|udf| udf.name == name).cloned());
        sql_udf_aggregates(
            &body,
            &NameResolutionContext::default(),
            Dialect::PostgreSQL,
            &mut load,
            0,
        )
    }

    #[test]
    fn test_sql_udf_aggregates_in_its_body() -> Result<()> {
        assert!(aggregates("sum(x) + 1", &[])?);
        assert!(!aggregates("x + 1", &[])?);
        // An aggregate of a subquery is the subquery's.
        assert!(!aggregates("(SELECT sum(n) FROM u) + x", &[])?);
        Ok(())
    }

    #[test]
    fn test_sql_udf_aggregates_through_called_udfs() -> Result<()> {
        let mut typed = lambda_udf("agg_typed", &[], "");
        typed.definition = UDFDefinition::ScalarUDF(ScalarUDF {
            arg_types: vec![(
                "x".to_string(),
                TableDataType::Number(NumberDataType::Int32),
            )],
            return_type: TableDataType::Number(NumberDataType::Int64),
            definition: "sum(x)".to_string(),
        });
        let udfs = [
            lambda_udf("agg_udf", &["x"], "sum(x)"),
            lambda_udf("agg_nested", &["x"], "agg_udf(x) + 1"),
            lambda_udf("plus_one", &["x"], "x + 1"),
            typed,
        ];
        assert!(aggregates("agg_udf(x)", &udfs)?);
        assert!(aggregates("agg_nested(x) * 2", &udfs)?);
        assert!(aggregates("agg_typed(x)", &udfs)?);
        assert!(!aggregates("plus_one(x)", &udfs)?);
        // A function that is not a UDF, or is unknown, does not aggregate.
        assert!(!aggregates("abs(x) + unknown_udf(x)", &udfs)?);
        Ok(())
    }

    #[test]
    fn test_sql_udf_aggregates_rejects_recursive_udfs() {
        let udfs = [
            lambda_udf("rec_a", &["x"], "rec_b(x) + 1"),
            lambda_udf("rec_b", &["x"], "rec_a(x) + 1"),
        ];
        let err = aggregates("rec_a(x)", &udfs).unwrap_err();
        assert_eq!(err.code(), ErrorCode::SEMANTIC_ERROR);
        assert!(
            err.message().contains("maximum depth of 16"),
            "{}",
            err.message()
        );
    }

    #[test]
    fn test_extract_script_metadata_deps_returns_error_for_malformed_toml() {
        let err = extract_script_metadata_deps(
            r#"# /// script
# dependencies = [
# ///
"#,
        )
        .expect_err("malformed UDF script metadata should return an error");

        assert_eq!(err.code(), ErrorCode::SEMANTIC_ERROR);
        assert!(
            err.message()
                .contains("Failed to parse UDF script metadata as TOML")
        );
    }
}
