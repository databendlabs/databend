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
use std::collections::btree_map::Entry;
use std::str;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::AtomicUsize;

use arrow_array::RecordBatch;
use arrow_array::RecordBatchOptions;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field;
use arrow_schema::Fields;
use arrow_udf_runtime::javascript::FunctionOptions;
use databend_common_base::runtime::GlobalIORuntime;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::DataBlock;
use databend_common_expression::DataField;
use databend_common_expression::DataSchema;
use databend_common_expression::FunctionContext;
use databend_common_expression::Value;
use databend_common_expression::converts::arrow::ARROW_EXT_TYPE_INTERVAL;
use databend_common_expression::converts::arrow::ARROW_EXT_TYPE_TIMESTAMP_TIMEZONE;
use databend_common_expression::converts::arrow::ARROW_EXT_TYPE_VARIANT;
use databend_common_expression::converts::arrow::EXTENSION_KEY;
use databend_common_expression::types::DataType;
use databend_common_expression::types::decimal::ARROW_UDF_DECIMAL_MAX_PRECISION;
use databend_common_expression::types::decimal::ARROW_UDF_DECIMAL_MAX_SCALE;
use databend_common_expression::variant_transform::contains_variant;
use databend_common_expression::variant_transform::transform_variant;
#[cfg_attr(not(feature = "python-udf"), allow(unused_imports))]
use databend_common_meta_app::principal::StageInfo;
use databend_common_pipeline_transforms::processors::AsyncTransform;
use databend_common_pipeline_transforms::processors::Transform;
use databend_common_sql::plans::UDFLanguage;
use databend_common_sql::plans::UDFScriptCode;
#[cfg(feature = "python-udf")]
use databend_common_sql::plans::UDFType;
use databend_common_storage::init_stage_operator;

use self::venv::TempDir;
#[cfg(feature = "python-udf")]
use super::python_worker::PythonQueryWorkers;
#[cfg(feature = "python-udf")]
use super::python_worker::PythonRuntime;
#[cfg(feature = "python-udf")]
use super::python_worker::PythonWorkerManager;
#[cfg(feature = "python-udf")]
use super::python_worker::python_function;
use super::runtime_pool::Pool;
use super::runtime_pool::RuntimeBuilder;
use super::script_udf_limits::ScriptUdfLimits;
use super::script_udf_limits::new_js_runtime;
use super::script_udf_limits::wasm_runtime_config;
use crate::ScriptUdfFunctionDesc;

pub enum ScriptRuntime {
    JavaScript(JsRuntimePool),
    WebAssembly(arrow_udf_runtime::wasm::Runtime),
    #[cfg(feature = "python-udf")]
    Python(Arc<PythonRuntime>),
}

static PY_VERSION: LazyLock<String> =
    LazyLock::new(|| venv::detect_python_version().unwrap_or("3.12".to_string()));

impl ScriptRuntime {
    pub fn try_create(
        func: &ScriptUdfFunctionDesc,
        _temp_dir: Option<TempDir>,
        #[cfg(feature = "python-udf")] query: &Arc<PythonQueryWorkers>,
    ) -> Result<Self> {
        let UDFScriptCode {
            language,
            code,
            external_access_integrations,
            ..
        } = func.udf_type.script_code().expect("script UDF");
        if !external_access_integrations.is_empty() && *language != UDFLanguage::Python {
            return Err(ErrorCode::InvalidArgument(
                "External access requires a Python worker",
            ));
        }
        match language {
            UDFLanguage::JavaScript => {
                let builder = JsRuntimeBuilder {
                    name: func.name.clone(),
                    handler: func.func_name.clone(),
                    code: String::from_utf8(code.to_vec())?,
                    output_type: func.data_type.as_ref().clone(),
                    counter: Default::default(),
                };
                Ok(Self::JavaScript(JsRuntimePool::new(builder)))
            }
            UDFLanguage::WebAssembly => {
                let start = std::time::Instant::now();
                let config = wasm_runtime_config(&ScriptUdfLimits::current());
                let runtime =
                    arrow_udf_runtime::wasm::Runtime::with_config(code, config).map_err(|err| {
                        ErrorCode::UDFRuntimeError(format!(
                            "Failed to create WASM runtime for module: {err}"
                        ))
                    })?;
                log::info!(
                    "Init WebAssembly UDF runtime for {:?} took: {:?}",
                    func.name,
                    start.elapsed()
                );
                Ok(ScriptRuntime::WebAssembly(runtime))
            }
            #[cfg(feature = "python-udf")]
            UDFLanguage::Python => {
                let user_code = String::from_utf8(code.to_vec())?;
                let code = if let Some(temp_dir) = &_temp_dir {
                    // Each worker executes in its own dependency copy. Do not
                    // bake the parent's template directory into sys.path.
                    let mut script = String::from(
                        "import os, sys\n\
                         _databend_import_dir = os.getcwd()\n\
                         sys._xoptions['databend_import_directory'] = _databend_import_dir\n\
                         if _databend_import_dir not in sys.path:\n    sys.path.append(_databend_import_dir)\n",
                    );

                    let stage_paths = Self::collect_stage_sys_paths(func, temp_dir);
                    if !stage_paths.is_empty() {
                        script.push_str("for _databend_zip in [");
                        for (idx, path) in stage_paths.iter().enumerate() {
                            if idx > 0 {
                                script.push_str(", ");
                            }
                            let relative = std::path::Path::new(path)
                                .strip_prefix(temp_dir.path())
                                .map_err(|err| ErrorCode::UDFRuntimeError(err.to_string()))?;
                            script.push_str(&format!(
                                "os.path.join(_databend_import_dir, {:?})",
                                relative.to_string_lossy(),
                            ));
                        }
                        script.push_str("]:\n    if _databend_zip not in sys.path:\n        sys.path.append(_databend_zip)\ndel _databend_zip\n");
                    }

                    script.push_str(&user_code);
                    script
                } else {
                    user_code
                };

                if let Some(temp_dir) = &_temp_dir {
                    let stage_paths = Self::collect_stage_sys_paths(func, temp_dir);
                    if !stage_paths.is_empty() {
                        log::info!(
                            "Python UDF {:?} added stage artifacts to sys.path: {:?}",
                            func.name,
                            stage_paths
                        );
                    }
                }

                let function = python_function(
                    func.name.clone(),
                    func.func_name.clone(),
                    code,
                    arrow_field_from_data_type(&func.name, *func.data_type.clone()),
                    None,
                );
                Ok(Self::Python(PythonRuntime::new(
                    function,
                    query.clone(),
                    _temp_dir,
                    external_access_integrations.clone(),
                )?))
            }
            #[cfg(not(feature = "python-udf"))]
            UDFLanguage::Python => Err(ErrorCode::EnterpriseFeatureNotEnable(
                "Failed to create python script udf",
            )),
        }
    }

    pub fn handle_execution(
        &self,
        func: &ScriptUdfFunctionDesc,
        input_batch: &RecordBatch,
    ) -> Result<RecordBatch> {
        let result_batch = match self {
            ScriptRuntime::JavaScript(pool) => pool.call(|runtime| {
                GlobalIORuntime::instance().block_on(async move {
                    runtime.call(&func.name, input_batch).await.map_err(|err| {
                        ErrorCode::UDFRuntimeError(format!(
                            "JavaScript UDF {:?} execution failed: {err}",
                            func.name
                        ))
                    })
                })
            })?,
            #[cfg(feature = "python-udf")]
            ScriptRuntime::Python(_) => {
                return Err(ErrorCode::Internal(
                    "Python UDF requires an async transform",
                ));
            }
            ScriptRuntime::WebAssembly(runtime) => {
                let return_type = func.data_type.as_ref().clone();
                let declared_return_type = wasm_declared_return_type(&return_type);
                let f = DataField::new(&func.func_name, return_type);
                let return_field = arrow_schema::Field::from(&f);
                call_wasm_function(
                    runtime,
                    &func.func_name,
                    input_batch,
                    &return_field,
                    &declared_return_type,
                )?
            }
        };
        Ok(result_batch)
    }

    #[cfg(feature = "python-udf")]
    fn python_error_from_batch(
        func: &ScriptUdfFunctionDesc,
        batch: &RecordBatch,
    ) -> Result<Option<String>> {
        let schema = DataSchema::try_from(&(*batch.schema())).map_err(|err| {
            ErrorCode::UDFDataError(format!(
                "Failed to create schema from record batch for function '{}': {}",
                func.name, err
            ))
        })?;

        if schema.fields().len() > 1 {
            let error_field = &schema.fields()[1];
            if error_field.name().eq_ignore_ascii_case("error") {
                let result_block = DataBlock::from_record_batch(&schema, batch).map_err(|err| {
                    ErrorCode::UDFDataError(format!(
                        "Failed to create data block from record batch for function '{}': {}",
                        func.name, err
                    ))
                })?;
                let error_entry = result_block.get_by_offset(1);
                if let Some(message) = Self::first_non_null_error(error_entry) {
                    return Ok(Some(message));
                }
            }
        }
        Ok(None)
    }

    #[cfg(feature = "python-udf")]
    fn first_non_null_error(entry: &BlockEntry) -> Option<String> {
        use databend_common_expression::ScalarRef;

        for row in 0..entry.len() {
            if let Some(value) = entry.index(row) {
                match value {
                    ScalarRef::Null => continue,
                    ScalarRef::String(message) => {
                        if !message.is_empty() {
                            return Some(message.to_string());
                        }
                    }
                    ScalarRef::Binary(bytes) => {
                        if let Ok(text) = str::from_utf8(bytes) {
                            if !text.is_empty() {
                                return Some(text.to_string());
                            }
                        } else {
                            return Some("Python UDF returned non UTF-8 error payload".to_string());
                        }
                    }
                    other => {
                        return Some(format!("{other:?}"));
                    }
                }
            }
        }
        None
    }

    #[cfg(feature = "python-udf")]
    fn collect_stage_sys_paths(func: &ScriptUdfFunctionDesc, temp_dir: &TempDir) -> Vec<String> {
        match &func.udf_type {
            UDFType::Script(
                deref!(UDFScriptCode {
                    imports_stage_info,
                    ..
                }),
            )
            | UDFType::ScriptWithExternalAccess(
                deref!(UDFScriptCode {
                    imports_stage_info,
                    ..
                }),
            ) => imports_stage_info
                .iter()
                .filter_map(|(_, stage_path)| {
                    let name = stage_path
                        .trim_end_matches('/')
                        .rsplit('/')
                        .next()
                        .unwrap_or(stage_path);
                    let local_path = temp_dir.path().join(name);
                    let ext = local_path
                        .extension()
                        .and_then(|s| s.to_str())
                        .map(|s| s.to_ascii_lowercase());
                    match ext.as_deref() {
                        Some("zip") | Some("whl") | Some("egg") => {
                            Some(local_path.display().to_string())
                        }
                        _ => None,
                    }
                })
                .collect(),
            _ => Vec::new(),
        }
    }
}

const ARROW_UDF_EXTENSION_KEY: &str = "ARROW:extension:name";
const ARROW_UDF_DECIMAL: &str = "arrowudf.decimal";

fn wasm_declared_return_type(data_type: &DataType) -> String {
    data_type.remove_nullable().to_string()
}

fn call_wasm_function(
    runtime: &arrow_udf_runtime::wasm::Runtime,
    name: &str,
    input_batch: &RecordBatch,
    return_field: &Field,
    declared_return_type: &str,
) -> Result<RecordBatch> {
    let input_batch = wasm_compatible_record_batch(input_batch).map_err(|err| {
        ErrorCode::UDFRuntimeError(format!(
            "WASM UDF {name:?} execution failed while converting arguments: {}",
            err.message()
        ))
    })?;
    let args_types = input_batch
        .schema()
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect();
    let return_type = wasm_compatible_field(return_field).map_err(|err| {
        ErrorCode::UDFRuntimeError(format!(
            "WASM UDF {name:?} execution failed while converting the return type: {}",
            err.message()
        ))
    })?;
    let handle = runtime
        .find_function(name, args_types, return_type)
        .map_err(|err| {
            ErrorCode::UDFRuntimeError(format!("WASM UDF {name:?} execution failed: {err}"))
        })?;
    let result = runtime.call(&handle, &input_batch).map_err(|err| {
        ErrorCode::UDFRuntimeError(format!("WASM UDF {name:?} execution failed: {err}"))
    })?;
    restore_wasm_result_batch(result, return_field, name, declared_return_type)
}

fn wasm_compatible_field(field: &Field) -> Result<Field> {
    if let Some(extension) = field.metadata().get(EXTENSION_KEY)
        && matches!(
            extension.as_str(),
            ARROW_EXT_TYPE_INTERVAL | ARROW_EXT_TYPE_TIMESTAMP_TIMEZONE
        )
    {
        return Err(ErrorCode::UDFRuntimeError(format!(
            "WASM UDF type {extension} is not supported"
        )));
    }

    let mut metadata = field.metadata().clone();
    let data_type = wasm_compatible_data_type(field.data_type())?;
    if matches!(
        field.data_type(),
        ArrowDataType::Decimal64(_, _)
            | ArrowDataType::Decimal128(_, _)
            | ArrowDataType::Decimal256(_, _)
    ) {
        metadata.insert(
            ARROW_UDF_EXTENSION_KEY.to_string(),
            ARROW_UDF_DECIMAL.to_string(),
        );
    }
    Ok(field
        .clone()
        .with_data_type(data_type)
        .with_metadata(metadata))
}

fn wasm_compatible_data_type(data_type: &ArrowDataType) -> Result<ArrowDataType> {
    Ok(match data_type {
        ArrowDataType::Utf8View => ArrowDataType::Utf8,
        ArrowDataType::Decimal64(precision, scale)
        | ArrowDataType::Decimal128(precision, scale)
        | ArrowDataType::Decimal256(precision, scale) => {
            // The scale guard also protects Arrow types that Databend does not currently produce.
            if *precision > ARROW_UDF_DECIMAL_MAX_PRECISION
                || *scale < 0
                || *scale > ARROW_UDF_DECIMAL_MAX_SCALE as i8
            {
                return Err(ErrorCode::UDFRuntimeError(format!(
                    "WASM UDF decimal type {data_type} is not supported: the arrowudf.decimal ABI uses rust_decimal and supports precision up to {ARROW_UDF_DECIMAL_MAX_PRECISION} and scale between 0 and {ARROW_UDF_DECIMAL_MAX_SCALE}"
                )));
            }
            ArrowDataType::Utf8
        }
        ArrowDataType::LargeList(field) => {
            ArrowDataType::List(Arc::new(wasm_compatible_field(field)?))
        }
        ArrowDataType::List(field) => ArrowDataType::List(Arc::new(wasm_compatible_field(field)?)),
        ArrowDataType::Struct(fields) => ArrowDataType::Struct(Fields::from(
            fields
                .iter()
                .map(|field| wasm_compatible_field(field))
                .collect::<Result<Vec<_>>>()?,
        )),
        _ => data_type.clone(),
    })
}

fn wasm_compatible_record_batch(batch: &RecordBatch) -> Result<RecordBatch> {
    let schema = batch.schema();
    let fields = schema
        .fields()
        .iter()
        .map(|field| wasm_compatible_field(field))
        .collect::<Result<Vec<_>>>()?;
    let columns = batch
        .columns()
        .iter()
        .zip(fields.iter())
        .map(|(array, field)| {
            arrow_cast::cast_with_options(
                array.as_ref(),
                field.data_type(),
                &arrow_cast::CastOptions {
                    safe: false,
                    ..Default::default()
                },
            )
            .map_err(ErrorCode::from)
        })
        .collect::<Result<Vec<_>>>()?;
    let schema = arrow_schema::Schema::new(fields).with_metadata(schema.metadata().clone());

    RecordBatch::try_new_with_options(
        Arc::new(schema),
        columns,
        &RecordBatchOptions::default().with_row_count(Some(batch.num_rows())),
    )
    .map_err(Into::into)
}

fn restore_wasm_result_batch(
    batch: RecordBatch,
    return_field: &Field,
    name: &str,
    declared_return_type: &str,
) -> Result<RecordBatch> {
    if batch.num_columns() == 0 {
        return Ok(batch);
    }

    let schema = batch.schema();
    let mut fields = schema
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect::<Vec<_>>();
    fields[0] = return_field.clone().with_name(fields[0].name());

    let mut columns = batch.columns().to_vec();
    columns[0] = arrow_cast::cast_with_options(
        columns[0].as_ref(),
        return_field.data_type(),
        &arrow_cast::CastOptions {
            safe: false,
            ..Default::default()
        },
    )
    .map_err(|err| {
        ErrorCode::UDFRuntimeError(format!(
            "WASM UDF {name:?} execution failed: return value cannot be converted to declared type {}; the value is invalid or out of range",
            declared_return_type
        ))
        .add_detail_back(format!("Arrow cast error: {err}"))
    })?;

    let schema = arrow_schema::Schema::new(fields).with_metadata(schema.metadata().clone());
    RecordBatch::try_new(Arc::new(schema), columns).map_err(Into::into)
}

pub struct JsRuntimeBuilder {
    name: String,
    handler: String,
    code: String,
    output_type: DataType,

    counter: AtomicUsize,
}

impl RuntimeBuilder<arrow_udf_runtime::javascript::Runtime> for JsRuntimeBuilder {
    type Error = ErrorCode;

    fn build(&self) -> Result<arrow_udf_runtime::javascript::Runtime> {
        let start = std::time::Instant::now();
        let limits = ScriptUdfLimits::current();
        let mut runtime = GlobalIORuntime::instance().block_on(async move {
            new_js_runtime(&limits)
                .await
                .map_err(|e| ErrorCode::UDFDataError(format!("Cannot create js runtime: {e}")))
        })?;

        let converter = runtime.converter_mut();
        converter.set_arrow_extension_key(EXTENSION_KEY);
        converter.set_json_extension_name(ARROW_EXT_TYPE_VARIANT);

        let rt = GlobalIORuntime::instance().block_on(async move {
            runtime
                .add_function(
                    &self.name,
                    // we pass the field instead of the data type because arrow-udf-js
                    // now takes the field as an argument here so that it can get any
                    // metadata associated with the field
                    arrow_field_from_data_type(&self.name, self.output_type.clone()),
                    &self.code,
                    FunctionOptions::default()
                        .return_null_on_null_input()
                        .handler(self.handler.clone()),
                )
                .await?;

            Ok(runtime)
        });

        log::info!(
            "Init JavaScript UDF runtime for {:?} #{} took: {:?}",
            self.name,
            self.counter
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst),
            start.elapsed()
        );
        rt
    }
}

fn arrow_field_from_data_type(name: &str, dt: DataType) -> arrow_schema::Field {
    let field = DataField::new(name, dt);
    (&field).into()
}

type JsRuntimePool = Pool<arrow_udf_runtime::javascript::Runtime, JsRuntimeBuilder>;

#[cfg(feature = "python-udf")]
pub(super) mod python_pool {
    pub(crate) const RESTRICTED_PYTHON_CODE: &str = r#"
import os
import sys
import sysconfig
from pathlib import Path

import builtins, sys
if "DATABEND_RESTRICTED_PYTHON" not in sys._xoptions:
    sys._xoptions['DATABEND_RESTRICTED_PYTHON'] = '1'

    ALLOWED_BASES = {Path("/tmp")}
    for key in ("stdlib", "platstdlib", "purelib", "platlib"):
        path = sysconfig.get_path(key)
        if path:
            ALLOWED_BASES.add(Path(path))
    for prefix in (sys.prefix, sys.exec_prefix, sys.base_prefix, sys.base_exec_prefix):
        if prefix:
            base_path = Path(prefix)
            ALLOWED_BASES.add(base_path)
            ALLOWED_BASES.add(base_path / f"lib/python{sys.version_info.major}.{sys.version_info.minor}")

    _original_open = open
    _original_os_open = os.open if hasattr(os, 'open') else None

    def _ensure_allowed(file_path: Path, target: str):
        for base in ALLOWED_BASES:
            try:
                file_path.relative_to(base)
                return
            except ValueError:
                continue
        raise PermissionError(f"Access denied: {target} is outside allowed directories")

    def safe_open(file, mode='r', **kwargs):
        file_path = Path(file).resolve()
        _ensure_allowed(file_path, file)
        return _original_open(file, mode, **kwargs)

    def safe_os_open(path, flags, mode=0o777):
        file_path = Path(path).resolve()
        _ensure_allowed(file_path, path)
        return _original_os_open(path, flags, mode)

    builtins.open = safe_open
    if _original_os_open:
        os.open = safe_os_open

    dangerous_modules = ['subprocess', 'os.system', 'eval', 'exec', 'compile']
    for module in dangerous_modules:
        if module in sys.modules:
            del sys.modules[module]

    try:
        import _contextvars  # noqa: F401
    except ModuleNotFoundError:
        import threading
        import types
        import weakref

        _MISSING = object()
        _REGISTERED_VARS = weakref.WeakSet()

        class Token:
            __slots__ = ("var", "old")

            def __init__(self, var, old):
                self.var = var
                self.old = old

        class ContextVar:
            __slots__ = ("name", "default", "_local")

            def __init__(self, name, *, default=_MISSING):
                self.name = name
                self.default = default
                self._local = threading.local()
                _REGISTERED_VARS.add(self)

            def get(self, default=_MISSING):
                value = getattr(self._local, "value", _MISSING)
                if value is _MISSING:
                    if default is not _MISSING:
                        return default
                    if self.default is _MISSING:
                        raise LookupError(f"ContextVar {self.name} has no value")
                    return self.default
                return value

            def set(self, value):
                old = getattr(self._local, "value", _MISSING)
                self._local.value = value
                return Token(self, old)

            def reset(self, token):
                if token.var is not self:
                    raise ValueError("Token does not belong to this ContextVar")
                if token.old is _MISSING:
                    if hasattr(self._local, "value"):
                        del self._local.value
                else:
                    self._local.value = token.old

        class Context:
            def __init__(self, values=None):
                self._values = values or {}

            def __setitem__(self, key, value):
                self._values[key] = value

            def items(self):
                return self._values.items()

            def run(self, callable, *args, **kwargs):
                tokens = []
                try:
                    for var, value in self._values.items():
                        tokens.append(var.set(value))
                    return callable(*args, **kwargs)
                finally:
                    for token in reversed(tokens):
                        token.var.reset(token)

        def copy_context():
            ctx = Context()
            for var in list(_REGISTERED_VARS):
                try:
                    ctx[var] = var.get()
                except LookupError:
                    continue
            return ctx

        module = types.ModuleType("_contextvars")
        module.ContextVar = ContextVar
        module.Context = Context
        module.Token = Token
        module.copy_context = copy_context
        sys.modules["_contextvars"] = module
"#;
}

pub struct TransformUdfScript {
    funcs: Vec<ScriptUdfFunctionDesc>,
    script_runtimes: RuntimeTimeRes,
}

impl TransformUdfScript {
    pub fn new(
        _func_ctx: FunctionContext,
        funcs: Vec<ScriptUdfFunctionDesc>,
        script_runtimes: RuntimeTimeRes,
    ) -> Self {
        Self {
            funcs,
            script_runtimes,
        }
    }
}

impl Transform for TransformUdfScript {
    const NAME: &'static str = "UDFScriptTransform";

    const SKIP_EMPTY_DATA_BLOCK: bool = true;

    fn transform(&mut self, mut data_block: DataBlock) -> Result<DataBlock> {
        if data_block.is_empty() {
            return Ok(data_block);
        }

        for func in &self.funcs {
            let num_rows = data_block.num_rows();
            let block_entries = self.prepare_block_entries(func, &data_block)?;
            let input_batch = self.create_input_batch(block_entries, num_rows)?;
            let (runtime, _) = self.script_runtimes.get(&func.name).unwrap();
            let result_batch = runtime.handle_execution(func, &input_batch)?;
            self.update_datablock(func, result_batch, &mut data_block)?;
        }
        Ok(data_block)
    }
}

#[async_trait::async_trait]
impl AsyncTransform for TransformUdfScript {
    const NAME: &'static str = "AsyncUDFScriptTransform";

    async fn transform(&mut self, mut data_block: DataBlock) -> Result<DataBlock> {
        if data_block.is_empty() {
            return Ok(data_block);
        }
        for func in &self.funcs {
            let entries = self.prepare_block_entries(func, &data_block)?;
            let input = self.create_input_batch(entries, data_block.num_rows())?;
            let (runtime, _) = self.script_runtimes.get(&func.name).unwrap();
            let result = match runtime.as_ref() {
                #[cfg(feature = "python-udf")]
                ScriptRuntime::Python(runtime) => {
                    let batch = runtime.call(&input).await?;
                    if let Some(message) = ScriptRuntime::python_error_from_batch(func, &batch)? {
                        return Err(ErrorCode::UDFRuntimeError(format!(
                            "Python UDF {:?} execution failed: {message}",
                            func.name,
                        )));
                    }
                    batch
                }
                _ => tokio::task::block_in_place(|| runtime.handle_execution(func, &input))?,
            };
            self.update_datablock(func, result, &mut data_block)?;
        }
        Ok(data_block)
    }
}

type RuntimeTimeRes = BTreeMap<String, (Arc<ScriptRuntime>, Option<TempDir>)>;

impl TransformUdfScript {
    pub fn init_runtime(funcs: &[ScriptUdfFunctionDesc]) -> Result<RuntimeTimeRes> {
        Self::init_runtime_inner(
            funcs,
            #[cfg(feature = "python-udf")]
            PythonWorkerManager::instance().query("default", 1),
        )
    }

    #[cfg(feature = "python-udf")]
    pub fn init_runtime_for_query(
        funcs: &[ScriptUdfFunctionDesc],
        query: Arc<PythonQueryWorkers>,
    ) -> Result<RuntimeTimeRes> {
        Self::init_runtime_inner(funcs, query)
    }

    fn init_runtime_inner(
        funcs: &[ScriptUdfFunctionDesc],
        #[cfg(feature = "python-udf")] query: Arc<PythonQueryWorkers>,
    ) -> Result<RuntimeTimeRes> {
        let mut script_runtimes = BTreeMap::new();
        for func in funcs {
            let Some(code) = func.udf_type.script_code() else {
                continue;
            };

            let temp_dir = match code {
                UDFScriptCode {
                    language: UDFLanguage::Python,
                    packages,
                    imports_stage_info,
                    ..
                } => tokio::task::block_in_place(|| -> Result<Option<TempDir>> {
                    // Pipeline construction is synchronous, but runs on query workers.
                    // Tell Tokio before waiting on an environment or doing pip/zip I/O.
                    let code_str = String::from_utf8(code.code.to_vec())?;
                    let mut dependencies = Self::extract_deps(&code_str)?;
                    dependencies.extend_from_slice(packages.as_slice());

                    let stage_fingerprints = Self::collect_stage_fingerprints(imports_stage_info)?;

                    if !dependencies.is_empty() || !stage_fingerprints.is_empty() {
                        let key = venv::PyVenvKeyEntry::new(&dependencies, stage_fingerprints);
                        let entry = venv::cache_entry(key);
                        // Only this environment is serialized. Never hold the global
                        // cache lock across install, stage reads, or archive restoration.
                        Ok(Some(entry.get_private(|| {
                            let temp_dir = venv::create_venv(PY_VERSION.as_str())?;
                            venv::install_deps(
                                temp_dir.path(),
                                &dependencies,
                                ScriptUdfLimits::current().pip_only_binary,
                            )?;

                            if !imports_stage_info.is_empty() {
                                let imports_stage_info = imports_stage_info.clone();
                                let temp_dir_path = temp_dir.path();
                                databend_common_base::runtime::block_on(async move {
                                    let mut fts = Vec::with_capacity(imports_stage_info.len());
                                    for (stage, path) in imports_stage_info.iter() {
                                        let op = init_stage_operator(stage)?;
                                        let name = path
                                            .trim_end_matches('/')
                                            .split('/')
                                            .next_back()
                                            .unwrap();
                                        let temp_file = temp_dir_path.join(name);
                                        fts.push(async move {
                                            let buffer = op.read(path).await?;
                                            tokio::fs::write(&temp_file, buffer.to_bytes().as_ref())
                                                .await
                                        });
                                    }
                                    futures::future::try_join_all(fts).await?;
                                    Ok::<(), ErrorCode>(())
                                })?;
                            }

                            let archive_path = venv::archive_env(temp_dir.path())
                                .map_err(ErrorCode::from_string)?;
                            Ok((temp_dir, archive_path))
                        })?))
                    } else {
                        Ok(None)
                    }
                })?,
                _ => None,
            };

            if let Entry::Vacant(entry) = script_runtimes.entry(func.name.clone()) {
                let runtime = ScriptRuntime::try_create(
                    func,
                    temp_dir.clone(),
                    #[cfg(feature = "python-udf")]
                    &query,
                )
                .map_err(|err| {
                    ErrorCode::UDFDataError(format!(
                        "Failed to create UDF runtime for language {:?} with error: {err}",
                        code.language
                    ))
                })?;
                entry.insert((Arc::new(runtime), temp_dir));
            };
        }

        Ok(script_runtimes)
    }

    fn extract_deps(script: &str) -> Result<Vec<String>> {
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
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect()
        } else {
            Vec::new()
        };
        Ok(deps)
    }

    fn prepare_block_entries(
        &self,
        func: &ScriptUdfFunctionDesc,
        data_block: &DataBlock,
    ) -> Result<Vec<BlockEntry>> {
        // construct input record_batch
        let block_entries = func
            .arg_indices
            .iter()
            .map(|i| {
                let arg = data_block.get_by_offset(*i).clone();
                if contains_variant(&arg.data_type()) {
                    let new_arg = match arg {
                        BlockEntry::Const(scalar, data_type, n) => {
                            let scalar = transform_variant(&Value::Scalar(scalar), true)?
                                .into_scalar()
                                .unwrap();
                            BlockEntry::new_const_column(data_type, scalar, n)
                        }
                        BlockEntry::Column(column) => {
                            transform_variant(&Value::Column(column), true)?
                                .into_column()
                                .unwrap()
                                .into()
                        }
                    };
                    Ok(new_arg)
                } else {
                    Ok(arg)
                }
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(block_entries)
    }

    fn collect_stage_fingerprints(
        imports_stage_info: &[(StageInfo, String)],
    ) -> Result<Vec<venv::StageImportFingerprint>> {
        #[cfg(feature = "python-udf")]
        {
            if imports_stage_info.is_empty() {
                return Ok(Vec::new());
            }

            let mut tasks = Vec::with_capacity(imports_stage_info.len());
            for (stage, path) in imports_stage_info.iter() {
                let op = init_stage_operator(stage)?;
                let stage_name = stage.stage_name.clone();
                let path = path.clone();
                tasks.push(async move {
                    let meta = op.stat(&path).await.map_err(|e| {
                        ErrorCode::StorageUnavailable(format!(
                            "Failed to stat stage file '{path}': {e}"
                        ))
                    })?;
                    Ok(venv::StageImportFingerprint {
                        stage_name,
                        path,
                        content_length: meta.content_length(),
                        etag: meta.etag().map(str::to_string),
                    })
                });
            }

            databend_common_base::runtime::block_on(async {
                futures::future::try_join_all(tasks).await
            })
        }
        #[cfg(not(feature = "python-udf"))]
        {
            let _ = imports_stage_info;
            Ok(Vec::new())
        }
    }

    fn create_input_batch(
        &self,
        block_entries: Vec<BlockEntry>,
        num_rows: usize,
    ) -> Result<RecordBatch> {
        let fields = block_entries
            .iter()
            .enumerate()
            .map(|(idx, arg)| DataField::new(&format!("arg{}", idx + 1), arg.data_type()))
            .collect::<Vec<_>>();
        let data_schema = DataSchema::new(fields);
        let num_columns = block_entries.len();

        let input_batch = DataBlock::new(block_entries, num_rows)
            .to_record_batch_with_dataschema(&data_schema)
            .map_err(|err| {
                ErrorCode::UDFDataError(format!(
                    "Failed to create input batch with {} rows and {} columns: {}",
                    num_rows, num_columns, err
                ))
            })?;

        Ok(input_batch)
    }

    fn update_datablock(
        &self,
        func: &ScriptUdfFunctionDesc,
        result_batch: RecordBatch,
        data_block: &mut DataBlock,
    ) -> Result<()> {
        check_result_shape(&func.name, &result_batch, data_block.num_rows())?;

        // Convert to DataBlock and add column to data_block
        let schema = DataSchema::try_from(&(*result_batch.schema())).map_err(|err| {
            ErrorCode::UDFDataError(format!(
                "Failed to create schema from record batch for function '{}': {}",
                func.name, err
            ))
        })?;

        let result_block = DataBlock::from_record_batch(&schema, &result_batch).map_err(|err| {
            ErrorCode::UDFDataError(format!(
                "Failed to create data block from record batch for function '{}': {}",
                func.name, err
            ))
        })?;

        let entry = if contains_variant(&func.data_type) {
            let value = transform_variant(&result_block.get_by_offset(0).value(), false).map_err(
                |err| {
                    ErrorCode::UDFDataError(format!(
                        "Failed to transform variant for function '{}': {}",
                        func.name, err
                    ))
                },
            )?;
            BlockEntry::new(value, || {
                (*func.data_type.to_owned(), data_block.num_rows())
            })
        } else {
            result_block.get_by_offset(0).clone()
        };

        if entry.data_type() != func.data_type.as_ref().clone() {
            return Err(ErrorCode::UDFDataError(format!(
                "Function {:?} returned column with data type {:?} but expected {:?}",
                func.name,
                entry.data_type(),
                func.data_type
            )));
        }
        data_block.add_entry(entry);
        Ok(())
    }
}

/// Checks that a script runtime returned the result column for every input row.
///
/// Only the first column is the result; a Python runtime may append an error column.
/// The result column is added to the input block as is, and later operators index it
/// by the rows of that block without bounds checks, so its length must match.
fn check_result_shape(name: &str, result_batch: &RecordBatch, num_rows: usize) -> Result<()> {
    if result_batch.num_columns() == 0 {
        return Err(ErrorCode::UDFDataError(format!(
            "Function {name:?} returned no result column"
        )));
    }
    if result_batch.num_rows() != num_rows {
        return Err(ErrorCode::UDFDataError(format!(
            "Function {name:?} returned {} rows, but it was called with {num_rows} rows",
            result_batch.num_rows()
        )));
    }
    Ok(())
}

pub(super) mod venv {
    use std::ffi::OsString;
    use std::fs;
    use std::fs::File;
    use std::io;
    use std::path::Path;
    use std::path::PathBuf;
    use std::process::Command;
    use std::sync::Arc;
    use std::sync::LazyLock;
    use std::sync::Weak;

    use databend_common_cache::Cache;
    use databend_common_cache::LruCache;
    use databend_common_cache::MemSized;
    use parking_lot::Mutex;
    use parking_lot::RwLock;
    use uuid::Uuid;
    use walkdir::WalkDir;
    use zip::ZipArchive;
    use zip::ZipWriter;
    use zip::write::SimpleFileOptions;

    static PY_VENV_ARCHIVE_DIR: LazyLock<PathBuf> = LazyLock::new(|| {
        let base = std::env::var("DATABEND_PY_UDF_CACHE_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| {
                std::env::temp_dir()
                    .join("databend")
                    .join("python_udf_cache")
            });
        if let Err(e) = fs::create_dir_all(&base) {
            panic!("Failed to create python udf cache dir {:?}: {}", base, e);
        }
        base
    });

    static PY_VENV_WORK_DIR: LazyLock<PathBuf> = LazyLock::new(|| {
        let base = std::env::temp_dir().join("databend").join("python_udf_env");
        if let Err(e) = fs::create_dir_all(&base) {
            panic!("Failed to create python udf work dir {:?}: {}", base, e);
        }
        base
    });

    #[derive(Clone)]
    pub struct TempDir {
        inner: Arc<TempDirInner>,
    }

    struct TempDirInner {
        path: PathBuf,
    }

    #[derive(Default)]
    struct WeakTempDir {
        inner: Weak<TempDirInner>,
    }

    impl TempDir {
        fn new_impl(path: PathBuf) -> Result<Self, String> {
            if path.exists() {
                fs::remove_dir_all(&path).map_err(|e| {
                    format!("Failed to clean python udf temp dir {:?}: {}", path, e)
                })?;
            }
            fs::create_dir_all(&path)
                .map_err(|e| format!("Failed to create python udf temp dir {:?}: {}", path, e))?;
            Ok(Self {
                inner: Arc::new(TempDirInner { path }),
            })
        }

        pub fn new() -> Result<Self, String> {
            let path = PY_VENV_WORK_DIR.join(Uuid::now_v7().to_string());
            Self::new_impl(path)
        }

        pub fn path(&self) -> &Path {
            &self.inner.path
        }

        /// Copy executable dependencies, never writable hardlinks or live
        /// directories. Archive extraction already materializes regular files.
        #[cfg(any(feature = "python-udf", test))]
        pub fn private_copy(&self) -> Result<Self, String> {
            let copy = Self::new()?;
            for entry in WalkDir::new(self.path()).min_depth(1) {
                let entry = entry.map_err(|err| err.to_string())?;
                let relative = entry
                    .path()
                    .strip_prefix(self.path())
                    .map_err(|err| err.to_string())?;
                let target = copy.path().join(relative);
                if entry.file_type().is_dir() {
                    fs::create_dir_all(target).map_err(|err| err.to_string())?;
                } else if entry.file_type().is_file() {
                    fs::copy(entry.path(), target).map_err(|err| err.to_string())?;
                } else {
                    return Err(format!(
                        "Unexpected Python dependency file: {:?}",
                        entry.path()
                    ));
                }
            }
            Ok(copy)
        }

        fn downgrade(&self) -> WeakTempDir {
            WeakTempDir {
                inner: Arc::downgrade(&self.inner),
            }
        }
    }

    impl WeakTempDir {
        fn upgrade(&self) -> Option<TempDir> {
            self.inner.upgrade().map(|inner| TempDir { inner })
        }

        fn replace(&mut self, temp_dir: &TempDir) {
            self.inner = Arc::downgrade(&temp_dir.inner);
        }
    }

    impl Drop for TempDirInner {
        fn drop(&mut self) {
            if let Err(e) = fs::remove_dir_all(&self.path)
                && !matches!(e.kind(), io::ErrorKind::NotFound)
            {
                log::warn!(
                    "Failed to remove python udf temp dir {:?}: {}",
                    self.path,
                    e
                );
            }
        }
    }

    /// Environment variables a child process may inherit from the query node.
    /// Everything else (cloud credentials, tokens, service configuration) is
    /// withheld. `prefixes` match variable families such as `LC_*`.
    pub fn allowed_env(names: &[&str], prefixes: &[&str]) -> Vec<(OsString, OsString)> {
        std::env::vars_os()
            .filter(|(key, _)| {
                key.to_str().is_some_and(|key| {
                    names.contains(&key) || prefixes.iter().any(|prefix| key.starts_with(prefix))
                })
            })
            .collect()
    }

    /// Variables any Python child needs to locate itself and its locale.
    pub const PYTHON_ENV: &[&str] = &[
        "PATH",
        "HOME",
        "LANG",
        "LANGUAGE",
        "TZ",
        "TMPDIR",
        "LD_LIBRARY_PATH",
        "DYLD_LIBRARY_PATH",
        "PYTHONHOME",
        "PYTHONPATH",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
    ];

    /// Operator-provided pip configuration: index mirrors, proxies and CAs.
    const PIP_ENV: &[&str] = &[
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "NO_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "no_proxy",
        "all_proxy",
        "REQUESTS_CA_BUNDLE",
        "CURL_CA_BUNDLE",
        "XDG_CONFIG_HOME",
        "XDG_CACHE_HOME",
    ];

    /// Accept only `name[extras] <version specifiers>` requirements. Direct
    /// references (`pkg @ url`), URLs, local paths, environment markers and
    /// anything that pip could parse as an option are rejected: they would let
    /// a UDF author fetch code from arbitrary or internal network locations
    /// or read local files on the query node.
    pub fn validate_requirement(requirement: &str) -> Result<(), String> {
        let invalid = || {
            Err(format!(
                "Invalid Python UDF dependency {requirement:?}: only 'name[extras]<version specifiers>' from the configured package index is allowed"
            ))
        };
        let requirement = requirement.trim();
        if requirement.is_empty() || requirement.len() > 256 {
            return invalid();
        }
        let name_len = requirement
            .find(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')))
            .unwrap_or(requirement.len());
        let (name, mut rest) = requirement.split_at(name_len);
        if !name.starts_with(|c: char| c.is_ascii_alphanumeric())
            || !name.ends_with(|c: char| c.is_ascii_alphanumeric())
        {
            return invalid();
        }
        rest = rest.trim_start();
        if let Some(extras) = rest.strip_prefix('[') {
            let Some((extras, tail)) = extras.split_once(']') else {
                return invalid();
            };
            if !extras
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-' | ',' | ' '))
            {
                return invalid();
            }
            rest = tail.trim_start();
        }
        if !rest.is_empty() && !rest.starts_with(['<', '>', '=', '!', '~']) {
            return invalid();
        }
        // Defense in depth on top of `--`: no token may look like an option.
        if requirement
            .split(|c: char| c.is_whitespace() || matches!(c, '[' | ','))
            .any(|token| token.starts_with('-'))
        {
            return invalid();
        }
        if !rest.chars().all(|c| {
            c.is_ascii_alphanumeric()
                || matches!(
                    c,
                    '<' | '>' | '=' | '!' | '~' | ',' | '.' | '*' | '+' | '-' | '_' | ' '
                )
        }) {
            return invalid();
        }
        Ok(())
    }

    pub fn install_deps(
        temp_dir_path: &Path,
        deps: &[String],
        only_binary: bool,
    ) -> Result<(), String> {
        if deps.is_empty() {
            return Ok(());
        }
        for dep in deps {
            validate_requirement(dep)?;
        }

        let mut command = Command::new("python");
        command
            .args(["-m", "pip", "install"])
            .args(["--no-input", "--disable-pip-version-check", "--target"])
            .arg(temp_dir_path);
        if only_binary {
            // Source distributions execute build scripts on the query node.
            command.arg("--only-binary=:all:");
        }
        // `--` ends option parsing: a requirement can never become a pip option.
        command.arg("--").args(deps.iter().map(|dep| dep.trim()));
        let status = command
            .env_clear()
            .envs(allowed_env(&[PYTHON_ENV, PIP_ENV].concat(), &[
                "LC_", "PIP_",
            ]))
            .current_dir(temp_dir_path)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .map_err(|e| format!("Failed to install dependencies: {}", e))?;

        if status.success() {
            log::info!("Dependency installation success {}", deps.join(", "));
            Ok(())
        } else if only_binary {
            Err("Dependency installation failed (only wheels are allowed: 'python_udf_pip_only_binary' is enabled)".into())
        } else {
            Err("Dependency installation failed".into())
        }
    }

    pub fn archive_env(temp_dir_path: &Path) -> Result<PathBuf, String> {
        let archive_path = PY_VENV_ARCHIVE_DIR.join(format!("{}.zip", Uuid::now_v7()));
        let writer = File::create(&archive_path)
            .map_err(|e| format!("Failed to create python deps archive: {}", e))?;
        let mut zip = ZipWriter::new(writer);
        let options = SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Deflated)
            .unix_permissions(0o755);

        for entry in WalkDir::new(temp_dir_path).min_depth(1) {
            let entry = entry.map_err(|e| format!("Failed to scan python deps: {}", e))?;
            let path = entry.path();
            let rel_path = path
                .strip_prefix(temp_dir_path)
                .map_err(|e| format!("Failed to strip python deps prefix: {}", e))?;
            let rel_path = rel_path
                .to_str()
                .ok_or_else(|| "Python dependency path is not valid UTF-8".to_string())?;
            let rel_path = rel_path.replace('\\', "/");

            if entry.file_type().is_dir() {
                zip.add_directory(&rel_path, options)
                    .map_err(|e| format!("Failed to add directory to archive: {}", e))?;
                continue;
            }

            if entry.file_type().is_file() || entry.file_type().is_symlink() {
                zip.start_file(&rel_path, options)
                    .map_err(|e| format!("Failed to add file to archive: {}", e))?;
                let mut file = File::open(path)
                    .map_err(|e| format!("Failed to read file {:?}: {}", path, e))?;
                io::copy(&mut file, &mut zip)
                    .map_err(|e| format!("Failed to write archive entry {:?}: {}", path, e))?;
            }
        }

        zip.finish()
            .map_err(|e| format!("Failed to finalize python deps archive: {}", e))?;
        Ok(archive_path)
    }

    pub fn restore_env_into(archive_path: &Path, temp_dir_path: &Path) -> Result<(), String> {
        let reader = File::open(archive_path)
            .map_err(|e| format!("Failed to read python deps archive: {}", e))?;
        let mut archive =
            ZipArchive::new(reader).map_err(|e| format!("Failed to open archive: {}", e))?;
        archive
            .extract(temp_dir_path)
            .map_err(|e| format!("Failed to extract python deps: {}", e))?;
        Ok(())
    }

    pub fn create_venv(_python_version: &str) -> Result<TempDir, String> {
        TempDir::new()
    }

    pub fn detect_python_version() -> Result<String, String> {
        let output = Command::new("python")
            .arg("--version")
            .output()
            .map_err(|e| format!("Failed to detect python version: {}", e))?;

        if output.status.success() {
            let version = String::from_utf8_lossy(&output.stdout);
            let version = version
                .trim()
                .to_string()
                .replace("Python ", "")
                .split('.')
                .take(2)
                .collect::<Vec<_>>()
                .join(".");
            Ok(version)
        } else {
            Err("Failed to detect python version".into())
        }
    }

    // Cache handles remain alive during initialization/materialization even if
    // evicted from the LRU. Each environment has its own initialization lock.
    #[derive(Clone, Default)]
    pub(crate) struct PyVenvCacheEntry {
        env: Arc<Mutex<Option<PyVenvEnv>>>,
    }

    struct PyVenvEnv {
        temp_dir: WeakTempDir,
        archive_path: PathBuf,
    }

    #[derive(Clone, Eq, Hash, PartialEq)]
    pub(crate) struct StageImportFingerprint {
        pub(crate) stage_name: String,
        pub(crate) path: String,
        pub(crate) content_length: u64,
        pub(crate) etag: Option<String>,
    }

    #[derive(Eq, Hash, PartialEq)]
    pub(crate) struct PyVenvKeyEntry {
        pub(crate) dependencies: Vec<String>,
        pub(crate) stage_fingerprints: Vec<StageImportFingerprint>,
    }

    impl PyVenvKeyEntry {
        pub fn new(
            dependencies: &[String],
            stage_fingerprints: Vec<StageImportFingerprint>,
        ) -> Self {
            let mut deps = dependencies.to_vec();
            deps.sort();
            Self {
                dependencies: deps,
                stage_fingerprints,
            }
        }
    }

    impl MemSized for PyVenvKeyEntry {
        fn mem_bytes(&self) -> usize {
            self.dependencies
                .iter()
                .map(MemSized::mem_bytes)
                .sum::<usize>()
                + self
                    .stage_fingerprints
                    .iter()
                    .map(MemSized::mem_bytes)
                    .sum::<usize>()
        }
    }

    impl MemSized for StageImportFingerprint {
        fn mem_bytes(&self) -> usize {
            self.stage_name.mem_bytes()
                + self.path.mem_bytes()
                + std::mem::size_of::<u64>()
                + self.etag.mem_bytes()
        }
    }

    impl MemSized for PyVenvCacheEntry {
        fn mem_bytes(&self) -> usize {
            std::mem::size_of::<Mutex<Option<PyVenvEnv>>>()
        }
    }

    impl PyVenvCacheEntry {
        #[cfg(test)]
        pub fn new(temp_dir: TempDir, archive_path: PathBuf) -> Self {
            Self {
                env: Arc::new(Mutex::new(Some(PyVenvEnv {
                    temp_dir: temp_dir.downgrade(),
                    archive_path,
                }))),
            }
        }

        // Only immutable archives are shared with executable UDFs. Every
        // runtime receives an extracted private directory, never writable links.
        pub fn get_private(
            &self,
            init: impl FnOnce() -> databend_common_exception::Result<(TempDir, PathBuf)>,
        ) -> databend_common_exception::Result<TempDir> {
            let _cached = self.get_or_init(init)?;
            let env = self.env.lock();
            let dir = TempDir::new()?;
            restore_env_into(&env.as_ref().unwrap().archive_path, dir.path())?;
            Ok(dir)
        }

        pub fn get_or_init(
            &self,
            init: impl FnOnce() -> databend_common_exception::Result<(TempDir, PathBuf)>,
        ) -> databend_common_exception::Result<TempDir> {
            let mut env = self.env.lock();
            if let Some(env) = env.as_mut() {
                if let Some(existing) = env.temp_dir.upgrade() {
                    return Ok(existing);
                }

                // Hold the per-entry lock throughout restoration. Use a fresh path
                // so a concurrent final drop of the old TempDir cannot remove it.
                let temp_dir = TempDir::new()?;
                restore_env_into(&env.archive_path, temp_dir.path())?;
                env.temp_dir.replace(&temp_dir);
                return Ok(temp_dir);
            }

            // Leave a failed entry uninitialized so a later query can retry.
            let (temp_dir, archive_path) = init()?;
            *env = Some(PyVenvEnv {
                temp_dir: temp_dir.downgrade(),
                archive_path,
            });
            Ok(temp_dir)
        }
    }

    impl Drop for PyVenvEnv {
        fn drop(&mut self) {
            if let Err(e) = fs::remove_file(&self.archive_path)
                && !matches!(e.kind(), io::ErrorKind::NotFound)
            {
                log::warn!(
                    "Failed to remove python udf cache archive {:?}: {}",
                    self.archive_path,
                    e
                );
            }
        }
    }

    pub fn cache_entry(key: PyVenvKeyEntry) -> PyVenvCacheEntry {
        let mut cache = PY_VENV_CACHE.write();
        if let Some(entry) = cache.get(&key) {
            return entry.clone();
        }
        let entry = PyVenvCacheEntry::default();
        cache.insert(key, entry.clone());
        entry
    }

    pub static PY_VENV_CACHE: LazyLock<RwLock<LruCache<PyVenvKeyEntry, PyVenvCacheEntry>>> =
        LazyLock::new(|| RwLock::new(LruCache::with_items_capacity(64)));
}

#[cfg(test)]
mod tests {
    use arrow_array::Array;
    use arrow_array::Decimal64Array;
    use arrow_array::Decimal128Array;
    use arrow_array::LargeBinaryArray;
    use arrow_array::StringArray;
    use arrow_array::StringViewArray;
    use arrow_array::cast::AsArray;
    use arrow_array::types::Decimal64Type;
    use arrow_array::types::Decimal128Type;
    use arrow_schema::Field;
    use arrow_schema::Schema;
    use databend_common_expression::converts::arrow::ARROW_EXT_TYPE_BITMAP;
    use databend_common_expression::converts::arrow::ARROW_EXT_TYPE_GEOMETRY;

    use super::*;

    mod python_venv {
        include!("tests/python_venv.rs");
    }

    #[test]
    fn test_extract_deps_returns_error_for_malformed_toml() {
        let err = TransformUdfScript::extract_deps(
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

    #[test]
    fn test_wasm_compatible_record_batch_converts_utf8_view() {
        let field = Field::new("input", ArrowDataType::Utf8View, true)
            .with_metadata([("key".to_string(), "value".to_string())].into());
        let schema = Schema::new(vec![field])
            .with_metadata([("schema_key".to_string(), "schema_value".to_string())].into());
        let input = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(StringViewArray::from(
            vec![Some("{\"a\":1}"), None],
        ))])
        .unwrap();

        let output = wasm_compatible_record_batch(&input).unwrap();

        assert_eq!(output.schema().field(0).data_type(), &ArrowDataType::Utf8);
        assert_eq!(output.schema().field(0).metadata()["key"], "value");
        assert_eq!(output.schema().metadata()["schema_key"], "schema_value");
        let values = output.column(0).as_string::<i32>();
        assert_eq!(values.value(0), "{\"a\":1}");
        assert!(values.is_null(1));
    }

    #[test]
    fn test_wasm_compatible_record_batch_preserves_zero_column_row_count() {
        let input = RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &RecordBatchOptions::default().with_row_count(Some(5)),
        )
        .unwrap();

        let output = wasm_compatible_record_batch(&input).unwrap();

        assert_eq!(output.num_columns(), 0);
        assert_eq!(output.num_rows(), 5);
    }

    #[test]
    fn test_check_result_shape_requires_one_result_per_input_row() {
        let batch = |values: Vec<i64>| {
            let schema = Schema::new(vec![Field::new("result", ArrowDataType::Int64, true)]);
            RecordBatch::try_new(Arc::new(schema), vec![Arc::new(
                arrow_array::Int64Array::from(values),
            )])
            .unwrap()
        };
        let assert_rejected = |result: Result<()>| {
            let err = result.expect_err("result shape should be rejected");
            assert_eq!(err.code(), ErrorCode::U_D_F_DATA_ERROR, "{err}");
        };

        assert!(check_result_shape("f", &batch(vec![1, 2, 3]), 3).is_ok());
        // Fewer or more rows than the block the result column is added to.
        assert_rejected(check_result_shape("f", &batch(vec![1]), 3));
        assert_rejected(check_result_shape("f", &batch(vec![1, 2, 3, 4]), 3));

        let no_columns = RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &RecordBatchOptions::default().with_row_count(Some(3)),
        )
        .unwrap();
        assert_rejected(check_result_shape("f", &no_columns, 3));
    }

    #[test]
    fn test_wasm_declared_return_type_omits_implicit_nullable() {
        let data_type = DataType::Nullable(Box::new(DataType::Decimal(
            databend_common_expression::types::DecimalSize::new(28, 28).unwrap(),
        )));

        assert_eq!(wasm_declared_return_type(&data_type), "Decimal(28, 28)");
    }

    #[test]
    fn test_wasm_compatible_field_type_matrix() {
        let unchanged = [
            ArrowDataType::Null,
            ArrowDataType::Boolean,
            ArrowDataType::Int8,
            ArrowDataType::Int16,
            ArrowDataType::Int32,
            ArrowDataType::Int64,
            ArrowDataType::UInt8,
            ArrowDataType::UInt16,
            ArrowDataType::UInt32,
            ArrowDataType::UInt64,
            ArrowDataType::Float32,
            ArrowDataType::Float64,
            ArrowDataType::Date32,
            ArrowDataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
            ArrowDataType::Binary,
            ArrowDataType::LargeBinary,
            ArrowDataType::Utf8,
            ArrowDataType::LargeUtf8,
        ];
        for data_type in unchanged {
            let field = Field::new("value", data_type.clone(), true);
            assert_eq!(
                wasm_compatible_field(&field).unwrap().data_type(),
                &data_type
            );
        }

        let converted = [
            ArrowDataType::Utf8View,
            ArrowDataType::Decimal64(18, 2),
            ArrowDataType::Decimal128(28, 28),
        ];
        for data_type in converted {
            let field = Field::new("value", data_type.clone(), true);
            let field = wasm_compatible_field(&field).unwrap();
            assert_eq!(field.data_type(), &ArrowDataType::Utf8);
            if !matches!(data_type, ArrowDataType::Utf8View) {
                assert_eq!(field.metadata()[ARROW_UDF_EXTENSION_KEY], ARROW_UDF_DECIMAL);
            }
        }

        let decimal = Arc::new(Field::new(
            "decimal",
            ArrowDataType::Decimal128(28, 28),
            true,
        ));
        let string = Arc::new(Field::new("string", ArrowDataType::Utf8View, true));
        let nested = Field::new(
            "nested",
            ArrowDataType::Struct(Fields::from(vec![
                Field::new("array", ArrowDataType::LargeList(string.clone()), true),
                decimal.as_ref().clone(),
            ])),
            true,
        );
        let nested = wasm_compatible_field(&nested).unwrap();
        let ArrowDataType::Struct(fields) = nested.data_type() else {
            panic!("expected struct");
        };
        let ArrowDataType::List(item) = fields[0].data_type() else {
            panic!("expected list");
        };
        assert_eq!(item.data_type(), &ArrowDataType::Utf8);
        assert_eq!(fields[1].data_type(), &ArrowDataType::Utf8);
        assert_eq!(
            fields[1].metadata()[ARROW_UDF_EXTENSION_KEY],
            ARROW_UDF_DECIMAL
        );

        for data_type in [
            ArrowDataType::Decimal128(28, -1),
            ArrowDataType::Decimal128(29, 0),
            ArrowDataType::Decimal128(38, 10),
            ArrowDataType::Decimal256(76, 30),
        ] {
            let err = wasm_compatible_field(&Field::new("wide", data_type, true)).unwrap_err();
            assert!(err.message().contains("rust_decimal"));
            assert!(err.message().contains(&format!(
                "precision up to {ARROW_UDF_DECIMAL_MAX_PRECISION}"
            )));
            assert!(err.message().contains(&format!(
                "scale between 0 and {ARROW_UDF_DECIMAL_MAX_SCALE}"
            )));
        }

        let nested_wide_decimal = Field::new(
            "nested",
            ArrowDataType::LargeList(Arc::new(Field::new_list_field(
                ArrowDataType::Struct(Fields::from(vec![Field::new(
                    "wide",
                    ArrowDataType::Decimal256(76, 30),
                    true,
                )])),
                true,
            ))),
            true,
        );
        let err = wasm_compatible_field(&nested_wide_decimal).unwrap_err();
        assert!(err.message().contains("Decimal256(76, 30)"));

        for extension in [ARROW_EXT_TYPE_INTERVAL, ARROW_EXT_TYPE_TIMESTAMP_TIMEZONE] {
            let field = Field::new("unsupported", ArrowDataType::Decimal128(38, 0), true)
                .with_metadata([(EXTENSION_KEY.to_string(), extension.to_string())].into());
            let err = wasm_compatible_field(&field).unwrap_err();
            assert!(err.message().contains(extension));
            assert!(err.message().contains("is not supported"));
            assert!(!err.message().contains("rust_decimal"));
        }
    }

    #[test]
    fn test_restore_wasm_decimal_result_is_strict_and_rounds_half_up() {
        let overflowing = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "result",
                ArrowDataType::Utf8,
                true,
            )])),
            vec![Arc::new(StringArray::from(vec![Some("1.5")]))],
        )
        .unwrap();
        let err = restore_wasm_result_batch(
            overflowing,
            &Field::new("result", ArrowDataType::Decimal128(28, 28), true),
            "wasm_decimal_overflow",
            "Decimal(28, 28)",
        )
        .unwrap_err();
        assert_eq!(err.code(), 1810);
        assert!(err.display_text().contains("wasm_decimal_overflow"));
        assert!(err.display_text().contains("Decimal(28, 28)"));
        assert!(err.display_text().contains("invalid or out of range"));
        assert!(!err.display_text().contains("Decimal128"));
        assert!(err.detail().contains("1.5"));

        let invalid = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "result",
                ArrowDataType::Utf8,
                true,
            )])),
            vec![Arc::new(StringArray::from(vec![Some("not-a-decimal")]))],
        )
        .unwrap();
        let err = restore_wasm_result_batch(
            invalid,
            &Field::new("result", ArrowDataType::Decimal128(10, 2), true),
            "wasm_bad_decimal",
            "Decimal(10, 2)",
        )
        .unwrap_err();
        assert_eq!(err.code(), 1810);
        assert!(err.display_text().contains("wasm_bad_decimal"));
        assert!(err.display_text().contains("Decimal(10, 2)"));
        assert!(err.display_text().contains("invalid or out of range"));
        assert!(!err.display_text().contains("Decimal128"));
        assert!(err.detail().contains("not-a-decimal"));
        assert!(err.detail().contains("Decimal128(38, 10)"));

        let valid = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "result",
                ArrowDataType::Utf8,
                true,
            )])),
            vec![Arc::new(StringArray::from(vec![
                Some("1.005"),
                Some("1.004"),
                None,
            ]))],
        )
        .unwrap();
        let restored = restore_wasm_result_batch(
            valid,
            &Field::new("result", ArrowDataType::Decimal128(10, 2), true),
            "wasm_decimal_round",
            "Decimal(10, 2)",
        )
        .unwrap();
        let values = restored.column(0).as_primitive::<Decimal128Type>();
        assert_eq!(values.value(0), 101);
        assert_eq!(values.value(1), 100);
        assert!(values.is_null(2));
    }

    #[test]
    fn test_restore_wasm_result_preserves_databend_extension_metadata() {
        for extension in [
            ARROW_EXT_TYPE_VARIANT,
            ARROW_EXT_TYPE_BITMAP,
            ARROW_EXT_TYPE_GEOMETRY,
        ] {
            let wasm_result = RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new(
                    "result",
                    ArrowDataType::LargeBinary,
                    true,
                )])),
                vec![Arc::new(LargeBinaryArray::from(vec![
                    Some(b"value".as_slice()),
                    None,
                ]))],
            )
            .unwrap();
            let return_field = Field::new("declared", ArrowDataType::LargeBinary, true)
                .with_metadata([(EXTENSION_KEY.to_string(), extension.to_string())].into());

            let restored =
                restore_wasm_result_batch(wasm_result, &return_field, "wasm_extension", extension)
                    .unwrap();
            assert_eq!(restored.schema().field(0).name(), "result");
            assert_eq!(
                restored.schema().field(0).metadata()[EXTENSION_KEY],
                extension
            );
            assert_eq!(restored.column(0).data_type(), &ArrowDataType::LargeBinary);
            assert!(restored.column(0).is_null(1));
        }
    }

    #[test]
    fn test_validate_python_requirement() {
        for accepted in [
            "numpy",
            "numpy==1.26.4",
            " pandas>=2,<3 ",
            "requests[socks]>=2.0",
            "requests [socks, security] ~= 2.31",
            "scikit-learn!=1.4.0",
            "Foo.Bar_baz-1==1.0.post1+local",
        ] {
            venv::validate_requirement(accepted)
                .unwrap_or_else(|err| panic!("{accepted:?} must be accepted: {err}"));
        }
        for rejected in [
            "",
            "   ",
            "--index-url=http://127.0.0.1/simple",
            "-r/etc/passwd",
            "-e.",
            "pkg==1.0 --index-url http://127.0.0.1/simple",
            "pkg[--pre]",
            "pkg @ https://example.com/pkg.whl",
            "pkg@https://example.com/pkg.whl",
            "git+https://example.com/repo.git",
            "https://example.com/pkg.whl",
            "file:///etc/passwd",
            "./local_dir",
            "/etc/passwd",
            "..\\pkg",
            "pkg; os_name == 'posix'",
            "pkg[extra",
            "pkg-",
            "pkg 1.0",
            "pkg==1.0\nother",
        ] {
            assert!(
                venv::validate_requirement(rejected).is_err(),
                "{rejected:?} must be rejected"
            );
        }
        assert!(venv::validate_requirement(&"a".repeat(257)).is_err());
    }

    #[test]
    fn test_wasm_decimal_arrays_round_trip() {
        let fields = vec![
            Field::new("decimal64", ArrowDataType::Decimal64(18, 2), true),
            Field::new("decimal128", ArrowDataType::Decimal128(28, 28), true),
        ];
        let input = RecordBatch::try_new(Arc::new(Schema::new(fields.clone())), vec![
            Arc::new(
                Decimal64Array::from(vec![Some(12345), Some(-1), None])
                    .with_precision_and_scale(18, 2)
                    .unwrap(),
            ),
            Arc::new(
                Decimal128Array::from(vec![Some(1234567890123456789012345678), Some(-1), None])
                    .with_precision_and_scale(28, 28)
                    .unwrap(),
            ),
        ])
        .unwrap();

        let wasm_batch = wasm_compatible_record_batch(&input).unwrap();
        for field in wasm_batch.schema().fields() {
            assert_eq!(field.data_type(), &ArrowDataType::Utf8);
            assert_eq!(field.metadata()[ARROW_UDF_EXTENSION_KEY], ARROW_UDF_DECIMAL);
        }
        assert_eq!(wasm_batch.column(0).as_string::<i32>().value(0), "123.45");
        assert_eq!(
            wasm_batch.column(1).as_string::<i32>().value(0),
            "0.1234567890123456789012345678"
        );

        for (index, return_field) in fields.iter().enumerate() {
            let wasm_result = RecordBatch::try_new(
                Arc::new(Schema::new(vec![wasm_batch.schema().field(index).clone()])),
                vec![wasm_batch.column(index).clone()],
            )
            .unwrap();
            let restored =
                restore_wasm_result_batch(wasm_result, return_field, "wasm_decimal", "Decimal")
                    .unwrap();
            assert_eq!(
                restored.schema().field(0).data_type(),
                return_field.data_type()
            );
            assert!(restored.column(0).is_null(2));
            match index {
                0 => assert_eq!(
                    restored.column(0).as_primitive::<Decimal64Type>().values(),
                    input.column(0).as_primitive::<Decimal64Type>().values()
                ),
                1 => assert_eq!(
                    restored.column(0).as_primitive::<Decimal128Type>().values(),
                    input.column(1).as_primitive::<Decimal128Type>().values()
                ),
                _ => unreachable!(),
            }
        }
    }
}
