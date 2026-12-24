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
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use databend_common_base::runtime::CatchUnwindFuture;
use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_base::runtime::Runtime;
use databend_common_base::runtime::execute_futures_in_parallel;
use databend_common_catalog::table_context::TableContext;
use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_exception::ResultExt;
use databend_common_expression::BlockEntry;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::Scalar;
use databend_common_expression::Value;
use databend_common_expression::types::AccessType;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::BinaryType;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::Buffer;
use databend_common_expression::types::DataType;
use databend_common_expression::types::Int64Type;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::StringColumn;
use databend_common_expression::types::StringType;
use databend_common_meta_app::principal::StageInfo;
use databend_common_meta_app::principal::StageType;
use databend_common_sql::binder::parse_stage_location;
use databend_common_sql::binder::parse_stage_name;
use databend_common_sql::binder::validate_stage_path_traversal_policy;
use databend_common_storage::StagePresignOp;
use databend_common_storage::init_stage_operator;
use databend_common_storage::is_history_log_stage;
use databend_common_storage::presign_stage_object;
use databend_common_storage::resolve_presign_expire;
use databend_common_users::GrantObjectVisibilityChecker;
use databend_common_users::Object;
use databend_common_users::UserApiProvider;
use opendal::Operator;
use tokio::sync::OnceCell;

use crate::sessions::QueryContext;
use crate::sessions::TableContextAuthorization;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTableAccess;
use crate::sql::plans::StageFileFunctionArgument;

/// Shared per-transform state for stage-backed async functions
/// (`read_file` and `get_presigned_url`).
pub struct StageFileAsyncContext {
    thread_num: usize,
    permit_num: usize,
    query_runtime: Option<Arc<GlobalQueryRuntime>>,
    visibility_checker: OnceCell<Arc<GrantObjectVisibilityChecker>>,
    stage_infos: HashMap<String, StageInfo>,
    stage_operators: HashMap<String, Operator>,
}

enum StringArg {
    Scalar(String),
    Column {
        col: StringColumn,
        validity: Option<Bitmap>,
    },
}

impl StringArg {
    fn from_value(value: &Value<AnyType>, err_msg: &str) -> Result<Option<Self>> {
        match value {
            Value::Scalar(Scalar::Null) => Ok(None),
            Value::Scalar(Scalar::String(s)) => Ok(Some(Self::Scalar(s.clone()))),
            Value::Scalar(_) => Err(ErrorCode::BadArguments(err_msg)),
            Value::Column(column) => {
                let (is_all_null, validity) = column.validity();
                if is_all_null {
                    return Ok(None);
                }
                let col = StringType::try_downcast_column(&column.remove_nullable())?;
                Ok(Some(Self::Column {
                    col,
                    validity: validity.cloned(),
                }))
            }
        }
    }

    fn get(&self, row: usize) -> Option<&str> {
        match self {
            Self::Scalar(s) => Some(s.as_str()),
            Self::Column { col, validity } => {
                if validity.as_ref().is_some_and(|v| !v.get_bit(row)) {
                    None
                } else {
                    StringType::index_column(col, row)
                }
            }
        }
    }
}

enum ExpireArg {
    Default,
    Scalar(i64),
    Column {
        col: Buffer<i64>,
        validity: Option<Bitmap>,
    },
}

impl ExpireArg {
    fn from_opt_value(value: Option<&Value<AnyType>>) -> Result<Option<Self>> {
        let Some(value) = value else {
            return Ok(Some(Self::Default));
        };
        match value {
            Value::Scalar(Scalar::Null) => Ok(None),
            Value::Scalar(Scalar::Number(NumberScalar::Int64(secs))) => {
                Ok(Some(Self::Scalar(*secs)))
            }
            Value::Scalar(_) => Err(ErrorCode::BadArguments(
                "Bug: get_presigned_url expiration argument must be an integer",
            )),
            Value::Column(column) => {
                let (is_all_null, validity) = column.validity();
                if is_all_null {
                    return Ok(None);
                }
                let col = Int64Type::try_downcast_column(&column.remove_nullable())?;
                Ok(Some(Self::Column {
                    col,
                    validity: validity.cloned(),
                }))
            }
        }
    }

    /// Returns `None` when the row is SQL NULL; `Some(None)` when the argument
    /// was omitted (use default expiration); `Some(Some(secs))` otherwise.
    fn get(&self, row: usize) -> Option<Option<i64>> {
        match self {
            Self::Default => Some(None),
            Self::Scalar(secs) => Some(Some(*secs)),
            Self::Column { col, validity } => {
                if validity.as_ref().is_some_and(|v| !v.get_bit(row)) {
                    None
                } else {
                    Some(Some(col[row]))
                }
            }
        }
    }
}

impl StageFileAsyncContext {
    pub(crate) fn try_new(ctx: &QueryContext) -> Result<Self> {
        let settings = ctx.get_settings();
        let permit_num = 2.max(
            settings.get_max_storage_io_requests()? as usize / settings.get_max_threads()? as usize,
        );
        Ok(Self {
            thread_num: 2,
            permit_num,
            query_runtime: GlobalQueryRuntime::try_instance(),
            visibility_checker: OnceCell::new(),
            stage_infos: HashMap::new(),
            stage_operators: HashMap::new(),
        })
    }

    fn apply_credential_chain(stage_info: &mut StageInfo) {
        if is_history_log_stage(stage_info) {
            stage_info.allow_credential_chain = true;
        }
    }

    fn cache_stage_info(&mut self, stage_name: &str, mut stage_info: StageInfo) {
        if self.stage_infos.contains_key(stage_name) {
            return;
        }
        Self::apply_credential_chain(&mut stage_info);
        self.stage_infos.insert(stage_name.to_string(), stage_info);
    }

    async fn visibility_checker(
        &self,
        ctx: &QueryContext,
    ) -> Result<&GrantObjectVisibilityChecker> {
        self.visibility_checker
            .get_or_try_init(|| ctx.get_visibility_checker(false, Object::Stage))
            .await
            .map(Arc::as_ref)
    }

    fn operator_for_stage(&mut self, stage_info: &StageInfo) -> Result<Operator> {
        let key = if stage_info.stage_type == StageType::User {
            "~".to_string()
        } else {
            stage_info.stage_name.clone()
        };
        if let Some(operator) = self.stage_operators.get(&key) {
            return Ok(operator.clone());
        }

        let operator = init_stage_operator(stage_info)?;
        self.stage_operators.insert(key, operator.clone());
        Ok(operator)
    }

    fn normalize_relative_path(func_name: &str, path: &str) -> Result<String> {
        let path = path.trim_start_matches('/');
        let path = if path.is_empty() { "/" } else { path };
        if path == "/" || path.ends_with('/') {
            return Err(ErrorCode::BadArguments(format!(
                "{func_name} location must be a file, but got {path}"
            )));
        }
        Self::validate_path_traversal(path)?;
        Ok(path.to_string())
    }

    fn parse_stage_location_file(func_name: &str, location: &str) -> Result<(String, String)> {
        if !location.starts_with('@') {
            return Err(ErrorCode::BadArguments(format!(
                "stage path must start with @, but got {location}"
            )));
        }
        let (stage_name, path) = parse_stage_location(&location[1..])?;
        if path == "/" || path.ends_with('/') {
            return Err(ErrorCode::BadArguments(format!(
                "{func_name} location must be a file, but got {location}"
            )));
        }
        Self::validate_path_traversal(&path)?;
        Ok((stage_name, path))
    }

    fn validate_path_traversal(path: &str) -> Result<()> {
        let policy = GlobalConfig::instance().storage.stage_path_traversal_policy;
        validate_stage_path_traversal_policy(policy, path, false)
    }

    pub(crate) fn ensure_presign_download_enabled() -> Result<()> {
        Self::resolve_download_expire(None)?;
        Ok(())
    }

    fn resolve_download_expire(requested_secs: Option<i64>) -> Result<Duration> {
        let requested = match requested_secs {
            Some(secs) if secs <= 0 => {
                return Err(ErrorCode::BadArguments(format!(
                    "get_presigned_url expiration time must be positive, got {secs}"
                )));
            }
            Some(secs) => Some(Duration::from_secs(secs as u64)),
            None => None,
        };
        let policy = &GlobalConfig::instance().query.common.presign_download;
        resolve_presign_expire(
            policy.enabled,
            policy.max_expire_secs,
            "Download",
            requested,
        )
    }

    async fn stage_info_for(&mut self, ctx: &QueryContext, stage_name: &str) -> Result<StageInfo> {
        if let Some(stage_info) = self.stage_infos.get(stage_name) {
            return Ok(stage_info.clone());
        }

        let mut stage_info = if stage_name == "~" {
            StageInfo::new_user_stage(&ctx.get_current_user()?.name)
        } else {
            UserApiProvider::instance()
                .get_stage(&ctx.get_tenant(), stage_name)
                .await?
        };

        Self::apply_credential_chain(&mut stage_info);

        if ctx.should_check_stage_privilege(&stage_info.stage_name)? {
            let visibility_checker = self.visibility_checker(ctx).await?;
            if !(stage_info.is_temporary
                || visibility_checker.check_stage_read_visibility(&stage_info.stage_name)
                || stage_info.stage_type == StageType::User
                    && stage_info.stage_name == ctx.get_current_user()?.name)
            {
                return Err(ErrorCode::PermissionDenied(format!(
                    "Permission denied: privilege READ is required on stage {} for user {}",
                    stage_info.stage_name,
                    ctx.get_current_user()?.identity().display(),
                )));
            }
        }

        self.stage_infos
            .insert(stage_name.to_string(), stage_info.clone());
        Ok(stage_info)
    }

    async fn resolve_stage_and_operator(
        &mut self,
        ctx: &QueryContext,
        stage_name: &str,
    ) -> Result<(StageInfo, Operator)> {
        let stage_info = self.stage_info_for(ctx, stage_name).await?;
        let operator = self.operator_for_stage(&stage_info)?;
        Ok((stage_info, operator))
    }

    async fn read_files_in_parallel<K>(
        &self,
        mut tasks_info: Vec<(K, Operator, String)>,
    ) -> Result<HashMap<K, Vec<u8>>>
    where
        K: Eq + std::hash::Hash + Send + 'static,
    {
        if tasks_info.is_empty() {
            return Ok(HashMap::new());
        }
        if tasks_info.len() == 1 {
            let (key, operator, path) = tasks_info.pop().unwrap();
            let buffer = operator.read(&path).await?;
            return Ok(HashMap::from([(key, buffer.to_bytes().to_vec())]));
        }
        let tasks = tasks_info
            .into_iter()
            .map(|(key, operator, path)| async move {
                let buffer = operator.read(&path).await?;
                Ok::<(K, Vec<u8>), ErrorCode>((key, buffer.to_bytes().to_vec()))
            });
        let results = execute_futures_in_parallel(
            tasks,
            self.thread_num,
            self.permit_num,
            "read-file-worker".to_string(),
        )
        .await?
        .into_iter()
        .collect::<Result<Vec<_>>>()?;
        Ok(results.into_iter().collect())
    }

    fn prepare_stage_args(
        &mut self,
        func_name: &str,
        data_block: &DataBlock,
        arg_indices: &[usize],
        data_type: &DataType,
        stage_arg: &StageFileFunctionArgument,
    ) -> Result<(Vec<Value<AnyType>>, bool)> {
        if let (Some(stage_name), Some(stage_info)) = (&stage_arg.stage_name, &stage_arg.stage_info)
            && !self.stage_infos.contains_key(stage_name)
        {
            self.cache_stage_info(stage_name, stage_info.as_ref().clone());
        }
        let allow_nullable = data_type.is_nullable_or_null();
        let entries = arg_indices
            .iter()
            .map(|i| data_block.get_by_offset(*i).clone())
            .collect::<Vec<_>>();
        let is_nullable = entries.iter().any(|b| b.data_type().is_nullable_or_null());
        let values = entries.into_iter().map(|e| e.value()).collect::<Vec<_>>();
        if !allow_nullable && is_nullable {
            return Err(ErrorCode::BadArguments(format!(
                "Bug: {func_name} args should not be null"
            )));
        }
        Ok((values, allow_nullable))
    }

    #[async_backtrace::framed]
    pub async fn transform_read_file(
        &mut self,
        ctx: Arc<QueryContext>,
        data_block: &mut DataBlock,
        arg_indices: &[usize],
        data_type: &DataType,
        stage_arg: &StageFileFunctionArgument,
    ) -> Result<()> {
        if data_block.is_empty() {
            let col = ColumnBuilder::repeat_default(data_type, 0).build();
            data_block.add_entry(BlockEntry::Column(col));
            return Ok(());
        }
        let (values, allow_nullable) =
            self.prepare_stage_args("read_file", data_block, arg_indices, data_type, stage_arg)?;
        let output = self
            .eval_read_file(
                ctx.as_ref(),
                &values,
                data_block.num_rows(),
                allow_nullable,
                stage_arg,
            )
            .await?;
        let entry = BlockEntry::new(output, || (data_type.clone(), data_block.num_rows()));
        data_block.add_entry(entry);
        Ok(())
    }

    async fn eval_read_file(
        &mut self,
        ctx: &QueryContext,
        values: &[Value<AnyType>],
        num_rows: usize,
        allow_nullable: bool,
        stage_arg: &StageFileFunctionArgument,
    ) -> Result<Value<AnyType>> {
        if values.iter().any(|v| v.is_scalar_null()) {
            return Ok(Value::Scalar(Scalar::Null));
        }

        let err_msg = "Bug: read_file args must be a string";
        let all_scalar = values.iter().all(|v| matches!(v, Value::Scalar(_)));

        match values {
            [location_val] if all_scalar => {
                let Some(StringArg::Scalar(location)) =
                    StringArg::from_value(location_val, err_msg)?
                else {
                    return Ok(Value::Scalar(Scalar::Null));
                };
                let (stage_name, path) = Self::parse_stage_location_file("read_file", &location)?;
                let (_, operator) = self.resolve_stage_and_operator(ctx, &stage_name).await?;
                let buffer = operator.read(&path).await?;
                Ok(Value::Scalar(Scalar::Binary(buffer.to_bytes().to_vec())))
            }
            [stage_val, path_val] if all_scalar => {
                let (Some(StringArg::Scalar(stage)), Some(StringArg::Scalar(path))) = (
                    StringArg::from_value(stage_val, err_msg)?,
                    StringArg::from_value(path_val, err_msg)?,
                ) else {
                    return Ok(Value::Scalar(Scalar::Null));
                };
                let stage_name = match &stage_arg.stage_name {
                    Some(name) => name.clone(),
                    None => parse_stage_name(&stage)?,
                };
                let path = Self::normalize_relative_path("read_file", &path)?;
                let (_, operator) = self.resolve_stage_and_operator(ctx, &stage_name).await?;
                let buffer = operator.read(&path).await?;
                Ok(Value::Scalar(Scalar::Binary(buffer.to_bytes().to_vec())))
            }
            [location_val] => {
                let Some(location_arg) = StringArg::from_value(location_val, err_msg)? else {
                    return Ok(Value::Scalar(Scalar::Null));
                };
                let mut row_keys = Vec::with_capacity(num_rows);
                let mut unique_keys = HashSet::new();
                for row in 0..num_rows {
                    let Some(location) = location_arg.get(row) else {
                        row_keys.push(None);
                        continue;
                    };
                    let key = Self::parse_stage_location_file("read_file", location)?;
                    unique_keys.insert(key.clone());
                    row_keys.push(Some(key));
                }
                let mut tasks_info = Vec::with_capacity(unique_keys.len());
                for (stage_name, path) in unique_keys {
                    let (_, operator) = self.resolve_stage_and_operator(ctx, &stage_name).await?;
                    tasks_info.push(((stage_name, path.clone()), operator, path));
                }
                let cache = self.read_files_in_parallel(tasks_info).await?;
                build_binary_output(row_keys, &cache, allow_nullable)
            }
            [stage_val, path_val] => {
                let (Some(stage_input), Some(path_input)) = (
                    StringArg::from_value(stage_val, err_msg)?,
                    StringArg::from_value(path_val, err_msg)?,
                ) else {
                    return Ok(Value::Scalar(Scalar::Null));
                };
                let stage_is_scalar = matches!(stage_input, StringArg::Scalar(_));
                let mut row_keys = Vec::with_capacity(num_rows);
                let mut unique_keys = HashSet::new();
                for row in 0..num_rows {
                    let (Some(stage), Some(path)) = (stage_input.get(row), path_input.get(row))
                    else {
                        row_keys.push(None);
                        continue;
                    };
                    let stage_name = if stage_is_scalar {
                        match &stage_arg.stage_name {
                            Some(name) => name.clone(),
                            None => parse_stage_name(stage)?,
                        }
                    } else {
                        parse_stage_name(stage)?
                    };
                    let normalized = Self::normalize_relative_path("read_file", path)?;
                    let key = (stage_name, normalized);
                    unique_keys.insert(key.clone());
                    row_keys.push(Some(key));
                }
                let mut tasks_info = Vec::with_capacity(unique_keys.len());
                for (stage_name, path) in unique_keys {
                    let (_, operator) = self.resolve_stage_and_operator(ctx, &stage_name).await?;
                    tasks_info.push(((stage_name, path.clone()), operator, path));
                }
                let cache = self.read_files_in_parallel(tasks_info).await?;
                build_binary_output(row_keys, &cache, allow_nullable)
            }
            _ => Err(ErrorCode::Internal(
                "read_file expects one or two arguments".to_string(),
            )),
        }
    }

    #[async_backtrace::framed]
    pub async fn transform_get_presigned_url(
        &mut self,
        ctx: Arc<QueryContext>,
        data_block: &mut DataBlock,
        arg_indices: &[usize],
        data_type: &DataType,
        stage_arg: &StageFileFunctionArgument,
    ) -> Result<()> {
        // Fail fast when download presigning is disabled by server policy.
        Self::ensure_presign_download_enabled()?;

        if data_block.is_empty() {
            let col = ColumnBuilder::repeat_default(data_type, 0).build();
            data_block.add_entry(BlockEntry::Column(col));
            return Ok(());
        }
        let (values, allow_nullable) = self.prepare_stage_args(
            "get_presigned_url",
            data_block,
            arg_indices,
            data_type,
            stage_arg,
        )?;
        let output = self
            .eval_get_presigned_url(
                ctx.as_ref(),
                &values,
                data_block.num_rows(),
                allow_nullable,
                stage_arg,
            )
            .await?;
        let entry = BlockEntry::new(output, || (data_type.clone(), data_block.num_rows()));
        data_block.add_entry(entry);
        Ok(())
    }

    async fn eval_get_presigned_url(
        &mut self,
        ctx: &QueryContext,
        values: &[Value<AnyType>],
        num_rows: usize,
        allow_nullable: bool,
        stage_arg: &StageFileFunctionArgument,
    ) -> Result<Value<AnyType>> {
        if values.len() != 2 && values.len() != 3 {
            return Err(ErrorCode::Internal(
                "get_presigned_url expects two or three arguments".to_string(),
            ));
        }
        if values.iter().any(|v| v.is_scalar_null()) {
            return Ok(Value::Scalar(Scalar::Null));
        }

        let err_msg = "Bug: get_presigned_url stage and path args must be strings";
        let (Some(stage_input), Some(path_input), Some(expire_input)) = (
            StringArg::from_value(&values[0], err_msg)?,
            StringArg::from_value(&values[1], err_msg)?,
            ExpireArg::from_opt_value(values.get(2))?,
        ) else {
            return Ok(Value::Scalar(Scalar::Null));
        };

        let all_scalar = values.iter().all(|v| matches!(v, Value::Scalar(_)));
        if all_scalar {
            let stage = stage_input.get(0).unwrap();
            let path = path_input.get(0).unwrap();
            let expire_secs = expire_input.get(0).unwrap();
            let stage_name = match &stage_arg.stage_name {
                Some(name) => name.clone(),
                None => parse_stage_name(stage)?,
            };
            let normalized = Self::normalize_relative_path("get_presigned_url", path)?;
            let expire = Self::resolve_download_expire(expire_secs)?;
            let (stage_info, operator) = self.resolve_stage_and_operator(ctx, &stage_name).await?;
            let url =
                run_on_query_runtime(self.query_runtime.as_ref(), "presign-url", async move {
                    let req = presign_stage_object(
                        &stage_info,
                        &operator,
                        &normalized,
                        StagePresignOp::Download,
                        expire,
                    )
                    .await?;
                    Ok(req.uri().to_string())
                })
                .await?;
            return Ok(Value::Scalar(Scalar::String(url)));
        }

        let bound_stage_name = stage_arg.stage_name.clone();
        let (row_keys, unique_keys, unique_stages) = run_on_query_runtime(
            self.query_runtime.as_ref(),
            "presign-url-prepare",
            async move {
                let stage_is_scalar = matches!(stage_input, StringArg::Scalar(_));
                let mut row_keys = Vec::with_capacity(num_rows);
                let mut unique_keys = HashSet::new();
                let mut unique_stages = HashSet::new();
                for row in 0..num_rows {
                    let (Some(stage), Some(path), Some(expire_secs)) = (
                        stage_input.get(row),
                        path_input.get(row),
                        expire_input.get(row),
                    ) else {
                        row_keys.push(None);
                        continue;
                    };
                    let stage_name = if stage_is_scalar {
                        match &bound_stage_name {
                            Some(name) => name.clone(),
                            None => parse_stage_name(stage)?,
                        }
                    } else {
                        parse_stage_name(stage)?
                    };
                    let normalized =
                        StageFileAsyncContext::normalize_relative_path("get_presigned_url", path)?;
                    let expire = StageFileAsyncContext::resolve_download_expire(expire_secs)?;
                    unique_stages.insert(stage_name.clone());
                    let key = (stage_name, normalized, expire);
                    unique_keys.insert(key.clone());
                    row_keys.push(Some(key));
                }
                Ok((row_keys, unique_keys, unique_stages))
            },
        )
        .await?;

        let mut stages = HashMap::with_capacity(unique_stages.len());
        for stage_name in unique_stages {
            let resolved = self.resolve_stage_and_operator(ctx, &stage_name).await?;
            stages.insert(stage_name, resolved);
        }

        run_on_query_runtime(
            self.query_runtime.as_ref(),
            "presign-url-batch",
            async move {
                let mut cache = HashMap::with_capacity(unique_keys.len());
                for (stage_name, path, expire) in unique_keys {
                    let (stage_info, operator) = stages.get(&stage_name).ok_or_else(|| {
                        ErrorCode::Internal(format!(
                            "get_presigned_url missing stage info for {stage_name}"
                        ))
                    })?;
                    let req = presign_stage_object(
                        stage_info,
                        operator,
                        &path,
                        StagePresignOp::Download,
                        expire,
                    )
                    .await?;
                    cache.insert((stage_name, path, expire), req.uri().to_string());
                }
                build_string_output(row_keys, &cache, allow_nullable)
            },
        )
        .await
    }
}

async fn run_on_query_runtime<F, T>(
    query_runtime: Option<&Arc<GlobalQueryRuntime>>,
    task_name: &'static str,
    fut: F,
) -> Result<T>
where
    F: std::future::Future<Output = Result<T>> + Send + 'static,
    T: Send + 'static,
{
    let Some(rt) = query_runtime
        .cloned()
        .or_else(GlobalQueryRuntime::try_instance)
    else {
        return fut.await;
    };
    let handle = rt
        .runtime()
        .spawn_named(CatchUnwindFuture::create(fut), task_name.to_string());
    Runtime::try_join_all([handle])
        .await
        .map_err(|err| ErrorCode::Internal(format!("{task_name} task failed: {err}")))?
        .pop()
        .unwrap()
        .with_context(|| format!("{task_name} task panicked"))
        .flatten()
}

fn build_binary_output<K>(
    rows: Vec<Option<K>>,
    cache: &HashMap<K, Vec<u8>>,
    result_is_nullable: bool,
) -> Result<Value<AnyType>>
where
    K: Eq + std::hash::Hash + std::fmt::Debug,
{
    let mut output = Vec::with_capacity(rows.len());
    for key in rows {
        let Some(key) = key else {
            output.push(None);
            continue;
        };
        let bytes = cache
            .get(&key)
            .ok_or_else(|| {
                ErrorCode::Internal(format!("read_file missing cached value for {:?}", key))
            })?
            .clone();
        output.push(Some(bytes));
    }
    finalize_nullable_column(
        Value::Column(BinaryType::from_opt_data(output)),
        result_is_nullable,
        "read_file",
    )
}

fn build_string_output<K>(
    rows: Vec<Option<K>>,
    cache: &HashMap<K, String>,
    result_is_nullable: bool,
) -> Result<Value<AnyType>>
where
    K: Eq + std::hash::Hash + std::fmt::Debug,
{
    let mut output = Vec::with_capacity(rows.len());
    for key in rows {
        let Some(key) = key else {
            output.push(None);
            continue;
        };
        let url = cache
            .get(&key)
            .ok_or_else(|| {
                ErrorCode::Internal(format!(
                    "get_presigned_url missing cached value for {:?}",
                    key
                ))
            })?
            .clone();
        output.push(Some(url));
    }
    finalize_nullable_column(
        Value::Column(StringType::from_opt_data(output)),
        result_is_nullable,
        "get_presigned_url",
    )
}

fn finalize_nullable_column(
    result: Value<AnyType>,
    result_is_nullable: bool,
    func_name: &str,
) -> Result<Value<AnyType>> {
    if result_is_nullable {
        Ok(result)
    } else {
        let (result, has_null) = result.remove_nullable();
        if has_null {
            Err(ErrorCode::Internal(format!("Bug: {func_name} got null")))
        } else {
            Ok(result)
        }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_base::base::GlobalInstance;
    use databend_common_base::runtime::GlobalIORuntime;

    use super::*;

    struct DropTestingGuard(String);

    impl Drop for DropTestingGuard {
        fn drop(&mut self) {
            #[cfg(debug_assertions)]
            GlobalInstance::drop_testing(&self.0);
        }
    }

    #[test]
    fn test_run_on_query_runtime_offloads_from_io_runtime() -> Result<()> {
        let thread_name = std::thread::current()
            .name()
            .unwrap_or("presign-runtime-test")
            .to_string();
        #[cfg(debug_assertions)]
        GlobalInstance::init_testing(&thread_name);
        #[cfg(not(debug_assertions))]
        GlobalInstance::init_production();
        let _guard = DropTestingGuard(thread_name);

        if GlobalInstance::try_get::<Arc<Runtime>>().is_none() {
            GlobalIORuntime::init(2)?;
        }
        if GlobalQueryRuntime::try_instance().is_none() {
            GlobalQueryRuntime::init(2)?;
        }

        let io_rt = GlobalIORuntime::instance();
        let query_rt = GlobalQueryRuntime::try_instance();
        let value = io_rt.block_on(async {
            io_rt
                .spawn(async move {
                    run_on_query_runtime(query_rt.as_ref(), "presign-test", async {
                        GlobalIORuntime::debug_assert_not_on_io_runtime("presign-url-batch");
                        Ok(42usize)
                    })
                    .await
                })
                .await
                .unwrap()
        })?;
        assert_eq!(value, 42);
        Ok(())
    }
}
