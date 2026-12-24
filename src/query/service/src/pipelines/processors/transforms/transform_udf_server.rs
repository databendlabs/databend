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
use std::time::Duration;
use std::time::Instant;

use backon::ExponentialBuilder;
use backon::Retryable;
use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_common_expression::types::DataType;
use databend_common_expression::udf_client::UDFFlightClient;
use databend_common_expression::udf_client::error_kind;
use databend_common_expression::udf_client::is_transport_error_message;
use databend_common_metrics::external_server::record_error_external;
use databend_common_metrics::external_server::record_retry_external;
use databend_common_pipeline_transforms::processors::AsyncTransform;
use databend_common_sql::planner::UDFValidator;
use databend_common_users::UserApiProvider;
use tokio::sync::Semaphore;
use tonic::transport::Endpoint;

use crate::physical_plans::UdfFunctionDesc;
use crate::sessions::QueryContext;
use crate::sessions::TableContextQueryIdentity;
use crate::sessions::TableContextQueryInfo;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTableAccess;

pub struct TransformUdfServer {
    ctx: Arc<QueryContext>,
    user_api: Arc<UserApiProvider>,
    funcs: Vec<UdfFunctionDesc>,
    connect_timeout: u64,
    // request batch rows is used to split the block into smaller blocks and improve concurrency performance.
    request_batch_rows: usize,
    // semaphore is used to control the total number of concurrent threads,
    // avoid the case of too many flight connections caused by the small batch rows.
    semaphore: Arc<Semaphore>,
    // Size of `semaphore`; reported when a request fails.
    request_max_threads: usize,
    // key is the server address of udf, value is the endpoint.
    endpoints: BTreeMap<String, Arc<Endpoint>>,
    retry_times: usize,
}

/// One UDF request and the errors it was retried on, appended to its final error so a
/// failure shows what was sent.
struct UdfRequestContext {
    // 1-based position among the requests split from one data block.
    index: usize,
    total: usize,
    rows: usize,
    request_batch_rows: usize,
    request_max_threads: usize,
    retry_times: usize,
    retries: usize,
    // Abbreviated, so a request waiting for its next retry keeps a bounded error.
    last_retried_error: Option<String>,
}

// Long enough for a server error's summary and the end of a traceback.
const RETRIED_ERROR_HEAD_CHARS: usize = 200;
const RETRIED_ERROR_TAIL_CHARS: usize = 300;

impl UdfRequestContext {
    fn record_retry(&mut self, err: &ErrorCode) {
        self.retries += 1;
        self.last_retried_error = Some(abbreviate(
            &err.message(),
            RETRIED_ERROR_HEAD_CHARS,
            RETRIED_ERROR_TAIL_CHARS,
        ));
    }

    fn describe(&self, elapsed: Duration, arg_bytes: usize, err: &ErrorCode) -> String {
        let retries = if retry_on(err) {
            format!(
                "gave up after {}/{} retries",
                self.retries, self.retry_times
            )
        } else {
            format!(
                "this error is not retried (earlier retries: {})",
                self.retries
            )
        };
        let last_error = (self.last_retried_error.as_ref())
            .map(|err| format!("; last retried error: {err}"))
            .unwrap_or_default();
        format!(
            "UDF request {}/{} of this block: {} rows, {} bytes of arguments, failed after {:.3}s \
             (external_server_request_batch_rows={}, external_server_request_max_threads={}); \
             {retries}{last_error}",
            self.index,
            self.total,
            self.rows,
            arg_bytes,
            elapsed.as_secs_f64(),
            self.request_batch_rows,
            self.request_max_threads,
        )
    }
}

/// Keeps the first `head` and last `tail` chars of `text`.
fn abbreviate(text: &str, head: usize, tail: usize) -> String {
    let chars = text.chars().count();
    if chars <= head + tail {
        return text.to_string();
    }
    let byte_at = |n: usize| text.char_indices().nth(n).map_or(text.len(), |(i, _)| i);
    format!(
        "{} ... {}",
        &text[..byte_at(head)],
        &text[byte_at(chars - tail)..]
    )
}

/// In-memory size of the argument columns of one request. It walks the string views, so
/// it is computed only when a request fails.
fn arg_bytes(block: &DataBlock, arg_indices: &[usize]) -> usize {
    arg_indices
        .iter()
        .map(|i| match block.get_by_offset(*i) {
            // A constant is sent as a full column.
            BlockEntry::Const(scalar, data_type, rows) => const_bytes(scalar, data_type, *rows),
            // `gc` counts only the rows of this slice, not the whole string buffers it
            // shares with the source block.
            entry => entry.memory_size_with_options(true),
        })
        .sum()
}

/// In-memory size of a constant expanded to `rows` rows, without building all of them.
///
/// A column's size is linear in its rows, plus bitmaps (Boolean values, validity) that
/// round up to whole bytes, plus a fixed part such as the trailing offset. Repeating one
/// value, every 8 more rows add the same whole bytes, so the size at 8, 16 and
/// `8 + rows % 8` rows gives the size at any row count.
fn const_bytes(scalar: &Scalar, data_type: &DataType, rows: usize) -> usize {
    let size = |rows| {
        BlockEntry::Const(scalar.clone(), data_type.clone(), rows)
            .to_column()
            .memory_size(true)
    };
    if rows < 16 {
        return size(rows);
    }
    size(8 + rows % 8) + (rows / 8 - 1) * (size(16) - size(8))
}

impl TransformUdfServer {
    pub fn init_semaphore(ctx: Arc<QueryContext>) -> Result<Arc<Semaphore>> {
        let settings = ctx.get_settings();
        let request_max_threads = settings.get_external_server_request_max_threads()? as usize;
        let semaphore = Arc::new(Semaphore::new(request_max_threads));
        Ok(semaphore)
    }

    pub fn init_endpoints(
        ctx: Arc<QueryContext>,
        funcs: &[UdfFunctionDesc],
    ) -> Result<BTreeMap<String, Arc<Endpoint>>> {
        let settings = ctx.get_settings();
        let connect_timeout = settings.get_external_server_connect_timeout_secs()?;
        let request_timeout = settings.get_external_server_request_timeout_secs()?;
        let mut endpoints: BTreeMap<String, Arc<Endpoint>> = BTreeMap::new();
        for func in funcs.iter() {
            let server_addr = func.udf_type.as_server().unwrap();
            if endpoints.contains_key(server_addr) {
                continue;
            }
            let endpoint = UDFFlightClient::build_endpoint(
                server_addr,
                connect_timeout,
                request_timeout,
                &ctx.get_version().udf_client_user_agent(),
            )?;
            endpoints.insert(server_addr.clone(), endpoint);
        }
        Ok(endpoints)
    }

    pub fn new(
        ctx: Arc<QueryContext>,
        funcs: Vec<UdfFunctionDesc>,
        semaphore: Arc<Semaphore>,
        endpoints: BTreeMap<String, Arc<Endpoint>>,
    ) -> Result<Self> {
        let settings = ctx.get_settings();
        let connect_timeout = settings.get_external_server_connect_timeout_secs()?;
        let request_batch_rows = settings.get_external_server_request_batch_rows()? as usize;
        let request_max_threads = settings.get_external_server_request_max_threads()? as usize;
        let retry_times = settings.get_external_server_request_retry_times()? as usize;
        // A received physical plan must also obey this executor's operator config.
        for func in &funcs {
            if !func.external_access_integrations.is_empty() {
                UDFValidator::is_udf_server_policy_allowed(func.udf_type.as_server().unwrap())?;
            }
        }

        Ok(Self {
            ctx,
            user_api: UserApiProvider::instance(),
            funcs,
            connect_timeout,
            request_batch_rows,
            semaphore,
            request_max_threads,
            endpoints,
            retry_times,
        })
    }

    // data_block is spilt into multiple blocks, each block is processed by transform_inner
    async fn transform_inner(
        ctx: Arc<QueryContext>,
        user_api: Arc<UserApiProvider>,
        endpoint: Arc<Endpoint>,
        semaphore: Arc<Semaphore>,
        connect_timeout: u64,
        func: UdfFunctionDesc,
        mut data_block: DataBlock,
    ) -> Result<DataBlock> {
        Profile::record_usize_profile(ProfileStatisticsName::ExternalServerRequestCount, 1);
        // Must obtain the permit to execute, prevent too many connections being executed concurrently
        let permit = semaphore.acquire_owned().await.map_err(|e| {
            ErrorCode::Internal(format!("Udf transformer acquire permit failure. {}", e))
        })?;
        // Check immediately before every Flight request (including retries),
        // using the watch-backed policy view or authoritative KV fallback.
        if !func.external_access_integrations.is_empty() {
            user_api
                .validate_external_access(
                    &ctx.get_tenant(),
                    func.udf_type.as_server().unwrap(),
                    &func.external_access_integrations,
                )
                .await?;
        }
        // construct input record_batch
        let num_rows = data_block.num_rows();
        let block_entries = func
            .arg_indices
            .iter()
            .map(|i| data_block.get_by_offset(*i).clone())
            .collect::<Vec<_>>();

        let mut client =
            UDFFlightClient::connect(&func.func_name, endpoint, connect_timeout, 65536)
                .await?
                .with_tenant(ctx.get_tenant().tenant_name())?
                .with_func_name(&func.name)?
                .with_handler_name(&func.func_name)?
                .with_query_id(&ctx.get_id())?
                .with_headers(func.headers)?;

        let result = client
            .do_exchange(
                &func.name,
                &func.func_name,
                Some(num_rows),
                block_entries,
                &func.data_type,
            )
            .await?;

        data_block.add_entry(result.take_columns().pop().unwrap());

        drop(permit);
        Ok(data_block)
    }
}

fn retry_on(err: &databend_common_exception::ErrorCode) -> bool {
    if err.code() == ErrorCode::PERMISSION_DENIED || err.code() == ErrorCode::INVALID_ARGUMENT {
        return false;
    }
    if err.code() == ErrorCode::U_D_F_DATA_ERROR {
        let message = err.message();
        // this means the server can't handle the request in 60s
        if is_transport_error_message(&message) {
            return false;
        }
    }
    true
}

#[async_trait::async_trait]
impl AsyncTransform for TransformUdfServer {
    const NAME: &'static str = "UdfTransform";

    #[async_backtrace::framed]
    async fn transform(&mut self, mut data_block: DataBlock) -> Result<DataBlock> {
        if data_block.is_empty() {
            for func in self.funcs.iter() {
                let builder = ColumnBuilder::repeat_default(&func.data_type, 0);
                let entry = BlockEntry::Column(builder.build());
                data_block.add_entry(entry);
            }
            return Ok(data_block);
        }
        let rows = data_block.num_rows();
        let batch_rows = self.request_batch_rows;
        let mut batch_blocks: Vec<DataBlock> = (0..rows)
            .step_by(batch_rows)
            .map(|start| data_block.slice(start..start + batch_rows.min(rows - start)))
            .collect();
        for func in self.funcs.iter() {
            let server_addr = func.udf_type.as_server().unwrap();
            let endpoint = self.endpoints.get(server_addr).unwrap();
            let total = batch_blocks.len();
            let tasks: Vec<_> = batch_blocks
                .into_iter()
                .enumerate()
                .map(|(index, mini_batch)| {
                    let mut request = UdfRequestContext {
                        index: index + 1,
                        total,
                        rows: mini_batch.num_rows(),
                        request_batch_rows: self.request_batch_rows,
                        request_max_threads: self.request_max_threads,
                        retry_times: self.retry_times,
                        retries: 0,
                        last_retried_error: None,
                    };
                    databend_common_base::runtime::spawn({
                        let ctx = self.ctx.clone();
                        let user_api = self.user_api.clone();
                        let endpoint = endpoint.clone();
                        let connect_timeout = self.connect_timeout;
                        let semaphore = self.semaphore.clone();
                        let func = func.clone();
                        let name = func.name.clone();
                        let backoff = ExponentialBuilder::default()
                            .with_min_delay(Duration::from_millis(50))
                            .with_factor(2.0)
                            .with_max_delay(Duration::from_secs(30))
                            .with_max_times(self.retry_times);

                        async move {
                            // Borrows `func` and `mini_batch`, so the error path can still
                            // read the arguments after the retries end.
                            let f = || {
                                Self::transform_inner(
                                    ctx.clone(),
                                    user_api.clone(),
                                    endpoint.clone(),
                                    semaphore.clone(),
                                    connect_timeout,
                                    func.clone(),
                                    mini_batch.clone(),
                                )
                            };
                            let started = Instant::now();
                            let result = f
                                .retry(backoff)
                                .when(retry_on)
                                .notify(|err, dur| {
                                    Profile::record_usize_profile(
                                        ProfileStatisticsName::ExternalServerRetryCount,
                                        1,
                                    );
                                    record_retry_external(name.clone(), error_kind(&err.message()));
                                    log::warn!(
                                        "Retry udf error: {:?} after {:?}",
                                        err.message(),
                                        dur
                                    );
                                    request.record_retry(err);
                                })
                                .await;
                            result.map_err(|err| {
                                // Classify the server's error before the context is appended.
                                record_error_external(name, error_kind(&err.message()));
                                let arg_bytes = arg_bytes(&mini_batch, &func.arg_indices);
                                let context = request.describe(started.elapsed(), arg_bytes, &err);
                                err.add_message_back(context)
                            })
                        }
                    })
                })
                .collect();

            let task_results = futures::future::join_all(tasks).await;
            batch_blocks = task_results
                .into_iter()
                .map(|b| b.unwrap())
                .collect::<Result<Vec<_>>>()?;
        }
        data_block = DataBlock::concat(&batch_blocks)?;
        Ok(data_block)
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::FromData;
    use databend_common_expression::types::BooleanType;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::NumberScalar;
    use databend_common_expression::types::StringType;

    use super::*;

    #[test]
    fn describe_reports_request_shape_and_retries() {
        let mut request = UdfRequestContext {
            index: 2,
            total: 3,
            rows: 8,
            request_batch_rows: 8,
            request_max_threads: 256,
            retry_times: 3,
            retries: 0,
            last_retried_error: None,
        };
        let server_error = ErrorCode::UDFDataError("PoolTimeout");
        request.record_retry(&server_error);

        // A transport error is not retried.
        let transport_error = ErrorCode::UDFDataError("h2 protocol error");
        assert_eq!(
            request.describe(Duration::from_millis(5_400), 5_000_000, &transport_error),
            "UDF request 2/3 of this block: 8 rows, 5000000 bytes of arguments, failed after \
             5.400s (external_server_request_batch_rows=8, external_server_request_max_threads=256); \
             this error is not retried (earlier retries: 1); last retried error: PoolTimeout"
        );

        request.record_retry(&server_error);
        request.record_retry(&server_error);
        let text = request.describe(Duration::ZERO, 5_000_000, &server_error);
        assert!(
            text.ends_with("; gave up after 3/3 retries; last retried error: PoolTimeout"),
            "{text}"
        );
    }

    #[test]
    fn abbreviate_keeps_head_and_tail_chars() {
        assert_eq!(abbreviate("abcd", 2, 2), "abcd");
        assert_eq!(abbreviate("abcde", 2, 2), "ab ... de");
        assert_eq!(abbreviate("连接池超时了啊", 2, 2), "连接 ... 了啊");
    }

    #[test]
    fn arg_bytes_count_only_the_rows_of_a_slice() {
        let rows: Vec<String> = (0..1_000).map(|i| format!("{i:0>100}")).collect();
        let slice = DataBlock::new_from_columns(vec![StringType::from_data(rows)]).slice(0..8);

        // 8 rows of 100 bytes plus a 16-byte view each, not the whole 100 KB buffer.
        assert_eq!(arg_bytes(&slice, &[0]), 8 * (100 + 16));
    }

    #[test]
    fn arg_bytes_count_constants_as_full_columns() {
        let nullable = |ty| DataType::Nullable(Box::new(ty));
        let constants = [
            (
                DataType::Number(NumberDataType::UInt64),
                Scalar::Number(NumberScalar::UInt64(1)),
            ),
            (DataType::String, Scalar::String("x".repeat(100))),
            (DataType::Binary, Scalar::Binary(vec![1, 2, 3])),
            (DataType::Boolean, Scalar::Boolean(true)),
            (
                nullable(DataType::Number(NumberDataType::UInt64)),
                Scalar::Number(NumberScalar::UInt64(1)),
            ),
            (nullable(DataType::Boolean), Scalar::Null),
            (DataType::Null, Scalar::Null),
            (
                DataType::Array(Box::new(DataType::Boolean)),
                Scalar::Array(BooleanType::from_data(vec![true, false, true])),
            ),
            (
                DataType::Tuple(vec![DataType::Boolean, nullable(DataType::String)]),
                Scalar::Tuple(vec![Scalar::Boolean(false), Scalar::String("ab".into())]),
            ),
        ];
        // 8 and 9 rows cover the byte rounding of bitmaps; the larger counts go through
        // the size at 8 and 16 rows.
        for rows in [1, 8, 9, 16, 17, 8_192, 8_193] {
            for (data_type, scalar) in &constants {
                let constant =
                    BlockEntry::new_const_column(data_type.clone(), scalar.clone(), rows);
                let column = BlockEntry::Column(constant.to_column());
                let block = DataBlock::new(vec![constant, column], rows);
                assert_eq!(
                    arg_bytes(&block, &[0]),
                    arg_bytes(&block, &[1]),
                    "{data_type} x {rows}"
                );
            }
        }

        let boolean = |rows| {
            let block = DataBlock::new(
                vec![BlockEntry::new_const_column(
                    DataType::Boolean,
                    Scalar::Boolean(true),
                    rows,
                )],
                rows,
            );
            arg_bytes(&block, &[0])
        };
        // One bit a row, not one byte.
        assert_eq!(boolean(8), 1);
        assert_eq!(boolean(9), 2);
        assert_eq!(boolean(8_192), 1_024);
    }
}
