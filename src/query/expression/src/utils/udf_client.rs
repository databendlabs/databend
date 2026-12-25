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

use std::error::Error as StdError;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use arrow_array::RecordBatch;
use arrow_flight::FlightDescriptor;
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_schema::ArrowError;
use arrow_select::concat::concat_batches;
use databend_common_base::headers::HEADER_FUNCTION;
use databend_common_base::headers::HEADER_FUNCTION_HANDLER;
use databend_common_base::headers::HEADER_QUERY_ID;
use databend_common_base::headers::HEADER_TENANT;
use databend_common_base::runtime::profile::Profile;
use databend_common_base::runtime::profile::ProfileStatisticsName;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_grpc::DNSService;
use databend_common_metrics::external_server::record_connect_external_duration;
use databend_common_metrics::external_server::record_request_external_batch_rows;
use databend_common_metrics::external_server::record_request_external_duration;
use databend_common_metrics::external_server::record_running_requests_external_finish;
use databend_common_metrics::external_server::record_running_requests_external_start;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::stream;
use hyper_util::client::legacy::connect::HttpConnector;
use itertools::Itertools;
use tonic::Request;
use tonic::Status;
use tonic::metadata::KeyAndValueRef;
use tonic::metadata::MetadataKey;
use tonic::metadata::MetadataMap;
use tonic::metadata::MetadataValue;
use tonic::transport::ClientTlsConfig;
use tonic::transport::Endpoint;
use tonic::transport::channel::Channel;

use crate::BlockEntry;
use crate::DataBlock;
use crate::DataField;
use crate::DataSchema;
use crate::types::DataType;
use crate::variant_transform::contains_variant;
use crate::variant_transform::transform_variant;

const UDF_TCP_KEEP_ALIVE_SEC: u64 = 30;
const UDF_HTTP2_KEEP_ALIVE_INTERVAL_SEC: u64 = 60;
const UDF_KEEP_ALIVE_TIMEOUT_SEC: u64 = 20;
// 4MB by default, we use 16G
// max_encoding_message_size is usize::max by default
const MAX_DECODING_MESSAGE_SIZE: usize = 16 * 1024 * 1024 * 1024;
// These lowercase fragments map brittle transport errors to friendlier messaging.
// Keep the list up to date as dependencies evolve or add new patterns when gaps appear.
const TRANSPORT_ERROR_SNIPPETS: &[&str] = &[
    "h2 protocol error",
    "broken pipe",
    "connection reset",
    "error reading a body from connection",
    "connection refused",
    "network is unreachable",
    "no route to host",
];

#[derive(Debug)]
enum FlightDecodeIssue {
    TransportInterrupted,
    ServerStatus(String),
    LocalFailure(String),
    SchemaMismatch,
    MalformedData,
    Other,
}

#[derive(Debug, Clone)]
pub struct UDFFlightClient {
    inner: FlightServiceClient<Channel>,
    batch_rows: usize,
    headers: MetadataMap,
}

impl UDFFlightClient {
    pub fn build_endpoint(
        addr: &str,
        conn_timeout: u64,
        request_timeout: u64,
        user_agent: &str,
    ) -> Result<Arc<Endpoint>> {
        let tls_config = ClientTlsConfig::new().with_native_roots();
        let _ = rustls::crypto::ring::default_provider().install_default();
        let endpoint = Endpoint::from_shared(addr.to_string())
            .map_err(|err| {
                ErrorCode::UDFServerConnectError(format!("Invalid UDF Server address: {err}"))
            })?
            .user_agent(user_agent)
            .map_err(|err| {
                ErrorCode::UDFServerConnectError(format!("Invalid UDF Client User Agent: {err}"))
            })?
            .connect_timeout(Duration::from_secs(conn_timeout))
            .timeout(Duration::from_secs(request_timeout))
            .tcp_keepalive(Some(Duration::from_secs(UDF_TCP_KEEP_ALIVE_SEC)))
            .http2_keep_alive_interval(Duration::from_secs(UDF_HTTP2_KEEP_ALIVE_INTERVAL_SEC))
            .keep_alive_timeout(Duration::from_secs(UDF_KEEP_ALIVE_TIMEOUT_SEC))
            .keep_alive_while_idle(true)
            .tls_config(tls_config)
            .map_err(|err| {
                ErrorCode::UDFServerConnectError(format!("Invalid UDF Client TLS Config: {err}"))
            })?;

        Ok(Arc::new(endpoint))
    }

    #[async_backtrace::framed]
    pub async fn connect(
        func_name: &str,
        endpoint: Arc<Endpoint>,
        conn_timeout: u64,
        batch_rows: usize,
    ) -> Result<UDFFlightClient> {
        let instant = Instant::now();

        let mut connector = HttpConnector::new_with_resolver(DNSService);
        connector.enforce_http(false);
        connector.set_nodelay(true);
        connector.set_keepalive(Some(Duration::from_secs(UDF_TCP_KEEP_ALIVE_SEC)));
        connector.set_connect_timeout(Some(Duration::from_secs(conn_timeout)));
        connector.set_reuse_address(true);

        let channel = endpoint
            .connect_with_connector(connector)
            .await
            .map_err(|err| {
                ErrorCode::UDFServerConnectError(format!(
                    "Cannot connect to UDF Server {}: {:?}",
                    endpoint.uri(),
                    err
                ))
            })?;
        let inner =
            FlightServiceClient::new(channel).max_decoding_message_size(MAX_DECODING_MESSAGE_SIZE);

        let connect_duration = instant.elapsed();
        record_connect_external_duration(func_name, connect_duration);

        Ok(UDFFlightClient {
            inner,
            batch_rows,
            headers: MetadataMap::new(),
        })
    }

    pub fn with_headers<S: AsRef<str>, H: IntoIterator<Item = (S, S)>>(
        mut self,
        headers: H,
    ) -> Result<Self> {
        for (key, value) in headers.into_iter() {
            let key = key.as_ref();
            let value = value.as_ref();
            let key = MetadataKey::from_str(key)
                .map_err(|err| ErrorCode::UDFDataError(format!("Parse key {key} error: {err}")))?;
            let value = MetadataValue::from_str(value).map_err(|err| {
                ErrorCode::UDFDataError(format!("Parse value {value} error: {err}"))
            })?;
            self.headers.insert(key, value);
        }
        Ok(self)
    }

    /// Set tenant for the UDF client.
    pub fn with_tenant(self, tenant: &str) -> Result<Self> {
        self.with_headers([(HEADER_TENANT, tenant)])
    }

    /// Set function name for the UDF client.
    pub fn with_func_name(self, func_name: &str) -> Result<Self> {
        self.with_headers([(HEADER_FUNCTION, func_name)])
    }

    pub fn with_handler_name(self, handler_name: &str) -> Result<Self> {
        self.with_headers([(HEADER_FUNCTION_HANDLER, handler_name)])
    }

    /// Set query id for the UDF client.
    pub fn with_query_id(self, query_id: &str) -> Result<Self> {
        self.with_headers([(HEADER_QUERY_ID, query_id)])
    }

    fn make_request<T>(&self, t: T) -> Request<T> {
        let mut request = Request::new(t);
        for k_v in self.headers.iter() {
            match k_v {
                KeyAndValueRef::Ascii(key, value) => {
                    request.metadata_mut().insert(key, value.clone());
                }
                KeyAndValueRef::Binary(key, value) => {
                    request.metadata_mut().insert_bin(key, value.clone());
                }
            }
        }

        request
    }

    #[async_backtrace::framed]
    pub async fn check_schema(
        &mut self,
        func_name: &str,
        arg_types: &[DataType],
        return_type: &DataType,
    ) -> Result<()> {
        let descriptor = FlightDescriptor::new_path(vec![func_name.to_string()]);
        let request = self.make_request(descriptor);
        let flight_info = self.inner.get_flight_info(request).await?.into_inner();
        let schema = flight_info
            .try_decode_schema()
            .map_err(|err| {
                ErrorCode::UDFDataError(format!(
                    "Decode UDF schema failed on UDF function {func_name}: {err}"
                ))
            })
            .and_then(|schema| DataSchema::from_foreign_arrow(&schema))?;

        let fields_num = schema.fields().len();
        if fields_num == 0 {
            return Err(ErrorCode::UDFSchemaMismatch(format!(
                "UDF Server should return at least one column on UDF function {func_name}"
            )));
        }

        let (input_fields, output_fields) = schema.fields().split_at(fields_num - 1);
        let remote_arg_types = input_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect::<Vec<_>>();
        let expect_return_type = output_fields
            .iter()
            .map(|f| f.data_type())
            .collect::<Vec<_>>();
        if remote_arg_types != arg_types {
            return Err(ErrorCode::UDFSchemaMismatch(format!(
                "UDF arg types mismatch on UDF function {}, remote arg types: ({:?}), defined arg types: ({:?})",
                func_name,
                remote_arg_types
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", "),
                arg_types
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join(", ")
            )));
        }

        if expect_return_type[0] != return_type {
            return Err(ErrorCode::UDFSchemaMismatch(format!(
                "UDF return type mismatch on UDF function {}, expected return type: {}, actual return type: {}",
                func_name, expect_return_type[0], return_type
            )));
        }

        Ok(())
    }

    #[async_backtrace::framed]
    pub async fn do_exchange(
        &mut self,
        name: &str,
        func_name: &str,
        num_rows: Option<usize>,
        args: Vec<BlockEntry>,
        return_type: &DataType,
    ) -> Result<DataBlock> {
        let instant = Instant::now();

        Profile::record_usize_profile(ProfileStatisticsName::ExternalServerRequestCount, 1);
        record_running_requests_external_start(name, 1);

        let args = args
            .into_iter()
            .map(|arg| {
                if contains_variant(&arg.data_type()) {
                    let new_arg = BlockEntry::new(transform_variant(&arg.value(), true)?, || {
                        (arg.data_type(), arg.len())
                    });
                    Ok(new_arg)
                } else {
                    Ok(arg)
                }
            })
            .collect::<Result<Vec<_>>>()?;

        let fields = args
            .iter()
            .enumerate()
            .map(|(idx, arg)| DataField::new(&format!("arg{}", idx + 1), arg.data_type()))
            .collect::<Vec<_>>();
        let data_schema = DataSchema::new(fields);

        // at least 1 for `UDFFlightClient::batch_rows`
        let input_num_rows = args.first().map(|entry| entry.len()).unwrap_or(1);
        let input_batch = DataBlock::new(args, input_num_rows)
            .to_record_batch_with_dataschema(&data_schema)
            .map_err(|err| ErrorCode::from_string(format!("{err}")))?;

        let result_batch = self.inner_do_exchange(func_name, input_batch).await;

        let request_duration = instant.elapsed();
        record_running_requests_external_finish(name, 1);
        record_request_external_duration(func_name, request_duration);

        let result_batch = result_batch?;
        let schema = DataSchema::from_foreign_arrow(&result_batch.schema())?;
        let result_fields = schema.fields();
        let result_rows = result_batch.num_rows();
        if result_fields.is_empty() || result_rows == 0 {
            return Err(ErrorCode::EmptyDataFromServer(
                "Get empty data from UDF Server",
            ));
        }
        if let Some(expected_rows) = num_rows {
            if result_rows != expected_rows {
                return Err(ErrorCode::UDFDataError(format!(
                    "UDF server should return {expected_rows} rows, but it returned {result_rows} rows"
                )));
            }
        }
        record_request_external_batch_rows(func_name, result_rows);
        // Only a table function is called without knowing the number of rows.
        check_result_types(return_type, num_rows.is_none(), result_fields)?;

        let mut result_block =
            // A UDF server declares its own Arrow types: only their Databend types are checked.
            DataBlock::from_foreign_record_batch(&schema, &result_batch).map_err(|err| {
                ErrorCode::UDFDataError(format!(
                    "Cannot convert arrow record batch to data block: {err}"
                ))
            })?;
        for (entry, field) in result_block
            .columns_mut()
            .iter_mut()
            .zip(result_fields.iter())
        {
            if contains_variant(field.data_type()) {
                let value = transform_variant(&entry.value(), false)?;
                *entry = BlockEntry::Column(value.as_column().unwrap().clone());
            }
        }
        Ok(result_block)
    }

    #[async_backtrace::framed]
    async fn inner_do_exchange(
        &mut self,
        func_name: &str,
        input_batch: RecordBatch,
    ) -> Result<RecordBatch> {
        let descriptor = FlightDescriptor::new_path(vec![func_name.to_string()]);
        let batch_rows = self.batch_rows;
        let batches = (0..input_batch.num_rows())
            .step_by(batch_rows)
            .map(move |start| {
                Ok(input_batch.slice(start, batch_rows.min(input_batch.num_rows() - start)))
            });

        let flight_data_stream = FlightDataEncoderBuilder::new()
            .with_flight_descriptor(Some(descriptor))
            .build(stream::iter(batches))
            .map(|data| data.unwrap());
        let request = self.make_request(flight_data_stream);
        let flight_data_stream = self.inner.do_exchange(request).await?.into_inner();
        let record_batch_stream = FlightRecordBatchStream::new_from_flight_data(
            flight_data_stream.map_err(|err| err.into()),
        )
        .map_err(|err| handle_flight_decode_error(func_name, err));

        let batches: Vec<RecordBatch> = record_batch_stream.try_collect().await?;
        if batches.is_empty() {
            return Err(ErrorCode::EmptyDataFromServer(format!(
                "Get empty data from UDF Server on UDF function {func_name}"
            )));
        }

        let schema = batches[0].schema();
        concat_batches(&schema, batches.iter())
            .map_err(|err| ErrorCode::UDFDataError(err.to_string()))
    }
}

/// Checks the columns returned by the UDF server against the declared return type.
///
/// A scalar function returns exactly one column of the return type, a table function
/// returns one column for each field of its tuple return type. The callers use the
/// returned columns as the declared types, so every column must match, not only the first.
fn check_result_types(
    return_type: &DataType,
    is_table_function: bool,
    result_fields: &[DataField],
) -> Result<()> {
    let expected_types = match return_type {
        DataType::Tuple(tys) if is_table_function => tys.as_slice(),
        _ => std::slice::from_ref(return_type),
    };
    if !expected_types
        .iter()
        .eq(result_fields.iter().map(|f| f.data_type()))
    {
        return Err(ErrorCode::UDFSchemaMismatch(format!(
            "UDF server return incorrect type, expected: {}, but got: {}",
            expected_types.iter().map(|ty| ty.to_string()).join(", "),
            result_fields
                .iter()
                .map(|f| f.data_type())
                .map(|ty| ty.to_string())
                .join(", ")
        )));
    }
    Ok(())
}

fn handle_flight_decode_error(func_name: &str, err: FlightError) -> ErrorCode {
    let issue = classify_flight_error(&err);
    let err_text = err.to_string();

    match issue {
        FlightDecodeIssue::TransportInterrupted => ErrorCode::UDFDataError(format!(
            "The user-defined function \"{func_name}\" stopped responding before it finished. Retry the query; if it keeps failing, ensure the UDF server is running or review its logs. (details: {err_text})"
        )),
        FlightDecodeIssue::ServerStatus(status) => ErrorCode::UDFDataError(format!(
            "The user-defined function \"{func_name}\" reported an error: {status}. Review the UDF server logs."
        )),
        // Only the failure text, not its source details: retries decide on this message.
        FlightDecodeIssue::LocalFailure(message) => ErrorCode::UDFDataError(format!(
            "The request to the user-defined function \"{func_name}\" failed: {message}"
        )),
        FlightDecodeIssue::SchemaMismatch => ErrorCode::UDFDataError(format!(
            "The user-defined function \"{func_name}\" returned an unexpected schema. Ensure the UDF definition matches the server output. (details: {err_text})"
        )),
        FlightDecodeIssue::MalformedData => ErrorCode::UDFDataError(format!(
            "The user-defined function \"{func_name}\" returned data that Databend could not parse. Check the UDF implementation or its logs. (details: {err_text})"
        )),
        FlightDecodeIssue::Other => ErrorCode::UDFDataError(format!(
            "Decode record batch failed on UDF function \"{func_name}\": {err_text}"
        )),
    }
}

fn classify_flight_error(err: &FlightError) -> FlightDecodeIssue {
    match err {
        FlightError::Arrow(arrow_err) => classify_arrow_error(arrow_err),
        FlightError::Tonic(status) => classify_status(status),
        FlightError::ExternalError(source) => classify_external_error(source.as_ref()),
        FlightError::ProtocolError(_) | FlightError::DecodeError(_) => {
            FlightDecodeIssue::MalformedData
        }
        FlightError::NotYetImplemented(_) => FlightDecodeIssue::Other,
    }
}

fn classify_arrow_error(err: &ArrowError) -> FlightDecodeIssue {
    match err {
        ArrowError::SchemaError(_) => FlightDecodeIssue::SchemaMismatch,
        ArrowError::ExternalError(source) => classify_external_error(source.as_ref()),
        ArrowError::IoError(message, _) => classify_error_message(message),
        ArrowError::ParseError(_)
        | ArrowError::InvalidArgumentError(_)
        | ArrowError::ComputeError(_)
        | ArrowError::JsonError(_)
        | ArrowError::CsvError(_)
        | ArrowError::IpcError(_)
        | ArrowError::CDataInterface(_)
        | ArrowError::ParquetError(_) => FlightDecodeIssue::MalformedData,
        _ => FlightDecodeIssue::Other,
    }
}

/// Tells statuses written by the far end from local failures by their source, not by
/// their text: a status decoded from the response trailers has no source, while tonic
/// keeps the hyper/h2/io error as the source of a status it builds locally.
fn classify_status(status: &Status) -> FlightDecodeIssue {
    if status.source().is_none() {
        FlightDecodeIssue::ServerStatus(status.message().to_string())
    } else {
        classify_error_message(status.message())
    }
}

fn classify_external_error(error: &(dyn StdError + Send + Sync + 'static)) -> FlightDecodeIssue {
    if let Some(arrow_err) = error.downcast_ref::<ArrowError>() {
        classify_arrow_error(arrow_err)
    } else if let Some(status) = error.downcast_ref::<Status>() {
        classify_status(status)
    } else if let Some(io_error) = error.downcast_ref::<std::io::Error>() {
        classify_error_message(&io_error.to_string())
    } else {
        classify_error_message(&error.to_string())
    }
}

/// Classifies a local failure by its text.
fn classify_error_message(message: &str) -> FlightDecodeIssue {
    if is_transport_error_message(message) {
        FlightDecodeIssue::TransportInterrupted
    } else {
        FlightDecodeIssue::LocalFailure(message.to_string())
    }
}

pub fn is_transport_error_message(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    TRANSPORT_ERROR_SNIPPETS
        .iter()
        .any(|snippet| lower.contains(snippet))
}

/// Metric label (`error_kind`) of an external server error, used by both UDFs and UDTFs.
///
/// "Server" is the far end of the Flight connection: the UDF server, or a proxy in front
/// of it. Failures on the databend-query side (connect, DNS, request timeout) have their
/// own labels.
///
/// - `ServerError`: the far end returned an error status in the result stream (wrapped as
///   `reported an error`), whatever its text says. The UDF server's own failures, such as
///   a connection pool timeout or a reset connection to an API it calls, belong here.
/// - `ConnectTimeout` / `ConnectError`: `UDFFlightClient::connect` failed (`Cannot connect`).
/// - `ConnectionReset`: the far end reset the HTTP/2 stream or the TCP connection.
/// - Other local failures (`The request ... failed`) are labeled by their text only, as
///   their source details are left out of the message.
/// - `RequestTimeout`: the request exceeded `external_server_request_timeout_secs`. tonic
///   reports it as `Status::cancelled("Timeout expired")` before the result stream starts,
///   so it never carries `reported an error`.
pub fn error_kind(message: &str) -> &'static str {
    let message = message.to_ascii_lowercase();
    let mentions_timeout = message.contains("timeout")
        || message.contains("timedout")
        || message.contains("timed out");
    if message.contains("reported an error") {
        "ServerError"
    } else if mentions_timeout && message.contains("cannot connect") {
        // The connector returns `io::Error(TimedOut, Elapsed)`, possibly in a `ConnectError`.
        "ConnectTimeout"
    } else if message.contains("cannot connect") {
        "ConnectError"
    } else if message.contains("dns error") || message.contains("lookup address") {
        "DnsError"
    } else if message.contains("stream closed because of a broken pipe") {
        "ServerClosed"
    } else if message.contains("connection reset")
        // h2 can rebuild an IO error from its kind alone, losing the OS message.
        || message.contains("kind(connectionreset)")
        || is_remote_stream_reset(&message)
    {
        "ConnectionReset"
    } else if mentions_timeout {
        "RequestTimeout"
    } else {
        "Other"
    }
}

// h2 formats resets as `Reset(StreamId(1), INTERNAL_ERROR, Remote)`.
// Only the last field identifies the initiator; Library and User are local.
fn is_remote_stream_reset(message: &str) -> bool {
    message
        .split_once("reset(streamid(")
        .and_then(|(_, rest)| rest.split(", ").nth(2))
        .is_some_and(|initiator| initiator.starts_with("remote)"))
}

#[cfg(test)]
mod tests {
    use tonic::Code;

    use super::*;
    use crate::types::NumberDataType;

    /// A status tonic builds from a local hyper/h2/io failure, keeping it as the source.
    fn local_status(message: &str, source: std::io::Error) -> Status {
        let mut status = Status::new(Code::Internal, message);
        status.set_source(Arc::new(source));
        status
    }

    #[test]
    fn transport_error_returns_interrupt_hint() {
        let err = handle_flight_decode_error(
            "test_udf",
            FlightError::Tonic(Box::new(local_status(
                "h2 protocol error: error reading a body from connection",
                std::io::Error::from(std::io::ErrorKind::BrokenPipe),
            ))),
        );
        let message = err.message();
        assert!(
            message.contains("stopped responding before it finished"),
            "unexpected transport hint: {message}"
        );
    }

    #[test]
    fn server_status_is_preserved() {
        let err = handle_flight_decode_error(
            "test_udf",
            FlightError::Tonic(Box::new(Status::new(
                Code::Internal,
                "remote handler returned validation error",
            ))),
        );
        let message = err.message();
        assert!(
            message.contains("reported an error: remote handler returned validation error"),
            "unexpected server status message: {message}"
        );
    }

    #[test]
    fn schema_mismatch_detected() {
        let err = handle_flight_decode_error(
            "test_udf",
            FlightError::Arrow(ArrowError::SchemaError(
                "expected Int32, got Utf8".to_string(),
            )),
        );
        let message = err.message();
        assert!(
            message.contains("returned an unexpected schema"),
            "schema mismatch hint missing: {message}"
        );
    }

    #[test]
    fn malformed_data_reported() {
        let err = handle_flight_decode_error(
            "test_udf",
            FlightError::Arrow(ArrowError::ParseError("bad payload".to_string())),
        );
        let message = err.message();
        assert!(
            message.contains("could not parse"),
            "malformed data hint missing: {message}"
        );
    }

    #[test]
    fn connection_reset_labels() {
        use std::io::Error;
        use std::io::ErrorKind;

        let check = |source, expected: &str| {
            let status = local_status("h2 protocol error: error reading a body", source);
            let message =
                handle_flight_decode_error("f", FlightError::Tonic(Box::new(status))).message();
            assert!(message.contains("stopped responding"), "{message}");
            assert!(is_transport_error_message(&message), "{message}");
            assert_eq!(error_kind(&message), expected, "{message}");
        };
        check(Error::from(ErrorKind::ConnectionReset), "ConnectionReset");
        check(
            Error::new(
                ErrorKind::ConnectionReset,
                "Connection reset by peer (os error 104)",
            ),
            "ConnectionReset",
        );
        for (reason, initiator, expected) in [
            ("INTERNAL_ERROR", "Remote", "ConnectionReset"),
            ("Reason(ff)", "Remote", "ConnectionReset"),
            ("PROTOCOL_ERROR", "Library", "Other"),
            ("CANCEL", "User", "Other"),
        ] {
            let source = Error::other(format!(
                "Error {{ kind: Reset(StreamId(1), {reason}, {initiator}) }}"
            ));
            check(source, expected);
        }
    }

    #[test]
    fn error_kind_labels() {
        let decode = |status: Status| {
            handle_flight_decode_error("f", FlightError::Tonic(Box::new(status))).message()
        };
        // Statuses from the trailers have no source: failures inside the UDF server, e.g. of
        // its own database or HTTP connections, whatever their text says.
        for message in [
            "psycopg_pool.PoolTimeout: no connection",
            "database connection timeout expired",
            "cannot connect to database: timed out",
            "DNS error: lookup failed",
            "ConnectionResetError: [Errno 104] Connection reset by peer",
            "requests.exceptions.ConnectionError: [Errno 111] Connection refused",
            "h2 protocol error: error reading a body from connection",
        ] {
            let status = Status::new(Code::Unknown, message);
            let decoded = decode(status);
            assert_eq!(error_kind(&decoded), "ServerError", "{message}");
            // The server's text stays in the message, so `retry_on` still decides on it.
            assert_eq!(
                is_transport_error_message(&decoded),
                is_transport_error_message(message),
                "{message}"
            );
        }
        // A local failure whose text is not a transport error: hyper displays only
        // `connection error`, and the reset is in the source. The message keeps the text
        // alone, so `retry_on` still retries it, and it is not blamed on the server.
        let status = local_status(
            "connection error",
            std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "Connection reset by peer (os error 104)",
            ),
        );
        let message = decode(status);
        assert!(
            message.contains(
                "The request to the user-defined function \"f\" failed: connection error"
            ),
            "{message}"
        );
        assert!(!is_transport_error_message(&message), "{message}");
        assert_eq!(error_kind(&message), "Other", "{message}");
        let io_error = handle_flight_decode_error(
            "f",
            FlightError::ExternalError(Box::new(std::io::Error::other("disk quota exceeded"))),
        )
        .message();
        assert_eq!(error_kind(&io_error), "Other", "{io_error}");
        // Failures of databend-query reaching the UDF server; `inner_do_exchange` converts
        // the request timeout with `?`.
        let timeout = ErrorCode::from(Status::cancelled("Timeout expired")).message();
        for (message, kind) in [
            (timeout.as_str(), "RequestTimeout"),
            (
                "Cannot connect to UDF Server http://udf:8815/: tonic::transport::Error(Transport, \
                 ConnectError(\"tcp connect error\", 10.0.0.1:8815, \
                 Custom { kind: TimedOut, error: Elapsed(()) }))",
                "ConnectTimeout",
            ),
            (
                "Cannot connect to UDF Server http://udf:8815/: tonic::transport::Error(Transport, \
                 Custom { kind: TimedOut, error: Elapsed(()) })",
                "ConnectTimeout",
            ),
            (
                "Cannot connect to UDF Server http://udf:8815/: tonic::transport::Error(Transport, \
                 ConnectError(\"tcp connect error\", 10.0.0.1:8815, \
                 Os { code: 111, kind: ConnectionRefused, message: \"Connection refused\" }))",
                "ConnectError",
            ),
            (
                "Cannot connect to UDF Server http://udf:8815: dns error",
                "ConnectError",
            ),
            ("failed to lookup address information", "DnsError"),
            ("stream closed because of a broken pipe", "ServerClosed"),
            ("something else", "Other"),
        ] {
            assert_eq!(error_kind(message), kind, "{message}");
        }
    }

    fn check_columns(
        return_type: &DataType,
        is_table_function: bool,
        columns: &[DataType],
    ) -> Result<()> {
        let fields = columns
            .iter()
            .enumerate()
            .map(|(idx, ty)| DataField::new(&format!("col{idx}"), ty.clone()))
            .collect::<Vec<_>>();
        check_result_types(return_type, is_table_function, &fields)
    }

    fn assert_schema_mismatch(result: Result<()>) {
        let err = result.expect_err("expected schema mismatch");
        assert_eq!(err.code(), ErrorCode::U_D_F_SCHEMA_MISMATCH, "{err}");
    }

    #[test]
    fn scalar_result_must_be_single_column_of_return_type() {
        let int = DataType::Number(NumberDataType::Int64);
        let tuple = DataType::Tuple(vec![int.clone(), DataType::String]);

        assert!(check_columns(&int, false, &[int.clone()]).is_ok());
        assert!(check_columns(&tuple, false, &[tuple.clone()]).is_ok());

        assert_schema_mismatch(check_columns(&int, false, &[DataType::String]));
        // A column after the declared one must not be accepted unchecked.
        assert_schema_mismatch(check_columns(&int, false, &[int.clone(), DataType::String]));
        // A scalar tuple is one column, not one column per field.
        assert_schema_mismatch(check_columns(&tuple, false, &[
            int.clone(),
            DataType::String,
        ]));
    }

    #[test]
    fn table_result_must_match_every_declared_column() {
        let int = DataType::Number(NumberDataType::Int64);
        let row = DataType::Tuple(vec![int.clone(), DataType::String]);
        let single = DataType::Tuple(vec![int.clone()]);

        assert!(check_columns(&row, true, &[int.clone(), DataType::String]).is_ok());
        assert!(check_columns(&single, true, &[int.clone()]).is_ok());

        // Fewer, more and other columns than declared.
        assert_schema_mismatch(check_columns(&row, true, &[int.clone()]));
        assert_schema_mismatch(check_columns(&row, true, &[
            int.clone(),
            DataType::String,
            DataType::String,
        ]));
        assert_schema_mismatch(check_columns(&row, true, &[int.clone(), DataType::Boolean]));
        // A tuple column does not stand for the declared columns.
        assert_schema_mismatch(check_columns(&row, true, &[row.clone()]));
        assert_schema_mismatch(check_columns(&single, true, &[single.clone()]));
    }
}
