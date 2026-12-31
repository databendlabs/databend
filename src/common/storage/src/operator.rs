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

use std::env;
use std::io::Error;
use std::io::ErrorKind;
use std::io::Result;
use std::sync::Arc;
use std::sync::LazyLock;
use std::time::Duration;

use anyhow::anyhow;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use databend_common_base::base::GlobalInstance;
use databend_common_base::runtime::GlobalIORuntime;
use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_base::runtime::metrics::FamilyCounter;
use databend_common_base::runtime::metrics::register_counter_family;
use databend_common_exception::ErrorCode;
use databend_common_meta_app::storage::S3StorageClass;
use databend_common_meta_app::storage::StorageAzblobConfig;
use databend_common_meta_app::storage::StorageCosConfig;
use databend_common_meta_app::storage::StorageFsConfig;
use databend_common_meta_app::storage::StorageGcsConfig;
use databend_common_meta_app::storage::StorageHttpConfig;
use databend_common_meta_app::storage::StorageHuggingfaceConfig;
use databend_common_meta_app::storage::StorageIpfsConfig;
use databend_common_meta_app::storage::StorageNetworkParams;
use databend_common_meta_app::storage::StorageObsConfig;
use databend_common_meta_app::storage::StorageOssConfig;
use databend_common_meta_app::storage::StorageParams;
use databend_common_meta_app::storage::StorageS3Config;
use databend_common_meta_app::storage::StorageWebhdfsConfig;
use databend_common_meta_app::storage::set_s3_storage_class;
use log::warn;
use opendal::Builder;
use opendal::Operator;
use opendal::layers::AsyncBacktraceLayer;
use opendal::layers::FastraceLayer;
use opendal::layers::HttpClientLayer;
use opendal::layers::ImmutableIndexLayer;
use opendal::layers::LoggingLayer;
use opendal::layers::RetryInterceptor;
use opendal::layers::RetryLayer;
use opendal::layers::TimeoutLayer;
use opendal::raw::HttpClient;
use opendal::services;

use crate::StorageConfig;
use crate::StorageHttpClient;
use crate::concurrent_limit_layer::ConcurrentLimitLayer;
use crate::config::CredentialChainConfig;
use crate::config::EndpointPolicyScope;
use crate::fault_injection_layer::FaultInjectionLayer;
use crate::get_storage_encryption_handler;
use crate::http_client::get_storage_http_client;
use crate::metrics_layer::METRICS_LAYER;
use crate::operator_cache::get_operator_cache;
use crate::retry_stats::RetryStats;
use crate::runtime_layer::RuntimeLayer;
use crate::unsupported_fs::FS_UNSUPPORTED;

static METRIC_OPENDAL_RETRIES_COUNT: LazyLock<FamilyCounter<Vec<(&'static str, String)>>> =
    LazyLock::new(|| register_counter_family("opendal_retries_count"));

/// An in-memory data store is process state owned by [`DataOperator`] and cannot be reopened from
/// `StorageParams::Memory`; reuse that instance instead of the evictable [`OperatorCache`].
fn memory_data_operator(cfg: &StorageParams) -> Option<Operator> {
    if matches!(cfg, StorageParams::Memory)
        && let Some(data_op) = GlobalInstance::try_get::<DataOperator>()
        && matches!(data_op.params(), StorageParams::Memory)
    {
        Some(data_op.operator())
    } else {
        None
    }
}

/// Build a fresh, uncached operator for `cfg` whose retries are counted in `stats`. The cached
/// operators are shared by everything on the node that uses the same storage parameters, so
/// this is the way to attribute retries to one activity.
pub fn init_operator_observed(cfg: &StorageParams, stats: Arc<RetryStats>) -> Result<Operator> {
    if let Some(op) = memory_data_operator(cfg) {
        return Ok(op);
    }
    init_operator_uncached_with(cfg, EndpointPolicyScope::Trusted, Some(stats))
}

/// init_operator will init an opendal operator based on storage config.
pub fn init_operator(cfg: &StorageParams) -> Result<Operator> {
    init_operator_with_policy_scope(cfg, EndpointPolicyScope::Trusted)
}

/// init_operator_with_policy_scope will init an opendal operator with an
/// explicit endpoint egress policy scope.
pub fn init_operator_with_policy_scope(
    cfg: &StorageParams,
    endpoint_policy_scope: EndpointPolicyScope,
) -> Result<Operator> {
    if let Some(op) = memory_data_operator(cfg) {
        return Ok(op);
    }
    let cache = get_operator_cache();
    cache
        .get_or_create(cfg, endpoint_policy_scope)
        .map_err(|e| Error::other(anyhow!("Failed to get or create operator: {}", e)))
}

/// init_operator_uncached will init an opendal operator without caching.
/// This function creates a new operator every time it's called.
pub(crate) fn init_operator_uncached(
    cfg: &StorageParams,
    endpoint_policy_scope: EndpointPolicyScope,
) -> Result<Operator> {
    init_operator_uncached_with(cfg, endpoint_policy_scope, None)
}

fn init_operator_uncached_with(
    cfg: &StorageParams,
    endpoint_policy_scope: EndpointPolicyScope,
    retry_stats: Option<Arc<RetryStats>>,
) -> Result<Operator> {
    let op = match &cfg {
        StorageParams::Azblob(cfg) => build_operator(
            init_azblob_operator(cfg, endpoint_policy_scope)?,
            cfg.network_config.as_ref(),
            endpoint_policy_scope,
            retry_stats,
        )?,
        StorageParams::Fs(_) => {
            return Err(Error::new(ErrorKind::Unsupported, FS_UNSUPPORTED));
        }
        StorageParams::Gcs(cfg) => build_operator(
            init_gcs_operator(cfg, endpoint_policy_scope)?,
            cfg.network_config.as_ref(),
            endpoint_policy_scope,
            retry_stats,
        )?,
        StorageParams::Hdfs(_) => {
            return Err(Error::new(
                ErrorKind::Unsupported,
                anyhow!("HDFS storage backend is not supported"),
            ));
        }
        StorageParams::Http(cfg) => {
            let (builder, layer) = init_http_operator(cfg)?;
            build_operator(
                builder,
                cfg.network_config.as_ref(),
                endpoint_policy_scope,
                retry_stats,
            )?
            .layer(layer)
        }
        StorageParams::Ipfs(cfg) => build_operator(
            init_ipfs_operator(cfg)?,
            cfg.network_config.as_ref(),
            endpoint_policy_scope,
            retry_stats,
        )?,
        StorageParams::Memory => build_operator(
            init_memory_operator()?,
            None,
            endpoint_policy_scope,
            retry_stats,
        )?,
        StorageParams::Obs(cfg) => build_operator(
            init_obs_operator(cfg)?,
            cfg.network_config.as_ref(),
            endpoint_policy_scope,
            retry_stats,
        )?,
        StorageParams::S3(cfg) => build_operator(
            init_s3_operator(cfg, endpoint_policy_scope)?,
            cfg.network_config.as_ref(),
            endpoint_policy_scope,
            retry_stats,
        )?,
        StorageParams::Oss(cfg) => build_operator(
            init_oss_operator(cfg)?,
            cfg.network_config.as_ref(),
            endpoint_policy_scope,
            retry_stats,
        )?,
        StorageParams::Webhdfs(cfg) => build_operator(
            init_webhdfs_operator(cfg)?,
            cfg.network_config.as_ref(),
            endpoint_policy_scope,
            retry_stats,
        )?,
        StorageParams::Cos(cfg) => build_operator(
            init_cos_operator(cfg)?,
            cfg.network_config.as_ref(),
            endpoint_policy_scope,
            retry_stats,
        )?,
        StorageParams::Huggingface(cfg) => build_operator(
            init_huggingface_operator(cfg)?,
            cfg.network_config.as_ref(),
            endpoint_policy_scope,
            retry_stats,
        )?,
        v => {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                anyhow!("Unsupported storage type: {:?}", v),
            ));
        }
    };

    Ok(op)
}

/// Please take care about the timing of calling opendal's `finish`.
///
/// Layers added before `finish` will use static dispatch, and layers added after `finish`
/// will use dynamic dispatch. Adding too many layers via static dispatch will increase
/// the compile time of rustc or even results in a compile error.
///
/// ```txt
/// error[E0275]: overflow evaluating the requirement `http::response::Response<()>: std::marker::Send`
///      |
///      = help: consider increasing the recursion limit by adding a `#![recursion_limit = "256"]` attribute to your crate (`databend_common_storage`)
/// note: required because it appears within the type `h2::proto::peer::PollMessage`
///     --> /home/xuanwo/.cargo/registry/src/index.crates.io-6f17d22bba15001f/h2-0.4.5/src/proto/peer.rs:43:10
///      |
/// 43   | pub enum PollMessage {
///      |          ^^^^^^^^^^^
/// ```
///
/// Please balance the performance and compile time.
fn build_timeout_layer(cfg: Option<&StorageNetworkParams>) -> TimeoutLayer {
    let mut retry_timeout = match &cfg {
        None => 10,
        Some(v) if v.retry_timeout == 0 => 10,
        Some(v) => v.retry_timeout,
    };

    let mut retry_io_timeout = match &cfg {
        None => 60,
        Some(v) if v.retry_io_timeout == 0 => 60,
        Some(v) => v.retry_io_timeout,
    };

    if let Ok(v) = env::var("_DATABEND_INTERNAL_RETRY_TIMEOUT") {
        if let Ok(v) = v.parse::<u64>() {
            retry_timeout = v;
        }
    }

    if let Ok(v) = env::var("_DATABEND_INTERNAL_RETRY_IO_TIMEOUT") {
        if let Ok(v) = v.parse::<u64>() {
            retry_io_timeout = v;
        }
    }

    let mut timeout_layer = TimeoutLayer::new();

    if retry_timeout != 0 {
        // Return timeout error if the operation timeout
        timeout_layer = timeout_layer.with_timeout(Duration::from_secs(retry_timeout));
    }

    if retry_io_timeout != 0 {
        // Return timeout error if the io operation timeout
        timeout_layer = timeout_layer.with_io_timeout(Duration::from_secs(retry_io_timeout));
    }

    timeout_layer
}

fn finish_operator_layers(
    ob: Operator,
    cfg: Option<&StorageNetworkParams>,
    endpoint_policy_scope: EndpointPolicyScope,
    retry_stats: Option<Arc<RetryStats>>,
) -> Operator {
    // Make sure the http client has been updated.
    // HTTP-based storage backends built through this path, including S3,
    // Azblob, GCS, OSS, OBS, COS and HTTP, share StorageHttpClient. Only
    // operators built with EndpointPolicyScope::External apply request-time
    // endpoint egress checks; trusted config-backed operators bypass them.
    let ob = ob.layer(HttpClientLayer::new(HttpClient::with(get_http_client(
        cfg,
        endpoint_policy_scope,
    ))));

    let mut op = ob
        // Add retry
        .layer(
            RetryLayer::new()
                .with_jitter()
                .with_notify(DatabendRetryInterceptor::new(retry_stats)),
        )
        // Add async backtrace
        .layer(AsyncBacktraceLayer)
        // Add logging
        .layer(LoggingLayer::default())
        // Add tracing
        .layer(FastraceLayer)
        // Add PrometheusClientLayer
        .layer(METRICS_LAYER.clone());

    let mut max_concurrent_request = cfg.as_ref().map(|x| x.max_concurrent_io_requests);

    if let Ok(permits) = env::var("_DATABEND_INTERNAL_MAX_CONCURRENT_IO_REQUEST") {
        if let Ok(permits) = permits.parse::<usize>() {
            max_concurrent_request = Some(permits);
        }
    }

    if let Some(permits) = max_concurrent_request {
        if permits != 0 {
            op = op.layer(ConcurrentLimitLayer::new(permits));
        }
    }

    op
}

fn build_operator<B: Builder>(
    builder: B,
    cfg: Option<&StorageNetworkParams>,
    endpoint_policy_scope: EndpointPolicyScope,
    retry_stats: Option<Arc<RetryStats>>,
) -> Result<Operator> {
    let ob = Operator::new(builder)?
        // Timeout layer is required to be the first layer so that internal
        // futures can be cancelled safely when the timeout is reached.
        .layer(build_timeout_layer(cfg))
        // NOTE
        //
        // Magic happens here. We will add a layer upon original
        // storage operator so that all underlying storage operations
        // will send to storage runtime, while CPU-bound presigning stays
        // on the query runtime when initialized.
        .layer(
            RuntimeLayer::new(GlobalIORuntime::instance())
                .with_presign_runtime(GlobalQueryRuntime::try_runtime()),
        )
        // Test-only fault injection; inert unless a test installs a rule. Below the retry
        // layer so that injected temporary errors are retried like real ones.
        .layer(FaultInjectionLayer)
        .finish();

    Ok(finish_operator_layers(
        ob,
        cfg,
        endpoint_policy_scope,
        retry_stats,
    ))
}

fn get_http_client(
    cfg: Option<&StorageNetworkParams>,
    endpoint_policy_scope: EndpointPolicyScope,
) -> StorageHttpClient {
    let mut pool_max_idle_per_host = usize::MAX;

    if let Some(cfg) = cfg {
        if cfg.pool_max_idle_per_host != 0 {
            pool_max_idle_per_host = cfg.pool_max_idle_per_host;
        }
    }

    if let Ok(v) = env::var("_DATABEND_INTERNAL_POOL_MAX_IDLE_PER_HOST") {
        if let Ok(v) = v.parse::<usize>() {
            pool_max_idle_per_host = v;
        }
    }

    // Connect timeout default to 30s.
    let mut connect_timeout = 30;
    if let Some(cfg) = cfg {
        if cfg.connect_timeout != 0 {
            connect_timeout = cfg.connect_timeout;
        }
    }

    if let Ok(v) = env::var("_DATABEND_INTERNAL_CONNECT_TIMEOUT") {
        if let Ok(v) = v.parse::<u64>() {
            connect_timeout = v;
        }
    }

    let mut keepalive = 0;

    if let Some(cfg) = cfg {
        if cfg.tcp_keepalive != 0 {
            keepalive = cfg.tcp_keepalive;
        }
    }

    if let Ok(v) = env::var("_DATABEND_INTERNAL_TCP_KEEPALIVE") {
        if let Ok(v) = v.parse::<u64>() {
            keepalive = v;
        }
    }

    get_storage_http_client(
        pool_max_idle_per_host,
        connect_timeout,
        keepalive,
        endpoint_policy_scope,
    )
}

/// init_azblob_operator will init an opendal azblob operator.
///
/// Without the credential chain, the location must carry a complete shared key.
fn init_azblob_operator(
    cfg: &StorageAzblobConfig,
    endpoint_policy_scope: EndpointPolicyScope,
) -> Result<impl Builder> {
    if !allow_credential_chain(cfg.allow_credential_chain, endpoint_policy_scope) {
        check_external_azblob_credential(cfg)?;
    }

    let builder = services::Azblob::default()
        // Endpoint
        .endpoint(&cfg.endpoint_url)
        // Container
        .container(&cfg.container)
        // Root
        .root(&cfg.root)
        // Credential
        .account_name(&cfg.account_name)
        .account_key(&cfg.account_key);

    Ok(builder)
}

fn check_external_azblob_credential(cfg: &StorageAzblobConfig) -> Result<()> {
    if cfg.account_key.is_empty() {
        return Err(Error::new(
            ErrorKind::InvalidInput,
            anyhow!("azblob location requires `account_key`"),
        ));
    }
    // The shared key is only used when the account name is known; OpenDAL
    // derives it from official Azure endpoints only.
    if cfg.account_name.is_empty() && !is_official_azure_endpoint(&cfg.endpoint_url) {
        return Err(Error::new(
            ErrorKind::InvalidInput,
            anyhow!("azblob location requires `account_name` with a custom `endpoint_url`"),
        ));
    }
    Ok(())
}

/// `<account>.<service>.<suffix>` with a known Azure Storage suffix.
pub(crate) fn is_official_azure_endpoint(endpoint: &str) -> bool {
    const KNOWN_ENDPOINT_SUFFIXES: [&str; 3] = [
        "core.windows.net",
        "core.usgovcloudapi.net",
        "core.chinacloudapi.cn",
    ];

    let host = endpoint
        .strip_prefix("https://")
        .or_else(|| endpoint.strip_prefix("http://"))
        .unwrap_or(endpoint);
    let Some((account, rest)) = host.split_once('.') else {
        return false;
    };
    let Some((_service, suffix)) = rest.split_once('.') else {
        return false;
    };
    !account.is_empty() && KNOWN_ENDPOINT_SUFFIXES.contains(&suffix.trim_end_matches('/'))
}

/// init_fs_operator will init a opendal fs operator.
fn init_fs_operator(cfg: &StorageFsConfig) -> Result<impl Builder> {
    let mut builder = services::Fs::default();

    let mut path = cfg.root.clone();
    if !path.starts_with('/') {
        path = env::current_dir().unwrap().join(path).display().to_string();
    }
    builder = builder.root(&path);

    Ok(builder)
}

/// init_gcs_operator will init a opendal gcs operator.
///
/// Without the credential chain, only the `service_account` credential given
/// in the location is used, or none at all.
fn init_gcs_operator(
    cfg: &StorageGcsConfig,
    endpoint_policy_scope: EndpointPolicyScope,
) -> Result<impl Builder> {
    let mut builder = services::Gcs::default()
        .endpoint(&cfg.endpoint_url)
        .bucket(&cfg.bucket)
        .root(&cfg.root);

    if allow_credential_chain(cfg.allow_credential_chain, endpoint_policy_scope) {
        builder = builder.credential(&cfg.credential);
    } else {
        builder = builder.disable_config_load().disable_vm_metadata();
        if cfg.credential.is_empty() {
            builder = builder.allow_anonymous();
        } else {
            builder = builder.credential(&sanitize_gcs_service_account(&cfg.credential)?);
        }
    }

    Ok(builder)
}

/// An explicit setting wins; otherwise only trusted storage may use the
/// ambient credential chain.
fn allow_credential_chain(explicit: Option<bool>, scope: EndpointPolicyScope) -> bool {
    explicit.unwrap_or(scope == EndpointPolicyScope::Trusted)
}

/// Re-encode a base64 service account key with only the fields signing needs.
pub(crate) fn sanitize_gcs_service_account(credential: &str) -> Result<String> {
    let invalid = |reason: &str| {
        Error::new(
            ErrorKind::InvalidInput,
            anyhow!("invalid gcs credential: {reason}"),
        )
    };

    let content = BASE64_STANDARD
        .decode(credential.trim())
        .map_err(|_| invalid("expect base64 encoded service account key json"))?;
    let value: serde_json::Value = serde_json::from_slice(&content)
        .map_err(|_| invalid("expect base64 encoded service account key json"))?;

    if value.get("type").and_then(|v| v.as_str()) != Some("service_account") {
        return Err(invalid("only `service_account` credentials are supported"));
    }
    let field = |name: &str| {
        value
            .get(name)
            .and_then(|v| v.as_str())
            .filter(|v| !v.is_empty())
            .ok_or_else(|| invalid(&format!("missing `{name}`")))
    };

    let sanitized = serde_json::json!({
        "type": "service_account",
        "client_email": field("client_email")?,
        "private_key": field("private_key")?,
    });
    Ok(BASE64_STANDARD.encode(sanitized.to_string()))
}

fn init_ipfs_operator(cfg: &StorageIpfsConfig) -> Result<impl Builder> {
    let builder = services::Ipfs::default()
        .root(&cfg.root)
        .endpoint(&cfg.endpoint_url);

    Ok(builder)
}

fn init_http_operator(cfg: &StorageHttpConfig) -> Result<(impl Builder, ImmutableIndexLayer)> {
    let builder = services::Http::default()
        // Endpoint.
        .endpoint(&cfg.endpoint_url);

    // HTTP Service is read-only and doesn't support list operation.
    // ImmutableIndexLayer will build an in-memory immutable index for it.
    let mut immutable_layer = ImmutableIndexLayer::default();
    let files: Vec<String> = cfg
        .paths
        .iter()
        .map(|v| v.trim_start_matches('/').to_string())
        .collect();
    // TODO: should be replace by `immutable_layer.extend_iter()` after fix
    for i in files {
        immutable_layer.insert(i);
    }

    Ok((builder, immutable_layer))
}

/// init_memory_operator will init a opendal memory operator.
fn init_memory_operator() -> Result<impl Builder> {
    let builder = services::Memory::default();

    Ok(builder)
}

/// init_s3_operator will init a opendal s3 operator with input s3 config.
fn init_s3_operator(
    cfg: &StorageS3Config,
    endpoint_policy_scope: EndpointPolicyScope,
) -> Result<impl Builder> {
    if endpoint_policy_scope == EndpointPolicyScope::External && !is_valid_s3_region(&cfg.region) {
        return Err(Error::new(
            ErrorKind::InvalidInput,
            anyhow!(
                "invalid s3 region {:?}: expect a single DNS label of ASCII letters, digits, '-' or '_'",
                cfg.region
            ),
        ));
    }

    let mut builder = services::S3::default()
        // Endpoint.
        .endpoint(&cfg.endpoint_url)
        // Bucket.
        .bucket(&cfg.bucket);

    // Region
    if !cfg.region.is_empty() {
        builder = builder.region(&cfg.region);
    } else if let Ok(region) = env::var("AWS_REGION") {
        // Try to load region from env if not set.
        builder = builder.region(&region);
    } else {
        // FIXME: we should return error here but keep those logic for compatibility.
        warn!(
            "Region is not specified for S3 storage, we will attempt to load it from profiles. If it is still not found, we will use the default region of `us-east-1`."
        );
        builder = builder.region("us-east-1");
    }

    // Always enable versioning support.
    builder = builder.enable_versioning(true);

    // Credential.
    builder = builder
        .access_key_id(&cfg.access_key_id)
        .secret_access_key(&cfg.secret_access_key)
        .session_token(&cfg.security_token)
        .role_arn(&cfg.role_arn)
        .external_id(&cfg.external_id)
        // It's safe to allow anonymous since opendal will perform the check first.
        .allow_anonymous()
        // Root.
        .root(&cfg.root);

    if cfg.storage_class != S3StorageClass::Standard {
        // Apply S3 storage class to the operator.
        // Note: Some S3-compatible storage systems (e.g., MinIO) may not support
        // AWS S3 storage classes and will fail during PutObject operations.
        builder = builder.default_storage_class(cfg.storage_class.to_string().as_ref())
    }

    // When a role is configured we must allow the credential chain so AWS can assume it,
    // otherwise we should disable the credential chain for security.
    let allow_credential_chain = cfg
        .allow_credential_chain
        .unwrap_or(!cfg.role_arn.is_empty());

    // Disallowing the credential chain forces unsigned or fully explicit access.
    if !allow_credential_chain {
        builder = builder.disable_config_load().disable_ec2_metadata();
    } else if let Some(global) = CredentialChainConfig::try_get() {
        // Apply global limits to the credential chain.
        if global.disable_config_load {
            builder = builder.disable_config_load();
        }
        if global.disable_instance_profile {
            builder = builder.disable_ec2_metadata();
        }
    }

    // If credential loading is disabled and no credentials are provided, use unsigned requests.
    // This allows accessing public buckets reliably in environments where signing could be rejected.
    if !allow_credential_chain
        && cfg.access_key_id.is_empty()
        && cfg.secret_access_key.is_empty()
        && cfg.security_token.is_empty()
        && cfg.role_arn.is_empty()
    {
        // Allow anonymous is actually forcing unsigned requests in OpenDAL.
        builder = builder.allow_anonymous();
    }

    // Enable virtual host style
    if cfg.enable_virtual_host_style {
        builder = builder.enable_virtual_host_style();
    }

    Ok(builder)
}

/// Empty, or one DNS label such as `us-east-1`.
pub(crate) fn is_valid_s3_region(region: &str) -> bool {
    let bytes = region.as_bytes();
    bytes.is_empty()
        || (bytes.len() <= 63
            && bytes[0].is_ascii_alphanumeric()
            && bytes[bytes.len() - 1].is_ascii_alphanumeric()
            && bytes
                .iter()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')))
}

/// init_obs_operator will init a opendal obs operator with input obs config.
fn init_obs_operator(cfg: &StorageObsConfig) -> Result<impl Builder> {
    let builder = services::Obs::default()
        // Endpoint
        .endpoint(&cfg.endpoint_url)
        // Bucket
        .bucket(&cfg.bucket)
        // Root
        .root(&cfg.root)
        // Credential
        .access_key_id(&cfg.access_key_id)
        .secret_access_key(&cfg.secret_access_key);

    Ok(builder)
}

/// init_oss_operator will init an opendal OSS operator with input oss config.
fn init_oss_operator(cfg: &StorageOssConfig) -> Result<impl Builder> {
    let mut builder = services::Oss::default()
        .endpoint(&cfg.endpoint_url)
        .presign_endpoint(&cfg.presign_endpoint_url)
        .access_key_id(&cfg.access_key_id)
        .access_key_secret(&cfg.access_key_secret)
        .bucket(&cfg.bucket)
        .root(&cfg.root)
        .role_arn(&cfg.role_arn)
        .server_side_encryption(&cfg.server_side_encryption)
        .server_side_encryption_key_id(&cfg.server_side_encryption_key_id);

    // When role_arn is set, we should not force anonymous access so that
    // the credential chain can assume the role.
    if cfg.role_arn.is_empty() && cfg.access_key_id.is_empty() && cfg.access_key_secret.is_empty() {
        builder = builder.allow_anonymous();
    }

    Ok(builder)
}

/// init_webhdfs_operator will init a WebHDFS operator
fn init_webhdfs_operator(v: &StorageWebhdfsConfig) -> Result<impl Builder> {
    let mut builder = services::Webhdfs::default()
        .endpoint(&v.endpoint_url)
        .root(&v.root)
        .delegation(&v.delegation)
        .user_name(&v.user_name);

    if v.disable_list_batch {
        builder = builder.disable_list_batch();
    }

    Ok(builder)
}

/// init_cos_operator will init an opendal COS operator with input oss config.
fn init_cos_operator(cfg: &StorageCosConfig) -> Result<impl Builder> {
    let builder = services::Cos::default()
        .endpoint(&cfg.endpoint_url)
        .secret_id(&cfg.secret_id)
        .secret_key(&cfg.secret_key)
        .bucket(&cfg.bucket)
        .root(&cfg.root);

    Ok(builder)
}

/// init_huggingface_operator will init an opendal operator with input config.
fn init_huggingface_operator(cfg: &StorageHuggingfaceConfig) -> Result<impl Builder> {
    let builder = services::Huggingface::default()
        .repo_type(&cfg.repo_type)
        .repo_id(&cfg.repo_id)
        .revision(&cfg.revision)
        .token(&cfg.token)
        .root(&cfg.root);

    Ok(builder)
}

/// Retry hook of every Databend operator: counts retries in the node-wide metric and, when
/// the operator is observed, in the caller's [`RetryStats`].
pub struct DatabendRetryInterceptor {
    retry_stats: Option<Arc<RetryStats>>,
}

impl DatabendRetryInterceptor {
    pub fn new(retry_stats: Option<Arc<RetryStats>>) -> Self {
        Self { retry_stats }
    }
}

impl RetryInterceptor for DatabendRetryInterceptor {
    fn intercept(&self, err: &opendal::Error, dur: Duration) {
        let labels = vec![("err", err.kind().to_string())];
        METRIC_OPENDAL_RETRIES_COUNT.get_or_create(&labels).inc();
        if let Some(stats) = &self.retry_stats {
            stats.record_retry(err.kind());
        }
        warn!(
            target: "opendal::layers::retry",
            "will retry after {:.2}s because: {:?}",
            dur.as_secs_f64(), err)
    }
}

/// DataOperator is the operator to access persist data services.
///
/// # Notes
///
/// All data accessed via this operator will be persisted.
#[derive(Clone, Debug)]
pub struct DataOperator {
    operator: Operator,
    spill_operator: Operator,
    params: StorageParams,
    spill_params: Option<StorageParams>,
    /// What `spill_operator` was built from: `spill_params`, or `params` with the storage class
    /// forced to Standard.
    spill_storage_params: StorageParams,
}

impl DataOperator {
    /// Get the operator from PersistOperator
    pub fn operator(&self) -> Operator {
        self.operator.clone()
    }

    pub fn spill_operator(&self) -> Operator {
        self.spill_operator.clone()
    }

    pub fn spill_params(&self) -> Option<&StorageParams> {
        self.spill_params.as_ref()
    }

    /// A fresh operator on the spill store whose retries are counted in `stats`, for activities
    /// that must detect throttling of their own requests. Not cached: build one per activity,
    /// not per request.
    ///
    /// An in-memory spill store is process state owned by `spill_operator` and cannot be opened
    /// twice; it is returned as is, and `stats` stays at zero since memory never throttles. A
    /// local spill directory never throttles either and is returned as is.
    pub fn observed_spill_operator(&self, stats: Arc<RetryStats>) -> Result<Operator> {
        if matches!(
            self.spill_storage_params,
            StorageParams::Memory | StorageParams::Fs(_)
        ) {
            return Ok(self.spill_operator.clone());
        }
        init_operator_observed(&self.spill_storage_params, stats)
    }

    pub fn params(&self) -> StorageParams {
        self.params.clone()
    }

    #[async_backtrace::framed]
    pub async fn init(
        conf: &StorageConfig,
        spill_params: Option<StorageParams>,
    ) -> databend_common_exception::Result<()> {
        CredentialChainConfig::init(CredentialChainConfig {
            disable_config_load: conf.disable_config_load,
            disable_instance_profile: conf.disable_instance_profile,
        })?;
        GlobalInstance::set(Self::try_create(conf, spill_params).await?);

        Ok(())
    }

    #[async_backtrace::framed]
    async fn try_create(
        conf: &StorageConfig,
        spill_params: Option<StorageParams>,
    ) -> databend_common_exception::Result<DataOperator> {
        let data_params = conf.params.clone();
        let operator = match &data_params {
            StorageParams::Memory => {
                init_operator_uncached(&data_params, EndpointPolicyScope::Trusted)?
            }
            _ => init_operator(&data_params)?,
        };
        check_operator(&operator, &data_params).await?;

        // Init spill operator
        let mut params = spill_params.as_ref().unwrap_or(&conf.params).clone();
        // Always use Standard storage class if spill to s3 object storage
        set_s3_storage_class(&mut params, S3StorageClass::Standard);
        // `init_operator` rejects fs; a local directory is allowed only as spill storage.
        let spill_operator = match &params {
            StorageParams::Fs(cfg) => build_operator(
                init_fs_operator(cfg)?,
                None,
                EndpointPolicyScope::Trusted,
                None,
            )?,
            StorageParams::Memory => init_operator_uncached(&params, EndpointPolicyScope::Trusted)?,
            _ => init_operator(&params)?,
        };
        check_operator(&spill_operator, &params).await?;

        Ok(DataOperator {
            operator,
            params: data_params,
            spill_operator,
            spill_params,
            spill_storage_params: params,
        })
    }

    /// Check license must be run after license manager setup.
    pub async fn check_license(&self) -> databend_common_exception::Result<()> {
        if self.params.need_encryption_feature() {
            get_storage_encryption_handler().check_license().await?;
        }
        Ok(())
    }

    pub fn instance() -> DataOperator {
        GlobalInstance::get()
    }
}

pub async fn check_operator(
    operator: &Operator,
    params: &StorageParams,
) -> databend_common_exception::Result<()> {
    // OpenDAL will send a real request to underlying storage to check whether it works or not.
    // If this check failed, it's highly possible that the users have configured it wrongly.
    //
    // Make sure the check is called inside GlobalIORuntime to prevent
    // IO hang on reuse connection.
    let op = operator.clone();

    GlobalIORuntime::instance()
        .spawn(async move {
            let res = op.stat("databend_storage_checker").await;
            match res {
                Ok(_) => Ok(()),
                Err(e) if e.kind() == opendal::ErrorKind::NotFound => Ok(()),
                Err(e) => Err(e),
            }
        })
        .await
        .expect("join must succeed")
        .map_err(|cause| {
            ErrorCode::StorageUnavailable(format!(
                "current configured storage is not valid: config: {:?}, cause: {cause}",
                params
            ))
        })
}

pub trait OperatorRegistry: Send + Sync {
    fn get_operator_path<'a>(&self, _location: &'a str) -> Result<(Operator, &'a str)>;
}

impl OperatorRegistry for Operator {
    fn get_operator_path<'a>(&self, location: &'a str) -> Result<(Operator, &'a str)> {
        Ok((self.clone(), location))
    }
}

impl OperatorRegistry for DataOperator {
    fn get_operator_path<'a>(&self, location: &'a str) -> Result<(Operator, &'a str)> {
        Ok((self.operator.clone(), location))
    }
}

/// Monotonic refresh and hard-expiration deadlines for vended Iceberg storage credentials.
#[derive(Clone, Copy, Debug)]
pub struct IcebergPropsExpiry {
    pub refresh_at: std::time::Instant,
    pub expires_at: std::time::Instant,
}

/// Refreshes vended Iceberg storage properties (e.g. AWS STS session tokens or GCS OAuth2 tokens)
/// before or upon token expiration.
#[async_trait::async_trait]
pub trait IcebergPropsRefresher: Send + Sync {
    async fn refresh_props(
        &self,
    ) -> Result<(
        std::collections::HashMap<String, String>,
        Option<IcebergPropsExpiry>,
    )>;
}

struct IcebergOperatorState {
    props: std::collections::HashMap<String, String>,
    operators: std::collections::HashMap<String, Operator>,
    expiry: Option<IcebergPropsExpiry>,
}

pub struct IcebergFileIO {
    scheme: String,
    state: Arc<parking_lot::RwLock<IcebergOperatorState>>,
    /// Host of the table location. Azure paths name their endpoint host, and
    /// paths must be on the table location's host.
    table_host: Option<String>,
    /// `storage.allow_insecure`; without it, the node's default credentials
    /// are only loaded for official endpoints.
    allow_insecure: bool,
    refresher: Option<Arc<dyn IcebergPropsRefresher>>,
    refreshing: Arc<std::sync::atomic::AtomicBool>,
    blocking_refresh_lock: Arc<parking_lot::Mutex<()>>,
}

impl IcebergFileIO {
    pub fn new(file_io: iceberg::io::FileIO, table_location: &str) -> Self {
        let (scheme, props, _extensions) = file_io.into_builder().into_parts();
        let table_host = url::Url::parse(table_location)
            .ok()
            .and_then(|url| url.host_str().map(str::to_string));
        Self::from_parts(
            scheme,
            props,
            table_host,
            crate::StorageSecurityRegistry::allow_insecure(),
        )
    }

    pub fn with_props_refresher(
        mut self,
        expiry: Option<IcebergPropsExpiry>,
        refresher: Arc<dyn IcebergPropsRefresher>,
    ) -> Self {
        self.state.write().expiry = expiry;
        self.refresher = Some(refresher);
        self
    }

    fn from_parts(
        scheme: String,
        props: std::collections::HashMap<String, String>,
        table_host: Option<String>,
        allow_insecure: bool,
    ) -> Self {
        Self {
            scheme,
            state: Arc::new(parking_lot::RwLock::new(IcebergOperatorState {
                props,
                operators: std::collections::HashMap::new(),
                expiry: None,
            })),
            table_host,
            allow_insecure,
            refresher: None,
            refreshing: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            blocking_refresh_lock: Arc::new(parking_lot::Mutex::new(())),
        }
    }

    fn ensure_fresh_props(&self) -> Result<()> {
        let Some(refresher) = &self.refresher else {
            return Ok(());
        };
        let Some(expiry) = self.state.read().expiry else {
            return Ok(());
        };
        let now = std::time::Instant::now();
        if now >= expiry.expires_at {
            return self.refresh_expired_blocking(refresher);
        }
        if now >= expiry.refresh_at {
            self.spawn_background_refresh_if_due(refresher);
        }
        Ok(())
    }

    fn refresh_expired_blocking(&self, refresher: &Arc<dyn IcebergPropsRefresher>) -> Result<()> {
        // Wrap BOTH lock acquisition and channel wait in `block_in_place` on multi-thread Tokio
        // runtimes, and run the HTTP catalog refresh on a dedicated thread/runtime so concurrent
        // expired callers on `GlobalQueryRuntime` can never starve the runtime polling the refresh.
        let run_sync = || -> Result<()> {
            let _guard = self.blocking_refresh_lock.lock();
            if self
                .state
                .read()
                .expiry
                .is_none_or(|e| std::time::Instant::now() < e.expires_at)
            {
                return Ok(());
            }

            let refresher = refresher.clone();
            let (tx, rx) = std::sync::mpsc::sync_channel(1);
            databend_common_base::runtime::Thread::spawn(move || {
                let res = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| Error::other(e.to_string()))
                    .and_then(|rt| rt.block_on(refresher.refresh_props()));
                let _ = tx.send(res);
            });

            let (new_props, next_expiry) = rx.recv().map_err(|e| {
                Error::other(format!(
                    "IcebergFileIO credential refresh worker aborted: {e}"
                ))
            })??;

            let mut state = self.state.write();
            state.props = new_props;
            state.expiry = next_expiry;
            state.operators.clear();
            Ok(())
        };

        match tokio::runtime::Handle::try_current() {
            Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(run_sync)
            }
            _ => run_sync(),
        }
    }

    fn spawn_background_refresh_if_due(&self, refresher: &Arc<dyn IcebergPropsRefresher>) {
        let Some(query_rt) = GlobalQueryRuntime::try_runtime() else {
            return;
        };
        if self
            .refreshing
            .compare_exchange(
                false,
                true,
                std::sync::atomic::Ordering::AcqRel,
                std::sync::atomic::Ordering::Relaxed,
            )
            .is_err()
        {
            return;
        }
        let refresher = refresher.clone();
        let state = self.state.clone();
        let refreshing = self.refreshing.clone();
        drop(query_rt.spawn(async move {
            match refresher.refresh_props().await {
                Ok((new_props, next_expiry)) => {
                    let mut guard = state.write();
                    guard.props = new_props;
                    guard.expiry = next_expiry;
                    guard.operators.clear();
                }
                Err(err) => {
                    warn!("failed to refresh IcebergFileIO vended credentials early: {err}");
                    let mut guard = state.write();
                    if let Some(mut exp) = guard.expiry {
                        let retry = std::time::Instant::now() + Duration::from_secs(30);
                        exp.refresh_at = exp.expires_at.min(retry);
                        guard.expiry = Some(exp);
                    }
                }
            }
            refreshing.store(false, std::sync::atomic::Ordering::Release);
        }));
    }

    fn validate_s3_credentials(props: &std::collections::HashMap<String, String>) -> Result<()> {
        let has_access_key = props.contains_key("s3.access-key-id");
        let has_secret_key = props.contains_key("s3.secret-access-key");
        let has_session_token = props.contains_key("s3.session-token");

        if has_access_key != has_secret_key {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "s3.access-key-id and s3.secret-access-key must be configured together",
            ));
        }

        if has_session_token && !(has_access_key && has_secret_key) {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "s3.session-token requires s3.access-key-id and s3.secret-access-key",
            ));
        }

        Ok(())
    }

    /// Maps the iceberg file IO properties of the table's storage service to
    /// OpenDAL options. As in iceberg-rust's own FileIO, the properties of
    /// other storage services are ignored, so an `s3.endpoint` never becomes
    /// the endpoint of a GCS table.
    fn insert_opendal_props(
        &self,
        props: &std::collections::HashMap<String, String>,
        opendal_config: &mut std::collections::HashMap<String, String>,
    ) -> Result<()> {
        match iceberg_storage_kind(&self.scheme) {
            "s3" => Self::insert_s3_props(props, opendal_config)?,
            "gcs" => Self::insert_gcs_props(props, opendal_config),
            "oss" => Self::insert_oss_props(props, opendal_config),
            "abfs" | "abfss" | "wasb" | "wasbs" => Self::insert_azure_props(props, opendal_config),
            _ => {}
        }
        Ok(())
    }

    fn insert_s3_props(
        props: &std::collections::HashMap<String, String>,
        opendal_config: &mut std::collections::HashMap<String, String>,
    ) -> Result<()> {
        Self::validate_s3_credentials(props)?;

        let has_s3_credentials = props.contains_key("s3.access-key-id")
            || props.contains_key("s3.secret-access-key")
            || props.contains_key("s3.session-token");

        for (key, value) in props {
            let opendal_key = match key.as_str() {
                "s3.endpoint" => Some("endpoint"),
                "s3.access-key-id" => Some("access_key_id"),
                "s3.secret-access-key" => Some("secret_access_key"),
                "s3.region" | "client.region" => Some("region"),
                "s3.session-token" => Some("session_token"),
                "aws_access_key_id" => {
                    if has_s3_credentials {
                        None
                    } else {
                        Some("access_key_id")
                    }
                }
                "aws_secret_access_key" => {
                    if has_s3_credentials {
                        None
                    } else {
                        Some("secret_access_key")
                    }
                }
                "aws_session_token" | "aws_token" | "token" => {
                    if has_s3_credentials {
                        None
                    } else {
                        Some("session_token")
                    }
                }
                "aws_region" | "region_name" => {
                    if props.contains_key("s3.region") || props.contains_key("client.region") {
                        None
                    } else {
                        Some("region")
                    }
                }
                "aws_server_side_encryption" => Some("server_side_encryption"),
                "aws_sse_kms_key_id" => Some("server_side_encryption_aws_kms_key_id"),
                "aws_sse_customer_key_base64" => Some("server_side_encryption_customer_key"),
                "aws_checksum_algorithm" => Some("checksum_algorithm"),
                "aws_request_payer" => Some("request_payer"),
                "aws_bucket" | "aws_bucket_name" | "bucket_name" => None,
                "s3.path-style-access" => {
                    let enable_virtual_host_style = !is_truthy(value);
                    opendal_config.insert(
                        "enable_virtual_host_style".to_string(),
                        enable_virtual_host_style.to_string(),
                    );
                    None
                }
                // As in iceberg-rust's FileIO, these turn off loading the
                // node's default credentials.
                "s3.disable-ec2-metadata" | "s3.disable-config-load" => {
                    if is_truthy(value) {
                        let opendal_key = match key.as_str() {
                            "s3.disable-ec2-metadata" => "disable_ec2_metadata",
                            _ => "disable_config_load",
                        };
                        opendal_config.insert(opendal_key.to_string(), "true".to_string());
                    }
                    None
                }
                "s3.allow-anonymous" => {
                    if is_truthy(value) {
                        opendal_config.insert("allow_anonymous".to_string(), "true".to_string());
                    }
                    None
                }
                // Like iceberg-rust's own FileIO, other properties are not
                // passed on as raw OpenDAL options.
                _ => None,
            };

            if let Some(opendal_key) = opendal_key {
                opendal_config.insert(opendal_key.to_string(), value.clone());
            }
        }
        Ok(())
    }

    /// The GCS options iceberg-rust's FileIO reads, plus Iceberg REST vended
    /// `gcs.oauth2.token` and Databend's `gcs.credentials` and `gcs.project-id`.
    fn insert_gcs_props(
        props: &std::collections::HashMap<String, String>,
        opendal_config: &mut std::collections::HashMap<String, String>,
    ) {
        let enabled = |key: &str| props.get(key).is_some_and(|v| is_truthy(v));
        let credential = props
            .get("gcs.credentials-json")
            .or_else(|| props.get("gcs.credentials"));
        if let Some(credential) = credential {
            opendal_config.insert("credential".to_string(), credential.clone());
        }
        if let Some(token) = props
            .get("gcs.oauth2.token")
            .or_else(|| props.get("gcs.token"))
        {
            opendal_config.insert("token".to_string(), token.clone());
        }
        for (key, opendal_key) in [
            ("gcs.service.path", "endpoint"),
            ("gcs.project-id", "project_id"),
        ] {
            if let Some(value) = props.get(key) {
                opendal_config.insert(opendal_key.to_string(), value.clone());
            }
        }
        let no_auth = props.contains_key("gcs.no-auth");
        for (enabled, opendal_key) in [
            (no_auth || enabled("gcs.allow-anonymous"), "allow_anonymous"),
            (
                no_auth || enabled("gcs.disable-vm-metadata"),
                "disable_vm_metadata",
            ),
            (
                no_auth || enabled("gcs.disable-config-load"),
                "disable_config_load",
            ),
        ] {
            if enabled {
                opendal_config.insert(opendal_key.to_string(), "true".to_string());
            }
        }
    }

    /// The OSS options iceberg-rust's FileIO reads.
    fn insert_oss_props(
        props: &std::collections::HashMap<String, String>,
        opendal_config: &mut std::collections::HashMap<String, String>,
    ) {
        for (key, opendal_key) in [
            ("oss.endpoint", "endpoint"),
            ("oss.access-key-id", "access_key_id"),
            ("oss.access-key-secret", "access_key_secret"),
        ] {
            if let Some(value) = props.get(key) {
                opendal_config.insert(opendal_key.to_string(), value.clone());
            }
        }
    }

    /// The Azure credential options. The endpoint comes from the location.
    fn insert_azure_props(
        props: &std::collections::HashMap<String, String>,
        opendal_config: &mut std::collections::HashMap<String, String>,
    ) {
        for (key, value) in props {
            let opendal_key = match key.as_str() {
                "adls.account-name" | "azure.account-name" => "account_name",
                "adls.account-key" | "azure.account-key" => "account_key",
                "adls.sas-token" | "azure.sas-token" => "sas_token",
                "adls.tenant-id" => "tenant_id",
                "adls.client-id" => "client_id",
                "adls.client-secret" => "client_secret",
                "adls.authority-host" => "authority_host",
                _ => continue,
            };
            opendal_config.insert(opendal_key.to_string(), value.clone());
        }
    }

    fn parse_location_authority<'a>(
        &self,
        location: &'a str,
    ) -> Result<(url::Url, &'a str, usize)> {
        let url = url::Url::parse(location)
            .map_err(|e| Error::new(ErrorKind::InvalidInput, e.to_string()))?;

        let scheme = url.scheme();
        if iceberg_storage_kind(scheme) != iceberg_storage_kind(&self.scheme) {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                format!(
                    "iceberg location {location} does not match the table storage scheme `{}`",
                    self.scheme
                ),
            ));
        }

        let is_local_scheme = matches!(scheme, "file" | "memory" | "");
        if is_local_scheme {
            let prefix_len = if location.starts_with("file://") {
                7
            } else if location.starts_with("memory://") {
                9
            } else {
                0
            };
            Ok((url, &location[..prefix_len], prefix_len))
        } else {
            let _ = url
                .host_str()
                .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "missing bucket in URL"))?;
            let authority_start = scheme.len() + 3;
            let (authority_end, relative_path_pos) = match location[authority_start..].find('/') {
                Some(i) => (authority_start + i, authority_start + i + 1),
                None => (location.len(), location.len()),
            };
            Ok((url, &location[..authority_end], relative_path_pos))
        }
    }

    fn layer_operator(&self, op: Operator) -> Operator {
        let mut ob = op.layer(build_timeout_layer(None));
        if let Some(io_rt) = GlobalIORuntime::try_instance() {
            ob = ob.layer(
                RuntimeLayer::new(io_rt).with_presign_runtime(GlobalQueryRuntime::try_runtime()),
            );
        }
        let ob = ob.layer(FaultInjectionLayer);
        let scope = if self.allow_insecure {
            EndpointPolicyScope::Trusted
        } else {
            EndpointPolicyScope::External
        };
        finish_operator_layers(ob, None, scope, None)
    }

    fn build_operator(&self, location: &str) -> Result<(Operator, usize)> {
        self.ensure_fresh_props()?;

        let (url, cache_key, relative_path_pos) = self.parse_location_authority(location)?;
        if let Some(op) = self.state.read().operators.get(cache_key).cloned() {
            return Ok((op, relative_path_pos));
        }

        let mut guard = self.state.write();
        if let Some(op) = guard.operators.get(cache_key).cloned() {
            return Ok((op, relative_path_pos));
        }

        let (opendal_scheme, opendal_config) =
            self.opendal_config_from_url(&url, location, &guard.props)?;
        let op = crate::operator_cache::get_operator_cache().get_or_create_iceberg(
            opendal_scheme,
            self.allow_insecure,
            opendal_config,
            |scheme, cfg| {
                let raw_op =
                    Operator::via_iter(scheme, cfg).map_err(|e| Error::other(e.to_string()))?;
                Ok(self.layer_operator(raw_op))
            },
        )?;
        guard.operators.insert(cache_key.to_string(), op.clone());

        Ok((op, relative_path_pos))
    }

    /// The OpenDAL service and options for `location`, and where the path
    /// relative to the operator root starts in it.
    #[cfg(test)]
    fn opendal_config(
        &self,
        location: &str,
    ) -> Result<(
        opendal::Scheme,
        std::collections::HashMap<String, String>,
        usize,
    )> {
        let (url, _, relative_path_pos) = self.parse_location_authority(location)?;
        let props = self.state.read().props.clone();
        let (scheme, config) = self.opendal_config_from_url(&url, location, &props)?;
        Ok((scheme, config, relative_path_pos))
    }

    fn opendal_config_from_url(
        &self,
        url: &url::Url,
        location: &str,
        props: &std::collections::HashMap<String, String>,
    ) -> Result<(opendal::Scheme, std::collections::HashMap<String, String>)> {
        let scheme = url.scheme();
        let is_local_scheme = matches!(scheme, "file" | "memory" | "");
        let bucket = if is_local_scheme {
            None
        } else {
            Some(
                url.host_str()
                    .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "missing bucket in URL"))?,
            )
        };

        let mut opendal_config: std::collections::HashMap<String, String> =
            std::collections::HashMap::new();

        if let Some(bucket) = bucket {
            opendal_config.insert("bucket".to_string(), bucket.to_string());
        }

        self.insert_opendal_props(props, &mut opendal_config)?;

        // Azdls names the container `filesystem` and needs the account endpoint; both are in
        // the location (`abfss://<filesystem>@<host>/...`), as iceberg-rust's own Azdls
        // storage reads them.
        //
        // The endpoint comes from the path, so paths must be on the table
        // location's host.
        if matches!(scheme, "abfs" | "abfss" | "wasb" | "wasbs") {
            let host = url.host_str().unwrap_or_default();
            let table_host = self.table_host.as_deref().unwrap_or_default();
            if host.is_empty() || !host.eq_ignore_ascii_case(table_host) {
                return Err(Error::new(
                    ErrorKind::InvalidInput,
                    format!(
                        "iceberg location {location} is not on the table location host `{table_host}`"
                    ),
                ));
            }
            if !url.username().is_empty() {
                opendal_config.insert("filesystem".to_string(), url.username().to_string());
            }
            let http = match scheme {
                "abfs" | "wasb" => "http",
                _ => "https",
            };
            opendal_config.insert("endpoint".to_string(), format!("{http}://{host}"));
        }

        let opendal_scheme = match self.scheme.as_str() {
            "s3" | "s3a" => opendal::Scheme::S3,
            "gs" | "gcs" => opendal::Scheme::Gcs,
            "oss" => opendal::Scheme::Oss,
            "abfs" | "abfss" | "wasb" | "wasbs" => opendal::Scheme::Azdls,
            "memory" => opendal::Scheme::Memory,
            _ => {
                return Err(Error::new(
                    ErrorKind::Unsupported,
                    format!("unsupported iceberg scheme: {}", self.scheme),
                ));
            }
        };

        if !self.allow_insecure {
            disable_default_credentials(opendal_scheme, &mut opendal_config)?;
        }
        Ok((opendal_scheme, opendal_config))
    }
}

/// With an endpoint that is not an official one, turns off loading the node's
/// default credentials in OpenDAL's S3 and GCS services. OpenDAL's OSS and
/// Azdls services cannot turn it off, so they need the credentials they use
/// before the default ones.
fn disable_default_credentials(
    scheme: opendal::Scheme,
    config: &mut std::collections::HashMap<String, String>,
) -> Result<()> {
    use crate::external_catalog_policy::CloudService;
    use crate::external_catalog_policy::is_official_endpoint;

    let has = |config: &std::collections::HashMap<String, String>, key: &str| {
        config.get(key).is_some_and(|v| !v.is_empty())
    };
    let Some(endpoint) = config.get("endpoint").cloned() else {
        return Ok(());
    };
    let (service, disable_keys): (_, &[&str]) = match scheme {
        opendal::Scheme::S3 => (CloudService::Aws, &[
            "disable_config_load",
            "disable_ec2_metadata",
        ]),
        opendal::Scheme::Gcs => (CloudService::Gcs, &[
            "disable_config_load",
            "disable_vm_metadata",
        ]),
        opendal::Scheme::Oss => (CloudService::Oss, &[]),
        opendal::Scheme::Azdls => (CloudService::Azure, &[]),
        _ => return Ok(()),
    };
    if is_official_endpoint(service, &endpoint) {
        return Ok(());
    }
    for key in disable_keys {
        config.insert(key.to_string(), "true".to_string());
    }
    let explicit = match scheme {
        opendal::Scheme::Oss => has(config, "access_key_id") && has(config, "access_key_secret"),
        opendal::Scheme::Azdls => {
            has(config, "sas_token")
                || (has(config, "account_name") && has(config, "account_key"))
                || ["client_id", "client_secret", "tenant_id", "authority_host"]
                    .iter()
                    .all(|key| has(config, key))
        }
        _ => true,
    };
    if !explicit {
        return Err(Error::new(
            ErrorKind::PermissionDenied,
            format!(
                "iceberg endpoint {endpoint} without explicit credentials is not allowed, set the credentials in the catalog options or set storage.allow_insecure to enable it"
            ),
        ));
    }
    Ok(())
}

/// Schemes that name the same storage service share a kind. Azure schemes
/// differ in transport (`abfs` is plain HTTP, `abfss` is HTTPS), so each one is
/// its own kind.
fn iceberg_storage_kind(scheme: &str) -> &str {
    match scheme {
        "s3" | "s3a" => "s3",
        "gs" | "gcs" => "gcs",
        "file" | "" => "file",
        other => other,
    }
}

/// Same values as iceberg-rust accepts for boolean file IO properties.
fn is_truthy(value: &str) -> bool {
    ["true", "t", "1", "on"].contains(&value.to_lowercase().as_str())
}

impl OperatorRegistry for IcebergFileIO {
    fn get_operator_path<'a>(&self, location: &'a str) -> Result<(Operator, &'a str)> {
        let (op, pos) = self.build_operator(location)?;
        Ok((op, &location[pos..]))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    use base64::Engine;
    use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
    use databend_common_meta_app::storage::StorageAzblobConfig;
    use databend_common_meta_app::storage::StorageGcsConfig;
    use databend_common_meta_app::storage::StorageParams;
    use databend_common_meta_app::storage::StorageS3Config;
    use opendal::Error;
    use opendal::ErrorKind;
    use opendal::layers::RetryInterceptor;

    use super::DataOperator;
    use super::DatabendRetryInterceptor;
    use super::IcebergFileIO;
    use super::init_operator;
    use super::init_operator_observed;
    use crate::EndpointPolicyScope;
    use crate::RetryStats;
    use crate::StorageConfig;

    #[test]
    fn retry_interceptor_updates_only_its_observation_scope() {
        let first = Arc::new(RetryStats::default());
        let second = Arc::new(RetryStats::default());
        let interceptor = DatabendRetryInterceptor::new(Some(first.clone()));
        let throttled = Error::new(ErrorKind::RateLimited, "test throttling");
        // How OSS, COS, OBS and Azure throttling reaches the retry layer: a temporary
        // `Unexpected` error with no `RateLimited` classification.
        let other = Error::new(ErrorKind::Unexpected, "test failure").set_temporary();

        interceptor.intercept(&other, Duration::ZERO);
        assert_eq!(first.retried(), 1);
        assert_eq!(first.rate_limited(), 0);
        interceptor.intercept(&throttled, Duration::ZERO);
        assert_eq!(first.retried(), 2);
        assert_eq!(first.rate_limited(), 1);
        assert_eq!(second.retried(), 0);
        assert_eq!(second.rate_limited(), 0);

        DatabendRetryInterceptor::new(None).intercept(&throttled, Duration::ZERO);
        assert_eq!(first.retried(), 2);
        assert_eq!(first.rate_limited(), 1);
    }

    #[test]
    fn iceberg_file_io_does_not_mix_catalog_token_with_explicit_s3_credentials() {
        let file_io = IcebergFileIO::from_parts(
            "s3".to_string(),
            HashMap::from([
                ("aws_access_key_id".to_string(), "glue_access".to_string()),
                (
                    "aws_secret_access_key".to_string(),
                    "glue_secret".to_string(),
                ),
                ("aws_session_token".to_string(), "glue_token".to_string()),
                ("region_name".to_string(), "us-east-1".to_string()),
                (
                    "s3.endpoint".to_string(),
                    "http://localhost:9000".to_string(),
                ),
                ("s3.access-key-id".to_string(), "s3_access".to_string()),
                ("s3.secret-access-key".to_string(), "s3_secret".to_string()),
            ]),
            None,
            false,
        );

        let res = file_io.build_operator("s3://bucket/path/to/file.parquet");

        assert!(res.is_ok(), "operator build failed: {:?}", res.err());
        let (_, path_pos) = res.unwrap();
        assert_eq!(path_pos, "s3://bucket/".len());
    }

    #[test]
    fn iceberg_file_io_azdls_path_skips_filesystem_in_authority() {
        for prefix in [
            "abfss://myfs@myaccount.dfs.core.windows.net/",
            "abfss://myfs@onelake.dfs.fabric.microsoft.com/",
        ] {
            let file_io = azdls_file_io(&format!("{prefix}lakehouse/Tables/ns/t"));
            let location = format!("{prefix}lakehouse/Tables/ns/t/data/file.parquet");
            let res = file_io.build_operator(&location);

            assert!(res.is_ok(), "operator build failed: {:?}", res.err());
            let (op, path_pos) = res.unwrap();
            assert_eq!(path_pos, prefix.len());
            assert_eq!(op.info().name(), "myfs");
        }
    }

    fn azdls_file_io(table_location: &str) -> IcebergFileIO {
        let file_io = iceberg::io::FileIOBuilder::new("abfss")
            .with_prop("adls.sas-token", "sv=token")
            .build()
            .unwrap();
        IcebergFileIO::new(file_io, table_location)
    }

    #[test]
    fn iceberg_file_io_azdls_path_must_be_on_table_host() {
        let file_io = azdls_file_io("abfss://myfs@myaccount.dfs.core.windows.net/warehouse/t");

        // Another container of the same account is on the same host.
        for location in [
            "abfss://myfs@myaccount.dfs.core.windows.net/warehouse/t/data/a.parquet",
            "abfss://other@MyAccount.dfs.core.windows.net/data/a.parquet",
        ] {
            let res = file_io.build_operator(location);
            assert!(res.is_ok(), "{location}: {:?}", res.err());
        }

        for location in [
            "abfss://myfs@myaccount.dfs.example.com/warehouse/t/data/a.parquet",
            "abfss://myfs@otheraccount.dfs.core.windows.net/warehouse/t/data/a.parquet",
        ] {
            let err = file_io.build_operator(location).unwrap_err();
            assert_eq!(
                err.kind(),
                std::io::ErrorKind::InvalidInput,
                "{location}: {err}"
            );
            assert!(
                err.to_string()
                    .contains("is not on the table location host `myaccount.dfs.core.windows.net`"),
                "{location}: {err}"
            );
        }
    }

    #[test]
    fn iceberg_file_io_location_must_use_table_scheme() {
        for scheme in ["s3", "gs", "abfss"] {
            let file_io = IcebergFileIO::from_parts(
                scheme.to_string(),
                HashMap::new(),
                Some("myaccount.dfs.core.windows.net".to_string()),
                false,
            );
            for location in [
                "abfs://myfs@myaccount.dfs.core.windows.net/t/data/a.parquet",
                "wasbs://myfs@myaccount.blob.core.windows.net/t/data/a.parquet",
                "file:///t/data/a.parquet",
                "memory:///t/data/a.parquet",
                "oss://bucket/t/data/a.parquet",
            ] {
                let err = file_io.build_operator(location).unwrap_err();
                assert!(
                    err.to_string()
                        .contains("does not match the table storage scheme"),
                    "{scheme} {location}: {err}"
                );
            }
        }

        let file_io = IcebergFileIO::from_parts(
            "s3".to_string(),
            HashMap::from([("s3.region".to_string(), "us-east-1".to_string())]),
            None,
            false,
        );
        let res = file_io.build_operator("s3a://bucket/t/data/a.parquet");
        assert!(res.is_ok(), "{:?}", res.err());
    }

    #[test]
    fn iceberg_file_io_ignores_unknown_props() {
        let file_io = IcebergFileIO::from_parts(
            "s3".to_string(),
            HashMap::from([
                ("root".to_string(), "/other".to_string()),
                ("s3.region".to_string(), "us-east-1".to_string()),
            ]),
            None,
            false,
        );
        let (op, _) = file_io
            .build_operator("s3://bucket/t/data/a.parquet")
            .unwrap();
        assert_eq!(op.info().root(), "/");
    }

    #[test]
    fn iceberg_file_io_keeps_default_credentials_off() {
        let file_io = IcebergFileIO::from_parts(
            "s3".to_string(),
            HashMap::from([
                (
                    "s3.endpoint".to_string(),
                    "https://s3.example.com".to_string(),
                ),
                ("s3.region".to_string(), "us-east-1".to_string()),
                ("s3.disable-ec2-metadata".to_string(), "true".to_string()),
                ("s3.disable-config-load".to_string(), "On".to_string()),
            ]),
            None,
            false,
        );
        let mut config = HashMap::new();
        file_io
            .insert_opendal_props(&file_io.state.read().props, &mut config)
            .unwrap();
        assert_eq!(
            config.get("disable_ec2_metadata").map(String::as_str),
            Some("true")
        );
        assert_eq!(
            config.get("disable_config_load").map(String::as_str),
            Some("true")
        );
        file_io
            .build_operator("s3://bucket/t/data/a.parquet")
            .unwrap();
    }

    fn opendal_config(scheme: &str, props: &[(&str, &str)]) -> HashMap<String, String> {
        let file_io = IcebergFileIO::from_parts(
            scheme.to_string(),
            props
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            None,
            false,
        );
        let mut config = HashMap::new();
        file_io
            .insert_opendal_props(&file_io.state.read().props, &mut config)
            .unwrap();
        config
    }

    #[test]
    fn iceberg_file_io_ignores_props_of_other_storage_services() {
        let s3_props = [
            ("s3.endpoint", "https://s3.example.com"),
            ("s3.access-key-id", "ak"),
            ("s3.secret-access-key", "sk"),
            ("s3.region", "us-east-1"),
            ("s3.disable-ec2-metadata", "true"),
            ("aws_access_key_id", "ak"),
            ("token", "token"),
        ];
        for scheme in ["gs", "gcs", "oss", "abfss"] {
            let config = opendal_config(scheme, &s3_props);
            assert!(config.is_empty(), "{scheme}: {config:?}");
        }

        let other_props = [
            ("gcs.service.path", "https://gcs.example.com"),
            ("gcs.token", "token"),
            ("oss.endpoint", "https://oss.example.com"),
            ("adls.sas-token", "sv=token"),
            ("adls.authority-host", "https://login.example.com"),
        ];
        let config = opendal_config("s3", &other_props);
        assert!(config.is_empty(), "{config:?}");

        // The GCS operator of a `gs://` table keeps the official endpoint.
        let file_io = IcebergFileIO::from_parts(
            "gs".to_string(),
            s3_props
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            None,
            false,
        );
        let (op, _) = file_io
            .build_operator("gs://bucket/t/data/a.parquet")
            .unwrap();
        assert_eq!(op.info().scheme(), "gcs");
    }

    #[test]
    fn iceberg_file_io_forwards_gcs_auth_props() {
        let config = opendal_config("gs", &[
            ("gcs.credentials-json", "json"),
            ("gcs.credentials", "databend"),
            ("gcs.token", "token"),
            ("gcs.service.path", "https://storage.googleapis.com"),
            ("gcs.disable-vm-metadata", "On"),
            ("gcs.disable-config-load", "1"),
        ]);
        let expected = HashMap::from([
            ("credential", "json"),
            ("token", "token"),
            ("endpoint", "https://storage.googleapis.com"),
            ("disable_vm_metadata", "true"),
            ("disable_config_load", "true"),
        ]);
        let config: HashMap<&str, &str> = config
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        assert_eq!(config, expected);

        for (props, expected) in [
            (
                &[("gcs.no-auth", "")][..],
                &[
                    "allow_anonymous",
                    "disable_vm_metadata",
                    "disable_config_load",
                ][..],
            ),
            (&[("gcs.allow-anonymous", "true")], &["allow_anonymous"]),
            (&[("gcs.disable-vm-metadata", "false")], &[]),
        ] {
            let config = opendal_config("gcs", props);
            let mut keys: Vec<&str> = config.keys().map(String::as_str).collect();
            keys.sort_unstable();
            let mut expected = expected.to_vec();
            expected.sort_unstable();
            assert_eq!(keys, expected, "{props:?}");
            assert!(config.values().all(|v| v == "true"), "{props:?}");
        }

        let config = opendal_config("gs", &[("gcs.credentials", "databend")]);
        assert_eq!(
            config.get("credential").map(String::as_str),
            Some("databend")
        );

        let config = opendal_config("gs", &[
            ("gcs.oauth2.token", "vended_oauth"),
            ("gcs.token", "legacy_token"),
        ]);
        assert_eq!(
            config.get("token").map(String::as_str),
            Some("vended_oauth")
        );
    }

    fn file_io_with(
        scheme: &str,
        table_location: &str,
        props: &[(&str, &str)],
        allow_insecure: bool,
    ) -> IcebergFileIO {
        IcebergFileIO::from_parts(
            scheme.to_string(),
            props
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            url::Url::parse(table_location)
                .unwrap()
                .host_str()
                .map(str::to_string),
            allow_insecure,
        )
    }

    #[test]
    fn iceberg_file_io_turns_off_default_credentials_for_custom_endpoints() {
        let s3_keys = [
            ("s3.region", "us-east-1"),
            ("s3.access-key-id", "ak"),
            ("s3.secret-access-key", "sk"),
        ];
        let gcs_key = BASE64_STANDARD
            .encode(r#"{"type":"service_account","client_email":"a@b.c","private_key":"k"}"#);
        let cases = [
            ("s3", "s3.endpoint", "https://s3.example.com", true),
            ("s3", "s3.endpoint", "x.example://s3.amazonaws.com", true),
            (
                "s3",
                "s3.endpoint",
                "https://s3.us-east-1.amazonaws.com",
                false,
            ),
            ("gs", "gcs.service.path", "https://gcs.example.com", true),
            (
                "gs",
                "gcs.service.path",
                "https://storage.googleapis.com",
                false,
            ),
        ];
        for (scheme, key, endpoint, off) in cases {
            let location = format!("{scheme}://bucket/t/data/a.parquet");
            let mut props = vec![(key, endpoint), ("gcs.credentials-json", &gcs_key)];
            props.extend_from_slice(&s3_keys);
            for allow_insecure in [false, true] {
                let file_io = file_io_with(scheme, &location, &props, allow_insecure);
                let (_, config, _) = file_io.opendal_config(&location).unwrap();
                let expected = off && !allow_insecure;
                let flags: &[&str] = match scheme {
                    "s3" => &["disable_config_load", "disable_ec2_metadata"],
                    _ => &["disable_config_load", "disable_vm_metadata"],
                };
                for flag in flags {
                    assert_eq!(
                        config.get(*flag).map(String::as_str),
                        expected.then_some("true"),
                        "{endpoint} {flag} allow_insecure={allow_insecure}"
                    );
                }
                file_io.build_operator(&location).unwrap();
            }
        }
        // A table without an endpoint uses the official one.
        let file_io = file_io_with("s3", "s3://bucket/t", &s3_keys, false);
        let (_, config, _) = file_io.opendal_config("s3://bucket/t/a.parquet").unwrap();
        assert!(!config.contains_key("disable_ec2_metadata"), "{config:?}");
    }

    #[test]
    fn iceberg_file_io_needs_credentials_for_custom_oss_and_azure_hosts() {
        let rejected = |file_io: &IcebergFileIO, location: &str| {
            let err = file_io.opendal_config(location).unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied, "{err}");
            assert!(
                err.to_string().contains("without explicit credentials"),
                "{err}"
            );
            file_io.build_operator(location).unwrap_err();
        };

        let oss = "oss://bucket/t/data/a.parquet";
        let custom = [("oss.endpoint", "https://oss.example.com")];
        rejected(&file_io_with("oss", oss, &custom, false), oss);
        rejected(
            &file_io_with(
                "oss",
                oss,
                &[
                    ("oss.endpoint", "https://oss.example.com"),
                    ("oss.access-key-id", "ak"),
                ],
                false,
            ),
            oss,
        );
        file_io_with("oss", oss, &custom, true)
            .build_operator(oss)
            .unwrap();
        file_io_with(
            "oss",
            oss,
            &[
                ("oss.endpoint", "https://oss.example.com"),
                ("oss.access-key-id", "ak"),
                ("oss.access-key-secret", "sk"),
            ],
            false,
        )
        .build_operator(oss)
        .unwrap();
        file_io_with(
            "oss",
            oss,
            &[("oss.endpoint", "https://oss-cn-hangzhou.aliyuncs.com")],
            false,
        )
        .build_operator(oss)
        .unwrap();

        let custom = "abfss://fs@myaccount.dfs.example.com/t/data/a.parquet";
        let client = [
            ("adls.client-id", "id"),
            ("adls.client-secret", "secret"),
            ("adls.tenant-id", "tenant"),
        ];
        for props in [
            &[][..],
            &[("adls.account-key", "a2V5")],
            &[("adls.account-name", "myaccount")],
            &client,
        ] {
            rejected(&file_io_with("abfss", custom, props, false), custom);
            file_io_with("abfss", custom, props, true)
                .build_operator(custom)
                .unwrap();
        }
        let mut client_with_authority = client.to_vec();
        client_with_authority.push(("adls.authority-host", "https://login.example.com"));
        for props in [
            &[("adls.sas-token", "sv=token")][..],
            &[
                ("adls.account-name", "myaccount"),
                ("adls.account-key", "a2V5"),
            ],
            &client_with_authority,
        ] {
            file_io_with("abfss", custom, props, false)
                .build_operator(custom)
                .unwrap();
        }
        let official = "abfss://fs@myaccount.dfs.core.windows.net/t/data/a.parquet";
        file_io_with("abfss", official, &[], false)
            .build_operator(official)
            .unwrap();
    }

    #[test]
    fn iceberg_file_io_rejects_partial_explicit_s3_credentials() {
        let file_io = IcebergFileIO::from_parts(
            "s3".to_string(),
            HashMap::from([
                ("aws_access_key_id".to_string(), "glue_access".to_string()),
                (
                    "aws_secret_access_key".to_string(),
                    "glue_secret".to_string(),
                ),
                ("s3.access-key-id".to_string(), "s3_access".to_string()),
            ]),
            None,
            false,
        );

        let err = file_io
            .build_operator("s3://bucket/path/to/file.parquet")
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("s3.access-key-id and s3.secret-access-key must be configured together"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn iceberg_file_io_rejects_session_token_without_explicit_s3_key_pair() {
        let file_io = IcebergFileIO::from_parts(
            "s3".to_string(),
            HashMap::from([("s3.session-token".to_string(), "s3_token".to_string())]),
            None,
            false,
        );

        let err = file_io
            .build_operator("s3://bucket/path/to/file.parquet")
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("s3.session-token requires s3.access-key-id and s3.secret-access-key"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn iceberg_file_io_caches_bucket_operator_and_synchronously_refreshes_expired_props() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;

        struct MockRefresher {
            calls: AtomicUsize,
            next_props: HashMap<String, String>,
        }

        #[async_trait::async_trait]
        impl super::IcebergPropsRefresher for MockRefresher {
            async fn refresh_props(
                &self,
            ) -> std::io::Result<(HashMap<String, String>, Option<super::IcebergPropsExpiry>)>
            {
                self.calls.fetch_add(1, Ordering::SeqCst);
                let now = std::time::Instant::now();
                Ok((
                    self.next_props.clone(),
                    Some(super::IcebergPropsExpiry {
                        refresh_at: now + Duration::from_secs(3300),
                        expires_at: now + Duration::from_secs(3600),
                    }),
                ))
            }
        }

        let mem_io = IcebergFileIO::from_parts("memory".to_string(), HashMap::new(), None, true);
        let (op1, pos1) = mem_io.build_operator("memory://a/b.parquet").unwrap();
        let (op2, pos2) = mem_io.build_operator("memory://a/c.parquet").unwrap();
        assert_eq!(pos1, "memory://".len());
        assert_eq!(pos2, "memory://".len());
        // Cached `memory` operator shares the same in-memory backend across files.
        op1.write("a/b.parquet", "shared").await.unwrap();
        assert_eq!(op2.read("a/b.parquet").await.unwrap().to_vec(), b"shared");

        let refresher = Arc::new(MockRefresher {
            calls: AtomicUsize::new(0),
            next_props: HashMap::from([
                ("s3.region".to_string(), "us-east-1".to_string()),
                ("s3.access-key-id".to_string(), "new_ak".to_string()),
                ("s3.secret-access-key".to_string(), "new_sk".to_string()),
                ("s3.session-token".to_string(), "new_tok".to_string()),
            ]),
        });
        let now = std::time::Instant::now();
        let s3_io = IcebergFileIO::from_parts(
            "s3".to_string(),
            HashMap::from([
                ("s3.region".to_string(), "us-east-1".to_string()),
                ("s3.access-key-id".to_string(), "old_ak".to_string()),
                ("s3.secret-access-key".to_string(), "old_sk".to_string()),
            ]),
            None,
            false,
        )
        .with_props_refresher(
            Some(super::IcebergPropsExpiry {
                refresh_at: now,
                expires_at: now,
            }),
            refresher.clone(),
        );
        // Expired credentials MUST refresh synchronously before building/returning the operator.
        let _ = s3_io.build_operator("s3://bucket/a.parquet").unwrap();
        assert_eq!(refresher.calls.load(Ordering::SeqCst), 1);
        assert_eq!(s3_io.state.read().operators.len(), 1);
        let (_, cfg, _) = s3_io.opendal_config("s3://bucket/b.parquet").unwrap();
        assert_eq!(cfg.get("access_key_id").map(String::as_str), Some("new_ak"));
        assert_eq!(
            cfg.get("session_token").map(String::as_str),
            Some("new_tok")
        );

        // Subsequent build_operator while refreshed credentials remain valid reuses cached operator.
        let _ = s3_io.build_operator("s3://bucket/b.parquet").unwrap();
        assert_eq!(refresher.calls.load(Ordering::SeqCst), 1);

        // Concurrent post-expiry callers exceeding a 2-worker multi-thread runtime must all
        // complete cleanly without starving or deadlocking the runtime.
        struct SlowRefresher {
            calls: AtomicUsize,
            next_props: HashMap<String, String>,
        }

        #[async_trait::async_trait]
        impl super::IcebergPropsRefresher for SlowRefresher {
            async fn refresh_props(
                &self,
            ) -> std::io::Result<(HashMap<String, String>, Option<super::IcebergPropsExpiry>)>
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
                self.calls.fetch_add(1, Ordering::SeqCst);
                let now = std::time::Instant::now();
                Ok((
                    self.next_props.clone(),
                    Some(super::IcebergPropsExpiry {
                        refresh_at: now + Duration::from_secs(3300),
                        expires_at: now + Duration::from_secs(3600),
                    }),
                ))
            }
        }

        let slow_refresher = Arc::new(SlowRefresher {
            calls: AtomicUsize::new(0),
            next_props: HashMap::from([
                ("s3.region".to_string(), "us-east-1".to_string()),
                ("s3.access-key-id".to_string(), "fresh_ak".to_string()),
                ("s3.secret-access-key".to_string(), "fresh_sk".to_string()),
            ]),
        });
        let now2 = std::time::Instant::now();
        let shared_io = Arc::new(
            IcebergFileIO::from_parts(
                "s3".to_string(),
                HashMap::from([
                    ("s3.region".to_string(), "us-east-1".to_string()),
                    ("s3.access-key-id".to_string(), "expired_ak".to_string()),
                    ("s3.secret-access-key".to_string(), "expired_sk".to_string()),
                ]),
                None,
                false,
            )
            .with_props_refresher(
                Some(super::IcebergPropsExpiry {
                    refresh_at: now2,
                    expires_at: now2,
                }),
                slow_refresher.clone(),
            ),
        );

        std::thread::scope(|s| {
            s.spawn(|| {
                let rt = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async {
                    let tasks: Vec<_> = (0..8)
                        .map(|i| {
                            let io = shared_io.clone();
                            databend_common_base::runtime::spawn(async move {
                                io.build_operator(&format!("s3://bucket/f{i}.parquet"))
                                    .unwrap();
                            })
                        })
                        .collect();
                    for t in tasks {
                        tokio::time::timeout(Duration::from_secs(5), t)
                            .await
                            .expect("concurrent expired refresh must not deadlock")
                            .unwrap();
                    }
                });
            })
            .join()
            .unwrap();
        });
        assert_eq!(slow_refresher.calls.load(Ordering::SeqCst), 1);
    }

    fn b64(v: &str) -> String {
        use base64::Engine;
        base64::engine::general_purpose::STANDARD.encode(v)
    }

    fn init_test_runtime() {
        let thread = std::thread::current();
        databend_common_base::base::GlobalInstance::init_testing(thread.name().unwrap());
        databend_common_base::runtime::GlobalIORuntime::init(2).unwrap();
    }

    fn init(cfg: &StorageParams, scope: EndpointPolicyScope) -> std::io::Result<()> {
        super::init_operator_uncached(cfg, scope).map(|_| ())
    }

    fn assert_accepted(cfg: &StorageParams, scope: EndpointPolicyScope) {
        if let Err(e) = init(cfg, scope) {
            panic!("{scope:?} should accept {cfg:?}: {e}");
        }
    }

    fn assert_rejected(cfg: &StorageParams, scope: EndpointPolicyScope, msg: &str) {
        match init(cfg, scope) {
            Ok(_) => panic!("{scope:?} should reject {cfg:?}"),
            Err(e) => {
                assert_eq!(e.kind(), std::io::ErrorKind::InvalidInput, "{cfg:?}: {e}");
                assert!(e.to_string().contains(msg), "{cfg:?}: {e}");
            }
        }
    }

    fn s3(region: &str, endpoint_url: &str) -> StorageParams {
        StorageParams::S3(StorageS3Config {
            bucket: "bucket".to_string(),
            region: region.to_string(),
            endpoint_url: endpoint_url.to_string(),
            access_key_id: "ak".to_string(),
            secret_access_key: "sk".to_string(),
            ..Default::default()
        })
    }

    #[test]
    fn s3_locations_accept_common_regions_and_endpoints() {
        init_test_runtime();

        let common = [
            s3("us-east-1", "https://s3.amazonaws.com"),
            s3("eu-central-1", "https://s3.eu-central-1.amazonaws.com"),
            s3("cn-north-1", "https://s3.cn-north-1.amazonaws.com.cn"),
            s3("", "https://s3.amazonaws.com"),
            s3("auto", "https://account.r2.cloudflarestorage.com"),
            s3("us-east-1", "http://127.0.0.1:9900"),
            s3("garage_local", "http://127.0.0.1:3900"),
            StorageParams::S3(StorageS3Config {
                bucket: "bucket".to_string(),
                region: "us-east-1".to_string(),
                role_arn: "arn:aws:iam::123456789012:role/reader".to_string(),
                external_id: "ext".to_string(),
                ..Default::default()
            }),
            StorageParams::S3(StorageS3Config {
                bucket: "bucket".to_string(),
                access_key_id: "ak".to_string(),
                secret_access_key: "sk".to_string(),
                security_token: "token".to_string(),
                enable_virtual_host_style: true,
                ..Default::default()
            }),
        ];
        for cfg in &common {
            assert_accepted(cfg, EndpointPolicyScope::Trusted);
            assert_accepted(cfg, EndpointPolicyScope::External);
        }

        for region in [
            "us east 1",
            "us-east-1/",
            "us-east-1.example.com",
            "a@b",
            "-x",
            "x-",
        ] {
            let cfg = s3(region, "https://s3.amazonaws.com");
            assert_rejected(&cfg, EndpointPolicyScope::External, "invalid s3 region");
            assert_accepted(&cfg, EndpointPolicyScope::Trusted);
        }
    }

    #[test]
    fn s3_region_is_a_single_dns_label() {
        for region in [
            "",
            "us-east-1",
            "cn-north-1",
            "auto",
            "garage_local",
            "a",
            "a1_b",
        ] {
            assert!(super::is_valid_s3_region(region), "{region}");
        }
        for region in [
            "a.b",
            "..",
            "-us-east-1",
            "us-east-1-",
            "us-east-1/",
            "us east 1",
            "us-east-1#",
            "us-east-1?",
            "a@b:1",
            &"a".repeat(64),
        ] {
            assert!(!super::is_valid_s3_region(region), "{region}");
        }
    }

    fn gcs(credential: &str) -> StorageParams {
        StorageParams::Gcs(StorageGcsConfig {
            bucket: "bucket".to_string(),
            endpoint_url: "https://storage.googleapis.com".to_string(),
            credential: credential.to_string(),
            ..Default::default()
        })
    }

    #[test]
    fn gcs_locations_accept_service_account_credentials() {
        init_test_runtime();

        let service_account = b64(
            r#"{"type":"service_account","project_id":"p","client_email":"a@b.iam.gserviceaccount.com","private_key":"pk","private_key_id":"id","token_uri":"https://oauth2.googleapis.com/token"}"#,
        );
        for cfg in [gcs(&service_account), gcs("")] {
            assert_accepted(&cfg, EndpointPolicyScope::Trusted);
            assert_accepted(&cfg, EndpointPolicyScope::External);
        }

        let sanitized = super::sanitize_gcs_service_account(&service_account).unwrap();
        let decoded =
            base64::Engine::decode(&base64::engine::general_purpose::STANDARD, sanitized).unwrap();
        let value: serde_json::Value = serde_json::from_slice(&decoded).unwrap();
        assert_eq!(
            value,
            serde_json::json!({
                "type": "service_account",
                "client_email": "a@b.iam.gserviceaccount.com",
                "private_key": "pk",
            })
        );

        let other = [
            b64(
                r#"{"type":"authorized_user","client_id":"c","client_secret":"s","refresh_token":"r"}"#,
            ),
            b64(
                r#"{"type":"external_account","audience":"a","subject_token_type":"t","token_url":"https://sts.googleapis.com/v1/token","credential_source":{"file":"/tmp/token"}}"#,
            ),
            b64(
                r#"{"type":"impersonated_service_account","service_account_impersonation_url":"https://iamcredentials.googleapis.com/","source_credentials":{}}"#,
            ),
            b64(r#"{"type":"service_account","client_email":"a@b"}"#),
            b64("not json"),
            "not base64!".to_string(),
        ];
        for credential in &other {
            assert_rejected(
                &gcs(credential),
                EndpointPolicyScope::External,
                "invalid gcs credential",
            );
            assert_accepted(&gcs(credential), EndpointPolicyScope::Trusted);
            assert_accepted(
                &with_credential_chain(gcs(credential)),
                EndpointPolicyScope::External,
            );
        }
    }

    /// Mark params as allowed to use the ambient credential chain, as history
    /// tables do.
    fn with_credential_chain(mut cfg: StorageParams) -> StorageParams {
        match &mut cfg {
            StorageParams::Gcs(cfg) => cfg.allow_credential_chain = Some(true),
            StorageParams::Azblob(cfg) => cfg.allow_credential_chain = Some(true),
            _ => unreachable!(),
        }
        cfg
    }

    fn azblob(endpoint_url: &str, account_name: &str, account_key: &str) -> StorageParams {
        StorageParams::Azblob(StorageAzblobConfig {
            endpoint_url: endpoint_url.to_string(),
            container: "container".to_string(),
            account_name: account_name.to_string(),
            account_key: account_key.to_string(),
            ..Default::default()
        })
    }

    #[test]
    fn azblob_locations_accept_shared_key_credentials() {
        init_test_runtime();

        let key = b64("key");
        let official = "https://account.blob.core.windows.net";
        let custom = "https://blob.example.com";

        for cfg in [
            azblob(official, "", &key),
            azblob(official, "account", &key),
            azblob("https://account.blob.core.chinacloudapi.cn/", "", &key),
            azblob("https://account.blob.core.usgovcloudapi.net", "", &key),
            azblob(custom, "account", &key),
            azblob("http://127.0.0.1:10000", "devstoreaccount1", &key),
        ] {
            assert_accepted(&cfg, EndpointPolicyScope::Trusted);
            assert_accepted(&cfg, EndpointPolicyScope::External);
        }

        for (cfg, msg) in [
            (azblob(official, "account", ""), "account_key"),
            (azblob(official, "", ""), "account_key"),
            (azblob(custom, "", &key), "account_name"),
            (azblob("https://core.windows.net", "", &key), "account_name"),
        ] {
            assert_rejected(&cfg, EndpointPolicyScope::External, msg);
            assert_accepted(&cfg, EndpointPolicyScope::Trusted);
            assert_accepted(&with_credential_chain(cfg), EndpointPolicyScope::External);
        }
    }

    #[tokio::test]
    async fn memory_data_operator_survives_operator_cache_eviction() {
        init_test_runtime();
        let conf = StorageConfig {
            params: StorageParams::Memory,
            ..Default::default()
        };
        DataOperator::init(&conf, None).await.unwrap();
        DataOperator::instance()
            .operator()
            .write("t/block.parquet", "rows")
            .await
            .unwrap();

        // Fill the operator cache past capacity so an LRU entry would be evicted.
        for i in 0..1100 {
            let _ = init_operator(&s3("us-east-1", &format!("https://s3.{i}.example.com")))
                .expect("s3 operator");
        }

        assert_eq!(
            init_operator(&StorageParams::Memory)
                .unwrap()
                .read("t/block.parquet")
                .await
                .unwrap()
                .to_vec(),
            b"rows"
        );
        assert_eq!(
            init_operator_observed(&StorageParams::Memory, Arc::new(RetryStats::default()))
                .unwrap()
                .read("t/block.parquet")
                .await
                .unwrap()
                .to_vec(),
            b"rows"
        );
    }

    #[tokio::test]
    async fn build_operator_presign_runs_on_query_runtime() {
        use std::sync::Mutex;

        use databend_common_base::base::GlobalInstance;
        use databend_common_base::runtime::GlobalIORuntime;
        use databend_common_base::runtime::GlobalQueryRuntime;
        use opendal::Builder;
        use opendal::Configurator;
        use opendal::raw::Access;
        use opendal::raw::AccessorInfo;
        use opendal::raw::OpPresign;
        use opendal::raw::OpRead;
        use opendal::raw::PresignedRequest;
        use opendal::raw::RpPresign;
        use opendal::raw::RpRead;
        use opendal::raw::oio;

        struct DropTestingGuard(String);
        impl Drop for DropTestingGuard {
            fn drop(&mut self) {
                GlobalInstance::drop_testing(&self.0);
            }
        }

        #[derive(Debug)]
        struct ProbePresignAccess {
            presign_runtimes: Arc<Mutex<Vec<tokio::runtime::Id>>>,
            read_runtimes: Arc<Mutex<Vec<tokio::runtime::Id>>>,
        }

        #[derive(Debug)]
        struct ProbePresignReader;

        impl oio::Read for ProbePresignReader {
            async fn read(&mut self) -> opendal::Result<opendal::Buffer> {
                Ok(opendal::Buffer::new())
            }
        }

        impl Access for ProbePresignAccess {
            type Reader = ProbePresignReader;
            type Writer = ();
            type Lister = ();
            type Deleter = ();

            fn info(&self) -> Arc<AccessorInfo> {
                let info = AccessorInfo::default();
                info.set_native_capability(opendal::Capability {
                    read: true,
                    presign: true,
                    presign_read: true,
                    ..Default::default()
                });
                Arc::new(info)
            }

            async fn read(
                &self,
                _path: &str,
                _args: OpRead,
            ) -> opendal::Result<(RpRead, Self::Reader)> {
                self.read_runtimes
                    .lock()
                    .unwrap()
                    .push(tokio::runtime::Handle::current().id());
                Ok((RpRead::new(), ProbePresignReader))
            }

            async fn presign(&self, _path: &str, _args: OpPresign) -> opendal::Result<RpPresign> {
                GlobalIORuntime::debug_assert_not_on_io_runtime("op.presign");
                self.presign_runtimes
                    .lock()
                    .unwrap()
                    .push(tokio::runtime::Handle::current().id());
                Ok(RpPresign::new(PresignedRequest::new(
                    http::Method::GET,
                    http::Uri::from_static("https://example.com/signed"),
                    http::HeaderMap::new(),
                )))
            }
        }

        #[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
        struct ProbePresignConfig;

        impl Configurator for ProbePresignConfig {
            type Builder = ProbePresignBuilder;

            fn into_builder(self) -> Self::Builder {
                unreachable!()
            }
        }

        #[derive(Debug, Default)]
        struct ProbePresignBuilder {
            presign_runtimes: Arc<Mutex<Vec<tokio::runtime::Id>>>,
            read_runtimes: Arc<Mutex<Vec<tokio::runtime::Id>>>,
        }

        impl Builder for ProbePresignBuilder {
            type Config = ProbePresignConfig;

            fn build(self) -> opendal::Result<impl Access> {
                Ok(ProbePresignAccess {
                    presign_runtimes: self.presign_runtimes,
                    read_runtimes: self.read_runtimes,
                })
            }
        }

        let thread_name = std::thread::current()
            .name()
            .unwrap_or("build_operator_presign_runs_on_query_runtime")
            .to_string();
        GlobalInstance::init_testing(&thread_name);
        let _guard = DropTestingGuard(thread_name);
        GlobalIORuntime::init(2).unwrap();
        GlobalQueryRuntime::init(2).unwrap();

        let io_rt = GlobalIORuntime::instance();
        let query_rt = GlobalQueryRuntime::try_runtime().unwrap();
        let io_rt_id = io_rt.inner().id();
        let query_rt_id = query_rt.inner().id();

        let presign_runtimes = Arc::new(Mutex::new(Vec::new()));
        let read_runtimes = Arc::new(Mutex::new(Vec::new()));
        let op = super::build_operator(
            ProbePresignBuilder {
                presign_runtimes: presign_runtimes.clone(),
                read_runtimes: read_runtimes.clone(),
            },
            None,
            EndpointPolicyScope::Trusted,
            None,
        )
        .unwrap();

        // Calling presign from GlobalIORuntime offloads onto GlobalQueryRuntime.
        let op_io = op.clone();
        io_rt
            .spawn(async move { op_io.presign_read("a/b.csv", Duration::from_secs(60)).await })
            .await
            .unwrap()
            .unwrap();

        // Calling presign from GlobalQueryRuntime stays on GlobalQueryRuntime.
        let op_q = op.clone();
        query_rt
            .spawn(async move { op_q.presign_read("a/c.csv", Duration::from_secs(60)).await })
            .await
            .unwrap()
            .unwrap();

        // Calling read from GlobalQueryRuntime still dispatches onto GlobalIORuntime.
        let op_read = op.clone();
        query_rt
            .spawn(async move { op_read.read("a/b.csv").await })
            .await
            .unwrap()
            .unwrap();

        assert_eq!(*presign_runtimes.lock().unwrap(), vec![
            query_rt_id,
            query_rt_id
        ]);
        assert_eq!(*read_runtimes.lock().unwrap(), vec![io_rt_id]);
    }
}
