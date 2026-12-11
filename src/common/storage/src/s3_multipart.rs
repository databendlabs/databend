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

//! Minimal S3 multipart upload client supporting explicit, non-contiguous part numbers.
//!
//! OpenDAL's public `Writer` assigns sequential part numbers internally and does not expose
//! caller-chosen part numbers. This client issues `CreateMultipartUpload`, `UploadPart`,
//! `CompleteMultipartUpload`, and `AbortMultipartUpload` directly over Databend's
//! [`StorageHttpClient`](crate::StorageHttpClient) (preserving egress policy, DNS pinning,
//! and connection pooling) and `reqsign` AWS SigV4 signing (preserving STS/AssumeRole and
//! credential-chain settings).
//!
//! Additional S3 checksum headers (`x-amz-checksum-algorithm` / `x-amz-checksum-*`) are
//! intentionally omitted because AWS S3 rejects non-contiguous part numbers when additional
//! checksums are enabled.

use std::env;
use std::fmt::Write as _;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use databend_common_base::base::GlobalInstance;
use databend_common_base::runtime::Runtime;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::storage::S3StorageClass;
use databend_common_meta_app::storage::StorageS3Config;
use http::HeaderName;
use http::HeaderValue;
use http::Request;
use http::StatusCode;
use http::header::CONTENT_LENGTH;
use http::header::CONTENT_TYPE;
use http::header::ETAG;
use http::header::HOST;
use opendal::Buffer;
use opendal::raw::HttpClient;
use opendal::raw::build_abs_path;
use opendal::raw::normalize_path;
use opendal::raw::normalize_root;
use opendal::raw::oio::Read as _;
use opendal::raw::percent_encode_path;
use rand::Rng;
use reqsign::AwsAssumeRoleLoader;
use reqsign::AwsConfig;
use reqsign::AwsCredential;
use reqsign::AwsCredentialLoad;
use reqsign::AwsDefaultLoader;
use reqsign::AwsV4Signer;
use tokio::sync::Semaphore;
use url::Url;

use crate::EndpointPolicyScope;
use crate::config::CredentialChainConfig;
use crate::operator::get_http_client;
use crate::operator::is_valid_s3_region;

const X_AMZ_STORAGE_CLASS: &str = "x-amz-storage-class";
const MAX_RETRY_ATTEMPTS: usize = 4;
const DEFAULT_IO_TIMEOUT_SECS: u64 = 60;
const MAX_XML_RESPONSE_BYTES: usize = 1024 * 1024;

/// Metadata returned by `UploadPart` and passed back to `CompleteMultipartUpload`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompletedMultipartPart {
    pub part_number: u16,
    pub etag: String,
}

/// Low-level multipart upload interface supporting caller-assigned part numbers.
#[async_trait]
pub trait MultipartUploader: Send + Sync {
    async fn create_multipart_upload(&self, path: &str) -> Result<String>;

    async fn upload_part(
        &self,
        path: &str,
        upload_id: &str,
        part_number: u16,
        body: Vec<Bytes>,
    ) -> Result<CompletedMultipartPart>;

    async fn complete_multipart_upload(
        &self,
        path: &str,
        upload_id: &str,
        parts: &[CompletedMultipartPart],
    ) -> Result<()>;

    async fn abort_multipart_upload(&self, path: &str, upload_id: &str) -> Result<()>;
}

/// Credential source for [`S3MultipartClient`].
enum CredentialSource {
    /// Unsigned anonymous requests (no ambient credential chain).
    Anonymous,
    /// Explicit static credentials (no ambient credential chain).
    Static(AwsCredential),
    /// Dynamic loader (supports profile/env/IMDS/STS AssumeRole).
    Dynamic {
        loader: Box<dyn AwsCredentialLoad>,
        credential_loaded: AtomicBool,
        http_client: reqwest::Client,
    },
}

/// Direct AWS S3 / S3-compatible multipart upload client with explicit part numbers.
pub struct S3MultipartClient {
    endpoint: String,
    root: String,
    default_storage_class: Option<HeaderValue>,
    signer: Arc<AwsV4Signer>,
    credentials: Arc<CredentialSource>,
    http_client: HttpClient,
    io_semaphore: Option<Arc<Semaphore>>,
    io_timeout: Duration,
}

impl S3MultipartClient {
    /// Build an [`S3MultipartClient`] from `StorageS3Config`, reusing the same region,
    /// endpoint, credential-chain, and egress-policy rules as `init_s3_operator`.
    ///
    /// Returns `Ok(None)` when the target cannot support unequal non-contiguous part numbers
    /// (for example, S3 Express One Zone directory buckets ending with `--x-s3`, or Cloudflare
    /// R2 endpoints which require equal-sized non-final parts).
    pub fn try_from_config(
        cfg: &StorageS3Config,
        endpoint_policy_scope: EndpointPolicyScope,
    ) -> Result<Option<Self>> {
        Self::try_from_config_with_semaphore(cfg, endpoint_policy_scope, None)
    }

    pub(crate) fn try_from_config_with_semaphore(
        cfg: &StorageS3Config,
        endpoint_policy_scope: EndpointPolicyScope,
        io_semaphore: Option<Arc<Semaphore>>,
    ) -> Result<Option<Self>> {
        if cfg.bucket.is_empty() || cfg.bucket.ends_with("--x-s3") {
            return Ok(None);
        }
        if endpoint_policy_scope == EndpointPolicyScope::External
            && !is_valid_s3_region(&cfg.region)
        {
            return Err(ErrorCode::StorageOther(format!(
                "invalid s3 region {:?}: expect a single DNS label of ASCII letters, digits, '-' or '_'",
                cfg.region
            )));
        }

        let allow_credential_chain = cfg
            .allow_credential_chain
            .unwrap_or(!cfg.role_arn.is_empty());

        let (disable_config_load, disable_ec2_metadata) = if !allow_credential_chain {
            (true, true)
        } else if let Some(global) = CredentialChainConfig::try_get() {
            (global.disable_config_load, global.disable_instance_profile)
        } else {
            (false, false)
        };

        let mut aws_cfg = AwsConfig::default();
        if !disable_config_load {
            aws_cfg = aws_cfg.from_profile().from_env();
        }

        // Match `init_s3_operator` region resolution verbatim so both clients sign for the same region.
        let region = if !cfg.region.is_empty() {
            cfg.region.clone()
        } else if let Ok(region) = env::var("AWS_REGION") {
            region
        } else {
            "us-east-1".to_string()
        };
        aws_cfg.region = Some(region.clone());

        if !cfg.access_key_id.is_empty() {
            aws_cfg.access_key_id = Some(cfg.access_key_id.clone());
        }
        if !cfg.secret_access_key.is_empty() {
            aws_cfg.secret_access_key = Some(cfg.secret_access_key.clone());
        }
        if !cfg.security_token.is_empty() {
            aws_cfg.session_token = Some(cfg.security_token.clone());
        }

        let raw_endpoint = if !cfg.endpoint_url.is_empty() {
            Some(cfg.endpoint_url.as_str())
        } else {
            aws_cfg.endpoint_url.as_deref()
        };
        let endpoint = build_s3_endpoint(
            raw_endpoint,
            &cfg.bucket,
            &region,
            cfg.enable_virtual_host_style,
        );
        // Cloudflare R2 requires all non-final multipart parts to have identical byte lengths,
        // which is incompatible with our column-sized parts; fall back cleanly to single PUT.
        if is_cloudflare_r2_endpoint(&endpoint) {
            return Ok(None);
        }
        let root = normalize_root(&cfg.root);

        let default_storage_class = if cfg.storage_class != S3StorageClass::Standard {
            let val =
                HeaderValue::from_str(cfg.storage_class.to_string().as_ref()).map_err(|e| {
                    ErrorCode::StorageOther(format!("invalid s3 storage class header: {e}"))
                })?;
            Some(val)
        } else {
            None
        };

        let mut io_timeout_secs = cfg
            .network_config
            .as_ref()
            .map(|c| c.retry_io_timeout)
            .filter(|&t| t > 0)
            .unwrap_or(DEFAULT_IO_TIMEOUT_SECS);
        if let Ok(v) = env::var("_DATABEND_INTERNAL_RETRY_IO_TIMEOUT")
            && let Ok(parsed) = v.parse::<u64>()
            && parsed > 0
        {
            io_timeout_secs = parsed;
        }
        let io_timeout = Duration::from_secs(io_timeout_secs);

        let credentials = if !allow_credential_chain && cfg.role_arn.is_empty() {
            if !cfg.access_key_id.is_empty() && !cfg.secret_access_key.is_empty() {
                CredentialSource::Static(AwsCredential {
                    access_key_id: cfg.access_key_id.clone(),
                    secret_access_key: cfg.secret_access_key.clone(),
                    session_token: (!cfg.security_token.is_empty())
                        .then(|| cfg.security_token.clone()),
                    expires_in: None,
                })
            } else {
                CredentialSource::Anonymous
            }
        } else {
            let cred_http_client = reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(10))
                .timeout(io_timeout)
                .build()
                .map_err(|e| {
                    ErrorCode::StorageOther(format!("failed to build s3 credential client: {e}"))
                })?;
            let loader: Box<dyn AwsCredentialLoad> = if !cfg.role_arn.is_empty() {
                // Honor disable_ec2_metadata on the AssumeRole source loader too so global
                // `disable_instance_profile` is never bypassed when refreshing STS credentials.
                let mut default_loader = AwsDefaultLoader::new(cred_http_client.clone(), aws_cfg);
                if disable_ec2_metadata {
                    default_loader = default_loader.with_disable_ec2_metadata();
                }
                let assume_role_cfg = AwsConfig {
                    region: Some(region.clone()),
                    role_arn: Some(cfg.role_arn.clone()),
                    external_id: (!cfg.external_id.is_empty()).then(|| cfg.external_id.clone()),
                    sts_regional_endpoints: "regional".to_string(),
                    ..Default::default()
                };
                let assume_loader = AwsAssumeRoleLoader::new(
                    cred_http_client.clone(),
                    assume_role_cfg,
                    Box::new(default_loader),
                )
                .map_err(|e| {
                    ErrorCode::StorageOther(format!("failed to build s3 assume role loader: {e}"))
                })?;
                Box::new(assume_loader)
            } else {
                let mut default_loader = AwsDefaultLoader::new(cred_http_client.clone(), aws_cfg);
                if disable_ec2_metadata {
                    default_loader = default_loader.with_disable_ec2_metadata();
                }
                Box::new(default_loader)
            };
            CredentialSource::Dynamic {
                loader,
                credential_loaded: AtomicBool::new(false),
                http_client: cred_http_client,
            }
        };

        let http_client = HttpClient::with(get_http_client(
            cfg.network_config.as_ref(),
            endpoint_policy_scope,
        ));

        Ok(Some(Self {
            endpoint,
            root,
            default_storage_class,
            signer: Arc::new(AwsV4Signer::new("s3", &region)),
            credentials: Arc::new(credentials),
            http_client,
            io_semaphore,
            io_timeout,
        }))
    }

    #[cfg(test)]
    pub(crate) fn io_semaphore(&self) -> Option<&Arc<Semaphore>> {
        self.io_semaphore.as_ref()
    }

    fn object_url(&self, path: &str) -> String {
        // Normalize exactly as OpenDAL `Operator` does before joining with `root` so
        // repeated separators (e.g. `a//b`) resolve to the same S3 key on read and write.
        let normalized = normalize_path(path);
        let abs = build_abs_path(&self.root, &normalized);
        format!("{}/{}", self.endpoint, percent_encode_path(&abs))
    }

    async fn sign_and_send_once(&self, mut req: Request<Buffer>) -> SendOutcome {
        let credentials = self.credentials.clone();
        let signer = self.signer.clone();
        let http_client = self.http_client.clone();
        let io_semaphore = self.io_semaphore.clone();
        let timeout = self.io_timeout;

        let fut = async move {
            // Acquire the concurrency permit BEFORE loading credentials / signing so
            // signed SigV4 timestamps do not age while queued behind the semaphore.
            let _permit = match &io_semaphore {
                Some(sem) => match sem.acquire().await {
                    Ok(permit) => Some(permit),
                    Err(_) => {
                        return SendOutcome::PreSendError(ErrorCode::StorageOther(
                            "s3 io semaphore closed",
                        ));
                    }
                },
                None => None,
            };

            // Bound credential resolution + signing and HTTP round-trip under one shared
            // attempt deadline so a stalled STS refresh cannot block writes or Drop cleanup.
            let deadline = tokio::time::Instant::now() + timeout;
            match tokio::time::timeout_at(deadline, load_and_sign(&credentials, &signer, &mut req))
                .await
            {
                Ok(Ok(())) => {}
                Ok(Err(err)) => return SendOutcome::PreSendError(err),
                Err(_) => {
                    return SendOutcome::PreSendError(ErrorCode::StorageOther(format!(
                        "s3 credential load timed out after {}s",
                        timeout.as_secs()
                    )));
                }
            }

            // Stream the response via `fetch` and enforce `MAX_XML_RESPONSE_BYTES`
            // incrementally so an oversized or chunked response stops immediately
            // without waiting for EOF or buffering unbounded memory.
            let res = tokio::time::timeout_at(deadline, async {
                let resp = http_client.fetch(req).await.map_err(|e| {
                    ErrorCode::StorageOther(format!("s3 multipart http error: {e}"))
                })?;
                let (parts, mut raw_body) = resp.into_parts();
                let mut body = Vec::new();
                loop {
                    let chunk = raw_body.read().await.map_err(|e| {
                        ErrorCode::StorageOther(format!("s3 multipart response read error: {e}"))
                    })?;
                    if chunk.is_empty() {
                        break;
                    }
                    if body.len().saturating_add(chunk.len()) > MAX_XML_RESPONSE_BYTES {
                        return Err(ErrorCode::StorageOther(format!(
                            "s3 multipart response body exceeded limit of {} bytes",
                            MAX_XML_RESPONSE_BYTES
                        )));
                    }
                    body.extend_from_slice(&chunk.to_bytes());
                }
                Ok((parts.status, parts.headers, Bytes::from(body)))
            })
            .await;

            match res {
                Ok(Ok((status, headers, body))) => SendOutcome::Response(status, headers, body),
                Ok(Err(err)) => SendOutcome::PostSendError(err),
                Err(_) => SendOutcome::PostSendError(ErrorCode::StorageOther(format!(
                    "s3 multipart request timed out after {}s",
                    timeout.as_secs()
                ))),
            }
        };

        // Run network IO on GlobalIORuntime when available, avoiding double-spawning when
        // the caller is already executing inside GlobalIORuntime.
        if let Some(io_rt) = GlobalInstance::try_get::<Arc<Runtime>>()
            && !io_rt.is_current()
        {
            match io_rt.spawn(fut).await {
                Ok(outcome) => outcome,
                Err(e) => SendOutcome::PostSendError(ErrorCode::StorageOther(format!(
                    "s3 multipart io task failed: {e}"
                ))),
            }
        } else {
            fut.await
        }
    }
}

enum SendOutcome {
    Response(StatusCode, http::HeaderMap, Bytes),
    /// Failed before the HTTP request was transmitted (e.g. credential load / semaphore).
    PreSendError(ErrorCode),
    /// Failed while transmitting or reading the HTTP response (remote outcome may be ambiguous).
    PostSendError(ErrorCode),
}

async fn load_and_sign<T>(
    credentials: &CredentialSource,
    signer: &AwsV4Signer,
    req: &mut Request<T>,
) -> Result<()> {
    let cred = match credentials {
        CredentialSource::Anonymous => None,
        CredentialSource::Static(cred) => Some(cred.clone()),
        CredentialSource::Dynamic {
            loader,
            credential_loaded,
            http_client,
        } => {
            let cred = loader
                .load_credential(http_client.clone())
                .await
                .map_err(|e| {
                    ErrorCode::StorageOther(format!("failed to load s3 credential: {e}"))
                })?;
            if let Some(cred) = cred {
                credential_loaded.store(true, Ordering::Relaxed);
                Some(cred)
            } else if credential_loaded.load(Ordering::Relaxed) {
                return Err(ErrorCode::StorageOther(
                    "s3 credential was previously loaded but failed to refresh",
                ));
            } else {
                None
            }
        }
    };
    if let Some(cred) = cred {
        signer
            .sign(req, &cred)
            .map_err(|e| ErrorCode::StorageOther(format!("failed to sign s3 request: {e}")))?;
        // Remove Host header after signing so reqwest sets it per HTTP version.
        req.headers_mut().remove(HOST);
    }
    Ok(())
}

#[async_trait]
impl MultipartUploader for S3MultipartClient {
    async fn create_multipart_upload(&self, path: &str) -> Result<String> {
        let url = format!("{}?uploads", self.object_url(path));
        for attempt in 0..MAX_RETRY_ATTEMPTS {
            let mut builder = Request::post(&url).header(CONTENT_LENGTH, 0);
            if let Some(sc) = &self.default_storage_class {
                builder = builder.header(HeaderName::from_static(X_AMZ_STORAGE_CLASS), sc.clone());
            }
            let req = builder
                .body(Buffer::new())
                .map_err(|e| ErrorCode::StorageOther(format!("build create multipart req: {e}")))?;

            match self.sign_and_send_once(req).await {
                SendOutcome::Response(status, _headers, body) if status.is_success() => {
                    let body_str = std::str::from_utf8(&body).map_err(|_| {
                        ErrorCode::StorageOther(format!(
                            "CreateMultipartUpload response is not valid UTF-8: {}",
                            truncate_error_body(&body)
                        ))
                    })?;
                    return parse_upload_id(body_str);
                }
                SendOutcome::Response(status, _headers, body) => {
                    let retryable = is_retryable_http_error(status, &body);
                    if retryable && attempt + 1 < MAX_RETRY_ATTEMPTS {
                        backoff_sleep(attempt).await;
                        continue;
                    }
                    return Err(ErrorCode::StorageOther(format!(
                        "CreateMultipartUpload failed with status {}: {}",
                        status,
                        truncate_error_body(&body)
                    )));
                }
                // Pre-send failures (e.g. stalled credential refresh) never transmitted a request,
                // and post-send transport errors may have already created an UploadId on S3.
                SendOutcome::PreSendError(e) | SendOutcome::PostSendError(e) => return Err(e),
            }
        }
        unreachable!()
    }

    async fn upload_part(
        &self,
        path: &str,
        upload_id: &str,
        part_number: u16,
        body: Vec<Bytes>,
    ) -> Result<CompletedMultipartPart> {
        let url = format!(
            "{}?partNumber={}&uploadId={}",
            self.object_url(path),
            part_number,
            percent_encode_query_value(upload_id)
        );
        let content_len: usize = body.iter().map(Bytes::len).sum();

        for attempt in 0..MAX_RETRY_ATTEMPTS {
            let req = Request::put(&url)
                .header(CONTENT_LENGTH, content_len)
                .body(Buffer::from(body.clone()))
                .map_err(|e| ErrorCode::StorageOther(format!("build upload part req: {e}")))?;

            match self.sign_and_send_once(req).await {
                SendOutcome::Response(status, headers, _resp_body) if status.is_success() => {
                    let etag = headers
                        .get(ETAG)
                        .and_then(|v| v.to_str().ok())
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| {
                            ErrorCode::StorageOther(format!(
                                "UploadPart {} response missing ETag header",
                                part_number
                            ))
                        })?
                        .to_string();
                    return Ok(CompletedMultipartPart { part_number, etag });
                }
                SendOutcome::Response(status, _headers, resp_body) => {
                    if is_retryable_http_error(status, &resp_body)
                        && attempt + 1 < MAX_RETRY_ATTEMPTS
                    {
                        backoff_sleep(attempt).await;
                        continue;
                    }
                    return Err(ErrorCode::StorageOther(format!(
                        "UploadPart {} failed with status {}: {}",
                        part_number,
                        status,
                        truncate_error_body(&resp_body)
                    )));
                }
                SendOutcome::PreSendError(e) => return Err(e),
                SendOutcome::PostSendError(e) => {
                    if attempt + 1 < MAX_RETRY_ATTEMPTS {
                        backoff_sleep(attempt).await;
                        continue;
                    }
                    return Err(e);
                }
            }
        }
        unreachable!()
    }

    async fn complete_multipart_upload(
        &self,
        path: &str,
        upload_id: &str,
        parts: &[CompletedMultipartPart],
    ) -> Result<()> {
        let xml_body = build_complete_multipart_xml(parts)?;
        let xml_bytes = Bytes::from(xml_body);
        let url = format!(
            "{}?uploadId={}",
            self.object_url(path),
            percent_encode_query_value(upload_id)
        );

        for attempt in 0..MAX_RETRY_ATTEMPTS {
            let req = Request::post(&url)
                .header(CONTENT_LENGTH, xml_bytes.len())
                .header(CONTENT_TYPE, "application/xml")
                .body(Buffer::from(xml_bytes.clone()))
                .map_err(|e| {
                    ErrorCode::StorageOther(format!("build complete multipart req: {e}"))
                })?;

            match self.sign_and_send_once(req).await {
                SendOutcome::Response(status, _headers, resp_body) if status.is_success() => {
                    // S3 CompleteMultipartUpload may return HTTP 200 with an XML <Error> body
                    // when assembly fails after keep-alive whitespace was already sent.
                    match check_complete_response_body(&resp_body) {
                        Ok(()) => return Ok(()),
                        Err((retryable, err)) => {
                            if retryable && attempt + 1 < MAX_RETRY_ATTEMPTS {
                                backoff_sleep(attempt).await;
                                continue;
                            }
                            return Err(err);
                        }
                    }
                }
                SendOutcome::Response(status, _headers, resp_body) => {
                    if is_retryable_http_error(status, &resp_body)
                        && attempt + 1 < MAX_RETRY_ATTEMPTS
                    {
                        backoff_sleep(attempt).await;
                        continue;
                    }
                    return Err(ErrorCode::StorageOther(format!(
                        "CompleteMultipartUpload failed with status {}: {}",
                        status,
                        truncate_error_body(&resp_body)
                    )));
                }
                // Do not retry CompleteMultipartUpload on ambiguous transport/timeout errors:
                // S3 may have already committed the object, in which case a blind retry gets
                // NoSuchUpload. Return the error so no block metadata is published on ambiguity.
                SendOutcome::PreSendError(e) | SendOutcome::PostSendError(e) => return Err(e),
            }
        }
        unreachable!()
    }

    async fn abort_multipart_upload(&self, path: &str, upload_id: &str) -> Result<()> {
        let url = format!(
            "{}?uploadId={}",
            self.object_url(path),
            percent_encode_query_value(upload_id)
        );

        for attempt in 0..MAX_RETRY_ATTEMPTS {
            let req = Request::delete(&url)
                .body(Buffer::new())
                .map_err(|e| ErrorCode::StorageOther(format!("build abort multipart req: {e}")))?;

            match self.sign_and_send_once(req).await {
                SendOutcome::Response(status, _headers, _body)
                    if status.is_success() || status == StatusCode::NOT_FOUND =>
                {
                    return Ok(());
                }
                SendOutcome::Response(status, _headers, body) => {
                    if is_retryable_http_error(status, &body) && attempt + 1 < MAX_RETRY_ATTEMPTS {
                        backoff_sleep(attempt).await;
                        continue;
                    }
                    return Err(ErrorCode::StorageOther(format!(
                        "AbortMultipartUpload failed with status {}: {}",
                        status,
                        truncate_error_body(&body)
                    )));
                }
                SendOutcome::PreSendError(e) => return Err(e),
                SendOutcome::PostSendError(e) => {
                    if attempt + 1 < MAX_RETRY_ATTEMPTS {
                        backoff_sleep(attempt).await;
                        continue;
                    }
                    return Err(e);
                }
            }
        }
        unreachable!()
    }
}

fn build_s3_endpoint(
    raw_endpoint: Option<&str>,
    bucket: &str,
    region: &str,
    enable_virtual_host_style: bool,
) -> String {
    let mut endpoint = match raw_endpoint {
        Some(ep) if !ep.is_empty() => {
            if ep.starts_with("http://") || ep.starts_with("https://") {
                ep.to_string()
            } else {
                format!("https://{ep}")
            }
        }
        _ => "https://s3.amazonaws.com".to_string(),
    };

    endpoint = endpoint.replace(&format!("//{bucket}."), "//");
    if let Ok(url) = Url::from_str(&endpoint) {
        endpoint = url.to_string().trim_end_matches('/').to_string();
    } else {
        endpoint = endpoint.trim_end_matches('/').to_string();
    }

    if endpoint == "https://s3.amazonaws.com" {
        endpoint = format!("https://s3.{region}.amazonaws.com");
    }

    if enable_virtual_host_style {
        endpoint = endpoint.replacen("//", &format!("//{bucket}."), 1);
    } else {
        let _ = write!(endpoint, "/{bucket}");
    }
    endpoint
}

/// RFC 3986 / AWS SigV4 query-value percent encoding (encodes `/`, `+`, `=`, etc.).
fn percent_encode_query_value(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            let _ = write!(out, "%{:02X}", byte);
        }
    }
    out
}

fn is_cloudflare_r2_endpoint(endpoint: &str) -> bool {
    Url::from_str(endpoint)
        .ok()
        .and_then(|u| u.host_str().map(str::to_ascii_lowercase))
        .is_some_and(|host| host.ends_with(".r2.cloudflarestorage.com"))
}

struct ParsedXmlRoot<'a> {
    root_local: &'a str,
    /// Direct child elements of the root: `(local_name, trimmed_text)`.
    children: Vec<(&'a str, String)>,
}

impl<'a> ParsedXmlRoot<'a> {
    fn child(&self, local: &str) -> Option<&str> {
        self.children
            .iter()
            .find_map(|(name, val)| (*name == local).then_some(val.as_str()))
    }
}

fn xml_local_name(qname: &str) -> &str {
    qname.rsplit_once(':').map_or(qname, |(_, local)| local)
}

fn is_valid_xml_qname(qname: &str) -> bool {
    if qname.is_empty() || qname.starts_with(':') || qname.ends_with(':') {
        return false;
    }
    let mut colon_count = 0usize;
    for b in qname.bytes() {
        if b == b':' {
            colon_count += 1;
            if colon_count > 1 {
                return false;
            }
        } else if !(b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.')) {
            return false;
        }
    }
    true
}

/// Find the end of an XML tag (`>`), ignoring `>` inside single- or double-quoted attributes
/// and rejecting unquoted `<` inside the tag body.
fn find_tag_end(s: &str) -> Option<usize> {
    let mut quote: Option<u8> = None;
    for (idx, b) in s.bytes().enumerate().skip(1) {
        match quote {
            Some(q) if b == q => quote = None,
            Some(_) => {}
            None if b == b'"' || b == b'\'' => quote = Some(b),
            None if b == b'<' => return None,
            None if b == b'>' => return Some(idx),
            None => {}
        }
    }
    None
}

/// Structural XML parser for small S3 multipart responses.
///
/// Validates XML declarations/comments/CDATA, a single balanced root element (supporting default
/// namespaces, prefixed namespaces, and multiline attributes), matching closing tags, and
/// complete termination at EOF. Collects text of direct child elements by XML local name.
fn parse_s3_xml_root(xml: &str) -> std::result::Result<ParsedXmlRoot<'_>, &'static str> {
    let xml = xml.strip_prefix('\u{feff}').unwrap_or(xml);
    let mut pos = 0usize;
    let bytes = xml.as_bytes();
    let mut root_local: Option<&str> = None;
    let mut stack: Vec<&str> = Vec::new();
    let mut children: Vec<(&str, String)> = Vec::new();
    let mut direct_child_text: Option<String> = None;

    while pos < bytes.len() {
        if bytes[pos] != b'<' {
            let next_lt = xml[pos..].find('<').map_or(bytes.len(), |r| pos + r);
            let segment = &xml[pos..next_lt];
            if stack.is_empty() && !segment.trim().is_empty() {
                return Err("unexpected non-whitespace text outside XML root element");
            }
            if stack.len() == 2
                && let Some(buf) = direct_child_text.as_mut()
            {
                buf.push_str(segment);
            }
            pos = next_lt;
            continue;
        }

        let rest = &xml[pos..];
        if rest.starts_with("<!--") {
            let end = rest.find("-->").ok_or("unterminated XML comment")?;
            pos += end + 3;
            continue;
        }
        if rest.starts_with("<?") {
            let end = rest
                .find("?>")
                .ok_or("unterminated XML processing instruction")?;
            pos += end + 2;
            continue;
        }
        if rest.starts_with("<![CDATA[") {
            if stack.is_empty() {
                return Err("unexpected CDATA outside XML root element");
            }
            let end = rest.find("]]>").ok_or("unterminated XML CDATA")?;
            if stack.len() == 2
                && let Some(buf) = direct_child_text.as_mut()
            {
                buf.push_str(&rest[9..end]);
            }
            pos += end + 3;
            continue;
        }
        if rest.starts_with("<!") {
            return Err("unexpected XML DTD or declaration");
        }

        let rel_end = find_tag_end(rest).ok_or("unterminated XML tag")?;
        let tag_inner = &rest[1..rel_end];
        let tag_end_pos = pos + rel_end + 1;

        if let Some(closing) = tag_inner.strip_prefix('/') {
            let qname = closing.trim();
            if !is_valid_xml_qname(qname) {
                return Err("malformed XML closing tag");
            }
            let expected = stack.pop().ok_or("unexpected XML closing tag")?;
            if expected != qname {
                return Err("mismatched XML closing tag");
            }
            if stack.len() == 1
                && let Some(text) = direct_child_text.take()
            {
                children.push((xml_local_name(qname), text.trim().to_string()));
            }
        } else {
            let (body, self_closing) = match tag_inner.strip_suffix('/') {
                Some(b) => (b, true),
                None => (tag_inner, false),
            };
            let trimmed = body.trim();
            if trimmed.is_empty() {
                return Err("empty XML opening tag");
            }
            let qname_end = trimmed
                .find(|c: char| c.is_ascii_whitespace())
                .unwrap_or(trimmed.len());
            let qname = &trimmed[..qname_end];
            if !is_valid_xml_qname(qname) {
                return Err("malformed XML opening tag");
            }
            let local = xml_local_name(qname);

            if stack.is_empty() {
                if root_local.is_some() {
                    return Err("multiple XML root elements");
                }
                root_local = Some(local);
            }

            if !self_closing {
                stack.push(qname);
                if stack.len() == 2 {
                    direct_child_text = Some(String::new());
                } else {
                    // Nested descendant inside a direct child: not a simple leaf value.
                    direct_child_text = None;
                }
            } else if stack.len() == 1 {
                children.push((local, String::new()));
            }
        }

        pos = tag_end_pos;
    }

    if !stack.is_empty() {
        return Err("truncated XML document with unclosed element");
    }
    let root_local = root_local.ok_or("empty XML document")?;
    Ok(ParsedXmlRoot {
        root_local,
        children,
    })
}

fn parse_upload_id(xml: &str) -> Result<String> {
    let parsed = parse_s3_xml_root(xml).map_err(|reason| {
        ErrorCode::StorageOther(format!(
            "CreateMultipartUpload invalid XML ({reason}): {}",
            truncate_error_body(xml.as_bytes())
        ))
    })?;
    if parsed.root_local != "InitiateMultipartUploadResult" {
        return Err(ErrorCode::StorageOther(format!(
            "CreateMultipartUpload unexpected XML root <{}>: {}",
            parsed.root_local,
            truncate_error_body(xml.as_bytes())
        )));
    }
    let raw = parsed.child("UploadId").ok_or_else(|| {
        ErrorCode::StorageOther(format!(
            "CreateMultipartUpload response missing <UploadId>: {}",
            truncate_error_body(xml.as_bytes())
        ))
    })?;
    if raw.is_empty() {
        return Err(ErrorCode::StorageOther(
            "CreateMultipartUpload returned empty <UploadId>",
        ));
    }
    Ok(xml_unescape(raw))
}

fn build_complete_multipart_xml(parts: &[CompletedMultipartPart]) -> Result<String> {
    if parts.is_empty() {
        return Err(ErrorCode::Internal(
            "CompleteMultipartUpload requires at least one part",
        ));
    }
    let mut prev = 0u16;
    let mut xml = String::with_capacity(parts.len() * 64 + 64);
    xml.push_str("<CompleteMultipartUpload>");
    for part in parts {
        if part.part_number == 0 || part.part_number > 10_000 {
            return Err(ErrorCode::Internal(format!(
                "CompleteMultipartUpload part number {} out of range 1..=10000",
                part.part_number
            )));
        }
        if part.part_number <= prev {
            return Err(ErrorCode::Internal(format!(
                "CompleteMultipartUpload parts must be strictly ascending: {} after {}",
                part.part_number, prev
            )));
        }
        prev = part.part_number;
        let _ = write!(
            xml,
            "<Part><PartNumber>{}</PartNumber><ETag>{}</ETag></Part>",
            part.part_number,
            xml_escape(&part.etag)
        );
    }
    xml.push_str("</CompleteMultipartUpload>");
    Ok(xml)
}

fn check_complete_response_body(body: &[u8]) -> std::result::Result<(), (bool, ErrorCode)> {
    let text = std::str::from_utf8(body).map_err(|_| {
        (
            false,
            ErrorCode::StorageOther(format!(
                "CompleteMultipartUpload 200 response is not valid UTF-8: {}",
                truncate_error_body(body)
            )),
        )
    })?;
    let parsed = parse_s3_xml_root(text).map_err(|reason| {
        (
            false,
            ErrorCode::StorageOther(format!(
                "CompleteMultipartUpload malformed 200 XML ({reason}): {}",
                truncate_error_body(body)
            )),
        )
    })?;
    match parsed.root_local {
        "Error" => {
            let code = parsed.child("Code");
            let retryable = matches!(
                code,
                Some("InternalError" | "SlowDown" | "ServiceUnavailable" | "RequestTimeout")
            );
            Err((
                retryable,
                ErrorCode::StorageOther(format!(
                    "CompleteMultipartUpload returned XML error in 200 response: {}",
                    truncate_error_body(body)
                )),
            ))
        }
        "CompleteMultipartUploadResult" => {
            if parsed.child("ETag").is_none_or(str::is_empty) {
                return Err((
                    false,
                    ErrorCode::StorageOther(format!(
                        "CompleteMultipartUpload 200 response missing <ETag>: {}",
                        truncate_error_body(body)
                    )),
                ));
            }
            Ok(())
        }
        other => Err((
            false,
            ErrorCode::StorageOther(format!(
                "CompleteMultipartUpload unexpected XML root <{other}>: {}",
                truncate_error_body(body)
            )),
        )),
    }
}

fn xml_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(ch),
        }
    }
    out
}

fn xml_unescape(s: &str) -> String {
    s.replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&amp;", "&")
}

fn is_retryable_http_error(status: StatusCode, body: &[u8]) -> bool {
    if status.is_server_error()
        || status == StatusCode::TOO_MANY_REQUESTS
        || status == StatusCode::REQUEST_TIMEOUT
    {
        return true;
    }
    if status == StatusCode::BAD_REQUEST || status == StatusCode::CONFLICT {
        let text = String::from_utf8_lossy(body);
        if let Ok(parsed) = parse_s3_xml_root(&text)
            && parsed.root_local == "Error"
            && matches!(
                parsed.child("Code"),
                Some("RequestTimeout" | "SlowDown" | "OperationAborted")
            )
        {
            return true;
        }
    }
    false
}

fn truncate_error_body(body: &[u8]) -> String {
    const MAX_LEN: usize = 512;
    let s = String::from_utf8_lossy(body);
    if s.len() <= MAX_LEN {
        s.into_owned()
    } else {
        let mut end = MAX_LEN;
        while !s.is_char_boundary(end) && end > 0 {
            end -= 1;
        }
        format!("{}...", &s[..end])
    }
}

async fn backoff_sleep(attempt: usize) {
    let base_ms = 100u64 << attempt.min(4);
    let jitter_ms = rand::thread_rng().gen_range(0..=base_ms / 2);
    tokio::time::sleep(Duration::from_millis(base_ms + jitter_ms)).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_s3_endpoint() {
        assert_eq!(
            build_s3_endpoint(None, "my-bucket", "us-west-2", false),
            "https://s3.us-west-2.amazonaws.com/my-bucket"
        );
        assert_eq!(
            build_s3_endpoint(None, "my-bucket", "us-west-2", true),
            "https://my-bucket.s3.us-west-2.amazonaws.com"
        );
        assert_eq!(
            build_s3_endpoint(
                Some("https://s3.amazonaws.com"),
                "my-bucket",
                "ap-northeast-1",
                false
            ),
            "https://s3.ap-northeast-1.amazonaws.com/my-bucket"
        );
        assert_eq!(
            build_s3_endpoint(
                Some("http://127.0.0.1:9900/"),
                "testbucket",
                "us-east-1",
                false
            ),
            "http://127.0.0.1:9900/testbucket"
        );
        assert_eq!(
            build_s3_endpoint(
                Some("https://my-bucket.s3.us-west-2.amazonaws.com"),
                "my-bucket",
                "us-west-2",
                true
            ),
            "https://my-bucket.s3.us-west-2.amazonaws.com"
        );
    }

    #[test]
    fn test_directory_bucket_and_r2_rejected() {
        let dir_cfg = StorageS3Config {
            bucket: "my-bucket--usw2-az1--x-s3".to_string(),
            region: "us-west-2".to_string(),
            ..Default::default()
        };
        assert!(
            S3MultipartClient::try_from_config(&dir_cfg, EndpointPolicyScope::Trusted)
                .unwrap()
                .is_none()
        );

        let r2_cfg = StorageS3Config {
            endpoint_url: "https://acct123.r2.cloudflarestorage.com".to_string(),
            bucket: "my-r2-bucket".to_string(),
            region: "auto".to_string(),
            ..Default::default()
        };
        assert!(
            S3MultipartClient::try_from_config(&r2_cfg, EndpointPolicyScope::Trusted)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_object_url_normalizes_repeated_slashes_like_opendal() {
        let cfg = StorageS3Config {
            endpoint_url: "http://127.0.0.1:9900".to_string(),
            bucket: "testbucket".to_string(),
            region: "us-east-1".to_string(),
            root: "admin".to_string(),
            allow_credential_chain: Some(false),
            ..Default::default()
        };
        let client = S3MultipartClient::try_from_config(&cfg, EndpointPolicyScope::Trusted)
            .unwrap()
            .unwrap();
        assert_eq!(
            client.object_url("tmp//sess///_b/1.parquet"),
            client.object_url("tmp/sess/_b/1.parquet")
        );
        assert_eq!(
            client.object_url("/tmp//sess/_b/1.parquet"),
            "http://127.0.0.1:9900/testbucket/admin/tmp/sess/_b/1.parquet"
        );
    }

    #[test]
    fn test_percent_encode_query_value() {
        assert_eq!(
            percent_encode_query_value("abc/def+ghi=123~._-"),
            "abc%2Fdef%2Bghi%3D123~._-"
        );
    }

    #[test]
    fn test_xml_roundtrip_and_error_checks() {
        let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<InitiateMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Bucket>example-bucket</Bucket>
  <Key>example-object</Key>
  <UploadId>VXBsb2FkIElE&amp;123</UploadId>
</InitiateMultipartUploadResult>"#;
        assert_eq!(parse_upload_id(xml).unwrap(), "VXBsb2FkIElE&123");

        let parts = vec![
            CompletedMultipartPart {
                part_number: 1,
                etag: "\"aaa\"".to_string(),
            },
            CompletedMultipartPart {
                part_number: 5,
                etag: "\"bbb\"".to_string(),
            },
            CompletedMultipartPart {
                part_number: 14,
                etag: "\"ccc\"".to_string(),
            },
        ];
        let body = build_complete_multipart_xml(&parts).unwrap();
        assert_eq!(
            body,
            "<CompleteMultipartUpload>\
             <Part><PartNumber>1</PartNumber><ETag>&quot;aaa&quot;</ETag></Part>\
             <Part><PartNumber>5</PartNumber><ETag>&quot;bbb&quot;</ETag></Part>\
             <Part><PartNumber>14</PartNumber><ETag>&quot;ccc&quot;</ETag></Part>\
             </CompleteMultipartUpload>"
        );

        // Non-ascending parts must be rejected.
        let bad_order = vec![parts[1].clone(), parts[0].clone()];
        assert!(build_complete_multipart_xml(&bad_order).is_err());

        // 200 OK with XML <Error> must fail, flagging InternalError as retryable.
        let (retryable, _) = check_complete_response_body(
            b"   <Error><Code>InternalError</Code><Message>boom</Message></Error>",
        )
        .unwrap_err();
        assert!(retryable);
        let (retryable, _) = check_complete_response_body(
            b"<Error><Code>InvalidPart</Code><Message>bad</Message></Error>",
        )
        .unwrap_err();
        assert!(!retryable);
        // Truncated opening tag or missing ETag must be rejected.
        assert!(check_complete_response_body(b"<CompleteMultipartUploadResult").is_err());
        assert!(
            check_complete_response_body(
                b"<CompleteMultipartUploadResult></CompleteMultipartUploadResult>"
            )
            .is_err()
        );
        // Valid namespaced response with ETag passes.
        assert!(
            check_complete_response_body(
                b"<CompleteMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><ETag>\"ok\"</ETag></CompleteMultipartUploadResult>"
            )
            .is_ok()
        );
        // Retryable 400/409 XML error codes match OpenDAL S3 rules.
        assert!(is_retryable_http_error(
            StatusCode::BAD_REQUEST,
            b"<Error><Code>RequestTimeout</Code></Error>"
        ));
        assert!(is_retryable_http_error(
            StatusCode::CONFLICT,
            b"<Error><Code>OperationAborted</Code></Error>"
        ));
        assert!(!is_retryable_http_error(
            StatusCode::BAD_REQUEST,
            b"<Error><Code>InvalidArgument</Code></Error>"
        ));
    }

    #[tokio::test]
    async fn test_s3_multipart_http_wire_protocol() {
        use tokio::io::AsyncReadExt;
        use tokio::io::AsyncWriteExt;
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = databend_common_base::runtime::spawn(async move {
            let mut seen_requests = Vec::new();
            for _ in 0..6 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let header_end;
                loop {
                    let n = stream.read(&mut tmp).await.unwrap();
                    assert!(n > 0);
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        header_end = pos + 4;
                        break;
                    }
                }
                let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
                let mut content_len = 0usize;
                for line in head.lines().skip(1) {
                    if let Some((k, v)) = line.split_once(':') {
                        let k_lower = k.trim().to_ascii_lowercase();
                        assert!(
                            !k_lower.starts_with("x-amz-checksum-"),
                            "unexpected checksum header: {k}"
                        );
                        if k_lower == "content-length" {
                            content_len = v.trim().parse().unwrap();
                        }
                    }
                }
                while buf.len() < header_end + content_len {
                    let n = stream.read(&mut tmp).await.unwrap();
                    assert!(n > 0);
                    buf.extend_from_slice(&tmp[..n]);
                }
                let body = buf[header_end..header_end + content_len].to_vec();
                let req_line = head.lines().next().unwrap().to_string();
                assert!(
                    head.to_ascii_lowercase()
                        .contains("authorization: aws4-hmac-sha256"),
                    "missing SigV4 header: {head}"
                );

                let resp = if req_line.starts_with("POST ") && req_line.contains("?uploads") {
                    let xml = "<InitiateMultipartUploadResult><UploadId>up/1+2=3</UploadId></InitiateMultipartUploadResult>";
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        xml.len(),
                        xml
                    )
                } else if req_line.starts_with("PUT ") {
                    let etag = if req_line.contains("partNumber=1&") {
                        "\"etag-1\""
                    } else if req_line.contains("partNumber=5&") {
                        "\"etag-5\""
                    } else {
                        "\"etag-14\""
                    };
                    format!(
                        "HTTP/1.1 200 OK\r\nETag: {etag}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    )
                } else if req_line.starts_with("POST ") && req_line.contains("?uploadId=") {
                    let xml = "<CompleteMultipartUploadResult><ETag>\"final\"</ETag></CompleteMultipartUploadResult>";
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        xml.len(),
                        xml
                    )
                } else if req_line.starts_with("DELETE ") {
                    "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        .to_string()
                } else {
                    panic!("unexpected request: {req_line}");
                };
                seen_requests.push((req_line, body));
                stream.write_all(resp.as_bytes()).await.unwrap();
                stream.shutdown().await.unwrap();
            }
            seen_requests
        });

        let cfg = StorageS3Config {
            endpoint_url: format!("http://{addr}"),
            bucket: "testbucket".to_string(),
            region: "us-east-1".to_string(),
            root: "prefix".to_string(),
            access_key_id: "minioadmin".to_string(),
            secret_access_key: "minioadmin".to_string(),
            allow_credential_chain: Some(false),
            ..Default::default()
        };
        let client = S3MultipartClient::try_from_config(&cfg, EndpointPolicyScope::Trusted)
            .unwrap()
            .unwrap();

        let upload_id = client
            .create_multipart_upload("blocks/b1.parquet")
            .await
            .unwrap();
        assert_eq!(upload_id, "up/1+2=3");

        let p1 = client
            .upload_part("blocks/b1.parquet", &upload_id, 1, vec![
                Bytes::from_static(b"PAR1"),
                Bytes::from_static(b"col0"),
            ])
            .await
            .unwrap();
        let p5 = client
            .upload_part("blocks/b1.parquet", &upload_id, 5, vec![
                Bytes::from_static(b"col1"),
            ])
            .await
            .unwrap();
        let p14 = client
            .upload_part("blocks/b1.parquet", &upload_id, 14, vec![
                Bytes::from_static(b"footerPAR1"),
            ])
            .await
            .unwrap();

        client
            .complete_multipart_upload("blocks/b1.parquet", &upload_id, &[p1, p5, p14])
            .await
            .unwrap();

        client
            .abort_multipart_upload("blocks/b1.parquet", &upload_id)
            .await
            .unwrap();

        let reqs = server.await.unwrap();
        assert_eq!(reqs.len(), 6);
        assert!(
            reqs[0]
                .0
                .starts_with("POST /testbucket/prefix/blocks/b1.parquet?uploads ")
        );
        assert!(reqs[1].0.contains("partNumber=1&uploadId=up%2F1%2B2%3D3"));
        assert_eq!(reqs[1].1, b"PAR1col0");
        assert!(reqs[2].0.contains("partNumber=5&uploadId=up%2F1%2B2%3D3"));
        assert!(reqs[3].0.contains("partNumber=14&uploadId=up%2F1%2B2%3D3"));
        assert!(
            reqs[4]
                .0
                .starts_with("POST /testbucket/prefix/blocks/b1.parquet?uploadId=up%2F1%2B2%3D3 ")
        );
        let complete_xml = String::from_utf8(reqs[4].1.clone()).unwrap();
        assert!(complete_xml.contains("<PartNumber>1</PartNumber>"));
        assert!(complete_xml.contains("<PartNumber>5</PartNumber>"));
        assert!(complete_xml.contains("<PartNumber>14</PartNumber>"));
        assert!(
            reqs[5].0.starts_with(
                "DELETE /testbucket/prefix/blocks/b1.parquet?uploadId=up%2F1%2B2%3D3 "
            )
        );
    }

    #[test]
    fn test_xml_parser_namespaces_multiline_and_rejections() {
        // Prefixed namespace + XML declaration + multiline attributes.
        let prefixed = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n\
            <!-- comment -->\n\
            <s3:CompleteMultipartUploadResult\n\
              xmlns:s3=\"http://s3.amazonaws.com/doc/2006-03-01/\">\n\
              <s3:ETag>\"prefixed-etag\"</s3:ETag>\n\
            </s3:CompleteMultipartUploadResult>";
        assert!(check_complete_response_body(prefixed.as_bytes()).is_ok());

        // Non-result root wrapping a CompleteMultipartUploadResult element must be rejected.
        let wrapped = "<Other><CompleteMultipartUploadResult><ETag>\"x\"</ETag></CompleteMultipartUploadResult></Other>";
        assert!(check_complete_response_body(wrapped.as_bytes()).is_err());

        // Mismatched closing tag, unquoted `<` in tag, invalid UTF-8, and truncated XML must fail.
        let mismatched =
            "<CompleteMultipartUploadResult><ETag>\"x\"</Other></CompleteMultipartUploadResult>";
        assert!(check_complete_response_body(mismatched.as_bytes()).is_err());
        let stray_lt =
            "<CompleteMultipartUploadResult <ETag>\"x\"</ETag></CompleteMultipartUploadResult>";
        assert!(check_complete_response_body(stray_lt.as_bytes()).is_err());
        let truncated = "<CompleteMultipartUploadResult><ETag>\"x\"</ETag>";
        assert!(check_complete_response_body(truncated.as_bytes()).is_err());
        assert!(check_complete_response_body(&[0xff, 0xfe]).is_err());

        // Comment or CDATA inside <ETag> and UTF-8 BOM are handled structurally.
        let with_comment_and_cdata = "\u{feff}<CompleteMultipartUploadResult>\
            <ETag><!-- c --><![CDATA[\"cdata-etag\"]]></ETag>\
            </CompleteMultipartUploadResult>";
        assert!(check_complete_response_body(with_comment_and_cdata.as_bytes()).is_ok());
        let only_comment_etag = "<CompleteMultipartUploadResult><ETag><!-- empty --></ETag></CompleteMultipartUploadResult>";
        assert!(check_complete_response_body(only_comment_etag.as_bytes()).is_err());
    }

    #[tokio::test]
    async fn test_streaming_chunked_response_stops_at_1mib_cap_without_eof() {
        use tokio::io::AsyncReadExt;
        use tokio::io::AsyncWriteExt;
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let _server = databend_common_base::runtime::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut tmp = [0u8; 2048];
            let _ = stream.read(&mut tmp).await;
            let header = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n";
            let _ = stream.write_all(header.as_bytes()).await;
            // Stream > 1 MiB in 64 KiB chunks and intentionally NEVER send the terminal 0-chunk EOF.
            let chunk_payload = vec![b'A'; 64 * 1024];
            let chunk_header = format!("{:x}\r\n", chunk_payload.len());
            for _ in 0..24 {
                if stream.write_all(chunk_header.as_bytes()).await.is_err()
                    || stream.write_all(&chunk_payload).await.is_err()
                    || stream.write_all(b"\r\n").await.is_err()
                {
                    break;
                }
            }
            // Hold socket open if client didn't disconnect on cap.
            tokio::time::sleep(Duration::from_secs(10)).await;
        });

        let cfg = StorageS3Config {
            endpoint_url: format!("http://{addr}"),
            bucket: "testbucket".to_string(),
            region: "us-east-1".to_string(),
            access_key_id: "minioadmin".to_string(),
            secret_access_key: "minioadmin".to_string(),
            allow_credential_chain: Some(false),
            ..Default::default()
        };
        let client = S3MultipartClient::try_from_config(&cfg, EndpointPolicyScope::Trusted)
            .unwrap()
            .unwrap();
        let err = tokio::time::timeout(
            Duration::from_secs(3),
            client.create_multipart_upload("blocks/oversized.parquet"),
        )
        .await
        .expect("client must abort on 1 MiB cap without waiting for EOF")
        .unwrap_err();
        assert!(err.message().contains("exceeded limit"));
    }

    #[tokio::test]
    async fn test_stalled_credential_loader_times_out_before_sending_http() {
        use std::sync::atomic::AtomicUsize;

        use tokio::net::TcpListener;

        struct StalledLoader;
        #[async_trait]
        impl AwsCredentialLoad for StalledLoader {
            async fn load_credential(
                &self,
                _client: reqwest::Client,
            ) -> anyhow::Result<Option<AwsCredential>> {
                tokio::time::sleep(Duration::from_secs(30)).await;
                Ok(None)
            }
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_bg = hits.clone();
        let _server = databend_common_base::runtime::spawn(async move {
            if listener.accept().await.is_ok() {
                hits_bg.fetch_add(1, Ordering::SeqCst);
            }
        });

        let client = Arc::new(S3MultipartClient {
            endpoint: format!("http://{addr}/testbucket"),
            root: "/".to_string(),
            default_storage_class: None,
            signer: Arc::new(AwsV4Signer::new("s3", "us-east-1")),
            credentials: Arc::new(CredentialSource::Dynamic {
                loader: Box::new(StalledLoader),
                credential_loaded: AtomicBool::new(false),
                http_client: reqwest::Client::new(),
            }),
            http_client: HttpClient::with(get_http_client(None, EndpointPolicyScope::Trusted)),
            io_semaphore: Some(Arc::new(Semaphore::new(1))),
            io_timeout: Duration::from_millis(80),
        });

        let client2 = client.clone();
        let (res1, res2) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(
                client.create_multipart_upload("blocks/stalled1.parquet"),
                client2.create_multipart_upload("blocks/stalled2.parquet"),
            )
        })
        .await
        .expect("stalled credential refresh must time out and release queued waiters");
        assert!(
            res1.unwrap_err()
                .message()
                .contains("credential load timed out")
        );
        assert!(
            res2.unwrap_err()
                .message()
                .contains("credential load timed out")
        );
        assert_eq!(
            hits.load(Ordering::SeqCst),
            0,
            "no HTTP Create request may be sent when credential refresh times out"
        );
        // Semaphore permit must be released after both attempts time out.
        assert_eq!(client.io_semaphore.as_ref().unwrap().available_permits(), 1);
    }
}
