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
use std::io::Error;
use std::io::ErrorKind;
use std::io::Result;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_storage::EndpointPolicyScope;
use databend_common_storage::OperatorRegistry;
use databend_common_storage::StorageSecurityRegistry;
use databend_common_storage::external_catalog_policy::CloudService;
use databend_common_storage::external_catalog_policy::is_official_endpoint;
use databend_common_storage::init_operator_via_iter;
use log::warn;
use lru::LruCache;
use opendal::Operator;
use parking_lot::Mutex;
use parking_lot::RwLock;

const GLOBAL_OPERATOR_POOL_CAPACITY: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct GlobalOperatorKey {
    scheme: &'static str,
    allow_insecure: bool,
    sorted_config: Vec<(String, String)>,
}

static GLOBAL_ICEBERG_OPERATORS: LazyLock<Mutex<LruCache<GlobalOperatorKey, Operator>>> =
    LazyLock::new(|| {
        Mutex::new(LruCache::new(
            NonZeroUsize::new(GLOBAL_OPERATOR_POOL_CAPACITY).expect("non-zero capacity"),
        ))
    });

/// Monotonic refresh and hard-expiration deadlines for vended Iceberg storage credentials.
#[derive(Clone, Copy, Debug)]
pub(crate) struct IcebergPropsExpiry {
    pub(crate) refresh_at: Instant,
    pub(crate) expires_at: Instant,
}

/// Refreshes vended Iceberg storage properties (e.g. AWS STS session tokens or GCS OAuth2 tokens)
/// before or upon token expiration.
#[async_trait::async_trait]
pub(crate) trait IcebergPropsRefresher: Send + Sync {
    async fn refresh_props(&self) -> Result<(HashMap<String, String>, Option<IcebergPropsExpiry>)>;
}

struct IcebergOperatorState {
    props: HashMap<String, String>,
    operators: HashMap<String, Operator>,
    expiry: Option<IcebergPropsExpiry>,
}

pub(crate) struct IcebergFileIO {
    scheme: String,
    state: Arc<RwLock<IcebergOperatorState>>,
    /// Host of the table location. Azure paths name their endpoint host, and
    /// paths must be on the table location's host.
    table_host: Option<String>,
    /// `storage.allow_insecure`; without it, the node's default credentials
    /// are only loaded for official endpoints.
    allow_insecure: bool,
    refresher: Option<Arc<dyn IcebergPropsRefresher>>,
    refreshing: Arc<AtomicBool>,
    blocking_refresh_lock: Arc<Mutex<()>>,
}

impl IcebergFileIO {
    pub(crate) fn new(file_io: iceberg::io::FileIO, table_location: &str) -> Self {
        let (scheme, props, _extensions) = file_io.into_builder().into_parts();
        let table_host = url::Url::parse(table_location)
            .ok()
            .and_then(|url| url.host_str().map(str::to_string));
        Self::from_parts(
            scheme,
            props,
            table_host,
            StorageSecurityRegistry::allow_insecure(),
        )
    }

    pub(crate) fn with_props_refresher(
        self,
        expiry: Option<IcebergPropsExpiry>,
        refresher: Arc<dyn IcebergPropsRefresher>,
    ) -> Self {
        let mut this = self;
        this.state.write().expiry = expiry;
        this.refresher = Some(refresher);
        this
    }

    fn from_parts(
        scheme: String,
        props: HashMap<String, String>,
        table_host: Option<String>,
        allow_insecure: bool,
    ) -> Self {
        Self {
            scheme,
            state: Arc::new(RwLock::new(IcebergOperatorState {
                props,
                operators: HashMap::new(),
                expiry: None,
            })),
            table_host,
            allow_insecure,
            refresher: None,
            refreshing: Arc::new(AtomicBool::new(false)),
            blocking_refresh_lock: Arc::new(Mutex::new(())),
        }
    }

    fn ensure_fresh_props(&self) -> Result<()> {
        let Some(refresher) = &self.refresher else {
            return Ok(());
        };
        let Some(expiry) = self.state.read().expiry else {
            return Ok(());
        };
        let now = Instant::now();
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
                .is_none_or(|e| Instant::now() < e.expires_at)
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
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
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
                        let retry = Instant::now() + Duration::from_secs(30);
                        exp.refresh_at = exp.expires_at.min(retry);
                        guard.expiry = Some(exp);
                    }
                }
            }
            refreshing.store(false, Ordering::Release);
        }));
    }

    fn validate_s3_credentials(props: &HashMap<String, String>) -> Result<()> {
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
        props: &HashMap<String, String>,
        opendal_config: &mut HashMap<String, String>,
    ) -> Result<()> {
        match iceberg_storage_kind(&self.scheme) {
            "s3" => Self::insert_s3_props(props, opendal_config)?,
            "gcs" => Self::insert_gcs_props(props, opendal_config),
            "oss" => Self::insert_oss_props(props, opendal_config),
            "abfs" | "abfss" | "wasb" | "wasbs" => {
                Self::insert_azure_props(props, self.table_host.as_deref(), opendal_config)
            }
            _ => {}
        }
        Ok(())
    }

    fn insert_s3_props(
        props: &HashMap<String, String>,
        opendal_config: &mut HashMap<String, String>,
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
                "aws_session_token" | "aws_token" => {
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
        props: &HashMap<String, String>,
        opendal_config: &mut HashMap<String, String>,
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
        props: &HashMap<String, String>,
        opendal_config: &mut HashMap<String, String>,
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

    /// The Azure credential options, including Iceberg REST / Unity Catalog
    /// host-scoped SAS tokens (`adls.sas-token.<account>.dfs.<suffix>`).
    /// The endpoint comes from the location.
    fn insert_azure_props(
        props: &HashMap<String, String>,
        table_host: Option<&str>,
        opendal_config: &mut HashMap<String, String>,
    ) {
        let mut host_matched_sas: Option<&str> = None;
        for (key, value) in props {
            if let Some(host_suffix) = key
                .strip_prefix("adls.sas-token.")
                .or_else(|| key.strip_prefix("azure.sas-token."))
            {
                if !value.is_empty()
                    && table_host.is_some_and(|th| host_suffix.eq_ignore_ascii_case(th))
                {
                    host_matched_sas = Some(value.trim_start_matches('?'));
                }
                continue;
            }
            let opendal_key = match key.as_str() {
                "adls.account-name" | "azure.account-name" => "account_name",
                "adls.account-key" | "azure.account-key" => "account_key",
                "adls.sas-token" | "azure.sas-token" => {
                    opendal_config.insert(
                        "sas_token".to_string(),
                        value.trim_start_matches('?').to_string(),
                    );
                    continue;
                }
                "adls.tenant-id" => "tenant_id",
                "adls.client-id" => "client_id",
                "adls.client-secret" => "client_secret",
                "adls.authority-host" => "authority_host",
                _ => continue,
            };
            opendal_config.insert(opendal_key.to_string(), value.clone());
        }
        if let Some(sas) = host_matched_sas {
            opendal_config.insert("sas_token".to_string(), sas.to_string());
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
        let scope = if self.allow_insecure {
            EndpointPolicyScope::Trusted
        } else {
            EndpointPolicyScope::External
        };
        let op = if opendal_scheme == opendal::Scheme::Memory {
            init_operator_via_iter(opendal_scheme, opendal_config, scope)?
        } else {
            let mut sorted_config: Vec<(String, String)> = opendal_config
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            sorted_config.sort_unstable();
            let pool_key = GlobalOperatorKey {
                scheme: opendal_scheme.into_static(),
                allow_insecure: self.allow_insecure,
                sorted_config,
            };
            let cached = GLOBAL_ICEBERG_OPERATORS.lock().get(&pool_key).cloned();
            match cached {
                Some(existing) => existing,
                None => {
                    let created = init_operator_via_iter(opendal_scheme, opendal_config, scope)?;
                    let mut pool = GLOBAL_ICEBERG_OPERATORS.lock();
                    pool.get_or_insert(pool_key, || created).clone()
                }
            }
        };
        guard.operators.insert(cache_key.to_string(), op.clone());

        Ok((op, relative_path_pos))
    }

    /// The OpenDAL service and options for `location`, and where the path
    /// relative to the operator root starts in it.
    #[cfg(test)]
    fn opendal_config(
        &self,
        location: &str,
    ) -> Result<(opendal::Scheme, HashMap<String, String>, usize)> {
        let (url, _, relative_path_pos) = self.parse_location_authority(location)?;
        let props = self.state.read().props.clone();
        let (scheme, config) = self.opendal_config_from_url(&url, location, &props)?;
        Ok((scheme, config, relative_path_pos))
    }

    fn opendal_config_from_url(
        &self,
        url: &url::Url,
        location: &str,
        props: &HashMap<String, String>,
    ) -> Result<(opendal::Scheme, HashMap<String, String>)> {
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

        let mut opendal_config: HashMap<String, String> = HashMap::new();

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
    config: &mut HashMap<String, String>,
) -> Result<()> {
    let has = |config: &HashMap<String, String>, key: &str| {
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
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::time::Duration;
    use std::time::Instant;

    use base64::Engine;
    use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;

    use super::IcebergFileIO;
    use super::IcebergPropsExpiry;
    use super::IcebergPropsRefresher;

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

        // REST catalog Bearer/PAT `token` must never leak into AWS S3 `session_token` even when
        // S3 uses default node credentials (`has_s3_credentials == false`).
        let pat_io = IcebergFileIO::from_parts(
            "s3".to_string(),
            HashMap::from([
                ("token".to_string(), "dapi_unity_catalog_pat".to_string()),
                ("client.region".to_string(), "us-east-1".to_string()),
            ]),
            None,
            false,
        );
        let (_, pat_cfg, _) = pat_io
            .opendal_config("s3://bucket/path/to/file.parquet")
            .unwrap();
        assert!(!pat_cfg.contains_key("session_token"), "{pat_cfg:?}");
        assert_eq!(pat_cfg.get("region").map(String::as_str), Some("us-east-1"));
    }

    #[test]
    fn iceberg_file_io_maps_host_scoped_adls_sas_token() {
        let loc = "abfss://myfs@myaccount.dfs.core.windows.net/warehouse/t/data/f.parquet";
        let file_io = IcebergFileIO::from_parts(
            "abfss".to_string(),
            HashMap::from([
                (
                    "adls.sas-token.myaccount.dfs.core.windows.net".to_string(),
                    "?sv=2022-11-02&sig=host_scoped".to_string(),
                ),
                (
                    "adls.sas-token.other.dfs.core.windows.net".to_string(),
                    "sv=wrong_host".to_string(),
                ),
            ]),
            Some("myaccount.dfs.core.windows.net".to_string()),
            false,
        );
        let (_, cfg, _) = file_io.opendal_config(loc).unwrap();
        assert_eq!(
            cfg.get("sas_token").map(String::as_str),
            Some("sv=2022-11-02&sig=host_scoped")
        );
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
        struct MockRefresher {
            calls: AtomicUsize,
            next_props: HashMap<String, String>,
        }

        #[async_trait::async_trait]
        impl IcebergPropsRefresher for MockRefresher {
            async fn refresh_props(
                &self,
            ) -> std::io::Result<(HashMap<String, String>, Option<IcebergPropsExpiry>)>
            {
                self.calls.fetch_add(1, Ordering::SeqCst);
                let now = Instant::now();
                Ok((
                    self.next_props.clone(),
                    Some(IcebergPropsExpiry {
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
        let now = Instant::now();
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
            Some(IcebergPropsExpiry {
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
        impl IcebergPropsRefresher for SlowRefresher {
            async fn refresh_props(
                &self,
            ) -> std::io::Result<(HashMap<String, String>, Option<IcebergPropsExpiry>)>
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
                self.calls.fetch_add(1, Ordering::SeqCst);
                let now = Instant::now();
                Ok((
                    self.next_props.clone(),
                    Some(IcebergPropsExpiry {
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
        let now2 = Instant::now();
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
                Some(IcebergPropsExpiry {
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
}
