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
use std::env;
use std::fmt;
use std::fmt::Debug;
use std::fmt::Formatter;
use std::str::FromStr;

use clap::ArgAction;
use clap::Args;
use clap::Parser;
use clap::Subcommand;
use clap::ValueEnum;
use databend_common_base::base::OrderedFloat;
use databend_common_base::base::mask_string;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::principal::UserSettingValue;
use databend_common_meta_app::storage::S3StorageClass;
use databend_common_meta_app::storage::StorageAzblobConfig as InnerStorageAzblobConfig;
use databend_common_meta_app::storage::StorageCosConfig as InnerStorageCosConfig;
use databend_common_meta_app::storage::StorageFsConfig as InnerStorageFsConfig;
use databend_common_meta_app::storage::StorageGcsConfig as InnerStorageGcsConfig;
use databend_common_meta_app::storage::StorageHdfsConfig as InnerStorageHdfsConfig;
use databend_common_meta_app::storage::StorageNetworkParams;
use databend_common_meta_app::storage::StorageObsConfig as InnerStorageObsConfig;
use databend_common_meta_app::storage::StorageOssConfig as InnerStorageOssConfig;
use databend_common_meta_app::storage::StorageParams;
use databend_common_meta_app::storage::StorageS3Config as InnerStorageS3Config;
use databend_common_meta_app::storage::StorageWebhdfsConfig as InnerStorageWebhdfsConfig;
use databend_common_meta_app::tenant::Tenant;
use databend_common_meta_app::tenant::TenantQuota;
use databend_common_storage::EndpointUrlPolicy;
use databend_common_storage::EndpointUrlPolicyConfig;
use databend_common_storage::StagePathTraversalPolicy;
use databend_common_storage::StorageConfig as InnerStorageConfig;
use databend_common_tracing::CONFIG_DEFAULT_LOG_LEVEL;
use databend_common_tracing::Config as InnerLogConfig;
use databend_common_tracing::FileConfig as InnerFileLogConfig;
use databend_common_tracing::HistoryConfig as InnerHistoryConfig;
use databend_common_tracing::HistoryTableConfig as InnerHistoryTableConfig;
use databend_common_tracing::LogFormat;
use databend_common_tracing::OTLPConfig as InnerOTLPLogConfig;
// TelemetryConfig moved here to avoid circular dependency
use databend_common_tracing::OTLPEndpointConfig as InnerOTLPEndpointConfig;
use databend_common_tracing::OTLPProtocol;
use databend_common_tracing::ProfileLogConfig as InnerProfileLogConfig;
use databend_common_tracing::QueryLogConfig as InnerQueryLogConfig;
use databend_common_tracing::StderrConfig as InnerStderrLogConfig;
use databend_common_tracing::StructLogConfig as InnerStructLogConfig;
use databend_common_tracing::TracingConfig as InnerTracingConfig;
use serde::Deserialize;
use serde::Serialize;
use serde_with::with_prefix;
use serfig::collectors::IntoCollector;
use serfig::collectors::from_env;
use serfig::collectors::from_file;
use serfig::collectors::from_self;

/// Telemetry configuration for node information reporting
///
/// Note: The `enabled` flag only works with Enterprise Edition license.
/// Without EE license, telemetry is always enabled.
/// With EE license, users can set `enabled=false` to disable telemetry reporting.
/// The endpoint is fixed and not configurable by users.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Args)]
#[serde(default)]
pub struct TelemetryConfig {
    /// Enable/disable telemetry reporting (only works with EE license)
    #[clap(
        long = "telemetry-enabled",
        value_name = "BOOL",
        default_value = "true"
    )]
    #[serde(default = "default_telemetry_enabled")]
    pub enabled: bool,
}

fn default_telemetry_enabled() -> bool {
    true
}

fn default_stage_path_traversal_policy() -> String {
    "disable".to_string()
}

impl Default for TelemetryConfig {
    fn default() -> Self {
        Self {
            enabled: default_telemetry_enabled(),
        }
    }
}

impl TelemetryConfig {
    pub fn is_enabled(&self) -> bool {
        self.enabled
    }
}

use super::inner;
use super::inner::CatalogHiveConfig as InnerCatalogHiveConfig;
use super::inner::InnerConfig;
use super::inner::QueryConfig as InnerQueryConfig;
use crate::builtin::BuiltInConfig;
use crate::builtin::UDFConfig;
use crate::builtin::UserConfig;
use crate::toml::TomlIgnored;

const CATALOG_HIVE: &str = "hive";

/// Config for `query`.
///
/// We will use this config to handle
///
/// - Args parse
/// - Env loading
/// - Config files serialize and deserialize
///
/// It's forbidden to do any breaking changes on this struct.
/// Only adding new fields is allowed.
/// This same rules should be applied to all fields of this struct.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct Config {
    // Query engine config.
    #[clap(flatten)]
    pub query: QueryConfig,

    #[clap(flatten)]
    pub lineage: LineageConfig,

    #[clap(flatten)]
    pub log: LogConfig,

    #[clap(flatten)]
    pub task: TaskConfig,

    // Meta Service config.
    #[clap(flatten)]
    pub meta: MetaConfig,

    // Storage backend config.
    #[clap(flatten)]
    pub storage: StorageConfig,

    /// Note: Legacy Config API
    ///
    /// When setting its all fields to empty strings, it will be ignored
    ///
    /// external catalog config.
    /// - Later, catalog information SHOULD be kept in KV Service
    /// - currently only supports HIVE (via hive meta store)
    #[clap(flatten)]
    pub catalog: HiveCatalogConfig,

    // cache configs
    #[clap(flatten)]
    pub cache: CacheConfig,

    // spill Config
    #[clap(flatten)]
    pub spill: SpillConfig,

    // telemetry Config
    #[clap(flatten)]
    pub telemetry: TelemetryConfig,

    /// external catalog config.
    ///
    /// - Later, catalog information SHOULD be kept in KV Service
    /// - currently only supports HIVE (via hive meta store)
    ///
    /// Note:
    ///
    /// when converted from inner config, all catalog configurations will store in `catalogs`
    #[clap(skip)]
    pub catalogs: HashMap<String, inner::CatalogConfig>,
}

#[derive(Subcommand, Default, Debug, Eq, PartialEq, Clone, Serialize, Deserialize)]
pub enum Commands {
    #[default]
    Ver,
    Local {
        #[clap(long, short = 'q', default_value_t)]
        query: String,
        #[clap(long, default_value_t)]
        output_format: String,
        #[clap(long, short = 'c')]
        config: String,
    },
}

impl Default for Config {
    fn default() -> Self {
        let mut config = InnerConfig::default().into_config();
        config.storage = StorageConfig::default();
        config
    }
}

impl Config {
    /// Load will load config from file, env and args.
    ///
    /// - Load from file as default.
    /// - Load from env, will override config from file.
    /// - Load from args as finally override
    ///
    /// # Notes
    ///
    /// with_args is to control whether we need to load from args or not.
    /// We should set this to false during tests because we don't want
    /// our test binary to parse cargo's args.
    pub fn merge(self, config_file: &str) -> Result<Self> {
        let mut builder: serfig::Builder<Self> = serfig::Builder::default();

        // Load from config file first.
        {
            let final_config_file = if !config_file.is_empty() {
                config_file.to_string()
            } else if let Ok(path) = env::var("CONFIG_FILE") {
                path
            } else {
                "".to_string()
            };

            if !final_config_file.is_empty() {
                let toml = TomlIgnored::new(Box::new(|path| {
                    log::warn!("unknown field in config: {}", path);
                }));
                builder = builder.collect(from_file(toml, &final_config_file));
            }
        }

        // Then, load from env.
        builder = builder
            .collect(from_env())
            .collect(Self::from_env_aliases());

        // Finally, load from args.
        builder = builder.collect(from_self(self));

        // Check obsoleted.
        let conf = builder.build()?;
        conf.check_obsoleted()?;

        Ok(conf)
    }

    pub fn load_with_config_file(config_file: &str) -> Result<Self> {
        let mut builder: serfig::Builder<Self> = serfig::Builder::default();

        // Load from config file first.
        {
            let config_file = if !config_file.is_empty() {
                config_file.to_string()
            } else if let Ok(path) = env::var("CONFIG_FILE") {
                path
            } else {
                "".to_string()
            };

            if !config_file.is_empty() {
                let toml = TomlIgnored::new(Box::new(|path| {
                    log::warn!("unknown field in config: {}", path);
                }));
                builder = builder.collect(from_file(toml, &config_file));
            }
        }

        // Then, load from env.
        builder = builder
            .collect(from_env())
            .collect(Self::from_env_aliases());

        // Check obsoleted.
        let conf = builder.build()?;
        conf.check_obsoleted()?;

        Ok(conf)
    }

    /// Collector for env aliases of config items, right after `from_env()`.
    ///
    /// An alias is another name for the same item: `ALIBABA_CLOUD_ROLE_ARN`
    /// for `STORAGE_OSS_ROLE_ARN`, etc. It only fills items the Databend name
    /// leaves unset, so the config reflects the identity reqsign actually uses
    /// and `init_oss_operator` does not enable anonymous fallback for an
    /// RRSA-only deployment.
    ///
    /// Only the filled items differ from `Config::default()`; serfig skips
    /// default-valued items when merging, so precedence stays
    /// `file < env (Databend name, then alias) < args`.
    fn from_env_aliases() -> impl IntoCollector<Self> {
        let set = |key: &str| env::var(key).ok().filter(|v| !v.is_empty());
        let unset = |key: &str| set(key).is_none();

        let mut compat = Self::default();

        if unset("STORAGE_OSS_ROLE_ARN")
            && let Some(role_arn) = set("ALIBABA_CLOUD_ROLE_ARN")
        {
            compat.storage.oss.oss_role_arn = role_arn;
        }

        // reqsign ignores a half pair; apply both or neither.
        if unset("STORAGE_OSS_ACCESS_KEY_ID")
            && unset("STORAGE_OSS_ACCESS_KEY_SECRET")
            && let Some(ak) = set("ALIBABA_CLOUD_ACCESS_KEY_ID")
            && let Some(sk) = set("ALIBABA_CLOUD_ACCESS_KEY_SECRET")
        {
            compat.storage.oss.oss_access_key_id = ak;
            compat.storage.oss.oss_access_key_secret = sk;
        }

        from_self(compat)
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct StorageNetworkConfig {
    #[clap(long, value_name = "VALUE", default_value_t)]
    pub storage_retry_timeout: u64,
    #[clap(long, value_name = "VALUE", default_value_t)]
    pub storage_retry_io_timeout: u64,
    #[clap(long, value_name = "VALUE", default_value_t)]
    pub storage_pool_max_idle_per_host: usize,
    #[clap(long, value_name = "VALUE", default_value_t)]
    pub storage_connect_timeout: u64,
    #[clap(long, value_name = "VALUE", default_value_t)]
    pub storage_tcp_keepalive: u64,
    #[clap(long, value_name = "VALUE", default_value_t)]
    pub storage_max_concurrent_io_requests: usize,
}

impl From<StorageNetworkParams> for StorageNetworkConfig {
    fn from(value: StorageNetworkParams) -> Self {
        StorageNetworkConfig {
            storage_retry_timeout: value.retry_timeout,
            storage_retry_io_timeout: value.retry_io_timeout,
            storage_pool_max_idle_per_host: value.pool_max_idle_per_host,
            storage_connect_timeout: value.connect_timeout,
            storage_tcp_keepalive: value.tcp_keepalive,
            storage_max_concurrent_io_requests: value.max_concurrent_io_requests,
        }
    }
}

impl TryInto<StorageNetworkParams> for StorageNetworkConfig {
    type Error = ErrorCode;

    fn try_into(self) -> std::result::Result<StorageNetworkParams, Self::Error> {
        Ok(StorageNetworkParams {
            retry_timeout: self.storage_retry_timeout,
            retry_io_timeout: self.storage_retry_io_timeout,
            tcp_keepalive: self.storage_tcp_keepalive,
            connect_timeout: self.storage_connect_timeout,
            pool_max_idle_per_host: self.storage_pool_max_idle_per_host,
            max_concurrent_io_requests: self.storage_max_concurrent_io_requests,
        })
    }
}

/// Storage config group.
///
/// # TODO(xuanwo)
///
/// In the future, we will use the following storage config layout:
///
/// ```toml
/// [storage]
///
/// [storage.data]
/// type = "s3"
///
/// [storage.temporary]
/// type = "s3"
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct StorageConfig {
    #[clap(long = "storage-type", value_name = "VALUE", default_value = "")]
    #[serde(rename = "type")]
    pub typ: String,

    /// Deprecated fields, used for catching error, will be removed later.
    #[clap(skip)]
    pub storage_type: Option<String>,

    #[clap(long, value_name = "VALUE", default_value_t)]
    #[serde(rename = "num_cpus")]
    pub storage_num_cpus: u64,

    /// Deprecated fields, used for catching error, will be removed later.
    #[clap(skip)]
    #[serde(rename = "storage_num_cpus")]
    pub deprecated_storage_num_cpus: Option<u64>,

    #[clap(long = "storage-allow-insecure")]
    pub allow_insecure: bool,

    /// Policy for validating external storage endpoint_url targets.
    ///
    /// `permissive` preserves backward compatibility. `strict` rejects
    /// high-risk targets such as loopback, private, link-local and metadata
    /// addresses unless explicitly allowed.
    #[clap(
        long = "storage-endpoint-url-policy",
        value_name = "VALUE",
        default_value_t,
        value_enum
    )]
    pub endpoint_url_policy: EndpointUrlPolicyConfigValue,

    /// Hostnames allowed by the storage endpoint_url policy.
    ///
    /// Supports exact hosts and subdomain-only wildcard patterns such as `*.example.com`.
    #[clap(long = "storage-endpoint-url-allowed-hosts", value_name = "VALUE")]
    pub endpoint_url_allowed_hosts: Vec<String>,

    /// IP addresses or CIDR blocks allowed by the storage endpoint_url policy.
    #[clap(long = "storage-endpoint-url-allowed-cidrs", value_name = "VALUE")]
    pub endpoint_url_allowed_cidrs: Vec<String>,

    /// Hostnames rejected by the storage endpoint_url policy.
    ///
    /// Supports exact hosts and subdomain-only wildcard patterns such as `*.example.com`.
    #[clap(long = "storage-endpoint-url-blocked-hosts", value_name = "VALUE")]
    pub endpoint_url_blocked_hosts: Vec<String>,

    /// IP addresses or CIDR blocks rejected by the storage endpoint_url policy.
    #[clap(long = "storage-endpoint-url-blocked-cidrs", value_name = "VALUE")]
    pub endpoint_url_blocked_cidrs: Vec<String>,

    /// Disable loading credentials from env/shared config/web identity files globally.
    #[clap(long = "storage-disable-config-load")]
    pub disable_config_load: bool,

    /// Disable all instance-profile based credential providers globally.
    #[clap(long = "storage-disable-instance-profile")]
    pub disable_instance_profile: bool,

    /// Controls whether stage paths containing parent directory components
    /// (`../`) are allowed.
    ///
    /// `disable` rejects traversal paths for both read and write.
    /// `enable` allows traversal paths for both read and write.
    /// `readonly` allows reading existing traversal paths but rejects writes.
    #[clap(
        long = "storage-stage-path-traversal-policy",
        value_name = "VALUE",
        default_value = "disable"
    )]
    #[serde(default = "default_stage_path_traversal_policy")]
    pub stage_path_traversal_policy: String,

    #[clap(long, value_name = "VALUE", default_value_t)]
    pub storage_retry_timeout: u64,

    #[clap(long, value_name = "VALUE", default_value_t)]
    pub storage_retry_io_timeout: u64,

    #[clap(long, value_name = "VALUE", default_value_t)]
    pub storage_pool_max_idle_per_host: usize,

    #[clap(long, value_name = "VALUE", default_value_t)]
    pub storage_connect_timeout: u64,

    #[clap(long, value_name = "VALUE", default_value_t)]
    pub storage_tcp_keepalive: u64,

    #[clap(long, value_name = "VALUE", default_value_t)]
    pub storage_max_concurrent_io_requests: usize,

    // Fs storage backend config.
    #[clap(flatten)]
    pub fs: FsStorageConfig,

    // GCS backend config
    #[clap(flatten)]
    pub gcs: GcsStorageConfig,

    // S3 storage backend config.
    #[clap(flatten)]
    pub s3: S3StorageConfig,

    // azure storage blob config.
    #[clap(flatten)]
    pub azblob: AzblobStorageConfig,

    // hdfs storage backend config
    #[clap(flatten)]
    pub hdfs: HdfsConfig,

    // OBS storage backend config
    #[clap(flatten)]
    pub obs: ObsStorageConfig,

    // OSS storage backend config
    #[clap(flatten)]
    pub oss: OssStorageConfig,

    // WebHDFS storage backend config
    #[clap(flatten)]
    pub webhdfs: WebhdfsStorageConfig,

    // COS storage backend config
    #[clap(flatten)]
    pub cos: CosStorageConfig,
}

impl Default for StorageConfig {
    fn default() -> Self {
        let mut cfg: Self = InnerStorageConfig::default().into();
        cfg.typ = String::new();
        cfg
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum EndpointUrlPolicyConfigValue {
    #[default]
    Permissive,
    Strict,
    Allowlist,
}

impl From<EndpointUrlPolicyConfigValue> for EndpointUrlPolicy {
    fn from(value: EndpointUrlPolicyConfigValue) -> Self {
        match value {
            EndpointUrlPolicyConfigValue::Permissive => EndpointUrlPolicy::Permissive,
            EndpointUrlPolicyConfigValue::Strict => EndpointUrlPolicy::Strict,
            EndpointUrlPolicyConfigValue::Allowlist => EndpointUrlPolicy::Allowlist,
        }
    }
}

impl From<&EndpointUrlPolicy> for EndpointUrlPolicyConfigValue {
    fn from(value: &EndpointUrlPolicy) -> Self {
        match value {
            EndpointUrlPolicy::Permissive => EndpointUrlPolicyConfigValue::Permissive,
            EndpointUrlPolicy::Strict => EndpointUrlPolicyConfigValue::Strict,
            EndpointUrlPolicy::Allowlist => EndpointUrlPolicyConfigValue::Allowlist,
        }
    }
}

impl From<InnerStorageConfig> for StorageConfig {
    fn from(inner: InnerStorageConfig) -> Self {
        let mut cfg = Self {
            storage_num_cpus: inner.num_cpus,
            typ: "".to_string(),
            allow_insecure: inner.allow_insecure,
            endpoint_url_policy: (&inner.endpoint_url_policy.policy).into(),
            endpoint_url_allowed_hosts: inner.endpoint_url_policy.allowed_hosts,
            endpoint_url_allowed_cidrs: inner.endpoint_url_policy.allowed_cidrs,
            endpoint_url_blocked_hosts: inner.endpoint_url_policy.blocked_hosts,
            endpoint_url_blocked_cidrs: inner.endpoint_url_policy.blocked_cidrs,
            disable_config_load: inner.disable_config_load,
            disable_instance_profile: inner.disable_instance_profile,
            stage_path_traversal_policy: inner.stage_path_traversal_policy.to_string(),
            // use default for each config instead of using `..Default::default`
            // using `..Default::default` is calling `Self::default`
            // and `Self::default` relies on `InnerStorage::into()`
            // this will lead to a stack overflow
            fs: Default::default(),
            gcs: Default::default(),
            s3: Default::default(),
            oss: Default::default(),
            azblob: Default::default(),
            hdfs: Default::default(),
            obs: Default::default(),
            webhdfs: Default::default(),
            cos: Default::default(),

            storage_retry_timeout: 0,
            storage_retry_io_timeout: 0,
            storage_pool_max_idle_per_host: 0,
            storage_connect_timeout: 0,
            storage_tcp_keepalive: 0,
            storage_max_concurrent_io_requests: 0,

            // Deprecated fields
            storage_type: None,
            deprecated_storage_num_cpus: None,
        };

        match inner.params {
            StorageParams::Azblob(v) => {
                cfg.typ = "azblob".to_string();

                if let Some(v) = v.network_config.as_ref() {
                    cfg.update_storage_network_param(v);
                }

                cfg.azblob = v.into();
            }
            StorageParams::Fs(v) => {
                cfg.typ = "fs".to_string();
                cfg.fs = v.into();
            }
            #[cfg(feature = "storage-hdfs")]
            StorageParams::Hdfs(v) => {
                cfg.typ = "hdfs".to_string();

                if let Some(v) = v.network_config.as_ref() {
                    cfg.update_storage_network_param(v);
                }

                cfg.hdfs = v.into();
            }
            StorageParams::Memory => {
                cfg.typ = "memory".to_string();
            }
            StorageParams::S3(v) => {
                cfg.typ = "s3".to_string();

                if let Some(v) = v.network_config.as_ref() {
                    cfg.update_storage_network_param(v);
                }

                cfg.s3 = v.into()
            }
            StorageParams::Gcs(v) => {
                cfg.typ = "gcs".to_string();

                if let Some(v) = v.network_config.as_ref() {
                    cfg.update_storage_network_param(v);
                }

                cfg.gcs = v.into()
            }
            StorageParams::Obs(v) => {
                cfg.typ = "obs".to_string();

                if let Some(v) = v.network_config.as_ref() {
                    cfg.update_storage_network_param(v);
                }

                cfg.obs = v.into()
            }
            StorageParams::Oss(v) => {
                cfg.typ = "oss".to_string();

                if let Some(v) = v.network_config.as_ref() {
                    cfg.update_storage_network_param(v);
                }

                cfg.oss = v.into()
            }
            StorageParams::Webhdfs(v) => {
                cfg.typ = "webhdfs".to_string();

                if let Some(v) = v.network_config.as_ref() {
                    cfg.update_storage_network_param(v);
                }

                cfg.webhdfs = v.into()
            }
            StorageParams::Cos(v) => {
                cfg.typ = "cos".to_string();

                if let Some(v) = v.network_config.as_ref() {
                    cfg.update_storage_network_param(v);
                }

                cfg.cos = v.into()
            }
            v => unreachable!("{v:?} should not be used as storage backend"),
        }

        cfg.disable_config_load = inner.disable_config_load;
        cfg.disable_instance_profile = inner.disable_instance_profile;

        cfg
    }
}

impl StorageConfig {
    fn update_storage_network_param(&mut self, v: &StorageNetworkParams) {
        self.storage_retry_timeout = v.retry_timeout;
        self.storage_tcp_keepalive = v.tcp_keepalive;
        self.storage_connect_timeout = v.connect_timeout;
        self.storage_retry_io_timeout = v.retry_io_timeout;
        self.storage_pool_max_idle_per_host = v.pool_max_idle_per_host;
        self.storage_max_concurrent_io_requests = v.max_concurrent_io_requests;
    }

    fn create_storage_network_params(&self) -> StorageNetworkParams {
        StorageNetworkParams {
            retry_timeout: self.storage_retry_timeout,
            retry_io_timeout: self.storage_retry_io_timeout,
            tcp_keepalive: self.storage_tcp_keepalive,
            connect_timeout: self.storage_connect_timeout,
            pool_max_idle_per_host: self.storage_pool_max_idle_per_host,
            max_concurrent_io_requests: self.storage_max_concurrent_io_requests,
        }
    }

    fn create_endpoint_url_policy_config(&self) -> EndpointUrlPolicyConfig {
        EndpointUrlPolicyConfig {
            policy: self.endpoint_url_policy.clone().into(),
            allowed_hosts: self.endpoint_url_allowed_hosts.clone(),
            allowed_cidrs: self.endpoint_url_allowed_cidrs.clone(),
            blocked_hosts: self.endpoint_url_blocked_hosts.clone(),
            blocked_cidrs: self.endpoint_url_blocked_cidrs.clone(),
            protected_sockets: vec![],
        }
    }
}

impl TryInto<InnerStorageConfig> for StorageConfig {
    type Error = ErrorCode;

    fn try_into(self) -> Result<InnerStorageConfig> {
        if self.storage_type.is_some() {
            return Err(ErrorCode::InvalidConfig(
                "`storage_type` is deprecated, please use `type` instead",
            ));
        }
        if self.deprecated_storage_num_cpus.is_some() {
            return Err(ErrorCode::InvalidConfig(
                "`storage_num_cpus` is deprecated, please use `num_cpus` instead",
            ));
        }

        let storage_network_params = self.create_storage_network_params();
        let stage_path_traversal_policy =
            StagePathTraversalPolicy::from_str(&self.stage_path_traversal_policy)?;
        Ok(InnerStorageConfig {
            num_cpus: self.storage_num_cpus,
            allow_insecure: self.allow_insecure,
            endpoint_url_policy: self.create_endpoint_url_policy_config(),
            disable_config_load: self.disable_config_load,
            disable_instance_profile: self.disable_instance_profile,
            stage_path_traversal_policy,
            params: {
                match self.typ.as_str() {
                    "azblob" => {
                        let mut azblob_config: InnerStorageAzblobConfig = self.azblob.try_into()?;
                        azblob_config.network_config = Some(storage_network_params);
                        StorageParams::Azblob(azblob_config)
                    }
                    "gcs" => {
                        let mut gcs_config: InnerStorageGcsConfig = self.gcs.try_into()?;
                        gcs_config.network_config = Some(storage_network_params);
                        StorageParams::Gcs(gcs_config)
                    }
                    #[cfg(feature = "storage-hdfs")]
                    "hdfs" => {
                        let mut hdfs_config: InnerStorageHdfsConfig = self.hdfs.try_into()?;
                        hdfs_config.network_config = Some(storage_network_params);
                        StorageParams::Hdfs(hdfs_config)
                    }
                    "memory" => StorageParams::Memory,
                    "s3" => {
                        let mut s3config: InnerStorageS3Config = self.s3.try_into()?;
                        s3config.network_config = Some(storage_network_params);
                        StorageParams::S3(s3config)
                    }
                    "obs" => {
                        let mut obs_config: InnerStorageObsConfig = self.obs.try_into()?;
                        obs_config.network_config = Some(storage_network_params);
                        StorageParams::Obs(obs_config)
                    }
                    "oss" => {
                        let mut oss_config: InnerStorageOssConfig = self.oss.try_into()?;
                        oss_config.network_config = Some(storage_network_params);
                        StorageParams::Oss(oss_config)
                    }
                    "webhdfs" => {
                        let mut webhdfs_config: InnerStorageWebhdfsConfig =
                            self.webhdfs.try_into()?;
                        webhdfs_config.network_config = Some(storage_network_params);
                        StorageParams::Webhdfs(webhdfs_config)
                    }
                    "cos" => {
                        let mut cos_config: InnerStorageCosConfig = self.cos.try_into()?;
                        cos_config.network_config = Some(storage_network_params);
                        StorageParams::Cos(cos_config)
                    }
                    "" => {
                        return Err(ErrorCode::InvalidConfig(
                            "storage type is not configured, set `storage.type` to an object storage such as s3",
                        ));
                    }
                    "fs" => {
                        return Err(ErrorCode::InvalidConfig(
                            "storage type `fs` is not supported, use an object storage such as s3; only `[spill.storage]` may use `fs`",
                        ));
                    }
                    _ => return Err(ErrorCode::StorageOther("not supported storage type")),
                }
            },
        })
    }
}

/// this is the legacy version of external catalog configuration
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct HiveCatalogConfig {
    #[clap(
        long = "hive-meta-store-address",
        value_name = "VALUE",
        default_value_t
    )]
    pub address: String,

    /// Deprecated fields, used for catching error, will be removed later.
    #[clap(skip)]
    pub meta_store_address: Option<String>,

    #[clap(long = "hive-thrift-protocol", value_name = "VALUE", default_value_t)]
    pub protocol: String,
}

impl TryInto<InnerCatalogHiveConfig> for HiveCatalogConfig {
    type Error = ErrorCode;
    fn try_into(self) -> std::result::Result<InnerCatalogHiveConfig, Self::Error> {
        let cfg = InnerCatalogHiveConfig {
            metastore_address: self.address,
            meta_store_address: self.meta_store_address,
            protocol: self.protocol,
        };

        cfg.validate()?;

        Ok(cfg)
    }
}

impl From<InnerCatalogHiveConfig> for HiveCatalogConfig {
    fn from(inner: InnerCatalogHiveConfig) -> Self {
        Self {
            address: inner.metastore_address,
            protocol: inner.protocol,

            // Deprecated fields
            meta_store_address: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct FsStorageConfig {
    /// fs storage backend data path
    #[clap(
        long = "storage-fs-data-path",
        value_name = "VALUE",
        default_value = "_data"
    )]
    pub data_path: String,
}

impl Default for FsStorageConfig {
    fn default() -> Self {
        InnerStorageFsConfig::default().into()
    }
}

impl From<InnerStorageFsConfig> for FsStorageConfig {
    fn from(inner: InnerStorageFsConfig) -> Self {
        Self {
            data_path: inner.root,
        }
    }
}

impl TryInto<InnerStorageFsConfig> for FsStorageConfig {
    type Error = ErrorCode;

    fn try_into(self) -> Result<InnerStorageFsConfig> {
        Ok(InnerStorageFsConfig {
            root: self.data_path,
        })
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct GcsStorageConfig {
    #[clap(
        long = "storage-gcs-endpoint-url",
        value_name = "VALUE",
        default_value = "https://storage.googleapis.com"
    )]
    #[serde(rename = "endpoint_url")]
    pub gcs_endpoint_url: String,

    #[clap(long = "storage-gcs-bucket", value_name = "VALUE", default_value_t)]
    #[serde(rename = "bucket")]
    pub gcs_bucket: String,

    #[clap(long = "storage-gcs-root", value_name = "VALUE", default_value_t)]
    #[serde(rename = "root")]
    pub gcs_root: String,

    #[clap(long = "storage-gcs-credential", value_name = "VALUE", default_value_t)]
    pub credential: String,
}

impl Default for GcsStorageConfig {
    fn default() -> Self {
        InnerStorageGcsConfig::default().into()
    }
}

impl Debug for GcsStorageConfig {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        f.debug_struct("GcsStorageConfig")
            .field("endpoint_url", &self.gcs_endpoint_url)
            .field("root", &self.gcs_root)
            .field("bucket", &self.gcs_bucket)
            .field("credential", &mask_string(&self.credential, 3))
            .finish()
    }
}

impl From<InnerStorageGcsConfig> for GcsStorageConfig {
    fn from(inner: InnerStorageGcsConfig) -> Self {
        Self {
            gcs_endpoint_url: inner.endpoint_url,
            gcs_bucket: inner.bucket,
            gcs_root: inner.root,
            credential: inner.credential,
        }
    }
}

impl TryInto<InnerStorageGcsConfig> for GcsStorageConfig {
    type Error = ErrorCode;

    fn try_into(self) -> std::result::Result<InnerStorageGcsConfig, Self::Error> {
        Ok(InnerStorageGcsConfig {
            endpoint_url: self.gcs_endpoint_url,
            bucket: self.gcs_bucket,
            root: self.gcs_root,
            credential: self.credential,
            allow_credential_chain: None,
            network_config: None,
        })
    }
}

#[derive(Clone, PartialEq, Serialize, Deserialize, Eq, Args)]
#[serde(default)]
pub struct S3StorageConfig {
    /// Region for S3 storage
    #[clap(long = "storage-s3-region", value_name = "VALUE", default_value_t)]
    pub region: String,

    /// Endpoint URL for S3 storage
    #[clap(
        long = "storage-s3-endpoint-url",
        value_name = "VALUE",
        default_value = "https://s3.amazonaws.com"
    )]
    pub endpoint_url: String,

    /// Access key for S3 storage
    #[clap(
        long = "storage-s3-access-key-id",
        value_name = "VALUE",
        default_value_t
    )]
    pub access_key_id: String,

    /// Secret key for S3 storage
    #[clap(
        long = "storage-s3-secret-access-key",
        value_name = "VALUE",
        default_value_t
    )]
    pub secret_access_key: String,

    /// Security token for S3 storage
    ///
    /// Check out [documents](https://docs.aws.amazon.com/IAM/latest/UserGuide/id_credentials_temp.html) for details
    #[clap(
        long = "storage-s3-security-token",
        value_name = "VALUE",
        default_value_t
    )]
    pub security_token: String,

    /// S3 Bucket to use for storage
    #[clap(long = "storage-s3-bucket", value_name = "VALUE", default_value_t)]
    pub bucket: String,

    /// <root>
    #[clap(long = "storage-s3-root", value_name = "VALUE", default_value_t)]
    pub root: String,

    // TODO(xuanwo): We should support both AWS SSE and CSE in the future.
    #[clap(long = "storage-s3-master-key", value_name = "VALUE", default_value_t)]
    pub master_key: String,

    #[clap(long = "storage-s3-enable-virtual-host-style", value_name = "VALUE")]
    pub enable_virtual_host_style: bool,

    #[clap(long = "storage-s3-role-arn", value_name = "VALUE", default_value_t)]
    #[serde(rename = "role_arn")]
    pub s3_role_arn: String,

    #[clap(long = "storage-s3-external-id", value_name = "VALUE", default_value_t)]
    #[serde(rename = "external_id")]
    pub s3_external_id: String,

    #[clap(
        long = "storage-s3-storage-class",
        value_name = "standard|intelligent_tiering",
        value_enum,
        default_value = "standard",
        help = "S3 storage class for Fuse tables (including external fuse tables). Warning: Some S3-compatible storage (e.g., MinIO) may not support intelligent_tiering."
    )]
    pub storage_class: S3StorageClass,
}

impl Default for S3StorageConfig {
    fn default() -> Self {
        InnerStorageS3Config::default().into()
    }
}

impl Debug for S3StorageConfig {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("S3StorageConfig")
            .field("endpoint_url", &self.endpoint_url)
            .field("region", &self.region)
            .field("bucket", &self.bucket)
            .field("root", &self.root)
            .field("enable_virtual_host_style", &self.enable_virtual_host_style)
            .field("role_arn", &self.s3_role_arn)
            .field("external_id", &self.s3_external_id)
            .field("access_key_id", &mask_string(&self.access_key_id, 3))
            .field(
                "secret_access_key",
                &mask_string(&self.secret_access_key, 3),
            )
            .field("master_key", &mask_string(&self.master_key, 3))
            .finish()
    }
}

impl From<InnerStorageS3Config> for S3StorageConfig {
    fn from(inner: InnerStorageS3Config) -> Self {
        Self {
            region: inner.region,
            endpoint_url: inner.endpoint_url,
            access_key_id: inner.access_key_id,
            secret_access_key: inner.secret_access_key,
            security_token: inner.security_token,
            bucket: inner.bucket,
            root: inner.root,
            master_key: inner.master_key,
            enable_virtual_host_style: inner.enable_virtual_host_style,
            s3_role_arn: inner.role_arn,
            s3_external_id: inner.external_id,
            storage_class: inner.storage_class,
        }
    }
}

impl TryInto<InnerStorageS3Config> for S3StorageConfig {
    type Error = ErrorCode;

    fn try_into(self) -> Result<InnerStorageS3Config> {
        Ok(InnerStorageS3Config {
            endpoint_url: self.endpoint_url,
            region: self.region,
            bucket: self.bucket,
            access_key_id: self.access_key_id,
            secret_access_key: self.secret_access_key,
            security_token: self.security_token,
            master_key: self.master_key,
            root: self.root,
            disable_credential_loader: false,
            allow_credential_chain: None,
            enable_virtual_host_style: self.enable_virtual_host_style,
            role_arn: self.s3_role_arn,
            external_id: self.s3_external_id,
            network_config: None,
            storage_class: self.storage_class,
        })
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct AzblobStorageConfig {
    /// Account for Azblob
    #[clap(
        long = "storage-azblob-account-name",
        value_name = "VALUE",
        default_value_t
    )]
    pub account_name: String,

    /// Master key for Azblob
    #[clap(
        long = "storage-azblob-account-key",
        value_name = "VALUE",
        default_value_t
    )]
    pub account_key: String,

    /// Container for Azblob
    #[clap(
        long = "storage-azblob-container",
        value_name = "VALUE",
        default_value_t
    )]
    pub container: String,

    /// Endpoint URL for Azblob
    ///
    /// # TODO(xuanwo)
    ///
    /// Clap doesn't allow us to use endpoint_url directly.
    #[clap(
        long = "storage-azblob-endpoint-url",
        value_name = "VALUE",
        default_value_t
    )]
    #[serde(rename = "endpoint_url")]
    pub azblob_endpoint_url: String,

    /// # TODO(xuanwo)
    ///
    /// Clap doesn't allow us to use root directly.
    #[clap(long = "storage-azblob-root", value_name = "VALUE", default_value_t)]
    #[serde(rename = "root")]
    pub azblob_root: String,
}

impl Default for AzblobStorageConfig {
    fn default() -> Self {
        InnerStorageAzblobConfig::default().into()
    }
}

impl fmt::Debug for AzblobStorageConfig {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("AzureStorageBlobConfig")
            .field("endpoint_url", &self.azblob_endpoint_url)
            .field("container", &self.container)
            .field("root", &self.azblob_root)
            .field("account_name", &mask_string(&self.account_name, 3))
            .field("account_key", &mask_string(&self.account_key, 3))
            .finish()
    }
}

impl From<InnerStorageAzblobConfig> for AzblobStorageConfig {
    fn from(inner: InnerStorageAzblobConfig) -> Self {
        Self {
            account_name: inner.account_name,
            account_key: inner.account_key,
            container: inner.container,
            azblob_endpoint_url: inner.endpoint_url,
            azblob_root: inner.root,
        }
    }
}

impl TryInto<InnerStorageAzblobConfig> for AzblobStorageConfig {
    type Error = ErrorCode;

    fn try_into(self) -> Result<InnerStorageAzblobConfig> {
        Ok(InnerStorageAzblobConfig {
            endpoint_url: self.azblob_endpoint_url,
            container: self.container,
            account_name: self.account_name,
            account_key: self.account_key,
            root: self.azblob_root,
            allow_credential_chain: None,
            network_config: None,
        })
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Args, Debug)]
#[serde(default)]
pub struct HdfsConfig {
    #[clap(long = "storage-hdfs-name-node", value_name = "VALUE", default_value_t)]
    pub name_node: String,
    /// # TODO(xuanwo)
    ///
    /// Clap doesn't allow us to use root directly.
    #[clap(long = "storage-hdfs-root", value_name = "VALUE", default_value_t)]
    #[serde(rename = "root")]
    pub hdfs_root: String,
}

impl Default for HdfsConfig {
    fn default() -> Self {
        InnerStorageHdfsConfig::default().into()
    }
}

impl From<InnerStorageHdfsConfig> for HdfsConfig {
    fn from(inner: InnerStorageHdfsConfig) -> Self {
        Self {
            name_node: inner.name_node,
            hdfs_root: inner.root,
        }
    }
}

impl TryInto<InnerStorageHdfsConfig> for HdfsConfig {
    type Error = ErrorCode;

    fn try_into(self) -> Result<InnerStorageHdfsConfig> {
        Ok(InnerStorageHdfsConfig {
            name_node: self.name_node,
            root: self.hdfs_root,
            network_config: None,
        })
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct ObsStorageConfig {
    /// Access key for OBS storage
    #[clap(
        long = "storage-obs-access-key-id",
        value_name = "VALUE",
        default_value_t
    )]
    #[serde(rename = "access_key_id")]
    pub obs_access_key_id: String,

    /// Secret key for OBS storage
    #[clap(
        long = "storage-obs-secret-access-key",
        value_name = "VALUE",
        default_value_t
    )]
    #[serde(rename = "secret_access_key")]
    pub obs_secret_access_key: String,

    /// Bucket for OBS
    #[clap(long = "storage-obs-bucket", value_name = "VALUE", default_value_t)]
    #[serde(rename = "bucket")]
    pub obs_bucket: String,

    /// Endpoint URL for OBS
    ///
    /// # TODO(xuanwo)
    ///
    /// Clap doesn't allow us to use endpoint_url directly.
    #[clap(
        long = "storage-obs-endpoint-url",
        value_name = "VALUE",
        default_value_t
    )]
    #[serde(rename = "endpoint_url")]
    pub obs_endpoint_url: String,

    /// # TODO(xuanwo)
    ///
    /// Clap doesn't allow us to use root directly.
    #[clap(long = "storage-obs-root", value_name = "VALUE", default_value_t)]
    #[serde(rename = "root")]
    pub obs_root: String,
}

impl Default for ObsStorageConfig {
    fn default() -> Self {
        InnerStorageObsConfig::default().into()
    }
}

impl Debug for ObsStorageConfig {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        f.debug_struct("ObsStorageConfig")
            .field("endpoint_url", &self.obs_endpoint_url)
            .field("bucket", &self.obs_bucket)
            .field("root", &self.obs_root)
            .field("access_key_id", &mask_string(&self.obs_access_key_id, 3))
            .field(
                "secret_access_key",
                &mask_string(&self.obs_secret_access_key, 3),
            )
            .finish()
    }
}

impl From<InnerStorageObsConfig> for ObsStorageConfig {
    fn from(inner: InnerStorageObsConfig) -> Self {
        Self {
            obs_access_key_id: inner.access_key_id,
            obs_secret_access_key: inner.secret_access_key,
            obs_bucket: inner.bucket,
            obs_endpoint_url: inner.endpoint_url,
            obs_root: inner.root,
        }
    }
}

impl TryInto<InnerStorageObsConfig> for ObsStorageConfig {
    type Error = ErrorCode;

    fn try_into(self) -> Result<InnerStorageObsConfig> {
        Ok(InnerStorageObsConfig {
            endpoint_url: self.obs_endpoint_url,
            bucket: self.obs_bucket,
            access_key_id: self.obs_access_key_id,
            secret_access_key: self.obs_secret_access_key,
            root: self.obs_root,
            network_config: None,
        })
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct OssStorageConfig {
    /// Access key id for OSS storage
    #[clap(
        long = "storage-oss-access-key-id",
        value_name = "VALUE",
        default_value_t
    )]
    #[serde(rename = "access_key_id")]
    pub oss_access_key_id: String,

    /// Access Key Secret for OSS storage
    #[clap(
        long = "storage-oss-access-key-secret",
        value_name = "VALUE",
        default_value_t
    )]
    #[serde(rename = "access_key_secret")]
    pub oss_access_key_secret: String,

    /// Bucket for OSS
    #[clap(long = "storage-oss-bucket", value_name = "VALUE", default_value_t)]
    #[serde(rename = "bucket")]
    pub oss_bucket: String,

    #[clap(
        long = "storage-oss-endpoint-url",
        value_name = "VALUE",
        default_value_t
    )]
    #[serde(rename = "endpoint_url")]
    pub oss_endpoint_url: String,

    #[clap(
        long = "storage-oss-presign-endpoint-url",
        value_name = "VALUE",
        default_value_t
    )]
    #[serde(rename = "presign_endpoint_url")]
    pub oss_presign_endpoint_url: String,

    #[clap(long = "storage-oss-root", value_name = "VALUE", default_value_t)]
    #[serde(rename = "root")]
    pub oss_root: String,

    #[clap(
        long = "storage-oss-server-side-encryption",
        value_name = "VALUE",
        default_value_t
    )]
    #[serde(rename = "server_side_encryption")]
    pub oss_server_side_encryption: String,

    #[clap(
        long = "storage-oss-server-side-encryption-key-id",
        value_name = "VALUE",
        default_value_t
    )]
    #[serde(rename = "server_side_encryption_key_id")]
    pub oss_server_side_encryption_key_id: String,

    /// Role ARN for OSS storage (used for AssumeRole)
    #[clap(long = "storage-oss-role-arn", value_name = "VALUE", default_value_t)]
    #[serde(rename = "role_arn")]
    pub oss_role_arn: String,
}

impl Default for OssStorageConfig {
    fn default() -> Self {
        InnerStorageOssConfig::default().into()
    }
}

impl Debug for OssStorageConfig {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("OssStorageConfig")
            .field("root", &self.oss_root)
            .field("bucket", &self.oss_bucket)
            .field("endpoint_url", &self.oss_endpoint_url)
            .field("access_key_id", &mask_string(&self.oss_access_key_id, 3))
            .field(
                "access_key_secret",
                &mask_string(&self.oss_access_key_secret, 3),
            )
            .finish()
    }
}

impl From<InnerStorageOssConfig> for OssStorageConfig {
    fn from(inner: InnerStorageOssConfig) -> Self {
        Self {
            oss_access_key_id: inner.access_key_id,
            oss_access_key_secret: inner.access_key_secret,
            oss_bucket: inner.bucket,
            oss_endpoint_url: inner.endpoint_url,
            oss_presign_endpoint_url: inner.presign_endpoint_url,
            oss_root: inner.root,
            oss_server_side_encryption: inner.server_side_encryption,
            oss_server_side_encryption_key_id: inner.server_side_encryption_key_id,
            oss_role_arn: inner.role_arn,
        }
    }
}

impl TryInto<InnerStorageOssConfig> for OssStorageConfig {
    type Error = ErrorCode;

    fn try_into(self) -> std::result::Result<InnerStorageOssConfig, Self::Error> {
        Ok(InnerStorageOssConfig {
            endpoint_url: self.oss_endpoint_url,
            presign_endpoint_url: self.oss_presign_endpoint_url,
            bucket: self.oss_bucket,
            access_key_id: self.oss_access_key_id,
            access_key_secret: self.oss_access_key_secret,
            root: self.oss_root,
            role_arn: self.oss_role_arn,
            server_side_encryption: self.oss_server_side_encryption,
            server_side_encryption_key_id: self.oss_server_side_encryption_key_id,
            network_config: None,
        })
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct WebhdfsStorageConfig {
    /// delegation token for webhdfs storage
    #[clap(
        long = "storage-webhdfs-delegation",
        value_name = "VALUE",
        default_value_t
    )]
    #[serde(rename = "delegation")]
    pub webhdfs_delegation: String,
    /// endpoint url for webhdfs storage
    #[clap(
        long = "storage-webhdfs-endpoint",
        value_name = "VALUE",
        default_value_t
    )]
    #[serde(rename = "endpoint_url")]
    pub webhdfs_endpoint_url: String,
    /// working directory root for webhdfs storage
    #[clap(long = "storage-webhdfs-root", value_name = "VALUE", default_value_t)]
    #[serde(rename = "root")]
    pub webhdfs_root: String,
    /// Disable list batch if hdfs doesn't support yet.
    #[clap(
        long = "storage-webhdfs-disable-list-batch",
        value_name = "VALUE",
        default_value_t
    )]
    #[serde(rename = "disable_list_batch")]
    pub webhdfs_disable_list_batch: bool,
    #[clap(
        long = "storage-webhdfs-user-name",
        value_name = "VALUE",
        default_value_t
    )]
    #[serde(rename = "user_name")]
    pub webhdfs_user_name: String,
}

impl Default for WebhdfsStorageConfig {
    fn default() -> Self {
        InnerStorageWebhdfsConfig::default().into()
    }
}

impl Debug for WebhdfsStorageConfig {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("WebhdfsStorageConfig")
            .field("endpoint_url", &self.webhdfs_endpoint_url)
            .field("root", &self.webhdfs_root)
            .field("user_name", &self.webhdfs_user_name)
            .field("delegation", &mask_string(&self.webhdfs_delegation, 3))
            .finish()
    }
}

impl From<InnerStorageWebhdfsConfig> for WebhdfsStorageConfig {
    fn from(v: InnerStorageWebhdfsConfig) -> Self {
        Self {
            webhdfs_delegation: v.delegation,
            webhdfs_endpoint_url: v.endpoint_url,
            webhdfs_root: v.root,
            webhdfs_disable_list_batch: v.disable_list_batch,
            webhdfs_user_name: v.user_name,
        }
    }
}

impl TryFrom<WebhdfsStorageConfig> for InnerStorageWebhdfsConfig {
    type Error = ErrorCode;

    fn try_from(value: WebhdfsStorageConfig) -> std::result::Result<Self, Self::Error> {
        Ok(InnerStorageWebhdfsConfig {
            delegation: value.webhdfs_delegation,
            endpoint_url: value.webhdfs_endpoint_url,
            root: value.webhdfs_root,
            disable_list_batch: value.webhdfs_disable_list_batch,
            user_name: value.webhdfs_user_name,
            network_config: None,
        })
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct CosStorageConfig {
    /// Access key for COS storage
    #[clap(long = "storage-cos-secret-id", value_name = "VALUE", default_value_t)]
    #[serde(rename = "secret_id")]
    pub cos_secret_id: String,

    /// Secret key for COS storage
    #[clap(long = "storage-cos-secret-key", value_name = "VALUE", default_value_t)]
    #[serde(rename = "secret_key")]
    pub cos_secret_key: String,

    /// Bucket for COS
    #[clap(long = "storage-cos-bucket", value_name = "VALUE", default_value_t)]
    #[serde(rename = "bucket")]
    pub cos_bucket: String,

    /// Endpoint URL for COS
    #[clap(
        long = "storage-cos-endpoint-url",
        value_name = "VALUE",
        default_value_t
    )]
    #[serde(rename = "endpoint_url")]
    pub cos_endpoint_url: String,

    /// # TODO(xuanwo)
    ///
    /// Clap doesn't allow us to use root directly.
    #[clap(long = "storage-cos-root", value_name = "VALUE", default_value_t)]
    #[serde(rename = "root")]
    pub cos_root: String,
}

impl Default for CosStorageConfig {
    fn default() -> Self {
        InnerStorageCosConfig::default().into()
    }
}

impl Debug for CosStorageConfig {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let mut ds = f.debug_struct("CosStorageConfig");

        ds.field("bucket", &self.cos_bucket);
        ds.field("endpoint_url", &self.cos_endpoint_url);
        ds.field("root", &self.cos_root);
        ds.field("secret_id", &mask_string(&self.cos_secret_id, 3));
        ds.field("secret_key", &mask_string(&self.cos_secret_key, 3));

        ds.finish()
    }
}

impl From<InnerStorageCosConfig> for CosStorageConfig {
    fn from(v: InnerStorageCosConfig) -> Self {
        Self {
            cos_secret_id: v.secret_id,
            cos_secret_key: v.secret_key,
            cos_bucket: v.bucket,
            cos_endpoint_url: v.endpoint_url,
            cos_root: v.root,
        }
    }
}

impl TryFrom<CosStorageConfig> for InnerStorageCosConfig {
    type Error = ErrorCode;

    fn try_from(value: CosStorageConfig) -> std::result::Result<Self, Self::Error> {
        Ok(InnerStorageCosConfig {
            secret_id: value.cos_secret_id,
            secret_key: value.cos_secret_key,
            bucket: value.cos_bucket,
            endpoint_url: value.cos_endpoint_url,
            root: value.cos_root,
            network_config: None,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SettingValue {
    UInt64(u64),
    String(String),
}

impl Serialize for SettingValue {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where S: serde::Serializer {
        match self {
            SettingValue::UInt64(v) => serializer.serialize_u64(*v),
            SettingValue::String(v) => serializer.serialize_str(v),
        }
    }
}

impl<'de> Deserialize<'de> for SettingValue {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where D: serde::Deserializer<'de> {
        deserializer.deserialize_any(SettingVisitor)
    }
}

impl From<SettingValue> for UserSettingValue {
    fn from(v: SettingValue) -> Self {
        match v {
            SettingValue::UInt64(v) => UserSettingValue::UInt64(v),
            SettingValue::String(v) => UserSettingValue::String(v),
        }
    }
}

struct SettingVisitor;

impl serde::de::Visitor<'_> for SettingVisitor {
    type Value = SettingValue;

    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        write!(formatter, "integer or string")
    }

    fn visit_u64<E>(self, value: u64) -> std::result::Result<Self::Value, E>
    where E: serde::de::Error {
        Ok(SettingValue::UInt64(value))
    }

    fn visit_i64<E>(self, value: i64) -> std::result::Result<Self::Value, E>
    where E: serde::de::Error {
        if value < 0 {
            return Err(E::custom("setting value must be positive"));
        }
        Ok(SettingValue::UInt64(value as u64))
    }

    fn visit_str<E>(self, value: &str) -> std::result::Result<Self::Value, E>
    where E: serde::de::Error {
        Ok(SettingValue::String(value.to_string()))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(deny_unknown_fields)]
pub struct PresignUploadConfig {
    /// Allow SQL PRESIGN UPLOAD on all stages subject to stage privileges.
    #[clap(long = "presign-upload-enabled", id = "presign_upload_enabled", default_value_t = true, action = ArgAction::Set)]
    #[serde(default = "bool_true")]
    pub enabled: bool,

    /// Default and maximum EXPIRE in seconds. Zero keeps the uncapped 3600s default.
    #[clap(
        long = "presign-upload-max-expire-secs",
        id = "presign_upload_max_expire_secs",
        default_value_t
    )]
    #[serde(default)]
    pub max_expire_secs: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(deny_unknown_fields)]
pub struct PresignDownloadConfig {
    /// Allow SQL PRESIGN DOWNLOAD, including PRESIGN without an action.
    #[clap(long = "presign-download-enabled", id = "presign_download_enabled", default_value_t = true, action = ArgAction::Set)]
    #[serde(default = "bool_true")]
    pub enabled: bool,

    /// Default and maximum EXPIRE in seconds. Zero keeps the uncapped 3600s default.
    #[clap(
        long = "presign-download-max-expire-secs",
        id = "presign_download_max_expire_secs",
        default_value_t
    )]
    #[serde(default)]
    pub max_expire_secs: u64,
}

/// Query config group.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct QueryConfig {
    /// Tenant id for get the information from the MetaSrv.
    #[clap(long, value_name = "VALUE", default_value = "admin")]
    pub tenant_id: String,

    /// Product name used in user-visible server version strings.
    #[clap(long, value_name = "VALUE", default_value = "Databend Query")]
    pub product_name: String,

    /// ID for construct the cluster.
    #[clap(long, value_name = "VALUE", default_value_t)]
    pub cluster_id: String,

    /// ID for construct the warehouse.
    #[clap(long, value_name = "VALUE", default_value_t)]
    pub warehouse_id: String,

    #[clap(long, value_name = "VALUE", default_value_t)]
    pub num_cpus: u64,

    #[clap(long, value_name = "VALUE", default_value = "127.0.0.1")]
    pub mysql_handler_host: String,

    #[clap(long, value_name = "VALUE", default_value = "3307")]
    pub mysql_handler_port: u16,

    #[clap(long, value_name = "VALUE", default_value = "120")]
    pub mysql_handler_tcp_keepalive_timeout_secs: u64,

    #[clap(long, value_name = "VALUE", default_value_t)]
    pub mysql_tls_server_cert: String,

    #[clap(long, value_name = "VALUE", default_value_t)]
    pub mysql_tls_server_key: String,

    #[clap(long, value_name = "VALUE", default_value = "256")]
    pub max_active_sessions: u64,

    #[clap(long, value_name = "VALUE", default_value = "8")]
    pub max_running_queries: u64,

    #[clap(long, value_name = "VALUE", default_value = "false")]
    pub global_statement_queue: bool,

    /// The max total memory in bytes that can be used by this process. 0, the default, is 80%
    /// of the memory of the machine, or of the cgroup the process runs in.
    #[clap(long, value_name = "VALUE", default_value = "0")]
    pub max_server_memory_usage: u64,

    /// Enforce `max_server_memory_usage`: queries are killed when the process reaches it.
    #[clap(
        long,
        value_name = "VALUE",
        value_parser = clap::value_parser!(bool),
        default_value = "true"
    )]
    pub max_memory_limit_enabled: bool,

    #[clap(long, value_name = "VALUE", default_value = "127.0.0.1")]
    pub http_handler_host: String,

    #[clap(long, value_name = "VALUE", default_value = "8000")]
    pub http_handler_port: u16,

    #[clap(long, value_name = "VALUE", default_value = "60")]
    pub http_handler_result_timeout_secs: u64,

    #[clap(long, value_name = "VALUE", default_value = "14400")]
    pub http_session_timeout_secs: u64,

    #[clap(long, value_name = "VALUE", default_value = "127.0.0.1:9090")]
    pub flight_api_address: String,

    #[clap(long, value_name = "VALUE", default_value = "")]
    pub discovery_address: String,

    #[clap(long, value_name = "VALUE", default_value = "127.0.0.1:8080")]
    pub admin_api_address: String,

    #[clap(long, value_name = "VALUE", default_value = "127.0.0.1:7070")]
    pub metric_api_address: String,

    #[clap(long, value_name = "VALUE", default_value_t)]
    pub http_handler_tls_server_cert: String,

    #[clap(long, value_name = "VALUE", default_value_t)]
    pub http_handler_tls_server_key: String,

    #[clap(long, value_name = "VALUE", default_value_t)]
    pub http_handler_tls_server_root_ca_cert: String,

    #[clap(long, value_name = "VALUE", default_value_t)]
    pub api_tls_server_cert: String,

    #[clap(long, value_name = "VALUE", default_value_t)]
    pub api_tls_server_key: String,

    #[clap(long, value_name = "VALUE", default_value_t)]
    pub api_tls_server_root_ca_cert: String,

    /// rpc server cert
    #[clap(long, value_name = "VALUE", default_value_t)]
    pub rpc_tls_server_cert: String,

    /// key for rpc server cert
    #[clap(long, value_name = "VALUE", default_value_t)]
    pub rpc_tls_server_key: String,

    /// Certificate for client to identify query rpc server
    #[clap(long, value_name = "VALUE", default_value_t)]
    pub rpc_tls_query_server_root_ca_cert: String,

    #[clap(long, value_name = "VALUE", default_value = "localhost")]
    pub rpc_tls_query_service_domain_name: String,

    /// TCP connect timeout for inter-node gRPC connections (in seconds).
    /// This only affects connection establishment, not request duration.
    /// Per-request timeout is controlled by the `flight_client_timeout` session setting.
    /// 0 means no connect timeout.
    ///
    /// Note: the field name is kept as-is for backward compatibility with
    /// existing configuration files and CLI flags (`--rpc-client-timeout-secs`).
    #[clap(long, value_name = "VALUE", default_value = "0")]
    pub rpc_client_timeout_secs: u64,

    /// Table engine memory enabled
    #[clap(
        long,
        value_name = "VALUE",
        value_parser = clap::value_parser!(bool),
        default_value = "true"
    )]
    pub table_engine_memory_enabled: bool,

    /// Graceful shutdown timeout
    #[clap(long, value_name = "VALUE", default_value = "5000")]
    pub shutdown_wait_timeout_ms: u64,

    #[clap(long, value_name = "VALUE", default_value = "10000")]
    pub max_query_log_size: usize,

    #[clap(long, value_name = "VALUE")]
    pub databend_enterprise_license: Option<String>,

    /// If in management mode, only can do some meta level operations(database/table/user/stage etc.) with metasrv.
    #[clap(long)]
    pub management_mode: bool,

    /// Deprecated: jwt_key_file is deprecated, use jwt_key_files to add a list of available jwks url
    #[clap(long, value_name = "VALUE", default_value_t)]
    pub jwt_key_file: String,

    /// Interval in seconds to refresh jwks
    #[clap(long, value_name = "VALUE", default_value = "86400")]
    pub jwks_refresh_interval: u64,

    /// Timeout in seconds to refresh jwks
    #[clap(long, value_name = "VALUE", default_value = "10")]
    pub jwks_refresh_timeout: u64,

    #[clap(skip)]
    pub jwt_key_files: Vec<String>,

    #[clap(long, value_name = "VALUE", default_value = "auto")]
    pub default_storage_format: String,

    #[clap(long, value_name = "VALUE", default_value = "auto")]
    pub default_compression: String,

    #[clap(skip)]
    users: Vec<UserConfig>,

    #[clap(long, value_name = "VALUE", default_value_t)]
    pub share_endpoint_address: String,

    #[clap(long, value_name = "VALUE", default_value_t)]
    pub share_endpoint_auth_token_file: String,

    #[clap(skip)]
    udfs: Vec<UDFConfig>,

    #[clap(skip)]
    quota: Option<TenantQuota>,

    /// Only for testing. Enable `sandbox_tenant` injection for sessions.
    #[clap(long, value_name = "VALUE")]
    pub internal_enable_sandbox_tenant: bool,

    #[clap(long, value_name = "VALUE")]
    pub enable_meta_data_upgrade_json_to_pb_from_v307: bool,

    /// Experiment config options, DO NOT USE IT IN PRODUCTION ENV
    #[clap(long, value_name = "VALUE")]
    pub internal_merge_on_read_mutation: bool,

    /// Max retention time in days for data, default is 90 days.
    #[clap(long, value_name = "VALUE", default_value = "90")]
    pub data_retention_time_in_days_max: u64,

    // ----- the following options/args are all deprecated               ----
    // ----- and turned into Option<T>, to help user migrate the configs ----
    /// OBSOLETED: Table disk cache size (mb).
    #[clap(long, value_name = "VALUE", hide = true)]
    pub table_disk_cache_mb_size: Option<u64>,

    /// OBSOLETED: Table Meta Cached enabled
    #[clap(long, value_name = "VALUE", hide = true)]
    pub table_meta_cache_enabled: Option<bool>,

    /// OBSOLETED: Max number of cached table block meta
    #[clap(long, value_name = "VALUE", hide = true)]
    pub table_cache_block_meta_count: Option<u64>,

    /// OBSOLETED: Table memory cache size (mb)
    #[clap(long, value_name = "VALUE", hide = true)]
    pub table_memory_cache_mb_size: Option<u64>,

    /// OBSOLETED: Table disk cache folder root
    #[clap(long, value_name = "VALUE", hide = true)]
    pub table_disk_cache_root: Option<String>,

    /// OBSOLETED: Max number of cached table snapshot
    #[clap(long, value_name = "VALUE", hide = true)]
    pub table_cache_snapshot_count: Option<u64>,

    /// OBSOLETED: Max number of cached table snapshot statistics
    #[clap(long, value_name = "VALUE", hide = true)]
    pub table_cache_statistic_count: Option<u64>,

    /// OBSOLETED: Max number of cached table segment
    #[clap(long, value_name = "VALUE", hide = true)]
    pub table_cache_segment_count: Option<u64>,

    /// OBSOLETED: Max number of cached bloom index meta objects
    #[clap(long, value_name = "VALUE", hide = true)]
    pub table_cache_bloom_index_meta_count: Option<u64>,

    /// OBSOLETED:
    /// Max number of cached bloom index filters, default value is 1024 * 1024 items.
    /// One bloom index filter per column of data block being indexed will be generated if necessary.
    ///
    /// For example, a table of 1024 columns, with 800 data blocks, a query that triggers a full
    /// table filter on 2 columns, might populate 2 * 800 bloom index filter cache items (at most)
    #[clap(long, value_name = "VALUE", hide = true)]
    pub table_cache_bloom_index_filter_count: Option<u64>,

    /// OBSOLETED: (cache of raw bloom filter data is no longer supported)
    /// Max bytes of cached bloom filter bytes.
    #[clap(long, value_name = "VALUE", hide = true)]
    pub(crate) table_cache_bloom_index_data_bytes: Option<u64>,

    /// OBSOLETED: use settings['parquet_fast_read_bytes'] instead
    /// Parquet file with smaller size will be read as a whole file, instead of column by column.
    /// For example:
    /// parquet_fast_read_bytes = 52428800
    /// will let databend read whole file for parquet file less than 50MB and read column by column
    /// if file size is greater than 50MB
    #[clap(long, value_name = "VALUE", hide = true)]
    pub parquet_fast_read_bytes: Option<u64>,

    /// OBSOLETED: use settings['max_storage_io_requests'] instead
    #[clap(long, value_name = "VALUE", hide = true)]
    pub max_storage_io_requests: Option<u64>,

    /// Disable some system load(For example system.configs) for cloud security.
    #[clap(long, value_name = "VALUE")]
    pub disable_system_table_load: bool,

    #[clap(flatten)]
    pub presign_upload: PresignUploadConfig,

    #[clap(flatten)]
    pub presign_download: PresignDownloadConfig,

    #[clap(long, value_name = "VALUE", default_value = "true")]
    pub enable_udf_python_script: bool,

    /// Maximum Python scalar UDF processes on this node (0 = effective CPU count).
    #[clap(long, value_name = "VALUE", default_value = "0")]
    pub python_udf_max_workers: usize,

    /// Python worker budget shared by a tenant (0 = inherit the node limit).
    #[clap(long, value_name = "VALUE", default_value = "0")]
    pub python_udf_max_workers_per_tenant: usize,

    /// Maximum resident Python workers per query (0 = minimum runtimes plus
    /// max_threads - 1). Concurrent execution always respects max_threads.
    #[clap(long, value_name = "VALUE", default_value = "0")]
    pub python_udf_max_workers_per_query: usize,

    /// Bound Python worker admission waiters independently of running queries.
    #[clap(long, value_name = "VALUE", default_value = "128")]
    pub python_udf_max_queued_queries: usize,

    #[clap(long, value_name = "VALUE", default_value = "60")]
    pub python_udf_queue_timeout_secs: u64,

    #[clap(long, value_name = "VALUE", default_value = "300")]
    pub python_udf_execution_timeout_secs: u64,

    /// Recycle idle extra Python workers after this interval; keep one per runtime.
    #[clap(long, value_name = "VALUE", default_value = "300")]
    pub python_udf_worker_idle_timeout_secs: u64,

    /// Install Python UDF dependencies from wheels only (`pip --only-binary=:all:`).
    /// Source distributions run arbitrary build code on the query node at install time.
    #[clap(long, value_name = "VALUE", default_value = "true")]
    pub python_udf_pip_only_binary: bool,

    #[clap(long, value_name = "VALUE", default_value = "true")]
    pub enable_udf_js_script: bool,

    #[clap(long, value_name = "VALUE", default_value = "true")]
    pub enable_udf_wasm_script: bool,

    /// Memory limit in MiB of each in-process script UDF runtime: the
    /// JavaScript heap and the WebAssembly linear memory (0 = unlimited).
    #[clap(long, value_name = "VALUE", default_value = "1024")]
    pub udf_script_memory_limit_mb: usize,

    /// Interrupt an in-process script UDF call that runs longer than this
    /// (0 = unlimited). Currently enforced for JavaScript only.
    #[clap(long, value_name = "VALUE", default_value = "300")]
    pub udf_script_execution_timeout_secs: u64,

    #[clap(long, value_name = "VALUE", default_value = "false")]
    pub enable_udf_sandbox: bool,

    #[clap(long, value_name = "VALUE", default_value = "false")]
    pub enable_udf_server: bool,

    /// Allow integration-bound HTTP(S) access from sandboxed local Python UDFs.
    /// This does not permit workers to create native network sockets.
    #[clap(long, value_name = "VALUE", default_value = "false")]
    pub enable_python_udf_external_access: bool,

    /// Operator hostname ceiling for remote UDFs and Python HTTP(S) access.
    /// Python destinations with non-public IPs require an explicit IP literal here.
    #[clap(long, value_name = "VALUE")]
    pub udf_server_allow_list: Vec<String>,

    #[clap(long, value_name = "VALUE", default_value = "false")]
    pub udf_server_allow_insecure: bool,

    #[clap(long)]
    pub cloud_control_grpc_server_address: Option<String>,

    #[clap(long, value_name = "VALUE", default_value = "0")]
    pub cloud_control_grpc_timeout: u64,

    #[clap(long, value_name = "VALUE", default_value = "50")]
    pub max_cached_queries_profiles: usize,

    /// A list of network that not to be checked by network policy.
    #[clap(long, value_name = "VALUE")]
    pub network_policy_whitelist: Vec<String>,

    #[clap(skip)]
    pub settings: HashMap<String, SettingValue>,

    #[clap(skip)]
    pub resources_management: Option<ResourcesManagementConfig>,

    /// Controls how table hooks after write are executed. Supported values: sync, async.
    #[clap(long, value_name = "VALUE", default_value = "sync")]
    pub table_hook_mode: String,

    /// Max number of async table hook jobs running concurrently.
    #[clap(long, value_name = "VALUE", default_value = "2")]
    pub table_hook_async_max_concurrency: usize,
}

impl Default for QueryConfig {
    fn default() -> Self {
        #[derive(Parser)]
        #[clap(name = "databend-query", about, author)]
        struct Cmd {
            #[clap(flatten)]
            query: QueryConfig,
        }

        Cmd::parse_from(std::iter::once(std::ffi::OsString::from("databend-query"))).query
    }
}

impl TryInto<InnerQueryConfig> for QueryConfig {
    type Error = ErrorCode;

    fn try_into(mut self) -> Result<InnerQueryConfig> {
        let upgrade_to_pb = self.enable_meta_data_upgrade_json_to_pb_from_v307;

        self.table_hook_mode = self.table_hook_mode.to_lowercase();
        if !matches!(self.table_hook_mode.as_str(), "sync" | "async") {
            return Err(ErrorCode::InvalidConfig(format!(
                "table_hook_mode must be sync or async, got {}",
                self.table_hook_mode
            )));
        }
        if self.table_hook_async_max_concurrency == 0 {
            return Err(ErrorCode::InvalidConfig(
                "table_hook_async_max_concurrency must be greater than 0",
            ));
        }
        if self.warehouse_id.is_empty() {
            self.warehouse_id = self.cluster_id.clone();
        }

        let tenant_id = Tenant::new_or_err(&self.tenant_id, "")
            .map_err(|_e| ErrorCode::InvalidConfig("tenant-id can not be empty"))?;

        let users = std::mem::take(&mut self.users);
        let udfs = std::mem::take(&mut self.udfs);
        let quota = self.quota.take();
        let settings = std::mem::take(&mut self.settings);

        Ok(InnerQueryConfig {
            tenant_id,
            common: self,
            node_id: "".to_string(),
            node_secret: "".to_string(),
            builtin: BuiltInConfig { users, udfs },
            tenant_quota: quota,
            upgrade_to_pb,
            settings: settings.into_iter().map(|(k, v)| (k, v.into())).collect(),
            check_connection_before_schedule: true,
        })
    }
}

impl From<InnerQueryConfig> for QueryConfig {
    fn from(inner: InnerQueryConfig) -> Self {
        let InnerQueryConfig {
            tenant_id,
            mut common,
            builtin,
            tenant_quota,
            upgrade_to_pb,
            ..
        } = inner;

        common.tenant_id = tenant_id.tenant_name().to_string();
        common.users = builtin.users;
        common.udfs = builtin.udfs;
        common.quota = tenant_quota;
        common.enable_meta_data_upgrade_json_to_pb_from_v307 = upgrade_to_pb;

        // obsoleted config entries
        common.table_disk_cache_mb_size = None;
        common.table_meta_cache_enabled = None;
        common.table_cache_block_meta_count = None;
        common.table_memory_cache_mb_size = None;
        common.table_disk_cache_root = None;
        common.table_cache_snapshot_count = None;
        common.table_cache_statistic_count = None;
        common.table_cache_segment_count = None;
        common.table_cache_bloom_index_meta_count = None;
        common.table_cache_bloom_index_filter_count = None;
        common.table_cache_bloom_index_data_bytes = None;

        // Keep the same behavior as before: these fields should not be visible in external config.
        common.internal_merge_on_read_mutation = false;
        common.data_retention_time_in_days_max = 90;
        common.resources_management = None;
        common.settings = HashMap::new();

        common
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct LogConfig {
    /// Log level <DEBUG|INFO|ERROR>
    #[clap(long = "log-level", value_name = "VALUE", default_value = CONFIG_DEFAULT_LOG_LEVEL)]
    pub level: String,

    /// Deprecated fields, used for catching error, will be removed later.
    #[clap(skip)]
    pub log_level: Option<String>,

    /// Log file dir
    #[clap(
        long = "log-dir",
        value_name = "VALUE",
        default_value = "./.databend/logs"
    )]
    pub dir: String,

    /// Deprecated fields, used for catching error, will be removed later.
    #[clap(skip)]
    pub log_dir: Option<String>,

    /// Deprecated fields, used for catching error, will be removed later.
    #[clap(skip)]
    pub query_enabled: Option<bool>,

    /// Deprecated fields, used for catching error, will be removed later.
    #[clap(skip)]
    pub log_query_enabled: Option<bool>,

    #[clap(flatten)]
    pub file: FileLogConfig,

    #[clap(flatten)]
    pub stderr: StderrLogConfig,

    #[clap(flatten)]
    pub otlp: OTLPLogConfig,

    #[clap(flatten)]
    pub query: QueryLogConfig,

    #[clap(flatten)]
    pub profile: ProfileLogConfig,

    #[clap(flatten)]
    pub structlog: StructLogConfig,

    #[clap(flatten)]
    pub tracing: TracingConfig,

    #[clap(flatten)]
    pub history: HistoryLogConfig,
}

impl Default for LogConfig {
    fn default() -> Self {
        InnerLogConfig::default().into()
    }
}

impl TryInto<InnerLogConfig> for LogConfig {
    type Error = ErrorCode;

    fn try_into(self) -> Result<InnerLogConfig> {
        if self.log_dir.is_some() {
            return Err(ErrorCode::InvalidConfig(
                "`log_dir` is deprecated, use `dir` instead".to_string(),
            ));
        }
        if self.log_level.is_some() {
            return Err(ErrorCode::InvalidConfig(
                "`log_level` is deprecated, use `level` instead".to_string(),
            ));
        }
        if self.query_enabled.is_some() {
            return Err(ErrorCode::InvalidConfig(
                "`query_enabled` is deprecated, use `query.on` instead".to_string(),
            ));
        }
        if self.log_query_enabled.is_some() {
            return Err(ErrorCode::InvalidConfig(
                "`log_query_enabled` is deprecated, use `query.on` instead".to_string(),
            ));
        }

        let mut file: InnerFileLogConfig = self.file.try_into()?;
        if self.level != CONFIG_DEFAULT_LOG_LEVEL {
            file.level = self.level.to_string();
        }
        if self.dir != "./.databend/logs" {
            file.dir = self.dir.to_string();
        }

        let otlp: InnerOTLPLogConfig = self.otlp.try_into()?;
        if otlp.on && otlp.endpoint.endpoint.is_empty() {
            return Err(ErrorCode::InvalidConfig(
                "`endpoint` must be set when `otlp.on` is true".to_string(),
            ));
        }

        let mut query: InnerQueryLogConfig = self.query.try_into()?;
        if query.on && query.dir.is_empty() && query.otlp.is_none() {
            if file.dir.is_empty() {
                return Err(ErrorCode::InvalidConfig(
                    "`dir` or `file.dir` must be set when `query.dir` is empty".to_string(),
                ));
            } else {
                query.dir = format!("{}/query-details", file.dir);
            }
        }

        let mut profile: InnerProfileLogConfig = self.profile.try_into()?;
        if profile.on && profile.dir.is_empty() && profile.otlp.is_none() {
            if file.dir.is_empty() {
                return Err(ErrorCode::InvalidConfig(
                    "`dir` or `file.dir` must be set when `profile.dir` is empty".to_string(),
                ));
            } else {
                profile.dir = format!("{}/profiles", file.dir);
            }
        }

        let mut structlog: InnerStructLogConfig = self.structlog.try_into()?;
        if structlog.on && structlog.dir.is_empty() {
            if file.dir.is_empty() {
                return Err(ErrorCode::InvalidConfig(
                    "`dir` or `file.dir` must be set when `structlog.on` is true".to_string(),
                ));
            } else {
                structlog.dir = format!("{}/structlogs", file.dir);
            }
        }

        let tracing: InnerTracingConfig = self.tracing.try_into()?;

        let mut history: InnerHistoryConfig = self.history.try_into()?;

        if history.on && history.level.is_empty() && file.on && !file.level.is_empty() {
            history.level = file.level.clone();
        }

        Ok(InnerLogConfig {
            file,
            stderr: self.stderr.try_into()?,
            otlp,
            query,
            profile,
            structlog,
            tracing,
            history,
        })
    }
}

impl From<InnerLogConfig> for LogConfig {
    fn from(inner: InnerLogConfig) -> Self {
        Self {
            level: inner.file.level.clone(),
            dir: inner.file.dir.clone(),
            file: inner.file.into(),
            stderr: inner.stderr.into(),
            otlp: inner.otlp.into(),
            query: inner.query.into(),
            profile: inner.profile.into(),
            structlog: inner.structlog.into(),
            tracing: inner.tracing.into(),
            history: inner.history.into(),

            // Deprecated fields
            log_dir: None,
            log_level: None,
            query_enabled: None,
            log_query_enabled: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct TaskConfig {
    #[clap(
        long = "private-task-on", value_name = "VALUE", default_value = "false", action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true"
    )]
    pub on: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Default, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct LineageConfig {
    /// Enables query lineage capture and persistence.
    #[clap(
        long = "lineage-on", value_name = "VALUE", default_value = "false", action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true"
    )]
    #[serde(rename = "on")]
    pub lineage_on: bool,

    /// Retention period in hours for DML lineage. When omitted, lineage is retained permanently.
    #[clap(long = "lineage-retention", value_name = "HOURS")]
    #[serde(rename = "retention")]
    pub lineage_retention: Option<usize>,
}

impl LineageConfig {
    pub fn enabled(&self) -> bool {
        self.lineage_on
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct FileLogConfig {
    #[clap(
        long = "log-file-on", value_name = "VALUE", default_value = "true", action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true"
    )]
    #[serde(rename = "on")]
    pub file_on: bool,

    /// Log level <DEBUG|INFO|WARN|ERROR>
    #[clap(long = "log-file-level", value_name = "VALUE", default_value = CONFIG_DEFAULT_LOG_LEVEL)]
    #[serde(rename = "level")]
    pub file_level: String,

    /// Log file dir
    #[clap(
        long = "log-file-dir",
        value_name = "VALUE",
        default_value = "./.databend/logs"
    )]
    #[serde(rename = "dir")]
    pub file_dir: String,

    /// Log file format
    #[clap(long = "log-file-format", value_name = "VALUE", default_value = "json")]
    #[serde(rename = "format")]
    pub file_format: String,

    /// Log file max
    #[clap(long = "log-file-limit", value_name = "VALUE", default_value = "48")]
    #[serde(rename = "limit")]
    pub file_limit: usize,

    /// The max size(bytes) of the log file, default is 4GB.
    #[clap(
        long = "log-file-max-size",
        value_name = "VALUE",
        default_value = "4294967296"
    )]
    #[serde(rename = "max_size")]
    pub file_max_size: usize,

    /// Deprecated fields, used for catching error, will be removed later.
    #[clap(skip)]
    #[serde(rename = "prefix_filter")]
    pub file_prefix_filter: Option<String>,
}

impl Default for FileLogConfig {
    fn default() -> Self {
        InnerFileLogConfig::default().into()
    }
}

impl TryInto<InnerFileLogConfig> for FileLogConfig {
    type Error = ErrorCode;

    fn try_into(self) -> Result<InnerFileLogConfig> {
        if self.file_prefix_filter.is_some() {
            return Err(ErrorCode::InvalidConfig(
                "`prefix_filter` is deprecated, use `level` with the syntax of env_logger instead."
                    .to_string(),
            ));
        }
        let format = self
            .file_format
            .parse::<LogFormat>()
            .map_err(ErrorCode::InvalidConfig)?;
        Ok(InnerFileLogConfig {
            on: self.file_on,
            level: self.file_level,
            dir: self.file_dir,
            format,
            limit: self.file_limit,
            max_size: self.file_max_size,
        })
    }
}

impl From<InnerFileLogConfig> for FileLogConfig {
    fn from(inner: InnerFileLogConfig) -> Self {
        Self {
            file_on: inner.on,
            file_level: inner.level,
            file_dir: inner.dir,
            file_format: inner.format.to_string(),
            file_limit: inner.limit,
            file_max_size: inner.max_size,

            // Deprecated Fields
            file_prefix_filter: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct StderrLogConfig {
    #[clap(
        long = "log-stderr-on", value_name = "VALUE", default_value = "false", action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true"
    )]
    #[serde(rename = "on")]
    pub stderr_on: bool,

    /// Log level <DEBUG|INFO|WARN|ERROR>
    #[clap(
        long = "log-stderr-level",
        value_name = "VALUE",
        default_value = CONFIG_DEFAULT_LOG_LEVEL
    )]
    #[serde(rename = "level")]
    pub stderr_level: String,

    #[clap(
        long = "log-stderr-format",
        value_name = "VALUE",
        default_value = "text"
    )]
    #[serde(rename = "format")]
    pub stderr_format: String,
}

impl Default for StderrLogConfig {
    fn default() -> Self {
        InnerStderrLogConfig::default().into()
    }
}

impl TryInto<InnerStderrLogConfig> for StderrLogConfig {
    type Error = ErrorCode;

    fn try_into(self) -> Result<InnerStderrLogConfig> {
        let format = self
            .stderr_format
            .parse::<LogFormat>()
            .map_err(ErrorCode::InvalidConfig)?;
        Ok(InnerStderrLogConfig {
            on: self.stderr_on,
            level: self.stderr_level,
            format,
        })
    }
}

impl From<InnerStderrLogConfig> for StderrLogConfig {
    fn from(inner: InnerStderrLogConfig) -> Self {
        Self {
            stderr_on: inner.on,
            stderr_level: inner.level,
            stderr_format: inner.format.to_string(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct OTLPLogConfig {
    #[clap(
        long = "log-otlp-on", value_name = "VALUE", default_value = "false", action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true"
    )]
    #[serde(rename = "on")]
    pub otlp_on: bool,

    /// Log level <DEBUG|INFO|WARN|ERROR>
    #[clap(long = "log-otlp-level", value_name = "VALUE", default_value = CONFIG_DEFAULT_LOG_LEVEL)]
    #[serde(rename = "level")]
    pub otlp_level: String,

    #[clap(skip)]
    #[serde(flatten, with = "prefix_otlp")]
    pub otlp_endpoint: OTLPEndpointConfig,
}

impl Default for OTLPLogConfig {
    fn default() -> Self {
        InnerOTLPLogConfig::default().into()
    }
}

impl TryInto<InnerOTLPLogConfig> for OTLPLogConfig {
    type Error = ErrorCode;

    fn try_into(self) -> Result<InnerOTLPLogConfig> {
        Ok(InnerOTLPLogConfig {
            on: self.otlp_on,
            level: self.otlp_level,
            endpoint: self.otlp_endpoint.try_into()?,
        })
    }
}

impl From<InnerOTLPLogConfig> for OTLPLogConfig {
    fn from(inner: InnerOTLPLogConfig) -> Self {
        Self {
            otlp_on: inner.on,
            otlp_level: inner.level,
            otlp_endpoint: inner.endpoint.into(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct QueryLogConfig {
    #[clap(
        long = "log-query-on", value_name = "VALUE", default_value = "false", action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true"
    )]
    #[serde(rename = "on")]
    pub log_query_on: bool,

    /// Query Log file dir
    #[clap(long = "log-query-dir", value_name = "VALUE", default_value = "")]
    #[serde(rename = "dir")]
    pub log_query_dir: String,

    #[clap(skip)]
    #[serde(flatten, with = "prefix_otlp")]
    pub log_query_otlp: Option<OTLPEndpointConfig>,
}

impl Default for QueryLogConfig {
    fn default() -> Self {
        InnerQueryLogConfig::default().into()
    }
}

impl TryInto<InnerQueryLogConfig> for QueryLogConfig {
    type Error = ErrorCode;

    fn try_into(self) -> Result<InnerQueryLogConfig> {
        Ok(InnerQueryLogConfig {
            on: self.log_query_on,
            dir: self.log_query_dir,
            otlp: self.log_query_otlp.map(|cfg| cfg.try_into()).transpose()?,
        })
    }
}

impl From<InnerQueryLogConfig> for QueryLogConfig {
    fn from(inner: InnerQueryLogConfig) -> Self {
        Self {
            log_query_on: inner.on,
            log_query_dir: inner.dir,
            log_query_otlp: inner.otlp.map(|cfg| cfg.into()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct ProfileLogConfig {
    #[clap(
        long = "log-profile-on", value_name = "VALUE", default_value = "false", action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true"
    )]
    #[serde(rename = "on")]
    pub log_profile_on: bool,

    /// Profile Log file dir
    #[clap(long = "log-profile-dir", value_name = "VALUE", default_value = "")]
    #[serde(rename = "dir")]
    pub log_profile_dir: String,

    #[clap(skip)]
    #[serde(flatten, with = "prefix_otlp")]
    pub log_profile_otlp: Option<OTLPEndpointConfig>,
}

impl Default for ProfileLogConfig {
    fn default() -> Self {
        InnerProfileLogConfig::default().into()
    }
}

impl TryInto<InnerProfileLogConfig> for ProfileLogConfig {
    type Error = ErrorCode;

    fn try_into(self) -> Result<InnerProfileLogConfig> {
        Ok(InnerProfileLogConfig {
            on: self.log_profile_on,
            dir: self.log_profile_dir,
            otlp: self
                .log_profile_otlp
                .map(|cfg| cfg.try_into())
                .transpose()?,
        })
    }
}

impl From<InnerProfileLogConfig> for ProfileLogConfig {
    fn from(inner: InnerProfileLogConfig) -> Self {
        Self {
            log_profile_on: inner.on,
            log_profile_dir: inner.dir,
            log_profile_otlp: inner.otlp.map(|cfg| cfg.into()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct StructLogConfig {
    #[clap(
        long = "log-structlog-on", value_name = "VALUE", default_value = "false", action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true"
    )]
    #[serde(rename = "on")]
    pub log_structlog_on: bool,

    /// Struct Log file dir
    #[clap(long = "log-structlog-dir", value_name = "VALUE", default_value = "")]
    #[serde(rename = "dir")]
    pub log_structlog_dir: String,
}

impl Default for StructLogConfig {
    fn default() -> Self {
        InnerStructLogConfig::default().into()
    }
}

impl TryInto<InnerStructLogConfig> for StructLogConfig {
    type Error = ErrorCode;

    fn try_into(self) -> Result<InnerStructLogConfig> {
        Ok(InnerStructLogConfig {
            on: self.log_structlog_on,
            dir: self.log_structlog_dir,
        })
    }
}

impl From<InnerStructLogConfig> for StructLogConfig {
    fn from(inner: InnerStructLogConfig) -> Self {
        Self {
            log_structlog_on: inner.on,
            log_structlog_dir: inner.dir,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct TracingConfig {
    #[clap(
        long = "log-tracing-on", value_name = "VALUE", default_value = "false", action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true"
    )]
    #[serde(rename = "on")]
    pub tracing_on: bool,

    /// Tracing log level <DEBUG|TRACE|INFO|WARN|ERROR>
    #[clap(
        long = "log-tracing-level",
        value_name = "VALUE",
        default_value = CONFIG_DEFAULT_LOG_LEVEL
    )]
    #[serde(rename = "capture_log_level")]
    pub tracing_capture_log_level: String,

    #[clap(skip)]
    #[serde(flatten, with = "prefix_otlp")]
    pub tracing_otlp: OTLPEndpointConfig,
}

impl Default for TracingConfig {
    fn default() -> Self {
        InnerTracingConfig::default().into()
    }
}

impl TryInto<InnerTracingConfig> for TracingConfig {
    type Error = ErrorCode;

    fn try_into(self) -> Result<InnerTracingConfig> {
        Ok(InnerTracingConfig {
            on: self.tracing_on,
            capture_log_level: self.tracing_capture_log_level,
            otlp: self.tracing_otlp.try_into()?,
        })
    }
}

impl From<InnerTracingConfig> for TracingConfig {
    fn from(inner: InnerTracingConfig) -> Self {
        Self {
            tracing_on: inner.on,
            tracing_capture_log_level: inner.capture_log_level,
            tracing_otlp: inner.otlp.into(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct HistoryLogConfig {
    #[clap(
        long = "log-history-on", value_name = "VALUE", default_value = "false", action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true"
    )]
    #[serde(rename = "on")]
    pub log_history_on: bool,

    /// Enables log-only mode for the history feature.
    ///
    /// When set to true, this node will only record raw log data to the specified stage,
    /// but will not perform the transform and clean process.
    /// Please make sure that the transform and clean process is handled by other nodes
    /// otherwise the raw log data will not be processed and cleaned up.
    ///
    /// Note: This is useful for nodes that should avoid the performance overhead of the
    /// transform and clean process
    #[clap(
        long = "log-history-log-only", value_name = "VALUE", default_value = "false", action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true"
    )]
    #[serde(rename = "log_only")]
    pub log_history_log_only: bool,

    /// Specifies the interval in seconds for how often the history log is flushed
    #[clap(
        long = "log-history-interval",
        value_name = "VALUE",
        default_value = "2"
    )]
    #[serde(rename = "interval")]
    pub log_history_interval: usize,

    /// Specifies the name of the staging area that temporarily holds log data before it is finally copied into the table
    ///
    /// Note:
    /// The default value uses an uuid to avoid conflicts with existing stages
    #[clap(
        long = "log-history-stage-name",
        value_name = "VALUE",
        default_value = "log_1f93b76af0bd4b1d8e018667865fbc65"
    )]
    #[serde(rename = "stage_name")]
    pub log_history_stage_name: String,

    /// Log level <DEBUG|INFO|WARN|ERROR>
    #[clap(
        long = "log-history-level",
        value_name = "VALUE",
        default_value = "INFO"
    )]
    #[serde(rename = "level")]
    pub log_history_level: String,

    /// The interval (in hours) at which the retention process is triggered.
    /// Specifies how often the retention task runs to clean up old data.
    #[clap(
        long = "log-history-retention-interval",
        value_name = "VALUE",
        default_value = "24"
    )]
    #[serde(rename = "retention_interval")]
    pub log_history_retention_interval: usize,

    /// Specifies which history table to enable
    #[clap(skip)]
    #[serde(rename = "tables")]
    pub log_history_tables: Vec<HistoryLogTableConfig>,

    /// Specifies whether enable external storage
    /// If set to false (default), the default storage parameters from `[storage]` will be used.
    #[clap(skip)]
    #[serde(rename = "storage_on", default)]
    pub log_history_external_storage_on: bool,

    /// Specifies the external storage parameters for the history log
    /// This is used to configure how the history log data is stored.
    #[clap(skip)]
    #[serde(rename = "storage")]
    pub log_history_storage_params: StorageConfig,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct HistoryLogTableConfig {
    /// Specifies the history table name
    pub table_name: String,

    /// The retention period (in hours) for history logs.
    /// Data older than this period will be deleted during retention tasks. When omitted, the
    /// predefined table policy applies.
    pub retention: Option<usize>,

    /// Whether this history table is invisible for querying.
    /// Default is false.
    pub invisible: bool,
}

impl Default for HistoryLogConfig {
    fn default() -> Self {
        InnerHistoryConfig::default().into()
    }
}

impl Default for HistoryLogTableConfig {
    fn default() -> Self {
        InnerHistoryTableConfig::default().into()
    }
}

impl TryInto<InnerHistoryTableConfig> for HistoryLogTableConfig {
    type Error = ErrorCode;

    fn try_into(self) -> Result<InnerHistoryTableConfig> {
        Ok(InnerHistoryTableConfig {
            table_name: self.table_name,
            retention: self.retention,
            invisible: self.invisible,
        })
    }
}

impl From<InnerHistoryTableConfig> for HistoryLogTableConfig {
    fn from(inner: InnerHistoryTableConfig) -> Self {
        Self {
            table_name: inner.table_name,
            retention: inner.retention,
            invisible: inner.invisible,
        }
    }
}

impl TryInto<InnerHistoryConfig> for HistoryLogConfig {
    type Error = ErrorCode;

    fn try_into(self) -> Result<InnerHistoryConfig> {
        let storage_params: Option<InnerStorageConfig> = if self.log_history_external_storage_on {
            Some(self.log_history_storage_params.try_into()?)
        } else {
            None
        };
        Ok(InnerHistoryConfig {
            on: self.log_history_on,
            log_only: self.log_history_log_only,
            interval: self.log_history_interval,
            stage_name: self.log_history_stage_name,
            level: self.log_history_level,
            retention_interval: self.log_history_retention_interval,
            tables: self
                .log_history_tables
                .into_iter()
                .map(|cfg| cfg.try_into())
                .collect::<Result<Vec<_>>>()?,
            internal_tables: vec![],
            storage_params: storage_params.map(|cfg| cfg.params),
        })
    }
}

impl From<InnerHistoryConfig> for HistoryLogConfig {
    fn from(inner: InnerHistoryConfig) -> Self {
        let inner_storage_config: Option<InnerStorageConfig> =
            inner.storage_params.map(|params| InnerStorageConfig {
                params,
                ..Default::default()
            });
        Self {
            log_history_on: inner.on,
            log_history_log_only: inner.log_only,
            log_history_interval: inner.interval,
            log_history_stage_name: inner.stage_name,
            log_history_level: inner.level,
            log_history_retention_interval: inner.retention_interval,
            log_history_tables: inner.tables.into_iter().map(Into::into).collect(),
            log_history_external_storage_on: inner_storage_config.is_some(),
            log_history_storage_params: inner_storage_config.map(Into::into).unwrap_or_default(),
        }
    }
}

with_prefix!(prefix_otlp "otlp_");

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct OTLPEndpointConfig {
    /// Log OpenTelemetry OTLP endpoint
    pub endpoint: String,

    /// Log OpenTelemetry OTLP protocol
    #[clap(skip)]
    pub protocol: OTLPProtocol,

    /// Log OpenTelemetry Labels
    #[clap(skip)]
    pub labels: BTreeMap<String, String>,
}

impl Default for OTLPEndpointConfig {
    fn default() -> Self {
        InnerOTLPEndpointConfig::default().into()
    }
}

impl TryInto<InnerOTLPEndpointConfig> for OTLPEndpointConfig {
    type Error = ErrorCode;

    fn try_into(self) -> Result<InnerOTLPEndpointConfig> {
        Ok(InnerOTLPEndpointConfig {
            endpoint: self.endpoint,
            protocol: self.protocol,
            labels: self.labels,
        })
    }
}

impl From<InnerOTLPEndpointConfig> for OTLPEndpointConfig {
    fn from(inner: InnerOTLPEndpointConfig) -> Self {
        Self {
            endpoint: inner.endpoint,
            protocol: inner.protocol,
            labels: inner.labels,
        }
    }
}

/// Meta config group.
/// TODO(xuanwo): All meta_xxx should be rename to xxx.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct MetaConfig {
    /// The dir to store persisted meta state for a embedded meta store
    #[clap(long = "meta-embedded-dir", value_name = "VALUE", default_value_t)]
    pub embedded_dir: String,

    /// Deprecated fields, used for catching error, will be removed later.
    #[clap(skip)]
    pub meta_embedded_dir: Option<String>,

    /// MetaStore backend endpoints
    #[clap(
        long = "meta-endpoints",
        value_name = "VALUE",
        help = "MetaStore peers endpoints"
    )]
    pub endpoints: Vec<String>,

    /// MetaStore backend user name
    #[clap(long = "meta-username", value_name = "VALUE", default_value = "root")]
    pub username: String,

    /// Deprecated fields, used for catching error, will be removed later.
    #[clap(skip)]
    pub meta_username: Option<String>,

    /// MetaStore backend user password
    #[clap(long = "meta-password", value_name = "VALUE", default_value_t)]
    pub password: String,

    /// Deprecated fields, used for catching error, will be removed later.
    #[clap(skip)]
    pub meta_password: Option<String>,

    /// Timeout for each client request, in seconds
    #[clap(
        long = "meta-client-timeout-in-second",
        value_name = "VALUE",
        default_value = "4"
    )]
    pub client_timeout_in_second: u64,

    /// Deprecated fields, used for catching error, will be removed later.
    #[clap(skip)]
    pub meta_client_timeout_in_second: Option<u64>,

    /// AutoSyncInterval is the interval to update endpoints with its latest members.
    /// 0 disables auto-sync. By default auto-sync is disabled.
    #[clap(long = "auto-sync-interval", value_name = "VALUE", default_value = "0")]
    pub auto_sync_interval: u64,

    #[clap(
        long = "unhealth-endpoint-evict-time",
        value_name = "VALUE",
        default_value = "120"
    )]
    pub unhealth_endpoint_evict_time: u64,

    /// Certificate for client to identify meta rpc serve
    #[clap(
        long = "meta-rpc-tls-meta-server-root-ca-cert",
        value_name = "VALUE",
        default_value_t
    )]
    pub rpc_tls_meta_server_root_ca_cert: String,

    #[clap(
        long = "meta-rpc-tls-meta-service-domain-name",
        value_name = "VALUE",
        default_value = "localhost"
    )]
    pub rpc_tls_meta_service_domain_name: String,

    /// Maximum message size for gRPC communication (in bytes).
    #[clap(long = "meta-grpc-max-message-size", value_name = "VALUE")]
    pub grpc_max_message_size: Option<usize>,

    /// Enable zstd compression for values written to meta-service.
    /// Default is false for backward compatibility: older query nodes
    /// cannot read compressed values.
    #[clap(long = "meta-compress-values", value_name = "VALUE")]
    pub compress_values: Option<bool>,
}

impl Default for MetaConfig {
    fn default() -> Self {
        Self {
            embedded_dir: "".to_string(),
            meta_embedded_dir: None,

            endpoints: vec![],
            username: "root".to_string(),
            meta_username: None,

            password: "".to_string(),
            meta_password: None,

            client_timeout_in_second: 4,
            meta_client_timeout_in_second: None,

            auto_sync_interval: 0,
            unhealth_endpoint_evict_time: 120,
            rpc_tls_meta_server_root_ca_cert: "".to_string(),
            rpc_tls_meta_service_domain_name: "localhost".to_string(),
            grpc_max_message_size: None,
            compress_values: None,
        }
    }
}

impl MetaConfig {
    pub fn check_deprecated(&self) -> Result<()> {
        if self.meta_embedded_dir.is_some() {
            return Err(ErrorCode::InvalidConfig(
                "`meta_embedded_dir` is deprecated, use `embedded_dir` instead".to_string(),
            ));
        }
        if self.meta_username.is_some() {
            return Err(ErrorCode::InvalidConfig(
                "`meta_username` is deprecated, use `username` instead".to_string(),
            ));
        }
        if self.meta_password.is_some() {
            return Err(ErrorCode::InvalidConfig(
                "`meta_password` is deprecated, use `password` instead".to_string(),
            ));
        }
        if self.meta_client_timeout_in_second.is_some() {
            return Err(ErrorCode::InvalidConfig(
                "`meta_client_timeout_in_second` is deprecated, use `client_timeout_in_second` instead"
                    .to_string(),
            ));
        }

        Ok(())
    }

    pub fn compress_values(&self) -> bool {
        self.compress_values.unwrap_or(false)
    }
}

impl Debug for MetaConfig {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        f.debug_struct("MetaConfig")
            .field("endpoints", &self.endpoints)
            .field("username", &self.username)
            .field("password", &mask_string(&self.password, 3))
            .field("embedded_dir", &self.embedded_dir)
            .field("client_timeout_in_second", &self.client_timeout_in_second)
            .field("auto_sync_interval", &self.auto_sync_interval)
            .field(
                "unhealth_endpoint_evict_time",
                &self.unhealth_endpoint_evict_time,
            )
            .field(
                "rpc_tls_meta_server_root_ca_cert",
                &self.rpc_tls_meta_server_root_ca_cert,
            )
            .field(
                "rpc_tls_meta_service_domain_name",
                &self.rpc_tls_meta_service_domain_name,
            )
            .field("compress_values", &self.compress_values)
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct LocalConfig {
    // sql to run
    #[clap(long, value_name = "VALUE", default_value = "SELECT 1")]
    pub sql: String,

    // name1=filepath1,name2=filepath2
    #[clap(long, value_name = "VALUE", default_value = "")]
    pub table: String,
}

impl Default for LocalConfig {
    fn default() -> Self {
        Self {
            sql: "SELECT 1".to_string(),
            table: "".to_string(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct CacheConfig {
    /// Deprecated, kept for backward compatibility: name `ownership` in `meta_service_caches`
    /// instead. When true, it enables [`MetaServiceCache::Ownership`] as that name does, and the
    /// node logs a warning at startup.
    #[clap(long = "cache-enable-meta-service-ownership", default_value = "false")]
    #[serde(default = "bool_false")]
    pub meta_service_ownership_cache: bool,

    /// The meta-service data that this node watches, to read it from a local copy: names of
    /// [`MetaServiceCache`], such as `["user", "setting"]` in a config file or
    /// `--cache-meta-service-caches user,setting`. Defaults to `["user", "setting",
    /// "cluster_node"]`, the data that every login, new session and cluster discovery reads; set
    /// it to `[]` in a config file to read them all from meta-service.
    ///
    /// A watched copy may lag a change by the watch delay, a change made through this node
    /// included. Only the meta-service leader serves the watches: a copy can miss changes for up
    /// to 5 s after the leader steps down. A leader cut off from the other meta nodes ends its
    /// watches once its quorum lease expires (databend-meta#193, fixed in v260629.8.0); with an
    /// older meta-service its copies stay stale until the cut heals. What a stale copy can keep
    /// from taking effect is listed with each [`MetaServiceCache`].
    #[clap(
        long = "cache-meta-service-caches",
        value_name = "VALUE",
        value_enum,
        value_delimiter = ',',
        default_values_t = default_meta_service_caches()
    )]
    pub meta_service_caches: Vec<MetaServiceCache>,

    /// Enable table meta cache. Default is enabled. Set it to false to disable all the table meta caches
    #[clap(long = "cache-enable-table-meta-cache", default_value = "true")]
    #[serde(default = "bool_true")]
    pub enable_table_meta_cache: bool,

    /// Max number of cached table snapshot
    #[clap(
        long = "cache-table-meta-snapshot-count",
        value_name = "VALUE",
        default_value = "256"
    )]
    pub table_meta_snapshot_count: u64,

    /// Max bytes of cached table segment
    #[clap(
        long = "cache-table-meta-segment-bytes",
        value_name = "VALUE",
        default_value = "1073741824"
    )]
    pub table_meta_segment_bytes: u64,

    /// Max number of cached table block meta
    #[clap(
        long = "cache-block-meta-count",
        value_name = "VALUE",
        default_value = "0"
    )]
    pub block_meta_count: u64,

    /// Max number of **segment** which all of its block meta will be cached.
    /// Note that a segment may contain multiple block metadata entries.
    #[clap(
        long = "cache-segment-block-metas-count",
        value_name = "VALUE",
        default_value = "0"
    )]
    pub segment_block_metas_count: u64,

    /// Max number of cached table statistic meta
    #[clap(
        long = "cache-table-meta-statistic-count",
        value_name = "VALUE",
        default_value = "256"
    )]
    pub table_meta_statistic_count: u64,

    /// Max bytes of cached segment statistic meta
    #[clap(
        long = "cache-segment-statistic-bytes",
        value_name = "VALUE",
        default_value = "1073741824"
    )]
    pub segment_statistics_bytes: u64,

    /// Enable bloom index cache. Default is enabled. Set it to false to disable all the bloom index caches
    #[clap(
        long = "cache-enable-table-bloom-index-cache",
        value_name = "VALUE",
        default_value = "true"
    )]
    #[serde(rename = "enable_table_bloom_index_cache", default = "bool_true")]
    pub enable_table_index_bloom: bool,

    /// Max number of cached bloom index meta objects. Set it to 0 to disable it.
    #[clap(
        long = "cache-table-bloom-index-meta-count",
        value_name = "VALUE",
        default_value = "3000"
    )]
    pub table_bloom_index_meta_count: u64,

    /// Max bytes of cached bloom index metadata on disk. The Default value is 0.
    // Set it to 0 to disable it.
    #[clap(
        long = "disk-cache-table-bloom-index-meta-size",
        value_name = "VALUE",
        default_value = "0"
    )]
    pub disk_cache_table_bloom_index_meta_size: u64,

    /// DEPRECATING, will be deprecated in the next production release.
    ///
    /// Max number of cached bloom index filters. Set it to 0 to disable it.
    // One bloom index filter per column of data block being indexed will be generated if necessary.
    //
    // For example, a table of 1024 columns, with 800 data blocks, a query that triggers a full
    // table filter on 2 columns, might populate 2 * 800 bloom index filter cache items (at most)
    #[clap(
        long = "cache-table-bloom-index-filter-count",
        value_name = "VALUE",
        default_value = "0"
    )]
    pub table_bloom_index_filter_count: u64,

    /// Max bytes of cached bloom index filters used. Set it to 0 to disable it.
    // One bloom index filter per column of data block being indexed will be generated if necessary.
    #[clap(
        long = "cache-table-bloom-index-filter-size",
        value_name = "VALUE",
        default_value = "2147483648"
    )]
    pub table_bloom_index_filter_size: u64,

    /// Max on-disk bytes of cached bloom index filters used. The default value of it is 0.
    #[clap(
        long = "disk-cache-table-bloom-index-data-size",
        value_name = "VALUE",
        default_value = "0"
    )]
    pub disk_cache_table_bloom_index_data_size: u64,

    /// Max number of cached inverted index meta objects. Set it to 0 to disable it.
    #[clap(
        long = "cache-inverted-index-meta-count",
        value_name = "VALUE",
        default_value = "30000"
    )]
    pub inverted_index_meta_count: u64,

    /// Max bytes of cached inverted index metadata on disk. Set it to 0 to disable it.
    #[clap(
        long = "disk-cache-inverted-index-meta-size",
        value_name = "VALUE",
        default_value = "0"
    )]
    pub disk_cache_inverted_index_meta_size: u64,

    /// Max bytes of cached inverted-index term dictionaries and small fieldnorm/fast components
    /// in memory.
    #[clap(
        long = "cache-inverted-index-lookup-size",
        value_name = "VALUE",
        default_value = "8589934592"
    )]
    pub inverted_index_lookup_size: u64,

    /// Max bytes of cached inverted-index term dictionaries and small fieldnorm/fast components
    /// on disk.
    /// Set it to 0 to disable it.
    #[clap(
        long = "disk-cache-inverted-index-lookup-size",
        value_name = "VALUE",
        default_value = "0"
    )]
    pub disk_cache_inverted_index_lookup_size: u64,

    /// Total memory budget for inverted-index payload caches: 75% for pages and 25% for
    /// complete postings/positions components.
    #[clap(
        long = "cache-inverted-index-payload-size",
        value_name = "VALUE",
        default_value = "17179869184"
    )]
    pub inverted_index_payload_size: u64,

    /// Max bytes of cached inverted-index payload pages on disk. Set it to 0 to disable it.
    #[clap(
        long = "disk-cache-inverted-index-payload-size",
        value_name = "VALUE",
        default_value = "0"
    )]
    pub disk_cache_inverted_index_payload_size: u64,

    /// Max number of cached vector index meta objects. Set it to 0 to disable it.
    #[clap(
        long = "cache-vector-index-meta-count",
        value_name = "VALUE",
        default_value = "30000"
    )]
    pub vector_index_meta_count: u64,

    /// Max bytes of cached vector index metadata on disk. Set it to 0 to disable it.
    #[clap(
        long = "disk-cache-vector-index-meta-size",
        value_name = "VALUE",
        default_value = "0"
    )]
    pub disk_cache_vector_index_meta_size: u64,

    /// Max bytes of decoded vector indexes cached in memory, including retained search workspaces.
    /// Set it to 0 to disable retention when vector_index_filter_memory_ratio is also 0.
    #[clap(
        long = "cache-vector-index-filter-size",
        value_name = "VALUE",
        default_value = "64424509440"
    )]
    pub vector_index_filter_size: u64,

    /// Max bytes of FP16 refine pages cached in memory. HNSW components and the
    /// validity are cached decoded in the vector index cache instead. Set it to 0
    /// to disable it.
    #[clap(
        long = "cache-vector-index-refine-size",
        value_name = "VALUE",
        default_value = "34359738368"
    )]
    pub vector_index_refine_size: u64,

    /// Max bytes of cached vector index filters on disk. Set it to 0 to disable it.
    #[clap(
        long = "disk-cache-vector-index-data-size",
        value_name = "VALUE",
        default_value = "0"
    )]
    pub disk_cache_vector_index_data_size: u64,

    /// Max percentage of memory for decoded vector indexes. A nonzero value overrides
    /// vector_index_filter_size; 0 uses the byte limit instead.
    #[clap(
        long = "cache-vector-index-filter-memory-ratio",
        value_name = "VALUE",
        default_value = "0"
    )]
    pub vector_index_filter_memory_ratio: u64,

    /// Max number of cached spatial index meta objects. Set it to 0 to disable it.
    #[clap(
        long = "cache-spatial-index-meta-count",
        value_name = "VALUE",
        default_value = "30000"
    )]
    pub spatial_index_meta_count: u64,

    /// Max bytes of cached spatial index metadata on disk. Set it to 0 to disable it.
    #[clap(
        long = "disk-cache-spatial-index-meta-size",
        value_name = "VALUE",
        default_value = "0"
    )]
    pub disk_cache_spatial_index_meta_size: u64,

    /// Max bytes of cached spatial index filters used. Set it to 0 to disable it.
    #[clap(
        long = "cache-spatial-index-filter-size",
        value_name = "VALUE",
        default_value = "64424509440"
    )]
    pub spatial_index_filter_size: u64,

    /// Max bytes of cached spatial index filters on disk. Set it to 0 to disable it.
    #[clap(
        long = "disk-cache-spatial-index-data-size",
        value_name = "VALUE",
        default_value = "0"
    )]
    pub disk_cache_spatial_index_data_size: u64,

    /// Max percentage of in memory spatial index filter cache relative to whole memory. By default it is 0 (disabled).
    #[clap(
        long = "cache-spatial-index-filter-memory-ratio",
        value_name = "VALUE",
        default_value = "0"
    )]
    pub spatial_index_filter_memory_ratio: u64,

    /// Max number of cached virtual column meta objects. Set it to 0 to disable it.
    #[clap(
        long = "cache-virtual-column-meta-count",
        value_name = "VALUE",
        default_value = "30000"
    )]
    pub virtual_column_meta_count: u64,

    /// Max bytes of cached virtual column metadata on disk. Set it to 0 to disable it.
    #[clap(
        long = "disk-cache-virtual-column-meta-size",
        value_name = "VALUE",
        default_value = "0"
    )]
    pub disk_cache_virtual_column_meta_size: u64,

    #[clap(
        long = "cache-table-prune-partitions-count",
        value_name = "VALUE",
        default_value = "256"
    )]
    pub table_prune_partitions_count: u64,

    /// Type of data cache storage
    #[clap(
        long = "cache-data-cache-storage",
        value_name = "VALUE",
        value_enum,
        default_value_t
    )]
    pub data_cache_storage: CacheStorageTypeConfig,

    /// Policy of disk cache restart
    #[clap(
        long = "cache-data-cache-key-reload-policy",
        value_name = "VALUE",
        value_enum,
        default_value_t
    )]
    pub data_cache_key_reload_policy: DiskCacheKeyReloadPolicy,

    /// Max size of external cache population queue length
    ///
    /// the items being queued reference table column raw data, which are
    /// un-deserialized and usually compressed (depends on table compression options).
    ///
    /// - please monitor the 'table_data_cache_population_pending_count' metric
    ///   if it is too high, and takes too much memory, please consider decrease this value
    ///
    /// - please monitor the 'population_overflow_count' metric
    ///   if it keeps increasing, and disk cache hits rate is not as expected. please consider
    ///   increase this value.
    ///
    /// default value is 0, which means queue size will be adjusted automatically based on
    /// number of CPU cores.
    #[clap(
        long = "cache-data-cache-population-queue-size",
        value_name = "VALUE",
        default_value = "0"
    )]
    pub table_data_cache_population_queue_size: u32,

    /// Bytes of data cache in-memory
    #[clap(
        long = "cache-data-cache-in-memory-bytes",
        value_name = "VALUE",
        default_value = "0"
    )]
    pub data_cache_in_memory_bytes: u64,

    /// Storage that hold the data caches
    #[clap(flatten)]
    #[serde(rename = "disk")]
    pub disk_cache_config: DiskCacheConfig,

    /// Max size of in memory table column object cache. By default it is 0 (disabled)
    ///
    /// CAUTION: The cache items are deserialized table column objects, may take a lot of memory.
    ///
    /// Only if query nodes have plenty of unused memory, the working set can be fitted into,
    /// and the access pattern will benefit from caching, consider enabled this cache.
    #[clap(
        long = "cache-table-data-deserialized-data-bytes",
        value_name = "VALUE",
        default_value = "0"
    )]
    pub table_data_deserialized_data_bytes: u64,

    /// Max percentage of in memory table column object cache relative to whole memory. By default it is 0 (disabled)
    ///
    /// CAUTION: The cache items are deserialized table column objects, may take a lot of memory.
    ///
    /// Only if query nodes have plenty of unused memory, the working set can be fitted into,
    /// and the access pattern will benefit from caching, consider enabled this cache.
    #[clap(
        long = "cache-table-data-deserialized-memory-ratio",
        value_name = "VALUE",
        default_value = "0"
    )]
    pub table_data_deserialized_memory_ratio: u64,

    /// Max percentage of distinct values to rows for which a block of an in-memory encoded column
    /// (setting `enable_encoded_columns`) is dictionary encoded. By default it is 100: any block
    /// may be, but a dictionary built from the column is only kept if it is smaller than the
    /// regular column.
    #[clap(
        long = "cache-table-data-encoded-dictionary-ndv-ratio",
        value_name = "VALUE",
        default_value = "100"
    )]
    pub table_data_encoded_dictionary_ndv_ratio: u64,

    #[clap(
        long = "cache-iceberg-table-meta-count",
        value_name = "VALUE",
        default_value = "1024"
    )]
    pub iceberg_table_meta_count: u64,

    /// Use the shared cache backend: three memory pools (meta, index and data), each sized as a
    /// percentage of the server memory limit, evicted with S3-FIFO and shrunk under memory
    /// pressure before queries are killed, which takes `max_memory_limit_enabled`. The per-cache
    /// capacity options above and `enable_table_meta_cache` are then ignored; disk cache options
    /// still apply. Set it to false for the legacy backend, sized by those options.
    #[clap(
        long = "cache-shared-memory-enabled",
        value_name = "VALUE",
        default_value = "true"
    )]
    #[serde(default = "bool_true")]
    pub shared_memory_enabled: bool,

    /// Shared backend: percentage of the server memory limit for table, segment and index
    /// metadata. The three ratios may sum to at most 80.
    #[clap(
        long = "cache-meta-max-ratio",
        value_name = "VALUE",
        default_value = "10"
    )]
    pub meta_max_ratio: u64,

    /// Shared backend: percentage of the server memory limit for bloom, vector, inverted and
    /// spatial index data.
    #[clap(
        long = "cache-index-max-ratio",
        value_name = "VALUE",
        default_value = "40"
    )]
    pub index_max_ratio: u64,

    /// Shared backend: percentage of the server memory limit for column data. 0 disables the
    /// in-memory column data pool.
    #[clap(
        long = "cache-data-max-ratio",
        value_name = "VALUE",
        default_value = "0"
    )]
    pub data_max_ratio: u64,

    /// Shared backend: byte limits of single caches within their pool, keyed by their name in
    /// `system.caches` (e.g. `memory_cache_table_data`); 0 turns a cache off. A cache without an
    /// entry is on, bounded only by its pool, except `memory_cache_column_data` and
    /// `memory_cache_segment_block_metas`, off. Config file only: `[cache.kind_max_bytes]`.
    #[clap(skip)]
    pub kind_max_bytes: BTreeMap<String, u64>,

    // ----- the following options/args are all deprecated               ----
    /// Max number of cached table segment
    #[clap(long = "cache-table-meta-segment-count", value_name = "VALUE")]
    pub table_meta_segment_count: Option<u64>,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            meta_service_ownership_cache: false,
            meta_service_caches: default_meta_service_caches(),
            enable_table_meta_cache: true,
            table_meta_snapshot_count: 256,
            table_meta_segment_bytes: 1073741824,
            block_meta_count: 0,
            segment_block_metas_count: 0,
            table_meta_statistic_count: 256,
            segment_statistics_bytes: 1073741824,
            enable_table_index_bloom: true,
            table_bloom_index_meta_count: 3000,
            disk_cache_table_bloom_index_meta_size: 0,
            table_prune_partitions_count: 256,
            table_bloom_index_filter_count: 0,
            table_bloom_index_filter_size: 2147483648,
            disk_cache_table_bloom_index_data_size: 0,
            inverted_index_meta_count: 30000,
            disk_cache_inverted_index_meta_size: 0,
            inverted_index_lookup_size: 8589934592,
            disk_cache_inverted_index_lookup_size: 0,
            inverted_index_payload_size: 17179869184,
            disk_cache_inverted_index_payload_size: 0,
            vector_index_meta_count: 30000,
            disk_cache_vector_index_meta_size: 0,
            vector_index_filter_size: 64424509440,
            vector_index_refine_size: 34359738368,
            disk_cache_vector_index_data_size: 0,
            vector_index_filter_memory_ratio: 0,
            spatial_index_meta_count: 30000,
            disk_cache_spatial_index_meta_size: 0,
            spatial_index_filter_size: 64424509440,
            disk_cache_spatial_index_data_size: 0,
            spatial_index_filter_memory_ratio: 0,
            virtual_column_meta_count: 30000,
            disk_cache_virtual_column_meta_size: 0,
            data_cache_storage: CacheStorageTypeConfig::None,
            table_data_cache_population_queue_size: 0,
            data_cache_in_memory_bytes: 0,
            disk_cache_config: DiskCacheConfig::default(),
            data_cache_key_reload_policy: DiskCacheKeyReloadPolicy::Reset,
            table_data_deserialized_data_bytes: 0,
            table_data_deserialized_memory_ratio: 0,
            table_data_encoded_dictionary_ndv_ratio: 100,
            iceberg_table_meta_count: 1024,
            shared_memory_enabled: true,
            meta_max_ratio: 10,
            index_max_ratio: 40,
            data_max_ratio: 0,
            kind_max_bytes: BTreeMap::new(),

            // ----- the following options/args are all deprecated               ----
            table_meta_segment_count: None,
        }
    }
}

/// The default of `cache.meta_service_caches`: the meta-service data that every query reads.
fn default_meta_service_caches() -> Vec<MetaServiceCache> {
    vec![
        MetaServiceCache::User,
        MetaServiceCache::Setting,
        MetaServiceCache::ClusterNode,
    ]
}

impl CacheConfig {
    /// Whether `cache` is listed in `meta_service_caches`, or, for
    /// [`MetaServiceCache::Ownership`], enabled by the deprecated `meta_service_ownership_cache`.
    pub fn is_meta_service_cache_enabled(&self, cache: MetaServiceCache) -> bool {
        self.meta_service_caches.contains(&cache)
            || (cache == MetaServiceCache::Ownership && self.meta_service_ownership_cache)
    }

    /// The warning to log at startup when this config sets the deprecated
    /// `meta_service_ownership_cache`.
    pub fn deprecated_ownership_cache_warning(&self) -> Option<&'static str> {
        self.meta_service_ownership_cache.then_some(
            "`cache.meta_service_ownership_cache` is deprecated but still enables the ownership \
             cache; add `ownership` to `cache.meta_service_caches` instead",
        )
    }
}

/// A watched copy of meta-service data, enabled by its snake_case name, such as
/// `cluster_node`, in `cache.meta_service_caches`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
#[value(rename_all = "snake_case")]
pub enum MetaServiceCache {
    /// The users of the tenant, read by HTTP password and key-pair authentication and MySQL
    /// logins. A stale copy can delay a `DROP USER`, a password or key change, `DISABLED`, a
    /// revoked grant or role, or a new user network policy from taking effect on this node.
    User,
    /// The global settings of the tenant, read by every new session. A stale copy can keep a
    /// change of a global setting, such as the `network_policy` that logins enforce, from taking
    /// effect for the new sessions on this node.
    Setting,
    /// The online nodes of this node's cluster, read by cluster discovery. Only that cluster is
    /// watched, so it needs a configured `cluster_id`: a system-managed node, whose cluster the
    /// warehouse management assigns at runtime, reads its cluster from meta-service. A copy that
    /// lists the cluster without this node is not used, and a stale copy stops listing this node
    /// within the 60 s heartbeat lift time.
    ClusterNode,
    /// The ownership of the objects of every tenant, `__fd_object_owners/`, listed by the
    /// privilege checks, the visibility of objects, `SHOW GRANTS`, and the transfer of the
    /// objects of a dropped role to `account_admin`. A stale copy can keep a new owner, such as
    /// that of an object just created or of a `GRANT OWNERSHIP`, from taking effect for these on
    /// this node, and can leave an object it does not list owned by a dropped role. The
    /// deprecated `meta_service_ownership_cache = true` enables it too.
    Ownership,
}

#[inline]
fn bool_true() -> bool {
    true
}

#[inline]
fn bool_false() -> bool {
    false
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum CacheStorageTypeConfig {
    None,
    Disk,
    // Redis,
}

impl Default for CacheStorageTypeConfig {
    fn default() -> Self {
        Self::None
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum DiskCacheKeyReloadPolicy {
    // Start with an empty disk cache: what was cached before a restart is never read after it.
    Reset,
    // Keep the disk cache across restarts, within the configured capacity. An object rewritten
    // or deleted just before a host crash may then be read as cached, if the file system lost
    // the deletion of its cached copy.
    Fuzzy,
}

impl Default for DiskCacheKeyReloadPolicy {
    fn default() -> Self {
        Self::Reset
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct DiskCacheConfig {
    /// Max bytes of cached raw table data; 1024 or less disables it. Unset, it is sized at
    /// start to the room the file system under `path` leaves 5 percent below `watermark_ratio`
    /// (85% of it in use by default), the cache's own files counted in, at most 1 TiB; the
    /// watermark is then held to 95 at most. Nodes sharing one file system each take that room:
    /// set it for them.
    #[clap(long = "cache-disk-max-bytes", value_name = "VALUE")]
    pub max_bytes: Option<u64>,

    /// Table disk cache root path
    #[clap(
        long = "cache-disk-path",
        value_name = "VALUE",
        default_value = "./.databend/_cache"
    )]
    pub path: String,

    /// Controls whether to synchronize data to disk after write operations.
    ///
    /// When enabled, this option forces written data to be flushed to physical storage,
    /// reducing the amount of dirty pages in memory. This is particularly important in
    /// containerized environments where:
    ///
    /// 1. Memory limits are enforced by cgroups (v1, maybe v2 as well, though accounting differs)
    /// 2. Dirty pages are counted against the memory limit, which increases the possibility of triggering OOM kills
    ///
    /// Setting this to true improves stability in memory-constrained / containerized environments at the cost
    /// of potentially reduced write performance.
    ///
    /// Read at start only.
    #[clap(
        long = "cache-disk-sync-data",
        value_name = "VALUE",
        default_value = "true"
    )]
    #[serde(default = "bool_true")]
    pub sync_data: bool,

    /// Share of `max_bytes` for table, segment and index metadata. The three disk pool ratios
    /// split `max_bytes` in proportion to their sum, which need not be 100; 0 turns a pool off.
    #[clap(
        long = "cache-disk-meta-max-ratio",
        id = "cache_disk_meta_max_ratio",
        value_name = "VALUE",
        default_value = "10"
    )]
    pub meta_max_ratio: u64,

    /// Share of `max_bytes` for bloom, vector, inverted and spatial index data.
    #[clap(
        long = "cache-disk-index-max-ratio",
        id = "cache_disk_index_max_ratio",
        value_name = "VALUE",
        default_value = "20"
    )]
    pub index_max_ratio: u64,

    /// Share of `max_bytes` for column data.
    #[clap(
        long = "cache-disk-data-max-ratio",
        id = "cache_disk_data_max_ratio",
        value_name = "VALUE",
        default_value = "70"
    )]
    pub data_max_ratio: u64,

    /// Bytes waiting to be written to the disk cache, at most. A read whose entry finds the
    /// queue full waits up to `queue_wait_ms` for room, then is served without filling the
    /// cache. Read at start only.
    #[clap(
        long = "cache-disk-queue-bytes",
        id = "cache_disk_queue_bytes",
        value_name = "VALUE",
        default_value = "268435456"
    )]
    pub queue_bytes: u64,

    /// Milliseconds a read waits for room in a full write queue before giving up the fill;
    /// 0 never waits. Read at start only.
    #[clap(
        long = "cache-disk-queue-wait-ms",
        id = "cache_disk_queue_wait_ms",
        value_name = "VALUE",
        default_value = "50"
    )]
    pub queue_wait_ms: u64,

    /// Percent of the file system in use, of its space or its inodes, above which the disk cache
    /// evicts before it writes: other files share the disk, spill files among them. 1 to 100;
    /// 100 never evicts for it. Read at start only.
    #[clap(
        long = "cache-disk-watermark-ratio",
        id = "cache_disk_watermark_ratio",
        value_name = "VALUE",
        default_value = "90"
    )]
    pub watermark_ratio: u64,

    /// Threads writing the disk cache. Read at start only.
    #[clap(
        long = "cache-disk-writer-threads",
        id = "cache_disk_writer_threads",
        value_name = "VALUE",
        default_value = "4"
    )]
    pub writer_threads: u64,
}

impl Default for DiskCacheConfig {
    fn default() -> Self {
        Self {
            max_bytes: None,
            path: "./.databend/_cache".to_owned(),
            sync_data: true,
            meta_max_ratio: 10,
            index_max_ratio: 20,
            data_max_ratio: 70,
            queue_bytes: 268435456,
            queue_wait_ms: 50,
            watermark_ratio: 90,
            writer_threads: 4,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct SpillConfig {
    /// Path of spill to local disk. disable if it's empty.
    #[clap(long, value_name = "VALUE", default_value = "")]
    pub spill_local_disk_path: String,

    #[clap(long, value_name = "VALUE", default_value = "10")]
    /// Percentage of reserve disk space that won't be used for spill to local disk.
    pub spill_local_disk_reserved_space_percentage: OrderedFloat<f64>,

    #[clap(long, value_name = "VALUE", default_value = "18446744073709551615")]
    /// Allow space in bytes to spill to local disk.
    pub spill_local_disk_max_bytes: u64,

    // TODO: We need to fix StorageConfig so that it supports command line injections.
    #[clap(skip)]
    pub storage: Option<StorageConfig>,

    /// Maximum percentage of the global local spill quota that a single sort
    /// operator may use for one query.
    ///
    /// Value range: 0-100. Effective only when local spill is enabled (there is
    /// a valid local spill path and non-zero `spill_local_disk_max_bytes`).
    #[clap(long, value_name = "PERCENT", default_value = "60")]
    pub sort_spilling_disk_quota_ratio: u64,

    /// Maximum percentage of the global local spill quota that materialized
    /// CTE execution may use for one query.
    #[clap(long, value_name = "PERCENT", default_value = "60")]
    pub materialized_cte_spilling_disk_quota_ratio: u64,

    /// Maximum percentage of the global local spill quota that window
    /// partitioners may use for one query.
    #[clap(long, value_name = "PERCENT", default_value = "60")]
    pub window_partition_spilling_disk_quota_ratio: u64,

    /// Maximum percentage of the global local spill quota that HTTP
    /// result-set spilling may use for one query.
    /// TODO: keep 0 to avoid deleting local result-set spill dir before HTTP pagination finishes.
    #[clap(long, value_name = "PERCENT", default_value = "0")]
    pub result_set_spilling_disk_quota_ratio: u64,

    /// Number of worker tasks in the spill buffer pool.
    #[clap(long, value_name = "VALUE", default_value = "2")]
    pub spill_buffer_pool_workers: usize,
}

impl Default for SpillConfig {
    fn default() -> Self {
        inner::SpillConfig::default().into()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args, Default)]
#[serde(default)]
pub struct ResourcesManagementConfig {
    #[clap(long = "type", value_name = "VALUE", default_value = "self_managed")]
    #[serde(rename = "type")]
    pub typ: String,

    #[clap(long, value_name = "VALUE")]
    pub node_group: Option<String>,
}

mod config_converters {
    use log::warn;

    use super::*;

    impl From<InnerConfig> for Config {
        fn from(inner: InnerConfig) -> Self {
            Self {
                query: inner.query.into(),
                lineage: inner.lineage,
                log: inner.log.into(),
                task: inner.task,
                meta: inner.meta,
                storage: inner.storage.into(),
                catalog: HiveCatalogConfig::default(),

                catalogs: inner.catalogs,
                cache: inner.cache,
                spill: inner.spill.into(),
                telemetry: inner.telemetry,
            }
        }
    }

    impl TryInto<InnerConfig> for Config {
        type Error = ErrorCode;

        fn try_into(self) -> Result<InnerConfig> {
            let Config {
                query,
                lineage,
                log,
                task,
                meta,
                storage,
                catalog,
                cache,
                spill,
                telemetry,
                catalogs: input_catalogs,
                ..
            } = self;

            meta.check_deprecated()?;

            let mut catalogs = input_catalogs;
            for catalog in catalogs.values() {
                catalog.validate()?;
            }
            if !catalog.address.is_empty() || !catalog.protocol.is_empty() {
                warn!(
                    "`catalog` is planned to be deprecated, please add catalog in `catalogs` instead"
                );
                let hive = catalog.try_into()?;
                let catalog = inner::CatalogConfig {
                    ty: "hive".to_string(),
                    hive,
                };
                catalogs.insert(CATALOG_HIVE.to_string(), catalog);
            }

            let spill = convert_local_spill_config(spill)?;
            let mut log: InnerLogConfig = log.try_into()?;

            const LINEAGE_HISTORY_TABLE: &str = "lineage_history";
            if log
                .history
                .tables
                .iter()
                .any(|table| table.table_name.eq_ignore_ascii_case(LINEAGE_HISTORY_TABLE))
            {
                return Err(ErrorCode::InvalidConfig(
                    "`lineage_history` is internal; configure lineage with `[lineage]` instead"
                        .to_string(),
                ));
            }

            if lineage.lineage_on {
                log.history.internal_tables.push(InnerHistoryTableConfig {
                    table_name: LINEAGE_HISTORY_TABLE.to_string(),
                    retention: lineage.lineage_retention,
                    invisible: false,
                });
            }

            let storage = if storage.typ.is_empty() {
                StorageConfig {
                    typ: "memory".to_string(),
                    ..storage
                }
            } else {
                storage
            };

            Ok(InnerConfig {
                query: query.try_into()?,
                lineage,
                log,
                task,
                meta,
                storage: storage.try_into()?,
                catalogs,
                cache,
                spill,
                telemetry,
            })
        }
    }

    fn convert_local_spill_config(spill: SpillConfig) -> Result<inner::SpillConfig> {
        // Spill is the only storage that may be a local directory: `[storage]` and the other
        // storage sections reject `fs` in `TryInto<InnerStorageConfig>`.
        let storage_params = spill
            .storage
            .map(|storage| {
                if storage.typ == "fs" {
                    return Ok(StorageParams::Fs(storage.fs.try_into()?));
                }
                let storage: InnerStorageConfig = storage.try_into()?;
                Ok::<_, ErrorCode>(storage.params)
            })
            .transpose()?;

        Ok(inner::SpillConfig {
            local_writable_root: None,
            path: spill.spill_local_disk_path,
            reserved_disk_ratio: spill.spill_local_disk_reserved_space_percentage / 100.0,
            global_bytes_limit: spill.spill_local_disk_max_bytes,
            storage_params,
            sort_spilling_disk_quota_ratio: spill.sort_spilling_disk_quota_ratio,
            materialized_cte_spilling_disk_quota_ratio: spill
                .materialized_cte_spilling_disk_quota_ratio,
            window_partition_spilling_disk_quota_ratio: spill
                .window_partition_spilling_disk_quota_ratio,
            result_set_spilling_disk_quota_ratio: spill.result_set_spilling_disk_quota_ratio,
            buffer_pool_workers: spill.spill_buffer_pool_workers,
        })
    }

    impl From<inner::SpillConfig> for SpillConfig {
        fn from(value: inner::SpillConfig) -> Self {
            let storage = value.storage_params.map(|params| {
                InnerStorageConfig {
                    params,
                    ..Default::default()
                }
                .into()
            });

            Self {
                spill_local_disk_path: value.path,
                spill_local_disk_reserved_space_percentage: value.reserved_disk_ratio * 100.0,
                spill_local_disk_max_bytes: value.global_bytes_limit,
                storage,
                sort_spilling_disk_quota_ratio: value.sort_spilling_disk_quota_ratio,
                materialized_cte_spilling_disk_quota_ratio: value
                    .materialized_cte_spilling_disk_quota_ratio,
                window_partition_spilling_disk_quota_ratio: value
                    .window_partition_spilling_disk_quota_ratio,
                result_set_spilling_disk_quota_ratio: value.result_set_spilling_disk_quota_ratio,
                spill_buffer_pool_workers: value.buffer_pool_workers,
            }
        }
    }
}

#[cfg(test)]
mod test {
    use std::ffi::OsString;

    use clap::Parser;
    use temp_env::with_vars;

    use super::*;

    #[derive(Parser)]
    #[clap(name = "databend-query", about, author)]
    pub struct Cmd {
        #[clap(flatten)]
        pub config: Config,
    }

    /// It's required to make sure setting's default value is the same with clap.
    #[test]
    fn test_config_default() {
        let setting_default = InnerConfig::default();
        let config_default: InnerConfig = Cmd::parse_from(Vec::<OsString>::new())
            .config
            .try_into()
            .expect("parse from args must succeed");

        assert_eq!(
            setting_default, config_default,
            "default setting is different from default config, please check again"
        )
    }

    #[test]
    fn test_presign_config() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(
            file.path(),
            "[query.presign_upload]\nmax_expire_secs = 60\n[query.presign_download]\nenabled = false",
        )
        .unwrap();
        with_vars(
            [
                ("QUERY_PRESIGN_UPLOAD_ENABLED", None::<&str>),
                ("QUERY_PRESIGN_UPLOAD_MAX_EXPIRE_SECS", None),
                ("QUERY_PRESIGN_DOWNLOAD_ENABLED", None),
                ("QUERY_PRESIGN_DOWNLOAD_MAX_EXPIRE_SECS", None),
            ],
            || {
                let config = Config::default()
                    .merge(file.path().to_str().unwrap())
                    .unwrap();
                let inner: InnerConfig = config.try_into().unwrap();
                let query = inner.query.common;
                assert!(query.presign_upload.enabled);
                assert_eq!(query.presign_upload.max_expire_secs, 60);
                assert!(!query.presign_download.enabled);
                assert_eq!(query.presign_download.max_expire_secs, 0);
            },
        );
        let query = Cmd::parse_from([
            "databend-query",
            "--presign-upload-enabled=false",
            "--presign-download-max-expire-secs=7200",
        ])
        .config
        .query;
        assert!(!query.presign_upload.enabled);
        assert_eq!(query.presign_upload.max_expire_secs, 0);
        assert!(query.presign_download.enabled);
        assert_eq!(query.presign_download.max_expire_secs, 7200);
        assert!(toml::from_str::<Config>("[query.presign_upload]\nmax_expire_secs = -1").is_err());
    }

    #[test]
    fn test_history_table_retention_is_optional() {
        let omitted: HistoryLogTableConfig =
            toml::from_str("table_name = 'query_history'").unwrap();
        assert_eq!(omitted.retention, None);
        let inner: InnerHistoryTableConfig = omitted.try_into().unwrap();
        assert_eq!(inner.retention, None);

        let explicit: HistoryLogTableConfig =
            toml::from_str("table_name = 'query_history'\nretention = 0").unwrap();
        assert_eq!(explicit.retention, Some(0));

        let inner: InnerHistoryTableConfig = explicit.try_into().unwrap();
        assert_eq!(inner.retention, Some(0));
    }

    #[test]
    fn test_lineage_config_enables_history_backend() {
        let config: Config = toml::from_str("[lineage]\non = true").unwrap();
        let inner: InnerConfig = config.try_into().unwrap();

        assert!(inner.lineage.enabled());
        assert!(!inner.log.history.on);
        assert!(inner.log.history.enabled());
        assert!(inner.log.history.tables.is_empty());
        assert_eq!(inner.log.history.internal_tables.len(), 1);
        let lineage = &inner.log.history.internal_tables[0];
        assert_eq!(lineage.table_name, "lineage_history");
        assert_eq!(lineage.retention, None);
    }

    #[test]
    fn test_lineage_config_preserves_disabled_history_tables() {
        let config: Config = toml::from_str(
            "[lineage]\non = true\nretention = 24\n\
             [log.history]\non = false\nlog_only = true\n\
             [[log.history.tables]]\ntable_name = 'query_history'\nretention = 12",
        )
        .unwrap();
        let inner: InnerConfig = config.try_into().unwrap();

        let lineage = inner
            .log
            .history
            .internal_tables
            .iter()
            .find(|table| table.table_name == "lineage_history")
            .unwrap();
        assert_eq!(lineage.retention, Some(24));
        let query = inner
            .log
            .history
            .tables
            .iter()
            .find(|table| table.table_name == "query_history")
            .unwrap();
        assert_eq!(query.retention, Some(12));
        assert_eq!(
            inner
                .log
                .history
                .enabled_tables()
                .map(|table| table.table_name.as_str())
                .collect::<Vec<_>>(),
            vec!["lineage_history"]
        );
        assert!(inner.log.history.transforms_enabled());
        assert_eq!(
            inner
                .log
                .history
                .transform_tables()
                .map(|table| table.table_name.as_str())
                .collect::<Vec<_>>(),
            vec!["lineage_history"]
        );

        let outer = inner.into_config();
        assert!(!outer.log.history.log_history_on);
        assert!(outer.log.history.log_history_log_only);
        assert_eq!(outer.log.history.log_history_tables.len(), 1);
        assert_eq!(
            outer.log.history.log_history_tables[0].table_name,
            "query_history"
        );
    }

    #[test]
    fn test_env() {
        with_vars(
            vec![
                ("LOG_TRACING_OTLP_ENDPOINT", Some("http://127.0.2.1:1111")),
                ("LOG_TRACING_CAPTURE_LOG_LEVEL", Some("DebuG")),
                ("CONFIG_FILE", None),
            ],
            || {
                let cfg = Config::load_with_config_file("").unwrap();
                assert_eq!(
                    cfg.log.tracing.tracing_otlp.endpoint,
                    "http://127.0.2.1:1111"
                );
                assert_eq!(cfg.log.tracing.tracing_capture_log_level, "DebuG");
            },
        );
    }

    // Synthetic fixtures: every value names only the layer it comes from.
    const ALIAS_ROLE_ARN: &str = "acs:ram::0:role/from-alias-env";
    const DATABEND_ROLE_ARN: &str = "acs:ram::0:role/from-databend-env";
    const FILE_ROLE_ARN: &str = "acs:ram::0:role/from-file";

    /// Identity comes only from the alias env; neither the config file nor
    /// Databend's own env set it.
    #[test]
    fn test_env_aliases_fills_empty_oss_items() {
        with_vars(
            vec![
                ("ALIBABA_CLOUD_ROLE_ARN", Some(ALIAS_ROLE_ARN)),
                ("ALIBABA_CLOUD_ACCESS_KEY_ID", Some("ak-from-alias-env")),
                ("ALIBABA_CLOUD_ACCESS_KEY_SECRET", Some("sk-from-alias-env")),
                ("STORAGE_OSS_ROLE_ARN", None),
                ("STORAGE_OSS_ACCESS_KEY_ID", None),
                ("STORAGE_OSS_ACCESS_KEY_SECRET", None),
                ("CONFIG_FILE", None),
            ],
            || {
                let cfg = Config::load_with_config_file("").unwrap();
                assert_eq!(cfg.storage.oss.oss_role_arn, ALIAS_ROLE_ARN);
                assert_eq!(cfg.storage.oss.oss_access_key_id, "ak-from-alias-env");
                assert_eq!(cfg.storage.oss.oss_access_key_secret, "sk-from-alias-env");
            },
        );
    }

    #[test]
    fn test_env_aliases_databend_env_wins() {
        with_vars(
            vec![
                ("ALIBABA_CLOUD_ROLE_ARN", Some(ALIAS_ROLE_ARN)),
                ("ALIBABA_CLOUD_ACCESS_KEY_ID", Some("ak-from-alias-env")),
                ("ALIBABA_CLOUD_ACCESS_KEY_SECRET", Some("sk-from-alias-env")),
                ("STORAGE_OSS_ROLE_ARN", Some(DATABEND_ROLE_ARN)),
                ("STORAGE_OSS_ACCESS_KEY_ID", Some("ak-from-databend-env")),
                (
                    "STORAGE_OSS_ACCESS_KEY_SECRET",
                    Some("sk-from-databend-env"),
                ),
                ("CONFIG_FILE", None),
            ],
            || {
                let cfg = Config::load_with_config_file("").unwrap();
                assert_eq!(cfg.storage.oss.oss_role_arn, DATABEND_ROLE_ARN);
                assert_eq!(cfg.storage.oss.oss_access_key_id, "ak-from-databend-env");
                assert_eq!(
                    cfg.storage.oss.oss_access_key_secret,
                    "sk-from-databend-env"
                );
            },
        );
    }

    /// The config file selects OSS and names the bucket but carries no
    /// credential items at all; the identity comes only from the alias env.
    /// The alias must land on top of the file layer without disturbing it.
    #[test]
    fn test_env_aliases_fills_role_arn_over_file_without_oss_credentials() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(
            file.path(),
            r#"
[query]
tenant_id = "tenant-from-file"
cluster_id = "cluster-from-file"

[storage]
type = "oss"

[storage.oss]
bucket = "bucket-from-file"
endpoint_url = "https://oss.example.com"
"#,
        )
        .unwrap();

        with_vars(
            vec![
                ("ALIBABA_CLOUD_ROLE_ARN", Some(ALIAS_ROLE_ARN)),
                ("ALIBABA_CLOUD_ACCESS_KEY_ID", None),
                ("ALIBABA_CLOUD_ACCESS_KEY_SECRET", None),
                ("STORAGE_OSS_ROLE_ARN", None),
                ("STORAGE_OSS_ACCESS_KEY_ID", None),
                ("STORAGE_OSS_ACCESS_KEY_SECRET", None),
                ("QUERY_TENANT_ID", None),
                ("QUERY_CLUSTER_ID", None),
                ("CONFIG_FILE", None),
            ],
            || {
                let cfg = Config::load_with_config_file(file.path().to_str().unwrap()).unwrap();
                // From file, untouched — including a subtree the alias
                // collector never touches, proving its `Config::default()`
                // payload does not reset earlier layers.
                assert_eq!(cfg.query.tenant_id, "tenant-from-file");
                assert_eq!(cfg.query.cluster_id, "cluster-from-file");
                assert_eq!(cfg.storage.typ, "oss");
                assert_eq!(cfg.storage.oss.oss_bucket, "bucket-from-file");
                assert_eq!(cfg.storage.oss.oss_endpoint_url, "https://oss.example.com");
                // From alias env.
                assert_eq!(cfg.storage.oss.oss_role_arn, ALIAS_ROLE_ARN);
                assert_eq!(cfg.storage.oss.oss_access_key_id, "");
                assert_eq!(cfg.storage.oss.oss_access_key_secret, "");
            },
        );
    }

    /// The alias sits in the env layer, so like `STORAGE_OSS_ROLE_ARN` it
    /// overrides the config file (`file < env < args`).
    #[test]
    fn test_env_aliases_alias_overrides_file_like_any_env() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(
            file.path(),
            format!(
                r#"
[storage]
type = "oss"

[storage.oss]
bucket = "bucket-from-file"
role_arn = "{FILE_ROLE_ARN}"
"#
            ),
        )
        .unwrap();

        with_vars(
            vec![
                ("ALIBABA_CLOUD_ROLE_ARN", Some(ALIAS_ROLE_ARN)),
                ("STORAGE_OSS_ROLE_ARN", None),
                ("CONFIG_FILE", None),
            ],
            || {
                let cfg = Config::load_with_config_file(file.path().to_str().unwrap()).unwrap();
                assert_eq!(cfg.storage.oss.oss_role_arn, ALIAS_ROLE_ARN);
            },
        );
    }

    /// reqsign requires both halves of the static pair; a half pair yields no
    /// static credential, so the config must stay empty too. Empty values are
    /// treated as unset.
    #[test]
    fn test_env_aliases_ignores_half_pair_and_empty_values() {
        with_vars(
            vec![
                ("ALIBABA_CLOUD_ROLE_ARN", Some("")),
                ("ALIBABA_CLOUD_ACCESS_KEY_ID", Some("ak-from-alias-env")),
                ("ALIBABA_CLOUD_ACCESS_KEY_SECRET", None),
                ("STORAGE_OSS_ROLE_ARN", None),
                ("STORAGE_OSS_ACCESS_KEY_ID", None),
                ("STORAGE_OSS_ACCESS_KEY_SECRET", None),
                ("CONFIG_FILE", None),
            ],
            || {
                let cfg = Config::load_with_config_file("").unwrap();
                assert_eq!(cfg.storage.oss.oss_role_arn, "");
                assert_eq!(cfg.storage.oss.oss_access_key_id, "");
                assert_eq!(cfg.storage.oss.oss_access_key_secret, "");
            },
        );
    }

    #[test]
    fn test_env_cache_enable_table_bloom_index_cache_compat() {
        with_vars(
            vec![
                ("CACHE_ENABLE_TABLE_BLOOM_INDEX_CACHE", Some("false")),
                ("CONFIG_FILE", None),
            ],
            || {
                let cfg = Config::load_with_config_file("").unwrap();
                assert!(!cfg.cache.enable_table_index_bloom);
            },
        );
    }

    #[test]
    fn test_endpoint_url_policy_round_trips_through_inner() {
        let args = vec![
            "databend-query",
            "--storage-endpoint-url-policy=strict",
            "--storage-endpoint-url-allowed-hosts=s3.us-east-1.amazonaws.com",
            "--storage-endpoint-url-allowed-hosts=*.storage.googleapis.com",
            "--storage-endpoint-url-allowed-cidrs=10.0.0.0/8",
            "--storage-endpoint-url-blocked-hosts=evil.example.com",
            "--storage-endpoint-url-blocked-cidrs=192.168.99.0/24",
        ];
        let cmd = Cmd::parse_from(args);
        let inner: InnerConfig = cmd.config.try_into().expect("must parse");

        let policy = &inner.storage.endpoint_url_policy;
        assert_eq!(
            policy.policy,
            databend_common_storage::EndpointUrlPolicy::Strict
        );
        assert_eq!(policy.allowed_hosts, vec![
            "s3.us-east-1.amazonaws.com",
            "*.storage.googleapis.com"
        ]);
        assert_eq!(policy.allowed_cidrs, vec!["10.0.0.0/8"]);
        assert_eq!(policy.blocked_hosts, vec!["evil.example.com"]);
        assert_eq!(policy.blocked_cidrs, vec!["192.168.99.0/24"]);
        // protected_sockets is runtime-only and must not be set from CLI
        assert!(policy.protected_sockets.is_empty());
    }
}
