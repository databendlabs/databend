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

//! CLI configuration parsing layer for databend-meta.
//!
//! This crate provides the "outer" configuration struct that maps to CLI arguments
//! and config files, then converts to the inner [`databend_meta::configs::MetaServiceConfig`].
//!
//! The separation allows the service library (`databend-meta`) to remain free of
//! CLI-specific dependencies like `clap` and `serfig`.

use std::env;
use std::net::SocketAddr;
use std::sync::LazyLock;

use clap::ArgAction;
use clap::Args;
use clap::Parser;
use databend_common_base::tls::DEFAULT_KEY_EXCHANGE_GROUPS;
use databend_common_base::tls::DEFAULT_MIN_PROTOCOL_VERSION;
use databend_common_base::tls::TlsPolicy;
use databend_common_config::StorageConfig;
use databend_common_storage::StorageConfig as InnerStorageConfig;
use databend_common_tracing::CONFIG_DEFAULT_LOG_LEVEL;
use databend_common_tracing::Config as InnerLogConfig;
use databend_common_tracing::FileConfig as InnerFileLogConfig;
use databend_common_tracing::HistoryConfig as InnerLogHistoryConfig;
use databend_common_tracing::LogFormat;
use databend_common_tracing::OTLPConfig;
use databend_common_tracing::ProfileLogConfig;
use databend_common_tracing::QueryLogConfig;
use databend_common_tracing::StderrConfig as InnerStderrLogConfig;
use databend_common_tracing::StructLogConfig;
use databend_common_tracing::TracingConfig;
use databend_common_version::DATABEND_GIT_SEMVER;
use databend_common_version::VERGEN_BUILD_TIMESTAMP;
use databend_common_version::VERGEN_GIT_SHA;
use databend_common_version::VERGEN_RUSTC_SEMVER;
use databend_meta::Secret;
use databend_meta::configs::AdminAuthConfig as InnerAdminAuthConfig;
use databend_meta::configs::AdminConfig;
use databend_meta::configs::AdminToken as InnerAdminToken;
use databend_meta::configs::GrpcAuthConfig as InnerGrpcAuthConfig;
use databend_meta::configs::GrpcConfig;
use databend_meta::configs::GrpcCredential as InnerGrpcCredential;
use databend_meta::configs::MetaServiceConfig;
use databend_meta::configs::TlsConfig;
use databend_meta::raft_config::MetaStartupError;
use databend_meta::raft_config::config::RaftConfig as InnerRaftConfig;
use databend_meta::raft_config::config::get_default_raft_advertise_host;
use databend_meta::raft_config::data_version::DATA_VERSION;
use databend_meta_ver::MIN_QUERY_VER_FOR_METASRV;
use serde::Deserialize;
use serde::Serialize;
use serfig::collectors::from_file;
use serfig::collectors::from_self;
use serfig::parsers::Toml;

/// Full version string for databend-meta including build info, min client version, and data version
static FULL_VERSION: LazyLock<String> = LazyLock::new(|| {
    let rustc_semver = VERGEN_RUSTC_SEMVER;
    let timestamp = VERGEN_BUILD_TIMESTAMP;

    let first_line = match (rustc_semver, timestamp) {
        (Some(rustc_semver), Some(timestamp)) => {
            format!("{DATABEND_GIT_SEMVER}-{VERGEN_GIT_SHA}(rust-{rustc_semver}-{timestamp})")
        }
        _ => format!("{DATABEND_GIT_SEMVER}-{VERGEN_GIT_SHA}"),
    };

    format!(
        "{}\nmin-compatible-client-version: {}\ndata-version: {:?}",
        first_line, *MIN_QUERY_VER_FOR_METASRV, DATA_VERSION
    )
});

/// Authentication configuration loaded from the meta-server config file.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct GrpcAuthConfig {
    /// Accepted username and password pairs.
    pub credentials: Vec<GrpcCredential>,

    /// Whether to reject a missing or incorrect password.
    pub strict: bool,
}

/// One accepted username and password pair.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct GrpcCredential {
    /// Username sent by the gRPC client.
    pub username: String,

    /// Plaintext password converted to a redacting `Secret` after config merge.
    pub password: String,
}

/// Bearer token authentication of the admin HTTP API, loaded from the
/// meta-server config file.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct AdminAuthConfig {
    /// Accepted tokens, each under the name that logs and metrics show.
    pub tokens: Vec<AdminToken>,

    /// Whether to refuse a request without an accepted token.
    pub strict: bool,
}

/// One accepted admin API token.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct AdminToken {
    /// Shown in logs and metrics in place of the token.
    pub name: String,

    /// Plaintext token converted to a redacting `Secret` after config merge.
    pub token: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, Parser)]
#[clap(about, author, version = &**FULL_VERSION)]
#[serde(default)]
pub struct Config {
    /// Run a command
    ///
    /// Supported commands:
    ///
    /// - `ver`: print version and quit.
    ///
    /// - `show-config`: print effective config and quit.
    #[clap(long, default_value = "")]
    pub cmd: String,

    #[clap(long, short = 'c', default_value = "")]
    pub config_file: String,

    /// Log level <DEBUG|INFO|ERROR>
    #[clap(long = "log-level", default_value = CONFIG_DEFAULT_LOG_LEVEL)]
    pub log_level: String,

    /// Log file dir
    #[clap(long = "log-dir", default_value = "./.databend/logs")]
    pub log_dir: String,

    #[clap(flatten)]
    pub log: LogConfig,

    #[clap(long, default_value = "127.0.0.1:28002")]
    pub admin_api_address: String,

    #[clap(long, default_value = "")]
    pub admin_tls_server_cert: String,

    #[clap(long, default_value = "")]
    pub admin_tls_server_key: String,

    /// Authentication policy for the admin HTTP API.
    ///
    /// Read from the config file only, as `grpc_auth` is, so that a token
    /// never shows up in a process listing.
    #[clap(skip)]
    pub admin_auth: Option<AdminAuthConfig>,

    /// Listening address for public APIs
    ///
    /// This address is only used by meta service to build a listening endpoint.
    #[clap(long, default_value = "127.0.0.1:9191")]
    pub grpc_api_address: String,

    /// Connecting address for public APIs
    ///
    /// This address is published to meta service client to connect to.
    #[clap(long)]
    pub grpc_api_advertise_host: Option<String>,

    /// Certificate for server to identify itself
    #[clap(long, default_value = "")]
    pub grpc_tls_server_cert: String,

    #[clap(long, default_value = "")]
    pub grpc_tls_server_key: String,

    /// Maximum message size for MetaService gRPC communication (in bytes).
    /// Default: 32MB (33554432).
    #[clap(long)]
    pub grpc_api_max_message_size: Option<usize>,

    /// Authentication policy for the gRPC server handshake.
    #[clap(skip)]
    pub grpc_auth: Option<GrpcAuthConfig>,

    /// TLS key exchange groups, in client preference order. On a server this
    /// only limits which groups are accepted.
    ///
    /// Supported: X25519MLKEM768, secp256r1MLKEM768, MLKEM768, MLKEM1024, X25519,
    /// secp256r1 (P-256), secp384r1 (P-384).
    #[clap(long, value_delimiter = ',')]
    pub tls_key_exchange_groups: Option<Vec<String>>,

    /// Minimum TLS protocol version: "1.2" (default) or "1.3".
    #[clap(long)]
    pub tls_min_protocol_version: Option<String>,

    #[clap(flatten)]
    pub raft_config: RaftConfig,
}

// The defaults come from the effective MetaConfig, rather than Rust's empty defaults.
#[allow(clippy::derivable_impls)]
impl Default for Config {
    fn default() -> Self {
        // Keep unset options distinct from explicit overrides equal to the
        // effective defaults: serfig skips values equal to Config::default().
        Self {
            tls_key_exchange_groups: None,
            tls_min_protocol_version: None,
            ..MetaConfig::default().into()
        }
    }
}

/// Full startup configuration for databend-meta.
///
/// This struct combines CLI-specific fields (cmd, config_file, log, admin)
/// with the core service configuration. It's used by the binary entry point,
/// while the inner `MetaServiceConfig` is used by the service library.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct MetaConfig {
    /// Command to run (e.g., "ver", "show-config")
    pub cmd: String,
    /// Path to the config file
    pub config_file: String,
    /// Logging configuration
    pub log: InnerLogConfig,
    pub tls_key_exchange_groups: Vec<String>,
    pub tls_min_protocol_version: String,
    /// Admin HTTP API configuration
    pub admin: AdminConfig,
    /// Core service configuration (grpc + raft)
    pub service: MetaServiceConfig,
}

impl Default for MetaConfig {
    fn default() -> Self {
        Self {
            cmd: "".to_string(),
            config_file: "".to_string(),
            log: InnerLogConfig::default(),
            tls_key_exchange_groups: DEFAULT_KEY_EXCHANGE_GROUPS.map(String::from).into(),
            tls_min_protocol_version: DEFAULT_MIN_PROTOCOL_VERSION.to_string(),
            admin: AdminConfig {
                api_address: "127.0.0.1:28002".to_string(),
                tls: TlsConfig::default(),
                auth: None,
            },
            service: MetaServiceConfig::default(),
        }
    }
}

impl MetaConfig {
    /// Checks the config before the node starts.
    ///
    /// The admin config is checked here, not in `MetaServiceConfig::validate()`,
    /// because an admin token must not equal a gRPC password or a raft secret
    /// of `service`, and only this struct holds both.
    pub fn validate(&self) -> Result<(), MetaStartupError> {
        self.service.validate()?;
        self.admin.validate(&self.service)
    }

    /// Builds the process-wide TLS policy from the effective configuration.
    pub fn tls_policy(&self) -> Result<TlsPolicy, MetaStartupError> {
        TlsPolicy::try_create(
            &self.tls_key_exchange_groups,
            &self.tls_min_protocol_version,
        )
        .map_err(|e| MetaStartupError::InvalidConfig(e.to_string()))
    }
}

fn parse_host_port(addr: &str) -> (String, Option<u16>) {
    match addr.parse::<SocketAddr>() {
        Ok(sa) => (sa.ip().to_string(), Some(sa.port())),
        Err(_) => (addr.to_string(), None),
    }
}

impl From<GrpcCredential> for InnerGrpcCredential {
    fn from(credential: GrpcCredential) -> Self {
        Self {
            username: credential.username,
            password: Secret::new(credential.password),
        }
    }
}

impl From<InnerGrpcCredential> for GrpcCredential {
    fn from(credential: InnerGrpcCredential) -> Self {
        Self {
            username: credential.username,
            password: credential.password.expose().to_string(),
        }
    }
}

impl From<GrpcAuthConfig> for InnerGrpcAuthConfig {
    fn from(config: GrpcAuthConfig) -> Self {
        let credentials = config.credentials.into_iter();
        let credentials = credentials.map(InnerGrpcCredential::from);
        let credentials = credentials.collect();
        Self {
            credentials,
            strict: config.strict,
        }
    }
}

impl From<InnerGrpcAuthConfig> for GrpcAuthConfig {
    fn from(config: InnerGrpcAuthConfig) -> Self {
        let credentials = config.credentials.into_iter();
        let credentials = credentials.map(GrpcCredential::from);
        let credentials = credentials.collect();
        Self {
            credentials,
            strict: config.strict,
        }
    }
}

impl From<AdminToken> for InnerAdminToken {
    fn from(token: AdminToken) -> Self {
        Self {
            name: token.name,
            token: Secret::new(token.token),
        }
    }
}

impl From<InnerAdminToken> for AdminToken {
    fn from(token: InnerAdminToken) -> Self {
        Self {
            name: token.name,
            token: token.token.expose().to_string(),
        }
    }
}

impl From<AdminAuthConfig> for InnerAdminAuthConfig {
    fn from(config: AdminAuthConfig) -> Self {
        let tokens = config.tokens.into_iter();
        let tokens = tokens.map(InnerAdminToken::from);
        Self {
            tokens: tokens.collect(),
            strict: config.strict,
        }
    }
}

impl From<InnerAdminAuthConfig> for AdminAuthConfig {
    fn from(config: InnerAdminAuthConfig) -> Self {
        let tokens = config.tokens.into_iter();
        let tokens = tokens.map(AdminToken::from);
        Self {
            tokens: tokens.collect(),
            strict: config.strict,
        }
    }
}

impl TryFrom<Config> for MetaConfig {
    type Error = String;

    fn try_from(outer: Config) -> Result<Self, Self::Error> {
        let mut log: InnerLogConfig = outer.log.try_into()?;
        if outer.log_level != CONFIG_DEFAULT_LOG_LEVEL {
            log.file.level = outer.log_level.to_string();
        }
        if outer.log_dir != "./.databend/logs" {
            log.file.dir = outer.log_dir.to_string();
        }

        let (listen_host, listen_port) = parse_host_port(&outer.grpc_api_address);
        let grpc_auth = outer.grpc_auth;
        let grpc_auth = grpc_auth.map(Into::into);

        Ok(MetaConfig {
            cmd: outer.cmd,
            config_file: outer.config_file,
            log,
            tls_key_exchange_groups: outer
                .tls_key_exchange_groups
                .unwrap_or_else(|| DEFAULT_KEY_EXCHANGE_GROUPS.map(String::from).into()),
            tls_min_protocol_version: outer
                .tls_min_protocol_version
                .unwrap_or_else(|| DEFAULT_MIN_PROTOCOL_VERSION.to_string()),
            admin: AdminConfig {
                api_address: outer.admin_api_address,
                tls: TlsConfig {
                    cert: outer.admin_tls_server_cert,
                    key: outer.admin_tls_server_key,
                },
                auth: outer.admin_auth.map(Into::into),
            },
            service: MetaServiceConfig {
                grpc: GrpcConfig {
                    listen_host,
                    listen_port,
                    advertise_host: outer.grpc_api_advertise_host,
                    auth: grpc_auth,
                    tls: TlsConfig {
                        cert: outer.grpc_tls_server_cert,
                        key: outer.grpc_tls_server_key,
                    },
                    max_message_size: outer.grpc_api_max_message_size,
                },
                raft_config: outer.raft_config.into(),
            },
        })
    }
}

impl From<MetaConfig> for Config {
    fn from(inner: MetaConfig) -> Self {
        let grpc_api_address = inner
            .service
            .grpc
            .api_address()
            .unwrap_or_else(|| inner.service.grpc.listen_host.clone());
        let grpc_auth = inner.service.grpc.auth;
        let grpc_auth = grpc_auth.map(Into::into);

        Self {
            cmd: inner.cmd,
            config_file: inner.config_file,
            log_level: inner.log.file.level.clone(),
            log_dir: inner.log.file.dir.clone(),
            log: inner.log.into(),
            tls_key_exchange_groups: Some(inner.tls_key_exchange_groups),
            tls_min_protocol_version: Some(inner.tls_min_protocol_version),
            admin_api_address: inner.admin.api_address,
            admin_tls_server_cert: inner.admin.tls.cert,
            admin_tls_server_key: inner.admin.tls.key,
            admin_auth: inner.admin.auth.map(Into::into),
            grpc_api_address,
            grpc_api_advertise_host: inner.service.grpc.advertise_host,
            grpc_auth,
            grpc_tls_server_cert: inner.service.grpc.tls.cert,
            grpc_tls_server_key: inner.service.grpc.tls.key,
            grpc_api_max_message_size: inner.service.grpc.max_message_size,
            raft_config: inner.service.raft_config.into(),
        }
    }
}

impl MetaConfig {
    /// A copy of this config for printing: in the startup log, in
    /// `--cmd show-config` and in `/v1/config`.
    ///
    /// It masks the credentials of the log history storage, which are plain
    /// strings that serialize as they are; the other secrets of the config are
    /// `Secret`s, which mask themselves. The node runs with `self`, never with
    /// this copy.
    pub fn redacted_for_display(&self) -> Self {
        let mut config = self.clone();
        if let Some(params) = &mut config.log.history.storage_params {
            *params = params.redacted_for_display();
        }
        config
    }
}

impl Config {
    /// Loads the config file, then TLS environment variables, then CLI arguments.
    /// Set `with_args` to false to skip parsing the test binary's arguments.
    pub fn load(with_args: bool) -> Result<Self, MetaStartupError> {
        let args = if with_args {
            Self::parse()
        } else {
            Self::default()
        };
        args.merge()
    }

    fn merge(self) -> Result<Self, MetaStartupError> {
        let mut builder: serfig::Builder<Self> = serfig::Builder::default();
        let config_file = if self.config_file.is_empty() {
            env::var("METASRV_CONFIG_FILE").unwrap_or_default()
        } else {
            self.config_file.clone()
        };
        if !config_file.is_empty() {
            builder = builder.collect(from_file(Toml, &config_file));
        }

        let tls_env = |name| match env::var(name) {
            Ok(value) => Ok(Some(value)),
            Err(env::VarError::NotPresent) => Ok(None),
            Err(env::VarError::NotUnicode(_)) => Err(MetaStartupError::InvalidConfig(format!(
                "{name} must contain valid UTF-8"
            ))),
        };
        let env_conf = Self {
            tls_key_exchange_groups: tls_env("METASRV_TLS_KEY_EXCHANGE_GROUPS")?
                .map(|groups| groups.split(',').map(String::from).collect()),
            tls_min_protocol_version: tls_env("METASRV_TLS_MIN_PROTOCOL_VERSION")?,
            ..Self::default()
        };

        builder
            .collect(from_self(env_conf))
            .collect(from_self(self))
            .build()
            .map_err(|e| MetaStartupError::InvalidConfig(e.to_string()))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, Parser)]
#[clap(about, version, author)]
#[serde(default)]
pub struct RaftConfig {
    /// The local listening host for metadata communication.
    /// This config does not need to be stored in raft-store,
    /// only used when metasrv startup and listen to.
    #[clap(long, default_value = "127.0.0.1")]
    pub raft_listen_host: String,

    /// The hostname that other nodes will use to connect this node.
    /// This host should be stored in raft store and be replicated to the raft cluster,
    /// i.e., when calling add_node().
    /// Use `localhost` by default.
    #[clap(long, default_value_t = get_default_raft_advertise_host())]
    pub raft_advertise_host: String,

    /// The listening port for raft communication.
    #[clap(long, default_value = "28004")]
    pub raft_api_port: u16,

    /// The dir to store persisted meta state, including raft logs, state machine etc.
    #[clap(long, default_value = "./.databend/meta")]
    pub raft_dir: String,

    /// The maximum number of log entries for log entries cache. Default value is 1_000_000.
    #[clap(long, default_value = "1000000")]
    pub log_cache_max_items: u64,

    /// The maximum memory in bytes for the log entries cache. Default value is 1G.
    #[clap(long, default_value = "1073741824")]
    pub log_cache_capacity: u64,

    /// Maximum number of records in a chunk of raft-log WAL. Default value is 100_000.
    #[clap(long, default_value = "100000")]
    pub log_wal_chunk_max_records: u64,

    /// Maximum size in bytes for a chunk of raft-log WAL. Default value si 256M
    #[clap(long, default_value = "268435456")]
    pub log_wal_chunk_max_size: u64,

    /// The number of logs since the last snapshot to trigger next snapshot.
    #[clap(long, default_value = "1024")]
    pub snapshot_logs_since_last: u64,

    /// The interval in milliseconds at which a leader send heartbeat message to followers.
    /// Different value of this setting on leader and followers may cause unexpected behavior.
    /// This value `t` also affect the election timeout:
    /// Election timeout is a random between `[t*2, t*3)`,
    /// i.e., a node start to elect in `[t*2, t*3)` without RequestVote from Candidate.
    /// And a follower starts to elect after `[t*5, t*6)` without heartbeat from Leader.
    #[clap(long, default_value = "500")]
    pub heartbeat_interval: u64,

    /// The max time in milliseconds that a leader wait for install-snapshot ack from a follower or non-voter.
    #[clap(long, default_value = "4000")]
    pub install_snapshot_timeout: u64,

    /// The maximum number of applied logs to keep before purging
    #[clap(long, default_value = "1000")]
    pub max_applied_log_to_keep: u64,

    /// The size of chunk for transmitting snapshot. The default is 4MB
    #[clap(long, default_value = "4194304")]
    pub snapshot_chunk_size: u64,

    /// Whether to check keys fed to snapshot are sorted.
    #[clap(long, default_value = "true")]
    pub snapshot_db_debug_check: bool,

    /// The maximum number of keys allowed in a block within a snapshot db.
    ///
    /// A block serves as the caching unit in a snapshot database.
    /// Smaller blocks enable more granular cache control but may increase the index size.
    #[clap(long, default_value = "8000")]
    pub snapshot_db_block_keys: u64,

    /// The total cache size for snapshot blocks in bytes.
    ///
    /// Since rotbl 0.2.10 the block cache is weight-bounded by bytes only
    /// (the underlying `moka::sync::Cache` with a byte-based weigher cannot
    /// enforce an independent item-count bound), so this is the single knob
    /// for snapshot cache sizing. Defaults to 1 GiB.
    #[clap(long, default_value = "1073741824")]
    pub snapshot_db_block_cache_size: u64,

    /// Interval in milliseconds to compact the in memory immutable levels.
    ///
    /// Set to 0 to disable automatic compaction. Default is 1000 ms
    ///
    /// This reduces the writable level and improves read performance.
    #[clap(long)]
    pub compact_immutables_ms: Option<u64>,

    /// Start databend-meta in single node mode.
    /// It initializes a single node cluster, if meta data is not initialized.
    /// If on-disk data is already initialized, this argument has no effect.
    #[clap(long)]
    pub single: bool,

    /// Bring up a databend-meta node and join a cluster.
    ///
    /// It will take effect only when the metadata is not initialized.
    /// If on-disk data is already initialized, this argument has no effect.
    ///
    /// The value is one or more addresses of a node in the cluster, to which this node sends a `join` request.
    #[clap(long)]
    pub join: Vec<String>,

    /// Whether a node is joined the cluster as learner.
    ///
    /// It is only used when `join` is provided.
    ///
    /// A learner does not vote in elections and does not count towards quorum.
    #[clap(long)]
    pub learner: bool,

    /// Do not run databend-meta, but just remove a node from its cluster via the provided endpoints.
    ///
    /// This node will be removed by `id`.
    #[clap(long)]
    pub leave_via: Vec<String>,

    /// The node id to leave from a cluster.
    #[clap(long)]
    pub leave_id: Option<u64>,

    /// The node id. Only used when this server is not initialized,
    ///  e.g. --single for the first time.
    ///  Otherwise, this argument is ignored.
    #[clap(long, default_value = "0")]
    pub id: u64,

    /// The node name. If the user specifies a name, the user-supplied name is used,
    /// if not, the default name is used
    #[clap(long, default_value = "foo_cluster")]
    pub cluster_name: String,

    /// Max timeout(in milliseconds) when waiting a cluster leader.
    #[clap(long, default_value = "180000")]
    pub wait_leader_timeout: u64,

    /// Maximum message size for Raft gRPC communication (in bytes).
    /// Default: 32MB (33554432).
    #[clap(long)]
    pub raft_grpc_max_message_size: Option<usize>,

    /// The secret this node attaches to the raft RPCs it sends.
    ///
    /// Unset sends nothing, which is how a not yet configured node behaves.
    /// Peers that are not strict still accept such a node, so a cluster can
    /// adopt the secret without downtime.
    ///
    /// Held as a plain `String` rather than the inner `Secret`, because
    /// `serfig` merges the config sources by serializing this struct, and
    /// `Secret` serializes to `***` on purpose: it would overwrite the real
    /// value with the redaction. The conversion to `Secret` happens on the way
    /// to `InnerRaftConfig`, which is the only form that outlives loading and
    /// the only one ever logged.
    #[clap(long)]
    pub raft_secret: Option<String>,

    /// The secrets this node accepts on the raft RPCs it receives.
    ///
    /// Accepting more than one is what makes rotation possible without
    /// downtime: add the new secret here on every node first, then move
    /// `raft_secret` over node by node, then drop the old one from here.
    #[clap(long)]
    pub raft_accepted_secrets: Vec<String>,

    /// Whether to reject a received raft RPC carrying no or an unaccepted
    /// secret.
    ///
    /// Must stay off until every node of the cluster sends a secret: turning
    /// it on earlier makes the nodes declare each other unreachable.
    /// Default: false.
    #[clap(long)]
    pub raft_secret_strict: Option<bool>,

    /// Path to the certificate chain presented by the Raft TLS listener.
    #[clap(long)]
    pub raft_tls_server_cert: Option<String>,

    /// Path to the private key for `raft_tls_server_cert`.
    #[clap(long)]
    pub raft_tls_server_key: Option<String>,

    /// Path to the CA used to verify Raft peers.
    #[clap(long)]
    pub raft_tls_client_root_ca_cert: Option<String>,

    /// Name expected in each Raft peer certificate.
    #[clap(long)]
    pub raft_tls_client_domain_name: Option<String>,

    /// Port for the Raft TLS listener. Unset disables the listener.
    #[clap(long)]
    pub raft_tls_port: Option<u16>,
}

// TODO(rotbl): should not be used.
impl Default for RaftConfig {
    fn default() -> Self {
        InnerRaftConfig::default().into()
    }
}

impl From<RaftConfig> for InnerRaftConfig {
    fn from(x: RaftConfig) -> InnerRaftConfig {
        InnerRaftConfig {
            raft_listen_host: x.raft_listen_host,
            raft_advertise_host: x.raft_advertise_host,
            raft_api_port: x.raft_api_port,
            raft_dir: x.raft_dir,

            log_cache_max_items: x.log_cache_max_items,
            log_cache_capacity: x.log_cache_capacity,
            log_wal_chunk_max_records: x.log_wal_chunk_max_records,
            log_wal_chunk_max_size: x.log_wal_chunk_max_size,

            snapshot_logs_since_last: x.snapshot_logs_since_last,
            heartbeat_interval: x.heartbeat_interval,
            install_snapshot_timeout: x.install_snapshot_timeout,
            max_applied_log_to_keep: x.max_applied_log_to_keep,
            snapshot_chunk_size: x.snapshot_chunk_size,

            snapshot_db_debug_check: x.snapshot_db_debug_check,
            snapshot_db_block_keys: x.snapshot_db_block_keys,
            snapshot_db_block_cache_size: x.snapshot_db_block_cache_size,

            compact_immutables_ms: x.compact_immutables_ms,
            single: x.single,
            join: x.join,
            learner: x.learner,
            leave_via: x.leave_via,
            leave_id: x.leave_id,
            id: x.id,
            cluster_name: x.cluster_name,
            wait_leader_timeout: x.wait_leader_timeout,
            raft_grpc_max_message_size: x.raft_grpc_max_message_size,
            raft_secret: x.raft_secret.map(Secret::new),
            raft_accepted_secrets: x
                .raft_accepted_secrets
                .into_iter()
                .map(Secret::new)
                .collect(),
            raft_secret_strict: x.raft_secret_strict,
            raft_tls_server_cert: x.raft_tls_server_cert,
            raft_tls_server_key: x.raft_tls_server_key,
            raft_tls_client_root_ca_cert: x.raft_tls_client_root_ca_cert,
            raft_tls_client_domain_name: x.raft_tls_client_domain_name,
            raft_tls_port: x.raft_tls_port,
        }
    }
}

impl From<InnerRaftConfig> for RaftConfig {
    fn from(inner: InnerRaftConfig) -> Self {
        Self {
            raft_listen_host: inner.raft_listen_host,
            raft_advertise_host: inner.raft_advertise_host,
            raft_api_port: inner.raft_api_port,
            raft_dir: inner.raft_dir,

            log_cache_max_items: inner.log_cache_max_items,
            log_cache_capacity: inner.log_cache_capacity,
            log_wal_chunk_max_records: inner.log_wal_chunk_max_records,
            log_wal_chunk_max_size: inner.log_wal_chunk_max_size,

            snapshot_logs_since_last: inner.snapshot_logs_since_last,
            heartbeat_interval: inner.heartbeat_interval,
            install_snapshot_timeout: inner.install_snapshot_timeout,
            max_applied_log_to_keep: inner.max_applied_log_to_keep,
            snapshot_chunk_size: inner.snapshot_chunk_size,

            snapshot_db_debug_check: inner.snapshot_db_debug_check,
            snapshot_db_block_keys: inner.snapshot_db_block_keys,
            snapshot_db_block_cache_size: inner.snapshot_db_block_cache_size,

            compact_immutables_ms: inner.compact_immutables_ms,
            single: inner.single,
            join: inner.join,
            learner: inner.learner,
            leave_via: inner.leave_via,
            leave_id: inner.leave_id,
            id: inner.id,
            cluster_name: inner.cluster_name,
            wait_leader_timeout: inner.wait_leader_timeout,
            raft_grpc_max_message_size: inner.raft_grpc_max_message_size,
            raft_secret: inner.raft_secret.map(|s| s.expose().to_string()),
            raft_accepted_secrets: inner
                .raft_accepted_secrets
                .iter()
                .map(|s| s.expose().to_string())
                .collect(),
            raft_secret_strict: inner.raft_secret_strict,
            raft_tls_server_cert: inner.raft_tls_server_cert,
            raft_tls_server_key: inner.raft_tls_server_key,
            raft_tls_client_root_ca_cert: inner.raft_tls_client_root_ca_cert,
            raft_tls_client_domain_name: inner.raft_tls_client_domain_name,
            raft_tls_port: inner.raft_tls_port,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct LogConfig {
    #[clap(flatten)]
    pub file: FileLogConfig,

    #[clap(flatten)]
    pub stderr: StderrLogConfig,

    #[clap(flatten)]
    pub storage: StorageLogConfig,
}

impl Default for LogConfig {
    fn default() -> Self {
        InnerLogConfig::default().into()
    }
}

impl TryInto<InnerLogConfig> for LogConfig {
    type Error = String;

    fn try_into(self) -> Result<InnerLogConfig, Self::Error> {
        Ok(InnerLogConfig {
            file: self.file.try_into()?,
            stderr: self.stderr.try_into()?,
            otlp: OTLPConfig::default(),
            query: QueryLogConfig::default(),
            profile: ProfileLogConfig::default(),
            structlog: StructLogConfig::default(),
            tracing: TracingConfig::default(),
            history: self.storage.into(),
        })
    }
}

impl From<InnerLogConfig> for LogConfig {
    fn from(inner: InnerLogConfig) -> Self {
        Self {
            file: inner.file.into(),
            stderr: inner.stderr.into(),
            storage: inner.history.into(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct FileLogConfig {
    #[clap(
        long = "log-file-on", default_value = "true", action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true"
    )]
    #[serde(rename = "on")]
    pub file_on: bool,

    /// Log level <DEBUG|INFO|WARN|ERROR>
    #[clap(long = "log-file-level", default_value = CONFIG_DEFAULT_LOG_LEVEL)]
    #[serde(rename = "level")]
    pub file_level: String,

    /// Log file dir
    #[clap(long = "log-file-dir", default_value = "./.databend/logs")]
    #[serde(rename = "dir")]
    pub file_dir: String,

    /// Log file format
    #[clap(long = "log-file-format", default_value = "json")]
    #[serde(rename = "format")]
    pub file_format: String,

    /// Log file max
    #[clap(long = "log-file-limit", default_value = "48")]
    #[serde(rename = "limit")]
    pub file_limit: usize,

    /// Log file max size, default is 4GB
    #[clap(long = "log-file-max-size", default_value = "4294967296")]
    #[serde(rename = "max_size")]
    pub file_max_size: usize,
}

impl Default for FileLogConfig {
    fn default() -> Self {
        InnerFileLogConfig::default().into()
    }
}

impl TryInto<InnerFileLogConfig> for FileLogConfig {
    type Error = String;

    fn try_into(self) -> Result<InnerFileLogConfig, Self::Error> {
        let format = self
            .file_format
            .parse::<LogFormat>()
            .map_err(|e| format!("Invalid file log format: {}", e))?;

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
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Args)]
#[serde(default)]
pub struct StderrLogConfig {
    #[clap(
        long = "log-stderr-on", default_value = "false", action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true"
    )]
    #[serde(rename = "on")]
    pub stderr_on: bool,

    /// Log level <DEBUG|INFO|WARN|ERROR>
    #[clap(long = "log-stderr-level", default_value = CONFIG_DEFAULT_LOG_LEVEL)]
    #[serde(rename = "level")]
    pub stderr_level: String,

    #[clap(long = "log-stderr-format", default_value = "text")]
    #[serde(rename = "format")]
    pub stderr_format: String,
}

impl Default for StderrLogConfig {
    fn default() -> Self {
        InnerStderrLogConfig::default().into()
    }
}

impl TryInto<InnerStderrLogConfig> for StderrLogConfig {
    type Error = String;

    fn try_into(self) -> Result<InnerStderrLogConfig, Self::Error> {
        let format = self
            .stderr_format
            .parse::<LogFormat>()
            .map_err(|e| format!("Invalid stderr log format: {}", e))?;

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
pub struct StorageLogConfig {
    #[clap(
        long = "log-storage-on", value_name = "VALUE", default_value = "false", action = ArgAction::Set, num_args = 0..=1, require_equals = true, default_missing_value = "true"
    )]
    #[serde(rename = "on")]
    pub log_storage_on: bool,

    /// Specifies the interval in seconds for how often the log is flushed
    #[clap(
        long = "log-storage-interval",
        value_name = "VALUE",
        default_value = "2"
    )]
    #[serde(rename = "interval")]
    pub log_storage_interval: usize,

    /// Specifies the name of the staging area that temporarily holds log data before it is finally copied into the table
    ///
    /// Note:
    /// The default value uses an uuid to avoid conflicts with existing stages
    #[clap(
        long = "log-storage-stage-name",
        value_name = "VALUE",
        default_value = "log_1f93b76af0bd4b1d8e018667865fbc65"
    )]
    #[serde(rename = "stage_name")]
    pub log_storage_stage_name: String,

    /// Log level <DEBUG|INFO|WARN|ERROR>
    #[clap(
        long = "log-storage-level",
        value_name = "VALUE",
        default_value = "INFO"
    )]
    #[serde(rename = "level")]
    pub log_storage_level: String,

    /// Specify store the log into where
    #[clap(skip)]
    #[serde(rename = "params")]
    pub log_storage_params: StorageConfig,
}

impl Default for StorageLogConfig {
    fn default() -> Self {
        StorageLogConfig {
            log_storage_on: false,
            log_storage_interval: 2,
            log_storage_stage_name: "log_1f93b76af0bd4b1d8e018667865fbc65".to_string(),
            log_storage_level: "INFO".to_string(),
            log_storage_params: Default::default(),
        }
    }
}

#[allow(clippy::from_over_into)]
impl Into<InnerLogHistoryConfig> for StorageLogConfig {
    fn into(self) -> InnerLogHistoryConfig {
        // Falling back to default storage params when conversion fails is intentional:
        // log-history storage is optional and a misconfigured value should not prevent
        // the node from starting.
        let storage_params: Option<InnerStorageConfig> =
            Some(self.log_storage_params.try_into().unwrap_or_default());
        InnerLogHistoryConfig {
            on: self.log_storage_on,
            interval: self.log_storage_interval,
            stage_name: self.log_storage_stage_name,
            level: self.log_storage_level,
            storage_params: storage_params.map(|cfg| cfg.params),
            ..Default::default()
        }
    }
}

impl From<InnerLogHistoryConfig> for StorageLogConfig {
    fn from(value: InnerLogHistoryConfig) -> Self {
        let inner_storage_config: Option<InnerStorageConfig> =
            value.storage_params.map(|params| InnerStorageConfig {
                params,
                ..Default::default()
            });
        Self {
            log_storage_on: value.on,
            log_storage_interval: value.interval,
            log_storage_stage_name: value.stage_name,
            log_storage_level: value.level,
            log_storage_params: inner_storage_config.map(Into::into).unwrap_or_default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::fs::File;
    use std::io::Write;

    use clap::Parser;
    use databend_meta::Secret;
    use databend_meta::configs::AdminAuthConfig as InnerAdminAuthConfig;
    use databend_meta::configs::AdminToken as InnerAdminToken;
    use databend_meta::configs::GrpcAuthConfig as InnerGrpcAuthConfig;
    use databend_meta::configs::GrpcCredential as InnerGrpcCredential;
    use databend_meta::raft_config::config::RaftConfig as InnerRaftConfig;
    use tempfile::tempdir;

    use crate::AdminAuthConfig;
    use crate::AdminToken;
    use crate::Config;
    use crate::GrpcAuthConfig;
    use crate::GrpcCredential;
    use crate::MetaConfig;
    use crate::RaftConfig;

    #[test]
    fn test_tls_policy_config_precedence() -> anyhow::Result<()> {
        let dir = tempdir()?;
        let path = dir.path().join("meta.toml");
        fs::write(
            &path,
            "tls_key_exchange_groups = ['MLKEM768']\ntls_min_protocol_version = '1.3'\n",
        )?;

        let path = path.to_str().unwrap();
        let config_file = "METASRV_CONFIG_FILE";
        let groups = "METASRV_TLS_KEY_EXCHANGE_GROUPS";
        let version = "METASRV_TLS_MIN_PROTOCOL_VERSION";
        let load = || MetaConfig::try_from(Config::load(false)?).map_err(anyhow::Error::msg);

        temp_env::with_vars(
            [(config_file, None::<&str>), (groups, None), (version, None)],
            || {
                let config = load()?;
                assert_eq!(config.tls_key_exchange_groups, [
                    "X25519MLKEM768",
                    "X25519",
                    "secp256r1",
                    "secp384r1"
                ]);
                assert_eq!(config.tls_min_protocol_version, "1.2");
                config.tls_policy()?;
                Ok::<_, anyhow::Error>(())
            },
        )?;

        temp_env::with_vars(
            [(config_file, Some(path)), (groups, None), (version, None)],
            || {
                let config = load()?;
                assert_eq!(config.tls_key_exchange_groups, ["MLKEM768"]);
                assert_eq!(config.tls_min_protocol_version, "1.3");
                config.tls_policy()?;
                Ok::<_, anyhow::Error>(())
            },
        )?;

        temp_env::with_vars(
            [
                (config_file, Some(path)),
                (groups, Some("P-256,P-384")),
                (version, Some("1.2")),
            ],
            || {
                let config = load()?;
                assert_eq!(config.tls_key_exchange_groups, ["P-256", "P-384"]);
                assert_eq!(config.tls_min_protocol_version, "1.2");
                config.tls_policy()?;

                let config: MetaConfig = Config::try_parse_from([
                    "databend-meta",
                    "--tls-key-exchange-groups",
                    "X25519MLKEM768,X25519,secp256r1,secp384r1",
                    "--tls-min-protocol-version",
                    "1.3",
                ])?
                .merge()?
                .try_into()
                .map_err(anyhow::Error::msg)?;
                assert_eq!(config.tls_key_exchange_groups, [
                    "X25519MLKEM768",
                    "X25519",
                    "secp256r1",
                    "secp384r1"
                ]);
                assert_eq!(config.tls_min_protocol_version, "1.3");
                config.tls_policy()?;
                Ok::<_, anyhow::Error>(())
            },
        )?;
        Ok(())
    }

    #[test]
    fn test_tls_policy_rejects_invalid_file_settings() -> anyhow::Result<()> {
        let dir = tempdir()?;
        let path = dir.path().join("meta.toml");
        temp_env::with_vars(
            [
                ("METASRV_TLS_KEY_EXCHANGE_GROUPS", None::<&str>),
                ("METASRV_TLS_MIN_PROTOCOL_VERSION", None),
            ],
            || {
                for (settings, expected) in [
                    (
                        "tls_key_exchange_groups = []",
                        "key exchange groups is empty",
                    ),
                    (
                        "tls_key_exchange_groups = ['MLKEM768']",
                        "can be used with TLS 1.2",
                    ),
                    (
                        "tls_min_protocol_version = '1.1'",
                        "invalid TLS minimum protocol version",
                    ),
                ] {
                    fs::write(&path, settings)?;
                    let config: MetaConfig = Config::try_parse_from([
                        "databend-meta",
                        "--config-file",
                        path.to_str().unwrap(),
                    ])?
                    .merge()?
                    .try_into()
                    .map_err(anyhow::Error::msg)?;
                    let error = config.tls_policy().unwrap_err().to_string();
                    assert!(error.contains(expected), "unexpected error: {error}");
                }
                Ok::<_, anyhow::Error>(())
            },
        )?;
        Ok(())
    }

    #[test]
    fn test_load_config() -> anyhow::Result<()> {
        let _ = env_logger::try_init();

        let d = tempdir()?;
        let file_path = d.path().join("foo.toml");
        let mut file = File::create(&file_path)?;
        write!(
            file,
            r#"
log_level = "ERROR"
log_dir = "foo/logs"
metric_api_address = "127.0.0.1:8000"
admin_api_address = "127.0.0.1:9000"
admin_tls_server_cert = "admin tls cert"
admin_tls_server_key = "admin tls key"
grpc_api_address = "127.0.0.1:10000"
grpc_tls_server_cert = "grpc server cert"
grpc_tls_server_key = "grpc server key"

[grpc_auth]
strict = true

[[grpc_auth.credentials]]
username = "meta-current"
password = "current-password"

[[grpc_auth.credentials]]
username = "meta-next"
password = "next-password"

[raft_config]
config_id = "raft config id"
raft_api_host = "127.0.0.1"
raft_listen_host = "127.0.0.1"
raft_api_port = 11000
raft_dir = "raft dir"
no_sync = true
snapshot_logs_since_last = 1000
heartbeat_interval = 2000
install_snapshot_timeout = 3000
wait_leader_timeout = 3000
single = false
join = ["j1", "j2"]
id = 20
sled_tree_prefix = "sled_foo"
cluster_name = "foo_cluster"
raft_tls_server_cert = "raft server cert"
raft_tls_server_key = "raft server key"
raft_tls_client_root_ca_cert = "raft root ca cert"
raft_tls_client_domain_name = "meta.internal"
raft_tls_port = 12000
             "#
        )?;

        temp_env::with_var("METASRV_CONFIG_FILE", Some(file_path.clone()), || {
            let cfg: MetaConfig = Config::load(false)
                .expect("load must success")
                .try_into()
                .expect("conversion must success");
            assert_eq!(cfg.log.file.level, "ERROR");
            assert_eq!(cfg.log.file.dir, "foo/logs");
            assert_eq!(cfg.admin.api_address, "127.0.0.1:9000");
            assert_eq!(cfg.admin.tls.cert, "admin tls cert");
            assert_eq!(cfg.admin.tls.key, "admin tls key");
            assert_eq!(cfg.admin.auth, None, "no [admin_auth] table, no policy");
            assert_eq!(cfg.service.grpc.listen_host, "127.0.0.1");
            assert_eq!(cfg.service.grpc.listen_port, Some(10000));
            let expected_auth = InnerGrpcAuthConfig {
                credentials: vec![
                    InnerGrpcCredential {
                        username: "meta-current".to_string(),
                        password: Secret::new("current-password"),
                    },
                    InnerGrpcCredential {
                        username: "meta-next".to_string(),
                        password: Secret::new("next-password"),
                    },
                ],
                strict: true,
            };
            let actual_auth = cfg.service.grpc.auth.as_ref();
            assert_eq!(actual_auth, Some(&expected_auth));

            let dumped = serde_json::to_string(&cfg).unwrap();
            let contains_current_password = dumped.contains("current-password");
            assert!(!contains_current_password);

            let contains_next_password = dumped.contains("next-password");
            assert!(!contains_next_password);

            let contains_redaction = dumped.contains("***");
            assert!(contains_redaction);
            assert_eq!(cfg.service.grpc.tls.cert, "grpc server cert");
            assert_eq!(cfg.service.grpc.tls.key, "grpc server key");
            assert_eq!(cfg.service.raft_config.raft_listen_host, "127.0.0.1");
            assert_eq!(cfg.service.raft_config.raft_api_port, 11000);
            assert_eq!(cfg.service.raft_config.raft_dir, "raft dir");
            assert_eq!(cfg.service.raft_config.snapshot_logs_since_last, 1000);
            assert_eq!(cfg.service.raft_config.heartbeat_interval, 2000);
            assert_eq!(cfg.service.raft_config.install_snapshot_timeout, 3000);
            assert_eq!(cfg.service.raft_config.wait_leader_timeout, 3000);
            assert!(!cfg.service.raft_config.single);
            assert_eq!(cfg.service.raft_config.join, vec!["j1", "j2"]);
            assert_eq!(cfg.service.raft_config.id, 20);
            assert_eq!(cfg.service.raft_config.cluster_name, "foo_cluster");
            let raft_config = &cfg.service.raft_config;
            let server_cert = raft_config.raft_tls_server_cert.as_deref();
            assert_eq!(server_cert, Some("raft server cert"));
            let server_key = raft_config.raft_tls_server_key.as_deref();
            assert_eq!(server_key, Some("raft server key"));
            let root_ca = raft_config.raft_tls_client_root_ca_cert.as_deref();
            assert_eq!(root_ca, Some("raft root ca cert"));
            let domain_name = raft_config.raft_tls_client_domain_name.as_deref();
            assert_eq!(domain_name, Some("meta.internal"));
            let tls_port = raft_config.raft_tls_port;
            assert_eq!(tls_port, Some(12000));

            let expected_raft_config = raft_config.clone();
            let outer = Config::from(cfg);
            let expected_auth = GrpcAuthConfig {
                credentials: vec![
                    GrpcCredential {
                        username: "meta-current".to_string(),
                        password: "current-password".to_string(),
                    },
                    GrpcCredential {
                        username: "meta-next".to_string(),
                        password: "next-password".to_string(),
                    },
                ],
                strict: true,
            };
            assert_eq!(outer.grpc_auth, Some(expected_auth));
            let actual_raft_config: InnerRaftConfig = outer.raft_config.into();
            assert_eq!(actual_raft_config, expected_raft_config);
        });

        Ok(())
    }

    /// The config file is mid-rotation: the node still sends the old secret
    /// while already accepting both.
    #[test]
    fn test_load_raft_secret_from_file() -> anyhow::Result<()> {
        let d = tempdir()?;
        let file_path = d.path().join("secret.toml");
        let mut file = File::create(&file_path)?;
        write!(
            file,
            r#"
[raft_config]
raft_secret = "old-secret"
raft_accepted_secrets = ["old-secret", "new-secret"]
raft_secret_strict = true
             "#
        )?;

        temp_env::with_var("METASRV_CONFIG_FILE", Some(file_path.clone()), || {
            let cfg: MetaConfig = Config::load(false)
                .expect("load must success")
                .try_into()
                .expect("conversion must success");

            let raft = &cfg.service.raft_config;
            assert_eq!(
                raft.raft_secret.as_ref().map(|s| s.expose()),
                Some("old-secret")
            );
            assert_eq!(
                raft.raft_accepted_secrets
                    .iter()
                    .map(|s| s.expose())
                    .collect::<Vec<_>>(),
                vec!["old-secret", "new-secret"],
                "a rotation keeps both the old and the new secret accepted"
            );
            assert_eq!(raft.raft_secret_strict, Some(true));
        });

        Ok(())
    }

    /// The startup log, `--cmd show-config` and `/v1/config` print
    /// `MetaConfig::redacted_for_display()`, in which the credentials of the
    /// log history storage are masked. The config the node runs with keeps
    /// them, and a plain dump of it shows them, which is why it must not be
    /// what gets printed.
    #[test]
    fn test_redacted_for_display_masks_the_log_history_credentials() -> anyhow::Result<()> {
        const KEY_ID: &str = "AKIDTESTLOGHISTORY0001";
        const KEY_SECRET: &str = "log-history-test-secret-0123456789";

        let d = tempdir()?;
        let file_path = d.path().join("log-history.toml");
        let mut file = File::create(&file_path)?;
        write!(
            file,
            r#"
[log.storage]
on = true

[log.storage.params]
type = "s3"

[log.storage.params.s3]
bucket = "meta-logs"
endpoint_url = "https://s3.example.com"
access_key_id = "{KEY_ID}"
secret_access_key = "{KEY_SECRET}"
             "#
        )?;

        temp_env::with_var("METASRV_CONFIG_FILE", Some(file_path.clone()), || {
            let cfg: MetaConfig = Config::load(false)
                .expect("load must success")
                .try_into()
                .expect("conversion must success");

            let plain = serde_json::to_string(&cfg).unwrap();
            assert!(plain.contains(KEY_SECRET), "the node keeps the credentials");

            let redacted = cfg.redacted_for_display();
            let dumps = [
                serde_json::to_string_pretty(&redacted).unwrap(),
                format!("{:?}", redacted),
            ];
            for dumped in dumps {
                assert!(!dumped.contains(KEY_ID), "key id leaked: {dumped}");
                assert!(!dumped.contains(KEY_SECRET), "secret leaked: {dumped}");
            }
        });

        Ok(())
    }

    /// `Secret` redacts itself, so a config dump must not contain the value.
    /// Both places that log the config serialize `MetaConfig`, not the CLI
    /// `Config`, which is why the CLI layer may hold a plain `String`.
    #[test]
    fn test_logged_config_redacts_the_raft_secret() -> anyhow::Result<()> {
        let cli = Config {
            raft_config: RaftConfig {
                raft_secret: Some("hunter2".to_string()),
                raft_accepted_secrets: vec!["hunter2".to_string()],
                ..Default::default()
            },
            ..Default::default()
        };

        // The CLI struct itself does leak, which is the whole reason it must
        // not be the one that gets logged, and the reason `serfig` can merge
        // it faithfully.
        assert!(serde_json::to_string(&cli)?.contains("hunter2"));

        let inner: MetaConfig = cli.try_into().expect("conversion must success");
        let dumped = serde_json::to_string(&inner)?;

        assert!(
            !dumped.contains("hunter2"),
            "the secret must not reach a config dump: {}",
            dumped
        );
        assert!(dumped.contains("***"), "and it must be visibly redacted");

        Ok(())
    }

    const ROLLOUT_TOKEN: &str = "rollout-0123456789abcdef0123456789abcdef";
    const MONITORING_TOKEN: &str = "monitoring-0123456789abcdef0123456789ab";

    /// `[admin_auth]` reaches `AdminConfig::auth` with each token held as a
    /// redacting `Secret`, and converts back to the same table.
    #[test]
    fn test_load_admin_auth_from_file() -> anyhow::Result<()> {
        let d = tempdir()?;
        let file_path = d.path().join("admin-auth.toml");
        let mut file = File::create(&file_path)?;
        write!(
            file,
            r#"
[admin_auth]
strict = true

[[admin_auth.tokens]]
name = "rollout"
token = "{ROLLOUT_TOKEN}"

[[admin_auth.tokens]]
name = "monitoring"
token = "{MONITORING_TOKEN}"
             "#
        )?;

        temp_env::with_var("METASRV_CONFIG_FILE", Some(file_path.clone()), || {
            let cfg: MetaConfig = Config::load(false)
                .expect("load must success")
                .try_into()
                .expect("conversion must success");

            let expected = InnerAdminAuthConfig {
                tokens: vec![
                    InnerAdminToken {
                        name: "rollout".to_string(),
                        token: Secret::new(ROLLOUT_TOKEN),
                    },
                    InnerAdminToken {
                        name: "monitoring".to_string(),
                        token: Secret::new(MONITORING_TOKEN),
                    },
                ],
                strict: true,
            };
            assert_eq!(cfg.admin.auth.as_ref(), Some(&expected));
            cfg.validate().expect("the policy is valid");

            // The startup log and `--cmd show-config` print the config with
            // `serde_json`, `/v1/config` with `Debug`.
            let dumps = [serde_json::to_string(&cfg).unwrap(), format!("{:?}", cfg)];
            for dumped in dumps {
                assert!(!dumped.contains(ROLLOUT_TOKEN), "token leaked: {dumped}");
                assert!(!dumped.contains(MONITORING_TOKEN), "token leaked: {dumped}");
                assert!(dumped.contains("***"), "and it must be visibly redacted");
            }

            let outer = Config::from(cfg);
            let expected = AdminAuthConfig {
                tokens: vec![
                    AdminToken {
                        name: "rollout".to_string(),
                        token: ROLLOUT_TOKEN.to_string(),
                    },
                    AdminToken {
                        name: "monitoring".to_string(),
                        token: MONITORING_TOKEN.to_string(),
                    },
                ],
                strict: true,
            };
            assert_eq!(outer.admin_auth, Some(expected));
        });

        Ok(())
    }

    /// `MetaConfig::validate()` checks the admin policy as well as the service
    /// config, and checks it against the service config's gRPC passwords:
    /// `MetaServiceConfig::validate()` alone cannot, as it does not see the
    /// admin config.
    #[test]
    fn test_validate_checks_the_admin_auth() -> anyhow::Result<()> {
        let config = |admin_token: &str, grpc_password: &str| -> MetaConfig {
            let cli = Config {
                admin_auth: Some(AdminAuthConfig {
                    tokens: vec![AdminToken {
                        name: "ops".to_string(),
                        token: admin_token.to_string(),
                    }],
                    strict: true,
                }),
                grpc_auth: Some(GrpcAuthConfig {
                    credentials: vec![GrpcCredential {
                        username: "query".to_string(),
                        password: grpc_password.to_string(),
                    }],
                    strict: true,
                }),
                ..Default::default()
            };
            cli.try_into().expect("conversion must success")
        };

        config(ROLLOUT_TOKEN, MONITORING_TOKEN).validate()?;

        let err = config("too-short", MONITORING_TOKEN)
            .validate()
            .unwrap_err();
        assert!(err.to_string().contains("at least 32 characters"), "{err}");

        let reused = config(ROLLOUT_TOKEN, ROLLOUT_TOKEN);
        reused.service.validate()?;
        let err = reused.validate().unwrap_err();
        assert!(err.to_string().contains("also a gRPC password"), "{err}");

        Ok(())
    }
}
