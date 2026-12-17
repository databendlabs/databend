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
use std::fmt::Debug;
use std::fmt::Display;
use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;

use databend_common_base::base::GlobalInstance;
use databend_common_base::runtime::ThreadTracker;
use databend_common_exception::ErrorCode;
use databend_common_meta_app::principal::SENSITIVE_SYSTEM_RESOURCE;
use databend_common_meta_app::principal::StageInfo;
use databend_common_meta_app::principal::StageType;
use databend_common_meta_app::storage::StorageParams;
use log::LevelFilter;
use serde::Deserialize;
use serde::Serialize;
use tokio::sync::RwLock;

use crate::auth::RefreshableToken;
use crate::auth::TokenFile;

/// Config for storage backend.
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
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageConfig {
    pub num_cpus: u64,
    pub allow_insecure: bool,
    /// Runtime policy used to validate user-controlled external storage
    /// endpoints before query nodes connect to them.
    pub endpoint_url_policy: EndpointUrlPolicyConfig,
    pub params: StorageParams,
    /// Global switches that affect the ambient credential chain behavior.
    ///
    /// Notes:
    /// - These are runtime-only controls and are not persisted in meta.
    /// - They apply to all storage operators created in this process.
    pub disable_config_load: bool,
    pub disable_instance_profile: bool,
    /// Controls whether stage paths containing parent directory components
    /// (`../`) are allowed.
    pub stage_path_traversal_policy: StagePathTraversalPolicy,
}

/// Policy controlling stage paths that contain parent directory traversal
/// components (`../`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StagePathTraversalPolicy {
    /// Reject traversal paths for both read and write operations.
    #[default]
    Disable,
    /// Allow traversal paths for both read and write operations.
    Enable,
    /// Existing traversal paths can be read but new ones cannot be written.
    ReadOnly,
}

impl StagePathTraversalPolicy {
    pub fn allows_read(self) -> bool {
        matches!(
            self,
            StagePathTraversalPolicy::Enable | StagePathTraversalPolicy::ReadOnly
        )
    }

    pub fn allows_write(self) -> bool {
        matches!(self, StagePathTraversalPolicy::Enable)
    }
}

impl FromStr for StagePathTraversalPolicy {
    type Err = ErrorCode;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "disable" => Ok(StagePathTraversalPolicy::Disable),
            "enable" => Ok(StagePathTraversalPolicy::Enable),
            "readonly" => Ok(StagePathTraversalPolicy::ReadOnly),
            _ => Err(ErrorCode::InvalidConfig(format!(
                "invalid stage_path_traversal_policy: {:?}, valid values are: disable, enable, readonly",
                s
            ))),
        }
    }
}

impl Display for StagePathTraversalPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StagePathTraversalPolicy::Disable => write!(f, "disable"),
            StagePathTraversalPolicy::Enable => write!(f, "enable"),
            StagePathTraversalPolicy::ReadOnly => write!(f, "readonly"),
        }
    }
}

/// Endpoint target validation mode for external storage URLs.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum EndpointUrlPolicy {
    /// Keep backward compatibility: allow endpoints unless they match an
    /// explicit blocklist or protected internal socket.
    #[default]
    Permissive,
    /// Reject high-risk targets such as loopback, private, link-local,
    /// multicast, unspecified and metadata addresses unless explicitly allowed.
    Strict,
    /// Reject all endpoints unless they match the configured allowlist
    /// (`allowed_hosts` or `allowed_cidrs`). This is the most restrictive
    /// mode: even public addresses are denied by default.
    Allowlist,
}

/// Process-wide `storage.allow_insecure`, for code paths that cannot reach the
/// query config, such as opening an operator for a stored stage.
#[derive(Clone, Copy, Debug)]
struct StorageAllowInsecure(bool);

pub struct StorageSecurityRegistry;

impl StorageSecurityRegistry {
    pub fn init(allow_insecure: bool) {
        GlobalInstance::set(StorageAllowInsecure(allow_insecure));
    }

    /// Whether insecure storage is allowed on this node. Defaults to `true`
    /// when the registry is not initialized, e.g. in unit tests.
    pub fn allow_insecure() -> bool {
        GlobalInstance::try_get::<StorageAllowInsecure>().is_none_or(|v| v.0)
    }
}

/// Whether the current thread runs the node's own history log queries.
///
/// Storage trust is decided by comparing the resolved storage params with
/// `log.history.storage`, see [`HistoryLogStorage`].
pub fn is_history_log_context() -> bool {
    ThreadTracker::capture_log_settings().is_some_and(|settings| settings.level == LevelFilter::Off)
}

/// The node's history log stage and tables on external storage, as resolved
/// from `log.history.storage`.
///
/// Their storage comes from server config, so history log queries on them may
/// use insecure storage and the ambient credential chain, and reads of the
/// tables skip the endpoint egress policy. Stages and tables are looked up by
/// name in meta, so this only holds while the stored storage params still
/// match the configured storage.
#[derive(Clone, Default)]
pub struct HistoryLogStorage {
    expected: Arc<parking_lot::RwLock<HistoryLogObjects>>,
}

#[derive(Default)]
struct HistoryLogObjects {
    stage: Option<(String, StorageParams)>,
    tables: HashMap<String, StorageParams>,
}

impl HistoryLogStorage {
    pub fn init() -> HistoryLogStorage {
        let storage = HistoryLogStorage::default();
        GlobalInstance::set(storage.clone());
        storage
    }

    pub fn set_stage(&self, stage_name: String, storage: StorageParams) {
        self.expected.write().stage = Some((stage_name, storage));
    }

    pub fn set_tables(&self, tables: HashMap<String, StorageParams>) {
        self.expected.write().tables = tables;
    }

    pub fn matches_stage(&self, stage: &StageInfo) -> bool {
        self.expected
            .read()
            .stage
            .as_ref()
            .is_some_and(|(name, storage)| {
                stage.stage_type == StageType::External
                    && stage.stage_name == *name
                    && history_log_storage_matches(&stage.stage_params.storage, storage)
            })
    }

    pub fn matches_table(&self, db_name: &str, table_name: &str, storage: &StorageParams) -> bool {
        db_name.eq_ignore_ascii_case(SENSITIVE_SYSTEM_RESOURCE)
            && self
                .table(table_name)
                .is_some_and(|expected| history_log_storage_matches(storage, &expected))
    }

    /// The storage params expected for `table_name`, if it is a history log
    /// table and `log.history.storage` has been resolved.
    pub fn table(&self, table_name: &str) -> Option<StorageParams> {
        self.expected.read().tables.get(table_name).cloned()
    }

    fn matches_location(&self, location: &StorageParams) -> bool {
        let expected = self.expected.read();
        expected
            .stage
            .iter()
            .map(|(_, storage)| storage)
            .chain(expected.tables.values())
            .any(|storage| history_log_storage_matches(location, storage))
    }
}

fn history_log_storage() -> Option<HistoryLogStorage> {
    GlobalInstance::try_get::<HistoryLogStorage>()
}

/// Whether a history log query is using the node's own history log stage.
pub fn is_history_log_stage(stage: &StageInfo) -> bool {
    is_history_log_context() && history_log_storage().is_some_and(|s| s.matches_stage(stage))
}

/// Whether a table is one of the node's history log tables on the configured
/// external storage.
pub fn is_history_log_table(db_name: &str, table_name: &str, storage: &StorageParams) -> bool {
    history_log_storage().is_some_and(|s| s.matches_table(db_name, table_name, storage))
}

/// Whether a history log query resolved a location of the node's history log
/// stage or tables, e.g. in the CREATE STAGE and CREATE TABLE statements built
/// from `log.history.storage`.
///
/// `location` is checked before region detection, see
/// [`history_log_storage_matches`].
pub fn is_history_log_location(location: &StorageParams) -> bool {
    is_history_log_context() && history_log_storage().is_some_and(|s| s.matches_location(location))
}

/// Whether `actual` storage params are on the history log storage `expected`.
///
/// The credential chain flags are runtime-only and ignored. The S3 region is
/// detected from the bucket when not configured, and the detection may fail or
/// not have run yet (e.g. for a location before it is resolved), so an empty
/// region on either side matches any region. Everything else, including the
/// bucket, endpoint, root and credentials, must be equal.
pub fn history_log_storage_matches(actual: &StorageParams, expected: &StorageParams) -> bool {
    let ignore_region = matches!(
        (actual, expected),
        (StorageParams::S3(a), StorageParams::S3(e)) if a.region.is_empty() || e.region.is_empty()
    );
    let normalize = |params: &StorageParams| {
        let mut params = params.clone();
        match &mut params {
            StorageParams::S3(cfg) => {
                cfg.disable_credential_loader = false;
                cfg.allow_credential_chain = None;
                if ignore_region {
                    cfg.region.clear();
                }
            }
            StorageParams::Gcs(cfg) => cfg.allow_credential_chain = None,
            StorageParams::Azblob(cfg) => cfg.allow_credential_chain = None,
            _ => {}
        }
        params
    };
    normalize(actual) == normalize(expected)
}

/// Rejects insecure storage (e.g. `fs://`, plain `http://`) unless allowed.
pub fn ensure_secure_storage_params(
    params: &StorageParams,
    allow_insecure: bool,
) -> databend_common_exception::Result<()> {
    if params.is_secure() || allow_insecure {
        return Ok(());
    }
    Err(ErrorCode::StorageInsecure(format!(
        "insecure storage {} is not allowed, set storage.allow_insecure to enable it",
        params.storage_type()
    )))
}

/// Runtime egress policy for external storage endpoint URLs.
///
/// This config is process-local and is applied by query nodes before creating
/// storage clients and before sending storage HTTP requests. It is intentionally
/// separate from `allow_insecure`, which only controls whether non-HTTPS storage
/// endpoints are allowed.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EndpointUrlPolicyConfig {
    /// Validation mode. `Permissive` preserves compatibility, while `Strict`
    /// rejects high-risk resolved targets by default.
    pub policy: EndpointUrlPolicy,
    /// Hostnames that are allowed even when their resolved IPs are normally
    /// rejected by strict mode. Supports exact hosts and subdomain-only
    /// wildcard patterns such as `*.example.com`.
    pub allowed_hosts: Vec<String>,
    /// IP ranges that are allowed even when they are normally rejected by
    /// strict mode. Entries may be IP addresses or CIDR blocks.
    pub allowed_cidrs: Vec<String>,
    /// Hostnames that are always rejected. Supports exact hosts and
    /// subdomain-only wildcard patterns such as `*.example.com`.
    pub blocked_hosts: Vec<String>,
    /// IP ranges that are always rejected. Entries may be IP addresses or CIDR
    /// blocks.
    pub blocked_cidrs: Vec<String>,
    /// Internal service sockets that storage endpoints must never access.
    ///
    /// Query initializes this from configured databend-meta endpoints. Wildcard
    /// binds such as `0.0.0.0:9191` and `[::]:9191` protect local and private
    /// IPs (those matched by `builtin_blocked_ip_reason`) on the same port.
    /// Public IPs bound on those ports are not covered. IPv6 socket addresses
    /// must be bracketed.
    ///
    /// This field is runtime-only: it is populated at process init from meta
    /// endpoint config and is not persisted or round-tripped through
    /// serialization.
    pub protected_sockets: Vec<String>,
}

/// Runtime trust scope for storage endpoint URL egress checks.
///
/// This is intentionally not persisted in `StorageParams`: the same storage
/// config can be trusted when it comes from server config, and external when it
/// comes from user SQL.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum EndpointPolicyScope {
    /// Server-controlled storage configuration. Endpoint egress policy is not
    /// applied.
    #[default]
    Trusted,
    /// User-controlled external storage configuration. Endpoint egress policy
    /// is applied before requests are sent.
    External,
}

/// Runtime-only switches for ambient credential chain behavior.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CredentialChainConfig {
    pub disable_config_load: bool,
    pub disable_instance_profile: bool,
}

impl CredentialChainConfig {
    pub fn init(cfg: CredentialChainConfig) -> databend_common_exception::Result<()> {
        GlobalInstance::set(cfg);
        Ok(())
    }

    pub fn try_get() -> Option<CredentialChainConfig> {
        GlobalInstance::try_get()
    }
}

// TODO: This config should be moved out of common-storage crate.
#[derive(Clone)]
pub struct ShareTableConfig {
    pub share_endpoint_address: Option<String>,
    pub share_endpoint_token: RefreshableToken,
}

impl ShareTableConfig {
    pub fn init(
        share_endpoint_address: &str,
        token_file: &str,
        default_token: String,
    ) -> databend_common_exception::Result<()> {
        GlobalInstance::set(Self::try_create(
            share_endpoint_address,
            token_file,
            default_token,
        )?);

        Ok(())
    }

    pub fn try_create(
        share_endpoint_address: &str,
        token_file: &str,
        default_token: String,
    ) -> databend_common_exception::Result<ShareTableConfig> {
        let share_endpoint_address = if share_endpoint_address.is_empty() {
            None
        } else {
            Some(share_endpoint_address.to_owned())
        };
        let share_endpoint_token = if token_file.is_empty() {
            RefreshableToken::Direct(default_token)
        } else {
            let s = String::from(token_file);
            let f = TokenFile::new(Path::new(&s))?;
            RefreshableToken::File(Arc::new(RwLock::new(f)))
        };
        Ok(ShareTableConfig {
            share_endpoint_address,
            share_endpoint_token,
        })
    }

    pub fn share_endpoint_address() -> Option<String> {
        ShareTableConfig::instance().share_endpoint_address
    }

    pub fn share_endpoint_token() -> RefreshableToken {
        ShareTableConfig::instance().share_endpoint_token
    }

    pub fn instance() -> ShareTableConfig {
        GlobalInstance::get()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use databend_common_meta_app::storage::StorageParams;
    use databend_common_meta_app::storage::StorageS3Config;

    use super::HistoryLogStorage;
    use super::history_log_storage_matches;

    fn s3(bucket: &str, root: &str, region: &str) -> StorageParams {
        StorageParams::S3(StorageS3Config {
            endpoint_url: "https://s3.amazonaws.com".to_string(),
            region: region.to_string(),
            bucket: bucket.to_string(),
            root: root.to_string(),
            ..Default::default()
        })
    }

    #[test]
    fn test_history_log_tables_match_configured_storage() {
        let tables = HistoryLogStorage::default();
        let stored = s3("history", "/logs/log_history/", "us-east-1");
        assert!(!tables.matches_table("system_history", "log_history", &stored));

        let mut expected = stored.clone();
        if let StorageParams::S3(cfg) = &mut expected {
            // The credential chain flag is not persisted in meta.
            cfg.allow_credential_chain = Some(true);
        }
        tables.set_tables(HashMap::from([("log_history".to_string(), expected)]));
        for db in ["system_history", "SYSTEM_HISTORY"] {
            assert!(tables.matches_table(db, "log_history", &stored), "{db}");
        }
        for (db, table) in [
            ("system_history_backup", "log_history"),
            ("system_history", "query_history"),
        ] {
            assert!(!tables.matches_table(db, table, &stored), "{db}.{table}");
        }
    }

    #[test]
    fn test_history_log_storage_matches_ignores_undetected_region() {
        let expected = s3("history", "/logs/", "us-west-2");
        for actual in [
            s3("history", "/logs/", "us-west-2"),
            s3("history", "/logs/", ""),
        ] {
            assert!(
                history_log_storage_matches(&actual, &expected),
                "{actual:?}"
            );
            assert!(
                history_log_storage_matches(&expected, &actual),
                "{actual:?}"
            );
        }

        // Only an empty region is relaxed.
        let mut other_key = s3("history", "/logs/", "");
        if let StorageParams::S3(cfg) = &mut other_key {
            cfg.access_key_id = "other".to_string();
        }
        for actual in [
            s3("history", "/logs/", "us-east-1"),
            other_key,
            s3("other", "/logs/", ""),
            s3("history", "/other/", ""),
            StorageParams::Memory,
        ] {
            assert!(
                !history_log_storage_matches(&actual, &expected),
                "{actual:?}"
            );
        }
    }
}
