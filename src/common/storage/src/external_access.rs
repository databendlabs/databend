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

//! Deployment-level policy for user-controlled external storage.
//!
//! External storage is any storage a user names in SQL: stages, URI
//! locations, connections and tables with an external location. Storage from
//! server config (the data storage, spill and history log storage) is not
//! external. The policy comes from the `[storage]` config of the node, so it
//! cannot be changed through SQL:
//!
//! - `allow_insecure` rejects storage without TLS, e.g. `http://`.
//! - `allowed_external_schemes` rejects storage whose URI scheme is not listed,
//!   both when a location is resolved and when a stored stage or table is
//!   opened.
//! - `inline_location_roles` limits URI locations written in SQL to sessions
//!   with one of the listed roles. Others can only use the stages granted to
//!   them.
//!
//! A storage must pass every check that applies to it.

use std::collections::BTreeSet;

use databend_common_base::base::GlobalInstance;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::storage::StorageParams;

use crate::StorageConfig;

/// URI schemes accepted by `storage.allowed_external_schemes`.
const EXTERNAL_STORAGE_SCHEMES: [&str; 14] = [
    "azblob", "cos", "fs", "ftp", "gcs", "hdfs", "hf", "http", "https", "ipfs", "obs", "oss", "s3",
    "webhdfs",
];

/// The URI scheme a user writes for the storage, e.g. `https` for
/// `'https://...'` and `hf` for Hugging Face.
fn external_storage_scheme(params: &StorageParams) -> &'static str {
    match params {
        StorageParams::Http(cfg) if cfg.endpoint_url.starts_with("https://") => "https",
        StorageParams::Huggingface(_) => "hf",
        params => params.storage_type(),
    }
}

/// The scheme of `storage.allowed_external_schemes` for a location scheme of
/// an external catalog, e.g. `gcs` for Iceberg's `gs` and `azblob` for
/// `abfss`.
fn catalog_location_scheme(scheme: &str) -> String {
    let scheme = scheme.to_ascii_lowercase();
    match scheme.as_str() {
        "s3a" | "s3n" => "s3".to_string(),
        "gs" => "gcs".to_string(),
        "abfs" | "abfss" | "wasb" | "wasbs" | "az" => "azblob".to_string(),
        "file" => "fs".to_string(),
        _ => scheme,
    }
}

/// Validates `storage.allowed_external_schemes`, returning the lowercase
/// schemes sorted and deduplicated.
pub fn normalize_external_schemes(schemes: &[String]) -> Result<Vec<String>> {
    let mut normalized = BTreeSet::new();
    for scheme in schemes {
        let scheme = scheme.trim().to_ascii_lowercase();
        if !EXTERNAL_STORAGE_SCHEMES.contains(&scheme.as_str()) {
            return Err(ErrorCode::InvalidConfig(format!(
                "invalid storage.allowed_external_schemes entry {scheme:?}, valid values are: {}",
                EXTERNAL_STORAGE_SCHEMES.join(", ")
            )));
        }
        normalized.insert(scheme);
    }
    Ok(normalized.into_iter().collect())
}

/// Rejects insecure storage (e.g. plain `http://`) unless allowed.
pub fn ensure_secure_storage_params(params: &StorageParams, allow_insecure: bool) -> Result<()> {
    if params.is_secure() || allow_insecure {
        return Ok(());
    }
    Err(ErrorCode::StorageInsecure(format!(
        "insecure storage {} is not allowed, set storage.allow_insecure to enable it",
        params.storage_type()
    )))
}

#[derive(Clone, Debug, Default)]
struct ExternalStoragePolicy {
    allow_insecure: bool,
    allowed_schemes: Option<Vec<String>>,
    inline_location_roles: Option<Vec<String>>,
}

/// Process-wide external storage policy, for code paths that cannot reach the
/// query config, such as opening an operator for a stored stage.
///
/// Before initialization, insecure storage is rejected and the other checks
/// allow everything.
pub struct StorageSecurityRegistry;

impl StorageSecurityRegistry {
    pub fn init(config: &StorageConfig) {
        GlobalInstance::set(ExternalStoragePolicy {
            allow_insecure: config.allow_insecure,
            allowed_schemes: config.allowed_external_schemes.clone(),
            inline_location_roles: config.inline_location_roles.clone(),
        });
    }

    fn policy() -> Option<ExternalStoragePolicy> {
        GlobalInstance::try_get::<ExternalStoragePolicy>()
    }

    /// Insecure storage requires an explicit opt-in, even before initialization.
    pub fn allow_insecure() -> bool {
        Self::policy().is_some_and(|v| v.allow_insecure)
    }

    /// Roles allowed to use URI locations, `None` if not restricted.
    pub fn inline_location_roles() -> Option<Vec<String>> {
        Self::policy().and_then(|v| v.inline_location_roles)
    }

    /// Rejects external storage whose scheme is not in
    /// `storage.allowed_external_schemes`.
    pub fn ensure_scheme_allowed(params: &StorageParams) -> Result<()> {
        let Some(allowed) = Self::policy().and_then(|v| v.allowed_schemes) else {
            return Ok(());
        };
        ensure_scheme_in(external_storage_scheme(params), &allowed)
    }

    /// [`Self::ensure_scheme_allowed`] for the location scheme of an external
    /// catalog warehouse or table, such as `s3a` or `abfss`.
    pub fn ensure_catalog_scheme_allowed(scheme: &str) -> Result<()> {
        let Some(allowed) = Self::policy().and_then(|v| v.allowed_schemes) else {
            return Ok(());
        };
        ensure_scheme_in(&catalog_location_scheme(scheme), &allowed)
    }
}

fn ensure_scheme_in(scheme: &str, allowed: &[String]) -> Result<()> {
    if allowed.iter().any(|v| v == scheme) {
        return Ok(());
    }
    Err(ErrorCode::StorageUnsupported(format!(
        "external storage {scheme} is not allowed, storage.allowed_external_schemes is [{}]",
        allowed.join(", ")
    )))
}

#[cfg(test)]
mod tests {
    use databend_common_exception::ErrorCode;
    use databend_common_meta_app::storage::StorageHttpConfig;
    use databend_common_meta_app::storage::StorageHuggingfaceConfig;
    use databend_common_meta_app::storage::StorageParams;
    use databend_common_meta_app::storage::StorageS3Config;

    use super::catalog_location_scheme;
    use super::ensure_scheme_in;
    use super::external_storage_scheme;
    use super::normalize_external_schemes;

    fn http(endpoint_url: &str) -> StorageParams {
        StorageParams::Http(StorageHttpConfig {
            endpoint_url: endpoint_url.to_string(),
            paths: vec![],
            network_config: None,
        })
    }

    #[test]
    fn test_external_storage_scheme() {
        assert_eq!(
            external_storage_scheme(&StorageParams::S3(StorageS3Config::default())),
            "s3"
        );
        assert_eq!(external_storage_scheme(&http("http://a")), "http");
        assert_eq!(external_storage_scheme(&http("https://a")), "https");
        assert_eq!(
            external_storage_scheme(&StorageParams::Huggingface(
                StorageHuggingfaceConfig::default()
            )),
            "hf"
        );
    }

    #[test]
    fn test_normalize_external_schemes() {
        let schemes = ["S3", " https ", "s3"].map(String::from);
        assert_eq!(normalize_external_schemes(&schemes).unwrap(), vec![
            "https", "s3"
        ]);
        assert!(normalize_external_schemes(&[]).unwrap().is_empty());

        let err = normalize_external_schemes(&["huggingface".to_string()]).unwrap_err();
        assert_eq!(err.code(), ErrorCode::INVALID_CONFIG);
    }

    #[test]
    fn test_ensure_scheme_in() {
        let allowed = vec!["s3".to_string()];
        let scheme = |params: &StorageParams| external_storage_scheme(params);
        let s3 = StorageParams::S3(StorageS3Config::default());
        assert!(ensure_scheme_in(scheme(&s3), &allowed).is_ok());
        for params in [http("https://a"), http("http://a")] {
            let err = ensure_scheme_in(scheme(&params), &allowed).unwrap_err();
            assert_eq!(err.code(), ErrorCode::STORAGE_UNSUPPORTED, "{params:?}");
        }
        // An empty list allows nothing.
        assert!(ensure_scheme_in(scheme(&s3), &[]).is_err());
        // `http` does not allow `https`, and the other way around.
        assert!(ensure_scheme_in(scheme(&http("https://a")), &["http".to_string()]).is_err());
    }

    #[test]
    fn test_catalog_location_scheme() {
        for (location, scheme) in [
            ("s3", "s3"),
            ("S3A", "s3"),
            ("gs", "gcs"),
            ("abfss", "azblob"),
            ("wasbs", "azblob"),
            ("oss", "oss"),
            ("file", "fs"),
            ("hdfs", "hdfs"),
        ] {
            assert_eq!(catalog_location_scheme(location), scheme, "{location}");
        }
    }
}
