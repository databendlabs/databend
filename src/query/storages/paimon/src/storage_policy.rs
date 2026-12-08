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

//! `storage.allow_insecure` for Paimon catalogs, matching what stages and
//! Iceberg catalogs follow.

use std::collections::HashMap;
use std::sync::Arc;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_storage::StorageSecurityRegistry;
use databend_common_storage::external_catalog_policy::CloudService;
use databend_common_storage::external_catalog_policy::ensure_catalog_https;
use databend_common_storage::external_catalog_policy::ensure_catalog_region;
use databend_common_storage::external_catalog_policy::ensure_catalog_scheme;
use databend_common_storage::external_catalog_policy::ensure_default_credentials_endpoint;
use paimon::CatalogFactory;
use paimon::CatalogOptions;
use paimon::catalog::Catalog;
use paimon::catalog::Identifier;

use crate::error::map_paimon_result;
use crate::table::options_from_map;

/// Storage schemes of external storage over HTTPS. Everything else, such as
/// the local file system or HDFS, needs `storage.allow_insecure`.
const ALLOWED_SCHEMES: [&str; 3] = ["s3", "s3a", "oss"];

/// Option prefixes paimon-rust reads S3 options from, as paimon-java does.
const S3_PREFIXES: [&str; 3] = ["fs.s3a.", "s3a.", "s3."];

/// The ECS metadata service paimon-rust's DLF token loader uses by default.
const ECS_METADATA_URL: &str = "http://100.100.100.200/latest/meta-data/Ram/security-credentials/";

/// Endpoint options other than the S3 ones.
const ENDPOINT_OPTIONS: [&str; 2] = ["fs.oss.endpoint", "dlf.oss-endpoint"];

/// Creates a Paimon catalog after checking its options.
pub(crate) async fn create_catalog(options: &HashMap<String, String>) -> Result<Arc<dyn Catalog>> {
    ensure_secure_catalog_options(options, StorageSecurityRegistry::allow_insecure())?;
    map_paimon_result(CatalogFactory::create(options_from_map(options)?).await)
}

/// Loads a table and checks the location the catalog gives it.
pub(crate) async fn load_table(
    catalog: &dyn Catalog,
    identifier: &Identifier,
) -> Result<paimon::Table> {
    let table = map_paimon_result(catalog.get_table(identifier).await)?;
    ensure_secure_location(
        "paimon table location scheme",
        table.location(),
        StorageSecurityRegistry::allow_insecure(),
    )?;
    Ok(table)
}

/// Rejects catalog options with storage that is not allowed for external
/// storage, unless `allow_insecure` is set. Keys may still carry the quotes
/// of the SQL identifiers.
pub(crate) fn ensure_secure_catalog_options(
    options: &HashMap<String, String>,
    allow_insecure: bool,
) -> Result<()> {
    if allow_insecure {
        return Ok(());
    }
    let options: HashMap<&str, &str> = options
        .iter()
        .map(|(k, v)| (k.trim_matches('"'), v.as_str()))
        .collect();
    let get = |key: &str| options.get(key).copied().filter(|v| !v.trim().is_empty());

    if get(CatalogOptions::METASTORE) == Some("rest") {
        // The warehouse of a REST catalog is a name; table locations come
        // from the server and are checked when tables are loaded.
        ensure_secure_dlf_token_loader(&get)?;
    } else {
        let warehouse = get(CatalogOptions::WAREHOUSE).unwrap_or_default();
        ensure_secure_location("paimon warehouse scheme", warehouse, false)?;
    }

    for key in ENDPOINT_OPTIONS {
        if let Some(value) = get(key) {
            ensure_catalog_https(&option(key), value)?;
        }
    }

    // paimon-rust reads S3 credentials only from the options; without them,
    // OpenDAL loads the node's default credentials.
    let any = |names: &[&str]| {
        S3_PREFIXES.iter().any(|prefix| {
            names
                .iter()
                .any(|name| get(&format!("{prefix}{name}")).is_some())
        })
    };
    let explicit = any(&["access-key", "access.key"]) && any(&["secret-key", "secret.key"]);
    for prefix in S3_PREFIXES {
        let key = format!("{prefix}endpoint");
        if let Some(value) = get(&key) {
            ensure_catalog_https(&option(&key), value)?;
            if !explicit {
                ensure_default_credentials_endpoint(&option(&key), CloudService::Aws, value)?;
            }
        }
        let key = format!("{prefix}region");
        if let Some(value) = get(&key) {
            ensure_catalog_region(&option(&key), value)?;
        }
    }
    Ok(())
}

/// The DLF ECS token loader signs REST requests with the node's RAM role, so
/// it is only used with the official DLF endpoints and metadata service.
fn ensure_secure_dlf_token_loader<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> Result<()> {
    if get(CatalogOptions::DLF_TOKEN_LOADER) != Some("ecs") {
        return Ok(());
    }
    if get(CatalogOptions::DLF_TOKEN_ECS_METADATA_URL).is_some_and(|v| v != ECS_METADATA_URL) {
        return Err(ErrorCode::StorageInsecure(format!(
            "insecure storage {} is not allowed, set storage.allow_insecure to enable it",
            option(CatalogOptions::DLF_TOKEN_ECS_METADATA_URL)
        )));
    }
    let uri = get(CatalogOptions::URI).unwrap_or_default();
    ensure_catalog_https(&option(CatalogOptions::URI), uri)?;
    ensure_default_credentials_endpoint(&option(CatalogOptions::URI), CloudService::Dlf, uri)
}

/// Checks the scheme of a warehouse or table location; paths that are not
/// URLs are on the local file system.
fn ensure_secure_location(what: &str, location: &str, allow_insecure: bool) -> Result<()> {
    if allow_insecure {
        return Ok(());
    }
    let scheme = url::Url::parse(location)
        .map(|url| url.scheme().to_string())
        .unwrap_or_else(|_| "file".to_string());
    // A Windows drive letter parses as a one-letter scheme.
    let scheme = if scheme.len() == 1 {
        "file".to_string()
    } else {
        scheme
    };
    ensure_catalog_scheme(what, &scheme, &ALLOWED_SCHEMES)
}

fn option(key: &str) -> String {
    format!("paimon option `{key}`")
}

#[cfg(test)]
mod tests {
    use databend_common_exception::ErrorCode;

    use super::*;

    fn check(kvs: &[(&str, &str)]) -> Result<()> {
        let options = kvs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        ensure_secure_catalog_options(&options, false)
    }

    fn assert_rejected(kvs: &[(&str, &str)], what: &str) {
        let err = check(kvs).expect_err(what);
        assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE, "{what}: {err}");
        assert!(err.message().contains(what), "{what}: {err}");

        let options = kvs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        ensure_secure_catalog_options(&options, true).unwrap();
    }

    const S3_WAREHOUSE: (&str, &str) = ("warehouse", "s3://bucket/warehouse");

    #[test]
    fn warehouse_scheme_must_be_allowed() {
        for (warehouse, scheme) in [
            ("/tmp/warehouse", "file"),
            ("file:///tmp/warehouse", "file"),
            ("fs:///tmp/warehouse", "fs"),
            ("FS:///tmp/warehouse", "fs"),
            ("memory:///warehouse", "memory"),
            ("hdfs://namenode/warehouse", "hdfs"),
            ("C:\\warehouse", "file"),
        ] {
            assert_rejected(
                &[("\"warehouse\"", warehouse)],
                &format!("paimon warehouse scheme `{scheme}`"),
            );
        }
        assert_rejected(&[], "paimon warehouse scheme `file`");
        for warehouse in ["s3://bucket/w", "s3a://bucket/w", "oss://bucket/w"] {
            check(&[("warehouse", warehouse)]).unwrap();
        }
        // The warehouse of a REST catalog is a name on the server.
        check(&[("metastore", "rest"), ("warehouse", "/tmp/warehouse")]).unwrap();
    }

    #[test]
    fn table_location_scheme_must_be_allowed() {
        for location in ["/tmp/t", "file:///tmp/t", "fs:///tmp/t", "hdfs://nn/t"] {
            let err = ensure_secure_location("paimon table location scheme", location, false)
                .unwrap_err();
            assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE, "{location}");
            ensure_secure_location("paimon table location scheme", location, true).unwrap();
        }
        ensure_secure_location("paimon table location scheme", "oss://bucket/t", false).unwrap();
    }

    #[test]
    fn s3_custom_endpoint_needs_explicit_credentials() {
        for prefix in S3_PREFIXES {
            let endpoint = format!("{prefix}endpoint");
            assert_rejected(
                &[S3_WAREHOUSE, (&endpoint, "http://127.0.0.1:9000")],
                &format!("paimon option `{endpoint}` over http"),
            );
            assert_rejected(
                &[S3_WAREHOUSE, (&endpoint, "https://minio.example.com")],
                &format!(
                    "paimon option `{endpoint}` `https://minio.example.com` without explicit credentials"
                ),
            );
            let region = format!("{prefix}region");
            assert_rejected(
                &[S3_WAREHOUSE, (&region, "evil.com/")],
                &format!("paimon option `{region}`"),
            );
        }
        for keys in [
            [("s3.access-key", "ak"), ("s3.secret-key", "sk")],
            [("fs.s3a.access.key", "ak"), ("fs.s3a.secret.key", "sk")],
            [("s3a.access-key", "ak"), ("s3.secret.key", "sk")],
        ] {
            let mut kvs = vec![S3_WAREHOUSE, ("s3.endpoint", "https://minio.example.com")];
            kvs.extend_from_slice(&keys);
            check(&kvs).unwrap();
        }
        assert_rejected(
            &[
                S3_WAREHOUSE,
                ("s3.endpoint", "https://minio.example.com"),
                ("s3.access-key", "ak"),
            ],
            "without explicit credentials",
        );
        check(&[
            S3_WAREHOUSE,
            ("s3.endpoint", "https://s3.us-east-1.amazonaws.com"),
        ])
        .unwrap();
    }

    #[test]
    fn oss_endpoints_need_https() {
        for key in ENDPOINT_OPTIONS {
            assert_rejected(
                &[
                    ("warehouse", "oss://bucket/w"),
                    (key, "http://oss.example.com"),
                ],
                &format!("paimon option `{key}` over http"),
            );
            check(&[
                ("warehouse", "oss://bucket/w"),
                (key, "https://oss.example.com"),
            ])
            .unwrap();
        }
    }

    #[test]
    fn dlf_ecs_token_loader_needs_official_endpoints() {
        let rest = |uri: &'static str| {
            vec![
                ("metastore", "rest"),
                ("warehouse", "w"),
                ("token.provider", "dlf"),
                ("dlf.token-loader", "ecs"),
                ("uri", uri),
            ]
        };
        check(&rest("https://cn-hangzhou-vpc.dlf.aliyuncs.com")).unwrap();
        assert_rejected(
            &rest("https://dlf.example.com"),
            "paimon option `uri` `https://dlf.example.com` without explicit credentials",
        );
        assert_rejected(
            &rest("http://cn-hangzhou-vpc.dlf.aliyuncs.com"),
            "paimon option `uri` over http",
        );

        let mut kvs = rest("https://cn-hangzhou-vpc.dlf.aliyuncs.com");
        kvs.push(("dlf.token-ecs-metadata-url", "http://127.0.0.1:8080/"));
        assert_rejected(&kvs, "paimon option `dlf.token-ecs-metadata-url`");
        let mut kvs = rest("https://cn-hangzhou-vpc.dlf.aliyuncs.com");
        kvs.push(("dlf.token-ecs-metadata-url", ECS_METADATA_URL));
        check(&kvs).unwrap();

        // Static DLF keys and bearer tokens go to the server the user names.
        check(&[
            ("metastore", "rest"),
            ("warehouse", "w"),
            ("token.provider", "dlf"),
            ("uri", "https://dlf.example.com"),
        ])
        .unwrap();
    }
}
