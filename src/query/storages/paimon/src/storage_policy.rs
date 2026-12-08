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
use paimon::catalog::RESTCatalog;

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

/// Creates a Paimon catalog after checking its options. A REST catalog also
/// takes default options from the catalog server; they are checked before the
/// catalog is used.
pub(crate) async fn create_catalog(options: &HashMap<String, String>) -> Result<Arc<dyn Catalog>> {
    create_catalog_with(options, StorageSecurityRegistry::allow_insecure()).await
}

async fn create_catalog_with(
    options: &HashMap<String, String>,
    allow_insecure: bool,
) -> Result<Arc<dyn Catalog>> {
    ensure_secure_catalog_options(options, allow_insecure)?;
    let paimon_options = options_from_map(options)?;
    if paimon_options
        .get(CatalogOptions::METASTORE)
        .map(String::as_str)
        != Some("rest")
    {
        return map_paimon_result(CatalogFactory::create(paimon_options).await);
    }
    // What `CatalogFactory` does for `metastore=rest`. The catalog merges the
    // server's defaults into the options, and builds table file IO from them.
    let catalog = map_paimon_result(RESTCatalog::new(paimon_options, true).await)?;
    ensure_secure_catalog_options(catalog.options().to_map(), allow_insecure).map_err(|err| {
        ErrorCode::StorageInsecure(format!("paimon catalog server defaults: {}", err.message()))
    })?;
    Ok(Arc::new(catalog))
}

/// Loads a table and checks the location the catalog gives it.
/// `options` are the catalog options.
pub(crate) async fn load_table(
    catalog: &dyn Catalog,
    options: &HashMap<String, String>,
    identifier: &Identifier,
) -> Result<paimon::Table> {
    let table = map_paimon_result(catalog.get_table(identifier).await)?;
    ensure_secure_table_location(
        table.location(),
        options,
        StorageSecurityRegistry::allow_insecure(),
    )?;
    Ok(table)
}

/// Checks the location the catalog gives a table.
///
/// The file IO of a REST catalog table also takes options from the catalog
/// server, so a REST catalog table on S3 needs the S3 credentials in the
/// catalog options.
fn ensure_secure_table_location(
    location: &str,
    options: &HashMap<String, String>,
    allow_insecure: bool,
) -> Result<()> {
    if allow_insecure {
        return Ok(());
    }
    ensure_secure_location("paimon table location scheme", location, false)?;
    let options = trim_keys(options);
    let get = |key: &str| options.get(key).copied().filter(|v| !v.trim().is_empty());
    let on_s3 = url::Url::parse(location)
        .is_ok_and(|url| ["s3", "s3a"].contains(&url.scheme().to_ascii_lowercase().as_str()));
    if get(CatalogOptions::METASTORE) == Some("rest") && on_s3 && !has_s3_credentials(&get) {
        return Err(ErrorCode::StorageInsecure(format!(
            "paimon table location `{location}` of a REST catalog without explicit credentials is not allowed, set the S3 credentials in the catalog options or set storage.allow_insecure to enable it"
        )));
    }
    Ok(())
}

/// Option keys may still carry the quotes of the SQL identifiers.
fn trim_keys(options: &HashMap<String, String>) -> HashMap<&str, &str> {
    options
        .iter()
        .map(|(k, v)| (k.trim_matches('"'), v.as_str()))
        .collect()
}

/// Whether the options carry an S3 access key and secret key, under any of
/// the prefixes paimon-rust reads.
fn has_s3_credentials<'a>(get: &impl Fn(&str) -> Option<&'a str>) -> bool {
    let any = |names: &[&str]| {
        S3_PREFIXES.iter().any(|prefix| {
            names
                .iter()
                .any(|name| get(&format!("{prefix}{name}")).is_some())
        })
    };
    any(&["access-key", "access.key"]) && any(&["secret-key", "secret.key"])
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
    let options = trim_keys(options);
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

    // paimon-rust reads S3 credentials only from the options, and has no
    // options that turn off OpenDAL's default credentials, so a custom
    // endpoint needs the access keys.
    let explicit = has_s3_credentials(&get);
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
                &[S3_WAREHOUSE, (&region, "example.com/")],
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
        // The endpoint is checked as OpenDAL completes it.
        for endpoint in [
            "x.example://s3.amazonaws.com",
            "s3x://s3.amazonaws.com",
            "https://s3.amazonaws.com@x.example",
            "https://x.example/s3.amazonaws.com",
            "HTTPS://s3.amazonaws.com",
        ] {
            for prefix in S3_PREFIXES {
                let key = format!("{prefix}endpoint");
                assert_rejected(
                    &[S3_WAREHOUSE, (&key, endpoint)],
                    &format!("paimon option `{key}` `{endpoint}` without explicit credentials"),
                );
                check(&[
                    S3_WAREHOUSE,
                    (&key, endpoint),
                    ("s3.access-key", "ak"),
                    ("s3.secret-key", "sk"),
                ])
                .unwrap();
            }
        }
        for endpoint in ["s3.us-east-1.amazonaws.com", "https://S3.AMAZONAWS.COM."] {
            check(&[S3_WAREHOUSE, ("s3.endpoint", endpoint)]).unwrap();
        }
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

    fn options(kvs: &[(&str, &str)]) -> HashMap<String, String> {
        kvs.iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn rest_table_on_s3_needs_explicit_credentials() {
        let rest = [("metastore", "rest"), ("warehouse", "w")];
        for location in ["s3://bucket/db/t", "S3A://bucket/db/t"] {
            let err = ensure_secure_table_location(location, &options(&rest), false).unwrap_err();
            assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE, "{location}");
            assert!(
                err.message().contains(&format!(
                    "paimon table location `{location}` of a REST catalog without explicit credentials"
                )),
                "{err}"
            );
            ensure_secure_table_location(location, &options(&rest), true).unwrap();

            let mut kvs = rest.to_vec();
            kvs.extend_from_slice(&[("\"s3.access-key\"", "ak"), ("fs.s3a.secret.key", "sk")]);
            ensure_secure_table_location(location, &options(&kvs), false).unwrap();
            let mut kvs = rest.to_vec();
            kvs.push(("s3.access-key", "ak"));
            ensure_secure_table_location(location, &options(&kvs), false).unwrap_err();

            // Filesystem catalogs build table file IO from the catalog
            // options alone, which are checked when the catalog is created.
            ensure_secure_table_location(
                location,
                &options(&[("warehouse", "s3://bucket/w")]),
                false,
            )
            .unwrap();
        }
        // paimon-rust's OSS file IO always takes keys from the options.
        ensure_secure_table_location("oss://bucket/db/t", &options(&rest), false).unwrap();
        let err =
            ensure_secure_table_location("file:///tmp/db/t", &options(&rest), false).unwrap_err();
        assert!(
            err.message()
                .contains("insecure storage paimon table location scheme `file`"),
            "{err}"
        );
    }

    /// Serves `GET /v1/config` of a Paimon REST catalog with `defaults`.
    fn rest_config_server(defaults: serde_json::Value) -> String {
        use std::io::Read;
        use std::io::Write;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let body = serde_json::json!({ "defaults": defaults }).to_string();
        databend_common_base::runtime::Thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let mut request = Vec::new();
                let mut buf = [0; 1024];
                while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                    match stream.read(&mut buf) {
                        Ok(0) | Err(_) => break,
                        Ok(n) => request.extend_from_slice(&buf[..n]),
                    }
                }
                let response = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes());
            }
        });
        format!("http://{addr}")
    }

    async fn create_rest_catalog(defaults: serde_json::Value) -> Result<Arc<dyn Catalog>> {
        let uri = rest_config_server(defaults);
        let options = options(&[
            ("metastore", "rest"),
            ("uri", &uri),
            ("warehouse", "w"),
            ("token.provider", "bear"),
            ("token", "t"),
        ]);
        create_catalog_with(&options, false).await
    }

    #[tokio::test]
    async fn rest_catalog_server_defaults_are_checked() {
        for (defaults, what) in [
            (
                serde_json::json!({ "s3.endpoint": "http://127.0.0.1:9000" }),
                "paimon option `s3.endpoint` over http",
            ),
            (
                serde_json::json!({ "fs.s3a.endpoint": "https://s3.example.com" }),
                "paimon option `fs.s3a.endpoint` `https://s3.example.com` without explicit credentials",
            ),
            (
                serde_json::json!({ "s3.region": "example.com/" }),
                "paimon option `s3.region`",
            ),
            (
                serde_json::json!({ "dlf.token-loader": "ecs" }),
                "paimon option `uri` over http",
            ),
        ] {
            let err = match create_rest_catalog(defaults).await {
                Ok(_) => panic!("{what}: created"),
                Err(err) => err,
            };
            assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE, "{what}: {err}");
            assert!(
                err.message()
                    .starts_with("paimon catalog server defaults: "),
                "{what}: {err}"
            );
            assert!(err.message().contains(what), "{what}: {err}");
        }

        create_rest_catalog(serde_json::json!({
            "prefix": "p",
            "s3.endpoint": "https://s3.us-east-1.amazonaws.com",
        }))
        .await
        .unwrap();
    }
}
