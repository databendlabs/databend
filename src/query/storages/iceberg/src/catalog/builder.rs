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
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::LazyLock;

use databend_common_base::http_client::HttpClient;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::schema::CatalogInfo;
use databend_common_meta_app::schema::IcebergCatalogOption;
use databend_common_storage::external_catalog_policy::CloudService;
use databend_common_storage::external_catalog_policy::ensure_catalog_https;
use databend_common_storage::external_catalog_policy::ensure_default_credentials_endpoint;
use iceberg::CatalogBuilder;
use iceberg::io::ADLS_ENDPOINT;
use iceberg::io::S3_ACCESS_KEY_ID;
use iceberg::io::S3_ENDPOINT;
use iceberg::io::S3_REGION;
use iceberg::io::S3_SECRET_ACCESS_KEY;
use iceberg::io::S3_SESSION_TOKEN;
use iceberg_catalog_glue::GlueCatalogBuilder;
use iceberg_catalog_hms::HmsCatalogBuilder;
use iceberg_catalog_rest::RestCatalogBuilder;
use iceberg_catalog_s3tables::S3TablesCatalogBuilder;
use lru::LruCache;
use parking_lot::Mutex;

use super::commit_client::NormalizingRestCatalog;
use super::policy::azure_endpoint;
use super::policy::ensure_secure_file_io;
use super::policy::file_io_overrides;

fn trim_props(raw: &HashMap<String, String>) -> HashMap<String, String> {
    raw.iter()
        .map(|(k, v)| (k.trim_matches('"').to_string(), v.clone()))
        .collect()
}

fn validate_s3_credentials(props: &HashMap<String, String>) -> Result<()> {
    let has_access_key = props.contains_key("s3.access-key-id");
    let has_secret_key = props.contains_key("s3.secret-access-key");
    let has_session_token = props.contains_key("s3.session-token");

    if has_access_key != has_secret_key {
        return Err(ErrorCode::BadArguments(
            "s3.access-key-id and s3.secret-access-key must be configured together",
        ));
    }

    if has_session_token && !(has_access_key && has_secret_key) {
        return Err(ErrorCode::BadArguments(
            "s3.session-token requires s3.access-key-id and s3.secret-access-key",
        ));
    }

    Ok(())
}

/// Add iceberg s3 FileIO credential keys from AWS SDK style keys while keeping
/// the original AWS keys for catalog clients such as S3Tables.
///
/// Treat S3 credentials as a group: if users provide explicit s3 credential
/// keys, don't mix in AWS catalog credentials such as Glue session tokens.
pub(super) fn with_s3_file_io_aliases(
    raw: &HashMap<String, String>,
) -> Result<HashMap<String, String>> {
    let mut out = trim_props(raw);
    validate_s3_credentials(&out)?;
    let has_s3_credentials = out.contains_key("s3.access-key-id")
        || out.contains_key("s3.secret-access-key")
        || out.contains_key("s3.session-token");

    if !has_s3_credentials {
        let credential_aliases = [
            ("aws_access_key_id", "s3.access-key-id"),
            ("aws_secret_access_key", "s3.secret-access-key"),
            ("aws_session_token", "s3.session-token"),
        ];

        for (aws_key, s3_key) in credential_aliases {
            if let Some(val) = out.get(aws_key).cloned() {
                out.entry(s3_key.to_string()).or_insert(val);
            }
        }
    }

    let region_aliases = [("region_name", "s3.region"), ("aws_region", "s3.region")];
    for (aws_key, s3_key) in region_aliases {
        if let Some(val) = out.get(aws_key).cloned() {
            out.entry(s3_key.to_string()).or_insert(val);
        }
    }

    Ok(out)
}

/// The file IO options iceberg-rust's Glue catalog uses: AWS keys and region
/// fill in for missing S3 ones, and the catalog address is the default S3
/// endpoint.
pub(super) fn glue_file_io_props(
    address: &str,
    props: &HashMap<String, String>,
) -> HashMap<String, String> {
    let mut out = props.clone();
    let has_s3_credentials = [S3_ACCESS_KEY_ID, S3_SECRET_ACCESS_KEY, S3_SESSION_TOKEN]
        .iter()
        .any(|key| out.contains_key(*key));
    if !has_s3_credentials {
        for (aws_key, s3_key) in [
            ("aws_access_key_id", S3_ACCESS_KEY_ID),
            ("aws_secret_access_key", S3_SECRET_ACCESS_KEY),
            ("aws_session_token", S3_SESSION_TOKEN),
        ] {
            if let Some(value) = out.get(aws_key).cloned() {
                out.insert(s3_key.to_string(), value);
            }
        }
    }
    if let Some(region) = out.get("region_name").cloned() {
        out.entry(S3_REGION.to_string()).or_insert(region);
    }
    out.entry(S3_ENDPOINT.to_string())
        .or_insert_with(|| address.to_string());
    out
}

/// The Glue and S3 Tables clients sign requests to the catalog address with
/// the AWS SDK, which uses the node's default credentials unless the options
/// carry AWS keys.
fn ensure_secure_aws_client(address: &str, props: &HashMap<String, String>) -> Result<()> {
    ensure_catalog_https("iceberg catalog address", address)?;
    let has = |key: &str| props.get(key).is_some_and(|v| !v.is_empty());
    if !address.trim().is_empty() && !(has("aws_access_key_id") && has("aws_secret_access_key")) {
        ensure_default_credentials_endpoint("iceberg catalog address", CloudService::Aws, address)?;
    }
    Ok(())
}

/// Applies `storage.allow_insecure` to the warehouse, file IO and catalog
/// client options of a catalog before any of them is used.
pub(super) fn ensure_secure_catalog_option(
    opt: &IcebergCatalogOption,
    allow_insecure: bool,
) -> Result<()> {
    if allow_insecure {
        return Ok(());
    }
    match opt {
        IcebergCatalogOption::Hms(hms) => ensure_secure_file_io(
            Some(&warehouse_scheme(&hms.warehouse)),
            Some(&hms.warehouse),
            &trim_props(&hms.props),
        ),
        IcebergCatalogOption::Glue(glue) => {
            let props = trim_props(&glue.props);
            ensure_secure_aws_client(&glue.address, &props)?;
            ensure_secure_file_io(
                Some(&warehouse_scheme(&glue.warehouse)),
                Some(&glue.warehouse),
                &glue_file_io_props(&glue.address, &props),
            )
        }
        IcebergCatalogOption::Rest(rest) => {
            let scheme = rest_warehouse_scheme(&rest.warehouse);
            let location = scheme.as_ref().map(|_| rest.warehouse.as_str());
            ensure_secure_file_io(scheme.as_deref(), location, &trim_props(&rest.props))
        }
        IcebergCatalogOption::Storage(s) => {
            // An invalid credential setup is reported when building the catalog.
            let props = with_s3_file_io_aliases(&s.props).unwrap_or_else(|_| trim_props(&s.props));
            ensure_secure_aws_client(&s.address, &props)?;
            ensure_secure_file_io(Some("s3"), None, &props)
        }
    }
}

/// The options the iceberg-rust catalog builder of `opt` gets. Without
/// `allow_insecure`, the file IO options get [`file_io_overrides`], as table
/// file IO options do.
pub(super) fn catalog_props(
    opt: &IcebergCatalogOption,
    allow_insecure: bool,
) -> Result<HashMap<String, String>> {
    let with_overrides = |scheme: Option<&str>,
                          file_io_props: &HashMap<String, String>,
                          mut props: HashMap<String, String>|
     -> Result<HashMap<String, String>> {
        if !allow_insecure {
            props.extend(file_io_overrides(scheme, file_io_props)?);
        }
        Ok(props)
    };
    let props = match opt {
        IcebergCatalogOption::Hms(hms) => {
            let props = with_azure_endpoint(&hms.warehouse, trim_props(&hms.props));
            let scheme = warehouse_scheme(&hms.warehouse);
            let mut props = with_overrides(Some(&scheme), &props, props.clone())?;
            props.insert("uri".to_string(), hms.address.clone());
            props.insert("warehouse".to_string(), hms.warehouse.clone());
            props
        }
        IcebergCatalogOption::Rest(rest) => {
            let props = trim_props(&rest.props);
            let scheme = rest_warehouse_scheme(&rest.warehouse);
            let mut props = with_overrides(scheme.as_deref(), &props, props.clone())?;
            props.insert("uri".to_string(), rest.uri.clone());
            props.insert("warehouse".to_string(), rest.warehouse.clone());
            props
        }
        IcebergCatalogOption::Glue(glue) => {
            let props = with_azure_endpoint(&glue.warehouse, trim_props(&glue.props));
            let file_io_props = glue_file_io_props(&glue.address, &props);
            let scheme = warehouse_scheme(&glue.warehouse);
            let mut props = with_overrides(Some(&scheme), &file_io_props, props)?;
            props.insert("uri".to_string(), glue.address.clone());
            props.insert("warehouse".to_string(), glue.warehouse.clone());
            props
        }
        IcebergCatalogOption::Storage(s) => {
            let props = with_s3_file_io_aliases(&s.props)?;
            let mut props = with_overrides(Some("s3"), &props, props.clone())?;
            props.insert("endpoint_url".to_string(), s.address.clone());
            props.insert("table_bucket_arn".to_string(), s.table_bucket_arn.clone());
            props
        }
    };
    Ok(props)
}

const MAX_CACHED_CATALOG_CLIENTS: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum CatalogKindKey {
    Hms,
    Rest,
    Glue,
    Storage,
}

impl CatalogKindKey {
    fn from_option(opt: &IcebergCatalogOption) -> Self {
        match opt {
            IcebergCatalogOption::Hms(_) => Self::Hms,
            IcebergCatalogOption::Rest(_) => Self::Rest,
            IcebergCatalogOption::Glue(_) => Self::Glue,
            IcebergCatalogOption::Storage(_) => Self::Storage,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) struct CatalogClientCacheKey {
    kind: CatalogKindKey,
    name: String,
    allow_insecure: bool,
    props: BTreeMap<String, String>,
}

impl CatalogClientCacheKey {
    pub(super) fn new(
        name: &str,
        opt: &IcebergCatalogOption,
        allow_insecure: bool,
        props: &HashMap<String, String>,
    ) -> Self {
        Self {
            kind: CatalogKindKey::from_option(opt),
            name: name.to_string(),
            allow_insecure,
            props: props.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        }
    }
}

static CATALOG_CLIENT_CACHE: LazyLock<
    Mutex<LruCache<CatalogClientCacheKey, Arc<dyn iceberg::Catalog>>>,
> = LazyLock::new(|| {
    Mutex::new(LruCache::new(
        NonZeroUsize::new(MAX_CACHED_CATALOG_CLIENTS).expect("non-zero capacity"),
    ))
});

pub(super) fn build_iceberg_catalog(
    info: &CatalogInfo,
    opt: &IcebergCatalogOption,
    allow_insecure: bool,
) -> Result<Arc<dyn iceberg::Catalog>> {
    let name = &info.name_ident.catalog_name;
    let props = catalog_props(opt, allow_insecure)?;
    let cache_key = CatalogClientCacheKey::new(name, opt, allow_insecure, &props);
    if let Some(cached) = CATALOG_CLIENT_CACHE.lock().get(&cache_key).cloned() {
        return Ok(cached);
    }

    let ctl: Arc<dyn iceberg::Catalog> = match opt {
        IcebergCatalogOption::Hms(_) => {
            let ctl = databend_common_base::runtime::block_on(
                HmsCatalogBuilder::default().load(name, props),
            )
            .map_err(|err| {
                ErrorCode::BadArguments(format!("Iceberg build hms catalog failed: {err:?}"))
            })?;
            Arc::new(ctl)
        }
        IcebergCatalogOption::Rest(_) => {
            let client = HttpClient::default();
            let rest_props = props.clone();
            let ctl = databend_common_base::runtime::block_on(
                RestCatalogBuilder::default()
                    .with_client(client.inner())
                    .load(name, props),
            )
            .map_err(|err| {
                ErrorCode::BadArguments(format!("Iceberg build rest catalog failed: {err:?}"))
            })?;
            Arc::new(NormalizingRestCatalog::new(ctl, rest_props))
        }
        IcebergCatalogOption::Glue(_) => {
            let ctl = databend_common_base::runtime::block_on(
                GlueCatalogBuilder::default().load(name, props),
            )
            .map_err(|err| {
                ErrorCode::BadArguments(format!(
                    "There was an error building the AWS Glue catalog: {err:?}"
                ))
            })?;
            Arc::new(ctl)
        }
        IcebergCatalogOption::Storage(_) => {
            let ctl = databend_common_base::runtime::block_on(
                S3TablesCatalogBuilder::default().load(name, props),
            )
            .map_err(|err| {
                ErrorCode::BadArguments(format!(
                    "There was an error building the s3 tables catalog: {err:?}"
                ))
            })?;
            Arc::new(ctl)
        }
    };

    let mut cache = CATALOG_CLIENT_CACHE.lock();
    if let Some(existing) = cache.get(&cache_key).cloned() {
        return Ok(existing);
    }
    cache.put(cache_key, ctl.clone());
    Ok(ctl)
}

/// The file IO scheme of an HMS or Glue warehouse, which build their file IO
/// with `FileIO::from_path`.
fn warehouse_scheme(warehouse: &str) -> String {
    iceberg::io::FileIO::from_path(warehouse)
        .map(|builder| builder.into_parts().0)
        .unwrap_or_default()
}

/// The scheme of a REST warehouse; the REST catalog treats a warehouse that
/// is not a URL as a name.
fn rest_warehouse_scheme(warehouse: &str) -> Option<String> {
    url::Url::parse(warehouse)
        .ok()
        .map(|url| url.scheme().to_string())
}

/// Pins the catalog file IO of an Azure warehouse to the warehouse host.
fn with_azure_endpoint(
    warehouse: &str,
    mut props: HashMap<String, String>,
) -> HashMap<String, String> {
    if let Some(endpoint) = azure_endpoint(warehouse) {
        props.insert(ADLS_ENDPOINT.to_string(), endpoint);
    }
    props
}
