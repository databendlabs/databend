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

//! `storage.allow_insecure` for Iceberg catalogs, matching what stages follow
//! through `ensure_secure_storage_params`.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_storage::external_catalog_policy::CloudService;
use databend_common_storage::external_catalog_policy::ensure_catalog_https;
use databend_common_storage::external_catalog_policy::ensure_catalog_region;
use databend_common_storage::external_catalog_policy::ensure_catalog_scheme;
use databend_common_storage::external_catalog_policy::ensure_default_credentials_endpoint;
use databend_common_storage::external_catalog_policy::is_official_endpoint;
use databend_common_storage::external_catalog_policy::sanitize_catalog_gcs_credential;
use iceberg::Catalog;
use iceberg::Namespace;
use iceberg::NamespaceIdent;
use iceberg::TableCommit;
use iceberg::TableCreation;
use iceberg::TableIdent;
use iceberg::io::ADLS_ACCOUNT_KEY;
use iceberg::io::ADLS_ACCOUNT_NAME;
use iceberg::io::ADLS_AUTHORITY_HOST;
use iceberg::io::ADLS_CLIENT_ID;
use iceberg::io::ADLS_CLIENT_SECRET;
use iceberg::io::ADLS_ENDPOINT;
use iceberg::io::ADLS_SAS_TOKEN;
use iceberg::io::ADLS_TENANT_ID;
use iceberg::io::CLIENT_REGION;
use iceberg::io::FileIOBuilder;
use iceberg::io::GCS_CREDENTIALS_JSON;
use iceberg::io::GCS_DISABLE_CONFIG_LOAD;
use iceberg::io::GCS_DISABLE_VM_METADATA;
use iceberg::io::GCS_NO_AUTH;
use iceberg::io::GCS_SERVICE_PATH;
use iceberg::io::GCS_TOKEN;
use iceberg::io::S3_ACCESS_KEY_ID;
use iceberg::io::S3_ASSUME_ROLE_ARN;
use iceberg::io::S3_DISABLE_CONFIG_LOAD;
use iceberg::io::S3_DISABLE_EC2_METADATA;
use iceberg::io::S3_ENDPOINT;
use iceberg::io::S3_REGION;
use iceberg::io::S3_SECRET_ACCESS_KEY;
use iceberg::table::Table;

/// File IO schemes of external storage over HTTPS. Everything else, such as
/// the local file system, needs `storage.allow_insecure`.
const ALLOWED_SCHEMES: [&str; 7] = ["s3", "s3a", "gs", "gcs", "oss", "abfss", "wasbs"];

// iceberg-rust's OSS file IO options; Databend builds iceberg-rust without
// its `storage-oss` feature, so they are not exported.
const OSS_ENDPOINT: &str = "oss.endpoint";
const OSS_ACCESS_KEY_ID: &str = "oss.access-key-id";
const OSS_ACCESS_KEY_SECRET: &str = "oss.access-key-secret";

/// The storage services whose file IO properties the readers of a table on
/// `scheme` use. Both iceberg-rust's FileIO and Databend's data file reader
/// only read the properties of the table's own storage service; without a
/// scheme, all of them are checked.
fn storage_services(scheme: Option<&str>) -> &'static [StorageService] {
    use StorageService::*;
    let Some(scheme) = scheme else {
        return &[S3, Gcs, Oss, Azure];
    };
    match scheme.to_ascii_lowercase().as_str() {
        "s3" | "s3a" => &[S3],
        "gs" | "gcs" => &[Gcs],
        "oss" => &[Oss],
        s if is_azure_scheme(s) => &[Azure],
        _ => &[S3, Gcs, Oss, Azure],
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StorageService {
    S3,
    Gcs,
    Oss,
    Azure,
}

impl StorageService {
    /// File IO properties that name a service endpoint.
    fn endpoint_props(self) -> &'static [&'static str] {
        match self {
            StorageService::S3 => &[S3_ENDPOINT],
            StorageService::Gcs => &[GCS_SERVICE_PATH],
            StorageService::Oss => &[OSS_ENDPOINT],
            StorageService::Azure => &[ADLS_AUTHORITY_HOST, ADLS_ENDPOINT],
        }
    }
}

/// Rejects a file IO scheme, endpoint or credential setup that is not allowed
/// for external storage, unless `allow_insecure` is set.
///
/// `location` is the warehouse or table location; Azure paths name their
/// endpoint host.
pub(crate) fn ensure_secure_file_io(
    scheme: Option<&str>,
    location: Option<&str>,
    props: &HashMap<String, String>,
    allow_insecure: bool,
) -> Result<()> {
    if allow_insecure {
        return Ok(());
    }
    if let Some(scheme) = scheme {
        ensure_catalog_scheme("iceberg location scheme", scheme, &ALLOWED_SCHEMES)?;
    }
    let services = storage_services(scheme);
    for service in services {
        for key in service.endpoint_props() {
            if let Some(value) = props.get(*key) {
                ensure_catalog_https(&option(key), value)?;
            }
        }
    }
    if services.contains(&StorageService::S3) {
        // Without an endpoint, the S3 host is built from the region. Databend's
        // own data file reader also takes the AWS style region keys.
        for key in [S3_REGION, CLIENT_REGION, "aws_region", "region_name"] {
            if let Some(value) = props.get(key) {
                ensure_catalog_region(&option(key), value)?;
            }
        }
    }
    if services.contains(&StorageService::Gcs) {
        for key in GCS_CREDENTIAL_PROPS {
            if let Some(value) = props.get(key) {
                sanitize_catalog_gcs_credential(&option(key), value)?;
            }
        }
    }
    ensure_default_credentials(services, scheme, location, props)
}

/// GCS credential properties. `gcs.credentials` is what Databend's own data
/// file reader takes.
const GCS_CREDENTIAL_PROPS: [&str; 2] = [GCS_CREDENTIALS_JSON, "gcs.credentials"];

/// Property values to set on top of `props`, which pass
/// [`ensure_secure_file_io`], before they are used:
///
/// - GCS credentials are replaced with the checked service account key.
/// - With an S3 endpoint or GCS service path that is not an official one,
///   loading the node's default credentials is turned off.
pub(crate) fn file_io_overrides(
    scheme: Option<&str>,
    props: &HashMap<String, String>,
) -> Result<HashMap<String, String>> {
    let services = storage_services(scheme);
    let mut overrides = HashMap::new();
    let mut turn_off = |service: CloudService, endpoint_key: &str, keys: [&str; 2]| {
        if props
            .get(endpoint_key)
            .is_some_and(|endpoint| !is_official_endpoint(service, endpoint))
        {
            for key in keys {
                overrides.insert(key.to_string(), "true".to_string());
            }
        }
    };
    if services.contains(&StorageService::S3) {
        turn_off(CloudService::Aws, S3_ENDPOINT, [
            S3_DISABLE_CONFIG_LOAD,
            S3_DISABLE_EC2_METADATA,
        ]);
    }
    if services.contains(&StorageService::Gcs) {
        turn_off(CloudService::Gcs, GCS_SERVICE_PATH, [
            GCS_DISABLE_CONFIG_LOAD,
            GCS_DISABLE_VM_METADATA,
        ]);
        for key in GCS_CREDENTIAL_PROPS {
            if let Some(value) = props.get(key) {
                let sanitized = sanitize_catalog_gcs_credential(&option(key), value)?;
                overrides.insert(key.to_string(), sanitized);
            }
        }
    }
    Ok(overrides)
}

/// Checks `props` with [`ensure_secure_file_io`] and returns them with
/// [`file_io_overrides`] applied, or unchanged with `allow_insecure`.
pub(crate) fn secure_file_io_props(
    scheme: Option<&str>,
    location: Option<&str>,
    mut props: HashMap<String, String>,
    allow_insecure: bool,
) -> Result<HashMap<String, String>> {
    if allow_insecure {
        return Ok(props);
    }
    ensure_secure_file_io(scheme, location, &props, false)?;
    let overrides = file_io_overrides(scheme, &props)?;
    props.extend(overrides);
    Ok(props)
}

/// With an endpoint that is not an official one, the options must carry
/// credentials that the storage client uses instead of the node's default
/// credentials (instance metadata, environment, config files), or turn the
/// defaults off where the client can.
fn ensure_default_credentials(
    services: &[StorageService],
    scheme: Option<&str>,
    location: Option<&str>,
    props: &HashMap<String, String>,
) -> Result<()> {
    let has = |key: &str| props.get(key).is_some_and(|v| !v.is_empty());
    let enabled = |key: &str| props.get(key).is_some_and(|v| is_truthy(v));
    let endpoint = |key: &str| props.get(key).map(String::as_str).filter(|v| !v.is_empty());

    if services.contains(&StorageService::S3) {
        // An assumed role needs the access keys: the options that turn the
        // defaults off do not apply to its source credentials in OpenDAL.
        let s3_explicit = (has(S3_ACCESS_KEY_ID) && has(S3_SECRET_ACCESS_KEY))
            || (enabled(S3_DISABLE_EC2_METADATA)
                && enabled(S3_DISABLE_CONFIG_LOAD)
                && !props.contains_key(S3_ASSUME_ROLE_ARN));
        if let Some(value) = endpoint(S3_ENDPOINT).filter(|_| !s3_explicit) {
            ensure_default_credentials_endpoint(&option(S3_ENDPOINT), CloudService::Aws, value)?;
        }
    }

    if services.contains(&StorageService::Gcs) {
        let gcs_explicit = has(GCS_CREDENTIALS_JSON)
            || has(GCS_TOKEN)
            || props.contains_key(GCS_NO_AUTH)
            || (enabled(GCS_DISABLE_VM_METADATA) && enabled(GCS_DISABLE_CONFIG_LOAD));
        if let Some(value) = endpoint(GCS_SERVICE_PATH).filter(|_| !gcs_explicit) {
            ensure_default_credentials_endpoint(
                &option(GCS_SERVICE_PATH),
                CloudService::Gcs,
                value,
            )?;
        }
    }

    if services.contains(&StorageService::Oss) {
        let oss_explicit = has(OSS_ACCESS_KEY_ID) && has(OSS_ACCESS_KEY_SECRET);
        if let Some(value) = endpoint(OSS_ENDPOINT).filter(|_| !oss_explicit) {
            ensure_default_credentials_endpoint(&option(OSS_ENDPOINT), CloudService::Oss, value)?;
        }
    }

    if !services.contains(&StorageService::Azure) {
        return Ok(());
    }
    // The Azure credentials OpenDAL uses as given: a SAS token, a shared key
    // with its account name, or a client secret with its tenant and
    // authority host.
    let azure_explicit = has(ADLS_SAS_TOKEN)
        || (has(ADLS_ACCOUNT_NAME) && has(ADLS_ACCOUNT_KEY))
        || [
            ADLS_CLIENT_ID,
            ADLS_CLIENT_SECRET,
            ADLS_TENANT_ID,
            ADLS_AUTHORITY_HOST,
        ]
        .iter()
        .all(|key| has(key));
    if scheme.is_some_and(is_azure_scheme) && !azure_explicit {
        ensure_default_credentials_endpoint(
            "iceberg location",
            CloudService::Azure,
            location.unwrap_or_default(),
        )?;
    }
    // A custom authority host is only allowed with the client secret it is
    // used for.
    if let Some(value) = endpoint(ADLS_AUTHORITY_HOST).filter(|_| !azure_explicit) {
        ensure_default_credentials_endpoint(
            &option(ADLS_AUTHORITY_HOST),
            CloudService::AzureAuthority,
            value,
        )?;
    }
    Ok(())
}

fn option(key: &str) -> String {
    format!("iceberg option `{key}`")
}

/// Same values as iceberg-rust accepts for boolean file IO options.
fn is_truthy(value: &str) -> bool {
    ["true", "t", "1", "on"].contains(&value.to_ascii_lowercase().as_str())
}

pub(crate) fn is_azure_scheme(scheme: &str) -> bool {
    ["abfs", "abfss", "wasb", "wasbs"]
        .iter()
        .any(|s| s.eq_ignore_ascii_case(scheme))
}

/// The Azdls endpoint of an Azure location, `<http>://<account>.dfs.<suffix>`,
/// as iceberg-rust derives it from a path.
pub(crate) fn azure_endpoint(location: &str) -> Option<String> {
    let url = url::Url::parse(location).ok()?;
    let http = match url.scheme() {
        "abfs" | "wasb" => "http",
        "abfss" | "wasbs" => "https",
        _ => return None,
    };
    let (account, rest) = url.host_str()?.split_once('.')?;
    let (_service, suffix) = rest.split_once('.')?;
    if account.is_empty() || suffix.is_empty() {
        return None;
    }
    Some(format!("{http}://{account}.dfs.{suffix}"))
}

/// Checks the file IO of `table` and rebuilds it with
/// [`secure_file_io_props`]. Azure tables also get `adls.endpoint` from the
/// table location, so that iceberg-rust reads manifest lists and manifests
/// from the table location's host instead of the host each path names.
fn checked_table(table: Table, allow_insecure: bool) -> Result<Table> {
    let (scheme, props, extensions) = table.file_io().clone().into_builder().into_parts();
    let location = table.metadata().location();
    let mut checked =
        secure_file_io_props(Some(&scheme), Some(location), props.clone(), allow_insecure)?;
    if is_azure_scheme(&scheme) {
        let endpoint = azure_endpoint(location).ok_or_else(|| {
            ErrorCode::BadArguments(format!(
                "iceberg table location {location} is not an Azure storage location"
            ))
        })?;
        checked.insert(ADLS_ENDPOINT.to_string(), endpoint);
    }
    if checked == props {
        return Ok(table);
    }

    let rebuild_error = |err: iceberg::Error| {
        ErrorCode::BadArguments(format!("Rebuild iceberg table failed: {err:?}"))
    };
    let file_io = FileIOBuilder::new(scheme)
        .with_props(checked)
        .with_extensions(extensions)
        .build()
        .map_err(rebuild_error)?;
    let builder = Table::builder()
        .identifier(table.identifier().clone())
        .metadata(table.metadata_ref())
        .file_io(file_io)
        .readonly(table.readonly());
    let builder = match table.metadata_location() {
        Some(metadata_location) => builder.metadata_location(metadata_location),
        None => builder,
    };
    builder.build().map_err(rebuild_error)
}

/// Checks every table the inner catalog returns, so tables the catalog server
/// describes, and tables iceberg-rust reloads while committing, follow the
/// same storage policy as the catalog options. Azure tables are also pinned to
/// the table location's host.
#[derive(Debug)]
pub(crate) struct StoragePolicyCatalog {
    inner: Arc<dyn Catalog>,
    allow_insecure: bool,
}

impl StoragePolicyCatalog {
    pub(crate) fn new(inner: Arc<dyn Catalog>, allow_insecure: bool) -> Self {
        Self {
            inner,
            allow_insecure,
        }
    }

    fn checked(&self, table: Table) -> iceberg::Result<Table> {
        checked_table(table, self.allow_insecure)
            .map_err(|err| iceberg::Error::new(iceberg::ErrorKind::DataInvalid, err.message()))
    }
}

#[async_trait]
impl Catalog for StoragePolicyCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<Namespace> {
        self.inner.create_namespace(namespace, properties).await
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<Namespace> {
        self.inner.get_namespace(namespace).await
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
        self.inner.namespace_exists(namespace).await
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        self.inner.update_namespace(namespace, properties).await
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
        self.inner.drop_namespace(namespace).await
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        self.inner.list_tables(namespace).await
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> iceberg::Result<Table> {
        self.checked(self.inner.create_table(namespace, creation).await?)
    }

    async fn load_table(&self, table: &TableIdent) -> iceberg::Result<Table> {
        self.checked(self.inner.load_table(table).await?)
    }

    async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.inner.drop_table(table).await
    }

    async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
        self.inner.table_exists(table).await
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> iceberg::Result<()> {
        self.inner.rename_table(src, dest).await
    }

    async fn register_table(
        &self,
        table: &TableIdent,
        metadata_location: String,
    ) -> iceberg::Result<Table> {
        self.checked(self.inner.register_table(table, metadata_location).await?)
    }

    async fn update_table(&self, commit: TableCommit) -> iceberg::Result<Table> {
        self.checked(self.inner.update_table(commit).await?)
    }
}

#[cfg(test)]
mod tests {
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
    use iceberg::CatalogBuilder;
    use iceberg::memory::MEMORY_CATALOG_WAREHOUSE;
    use iceberg::memory::MemoryCatalogBuilder;
    use iceberg::spec::NestedField;
    use iceberg::spec::PrimitiveType;
    use iceberg::spec::Schema;
    use iceberg::spec::TableMetadataBuilder;
    use iceberg::spec::Type;
    use iceberg::transaction::ApplyTransactionAction;
    use iceberg::transaction::Transaction;

    use super::*;

    const AZURE_TABLE: &str = "abfss://fs@myaccount.dfs.core.windows.net/warehouse/t";

    fn props(kvs: &[(&str, &str)]) -> HashMap<String, String> {
        kvs.iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn check(scheme: &str, location: &str, kvs: &[(&str, &str)]) -> Result<()> {
        ensure_secure_file_io(Some(scheme), Some(location), &props(kvs), false)
    }

    fn assert_rejected(res: Result<()>, what: &str) {
        let err = res.expect_err(what);
        assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE, "{what}: {err}");
        assert!(err.message().contains(what), "{what}: {err}");
    }

    #[test]
    fn only_allowed_schemes_pass_without_allow_insecure() {
        for scheme in [
            "", "file", "FILE", "fs", "FS", "Fs", "memory", "hdfs", "azdls", "azblob", "abfs",
            "wasb", "s3n", "http", "https",
        ] {
            assert_rejected(
                check(scheme, AZURE_TABLE, &[]),
                &format!("iceberg location scheme `{scheme}`"),
            );
            ensure_secure_file_io(Some(scheme), None, &HashMap::new(), true).unwrap();
        }
        for scheme in [
            "s3", "S3", "s3a", "gs", "gcs", "oss", "abfss", "ABFSS", "wasbs",
        ] {
            check(scheme, AZURE_TABLE, &[]).unwrap();
        }
        // A REST warehouse that is not a URL has no scheme.
        ensure_secure_file_io(None, None, &HashMap::new(), false).unwrap();
    }

    const ENDPOINT_PROPS: [(&str, &str); 5] = [
        ("s3", S3_ENDPOINT),
        ("gs", GCS_SERVICE_PATH),
        ("oss", OSS_ENDPOINT),
        ("abfss", ADLS_AUTHORITY_HOST),
        ("abfss", ADLS_ENDPOINT),
    ];

    #[test]
    fn plain_http_endpoints_need_allow_insecure() {
        for (scheme, key) in ENDPOINT_PROPS {
            for value in ["http://127.0.0.1:9000", " HTTP://minio:9000"] {
                let p = props(&[(key, value)]);
                // Without a scheme, as for a REST warehouse name, every
                // storage service is checked.
                for scheme in [Some(scheme), None] {
                    assert_rejected(
                        ensure_secure_file_io(scheme, Some(AZURE_TABLE), &p, false),
                        &format!("iceberg option `{key}` over http"),
                    );
                    ensure_secure_file_io(scheme, Some(AZURE_TABLE), &p, true).unwrap();
                }
            }
        }
        // Only endpoint options are checked.
        check("s3", AZURE_TABLE, &[("uri", "http://127.0.0.1")]).unwrap();
    }

    #[test]
    fn only_the_table_storage_service_options_are_checked() {
        // The readers of a table only use the options of its storage service,
        // so the options of other services are not checked.
        let s3_options = [
            (S3_ENDPOINT, "https://storage.example.com"),
            (S3_ACCESS_KEY_ID, "ak"),
            (S3_SECRET_ACCESS_KEY, "sk"),
        ];
        let gcs_options = [(GCS_SERVICE_PATH, "https://storage.example.com")];
        for scheme in ["gs", "gcs", "oss", "abfss"] {
            check(scheme, AZURE_TABLE, &s3_options).unwrap();
            check(scheme, AZURE_TABLE, &[(
                S3_ENDPOINT,
                "http://127.0.0.1:9000",
            )])
            .unwrap();
            check(scheme, AZURE_TABLE, &[(S3_REGION, "example.com/")]).unwrap();
        }
        check("s3", AZURE_TABLE, &s3_options).unwrap();
        check("s3", AZURE_TABLE, &gcs_options).unwrap();

        // A GCS table needs GCS credentials for a custom GCS endpoint; S3
        // credentials do not count.
        let mut kvs = gcs_options.to_vec();
        kvs.extend_from_slice(&s3_options);
        kvs.extend_from_slice(&[
            (S3_DISABLE_EC2_METADATA, "true"),
            (S3_DISABLE_CONFIG_LOAD, "true"),
        ]);
        for scheme in ["gs", "GCS"] {
            assert_rejected(
                check(scheme, AZURE_TABLE, &kvs),
                "iceberg option `gcs.service.path` `https://storage.example.com` without explicit credentials",
            );
        }
        let external = BASE64_STANDARD.encode(r#"{"type":"external_account"}"#);
        check("s3", AZURE_TABLE, &[(GCS_CREDENTIALS_JSON, &external)]).unwrap();
        assert_rejected(
            check("gs", AZURE_TABLE, &[(GCS_CREDENTIALS_JSON, &external)]),
            "iceberg option `gcs.credentials-json`",
        );

        // Without a scheme, the S3 credentials only count for S3.
        assert_rejected(
            ensure_secure_file_io(None, None, &props(&kvs), false),
            "iceberg option `gcs.service.path`",
        );
    }

    #[test]
    fn custom_endpoints_need_explicit_credentials() {
        let s3 = "https://s3.example.com";
        assert_rejected(
            check("s3", AZURE_TABLE, &[(S3_ENDPOINT, s3)]),
            "iceberg option `s3.endpoint` `https://s3.example.com` without explicit credentials",
        );
        assert_rejected(
            check("s3", AZURE_TABLE, &[
                (S3_ENDPOINT, s3),
                (S3_ACCESS_KEY_ID, "ak"),
                (S3_DISABLE_EC2_METADATA, "true"),
            ]),
            "iceberg option `s3.endpoint`",
        );
        for explicit in [
            &[(S3_ACCESS_KEY_ID, "ak"), (S3_SECRET_ACCESS_KEY, "sk")],
            &[
                (S3_DISABLE_EC2_METADATA, "true"),
                (S3_DISABLE_CONFIG_LOAD, "1"),
            ],
        ] {
            let mut kvs = vec![(S3_ENDPOINT, s3)];
            kvs.extend_from_slice(explicit);
            check("s3", AZURE_TABLE, &kvs).unwrap();
        }
        for official in [
            "https://s3.amazonaws.com",
            "https://s3.us-east-1.amazonaws.com",
            "s3.dualstack.eu-west-1.amazonaws.com",
            "https://glue.us-east-1.amazonaws.com",
            "https://s3.cn-north-1.amazonaws.com.cn",
        ] {
            check("s3", AZURE_TABLE, &[(S3_ENDPOINT, official)]).unwrap();
        }

        let gcs = "https://gcs.example.com";
        assert_rejected(
            check("gs", AZURE_TABLE, &[(GCS_SERVICE_PATH, gcs)]),
            "iceberg option `gcs.service.path`",
        );
        for explicit in [&[(GCS_NO_AUTH, "")][..], &[(GCS_TOKEN, "token")], &[
            (GCS_DISABLE_VM_METADATA, "on"),
            (GCS_DISABLE_CONFIG_LOAD, "t"),
        ]] {
            let mut kvs = vec![(GCS_SERVICE_PATH, gcs)];
            kvs.extend_from_slice(explicit);
            check("gs", AZURE_TABLE, &kvs).unwrap();
        }
        check("gs", AZURE_TABLE, &[(
            GCS_SERVICE_PATH,
            "https://storage.googleapis.com",
        )])
        .unwrap();

        let oss = "https://oss.example.com";
        assert_rejected(
            check("oss", AZURE_TABLE, &[(OSS_ENDPOINT, oss)]),
            "iceberg option `oss.endpoint`",
        );
        check("oss", AZURE_TABLE, &[
            (OSS_ENDPOINT, oss),
            (OSS_ACCESS_KEY_ID, "ak"),
            (OSS_ACCESS_KEY_SECRET, "sk"),
        ])
        .unwrap();
        check("oss", AZURE_TABLE, &[(
            OSS_ENDPOINT,
            "https://oss-cn-hangzhou.aliyuncs.com",
        )])
        .unwrap();
    }

    #[test]
    fn azure_locations_off_azure_need_explicit_credentials() {
        let custom = "abfss://fs@myaccount.dfs.example.com/warehouse/t";
        assert_rejected(
            check("abfss", custom, &[]),
            "iceberg location `abfss://fs@myaccount.dfs.example.com/warehouse/t` without explicit credentials",
        );
        assert_rejected(
            check("abfss", custom, &[(ADLS_CLIENT_ID, "id")]),
            "iceberg location",
        );
        let client = [
            (ADLS_CLIENT_ID, "id"),
            (ADLS_CLIENT_SECRET, "secret"),
            (ADLS_TENANT_ID, "tenant"),
        ];
        // A shared key needs its account name off the official hosts, and a
        // client secret needs its authority host.
        for partial in [
            &[(ADLS_ACCOUNT_KEY, "key")][..],
            &[(ADLS_ACCOUNT_NAME, "myaccount")],
            &[(ADLS_SAS_TOKEN, "")],
            &client,
        ] {
            assert_rejected(
                check("abfss", custom, partial),
                "iceberg location `abfss://fs@myaccount.dfs.example.com/warehouse/t` without explicit credentials",
            );
        }
        let mut client_with_authority = client.to_vec();
        client_with_authority.push((ADLS_AUTHORITY_HOST, "https://login.microsoftonline.com"));
        for explicit in [
            &[(ADLS_SAS_TOKEN, "sv=token")][..],
            &[(ADLS_ACCOUNT_NAME, "myaccount"), (ADLS_ACCOUNT_KEY, "key")],
            &client_with_authority,
        ] {
            check("abfss", custom, explicit).unwrap();
        }
        let authority = "https://login.example.com";
        assert_rejected(
            check("abfss", AZURE_TABLE, &[(ADLS_AUTHORITY_HOST, authority)]),
            "iceberg option `adls.authority-host` `https://login.example.com` without explicit credentials",
        );
        let mut kvs = client.to_vec();
        kvs.push((ADLS_AUTHORITY_HOST, authority));
        check("abfss", AZURE_TABLE, &kvs).unwrap();
        check("abfss", custom, &kvs).unwrap();
        check("abfss", AZURE_TABLE, &[(
            ADLS_AUTHORITY_HOST,
            "https://login.microsoftonline.com",
        )])
        .unwrap();

        for official in [
            AZURE_TABLE,
            "wasbs://fs@myaccount.blob.core.chinacloudapi.cn/t",
            "abfss://ws@onelake.dfs.fabric.microsoft.com/lakehouse/Tables/t",
        ] {
            check("abfss", official, &[]).unwrap();
        }
    }

    #[test]
    fn regions_and_gcs_credentials_are_checked() {
        for key in [S3_REGION, CLIENT_REGION, "aws_region", "region_name"] {
            assert_rejected(
                check("s3", AZURE_TABLE, &[(key, "example.com/")]),
                &format!("iceberg option `{key}`"),
            );
            check("s3", AZURE_TABLE, &[(key, "us-east-1")]).unwrap();
        }

        let external = BASE64_STANDARD.encode(r#"{"type":"external_account"}"#);
        let key = BASE64_STANDARD
            .encode(r#"{"type":"service_account","client_email":"a@b.c","private_key":"k"}"#);
        for option in [GCS_CREDENTIALS_JSON, "gcs.credentials"] {
            assert_rejected(
                check("gs", AZURE_TABLE, &[(option, &external)]),
                &format!("iceberg option `{option}`"),
            );
            check("gs", AZURE_TABLE, &[(option, &key)]).unwrap();
        }
    }

    fn azure_table(location: &str) -> Table {
        table_on(location, "abfss", &[(ADLS_SAS_TOKEN, "sv=token")])
    }

    fn table_on(location: &str, scheme: &str, kvs: &[(&str, &str)]) -> Table {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "a", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();
        let creation = TableCreation::builder()
            .name("t".to_string())
            .location(location.to_string())
            .schema(schema)
            .build();
        let metadata = TableMetadataBuilder::from_table_creation(creation)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let file_io = FileIOBuilder::new(scheme)
            .with_props(props(kvs))
            .build()
            .unwrap();
        Table::builder()
            .identifier(TableIdent::from_strs(["db", "t"]).unwrap())
            .metadata(metadata)
            .metadata_location(format!("{location}/metadata/v1.metadata.json"))
            .file_io(file_io)
            .build()
            .unwrap()
    }

    fn file_io_props(table: &Table) -> HashMap<String, String> {
        table.file_io().clone().into_builder().into_parts().1
    }

    fn secure_props(scheme: &str, kvs: &[(&str, &str)]) -> Result<HashMap<String, String>> {
        secure_file_io_props(Some(scheme), Some(AZURE_TABLE), props(kvs), false)
    }

    #[test]
    fn custom_endpoints_turn_off_default_credentials() {
        let keys = [(S3_ACCESS_KEY_ID, "ak"), (S3_SECRET_ACCESS_KEY, "sk")];
        let s3_flags = [S3_DISABLE_CONFIG_LOAD, S3_DISABLE_EC2_METADATA];
        for (endpoint, off) in [
            ("https://s3.example.com", true),
            ("x.example://s3.amazonaws.com", true),
            ("s3x://s3.amazonaws.com", true),
            ("https://s3.amazonaws.com@x.example", true),
            ("https://x.example/s3.amazonaws.com", true),
            ("https://s3.us-east-1.amazonaws.com", false),
            ("s3.us-east-1.amazonaws.com", false),
        ] {
            let mut kvs = vec![(S3_ENDPOINT, endpoint)];
            kvs.extend_from_slice(&keys);
            let checked = secure_props("s3", &kvs).unwrap();
            for flag in s3_flags {
                assert_eq!(
                    checked.get(flag).map(String::as_str),
                    off.then_some("true"),
                    "{endpoint} {flag}"
                );
            }
            // Without keys, only official endpoints are allowed.
            let res = secure_props("s3", &[(S3_ENDPOINT, endpoint)]);
            assert_eq!(res.is_ok(), !off, "{endpoint}");

            let unchecked = secure_file_io_props(Some("s3"), None, props(&kvs), true).unwrap();
            assert_eq!(unchecked, props(&kvs), "{endpoint}");
        }
        // Other storage services' options are left alone.
        let checked = secure_props("gs", &[(S3_ENDPOINT, "https://s3.example.com")]).unwrap();
        assert!(!checked.contains_key(S3_DISABLE_CONFIG_LOAD), "{checked:?}");

        let gcs_flags = [GCS_DISABLE_CONFIG_LOAD, GCS_DISABLE_VM_METADATA];
        for (endpoint, off) in [
            ("https://gcs.example.com", true),
            ("x.example://storage.googleapis.com", true),
            ("https://storage.googleapis.com", false),
        ] {
            let checked =
                secure_props("gs", &[(GCS_SERVICE_PATH, endpoint), (GCS_TOKEN, "t")]).unwrap();
            for flag in gcs_flags {
                assert_eq!(
                    checked.get(flag).map(String::as_str),
                    off.then_some("true"),
                    "{endpoint} {flag}"
                );
            }
        }
    }

    #[test]
    fn assumed_role_with_custom_s3_endpoint_needs_access_keys() {
        let endpoint = (S3_ENDPOINT, "https://s3.example.com");
        let role = (S3_ASSUME_ROLE_ARN, "arn:aws:iam::0:role/r");
        assert_rejected(
            check("s3", AZURE_TABLE, &[
                endpoint,
                role,
                (S3_DISABLE_EC2_METADATA, "true"),
                (S3_DISABLE_CONFIG_LOAD, "true"),
            ]),
            "iceberg option `s3.endpoint` `https://s3.example.com` without explicit credentials",
        );
        check("s3", AZURE_TABLE, &[
            endpoint,
            role,
            (S3_ACCESS_KEY_ID, "ak"),
            (S3_SECRET_ACCESS_KEY, "sk"),
        ])
        .unwrap();
        check("s3", AZURE_TABLE, &[
            (S3_ENDPOINT, "https://s3.us-east-1.amazonaws.com"),
            role,
        ])
        .unwrap();
    }

    #[test]
    fn gcs_credentials_are_replaced_with_the_checked_key() {
        let key = BASE64_STANDARD.encode(
            r#"{"type":"service_account","client_email":"a@b.c","private_key":"k","token_uri":"https://token.example.com"}"#,
        );
        let padded = format!(" {key}\n");
        let expected = BASE64_STANDARD
            .encode(r#"{"type":"service_account","client_email":"a@b.c","private_key":"k"}"#);
        // Only `gcs.credentials-json` counts for a custom service path:
        // iceberg-rust does not read `gcs.credentials`.
        for (option, service_path) in [
            (GCS_CREDENTIALS_JSON, "https://gcs.example.com"),
            ("gcs.credentials", "https://storage.googleapis.com"),
        ] {
            let checked =
                secure_props("gs", &[(option, &padded), (GCS_SERVICE_PATH, service_path)]).unwrap();
            assert_eq!(checked.get(option), Some(&expected), "{option}");
        }
        let checked = secure_props("gs", &[
            (GCS_CREDENTIALS_JSON, &padded),
            (GCS_SERVICE_PATH, "https://gcs.example.com"),
        ])
        .unwrap();
        for flag in [GCS_DISABLE_VM_METADATA, GCS_DISABLE_CONFIG_LOAD] {
            assert_eq!(checked.get(flag).map(String::as_str), Some("true"));
        }
        assert_rejected(
            secure_props("gs", &[
                ("gcs.credentials", &padded),
                (GCS_SERVICE_PATH, "https://gcs.example.com"),
            ])
            .map(|_| ()),
            "iceberg option `gcs.service.path`",
        );
    }

    #[test]
    fn checked_tables_get_the_file_io_overrides() {
        let key = BASE64_STANDARD
            .encode(r#"{"type":"service_account","client_email":"a@b.c","private_key":"k"}"#);
        let padded = format!(" {key}");
        let gs = [
            (GCS_SERVICE_PATH, "https://gcs.example.com"),
            (GCS_CREDENTIALS_JSON, padded.as_str()),
        ];
        let s3 = [
            (S3_ENDPOINT, "https://s3.example.com"),
            (S3_ACCESS_KEY_ID, "ak"),
            (S3_SECRET_ACCESS_KEY, "sk"),
        ];
        for (location, scheme, kvs, overrides) in [
            ("gs://bucket/t", "gs", &gs[..], [
                (GCS_CREDENTIALS_JSON, key.as_str()),
                (GCS_DISABLE_VM_METADATA, "true"),
                (GCS_DISABLE_CONFIG_LOAD, "true"),
            ]),
            ("s3://bucket/t", "s3", &s3, [
                (S3_DISABLE_EC2_METADATA, "true"),
                (S3_DISABLE_CONFIG_LOAD, "true"),
                (S3_ENDPOINT, "https://s3.example.com"),
            ]),
        ] {
            let table = checked_table(table_on(location, scheme, kvs), false).unwrap();
            let mut expected = props(kvs);
            expected.extend(props(&overrides));
            assert_eq!(file_io_props(&table), expected, "{location}");
            assert_eq!(
                table.metadata_location(),
                Some(&*format!("{location}/metadata/v1.metadata.json"))
            );

            let table = checked_table(table_on(location, scheme, kvs), true).unwrap();
            assert_eq!(file_io_props(&table), props(kvs), "{location}");
        }
    }

    #[test]
    fn azure_file_io_is_pinned_to_the_table_location_host() {
        let other_host = "abfss://fs@myaccount.dfs.example.com/warehouse/t/metadata/snap.avro";
        let same_host =
            "abfss://other@myaccount.dfs.core.windows.net/warehouse/t/metadata/snap.avro";

        // iceberg-rust derives the endpoint from each path on its own.
        let table = azure_table(AZURE_TABLE);
        table.file_io().new_input(other_host).unwrap();

        for allow_insecure in [false, true] {
            let pinned = checked_table(azure_table(AZURE_TABLE), allow_insecure).unwrap();
            let (_, props, _) = pinned.file_io().clone().into_builder().into_parts();
            assert_eq!(
                props.get(ADLS_ENDPOINT).map(String::as_str),
                Some("https://myaccount.dfs.core.windows.net")
            );
            assert!(pinned.file_io().new_input(other_host).is_err());
            pinned.file_io().new_input(same_host).unwrap();
        }

        assert_eq!(
            azure_endpoint("wasbs://c@acct.blob.core.windows.net/t").as_deref(),
            Some("https://acct.dfs.core.windows.net")
        );
        assert_eq!(azure_endpoint("s3://bucket/t"), None);
    }

    async fn memory_catalog() -> Arc<dyn Catalog> {
        Arc::new(
            MemoryCatalogBuilder::default()
                .load(
                    "memory",
                    props(&[(MEMORY_CATALOG_WAREHOUSE, "memory:///warehouse")]),
                )
                .await
                .unwrap(),
        )
    }

    fn creation(name: &str) -> TableCreation {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "a", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();
        TableCreation::builder()
            .name(name.to_string())
            .schema(schema)
            .build()
    }

    fn assert_memory_rejected(err: iceberg::Error) {
        assert!(
            err.to_string()
                .contains("insecure storage iceberg location scheme `memory`"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn catalog_checks_the_tables_it_returns() {
        let inner = memory_catalog().await;
        let strict = StoragePolicyCatalog::new(inner.clone(), false);
        let allowed = StoragePolicyCatalog::new(inner, true);

        let ns = NamespaceIdent::new("db".to_string());
        strict.create_namespace(&ns, HashMap::new()).await.unwrap();

        assert_memory_rejected(strict.create_table(&ns, creation("t1")).await.unwrap_err());

        let table = allowed.create_table(&ns, creation("t2")).await.unwrap();
        let ident = table.identifier().clone();
        allowed.load_table(&ident).await.unwrap();
        assert_memory_rejected(strict.load_table(&ident).await.unwrap_err());

        let metadata_location = table.metadata_location().unwrap().to_string();
        let copy = TableIdent::new(ns, "t3".to_string());
        assert_memory_rejected(
            strict
                .register_table(&copy, metadata_location)
                .await
                .unwrap_err(),
        );
    }

    /// Serves memory catalog tables with an `s3` file IO, adding
    /// `update_props` to the tables that `update_table` returns.
    #[derive(Debug)]
    struct S3FileIOCatalog {
        inner: Arc<dyn Catalog>,
        update_props: HashMap<String, String>,
    }

    impl S3FileIOCatalog {
        fn with_s3(table: Table, props: &HashMap<String, String>) -> iceberg::Result<Table> {
            let file_io = FileIOBuilder::new("s3").with_props(props).build()?;
            Table::builder()
                .identifier(table.identifier().clone())
                .metadata(table.metadata_ref())
                .metadata_location(table.metadata_location().unwrap())
                .file_io(file_io)
                .build()
        }
    }

    #[async_trait]
    impl Catalog for S3FileIOCatalog {
        async fn list_namespaces(
            &self,
            parent: Option<&NamespaceIdent>,
        ) -> iceberg::Result<Vec<NamespaceIdent>> {
            self.inner.list_namespaces(parent).await
        }

        async fn create_namespace(
            &self,
            namespace: &NamespaceIdent,
            properties: HashMap<String, String>,
        ) -> iceberg::Result<Namespace> {
            self.inner.create_namespace(namespace, properties).await
        }

        async fn get_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<Namespace> {
            self.inner.get_namespace(namespace).await
        }

        async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
            self.inner.namespace_exists(namespace).await
        }

        async fn update_namespace(
            &self,
            namespace: &NamespaceIdent,
            properties: HashMap<String, String>,
        ) -> iceberg::Result<()> {
            self.inner.update_namespace(namespace, properties).await
        }

        async fn drop_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
            self.inner.drop_namespace(namespace).await
        }

        async fn list_tables(
            &self,
            namespace: &NamespaceIdent,
        ) -> iceberg::Result<Vec<TableIdent>> {
            self.inner.list_tables(namespace).await
        }

        async fn create_table(
            &self,
            namespace: &NamespaceIdent,
            creation: TableCreation,
        ) -> iceberg::Result<Table> {
            let table = self.inner.create_table(namespace, creation).await?;
            Self::with_s3(table, &HashMap::new())
        }

        async fn load_table(&self, table: &TableIdent) -> iceberg::Result<Table> {
            Self::with_s3(self.inner.load_table(table).await?, &HashMap::new())
        }

        async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
            self.inner.drop_table(table).await
        }

        async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
            self.inner.table_exists(table).await
        }

        async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> iceberg::Result<()> {
            self.inner.rename_table(src, dest).await
        }

        async fn register_table(
            &self,
            table: &TableIdent,
            metadata_location: String,
        ) -> iceberg::Result<Table> {
            let table = self.inner.register_table(table, metadata_location).await?;
            Self::with_s3(table, &self.update_props)
        }

        async fn update_table(&self, commit: TableCommit) -> iceberg::Result<Table> {
            Self::with_s3(self.inner.update_table(commit).await?, &self.update_props)
        }
    }

    #[tokio::test]
    async fn catalog_checks_committed_and_registered_tables() {
        let inner = Arc::new(S3FileIOCatalog {
            inner: memory_catalog().await,
            update_props: props(&[(S3_ENDPOINT, "http://127.0.0.1:9000")]),
        });
        let strict = StoragePolicyCatalog::new(inner, false);
        let ns = NamespaceIdent::new("db".to_string());
        strict.create_namespace(&ns, HashMap::new()).await.unwrap();
        let table = strict.create_table(&ns, creation("t")).await.unwrap();

        let tx = Transaction::new(&table);
        let tx = tx
            .update_table_properties()
            .set("k".to_string(), "v".to_string())
            .apply(tx)
            .unwrap();
        let err = tx.commit(&strict).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("insecure storage iceberg option `s3.endpoint` over http"),
            "{err}"
        );

        let metadata_location = table.metadata_location().unwrap().to_string();
        let copy = TableIdent::new(ns, "copy".to_string());
        let err = strict
            .register_table(&copy, metadata_location)
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("insecure storage iceberg option `s3.endpoint` over http"),
            "{err}"
        );
    }
}
