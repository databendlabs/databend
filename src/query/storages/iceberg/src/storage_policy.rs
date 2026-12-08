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
use iceberg::Catalog;
use iceberg::Namespace;
use iceberg::NamespaceIdent;
use iceberg::TableCommit;
use iceberg::TableCreation;
use iceberg::TableIdent;
use iceberg::table::Table;

/// File IO schemes served from the query node itself, or over plain HTTP.
const INSECURE_SCHEMES: [&str; 5] = ["", "file", "memory", "abfs", "wasb"];

/// File IO properties that name a service endpoint.
const ENDPOINT_PROPS: [&str; 4] = [
    "s3.endpoint",
    "oss.endpoint",
    "gcs.service.path",
    "adls.authority-host",
];

/// Rejects a file IO scheme or endpoint that is not allowed for external
/// storage, unless `allow_insecure` is set.
pub(crate) fn ensure_secure_file_io(
    scheme: Option<&str>,
    props: &HashMap<String, String>,
    allow_insecure: bool,
) -> Result<()> {
    if allow_insecure {
        return Ok(());
    }
    if let Some(scheme) = scheme.filter(|s| INSECURE_SCHEMES.contains(s)) {
        return Err(insecure(&format!("iceberg location scheme `{scheme}`")));
    }
    let plain_http = |key: &&str| {
        props
            .get(*key)
            .is_some_and(|v| v.trim_start().to_ascii_lowercase().starts_with("http://"))
    };
    if let Some(key) = ENDPOINT_PROPS.into_iter().find(plain_http) {
        return Err(insecure(&format!("iceberg option `{key}` over http")));
    }
    Ok(())
}

fn insecure(what: &str) -> ErrorCode {
    ErrorCode::StorageInsecure(format!(
        "insecure storage {what} is not allowed, set storage.allow_insecure to enable it"
    ))
}

fn ensure_secure_table(table: &Table, allow_insecure: bool) -> Result<()> {
    let (scheme, props, _) = table.file_io().clone().into_builder().into_parts();
    ensure_secure_file_io(Some(&scheme), &props, allow_insecure)
}

/// Checks every table the inner catalog returns, so tables the catalog server
/// describes, and tables iceberg-rust reloads while committing, follow the
/// same storage policy as the catalog options.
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
        ensure_secure_table(&table, self.allow_insecure)
            .map_err(|err| iceberg::Error::new(iceberg::ErrorKind::DataInvalid, err.message()))?;
        Ok(table)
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
    use iceberg::CatalogBuilder;
    use iceberg::memory::MEMORY_CATALOG_WAREHOUSE;
    use iceberg::memory::MemoryCatalogBuilder;
    use iceberg::spec::NestedField;
    use iceberg::spec::PrimitiveType;
    use iceberg::spec::Schema;
    use iceberg::spec::Type;

    use super::*;

    fn props(kvs: &[(&str, &str)]) -> HashMap<String, String> {
        kvs.iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn assert_insecure(res: Result<()>, what: &str) {
        let err = res.expect_err(what);
        assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE, "{what}: {err}");
        assert!(err.message().contains(what), "{what}: {err}");
    }

    #[test]
    fn local_and_plain_http_schemes_need_allow_insecure() {
        let none = HashMap::new();
        for scheme in ["", "file", "memory", "abfs", "wasb"] {
            assert_insecure(
                ensure_secure_file_io(Some(scheme), &none, false),
                &format!("iceberg location scheme `{scheme}`"),
            );
            ensure_secure_file_io(Some(scheme), &none, true).unwrap();
        }
        for scheme in ["s3", "s3a", "gs", "gcs", "oss", "abfss", "wasbs"] {
            ensure_secure_file_io(Some(scheme), &none, false).unwrap();
        }
        ensure_secure_file_io(None, &none, false).unwrap();
    }

    #[test]
    fn plain_http_endpoints_need_allow_insecure() {
        for key in ENDPOINT_PROPS {
            for value in ["http://127.0.0.1:9000", " HTTP://minio:9000"] {
                let p = props(&[(key, value)]);
                assert_insecure(
                    ensure_secure_file_io(Some("s3"), &p, false),
                    &format!("iceberg option `{key}` over http"),
                );
                ensure_secure_file_io(Some("s3"), &p, true).unwrap();
            }
            for value in ["https://s3.amazonaws.com", "s3.amazonaws.com", ""] {
                ensure_secure_file_io(Some("s3"), &props(&[(key, value)]), false).unwrap();
            }
        }
        // Only endpoint options are checked.
        ensure_secure_file_io(Some("s3"), &props(&[("uri", "http://127.0.0.1")]), false).unwrap();
    }

    #[tokio::test]
    async fn catalog_checks_the_tables_it_returns() {
        let inner: Arc<dyn Catalog> = Arc::new(
            MemoryCatalogBuilder::default()
                .load(
                    "memory",
                    props(&[(MEMORY_CATALOG_WAREHOUSE, "memory:///warehouse")]),
                )
                .await
                .unwrap(),
        );
        let strict = StoragePolicyCatalog::new(inner.clone(), false);
        let allowed = StoragePolicyCatalog::new(inner, true);

        let ns = NamespaceIdent::new("db".to_string());
        strict.create_namespace(&ns, HashMap::new()).await.unwrap();
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "a", Type::Primitive(PrimitiveType::Int)).into(),
            ])
            .build()
            .unwrap();
        let creation = |name: &str| {
            TableCreation::builder()
                .name(name.to_string())
                .schema(schema.clone())
                .build()
        };

        let err = strict.create_table(&ns, creation("t1")).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("insecure storage iceberg location scheme `memory`"),
            "{err}"
        );

        allowed.create_table(&ns, creation("t2")).await.unwrap();
        let ident = TableIdent::new(ns, "t2".to_string());
        allowed.load_table(&ident).await.unwrap();
        let err = strict.load_table(&ident).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("insecure storage iceberg location scheme `memory`"),
            "{err}"
        );
    }
}
