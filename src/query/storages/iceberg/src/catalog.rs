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

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use databend_common_ast::ast::Engine;
use databend_common_base::http_client::HttpClient;
use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::catalog::CatalogCreator;
use databend_common_catalog::catalog::StorageDescription;
use databend_common_catalog::database::Database;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_args::TableArgs;
use databend_common_catalog::table_context::TableContext;
use databend_common_catalog::table_function::TableFunction;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::KeyWithTenant;
use databend_common_meta_app::principal::UDTFServer;
use databend_common_meta_app::schema::CatalogInfo;
use databend_common_meta_app::schema::CatalogOption;
use databend_common_meta_app::schema::CommitTableMetaReply;
use databend_common_meta_app::schema::CommitTableMetaReq;
use databend_common_meta_app::schema::CreateDatabaseReply;
use databend_common_meta_app::schema::CreateDatabaseReq;
use databend_common_meta_app::schema::CreateDictionaryReply;
use databend_common_meta_app::schema::CreateDictionaryReq;
use databend_common_meta_app::schema::CreateLockRevReply;
use databend_common_meta_app::schema::CreateLockRevReq;
use databend_common_meta_app::schema::CreateSequenceReply;
use databend_common_meta_app::schema::CreateSequenceReq;
use databend_common_meta_app::schema::CreateTableIndexReq;
use databend_common_meta_app::schema::CreateTableReply;
use databend_common_meta_app::schema::CreateTableReq;
use databend_common_meta_app::schema::DatabaseId;
use databend_common_meta_app::schema::DeleteLockRevReq;
use databend_common_meta_app::schema::DictionaryMeta;
use databend_common_meta_app::schema::DropDatabaseReply;
use databend_common_meta_app::schema::DropDatabaseReq;
use databend_common_meta_app::schema::DropSequenceReply;
use databend_common_meta_app::schema::DropSequenceReq;
use databend_common_meta_app::schema::DropTableByIdReq;
use databend_common_meta_app::schema::DropTableIndexReq;
use databend_common_meta_app::schema::DropTableReply;
use databend_common_meta_app::schema::ExtendLockRevReq;
use databend_common_meta_app::schema::GetAutoIncrementNextValueReply;
use databend_common_meta_app::schema::GetAutoIncrementNextValueReq;
use databend_common_meta_app::schema::GetDictionaryReply;
use databend_common_meta_app::schema::GetSequenceNextValueReply;
use databend_common_meta_app::schema::GetSequenceNextValueReq;
use databend_common_meta_app::schema::GetSequenceReply;
use databend_common_meta_app::schema::GetSequenceReq;
use databend_common_meta_app::schema::GetTableCopiedFileReply;
use databend_common_meta_app::schema::GetTableCopiedFileReq;
use databend_common_meta_app::schema::IcebergCatalogOption;
use databend_common_meta_app::schema::ListDictionaryReq;
use databend_common_meta_app::schema::ListLockRevReq;
use databend_common_meta_app::schema::ListLocksReq;
use databend_common_meta_app::schema::ListSequencesReply;
use databend_common_meta_app::schema::ListSequencesReq;
use databend_common_meta_app::schema::LockInfo;
use databend_common_meta_app::schema::LockMeta;
use databend_common_meta_app::schema::MVDefinition;
use databend_common_meta_app::schema::RenameDatabaseReply;
use databend_common_meta_app::schema::RenameDatabaseReq;
use databend_common_meta_app::schema::RenameDictionaryReq;
use databend_common_meta_app::schema::RenameTableReply;
use databend_common_meta_app::schema::RenameTableReq;
use databend_common_meta_app::schema::SetTableColumnMaskPolicyReply;
use databend_common_meta_app::schema::SetTableColumnMaskPolicyReq;
use databend_common_meta_app::schema::SetTableRowAccessPolicyReply;
use databend_common_meta_app::schema::SetTableRowAccessPolicyReq;
use databend_common_meta_app::schema::SwapTableReply;
use databend_common_meta_app::schema::SwapTableReq;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::TableMeta;
use databend_common_meta_app::schema::TruncateTableReply;
use databend_common_meta_app::schema::TruncateTableReq;
use databend_common_meta_app::schema::UndropDatabaseReply;
use databend_common_meta_app::schema::UndropDatabaseReq;
use databend_common_meta_app::schema::UndropTableReq;
use databend_common_meta_app::schema::UpsertTableOptionReply;
use databend_common_meta_app::schema::UpsertTableOptionReq;
use databend_common_meta_app::schema::database_name_ident::DatabaseNameIdent;
use databend_common_meta_app::schema::dictionary_name_ident::DictionaryNameIdent;
use databend_common_meta_app::tenant::Tenant;
use databend_common_storage::StorageSecurityRegistry;
use databend_common_storage::external_catalog_policy::CloudService;
use databend_common_storage::external_catalog_policy::ensure_catalog_https;
use databend_common_storage::external_catalog_policy::ensure_default_credentials_endpoint;
use databend_common_users::GrantObjectVisibilityChecker;
use databend_meta_client::types::MetaId;
use databend_meta_client::types::SeqV;
use educe::Educe;
use iceberg::CatalogBuilder;
use iceberg::NamespaceIdent;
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

use crate::IcebergTable;
use crate::database::IcebergDatabase;
use crate::storage_policy::StoragePolicyCatalog;
use crate::storage_policy::azure_endpoint;
use crate::storage_policy::ensure_secure_file_io;
use crate::storage_policy::file_io_overrides;

pub const ICEBERG_CATALOG: &str = "iceberg";

#[derive(Debug)]
pub struct IcebergMutableCreator;

impl CatalogCreator for IcebergMutableCreator {
    fn try_create(&self, info: Arc<CatalogInfo>) -> Result<Arc<dyn Catalog>> {
        let catalog: Arc<dyn Catalog> = Arc::new(IcebergMutableCatalog::try_create(info)?);
        Ok(catalog)
    }
}

fn trim_props(
    raw: &std::collections::HashMap<String, String>,
) -> std::collections::HashMap<String, String> {
    raw.iter()
        .map(|(k, v)| (k.trim_matches('"').to_string(), v.clone()))
        .collect()
}

fn validate_s3_credentials(props: &std::collections::HashMap<String, String>) -> Result<()> {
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
fn with_s3_file_io_aliases(
    raw: &std::collections::HashMap<String, String>,
) -> Result<std::collections::HashMap<String, String>> {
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
fn glue_file_io_props(address: &str, props: &HashMap<String, String>) -> HashMap<String, String> {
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
fn ensure_secure_catalog_option(opt: &IcebergCatalogOption, allow_insecure: bool) -> Result<()> {
    if allow_insecure {
        return Ok(());
    }
    match opt {
        IcebergCatalogOption::Hms(hms) => ensure_secure_file_io(
            Some(&warehouse_scheme(&hms.warehouse)),
            Some(&hms.warehouse),
            &trim_props(&hms.props),
            false,
        ),
        IcebergCatalogOption::Glue(glue) => {
            let props = trim_props(&glue.props);
            ensure_secure_aws_client(&glue.address, &props)?;
            ensure_secure_file_io(
                Some(&warehouse_scheme(&glue.warehouse)),
                Some(&glue.warehouse),
                &glue_file_io_props(&glue.address, &props),
                false,
            )
        }
        IcebergCatalogOption::Rest(rest) => {
            let scheme = rest_warehouse_scheme(&rest.warehouse);
            let location = scheme.as_ref().map(|_| rest.warehouse.as_str());
            ensure_secure_file_io(scheme.as_deref(), location, &trim_props(&rest.props), false)
        }
        IcebergCatalogOption::Storage(s) => {
            // An invalid credential setup is reported when building the catalog.
            let props = with_s3_file_io_aliases(&s.props).unwrap_or_else(|_| trim_props(&s.props));
            ensure_secure_aws_client(&s.address, &props)?;
            ensure_secure_file_io(Some("s3"), None, &props, false)
        }
    }
}

/// The options the iceberg-rust catalog builder of `opt` gets. Without
/// `allow_insecure`, the file IO options get [`file_io_overrides`], as table
/// file IO options do.
fn catalog_props(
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
    // Trick
    //
    // Our parser doesn't allow users to write `s3.region` in options. Instead, users must use
    // `"s3.region"`, but it's stored as is. We need to remove the quotes here.
    //
    // We only do this while building catalog so this won't affect existing catalogs.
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
            // Glue builds its file IO options from these, see
            // `glue_file_io_props`.
            let file_io_props = glue_file_io_props(&glue.address, &props);
            let scheme = warehouse_scheme(&glue.warehouse);
            let mut props = with_overrides(Some(&scheme), &file_io_props, props)?;
            props.insert("uri".to_string(), glue.address.clone());
            props.insert("warehouse".to_string(), glue.warehouse.clone());
            props
        }
        IcebergCatalogOption::Storage(s) => {
            // S3Tables uses aws_* keys for the AWS SDK client, while its
            // FileIO path expects iceberg s3.* keys. Keep the AWS keys and
            // add missing s3.* aliases for file access.
            let props = with_s3_file_io_aliases(&s.props)?;
            let mut props = with_overrides(Some("s3"), &props, props.clone())?;
            props.insert("endpoint_url".to_string(), s.address.clone());
            props.insert("table_bucket_arn".to_string(), s.table_bucket_arn.clone());
            props
        }
    };
    Ok(props)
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

/// - Instances of `Database` are created from reading subdirectories of
///   Iceberg table
/// - Table metadata are saved in external Iceberg storage
#[derive(Clone, Educe)]
#[educe(Debug)]
pub struct IcebergMutableCatalog {
    /// info of this iceberg table.
    info: Arc<CatalogInfo>,

    /// iceberg catalogs, or why the storage policy rejects the catalog
    /// options. The error is returned on use, so that listing catalogs and
    /// dropping this one keep working.
    ctl: std::result::Result<Arc<dyn iceberg::Catalog>, ErrorCode>,
}

impl IcebergMutableCatalog {
    /// create a new iceberg catalog from the endpoint_address
    #[fastrace::trace]
    pub fn try_create(info: Arc<CatalogInfo>) -> Result<Self> {
        Self::try_create_with(info, StorageSecurityRegistry::allow_insecure())
    }

    fn try_create_with(info: Arc<CatalogInfo>, allow_insecure: bool) -> Result<Self> {
        let opt = match &info.meta.catalog_option {
            CatalogOption::Iceberg(opt) => opt,
            _ => unreachable!(
                "trying to create iceberg catalog from other catalog, must be an internal bug"
            ),
        };

        let ctl = match ensure_secure_catalog_option(opt, allow_insecure) {
            Ok(()) => {
                let ctl = Self::build_catalog(&info, opt, allow_insecure)?;
                Ok(Arc::new(StoragePolicyCatalog::new(ctl, allow_insecure))
                    as Arc<dyn iceberg::Catalog>)
            }
            Err(err) => Err(ErrorCode::StorageInsecure(format!(
                "iceberg catalog `{}`: {}",
                info.name_ident.catalog_name,
                err.message()
            ))),
        };
        Ok(Self { info, ctl })
    }

    fn build_catalog(
        info: &CatalogInfo,
        opt: &IcebergCatalogOption,
        allow_insecure: bool,
    ) -> Result<Arc<dyn iceberg::Catalog>> {
        let name = &info.name_ident.catalog_name;
        let props = catalog_props(opt, allow_insecure)?;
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
                let ctl = databend_common_base::runtime::block_on(
                    RestCatalogBuilder::default()
                        .with_client(client.inner())
                        .load(name, props),
                )
                .map_err(|err| {
                    ErrorCode::BadArguments(format!("Iceberg build rest catalog failed: {err:?}"))
                })?;
                Arc::new(ctl)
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
        Ok(ctl)
    }

    /// Get the iceberg catalog.
    pub fn iceberg_catalog(&self) -> Result<Arc<dyn iceberg::Catalog>> {
        self.ctl.clone()
    }
}

#[async_trait]
impl Catalog for IcebergMutableCatalog {
    fn name(&self) -> String {
        self.info.name_ident.catalog_name.clone()
    }
    fn info(&self) -> Arc<CatalogInfo> {
        self.info.clone()
    }

    fn support_partition(&self) -> bool {
        true
    }

    fn is_external(&self) -> bool {
        true
    }

    fn disable_table_info_refresh(self: Arc<Self>) -> Result<Arc<dyn Catalog>> {
        Ok(self)
    }

    #[fastrace::trace]
    #[async_backtrace::framed]
    async fn get_database(&self, tenant: &Tenant, db_name: &str) -> Result<Arc<dyn Database>> {
        let c = self.exists_database(tenant, db_name).await?;
        if !c {
            return Err(ErrorCode::UnknownDatabase(db_name.to_string()));
        }
        Ok(Arc::new(IcebergDatabase::create(self.clone(), db_name)))
    }

    async fn list_databases_history(&self, _tenant: &Tenant) -> Result<Vec<Arc<dyn Database>>> {
        unimplemented!()
    }

    #[async_backtrace::framed]
    async fn list_databases(&self, _tenant: &Tenant) -> Result<Vec<Arc<dyn Database>>> {
        let db_names = self
            .iceberg_catalog()?
            .list_namespaces(None)
            .await
            .map_err(|err| {
                ErrorCode::Internal(format!("Iceberg catalog load database failed: {err:?}"))
            })?;
        let mut dbs = Vec::new();
        for db_name in db_names {
            let db = Arc::new(IcebergDatabase::create(
                self.clone(),
                &db_name.to_url_string(),
            )) as Arc<dyn Database>;
            dbs.push(db);
        }
        Ok(dbs)
    }

    #[async_backtrace::framed]
    async fn create_database(&self, req: CreateDatabaseReq) -> Result<CreateDatabaseReply> {
        if self
            .exists_database(req.name_ident.tenant(), req.name_ident.name())
            .await?
        {
            if !req.override_existing {
                return Ok(CreateDatabaseReply {
                    db_id: DatabaseId::new(0),
                    created: false,
                });
            }

            self.drop_database(DropDatabaseReq {
                if_exists: true,
                name_ident: req.name_ident.clone(),
            })
            .await?;
        }

        let ns = NamespaceIdent::new(req.name_ident.name().to_owned());
        let _ = self
            .iceberg_catalog()?
            .create_namespace(&ns, Default::default())
            .await
            .map_err(|err| {
                ErrorCode::Internal(format!(
                    "Iceberg create database {} failed: {err:?}",
                    req.name_ident.name()
                ))
            })?;

        Ok(CreateDatabaseReply {
            db_id: DatabaseId::new(0),
            created: true,
        })
    }

    #[async_backtrace::framed]
    async fn exists_database(&self, _tenant: &Tenant, db_name: &str) -> Result<bool> {
        let db_names = self
            .iceberg_catalog()?
            .list_namespaces(None)
            .await
            .map_err(|err| {
                ErrorCode::Internal(format!("Iceberg catalog load database failed: {err:?}"))
            })?;
        Ok(db_names.iter().any(|name| name.to_url_string() == db_name))
    }

    #[async_backtrace::framed]
    async fn drop_database(&self, req: DropDatabaseReq) -> Result<DropDatabaseReply> {
        let ns = NamespaceIdent::new(req.name_ident.name().to_owned());
        if req.if_exists
            && !self
                .exists_database(req.name_ident.tenant(), req.name_ident.name())
                .await?
        {
            return Ok(DropDatabaseReply { db_id: 0 });
        }

        let _ = self
            .iceberg_catalog()?
            .drop_namespace(&ns)
            .await
            .map_err(|err| {
                ErrorCode::Internal(format!(
                    "Iceberg drop database {} failed: {err:?}",
                    req.name_ident.name()
                ))
            })?;
        Ok(DropDatabaseReply { db_id: 0 })
    }

    #[async_backtrace::framed]
    async fn undrop_database(&self, _req: UndropDatabaseReq) -> Result<UndropDatabaseReply> {
        unimplemented!()
    }

    #[async_backtrace::framed]
    async fn rename_database(&self, _req: RenameDatabaseReq) -> Result<RenameDatabaseReply> {
        unimplemented!()
    }

    fn get_table_by_info(&self, table_info: &TableInfo) -> Result<Arc<dyn Table>> {
        let table = IcebergTable::try_create(table_info.clone())?;
        Ok(table.into())
    }

    #[async_backtrace::framed]
    async fn get_table_meta_by_id(&self, _table_id: MetaId) -> Result<Option<SeqV<TableMeta>>> {
        unimplemented!()
    }

    async fn get_mv_definition(
        &self,
        _tenant: &Tenant,
        _mv_id: u64,
    ) -> Result<Option<SeqV<MVDefinition>>> {
        Err(ErrorCode::Unimplemented(
            "ICEBERG catalog does not support materialized-view definitions",
        ))
    }

    async fn mget_table_names_by_ids(
        &self,
        _tenant: &Tenant,
        _table_ids: &[MetaId],
        _get_dropped_table: bool,
    ) -> Result<Vec<Option<String>>> {
        Err(ErrorCode::Unimplemented(
            "Cannot get tables name by ids in ICEBERG catalog",
        ))
    }

    #[async_backtrace::framed]
    async fn get_table_name_by_id(&self, _table_id: MetaId) -> Result<Option<String>> {
        Err(ErrorCode::Unimplemented(
            "Cannot get table name by id in ICEBERG catalog",
        ))
    }

    #[async_backtrace::framed]
    async fn get_db_name_by_id(&self, _table_id: MetaId) -> Result<String> {
        Err(ErrorCode::Unimplemented(
            "Cannot get db name by id in ICEBERG catalog",
        ))
    }
    async fn mget_databases(
        &self,
        _tenant: &Tenant,
        db_names: &[DatabaseNameIdent],
    ) -> Result<Vec<Arc<dyn Database>>> {
        Ok(db_names
            .iter()
            .map(|db_name| {
                Arc::new(IcebergDatabase::create(
                    self.clone(),
                    db_name.database_name(),
                )) as Arc<dyn Database>
            })
            .collect())
    }

    async fn mget_database_names_by_ids(
        &self,
        _tenant: &Tenant,
        _db_ids: &[MetaId],
    ) -> Result<Vec<Option<String>>> {
        Err(ErrorCode::Unimplemented(
            "Cannot get dbs name by ids in ICEBERG catalog",
        ))
    }

    #[fastrace::trace]
    #[async_backtrace::framed]
    async fn get_table(
        &self,
        tenant: &Tenant,
        db_name: &str,
        table_name: &str,
    ) -> Result<Arc<dyn Table>> {
        let db = self.get_database(tenant, db_name).await?;
        db.get_table(table_name).await
    }

    async fn mget_tables(
        &self,
        tenant: &Tenant,
        db_name: &str,
        table_names: &[String],
    ) -> Result<Vec<Arc<dyn Table>>> {
        let db = self.get_database(tenant, db_name).await?;
        db.mget_tables(table_names).await
    }

    #[async_backtrace::framed]
    async fn list_tables(&self, tenant: &Tenant, db_name: &str) -> Result<Vec<Arc<dyn Table>>> {
        let db = self.get_database(tenant, db_name).await?;
        db.list_tables().await
    }

    #[async_backtrace::framed]
    async fn list_tables_names(&self, tenant: &Tenant, db_name: &str) -> Result<Vec<String>> {
        let db = self.get_database(tenant, db_name).await?;
        db.list_tables_names().await
    }

    async fn get_table_history(
        &self,
        _tenant: &Tenant,
        _db_name: &str,
        _table_name: &str,
    ) -> Result<Vec<Arc<dyn Table>>> {
        unimplemented!()
    }

    #[async_backtrace::framed]
    async fn list_tables_history(
        &self,
        _tenant: &Tenant,
        _db_name: &str,
    ) -> Result<Vec<Arc<dyn Table>>> {
        unimplemented!()
    }

    #[async_backtrace::framed]
    async fn create_table(&self, req: CreateTableReq) -> Result<CreateTableReply> {
        let db = self
            .get_database(&req.name_ident.tenant, &req.name_ident.db_name)
            .await?;
        db.create_table(req).await
    }

    #[async_backtrace::framed]
    async fn drop_table_by_id(&self, req: DropTableByIdReq) -> Result<DropTableReply> {
        let db = self.get_database(&req.tenant, &req.db_name).await?;
        db.drop_table_by_id(req).await
    }

    #[async_backtrace::framed]
    async fn undrop_table(&self, _req: UndropTableReq) -> Result<()> {
        unimplemented!()
    }

    #[async_backtrace::framed]
    async fn commit_table_meta(&self, _req: CommitTableMetaReq) -> Result<CommitTableMetaReply> {
        unimplemented!()
    }

    #[async_backtrace::framed]
    async fn rename_table(&self, req: RenameTableReq) -> Result<RenameTableReply> {
        if req.if_exists
            && !self
                .exists_table(req.tenant(), req.db_name(), req.table_name())
                .await?
        {
            return Ok(RenameTableReply { table_id: 0 });
        }

        let src = NamespaceIdent::new(req.db_name().to_owned());
        let src_table = iceberg::TableIdent::new(src, req.table_name().to_owned());

        let dst = NamespaceIdent::new(req.new_db_name.clone());
        let dst_table = iceberg::TableIdent::new(dst, req.new_table_name.clone());
        self.iceberg_catalog()?
            .rename_table(&src_table, &dst_table)
            .await
            .map_err(|err| {
                ErrorCode::BadArguments(format!("Iceberg rename table failed: {err:?}"))
            })?;
        return Ok(RenameTableReply { table_id: 0 });
    }

    #[async_backtrace::framed]
    async fn swap_table(&self, _req: SwapTableReq) -> Result<SwapTableReply> {
        unimplemented!()
    }

    #[async_backtrace::framed]
    async fn exists_table(&self, tenant: &Tenant, db_name: &str, table_name: &str) -> Result<bool> {
        let db = self.get_database(tenant, db_name).await?;
        match db.get_table(table_name).await {
            Ok(_) => Ok(true),
            Err(e) => match e.code() {
                ErrorCode::UNKNOWN_TABLE => Ok(false),
                _ => Err(e),
            },
        }
    }

    #[async_backtrace::framed]
    async fn upsert_table_option(
        &self,
        _tenant: &Tenant,
        _db_name: &str,
        _req: UpsertTableOptionReq,
    ) -> Result<UpsertTableOptionReply> {
        unimplemented!()
    }

    #[async_backtrace::framed]
    async fn set_table_column_mask_policy(
        &self,
        _req: SetTableColumnMaskPolicyReq,
    ) -> Result<SetTableColumnMaskPolicyReply> {
        unimplemented!()
    }

    #[async_backtrace::framed]
    async fn set_table_row_access_policy(
        &self,
        _req: SetTableRowAccessPolicyReq,
    ) -> Result<SetTableRowAccessPolicyReply> {
        unimplemented!()
    }

    #[async_backtrace::framed]
    async fn create_table_index(&self, _req: CreateTableIndexReq) -> Result<()> {
        unimplemented!()
    }

    #[async_backtrace::framed]
    async fn drop_table_index(&self, _req: DropTableIndexReq) -> Result<()> {
        unimplemented!()
    }

    #[async_backtrace::framed]
    async fn get_table_copied_file_info(
        &self,
        _tenant: &Tenant,
        _db_name: &str,
        _req: GetTableCopiedFileReq,
    ) -> Result<GetTableCopiedFileReply> {
        unimplemented!()
    }

    #[async_backtrace::framed]
    async fn truncate_table(
        &self,
        _table_info: &TableInfo,
        _req: TruncateTableReq,
    ) -> Result<TruncateTableReply> {
        unimplemented!()
    }

    #[async_backtrace::framed]
    async fn list_lock_revisions(&self, _req: ListLockRevReq) -> Result<Vec<(u64, LockMeta)>> {
        unimplemented!()
    }

    #[async_backtrace::framed]
    async fn create_lock_revision(&self, _req: CreateLockRevReq) -> Result<CreateLockRevReply> {
        unimplemented!()
    }

    #[async_backtrace::framed]
    async fn extend_lock_revision(&self, _req: ExtendLockRevReq) -> Result<()> {
        unimplemented!()
    }

    #[async_backtrace::framed]
    async fn delete_lock_revision(&self, _req: DeleteLockRevReq) -> Result<()> {
        unimplemented!()
    }

    #[async_backtrace::framed]
    async fn list_locks(&self, _req: ListLocksReq) -> Result<Vec<LockInfo>> {
        unimplemented!()
    }

    /// Table function
    // Get function by name.
    fn get_table_function(
        &self,
        _func_name: &str,
        _tbl_args: TableArgs,
    ) -> Result<Arc<dyn TableFunction>> {
        unimplemented!()
    }

    // List all table functions' names.
    fn list_table_functions(&self) -> Vec<String> {
        vec![]
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    // Get table engines
    fn get_table_engines(&self) -> Vec<StorageDescription> {
        vec![]
    }

    fn default_table_engine(&self) -> Engine {
        Engine::Iceberg
    }

    async fn create_sequence(&self, _req: CreateSequenceReq) -> Result<CreateSequenceReply> {
        unimplemented!()
    }
    async fn get_sequence(
        &self,
        _req: GetSequenceReq,
        _visibility_checker: &Option<Arc<GrantObjectVisibilityChecker>>,
    ) -> Result<GetSequenceReply> {
        unimplemented!()
    }
    async fn list_sequences(&self, _req: ListSequencesReq) -> Result<ListSequencesReply> {
        unimplemented!()
    }

    async fn get_sequence_next_value(
        &self,
        _req: GetSequenceNextValueReq,
        _visibility_checker: &Option<Arc<GrantObjectVisibilityChecker>>,
    ) -> Result<GetSequenceNextValueReply> {
        unimplemented!()
    }

    async fn drop_sequence(&self, _req: DropSequenceReq) -> Result<DropSequenceReply> {
        unimplemented!()
    }

    /// Dictionary
    #[async_backtrace::framed]
    async fn create_dictionary(&self, _req: CreateDictionaryReq) -> Result<CreateDictionaryReply> {
        unimplemented!()
    }

    #[async_backtrace::framed]
    async fn drop_dictionary(
        &self,
        _dict_ident: DictionaryNameIdent,
    ) -> Result<Option<SeqV<DictionaryMeta>>> {
        unimplemented!()
    }

    #[async_backtrace::framed]
    async fn get_dictionary(
        &self,
        _req: DictionaryNameIdent,
    ) -> Result<Option<GetDictionaryReply>> {
        unimplemented!()
    }

    #[async_backtrace::framed]
    async fn list_dictionaries(
        &self,
        _req: ListDictionaryReq,
    ) -> Result<Vec<(String, DictionaryMeta)>> {
        unimplemented!()
    }

    async fn rename_dictionary(&self, _req: RenameDictionaryReq) -> Result<()> {
        unimplemented!()
    }

    async fn get_autoincrement_next_value(
        &self,
        _req: GetAutoIncrementNextValueReq,
    ) -> Result<GetAutoIncrementNextValueReply> {
        unimplemented!()
    }

    fn transform_udtf_as_table_function(
        &self,
        _ctx: &dyn TableContext,
        _table_args: &TableArgs,
        _udtf: UDTFServer,
        _func_name: &str,
    ) -> Result<Arc<dyn TableFunction>> {
        unimplemented!()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use chrono::Utc;
    use databend_common_catalog::catalog::Catalog;
    use databend_common_exception::ErrorCode;
    use databend_common_exception::Result;
    use databend_common_meta_app::schema::CatalogInfo;
    use databend_common_meta_app::schema::CatalogMeta;
    use databend_common_meta_app::schema::CatalogOption;
    use databend_common_meta_app::schema::IcebergCatalogOption;
    use databend_common_meta_app::schema::IcebergGlueCatalogOption;
    use databend_common_meta_app::schema::IcebergHmsCatalogOption;
    use databend_common_meta_app::schema::IcebergRestCatalogOption;
    use databend_common_meta_app::schema::IcebergStorageCatalogOption;
    use databend_common_meta_app::schema::catalog_id_ident::CatalogId;
    use databend_common_meta_app::schema::catalog_name_ident::CatalogNameIdent;
    use databend_common_meta_app::tenant::Tenant;

    use super::IcebergMutableCatalog;
    use super::catalog_props;
    use super::ensure_secure_catalog_option;
    use super::with_s3_file_io_aliases;

    fn kvs(props: &[(&str, &str)]) -> HashMap<String, String> {
        props
            .iter()
            .map(|(k, v)| (format!("\"{k}\""), v.to_string()))
            .collect()
    }

    fn hms(warehouse: &str, props: &[(&str, &str)]) -> IcebergCatalogOption {
        IcebergCatalogOption::Hms(IcebergHmsCatalogOption {
            address: "127.0.0.1:9083".to_string(),
            warehouse: warehouse.to_string(),
            props: kvs(props),
        })
    }

    const GLUE: &str = "https://glue.us-east-1.amazonaws.com";

    fn glue(address: &str, warehouse: &str, props: &[(&str, &str)]) -> IcebergCatalogOption {
        IcebergCatalogOption::Glue(IcebergGlueCatalogOption {
            address: address.to_string(),
            warehouse: warehouse.to_string(),
            props: kvs(props),
        })
    }

    fn rest(warehouse: &str) -> IcebergCatalogOption {
        IcebergCatalogOption::Rest(IcebergRestCatalogOption {
            uri: "http://127.0.0.1:8181".to_string(),
            warehouse: warehouse.to_string(),
            props: HashMap::new(),
        })
    }

    fn storage(address: &str, props: &[(&str, &str)]) -> IcebergCatalogOption {
        IcebergCatalogOption::Storage(IcebergStorageCatalogOption {
            address: address.to_string(),
            table_bucket_arn: "arn:aws:s3tables:us-east-1:0:bucket/b".to_string(),
            props: kvs(props),
        })
    }

    const AWS_KEYS: [(&str, &str); 2] =
        [("aws_access_key_id", "ak"), ("aws_secret_access_key", "sk")];

    #[test]
    fn catalog_options_follow_allow_insecure() {
        let minio = "https://minio.example.com";
        let insecure = [
            hms("file:///tmp/warehouse", &[]),
            hms("/tmp/warehouse", &[]),
            hms("memory://warehouse", &[]),
            hms("fs://x/warehouse", &[]),
            hms("FS://x/warehouse", &[]),
            hms("Fs:///warehouse", &[]),
            hms("hdfs://namenode/warehouse", &[]),
            hms("s3://bucket/warehouse", &[(
                "s3.endpoint",
                "http://127.0.0.1:9000",
            )]),
            hms("s3://bucket/warehouse", &[("s3.endpoint", minio)]),
            hms("abfss://fs@account.dfs.example.com/warehouse", &[]),
            glue(GLUE, "file:///tmp/warehouse", &[]),
            // The Glue address is also the default S3 endpoint.
            glue("http://127.0.0.1:4566", "s3://bucket/warehouse", &AWS_KEYS),
            glue(minio, "s3://bucket/warehouse", &[]),
            glue(minio, "s3://bucket/warehouse", &[
                ("s3.access-key-id", "ak"),
                ("s3.secret-access-key", "sk"),
            ]),
            rest("file:///tmp/warehouse"),
            rest("fs://x/warehouse"),
            rest("abfs://fs@account.dfs.core.windows.net/warehouse"),
            storage("https://s3tables.us-east-1.amazonaws.com", &[(
                "s3.endpoint",
                "http://127.0.0.1:9000",
            )]),
            storage(minio, &[]),
        ];
        for opt in &insecure {
            let err = ensure_secure_catalog_option(opt, false).unwrap_err();
            assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE, "{opt:?}: {err}");
            ensure_secure_catalog_option(opt, true).unwrap();
        }

        for opt in [
            hms("s3://bucket/warehouse", &[(
                "s3.endpoint",
                "https://s3.amazonaws.com",
            )]),
            hms("s3://bucket/warehouse", &[
                ("s3.endpoint", minio),
                ("s3.access-key-id", "ak"),
                ("s3.secret-access-key", "sk"),
            ]),
            hms("abfss://fs@account.dfs.core.windows.net/warehouse", &[]),
            glue(GLUE, "s3://bucket/warehouse", &[]),
            glue(minio, "s3://bucket/warehouse", &AWS_KEYS),
            // A REST warehouse that is not a URL is a name on the server.
            rest("default"),
            rest("/tmp/warehouse"),
            rest("abfss://fs@account.dfs.core.windows.net/warehouse"),
            storage("https://s3tables.us-east-1.amazonaws.com", &[]),
            storage(minio, &AWS_KEYS),
        ] {
            ensure_secure_catalog_option(&opt, false).unwrap();
        }
    }

    #[test]
    fn catalog_file_io_options_get_the_overrides() {
        use base64::Engine;
        use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;

        let key = BASE64_STANDARD
            .encode(r#"{"type":"service_account","client_email":"a@b.c","private_key":"k"}"#);
        let padded = format!(" {key}");
        let minio = "https://minio.example.com";
        let s3_off = [
            ("s3.disable-config-load", "true"),
            ("s3.disable-ec2-metadata", "true"),
        ];
        let cases = [
            (
                hms("gs://bucket/warehouse", &[
                    ("gcs.credentials-json", &padded),
                    ("gcs.service.path", "https://gcs.example.com"),
                ]),
                vec![
                    ("gcs.credentials-json", key.as_str()),
                    ("gcs.disable-config-load", "true"),
                    ("gcs.disable-vm-metadata", "true"),
                ],
            ),
            (
                hms("s3://bucket/warehouse", &[
                    ("s3.endpoint", minio),
                    ("s3.access-key-id", "ak"),
                    ("s3.secret-access-key", "sk"),
                ]),
                s3_off.to_vec(),
            ),
            // The Glue address is also the default S3 endpoint.
            (
                glue(minio, "s3://bucket/warehouse", &AWS_KEYS),
                s3_off.to_vec(),
            ),
            (glue(GLUE, "s3://bucket/warehouse", &[]), vec![]),
            (
                storage("https://s3tables.us-east-1.amazonaws.com", &[
                    ("s3.endpoint", minio),
                    ("s3.access-key-id", "ak"),
                    ("s3.secret-access-key", "sk"),
                ]),
                s3_off.to_vec(),
            ),
        ];
        for (opt, overrides) in cases {
            ensure_secure_catalog_option(&opt, false).unwrap();
            let plain = catalog_props(&opt, true).unwrap();
            let mut expected = plain.clone();
            for (k, v) in &overrides {
                expected.insert(k.to_string(), v.to_string());
            }
            assert_eq!(catalog_props(&opt, false).unwrap(), expected, "{opt:?}");
            for (k, _) in &overrides {
                if !k.starts_with("gcs.credentials") {
                    assert!(!plain.contains_key(*k), "{opt:?}: {k}");
                }
            }
        }
    }

    fn catalog_info(opt: IcebergCatalogOption) -> Arc<CatalogInfo> {
        Arc::new(CatalogInfo::new(
            CatalogNameIdent::new(Tenant::new_literal("test"), "ctl"),
            CatalogId::new(1),
            CatalogMeta {
                catalog_option: CatalogOption::Iceberg(opt),
                created_on: Utc::now(),
            },
        ))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rejected_catalog_fails_on_use() {
        let tenant = Tenant::new_literal("test");
        for opt in [hms("fs://x/warehouse", &[]), rest("fs://x/warehouse")] {
            // Building the catalog succeeds, so listing catalogs keeps working.
            let ctl = IcebergMutableCatalog::try_create_with(catalog_info(opt), false).unwrap();
            let err = ctl.iceberg_catalog().unwrap_err();
            assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE, "{err}");
            assert!(
                err.message().starts_with(
                    "iceberg catalog `ctl`: insecure storage iceberg location scheme `fs`"
                ),
                "{err}"
            );

            let err = ctl.list_databases(&tenant).await.err().unwrap();
            assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE, "{err}");
            let err = ctl.get_database(&tenant, "db").await.err().unwrap();
            assert_eq!(err.code(), ErrorCode::STORAGE_INSECURE, "{err}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn catalog_wraps_inner_catalog_with_storage_policy() {
        let opt = hms("s3://bucket/warehouse", &[]);
        let ctl = IcebergMutableCatalog::try_create_with(catalog_info(opt), false).unwrap();
        let inner = format!("{:?}", ctl.iceberg_catalog().unwrap());
        assert!(inner.starts_with("StoragePolicyCatalog"), "{inner}");
    }

    #[test]
    fn storage_catalog_keeps_aws_keys_and_adds_missing_s3_aliases() -> Result<()> {
        let props = with_s3_file_io_aliases(&HashMap::from([
            ("aws_access_key_id".to_string(), "aws_access".to_string()),
            (
                "aws_secret_access_key".to_string(),
                "aws_secret".to_string(),
            ),
            ("aws_session_token".to_string(), "aws_token".to_string()),
            ("region_name".to_string(), "us-east-1".to_string()),
        ]))?;

        assert_eq!(
            props.get("aws_access_key_id"),
            Some(&"aws_access".to_string())
        );
        assert_eq!(
            props.get("aws_secret_access_key"),
            Some(&"aws_secret".to_string())
        );
        assert_eq!(
            props.get("aws_session_token"),
            Some(&"aws_token".to_string())
        );
        assert_eq!(props.get("region_name"), Some(&"us-east-1".to_string()));
        assert_eq!(
            props.get("s3.access-key-id"),
            Some(&"aws_access".to_string())
        );
        assert_eq!(
            props.get("s3.secret-access-key"),
            Some(&"aws_secret".to_string())
        );
        assert_eq!(
            props.get("s3.session-token"),
            Some(&"aws_token".to_string())
        );
        assert_eq!(props.get("s3.region"), Some(&"us-east-1".to_string()));
        Ok(())
    }

    #[test]
    fn storage_catalog_keeps_aws_region_and_adds_missing_s3_region() -> Result<()> {
        let props = with_s3_file_io_aliases(&HashMap::from([(
            "aws_region".to_string(),
            "us-east-1".to_string(),
        )]))?;

        assert_eq!(props.get("aws_region"), Some(&"us-east-1".to_string()));
        assert_eq!(props.get("s3.region"), Some(&"us-east-1".to_string()));
        Ok(())
    }

    #[test]
    fn storage_catalog_does_not_mix_aws_session_token_with_explicit_s3_credentials() -> Result<()> {
        let props = with_s3_file_io_aliases(&HashMap::from([
            ("aws_access_key_id".to_string(), "aws_access".to_string()),
            (
                "aws_secret_access_key".to_string(),
                "aws_secret".to_string(),
            ),
            ("aws_session_token".to_string(), "aws_token".to_string()),
            ("region_name".to_string(), "us-east-1".to_string()),
            ("s3.access-key-id".to_string(), "s3_access".to_string()),
            ("s3.secret-access-key".to_string(), "s3_secret".to_string()),
        ]))?;

        assert_eq!(
            props.get("s3.access-key-id"),
            Some(&"s3_access".to_string())
        );
        assert_eq!(
            props.get("s3.secret-access-key"),
            Some(&"s3_secret".to_string())
        );
        assert!(!props.contains_key("s3.session-token"));
        assert_eq!(props.get("s3.region"), Some(&"us-east-1".to_string()));
        Ok(())
    }

    #[test]
    fn storage_catalog_does_not_override_explicit_s3_aliases() -> Result<()> {
        let props = with_s3_file_io_aliases(&HashMap::from([
            ("aws_access_key_id".to_string(), "aws_access".to_string()),
            (
                "aws_secret_access_key".to_string(),
                "aws_secret".to_string(),
            ),
            ("aws_session_token".to_string(), "aws_token".to_string()),
            ("region_name".to_string(), "us-east-1".to_string()),
            ("s3.access-key-id".to_string(), "s3_access".to_string()),
            ("s3.secret-access-key".to_string(), "s3_secret".to_string()),
            ("s3.session-token".to_string(), "s3_token".to_string()),
            ("s3.region".to_string(), "us-west-2".to_string()),
        ]))?;

        assert_eq!(
            props.get("s3.access-key-id"),
            Some(&"s3_access".to_string())
        );
        assert_eq!(
            props.get("s3.secret-access-key"),
            Some(&"s3_secret".to_string())
        );
        assert_eq!(props.get("s3.session-token"), Some(&"s3_token".to_string()));
        assert_eq!(props.get("s3.region"), Some(&"us-west-2".to_string()));
        Ok(())
    }

    #[test]
    fn storage_catalog_rejects_partial_explicit_s3_credentials() {
        let err = with_s3_file_io_aliases(&HashMap::from([(
            "s3.access-key-id".to_string(),
            "s3_access".to_string(),
        )]))
        .unwrap_err();

        assert!(
            err.message()
                .contains("s3.access-key-id and s3.secret-access-key must be configured together")
        );
    }

    #[test]
    fn storage_catalog_rejects_session_token_without_explicit_s3_key_pair() {
        let err = with_s3_file_io_aliases(&HashMap::from([(
            "s3.session-token".to_string(),
            "s3_token".to_string(),
        )]))
        .unwrap_err();

        assert!(
            err.message()
                .contains("s3.session-token requires s3.access-key-id and s3.secret-access-key")
        );
    }
}
