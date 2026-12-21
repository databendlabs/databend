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
use std::fmt::Debug;
use std::fmt::Formatter;
use std::sync::Arc;
use std::time::Instant;

use databend_common_base::base::BuildInfoRef;
use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::table_args::TableArgs;
use databend_common_catalog::table_function::TableFunction;
use databend_common_config::InnerConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_api::AutoIncrementApi;
use databend_common_meta_api::DatabaseApi;
use databend_common_meta_api::DictionaryApi;
use databend_common_meta_api::GarbageCollectionApi;
use databend_common_meta_api::IndexApi;
use databend_common_meta_api::LockApi2;
use databend_common_meta_api::MaterializedViewApi;
use databend_common_meta_api::RefApi;
use databend_common_meta_api::SecurityApi;
use databend_common_meta_api::SequenceApi;
use databend_common_meta_api::TableApi;
use databend_common_meta_api::kv_app_error::KVAppError;
use databend_common_meta_api::name_id_value_api::NameIdValueApiCompat;
use databend_common_meta_app::KeyUnknownBuilder;
use databend_common_meta_app::KeyWithTenant;
use databend_common_meta_app::app_error::AppError;
use databend_common_meta_app::principal::UDTFServer;
use databend_common_meta_app::schema::CatalogInfo;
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
use databend_common_meta_app::schema::CreateTableTagReq;
use databend_common_meta_app::schema::DatabaseInfo;
use databend_common_meta_app::schema::DatabaseMeta;
use databend_common_meta_app::schema::DatabaseType;
use databend_common_meta_app::schema::DeleteLockRevReq;
use databend_common_meta_app::schema::DictionaryMeta;
use databend_common_meta_app::schema::DropDatabaseReply;
use databend_common_meta_app::schema::DropDatabaseReq;
use databend_common_meta_app::schema::DropSequenceReply;
use databend_common_meta_app::schema::DropSequenceReq;
use databend_common_meta_app::schema::DropTableByIdReq;
use databend_common_meta_app::schema::DropTableIndexReq;
use databend_common_meta_app::schema::DropTableReply;
use databend_common_meta_app::schema::DropTableTagReq;
use databend_common_meta_app::schema::DroppedId;
use databend_common_meta_app::schema::ExtendLockRevReq;
use databend_common_meta_app::schema::GcDroppedTableReq;
use databend_common_meta_app::schema::GetAutoIncrementNextValueReply;
use databend_common_meta_app::schema::GetAutoIncrementNextValueReq;
use databend_common_meta_app::schema::GetDatabaseReq;
use databend_common_meta_app::schema::GetDictionaryReply;
use databend_common_meta_app::schema::GetMarkedDeletedTableIndexesReply;
use databend_common_meta_app::schema::GetSequenceNextValueReply;
use databend_common_meta_app::schema::GetSequenceNextValueReq;
use databend_common_meta_app::schema::GetSequenceReply;
use databend_common_meta_app::schema::GetSequenceReq;
use databend_common_meta_app::schema::GetTableCopiedFileReply;
use databend_common_meta_app::schema::GetTableCopiedFileReq;
use databend_common_meta_app::schema::GetTableTagReq;
use databend_common_meta_app::schema::LeastVisibleTime;
use databend_common_meta_app::schema::ListDatabaseReq;
use databend_common_meta_app::schema::ListDictionaryReq;
use databend_common_meta_app::schema::ListDroppedTableReq;
use databend_common_meta_app::schema::ListLockRevReq;
use databend_common_meta_app::schema::ListLocksReq;
use databend_common_meta_app::schema::ListSequencesReply;
use databend_common_meta_app::schema::ListSequencesReq;
use databend_common_meta_app::schema::ListTableCopiedFileReply;
use databend_common_meta_app::schema::ListTableTagsReq;
use databend_common_meta_app::schema::ListedMaterializedView;
use databend_common_meta_app::schema::LockInfo;
use databend_common_meta_app::schema::LockMeta;
use databend_common_meta_app::schema::LvtUpdate;
use databend_common_meta_app::schema::MVDefinition;
use databend_common_meta_app::schema::MVInfo;
use databend_common_meta_app::schema::MaterializedViewListFilter;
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
use databend_common_meta_app::schema::TableIdHint;
use databend_common_meta_app::schema::TableIdent;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::TableMeta;
use databend_common_meta_app::schema::TableNameIdent;
use databend_common_meta_app::schema::TableTag;
use databend_common_meta_app::schema::TruncateTableReply;
use databend_common_meta_app::schema::TruncateTableReq;
use databend_common_meta_app::schema::UndropDatabaseReply;
use databend_common_meta_app::schema::UndropDatabaseReq;
use databend_common_meta_app::schema::UndropTableByIdReq;
use databend_common_meta_app::schema::UndropTableReq;
use databend_common_meta_app::schema::UpdateMultiTableMetaReq;
use databend_common_meta_app::schema::UpdateMultiTableMetaResult;
use databend_common_meta_app::schema::UpsertTableOptionReply;
use databend_common_meta_app::schema::UpsertTableOptionReq;
use databend_common_meta_app::schema::database_name_ident::DatabaseNameIdent;
use databend_common_meta_app::schema::dictionary_id_ident::DictionaryId;
use databend_common_meta_app::schema::dictionary_id_ident::DictionaryIdIdent;
use databend_common_meta_app::schema::dictionary_name_ident::DictionaryNameIdent;
use databend_common_meta_app::schema::least_visible_time_ident::LeastVisibleTimeIdent;
use databend_common_meta_app::storage::S3StorageClass;
use databend_common_meta_app::tenant::Tenant;
use databend_common_meta_store::MetaStoreProvider;
use databend_common_users::GrantObjectVisibilityChecker;
use databend_meta_client::types::Change;
use databend_meta_client::types::MetaId;
use databend_meta_client::types::SeqV;
use fastrace::func_name;
use log::info;
use log::warn;

use crate::catalogs::default::TableIdHints;
use crate::catalogs::default::catalog_context::CatalogContext;
use crate::databases::Database;
use crate::databases::DatabaseContext;
use crate::databases::DatabaseFactory;
use crate::databases::DefaultDatabase;
use crate::meta_service_error;
use crate::meta_txn_error;
use crate::sessions::TableContext;
use crate::storages::StorageDescription;
use crate::storages::StorageFactory;
use crate::storages::Table;
use crate::table_functions::UDTFTable;

/// Catalog based on MetaStore
/// - System Database NOT included
/// - Meta data of databases are saved in meta store
/// - Instances of `Database` are created by using database factories according to the engine
/// - Database engines are free to save table meta in metastore or not
#[derive(Clone)]
pub struct MutableCatalog {
    ctx: CatalogContext,
    tenant: Tenant,
    disable_table_info_refresh: bool,
}

impl Debug for MutableCatalog {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        f.debug_struct("MutableCatalog").finish_non_exhaustive()
    }
}

impl MutableCatalog {
    /// The component hierarchy is layered as:
    /// ```text
    /// Remote:
    ///
    ///                                        RPC
    /// MetaRemote -------> Meta server      Meta server      Meta Server
    ///                      raft <---------->   raft   <----------> raft
    ///                     MetaEmbedded     MetaEmbedded     MetaEmbedded
    ///
    /// Embedded:
    ///
    /// MetaEmbedded
    /// ```
    #[async_backtrace::framed]
    pub async fn try_create_with_config(conf: InnerConfig, version: BuildInfoRef) -> Result<Self> {
        let meta = {
            let provider = Arc::new(MetaStoreProvider::new(conf.meta.to_meta_grpc_client_conf()));

            provider.create_default_meta_store().await.map_err(|e| {
                ErrorCode::MetaServiceError(format!("Failed to create meta store: {}", e))
            })?
        };

        let tenant = conf.query.tenant_id.clone();

        // Create default database.
        let req = CreateDatabaseReq {
            override_existing: false,
            catalog_name: None,
            name_ident: DatabaseNameIdent::new(&tenant, "default"),
            meta: DatabaseMeta {
                engine: "".to_string(),
                ..Default::default()
            },
        };
        meta.create_database(req).await?;

        // Storage factory.
        let storage_factory = StorageFactory::create(conf.clone());

        // Database factory.
        let database_factory = DatabaseFactory::create(version);

        let ctx = CatalogContext {
            meta,
            storage_factory: Arc::new(storage_factory),
            database_factory: Arc::new(database_factory),
            table_id_hints: Arc::new(TableIdHints::new()),
        };
        Ok(MutableCatalog {
            ctx,
            tenant,
            disable_table_info_refresh: false,
        })
    }

    pub fn with_storage_class_spec(self, storage_class: S3StorageClass) -> Self {
        let storage_factor = self
            .ctx
            .storage_factory
            .with_storage_class_specs(storage_class);

        Self {
            ctx: CatalogContext {
                storage_factory: Arc::new(storage_factor),
                ..self.ctx
            },
            ..self
        }
    }

    fn build_db_instance(&self, db_info: &Arc<DatabaseInfo>) -> Result<Arc<dyn Database>> {
        let ctx = DatabaseContext {
            meta: self.ctx.meta.clone(),
            storage_factory: self.ctx.storage_factory.clone(),
            tenant: self.tenant.clone(),
            disable_table_info_refresh: self.disable_table_info_refresh,
        };
        self.ctx
            .database_factory
            .build_database_by_engine(ctx, db_info)
    }

    pub(crate) fn disable_table_info_refresh(&mut self) {
        self.disable_table_info_refresh = true;
    }
}

#[async_trait::async_trait]
impl Catalog for MutableCatalog {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> String {
        "default".to_string()
    }

    fn info(&self) -> Arc<CatalogInfo> {
        CatalogInfo::default().into()
    }

    fn disable_table_info_refresh(self: Arc<Self>) -> Result<Arc<dyn Catalog>> {
        Ok(self)
    }

    #[async_backtrace::framed]
    async fn get_database(&self, tenant: &Tenant, db_name: &str) -> Result<Arc<dyn Database>> {
        let db_info = self
            .ctx
            .meta
            .get_database(GetDatabaseReq::new(tenant, db_name))
            .await?;

        self.build_db_instance(&db_info)
    }

    #[async_backtrace::framed]
    async fn list_databases_history(&self, tenant: &Tenant) -> Result<Vec<Arc<dyn Database>>> {
        let dbs = self
            .ctx
            .meta
            .get_tenant_history_databases(
                ListDatabaseReq {
                    tenant: tenant.clone(),
                },
                false,
            )
            .await
            .map_err(meta_service_error)?;

        dbs.iter()
            .try_fold(vec![], |mut acc, item: &Arc<DatabaseInfo>| {
                let db_result = self.build_db_instance(item);
                match db_result {
                    Ok(db) => acc.push(db),
                    Err(err) => {
                        // Ignore the error and continue, allow partial failure.
                        warn!("Failed to build database '{:?}': {:?}", item, err);
                    }
                }
                Ok(acc)
            })
    }

    #[async_backtrace::framed]
    async fn list_databases(&self, tenant: &Tenant) -> Result<Vec<Arc<dyn Database>>> {
        let dbs = self
            .ctx
            .meta
            .list_databases(ListDatabaseReq {
                tenant: tenant.clone(),
            })
            .await
            .map_err(meta_service_error)?;

        dbs.iter()
            .try_fold(vec![], |mut acc, item: &Arc<DatabaseInfo>| {
                let db_result = self.build_db_instance(item);
                match db_result {
                    Ok(db) => acc.push(db),
                    Err(err) => {
                        // Ignore the error and continue, allow partial failure.
                        warn!("Failed to build database '{:?}': {:?}", item, err);
                    }
                }
                Ok(acc)
            })
    }

    #[async_backtrace::framed]
    async fn create_database(&self, req: CreateDatabaseReq) -> Result<CreateDatabaseReply> {
        // Create database.
        let res = self.ctx.meta.create_database(req.clone()).await?;
        if !res.created {
            return Ok(res);
        }

        info!(
            "[CATALOG] Creating database: name={}, engine={}",
            req.name_ident.database_name(),
            req.meta.engine
        );

        // Initial the database after creating.
        let db_info = Arc::new(DatabaseInfo {
            database_id: res.db_id,
            name_ident: req.name_ident.clone(),
            // TODO create_database should return meta seq
            meta: SeqV::new(0, req.meta.clone()),
        });
        let database = self.build_db_instance(&db_info)?;
        database.init_database(req.name_ident.tenant_name()).await?;
        Ok(res)
    }

    #[async_backtrace::framed]
    async fn drop_database(&self, req: DropDatabaseReq) -> Result<DropDatabaseReply> {
        Ok(self.ctx.meta.drop_database(req).await?)
    }

    #[async_backtrace::framed]
    async fn list_marked_deleted_table_indexes(
        &self,
        tenant: &Tenant,
        table_id: Option<u64>,
    ) -> Result<GetMarkedDeletedTableIndexesReply> {
        Ok(self
            .ctx
            .meta
            .list_marked_deleted_table_indexes(tenant, table_id)
            .await
            .map_err(meta_service_error)?)
    }

    #[async_backtrace::framed]
    async fn remove_marked_deleted_table_indexes(
        &self,
        tenant: &Tenant,
        table_id: u64,
        indexes: &[(String, String)],
    ) -> Result<()> {
        Ok(self
            .ctx
            .meta
            .remove_marked_deleted_table_indexes(tenant, table_id, indexes)
            .await
            .map_err(meta_txn_error)?)
    }

    #[async_backtrace::framed]
    async fn undrop_database(&self, req: UndropDatabaseReq) -> Result<UndropDatabaseReply> {
        let res = self.ctx.meta.undrop_database(req).await?;
        Ok(res)
    }

    #[async_backtrace::framed]
    async fn rename_database(&self, req: RenameDatabaseReq) -> Result<RenameDatabaseReply> {
        let res = self.ctx.meta.rename_database(req).await?;
        Ok(res)
    }

    fn get_table_by_info(&self, table_info: &TableInfo) -> Result<Arc<dyn Table>> {
        let storage = self.ctx.storage_factory.clone();
        storage.get_table(table_info, self.disable_table_info_refresh)
    }

    #[async_backtrace::framed]
    async fn get_table_meta_by_id(&self, table_id: MetaId) -> Result<Option<SeqV<TableMeta>>> {
        let res = self
            .ctx
            .meta
            .get_table_by_id(table_id)
            .await
            .map_err(meta_service_error)?;
        Ok(res)
    }

    async fn mget_table_metas_by_ids(
        &self,
        table_ids: &[u64],
    ) -> Result<Vec<(u64, Option<SeqV<TableMeta>>)>> {
        self.ctx
            .meta
            .mget_table_metas_by_ids(table_ids)
            .await
            .map_err(ErrorCode::from)
    }

    async fn list_clone_group_bindings(&self, clone_group_id: u64) -> Result<Vec<(u64, u64)>> {
        self.ctx
            .meta
            .list_clone_group_bindings(clone_group_id)
            .await
            .map_err(ErrorCode::from)
    }

    async fn get_mv_definition(
        &self,
        tenant: &Tenant,
        mv_table_id: u64,
    ) -> Result<Option<SeqV<MVDefinition>>> {
        self.ctx
            .meta
            .get_mv_definition(tenant, mv_table_id)
            .await
            .map_err(meta_service_error)
    }

    async fn list_valid_mvs_by_source_table_id(
        &self,
        tenant: &Tenant,
        source_table_id: u64,
    ) -> Result<Vec<MVInfo>> {
        self.ctx
            .meta
            .list_valid_mvs_by_source_table_id(tenant, source_table_id)
            .await
            .map_err(meta_service_error)
    }

    async fn list_materialized_views(
        &self,
        tenant: &Tenant,
        filter: &MaterializedViewListFilter,
    ) -> Result<Vec<ListedMaterializedView>> {
        self.ctx
            .meta
            .list_materialized_views(tenant, filter)
            .await
            .map_err(meta_service_error)
    }

    async fn mget_table_names_by_ids(
        &self,
        _tenant: &Tenant,
        table_ids: &[MetaId],
        get_dropped_table: bool,
    ) -> Result<Vec<Option<String>>> {
        let res = self
            .ctx
            .meta
            .mget_table_names_by_ids(table_ids, get_dropped_table)
            .await?;
        Ok(res)
    }

    #[async_backtrace::framed]
    async fn get_db_name_by_id(&self, db_id: MetaId) -> Result<String> {
        let res = self.ctx.meta.get_db_name_by_id(db_id).await?;
        Ok(res)
    }

    // Mget dbs by DatabaseNameIdent.
    async fn mget_databases(
        &self,
        _tenant: &Tenant,
        db_names: &[DatabaseNameIdent],
    ) -> Result<Vec<Arc<dyn Database>>> {
        let res = self
            .ctx
            .meta
            .mget_id_value_compat(db_names.iter().cloned())
            .await
            .map_err(meta_service_error)?;
        let dbs = res
            .map(|(name_ident, database_id, meta)| {
                Arc::new(DatabaseInfo {
                    database_id,
                    name_ident,
                    meta,
                })
            })
            .collect::<Vec<Arc<DatabaseInfo>>>();

        dbs.iter().try_fold(vec![], |mut acc, item| {
            let db = self.build_db_instance(item)?;
            acc.push(db);
            Ok(acc)
        })
    }

    async fn mget_database_names_by_ids(
        &self,
        _tenant: &Tenant,
        db_ids: &[MetaId],
    ) -> Result<Vec<Option<String>>> {
        let res = self.ctx.meta.mget_database_names_by_ids(db_ids).await?;
        Ok(res)
    }

    #[async_backtrace::framed]
    async fn get_table_name_by_id(&self, table_id: MetaId) -> Result<Option<String>> {
        let res = self
            .ctx
            .meta
            .get_table_name_by_id(table_id)
            .await
            .map_err(meta_service_error)?;
        Ok(res)
    }

    #[async_backtrace::framed]
    async fn get_table(
        &self,
        tenant: &Tenant,
        db_name: &str,
        table_name: &str,
    ) -> Result<Arc<dyn Table>> {
        Ok(self
            .get_table_with_db_id(tenant, db_name, table_name)
            .await?
            .0)
    }

    #[async_backtrace::framed]
    async fn get_table_with_db_id(
        &self,
        tenant: &Tenant,
        db_name: &str,
        table_name: &str,
    ) -> Result<(Arc<dyn Table>, Option<u64>)> {
        let name = TableNameIdent::new(tenant.clone(), db_name, table_name);
        let hints = &self.ctx.table_id_hints;
        let hint = hints.get(&name);
        // Most lookups resolve to what the hint tells: write it only when it changes.
        let set_hint = |resolved: Option<TableIdHint>| {
            if resolved != hint {
                hints.set(&name, resolved);
            }
        };
        let (db_info, table_niv) = match self.ctx.meta.get_table_with_db(&name, hint).await {
            Ok(res) => res,
            Err(err) => {
                set_hint(None);
                return Err(err.into());
            }
        };
        let db = self.build_db_instance(&db_info)?;
        let db_id = db_info.database_id.db_id;

        // Only a default database keeps its tables under the names `get_table_with_db` reads.
        if !DefaultDatabase::is_default_engine(db_info.engine()) {
            set_hint(None);
            return Ok((db.get_table(table_name).await?, Some(db_id)));
        }
        let Some(table_niv) = table_niv else {
            set_hint(None);
            return Err(DefaultDatabase::unknown_table_error(db_name, table_name));
        };
        let (_, id, meta) = table_niv.unpack();
        set_hint(Some(TableIdHint {
            db_id,
            table_id: id.table_id,
        }));
        let table_info = DefaultDatabase::table_info(db_name, table_name, id, meta);
        Ok((db.get_table_by_info(&table_info)?, Some(db_id)))
    }

    #[async_backtrace::framed]
    async fn create_table_tag(&self, req: CreateTableTagReq) -> Result<()> {
        self.ctx.meta.create_table_tag(req).await?;
        Ok(())
    }

    #[async_backtrace::framed]
    async fn drop_table_tag(&self, req: DropTableTagReq) -> Result<()> {
        self.ctx.meta.drop_table_tag(req).await?;
        Ok(())
    }

    #[async_backtrace::framed]
    async fn get_table_tag(
        &self,
        table_id: u64,
        tag_name: &str,
        include_expired: bool,
    ) -> Result<Option<SeqV<TableTag>>> {
        let req = GetTableTagReq {
            table_id,
            tag_name: tag_name.to_string(),
            include_expired,
        };
        self.ctx
            .meta
            .get_table_tag(req)
            .await
            .map_err(ErrorCode::from)
    }

    #[async_backtrace::framed]
    async fn list_table_tags(
        &self,
        req: ListTableTagsReq,
    ) -> Result<Vec<(String, SeqV<TableTag>)>> {
        self.ctx
            .meta
            .list_table_tags(req)
            .await
            .map_err(ErrorCode::from)
    }

    #[async_backtrace::framed]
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
    async fn get_table_history(
        &self,
        tenant: &Tenant,
        db_name: &str,
        table_name: &str,
    ) -> Result<Vec<Arc<dyn Table>>> {
        let db = self.get_database(tenant, db_name).await?;
        db.get_table_history(table_name).await
    }

    #[async_backtrace::framed]
    async fn list_tables(&self, tenant: &Tenant, db_name: &str) -> Result<Vec<Arc<dyn Table>>> {
        let db = self.get_database(tenant, db_name).await?;
        db.list_tables().await
    }

    #[async_backtrace::framed]
    async fn list_tables_names(&self, tenant: &Tenant, db_name: &str) -> Result<Vec<String>> {
        let db = self.get_database(tenant, db_name).await?;
        let tables = db.list_tables().await?;
        Ok(tables
            .into_iter()
            .map(|table| table.name().to_string())
            .collect())
    }

    #[async_backtrace::framed]
    async fn list_tables_history(
        &self,
        tenant: &Tenant,
        db_name: &str,
    ) -> Result<Vec<Arc<dyn Table>>> {
        let db = self.get_database(tenant, db_name).await?;
        db.list_tables_history(false).await
    }

    async fn get_drop_table_infos(
        &self,
        req: ListDroppedTableReq,
    ) -> Result<(Vec<TableInfo>, Vec<DroppedId>)> {
        let resp = self.ctx.meta.get_drop_table_infos(req).await?;
        let mut tables = vec![];
        for (db_name_ident, niv) in resp.vacuum_tables {
            let table_info = TableInfo::new_full(
                db_name_ident.database_name(),
                &niv.name().table_name,
                TableIdent::new(niv.id().table_id, niv.value().seq),
                niv.value().data.clone(),
                self.info(),
                DatabaseType::NormalDB,
            );
            tables.push(table_info);
        }
        Ok((tables, resp.drop_ids))
    }

    async fn gc_drop_tables(&self, req: GcDroppedTableReq) -> Result<usize> {
        let meta = self.ctx.meta.clone();
        let resp = meta.gc_drop_tables(req).await?;
        Ok(resp)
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
        let res = self.ctx.meta.drop_table_by_id(req).await?;
        Ok(res)
    }

    #[async_backtrace::framed]
    async fn undrop_table(&self, req: UndropTableReq) -> Result<()> {
        let db = self
            .get_database(&req.name_ident.tenant, &req.name_ident.db_name)
            .await?;
        db.undrop_table(req).await
    }

    async fn undrop_table_by_id(&self, req: UndropTableByIdReq) -> Result<()> {
        let res = self.ctx.meta.undrop_table_by_id(req).await?;
        Ok(res)
    }

    async fn commit_table_meta(&self, req: CommitTableMetaReq) -> Result<CommitTableMetaReply> {
        let db = self
            .get_database(&req.name_ident.tenant, &req.name_ident.db_name)
            .await?;
        db.commit_table_meta(req).await
    }

    #[async_backtrace::framed]
    async fn rename_table(&self, req: RenameTableReq) -> Result<RenameTableReply> {
        let db = self
            .get_database(&req.name_ident.tenant, &req.name_ident.db_name)
            .await?;
        db.rename_table(req).await
    }

    #[async_backtrace::framed]
    async fn swap_table(&self, req: SwapTableReq) -> Result<SwapTableReply> {
        let db = self
            .get_database(&req.origin_table.tenant, &req.origin_table.db_name)
            .await?;
        db.swap_table(req).await
    }

    #[async_backtrace::framed]
    async fn upsert_table_option(
        &self,
        tenant: &Tenant,
        db_name: &str,
        req: UpsertTableOptionReq,
    ) -> Result<UpsertTableOptionReply> {
        let db = self.get_database(tenant, db_name).await?;
        db.upsert_table_option(req).await
    }

    #[async_backtrace::framed]
    async fn retryable_update_multi_table_meta(
        &self,
        tenant: &Tenant,
        req: UpdateMultiTableMetaReq,
    ) -> Result<UpdateMultiTableMetaResult> {
        for (_, table_info) in &req.update_table_metas {
            if table_info.is_shared() {
                return Err(ErrorCode::InvalidOperation(format!(
                    "Cannot modify shared table {}: table is READ ONLY",
                    table_info.desc
                )));
            }
        }

        let table_updates: Vec<String> = req
            .update_table_metas
            .iter()
            .map(|(update_req, _)| {
                format!("table_id={}, seq={}", update_req.table_id, update_req.seq)
            })
            .collect();

        let stream_updates: Vec<String> = req
            .update_stream_metas
            .iter()
            .map(|stream_req| format!("stream_id={}, seq={}", stream_req.stream_id, stream_req.seq))
            .collect();

        info!(
            "[CATALOG] Updating multiple table metadata: table_updates=[{}], stream_updates=[{}], copied_files_len={}, update_temp_tables_len={}",
            table_updates.join("; "),
            stream_updates.join("; "),
            req.copied_files.len(),
            req.update_temp_tables.len()
        );
        let begin = Instant::now();
        let res = self.ctx.meta.update_multi_table_meta(tenant, req).await;
        info!(
            "[CATALOG] Multiple table metadata update completed: elapsed_time={:?}, result={:?}",
            begin.elapsed(),
            res
        );
        Ok(res?)
    }

    async fn set_table_column_mask_policy(
        &self,
        req: SetTableColumnMaskPolicyReq,
    ) -> Result<SetTableColumnMaskPolicyReply> {
        Ok(self.ctx.meta.set_table_column_mask_policy(req).await?)
    }

    async fn set_table_row_access_policy(
        &self,
        req: SetTableRowAccessPolicyReq,
    ) -> Result<SetTableRowAccessPolicyReply> {
        self.ctx
            .meta
            .set_table_row_access_policy(req)
            .await?
            .map_err(Into::into)
    }

    #[async_backtrace::framed]
    async fn get_table_copied_file_info(
        &self,
        tenant: &Tenant,
        db_name: &str,
        req: GetTableCopiedFileReq,
    ) -> Result<GetTableCopiedFileReply> {
        let db = self.get_database(tenant, db_name).await?;
        db.get_table_copied_file_info(req).await
    }

    #[async_backtrace::framed]
    async fn list_table_copied_file_info(
        &self,
        tenant: &Tenant,
        db_name: &str,
        table_id: u64,
    ) -> Result<ListTableCopiedFileReply> {
        let db = self.get_database(tenant, db_name).await?;
        db.list_table_copied_file_info(table_id).await
    }

    #[async_backtrace::framed]
    async fn truncate_table(
        &self,
        table_info: &TableInfo,
        req: TruncateTableReq,
    ) -> Result<TruncateTableReply> {
        match table_info.db_type.clone() {
            DatabaseType::NormalDB => Ok(self.ctx.meta.truncate_table(req).await?),
            DatabaseType::SharedDB => Err(ErrorCode::InvalidOperation(format!(
                "Cannot truncate shared table {}: table is READ ONLY",
                table_info.desc
            ))),
        }
    }

    #[async_backtrace::framed]
    async fn create_table_index(&self, req: CreateTableIndexReq) -> Result<()> {
        Ok(self.ctx.meta.create_table_index(req).await?)
    }

    #[async_backtrace::framed]
    async fn drop_table_index(&self, req: DropTableIndexReq) -> Result<()> {
        Ok(self.ctx.meta.drop_table_index(req).await?)
    }

    #[async_backtrace::framed]
    async fn list_lock_revisions(&self, req: ListLockRevReq) -> Result<Vec<(u64, LockMeta)>> {
        Ok(self.ctx.meta.list_lock_revisions_v2(req).await?)
    }

    #[async_backtrace::framed]
    async fn create_lock_revision(&self, req: CreateLockRevReq) -> Result<CreateLockRevReply> {
        Ok(self.ctx.meta.create_lock_revision_v2(req).await?)
    }

    #[async_backtrace::framed]
    async fn extend_lock_revision(&self, req: ExtendLockRevReq) -> Result<()> {
        Ok(self.ctx.meta.extend_lock_revision_v2(req).await?)
    }

    #[async_backtrace::framed]
    async fn delete_lock_revision(&self, req: DeleteLockRevReq) -> Result<()> {
        Ok(self.ctx.meta.delete_lock_revision_v2(req).await?)
    }

    #[async_backtrace::framed]
    async fn list_locks(&self, req: ListLocksReq) -> Result<Vec<LockInfo>> {
        Ok(self.ctx.meta.list_locks_v2(req).await?)
    }

    fn get_table_engines(&self) -> Vec<StorageDescription> {
        self.ctx.storage_factory.get_storage_descriptors()
    }

    async fn create_sequence(&self, req: CreateSequenceReq) -> Result<CreateSequenceReply> {
        Ok(self.ctx.meta.create_sequence(req).await?)
    }

    async fn get_sequence(
        &self,
        req: GetSequenceReq,
        visibility_checker: &Option<Arc<GrantObjectVisibilityChecker>>,
    ) -> Result<GetSequenceReply> {
        if let Some(vi) = visibility_checker {
            if !vi.check_seq_visibility(req.ident.name()) {
                return Err(ErrorCode::PermissionDenied(format!(
                    "Permission denied: privilege ACCESS SEQUENCE is required on sequence {}",
                    req.ident.name()
                )));
            }
        }

        let seq_meta = self
            .ctx
            .meta
            .get_sequence(&req.ident)
            .await
            .map_err(meta_service_error)?;

        let Some(seq_meta) = seq_meta else {
            return Err(KVAppError::AppError(AppError::SequenceError(
                req.ident.unknown_error(func_name!()).into(),
            ))
            .into());
        };
        Ok(GetSequenceReply {
            meta: seq_meta.data,
        })
    }

    async fn list_sequences(&self, req: ListSequencesReq) -> Result<ListSequencesReply> {
        let info = self
            .ctx
            .meta
            .list_sequences(&req.tenant)
            .await
            .map_err(meta_service_error)?;

        Ok(ListSequencesReply { info })
    }

    async fn get_sequence_next_value(
        &self,
        req: GetSequenceNextValueReq,
        visibility_checker: &Option<Arc<GrantObjectVisibilityChecker>>,
    ) -> Result<GetSequenceNextValueReply> {
        if let Some(vi) = visibility_checker {
            if !vi.check_seq_visibility(req.ident.name()) {
                return Err(ErrorCode::PermissionDenied(format!(
                    "Permission denied: privilege ACCESS SEQUENCE is required on sequence {}",
                    req.ident.name()
                )));
            }
        }
        Ok(self.ctx.meta.get_sequence_next_value(req).await?)
    }

    async fn drop_sequence(&self, req: DropSequenceReq) -> Result<DropSequenceReply> {
        Ok(self.ctx.meta.drop_sequence(req).await?)
    }

    /// Dictionary
    #[async_backtrace::framed]
    async fn create_dictionary(&self, req: CreateDictionaryReq) -> Result<CreateDictionaryReply> {
        Ok(self.ctx.meta.create_dictionary(req).await?)
    }

    #[async_backtrace::framed]
    async fn get_dictionary_id(
        &self,
        dict_ident: DictionaryNameIdent,
    ) -> Result<Option<SeqV<DictionaryId>>> {
        Ok(self
            .ctx
            .meta
            .get_dictionary_id(&dict_ident)
            .await
            .map_err(meta_service_error)?)
    }

    #[async_backtrace::framed]
    async fn update_dictionary_by_id(
        &self,
        id_ident: DictionaryIdIdent,
        dictionary_meta: DictionaryMeta,
    ) -> Result<Change<DictionaryMeta>> {
        Ok(self
            .ctx
            .meta
            .update_dictionary_by_id(id_ident, dictionary_meta)
            .await
            .map_err(meta_service_error)?)
    }

    #[async_backtrace::framed]
    async fn drop_dictionary(
        &self,
        dict_ident: DictionaryNameIdent,
    ) -> Result<Option<SeqV<DictionaryMeta>>> {
        let reply = self.ctx.meta.drop_dictionary(dict_ident.clone()).await;
        let reply = reply.map_err(KVAppError::from)?;
        Ok(reply)
    }

    #[async_backtrace::framed]
    async fn get_dictionary(&self, req: DictionaryNameIdent) -> Result<Option<GetDictionaryReply>> {
        let reply = self
            .ctx
            .meta
            .get_dictionary(req.clone())
            .await
            .map_err(meta_service_error)?;
        Ok(reply.map(|(seq_id, seq_meta)| GetDictionaryReply {
            dictionary_id: *seq_id.data,
            dictionary_meta: seq_meta.data,
            dictionary_meta_seq: seq_meta.seq,
        }))
    }

    #[async_backtrace::framed]
    async fn list_dictionaries(
        &self,
        req: ListDictionaryReq,
    ) -> Result<Vec<(String, DictionaryMeta)>> {
        Ok(self
            .ctx
            .meta
            .list_dictionaries(req)
            .await
            .map_err(meta_service_error)?)
    }

    async fn set_table_lvt(
        &self,
        name_ident: &LeastVisibleTimeIdent,
        value: &LeastVisibleTime,
    ) -> Result<LeastVisibleTime> {
        Ok(self.ctx.meta.set_table_lvt(name_ident, value).await?)
    }

    async fn mget_table_lvts(
        &self,
        tenant: &Tenant,
        table_ids: &[u64],
    ) -> Result<Vec<(u64, Option<SeqV<LeastVisibleTime>>)>> {
        Ok(self.ctx.meta.mget_table_lvts(tenant, table_ids).await?)
    }

    async fn set_table_lvts(&self, tenant: &Tenant, updates: &[LvtUpdate]) -> Result<bool> {
        Ok(self.ctx.meta.set_table_lvts(tenant, updates).await?)
    }

    async fn get_table_lvt(
        &self,
        name_ident: &LeastVisibleTimeIdent,
    ) -> Result<Option<SeqV<LeastVisibleTime>>> {
        Ok(self.ctx.meta.get_table_lvt(name_ident).await?)
    }

    #[async_backtrace::framed]
    async fn rename_dictionary(&self, req: RenameDictionaryReq) -> Result<()> {
        let res = self.ctx.meta.rename_dictionary(req).await?;
        Ok(res)
    }

    fn transform_udtf_as_table_function(
        &self,
        ctx: &dyn TableContext,
        table_args: &TableArgs,
        udtf: UDTFServer,
        func_name: &str,
    ) -> Result<Arc<dyn TableFunction>> {
        UDTFTable::create(ctx, "default", func_name, table_args, udtf)
    }

    #[async_backtrace::framed]
    async fn get_autoincrement_next_value(
        &self,
        req: GetAutoIncrementNextValueReq,
    ) -> Result<GetAutoIncrementNextValueReply> {
        let res = self.ctx.meta.get_auto_increment_next_value(req).await??;
        Ok(res)
    }
}
