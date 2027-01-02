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
use std::sync::Arc;

use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::catalog::StorageDescription;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::StreamColumn;
use databend_common_catalog::table::ColumnStatisticsProvider;
use databend_common_catalog::table::DistributionLevel;
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableStatistics;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BASE_BLOCK_IDS_COLUMN_ID;
use databend_common_expression::CHANGE_ROW_ID_COLUMN_ID;
use databend_common_expression::ColumnId;
use databend_common_expression::ORIGIN_BLOCK_ID_COL_NAME;
use databend_common_expression::ORIGIN_BLOCK_ROW_NUM_COL_NAME;
use databend_common_expression::ORIGIN_VERSION_COL_NAME;
use databend_common_license::license::Feature;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::storage::S3StorageClass;
use databend_common_meta_app::tenant::Tenant;
use databend_common_pipeline::core::Pipeline;
use databend_common_sql::binder::STREAM_COLUMN_FACTORY;
use databend_common_storage::StorageMetrics;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::operations::SnapshotSchema;
use databend_common_storages_fuse::operations::StreamBacklog;
use databend_storages_common_table_meta::table::ChangeType;
use databend_storages_common_table_meta::table::OPT_KEY_DATABASE_ID;
use databend_storages_common_table_meta::table::OPT_KEY_MODE;
use databend_storages_common_table_meta::table::OPT_KEY_SNAPSHOT_LOCATION;
use databend_storages_common_table_meta::table::OPT_KEY_SOURCE_DATABASE_ID;
use databend_storages_common_table_meta::table::OPT_KEY_SOURCE_SHARED_DATABASE_ID;
use databend_storages_common_table_meta::table::OPT_KEY_SOURCE_TABLE_ID;
use databend_storages_common_table_meta::table::OPT_KEY_TABLE_VER;
use databend_storages_common_table_meta::table::StreamMode;

pub const STREAM_ENGINE: &str = "STREAM";

pub struct StreamTable {
    info: TableInfo,
    max_batch_size: Option<u64>,

    source_table: Option<Arc<dyn Table>>,
    /// The database name that `source_table` was resolved by.
    source_database: Option<String>,
}

impl StreamTable {
    pub fn try_create(info: TableInfo) -> Result<Box<dyn Table>> {
        Ok(Box::new(StreamTable {
            info,
            max_batch_size: None,
            source_table: None,
            source_database: None,
        }))
    }

    /// Bind the stream to the current schema and policies, even when reading an older batch.
    pub fn bind_source(
        &self,
        source: Arc<dyn Table>,
        source_database: String,
        max_batch_size: Option<u64>,
    ) -> Arc<dyn Table> {
        let mut info = self.info.clone();
        let meta = &source.get_table_info().meta;
        info.meta.schema = source.schema();
        info.meta.column_mask_policy = meta.column_mask_policy.clone();
        info.meta.column_mask_policy_columns_ids = meta.column_mask_policy_columns_ids.clone();
        info.meta.masking_where_use_unmasked_value = meta.masking_where_use_unmasked_value.clone();
        info.meta.row_access_policy = meta.row_access_policy.clone();
        info.meta.row_access_policy_columns_ids = meta.row_access_policy_columns_ids.clone();
        Arc::new(Self {
            info,
            max_batch_size,
            source_table: Some(source),
            source_database: Some(source_database),
        })
    }

    /// The database and table names of the bound base table, as the binder resolved them.
    pub fn bound_source_name(&self) -> Option<(&str, &str)> {
        let source = self.source_table.as_ref()?;
        Some((self.source_database.as_deref()?, source.name()))
    }

    pub fn description() -> StorageDescription {
        StorageDescription {
            engine_name: STREAM_ENGINE.to_string(),
            comment: "STREAM Storage Engine".to_string(),
            ..Default::default()
        }
    }

    pub fn try_from_table(tbl: &dyn Table) -> Result<&StreamTable> {
        tbl.as_any().downcast_ref::<StreamTable>().ok_or_else(|| {
            ErrorCode::Internal(format!(
                "expects table of engine STREAM, but got {}",
                tbl.engine()
            ))
        })
    }

    pub async fn source_table(&self, ctx: Arc<dyn TableContext>) -> Result<Arc<dyn Table>> {
        self.resolve_source(ctx, None).await
    }

    /// Resolve the database once for both the table lookup and column visibility checks.
    pub async fn source_table_with_database(
        &self,
        ctx: Arc<dyn TableContext>,
        catalog: &dyn Catalog,
    ) -> Result<(Arc<dyn Table>, String, u64)> {
        let (name, id) = self.source_database(catalog, &ctx.get_tenant()).await?;
        let source = self.resolve_source(ctx, Some(&name)).await?;
        Ok((source, name, id))
    }

    async fn resolve_source(
        &self,
        ctx: Arc<dyn TableContext>,
        database: Option<&str>,
    ) -> Result<Arc<dyn Table>> {
        if self.source_shared_database_id()?.is_some() {
            LicenseManagerSwitch::instance()
                .check_enterprise_enabled(ctx.get_license_key(), Feature::DataSharing)?;
        }
        let mut bound_source = self.source_table.clone();
        if bound_source.is_none() {
            // Pipeline construction recreates STREAM from TableInfo, which does
            // not carry its bound source. Reuse this query's stream view, not the
            // ordinary source-table cache. A fresh worker still resolves the share.
            if let Some(table) = ctx.get_cached_stream(self.info.ident.table_id) {
                bound_source = Self::try_from_table(table.as_ref())?.source_table.clone();
            }
        }
        let source = if let Some(source) = bound_source {
            source
        } else {
            let catalog = ctx.get_catalog(self.info.catalog()).await?;
            let source_table_name = self.source_table_name(catalog.as_ref()).await?;
            let resolved;
            let database = match database {
                Some(name) => name,
                None => {
                    resolved = self
                        .source_database_name(catalog.as_ref(), &ctx.get_tenant())
                        .await?;
                    &resolved
                }
            };
            ctx.get_table(self.info.catalog(), database, &source_table_name)
                .await?
        };

        self.check_source(source.as_ref())?;
        Ok(source)
    }

    /// Checks that `source` is still the base table of this stream and still tracks the
    /// changes since the stream offset.
    pub fn check_source(&self, source: &dyn Table) -> Result<()> {
        self.check_source_id(source)?;
        let fuse_table = FuseTable::try_from_table(source)?;
        fuse_table.check_changes_valid(&source.get_table_info().desc, self.offset()?)
    }

    fn check_source_id(&self, source: &dyn Table) -> Result<()> {
        // A dropped table's name may have been reused.
        if source.get_id() != self.source_table_id()? {
            return Err(ErrorCode::IllegalStream(format!(
                "Base table {} dropped, cannot read from stream {}",
                source.get_table_info().desc,
                self.info.desc,
            )));
        }
        Ok(())
    }

    pub async fn navigate_within_batch_limit(
        &self,
        source: Arc<dyn Table>,
        batch_limit: Option<u64>,
        enable_snapshot_forward_scan: bool,
        s3_storage_class: S3StorageClass,
    ) -> Result<Arc<dyn Table>> {
        self.check_source_id(source.as_ref())?;
        let Some(batch_limit) = batch_limit else {
            return Ok(source);
        };

        let fuse_table = FuseTable::try_from_table(source.as_ref())?;
        fuse_table.check_changes_valid(&source.get_table_info().desc, self.offset()?)?;

        let Some(batch_table) = fuse_table
            .find_stream_batch_snapshot(
                self.snapshot_loc().as_ref(),
                &self.mode(),
                batch_limit,
                enable_snapshot_forward_scan,
                s3_storage_class,
                SnapshotSchema::Current,
            )
            .await?
        else {
            return Ok(source);
        };

        Ok(Arc::<FuseTable>::from(batch_table))
    }

    pub fn max_batch_size(&self) -> Option<u64> {
        self.max_batch_size
    }

    pub fn offset(&self) -> Result<u64> {
        let table_version = self
            .info
            .options()
            .get(OPT_KEY_TABLE_VER)
            .ok_or_else(|| ErrorCode::Internal("table version must be set"))?
            .parse::<u64>()?;
        Ok(table_version)
    }

    pub fn mode(&self) -> StreamMode {
        self.info
            .options()
            .get(OPT_KEY_MODE)
            .and_then(|s| s.parse::<StreamMode>().ok())
            .unwrap_or(StreamMode::AppendOnly)
    }

    pub fn snapshot_loc(&self) -> Option<String> {
        self.info.options().get(OPT_KEY_SNAPSHOT_LOCATION).cloned()
    }

    pub fn source_table_id(&self) -> Result<u64> {
        let table_id = self
            .info
            .options()
            .get(OPT_KEY_SOURCE_TABLE_ID)
            .ok_or_else(|| ErrorCode::Internal("source table id must be set"))?
            .parse::<u64>()?;
        Ok(table_id)
    }

    pub async fn source_table_name(&self, catalog: &dyn Catalog) -> Result<String> {
        let source_table_id = self.source_table_id()?;
        catalog
            .get_table_name_by_id(source_table_id)
            .await
            .and_then(|opt| {
                opt.ok_or_else(|| {
                    ErrorCode::UnknownTable(format!("Unknown table id: '{}'", source_table_id))
                })
            })
    }

    pub fn source_shared_database_id(&self) -> Result<Option<u64>> {
        self.info
            .options()
            .get(OPT_KEY_SOURCE_SHARED_DATABASE_ID)
            .map(|id| id.parse::<u64>().map_err(ErrorCode::from))
            .transpose()
    }

    /// The source database id kept in the stream options. Streams created before that option
    /// existed return `None`; `source_database_id` reads it from the source table instead.
    pub fn source_database_id_option(&self) -> Result<Option<u64>> {
        if let Some(id) = self.source_shared_database_id()? {
            return Ok(Some(id));
        }
        Ok(self
            .info
            .options()
            .get(OPT_KEY_SOURCE_DATABASE_ID)
            .map(|s| s.parse::<u64>().map_err(|e| e.to_string()))
            .transpose()?)
    }

    pub async fn source_database_id(&self, catalog: &dyn Catalog) -> Result<u64> {
        let source_db_id = match self.source_database_id_option()? {
            Some(v) => v,
            None => {
                let source_table_id = self.source_table_id()?;
                let source_table_meta = catalog
                    .get_table_meta_by_id(source_table_id)
                    .await?
                    .ok_or_else(|| ErrorCode::Internal("source database id must be set"))?;
                source_table_meta
                    .data
                    .options
                    .get(OPT_KEY_DATABASE_ID)
                    .ok_or_else(|| {
                        ErrorCode::Internal(format!(
                            "Invalid fuse table, table option {} not found when getting source database id",
                            OPT_KEY_DATABASE_ID
                        ))
                    })?
                    .parse::<u64>()?
            }
        };
        Ok(source_db_id)
    }

    pub async fn source_database_name(
        &self,
        catalog: &dyn Catalog,
        tenant: &Tenant,
    ) -> Result<String> {
        Ok(self.source_database(catalog, tenant).await?.0)
    }

    async fn source_database(
        &self,
        catalog: &dyn Catalog,
        tenant: &Tenant,
    ) -> Result<(String, u64)> {
        let source_db_id = self.source_database_id(catalog).await?;
        let name = catalog.get_db_name_by_id(source_db_id).await?;
        if self.source_shared_database_id()?.is_some() {
            // Dropped database IDs retain their name mapping. A same-name replacement
            // can expose the same provider table, so checking the table ID is insufficient.
            let database = catalog.get_database(tenant, &name).await?;
            if database.get_db_info().database_id.db_id != source_db_id {
                return Err(ErrorCode::IllegalStream(format!(
                    "Base database '{}' (id: {}) dropped, cannot read from stream {}",
                    name, source_db_id, self.info.desc,
                )));
            }
        }
        Ok((name, source_db_id))
    }

    #[async_backtrace::framed]
    async fn do_read_partitions(
        &self,
        ctx: Arc<dyn TableContext>,
        push_downs: Option<PushDownInfo>,
    ) -> Result<(PartStatistics, Partitions)> {
        let table = self.source_table(ctx.clone()).await?;
        let fuse_table = FuseTable::try_from_table(table.as_ref())?;
        let change_type = push_downs.as_ref().map_or(ChangeType::Append, |v| {
            v.change_type.clone().unwrap_or(ChangeType::Append)
        });
        fuse_table
            .do_read_changes_partitions(ctx, push_downs, change_type, &self.snapshot_loc())
            .await
    }

    pub fn check_stream_status(
        &self,
        source_seq: u64,
        source_snapshot_loc: Option<&str>,
    ) -> Result<StreamStatus> {
        // Enabling change tracking may advance only the source metadata sequence. Equal snapshot
        // locations still represent the same data boundary and must not report pending data.
        let at_same_data_boundary =
            source_seq == self.offset()? || source_snapshot_loc == self.snapshot_loc().as_deref();
        let status = if at_same_data_boundary {
            StreamStatus::NoData
        } else {
            StreamStatus::MayHaveData
        };
        Ok(status)
    }

    #[fastrace::trace]
    pub async fn stream_backlog(&self, ctx: Arc<dyn TableContext>) -> Result<StreamBacklog> {
        let table = self.source_table(ctx.clone()).await?;
        let fuse_table = FuseTable::try_from_table(table.as_ref())?;
        fuse_table
            .stream_backlog(ctx, &self.mode(), &self.snapshot_loc(), self.offset()?)
            .await
    }
}

#[async_trait::async_trait]
impl Table for StreamTable {
    fn distribution_level(&self) -> DistributionLevel {
        DistributionLevel::Cluster
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn get_table_info(&self) -> &TableInfo {
        &self.info
    }

    fn get_data_metrics(&self) -> Option<Arc<StorageMetrics>> {
        self.source_table
            .as_ref()
            .and_then(|source| source.get_data_metrics())
    }

    fn stream_source_table_info(&self) -> Option<&TableInfo> {
        self.source_table
            .as_ref()
            .map(|table| table.get_table_info())
    }

    fn supported_internal_column(&self, column_id: ColumnId) -> bool {
        (BASE_BLOCK_IDS_COLUMN_ID..=CHANGE_ROW_ID_COLUMN_ID).contains(&column_id)
    }

    /// whether column prune(projection) can help in table read
    fn support_column_projection(&self) -> bool {
        true
    }

    fn stream_columns(&self) -> Vec<StreamColumn> {
        vec![
            STREAM_COLUMN_FACTORY
                .get_stream_column(ORIGIN_VERSION_COL_NAME)
                .unwrap(),
            STREAM_COLUMN_FACTORY
                .get_stream_column(ORIGIN_BLOCK_ID_COL_NAME)
                .unwrap(),
            STREAM_COLUMN_FACTORY
                .get_stream_column(ORIGIN_BLOCK_ROW_NUM_COL_NAME)
                .unwrap(),
        ]
    }

    #[fastrace::trace]
    #[async_backtrace::framed]
    async fn read_partitions(
        &self,
        ctx: Arc<dyn TableContext>,
        push_downs: Option<PushDownInfo>,
        _dry_run: bool,
    ) -> Result<(PartStatistics, Partitions)> {
        self.do_read_partitions(ctx, push_downs).await
    }

    #[fastrace::trace]
    fn read_data(
        &self,
        ctx: Arc<dyn TableContext>,
        plan: &DataSourcePlan,
        pipeline: &mut Pipeline,
        cache_policy: CachePolicy,
    ) -> Result<()> {
        let table = databend_common_base::runtime::block_on(self.source_table(ctx.clone()))?;
        table.read_data(ctx, plan, pipeline, cache_policy)
    }

    async fn table_statistics(
        &self,
        ctx: Arc<dyn TableContext>,
        _require_fresh: bool,
        change_type: Option<ChangeType>,
    ) -> Result<Option<TableStatistics>> {
        let table = self.source_table(ctx.clone()).await?;
        let fuse_table = FuseTable::try_from_table(table.as_ref())?;
        let change_type = change_type.unwrap_or(ChangeType::Append);
        fuse_table
            .changes_table_statistics(ctx, &self.snapshot_loc(), change_type)
            .await
    }

    #[async_backtrace::framed]
    async fn column_statistics_provider(
        &self,
        ctx: Arc<dyn TableContext>,
    ) -> Result<Box<dyn ColumnStatisticsProvider>> {
        let table = self.source_table(ctx.clone()).await?;
        table.column_statistics_provider(ctx).await
    }

    #[async_backtrace::framed]
    async fn generate_changes_query(
        &self,
        ctx: Arc<dyn TableContext>,
        database_name: &str,
        table_name: &str,
        with_options: &str,
    ) -> Result<String> {
        let table = self.source_table(ctx.clone()).await?;
        let fuse_table = FuseTable::try_from_table(table.as_ref())?;
        let quote = ctx.get_settings().get_sql_dialect()?.default_ident_quote();
        let table_desc =
            format!("{quote}{database_name}{quote}.{quote}{table_name}{quote}{with_options}");
        let changes_query = fuse_table
            .get_changes_query(
                ctx,
                &self.mode(),
                &self.snapshot_loc(),
                table_desc,
                self.offset()?,
            )
            .await?;
        Ok(changes_query.query)
    }
}

pub enum StreamStatus {
    MayHaveData,
    NoData,
}

pub(crate) fn extract_fully_qualified_stream_name(
    ctx: &dyn TableContext,
    target: &str,
) -> Result<(String, String, String)> {
    let stream_name_vec: Vec<&str> = target.split('.').collect();
    let (catalog, database, stream) = match stream_name_vec.as_slice() {
        [stream] => (
            ctx.get_current_catalog(),
            ctx.get_current_database(),
            (*stream).to_owned(),
        ),
        [db, stream] => (
            ctx.get_current_catalog(),
            (*db).to_owned(),
            (*stream).to_owned(),
        ),
        [cat, db, stream] => ((*cat).to_owned(), (*db).to_owned(), (*stream).to_owned()),
        _ => {
            return Err(ErrorCode::BadArguments(
                "Invalid stream name. Use the format '[catalog.][database.]stream'",
            ));
        }
    };
    Ok((catalog, database, stream))
}
