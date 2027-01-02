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
use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::Utc;
use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::catalog::StorageDescription;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::row_fetch::RowFetchSemaphores;
use databend_common_catalog::row_fetch::RowFetcher;
use databend_common_catalog::table::ColumnStatisticsProvider;
use databend_common_catalog::table::DistributionLevel;
use databend_common_catalog::table::NavigationPoint;
use databend_common_catalog::table::Table;
use databend_common_catalog::table::TableStatistics;
use databend_common_catalog::table::TimeNavigation;
use databend_common_catalog::table_args::TableArgs;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::ICEBERG_ROW_ID_COLUMN_ID;
use databend_common_expression::LAST_UPDATED_SEQ_NUM_COLUMN_ID;
use databend_common_expression::ROW_ID_COLUMN_ID;
use databend_common_expression::TableSchema;
use databend_common_meta_app::schema::CatalogInfo;
use databend_common_meta_app::schema::TableIdent;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::TableMeta;
use databend_common_meta_app::schema::UpdateStreamMetaReq;
use databend_common_meta_app::schema::UpsertTableCopiedFileReq;
use databend_common_pipeline::core::Pipeline;
use databend_storages_common_table_meta::meta::SnapshotId;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::table::ChangeType;
use iceberg::spec::FormatVersion;
use iceberg::spec::Operation;
use iceberg::spec::Transform;

use crate::IcebergMutableCatalog;
use crate::catalog::commit_client::CatalogInfoCommitBackend;
use crate::catalog::credential::with_refreshing_credentials;
use crate::meta::cache::evict_table_cache_cluster;
use crate::meta::cache::load_snapshot_statistics;
use crate::meta::cache::seed_snapshot_statistics;
use crate::meta::copy_history::lookup_copied_files_for_table;
use crate::meta::schema::get_table_schema;
use crate::meta::statistics::IcebergStatistics;
use crate::meta::wire::ICEBERG_SNAPSHOT_ID_OPT;
use crate::meta::wire::build_engine_options;
use crate::meta::wire::build_engine_options_for_snapshot;
use crate::meta::wire::parse_engine_options;
use crate::meta::wire::parse_snapshot_id;
use crate::read::pipeline::build_read_pipeline;
use crate::read::plan::plan_read_partitions;
use crate::write::commit::IcebergCommitSink;
use crate::write::commit::verify_compatible_write_metadata;
use crate::write::rolling_writer::IcebergDataFileWriter;
use crate::write::route::IcebergPartitionExchange;
use crate::write::snapshot_commit::commit_replace_all;

pub const ICEBERG_ENGINE: &str = "ICEBERG";

#[derive(Clone)]
pub struct IcebergTable {
    info: TableInfo,
    pub table: iceberg::table::Table,
    /// `None` means `current_snapshot_id`.
    pub snapshot_id: Option<i64>,
    catalog: Arc<dyn iceberg::Catalog>,
}

impl IcebergTable {
    pub fn try_create(info: TableInfo) -> Result<Box<dyn Table>> {
        let (table, statistics) = parse_engine_options(&info.meta.engine_options)?;
        let snapshot_id = parse_snapshot_id(&info.meta.engine_options)?;
        let catalog = IcebergMutableCatalog::try_create(info.catalog_info.clone())?;
        let catalog = catalog.iceberg_catalog()?;
        let table = with_refreshing_credentials(catalog.clone(), table)?;
        if let Some(stats) = statistics {
            seed_snapshot_statistics(&table, snapshot_id, stats);
        }

        Ok(Box::new(Self {
            info,
            table,
            snapshot_id,
            catalog,
        }))
    }

    pub fn iceberg_table(&self) -> &iceberg::table::Table {
        &self.table
    }

    pub fn catalog(&self) -> &Arc<dyn iceberg::Catalog> {
        &self.catalog
    }

    pub(crate) fn insert_engine_option(&mut self, key: String, value: String) {
        self.info.meta.engine_options.insert(key, value);
    }

    pub fn is_partitioned(&self) -> bool {
        self.table
            .metadata()
            .default_partition_spec()
            .fields()
            .iter()
            .any(|field| !matches!(field.transform, Transform::Void))
    }

    pub fn description() -> StorageDescription {
        StorageDescription {
            engine_name: ICEBERG_ENGINE.to_string(),
            comment: "ICEBERG Storage Engine".to_string(),
            support_cluster_key: false,
        }
    }

    pub async fn load_iceberg_table(
        ctl: Arc<dyn iceberg::Catalog>,
        database: &str,
        table_name: &str,
    ) -> Result<iceberg::table::Table> {
        let db_ident = iceberg::NamespaceIdent::new(database.to_string());
        let table_ident = iceberg::TableIdent::new(db_ident, table_name.to_string());
        let table = ctl.load_table(&table_ident).await.map_err(|err| {
            let err_str = format!("{err:?}");
            if err_str.contains("does not exist")
                || err_str.contains("NoSuchTableError")
                || err_str.contains("TableNotFound")
                || err_str.contains("not found")
            {
                ErrorCode::UnknownTable(format!(
                    "Iceberg table '{database}.{table_name}' not found: {err_str}"
                ))
            } else {
                ErrorCode::ReadTableDataError(format!("Iceberg catalog load failed: {err_str}"))
            }
        })?;
        with_refreshing_credentials(ctl, table)
    }

    pub fn get_schema(table: &iceberg::table::Table) -> Result<TableSchema> {
        get_table_schema(table)
    }

    pub fn build_engine_options(
        table: &iceberg::table::Table,
        statistics: &IcebergStatistics,
    ) -> Result<BTreeMap<String, String>> {
        build_engine_options(table, Some(statistics))
    }

    pub fn parse_engine_options(
        options: &BTreeMap<String, String>,
    ) -> Result<(iceberg::table::Table, IcebergStatistics)> {
        let (table, stats) = parse_engine_options(options)?;
        Ok((table, stats.map(|s| (*s).clone()).unwrap_or_default()))
    }

    pub fn try_from_table(tbl: &dyn Table) -> Result<&Self> {
        tbl.as_any().downcast_ref::<Self>().ok_or_else(|| {
            ErrorCode::Internal(format!(
                "expects table of engine iceberg, but got {}",
                tbl.engine()
            ))
        })
    }

    pub(crate) fn from_iceberg_table(
        ctl: Arc<dyn iceberg::Catalog>,
        catalog_info: Arc<CatalogInfo>,
        database_name: &str,
        table_name: &str,
        table: iceberg::table::Table,
    ) -> Result<IcebergTable> {
        let table_schema = get_table_schema(&table)?;
        let engine_options = build_engine_options(&table, None)?;
        let mut options = BTreeMap::new();
        for key in ["enable_schema_evolution", "enable_copy_dedup_full_path"] {
            if let Some(val) = table.metadata().properties().get(key) {
                options.insert(key.to_string(), val.clone());
            }
        }

        let info = TableInfo {
            ident: TableIdent::new(0, 0),
            desc: format!("{database_name}.{table_name}"),
            name: table_name.to_string(),
            meta: TableMeta {
                schema: Arc::new(table_schema),
                engine: "iceberg".to_string(),
                options,
                engine_options,
                created_on: Utc::now(),
                ..Default::default()
            },
            catalog_info,
            ..Default::default()
        };

        Ok(Self {
            info,
            table,
            snapshot_id: None,
            catalog: ctl,
        })
    }

    #[async_backtrace::framed]
    pub async fn try_create_from_iceberg_catalog(
        ctl: Arc<dyn iceberg::Catalog>,
        catalog_info: Arc<CatalogInfo>,
        database_name: &str,
        table_name: &str,
    ) -> Result<IcebergTable> {
        let table = Self::load_iceberg_table(ctl.clone(), database_name, table_name).await?;
        Self::from_iceberg_table(ctl, catalog_info, database_name, table_name, table)
    }

    fn target_snapshot(&self) -> Option<&iceberg::spec::Snapshot> {
        match self.snapshot_id {
            Some(id) => self.table.metadata().snapshot_by_id(id).map(Arc::as_ref),
            None => self.table.metadata().current_snapshot().map(Arc::as_ref),
        }
    }

    pub fn append_data_with_row_lineage(
        &self,
        ctx: Arc<dyn TableContext>,
        pipeline: &mut Pipeline,
        preserve_row_id: bool,
    ) -> Result<()> {
        if self.is_partitioned() {
            let max_threads = (ctx.get_settings().get_max_threads()? as usize).max(1);
            let lanes = pipeline.output_len().max(1).min(max_threads);
            if lanes > 1 {
                pipeline.exchange(
                    lanes,
                    Arc::new(IcebergPartitionExchange::try_create(&self.table)?),
                )?;
            }
        }
        let table = self.clone();
        pipeline.add_transform(|input, output| {
            IcebergDataFileWriter::try_create_with_lineage(
                ctx.clone(),
                &table,
                input,
                output,
                preserve_row_id,
            )
        })
    }
}

#[async_trait]
impl Table for IcebergTable {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn distribution_level(&self) -> DistributionLevel {
        DistributionLevel::Cluster
    }

    fn supported_internal_column(&self, column_id: ColumnId) -> bool {
        matches!(
            column_id,
            ROW_ID_COLUMN_ID | ICEBERG_ROW_ID_COLUMN_ID | LAST_UPDATED_SEQ_NUM_COLUMN_ID
        ) && !crate::read::pipeline::is_orc_table(&self.table)
    }

    fn preserves_iceberg_row_id_on_update(&self) -> bool {
        self.table.metadata().format_version() >= FormatVersion::V3
            && !crate::read::pipeline::is_orc_table(&self.table)
    }

    fn optimize_table_compact_blocks_only(&self) -> bool {
        true
    }

    fn support_prewhere(&self) -> bool {
        !crate::read::pipeline::is_orc_table(&self.table)
    }

    fn supported_lazy_materialize(&self) -> bool {
        !crate::read::pipeline::is_orc_table(&self.table)
    }

    fn create_row_fetcher(
        &self,
        ctx: Arc<dyn TableContext>,
        row_id_col_offset: usize,
        source: &DataSourcePlan,
        projection: Projection,
        need_wrap_nullable: bool,
        _cache_policy: CachePolicy,
        semaphores: RowFetchSemaphores,
    ) -> Result<RowFetcher> {
        crate::read::row_fetch::create_iceberg_row_fetcher(
            self,
            ctx,
            row_id_col_offset,
            source,
            projection,
            need_wrap_nullable,
            semaphores,
        )
    }

    fn support_virtual_column(&self) -> bool {
        !crate::read::pipeline::is_orc_table(&self.table)
            && self.schema().fields().iter().any(|f| {
                matches!(
                    f.data_type().remove_nullable(),
                    databend_common_expression::TableDataType::Variant
                )
            })
    }

    fn get_table_info(&self) -> &TableInfo {
        &self.info
    }

    fn name(&self) -> &str {
        &self.get_table_info().name
    }

    async fn table_statistics(
        &self,
        _ctx: Arc<dyn TableContext>,
        _require_fresh: bool,
        _change_type: Option<ChangeType>,
    ) -> Result<Option<TableStatistics>> {
        if self.target_snapshot().is_none() {
            return Ok(None);
        }
        let stats = load_snapshot_statistics(&self.table, self.snapshot_id).await?;
        Ok(Some(TableStatistics {
            num_rows: Some(stats.record_count),
            data_size_compressed: Some(stats.file_size_in_bytes),
            number_of_segments: Some(stats.number_of_manifest_files),
            number_of_blocks: Some(stats.number_of_data_files),
            ..Default::default()
        }))
    }

    #[async_backtrace::framed]
    async fn column_statistics_provider(
        &self,
        _ctx: Arc<dyn TableContext>,
    ) -> Result<Box<dyn ColumnStatisticsProvider>> {
        let stats = load_snapshot_statistics(&self.table, self.snapshot_id).await?;
        Ok(Box::new((*stats).clone()))
    }

    #[async_backtrace::framed]
    async fn read_partitions(
        &self,
        ctx: Arc<dyn TableContext>,
        push_downs: Option<PushDownInfo>,
        _dry_run: bool,
    ) -> Result<(PartStatistics, Partitions)> {
        plan_read_partitions(
            &self.table,
            self.snapshot_id,
            &self.schema(),
            ctx,
            push_downs,
        )
        .await
    }

    fn read_data(
        &self,
        ctx: Arc<dyn TableContext>,
        plan: &DataSourcePlan,
        pipeline: &mut Pipeline,
        _cache_policy: CachePolicy,
    ) -> Result<()> {
        build_read_pipeline(
            &self.table,
            self.catalog.clone(),
            self.info.schema(),
            ctx,
            plan,
            pipeline,
        )
    }

    fn append_data(
        &self,
        ctx: Arc<dyn TableContext>,
        pipeline: &mut Pipeline,
        _table_meta_timestamps: TableMetaTimestamps,
    ) -> Result<()> {
        self.append_data_with_row_lineage(ctx, pipeline, false)
    }

    fn commit_insertion(
        &self,
        ctx: Arc<dyn TableContext>,
        pipeline: &mut Pipeline,
        copied_files: Option<UpsertTableCopiedFileReq>,
        _update_stream_meta: Vec<UpdateStreamMetaReq>,
        overwrite: bool,
        _prev_snapshot_id: Option<SnapshotId>,
        _table_meta_timestamps: TableMetaTimestamps,
    ) -> Result<()> {
        if self.snapshot_id.is_some() {
            return Err(ErrorCode::TableEngineNotSupported(
                "INSERT is not supported on a time-travel Iceberg table snapshot".to_string(),
            ));
        }
        pipeline.try_resize(1)?;
        pipeline.add_sink(|input| {
            IcebergCommitSink::try_create(input, ctx.clone(), self, overwrite, copied_files.clone())
        })?;
        Ok(())
    }

    fn requires_distributed_copy_shuffle(&self) -> bool {
        self.is_partitioned()
    }

    #[async_backtrace::framed]
    async fn evolve_schema_for_copy(
        &self,
        new_schema: &databend_common_expression::TableSchema,
        case_sensitive: bool,
    ) -> Result<Option<Arc<dyn Table>>> {
        let evolved =
            IcebergTable::evolve_schema_for_copy(self, new_schema, case_sensitive).await?;
        Ok(Some(Arc::new(evolved)))
    }

    #[async_backtrace::framed]
    async fn get_copied_files(
        &self,
        files: &[String],
        expire_hours: u64,
    ) -> Result<Option<BTreeMap<String, databend_common_meta_app::schema::TableCopiedFileInfo>>>
    {
        let table = self.table.clone();
        let files = files.to_vec();
        let found = GlobalQueryRuntime::run("IcebergTable::get_copied_files", async move {
            lookup_copied_files_for_table(&table, &files, expire_hours).await
        })
        .await?;
        Ok(Some(found))
    }

    #[async_backtrace::framed]
    async fn truncate(&self, _ctx: Arc<dyn TableContext>, _pipeline: &mut Pipeline) -> Result<()> {
        if self.snapshot_id.is_some() {
            return Err(ErrorCode::TableEngineNotSupported(
                "TRUNCATE TABLE is not supported on a time-travel Iceberg table snapshot"
                    .to_string(),
            ));
        }
        let table = self.table.clone();
        let catalog = self.catalog.clone();
        let catalog_info = self.info.catalog_info.clone();
        let db_name = table.identifier().namespace().to_url_string();
        let table_name = table.identifier().name().to_string();

        GlobalQueryRuntime::run("IcebergTable::truncate", async move {
            let latest_table = Self::load_iceberg_table(catalog, &db_name, &table_name).await?;
            verify_compatible_write_metadata(&table, &latest_table)?;
            let committer = CatalogInfoCommitBackend(catalog_info.clone());
            commit_replace_all(
                latest_table,
                &committer,
                Vec::new(),
                Operation::Delete,
                std::collections::HashMap::new(),
            )
            .await?;
            evict_table_cache_cluster(&catalog_info, &db_name, &table_name).await;
            Ok(())
        })
        .await
    }

    fn table_args(&self) -> Option<TableArgs> {
        None
    }

    fn support_column_projection(&self) -> bool {
        true
    }

    fn support_distributed_insert(&self) -> bool {
        true
    }

    #[async_backtrace::framed]
    async fn navigate_to(
        &self,
        _ctx: &Arc<dyn TableContext>,
        navigation: &TimeNavigation,
    ) -> Result<Arc<dyn Table>> {
        let snapshot_id = match navigation {
            TimeNavigation::TimeTravel { point: np, .. } => match np {
                NavigationPoint::SnapshotID(sid) => {
                    let sid = sid.parse::<i64>()?;
                    self.table.metadata().snapshot_by_id(sid).map(|_| sid)
                }
                NavigationPoint::TimePoint(dt) => {
                    let ts = dt.timestamp_millis();
                    self.table
                        .metadata()
                        .history()
                        .iter()
                        .filter(|log| log.timestamp_ms < ts)
                        .max_by_key(|log| log.timestamp_ms)
                        .map(|s| s.snapshot_id)
                }
                _ => {
                    return Err(ErrorCode::Unimplemented(format!(
                        "Time travel operation is not supported for the table '{}', which uses the '{}' engine.",
                        self.name(),
                        self.get_table_info().engine(),
                    )));
                }
            },
            _ => {
                return Err(ErrorCode::Unimplemented(format!(
                    "Time travel operation is not supported for the table '{}', which uses the '{}' engine.",
                    self.name(),
                    self.get_table_info().engine(),
                )));
            }
        };

        let snapshot_id = snapshot_id.ok_or_else(|| {
            ErrorCode::TableHistoricalDataNotFound("No historical data found at given point")
        })?;
        if self.table.metadata().snapshot_by_id(snapshot_id).is_none() {
            return Err(ErrorCode::TableHistoricalDataNotFound(format!(
                "Snapshot {snapshot_id} not found in table '{}'",
                self.name()
            )));
        }

        let mut info = self.info.clone();
        info.meta.engine_options =
            build_engine_options_for_snapshot(&self.table, Some(snapshot_id), None)?;
        info.meta
            .engine_options
            .insert(ICEBERG_SNAPSHOT_ID_OPT.to_string(), snapshot_id.to_string());
        let (table, _) = parse_engine_options(&info.meta.engine_options)?;
        let table = with_refreshing_credentials(self.catalog.clone(), table)?;
        Ok(Arc::new(IcebergTable {
            info,
            table,
            snapshot_id: Some(snapshot_id),
            catalog: self.catalog.clone(),
        }))
    }
}
