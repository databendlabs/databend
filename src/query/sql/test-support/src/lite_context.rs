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
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::RwLock;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use chrono::Utc;
use databend_common_ast::ast::ColumnExpr;
use databend_common_ast::ast::CreateTableSource;
use databend_common_ast::ast::Engine;
use databend_common_ast::ast::Statement;
use databend_common_base::base::BuildInfo;
use databend_common_base::base::BuildInfoRef;
use databend_common_base::base::GlobalInstance;
use databend_common_base::base::Progress;
use databend_common_base::base::ProgressValues;
use databend_common_base::base::Version;
use databend_common_base::base::WatchNotify;
use databend_common_base::runtime::ExecutorStatsSnapshot;
use databend_common_base::runtime::PerfConfig;
use databend_common_base::runtime::PerfEvent;
use databend_common_catalog::BasicColumnStatistics;
use databend_common_catalog::TableStatistics;
use databend_common_catalog::catalog::Catalog;
use databend_common_catalog::catalog::CatalogCreator;
use databend_common_catalog::catalog::CatalogManager;
use databend_common_catalog::cluster_info::Cluster;
use databend_common_catalog::database::Database;
use databend_common_catalog::lock::LockTableOption;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::StreamColumn;
use databend_common_catalog::query_kind::QueryKind;
use databend_common_catalog::runtime_filter_info::RuntimeFilterEntry;
use databend_common_catalog::runtime_filter_info::RuntimeFilterReady;
use databend_common_catalog::runtime_filter_info::RuntimeFilterReport;
use databend_common_catalog::session_type::SessionType;
use databend_common_catalog::statistics::data_cache_statistics::DataCacheMetrics;
use databend_common_catalog::table::ColumnStatisticsProvider;
use databend_common_catalog::table::DistributionLevel;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::ContextError;
use databend_common_catalog::table_context::FilteredCopyFiles;
use databend_common_catalog::table_context::ProcessInfo;
use databend_common_catalog::table_context::StageAttachment;
use databend_common_catalog::table_context::prelude::*;
use databend_common_config::GlobalConfig;
use databend_common_config::InnerConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BLOCK_NAME_COLUMN_ID;
use databend_common_expression::CHANGE_ROW_ID_COLUMN_ID;
use databend_common_expression::ColumnId;
use databend_common_expression::ComputedExpr;
use databend_common_expression::FunctionContext;
use databend_common_expression::ICEBERG_ROW_ID_COLUMN_ID;
use databend_common_expression::LAST_UPDATED_SEQ_NUM_COLUMN_ID;
use databend_common_expression::ORIGIN_BLOCK_ID_COL_NAME;
use databend_common_expression::ORIGIN_BLOCK_ROW_NUM_COL_NAME;
use databend_common_expression::ORIGIN_VERSION_COL_NAME;
use databend_common_expression::QuerySpecificValues;
use databend_common_expression::ROW_ID_COLUMN_ID;
use databend_common_expression::SEGMENT_NAME_COLUMN_ID;
use databend_common_expression::SNAPSHOT_NAME_COLUMN_ID;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::VECTOR_SCORE_COLUMN_ID;
use databend_common_expression::resolve_type_name;
use databend_common_expression::types::NumberDataType;
use databend_common_io::prelude::InputFormatSettings;
use databend_common_io::prelude::OutputFormatSettings;
use databend_common_license::license::Feature;
use databend_common_license::license::LicenseClaims;
use databend_common_license::license_manager::LicenseManager;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_meta_app::principal::*;
use databend_common_meta_app::schema::*;
use databend_common_meta_app::tenant::Tenant;
use databend_common_meta_store::MetaStoreProvider;
use databend_common_pipeline::core::LockGuard;
use databend_common_pipeline::core::PlanProfile;
use databend_common_settings::Settings;
use databend_common_sql::Metadata;
use databend_common_sql::NameResolutionContext;
use databend_common_sql::Planner;
use databend_common_sql::binder::STREAM_COLUMN_FACTORY;
use databend_common_sql::normalize_identifier;
use databend_common_sql::optimize;
use databend_common_sql::optimizer::OptimizerContext;
use databend_common_sql::optimizer::ir::StatContext;
use databend_common_sql::plans::Plan;
use databend_common_statistics::Datum;
use databend_common_statistics::Histogram;
use databend_common_statistics::NdvEstimate;
use databend_common_storage::DataOperator;
use databend_common_storage::FileStatus;
use databend_common_storage::StageFileInfo;
use databend_common_users::GrantObjectVisibilityChecker;
use databend_common_users::Object;
use databend_common_users::UserApiProvider;
use databend_common_users::security_policy_cache::PolicyType;
use databend_common_users::security_policy_cache::RawPolicyDef;
use databend_common_users::security_policy_cache::SecurityPolicyCacheManager;
use databend_meta_client::RpcClientConf;
use databend_meta_client::types::MetaId;
use databend_meta_client::types::NodeInfo;
use databend_meta_client::types::SeqV;
use databend_storages_common_session::SessionState;
use databend_storages_common_session::TxnManager;
use databend_storages_common_session::TxnManagerRef;
use databend_storages_common_table_meta::meta::ColumnCountMinSketch;
use databend_storages_common_table_meta::meta::ColumnTopN;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::table::ChangeType;
use databend_storages_common_table_meta::table::OPT_KEY_CHANGE_TRACKING;

use crate::ReplayInput;
use crate::ReplayRowAccessPolicy;
use crate::ReplayView;
use crate::configure_optimizer_settings;

const LITE_COMMERCIAL_LICENSE_KEY: &str = "lite-test-commercial";
const LITE_VIEW_ENGINE: &str = "VIEW";
const LITE_VIEW_QUERY_KEY: &str = "query";

static TEST_BUILD_INFO: BuildInfo = BuildInfo {
    semantic: Version::new(0, 0, 0),
    commit_detail: String::new(),
    embedded_license: String::new(),
    license_public_key: "",
    commit_authors: "",
    credits_names: "",
    credits_versions: "",
    credits_licenses: "",
    target_features: "",
    build_profile: "",
    opt_level: "",
    telemetry_endpoint: "",
    telemetry_api_key: "",
    telemetry_source: "",
};

thread_local! {
    static INIT_TESTING_GLOBALS: std::sync::Once = const { std::sync::Once::new() };
    static THREAD_CATALOG_MANAGER: std::cell::OnceCell<Arc<CatalogManager>> =
        const { std::cell::OnceCell::new() };
    static THREAD_USER_API_PROVIDER: std::cell::OnceCell<Arc<UserApiProvider>> =
        const { std::cell::OnceCell::new() };
}

pub fn init_testing_globals() {
    init_testing_globals_with_config(InnerConfig::default());
}

pub fn init_testing_globals_with_config(config: InnerConfig) {
    #[cfg(debug_assertions)]
    {
        INIT_TESTING_GLOBALS.with(|init| {
            init.call_once(|| {
                let thread_name = std::thread::current().name().unwrap().to_string();
                GlobalInstance::init_testing(&thread_name);
                GlobalConfig::init(&config, &TEST_BUILD_INFO).expect("init global config");
                LiteLicenseManager::init();
                SecurityPolicyCacheManager::init().unwrap();
            });
        });
    }

    #[cfg(not(debug_assertions))]
    {
        static INIT_GLOBALS: std::sync::Once = std::sync::Once::new();
        INIT_GLOBALS.call_once(|| {
            GlobalInstance::init_production();
            GlobalConfig::init(&config, &TEST_BUILD_INFO).expect("init global config");
            LiteLicenseManager::init();
            SecurityPolicyCacheManager::init().expect("init security policy cache manager");
        });
    }
}

struct LiteLicenseManager;

impl LiteLicenseManager {
    fn init() {
        GlobalInstance::set(Arc::new(LicenseManagerSwitch::create(Box::new(Self))));
    }
}

impl LicenseManager for LiteLicenseManager {
    fn instance() -> Arc<Box<dyn LicenseManager>> {
        GlobalInstance::get()
    }

    fn check_enterprise_enabled(&self, license_key: String, feature: Feature) -> Result<()> {
        if license_key == LITE_COMMERCIAL_LICENSE_KEY {
            return Ok(());
        }

        feature.verify_default("Need Commercial License".to_string())
    }

    fn parse_license(&self, _raw: &str) -> Result<LicenseClaims> {
        Err(ErrorCode::LicenceDenied(
            "Need Commercial License".to_string(),
        ))
    }
}

fn unsupported<T>(name: &str) -> Result<T> {
    Err(ErrorCode::Unimplemented(format!(
        "lite sql harness does not support {name} yet"
    )))
}

type TableKey = (String, String);
type TableMap = HashMap<TableKey, Arc<dyn Table>>;
type ColumnStatsMap = HashMap<String, BasicColumnStatistics>;
type HistogramStatsMap = HashMap<String, Histogram>;

#[derive(Default)]
pub struct FrequencyStatsMap {
    pub top_n: HashMap<String, ColumnTopN>,
    pub count_min_sketch: HashMap<String, ColumnCountMinSketch>,
}

#[derive(Clone)]
struct DummyCatalog {
    info: Arc<CatalogInfo>,
    tables: Arc<RwLock<TableMap>>,
}

impl std::fmt::Debug for DummyCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DummyCatalog")
            .field("info", &self.info)
            .finish_non_exhaustive()
    }
}

impl Default for DummyCatalog {
    fn default() -> Self {
        Self {
            info: Arc::new(CatalogInfo {
                meta: CatalogMeta {
                    catalog_option: CatalogOption::Default,
                    created_on: Utc::now(),
                },
                ..Default::default()
            }),
            tables: Arc::new(RwLock::new(HashMap::new())),
        }
    }
}

impl DummyCatalog {
    fn insert_table(&self, database: &str, table: Arc<dyn Table>) {
        self.tables
            .write()
            .unwrap()
            .insert((database.to_string(), table.name().to_string()), table);
    }

    fn set_table_engine(&self, database: &str, table_name: &str, engine: &str) {
        let mut tables = self.tables.write().unwrap();
        let key = (database.to_string(), table_name.to_string());
        if let Some(table) = tables.get(&key)
            && let Some(fake) = table.as_any().downcast_ref::<FakeTable>()
        {
            let mut fake = fake.clone();
            fake.table_info.meta.engine = engine.to_string();
            tables.insert(key, Arc::new(fake));
        }
    }

    fn set_table_cluster_key(&self, database: &str, table_name: &str, cluster_key: String) {
        let mut tables = self.tables.write().unwrap();
        let key = (database.to_string(), table_name.to_string());
        if let Some(table) = tables.get(&key)
            && let Some(fake) = table.as_any().downcast_ref::<FakeTable>()
        {
            let mut fake = fake.clone();
            fake.table_info.meta.cluster_key_v2 = Some((0, cluster_key));
            tables.insert(key, Arc::new(fake));
        }
    }

    fn add_table_index(&self, req: CreateTableIndexReq) -> Result<()> {
        let mut tables = self.tables.write().unwrap();
        for table in tables.values_mut() {
            if table.get_id() == req.table_id
                && let Some(fake) = table.as_any().downcast_ref::<FakeTable>()
            {
                let mut fake = fake.clone();
                fake.table_info.meta.indexes.insert(
                    req.name.clone(),
                    databend_common_meta_app::schema::TableIndex {
                        name: req.name,
                        version: "v1".to_string(),
                        index_type: req.index_type,
                        column_ids: req.column_ids,
                        sync_creation: req.sync_creation,
                        options: req.options,
                    },
                );
                *table = Arc::new(fake);
                return Ok(());
            }
        }
        Err(ErrorCode::UnknownTableId(format!(
            "Unknown table id {}",
            req.table_id
        )))
    }

    fn clear_tables(&self) {
        self.tables.write().unwrap().clear();
    }
}

#[derive(Debug, Clone)]
struct FakeTable {
    table_info: TableInfo,
    stream_source_table_info: Option<TableInfo>,
    warehouse_distribution: bool,
    table_stats: Option<TableStatistics>,
    num_rows_is_estimate: bool,
    column_stats: HashMap<ColumnId, BasicColumnStatistics>,
    histograms: HashMap<ColumnId, Histogram>,
    top_n: HashMap<ColumnId, ColumnTopN>,
    count_min_sketch: HashMap<ColumnId, ColumnCountMinSketch>,
}

#[derive(Debug, Clone)]
struct FakeColumnStatisticsProvider {
    column_stats: HashMap<ColumnId, BasicColumnStatistics>,
    histograms: HashMap<ColumnId, Histogram>,
    top_n: HashMap<ColumnId, ColumnTopN>,
    count_min_sketch: HashMap<ColumnId, ColumnCountMinSketch>,
    num_rows: Option<u64>,
    num_rows_is_estimate: bool,
}

impl ColumnStatisticsProvider for FakeColumnStatisticsProvider {
    fn column_statistics(&self, column_id: ColumnId) -> Option<&BasicColumnStatistics> {
        self.column_stats.get(&column_id)
    }

    fn num_rows(&self) -> Option<u64> {
        self.num_rows
    }

    fn stats_num_rows(&self) -> Option<u64> {
        self.num_rows
    }

    fn has_inexact_row_count(&self) -> bool {
        self.num_rows_is_estimate
    }

    fn average_size(&self, column_id: ColumnId) -> Option<u64> {
        let num_rows = self.num_rows?;
        if num_rows == 0 {
            return None;
        }
        self.column_stats
            .get(&column_id)
            .map(|stats| stats.in_memory_size() / num_rows)
    }

    fn histogram(&self, column_id: ColumnId) -> Option<Histogram> {
        self.histograms.get(&column_id).cloned()
    }

    fn top_n(&self, column_id: ColumnId) -> Option<ColumnTopN> {
        self.top_n.get(&column_id).cloned()
    }

    fn count_min_sketch(&self, column_id: ColumnId) -> Option<ColumnCountMinSketch> {
        self.count_min_sketch.get(&column_id).cloned()
    }
}

#[async_trait::async_trait]
impl Table for FakeTable {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn get_table_info(&self) -> &TableInfo {
        &self.table_info
    }

    fn stream_source_table_info(&self) -> Option<&TableInfo> {
        self.stream_source_table_info.as_ref()
    }

    fn distribution_level(&self) -> DistributionLevel {
        if self.warehouse_distribution {
            DistributionLevel::Cluster
        } else {
            DistributionLevel::Local
        }
    }

    // for test MERGE INTO, DELETE with `_block_name`, `_segment_name` or `_snapshot_name`,
    // and Fuse search/vector internal columns
    fn supported_internal_column(&self, column_id: ColumnId) -> bool {
        if self.table_info.engine().eq_ignore_ascii_case("ICEBERG") {
            return matches!(
                column_id,
                ROW_ID_COLUMN_ID | ICEBERG_ROW_ID_COLUMN_ID | LAST_UPDATED_SEQ_NUM_COLUMN_ID
            );
        }
        matches!(
            column_id,
            ROW_ID_COLUMN_ID
                | BLOCK_NAME_COLUMN_ID
                | SEGMENT_NAME_COLUMN_ID
                | SNAPSHOT_NAME_COLUMN_ID
        ) || (self.support_index()
            && column_id >= VECTOR_SCORE_COLUMN_ID
            && column_id != CHANGE_ROW_ID_COLUMN_ID)
    }

    fn support_index(&self) -> bool {
        self.table_info.engine().eq_ignore_ascii_case("FUSE")
    }

    fn support_virtual_column(&self) -> bool {
        if self.table_info.engine().eq_ignore_ascii_case("ICEBERG") {
            return self
                .schema()
                .fields()
                .iter()
                .any(|f| matches!(f.data_type().remove_nullable(), TableDataType::Variant));
        }
        self.table_info.get_option("enable_virtual_column", false)
    }

    fn cluster_key_meta(&self) -> Option<(u32, String)> {
        self.table_info.meta.cluster_key_meta()
    }

    fn change_tracking_enabled(&self) -> bool {
        self.table_info
            .meta
            .options
            .get(OPT_KEY_CHANGE_TRACKING)
            .is_some_and(|value| value.eq_ignore_ascii_case("true"))
    }

    fn stream_columns(&self) -> Vec<StreamColumn> {
        if !self.change_tracking_enabled() {
            return vec![];
        }
        [
            ORIGIN_VERSION_COL_NAME,
            ORIGIN_BLOCK_ID_COL_NAME,
            ORIGIN_BLOCK_ROW_NUM_COL_NAME,
        ]
        .into_iter()
        .map(|name| STREAM_COLUMN_FACTORY.get_stream_column(name).unwrap())
        .collect()
    }

    fn support_column_projection(&self) -> bool {
        true
    }

    fn supported_lazy_materialize(&self) -> bool {
        self.table_info.engine().eq_ignore_ascii_case("FUSE")
            || self.table_info.engine().eq_ignore_ascii_case("ICEBERG")
    }

    fn optimize_table_compact_blocks_only(&self) -> bool {
        self.table_info.engine().eq_ignore_ascii_case("ICEBERG")
    }

    fn has_exact_total_row_count(&self) -> bool {
        true
    }

    async fn generate_changes_query(
        &self,
        ctx: Arc<dyn TableContext>,
        database_name: &str,
        table_name: &str,
        _with_options: &str,
    ) -> Result<String> {
        if self.stream_source_table_info.is_none() {
            return Err(ErrorCode::Unimplemented(format!(
                "change query is not supported for test table {database_name}.{table_name}"
            )));
        }

        let quote = ctx.get_settings().get_sql_dialect()?.default_ident_quote();
        Ok(format!(
            "SELECT * FROM {quote}{database_name}{quote}.{quote}{table_name}{quote} AS _change_append$ffffffff"
        ))
    }

    async fn table_statistics(
        &self,
        _ctx: Arc<dyn TableContext>,
        _require_fresh: bool,
        _change_type: Option<ChangeType>,
    ) -> Result<Option<TableStatistics>> {
        Ok(self.table_stats)
    }

    async fn column_statistics_provider(
        &self,
        _ctx: Arc<dyn TableContext>,
    ) -> Result<Box<dyn ColumnStatisticsProvider>> {
        Ok(Box::new(FakeColumnStatisticsProvider {
            column_stats: self.column_stats.clone(),
            histograms: self.histograms.clone(),
            top_n: self.top_n.clone(),
            count_min_sketch: self.count_min_sketch.clone(),
            num_rows: self.table_stats.and_then(|stats| stats.num_rows),
            num_rows_is_estimate: self.num_rows_is_estimate,
        }))
    }

    fn support_prewhere(&self) -> bool {
        true
    }
}

#[async_trait::async_trait]
impl Catalog for DummyCatalog {
    fn name(&self) -> String {
        self.info.catalog_name().to_string()
    }

    fn info(&self) -> Arc<CatalogInfo> {
        self.info.clone()
    }

    fn support_partition(&self) -> bool {
        matches!(self.info.meta.catalog_option, CatalogOption::Iceberg(_))
    }

    fn default_table_engine(&self) -> Engine {
        match self.info.meta.catalog_option {
            CatalogOption::Iceberg(_) => Engine::Iceberg,
            _ => Engine::Fuse,
        }
    }

    fn disable_table_info_refresh(self: Arc<Self>) -> Result<Arc<dyn Catalog>> {
        Ok(self)
    }

    fn set_session_state(&self, _state: SessionState) -> Arc<dyn Catalog> {
        Arc::new(self.clone())
    }

    async fn get_database(&self, _tenant: &Tenant, _db_name: &str) -> Result<Arc<dyn Database>> {
        unsupported("catalog::get_database")
    }

    async fn list_databases_history(&self, _tenant: &Tenant) -> Result<Vec<Arc<dyn Database>>> {
        Ok(vec![])
    }

    async fn list_databases(&self, _tenant: &Tenant) -> Result<Vec<Arc<dyn Database>>> {
        Ok(vec![])
    }

    async fn create_database(&self, _req: CreateDatabaseReq) -> Result<CreateDatabaseReply> {
        unsupported("catalog::create_database")
    }

    async fn drop_database(&self, _req: DropDatabaseReq) -> Result<DropDatabaseReply> {
        unsupported("catalog::drop_database")
    }

    async fn undrop_database(&self, _req: UndropDatabaseReq) -> Result<UndropDatabaseReply> {
        unsupported("catalog::undrop_database")
    }

    async fn rename_database(&self, _req: RenameDatabaseReq) -> Result<RenameDatabaseReply> {
        unsupported("catalog::rename_database")
    }

    fn get_table_by_info(&self, _table_info: &TableInfo) -> Result<Arc<dyn Table>> {
        unsupported("catalog::get_table_by_info")
    }

    async fn mget_table_names_by_ids(
        &self,
        _tenant: &Tenant,
        _table_ids: &[MetaId],
        _get_dropped_table: bool,
    ) -> Result<Vec<Option<String>>> {
        Ok(vec![])
    }

    async fn get_db_name_by_id(&self, _db_id: MetaId) -> Result<String> {
        unsupported("catalog::get_db_name_by_id")
    }

    async fn mget_databases(
        &self,
        _tenant: &Tenant,
        _db_names: &[database_name_ident::DatabaseNameIdent],
    ) -> Result<Vec<Arc<dyn Database>>> {
        Ok(vec![])
    }

    async fn mget_database_names_by_ids(
        &self,
        _tenant: &Tenant,
        _db_ids: &[MetaId],
    ) -> Result<Vec<Option<String>>> {
        Ok(vec![])
    }

    async fn get_table_name_by_id(&self, _table_id: MetaId) -> Result<Option<String>> {
        Ok(None)
    }

    async fn get_table(
        &self,
        _tenant: &Tenant,
        db_name: &str,
        table_name: &str,
    ) -> Result<Arc<dyn Table>> {
        self.tables
            .read()
            .unwrap()
            .get(&(db_name.to_string(), table_name.to_string()))
            .cloned()
            .ok_or_else(|| ErrorCode::UnknownTable(format!("{}.{}", db_name, table_name)))
    }

    async fn mget_tables(
        &self,
        _tenant: &Tenant,
        _db_name: &str,
        _table_names: &[String],
    ) -> Result<Vec<Arc<dyn Table>>> {
        Ok(vec![])
    }

    async fn get_table_history(
        &self,
        _tenant: &Tenant,
        _db_name: &str,
        _table_name: &str,
    ) -> Result<Vec<Arc<dyn Table>>> {
        Ok(vec![])
    }

    async fn list_tables(&self, _tenant: &Tenant, _db_name: &str) -> Result<Vec<Arc<dyn Table>>> {
        Ok(vec![])
    }

    async fn list_tables_names(&self, _tenant: &Tenant, _db_name: &str) -> Result<Vec<String>> {
        Ok(vec![])
    }

    async fn list_tables_history(
        &self,
        _tenant: &Tenant,
        _db_name: &str,
    ) -> Result<Vec<Arc<dyn Table>>> {
        Ok(vec![])
    }

    async fn create_table(&self, _req: CreateTableReq) -> Result<CreateTableReply> {
        unsupported("catalog::create_table")
    }

    async fn drop_table_by_id(&self, _req: DropTableByIdReq) -> Result<DropTableReply> {
        unsupported("catalog::drop_table_by_id")
    }

    async fn undrop_table(&self, _req: UndropTableReq) -> Result<()> {
        unsupported("catalog::undrop_table")
    }

    async fn commit_table_meta(&self, _req: CommitTableMetaReq) -> Result<CommitTableMetaReply> {
        unsupported("catalog::commit_table_meta")
    }

    async fn rename_table(&self, _req: RenameTableReq) -> Result<RenameTableReply> {
        unsupported("catalog::rename_table")
    }

    async fn swap_table(&self, _req: SwapTableReq) -> Result<SwapTableReply> {
        unsupported("catalog::swap_table")
    }

    async fn upsert_table_option(
        &self,
        _tenant: &Tenant,
        _db_name: &str,
        _req: UpsertTableOptionReq,
    ) -> Result<UpsertTableOptionReply> {
        unsupported("catalog::upsert_table_option")
    }

    async fn set_table_column_mask_policy(
        &self,
        _req: SetTableColumnMaskPolicyReq,
    ) -> Result<SetTableColumnMaskPolicyReply> {
        unsupported("catalog::set_table_column_mask_policy")
    }

    async fn set_table_row_access_policy(
        &self,
        _req: SetTableRowAccessPolicyReq,
    ) -> Result<SetTableRowAccessPolicyReply> {
        unsupported("catalog::set_table_row_access_policy")
    }

    async fn create_table_index(&self, req: CreateTableIndexReq) -> Result<()> {
        self.add_table_index(req)
    }

    async fn drop_table_index(&self, _req: DropTableIndexReq) -> Result<()> {
        unsupported("catalog::drop_table_index")
    }

    async fn get_table_copied_file_info(
        &self,
        _tenant: &Tenant,
        _db_name: &str,
        _req: GetTableCopiedFileReq,
    ) -> Result<GetTableCopiedFileReply> {
        unsupported("catalog::get_table_copied_file_info")
    }

    async fn truncate_table(
        &self,
        _table_info: &TableInfo,
        _req: TruncateTableReq,
    ) -> Result<TruncateTableReply> {
        unsupported("catalog::truncate_table")
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    async fn list_lock_revisions(&self, _req: ListLockRevReq) -> Result<Vec<(u64, LockMeta)>> {
        Ok(vec![])
    }

    async fn create_lock_revision(&self, _req: CreateLockRevReq) -> Result<CreateLockRevReply> {
        unsupported("catalog::create_lock_revision")
    }

    async fn extend_lock_revision(&self, _req: ExtendLockRevReq) -> Result<()> {
        unsupported("catalog::extend_lock_revision")
    }

    async fn delete_lock_revision(&self, _req: DeleteLockRevReq) -> Result<()> {
        unsupported("catalog::delete_lock_revision")
    }

    async fn list_locks(&self, _req: ListLocksReq) -> Result<Vec<LockInfo>> {
        Ok(vec![])
    }

    async fn create_sequence(&self, _req: CreateSequenceReq) -> Result<CreateSequenceReply> {
        unsupported("catalog::create_sequence")
    }

    async fn get_sequence(
        &self,
        _req: GetSequenceReq,
        _visibility_checker: &Option<Arc<GrantObjectVisibilityChecker>>,
    ) -> Result<GetSequenceReply> {
        unsupported("catalog::get_sequence")
    }

    async fn list_sequences(&self, _req: ListSequencesReq) -> Result<ListSequencesReply> {
        unsupported("catalog::list_sequences")
    }

    async fn get_sequence_next_value(
        &self,
        _req: GetSequenceNextValueReq,
        _visibility_checker: &Option<Arc<GrantObjectVisibilityChecker>>,
    ) -> Result<GetSequenceNextValueReply> {
        unsupported("catalog::get_sequence_next_value")
    }

    async fn drop_sequence(&self, _req: DropSequenceReq) -> Result<DropSequenceReply> {
        unsupported("catalog::drop_sequence")
    }

    async fn get_table_meta_by_id(&self, _table_id: MetaId) -> Result<Option<SeqV<TableMeta>>> {
        Ok(None)
    }

    async fn get_mv_definition(
        &self,
        _tenant: &Tenant,
        _mv_id: u64,
    ) -> Result<Option<SeqV<MVDefinition>>> {
        unsupported("catalog::get_mv_definition")
    }

    async fn get_autoincrement_next_value(
        &self,
        _req: GetAutoIncrementNextValueReq,
    ) -> Result<GetAutoIncrementNextValueReply> {
        unsupported("catalog::get_autoincrement_next_value")
    }

    fn transform_udtf_as_table_function(
        &self,
        _ctx: &dyn TableContext,
        _table_args: &databend_common_catalog::table_args::TableArgs,
        _udtf: UDTFServer,
        _func_name: &str,
    ) -> Result<Arc<dyn databend_common_catalog::table_function::TableFunction>> {
        unsupported("catalog::transform_udtf_as_table_function")
    }
}

pub struct LiteTableContext {
    catalog_manager: Arc<CatalogManager>,
    default_catalog: Arc<DummyCatalog>,
    external_catalogs: RwLock<HashMap<String, Arc<dyn Catalog>>>,
    settings: Arc<Settings>,
    shared_settings: Arc<Settings>,
    tenant: Tenant,
    current_catalog: String,
    current_database: String,
    cluster: RwLock<Arc<Cluster>>,
    warehouse_distribution: RwLock<bool>,
    abort_notify: Arc<WatchNotify>,
    query: RwLock<String>,
    query_text_hash: RwLock<String>,
    query_parameterized_hash: RwLock<String>,
    scan_progress: Arc<Progress>,
    write_progress: Arc<Progress>,
    join_spill_progress: Arc<Progress>,
    group_by_spill_progress: Arc<Progress>,
    aggregate_spill_progress: Arc<Progress>,
    window_partition_spill_progress: Arc<Progress>,
    result_progress: Arc<Progress>,
    data_cache_metrics: DataCacheMetrics,
    broadcast_registry: BroadcastRegistry,
    copy_state: CopyState,
    fragment_id: FragmentId,
    mutation_state: MutationState,
    read_block_thresholds: ReadBlockThresholdsState,
    result_cache_state: ResultCacheState,
    variables: RwLock<HashMap<String, Scalar>>,
    runtime_filter_ready: RwLock<HashMap<usize, Vec<Arc<RuntimeFilterReady>>>>,
    written_segment_locations: SegmentLocationsState,
    queued_duration: RwLock<Duration>,
    next_table_id: AtomicU64,
    license_key: RwLock<String>,
    query_specific_values: QuerySpecificValues,
}

impl LiteTableContext {
    async fn init_user_api_provider(tenant: &Tenant) -> Result<Arc<UserApiProvider>> {
        if let Some(user_api_provider) = THREAD_USER_API_PROVIDER.with(|cell| cell.get().cloned()) {
            return Ok(user_api_provider);
        }

        let user_api_provider =
            UserApiProvider::try_create_simple(RpcClientConf::empty(), tenant).await?;
        THREAD_USER_API_PROVIDER.with(|cell| {
            assert!(
                cell.set(user_api_provider.clone()).is_ok(),
                "user api provider should be initialized once per thread"
            );
        });
        GlobalInstance::set(user_api_provider.clone());

        Ok(user_api_provider)
    }

    async fn reset_user_api_state(&self) -> Result<()> {
        let user_api_provider = UserApiProvider::instance();
        for udf in user_api_provider.list_udf(&self.tenant).await? {
            user_api_provider
                .drop_udf(&self.tenant, &udf.name, true)
                .await??;
        }

        Ok(())
    }

    pub fn stat_context(&self) -> Result<StatContext> {
        Ok(StatContext::new(
            self.get_function_context()?,
            &self.get_settings(),
        ))
    }

    pub fn configure_for_optimizer_case(&self, auto_stats: bool) -> Result<()> {
        let settings = self.get_settings();
        settings.set_enable_auto_materialize_cte(0)?;
        configure_optimizer_settings(settings.as_ref(), auto_stats)
    }

    #[allow(clippy::too_many_arguments)]
    fn build_fake_table(
        &self,
        database: &str,
        table_name: &str,
        fields: Vec<TableField>,
        table_stats: Option<TableStatistics>,
        num_rows_is_estimate: bool,
        column_stats: ColumnStatsMap,
        histograms: HistogramStatsMap,
        frequency_stats: FrequencyStatsMap,
        options: BTreeMap<String, String>,
        row_access_policy_columns_ids: Option<SecurityPolicyColumnMap>,
    ) -> Result<Arc<dyn Table>> {
        let schema = Arc::new(TableSchema::new(fields));
        let FrequencyStatsMap {
            top_n,
            count_min_sketch,
        } = frequency_stats;
        let mut column_ids_by_name = schema
            .fields()
            .iter()
            .map(|field| (field.name().to_string(), field.column_id()))
            .collect::<HashMap<_, _>>();
        column_ids_by_name.extend(
            schema
                .leaf_fields()
                .into_iter()
                .map(|field| (field.name().to_string(), field.column_id())),
        );
        let column_stats = column_stats
            .into_iter()
            .map(|(name, stats)| {
                column_ids_by_name
                    .get(&name)
                    .copied()
                    .map(|column_id| (column_id, stats))
                    .ok_or_else(|| {
                        ErrorCode::BadArguments(format!(
                            "Unable to get field named \"{}\". Valid fields: {:?}",
                            name,
                            column_ids_by_name.keys().collect::<Vec<_>>()
                        ))
                    })
            })
            .collect::<Result<HashMap<_, _>>>()?;
        let histograms = histograms
            .into_iter()
            .map(|(name, histogram)| {
                column_ids_by_name
                    .get(&name)
                    .copied()
                    .map(|column_id| (column_id, histogram))
                    .ok_or_else(|| {
                        ErrorCode::BadArguments(format!(
                            "Unable to get field named \"{}\". Valid fields: {:?}",
                            name,
                            column_ids_by_name.keys().collect::<Vec<_>>()
                        ))
                    })
            })
            .collect::<Result<HashMap<_, _>>>()?;
        let top_n = top_n
            .into_iter()
            .map(|(name, top_n)| {
                column_ids_by_name
                    .get(&name)
                    .copied()
                    .map(|column_id| (column_id, top_n))
                    .ok_or_else(|| {
                        ErrorCode::BadArguments(format!(
                            "Unable to get field named \"{}\". Valid fields: {:?}",
                            name,
                            column_ids_by_name.keys().collect::<Vec<_>>()
                        ))
                    })
            })
            .collect::<Result<HashMap<_, _>>>()?;
        let count_min_sketch = count_min_sketch
            .into_iter()
            .map(|(name, count_min_sketch)| {
                column_ids_by_name
                    .get(&name)
                    .copied()
                    .map(|column_id| (column_id, count_min_sketch))
                    .ok_or_else(|| {
                        ErrorCode::BadArguments(format!(
                            "Unable to get field named \"{}\". Valid fields: {:?}",
                            name,
                            column_ids_by_name.keys().collect::<Vec<_>>()
                        ))
                    })
            })
            .collect::<Result<HashMap<_, _>>>()?;

        let warehouse_distribution = *self.warehouse_distribution.read().unwrap();
        let table_id = self.next_table_id.fetch_add(1, Ordering::Relaxed);

        Ok(Arc::new(FakeTable {
            table_info: TableInfo {
                ident: TableIdent::new(table_id, 0),
                desc: format!("'{}'.'{}'", database, table_name),
                name: table_name.to_string(),
                meta: TableMeta {
                    schema,
                    options,
                    row_access_policy_columns_ids,
                    ..Default::default()
                },
                catalog_info: self.default_catalog.info(),
                db_type: DatabaseType::NormalDB,
            },
            stream_source_table_info: None,
            warehouse_distribution,
            table_stats,
            num_rows_is_estimate,
            column_stats,
            histograms,
            top_n,
            count_min_sketch,
        }))
    }

    pub async fn create() -> Result<Arc<Self>> {
        init_testing_globals();

        let tenant = Tenant::new_literal("default");
        let settings = Settings::create(tenant.clone());
        let shared_settings = Settings::create(tenant.clone());
        Self::init_user_api_provider(&tenant).await?;
        let catalog_manager = if let Some(catalog_manager) =
            THREAD_CATALOG_MANAGER.with(|cell| cell.get().cloned())
        {
            catalog_manager
        } else {
            let default_catalog = Arc::new(DummyCatalog::default());
            let default_catalog_dyn: Arc<dyn Catalog> = default_catalog.clone();
            let mut rpc_conf = RpcClientConf::empty();
            rpc_conf.endpoints = vec!["http://127.0.0.1:1".to_string()];
            rpc_conf.timeout = Some(Duration::from_millis(1));
            let catalog_manager = Arc::new(CatalogManager {
                meta: MetaStoreProvider::new(rpc_conf)
                    .create_default_meta_store()
                    .await
                    .map_err(|err| ErrorCode::Internal(err.to_string()))?,
                default_catalog: default_catalog_dyn,
                catalog_creators: HashMap::<CatalogType, Arc<dyn CatalogCreator>>::new(),
                catalog_caches: Default::default(),
            });
            THREAD_CATALOG_MANAGER.with(|cell| {
                assert!(
                    cell.set(catalog_manager.clone()).is_ok(),
                    "catalog manager should be initialized once per thread"
                );
            });
            GlobalInstance::set(catalog_manager.clone());
            catalog_manager
        };
        let default_catalog: Arc<DummyCatalog> = catalog_manager
            .default_catalog
            .as_any()
            .downcast_ref::<DummyCatalog>()
            .ok_or_else(|| ErrorCode::Internal("unexpected default catalog type"))?
            .clone()
            .into();
        default_catalog.clear_tables();

        let ctx = Arc::new(Self {
            catalog_manager,
            default_catalog,
            external_catalogs: RwLock::new(HashMap::new()),
            settings,
            shared_settings,
            tenant,
            current_catalog: "default".to_string(),
            current_database: "default".to_string(),
            cluster: RwLock::new(Arc::new(Cluster {
                unassign: false,
                local_id: "local".to_string(),
                nodes: vec![],
            })),
            warehouse_distribution: RwLock::new(false),
            abort_notify: Arc::new(WatchNotify::new()),
            query: RwLock::new(String::new()),
            query_text_hash: RwLock::new(String::new()),
            query_parameterized_hash: RwLock::new(String::new()),
            scan_progress: Arc::new(Progress::create()),
            write_progress: Arc::new(Progress::create()),
            join_spill_progress: Arc::new(Progress::create()),
            group_by_spill_progress: Arc::new(Progress::create()),
            aggregate_spill_progress: Arc::new(Progress::create()),
            window_partition_spill_progress: Arc::new(Progress::create()),
            result_progress: Arc::new(Progress::create()),
            data_cache_metrics: DataCacheMetrics::new(),
            broadcast_registry: Default::default(),
            copy_state: Default::default(),
            fragment_id: Default::default(),
            mutation_state: Default::default(),
            read_block_thresholds: Default::default(),
            result_cache_state: Default::default(),
            variables: RwLock::new(HashMap::new()),
            runtime_filter_ready: RwLock::new(HashMap::new()),
            written_segment_locations: Default::default(),
            queued_duration: RwLock::new(Duration::default()),
            next_table_id: AtomicU64::new(1),
            license_key: RwLock::new(String::new()),
            query_specific_values: QuerySpecificValues::tracked(),
        });
        ctx.reset_user_api_state().await?;
        Ok(ctx)
    }

    pub fn enable_commercial_license_for_test(&self) {
        *self.license_key.write().unwrap() = LITE_COMMERCIAL_LICENSE_KEY.to_string();
    }

    pub fn register_iceberg_catalog(&self, name: &str) {
        use databend_common_meta_app::schema::IcebergCatalogOption;
        use databend_common_meta_app::schema::IcebergRestCatalogOption;
        use databend_common_meta_app::schema::catalog_id_ident::CatalogId;
        use databend_common_meta_app::schema::catalog_name_ident::CatalogNameIdent;

        let catalog = Arc::new(DummyCatalog {
            info: Arc::new(CatalogInfo::new(
                CatalogNameIdent::new(self.tenant.clone(), name.to_string()),
                CatalogId::new(1),
                CatalogMeta {
                    catalog_option: CatalogOption::Iceberg(IcebergCatalogOption::Rest(
                        IcebergRestCatalogOption {
                            uri: "https://iceberg.example.com".to_string(),
                            warehouse: "default".to_string(),
                            props: HashMap::new(),
                        },
                    )),
                    created_on: Utc::now(),
                },
            )),
            tables: Arc::new(RwLock::new(HashMap::new())),
        });
        self.external_catalogs
            .write()
            .unwrap()
            .insert(name.to_string(), catalog);
    }

    pub fn set_table_warehouse_distribution(&self, enabled: bool) {
        *self.warehouse_distribution.write().unwrap() = enabled;
    }

    pub fn set_table_engine(&self, database: &str, table_name: &str, engine: &str) {
        self.default_catalog
            .set_table_engine(database, table_name, engine);
    }

    pub fn set_cluster_node_num(&self, nodes: u64) {
        let local_id = if nodes == 0 {
            "local".to_string()
        } else {
            format!("local-{}", nodes)
        };
        let node_infos = (0..nodes.max(1))
            .map(|index| {
                let node_id = if index + 1 == nodes.max(1) {
                    local_id.clone()
                } else {
                    format!("node-{index}")
                };
                let mut node_info = NodeInfo::create(
                    node_id,
                    String::new(),
                    String::new(),
                    String::new(),
                    String::new(),
                    String::new(),
                    String::new(),
                );
                node_info.cluster_id = "cluster_id".to_string();
                node_info.warehouse_id = "warehouse_id".to_string();
                Arc::new(node_info)
            })
            .collect();

        *self.cluster.write().unwrap() = Arc::new(Cluster {
            unassign: false,
            local_id,
            nodes: node_infos,
        });
    }

    pub fn register_table_with_stats(
        self: &Arc<Self>,
        database: &str,
        table_name: &str,
        fields: Vec<TableField>,
        table_stats: Option<TableStatistics>,
        column_stats: ColumnStatsMap,
        histograms: HistogramStatsMap,
        options: BTreeMap<String, String>,
    ) -> Result<()> {
        self.register_table_with_stats_and_frequency_stats(
            database,
            table_name,
            fields,
            table_stats,
            column_stats,
            histograms,
            FrequencyStatsMap::default(),
            options,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn register_table_with_stats_and_frequency_stats(
        self: &Arc<Self>,
        database: &str,
        table_name: &str,
        fields: Vec<TableField>,
        table_stats: Option<TableStatistics>,
        column_stats: ColumnStatsMap,
        histograms: HistogramStatsMap,
        frequency_stats: FrequencyStatsMap,
        options: BTreeMap<String, String>,
    ) -> Result<()> {
        let table = self.build_fake_table(
            database,
            table_name,
            fields,
            table_stats,
            false,
            column_stats,
            histograms,
            frequency_stats,
            options,
            None,
        )?;
        self.default_catalog.insert_table(database, table);
        Ok(())
    }

    pub async fn register_replay_input(self: &Arc<Self>, input: &ReplayInput) -> Result<()> {
        let parts = input.into_parts()?;

        for udf in parts.user_defined_functions {
            self.register_udf(udf).await?;
        }

        for view in &parts.views {
            if view.catalog != self.current_catalog {
                return unsupported(
                    "lite sql harness statistics trace view from non-default catalog",
                );
            }
            self.register_replay_view(view)?;
        }

        for table in parts.tables {
            if table.catalog != self.current_catalog {
                return unsupported("lite sql harness statistics trace from non-default catalog");
            }
            self.register_replay_table(table).await?;
        }
        Ok(())
    }

    fn register_replay_view(&self, view: &ReplayView) -> Result<()> {
        self.register_view(view, Arc::new(TableSchema::new(vec![])))
    }

    pub async fn register_view_sql(
        self: &Arc<Self>,
        database: &str,
        view_name: &str,
        query: &str,
    ) -> Result<()> {
        let plan = self.bind_sql(query).await?;
        let Plan::Query { bind_context, .. } = plan else {
            return unsupported("lite sql harness view registration from non-query SQL");
        };
        if bind_context.columns.is_empty() {
            return unsupported("lite sql harness view registration from empty query output");
        }

        self.register_view(
            &ReplayView {
                catalog: self.current_catalog.clone(),
                database: database.to_string(),
                view: view_name.to_string(),
                query: query.to_string(),
                query_namespace: Some((self.current_catalog.clone(), database.to_string())),
            },
            // Production View TableMeta stores the query but no schema. Keep the harness aligned
            // so lineage tests cannot accidentally depend on persisted view fields.
            Arc::new(TableSchema::default()),
        )
    }

    pub async fn register_lineage_stream(
        self: &Arc<Self>,
        database: &str,
        stream_name: &str,
        source_table_name: &str,
    ) -> Result<()> {
        let source = self
            .get_table(&self.current_catalog, database, source_table_name)
            .await?;
        let table_id = self.next_table_id.fetch_add(1, Ordering::Relaxed);
        let table = Arc::new(FakeTable {
            table_info: TableInfo {
                ident: TableIdent::new(table_id, 0),
                desc: format!("'{database}'.'{stream_name}'"),
                name: stream_name.to_string(),
                meta: TableMeta {
                    schema: source.schema(),
                    engine: "STREAM".to_string(),
                    ..Default::default()
                },
                catalog_info: self.default_catalog.info(),
                db_type: DatabaseType::NormalDB,
            },
            stream_source_table_info: Some(source.get_table_info().clone()),
            warehouse_distribution: false,
            table_stats: None,
            num_rows_is_estimate: false,
            column_stats: HashMap::new(),
            histograms: HashMap::new(),
            top_n: HashMap::new(),
            count_min_sketch: HashMap::new(),
        });
        self.default_catalog.insert_table(database, table);
        Ok(())
    }

    fn register_view(&self, view: &ReplayView, schema: Arc<TableSchema>) -> Result<()> {
        let mut options = BTreeMap::new();
        options.insert(LITE_VIEW_QUERY_KEY.to_string(), view.query.clone());
        if let Some((catalog, database)) = &view.query_namespace {
            use databend_storages_common_table_meta::table::OPT_KEY_QUERY_CATALOG;
            use databend_storages_common_table_meta::table::OPT_KEY_QUERY_DATABASE;

            options.insert(OPT_KEY_QUERY_CATALOG.to_string(), catalog.clone());
            options.insert(OPT_KEY_QUERY_DATABASE.to_string(), database.clone());
        }

        let table_id = self.next_table_id.fetch_add(1, Ordering::Relaxed);
        let table = Arc::new(FakeTable {
            table_info: TableInfo {
                ident: TableIdent::new(table_id, 0),
                desc: format!("'{}'.'{}'", view.database, view.view),
                name: view.view.clone(),
                meta: TableMeta {
                    schema,
                    engine: LITE_VIEW_ENGINE.to_string(),
                    options,
                    ..Default::default()
                },
                catalog_info: self.default_catalog.info(),
                db_type: DatabaseType::NormalDB,
            },
            stream_source_table_info: None,
            warehouse_distribution: false,
            table_stats: None,
            num_rows_is_estimate: false,
            column_stats: HashMap::new(),
            histograms: HashMap::new(),
            top_n: HashMap::new(),
            count_min_sketch: HashMap::new(),
        });
        self.default_catalog.insert_table(&view.database, table);
        Ok(())
    }

    async fn register_replay_table(&self, table: crate::ReplayTableSpec) -> Result<()> {
        let row_access_policy_columns_ids = match &table.row_access_policy {
            None => None,
            Some(policy) => {
                self.enable_commercial_license_for_test();
                Some(
                    self.register_replay_row_access_policy(&table.fields, policy)
                        .await?,
                )
            }
        };

        let database = table.database;
        let table_name = table.table;
        let table = self.build_fake_table(
            &database,
            &table_name,
            table.fields,
            table.table_stats,
            table.num_rows_is_estimate,
            table.column_stats,
            table.histograms,
            FrequencyStatsMap::default(),
            BTreeMap::new(),
            row_access_policy_columns_ids,
        )?;
        self.default_catalog.insert_table(&database, table);
        Ok(())
    }

    async fn register_replay_row_access_policy(
        &self,
        fields: &[TableField],
        policy: &ReplayRowAccessPolicy,
    ) -> Result<SecurityPolicyColumnMap> {
        let column_ids = policy
            .columns
            .iter()
            .map(|column| {
                fields
                    .iter()
                    .find(|field| field.name() == column)
                    .map(|field| field.column_id())
                    .ok_or_else(|| {
                        ErrorCode::BadArguments(format!(
                            "Unable to get row access policy column named \"{}\". Valid fields: {:?}",
                            column,
                            fields.iter().map(|field| field.name()).collect::<Vec<_>>()
                        ))
                    })
            })
            .collect::<Result<Vec<_>>>()?;

        let cache = SecurityPolicyCacheManager::instance();
        cache.invalidate(PolicyType::RowAccessPolicy, &self.tenant, policy.policy_id);

        let body = policy.body.clone();
        let args = policy.args.clone();
        cache
            .get_or_load(
                PolicyType::RowAccessPolicy,
                &self.tenant,
                policy.policy_id,
                || async move {
                    // Only a data mask has a compatible syntax.
                    Ok(RawPolicyDef {
                        body,
                        args,
                        strict: true,
                    })
                },
            )
            .await?;

        Ok(SecurityPolicyColumnMap::new(policy.policy_id, column_ids))
    }

    pub async fn register_udf(self: &Arc<Self>, udf: UserDefinedFunction) -> Result<()> {
        UserApiProvider::instance()
            .add_udf_with_owner(&self.tenant, udf, true, None)
            .await?;
        Ok(())
    }

    pub async fn register_table_sql(self: &Arc<Self>, sql: &str) -> Result<()> {
        self.register_table_sql_with_stats(sql, None, HashMap::new(), HashMap::new())
            .await
    }

    pub async fn register_setup_sql(self: &Arc<Self>, sql: &str) -> Result<()> {
        let planner = Planner::new(self.clone());
        let extras = planner.parse_sql(sql)?;

        match &extras.statement {
            Statement::CreateTable(_) | Statement::CreateTableIndex(_) => {
                self.register_table_sql(sql).await
            }
            Statement::CreateUDF(_) => {
                let metadata = Metadata::default_ref();
                let name_resolution_ctx =
                    NameResolutionContext::try_from(self.get_settings().as_ref())?;
                let binder = databend_common_sql::Binder::new(
                    self.clone(),
                    self.catalog_manager.clone(),
                    name_resolution_ctx,
                    metadata,
                );
                match binder.bind(&extras.statement).await? {
                    Plan::CreateUDF(plan) => {
                        UserApiProvider::instance()
                            .add_udf_with_owner(
                                &self.tenant,
                                plan.udf.clone(),
                                plan.create_option.is_overriding(),
                                None,
                            )
                            .await?;
                        Ok(())
                    }
                    _ => unreachable!("create udf statement must bind to create udf plan"),
                }
            }
            Statement::DropUDF {
                if_exists,
                udf_name,
            } => {
                let name_resolution_ctx =
                    NameResolutionContext::try_from(self.get_settings().as_ref())?;
                let udf_name = normalize_identifier(udf_name, &name_resolution_ctx).to_string();
                UserApiProvider::instance()
                    .drop_udf(&self.tenant, &udf_name, *if_exists)
                    .await??;
                Ok(())
            }
            _ => unsupported("lite sql harness setup from unsupported SQL"),
        }
    }

    pub async fn register_table_sql_with_stats(
        self: &Arc<Self>,
        sql: &str,
        table_stats: Option<TableStatistics>,
        column_stats: ColumnStatsMap,
        histograms: HistogramStatsMap,
    ) -> Result<()> {
        let planner = Planner::new(self.clone());
        let extras = planner.parse_sql(sql)?;
        let name_resolution_ctx = NameResolutionContext::try_from(self.get_settings().as_ref())?;

        match extras.statement {
            Statement::CreateTable(stmt) => {
                let database = stmt
                    .database
                    .as_ref()
                    .map(|ident| normalize_identifier(ident, &name_resolution_ctx).name)
                    .unwrap_or_else(|| self.current_database.clone());
                let table_name = normalize_identifier(&stmt.table, &name_resolution_ctx).name;
                let not_null = !self.get_settings().get_ddl_column_type_nullable()?;
                let mut table_stats = table_stats;
                let mut column_stats = column_stats;

                let fields = match stmt.source {
                    Some(CreateTableSource::Columns { columns, .. }) => columns
                        .into_iter()
                        .map(|column| {
                            let name =
                                normalize_identifier(&column.name, &name_resolution_ctx).name;
                            let data_type = resolve_type_name(&column.data_type, not_null)?;
                            let mut field = TableField::new(&name, data_type);
                            match column.expr {
                                Some(ColumnExpr::Default(expr)) => {
                                    field = field.with_default_expr(Some(expr.to_string()));
                                }
                                Some(ColumnExpr::Virtual(expr)) => {
                                    field = field.with_computed_expr(Some(ComputedExpr::Virtual(
                                        expr.to_string(),
                                    )));
                                }
                                Some(ColumnExpr::Stored(expr)) => {
                                    field = field.with_computed_expr(Some(ComputedExpr::Stored(
                                        expr.to_string(),
                                    )));
                                }
                                _ => {}
                            }
                            Ok(field)
                        })
                        .collect::<Result<Vec<_>>>()?,
                    Some(CreateTableSource::Like { .. }) => {
                        return unsupported(
                            "lite sql harness DDL registration from CREATE TABLE LIKE",
                        );
                    }
                    Some(CreateTableSource::Clone { .. }) => {
                        return unsupported(
                            "lite sql harness DDL registration from CREATE TABLE CLONE",
                        );
                    }
                    None => {
                        let lowered = sql.to_ascii_lowercase();
                        if lowered.contains(" from numbers(") {
                            let column_name = sql
                                .rsplit_once("tbl(")
                                .and_then(|(_, rest)| rest.split(')').next())
                                .map(str::trim)
                                .filter(|name| !name.is_empty())
                                .unwrap_or("number");

                            if table_stats.is_none() && column_stats.is_empty() {
                                let num_rows = lowered
                                    .split("from numbers(")
                                    .nth(1)
                                    .and_then(|rest| rest.split(')').next())
                                    .and_then(|count| count.trim().parse::<u64>().ok());

                                if let Some(num_rows) = num_rows {
                                    table_stats = Some(TableStatistics {
                                        num_rows: Some(num_rows),
                                        data_size: Some(num_rows.saturating_mul(8)),
                                        data_size_compressed: None,
                                        index_size: None,
                                        bloom_index_size: None,
                                        ngram_index_size: None,
                                        inverted_index_size: None,
                                        vector_index_size: None,
                                        virtual_column_size: None,
                                        number_of_blocks: Some(1),
                                        number_of_segments: Some(1),
                                    });

                                    column_stats.insert(
                                        column_name.to_string(),
                                        BasicColumnStatistics::new(
                                            Some(Datum::UInt(0)),
                                            Some(Datum::UInt(num_rows.saturating_sub(1))),
                                            0,
                                            num_rows.saturating_mul(8),
                                            NdvEstimate::exact(num_rows as f64),
                                            Some(num_rows),
                                        )
                                        .map_err(ErrorCode::Internal)?,
                                    );
                                }
                            }

                            vec![TableField::new(
                                column_name,
                                TableDataType::Number(NumberDataType::UInt64),
                            )]
                        } else {
                            return unsupported(
                                "lite sql harness DDL registration from CREATE TABLE AS",
                            );
                        }
                    }
                };

                self.register_table_with_stats(
                    &database,
                    &table_name,
                    fields,
                    table_stats,
                    column_stats,
                    histograms,
                    stmt.table_options,
                )?;
                // `ENGINE = FUSE` marks the fake table as a fuse table, for the planning that
                // depends on the engine.
                if matches!(stmt.engine, Some(Engine::Fuse)) {
                    self.default_catalog
                        .set_table_engine(&database, &table_name, "FUSE");
                }
                if let Some(cluster_by) = stmt.cluster_by
                    && !cluster_by.cluster_exprs.is_empty()
                {
                    let cluster_key = format!(
                        "({})",
                        cluster_by
                            .cluster_exprs
                            .iter()
                            .map(ToString::to_string)
                            .collect::<Vec<_>>()
                            .join(", ")
                    );
                    self.default_catalog
                        .set_table_cluster_key(&database, &table_name, cluster_key);
                }
                Ok(())
            }
            Statement::CreateTableIndex(_) => {
                let plan = self.bind_sql(sql).await?;
                let Plan::CreateTableIndex(p) = plan else {
                    unreachable!("create index statement must bind to CreateTableIndexPlan");
                };
                let index_type = match p.index_type {
                    databend_common_ast::ast::TableIndexType::Inverted => {
                        databend_common_meta_app::schema::TableIndexType::Inverted
                    }
                    databend_common_ast::ast::TableIndexType::Ngram => {
                        databend_common_meta_app::schema::TableIndexType::Ngram
                    }
                    databend_common_ast::ast::TableIndexType::Vector => {
                        databend_common_meta_app::schema::TableIndexType::Vector
                    }
                    databend_common_ast::ast::TableIndexType::Spatial => {
                        databend_common_meta_app::schema::TableIndexType::Spatial
                    }
                };
                self.default_catalog.add_table_index(CreateTableIndexReq {
                    create_option: p.create_option,
                    index_type,
                    tenant: self.tenant.clone(),
                    table_id: p.table_id,
                    name: p.index_name,
                    column_ids: p.column_ids,
                    sync_creation: p.sync_creation,
                    options: p.index_options,
                })
            }
            _ => unsupported("lite sql harness table registration from non-DDL SQL"),
        }
    }

    pub async fn bind_sql(self: &Arc<Self>, sql: &str) -> Result<Plan> {
        let planner = Planner::new(self.clone());
        let extras = planner.parse_sql(sql)?;
        let metadata = Metadata::default_ref();
        databend_common_sql::apply_statement_settings(self.clone(), &extras.statement)?;
        let name_resolution_ctx = NameResolutionContext::try_from(self.get_settings().as_ref())?;
        let binder = databend_common_sql::Binder::new(
            self.clone(),
            self.catalog_manager.clone(),
            name_resolution_ctx,
            metadata,
        );
        binder.bind(&extras.statement).await
    }

    pub async fn optimize_plan(self: &Arc<Self>, plan: Plan) -> Result<Plan> {
        let metadata = match &plan {
            Plan::Query { metadata, .. } => metadata.clone(),
            _ => Metadata::default_ref(),
        };
        let settings = self.get_settings();
        let opt_ctx = OptimizerContext::new(self.clone(), metadata, self.get_function_context()?)
            .with_settings(&settings)?
            .set_enable_distributed_optimization(true)
            .clone();
        optimize(opt_ctx, plan).await
    }
}

#[async_trait::async_trait]
impl TableContext for LiteTableContext {
    fn broadcast_registry(&self) -> &BroadcastRegistry {
        &self.broadcast_registry
    }

    fn copy_state(&self) -> &CopyState {
        &self.copy_state
    }

    fn fragment_id(&self) -> &FragmentId {
        &self.fragment_id
    }

    fn mutation_state(&self) -> &MutationState {
        &self.mutation_state
    }

    fn read_block_thresholds(&self) -> &ReadBlockThresholdsState {
        &self.read_block_thresholds
    }

    fn result_cache_state(&self) -> &ResultCacheState {
        &self.result_cache_state
    }

    fn written_segment_locations(&self) -> &SegmentLocationsState {
        &self.written_segment_locations
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl TableContextSession for LiteTableContext {
    fn get_connection_id(&self) -> String {
        "lite-conn".to_string()
    }

    fn txn_mgr(&self) -> TxnManagerRef {
        TxnManager::init()
    }

    fn session_state(&self) -> Result<SessionState> {
        Ok(SessionState::default())
    }

    fn get_session_type(&self) -> SessionType {
        SessionType::HTTPQuery
    }
}

impl TableContextSettings for LiteTableContext {
    fn get_function_context(&self) -> Result<FunctionContext> {
        let settings = self.get_settings();
        Ok(FunctionContext {
            parse_datetime_ignore_remainder: settings.get_parse_datetime_ignore_remainder()?,
            date_format_style: settings.get_date_format_style()?,
            query_specific_values: self.query_specific_values.clone(),
            ..Default::default()
        })
    }

    fn get_settings(&self) -> Arc<Settings> {
        if self.shared_settings.is_changed() && self.shared_settings.query_level_change() {
            unsafe {
                self.settings
                    .unchecked_apply_changes(self.shared_settings.changes());
            }
        }
        self.settings.clone()
    }

    fn get_session_settings(&self) -> Arc<Settings> {
        self.settings.clone()
    }

    fn get_shared_settings(&self) -> Arc<Settings> {
        self.shared_settings.clone()
    }
}

impl TableContextCachePolicy for LiteTableContext {}

impl TableContextLicense for LiteTableContext {
    fn get_license_key(&self) -> String {
        self.license_key.read().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl TableContextAuthorization for LiteTableContext {
    fn get_current_user(&self) -> Result<UserInfo> {
        Ok(UserInfo::new_no_auth("root", "%"))
    }

    fn get_current_role(&self) -> Option<RoleInfo> {
        None
    }

    fn get_secondary_roles(&self) -> Option<Vec<String>> {
        None
    }

    async fn get_all_effective_roles(&self) -> Result<Vec<RoleInfo>> {
        Ok(vec![])
    }

    async fn validate_privilege(
        &self,
        _object: &GrantObject,
        _privilege: UserPrivilegeType,
        _check_current_role_only: bool,
    ) -> Result<()> {
        Ok(())
    }

    async fn get_all_available_roles(&self) -> Result<Vec<RoleInfo>> {
        Ok(vec![])
    }

    async fn get_visibility_checker(
        &self,
        _ignore_ownership: bool,
        _object: Object,
    ) -> Result<Arc<GrantObjectVisibilityChecker>> {
        unsupported("table_ctx::get_visibility_checker")
    }

    async fn get_db_table_grant_checker(&self) -> Result<GrantObjectVisibilityChecker> {
        unsupported("table_ctx::get_db_table_grant_checker")
    }
}

impl TableContextTelemetry for LiteTableContext {
    fn get_processes_info(&self) -> Vec<ProcessInfo> {
        vec![]
    }

    fn get_queued_queries(&self) -> Vec<ProcessInfo> {
        vec![]
    }
    fn get_status_info(&self) -> String {
        String::new()
    }

    fn set_status_info(&self, _info: &str) {}

    fn get_data_cache_metrics(&self) -> &DataCacheMetrics {
        &self.data_cache_metrics
    }

    fn get_query_queued_duration(&self) -> Duration {
        *self.queued_duration.read().unwrap()
    }

    fn set_query_queued_duration(&self, queued_duration: Duration) {
        *self.queued_duration.write().unwrap() = queued_duration;
    }
}

impl TableContextQueryInfo for LiteTableContext {
    fn get_fuse_version(&self) -> String {
        String::new()
    }

    fn get_version(&self) -> BuildInfoRef {
        &TEST_BUILD_INFO
    }

    fn get_input_format_settings(&self) -> Result<InputFormatSettings> {
        Ok(Default::default())
    }

    fn get_output_format_settings(&self) -> Result<OutputFormatSettings> {
        Ok(Default::default())
    }

    fn get_query_kind(&self) -> QueryKind {
        QueryKind::Query
    }
}

impl TableContextProgress for LiteTableContext {
    fn incr_total_scan_value(&self, value: ProgressValues) {
        self.scan_progress.incr(&value);
    }

    fn get_total_scan_value(&self) -> ProgressValues {
        self.scan_progress.get_values()
    }

    fn get_scan_progress(&self) -> Arc<Progress> {
        self.scan_progress.clone()
    }

    fn get_scan_progress_value(&self) -> ProgressValues {
        self.scan_progress.get_values()
    }

    fn get_write_progress(&self) -> Arc<Progress> {
        self.write_progress.clone()
    }

    fn get_write_progress_value(&self) -> ProgressValues {
        self.write_progress.get_values()
    }

    fn get_result_progress(&self) -> Arc<Progress> {
        self.result_progress.clone()
    }

    fn get_result_progress_value(&self) -> ProgressValues {
        self.result_progress.get_values()
    }
}

#[async_trait::async_trait]
impl TableContextCluster for LiteTableContext {
    fn get_cluster(&self) -> Arc<Cluster> {
        self.cluster.read().unwrap().clone()
    }

    fn set_cluster(&self, cluster: Arc<Cluster>) {
        *self.cluster.write().unwrap() = cluster;
    }

    async fn get_warehouse_cluster(&self) -> Result<Arc<Cluster>> {
        Ok(self.get_cluster())
    }
}

impl TableContextQueryState for LiteTableContext {
    fn check_aborting(&self) -> std::result::Result<(), ErrorCode<ContextError>> {
        Ok(())
    }

    fn get_abort_notify(&self) -> Arc<WatchNotify> {
        self.abort_notify.clone()
    }

    fn get_error(&self) -> Option<ErrorCode<ContextError>> {
        None
    }

    fn get_nodes_memory_usage(&self) -> usize {
        0
    }

    fn push_warning(&self, _warning: String) {}
}

#[async_trait::async_trait]
impl TableContextCte for LiteTableContext {
    fn add_m_cte_temp_table(&self, _database_name: &str, _table_name: &str) {}

    async fn drop_m_cte_temp_table(&self) -> Result<()> {
        Ok(())
    }
}

impl TableContextQueryIdentity for LiteTableContext {
    fn get_id(&self) -> String {
        "lite-query".to_string()
    }

    fn attach_query_str(&self, _kind: QueryKind, query: String) {
        *self.query.write().unwrap() = query;
    }

    fn attach_query_hash(&self, text_hash: String, parameterized_hash: String) {
        *self.query_text_hash.write().unwrap() = text_hash;
        *self.query_parameterized_hash.write().unwrap() = parameterized_hash;
    }

    fn get_query_str(&self) -> String {
        self.query.read().unwrap().clone()
    }

    fn get_query_parameterized_hash(&self) -> String {
        self.query_parameterized_hash.read().unwrap().clone()
    }

    fn get_query_text_hash(&self) -> String {
        self.query_text_hash.read().unwrap().clone()
    }

    fn get_last_query_id(&self, _index: i32) -> Option<String> {
        None
    }

    fn get_query_id_history(&self) -> HashSet<String> {
        HashSet::new()
    }
}

impl TableContextQueryProfile for LiteTableContext {
    fn get_queries_profile(&self) -> HashMap<String, Vec<PlanProfile>> {
        HashMap::new()
    }

    fn add_query_profiles(&self, _profiles: &HashMap<u32, PlanProfile>) {}

    fn get_query_profiles(&self) -> Vec<PlanProfile> {
        vec![]
    }
}

#[async_trait::async_trait]
impl TableContextCopy for LiteTableContext {
    async fn filter_out_copied_files(
        &self,
        _catalog_name: &str,
        _database_name: &str,
        _table_name: &str,
        _files: &[StageFileInfo],
        _path_prefix: Option<String>,
        _max_files: Option<usize>,
    ) -> Result<FilteredCopyFiles> {
        Ok(FilteredCopyFiles::default())
    }

    fn add_file_status(&self, file_path: &str, file_status: FileStatus) -> Result<()> {
        self.copy_state.add_file_status(file_path, file_status);
        Ok(())
    }
}

impl TableContextStage for LiteTableContext {
    fn get_stage_attachment(&self) -> Option<StageAttachment> {
        None
    }
}

impl TableContextTableFactory for LiteTableContext {
    fn build_table_from_source_plan(&self, _plan: &DataSourcePlan) -> Result<Arc<dyn Table>> {
        unsupported("table_ctx::build_table_from_source_plan")
    }
}

#[async_trait::async_trait]
impl TableContextTableAccess for LiteTableContext {
    async fn get_catalog(&self, catalog_name: &str) -> Result<Arc<dyn Catalog>> {
        if let Some(catalog) = self.external_catalogs.read().unwrap().get(catalog_name) {
            return Ok(catalog.clone());
        }
        self.catalog_manager
            .get_catalog(
                self.tenant.tenant_name(),
                catalog_name,
                SessionState::default(),
            )
            .await
    }

    fn get_default_catalog(&self) -> Result<Arc<dyn Catalog>> {
        self.catalog_manager
            .get_default_catalog(SessionState::default())
    }

    fn get_current_catalog(&self) -> String {
        self.current_catalog.clone()
    }

    fn get_current_database(&self) -> String {
        self.current_database.clone()
    }

    fn get_tenant(&self) -> Tenant {
        self.tenant.clone()
    }

    fn get_application_level_data_operator(&self) -> Result<DataOperator> {
        unsupported("table_ctx::get_application_level_data_operator")
    }

    async fn get_table(
        &self,
        catalog: &str,
        database: &str,
        table: &str,
    ) -> Result<Arc<dyn Table>> {
        self.get_catalog(catalog)
            .await?
            .get_table(&self.tenant, database, table)
            .await
    }

    async fn resolve_data_source(
        &self,
        catalog: &str,
        database: &str,
        table: &str,
        _max_batch_size: Option<u64>,
    ) -> Result<Arc<dyn Table>> {
        self.get_table(catalog, database, table).await
    }

    async fn acquire_table_lock(
        self: Arc<Self>,
        _catalog_name: &str,
        _db_name: &str,
        _tbl_name: &str,
        _lock_opt: &LockTableOption,
    ) -> Result<Option<Arc<LockGuard>>> {
        Ok(None)
    }

    async fn acquire_table_lock_by_id(
        self: Arc<Self>,
        _catalog_name: &str,
        _table_id: u64,
        _lock_opt: &LockTableOption,
    ) -> Result<Option<Arc<LockGuard>>> {
        Ok(None)
    }

    fn get_temp_table_prefix(&self) -> Result<String> {
        Ok("lite_temp".to_string())
    }

    fn is_temp_table(&self, _catalog_name: &str, _database_name: &str, _table_name: &str) -> bool {
        false
    }
}

#[async_trait::async_trait]
impl TableContextTableManagement for LiteTableContext {
    fn evict_table_from_cache(&self, _catalog: &str, _database: &str, _table: &str) -> Result<()> {
        Ok(())
    }

    fn get_table_meta_timestamps(
        &self,
        _table: &dyn Table,
        _previous_snapshot: Option<Arc<TableSnapshot>>,
    ) -> Result<TableMetaTimestamps> {
        unsupported("table_ctx::get_table_meta_timestamps")
    }
}

impl TableContextSpillProgress for LiteTableContext {
    fn get_join_spill_progress(&self) -> Arc<Progress> {
        self.join_spill_progress.clone()
    }

    fn get_group_by_spill_progress(&self) -> Arc<Progress> {
        self.group_by_spill_progress.clone()
    }

    fn get_aggregate_spill_progress(&self) -> Arc<Progress> {
        self.aggregate_spill_progress.clone()
    }

    fn get_window_partition_spill_progress(&self) -> Arc<Progress> {
        self.window_partition_spill_progress.clone()
    }

    fn get_join_spill_progress_value(&self) -> ProgressValues {
        self.join_spill_progress.get_values()
    }

    fn get_group_by_spill_progress_value(&self) -> ProgressValues {
        self.group_by_spill_progress.get_values()
    }

    fn get_aggregate_spill_progress_value(&self) -> ProgressValues {
        self.aggregate_spill_progress.get_values()
    }

    fn get_window_partition_spill_progress_value(&self) -> ProgressValues {
        self.window_partition_spill_progress.get_values()
    }
}

impl TableContextPerf for LiteTableContext {
    fn get_perf_config(&self) -> PerfConfig {
        PerfConfig::default()
    }

    fn set_perf_config(&self, _config: PerfConfig) {}

    fn get_perf_flag(&self) -> bool {
        false
    }

    fn set_perf_flag(&self, _flag: bool) {}

    fn get_nodes_perf(&self) -> Arc<parking_lot::Mutex<HashMap<String, String>>> {
        Arc::new(parking_lot::Mutex::new(HashMap::new()))
    }

    fn set_nodes_perf(&self, _node: String, _perf: String) {}

    fn get_perf_events(&self) -> Vec<Vec<PerfEvent>> {
        vec![]
    }

    fn set_perf_events(&self, _event_groups: Vec<Vec<PerfEvent>>) {}

    fn get_running_query_execution_stats(&self) -> Vec<(String, ExecutorStatsSnapshot)> {
        vec![]
    }
}

impl TableContextPartitionStats for LiteTableContext {
    fn get_partition(&self) -> Option<PartInfoPtr> {
        None
    }

    fn get_partitions(&self, _num: usize) -> Vec<PartInfoPtr> {
        vec![]
    }

    fn partition_num(&self) -> usize {
        0
    }

    fn set_partitions(&self, _partitions: Partitions) -> Result<()> {
        Ok(())
    }

    fn get_enable_sort_spill(&self) -> bool {
        false
    }

    fn set_enable_sort_spill(&self, _enable: bool) {}
}

impl TableContextRuntimeFilter for LiteTableContext {
    fn set_runtime_filter_ready(&self, table_index: usize, ready: Arc<RuntimeFilterReady>) {
        self.runtime_filter_ready
            .write()
            .unwrap()
            .entry(table_index)
            .or_default()
            .push(ready);
    }

    fn get_runtime_filter_ready(&self, table_index: usize) -> Vec<Arc<RuntimeFilterReady>> {
        self.runtime_filter_ready
            .read()
            .unwrap()
            .get(&table_index)
            .cloned()
            .unwrap_or_default()
    }

    fn clear_runtime_filter(&self) {
        self.runtime_filter_ready.write().unwrap().clear();
    }

    fn get_runtime_filters(&self, _id: usize) -> Vec<RuntimeFilterEntry> {
        vec![]
    }

    fn runtime_filter_reports(&self) -> HashMap<usize, Vec<RuntimeFilterReport>> {
        HashMap::new()
    }

    fn has_bloom_runtime_filters(&self, _id: usize) -> bool {
        false
    }
}

impl TableContextResultCache for LiteTableContext {
    fn get_result_cache_key(&self, _query_id: &str) -> Option<String> {
        None
    }

    fn set_query_id_result_cache(&self, _query_id: String, _result_cache_key: String) {}
}

impl TableContextStream for LiteTableContext {
    fn add_streams_ref(&self, _catalog: &str, _database: &str, _stream: &str, _consume: bool) {}

    fn get_consume_streams(&self, _query: bool) -> Result<Vec<Arc<dyn Table>>> {
        Ok(vec![])
    }
}

impl TableContextVariables for LiteTableContext {
    fn set_variable(&self, key: String, value: Scalar) {
        self.variables.write().unwrap().insert(key, value);
    }

    fn unset_variable(&self, key: &str) {
        self.variables.write().unwrap().remove(key);
    }

    fn get_variable(&self, key: &str) -> Option<Scalar> {
        self.variables.read().unwrap().get(key).cloned()
    }

    fn get_all_variables(&self) -> HashMap<String, Scalar> {
        self.variables.read().unwrap().clone()
    }
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::DataType;
    use databend_common_sql::FormatOptions;

    use super::*;

    fn test_fields() -> Vec<TableField> {
        vec![TableField::new(
            "a",
            TableDataType::Number(NumberDataType::UInt64),
        )]
    }

    fn test_udaf_sql() -> &'static str {
        r#"
CREATE OR REPLACE FUNCTION weighted_avg (a INT, b INT) STATE { sum INT, weight INT } RETURNS FLOAT
LANGUAGE javascript AS $$
export function create_state() {
    return {sum: 0, weight: 0};
}
export function accumulate(state, value, weight) {
    state.sum += value * weight;
    state.weight += weight;
    return state;
}
export function retract(state, value, weight) {
    state.sum -= value * weight;
    state.weight -= weight;
    return state;
}
export function merge(state1, state2) {
    state1.sum += state2.sum;
    state1.weight += state2.weight;
    return state1;
}
export function finish(state) {
    return state.sum / state.weight;
}
$$
"#
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_fake_tables_have_unique_ids() -> Result<()> {
        let ctx = LiteTableContext::create().await?;
        ctx.register_table_with_stats(
            "default",
            "t1",
            test_fields(),
            None,
            HashMap::new(),
            HashMap::new(),
            BTreeMap::new(),
        )?;
        ctx.register_table_with_stats(
            "default",
            "t2",
            test_fields(),
            None,
            HashMap::new(),
            HashMap::new(),
            BTreeMap::new(),
        )?;

        let table1 = ctx
            .default_catalog
            .get_table(&ctx.tenant, "default", "t1")
            .await?;
        let table2 = ctx
            .default_catalog
            .get_table(&ctx.tenant, "default", "t2")
            .await?;

        assert_ne!(
            table1.get_table_info().ident.table_id,
            table2.get_table_info().ident.table_id
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_create_clears_catalog_tables() -> Result<()> {
        let ctx1 = LiteTableContext::create().await?;
        ctx1.register_table_with_stats(
            "default",
            "t1",
            test_fields(),
            None,
            HashMap::new(),
            HashMap::new(),
            BTreeMap::new(),
        )?;
        ctx1.default_catalog
            .get_table(&ctx1.tenant, "default", "t1")
            .await?;

        let ctx2 = LiteTableContext::create().await?;
        assert!(
            ctx2.default_catalog
                .get_table(&ctx2.tenant, "default", "t1")
                .await
                .is_err()
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_register_setup_sql_supports_udaf() -> Result<()> {
        let ctx = LiteTableContext::create().await?;
        ctx.register_table_with_stats(
            "default",
            "t",
            vec![
                TableField::new("a", TableDataType::Number(NumberDataType::UInt64)),
                TableField::new("b", TableDataType::Number(NumberDataType::UInt64)),
            ],
            None,
            HashMap::new(),
            HashMap::new(),
            BTreeMap::new(),
        )?;
        ctx.register_setup_sql(test_udaf_sql()).await?;

        let plan = ctx.bind_sql("SELECT weighted_avg(a, b) FROM t").await?;
        assert!(matches!(plan, Plan::Query { .. }));

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_register_statistics_trace_supports_udfs() -> Result<()> {
        let ctx = LiteTableContext::create().await?;
        let input = ReplayInput {
            views: vec![],
            udfs: vec![crate::ReplayUdf {
                name: "trace_udf".to_string(),
                arg_types: vec![DataType::Number(NumberDataType::UInt64)],
                return_type: DataType::Number(NumberDataType::UInt64),
            }],
            table_stats: HashMap::from([(0, crate::ReplayTable {
                statistics: None,
                num_rows_is_estimate: false,
                fields: test_fields(),
                row_access_policy: None,
            })]),
            column_stats: vec![],
            scan_mappings: vec![crate::ReplayScan {
                table_index: 0,
                catalog: "default".to_string(),
                database: "default".to_string(),
                table: "t".to_string(),
            }],
        };
        ctx.register_replay_input(&input).await?;

        let plan = ctx.bind_sql("SELECT trace_udf(a) FROM t").await?;
        assert!(matches!(plan, Plan::Query { .. }));

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_register_statistics_trace_supports_row_access_policy() -> Result<()> {
        let ctx = LiteTableContext::create().await?;
        ctx.configure_for_optimizer_case(true)?;
        let input = ReplayInput {
            views: vec![],
            udfs: vec![],
            table_stats: HashMap::from([(0, crate::ReplayTable {
                statistics: None,
                num_rows_is_estimate: false,
                fields: test_fields(),
                row_access_policy: Some(crate::ReplayRowAccessPolicy {
                    policy_id: 1,
                    columns: vec!["a".to_string()],
                    args: vec![("a".to_string(), "UInt64".to_string())],
                    body: "a > 0".to_string(),
                }),
            })]),
            column_stats: vec![],
            scan_mappings: vec![crate::ReplayScan {
                table_index: 0,
                catalog: "default".to_string(),
                database: "default".to_string(),
                table: "t".to_string(),
            }],
        };
        ctx.register_replay_input(&input).await?;

        let raw_plan = ctx.bind_sql("SELECT a FROM t").await?;
        let optimized_plan = ctx.optimize_plan(raw_plan).await?;
        let formatted =
            optimized_plan.format_indent(FormatOptions::default(), &ctx.stat_context()?)?;
        assert!(
            formatted.contains("ROW ACCESS POLICY APPLIED"),
            "formatted plan:\n{formatted}"
        );

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_register_statistics_trace_supports_views_and_materialized_ctes() -> Result<()> {
        let ctx = LiteTableContext::create().await?;
        ctx.configure_for_optimizer_case(true)?;
        let input = ReplayInput {
            views: vec![crate::ReplayView {
                catalog: "default".to_string(),
                database: "default".to_string(),
                view: "v".to_string(),
                query: "SELECT a FROM default.t".to_string(),
                query_namespace: None,
            }],
            udfs: vec![],
            table_stats: HashMap::from([(0, crate::ReplayTable {
                statistics: None,
                num_rows_is_estimate: false,
                fields: test_fields(),
                row_access_policy: None,
            })]),
            column_stats: vec![],
            scan_mappings: vec![crate::ReplayScan {
                table_index: 0,
                catalog: "default".to_string(),
                database: "default".to_string(),
                table: "t".to_string(),
            }],
        };
        ctx.register_replay_input(&input).await?;

        let sql = r#"
            settings (enable_auto_materialize_cte = 1)
            WITH c AS (SELECT a FROM v)
            SELECT a FROM c UNION ALL SELECT a FROM c
        "#;
        let raw_plan = ctx.bind_sql(sql).await?;
        let raw_formatted =
            raw_plan.format_indent(FormatOptions::default(), &ctx.stat_context()?)?;
        assert!(
            raw_formatted.contains("MaterializedCTE"),
            "formatted plan:\n{raw_formatted}"
        );

        let optimized_plan = ctx.optimize_plan(raw_plan).await?;
        let optimized =
            optimized_plan.format_indent(FormatOptions::default(), &ctx.stat_context()?)?;
        assert!(
            optimized.contains("Scan") && optimized.contains("default.t"),
            "formatted plan:\n{optimized}"
        );

        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn test_create_clears_registered_udfs() -> Result<()> {
        let ctx1 = LiteTableContext::create().await?;
        ctx1.register_table_with_stats(
            "default",
            "t",
            vec![
                TableField::new("a", TableDataType::Number(NumberDataType::UInt64)),
                TableField::new("b", TableDataType::Number(NumberDataType::UInt64)),
            ],
            None,
            HashMap::new(),
            HashMap::new(),
            BTreeMap::new(),
        )?;
        ctx1.register_setup_sql(test_udaf_sql()).await?;
        ctx1.bind_sql("SELECT weighted_avg(a, b) FROM t").await?;

        let ctx2 = LiteTableContext::create().await?;
        ctx2.register_table_with_stats(
            "default",
            "t",
            vec![
                TableField::new("a", TableDataType::Number(NumberDataType::UInt64)),
                TableField::new("b", TableDataType::Number(NumberDataType::UInt64)),
            ],
            None,
            HashMap::new(),
            HashMap::new(),
            BTreeMap::new(),
        )?;

        assert!(
            ctx2.bind_sql("SELECT weighted_avg(a, b) FROM t")
                .await
                .is_err()
        );
        Ok(())
    }
}
