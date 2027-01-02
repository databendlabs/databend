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
use std::hash::RandomState;
use std::str;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Instant;
use std::time::SystemTime;

use async_channel::Receiver;
use chrono::DateTime;
use chrono::Duration;
use chrono::TimeDelta;
use chrono::Utc;
use databend_common_ast::ast::Expr as AstExpr;
use databend_common_ast::parser::parse_cluster_key_exprs;
use databend_common_base::runtime::GlobalIORuntime;
use databend_common_catalog::catalog::StorageDescription;
use databend_common_catalog::plan::DataSourcePlan;
use databend_common_catalog::plan::PartInfoPtr;
use databend_common_catalog::plan::PartStatistics;
use databend_common_catalog::plan::Partitions;
use databend_common_catalog::plan::Projection;
use databend_common_catalog::plan::PushDownInfo;
use databend_common_catalog::plan::StreamColumn;
use databend_common_catalog::table::Bound;
use databend_common_catalog::table::ColumnRange;
use databend_common_catalog::table::ColumnStatisticsProvider;
use databend_common_catalog::table::DistributionLevel;
use databend_common_catalog::table::NavigationDescriptor;
use databend_common_catalog::table::ReusablePrunedMetas;
use databend_common_catalog::table::TimeNavigation;
use databend_common_catalog::table::is_temp_table_by_table_info;
use databend_common_catalog::table_context::TableContext;
use databend_common_config::GlobalConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockThresholds;
use databend_common_expression::CHANGE_ROW_ID_COLUMN_ID;
use databend_common_expression::ColumnId;
use databend_common_expression::ColumnRef;
use databend_common_expression::Expr;
use databend_common_expression::FieldIndex;
use databend_common_expression::ORIGIN_BLOCK_ID_COL_NAME;
use databend_common_expression::ORIGIN_BLOCK_ROW_NUM_COL_NAME;
use databend_common_expression::ORIGIN_VERSION_COL_NAME;
use databend_common_expression::RemoteExpr;
use databend_common_expression::Scalar;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::VECTOR_SCORE_COLUMN_ID;
use databend_common_expression::types::DataType;
use databend_common_io::constants::DEFAULT_BLOCK_BUFFER_SIZE;
use databend_common_io::constants::DEFAULT_BLOCK_COMPRESSED_SIZE;
use databend_common_io::constants::DEFAULT_BLOCK_PER_SEGMENT;
use databend_common_io::constants::DEFAULT_BLOCK_ROW_COUNT;
use databend_common_license::license::Feature;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_common_meta_app::schema::DYNAMIC_TABLE_ENGINE;
use databend_common_meta_app::schema::DatabaseType;
use databend_common_meta_app::schema::MATERIALIZED_VIEW_ENGINE;
use databend_common_meta_app::schema::TableIdent;
use databend_common_meta_app::schema::TableInfo;
use databend_common_meta_app::schema::TableMeta;
use databend_common_meta_app::schema::UpdateStreamMetaReq;
use databend_common_meta_app::schema::UpsertTableCopiedFileReq;
use databend_common_meta_app::schema::parse_clone_group_id;
use databend_common_meta_app::storage::S3StorageClass;
use databend_common_meta_app::storage::StorageParams;
use databend_common_meta_app::storage::set_s3_storage_class;
use databend_common_pipeline::core::Pipeline;
use databend_common_sql::ApproxDistinctColumns;
use databend_common_sql::BloomIndexColumns;
use databend_common_sql::ClusterKeys;
use databend_common_sql::bind_normalized_key_exprs;
use databend_common_sql::bind_partition_keys_for_pruning;
use databend_common_sql::binder::STREAM_COLUMN_FACTORY;
use databend_common_sql::parse_cluster_keys;
use databend_common_sql::plans::TruncateMode;
use databend_common_storage::EndpointPolicyScope;
use databend_common_storage::StorageMetrics;
use databend_common_storage::StorageMetricsLayer;
use databend_common_storage::init_operator;
use databend_common_storage::init_operator_with_policy_scope;
use databend_common_storage::init_unsupported_fs_operator;
use databend_common_storage::is_history_log_table;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::Reader;
use databend_storages_common_index::BloomIndexType;
use databend_storages_common_index::RangeIndex;
use databend_storages_common_table_meta::meta::ClusterKey;
use databend_storages_common_table_meta::meta::ClusterKeyInfo;
use databend_storages_common_table_meta::meta::CompactSegmentInfo;
use databend_storages_common_table_meta::meta::SnapshotId;
use databend_storages_common_table_meta::meta::TableMetaTimestamps;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::meta::TableSnapshotStatistics;
use databend_storages_common_table_meta::meta::VACUUM2_OBJECT_KEY_PREFIX;
use databend_storages_common_table_meta::meta::Versioned;
use databend_storages_common_table_meta::meta::parse_storage_prefix;
use databend_storages_common_table_meta::meta::try_extract_uuid_v7_timestamp_from_path;
use databend_storages_common_table_meta::table::ChangeType;
use databend_storages_common_table_meta::table::ClusterType;
use databend_storages_common_table_meta::table::HILBERT_CLUSTER_TYPE;
use databend_storages_common_table_meta::table::OPT_KEY_ANALYZE_FREQUENCY_COLUMNS;
use databend_storages_common_table_meta::table::OPT_KEY_APPROX_DISTINCT_COLUMNS;
use databend_storages_common_table_meta::table::OPT_KEY_BLOOM_INDEX_COLUMNS;
use databend_storages_common_table_meta::table::OPT_KEY_BLOOM_INDEX_TYPE;
use databend_storages_common_table_meta::table::OPT_KEY_CHANGE_TRACKING;
use databend_storages_common_table_meta::table::OPT_KEY_CLUSTER_TYPE;
use databend_storages_common_table_meta::table::OPT_KEY_LEGACY_SNAPSHOT_LOC;
use databend_storages_common_table_meta::table::OPT_KEY_PARTITION_BY;
use databend_storages_common_table_meta::table::OPT_KEY_S3_STORAGE_CLASS;
use databend_storages_common_table_meta::table::OPT_KEY_SEGMENT_FORMAT;
use databend_storages_common_table_meta::table::OPT_KEY_SNAPSHOT_LOCATION;
use databend_storages_common_table_meta::table::OPT_KEY_SNAPSHOT_LOCATION_FIXED_FLAG;
use databend_storages_common_table_meta::table::OPT_KEY_STORAGE_FORMAT;
use databend_storages_common_table_meta::table::OPT_KEY_TABLE_ATTACHED_DATA_URI;
use databend_storages_common_table_meta::table::OPT_KEY_TABLE_COMPRESSION;
use databend_storages_common_table_meta::table::OPT_KEY_WRITE_DISTRIBUTION_MODE;
use databend_storages_common_table_meta::table::TableCompression;
use databend_storages_common_table_meta::table::analyze_top_n_size_from_options;
use futures_util::TryStreamExt;
use itertools::Itertools;
use log::info;
use log::warn;
use opendal::ErrorKind;
use opendal::Operator;
use parking_lot::Mutex;
use sha2::Digest;

use crate::DEFAULT_VIRTUAL_COLUMN_MAX_DIRECT_COLUMNS;
use crate::DEFAULT_VIRTUAL_COLUMN_MAX_PATH_STATISTICS;
use crate::FUSE_OPT_KEY_ATTACH_COLUMN_IDS;
use crate::FUSE_OPT_KEY_BLOCK_IN_MEM_SIZE_THRESHOLD;
use crate::FUSE_OPT_KEY_BLOCK_PER_SEGMENT;
use crate::FUSE_OPT_KEY_DATA_PAGE_BYTES;
use crate::FUSE_OPT_KEY_DATA_PAGE_ROWS;
use crate::FUSE_OPT_KEY_DATA_RETENTION_NUM_SNAPSHOTS_TO_KEEP;
use crate::FUSE_OPT_KEY_DATA_RETENTION_PERIOD_IN_HOURS;
use crate::FUSE_OPT_KEY_ENABLE_PARQUET_DICTIONARY;
use crate::FUSE_OPT_KEY_ENABLE_PARTIAL_UPDATE;
use crate::FUSE_OPT_KEY_ENABLE_VIRTUAL_COLUMN;
use crate::FUSE_OPT_KEY_FILE_SIZE;
use crate::FUSE_OPT_KEY_ROW_PER_BLOCK;
use crate::FUSE_OPT_KEY_STRING_DICTIONARY_PAGE_SIZE;
use crate::FUSE_OPT_KEY_VIRTUAL_COLUMN_MAX_DIRECT_COLUMNS;
use crate::FUSE_OPT_KEY_VIRTUAL_COLUMN_MAX_PATH_STATISTICS;
use crate::FuseSegmentFormat;
use crate::FuseStorageFormat;
use crate::Table;
use crate::TableStatistics;
use crate::fuse_column::FuseTableColumnStatisticsProvider;
use crate::fuse_column::column_distinct_values;
use crate::fuse_type::FuseTableType;
use crate::io::FuseCaches;
use crate::io::SegmentsIO;
use crate::io::SnapshotCache;
use crate::io::SnapshotReader;
use crate::io::SnapshotStatsReader;
use crate::io::TableFileOwner;
use crate::io::TableFiles;
use crate::io::TableMetaLocationGenerator;
use crate::io::VirtualColumnLayoutPolicy;
use crate::io::WriteSettings;
use crate::operations::ChangesDesc;
use crate::operations::SnapshotHint;
use crate::operations::load_last_snapshot_hint;
use crate::pruning::PartitionPruningInfo;
use crate::statistics::STATS_STRING_PREFIX_LEN;
use crate::statistics::reduce_block_statistics;

#[derive(Clone)]
pub struct FuseTable {
    pub(crate) table_info: TableInfo,
    pub(crate) meta_location_generator: TableMetaLocationGenerator,

    pub(crate) storage_format: FuseStorageFormat,
    pub(crate) segment_format: FuseSegmentFormat,
    pub(crate) table_compression: TableCompression,
    pub(crate) bloom_index_cols: BloomIndexColumns,
    pub(crate) bloom_index_type: BloomIndexType,
    pub(crate) approx_distinct_cols: ApproxDistinctColumns,

    pub(crate) operator: Operator,
    pub(crate) data_metrics: Arc<StorageMetrics>,

    table_type: FuseTableType,

    // If this is set, reading from fuse_table should only return the increment blocks
    pub(crate) changes_desc: Option<ChangesDesc>,

    pub pruned_result_receiver: Arc<Mutex<PartInfoReceiver>>,
}

type PartInfoReceiver = Option<Receiver<Result<PartInfoPtr>>>;

impl FuseTable {
    /// Whether the blocks that lack a STORED computed column compute it on read, see
    /// `StoredColumnFallback`: only the Parquet reader of row-group segments does.
    pub fn computes_stored_on_read(table_info: &TableInfo) -> Result<bool> {
        let (storage, segment) = Self::table_formats(table_info)?;
        Ok(matches!(storage, FuseStorageFormat::Parquet)
            && !matches!(segment, FuseSegmentFormat::Column))
    }

    fn table_formats(table_info: &TableInfo) -> Result<(FuseStorageFormat, FuseSegmentFormat)> {
        let options = table_info.options();
        let option = |key: &str| options.get(key).map(String::as_str).unwrap_or_default();
        Ok((
            FuseStorageFormat::from_table_option(option(OPT_KEY_STORAGE_FORMAT)),
            FuseSegmentFormat::from_str(option(OPT_KEY_SEGMENT_FORMAT))?,
        ))
    }

    fn check_data_sharing_license(&self, ctx: &dyn TableContext) -> Result<()> {
        if self.table_info.is_shared() {
            LicenseManagerSwitch::instance()
                .check_enterprise_enabled(ctx.get_license_key(), Feature::DataSharing)?;
        }
        Ok(())
    }

    pub fn create_and_refresh_table_info(
        table_info: TableInfo,
        s3storage_class: S3StorageClass,
    ) -> Result<Box<dyn Table>> {
        Ok(Self::try_create(table_info, Some(s3storage_class), false)?)
    }

    pub fn create_without_refresh_table_info(
        table_info: TableInfo,
        s3storage_class: S3StorageClass,
    ) -> Result<Box<FuseTable>> {
        Self::try_create(table_info, Some(s3storage_class), true)
    }

    pub fn try_create(
        mut table_info: TableInfo,
        storage_class_specs: Option<S3StorageClass>,
        disable_refresh: bool,
    ) -> Result<Box<FuseTable>> {
        let storage_prefix = Self::parse_storage_prefix_from_table_info(&table_info)?;
        let mut operator = Self::create_storage_operator(&table_info, storage_class_specs)?;
        let table_type = if table_info.meta.storage_params.is_none() {
            FuseTableType::Standard
        } else if Self::is_table_attached(table_info.options()) {
            if !disable_refresh {
                Self::refresh_table_info(&mut table_info, &operator, &storage_prefix)?;
            }
            FuseTableType::Attached
        } else {
            FuseTableType::External
        };

        let data_metrics = Arc::new(StorageMetrics::default());
        operator = operator.layer(StorageMetricsLayer::new(data_metrics.clone()));

        let (storage_format, segment_format) = Self::table_formats(&table_info)?;

        let table_compression = table_info
            .options()
            .get(OPT_KEY_TABLE_COMPRESSION)
            .cloned()
            .unwrap_or_default();

        let bloom_index_cols = Self::resolve_bloom_index_cols(&table_info);
        let bloom_index_type = table_info
            .options()
            .get(OPT_KEY_BLOOM_INDEX_TYPE)
            .and_then(|s| s.parse::<BloomIndexType>().ok())
            .unwrap_or_default();

        let approx_distinct_cols = table_info
            .options()
            .get(OPT_KEY_APPROX_DISTINCT_COLUMNS)
            .and_then(|s| s.parse::<ApproxDistinctColumns>().ok())
            .unwrap_or(ApproxDistinctColumns::All);

        let meta_location_generator = TableMetaLocationGenerator::new(storage_prefix);

        Ok(Box::new(FuseTable {
            table_info,
            meta_location_generator,
            bloom_index_cols,
            bloom_index_type,
            approx_distinct_cols,
            operator,
            data_metrics,
            storage_format,
            segment_format,
            table_compression: table_compression.as_str().try_into()?,
            table_type,
            changes_desc: None,
            pruned_result_receiver: Arc::new(Mutex::new(None)),
        }))
    }

    /// Initialize storage without interpreting data formats, so dropped tables
    /// with invalid read/write options can still have their files reclaimed.
    pub fn create_storage_operator(
        table_info: &TableInfo,
        storage_class_specs: Option<S3StorageClass>,
    ) -> Result<Operator> {
        if table_info.is_shared() && table_info.meta.storage_params.is_none() {
            return Err(ErrorCode::Internal(
                "Shared table requires resolved provider storage parameters",
            ));
        }
        if !table_info.meta.part_prefix.is_empty() {
            return Err(ErrorCode::StorageOther(
                "[FUSE-TABLE] Location_prefix no longer supported. Last supported version: https://github.com/databendlabs/databend/releases/tag/v1.2.653-nightly",
            ));
        }
        match table_info.db_type {
            DatabaseType::NormalDB | DatabaseType::SharedDB => {
                let storage_params = table_info.meta.storage_params.clone();
                match storage_params {
                    // External or attached table.
                    Some(StorageParams::Fs(_)) => Ok(init_unsupported_fs_operator()?),
                    Some(sp) => {
                        // Special handling for history tables. Since history
                        // table storage params are fully generated from server
                        // config, we both allow the credential chain and treat
                        // the operator as trusted (skipping the request-time
                        // endpoint egress policy).
                        let is_system_history = is_system_history_table(table_info, &sp);
                        let sp = apply_storage_class(
                            table_info,
                            sp,
                            storage_class_specs,
                            TableStorageKind::External,
                        )?;
                        let sp = if is_system_history {
                            allow_credential_chain_for_s3(sp)
                        } else {
                            sp
                        };
                        if is_system_history {
                            Ok(init_operator(&sp)?)
                        } else {
                            Ok(init_operator_with_policy_scope(
                                &sp,
                                EndpointPolicyScope::External,
                            )?)
                        }
                    }
                    // Normal table.
                    None => {
                        let storage_params = {
                            // Storage parameter is not specified, using the default one of config
                            let default_storage_params =
                                GlobalConfig::instance().storage.params.clone();
                            apply_storage_class(
                                table_info,
                                default_storage_params,
                                storage_class_specs,
                                TableStorageKind::Internal,
                            )?
                        };
                        Ok(init_operator(&storage_params)?)
                    }
                }
            }
        }
    }

    pub fn from_table_meta(
        id: u64,
        seq: u64,
        table_meta: TableMeta,
        storage_class: S3StorageClass,
        desc: &str,
    ) -> Result<Box<FuseTable>> {
        let table_info = TableInfo {
            ident: TableIdent { table_id: id, seq },
            desc: desc.to_string(),
            meta: table_meta,
            ..Default::default()
        };
        let table = Self::try_create(table_info, Some(storage_class), false)?;
        Ok(table)
    }

    pub fn description() -> StorageDescription {
        StorageDescription {
            engine_name: "FUSE".to_string(),
            comment: "FUSE Storage Engine".to_string(),
            support_cluster_key: true,
        }
    }

    pub fn meta_location_generator(&self) -> &TableMetaLocationGenerator {
        &self.meta_location_generator
    }

    pub fn get_write_settings(&self) -> WriteSettings {
        let block_per_seg =
            self.get_option(FUSE_OPT_KEY_BLOCK_PER_SEGMENT, DEFAULT_BLOCK_PER_SEGMENT);

        let enable_parquet_dictionary_encoding =
            self.get_option(FUSE_OPT_KEY_ENABLE_PARQUET_DICTIONARY, true);

        let data_page_rows = self
            .table_info
            .options()
            .get(FUSE_OPT_KEY_DATA_PAGE_ROWS)
            .and_then(|v| v.parse::<usize>().ok());
        let data_page_bytes = self
            .table_info
            .options()
            .get(FUSE_OPT_KEY_DATA_PAGE_BYTES)
            .and_then(|v| v.parse::<usize>().ok());

        let string_dictionary_page_size = self
            .table_info
            .options()
            .get(FUSE_OPT_KEY_STRING_DICTIONARY_PAGE_SIZE)
            .and_then(|v| v.parse::<usize>().ok());

        WriteSettings {
            storage_format: self.storage_format,
            table_compression: self.table_compression,
            bloom_index_type: self.bloom_index_type,
            block_per_seg,
            enable_parquet_dictionary: enable_parquet_dictionary_encoding,
            data_page_rows,
            data_page_bytes,
            string_dictionary_page_size,
            col_stats_truncate_lens: self
                .table_info
                .meta
                .field_stats_truncate_len
                .iter()
                .map(|(&k, &v)| (k, v as usize))
                .collect(),
        }
    }

    fn append_top_n_column_fields(
        table_schema: TableSchemaRef,
        columns: ApproxDistinctColumns,
    ) -> BTreeMap<FieldIndex, TableField> {
        let source_schema = table_schema.remove_virtual_computed_fields();
        let mut fields_map = BTreeMap::new();

        match columns {
            ApproxDistinctColumns::All => {
                for (i, field) in source_schema.fields.into_iter().enumerate() {
                    if RangeIndex::supported_table_type(field.data_type()) {
                        fields_map.insert(i, field);
                    }
                }
            }
            ApproxDistinctColumns::Specify(cols) => {
                for col in cols {
                    let Ok(field_index) = source_schema.index_of(&col) else {
                        continue;
                    };
                    let field = source_schema.fields[field_index].clone();
                    if RangeIndex::supported_table_type(field.data_type()) {
                        fields_map.insert(field_index, field);
                    }
                }
            }
            ApproxDistinctColumns::None => {}
        }

        fields_map
    }

    pub(crate) fn append_top_n_columns(
        &self,
        source_schema: TableSchemaRef,
    ) -> Result<Option<(BTreeMap<FieldIndex, TableField>, usize)>> {
        let Some(top_n_size) = analyze_top_n_size_from_options(self.table_info.options())? else {
            return Ok(None);
        };
        let Some(columns) = self
            .table_info
            .options()
            .get(OPT_KEY_ANALYZE_FREQUENCY_COLUMNS)
        else {
            return Ok(None);
        };
        let columns = columns.parse::<ApproxDistinctColumns>()?;
        let top_n_columns_map = Self::append_top_n_column_fields(source_schema, columns);
        Ok((!top_n_columns_map.is_empty()).then_some((top_n_columns_map, top_n_size)))
    }

    pub fn enable_virtual_column(&self) -> bool {
        self.get_option(FUSE_OPT_KEY_ENABLE_VIRTUAL_COLUMN, false)
    }

    pub fn enable_partial_update(&self) -> bool {
        self.get_option(FUSE_OPT_KEY_ENABLE_PARTIAL_UPDATE, false)
    }

    pub fn virtual_column_layout_policy(&self) -> VirtualColumnLayoutPolicy {
        VirtualColumnLayoutPolicy {
            max_direct_columns: self.get_option(
                FUSE_OPT_KEY_VIRTUAL_COLUMN_MAX_DIRECT_COLUMNS,
                DEFAULT_VIRTUAL_COLUMN_MAX_DIRECT_COLUMNS,
            ),
            max_path_statistics: self.get_option(
                FUSE_OPT_KEY_VIRTUAL_COLUMN_MAX_PATH_STATISTICS,
                DEFAULT_VIRTUAL_COLUMN_MAX_PATH_STATISTICS,
            ),
        }
    }

    pub async fn remove_inverted_index_files_by_op(
        ctx: Arc<dyn TableContext>,
        op: &Operator,
        loc_gen: &TableMetaLocationGenerator,
        index_name: &str,
        index_version: &str,
    ) -> Result<u64> {
        let prefixes = [
            loc_gen.gen_specific_inverted_index_prefix(index_name, index_version),
            loc_gen.gen_specific_inverted_index_v2_prefix(index_version),
        ];
        Self::remove_index_files_under_prefixes(ctx, op, &prefixes, |_| true, |_| {}).await
    }

    pub async fn remove_vector_index_files_by_op(
        ctx: Arc<dyn TableContext>,
        op: &Operator,
        loc_gen: &TableMetaLocationGenerator,
        index_version: &str,
    ) -> Result<u64> {
        // Delete only version-isolated V2 vector index bundles (`_i_v_v2/<version>/`).
        // Legacy combined `_i_v/` files are reclaimed per-block by `do_vacuum2` so live
        // legacy blocks cannot hit 404 in `check_index_current` if a new index is created later.
        let prefixes = [loc_gen.gen_specific_vector_index_v2_prefix(index_version)];
        let vector_meta_cache = &FuseCaches::instance().index_metas.vector;
        Self::remove_index_files_under_prefixes(
            ctx,
            op,
            &prefixes,
            |_| true,
            |path| {
                vector_meta_cache.evict(path);
            },
        )
        .await
    }

    /// Returns `(removed_files, complete)` where `complete` is `false` when any
    /// timestamp-filtered `_i_s/` objects remain at or after `before_timestamp`,
    /// signalling callers to retain the dropped-index tombstone for retry.
    pub async fn remove_spatial_index_files_by_op(
        ctx: Arc<dyn TableContext>,
        op: &Operator,
        loc_gen: &TableMetaLocationGenerator,
        before_timestamp: DateTime<Utc>,
    ) -> Result<(u64, bool)> {
        // `_i_s/` is shared across all spatial index definitions on a table. Only delete
        // objects created strictly before `before_timestamp` (captured before verifying the
        // table has no active spatial index) so a concurrent `CREATE SPATIAL INDEX` + write
        // cannot lose its newly built `_i_s/` files.
        const DELETE_CHUNK_SIZE: usize = 1000;
        let prefix = loc_gen.block_spatial_index_prefix();
        info!(
            "remove_spatial_index_files: {}, before_timestamp={}",
            prefix, before_timestamp
        );
        let mut lister = match op.lister_with(prefix).recursive(true).await {
            Ok(lister) => lister,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok((0, true)),
            Err(err) => return Err(err.into()),
        };

        // UUID v7 encodes millisecond precision; floor sub-millisecond cutoffs so an
        // object created later within the same millisecond is never treated as expired.
        let uuid_cutoff = DateTime::from_timestamp_millis(before_timestamp.timestamp_millis())
            .unwrap_or(before_timestamp);
        let mut files = Vec::new();
        let mut skipped_unexpired = false;
        while let Some(entry) = lister.try_next().await? {
            if let Err(err) = ctx.check_aborting() {
                return Err(err.with_context("remove spatial index files aborted while listing"));
            }
            if entry.metadata().is_dir() {
                continue;
            }
            let path = entry.path();
            let last_part = path.rsplit('/').next().unwrap_or_default();
            if last_part.starts_with(VACUUM2_OBJECT_KEY_PREFIX) {
                match try_extract_uuid_v7_timestamp_from_path(path) {
                    Ok(Some(ts)) if ts < uuid_cutoff => files.push(path.to_string()),
                    Ok(Some(_)) => {
                        skipped_unexpired = true;
                        continue;
                    }
                    Ok(None) => continue,
                    Err(err) => {
                        warn!(
                            "skip spatial index object with unparsable UUID during dropped index vacuum: path={}, error={}",
                            path, err
                        );
                        continue;
                    }
                }
            } else {
                let last_modified = match entry.metadata().last_modified() {
                    Some(ts) => Some(ts),
                    None => match op.stat(path).await {
                        Ok(meta) => meta.last_modified(),
                        Err(err) if err.kind() == ErrorKind::NotFound => continue,
                        Err(err) => return Err(err.into()),
                    },
                };
                if let Some(lm) = last_modified {
                    let lm = DateTime::<Utc>::from(SystemTime::from(lm));
                    if lm >= before_timestamp {
                        skipped_unexpired = true;
                        continue;
                    }
                }
                files.push(path.to_string());
            }
        }

        if files.is_empty() {
            return Ok((0, !skipped_unexpired));
        }
        let len = files.len() as u64;
        let table_files = TableFiles::create(ctx.clone(), op.clone());
        let spatial_meta_cache = &FuseCaches::instance().index_metas.spatial;
        for chunk in files.chunks(DELETE_CHUNK_SIZE) {
            if let Err(err) = ctx.check_aborting() {
                return Err(err.with_context("remove spatial index files aborted while deleting"));
            }
            for path in chunk {
                spatial_meta_cache.evict(path);
            }
            table_files.remove_file_in_batch(chunk).await?;
        }
        Ok((len, !skipped_unexpired))
    }

    async fn remove_index_files_under_prefixes<P, F>(
        ctx: Arc<dyn TableContext>,
        op: &Operator,
        prefixes: &[String],
        should_remove: P,
        evict: F,
    ) -> Result<u64>
    where
        P: Fn(&str) -> bool,
        F: Fn(&str),
    {
        const DELETE_CHUNK_SIZE: usize = 1000;
        let mut files = HashSet::new();
        for prefix in prefixes {
            info!("remove_index_files: {}", prefix);
            let mut lister = match op.lister_with(prefix).recursive(true).await {
                Ok(lister) => lister,
                Err(err) if err.kind() == ErrorKind::NotFound => continue,
                Err(err) => return Err(err.into()),
            };
            while let Some(entry) = lister.try_next().await? {
                if let Err(err) = ctx.check_aborting() {
                    return Err(err.with_context("remove index files aborted while listing"));
                }
                if !entry.metadata().is_dir() && should_remove(entry.path()) {
                    files.insert(entry.path().to_string());
                }
            }
        }
        if files.is_empty() {
            return Ok(0);
        }
        let files = files.into_iter().collect::<Vec<_>>();
        let len = files.len() as u64;
        let table_files = TableFiles::create(ctx.clone(), op.clone());
        for chunk in files.chunks(DELETE_CHUNK_SIZE) {
            if let Err(err) = ctx.check_aborting() {
                return Err(err.with_context("remove index files aborted while deleting"));
            }
            for path in chunk {
                evict(path);
            }
            table_files.remove_file_in_batch(chunk).await?;
        }
        Ok(len)
    }

    pub fn parse_storage_prefix_from_table_info(table_info: &TableInfo) -> Result<String> {
        parse_storage_prefix(table_info.options(), table_info.ident.table_id)
    }
    #[fastrace::trace]
    #[async_backtrace::framed]
    pub async fn read_table_snapshot_statistics(
        &self,
        snapshot: Option<&Arc<TableSnapshot>>,
    ) -> Result<Option<Arc<TableSnapshotStatistics>>> {
        self.read_table_snapshot_statistics_with_policy(snapshot, CachePolicy::DEFAULT)
            .await
    }

    /// The statistics of `snapshot`, read under `policy`.
    #[fastrace::trace]
    #[async_backtrace::framed]
    pub async fn read_table_snapshot_statistics_with_policy(
        &self,
        snapshot: Option<&Arc<TableSnapshot>>,
        policy: CachePolicy,
    ) -> Result<Option<Arc<TableSnapshotStatistics>>> {
        if let Some(snapshot) = snapshot {
            if let Some(loc) = &snapshot.table_statistics_location {
                let reader = SnapshotStatsReader::new(self.get_operator());
                let ver = TableMetaLocationGenerator::table_statistics_version(loc);
                let cache = &FuseCaches::instance().snapshots.with_policy(policy);
                return Ok(Some(cache.get_stats(&reader, loc.clone(), ver).await?));
            }
        }
        Ok(None)
    }

    /// The current snapshot, read as queries read it (`CachePolicy::DEFAULT`).
    #[fastrace::trace]
    #[async_backtrace::framed]
    pub async fn read_table_snapshot(&self) -> Result<Option<Arc<TableSnapshot>>> {
        self.read_table_snapshot_with_policy(CachePolicy::DEFAULT)
            .await
    }

    /// The current snapshot, read under `policy`, as maintenance reads it with the policy of
    /// its statement.
    #[fastrace::trace]
    #[async_backtrace::framed]
    pub async fn read_table_snapshot_with_policy(
        &self,
        policy: CachePolicy,
    ) -> Result<Option<Arc<TableSnapshot>>> {
        let loc = self.snapshot_loc();
        let ver = self.snapshot_format_version(loc.clone())?;
        let cache = &FuseCaches::instance().snapshots.with_policy(policy);
        Self::read_table_snapshot_at(cache, self.get_operator(), loc, ver).await
    }

    #[fastrace::trace]
    #[async_backtrace::framed]
    pub async fn read_table_snapshot_with_location(
        &self,
        loc: Option<String>,
    ) -> Result<Option<Arc<TableSnapshot>>> {
        let ver = self.snapshot_format_version(loc.clone())?;
        let cache = &FuseCaches::instance().snapshots;
        Self::read_table_snapshot_at(cache, self.get_operator(), loc, ver).await
    }

    #[fastrace::trace]
    #[async_backtrace::framed]
    /// Reads the current snapshot from storage, bypassing the cache.
    pub async fn read_table_snapshot_without_cache(&self) -> Result<Option<Arc<TableSnapshot>>> {
        let loc = self.snapshot_loc();
        let ver = self.snapshot_format_version(loc.clone())?;
        Self::read_table_snapshot_from_storage(self.get_operator(), loc, ver).await
    }

    pub async fn read_table_snapshot_at(
        cache: &SnapshotCache,
        operator: Operator,
        snapshot_location: Option<String>,
        ver: u64,
    ) -> Result<Option<Arc<TableSnapshot>>> {
        match snapshot_location {
            Some(location) => {
                let reader = SnapshotReader::new(operator);
                Ok(Some(cache.get(&reader, location, ver).await?))
            }
            None => Ok(None),
        }
    }

    pub async fn read_table_snapshot_from_storage(
        operator: Operator,
        snapshot_location: Option<String>,
        ver: u64,
    ) -> Result<Option<Arc<TableSnapshot>>> {
        match snapshot_location {
            Some(location) => Ok(Some(
                SnapshotReader::new(operator)
                    .read(&(location, ver), &CachePolicy::BYPASS)
                    .await?,
            )),
            None => Ok(None),
        }
    }

    #[async_backtrace::framed]
    pub fn snapshot_format_version(&self, location_opt: Option<String>) -> Result<u64> {
        let location_opt = if location_opt.is_some() {
            location_opt
        } else {
            self.snapshot_loc()
        };
        // If no snapshot location here, indicates that there are no data of this table yet
        // in this case, we just return the current snapshot version
        Ok(location_opt.map_or(TableSnapshot::VERSION, |loc| {
            TableMetaLocationGenerator::snapshot_version(loc.as_str())
        }))
    }

    pub fn snapshot_loc(&self) -> Option<String> {
        let options = self.table_info.options();
        options
            .get(OPT_KEY_SNAPSHOT_LOCATION)
            // for backward compatibility, we check the legacy table option
            .or_else(|| options.get(OPT_KEY_LEGACY_SNAPSHOT_LOC))
            .cloned()
    }

    /// Returns a stable identifier for query result cache invalidation.
    ///
    /// This ID changes whenever table data is mutated (INSERT, UPDATE, DELETE,
    /// COMPACT, RECLUSTER, etc.), ensuring stale cache entries are invalidated.
    ///
    /// Returns a SHA256 hash of the snapshot location (or a sentinel for empty tables).
    /// Using hash instead of raw path keeps the key short and avoids exposing internal paths.
    pub fn query_result_cache_id(&self) -> String {
        let raw = self
            .snapshot_loc()
            .unwrap_or_else(|| format!("fuse:empty:{}", self.get_table_info().ident.table_id));
        let hash = sha2::Sha256::digest(raw.as_bytes());
        format!("{:x}", hash)
    }

    pub fn get_operator(&self) -> Operator {
        self.operator.clone()
    }

    pub fn get_operator_ref(&self) -> &Operator {
        &self.operator
    }

    pub fn try_from_table(tbl: &dyn Table) -> Result<&FuseTable> {
        tbl.as_any().downcast_ref::<FuseTable>().ok_or_else(|| {
            ErrorCode::Internal(format!(
                "[FUSE-TABLE] Expected FUSE engine table, but got {}",
                tbl.engine()
            ))
        })
    }

    pub fn is_transient(&self) -> bool {
        self.table_info.meta.options.contains_key("TRANSIENT")
    }

    pub(crate) fn resolve_bloom_index_cols(table_info: &TableInfo) -> BloomIndexColumns {
        table_info
            .options()
            .get(OPT_KEY_BLOOM_INDEX_COLUMNS)
            .and_then(|s| s.parse::<BloomIndexColumns>().ok())
            .unwrap_or_else(|| {
                if is_temp_table_by_table_info(table_info) {
                    BloomIndexColumns::None
                } else {
                    BloomIndexColumns::All
                }
            })
    }

    /// This table, as named in the error of a missing file of it.
    pub fn file_owner(&self) -> Arc<TableFileOwner> {
        Arc::new(TableFileOwner::new(
            self.table_info.desc.clone(),
            self.is_transient(),
        ))
    }

    /// Stable identity shared by a base table and all of its zero-copy clones.
    pub fn clone_group_id(&self) -> Result<u64> {
        parse_clone_group_id(&self.table_info.meta.options)
            .map_err(|err| {
                ErrorCode::Internal(format!(
                    "invalid clone group on table {}: {}",
                    self.get_id(),
                    err
                ))
            })
            .map(|group_id| group_id.unwrap_or_else(|| self.get_id()))
    }

    pub fn cluster_key_str(&self) -> Option<&str> {
        self.table_info.meta.cluster_key_str()
    }

    pub fn cluster_key_id(&self) -> Option<u32> {
        self.table_info.meta.cluster_key_id()
    }

    fn partition_key_str(&self) -> Option<&str> {
        self.table_info
            .meta
            .options
            .get(OPT_KEY_PARTITION_BY)
            .map(String::as_str)
    }

    pub(crate) fn resolve_partition_keys(&self) -> Option<Vec<AstExpr>> {
        self.partition_key_str()
            .map(|partition_key| parse_cluster_key_exprs(partition_key).unwrap())
    }

    pub fn partition_key_count(&self) -> usize {
        self.resolve_partition_keys().map_or(0, |keys| keys.len())
    }

    pub fn partition_key_id(&self) -> Option<u32> {
        // Legacy definitions use ID 0 for new writes. Their historical statistics
        // have no ID and are therefore never confused with these new statistics.
        self.partition_key_str()
            .map(|_| self.table_info.meta.partition_key_id.unwrap_or(0))
    }

    pub fn use_hash_write_distribution(&self) -> bool {
        self.partition_key_count() != 0
            && self
                .table_info
                .options()
                .get(OPT_KEY_WRITE_DISTRIBUTION_MODE)
                .is_some_and(|mode| mode.eq_ignore_ascii_case("hash"))
    }

    pub fn cluster_type(&self) -> Option<ClusterType> {
        self.cluster_key_id()?;
        // Legacy Hilbert layouts are intentionally outside the supported upgrade path because
        // they were not used in the deployments covered by this migration. Persisted `hilbert`
        // metadata is therefore interpreted as the current two-dimensional Hilbert format.
        match self.table_info.meta.options.get(OPT_KEY_CLUSTER_TYPE) {
            Some(value) if value.eq_ignore_ascii_case(HILBERT_CLUSTER_TYPE) => {
                Some(ClusterType::Hilbert)
            }
            _ => Some(ClusterType::Linear),
        }
    }

    /// Cluster identity used by snapshot and statistics metadata.
    pub fn cluster_key_info(&self) -> Option<ClusterKeyInfo> {
        Some(ClusterKeyInfo::new(
            self.cluster_key_meta()?,
            self.cluster_type()?,
        ))
    }

    pub fn partition_pruning_info(
        &self,
        ctx: Arc<dyn TableContext>,
    ) -> Option<PartitionPruningInfo> {
        let key_exprs = self.resolve_partition_keys()?;
        let keys = bind_partition_keys_for_pruning(ctx, Arc::new(self.clone()), key_exprs).ok()?;
        Some(PartitionPruningInfo {
            partition_keys: keys
                .into_iter()
                .map(|key| key.map(|key| self.key_to_remote_expr(key)))
                .collect(),
            partition_key_id: self.partition_key_id(),
        })
    }

    pub fn linear_partition_keys(&self, ctx: Arc<dyn TableContext>) -> Vec<RemoteExpr<String>> {
        let Some(key_exprs) = self.resolve_partition_keys() else {
            return vec![];
        };
        let keys = bind_normalized_key_exprs(ctx, Arc::new(self.clone()), key_exprs).unwrap();
        self.keys_to_remote_exprs(keys)
    }

    pub fn linear_cluster_keys(&self, ctx: Arc<dyn TableContext>) -> Vec<RemoteExpr<String>> {
        let Some(key_exprs) = self.resolve_cluster_keys() else {
            return vec![];
        };
        let keys = parse_cluster_keys(ctx, Arc::new(self.clone()), key_exprs).unwrap();
        if keys.is_hilbert() {
            vec![]
        } else {
            self.keys_to_remote_exprs(keys.into_keys())
        }
    }

    fn keys_to_remote_exprs(&self, keys: Vec<Expr<usize>>) -> Vec<RemoteExpr<String>> {
        keys.into_iter()
            .map(|key| self.key_to_remote_expr(key))
            .collect()
    }

    fn key_to_remote_expr(&self, key: Expr<usize>) -> RemoteExpr<String> {
        key.project_column_ref(|index| Ok(self.schema().field(*index).name().to_string()))
            .unwrap()
            .as_remote_expr()
    }

    pub fn bloom_index_cols(&self) -> BloomIndexColumns {
        self.bloom_index_cols.clone()
    }

    pub fn bloom_index_type(&self) -> BloomIndexType {
        self.bloom_index_type
    }

    pub fn approx_distinct_cols(&self) -> ApproxDistinctColumns {
        self.approx_distinct_cols.clone()
    }

    // Check if table is attached.
    pub fn is_table_attached(table_meta_options: &BTreeMap<String, String>) -> bool {
        table_meta_options
            .get(OPT_KEY_TABLE_ATTACHED_DATA_URI)
            .is_some()
    }

    /// The vector column of `CLUSTER BY (v)`, if any, with the cluster key id: blocks
    /// written under it hold one region of the vector layout each.
    pub fn vector_cluster_column_id(&self, ctx: Arc<dyn TableContext>) -> Option<(ColumnId, u32)> {
        let cluster_key_id = self.cluster_key_id()?;
        let key_exprs = self.resolve_cluster_keys()?;
        let ClusterKeys::Vector { keys, vector_index } =
            parse_cluster_keys(ctx, Arc::new(self.clone()), key_exprs).ok()?
        else {
            return None;
        };
        let Expr::ColumnRef(ColumnRef { id, .. }) = keys.get(vector_index)? else {
            return None;
        };
        Some((self.schema().field(*id).column_id(), cluster_key_id))
    }

    pub fn cluster_key_types(&self, ctx: Arc<dyn TableContext>) -> Vec<DataType> {
        let Some(ast_exprs) = self.resolve_cluster_keys() else {
            return vec![];
        };
        let cluster_keys = parse_cluster_keys(ctx, Arc::new(self.clone()), ast_exprs).unwrap();
        cluster_keys
            .into_keys()
            .into_iter()
            .map(|v| v.data_type().clone())
            .collect()
    }

    /// Returns the data retention policy for this table.
    /// Policy is determined in the following priority order:
    ///   1. Table options (number of snapshots first, then time period)
    ///   2. Settings (number of snapshots first, then time period)
    pub fn get_data_retention_policy(&self, ctx: &dyn TableContext) -> Result<RetentionPolicy> {
        if let Some(policy) = self.get_table_level_retention_policy()? {
            return Ok(policy);
        }

        if let Some(num_snapshots) = self.try_get_setting_num_snapshots_to_keep(ctx)? {
            return Ok(RetentionPolicy::ByNumOfSnapshotsToKeep(
                num_snapshots as usize,
            ));
        }

        let duration = self.get_data_retention_period_from_settings(ctx)?;
        Ok(RetentionPolicy::ByTimePeriod(duration))
    }

    /// Returns the retention policy that another clone-group member may apply to this table.
    /// The VACUUM target's session may retain descendant history for longer, but it must not
    /// shorten it below the built-in default. Session snapshot-count retention is ignored because
    /// it has no time-based lower bound that can be safely clamped.
    pub fn get_clone_descendant_retention_policy(
        &self,
        ctx: &dyn TableContext,
    ) -> Result<RetentionPolicy> {
        if let Some(policy) = self.get_table_level_retention_policy()? {
            return Ok(policy);
        }

        let settings = ctx.get_settings();
        let default_days = settings
            .get_default_value("data_retention_time_in_days")?
            .ok_or_else(|| ErrorCode::Internal("data retention default setting is missing"))?
            .as_u64()?;
        let retention_days = settings
            .get_data_retention_time_in_days()?
            .max(default_days);
        Ok(RetentionPolicy::ByTimePeriod(Duration::days(
            retention_days as i64,
        )))
    }

    fn get_table_level_retention_policy(&self) -> Result<Option<RetentionPolicy>> {
        if self.is_transient() {
            return Ok(Some(RetentionPolicy::ByNumOfSnapshotsToKeep(1)));
        }

        if let Some(num_snapshots) = self.try_get_table_option_num_snapshots_to_keep()? {
            return Ok(Some(RetentionPolicy::ByNumOfSnapshotsToKeep(
                num_snapshots as usize,
            )));
        }

        Ok(self
            .try_get_table_option_retention_period()?
            .map(RetentionPolicy::ByTimePeriod))
    }

    fn try_get_table_option_num_snapshots_to_keep(&self) -> Result<Option<u64>> {
        if let Some(tbl_opt) = self
            .table_info
            .meta
            .options
            .get(FUSE_OPT_KEY_DATA_RETENTION_NUM_SNAPSHOTS_TO_KEEP)
        {
            let num_snapshots = tbl_opt.parse::<u64>()?;
            if num_snapshots > 0 {
                return Ok(Some(num_snapshots));
            }
        }
        Ok(None)
    }

    fn try_get_setting_num_snapshots_to_keep(&self, ctx: &dyn TableContext) -> Result<Option<u64>> {
        let settings_value = ctx
            .get_settings()
            .get_data_retention_num_snapshots_to_keep()?;
        if settings_value > 0 {
            return Ok(Some(settings_value));
        }
        Ok(None)
    }

    fn try_get_table_option_retention_period(&self) -> Result<Option<Duration>> {
        if let Some(v) = self
            .table_info
            .meta
            .options
            .get(FUSE_OPT_KEY_DATA_RETENTION_PERIOD_IN_HOURS)
        {
            let retention_period = v.parse::<u64>()?;
            return Ok(Some(Duration::hours(retention_period as i64)));
        }
        Ok(None)
    }

    fn get_data_retention_period_from_settings(&self, ctx: &dyn TableContext) -> Result<Duration> {
        Ok(Duration::days(
            ctx.get_settings().get_data_retention_time_in_days()? as i64,
        ))
    }

    pub fn get_storage_format(&self) -> FuseStorageFormat {
        self.storage_format
    }

    /// Read one recluster branch with a share of the node's concurrency, without
    /// overriding session settings or bypassing the ordinary read checks.
    pub fn read_data_with_parallelism(
        &self,
        ctx: Arc<dyn TableContext>,
        plan: &DataSourcePlan,
        pipeline: &mut Pipeline,
        cache_policy: CachePolicy,
        max_threads: usize,
        max_io_requests: usize,
    ) -> Result<()> {
        self.check_data_sharing_license(ctx.as_ref())?;
        self.check_format_supported()?;
        if max_threads == 0 || max_io_requests == 0 {
            return Err(ErrorCode::BadArguments("Read parallelism must be positive"));
        }
        self.do_read_data_with_parallelism(
            ctx,
            plan,
            pipeline,
            cache_policy,
            max_threads,
            max_io_requests,
            |_| Ok(()),
        )
    }

    /// Like `Table::read_data`, but `add_part_transform` may insert a transform on the
    /// `BlockPartitionMeta` stream, before block I/O and Parquet deserialization.
    pub fn read_data_with_part_transform<F>(
        &self,
        ctx: Arc<dyn TableContext>,
        plan: &DataSourcePlan,
        pipeline: &mut Pipeline,
        cache_policy: CachePolicy,
        add_part_transform: F,
    ) -> Result<()>
    where
        F: FnOnce(&mut Pipeline) -> Result<()>,
    {
        self.check_data_sharing_license(ctx.as_ref())?;
        self.check_format_supported()?;
        self.do_read_data(ctx, plan, pipeline, cache_policy, add_part_transform)
    }

    /// Reject any data-touching operation on a table whose storage format is no
    /// longer supported (e.g. the removed `native` format). Such tables can
    /// still be listed and dropped, but cannot be read from, written to, or
    /// compacted. The error carries the fully-qualified table name and the
    /// original storage format string for diagnostics.
    pub fn check_format_supported(&self) -> Result<()> {
        if matches!(self.storage_format, FuseStorageFormat::Unsupported) {
            let format = self
                .table_info
                .options()
                .get(OPT_KEY_STORAGE_FORMAT)
                .map(|s| s.as_str())
                .unwrap_or("unknown");
            return Err(ErrorCode::StorageUnsupported(format!(
                "table {} uses storage_format '{}' which is no longer supported. \
                 The table can be dropped, but cannot be queried, written to, or compacted.",
                self.table_info.desc, format
            )));
        }
        Ok(())
    }

    pub fn get_storage_prefix(&self) -> &str {
        self.meta_location_generator.prefix()
    }

    fn refresh_schema_from_hint(
        operator: &Operator,
        storage_prefix: &str,
    ) -> Result<Option<(SnapshotHint, TableSchema)>> {
        let refresh_task = async {
            let begin_load_hint = Instant::now();
            let maybe_hint = load_last_snapshot_hint(storage_prefix, operator).await?;
            info!(
                "loaded last snapshot hint, time used {:?}",
                begin_load_hint.elapsed()
            );

            match maybe_hint {
                Some(hint) => {
                    let snapshot_full_path = &hint.snapshot_full_path;
                    let operator_info = operator.info();

                    assert!(snapshot_full_path.starts_with(&operator_info.root()));
                    let loc = snapshot_full_path[operator_info.root().len()..].to_string();

                    // refresh table schema by loading the snapshot
                    let begin = Instant::now();
                    let ver = TableMetaLocationGenerator::snapshot_version(loc.as_str());
                    let snapshot =
                        Self::read_table_snapshot_from_storage(operator.clone(), Some(loc), ver)
                            .await?;
                    info!(
                        "[FUSE-TABLE] Table snapshot refreshed, elapsed: {:?}",
                        begin.elapsed()
                    );

                    let schema = snapshot
                        .ok_or_else(|| {
                            ErrorCode::ShareStorageError(
                                "[FUSE-TABLE] Failed to load snapshot of read-only attached table"
                                    .to_string(),
                            )
                        })?
                        .schema
                        .clone();

                    Ok::<_, ErrorCode>(Some((hint, schema)))
                }
                None => {
                    // Table be attached has not last snapshot hint file, treat it as empty table
                    Ok(None)
                }
            }
        };

        GlobalIORuntime::instance().block_on(refresh_task)
    }

    fn refresh_table_info(
        table_info: &mut TableInfo,
        operator: &Operator,
        storage_prefix: &str,
    ) -> Result<()> {
        let table_meta_options = &table_info.meta.options;

        if table_meta_options.contains_key(OPT_KEY_SNAPSHOT_LOCATION_FIXED_FLAG) {
            // If table_info options contains key OPT_KEY_SNAPSHOT_LOCATION_FIXED_FLAG,
            // it means that this table info has been tweaked according to the rules of
            // resolving snapshot location from the hint file, it should not be tweaked again.
            // Otherwise, inconsistent table snapshots may be used while table is being processed in
            // a distributed manner.
            return Ok(());
        }

        info!(
            "extracting snapshot location of table {} with id {:?} from the last snapshot hint file.",
            table_info.desc, table_info.ident
        );

        let snapshot_hint = Self::refresh_schema_from_hint(operator, storage_prefix)?;

        info!(
            "extracted snapshot location [{:?}] of table {}, with id {:?} from the last snapshot hint file.",
            snapshot_hint
                .as_ref()
                .map(|(hint, _)| &hint.snapshot_full_path),
            table_info.desc,
            table_info.ident
        );

        // Adjust snapshot location to the values extracted from the last snapshot hint
        match snapshot_hint {
            None => {
                table_info.options_mut().remove(OPT_KEY_SNAPSHOT_LOCATION);
            }
            Some((hint, base_table_schema)) => {
                let full_location = &hint.snapshot_full_path;

                let operator_info = operator.info();
                assert!(full_location.starts_with(&operator_info.root()));
                let location = full_location[operator.info().root().len()..].to_string();

                // update table meta options
                table_info
                    .options_mut()
                    .insert(OPT_KEY_SNAPSHOT_LOCATION.to_string(), location);

                // tweak schema
                let schema = Self::project_attached_schema(
                    &table_info.meta.schema,
                    &base_table_schema,
                    &table_info.desc,
                )?
                .unwrap_or(base_table_schema);
                table_info.meta.schema = Arc::new(schema);

                // tweak table/field comments
                let comments = hint.entity_comments;

                table_info.meta.comment = comments.table_comment;
                // TODO assert about field comments
                table_info.meta.field_comments = comments.field_comments;
                table_info.meta.indexes = hint.indexes;
            }
        }

        // Mark the snapshot as fixed, indicating it doesn't need to be reloaded from the hint.
        // NOTE:
        // - Attached tables do not commit `table_info` to the meta server,
        //   except when the table is created by a DDL statement for the first time.
        // - As a result, the key `OPT_KEY_SNAPSHOT_LOCATION_FIXED_FLAG` is transient
        //   and will NOT appear when this table is resolved within another query context
        //   for the first time.

        table_info.options_mut().insert(
            OPT_KEY_SNAPSHOT_LOCATION_FIXED_FLAG.to_string(),
            "does not matter".to_string(),
        );
        Ok(())
    }

    /// Whether `schema` is the schema of an ATTACH table with a column list: the snapshots it
    /// reads hold columns it does not show, see `project_attached_schema`.
    pub fn has_attached_column_list(schema: &TableSchema) -> bool {
        schema.metadata.contains_key(FUSE_OPT_KEY_ATTACH_COLUMN_IDS)
    }

    /// The schema of an ATTACH table with a column list, `attached_schema`, over a snapshot
    /// of the source table whose schema is `base_schema`: the listed columns still there, in
    /// list order. The column list is access control, so every snapshot is read through it.
    /// `None` when the table attaches all columns.
    pub(crate) fn project_attached_schema(
        attached_schema: &TableSchema,
        base_schema: &TableSchema,
        table_desc: &str,
    ) -> Result<Option<TableSchema>> {
        let Some(ids_string) = attached_schema.metadata.get(FUSE_OPT_KEY_ATTACH_COLUMN_IDS) else {
            return Ok(None);
        };
        let ids: Vec<ColumnId> = ids_string
            .as_str()
            .split(",")
            .map(|s| s.parse::<u32>())
            .try_collect()?;
        let fields: Vec<TableField> = ids
            .iter()
            .filter_map(|id| base_schema.field_of_column_id(*id).ok().cloned())
            .collect();
        if fields.is_empty() {
            return Err(ErrorCode::StorageOther(format!(
                "no effective columns found in ATTACH table {table_desc}"
            )));
        }

        let mut schema = attached_schema.clone();
        schema.metadata = base_schema.metadata.clone();
        schema.metadata.insert(
            FUSE_OPT_KEY_ATTACH_COLUMN_IDS.to_owned(),
            ids_string.clone(),
        );
        schema.next_column_id = base_schema.next_column_id();
        schema.fields = fields;
        Ok(Some(schema))
    }

    pub fn get_table_retention_period(&self) -> Option<std::time::Duration> {
        self.table_info
            .options()
            .get(FUSE_OPT_KEY_DATA_RETENTION_PERIOD_IN_HOURS)
            .map(|val| {
                std::time::Duration::from_secs(
                    // Data retention period should be positive, parse it to unsigned value first
                    3600 * val
                        .parse::<u64>()
                        .expect("Internal error, parsing table level data retention period failed"),
                )
            })
    }

    pub fn enable_stream_block_write(&self, ctx: Arc<dyn TableContext>) -> Result<bool> {
        Ok(ctx.get_settings().get_enable_block_stream_write()?
            && matches!(self.storage_format, FuseStorageFormat::Parquet)
            && self.cluster_key_meta().is_none()
            && self.partition_key_count() == 0)
    }

    pub fn with_schema(&self, schema: Arc<TableSchema>) -> Arc<FuseTable> {
        let mut new_table = self.clone();
        new_table.table_info.meta.schema = schema;
        Arc::new(new_table)
    }
}

#[async_trait::async_trait]
impl Table for FuseTable {
    fn distribution_level(&self) -> DistributionLevel {
        DistributionLevel::Cluster
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn get_table_info(&self) -> &TableInfo {
        &self.table_info
    }

    fn get_data_metrics(&self) -> Option<Arc<StorageMetrics>> {
        Some(self.data_metrics.clone())
    }

    fn supported_internal_column(&self, column_id: ColumnId) -> bool {
        (column_id >= VECTOR_SCORE_COLUMN_ID && column_id != CHANGE_ROW_ID_COLUMN_ID)
            || (self.change_tracking_enabled() && column_id == CHANGE_ROW_ID_COLUMN_ID)
    }

    fn supported_lazy_materialize(&self) -> bool {
        // The `_row_id` of a CHANGES scan does not address blocks of the table snapshot, see
        // `FusePruner::stream_pruning`, so its rows can not be fetched back by row id.
        !self.table_info.is_shared() && self.changes_desc.is_none()
    }

    fn create_row_fetcher(
        &self,
        ctx: Arc<dyn TableContext>,
        row_id_col_offset: usize,
        source: &DataSourcePlan,
        projection: Projection,
        need_wrap_nullable: bool,
        cache_policy: CachePolicy,
        semaphores: databend_common_catalog::row_fetch::RowFetchSemaphores,
    ) -> Result<databend_common_catalog::row_fetch::RowFetcher> {
        crate::operations::read::create_fuse_row_fetcher(
            self,
            ctx,
            row_id_col_offset,
            source,
            projection,
            need_wrap_nullable,
            cache_policy,
            semaphores,
        )
    }

    fn support_column_projection(&self) -> bool {
        true
    }

    fn support_distributed_insert(&self) -> bool {
        true
    }

    fn has_exact_total_row_count(&self) -> bool {
        true
    }

    fn storage_format_as_parquet(&self) -> bool {
        matches!(self.storage_format, FuseStorageFormat::Parquet)
    }

    fn cluster_key_meta(&self) -> Option<ClusterKey> {
        self.table_info.cluster_key()
    }

    fn change_tracking_enabled(&self) -> bool {
        self.get_option(OPT_KEY_CHANGE_TRACKING, false)
    }

    fn has_changes_source(&self) -> bool {
        self.changes_desc.is_some()
    }

    fn stream_columns(&self) -> Vec<StreamColumn> {
        if self.change_tracking_enabled() {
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
        } else {
            vec![]
        }
    }

    #[fastrace::trace]
    #[async_backtrace::framed]
    async fn read_partitions(
        &self,
        ctx: Arc<dyn TableContext>,
        push_downs: Option<PushDownInfo>,
        dry_run: bool,
    ) -> Result<(PartStatistics, Partitions)> {
        self.check_data_sharing_license(ctx.as_ref())?;
        self.check_format_supported()?;
        self.do_read_partitions(ctx, push_downs, dry_run).await
    }

    #[fastrace::trace]
    #[async_backtrace::framed]
    async fn read_partitions_with_reusable_pruned_metas(
        &self,
        ctx: Arc<dyn TableContext>,
        push_downs: Option<PushDownInfo>,
        dry_run: bool,
        reusable_pruned_metas: Option<ReusablePrunedMetas>,
    ) -> Result<(PartStatistics, Partitions, Option<ReusablePrunedMetas>)> {
        self.check_data_sharing_license(ctx.as_ref())?;
        self.check_format_supported()?;
        self.do_read_partitions_with_reusable_pruned_metas(
            ctx,
            push_downs,
            dry_run,
            reusable_pruned_metas,
        )
        .await
    }

    #[fastrace::trace]
    fn read_data(
        &self,
        ctx: Arc<dyn TableContext>,
        plan: &DataSourcePlan,
        pipeline: &mut Pipeline,
        cache_policy: CachePolicy,
    ) -> Result<()> {
        self.read_data_with_part_transform(ctx, plan, pipeline, cache_policy, |_| Ok(()))
    }

    fn append_data(
        &self,
        ctx: Arc<dyn TableContext>,
        pipeline: &mut Pipeline,
        table_meta_timestamps: TableMetaTimestamps,
    ) -> Result<()> {
        self.check_format_supported()?;
        self.do_append_data(ctx, pipeline, table_meta_timestamps)
    }

    fn build_prune_pipeline(
        &self,
        table_ctx: Arc<dyn TableContext>,
        plan: &DataSourcePlan,
        source_pipeline: &mut Pipeline,
        plan_id: u32,
    ) -> Result<Option<Pipeline>> {
        self.check_data_sharing_license(table_ctx.as_ref())?;
        self.do_build_prune_pipeline(table_ctx, plan, source_pipeline, plan_id)
    }

    fn commit_insertion(
        &self,
        ctx: Arc<dyn TableContext>,
        pipeline: &mut Pipeline,
        copied_files: Option<UpsertTableCopiedFileReq>,
        update_stream_meta: Vec<UpdateStreamMetaReq>,
        overwrite: bool,
        prev_snapshot_id: Option<SnapshotId>,
        table_meta_timestamps: TableMetaTimestamps,
    ) -> Result<()> {
        self.do_commit(
            ctx,
            pipeline,
            copied_files,
            update_stream_meta,
            overwrite,
            prev_snapshot_id,
            table_meta_timestamps,
        )
    }

    #[fastrace::trace]
    #[async_backtrace::framed]
    async fn truncate(&self, ctx: Arc<dyn TableContext>, pipeline: &mut Pipeline) -> Result<()> {
        self.do_truncate(ctx, pipeline, TruncateMode::Normal).await
    }

    async fn table_statistics(
        &self,
        ctx: Arc<dyn TableContext>,
        require_fresh: bool,
        change_type: Option<ChangeType>,
    ) -> Result<Option<TableStatistics>> {
        if let Some(desc) = &self.changes_desc {
            let change_type = change_type.ok_or_else(|| {
                ErrorCode::Internal(format!(
                    "CHANGE_TRACKING table {} is missing its scan change type",
                    self.table_info.desc
                ))
            })?;
            return self
                .changes_table_statistics(ctx, &desc.location, change_type)
                .await;
        }

        let stats = match self.table_type {
            FuseTableType::Attached if require_fresh => {
                info!(
                    "refresh table statistics of attached table {}",
                    self.table_info.desc
                );
                let snapshot = self.read_table_snapshot().await?.ok_or_else(|| {
                    // For table created with "ATTACH TABLE ... READ_ONLY"statement, this should be unreachable:
                    // IO or Deserialization related error should have already been thrown, thus
                    // `Internal` error is used.
                    ErrorCode::Internal("Failed to load snapshot of read_only attach table")
                })?;
                let summary = &snapshot.summary;
                TableStatistics {
                    num_rows: Some(summary.row_count),
                    data_size: Some(summary.uncompressed_byte_size),
                    data_size_compressed: Some(summary.compressed_byte_size),
                    index_size: Some(summary.index_size),
                    bloom_index_size: summary.bloom_index_size,
                    ngram_index_size: summary.ngram_index_size,
                    inverted_index_size: summary.inverted_index_size,
                    vector_index_size: summary.vector_index_size,
                    virtual_column_size: summary.virtual_column_size,
                    number_of_blocks: Some(summary.block_count),
                    number_of_segments: Some(snapshot.segments.len() as u64),
                }
            }
            _ => {
                let s = &self.table_info.meta.statistics;
                TableStatistics {
                    num_rows: Some(s.number_of_rows),
                    data_size: Some(s.data_bytes),
                    data_size_compressed: Some(s.compressed_data_bytes),
                    index_size: Some(s.index_data_bytes),
                    bloom_index_size: s.bloom_index_size,
                    ngram_index_size: s.ngram_index_size,
                    inverted_index_size: s.inverted_index_size,
                    vector_index_size: s.vector_index_size,
                    virtual_column_size: s.virtual_column_size,
                    number_of_blocks: s.number_of_blocks,
                    number_of_segments: s.number_of_segments,
                }
            }
        };
        Ok(Some(stats))
    }

    fn is_column_oriented(&self) -> bool {
        matches!(self.segment_format, FuseSegmentFormat::Column)
    }

    #[async_backtrace::framed]
    async fn column_statistics_provider(
        &self,
        _ctx: Arc<dyn TableContext>,
    ) -> Result<Box<dyn ColumnStatisticsProvider>> {
        let provider = if let Some(snapshot) = self.read_table_snapshot().await? {
            // Snapshot-level virtual column statistics are ignored: current persisted ids are
            // segment-local and can collide with table column ids here. Even older persisted
            // ids cannot be reliably matched to paths using query-time virtual column ids.
            let stats = snapshot.summary.col_stats.clone();
            let table_statistics = self.read_table_snapshot_statistics(Some(&snapshot)).await?;
            let additional_stats_meta = snapshot.summary.additional_stats_meta.as_ref();
            let (column_distinct_values, stats_row_count) =
                column_distinct_values(additional_stats_meta, table_statistics.as_deref())?;
            let histograms = table_statistics
                .as_ref()
                .map(|v| v.histograms.clone())
                .unwrap_or_default();
            let aligned_table_statistics = table_statistics
                .as_ref()
                .filter(|stats| stats.is_fresh_for(&snapshot));
            let top_n = aligned_table_statistics
                .map(|v| v.top_n.clone())
                .unwrap_or_default();
            let count_min_sketch = aligned_table_statistics
                .map(|v| v.count_min_sketch.clone())
                .unwrap_or_default();
            let (approx_top_n, approx_top_n_rows) = table_statistics
                .as_ref()
                .map(|v| (v.top_n.clone(), v.row_count))
                .unwrap_or_default();
            FuseTableColumnStatisticsProvider::new(
                stats,
                histograms,
                top_n,
                count_min_sketch,
                column_distinct_values,
                stats_row_count,
                snapshot.summary.row_count,
                snapshot.summary.block_count,
                &self.schema(),
            )
            .with_approx_top_n(approx_top_n, approx_top_n_rows)
        } else {
            FuseTableColumnStatisticsProvider::default()
        };
        Ok(Box::new(provider))
    }

    #[async_backtrace::framed]
    async fn accurate_columns_ranges(
        &self,
        ctx: Arc<dyn TableContext>,
        column_ids: &[ColumnId],
    ) -> Result<Option<HashMap<ColumnId, ColumnRange>>> {
        if column_ids.is_empty() {
            return Ok(Some(HashMap::new()));
        }

        let Some(snapshot) = self.read_table_snapshot().await? else {
            return Ok(Some(HashMap::new()));
        };

        let segment_locations = &snapshot.segments;
        let num_segments = snapshot.segments.len();

        if num_segments == 0 {
            return Ok(Some(HashMap::new()));
        }

        let column_ids: HashSet<&ColumnId, RandomState> = HashSet::from_iter(column_ids);

        let schema = self.schema();
        let num_fields = schema.fields.len();
        let segments_io = SegmentsIO::create(ctx.clone(), self.operator.clone(), schema);
        let chunk_size = std::cmp::min(
            ctx.get_settings().get_max_threads()? as usize * 4,
            num_segments,
        )
        .max(1);

        ctx.set_status_info(&format!(
            "processing {} segments, chunk size {}",
            num_segments, chunk_size
        ));

        // Fold column ranges of segments chunk by chunk
        let mut reduced = HashMap::with_capacity(num_fields);

        for (idx, chunk) in segment_locations.chunks(chunk_size).enumerate() {
            let segments = segments_io
                .read_segments::<Arc<CompactSegmentInfo>>(chunk, CachePolicy::READ_ONLY)
                .await?;
            let mut partial_col_stats = Vec::with_capacity(chunk_size);
            // 1. Carry the previously reduced ranges: a column takes ranges only from
            // all inputs, so there are none to carry before the first chunk.
            if idx > 0 {
                partial_col_stats.push(reduced);
            }
            // 2. Append ranges of this chunk
            for compacted_seg in segments.into_iter() {
                let segment = compacted_seg?;
                let mut cols_stats = segment.summary.col_stats.clone();
                cols_stats.retain(|k, _| column_ids.contains(k));
                partial_col_stats.push(cols_stats);
            }
            // 3. Reduces them
            reduced = reduce_block_statistics(&partial_col_stats);
            ctx.set_status_info(&format!("processed {} segments", (idx + 1) * chunk_size));
        }

        let row_count = snapshot.summary.row_count;
        let col_stats_truncate_lens = &self.table_info.meta.field_stats_truncate_len;
        // ATTACH does not preserve the source column's STATS_TRUNCATE_LEN option.
        // Its string bounds may have been truncated at any number of characters.
        let unknown_string_truncation = self.table_type == FuseTableType::Attached;
        let r = reduced
            .into_iter()
            .map(|(k, v)| {
                let truncate_len = col_stats_truncate_lens
                    .get(&k)
                    .map(|&n| n as usize)
                    .unwrap_or(STATS_STRING_PREFIX_LEN);
                // STATS_TRUNCATE_LEN N truncates string min/max statistics when the
                // original value contains more than N Unicode characters, not bytes.
                // Assumes this column setting is unchanged since writing these stats.
                // When the column has no STATS_TRUNCATE_LEN option, each block chooses
                // its own N >= STATS_STRING_PREFIX_LEN (the fallback used above).
                // A stored min/max shorter than truncate_len cannot have been truncated.
                // Otherwise, metadata cannot distinguish an unchanged original value
                // from a result of truncation, so mark it as possibly truncated.
                //
                // A null bound is the exact answer only for a column whose rows
                // are all NULL. Otherwise it is an unknown bound: the max of a
                // string that has no truncated upper bound, or the bounds of
                // statistics that do not cover every row.
                let all_null = v.is_all_null(row_count);
                let min_may_be_truncated = match &v.min {
                    Scalar::String(s) => {
                        unknown_string_truncation || s.chars().count() >= truncate_len
                    }
                    Scalar::Null => !all_null,
                    _ => false,
                };
                let max_may_be_truncated = match &v.max {
                    Scalar::String(s) => {
                        unknown_string_truncation || s.chars().count() >= truncate_len
                    }
                    Scalar::Null => !all_null,
                    _ => false,
                };
                (k, ColumnRange {
                    min: Bound {
                        may_be_truncated: min_may_be_truncated,
                        value: v.min,
                    },
                    max: Bound {
                        may_be_truncated: max_may_be_truncated,
                        value: v.max,
                    },
                })
            })
            .collect();
        Ok(Some(r))
    }

    #[fastrace::trace]
    #[async_backtrace::framed]
    async fn navigate_to(
        &self,
        ctx: &Arc<dyn TableContext>,
        navigation: &TimeNavigation,
    ) -> Result<Arc<dyn Table>> {
        match navigation {
            TimeNavigation::TimeTravel { point, no_check } => {
                if *no_check {
                    Ok(self.navigate_to_point_unchecked(ctx, point).await?)
                } else {
                    Ok(self.navigate_to_point(ctx, point).await?)
                }
            }
            TimeNavigation::Changes {
                append_only,
                at,
                end,
                desc,
            } => {
                let mut end_point = if let Some(end) = end {
                    self.navigate_to_point(ctx, end).await?.as_ref().clone()
                } else {
                    self.clone()
                };
                let changes_desc = end_point
                    .get_change_descriptor(ctx, *append_only, desc.clone(), Some(at))
                    .await?;
                end_point.changes_desc = Some(changes_desc);
                Ok(Arc::new(end_point))
            }
        }
    }

    #[async_backtrace::framed]
    async fn generate_changes_query(
        &self,
        ctx: Arc<dyn TableContext>,
        database_name: &str,
        table_name: &str,
        _with_options: &str,
    ) -> Result<String> {
        let db_tb_name = format!("'{}'.'{}'", database_name, table_name);
        let Some(ChangesDesc {
            seq,
            desc,
            mode,
            location,
        }) = self.changes_desc.as_ref()
        else {
            return Err(ErrorCode::Internal(format!(
                "No changes descriptor found in table {db_tb_name}"
            )));
        };

        self.check_changes_valid(&db_tb_name, *seq)?;
        let quote = ctx.get_settings().get_sql_dialect()?.default_ident_quote();
        let changes_query = self
            .get_changes_query(
                ctx,
                mode,
                location,
                format!("{quote}{database_name}{quote}.{quote}{table_name}{quote} {desc}"),
                *seq,
            )
            .await?;
        Ok(changes_query.query)
    }

    fn get_block_thresholds(&self) -> BlockThresholds {
        let max_rows_per_block =
            self.get_option(FUSE_OPT_KEY_ROW_PER_BLOCK, DEFAULT_BLOCK_ROW_COUNT);
        let bytes_per_block = self.get_option(
            FUSE_OPT_KEY_BLOCK_IN_MEM_SIZE_THRESHOLD,
            DEFAULT_BLOCK_BUFFER_SIZE,
        );
        let max_file_size = self.get_option(FUSE_OPT_KEY_FILE_SIZE, DEFAULT_BLOCK_COMPRESSED_SIZE);
        let block_per_segment =
            self.get_option(FUSE_OPT_KEY_BLOCK_PER_SEGMENT, DEFAULT_BLOCK_PER_SEGMENT);
        BlockThresholds::new(
            max_rows_per_block,
            bytes_per_block,
            max_file_size,
            block_per_segment,
        )
    }

    #[async_backtrace::framed]
    async fn compact_segments(
        &self,
        ctx: Arc<dyn TableContext>,
        pipeline: &mut Pipeline,
        limit: Option<usize>,
    ) -> Result<()> {
        self.check_format_supported()?;
        self.do_compact_segments(ctx, pipeline, limit).await
    }

    #[async_backtrace::framed]
    async fn revert_to(
        &self,
        ctx: Arc<dyn TableContext>,
        point: NavigationDescriptor,
    ) -> Result<()> {
        self.check_format_supported()?;
        self.do_revert_to(ctx, point).await
    }

    fn support_prewhere(&self) -> bool {
        true
    }

    fn support_index(&self) -> bool {
        true
    }

    fn result_can_be_cached(&self) -> bool {
        !self.table_info.is_shared()
    }

    fn plan_can_be_cached(&self) -> bool {
        // A new statement or transaction must resolve the share again, even
        // when the provider's snapshot has not changed.
        !self.table_info.is_shared()
    }

    fn is_read_only(&self) -> bool {
        self.table_info.is_shared()
            || self.table_type.is_readonly()
            || self.table_info.meta.engine == MATERIALIZED_VIEW_ENGINE
            || self.table_info.meta.engine == DYNAMIC_TABLE_ENGINE
    }

    fn is_read_only_for_maintenance(&self) -> bool {
        self.table_info.is_shared() || self.table_type.is_readonly()
    }

    fn use_own_sample_block(&self) -> bool {
        true
    }

    async fn remove_aggregating_index_files(&self, ctx: Arc<dyn TableContext>) -> Result<u64> {
        let prefix = self
            .meta_location_generator
            .agg_index_location_prefix()
            .to_string();
        let op = &self.operator;
        info!("remove_aggregating_index_files: {}", prefix);
        let mut lister = op.lister_with(&prefix).recursive(true).await?;
        let mut files = Vec::new();
        while let Some(entry) = lister.try_next().await? {
            if entry.metadata().is_dir() {
                continue;
            }
            files.push(entry.path().to_string());
        }

        let op = TableFiles::create(ctx, self.operator.clone());
        let len = files.len() as u64;
        op.remove_file_in_batch(&files).await?;
        Ok(len)
    }

    async fn remove_inverted_index_files(
        &self,
        ctx: Arc<dyn TableContext>,
        index_name: String,
        index_version: String,
    ) -> Result<u64> {
        Self::remove_inverted_index_files_by_op(
            ctx,
            &self.operator,
            &self.meta_location_generator,
            &index_name,
            &index_version,
        )
        .await
    }

    async fn remove_vector_index_files(
        &self,
        ctx: Arc<dyn TableContext>,
        index_version: String,
    ) -> Result<u64> {
        Self::remove_vector_index_files_by_op(
            ctx,
            &self.operator,
            &self.meta_location_generator,
            &index_version,
        )
        .await
    }

    async fn remove_spatial_index_files(
        &self,
        ctx: Arc<dyn TableContext>,
        before_timestamp: DateTime<Utc>,
    ) -> Result<(u64, bool)> {
        Self::remove_spatial_index_files_by_op(
            ctx,
            &self.operator,
            &self.meta_location_generator,
            before_timestamp,
        )
        .await
    }
}

/// Whether a fuse table's data lives in the server-wide default storage
/// (internal) or in a user-specified location (external / attached).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TableStorageKind {
    /// Data is stored in the bucket configured by `[storage]` of the server.
    Internal,
    /// Data is stored in a location supplied by the user, i.e.
    /// `CREATE TABLE ... 's3://bucket/path' CONNECTION = (...)`.
    ///
    /// Attached tables share this code path since they also carry their own
    /// storage params, but they are read-only and never write new objects,
    /// so the storage class is effectively irrelevant for them.
    External,
}

/// Resolve the S3 storage class that should be used when writing new objects
/// for `table_info`.
///
/// - Temporary tables always use `STANDARD`: their data rarely lives long
///   enough to amortize the monitoring fee of `INTELLIGENT_TIERING`.
/// - Internal tables ignore the user-provided `storage_class_specs` (e.g. the
///   `experimental_s3_storage_class` session setting) and keep whatever `storage_params`
///   already carries, i.e. the value from the server `[storage.s3]` config.
///   The default bucket is owned by the operator of the deployment, so only
///   the operator should decide its storage class; letting end users flip it
///   per session could silently add cost to a bucket they do not own.
/// - External tables honor the table option first, then `storage_class_specs`:
///   the bucket is supplied by the user, who can judge whether tiering pays off.
/// - Internal tables also ignore any legacy table option, including invalid
///   values, so old metadata cannot override the operator's choice or block reads.
fn apply_storage_class(
    table_info: &TableInfo,
    storage_params: StorageParams,
    storage_class_specs: Option<S3StorageClass>,
    storage_kind: TableStorageKind,
) -> Result<StorageParams> {
    let mut sp = storage_params;
    if is_temp_table_by_table_info(table_info) {
        set_s3_storage_class(&mut sp, S3StorageClass::Standard);
        return Ok(sp);
    }
    if storage_kind == TableStorageKind::Internal {
        return Ok(sp);
    }
    if let Some(value) = table_info.options().get(OPT_KEY_S3_STORAGE_CLASS) {
        let storage_class = value.parse::<S3StorageClass>().map_err(|e| {
            ErrorCode::TableOptionInvalid(format!(
                "Invalid table option {OPT_KEY_S3_STORAGE_CLASS}: {e}"
            ))
        })?;
        set_s3_storage_class(&mut sp, storage_class);
    } else if let Some(s3storage_class) = storage_class_specs {
        set_s3_storage_class(&mut sp, s3storage_class);
    }
    Ok(sp)
}

pub enum RetentionPolicy {
    ByTimePeriod(TimeDelta),
    ByNumOfSnapshotsToKeep(usize),
}

/// Returns true if `table_info` is a history log table in `system_history`
/// whose `storage` still matches the configured `log.history.storage`.
///
/// Such storage params are fully generated from server config, so callers can
/// treat them as trusted (e.g. allow the AWS credential chain and skip the
/// user-SQL endpoint egress policy).
fn is_system_history_table(table_info: &TableInfo, storage: &StorageParams) -> bool {
    database_name_of(table_info)
        .is_some_and(|db_name| is_history_log_table(db_name, &table_info.name, storage))
}

/// The database name of a table loaded by name, whose `desc` is
/// `'<db_name>'.'<table_name>'`.
///
/// The known table name is stripped from the end rather than splitting on
/// `.`, as the database name may itself contain `'.'`.
fn database_name_of(table_info: &TableInfo) -> Option<&str> {
    table_info
        .desc
        .strip_suffix(&format!(".'{}'", table_info.name))?
        .strip_prefix('\'')?
        .strip_suffix('\'')
}

/// Force-enable the AWS credential chain on S3 storage params when it has not
/// been set explicitly.
///
/// The `allow_credential_chain` flag is not persisted through meta proto
/// conversion, so for storage params that originate from server config (such
/// as `system_history` tables) we have to re-apply the default at load time;
/// otherwise EC2/IRSA-only deployments would lose access to the history bucket
/// after a round-trip through meta.
fn allow_credential_chain_for_s3(storage_params: StorageParams) -> StorageParams {
    let mut sp = storage_params;
    if let StorageParams::S3(cfg) = &mut sp
        && cfg.allow_credential_chain.is_none()
    {
        cfg.allow_credential_chain = Some(true);
    }
    sp
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::types::NumberDataType;
    use databend_common_meta_app::schema::DatabaseType;
    use databend_common_meta_app::schema::TableIdent;
    use databend_common_meta_app::schema::TableInfo;
    use databend_common_meta_app::schema::TableMeta;
    use databend_common_meta_app::storage::S3StorageClass;
    use databend_common_meta_app::storage::StorageFsConfig;
    use databend_common_meta_app::storage::StorageParams;
    use databend_common_meta_app::storage::StorageS3Config;
    use databend_storages_common_table_meta::table::OPT_KEY_BLOOM_INDEX_COLUMNS;
    use databend_storages_common_table_meta::table::OPT_KEY_DATABASE_ID;
    use databend_storages_common_table_meta::table::OPT_KEY_S3_STORAGE_CLASS;
    use databend_storages_common_table_meta::table::OPT_KEY_TABLE_ATTACHED_DATA_URI;
    use databend_storages_common_table_meta::table::OPT_KEY_TEMP_PREFIX;
    use databend_storages_common_table_meta::table_id_ranges::TEMP_TBL_ID_BEGIN;

    use super::ApproxDistinctColumns;
    use super::BloomIndexColumns;
    use super::FuseTable;
    use super::TableStorageKind;
    use super::allow_credential_chain_for_s3;
    use super::apply_storage_class;
    use super::database_name_of;
    use super::is_system_history_table;

    fn table_info_with_db(db_name: &str) -> TableInfo {
        // database_name() requires a FUSE engine.
        let mut meta = TableMeta {
            storage_params: Some(StorageParams::Memory),
            ..Default::default()
        };
        meta.engine = "FUSE".to_string();
        TableInfo {
            ident: TableIdent::new(0, 0),
            desc: format!("'{}'.'{}'", db_name, "t"),
            name: "t".to_string(),
            meta,
            db_type: DatabaseType::NormalDB,
            ..Default::default()
        }
    }

    #[test]
    fn test_database_name_of_keeps_quotes_and_dots() {
        for db in [
            "system_history",
            "system_history'.'x",
            "a.b",
            "'system_history'",
            "",
        ] {
            let info = table_info_with_db(db);
            assert_eq!(database_name_of(&info), Some(db), "{}", info.desc);
        }

        // Not a `'<db_name>'.'<table_name>'` desc of this table.
        for desc in ["", "'system_history'.'other'", "system_history.t", "'t'"] {
            let mut info = table_info_with_db("system_history");
            info.desc = desc.to_string();
            assert_eq!(database_name_of(&info), None, "{desc}");
        }
    }

    #[test]
    fn test_is_system_history_table_requires_configured_history_storage() {
        // Without `log.history.storage` on this node, no table is trusted by
        // its database name alone.
        for db in &["system_history", "SYSTEM_HISTORY", "user_db"] {
            let info = table_info_with_db(db);
            assert!(
                !is_system_history_table(&info, &StorageParams::Memory),
                "db '{db}' must not be treated as system_history"
            );
        }
    }

    fn s3_params(storage_class: S3StorageClass) -> StorageParams {
        StorageParams::S3(StorageS3Config {
            storage_class,
            ..Default::default()
        })
    }

    fn s3_storage_class_of(sp: &StorageParams) -> S3StorageClass {
        match sp {
            StorageParams::S3(cfg) => cfg.storage_class,
            other => panic!("expected S3 storage params, got {other:?}"),
        }
    }

    fn temp_table_info() -> TableInfo {
        let mut info = table_info_with_db("default");
        info.ident = TableIdent::new(TEMP_TBL_ID_BEGIN, 0);
        info.meta
            .options
            .insert(OPT_KEY_TEMP_PREFIX.to_string(), "tmp".to_string());
        info
    }

    #[test]
    fn test_apply_storage_class_external_table_honors_specs() {
        let info = table_info_with_db("default");
        let sp = apply_storage_class(
            &info,
            s3_params(S3StorageClass::Standard),
            Some(S3StorageClass::IntelligentTiering),
            TableStorageKind::External,
        )
        .unwrap();
        assert_eq!(s3_storage_class_of(&sp), S3StorageClass::IntelligentTiering);

        // Specs can also downgrade back to STANDARD.
        let sp = apply_storage_class(
            &info,
            s3_params(S3StorageClass::IntelligentTiering),
            Some(S3StorageClass::Standard),
            TableStorageKind::External,
        )
        .unwrap();
        assert_eq!(s3_storage_class_of(&sp), S3StorageClass::Standard);

        // Without specs, the table's own params are left untouched.
        let sp = apply_storage_class(
            &info,
            s3_params(S3StorageClass::IntelligentTiering),
            None,
            TableStorageKind::External,
        )
        .unwrap();
        assert_eq!(s3_storage_class_of(&sp), S3StorageClass::IntelligentTiering);
    }

    #[test]
    fn test_apply_storage_class_internal_table_ignores_specs() {
        let info = table_info_with_db("default");

        // Session-level specs must not be able to upgrade the default bucket.
        let sp = apply_storage_class(
            &info,
            s3_params(S3StorageClass::Standard),
            Some(S3StorageClass::IntelligentTiering),
            TableStorageKind::Internal,
        )
        .unwrap();
        assert_eq!(s3_storage_class_of(&sp), S3StorageClass::Standard);

        // ... nor downgrade what the server config asked for.
        let sp = apply_storage_class(
            &info,
            s3_params(S3StorageClass::IntelligentTiering),
            Some(S3StorageClass::Standard),
            TableStorageKind::Internal,
        )
        .unwrap();
        assert_eq!(s3_storage_class_of(&sp), S3StorageClass::IntelligentTiering);
    }

    #[test]
    fn test_apply_storage_class_temp_table_always_standard() {
        let mut info = temp_table_info();
        info.meta.options.insert(
            OPT_KEY_S3_STORAGE_CLASS.to_owned(),
            "intelligent_tiering".to_owned(),
        );
        for kind in [TableStorageKind::Internal, TableStorageKind::External] {
            let sp = apply_storage_class(
                &info,
                s3_params(S3StorageClass::IntelligentTiering),
                Some(S3StorageClass::IntelligentTiering),
                kind,
            )
            .unwrap();
            assert_eq!(
                s3_storage_class_of(&sp),
                S3StorageClass::Standard,
                "temp table with {kind:?} storage must stay STANDARD"
            );
        }
    }

    #[test]
    fn test_apply_storage_class_is_noop_for_non_s3() {
        let info = table_info_with_db("default");
        let sp = apply_storage_class(
            &info,
            StorageParams::Memory,
            Some(S3StorageClass::IntelligentTiering),
            TableStorageKind::External,
        )
        .unwrap();
        assert_eq!(sp, StorageParams::Memory);
    }

    #[test]
    fn test_allow_credential_chain_for_s3_is_noop_for_non_s3() {
        let sp = StorageParams::Memory;
        let result = allow_credential_chain_for_s3(sp.clone());
        assert_eq!(result, sp);
    }

    #[test]
    fn test_apply_storage_class_precedence() {
        use S3StorageClass::IntelligentTiering;
        use S3StorageClass::Standard;

        for configured in [Standard, IntelligentTiering] {
            for session in [None, Some(Standard), Some(IntelligentTiering)] {
                for table_class in [None, Some(Standard), Some(IntelligentTiering)] {
                    let mut info = table_info_with_db("default");
                    if let Some(table_class) = table_class {
                        info.meta.options.insert(
                            OPT_KEY_S3_STORAGE_CLASS.to_owned(),
                            table_class.to_string().to_lowercase(),
                        );
                    }
                    let params = StorageParams::S3(StorageS3Config {
                        storage_class: configured,
                        ..Default::default()
                    });
                    let StorageParams::S3(actual) =
                        apply_storage_class(&info, params, session, TableStorageKind::External)
                            .unwrap()
                    else {
                        panic!("S3 storage params must remain S3");
                    };
                    assert_eq!(
                        actual.storage_class,
                        table_class.or(session).unwrap_or(configured)
                    );
                }
            }
        }
    }

    #[test]
    fn test_apply_storage_class_internal_ignores_legacy_table_options() {
        for configured in [S3StorageClass::Standard, S3StorageClass::IntelligentTiering] {
            for value in ["standard", "intelligent_tiering", "glacier"] {
                let mut info = table_info_with_db("default");
                info.meta
                    .options
                    .insert(OPT_KEY_S3_STORAGE_CLASS.to_owned(), value.to_owned());
                let params = apply_storage_class(
                    &info,
                    s3_params(configured),
                    Some(S3StorageClass::IntelligentTiering),
                    TableStorageKind::Internal,
                )
                .unwrap();
                assert_eq!(s3_storage_class_of(&params), configured);
            }
        }
    }

    #[test]
    fn test_apply_storage_class_rejects_invalid_table_option() {
        let mut info = table_info_with_db("default");
        info.meta
            .options
            .insert(OPT_KEY_S3_STORAGE_CLASS.to_owned(), "glacier".to_owned());
        let params = StorageParams::S3(StorageS3Config::default());
        let err = apply_storage_class(
            &info,
            params,
            Some(S3StorageClass::Standard),
            TableStorageKind::External,
        )
        .unwrap_err();
        assert_eq!(
            err.code(),
            databend_common_exception::ErrorCode::TABLE_OPTION_INVALID
        );
    }

    #[tokio::test]
    async fn test_fs_table_in_old_meta_loads_without_io() {
        let mut info = table_info_with_db("default");
        info.meta.storage_params = Some(StorageParams::Fs(StorageFsConfig::default()));
        info.meta
            .options
            .insert(OPT_KEY_DATABASE_ID.to_owned(), "1".to_owned());
        let attached = {
            let mut info = info.clone();
            info.meta.options.insert(
                OPT_KEY_TABLE_ATTACHED_DATA_URI.to_owned(),
                "fs:///data/".to_owned(),
            );
            info
        };

        for info in [info, attached] {
            let table = FuseTable::try_create(info, None, true).unwrap();
            let err = table.get_operator().read("a").await.unwrap_err();
            assert_eq!(err.kind(), opendal::ErrorKind::Unsupported);
        }
    }

    #[test]
    fn test_append_top_n_columns_tolerates_stale_options() {
        let schema = Arc::new(TableSchema::new(vec![
            TableField::new("a", TableDataType::Number(NumberDataType::Int32)),
            TableField::new("nested", TableDataType::Variant),
        ]));

        let fields = FuseTable::append_top_n_column_fields(
            schema,
            ApproxDistinctColumns::Specify(vec![
                "a".to_string(),
                "dropped".to_string(),
                "nested".to_string(),
            ]),
        );

        assert_eq!(fields.len(), 1);
        assert_eq!(fields.values().next().unwrap().name(), "a");
    }

    #[test]
    fn test_resolve_bloom_index_cols_defaults() {
        let regular = table_info_with_db("default");
        assert!(matches!(
            FuseTable::resolve_bloom_index_cols(&regular),
            BloomIndexColumns::All
        ));

        // TRANSIENT tables without explicit `bloom_index_columns` keep BloomIndexColumns::All.
        let mut transient = table_info_with_db("default");
        transient
            .meta
            .options
            .insert("TRANSIENT".to_owned(), "T".to_owned());
        assert!(matches!(
            FuseTable::resolve_bloom_index_cols(&transient),
            BloomIndexColumns::All
        ));

        let mut transient_explicit = transient.clone();
        transient_explicit
            .meta
            .options
            .insert(OPT_KEY_BLOOM_INDEX_COLUMNS.to_owned(), "a,b".to_owned());
        match FuseTable::resolve_bloom_index_cols(&transient_explicit) {
            BloomIndexColumns::Specify(cols) => assert_eq!(cols, vec!["a", "b"]),
            _ => panic!("expected explicit BloomIndexColumns::Specify for TRANSIENT table"),
        }

        // TEMP tables (including materialized CTEs) default to BloomIndexColumns::None.
        let temp = temp_table_info();
        assert!(matches!(
            FuseTable::resolve_bloom_index_cols(&temp),
            BloomIndexColumns::None
        ));

        let mut temp_explicit = temp_table_info();
        temp_explicit
            .meta
            .options
            .insert(OPT_KEY_BLOOM_INDEX_COLUMNS.to_owned(), "id".to_owned());
        match FuseTable::resolve_bloom_index_cols(&temp_explicit) {
            BloomIndexColumns::Specify(cols) => assert_eq!(cols, vec!["id"]),
            _ => panic!("expected explicit BloomIndexColumns::Specify for TEMP table"),
        }
    }
}
