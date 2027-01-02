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
use std::collections::HashSet;
use std::str::FromStr;
use std::sync::Arc;

use chrono::DateTime;
use chrono::Utc;
use databend_common_ast::ast::Engine;
use databend_common_catalog::cache_policy::CachePolicy;
use databend_common_catalog::table::TableExt;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ComputedExpr;
use databend_common_meta_app::schema::OPT_KEY_CLONE_GROUP_ID;
use databend_common_meta_app::schema::TableIndexType;
use databend_common_meta_app::schema::UpsertTableOptionReq;
use databend_common_sql::plans::MaintenanceTarget;
use databend_common_sql::plans::SetOptionsPlan;
use databend_common_storages_factory::StorageTable;
use databend_common_storages_factory::Table;
use databend_common_storages_fuse::FUSE_OPT_KEY_AGGRESSIVE_RECLUSTER;
use databend_common_storages_fuse::FUSE_OPT_KEY_AUTO_COMPACTION_IMPERFECT_BLOCKS_THRESHOLD;
use databend_common_storages_fuse::FUSE_OPT_KEY_ENABLE_AUTO_ANALYZE;
use databend_common_storages_fuse::FUSE_OPT_KEY_ENABLE_AUTO_VACUUM;
use databend_common_storages_fuse::FUSE_OPT_KEY_ENABLE_SEGMENT_ZONE_MAP;
use databend_common_storages_fuse::FuseSegmentFormat;
use databend_common_storages_fuse::FuseTable;
use databend_common_storages_fuse::io::SegmentsIO;
use databend_common_storages_fuse::io::read::RowOrientedSegmentReader;
use databend_common_storages_fuse::operations::AnalyzeOptions;
use databend_common_storages_fuse::operations::count_unmaterialized_blocks;
use databend_common_storages_fuse::segment_format_from_location;
use databend_meta_client::types::MatchSeq;
use databend_storages_common_table_meta::meta::SegmentInfo;
use databend_storages_common_table_meta::meta::TableSnapshot;
use databend_storages_common_table_meta::meta::Versioned;
use databend_storages_common_table_meta::meta::column_oriented_segment::AbstractSegment;
use databend_storages_common_table_meta::meta::column_oriented_segment::ColumnOrientedSegmentBuilder;
use databend_storages_common_table_meta::meta::column_oriented_segment::SegmentBuilder;
use databend_storages_common_table_meta::meta::column_oriented_segment::VirtualBlockInput;
use databend_storages_common_table_meta::table::OPT_KEY_CHANGE_TRACKING;
use databend_storages_common_table_meta::table::OPT_KEY_CHANGE_TRACKING_BEGIN_VER;
use databend_storages_common_table_meta::table::OPT_KEY_CLUSTER_TYPE;
use databend_storages_common_table_meta::table::OPT_KEY_COMMENT;
use databend_storages_common_table_meta::table::OPT_KEY_DATABASE_ID;
use databend_storages_common_table_meta::table::OPT_KEY_PARTITION_BY;
use databend_storages_common_table_meta::table::OPT_KEY_SEGMENT_FORMAT;
use databend_storages_common_table_meta::table::OPT_KEY_SNAPSHOT_LOCATION;
use databend_storages_common_table_meta::table::OPT_KEY_STORAGE_FORMAT;
use databend_storages_common_table_meta::table::OPT_KEY_TABLE_COMPRESSION;
use databend_storages_common_table_meta::table::OPT_KEY_TEMP_PREFIX;
use databend_storages_common_table_meta::table::OPT_KEY_WRITE_DISTRIBUTION_MODE;
use databend_storages_common_table_meta::table::TableCompression;
use databend_storages_common_table_meta::table::WriteDistributionMode;
use databend_storages_common_table_meta::table::is_reserved_opt_key;
use log::error;

use crate::interpreters::Interpreter;
use crate::interpreters::common::check_table_options_target;
use crate::interpreters::common::table_option_validation::is_valid_analyze_count_min_sketch_error_rate;
use crate::interpreters::common::table_option_validation::is_valid_analyze_frequency_columns;
use crate::interpreters::common::table_option_validation::is_valid_analyze_histogram_algorithm;
use crate::interpreters::common::table_option_validation::is_valid_analyze_histogram_kll_relative_error;
use crate::interpreters::common::table_option_validation::is_valid_analyze_top_n_size;
use crate::interpreters::common::table_option_validation::is_valid_approx_distinct_columns;
use crate::interpreters::common::table_option_validation::is_valid_block_per_segment;
use crate::interpreters::common::table_option_validation::is_valid_bloom_index_columns;
use crate::interpreters::common::table_option_validation::is_valid_bloom_index_type;
use crate::interpreters::common::table_option_validation::is_valid_create_opt;
use crate::interpreters::common::table_option_validation::is_valid_data_page_bytes;
use crate::interpreters::common::table_option_validation::is_valid_data_page_rows;
use crate::interpreters::common::table_option_validation::is_valid_data_retention_period;
use crate::interpreters::common::table_option_validation::is_valid_fuse_parquet_dictionary_opt;
use crate::interpreters::common::table_option_validation::is_valid_fuse_partial_update_opt;
use crate::interpreters::common::table_option_validation::is_valid_fuse_virtual_column_opt;
use crate::interpreters::common::table_option_validation::is_valid_option_of_type;
use crate::interpreters::common::table_option_validation::is_valid_recluster_depth;
use crate::interpreters::common::table_option_validation::is_valid_row_per_block;
use crate::interpreters::common::table_option_validation::is_valid_s3_storage_class;
use crate::interpreters::common::table_option_validation::is_valid_string_dictionary_page_size;
use crate::interpreters::common::table_option_validation::is_valid_vector_block_size;
use crate::interpreters::common::table_option_validation::is_valid_virtual_column_layout_options;
use crate::interpreters::hook::analyze_hook::execute_analyze;
use crate::interpreters::interpreter_table_add_column::update_table_meta;
use crate::pipelines::PipelineBuildResult;
use crate::sessions::QueryContext;
use crate::sessions::TableContextSettings;
use crate::sessions::TableContextTableAccess;
use crate::sessions::TableContextTableManagement;

pub struct SetOptionsInterpreter {
    ctx: Arc<QueryContext>,
    plan: SetOptionsPlan,
}

impl SetOptionsInterpreter {
    pub fn try_create(ctx: Arc<QueryContext>, plan: SetOptionsPlan) -> Result<Self> {
        Ok(SetOptionsInterpreter { ctx, plan })
    }
}

#[async_trait::async_trait]
impl Interpreter for SetOptionsInterpreter {
    fn name(&self) -> &str {
        "SetOptionsInterpreter"
    }

    fn is_ddl(&self) -> bool {
        true
    }

    #[async_backtrace::framed]
    fn execute2(&self) -> futures::future::BoxFuture<'_, Result<PipelineBuildResult>> {
        Box::pin(async move {
            let catalog = self.ctx.get_catalog(self.plan.catalog.as_str()).await?;
            let database = self.plan.database.as_str();
            let table_name = self.plan.table.as_str();
            let table = catalog
                .get_table(&self.ctx.get_tenant(), database, table_name)
                .await?;
            match StorageTable::from_table(table.as_ref()) {
                StorageTable::Iceberg(iceberg_table) => {
                    check_table_options_target(
                        table.as_ref(),
                        &self.plan.target,
                        self.plan.set_options.keys(),
                    )?;
                    iceberg_table
                        .set_table_properties(&self.plan.set_options)
                        .await?;
                    return Ok(PipelineBuildResult::create());
                }
                StorageTable::Paimon(_) => {
                    return Err(ErrorCode::TableEngineNotSupported(format!(
                        "{}.{} engine is {} that doesn't support SET OPTIONS",
                        database,
                        table_name,
                        table.engine()
                    )));
                }
                StorageTable::Other(_) if catalog.is_external() => {
                    return Err(ErrorCode::TableEngineNotSupported(format!(
                        "{}.{} engine is {} that doesn't support SET OPTIONS",
                        database,
                        table_name,
                        table.engine()
                    )));
                }
                StorageTable::Fuse(_) | StorageTable::Other(_) => {}
            }

            // valid_options_check and do request to meta_srv
            let mut options_map = HashMap::new();
            // check block_per_segment
            is_valid_block_per_segment(&self.plan.set_options)?;
            // check row_per_block
            is_valid_row_per_block(&self.plan.set_options)?;
            is_valid_recluster_depth(&self.plan.set_options)?;
            is_valid_vector_block_size(&self.plan.set_options)?;
            // check data_retention_period
            is_valid_data_retention_period(&self.plan.set_options)?;
            // check enable_parquet_encoding
            is_valid_fuse_parquet_dictionary_opt(&self.plan.set_options)?;
            is_valid_fuse_partial_update_opt(&self.plan.set_options)?;
            is_valid_data_page_rows(&self.plan.set_options)?;
            is_valid_data_page_bytes(&self.plan.set_options)?;
            is_valid_string_dictionary_page_size(&self.plan.set_options)?;
            is_valid_analyze_histogram_algorithm(&self.plan.set_options)?;
            is_valid_analyze_histogram_kll_relative_error(&self.plan.set_options)?;
            is_valid_analyze_top_n_size(&self.plan.set_options)?;
            is_valid_analyze_count_min_sketch_error_rate(&self.plan.set_options)?;
            if let Some(compression) = self.plan.set_options.get(OPT_KEY_TABLE_COMPRESSION) {
                let _: TableCompression = compression.as_str().try_into()?;
            }

            // check storage_format
            let error_str = "invalid opt for fuse table in alter table statement";
            if self.plan.set_options.contains_key(OPT_KEY_STORAGE_FORMAT) {
                error!("{}", error_str);
                return Err(ErrorCode::TableOptionInvalid(format!(
                    "can't change {} for alter table statement",
                    OPT_KEY_STORAGE_FORMAT
                )));
            }

            if self.plan.set_options.contains_key(OPT_KEY_DATABASE_ID) {
                error!("{}", error_str);
                return Err(ErrorCode::TableOptionInvalid(format!(
                    "can't change {} for alter table statement",
                    OPT_KEY_DATABASE_ID
                )));
            }
            if self.plan.set_options.contains_key(OPT_KEY_TEMP_PREFIX) {
                error!("{}", error_str);
                return Err(ErrorCode::TableOptionInvalid(format!(
                    "can't change {} for alter table statement",
                    OPT_KEY_TEMP_PREFIX
                )));
            }
            if self.plan.set_options.contains_key(OPT_KEY_CLUSTER_TYPE) {
                error!("{}", error_str);
                return Err(ErrorCode::TableOptionInvalid(format!(
                    "can't change {} for alter table statement",
                    OPT_KEY_CLUSTER_TYPE
                )));
            }
            if self.plan.set_options.contains_key(OPT_KEY_PARTITION_BY) {
                error!("{}", error_str);
                return Err(ErrorCode::TableOptionInvalid(format!(
                    "can't change {} for alter table statement",
                    OPT_KEY_PARTITION_BY
                )));
            }

            for key in self.plan.set_options.keys() {
                if is_reserved_opt_key(key) {
                    return Err(ErrorCode::TableOptionInvalid(format!(
                        "table option '{}' is reserved and cannot be modified",
                        key
                    )));
                }
            }

            // Same as settings of FUSE_OPT_KEY_ENABLE_AUTO_VACUUM, expect value type is unsigned integer
            is_valid_option_of_type::<u32>(
                &self.plan.set_options,
                FUSE_OPT_KEY_ENABLE_AUTO_VACUUM,
            )?;
            is_valid_option_of_type::<u32>(
                &self.plan.set_options,
                FUSE_OPT_KEY_AGGRESSIVE_RECLUSTER,
            )?;
            is_valid_option_of_type::<u32>(
                &self.plan.set_options,
                FUSE_OPT_KEY_ENABLE_SEGMENT_ZONE_MAP,
            )?;
            is_valid_option_of_type::<u64>(
                &self.plan.set_options,
                FUSE_OPT_KEY_AUTO_COMPACTION_IMPERFECT_BLOCKS_THRESHOLD,
            )?;

            check_table_options_target(
                table.as_ref(),
                &self.plan.target,
                self.plan.set_options.keys(),
            )?;
            is_valid_s3_storage_class(
                &self.plan.set_options,
                table.get_table_info().meta.storage_params.as_ref(),
                table.is_temp(),
            )?;

            if let Some(mode) = self.plan.set_options.get(OPT_KEY_WRITE_DISTRIBUTION_MODE) {
                let mode = mode.parse::<WriteDistributionMode>()?;
                if mode == WriteDistributionMode::Hash
                    && !table.options().contains_key(OPT_KEY_PARTITION_BY)
                {
                    return Err(ErrorCode::TableOptionInvalid(format!(
                        "{OPT_KEY_WRITE_DISTRIBUTION_MODE}='hash' requires PARTITION BY"
                    )));
                }
            }

            let engine = Engine::from(table.engine());
            for table_option in self.plan.set_options.iter() {
                let key = table_option.0.to_lowercase();
                if matches!(
                    &self.plan.target,
                    MaintenanceTarget::MaterializedView { .. }
                ) && key == OPT_KEY_COMMENT
                {
                    return Err(ErrorCode::TableOptionInvalid(format!(
                        "table option {key} is invalid for alter materialized view statement; use COMMENT = ... instead",
                    )));
                }
                if !is_valid_create_opt(&key, &engine) {
                    error!("{}", error_str);
                    return Err(ErrorCode::TableOptionInvalid(format!(
                        "table option {key} is invalid for alter table statement",
                    )));
                }
                options_map.insert(key, Some(table_option.1.clone()));
            }

            // check enable_virtual_column
            is_valid_fuse_virtual_column_opt(&self.plan.set_options)?;
            is_valid_virtual_column_layout_options(&self.plan.set_options)?;

            let table = analyze_table(self.ctx.clone(), table, &self.plan.set_options).await?;

            let table_version = table.get_table_info().ident.seq;
            if let Some(value) = self.plan.set_options.get(OPT_KEY_CHANGE_TRACKING) {
                let change_tracking = value.to_lowercase().parse::<bool>()?;
                if table.change_tracking_enabled() != change_tracking {
                    let begin_version = if change_tracking {
                        Some(table_version.to_string())
                    } else {
                        None
                    };
                    options_map
                        .insert(OPT_KEY_CHANGE_TRACKING_BEGIN_VER.to_string(), begin_version);
                }
            }

            // check bloom_index_columns.
            is_valid_bloom_index_columns(&self.plan.set_options, table.schema())?;
            is_valid_bloom_index_type(&self.plan.set_options)?;
            is_valid_approx_distinct_columns(&self.plan.set_options, table.schema())?;
            is_valid_analyze_frequency_columns(&self.plan.set_options, table.schema())?;

            // Only a clone-group member needs the LVT-guarded publication path: it is the only
            // case where `build_table_lvt_check()` yields a fence. Other tables keep
            // `upsert_table_option()`, which publishes immediately even inside an explicit
            // transaction, whereas `update_table_meta()` would be buffered until COMMIT.
            let mut fenced_gc_safe_time = None;
            if let Some((new_snapshot_location, gc_safe_time)) =
                set_segment_format(self.ctx.clone(), table.clone(), &self.plan.set_options).await?
            {
                options_map.insert(
                    OPT_KEY_SNAPSHOT_LOCATION.to_string(),
                    Some(new_snapshot_location),
                );
                if table
                    .get_table_info()
                    .meta
                    .options
                    .contains_key(OPT_KEY_CLONE_GROUP_ID)
                {
                    fenced_gc_safe_time = Some(gc_safe_time);
                }
            }
            if let Some(gc_safe_time) = fenced_gc_safe_time {
                let fuse_table = FuseTable::try_from_table(table.as_ref())?;
                let mut new_table_meta = table.get_table_info().meta.clone();
                for (key, value) in options_map {
                    match value {
                        Some(value) => {
                            new_table_meta.options.insert(key, value);
                        }
                        None => {
                            new_table_meta.options.remove(&key);
                        }
                    }
                }
                new_table_meta.updated_on = Utc::now();
                update_table_meta(
                    fuse_table,
                    &new_table_meta,
                    catalog,
                    self.ctx.get_tenant(),
                    Some(gc_safe_time),
                )
                .await?;
            } else {
                let req = UpsertTableOptionReq {
                    table_id: table.get_id(),
                    seq: MatchSeq::Exact(table_version),
                    options: options_map,
                };

                catalog
                    .upsert_table_option(&self.ctx.get_tenant(), database, req)
                    .await?;
            }
            Ok(PipelineBuildResult::create())
        })
    }
}

async fn set_segment_format(
    ctx: Arc<QueryContext>,
    table: Arc<dyn Table>,
    options: &BTreeMap<String, String>,
) -> Result<Option<(String, DateTime<Utc>)>> {
    let Some(value) = options.get(OPT_KEY_SEGMENT_FORMAT) else {
        return Ok(None);
    };
    let segment_format = FuseSegmentFormat::from_str(value)?;
    if matches!(segment_format, FuseSegmentFormat::Column)
        && table
            .get_table_info()
            .meta
            .indexes
            .values()
            .any(|idx| idx.index_type == TableIndexType::Secondary)
    {
        return Err(ErrorCode::AlterTableError(
            "Cannot set segment_format to 'column_oriented' on a table with SECONDARY indexes; drop the SECONDARY indexes first",
        ));
    }
    let Ok(fuse_table) = FuseTable::try_from_table(table.as_ref()) else {
        return Err(ErrorCode::Unimplemented(format!(
            "table {}, engine type {}, does not support {}",
            table.name(),
            table.get_table_info().engine(),
            OPT_KEY_SEGMENT_FORMAT,
        )));
    };

    let Some(table_snapshot) = fuse_table.read_table_snapshot().await? else {
        return Ok(None);
    };
    let segment_locations = &table_snapshot.segments;
    if segment_locations.is_empty() {
        return Ok(None);
    }
    let segment_format_now = segment_format_from_location(segment_locations[0].0.as_str());
    if segment_format_now == segment_format {
        return Ok(None);
    }
    if matches!(segment_format, FuseSegmentFormat::Column) {
        for f in table
            .schema()
            .fields()
            .iter()
            .filter(|f| matches!(f.computed_expr(), Some(ComputedExpr::Stored(_))))
        {
            let missing =
                count_unmaterialized_blocks(ctx.clone(), fuse_table, &table_snapshot, f).await?;
            if missing > 0 {
                return Err(ErrorCode::AlterTableError(format!(
                    "Cannot convert table to column-oriented segments while STORED column '{}' has {missing} unmaterialized block(s); run `OPTIMIZE TABLE ... COMPACT` or `ALTER TABLE ... RECLUSTER` first",
                    f.name()
                )));
            }
        }
    }
    let chunk_size = ctx.get_settings().get_max_threads()? as usize * 4;
    let mut new_segment_locations = Vec::with_capacity(segment_locations.len());
    let block_per_segment = fuse_table.get_block_thresholds().block_per_segment;
    let table_meta_timestamps =
        ctx.get_table_meta_timestamps(table.as_ref(), Some(table_snapshot.clone()))?;
    for chunk in segment_locations.chunks(chunk_size) {
        let segments_io =
            SegmentsIO::create(ctx.clone(), fuse_table.get_operator(), fuse_table.schema());
        match segment_format {
            FuseSegmentFormat::Row => unimplemented!(),
            FuseSegmentFormat::Column => {
                let mut segment_builder =
                    ColumnOrientedSegmentBuilder::new(table.schema(), block_per_segment);
                let segment_schema = segment_builder.segment_schema();
                let mut projection = HashSet::new();
                for field in segment_schema.fields().iter() {
                    projection.insert(field.name.clone());
                }
                let segments = segments_io
                    .generic_read_segments::<RowOrientedSegmentReader>(
                        chunk,
                        CachePolicy::READ_ONLY,
                        &projection,
                    )
                    .await?;
                for segment in segments {
                    let segment = segment?;
                    let virtual_schema =
                        segment.summary.virtual_segment_schema.clone().map(Arc::new);
                    for block in segment.blocks {
                        if block.is_split() {
                            return Err(ErrorCode::Unimplemented(
                                "Cannot convert split column-group blocks to column-oriented segments; run `OPTIMIZE TABLE ... COMPACT` first",
                            ));
                        }
                        segment_builder.add_block(
                            block.as_ref().clone(),
                            VirtualBlockInput::Existing {
                                schema: virtual_schema.clone(),
                            },
                        )?;
                    }
                    let additional_stats_meta = segment.summary.additional_stats_meta;
                    let cluster_key_info = fuse_table.cluster_key_info();
                    let segment = segment_builder
                        .build(
                            fuse_table.get_block_thresholds(),
                            cluster_key_info.as_ref(),
                            additional_stats_meta,
                        )?
                        .serialize()?;
                    let location_gen = fuse_table.meta_location_generator();
                    let location =
                        location_gen.gen_segment_info_location(table_meta_timestamps, true);
                    fuse_table.get_operator().write(&location, segment).await?;
                    new_segment_locations.push((location, SegmentInfo::VERSION));
                }
            }
        }
    }
    let mut new_snapshot = TableSnapshot::try_new(
        Some(fuse_table.get_table_info().ident.seq),
        Some(table_snapshot.clone()),
        table.schema().as_ref().clone(),
        table_snapshot.summary.clone(),
        new_segment_locations,
        fuse_table.cluster_key_info(),
        table_snapshot.table_statistics_location(),
        table_meta_timestamps,
    )?;
    // Every segment was rewritten, so no row of the segment zone map is live.
    new_snapshot.segment_zone_map = None;
    let location = fuse_table
        .meta_location_generator()
        .gen_snapshot_location(&new_snapshot.snapshot_id, new_snapshot.format_version)?;

    let timestamp = new_snapshot
        .timestamp
        .ok_or_else(|| ErrorCode::Internal("segment-format snapshot has no GC-safety timestamp"))?;
    fuse_table
        .get_operator()
        .write(&location, new_snapshot.to_bytes()?)
        .await?;
    Ok(Some((location, timestamp)))
}

async fn analyze_table(
    ctx: Arc<QueryContext>,
    table: Arc<dyn Table>,
    options: &BTreeMap<String, String>,
) -> Result<Arc<dyn Table>> {
    let Some(value) = options.get(FUSE_OPT_KEY_ENABLE_AUTO_ANALYZE).cloned() else {
        return Ok(table);
    };

    let val = value.parse::<u32>().map_err(|e| {
        let msg = format!(
            "Failed to parse value [{value}] for table option 'enable_auto_analyze' as type u32: {e}",
        );
        ErrorCode::TableOptionInvalid(msg)
    })?;
    if val == 0 {
        return Ok(table);
    }

    let Ok(fuse_table) = FuseTable::try_from_table(table.as_ref()) else {
        return Err(ErrorCode::Unimplemented(format!(
            "table {}, engine type {}, does not support {}",
            table.name(),
            table.get_table_info().engine(),
            FUSE_OPT_KEY_ENABLE_AUTO_ANALYZE,
        )));
    };
    let mut effective_options = fuse_table.get_table_info().options().clone();
    effective_options.extend(options.clone());
    let analyze_options = AnalyzeOptions::from_table_options(&effective_options)?;
    execute_analyze(ctx.clone(), fuse_table, analyze_options).await?;
    let table = table.refresh(ctx.as_ref()).await?;
    Ok(table)
}
