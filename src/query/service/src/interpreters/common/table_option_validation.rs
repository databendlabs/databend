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

use std::any::type_name;
use std::collections::BTreeMap;
use std::collections::HashSet;
use std::str::FromStr;
use std::sync::LazyLock;

use chrono::Duration;
use databend_common_ast::ast::Engine;
use databend_common_exception::ErrorCode;
use databend_common_expression::TableSchemaRef;
use databend_common_meta_app::storage::S3StorageClass;
use databend_common_meta_app::storage::StorageParams;
use databend_common_settings::Settings;
use databend_common_sql::ApproxDistinctColumns;
use databend_common_sql::BloomIndexColumns;
use databend_common_storages_fuse::FUSE_OPT_KEY_AGGRESSIVE_RECLUSTER;
use databend_common_storages_fuse::FUSE_OPT_KEY_AUTO_COMPACTION_IMPERFECT_BLOCKS_THRESHOLD;
use databend_common_storages_fuse::FUSE_OPT_KEY_BLOCK_IN_MEM_SIZE_THRESHOLD;
use databend_common_storages_fuse::FUSE_OPT_KEY_BLOCK_PER_SEGMENT;
use databend_common_storages_fuse::FUSE_OPT_KEY_DATA_PAGE_BYTES;
use databend_common_storages_fuse::FUSE_OPT_KEY_DATA_PAGE_ROWS;
use databend_common_storages_fuse::FUSE_OPT_KEY_DATA_RETENTION_NUM_SNAPSHOTS_TO_KEEP;
use databend_common_storages_fuse::FUSE_OPT_KEY_DATA_RETENTION_PERIOD_IN_HOURS;
use databend_common_storages_fuse::FUSE_OPT_KEY_ENABLE_AUTO_ANALYZE;
use databend_common_storages_fuse::FUSE_OPT_KEY_ENABLE_AUTO_VACUUM;
use databend_common_storages_fuse::FUSE_OPT_KEY_ENABLE_PARQUET_DICTIONARY;
use databend_common_storages_fuse::FUSE_OPT_KEY_ENABLE_PARTIAL_UPDATE;
use databend_common_storages_fuse::FUSE_OPT_KEY_ENABLE_SEGMENT_ZONE_MAP;
use databend_common_storages_fuse::FUSE_OPT_KEY_ENABLE_VIRTUAL_COLUMN;
use databend_common_storages_fuse::FUSE_OPT_KEY_FILE_SIZE;
use databend_common_storages_fuse::FUSE_OPT_KEY_INDEX_GRANULARITY;
use databend_common_storages_fuse::FUSE_OPT_KEY_RECLUSTER_DEPTH;
use databend_common_storages_fuse::FUSE_OPT_KEY_ROW_AVG_DEPTH_THRESHOLD;
use databend_common_storages_fuse::FUSE_OPT_KEY_ROW_PER_BLOCK;
use databend_common_storages_fuse::FUSE_OPT_KEY_ROW_PER_PAGE;
use databend_common_storages_fuse::FUSE_OPT_KEY_STRING_DICTIONARY_PAGE_SIZE;
use databend_common_storages_fuse::FUSE_OPT_KEY_VECTOR_BLOCK_SIZE;
use databend_common_storages_fuse::FUSE_OPT_KEY_VIRTUAL_COLUMN_MAX_DIRECT_COLUMNS;
use databend_common_storages_fuse::FUSE_OPT_KEY_VIRTUAL_COLUMN_MAX_PATH_STATISTICS;
use databend_common_storages_fuse::MAX_RECLUSTER_DEPTH;
use databend_common_storages_fuse::MAX_VIRTUAL_COLUMN_DIRECT_COLUMNS;
use databend_common_storages_fuse::MAX_VIRTUAL_COLUMN_PATH_STATISTICS;
use databend_common_storages_fuse::MIN_RECLUSTER_DEPTH;
use databend_storages_common_index::BloomIndex;
use databend_storages_common_index::RangeIndex;
use databend_storages_common_table_meta::table::OPT_KEY_ANALYZE_COUNT_MIN_SKETCH_ERROR_RATE;
use databend_storages_common_table_meta::table::OPT_KEY_ANALYZE_FREQUENCY_COLUMNS;
use databend_storages_common_table_meta::table::OPT_KEY_ANALYZE_HISTOGRAM_ALGORITHM;
use databend_storages_common_table_meta::table::OPT_KEY_ANALYZE_HISTOGRAM_KLL_RELATIVE_ERROR;
use databend_storages_common_table_meta::table::OPT_KEY_ANALYZE_TOP_N_SIZE;
use databend_storages_common_table_meta::table::OPT_KEY_APPROX_DISTINCT_COLUMNS;
use databend_storages_common_table_meta::table::OPT_KEY_AS_QUERY;
use databend_storages_common_table_meta::table::OPT_KEY_BLOOM_INDEX_COLUMNS;
use databend_storages_common_table_meta::table::OPT_KEY_BLOOM_INDEX_TYPE;
use databend_storages_common_table_meta::table::OPT_KEY_CHANGE_TRACKING;
use databend_storages_common_table_meta::table::OPT_KEY_CLUSTER_TYPE;
use databend_storages_common_table_meta::table::OPT_KEY_COMMENT;
use databend_storages_common_table_meta::table::OPT_KEY_CONNECTION_NAME;
use databend_storages_common_table_meta::table::OPT_KEY_DATABASE_ID;
use databend_storages_common_table_meta::table::OPT_KEY_ENABLE_COPY_DEDUP_FULL_PATH;
use databend_storages_common_table_meta::table::OPT_KEY_ENABLE_SCHEMA_EVOLUTION;
use databend_storages_common_table_meta::table::OPT_KEY_ENGINE;
use databend_storages_common_table_meta::table::OPT_KEY_LOCATION;
use databend_storages_common_table_meta::table::OPT_KEY_MATERIALIZED_CTE;
use databend_storages_common_table_meta::table::OPT_KEY_MATERIALIZED_VIEW_SOURCE_COLUMNS;
use databend_storages_common_table_meta::table::OPT_KEY_MATERIALIZED_VIEW_SOURCE_DATABASE_NAME;
use databend_storages_common_table_meta::table::OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_ID;
use databend_storages_common_table_meta::table::OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_NAME;
use databend_storages_common_table_meta::table::OPT_KEY_QUERY_CATALOG;
use databend_storages_common_table_meta::table::OPT_KEY_QUERY_DATABASE;
use databend_storages_common_table_meta::table::OPT_KEY_RANDOM_MAX_ARRAY_LEN;
use databend_storages_common_table_meta::table::OPT_KEY_RANDOM_MAX_STRING_LEN;
use databend_storages_common_table_meta::table::OPT_KEY_RANDOM_MIN_STRING_LEN;
use databend_storages_common_table_meta::table::OPT_KEY_RANDOM_SEED;
use databend_storages_common_table_meta::table::OPT_KEY_RECURSIVE_CTE;
use databend_storages_common_table_meta::table::OPT_KEY_S3_STORAGE_CLASS;
use databend_storages_common_table_meta::table::OPT_KEY_SEGMENT_FORMAT;
use databend_storages_common_table_meta::table::OPT_KEY_SOURCE_TABLE_IDS;
use databend_storages_common_table_meta::table::OPT_KEY_STORAGE_FORMAT;
use databend_storages_common_table_meta::table::OPT_KEY_TABLE_COMPRESSION;
use databend_storages_common_table_meta::table::OPT_KEY_TEMP_PREFIX;
use databend_storages_common_table_meta::table::OPT_KEY_WRITE_DISTRIBUTION_MODE;
pub use databend_storages_common_table_meta::table::analyze_count_min_sketch_error_rate_from_options;
pub use databend_storages_common_table_meta::table::analyze_top_n_size_from_options;
use log::error;

/// Table option keys that can occur in 'create table statement'.
pub static CREATE_FUSE_OPTIONS: LazyLock<HashSet<&'static str>> = LazyLock::new(|| {
    let mut r = HashSet::new();
    r.insert(FUSE_OPT_KEY_ROW_PER_PAGE);
    r.insert(FUSE_OPT_KEY_BLOCK_PER_SEGMENT);
    r.insert(FUSE_OPT_KEY_ROW_PER_BLOCK);
    r.insert(FUSE_OPT_KEY_BLOCK_IN_MEM_SIZE_THRESHOLD);
    r.insert(FUSE_OPT_KEY_FILE_SIZE);
    r.insert(FUSE_OPT_KEY_RECLUSTER_DEPTH);
    r.insert(FUSE_OPT_KEY_VECTOR_BLOCK_SIZE);
    r.insert(FUSE_OPT_KEY_AGGRESSIVE_RECLUSTER);
    r.insert(FUSE_OPT_KEY_DATA_RETENTION_PERIOD_IN_HOURS);
    r.insert(FUSE_OPT_KEY_DATA_RETENTION_NUM_SNAPSHOTS_TO_KEEP);
    r.insert(FUSE_OPT_KEY_ENABLE_AUTO_VACUUM);
    r.insert(FUSE_OPT_KEY_ENABLE_AUTO_ANALYZE);
    r.insert(FUSE_OPT_KEY_ENABLE_SEGMENT_ZONE_MAP);
    r.insert(FUSE_OPT_KEY_ENABLE_PARTIAL_UPDATE);
    r.insert(FUSE_OPT_KEY_ENABLE_VIRTUAL_COLUMN);
    r.insert(FUSE_OPT_KEY_VIRTUAL_COLUMN_MAX_DIRECT_COLUMNS);
    r.insert(FUSE_OPT_KEY_VIRTUAL_COLUMN_MAX_PATH_STATISTICS);
    r.insert(FUSE_OPT_KEY_AUTO_COMPACTION_IMPERFECT_BLOCKS_THRESHOLD);

    r.insert(OPT_KEY_BLOOM_INDEX_COLUMNS);
    r.insert(OPT_KEY_BLOOM_INDEX_TYPE);
    r.insert(OPT_KEY_APPROX_DISTINCT_COLUMNS);
    r.insert(OPT_KEY_TABLE_COMPRESSION);
    r.insert(OPT_KEY_S3_STORAGE_CLASS);
    r.insert(OPT_KEY_STORAGE_FORMAT);
    r.insert(OPT_KEY_DATABASE_ID);
    r.insert(OPT_KEY_COMMENT);
    r.insert(OPT_KEY_CHANGE_TRACKING);
    r.insert(OPT_KEY_WRITE_DISTRIBUTION_MODE);
    // Added by the binder for CLUSTER BY LINEAR/HILBERT. User-specified
    // reserved options are rejected before the CreateTablePlan is built.
    r.insert(OPT_KEY_CLUSTER_TYPE);

    r.insert(OPT_KEY_ENGINE);

    r.insert(OPT_KEY_CONNECTION_NAME);

    r.insert("transient");
    r.insert(OPT_KEY_TEMP_PREFIX);
    r.insert(OPT_KEY_MATERIALIZED_CTE);
    r.insert(OPT_KEY_SEGMENT_FORMAT);
    r.insert(OPT_KEY_ENABLE_COPY_DEDUP_FULL_PATH);
    r.insert(OPT_KEY_ENABLE_SCHEMA_EVOLUTION);
    r.insert(FUSE_OPT_KEY_ENABLE_PARQUET_DICTIONARY);
    r.insert(FUSE_OPT_KEY_DATA_PAGE_ROWS);
    r.insert(FUSE_OPT_KEY_DATA_PAGE_BYTES);
    r.insert(FUSE_OPT_KEY_INDEX_GRANULARITY);
    r.insert(FUSE_OPT_KEY_STRING_DICTIONARY_PAGE_SIZE);
    r.insert(OPT_KEY_ANALYZE_HISTOGRAM_ALGORITHM);
    r.insert(OPT_KEY_ANALYZE_HISTOGRAM_KLL_RELATIVE_ERROR);
    r.insert(OPT_KEY_ANALYZE_FREQUENCY_COLUMNS);
    r.insert(OPT_KEY_ANALYZE_TOP_N_SIZE);
    r.insert(OPT_KEY_ANALYZE_COUNT_MIN_SKETCH_ERROR_RATE);
    r
});

/// Table option keys that can occur in 'create materialized view statement'.
pub static CREATE_MATERIALIZED_VIEW_OPTIONS: LazyLock<HashSet<&'static str>> =
    LazyLock::new(|| {
        let mut r = HashSet::new();
        r.insert(FUSE_OPT_KEY_ROW_PER_PAGE);
        r.insert(FUSE_OPT_KEY_BLOCK_PER_SEGMENT);
        r.insert(FUSE_OPT_KEY_ROW_PER_BLOCK);
        r.insert(FUSE_OPT_KEY_BLOCK_IN_MEM_SIZE_THRESHOLD);
        r.insert(FUSE_OPT_KEY_FILE_SIZE);
        r.insert(FUSE_OPT_KEY_RECLUSTER_DEPTH);
        r.insert(FUSE_OPT_KEY_AGGRESSIVE_RECLUSTER);
        r.insert(FUSE_OPT_KEY_DATA_RETENTION_PERIOD_IN_HOURS);
        r.insert(FUSE_OPT_KEY_DATA_RETENTION_NUM_SNAPSHOTS_TO_KEEP);
        r.insert(FUSE_OPT_KEY_ENABLE_AUTO_VACUUM);
        r.insert(FUSE_OPT_KEY_ENABLE_AUTO_ANALYZE);
        r.insert(FUSE_OPT_KEY_ENABLE_SEGMENT_ZONE_MAP);
        r.insert(FUSE_OPT_KEY_ENABLE_VIRTUAL_COLUMN);
        r.insert(FUSE_OPT_KEY_AUTO_COMPACTION_IMPERFECT_BLOCKS_THRESHOLD);
        r.insert(OPT_KEY_BLOOM_INDEX_COLUMNS);
        r.insert(OPT_KEY_BLOOM_INDEX_TYPE);
        r.insert(OPT_KEY_APPROX_DISTINCT_COLUMNS);
        r.insert(OPT_KEY_TABLE_COMPRESSION);
        r.insert(OPT_KEY_S3_STORAGE_CLASS);
        r.insert(OPT_KEY_STORAGE_FORMAT);
        r.insert(OPT_KEY_WRITE_DISTRIBUTION_MODE);
        r.insert(OPT_KEY_SEGMENT_FORMAT);
        r.insert(FUSE_OPT_KEY_ENABLE_PARQUET_DICTIONARY);
        r.insert(FUSE_OPT_KEY_DATA_PAGE_ROWS);
        r.insert(FUSE_OPT_KEY_DATA_PAGE_BYTES);
        r.insert(FUSE_OPT_KEY_INDEX_GRANULARITY);
        r.insert(FUSE_OPT_KEY_STRING_DICTIONARY_PAGE_SIZE);
        r.insert(OPT_KEY_ANALYZE_HISTOGRAM_ALGORITHM);
        r.insert(OPT_KEY_ANALYZE_HISTOGRAM_KLL_RELATIVE_ERROR);
        r.insert(OPT_KEY_ANALYZE_FREQUENCY_COLUMNS);
        r.insert(OPT_KEY_ANALYZE_TOP_N_SIZE);
        r.insert(OPT_KEY_ANALYZE_COUNT_MIN_SKETCH_ERROR_RATE);

        // Added by the MV binder after user-specified reserved keys are rejected.
        r.insert(OPT_KEY_DATABASE_ID);
        r.insert(OPT_KEY_MATERIALIZED_VIEW_SOURCE_DATABASE_NAME);
        r.insert(OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_ID);
        r.insert(OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_NAME);
        r.insert(OPT_KEY_MATERIALIZED_VIEW_SOURCE_COLUMNS);
        r
    });

pub static CREATE_LAKE_OPTIONS: LazyLock<HashSet<&'static str>> = LazyLock::new(|| {
    let mut r = HashSet::new();
    r.insert(OPT_KEY_ENGINE);
    r.insert(OPT_KEY_LOCATION);
    r.insert(OPT_KEY_CONNECTION_NAME);
    r
});

pub static CREATE_RANDOM_OPTIONS: LazyLock<HashSet<&'static str>> = LazyLock::new(|| {
    let mut r = HashSet::new();
    r.insert(OPT_KEY_ENGINE);
    r.insert(OPT_KEY_RANDOM_SEED);
    r.insert(OPT_KEY_RANDOM_MIN_STRING_LEN);
    r.insert(OPT_KEY_RANDOM_MAX_STRING_LEN);
    r.insert(OPT_KEY_RANDOM_MAX_ARRAY_LEN);
    r
});

pub static CREATE_MEMORY_OPTIONS: LazyLock<HashSet<&'static str>> = LazyLock::new(|| {
    let mut r = HashSet::new();
    r.insert(OPT_KEY_ENGINE);
    r.insert(OPT_KEY_DATABASE_ID);
    r.insert(OPT_KEY_TEMP_PREFIX);
    r.insert(OPT_KEY_RECURSIVE_CTE);
    r.insert(OPT_KEY_MATERIALIZED_CTE);
    r
});

pub static UNSET_TABLE_OPTIONS_WHITE_LIST: LazyLock<HashSet<&'static str>> = LazyLock::new(|| {
    let mut r = HashSet::new();
    r.insert(FUSE_OPT_KEY_ROW_PER_PAGE);
    r.insert(FUSE_OPT_KEY_BLOCK_PER_SEGMENT);
    r.insert(FUSE_OPT_KEY_ROW_PER_BLOCK);
    r.insert(FUSE_OPT_KEY_BLOCK_IN_MEM_SIZE_THRESHOLD);
    r.insert(FUSE_OPT_KEY_FILE_SIZE);
    // Deprecated: no longer affects recluster, but old tables can still unset it.
    r.insert(FUSE_OPT_KEY_ROW_AVG_DEPTH_THRESHOLD);
    r.insert(FUSE_OPT_KEY_RECLUSTER_DEPTH);
    r.insert(FUSE_OPT_KEY_VECTOR_BLOCK_SIZE);
    r.insert(FUSE_OPT_KEY_AGGRESSIVE_RECLUSTER);
    r.insert(FUSE_OPT_KEY_FILE_SIZE);
    r.insert(FUSE_OPT_KEY_DATA_RETENTION_PERIOD_IN_HOURS);
    r.insert(FUSE_OPT_KEY_DATA_RETENTION_NUM_SNAPSHOTS_TO_KEEP);
    r.insert(FUSE_OPT_KEY_AUTO_COMPACTION_IMPERFECT_BLOCKS_THRESHOLD);
    r.insert(OPT_KEY_S3_STORAGE_CLASS);
    r.insert(FUSE_OPT_KEY_ENABLE_PARTIAL_UPDATE);
    r.insert(FUSE_OPT_KEY_ENABLE_VIRTUAL_COLUMN);
    r.insert(FUSE_OPT_KEY_VIRTUAL_COLUMN_MAX_DIRECT_COLUMNS);
    r.insert(FUSE_OPT_KEY_VIRTUAL_COLUMN_MAX_PATH_STATISTICS);
    r.insert(FUSE_OPT_KEY_ENABLE_SEGMENT_ZONE_MAP);
    r.insert(OPT_KEY_ENABLE_COPY_DEDUP_FULL_PATH);
    r.insert(FUSE_OPT_KEY_DATA_PAGE_ROWS);
    r.insert(FUSE_OPT_KEY_DATA_PAGE_BYTES);
    r.insert(FUSE_OPT_KEY_INDEX_GRANULARITY);
    r.insert(FUSE_OPT_KEY_STRING_DICTIONARY_PAGE_SIZE);
    r.insert(OPT_KEY_ANALYZE_HISTOGRAM_ALGORITHM);
    r.insert(OPT_KEY_ANALYZE_HISTOGRAM_KLL_RELATIVE_ERROR);
    r.insert(OPT_KEY_ANALYZE_FREQUENCY_COLUMNS);
    r.insert(OPT_KEY_ANALYZE_TOP_N_SIZE);
    r.insert(OPT_KEY_ANALYZE_COUNT_MIN_SKETCH_ERROR_RATE);
    r
});

pub fn is_valid_virtual_column_layout_options(
    options: &BTreeMap<String, String>,
) -> databend_common_exception::Result<()> {
    if let Some(value) = options.get(FUSE_OPT_KEY_VIRTUAL_COLUMN_MAX_DIRECT_COLUMNS) {
        let value = value.parse::<usize>()?;
        if value > MAX_VIRTUAL_COLUMN_DIRECT_COLUMNS {
            return Err(ErrorCode::TableOptionInvalid(format!(
                "{FUSE_OPT_KEY_VIRTUAL_COLUMN_MAX_DIRECT_COLUMNS} must be between 0 and {MAX_VIRTUAL_COLUMN_DIRECT_COLUMNS}",
            )));
        }
    }
    if let Some(value) = options.get(FUSE_OPT_KEY_VIRTUAL_COLUMN_MAX_PATH_STATISTICS) {
        let value = value.parse::<usize>()?;
        if value > MAX_VIRTUAL_COLUMN_PATH_STATISTICS {
            return Err(ErrorCode::TableOptionInvalid(format!(
                "{FUSE_OPT_KEY_VIRTUAL_COLUMN_MAX_PATH_STATISTICS} must be between 0 and {MAX_VIRTUAL_COLUMN_PATH_STATISTICS}",
            )));
        }
    }
    Ok(())
}

pub fn is_valid_create_opt<S: AsRef<str>>(opt_key: S, engine: &Engine) -> bool {
    let opt_key = opt_key.as_ref().to_lowercase();
    let opt_key = opt_key.as_str();
    match engine {
        Engine::Fuse => CREATE_FUSE_OPTIONS.contains(opt_key),
        Engine::Iceberg => CREATE_LAKE_OPTIONS.contains(&opt_key),
        Engine::Paimon => opt_key == OPT_KEY_ENGINE,
        Engine::Random => CREATE_RANDOM_OPTIONS.contains(&opt_key),
        Engine::Memory => CREATE_MEMORY_OPTIONS.contains(&opt_key),
        Engine::Null | Engine::View => opt_key == OPT_KEY_ENGINE,
        Engine::MaterializedView => CREATE_MATERIALIZED_VIEW_OPTIONS.contains(opt_key),
        Engine::DynamicTable => {
            CREATE_FUSE_OPTIONS.contains(opt_key)
                || opt_key == OPT_KEY_AS_QUERY
                || opt_key == OPT_KEY_SOURCE_TABLE_IDS
                || opt_key == OPT_KEY_QUERY_CATALOG
                || opt_key == OPT_KEY_QUERY_DATABASE
        }
    }
}

pub fn is_valid_block_per_segment(
    options: &BTreeMap<String, String>,
) -> databend_common_exception::Result<()> {
    // check block_per_segment is not over 1000.
    if let Some(value) = options.get(FUSE_OPT_KEY_BLOCK_PER_SEGMENT) {
        let blocks_per_segment = value.parse::<u64>()?;
        let error_str = "invalid block_per_segment option, can't be over 1000";
        if blocks_per_segment > 1000 {
            error!("{}", error_str);
            return Err(ErrorCode::TableOptionInvalid(error_str));
        }
    }

    Ok(())
}

pub fn is_valid_block_thresholds(
    options: &BTreeMap<String, String>,
) -> databend_common_exception::Result<()> {
    for option in [
        FUSE_OPT_KEY_ROW_PER_BLOCK,
        FUSE_OPT_KEY_BLOCK_IN_MEM_SIZE_THRESHOLD,
        FUSE_OPT_KEY_FILE_SIZE,
    ] {
        let Some(raw) = options.get(option) else {
            continue;
        };
        let value = raw.parse::<usize>().map_err(|error| {
            ErrorCode::TableOptionInvalid(format!("invalid {option} option {raw}: {error}"))
        })?;
        if value == 0 {
            return Err(ErrorCode::TableOptionInvalid(format!(
                "invalid {option} option, must be positive"
            )));
        }
        if option == FUSE_OPT_KEY_BLOCK_IN_MEM_SIZE_THRESHOLD && value > usize::MAX / 2 {
            return Err(ErrorCode::TableOptionInvalid(format!(
                "invalid {option} option, value is too large"
            )));
        }
    }
    Ok(())
}

/// `vector_block_size` is in bytes of all columns.
pub fn is_valid_vector_block_size(
    options: &BTreeMap<String, String>,
) -> databend_common_exception::Result<()> {
    if let Some(value) = options.get(FUSE_OPT_KEY_VECTOR_BLOCK_SIZE) {
        value.parse::<usize>().map_err(|e| {
            ErrorCode::TableOptionInvalid(format!(
                "Failed to parse value [{value}] for table option '{FUSE_OPT_KEY_VECTOR_BLOCK_SIZE}' as unsigned integer: {e}",
            ))
        })?;
    }
    Ok(())
}

pub fn is_valid_recluster_depth(
    options: &BTreeMap<String, String>,
) -> databend_common_exception::Result<()> {
    if let Some(value) = options.get(FUSE_OPT_KEY_RECLUSTER_DEPTH) {
        let depth = value.parse::<u64>().map_err(|e| {
            ErrorCode::TableOptionInvalid(format!(
                "Failed to parse value [{value}] for table option '{FUSE_OPT_KEY_RECLUSTER_DEPTH}' as unsigned integer: {e}",
            ))
        })?;

        if !(MIN_RECLUSTER_DEPTH..=MAX_RECLUSTER_DEPTH).contains(&depth) {
            return Err(ErrorCode::TableOptionInvalid(format!(
                "Invalid value of the table option [{FUSE_OPT_KEY_RECLUSTER_DEPTH}]: {depth}, it should be between {MIN_RECLUSTER_DEPTH} and {MAX_RECLUSTER_DEPTH}",
            )));
        }
    }

    Ok(())
}

pub fn is_valid_data_retention_period(
    options: &BTreeMap<String, String>,
) -> databend_common_exception::Result<()> {
    if let Some(value) = options.get(FUSE_OPT_KEY_DATA_RETENTION_PERIOD_IN_HOURS) {
        let new_duration_in_hours = value.parse::<u64>()?;

        let default_max_period_in_days = Settings::get_max_data_retention_period_in_days();
        let default_max_duration = Duration::days(default_max_period_in_days as i64);

        let new_duration = Duration::hours(new_duration_in_hours as i64);

        if new_duration > default_max_duration {
            return Err(ErrorCode::TableOptionInvalid(format!(
                "Invalid data_retention_period_in_hours {:?}, it should not be larger than {:?}",
                new_duration, default_max_duration
            )));
        }
    }

    if let Some(value) = options.get(FUSE_OPT_KEY_DATA_RETENTION_NUM_SNAPSHOTS_TO_KEEP) {
        let new_val = value.parse::<u64>()?;

        if new_val < 1 {
            return Err(ErrorCode::TableOptionInvalid(format!(
                "Invalid value of the table option [{FUSE_OPT_KEY_DATA_RETENTION_NUM_SNAPSHOTS_TO_KEEP}]: {:?}, it should be larger than 0",
                new_val
            )));
        }
    }
    Ok(())
}

pub fn is_valid_bloom_index_columns(
    options: &BTreeMap<String, String>,
    schema: TableSchemaRef,
) -> databend_common_exception::Result<()> {
    if let Some(value) = options.get(OPT_KEY_BLOOM_INDEX_COLUMNS) {
        BloomIndexColumns::verify_definition(value, schema, BloomIndex::supported_type)?;
    }
    Ok(())
}

pub fn is_valid_bloom_index_type(
    options: &BTreeMap<String, String>,
) -> databend_common_exception::Result<()> {
    if let Some(value) = options.get(OPT_KEY_BLOOM_INDEX_TYPE) {
        value.parse::<databend_storages_common_index::BloomIndexType>()?;
    }
    Ok(())
}

pub fn is_valid_approx_distinct_columns(
    options: &BTreeMap<String, String>,
    schema: TableSchemaRef,
) -> databend_common_exception::Result<()> {
    if let Some(value) = options.get(OPT_KEY_APPROX_DISTINCT_COLUMNS) {
        ApproxDistinctColumns::verify_definition(value, schema, RangeIndex::supported_table_type)?;
    }
    Ok(())
}

pub fn is_valid_analyze_frequency_columns(
    options: &BTreeMap<String, String>,
    schema: TableSchemaRef,
) -> databend_common_exception::Result<()> {
    if let Some(value) = options.get(OPT_KEY_ANALYZE_FREQUENCY_COLUMNS) {
        ApproxDistinctColumns::verify_definition(value, schema, RangeIndex::supported_table_type)?;
    }
    Ok(())
}

pub fn is_valid_analyze_histogram_algorithm(
    options: &BTreeMap<String, String>,
) -> databend_common_exception::Result<()> {
    if let Some(value) = options.get(OPT_KEY_ANALYZE_HISTOGRAM_ALGORITHM) {
        match value.to_lowercase().as_str() {
            "window" | "kll_fast" | "kll_full" => {}
            _ => {
                return Err(ErrorCode::TableOptionInvalid(format!(
                    "{OPT_KEY_ANALYZE_HISTOGRAM_ALGORITHM} must be one of 'window', 'kll_fast', or 'kll_full', got: {value}"
                )));
            }
        }
    }
    Ok(())
}

pub fn is_valid_analyze_histogram_kll_relative_error(
    options: &BTreeMap<String, String>,
) -> databend_common_exception::Result<()> {
    if let Some(value) = options.get(OPT_KEY_ANALYZE_HISTOGRAM_KLL_RELATIVE_ERROR) {
        let relative_error = value.parse::<f64>().map_err(|_| {
            ErrorCode::TableOptionInvalid(format!(
                "{OPT_KEY_ANALYZE_HISTOGRAM_KLL_RELATIVE_ERROR} must be a floating-point number, got: {value}"
            ))
        })?;
        if relative_error <= 0.0 || !relative_error.is_finite() {
            return Err(ErrorCode::TableOptionInvalid(format!(
                "{OPT_KEY_ANALYZE_HISTOGRAM_KLL_RELATIVE_ERROR} must be finite and greater than zero, got: {relative_error}"
            )));
        }
    }
    Ok(())
}

pub fn is_valid_analyze_top_n_size(
    options: &BTreeMap<String, String>,
) -> databend_common_exception::Result<()> {
    analyze_top_n_size_from_options(options).map(|_| ())
}

pub fn is_valid_analyze_count_min_sketch_error_rate(
    options: &BTreeMap<String, String>,
) -> databend_common_exception::Result<()> {
    analyze_count_min_sketch_error_rate_from_options(options).map(|_| ())
}

pub fn is_valid_change_tracking(
    options: &BTreeMap<String, String>,
) -> databend_common_exception::Result<()> {
    is_valid_option_of_type::<bool>(options, OPT_KEY_CHANGE_TRACKING)
}

pub fn is_valid_random_seed(
    options: &BTreeMap<String, String>,
) -> databend_common_exception::Result<()> {
    is_valid_option_of_type::<u64>(options, OPT_KEY_RANDOM_SEED)
}

/// User-selected storage classes apply only to persistent external tables.
pub fn is_valid_s3_storage_class(
    options: &BTreeMap<String, String>,
    storage_params: Option<&StorageParams>,
    is_temporary: bool,
) -> databend_common_exception::Result<()> {
    if options.contains_key(OPT_KEY_S3_STORAGE_CLASS) {
        if is_temporary {
            return Err(ErrorCode::TableOptionInvalid(format!(
                "{OPT_KEY_S3_STORAGE_CLASS} is not supported for temporary tables"
            )));
        }
        if storage_params.is_none() {
            return Err(ErrorCode::TableOptionInvalid(format!(
                "{OPT_KEY_S3_STORAGE_CLASS} is only supported for tables with an external location"
            )));
        }
    }
    is_valid_option_of_type::<S3StorageClass>(options, OPT_KEY_S3_STORAGE_CLASS)
}

pub fn is_valid_option_of_type<T: FromStr>(
    options: &BTreeMap<String, String>,
    option_name: &str,
) -> databend_common_exception::Result<()>
where
    <T as FromStr>::Err: std::fmt::Display,
{
    if let Some(value) = options.get(option_name) {
        value.parse::<T>().map_err(|e| {
            let msg = format!(
                "Failed to parse value [{value}] for table option '{option_name}' as type {}: {e}",
                type_name::<T>(),
            );
            ErrorCode::TableOptionInvalid(msg)
        })?;
    }
    Ok(())
}

pub fn is_valid_fuse_parquet_dictionary_opt(
    options: &BTreeMap<String, String>,
) -> databend_common_exception::Result<()> {
    is_valid_bool_opt(FUSE_OPT_KEY_ENABLE_PARQUET_DICTIONARY, options)
}

pub fn is_valid_fuse_partial_update_opt(
    options: &BTreeMap<String, String>,
) -> databend_common_exception::Result<()> {
    is_valid_bool_opt(FUSE_OPT_KEY_ENABLE_PARTIAL_UPDATE, options)
}

pub fn is_valid_fuse_virtual_column_opt(
    options: &BTreeMap<String, String>,
) -> databend_common_exception::Result<()> {
    if let Some(value) = options.get(FUSE_OPT_KEY_ENABLE_VIRTUAL_COLUMN) {
        value.parse::<bool>()?;
    }
    Ok(())
}

pub fn is_valid_data_page_rows(
    options: &BTreeMap<String, String>,
) -> databend_common_exception::Result<()> {
    if let Some(val) = options.get(FUSE_OPT_KEY_DATA_PAGE_ROWS) {
        let v = val.parse::<usize>().map_err(|_| {
            ErrorCode::TableOptionInvalid(format!(
                "{FUSE_OPT_KEY_DATA_PAGE_ROWS} must be a positive integer, got: {val}"
            ))
        })?;
        if v == 0 {
            return Err(ErrorCode::TableOptionInvalid(format!(
                "{FUSE_OPT_KEY_DATA_PAGE_ROWS} must be >= 1"
            )));
        }
    }
    Ok(())
}

pub fn is_valid_data_page_bytes(
    options: &BTreeMap<String, String>,
) -> databend_common_exception::Result<()> {
    const PARQUET_PAGE_SIZE_HARD_LIMIT: usize = i32::MAX as usize - (1 << 20);
    if let Some(val) = options.get(FUSE_OPT_KEY_DATA_PAGE_BYTES) {
        let v = val.parse::<usize>().map_err(|_| {
            ErrorCode::TableOptionInvalid(format!(
                "{FUSE_OPT_KEY_DATA_PAGE_BYTES} must be a positive integer, got: {val}"
            ))
        })?;
        if v == 0 {
            return Err(ErrorCode::TableOptionInvalid(format!(
                "{FUSE_OPT_KEY_DATA_PAGE_BYTES} must be >= 1"
            )));
        }
        if v > PARQUET_PAGE_SIZE_HARD_LIMIT {
            return Err(ErrorCode::TableOptionInvalid(format!(
                "{FUSE_OPT_KEY_DATA_PAGE_BYTES} {v} exceeds parquet hard limit ({PARQUET_PAGE_SIZE_HARD_LIMIT})"
            )));
        }
    }
    Ok(())
}

pub fn is_valid_index_granularity(
    options: &BTreeMap<String, String>,
) -> databend_common_exception::Result<()> {
    let granularity = options.get(FUSE_OPT_KEY_INDEX_GRANULARITY);
    if let Some(val) = granularity {
        let v = val.parse::<u32>().map_err(|_| {
            ErrorCode::TableOptionInvalid(format!(
                "{FUSE_OPT_KEY_INDEX_GRANULARITY} must be an integer between 1 and {}, got: {val}",
                u32::MAX
            ))
        })?;
        if v == 0 {
            return Err(ErrorCode::TableOptionInvalid(format!(
                "{FUSE_OPT_KEY_INDEX_GRANULARITY} must be between 1 and {}",
                u32::MAX
            )));
        }
    }
    if granularity.is_some()
        && options
            .get(OPT_KEY_SEGMENT_FORMAT)
            .is_some_and(|format| format.eq_ignore_ascii_case("column_oriented"))
    {
        return Err(ErrorCode::TableOptionInvalid(format!(
            "{FUSE_OPT_KEY_INDEX_GRANULARITY} is not supported with column-oriented segments"
        )));
    }
    Ok(())
}

/// The size limit of the dictionary page of a `String` column: a positive number of bytes. It
/// decides when the writer falls back to the encoding whose pages a length-only read decompresses
/// from their start.
pub fn is_valid_string_dictionary_page_size(
    options: &BTreeMap<String, String>,
) -> databend_common_exception::Result<()> {
    if let Some(val) = options.get(FUSE_OPT_KEY_STRING_DICTIONARY_PAGE_SIZE) {
        let v = val.parse::<usize>().map_err(|_| {
            ErrorCode::TableOptionInvalid(format!(
                "{FUSE_OPT_KEY_STRING_DICTIONARY_PAGE_SIZE} must be a positive integer, got: {val}"
            ))
        })?;
        if v == 0 {
            return Err(ErrorCode::TableOptionInvalid(format!(
                "{FUSE_OPT_KEY_STRING_DICTIONARY_PAGE_SIZE} must be >= 1"
            )));
        }
    }
    Ok(())
}

fn is_valid_bool_opt(
    key: &str,
    options: &BTreeMap<String, String>,
) -> databend_common_exception::Result<()> {
    if let Some(value) = options.get(key) {
        value.parse::<bool>()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use databend_common_meta_app::storage::StorageParams;
    use databend_storages_common_table_meta::table::OPT_KEY_S3_STORAGE_CLASS;

    use super::*;

    #[test]
    fn test_s3_storage_class_requires_external_location() {
        for (value, external, temporary, valid) in [
            (None, false, false, true),
            (None, false, true, true),
            (None, true, true, true),
            (Some("standard"), false, false, false),
            (Some("intelligent_tiering"), false, false, false),
            (Some("standard"), true, false, true),
            (Some("intelligent_tiering"), true, false, true),
            (Some("glacier"), true, false, false),
            (Some("standard"), false, true, false),
            (Some("standard"), true, true, false),
            (Some("intelligent_tiering"), true, true, false),
        ] {
            let options: BTreeMap<_, _> = value
                .into_iter()
                .map(|value| (OPT_KEY_S3_STORAGE_CLASS.to_owned(), value.to_owned()))
                .collect();
            let storage = external.then_some(StorageParams::Memory);
            assert_eq!(
                is_valid_s3_storage_class(&options, storage.as_ref(), temporary).is_ok(),
                valid,
                "value={value:?}, external={external}, temporary={temporary}"
            );
        }
    }

    #[test]
    fn test_block_threshold_options_accept_large_values() {
        let options = BTreeMap::from([
            (
                FUSE_OPT_KEY_ROW_PER_BLOCK.to_string(),
                "2000000".to_string(),
            ),
            (
                FUSE_OPT_KEY_BLOCK_IN_MEM_SIZE_THRESHOLD.to_string(),
                (512usize * 1024 * 1024).to_string(),
            ),
            (
                FUSE_OPT_KEY_FILE_SIZE.to_string(),
                (64usize * 1024 * 1024).to_string(),
            ),
        ]);
        assert!(is_valid_block_thresholds(&options).is_ok());
    }

    #[test]
    fn test_block_threshold_options_reject_zero() {
        for option in [
            FUSE_OPT_KEY_ROW_PER_BLOCK,
            FUSE_OPT_KEY_BLOCK_IN_MEM_SIZE_THRESHOLD,
            FUSE_OPT_KEY_FILE_SIZE,
        ] {
            let options = BTreeMap::from([(option.to_string(), "0".to_string())]);
            assert!(is_valid_block_thresholds(&options).is_err(), "{option}");
        }
    }

    #[test]
    fn test_materialized_view_accepts_index_granularity() {
        assert!(is_valid_create_opt(
            FUSE_OPT_KEY_INDEX_GRANULARITY,
            &Engine::MaterializedView
        ));
        assert!(UNSET_TABLE_OPTIONS_WHITE_LIST.contains(FUSE_OPT_KEY_INDEX_GRANULARITY));
    }
}
