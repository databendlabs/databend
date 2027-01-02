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
use std::collections::HashSet;
use std::fmt::Display;
use std::fmt::Formatter;
use std::str::FromStr;
use std::sync::LazyLock;

use databend_common_exception::ErrorCode;
use databend_common_frozen_api::FrozenAPI;
use databend_common_meta_app::schema::DYNAMIC_TABLE_ENGINE;
use databend_common_meta_app::schema::OPT_KEY_CLONE_GROUP_ID;
pub use databend_common_meta_app::schema::OPT_KEY_MATERIALIZED_VIEW_COUNT;
use databend_common_meta_app::schema::is_materialized_view_engine;

use super::dynamic_table_keys::OPT_KEY_AS_QUERY;
use super::dynamic_table_keys::OPT_KEY_SOURCE_TABLE_IDS;
use crate::meta::ColumnCountMinSketch;
pub const OPT_KEY_DATABASE_ID: &str = "database_id";
pub const OPT_KEY_STORAGE_PREFIX: &str = "storage_prefix";
pub const OPT_KEY_TEMP_PREFIX: &str = "temp_prefix";
pub const OPT_KEY_RECURSIVE_CTE: &str = "recursive_cte";
/// Set on the temporary table a materialized CTE is spilled into. The table
/// lives only for its query, so it does not count as session state (it does
/// not make an HTTP session sticky). The CTE's CREATE goes through SQL text,
/// so this key cannot be reserved; a user who sets it on their own temporary
/// table opts that table out of stickiness.
pub const OPT_KEY_MATERIALIZED_CTE: &str = "materialized_cte";
/// Default namespace for unqualified table references in a stored query definition.
pub const OPT_KEY_QUERY_CATALOG: &str = "query_catalog";
pub const OPT_KEY_QUERY_DATABASE: &str = "query_database";

pub const OPT_KEY_SNAPSHOT_LOCATION: &str = "snapshot_location";
pub const OPT_KEY_MATERIALIZED_VIEW_SOURCE_SNAPSHOT_LOCATION: &str =
    "materialized_view_source_snapshot_location";
pub const OPT_KEY_MATERIALIZED_VIEW_SOURCE_DATABASE_NAME: &str =
    "materialized_view_source_database_name";
pub const OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_ID: &str = "materialized_view_source_table_id";
pub const OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_NAME: &str = "materialized_view_source_table_name";
pub const OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_SEQ: &str = "materialized_view_source_table_seq";
/// Why the materialized view is invalid; absent while it is valid. Written after source DDL.
pub const OPT_KEY_MATERIALIZED_VIEW_INVALID_REASON: &str = "materialized_view_invalid_reason";
/// The source columns the materialized view reads, as JSON.
pub const OPT_KEY_MATERIALIZED_VIEW_SOURCE_COLUMNS: &str = "materialized_view_source_columns";
pub const OPT_KEY_MATERIALIZED_VIEW_AGGREGATE_COMPACTION_DELTA_BLOCKS: &str =
    "materialized_view_aggregate_compaction_delta_blocks";
/// Invalid reason stored when the source table is swapped.
pub const MATERIALIZED_VIEW_SOURCE_SWAPPED_REASON: &str = "source table was swapped";
/// Invalid reason stored when a column the MV reads is changed.
pub const MATERIALIZED_VIEW_SOURCE_SCHEMA_CHANGED_REASON: &str = "source table schema was changed";
/// Reason reported when the source table bound by CREATE no longer has the same lifecycle identity.
pub const MATERIALIZED_VIEW_INVALID_SOURCE_REASON: &str =
    "source table was dropped, renamed, or replaced";
/// Reason reported when the database name persisted in the MV definition no longer resolves.
pub const MATERIALIZED_VIEW_INVALID_SOURCE_DATABASE_REASON: &str = "source database was renamed";
/// Reason reported when the source table's current database is dropped.
pub const MATERIALIZED_VIEW_DROPPED_SOURCE_DATABASE_REASON: &str = "source database was dropped";
pub const OPT_KEY_SNAPSHOT_LOCATION_FIXED_FLAG: &str = "snapshot_location_fixed";
pub const OPT_KEY_STORAGE_FORMAT: &str = "storage_format";
/// External-table S3 storage class for new objects; overrides the experimental session setting.
pub const OPT_KEY_S3_STORAGE_CLASS: &str = "s3_storage_class";
pub const OPT_KEY_SEGMENT_FORMAT: &str = "segment_format";
pub const OPT_KEY_TABLE_COMPRESSION: &str = "compression";
pub const OPT_KEY_COMMENT: &str = "comment";
pub const OPT_KEY_ENGINE: &str = "engine";
pub const OPT_KEY_BLOOM_INDEX_COLUMNS: &str = "bloom_index_columns";
pub const OPT_KEY_BLOOM_INDEX_TYPE: &str = "bloom_index_type";
pub const OPT_KEY_APPROX_DISTINCT_COLUMNS: &str = "approx_distinct_columns";
pub const OPT_KEY_CHANGE_TRACKING: &str = "change_tracking";
pub const OPT_KEY_CHANGE_TRACKING_BEGIN_VER: &str = "begin_version";
pub const OPT_KEY_ENABLE_SCHEMA_EVOLUTION: &str = "enable_schema_evolution";
pub const OPT_KEY_ANALYZE_HISTOGRAM_ALGORITHM: &str = "analyze_histogram_algorithm";
pub const OPT_KEY_ANALYZE_HISTOGRAM_KLL_RELATIVE_ERROR: &str =
    "analyze_histogram_kll_relative_error";
pub const OPT_KEY_ANALYZE_FREQUENCY_COLUMNS: &str = "analyze_frequency_columns";
pub const OPT_KEY_ANALYZE_TOP_N_SIZE: &str = "analyze_top_n_size";
pub const OPT_KEY_ANALYZE_COUNT_MIN_SKETCH_ERROR_RATE: &str = "analyze_count_min_sketch_error_rate";
pub const MAX_ANALYZE_TOP_N_SIZE: usize = 10_000;

// Attached table options.
pub const OPT_KEY_TABLE_ATTACHED_DATA_URI: &str = "table_data_uri";

// the following are used for the iceberg engine
pub const OPT_KEY_LOCATION: &str = "location";
pub const OPT_KEY_CONNECTION_NAME: &str = "connection_name";

/// Legacy table snapshot location key
///
/// # Deprecated
///
/// For backward compatibility, this option key can still be recognized,
/// but use can no longer use this key in DDLs
///
/// If both OPT_KEY_SNAPSHOT_LOC and OPT_KEY_SNAPSHOT_LOCATION exist, the latter will be used
pub const OPT_KEY_LEGACY_SNAPSHOT_LOC: &str = "snapshot_loc";
// the following are used in for random engine
pub const OPT_KEY_RANDOM_SEED: &str = "seed";
pub const OPT_KEY_RANDOM_MIN_STRING_LEN: &str = "min_string_len";
pub const OPT_KEY_RANDOM_MAX_STRING_LEN: &str = "max_string_len";
pub const OPT_KEY_RANDOM_MAX_ARRAY_LEN: &str = "max_array_len";

pub const OPT_KEY_CLUSTER_TYPE: &str = "cluster_type";
/// The normalized Fuse partition expressions. This is set by CREATE TABLE
/// PARTITION BY and is not a user-settable table option.
pub const OPT_KEY_PARTITION_BY: &str = "partition_by";
pub const OPT_KEY_WRITE_DISTRIBUTION_MODE: &str = "write_distribution_mode";
pub const OPT_KEY_AGGRESSIVE_RECLUSTER: &str = "aggressive_recluster";
pub const OPT_KEY_ENABLE_COPY_DEDUP_FULL_PATH: &str = "copy_dedup_full_path";
pub const LINEAR_CLUSTER_TYPE: &str = "linear";
pub const HILBERT_CLUSTER_TYPE: &str = "hilbert";
pub const HILBERT_CLUSTER_DIMENSIONS: usize = 2;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum WriteDistributionMode {
    None,
    Hash,
}

impl FromStr for WriteDistributionMode {
    type Err = ErrorCode;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.to_ascii_lowercase().as_str() {
            "none" => Ok(Self::None),
            "hash" => Ok(Self::Hash),
            _ => Err(ErrorCode::TableOptionInvalid(format!(
                "{OPT_KEY_WRITE_DISTRIBUTION_MODE} must be either 'none' or 'hash', got: {value}"
            ))),
        }
    }
}

pub const FUSE_ENGINE: &str = "FUSE";

pub fn is_fuse_engine(engine: &str) -> bool {
    engine.eq_ignore_ascii_case(FUSE_ENGINE)
}

pub fn is_fuse_backed_engine(engine: &str) -> bool {
    is_fuse_engine(engine)
        || is_materialized_view_engine(engine)
        || engine.eq_ignore_ascii_case(DYNAMIC_TABLE_ENGINE)
}

/// Symmetric storage-engine classification when operating on table metadata or
/// engine names before downcasting a concrete [`Table`] implementation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StorageEngineKind {
    /// Native Meta-catalog FUSE storage (`FUSE`, `MATERIALIZED VIEW`, `DYNAMIC TABLE`).
    FuseBacked,
    /// Apache Iceberg (`ICEBERG`).
    Iceberg,
    /// Apache Paimon (`PAIMON`).
    Paimon,
    /// Read-only external file/metastore table engines (`PARQUET`, `HIVE`).
    ExternalFile,
    /// In-memory, virtual, view, stream, or custom table engines.
    Other,
}

impl StorageEngineKind {
    pub fn from_engine(engine: &str) -> Self {
        if is_fuse_backed_engine(engine) {
            Self::FuseBacked
        } else if engine.eq_ignore_ascii_case("ICEBERG") {
            Self::Iceberg
        } else if engine.eq_ignore_ascii_case("PAIMON") {
            Self::Paimon
        } else if engine.eq_ignore_ascii_case("PARQUET") || engine.eq_ignore_ascii_case("HIVE") {
            Self::ExternalFile
        } else {
            Self::Other
        }
    }

    /// Whether all nodes in a warehouse/cluster read the same shared object storage
    /// for this table engine (enabling scan prefetch, CSE scan signatures, and
    /// single-node local execution collapse).
    pub fn is_shared_object_storage(self) -> bool {
        matches!(
            self,
            Self::FuseBacked | Self::Iceberg | Self::Paimon | Self::ExternalFile
        )
    }

    /// Whether the storage engine persists `COPY INTO` load history so default `FORCE = FALSE`
    /// deduplicates already-ingested stage files across retries.
    pub fn supports_copy_load_history(self) -> bool {
        matches!(self, Self::FuseBacked | Self::Iceberg)
    }

    /// Whether `COPY INTO` enforces Meta KV's per-commit `COPY_MAX_FILES_PER_COMMIT` (`1,000`) cap.
    pub fn has_copy_files_per_commit_limit(self) -> bool {
        !matches!(self, Self::Iceberg)
    }
}

/// Table engines that have been removed from Databend but may still be
/// referenced by table metadata created by older versions.
///
/// Every engine listed here must be a read-only external engine, i.e.
/// Databend never owned any data files of such tables. Dropped tables with
/// these engines can therefore be reclaimed by removing their metadata only,
/// without instantiating the (no longer available) table engine.
pub const RETIRED_TABLE_ENGINES: &[&str] = &[
    // Removed in #20558, used to read external Delta Lake tables.
    "DELTA",
];

pub fn is_retired_engine(engine: &str) -> bool {
    RETIRED_TABLE_ENGINES
        .iter()
        .any(|retired| engine.eq_ignore_ascii_case(retired))
}

/// Table option keys that reserved for internal usage only
/// - Users are not allowed to specify this option keys in DDL
/// - Should not be shown in `show create table` statement
pub static RESERVED_TABLE_OPTION_KEYS: LazyLock<HashSet<&'static str>> = LazyLock::new(|| {
    let mut r = HashSet::new();
    r.insert(OPT_KEY_DATABASE_ID);
    r.insert(OPT_KEY_CLONE_GROUP_ID);
    r.insert(OPT_KEY_LEGACY_SNAPSHOT_LOC);
    r.insert(OPT_KEY_RECURSIVE_CTE);
    r.insert(OPT_KEY_QUERY_CATALOG);
    r.insert(OPT_KEY_QUERY_DATABASE);
    r.insert(OPT_KEY_PARTITION_BY);
    r.insert(OPT_KEY_CLUSTER_TYPE);
    r.insert(OPT_KEY_MATERIALIZED_VIEW_SOURCE_SNAPSHOT_LOCATION);
    r.insert(OPT_KEY_MATERIALIZED_VIEW_SOURCE_DATABASE_NAME);
    r.insert(OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_ID);
    r.insert(OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_NAME);
    r.insert(OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_SEQ);
    r.insert(OPT_KEY_MATERIALIZED_VIEW_INVALID_REASON);
    r.insert(OPT_KEY_MATERIALIZED_VIEW_SOURCE_COLUMNS);
    r.insert(OPT_KEY_MATERIALIZED_VIEW_AGGREGATE_COMPACTION_DELTA_BLOCKS);
    r.insert(OPT_KEY_MATERIALIZED_VIEW_COUNT);
    r.insert(OPT_KEY_AS_QUERY);
    r.insert(OPT_KEY_SOURCE_TABLE_IDS);
    r
});

/// Table option keys that should not be shown in `show create table` statement.
pub static INTERNAL_TABLE_OPTION_KEYS: LazyLock<HashSet<&'static str>> = LazyLock::new(|| {
    let mut r = HashSet::new();
    r.insert(OPT_KEY_CLONE_GROUP_ID);
    r.insert(OPT_KEY_LEGACY_SNAPSHOT_LOC);
    r.insert(OPT_KEY_DATABASE_ID);
    r.insert(OPT_KEY_CHANGE_TRACKING_BEGIN_VER);
    r.insert(OPT_KEY_TEMP_PREFIX);
    r.insert(OPT_KEY_QUERY_CATALOG);
    r.insert(OPT_KEY_QUERY_DATABASE);
    r.insert(OPT_KEY_RECURSIVE_CTE);
    r.insert(OPT_KEY_MATERIALIZED_CTE);
    r.insert(OPT_KEY_PARTITION_BY);
    r.insert(OPT_KEY_CLUSTER_TYPE);
    r.insert(OPT_KEY_MATERIALIZED_VIEW_SOURCE_SNAPSHOT_LOCATION);
    r.insert(OPT_KEY_MATERIALIZED_VIEW_SOURCE_DATABASE_NAME);
    r.insert(OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_ID);
    r.insert(OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_NAME);
    r.insert(OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_SEQ);
    r.insert(OPT_KEY_MATERIALIZED_VIEW_INVALID_REASON);
    r.insert(OPT_KEY_MATERIALIZED_VIEW_SOURCE_COLUMNS);
    r.insert(OPT_KEY_MATERIALIZED_VIEW_AGGREGATE_COMPACTION_DELTA_BLOCKS);
    r.insert(OPT_KEY_MATERIALIZED_VIEW_COUNT);
    r.insert(OPT_KEY_AS_QUERY);
    r.insert(OPT_KEY_SOURCE_TABLE_IDS);
    r
});

pub fn stored_query_namespace(options: &BTreeMap<String, String>) -> Option<(String, String)> {
    Some((
        options.get(OPT_KEY_QUERY_CATALOG)?.clone(),
        options.get(OPT_KEY_QUERY_DATABASE)?.clone(),
    ))
}

pub fn is_reserved_opt_key<S: AsRef<str>>(opt_key: S) -> bool {
    RESERVED_TABLE_OPTION_KEYS.contains(opt_key.as_ref().to_lowercase().as_str())
}

pub fn is_internal_opt_key<S: AsRef<str>>(opt_key: S) -> bool {
    INTERNAL_TABLE_OPTION_KEYS.contains(opt_key.as_ref().to_lowercase().as_str())
}

pub fn analyze_top_n_size_from_options(
    options: &BTreeMap<String, String>,
) -> databend_common_exception::Result<Option<usize>> {
    let Some(value) = options.get(OPT_KEY_ANALYZE_TOP_N_SIZE) else {
        return Ok(None);
    };
    let top_n_size = value.parse::<usize>().map_err(|_| {
        ErrorCode::TableOptionInvalid(format!(
            "{OPT_KEY_ANALYZE_TOP_N_SIZE} must be a non-negative integer, got: {value}"
        ))
    })?;
    if top_n_size > MAX_ANALYZE_TOP_N_SIZE {
        return Err(ErrorCode::TableOptionInvalid(format!(
            "{OPT_KEY_ANALYZE_TOP_N_SIZE} must be no greater than {MAX_ANALYZE_TOP_N_SIZE}, got: {top_n_size}"
        )));
    }
    Ok((top_n_size > 0).then_some(top_n_size))
}

pub fn analyze_count_min_sketch_error_rate_from_options(
    options: &BTreeMap<String, String>,
) -> databend_common_exception::Result<Option<f64>> {
    let Some(value) = options.get(OPT_KEY_ANALYZE_COUNT_MIN_SKETCH_ERROR_RATE) else {
        return Ok(None);
    };
    let error_rate = value.parse::<f64>().map_err(|_| {
        ErrorCode::TableOptionInvalid(format!(
            "{OPT_KEY_ANALYZE_COUNT_MIN_SKETCH_ERROR_RATE} must be a floating-point number, got: {value}"
        ))
    })?;
    if error_rate == 0.0 {
        return Ok(None);
    }
    ColumnCountMinSketch::width_for_error_rate(error_rate)?;
    Ok(Some(error_rate))
}

#[derive(Debug, serde::Serialize, serde::Deserialize, Clone, Eq, PartialEq, Copy, FrozenAPI)]
pub enum ClusterType {
    Linear = 0,
    Hilbert = 1,
}

impl Display for ClusterType {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "{}", match self {
            ClusterType::Linear => LINEAR_CLUSTER_TYPE.to_string(),
            ClusterType::Hilbert => HILBERT_CLUSTER_TYPE.to_string(),
        })
    }
}

pub fn cluster_type_from_options(options: &BTreeMap<String, String>) -> ClusterType {
    match options.get(OPT_KEY_CLUSTER_TYPE) {
        Some(value) if value.eq_ignore_ascii_case(HILBERT_CLUSTER_TYPE) => ClusterType::Hilbert,
        _ => ClusterType::Linear,
    }
}

impl std::str::FromStr for ClusterType {
    type Err = databend_common_exception::ErrorCode;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "linear" => Ok(ClusterType::Linear),
            "hilbert" => Ok(ClusterType::Hilbert),
            _ => Err(databend_common_exception::ErrorCode::Internal(format!(
                "invalid cluster type: {}",
                s
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cluster_type_is_reserved_and_internal() {
        assert!(is_reserved_opt_key(OPT_KEY_CLUSTER_TYPE));
        assert!(is_reserved_opt_key("CLUSTER_TYPE"));
        assert!(is_internal_opt_key(OPT_KEY_CLUSTER_TYPE));
        assert!(is_reserved_opt_key(OPT_KEY_CLONE_GROUP_ID));
        assert!(is_internal_opt_key(OPT_KEY_CLONE_GROUP_ID));
    }

    #[test]
    fn test_stored_query_metadata_is_reserved_and_internal() {
        for key in [OPT_KEY_QUERY_CATALOG, OPT_KEY_QUERY_DATABASE] {
            assert!(is_reserved_opt_key(key));
            assert!(is_internal_opt_key(key));
        }
        let mut options = BTreeMap::new();
        assert_eq!(stored_query_namespace(&options), None);
        options.insert(OPT_KEY_QUERY_CATALOG.to_string(), "default".to_string());
        options.insert(OPT_KEY_QUERY_DATABASE.to_string(), "db".to_string());
        assert_eq!(
            stored_query_namespace(&options),
            Some(("default".to_string(), "db".to_string()))
        );
    }

    #[test]
    fn test_dynamic_table_source_table_ids_are_reserved_and_internal() {
        assert!(is_reserved_opt_key(OPT_KEY_SOURCE_TABLE_IDS));
        assert!(is_internal_opt_key(OPT_KEY_SOURCE_TABLE_IDS));
    }

    #[test]
    fn test_materialized_view_source_table_id_is_reserved() {
        assert!(is_reserved_opt_key(
            OPT_KEY_MATERIALIZED_VIEW_SOURCE_DATABASE_NAME
        ));
        assert!(is_internal_opt_key(
            OPT_KEY_MATERIALIZED_VIEW_SOURCE_DATABASE_NAME
        ));
        assert!(is_reserved_opt_key(
            OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_ID
        ));
        assert!(is_reserved_opt_key(
            OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_NAME
        ));
        assert!(is_internal_opt_key(
            OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_NAME
        ));
        assert!(is_reserved_opt_key(
            OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_SEQ
        ));
        assert!(is_internal_opt_key(
            OPT_KEY_MATERIALIZED_VIEW_SOURCE_TABLE_SEQ
        ));
        assert!(is_reserved_opt_key(
            OPT_KEY_MATERIALIZED_VIEW_INVALID_REASON
        ));
        assert!(is_internal_opt_key(
            OPT_KEY_MATERIALIZED_VIEW_INVALID_REASON
        ));
        assert!(is_reserved_opt_key(OPT_KEY_MATERIALIZED_VIEW_COUNT));
        assert!(is_internal_opt_key(OPT_KEY_MATERIALIZED_VIEW_COUNT));
        assert!(is_reserved_opt_key(
            OPT_KEY_MATERIALIZED_VIEW_SOURCE_COLUMNS
        ));
        assert!(is_internal_opt_key(
            OPT_KEY_MATERIALIZED_VIEW_SOURCE_COLUMNS
        ));
        assert!(is_reserved_opt_key(
            OPT_KEY_MATERIALIZED_VIEW_AGGREGATE_COMPACTION_DELTA_BLOCKS
        ));
        assert!(is_internal_opt_key(
            OPT_KEY_MATERIALIZED_VIEW_AGGREGATE_COMPACTION_DELTA_BLOCKS
        ));
    }

    #[test]
    fn test_analyze_top_n_size_from_options() {
        let mut options = BTreeMap::new();
        assert_eq!(analyze_top_n_size_from_options(&options).unwrap(), None);

        options.insert(OPT_KEY_ANALYZE_TOP_N_SIZE.to_string(), "0".to_string());
        assert_eq!(analyze_top_n_size_from_options(&options).unwrap(), None);

        options.insert(OPT_KEY_ANALYZE_TOP_N_SIZE.to_string(), "2".to_string());
        assert_eq!(analyze_top_n_size_from_options(&options).unwrap(), Some(2));

        options.insert(
            OPT_KEY_ANALYZE_TOP_N_SIZE.to_string(),
            (MAX_ANALYZE_TOP_N_SIZE + 1).to_string(),
        );
        assert!(analyze_top_n_size_from_options(&options).is_err());

        options.insert(
            OPT_KEY_ANALYZE_TOP_N_SIZE.to_string(),
            "invalid".to_string(),
        );
        assert!(analyze_top_n_size_from_options(&options).is_err());
    }

    #[test]
    fn test_analyze_count_min_sketch_error_rate_from_options() {
        let mut options = BTreeMap::new();
        assert_eq!(
            analyze_count_min_sketch_error_rate_from_options(&options).unwrap(),
            None
        );

        options.insert(
            OPT_KEY_ANALYZE_COUNT_MIN_SKETCH_ERROR_RATE.to_string(),
            "0".to_string(),
        );
        assert_eq!(
            analyze_count_min_sketch_error_rate_from_options(&options).unwrap(),
            None
        );

        options.insert(
            OPT_KEY_ANALYZE_COUNT_MIN_SKETCH_ERROR_RATE.to_string(),
            "0.01".to_string(),
        );
        assert_eq!(
            analyze_count_min_sketch_error_rate_from_options(&options).unwrap(),
            Some(0.01)
        );

        options.insert(
            OPT_KEY_ANALYZE_COUNT_MIN_SKETCH_ERROR_RATE.to_string(),
            "-0.1".to_string(),
        );
        assert!(analyze_count_min_sketch_error_rate_from_options(&options).is_err());

        options.insert(
            OPT_KEY_ANALYZE_COUNT_MIN_SKETCH_ERROR_RATE.to_string(),
            "invalid".to_string(),
        );
        assert!(analyze_count_min_sketch_error_rate_from_options(&options).is_err());
    }
}
