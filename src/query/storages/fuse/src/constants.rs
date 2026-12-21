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

pub use databend_storages_common_table_meta::table::OPT_KEY_AGGRESSIVE_RECLUSTER as FUSE_OPT_KEY_AGGRESSIVE_RECLUSTER;

pub const FUSE_OPT_KEY_BLOCK_IN_MEM_SIZE_THRESHOLD: &str = "block_size_threshold";
pub const FUSE_OPT_KEY_BLOCK_PER_SEGMENT: &str = "block_per_segment";
pub const FUSE_OPT_KEY_ROW_PER_BLOCK: &str = "row_per_block";
pub const FUSE_OPT_KEY_ROW_PER_PAGE: &str = "row_per_page";
pub const FUSE_OPT_KEY_RECLUSTER_DEPTH: &str = "recluster_depth";
/// Bytes, all columns together, that the blocks recluster writes for a vector cluster
/// key target, cut from 80% of it (see `BlockThresholds::vector_block_targets`).
/// Unset, 1 GiB and up to 500,000 rows; 0, the block thresholds apply.
pub const FUSE_OPT_KEY_VECTOR_BLOCK_SIZE: &str = "vector_block_size";
pub const FUSE_OPT_KEY_FILE_SIZE: &str = "file_size";
pub const FUSE_OPT_KEY_DATA_RETENTION_PERIOD_IN_HOURS: &str = "data_retention_period_in_hours";
pub const FUSE_OPT_KEY_DATA_RETENTION_NUM_SNAPSHOTS_TO_KEEP: &str =
    "data_retention_num_snapshots_to_keep";
pub const FUSE_OPT_KEY_ENABLE_AUTO_VACUUM: &str = "enable_auto_vacuum";
pub const FUSE_OPT_KEY_ENABLE_AUTO_ANALYZE: &str = "enable_auto_analyze";
pub const FUSE_OPT_KEY_ENABLE_SEGMENT_ZONE_MAP: &str = "enable_segment_zone_map";
pub const FUSE_OPT_KEY_ENABLE_VIRTUAL_COLUMN: &str = "enable_virtual_column";
/// Lets an eligible UPDATE write only the columns it changes, into a new column group file.
pub const FUSE_OPT_KEY_ENABLE_PARTIAL_UPDATE: &str = "enable_partial_update";
pub const FUSE_OPT_KEY_VIRTUAL_COLUMN_MAX_DIRECT_COLUMNS: &str =
    "virtual_column_max_direct_columns";
pub const FUSE_OPT_KEY_VIRTUAL_COLUMN_MAX_PATH_STATISTICS: &str =
    "virtual_column_max_path_statistics";
pub const DEFAULT_VIRTUAL_COLUMN_MAX_DIRECT_COLUMNS: usize = 1024;
pub const MAX_VIRTUAL_COLUMN_DIRECT_COLUMNS: usize = 10000;
pub const DEFAULT_VIRTUAL_COLUMN_MAX_PATH_STATISTICS: usize = 10000;
pub const MAX_VIRTUAL_COLUMN_PATH_STATISTICS: usize = 50000;
pub const FUSE_OPT_KEY_AUTO_COMPACTION_IMPERFECT_BLOCKS_THRESHOLD: &str =
    "auto_compaction_imperfect_blocks_threshold";
pub const FUSE_OPT_KEY_ATTACH_COLUMN_IDS: &str = "attach_column_ids";
pub const FUSE_OPT_KEY_ENABLE_PARQUET_DICTIONARY: &str = "enable_parquet_dictionary";
pub const FUSE_OPT_KEY_DATA_PAGE_ROWS: &str = "data_page_rows";
pub const FUSE_OPT_KEY_DATA_PAGE_BYTES: &str = "data_page_bytes";
/// Rows per sparse-index granule. When set on a clustered table, the parquet writer flushes a
/// page boundary every this-many rows and records a per-granule cluster-key min + page byte
/// offsets, enabling read-time byte-range seeking to matching granules (ClickHouse-style).
pub const FUSE_OPT_KEY_INDEX_GRANULARITY: &str = "index_granularity";
/// Size limit of the dictionary page of a `String` column, beyond which the writer falls back to
/// `DELTA_LENGTH_BYTE_ARRAY` pages for the rest of the column chunk. Such a page keeps the lengths
/// of its values first, so that a scan that reads only the lengths of the values, as one for
/// `WHERE c = ''` or `WHERE octet_length(c) > 0` does, decompresses only the start of a page.
///
/// A dictionary encodes a value once, so a column of a few thousand distinct values is smaller
/// with one; the option is for columns where that is not worth the price of reading them whole.
/// Unset keeps the limit of the other columns.
pub const FUSE_OPT_KEY_STRING_DICTIONARY_PAGE_SIZE: &str = "string_dictionary_page_size";
/// Deprecated: kept only so old tables can unset this legacy option.
pub const FUSE_OPT_KEY_ROW_AVG_DEPTH_THRESHOLD: &str = "row_avg_depth_threshold";

pub const FUSE_TBL_BLOCK_PREFIX: &str = "_b";
/// Column group files, which store some columns of a block. Binaries that predate this prefix
/// do not list it, so their vacuum never removes a group file, which they cannot see in a
/// segment.
pub const FUSE_TBL_COLUMN_GROUP_PREFIX: &str = "_cg";
pub const FUSE_TBL_BLOCK_INDEX_PREFIX: &str = "_i";
pub const FUSE_TBL_XOR_BLOOM_INDEX_PREFIX: &str = "_i_b_v2";
pub const FUSE_TBL_SEGMENT_PREFIX: &str = "_sg";
pub const FUSE_TBL_SNAPSHOT_PREFIX: &str = "_ss";
pub const FUSE_TBL_SNAPSHOT_STATISTICS_PREFIX: &str = "_ts";
pub const FUSE_TBL_SEGMENT_STATISTICS_PREFIX: &str = "_hs";
pub const FUSE_TBL_SEGMENT_ZONE_MAP_PREFIX: &str = "_zm";
pub const FUSE_TBL_LAST_SNAPSHOT_HINT: &str = "last_snapshot_location_hint";
pub const FUSE_TBL_LAST_SNAPSHOT_HINT_V2: &str = "last_snapshot_location_hint_v2";
pub const FUSE_TBL_VIRTUAL_BLOCK_PREFIX: &str = "_vb_v2";
pub const FUSE_TBL_VIRTUAL_BLOCK_PREFIX_V1: &str = "_vb";
pub const FUSE_TBL_AGG_INDEX_PREFIX: &str = "_i_a";
/// Legacy inverted-index container prefix.
pub const FUSE_TBL_INVERTED_INDEX_PREFIX: &str = "_i_i";
/// Raw Tantivy bundle prefix.
pub const FUSE_TBL_INVERTED_INDEX_PREFIX_V2: &str = "_i_i_v2";
/// Content-addressed user dictionaries referenced by inverted index options.
pub const FUSE_TBL_INVERTED_INDEX_DICT_PREFIX: &str = "_i_i_d";
/// Legacy combined (Parquet) vector-index prefix.
pub const FUSE_TBL_VECTOR_INDEX_PREFIX: &str = "_i_v";
/// One-file-per-index vector bundle prefix. The directory, not the file name,
/// selects the bundle reader.
pub const FUSE_TBL_VECTOR_INDEX_PREFIX_V2: &str = "_i_v_v2";
pub const FUSE_TBL_SPATIAL_INDEX_PREFIX: &str = "_i_s";
pub const FUSE_TBL_GRANULE_INDEX_PREFIX: &str = "_i_p";
pub const FUSE_TBL_GRANULE_BLOOM_INDEX_PREFIX: &str = "_i_gb";

pub const DEFAULT_ROW_PER_PAGE: usize = 8192;
pub const DEFAULT_ROW_PER_INDEX: usize = 100000;

pub const MIN_RECLUSTER_DEPTH: u64 = 1;
pub const MAX_RECLUSTER_DEPTH: u64 = 32;
pub const DEFAULT_RECLUSTER_DEPTH: u64 = 16;
