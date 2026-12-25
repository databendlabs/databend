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

use std::collections::HashMap;
use std::collections::HashSet;
use std::ops::Range;
use std::sync::Arc;

use chrono::DateTime;
use chrono::Utc;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::BlockSize;
use databend_common_expression::ColumnId;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchema;
use databend_common_expression::types::DecimalDataType;
use databend_common_expression::types::NumberDataType;
use databend_common_frozen_api::FrozenAPI;
use databend_common_frozen_api::frozen_api;
use enum_as_inner::EnumAsInner;
use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;

use crate::meta::BlockHLLState;
use crate::meta::BlockTopN;
use crate::meta::ClusterStatistics;
use crate::meta::ColumnGroupFileMeta;
use crate::meta::ColumnStatistics;
use crate::meta::Compression;
use crate::meta::FormatVersion;
use crate::meta::Location;
use crate::meta::PackedStatisticsOfVectorColumns;
use crate::meta::PartitionStatistics;
use crate::meta::SpatialStatistics;
use crate::meta::Statistics;
use crate::meta::StatisticsOfVectorColumns;
use crate::meta::VectorColumnStatistics;
use crate::meta::VectorDistanceType;
use crate::meta::Versioned;
use crate::meta::pack_vector_statistics;
use crate::meta::v0;
use crate::meta::v1;

/// A segment comprises one or more blocks
#[frozen_api("e19aba63")]
#[derive(Serialize, Deserialize, Debug, PartialEq, Eq, FrozenAPI)]
pub struct SegmentInfo {
    /// format version
    pub format_version: FormatVersion,
    /// blocks belong to this segment
    pub blocks: Vec<Arc<BlockMeta>>,
    /// summary statistics
    pub summary: Statistics,
}

impl SegmentInfo {
    // for test.
    pub fn new(blocks: Vec<Arc<BlockMeta>>, summary: Statistics) -> Self {
        Self {
            format_version: SegmentInfo::VERSION,
            blocks,
            summary,
        }
    }
}

// The virtual column variant types
const VIRTUAL_COLUMN_JSONB_TYPE: u8 = 0;
const VIRTUAL_COLUMN_BOOL_TYPE: u8 = 1;
const VIRTUAL_COLUMN_UINT64_TYPE: u8 = 2;
const VIRTUAL_COLUMN_INT64_TYPE: u8 = 3;
const VIRTUAL_COLUMN_FLOAT64_TYPE: u8 = 4;
const VIRTUAL_COLUMN_STRING_TYPE: u8 = 5;
const VIRTUAL_COLUMN_BINARY_TYPE: u8 = 6;
const VIRTUAL_COLUMN_DATE_TYPE: u8 = 7;
const VIRTUAL_COLUMN_TIMESTAMP_TYPE: u8 = 8;
const VIRTUAL_COLUMN_TIMESTAMP_TZ_TYPE: u8 = 9;
const VIRTUAL_COLUMN_INTERVAL_TYPE: u8 = 10;
const VIRTUAL_COLUMN_UINT8_TYPE: u8 = 11;
const VIRTUAL_COLUMN_UINT16_TYPE: u8 = 12;
const VIRTUAL_COLUMN_UINT32_TYPE: u8 = 13;
const VIRTUAL_COLUMN_INT8_TYPE: u8 = 14;
const VIRTUAL_COLUMN_INT16_TYPE: u8 = 15;
const VIRTUAL_COLUMN_INT32_TYPE: u8 = 16;
const VIRTUAL_COLUMN_FLOAT32_TYPE: u8 = 17;
const VIRTUAL_COLUMN_EXTENDED_TYPE: u8 = u8::MAX;

/// Physical data type of a materialized virtual column.
#[derive(Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize, FrozenAPI)]
pub enum VirtualColumnPhysicalType {
    Jsonb,
    Boolean,
    Number(NumberDataType),
    Decimal(DecimalDataType),
    String,
    Binary,
    Date,
    Timestamp,
    TimestampTz,
    Interval,
    Array(Box<VirtualColumnPhysicalType>),
}

impl VirtualColumnPhysicalType {
    pub fn try_from_data_type(
        data_type: &databend_common_expression::types::DataType,
    ) -> Result<Self> {
        use databend_common_expression::types::DataType;

        match data_type.remove_nullable() {
            DataType::Variant => Ok(Self::Jsonb),
            DataType::Boolean => Ok(Self::Boolean),
            DataType::Number(number) => Ok(Self::Number(number)),
            DataType::Decimal(size) => Ok(Self::Decimal(size.into())),
            DataType::String => Ok(Self::String),
            DataType::Binary => Ok(Self::Binary),
            DataType::Date => Ok(Self::Date),
            DataType::Timestamp => Ok(Self::Timestamp),
            DataType::TimestampTz => Ok(Self::TimestampTz),
            DataType::Interval => Ok(Self::Interval),
            DataType::Array(inner) => Ok(Self::Array(Box::new(Self::try_from_data_type(&inner)?))),
            unsupported => Err(ErrorCode::Internal(format!(
                "unsupported virtual column physical type: {unsupported:?}"
            ))),
        }
    }

    pub fn table_data_type(&self) -> TableDataType {
        match self {
            Self::Jsonb => TableDataType::Variant,
            Self::Boolean => TableDataType::Boolean,
            Self::Number(number) => TableDataType::Number(*number),
            Self::Decimal(decimal) => TableDataType::Decimal(*decimal),
            Self::String => TableDataType::String,
            Self::Binary => TableDataType::Binary,
            Self::Date => TableDataType::Date,
            Self::Timestamp => TableDataType::Timestamp,
            Self::TimestampTz => TableDataType::TimestampTz,
            Self::Interval => TableDataType::Interval,
            Self::Array(inner) => TableDataType::Array(Box::new(inner.table_data_type())),
        }
    }

    pub fn encode(&self) -> (u8, Option<Self>) {
        match self {
            Self::Jsonb => (VIRTUAL_COLUMN_JSONB_TYPE, None),
            Self::Boolean => (VIRTUAL_COLUMN_BOOL_TYPE, None),
            Self::Number(NumberDataType::UInt64) => (VIRTUAL_COLUMN_UINT64_TYPE, None),
            Self::Number(NumberDataType::UInt8) => (VIRTUAL_COLUMN_UINT8_TYPE, None),
            Self::Number(NumberDataType::UInt16) => (VIRTUAL_COLUMN_UINT16_TYPE, None),
            Self::Number(NumberDataType::UInt32) => (VIRTUAL_COLUMN_UINT32_TYPE, None),
            Self::Number(NumberDataType::Int64) => (VIRTUAL_COLUMN_INT64_TYPE, None),
            Self::Number(NumberDataType::Int8) => (VIRTUAL_COLUMN_INT8_TYPE, None),
            Self::Number(NumberDataType::Int16) => (VIRTUAL_COLUMN_INT16_TYPE, None),
            Self::Number(NumberDataType::Int32) => (VIRTUAL_COLUMN_INT32_TYPE, None),
            Self::Number(NumberDataType::Float64) => (VIRTUAL_COLUMN_FLOAT64_TYPE, None),
            Self::Number(NumberDataType::Float32) => (VIRTUAL_COLUMN_FLOAT32_TYPE, None),
            Self::String => (VIRTUAL_COLUMN_STRING_TYPE, None),
            Self::Binary => (VIRTUAL_COLUMN_BINARY_TYPE, None),
            Self::Date => (VIRTUAL_COLUMN_DATE_TYPE, None),
            Self::Timestamp => (VIRTUAL_COLUMN_TIMESTAMP_TYPE, None),
            Self::TimestampTz => (VIRTUAL_COLUMN_TIMESTAMP_TZ_TYPE, None),
            Self::Interval => (VIRTUAL_COLUMN_INTERVAL_TYPE, None),
            physical_type => (VIRTUAL_COLUMN_EXTENDED_TYPE, Some(physical_type.clone())),
        }
    }
}

/// The column meta of virtual columns.
/// Virtual column is the internal field values extracted from variant type values,
/// used to speed up the reading of internal fields of variant data.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, FrozenAPI)]
pub struct VirtualColumnMeta {
    /// where the data of column start
    pub offset: u64,
    /// the length of the column
    pub len: u64,
    /// num of "rows"
    pub num_values: u64,
    /// the type of virtual column in a block
    // To make BlockMeta more compatible, use numbers to represent variant types
    // 0 => jsonb
    // 1 => bool
    // 2 => uint64
    // 3 => int64
    // 4 => float64
    // 5 => string
    // 6 => binary
    // 7 => date
    // 8 => timestamp
    // 9 => timestamp_tz
    // 10 => interval
    // 11 => uint8
    // 12 => uint16
    // 13 => uint32
    // 14 => int8
    // 15 => int16
    // 16 => int32
    // 17 => float32
    // 255 => extended types(decimal, array)
    pub data_type: u8,
    /// Full type information for types that cannot be represented by
    /// the `data_type` code, such as Decimal with precision and scale.
    /// Simple types continue to use `data_type` and leave this field as `None`.
    #[serde(default)]
    pub extended_physical_type: Option<VirtualColumnPhysicalType>,
    /// virtual column statistics.
    pub column_stat: Option<ColumnStatistics>,
}

impl VirtualColumnMeta {
    pub fn total_rows(&self) -> usize {
        self.num_values as usize
    }

    pub fn offset_length(&self) -> (u64, u64) {
        (self.offset, self.len)
    }

    pub fn data_type(&self) -> TableDataType {
        let data_type = self.physical_type().table_data_type();
        TableDataType::Nullable(Box::new(data_type))
    }

    pub fn physical_type(&self) -> VirtualColumnPhysicalType {
        match self.data_type {
            VIRTUAL_COLUMN_JSONB_TYPE => VirtualColumnPhysicalType::Jsonb,
            VIRTUAL_COLUMN_BOOL_TYPE => VirtualColumnPhysicalType::Boolean,
            VIRTUAL_COLUMN_UINT64_TYPE => VirtualColumnPhysicalType::Number(NumberDataType::UInt64),
            VIRTUAL_COLUMN_UINT8_TYPE => VirtualColumnPhysicalType::Number(NumberDataType::UInt8),
            VIRTUAL_COLUMN_UINT16_TYPE => VirtualColumnPhysicalType::Number(NumberDataType::UInt16),
            VIRTUAL_COLUMN_UINT32_TYPE => VirtualColumnPhysicalType::Number(NumberDataType::UInt32),
            VIRTUAL_COLUMN_INT64_TYPE => VirtualColumnPhysicalType::Number(NumberDataType::Int64),
            VIRTUAL_COLUMN_INT8_TYPE => VirtualColumnPhysicalType::Number(NumberDataType::Int8),
            VIRTUAL_COLUMN_INT16_TYPE => VirtualColumnPhysicalType::Number(NumberDataType::Int16),
            VIRTUAL_COLUMN_INT32_TYPE => VirtualColumnPhysicalType::Number(NumberDataType::Int32),
            VIRTUAL_COLUMN_FLOAT64_TYPE => {
                VirtualColumnPhysicalType::Number(NumberDataType::Float64)
            }
            VIRTUAL_COLUMN_FLOAT32_TYPE => {
                VirtualColumnPhysicalType::Number(NumberDataType::Float32)
            }
            VIRTUAL_COLUMN_STRING_TYPE => VirtualColumnPhysicalType::String,
            VIRTUAL_COLUMN_BINARY_TYPE => VirtualColumnPhysicalType::Binary,
            VIRTUAL_COLUMN_DATE_TYPE => VirtualColumnPhysicalType::Date,
            VIRTUAL_COLUMN_TIMESTAMP_TYPE => VirtualColumnPhysicalType::Timestamp,
            VIRTUAL_COLUMN_TIMESTAMP_TZ_TYPE => VirtualColumnPhysicalType::TimestampTz,
            VIRTUAL_COLUMN_INTERVAL_TYPE => VirtualColumnPhysicalType::Interval,
            VIRTUAL_COLUMN_EXTENDED_TYPE => self
                .extended_physical_type
                .clone()
                .expect("extended virtual column type is missing"),
            _ => unreachable!(),
        }
    }
}

/// Retained path frequencies for one source variant column in a block.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, FrozenAPI)]
pub struct VirtualColumnPathStatistics {
    /// `(segment-local virtual path id, saturated value_count)` pairs.
    pub path_counts: Vec<(ColumnId, u32)>,
    /// Whether every observed non-direct path for this source is represented in
    /// `path_counts`. Direct paths are intentionally represented only by
    /// `VirtualBlockMeta.virtual_column_metas`; false means producer-side
    /// truncation omitted some non-direct paths.
    pub path_statistics_complete: bool,
}

/// Path frequencies for one source variant column before segment-local path ids
/// are assigned. Each pair is `(canonical_path, saturated value_count)`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct DraftVirtualColumnPathStatistics {
    pub path_counts: Vec<(String, u32)>,
    /// Whether every observed non-direct path for this source is represented in
    /// `path_counts`. Direct paths are intentionally represented only by draft
    /// virtual column metadata.
    pub path_statistics_complete: bool,
}

/// The block meta of virtual columns.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, FrozenAPI)]
pub struct VirtualBlockMeta {
    /// Segment-local direct virtual column metadata. Simple physical types use
    /// the legacy `VirtualColumnMeta.data_type` code; extended types are stored
    /// in `VirtualColumnMeta.extended_physical_type`.
    pub virtual_column_metas: HashMap<ColumnId, VirtualColumnMeta>,
    /// The file size of virtual columns.
    pub virtual_column_size: u64,
    /// The file location of virtual columns.
    pub virtual_location: Location,
    /// Whether BlockMeta completely describes every path physically present in
    /// the sidecar. If false, readers must inspect the sidecar footer for shared
    /// paths before concluding that an unlisted path is missing.
    #[serde(default)]
    pub virtual_columns_complete: bool,
}

/// The draft column meta of virtual columns, virtual ColumnId is not set.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct DraftVirtualColumnMeta {
    pub source_column_id: ColumnId,
    pub name: String,
    pub data_type: VirtualColumnPhysicalType,
    pub column_meta: VirtualColumnMeta,
}

/// Draft metadata for a generated virtual-column sidecar.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct DraftVirtualColumnBlockMeta {
    /// The draft virtual column metas; segment-local virtual ColumnIds are not assigned yet.
    pub virtual_column_metas: Vec<DraftVirtualColumnMeta>,
    /// Whether every path physically present in the sidecar is represented by
    /// `virtual_column_metas`; false means the sidecar also contains shared paths.
    pub virtual_columns_complete: bool,
    /// The file size of virtual columns.
    pub virtual_column_size: u64,
    /// The file location of virtual columns.
    pub virtual_location: Location,
}

/// Independent optional payloads produced while writing a block.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct DraftVirtualBlockMeta {
    pub virtual_columns: Option<DraftVirtualColumnBlockMeta>,
    pub path_statistics: Option<HashMap<ColumnId, DraftVirtualColumnPathStatistics>>,
}

impl DraftVirtualBlockMeta {
    /// Authoritative draft stating every Variant source in the block was scanned
    /// and yielded zero extractable JSON object paths (no `_vb_v2` file written).
    #[inline]
    pub fn empty_paths() -> Self {
        Self {
            virtual_columns: None,
            path_statistics: Some(HashMap::new()),
        }
    }

    #[inline]
    pub fn is_authoritative_empty(&self) -> bool {
        self.virtual_columns.is_none()
            && self.path_statistics.as_ref().is_some_and(HashMap::is_empty)
    }
}

/// A per-block index file to read. Not tied to an index type: any index stored
/// either in the legacy combined file or in its own file uses it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IndexFileLocation {
    /// Legacy combined file holding all indexes of this type of a block.
    Legacy { path: String },
    /// File of a single index; `size` is recorded when the file is written.
    Bundle { path: String, size: u64 },
}

impl IndexFileLocation {
    pub fn path(&self) -> &str {
        match self {
            Self::Legacy { path } | Self::Bundle { path, .. } => path,
        }
    }

    /// The file of `index_name` at `index_version`: its own file from `metas` (sorted
    /// by name), else the legacy combined file. An own file of another version is
    /// stale and must be refreshed, so it does not fall back to the legacy file.
    pub fn select(
        legacy: Option<&Location>,
        metas: Option<&[BlockIndexMeta]>,
        index_name: &str,
        index_version: &str,
    ) -> Option<Self> {
        let meta = metas.and_then(|metas| {
            metas
                .binary_search_by(|meta| meta.index_name.as_str().cmp(index_name))
                .ok()
                .map(|index| &metas[index])
        });
        if let Some(meta) = meta {
            return (meta.index_version == index_version).then(|| Self::Bundle {
                path: meta.location.0.clone(),
                size: meta.size,
            });
        }
        legacy.map(|location| Self::Legacy {
            path: location.0.clone(),
        })
    }
}

/// Metadata of one independently stored table-index object generated for a block.
///
/// Used by independently stored inverted and vector index objects.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, FrozenAPI)]
pub struct BlockIndexMeta {
    /// Logical index name.
    pub index_name: String,
    /// Complete object location. `Location.1` is the outer object format version of this index.
    pub location: Location,
    /// Object size in bytes.
    pub size: u64,
    /// Complete `TableIndex.version` identifying the index definition.
    pub index_version: String,
}

/// Meta information of a block
/// Part of and kept inside the [SegmentInfo]
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, FrozenAPI)]
pub struct BlockMeta {
    pub row_count: u64,
    pub block_size: u64,
    pub file_size: u64,
    #[serde(deserialize_with = "crate::meta::v2::statistics::deserialize_col_stats")]
    pub col_stats: HashMap<ColumnId, ColumnStatistics>,
    pub col_metas: HashMap<ColumnId, ColumnMeta>,
    pub cluster_stats: Option<ClusterStatistics>,
    #[serde(default)]
    pub partition_stats: Option<PartitionStatistics>,
    /// location of data block
    pub location: Location,
    /// location of bloom filter index
    pub bloom_filter_index_location: Option<Location>,

    #[serde(default)]
    pub bloom_filter_index_size: u64,
    pub inverted_index_size: Option<u64>,
    /// `None` means legacy metadata without an authoritative index list. `Some` is authoritative,
    /// including `Some(Vec::new())`. Entries are kept sorted by `index_name`.
    #[serde(default)]
    pub inverted_index_metas: Option<Vec<BlockIndexMeta>>,
    pub ngram_filter_index_size: Option<u64>,
    pub vector_index_size: Option<u64>,
    /// Legacy combined Parquet object. Kept while any index still needs legacy data.
    pub vector_index_location: Option<Location>,
    /// Independently stored vector indexes, sorted by name.
    #[serde(default)]
    pub vector_index_metas: Option<Vec<BlockIndexMeta>>,
    pub spatial_index_size: Option<u64>,
    pub spatial_index_location: Option<Location>,
    pub spatial_stats: Option<HashMap<ColumnId, SpatialStatistics>>,
    /// Granule marks file layout. Old segments deserialize this as `None`.
    #[serde(default)]
    pub granule_index: Option<GranuleIndexLayout>,
    /// Legacy vector statistics with FP32 centroids: only those that do not pack.
    /// Read through [`Self::vector_column_statistics`].
    #[serde(
        default,
        serialize_with = "serialize_vector_stats",
        deserialize_with = "deserialize_vector_stats"
    )]
    pub vector_stats: Option<StatisticsOfVectorColumns>,
    /// Vector statistics with FP16 centroids, preferred over legacy ones.
    #[serde(
        default,
        serialize_with = "serialize_vector_stats",
        deserialize_with = "deserialize_vector_stats"
    )]
    pub packed_vector_stats: Option<PackedStatisticsOfVectorColumns>,
    /// The block meta of virtual columns.
    pub virtual_block_meta: Option<VirtualBlockMeta>,
    /// Block-local JSON path statistics keyed by source Variant column id.
    #[serde(default)]
    pub virtual_path_statistics: Option<HashMap<ColumnId, VirtualColumnPathStatistics>>,
    /// Group files of a split block. Empty for a legacy block, whose columns all live in the
    /// file at `location`.
    ///
    /// Each leaf column id appears in exactly one group. The order does not affect which group
    /// serves a column. Mutate only through `append_column_group` and `into_dual_write`.
    ///
    /// The legacy fields (`location`, `col_metas`, the Bloom index) of a split block either
    /// mirror the last group with `col_metas` empty, or, for a dual-write block, describe a
    /// whole copy of the block that is also the first group. Binaries before v1.2.964 do not
    /// know this field and read the legacy fields, so they read a dual-write block correctly.
    /// A segment holding any other split block must be written with a format version older
    /// binaries reject.
    #[serde(default)]
    pub column_groups: Vec<ColumnGroupFileMeta>,
    pub compression: Compression,

    // block create_on
    pub create_on: Option<DateTime<Utc>>,
}

/// Byte range `[offset, offset + len)` within a marks file.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, FrozenAPI)]
pub struct BytesRange {
    pub offset: u64,
    pub len: u64,
}

/// Marks file location and column-chunk ranges.
///
/// Names are `m{i}` for cluster-key mins, `g_{column_id}` for data-page offsets, and
/// `gbloom_{ver}_{off|len}_{column_id}` for Bloom payload ranges.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, FrozenAPI)]
pub struct GranuleIndexFileLayout {
    pub location: Location,
    pub size: u64,
    pub columns: HashMap<String, Vec<BytesRange>>,
}

/// Per-block mins and offsets file layouts. `mins` is absent for offset-only indexes.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, FrozenAPI)]
pub struct GranuleIndexLayout {
    pub granule_rows: u32,
    pub mins: Option<GranuleIndexFileLayout>,
    pub offsets: GranuleIndexFileLayout,
}

impl GranuleIndexLayout {
    pub fn size(&self) -> u64 {
        self.mins.as_ref().map_or(0, |mins| mins.size) + self.offsets.size
    }
}

impl BlockMeta {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        row_count: u64,
        block_size: u64,
        file_size: u64,
        col_stats: HashMap<ColumnId, ColumnStatistics>,
        col_metas: HashMap<ColumnId, ColumnMeta>,
        cluster_stats: Option<ClusterStatistics>,
        location: Location,
        bloom_filter_index_location: Option<Location>,
        bloom_filter_index_size: u64,
        inverted_index_size: Option<u64>,
        ngram_filter_index_size: Option<u64>,
        vector_index_size: Option<u64>,
        vector_index_location: Option<Location>,
        spatial_index_size: Option<u64>,
        spatial_index_location: Option<Location>,
        spatial_stats: Option<HashMap<ColumnId, SpatialStatistics>>,
        virtual_block_meta: Option<VirtualBlockMeta>,
        compression: Compression,
        create_on: Option<DateTime<Utc>>,
    ) -> Self {
        Self {
            row_count,
            block_size,
            file_size,
            col_stats,
            col_metas,
            cluster_stats,
            partition_stats: None,
            location,
            bloom_filter_index_location,
            bloom_filter_index_size,
            inverted_index_size,
            inverted_index_metas: Some(Vec::new()),
            ngram_filter_index_size,
            vector_index_size,
            vector_index_location,
            vector_index_metas: None,
            spatial_index_size,
            spatial_index_location,
            spatial_stats,

            granule_index: None,

            vector_stats: None,
            packed_vector_stats: None,
            virtual_path_statistics: None,
            column_groups: Vec::new(),
            virtual_block_meta,
            compression,
            create_on,
        }
    }

    /// Returns metadata for the named inverted index.
    ///
    /// The entries are expected to be sorted by `index_name` and unique.
    pub fn inverted_index_meta(&self, index_name: &str) -> Option<&BlockIndexMeta> {
        let metas = self.inverted_index_metas.as_ref()?;
        metas
            .binary_search_by(|meta| meta.index_name.as_str().cmp(index_name))
            .ok()
            .map(|index| &metas[index])
    }

    pub fn vector_index_meta(&self, index_name: &str) -> Option<&BlockIndexMeta> {
        let metas = self.vector_index_metas.as_ref()?;
        metas
            .binary_search_by(|meta| meta.index_name.as_str().cmp(index_name))
            .ok()
            .map(|index| &metas[index])
    }

    /// The file of vector index `index_name` at `index_version`.
    pub fn vector_index_file(
        &self,
        index_name: &str,
        index_version: &str,
    ) -> Option<IndexFileLocation> {
        IndexFileLocation::select(
            self.vector_index_location.as_ref(),
            self.vector_index_metas.as_deref(),
            index_name,
            index_version,
        )
    }

    pub fn compression(&self) -> Compression {
        self.compression
    }

    /// Rows, uncompressed bytes and file bytes of the block.
    pub fn size(&self) -> BlockSize {
        BlockSize::new(
            self.row_count as usize,
            self.block_size as usize,
            self.file_size as usize,
        )
    }

    /// The vector statistics of `column_id` for `distance_type`, packed or legacy.
    pub fn vector_column_statistics(
        &self,
        column_id: ColumnId,
        distance_type: VectorDistanceType,
    ) -> Option<VectorColumnStatistics> {
        let key = (column_id, distance_type);
        if let Some(stats) = self.packed_vector_stats.as_ref().and_then(|s| s.get(&key)) {
            return Some(stats.unpack());
        }
        self.vector_stats.as_ref()?.get(&key).cloned()
    }

    /// Packed statistics of `column_id` for `distance_type`: only blocks written by
    /// the k-means recluster of this version have them.
    pub fn packed_vector_column_statistics(
        &self,
        column_id: ColumnId,
        distance_type: VectorDistanceType,
    ) -> Option<VectorColumnStatistics> {
        self.packed_vector_stats
            .as_ref()?
            .get(&(column_id, distance_type))
            .map(|stats| stats.unpack())
    }

    /// All the vector statistics, packed or legacy.
    pub fn all_vector_column_statistics(&self) -> StatisticsOfVectorColumns {
        let mut stats = self.vector_stats.clone().unwrap_or_default();
        for (key, packed) in self.packed_vector_stats.iter().flatten() {
            stats.insert(*key, packed.unpack());
        }
        stats
    }

    /// Sets the vector statistics, packed where they can be.
    pub fn set_vector_column_statistics(&mut self, stats: Option<StatisticsOfVectorColumns>) {
        (self.packed_vector_stats, self.vector_stats) = pack_vector_statistics(stats);
    }

    /// Unified 4-state view over persisted virtual-column metadata.
    #[inline]
    pub fn virtual_state(&self) -> BlockVirtualState<'_> {
        match (&self.virtual_block_meta, &self.virtual_path_statistics) {
            (Some(meta), path_statistics) => BlockVirtualState::Sidecar {
                meta,
                path_statistics: path_statistics.as_ref(),
            },
            (None, Some(stats)) if stats.is_empty() => BlockVirtualState::EmptyPaths,
            (None, Some(stats)) => BlockVirtualState::PathStatsOnly(stats),
            (None, None) => BlockVirtualState::Uninspected,
        }
    }

    /// Whether all Variant sources in this block have been authoritatively scanned
    /// and confirmed to contain zero extractable JSON object paths (`S1`).
    #[inline]
    pub fn has_authoritative_empty_virtual_paths(&self) -> bool {
        matches!(self.virtual_state(), BlockVirtualState::EmptyPaths)
    }

    /// Clears persisted virtual sidecar and path statistics when any rewritten
    /// leaf column belongs to a `Variant` field (`S1`/`S2`/`S3` -> `S0`).
    pub fn invalidate_virtual_metadata_if_variant_rewritten(
        &mut self,
        schema: &TableSchema,
        rewritten_leaf_ids: &HashSet<ColumnId>,
    ) -> bool {
        let touches_variant = schema.fields().iter().any(|f| {
            f.data_type().remove_nullable() == TableDataType::Variant
                && f.leaf_column_ids()
                    .iter()
                    .any(|id| rewritten_leaf_ids.contains(id))
        });
        if touches_variant {
            self.virtual_block_meta = None;
            self.virtual_path_statistics = None;
        }
        touches_variant
    }

    /// Draft path statistics to carry over when a block is patched in place without
    /// re-running `VirtualColumnBuilder` (preserves `S1` when no `Variant` column changed).
    #[inline]
    pub fn retained_empty_draft_path_statistics(
        &self,
        touches_variant: bool,
        virtual_enabled: bool,
    ) -> Option<HashMap<ColumnId, DraftVirtualColumnPathStatistics>> {
        (virtual_enabled && !touches_variant && self.has_authoritative_empty_virtual_paths())
            .then(HashMap::new)
    }
}

/// Logical 4-state view over a block's persisted virtual-column metadata
/// (`virtual_block_meta` + `virtual_path_statistics`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlockVirtualState<'a> {
    /// `S0`: Never inspected for virtual paths (both fields `None`).
    Uninspected,
    /// `S1`: Authoritatively scanned and confirmed to contain zero extractable JSON object paths.
    EmptyPaths,
    /// `S2`: Path statistics collected on write, without a materialized sidecar.
    PathStatsOnly(&'a HashMap<ColumnId, VirtualColumnPathStatistics>),
    /// `S3`: Carries a sidecar reference (`virtual_block_meta`), with optional path statistics.
    Sidecar {
        meta: &'a VirtualBlockMeta,
        path_statistics: Option<&'a HashMap<ColumnId, VirtualColumnPathStatistics>>,
    },
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, FrozenAPI)]
pub struct ExtendedBlockMeta {
    pub block_meta: BlockMeta,
    pub draft_virtual_block_meta: Option<DraftVirtualBlockMeta>,
    pub column_hlls: Option<BlockHLLState>,
    #[serde(default)]
    pub column_top_n: Option<BlockTopN>,
}

#[typetag::serde(name = "extended_block_meta")]
impl BlockMetaInfo for ExtendedBlockMeta {
    fn equals(&self, info: &Box<dyn BlockMetaInfo>) -> bool {
        ExtendedBlockMeta::downcast_ref_from(info).is_some_and(|other| self == other)
    }

    fn clone_self(&self) -> Box<dyn BlockMetaInfo> {
        Box::new(self.clone())
    }
}

#[typetag::serde(name = "blockmeta")]
impl BlockMetaInfo for BlockMeta {
    fn equals(&self, info: &Box<dyn BlockMetaInfo>) -> bool {
        BlockMeta::downcast_ref_from(info).is_some_and(|other| self == other)
    }

    fn clone_self(&self) -> Box<dyn BlockMetaInfo> {
        Box::new(self.clone())
    }
}

impl SegmentInfo {
    pub fn from_v0(s: v0::SegmentInfo, fields: &[TableField]) -> Self {
        let summary = Statistics::from_v0(s.summary, fields);
        Self {
            // the is no version before v0, and no versions other then 0 can be converted into v0
            format_version: v0::SegmentInfo::VERSION,
            blocks: s
                .blocks
                .into_iter()
                .map(|b| Arc::new(BlockMeta::from_v0(&b, fields)))
                .collect::<_>(),
            summary,
        }
    }

    pub fn from_v1(s: v1::SegmentInfo, fields: &[TableField]) -> Self {
        let summary = Statistics::from_v0(s.summary, fields);
        Self {
            // NOTE: it is important to let the format_version return from here
            // carries the format_version of segment info being converted.
            format_version: s.format_version,
            blocks: s
                .blocks
                .into_iter()
                .map(|b| Arc::new(BlockMeta::from_v1(b.as_ref(), fields)))
                .collect::<_>(),
            summary,
        }
    }
}

#[derive(
    serde::Serialize, serde::Deserialize, Clone, Debug, Eq, PartialEq, EnumAsInner, FrozenAPI,
)]
pub enum ColumnMeta {
    Parquet(v0::ColumnMeta),
}

impl ColumnMeta {
    pub fn total_rows(&self) -> usize {
        match self {
            ColumnMeta::Parquet(v) => v.num_values as usize,
        }
    }

    pub fn offset_length(&self) -> (u64, u64) {
        match self {
            ColumnMeta::Parquet(v) => (v.offset, v.len),
        }
    }

    pub fn read_rows(&self, _range: Option<&Range<usize>>) -> u64 {
        match self {
            ColumnMeta::Parquet(v) => v.num_values,
        }
    }

    pub fn read_bytes(&self, _range: &Option<Range<usize>>) -> u64 {
        match self {
            ColumnMeta::Parquet(v) => v.len,
        }
    }
}

impl BlockMeta {
    pub fn from_v0(s: &v0::BlockMeta, fields: &[TableField]) -> Self {
        let col_stats = Statistics::convert_column_stats(&s.col_stats, fields);

        let col_metas = s
            .col_metas
            .iter()
            .map(|(k, v)| (*k, ColumnMeta::Parquet(v.clone())))
            .collect();

        Self {
            row_count: s.row_count,
            block_size: s.block_size,
            file_size: s.file_size,
            col_stats,
            col_metas,
            cluster_stats: None,
            partition_stats: None,
            location: (s.location.path.clone(), 0),
            bloom_filter_index_location: None,
            bloom_filter_index_size: 0,
            compression: Compression::Lz4,
            inverted_index_size: None,
            inverted_index_metas: None,
            vector_index_size: None,
            vector_index_location: None,
            vector_index_metas: None,
            spatial_index_size: None,
            spatial_index_location: None,
            spatial_stats: None,

            granule_index: None,

            vector_stats: None,
            packed_vector_stats: None,
            virtual_path_statistics: None,
            column_groups: Vec::new(),
            virtual_block_meta: None,
            create_on: None,
            ngram_filter_index_size: None,
        }
    }

    pub fn from_v1(s: &v1::BlockMeta, fields: &[TableField]) -> Self {
        let col_stats = Statistics::convert_column_stats(&s.col_stats, fields);
        let col_metas = s
            .col_metas
            .iter()
            .map(|(k, v)| (*k, ColumnMeta::Parquet(v.clone())))
            .collect();

        Self {
            row_count: s.row_count,
            block_size: s.block_size,
            file_size: s.file_size,
            col_stats,
            col_metas,
            cluster_stats: None,
            partition_stats: None,
            location: s.location.clone(),
            bloom_filter_index_location: s.bloom_filter_index_location.clone(),
            bloom_filter_index_size: s.bloom_filter_index_size,
            compression: s.compression,
            inverted_index_size: None,
            inverted_index_metas: None,
            vector_index_size: None,
            vector_index_location: None,
            vector_index_metas: None,
            spatial_index_size: None,
            spatial_index_location: None,
            spatial_stats: None,

            granule_index: None,

            vector_stats: None,
            packed_vector_stats: None,
            virtual_path_statistics: None,
            column_groups: Vec::new(),
            virtual_block_meta: None,
            create_on: None,
            ngram_filter_index_size: None,
        }
    }
}

impl From<(v1::SegmentInfo, &[TableField])> for SegmentInfo {
    fn from((v, fields): (v1::SegmentInfo, &[TableField])) -> Self {
        SegmentInfo::from_v1(v, fields)
    }
}

impl From<(v0::SegmentInfo, &[TableField])> for SegmentInfo {
    fn from((v, fields): (v0::SegmentInfo, &[TableField])) -> Self {
        SegmentInfo::from_v0(v, fields)
    }
}

/// Vector statistics by column and distance type, packed (`V` is
/// `PackedVectorColumnStatistics`) or legacy.
type VectorStatsMap<V> = HashMap<(ColumnId, VectorDistanceType), V>;

// JSON needs key/value sequences for tuple keys; binary metadata keeps its native map encoding.
fn serialize_vector_stats<S, V>(
    stats: &Option<VectorStatsMap<V>>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error>
where
    S: Serializer,
    V: Serialize,
{
    if !serializer.is_human_readable() {
        return stats.serialize(serializer);
    }
    let entries = stats.as_ref().map(|stats| stats.iter().collect::<Vec<_>>());
    entries.serialize(serializer)
}

fn deserialize_vector_stats<'de, D, V>(
    deserializer: D,
) -> std::result::Result<Option<VectorStatsMap<V>>, D::Error>
where
    D: Deserializer<'de>,
    V: Deserialize<'de>,
{
    if !deserializer.is_human_readable() {
        return Option::<VectorStatsMap<V>>::deserialize(deserializer);
    }
    let entries: Option<Vec<((ColumnId, VectorDistanceType), V)>> =
        Deserialize::deserialize(deserializer)?;
    Ok(entries.map(|entries| entries.into_iter().collect()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_virtual_state_transitions_and_retention() {
        let mut bm = BlockMeta::new(
            4,
            64,
            64,
            HashMap::new(),
            HashMap::new(),
            None,
            ("1/_b/b.parquet".to_string(), 0),
            None,
            0,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Compression::Lz4,
            None,
        );
        assert_eq!(bm.virtual_state(), BlockVirtualState::Uninspected);
        assert!(!bm.has_authoritative_empty_virtual_paths());
        assert!(
            bm.retained_empty_draft_path_statistics(false, true)
                .is_none()
        );

        bm.virtual_path_statistics = Some(HashMap::new());
        assert_eq!(bm.virtual_state(), BlockVirtualState::EmptyPaths);
        assert!(bm.has_authoritative_empty_virtual_paths());
        assert_eq!(
            bm.retained_empty_draft_path_statistics(false, true),
            Some(HashMap::new())
        );
        assert!(
            bm.retained_empty_draft_path_statistics(true, true)
                .is_none()
        );
        assert!(
            bm.retained_empty_draft_path_statistics(false, false)
                .is_none()
        );

        let schema = TableSchema::new(vec![
            TableField::new("tag", TableDataType::String),
            TableField::new("payload", TableDataType::Variant),
        ]);
        let tag_id = schema.fields()[0].column_id();
        let payload_id = schema.fields()[1].column_id();
        assert!(
            !bm.invalidate_virtual_metadata_if_variant_rewritten(&schema, &HashSet::from([tag_id]))
        );
        assert_eq!(bm.virtual_state(), BlockVirtualState::EmptyPaths);

        assert!(bm.invalidate_virtual_metadata_if_variant_rewritten(
            &schema,
            &HashSet::from([payload_id]),
        ));
        assert_eq!(bm.virtual_state(), BlockVirtualState::Uninspected);
    }
}
