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

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use databend_common_catalog::plan::VirtualColumnLayout;
use databend_common_catalog::plan::VirtualColumnPath;
use databend_common_column::buffer::Buffer;
use databend_common_column::types::months_days_micros;
use databend_common_column::types::timestamp_tz;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::Column;
use databend_common_expression::ColumnBuilder;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::TableSchemaRef;
use databend_common_expression::TableSchemaRefExt;
use databend_common_expression::conversion::number_common_type;
use databend_common_expression::infer_schema_type;
use databend_common_expression::types::DataType;
use databend_common_expression::types::Decimal;
use databend_common_expression::types::DecimalScalar;
use databend_common_expression::types::DecimalSize;
use databend_common_expression::types::F64;
use databend_common_expression::types::MutableBitmap;
use databend_common_expression::types::NumberColumn;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::NumberScalar;
use databend_common_expression::types::array::ArrayColumn;
use databend_common_expression::types::binary::BinaryColumnBuilder;
use databend_common_expression::types::i256;
use databend_common_expression::types::string::StringColumnBuilder;
use databend_common_functions::BUILTIN_FUNCTIONS;
use databend_storages_common_blocks::SerializedParquet;
use databend_storages_common_blocks::blocks_to_parquet_with_stats;
use databend_storages_common_index::Index;
use databend_storages_common_index::RangeIndex;
use databend_storages_common_index::VirtualColumnNameIndex;
use databend_storages_common_index::VirtualColumnNode;
use databend_storages_common_index::VirtualColumnSharedColumnIdMap;
use databend_storages_common_index::VirtualColumnSharedDataType;
use databend_storages_common_table_meta::meta::ColumnStatistics;
use databend_storages_common_table_meta::meta::DraftVirtualBlockMeta;
use databend_storages_common_table_meta::meta::DraftVirtualColumnBlockMeta;
use databend_storages_common_table_meta::meta::DraftVirtualColumnMeta;
use databend_storages_common_table_meta::meta::DraftVirtualColumnPathStatistics;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::StatisticsOfColumns;
use databend_storages_common_table_meta::meta::VirtualColumnMeta;
use databend_storages_common_table_meta::meta::VirtualColumnPhysicalType;
use jsonb::keypath::OwnedKeyPath;
use jsonb::keypath::OwnedKeyPaths;
use log::info;
use parquet::file::metadata::KeyValue;
use parquet::file::metadata::ParquetMetaData;

use crate::MAX_VIRTUAL_COLUMN_DIRECT_COLUMNS;
use crate::MAX_VIRTUAL_COLUMN_PATH_STATISTICS;
use crate::index::VIRTUAL_COLUMN_NODES_KEY;
use crate::index::VIRTUAL_COLUMN_SHARED_COLUMN_IDS_KEY;
use crate::index::encode_compact_virtual_column_nodes;
use crate::index::encode_compact_virtual_column_shared_ids;
use crate::index::encode_compact_virtual_column_string_table;
use crate::io::TableMetaLocationGenerator;
use crate::io::VirtualColumnLayoutPolicy;
use crate::io::write::WriteSettings;
use crate::io::write::jsonb_path_trie::EXTENSION_BINARY;
use crate::io::write::jsonb_path_trie::EXTENSION_DATE;
use crate::io::write::jsonb_path_trie::EXTENSION_INTERVAL;
use crate::io::write::jsonb_path_trie::EXTENSION_TAG;
use crate::io::write::jsonb_path_trie::EXTENSION_TIMESTAMP;
use crate::io::write::jsonb_path_trie::EXTENSION_TIMESTAMP_NTZ;
use crate::io::write::jsonb_path_trie::EXTENSION_TIMESTAMP_TZ;
use crate::io::write::jsonb_path_trie::JsonbPathTrie;
use crate::io::write::jsonb_path_trie::NUMBER_DECIMAL;
use crate::io::write::jsonb_path_trie::NUMBER_FLOAT;
use crate::io::write::jsonb_path_trie::NUMBER_INF;
use crate::io::write::jsonb_path_trie::NUMBER_INT;
use crate::io::write::jsonb_path_trie::NUMBER_NAN;
use crate::io::write::jsonb_path_trie::NUMBER_NEG_INF;
use crate::io::write::jsonb_path_trie::NUMBER_TAG;
use crate::io::write::jsonb_path_trie::NUMBER_UINT;
use crate::io::write::jsonb_path_trie::NUMBER_ZERO;
use crate::io::write::jsonb_path_trie::RawJsonbLeaf;
use crate::io::write::jsonb_path_trie::SCALAR_CONTAINER_TAG;
use crate::io::write::jsonb_path_trie::STRING_TAG;
use crate::io::write::jsonb_path_trie::visit_raw_jsonb_object_leaves;
use crate::io::write::stream::ColumnNDVEstimatorOps;
use crate::io::write::stream::ColumnStatsOps;
use crate::io::write::stream::create_column_ndv_estimator;
use crate::io::write::stream::create_column_stats_builder;

const DEFAULT_VIRTUAL_COLUMN_NUMBER: usize = 32;

const JSONB_NULL_BYTES: [u8; 8] = [0x20, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00];
const JSONB_FALSE_BYTES: [u8; 8] = [0x20, 0x00, 0x00, 0x00, 0x30, 0x00, 0x00, 0x00];
const JSONB_TRUE_BYTES: [u8; 8] = [0x20, 0x00, 0x00, 0x00, 0x40, 0x00, 0x00, 0x00];

#[derive(Debug, Clone)]
pub struct VirtualColumnState {
    pub data: opendal::Buffer,
    pub draft_virtual_block_meta: DraftVirtualBlockMeta,
}

#[derive(Clone, Default)]
pub enum VirtualColumnBuildMode {
    /// Classify paths from the data collected for each output block.
    #[default]
    Auto,
    /// Reproduce a prescribed layout, for example during repair/refresh.
    Exact(Arc<VirtualColumnLayout>),
    /// Use a layout selected from multiple input blocks during compaction/recluster.
    Adaptive(Arc<VirtualColumnLayout>),
}

impl VirtualColumnBuildMode {
    fn layout(&self) -> Option<&VirtualColumnLayout> {
        match self {
            Self::Auto => None,
            Self::Exact(layout) | Self::Adaptive(layout) => Some(layout),
        }
    }
}

/// Compact 24-byte `Copy` cell representation referencing the pinned input
/// `BinaryColumn` buffers zero-copy for strings, binaries, and nested JSONB
/// containers (arrays and empty objects).
#[derive(Clone, Copy, Debug)]
enum TapeEntry {
    Null,
    Bool(bool),
    Int64(i64),
    UInt64(u64),
    Float64(f64),
    Decimal64 { value: i64, scale: u8 },
    Date(i32),
    Timestamp(i64),
    TimestampTz { value: i64, offset: i32 },
    TimestampNtz(i64),
    String { buf_idx: u32, offset: u64, len: u32 },
    Binary { buf_idx: u32, offset: u64, len: u32 },
    RawJsonb { buf_idx: u32, offset: u64, len: u32 },
    Rare(u32),
}

#[derive(Clone, Copy, Debug)]
enum RareScalar {
    Decimal128 { value: i128, scale: u8 },
    Decimal256 { value: i256, scale: u8 },
    Interval { months: i32, days: i32, micros: i64 },
}

#[derive(Clone, Debug, Default)]
enum InferredTypeState {
    #[default]
    Empty,
    Valid(DataType),
    Conflict,
}

impl InferredTypeState {
    #[inline]
    fn observe(&mut self, data_type: DataType) {
        if matches!(data_type, DataType::Null) {
            return;
        }
        match self {
            Self::Empty => {
                if matches!(data_type, DataType::Variant) {
                    *self = Self::Conflict;
                } else {
                    *self = Self::Valid(data_type);
                }
            }
            Self::Valid(current) => {
                if *current == data_type {
                    return;
                }
                if matches!(data_type, DataType::Variant) {
                    *self = Self::Conflict;
                    return;
                }
                match VirtualColumnBuilder::merge_virtual_data_types(current.clone(), data_type) {
                    Some(merged) => *current = merged,
                    None => *self = Self::Conflict,
                }
            }
            Self::Conflict => {}
        }
    }

    fn physical_type(&self, has_json_null: bool) -> VirtualColumnPhysicalType {
        if has_json_null {
            // Nullable typed columns cannot distinguish an absent path from an
            // explicit JSON null. Jsonb preserves missing, JSON null, and value.
            return VirtualColumnPhysicalType::Jsonb;
        }
        match self {
            Self::Valid(dt) => {
                data_type_to_physical_type(dt).unwrap_or(VirtualColumnPhysicalType::Jsonb)
            }
            Self::Empty | Self::Conflict => VirtualColumnPhysicalType::Jsonb,
        }
    }
}

#[derive(Clone, Debug, Default)]
struct PathTape {
    rows: Vec<u32>,
    entries: Vec<TapeEntry>,
    type_state: InferredTypeState,
    has_json_null: bool,
}

impl PathTape {
    #[inline]
    fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    #[inline]
    fn len(&self) -> usize {
        self.rows.len()
    }

    #[inline]
    fn push(&mut self, row: u32, entry: TapeEntry, inferred_type: Option<DataType>) {
        self.rows.push(row);
        self.entries.push(entry);
        match inferred_type {
            None => self.has_json_null = true,
            Some(dt) => self.type_state.observe(dt),
        }
    }
}

#[derive(Clone)]
pub struct VirtualColumnBuilder {
    variant_fields: Vec<TableField>,
    variant_offsets: Vec<usize>,
    source_tries: Vec<JsonbPathTrie>,
    source_tapes: Vec<Vec<PathTape>>,
    /// Reference-counted raw `BinaryColumn` buffers pinned across `add_block`
    /// calls (`O(1)` `Arc` increment, zero byte copy).
    source_buffers: Vec<Buffer<u8>>,
    rare_scalars: Vec<RareScalar>,
    total_rows: usize,
    mode: VirtualColumnBuildMode,
    max_path_statistics: usize,
    max_direct_columns: usize,
}

impl VirtualColumnBuilder {
    pub fn try_create(
        schema: TableSchemaRef,
        policy: VirtualColumnLayoutPolicy,
    ) -> Result<VirtualColumnBuilder> {
        let mut variant_fields = Vec::new();
        let mut variant_offsets = Vec::new();
        for (i, field) in schema.fields.iter().enumerate() {
            if field.data_type().remove_nullable() == TableDataType::Variant {
                variant_fields.push(field.clone());
                variant_offsets.push(i);
            }
        }
        if variant_fields.is_empty() {
            return Err(ErrorCode::VirtualColumnError(
                "Virtual column only support variant type, but this table don't have variant type fields",
            ));
        }
        let source_count = variant_fields.len();
        let source_tries = (0..source_count)
            .map(|_| JsonbPathTrie::with_capacity(DEFAULT_VIRTUAL_COLUMN_NUMBER))
            .collect();
        let source_tapes = (0..source_count)
            .map(|_| Vec::with_capacity(DEFAULT_VIRTUAL_COLUMN_NUMBER))
            .collect();

        Ok(VirtualColumnBuilder {
            variant_offsets,
            variant_fields,
            source_tries,
            source_tapes,
            source_buffers: Vec::new(),
            rare_scalars: Vec::new(),
            total_rows: 0,
            mode: VirtualColumnBuildMode::Auto,
            max_path_statistics: if policy.max_path_statistics == 0 {
                MAX_VIRTUAL_COLUMN_PATH_STATISTICS
            } else {
                policy
                    .max_path_statistics
                    .min(MAX_VIRTUAL_COLUMN_PATH_STATISTICS)
            },
            max_direct_columns: if policy.max_direct_columns == 0 {
                MAX_VIRTUAL_COLUMN_DIRECT_COLUMNS
            } else {
                policy
                    .max_direct_columns
                    .min(MAX_VIRTUAL_COLUMN_DIRECT_COLUMNS)
            },
        })
    }

    pub fn with_exact_layout(mut self, layout: Arc<VirtualColumnLayout>) -> Self {
        self.mode = VirtualColumnBuildMode::Exact(layout);
        self
    }

    pub fn with_adaptive_layout(mut self, layout: Arc<VirtualColumnLayout>) -> Self {
        self.mode = VirtualColumnBuildMode::Adaptive(layout);
        self
    }

    pub fn add_block(&mut self, block: &DataBlock) -> Result<()> {
        let num_rows = block.num_rows();
        if num_rows == 0 {
            return Ok(());
        }

        let mut row_leaves: Vec<(u32, RawJsonbLeaf)> = Vec::with_capacity(64);

        for source_idx in 0..self.variant_offsets.len() {
            let offset = self.variant_offsets[source_idx];
            let entry = block.get_by_offset(offset);

            let fast_bin = match entry {
                BlockEntry::Column(Column::Variant(bin)) => Some((bin, None)),
                BlockEntry::Column(Column::Nullable(inner)) => match inner.column() {
                    Column::Variant(bin) => Some((bin, Some(inner.validity()))),
                    _ => None,
                },
                _ => None,
            };

            if let Some((bin, validity)) = fast_bin {
                let buf_idx = self.source_buffers.len() as u32;
                self.source_buffers.push(bin.data().clone());
                let data = bin.data().as_slice();
                let offsets = bin.offsets().as_slice();

                for row in 0..num_rows {
                    if let Some(v) = validity
                        && !v.get_bit(row)
                    {
                        continue;
                    }
                    let row_start = offsets[row] as usize;
                    let row_end = offsets[row + 1] as usize;
                    let row_bytes = &data[row_start..row_end];
                    let abs_row = (self.total_rows + row) as u32;
                    self.extract_one_row(
                        source_idx,
                        abs_row,
                        buf_idx,
                        row_start as u64,
                        row_bytes,
                        &mut row_leaves,
                    );
                }
            } else {
                // Fallback for Const / Encoded columns: stage non-null row slices once.
                let mut staged = Vec::new();
                let mut row_ranges = Vec::with_capacity(num_rows);
                for row in 0..num_rows {
                    let val = unsafe { entry.index_unchecked(row) };
                    if let ScalarRef::Variant(jsonb_bytes) = val {
                        let start = staged.len();
                        staged.extend_from_slice(jsonb_bytes);
                        row_ranges.push((row, start, staged.len()));
                    }
                }
                if !row_ranges.is_empty() {
                    let staged_buf = Buffer::from(staged);
                    let buf_idx = self.source_buffers.len() as u32;
                    self.source_buffers.push(staged_buf.clone());
                    let data = staged_buf.as_slice();
                    for (row, start, end) in row_ranges {
                        let abs_row = (self.total_rows + row) as u32;
                        self.extract_one_row(
                            source_idx,
                            abs_row,
                            buf_idx,
                            start as u64,
                            &data[start..end],
                            &mut row_leaves,
                        );
                    }
                }
            }
        }

        self.total_rows += num_rows;
        Ok(())
    }

    #[inline]
    fn extract_one_row(
        &mut self,
        source_idx: usize,
        abs_row: u32,
        buf_idx: u32,
        row_base_offset: u64,
        row_bytes: &[u8],
        row_leaves: &mut Vec<(u32, RawJsonbLeaf)>,
    ) {
        row_leaves.clear();
        let trie = &mut self.source_tries[source_idx];
        if visit_raw_jsonb_object_leaves(row_bytes, trie, |path_id, leaf| {
            row_leaves.push((path_id, leaf));
        })
        .is_err()
        {
            // Values loaded with `disable_variant_check` may not be valid JSONB:
            // drop everything staged for this row without touching committed tapes.
            // Any path first seen in this row remains in the trie with an empty tape,
            // which every consumer skips.
            let num_paths = trie.num_paths();
            if self.source_tapes[source_idx].len() < num_paths {
                self.source_tapes[source_idx].resize_with(num_paths, PathTape::default);
            }
            row_leaves.clear();
            return;
        }

        let num_paths = trie.num_paths();
        let tapes = &mut self.source_tapes[source_idx];
        if tapes.len() < num_paths {
            tapes.resize_with(num_paths, PathTape::default);
        }

        for (path_id, leaf) in row_leaves.drain(..) {
            let (entry, dt) = match leaf {
                RawJsonbLeaf::Null => (TapeEntry::Null, None),
                RawJsonbLeaf::Bool(v) => (TapeEntry::Bool(v), Some(DataType::Boolean)),
                RawJsonbLeaf::Int64(v) => (
                    TapeEntry::Int64(v),
                    Some(DataType::Number(NumberDataType::Int64)),
                ),
                RawJsonbLeaf::UInt64(v) => (
                    TapeEntry::UInt64(v),
                    Some(DataType::Number(NumberDataType::UInt64)),
                ),
                RawJsonbLeaf::Float64(v) => (
                    TapeEntry::Float64(v),
                    Some(DataType::Number(NumberDataType::Float64)),
                ),
                RawJsonbLeaf::Decimal64 { value, scale } => (
                    TapeEntry::Decimal64 { value, scale },
                    Some(DataType::Decimal(DecimalSize::new_unchecked(
                        i64::MAX_PRECISION,
                        scale,
                    ))),
                ),
                RawJsonbLeaf::Decimal128 { value, scale } => {
                    let idx = self.rare_scalars.len() as u32;
                    self.rare_scalars
                        .push(RareScalar::Decimal128 { value, scale });
                    (
                        TapeEntry::Rare(idx),
                        Some(DataType::Decimal(DecimalSize::new_unchecked(
                            i128::MAX_PRECISION,
                            scale,
                        ))),
                    )
                }
                RawJsonbLeaf::Decimal256 { value, scale } => {
                    let idx = self.rare_scalars.len() as u32;
                    self.rare_scalars
                        .push(RareScalar::Decimal256 { value, scale });
                    (
                        TapeEntry::Rare(idx),
                        Some(DataType::Decimal(DecimalSize::new_unchecked(
                            i256::MAX_PRECISION,
                            scale,
                        ))),
                    )
                }
                RawJsonbLeaf::String { rel_offset, len } => (
                    TapeEntry::String {
                        buf_idx,
                        offset: row_base_offset + rel_offset as u64,
                        len,
                    },
                    Some(DataType::String),
                ),
                RawJsonbLeaf::Binary { rel_offset, len } => (
                    TapeEntry::Binary {
                        buf_idx,
                        offset: row_base_offset + rel_offset as u64,
                        len,
                    },
                    Some(DataType::Binary),
                ),
                RawJsonbLeaf::Date(v) => (TapeEntry::Date(v), Some(DataType::Date)),
                RawJsonbLeaf::Timestamp(v) => (TapeEntry::Timestamp(v), Some(DataType::Timestamp)),
                RawJsonbLeaf::TimestampTz { value, offset } => (
                    TapeEntry::TimestampTz { value, offset },
                    Some(DataType::TimestampTz),
                ),
                RawJsonbLeaf::TimestampNtz(v) => {
                    (TapeEntry::TimestampNtz(v), Some(DataType::Variant))
                }
                RawJsonbLeaf::Interval {
                    months,
                    days,
                    micros,
                } => {
                    let idx = self.rare_scalars.len() as u32;
                    self.rare_scalars.push(RareScalar::Interval {
                        months,
                        days,
                        micros,
                    });
                    (TapeEntry::Rare(idx), Some(DataType::Interval))
                }
                RawJsonbLeaf::RawContainer { rel_offset, len } => (
                    TapeEntry::RawJsonb {
                        buf_idx,
                        offset: row_base_offset + rel_offset as u64,
                        len,
                    },
                    Some(DataType::Variant),
                ),
            };
            tapes[path_id as usize].push(abs_row, entry, dt);
        }
    }

    #[inline]
    fn slice_bytes(source_buffers: &[Buffer<u8>], buf_idx: u32, offset: u64, len: u32) -> &[u8] {
        let start = offset as usize;
        let end = start + len as usize;
        &source_buffers[buf_idx as usize].as_slice()[start..end]
    }

    #[inline]
    fn slice_str(source_buffers: &[Buffer<u8>], buf_idx: u32, offset: u64, len: u32) -> &str {
        let bytes = Self::slice_bytes(source_buffers, buf_idx, offset, len);
        // SAFETY: Validated as UTF-8 when pushing `RawJsonbLeaf::String`.
        unsafe { std::str::from_utf8_unchecked(bytes) }
    }

    /// Writes `entry` directly into `builder` as top-level JSONB bytes with zero
    /// intermediate heap allocations or DOM conversions.
    #[inline]
    fn put_entry_as_jsonb_bytes(
        builder: &mut BinaryColumnBuilder,
        entry: TapeEntry,
        source_buffers: &[Buffer<u8>],
        rare_scalars: &[RareScalar],
    ) {
        let mut stack = [0u8; 48];
        stack[0..4].copy_from_slice(&SCALAR_CONTAINER_TAG.to_be_bytes());

        match entry {
            TapeEntry::RawJsonb {
                buf_idx,
                offset,
                len,
            } => {
                builder.put_slice(Self::slice_bytes(source_buffers, buf_idx, offset, len));
            }
            TapeEntry::Null => {
                builder.put_slice(&JSONB_NULL_BYTES);
            }
            TapeEntry::Bool(false) => {
                builder.put_slice(&JSONB_FALSE_BYTES);
            }
            TapeEntry::Bool(true) => {
                builder.put_slice(&JSONB_TRUE_BYTES);
            }
            TapeEntry::String {
                buf_idx,
                offset,
                len,
            } => {
                let jentry = STRING_TAG | len;
                stack[4..8].copy_from_slice(&jentry.to_be_bytes());
                builder.put_slice(&stack[0..8]);
                builder.put_slice(Self::slice_bytes(source_buffers, buf_idx, offset, len));
            }
            TapeEntry::Binary {
                buf_idx,
                offset,
                len,
            } => {
                let jentry = EXTENSION_TAG | (len + 1);
                stack[4..8].copy_from_slice(&jentry.to_be_bytes());
                stack[8] = EXTENSION_BINARY;
                builder.put_slice(&stack[0..9]);
                builder.put_slice(Self::slice_bytes(source_buffers, buf_idx, offset, len));
            }
            TapeEntry::Int64(v) => {
                let payload_len = if v == 0 {
                    stack[8] = NUMBER_ZERO;
                    1usize
                } else if v >= i8::MIN as i64 && v <= i8::MAX as i64 {
                    stack[8] = NUMBER_INT;
                    stack[9] = v as i8 as u8;
                    2
                } else if v >= i16::MIN as i64 && v <= i16::MAX as i64 {
                    stack[8] = NUMBER_INT;
                    stack[9..11].copy_from_slice(&(v as i16).to_be_bytes());
                    3
                } else if v >= i32::MIN as i64 && v <= i32::MAX as i64 {
                    stack[8] = NUMBER_INT;
                    stack[9..13].copy_from_slice(&(v as i32).to_be_bytes());
                    5
                } else {
                    stack[8] = NUMBER_INT;
                    stack[9..17].copy_from_slice(&v.to_be_bytes());
                    9
                };
                stack[4..8].copy_from_slice(&(NUMBER_TAG | payload_len as u32).to_be_bytes());
                builder.put_slice(&stack[0..8 + payload_len]);
            }
            TapeEntry::UInt64(v) => {
                let payload_len = if v == 0 {
                    stack[8] = NUMBER_ZERO;
                    1usize
                } else if v <= u8::MAX as u64 {
                    stack[8] = NUMBER_UINT;
                    stack[9] = v as u8;
                    2
                } else if v <= u16::MAX as u64 {
                    stack[8] = NUMBER_UINT;
                    stack[9..11].copy_from_slice(&(v as u16).to_be_bytes());
                    3
                } else if v <= u32::MAX as u64 {
                    stack[8] = NUMBER_UINT;
                    stack[9..13].copy_from_slice(&(v as u32).to_be_bytes());
                    5
                } else {
                    stack[8] = NUMBER_UINT;
                    stack[9..17].copy_from_slice(&v.to_be_bytes());
                    9
                };
                stack[4..8].copy_from_slice(&(NUMBER_TAG | payload_len as u32).to_be_bytes());
                builder.put_slice(&stack[0..8 + payload_len]);
            }
            TapeEntry::Float64(v) => {
                let payload_len = if v.is_nan() {
                    stack[8] = NUMBER_NAN;
                    1usize
                } else if v.is_infinite() {
                    stack[8] = if v.is_sign_negative() {
                        NUMBER_NEG_INF
                    } else {
                        NUMBER_INF
                    };
                    1
                } else {
                    stack[8] = NUMBER_FLOAT;
                    stack[9..17].copy_from_slice(&v.to_be_bytes());
                    9
                };
                stack[4..8].copy_from_slice(&(NUMBER_TAG | payload_len as u32).to_be_bytes());
                builder.put_slice(&stack[0..8 + payload_len]);
            }
            TapeEntry::Decimal64 { value, scale } => {
                stack[4..8].copy_from_slice(&(NUMBER_TAG | 10).to_be_bytes());
                stack[8] = NUMBER_DECIMAL;
                stack[9..17].copy_from_slice(&value.to_be_bytes());
                stack[17] = scale;
                builder.put_slice(&stack[0..18]);
            }
            TapeEntry::Date(v) => {
                stack[4..8].copy_from_slice(&(EXTENSION_TAG | 5).to_be_bytes());
                stack[8] = EXTENSION_DATE;
                stack[9..13].copy_from_slice(&v.to_be_bytes());
                builder.put_slice(&stack[0..13]);
            }
            TapeEntry::Timestamp(v) => {
                stack[4..8].copy_from_slice(&(EXTENSION_TAG | 9).to_be_bytes());
                stack[8] = EXTENSION_TIMESTAMP;
                stack[9..17].copy_from_slice(&v.to_be_bytes());
                builder.put_slice(&stack[0..17]);
            }
            TapeEntry::TimestampTz { value, offset } => {
                stack[4..8].copy_from_slice(&(EXTENSION_TAG | 13).to_be_bytes());
                stack[8] = EXTENSION_TIMESTAMP_TZ;
                stack[9..17].copy_from_slice(&value.to_be_bytes());
                stack[17..21].copy_from_slice(&offset.to_be_bytes());
                builder.put_slice(&stack[0..21]);
            }
            TapeEntry::TimestampNtz(v) => {
                stack[4..8].copy_from_slice(&(EXTENSION_TAG | 9).to_be_bytes());
                stack[8] = EXTENSION_TIMESTAMP_NTZ;
                stack[9..17].copy_from_slice(&v.to_be_bytes());
                builder.put_slice(&stack[0..17]);
            }
            TapeEntry::Rare(idx) => match rare_scalars[idx as usize] {
                RareScalar::Decimal128 { value, scale } => {
                    stack[4..8].copy_from_slice(&(NUMBER_TAG | 18).to_be_bytes());
                    stack[8] = NUMBER_DECIMAL;
                    stack[9..25].copy_from_slice(&value.to_be_bytes());
                    stack[25] = scale;
                    builder.put_slice(&stack[0..26]);
                }
                RareScalar::Decimal256 { value, scale } => {
                    stack[4..8].copy_from_slice(&(NUMBER_TAG | 34).to_be_bytes());
                    stack[8] = NUMBER_DECIMAL;
                    stack[9..41].copy_from_slice(&value.0.to_be_bytes());
                    stack[41] = scale;
                    builder.put_slice(&stack[0..42]);
                }
                RareScalar::Interval {
                    months,
                    days,
                    micros,
                } => {
                    stack[4..8].copy_from_slice(&(EXTENSION_TAG | 17).to_be_bytes());
                    stack[8] = EXTENSION_INTERVAL;
                    stack[9..13].copy_from_slice(&months.to_be_bytes());
                    stack[13..17].copy_from_slice(&days.to_be_bytes());
                    stack[17..25].copy_from_slice(&micros.to_be_bytes());
                    builder.put_slice(&stack[0..25]);
                }
            },
        }
    }

    fn entry_to_owned_scalar(
        entry: TapeEntry,
        source_buffers: &[Buffer<u8>],
        rare_scalars: &[RareScalar],
    ) -> Scalar {
        match entry {
            TapeEntry::Null => Scalar::Null,
            TapeEntry::Bool(v) => Scalar::Boolean(v),
            TapeEntry::Int64(v) => Scalar::Number(NumberScalar::Int64(v)),
            TapeEntry::UInt64(v) => Scalar::Number(NumberScalar::UInt64(v)),
            TapeEntry::Float64(v) => Scalar::Number(NumberScalar::Float64(v.into())),
            TapeEntry::Decimal64 { value, scale } => Scalar::Decimal(DecimalScalar::Decimal64(
                value,
                DecimalSize::new_unchecked(i64::MAX_PRECISION, scale),
            )),
            TapeEntry::Date(v) => Scalar::Date(v),
            TapeEntry::Timestamp(v) => Scalar::Timestamp(v),
            TapeEntry::TimestampTz { value, offset } => {
                Scalar::TimestampTz(timestamp_tz::new(value, offset))
            }
            TapeEntry::String {
                buf_idx,
                offset,
                len,
            } => Scalar::String(Self::slice_str(source_buffers, buf_idx, offset, len).to_owned()),
            TapeEntry::Binary {
                buf_idx,
                offset,
                len,
            } => Scalar::Binary(Self::slice_bytes(source_buffers, buf_idx, offset, len).to_vec()),
            TapeEntry::RawJsonb {
                buf_idx,
                offset,
                len,
            } => Scalar::Variant(Self::slice_bytes(source_buffers, buf_idx, offset, len).to_vec()),
            TapeEntry::TimestampNtz(_) => unreachable!(),
            TapeEntry::Rare(idx) => match rare_scalars[idx as usize] {
                RareScalar::Decimal128 { value, scale } => {
                    Scalar::Decimal(DecimalScalar::Decimal128(
                        value,
                        DecimalSize::new_unchecked(i128::MAX_PRECISION, scale),
                    ))
                }
                RareScalar::Decimal256 { value, scale } => {
                    Scalar::Decimal(DecimalScalar::Decimal256(
                        value,
                        DecimalSize::new_unchecked(i256::MAX_PRECISION, scale),
                    ))
                }
                RareScalar::Interval {
                    months,
                    days,
                    micros,
                } => Scalar::Interval(months_days_micros::new(months, days, micros)),
            },
        }
    }

    fn key_path_segment(path: &OwnedKeyPath) -> &str {
        match path {
            OwnedKeyPath::Index(_) => unreachable!("ignore_array=true never produces Index paths"),
            OwnedKeyPath::Name(name) => name.as_str(),
        }
    }

    fn build_path_statistics(
        variant_fields: &[TableField],
        source_tries: &[JsonbPathTrie],
        source_tapes: &[Vec<PathTape>],
        direct_paths: &HashSet<(ColumnId, String)>,
        max_path_statistics: usize,
    ) -> HashMap<ColumnId, DraftVirtualColumnPathStatistics> {
        let mut statistics = HashMap::new();
        for (source_idx, source_field) in variant_fields.iter().enumerate() {
            let trie = &source_tries[source_idx];
            let tapes = &source_tapes[source_idx];
            let mut path_counts = Vec::new();
            for (pid, tape) in tapes.iter().enumerate() {
                if tape.is_empty() {
                    continue;
                }
                let canonical_path = trie.canonical_path(pid as u32);
                if direct_paths.contains(&(source_field.column_id, canonical_path.clone())) {
                    continue;
                }
                let value_count = tape.len().min(u32::MAX as usize) as u32;
                path_counts.push((canonical_path, value_count));
            }
            if path_counts.is_empty() {
                continue;
            }
            let complete = path_counts.len() <= max_path_statistics;
            path_counts
                .sort_by(|left, right| right.1.cmp(&left.1).then_with(|| left.0.cmp(&right.0)));
            path_counts.truncate(max_path_statistics);
            path_counts.sort_by(|left, right| left.0.cmp(&right.0));
            statistics.insert(source_field.column_id, DraftVirtualColumnPathStatistics {
                path_statistics_complete: complete,
                path_counts,
            });
        }
        statistics
    }

    fn get_string_table_id(
        name: &str,
        string_table: &mut Vec<String>,
        string_table_index: &mut HashMap<String, u32>,
    ) -> u32 {
        if let Some(id) = string_table_index.get(name) {
            return *id;
        }
        let id = string_table.len() as u32;
        let owned = name.to_owned();
        string_table.push(owned.clone());
        string_table_index.insert(owned, id);
        id
    }

    fn insert_virtual_column_node(
        root: &mut VirtualColumnNode,
        path: &OwnedKeyPaths,
        leaf: VirtualColumnNameIndex,
        string_table: &mut Vec<String>,
        string_table_index: &mut HashMap<String, u32>,
    ) {
        let mut current = root;
        for segment in &path.paths {
            let segment_name = Self::key_path_segment(segment);
            let segment_id =
                Self::get_string_table_id(segment_name, string_table, string_table_index);
            current = current
                .children
                .entry(segment_id)
                .or_insert_with(|| VirtualColumnNode {
                    children: HashMap::new(),
                    leaf: None,
                });
        }
        current.leaf = Some(leaf);
    }

    fn build_block_local_layout(
        variant_fields: &[TableField],
        source_tries: &[JsonbPathTrie],
        source_tapes: &[Vec<PathTape>],
        max_direct_columns: usize,
    ) -> VirtualColumnLayout {
        let mut direct_paths = Vec::new();
        for (source_idx, source_field) in variant_fields.iter().enumerate() {
            let trie = &source_tries[source_idx];
            let tapes = &source_tapes[source_idx];
            let mut candidates = tapes
                .iter()
                .enumerate()
                .filter(|(_, tape)| !tape.is_empty())
                .map(|(pid, tape)| (tape.len(), trie.canonical_path(pid as u32)))
                .collect::<Vec<_>>();
            candidates
                .sort_by(|left, right| right.0.cmp(&left.0).then_with(|| left.1.cmp(&right.1)));
            direct_paths.extend(candidates.into_iter().take(max_direct_columns).map(
                |(_, path)| VirtualColumnPath {
                    source_column_id: source_field.column_id,
                    path,
                },
            ));
        }
        direct_paths.sort();
        VirtualColumnLayout { direct_paths }
    }

    fn estimate_variant_byte_capacity(entries: &[TapeEntry]) -> usize {
        let mut bytes = 0usize;
        for entry in entries {
            bytes += match entry {
                TapeEntry::RawJsonb { len, .. } => *len as usize,
                TapeEntry::String { len, .. } => 8 + *len as usize,
                TapeEntry::Binary { len, .. } => 9 + *len as usize,
                _ => 16,
            };
        }
        bytes
    }

    fn build_variant_column(
        total_rows: usize,
        tape: &PathTape,
        source_buffers: &[Buffer<u8>],
        rare_scalars: &[RareScalar],
    ) -> Column {
        let mut bitmap = MutableBitmap::from_len_zeroed(total_rows);
        let estimated_bytes = Self::estimate_variant_byte_capacity(&tape.entries);
        let mut builder = BinaryColumnBuilder::with_capacity(total_rows, estimated_bytes);
        let mut last_row = 0usize;
        for (&row_u32, &entry) in tape.rows.iter().zip(&tape.entries) {
            let row = row_u32 as usize;
            while last_row < row {
                builder.commit_row();
                last_row += 1;
            }
            bitmap.set(row, true);
            Self::put_entry_as_jsonb_bytes(&mut builder, entry, source_buffers, rare_scalars);
            builder.commit_row();
            last_row += 1;
        }
        while last_row < total_rows {
            builder.commit_row();
            last_row += 1;
        }
        Column::Variant(builder.build()).wrap_nullable(Some(bitmap.into()))
    }

    fn build_direct_column(
        total_rows: usize,
        tape: &PathTape,
        physical_type: &VirtualColumnPhysicalType,
        source_buffers: &[Buffer<u8>],
        rare_scalars: &[RareScalar],
    ) -> Result<(Column, TableDataType)> {
        if matches!(physical_type, VirtualColumnPhysicalType::Jsonb) {
            let column = Self::build_variant_column(total_rows, tape, source_buffers, rare_scalars);
            let table_type = infer_schema_type(&DataType::Nullable(Box::new(DataType::Variant)))?;
            return Ok((column, table_type));
        }

        let data_type = DataType::from(&physical_type.table_data_type()).wrap_nullable();
        let table_type = infer_schema_type(&data_type)?;

        match physical_type {
            VirtualColumnPhysicalType::Boolean => {
                let mut values = MutableBitmap::from_len_zeroed(total_rows);
                let mut validity = MutableBitmap::from_len_zeroed(total_rows);
                for (&row_u32, &entry) in tape.rows.iter().zip(&tape.entries) {
                    let row = row_u32 as usize;
                    if let TapeEntry::Bool(true) = entry {
                        values.set(row, true);
                    }
                    validity.set(row, true);
                }
                let column = Column::Boolean(values.into()).wrap_nullable(Some(validity.into()));
                Ok((column, table_type))
            }
            VirtualColumnPhysicalType::Number(NumberDataType::UInt64) => {
                let mut values = vec![0u64; total_rows];
                let mut validity = MutableBitmap::from_len_zeroed(total_rows);
                for (&row_u32, &entry) in tape.rows.iter().zip(&tape.entries) {
                    let row = row_u32 as usize;
                    let TapeEntry::UInt64(v) = entry else {
                        unreachable!()
                    };
                    values[row] = v;
                    validity.set(row, true);
                }
                let column = Column::Number(NumberColumn::UInt64(values.into()))
                    .wrap_nullable(Some(validity.into()));
                Ok((column, table_type))
            }
            VirtualColumnPhysicalType::Number(NumberDataType::Int64) => {
                let mut values = vec![0i64; total_rows];
                let mut validity = MutableBitmap::from_len_zeroed(total_rows);
                for (&row_u32, &entry) in tape.rows.iter().zip(&tape.entries) {
                    let row = row_u32 as usize;
                    let TapeEntry::Int64(v) = entry else {
                        unreachable!()
                    };
                    values[row] = v;
                    validity.set(row, true);
                }
                let column = Column::Number(NumberColumn::Int64(values.into()))
                    .wrap_nullable(Some(validity.into()));
                Ok((column, table_type))
            }
            VirtualColumnPhysicalType::Number(NumberDataType::Float64) => {
                let mut values = vec![F64::default(); total_rows];
                let mut validity = MutableBitmap::from_len_zeroed(total_rows);
                for (&row_u32, &entry) in tape.rows.iter().zip(&tape.entries) {
                    let row = row_u32 as usize;
                    let TapeEntry::Float64(v) = entry else {
                        unreachable!()
                    };
                    values[row] = F64::from(v);
                    validity.set(row, true);
                }
                let column = Column::Number(NumberColumn::Float64(values.into()))
                    .wrap_nullable(Some(validity.into()));
                Ok((column, table_type))
            }
            VirtualColumnPhysicalType::String => {
                let mut builder = StringColumnBuilder::with_capacity(total_rows);
                let mut validity = MutableBitmap::from_len_zeroed(total_rows);
                let mut last_row = 0usize;
                for (&row_u32, &entry) in tape.rows.iter().zip(&tape.entries) {
                    let row = row_u32 as usize;
                    if row > last_row {
                        builder.push_repeat("", row - last_row);
                    }
                    let TapeEntry::String {
                        buf_idx,
                        offset,
                        len,
                    } = entry
                    else {
                        unreachable!()
                    };
                    builder.put_and_commit(Self::slice_str(source_buffers, buf_idx, offset, len));
                    validity.set(row, true);
                    last_row = row + 1;
                }
                if last_row < total_rows {
                    builder.push_repeat("", total_rows - last_row);
                }
                let column = Column::String(builder.build()).wrap_nullable(Some(validity.into()));
                Ok((column, table_type))
            }
            _ => {
                // Decimal widening, Date, Timestamp, TimestampTz, Binary, Interval.
                let target_non_null = data_type.remove_nullable();
                let mut builder = ColumnBuilder::with_capacity(&data_type, total_rows);
                let mut last_row = 0usize;
                let null_scalar = ScalarRef::Null;
                for (&row_u32, &entry) in tape.rows.iter().zip(&tape.entries) {
                    let row = row_u32 as usize;
                    if row > last_row {
                        builder.push_repeat(&null_scalar, row - last_row);
                    }
                    if matches!(entry, TapeEntry::Null) {
                        builder.push(ScalarRef::Null);
                    } else {
                        let scalar =
                            Self::entry_to_owned_scalar(entry, source_buffers, rare_scalars);
                        let casted = databend_common_expression::cast_scalar(
                            None,
                            scalar,
                            &target_non_null,
                            &BUILTIN_FUNCTIONS,
                        )?;
                        builder.push(casted.as_ref());
                    }
                    last_row = row + 1;
                }
                if last_row < total_rows {
                    builder.push_repeat(&null_scalar, total_rows - last_row);
                }
                Ok((builder.build(), table_type))
            }
        }
    }

    /// Two-pass CSR counting-sort scatter for Shared Map columns.
    /// Eliminates `HashMap<row, Vec<(u32, Scalar)>>` (up to 10,000 heap `Vec`s)
    /// while preserving exact ascending `key_name_index` order within each row.
    fn build_shared_map_column(
        data_type: VirtualColumnSharedDataType,
        shared_path_ids: &[usize],
        tapes: &[PathTape],
        total_rows: usize,
        source_buffers: &[Buffer<u8>],
        rare_scalars: &[RareScalar],
    ) -> Column {
        let mut counts = vec![0u32; total_rows];
        for &pid in shared_path_ids {
            for &row in &tapes[pid].rows {
                counts[row as usize] += 1;
            }
        }

        let mut offsets = Vec::with_capacity(total_rows + 1);
        let mut write_pos = Vec::with_capacity(total_rows);
        let mut running = 0u64;
        offsets.push(0);
        for &c in &counts {
            write_pos.push(running as usize);
            running += c as u64;
            offsets.push(running);
        }
        let total_entries = running as usize;

        let mut keys = vec![0u32; total_entries];
        let mut gathered = vec![TapeEntry::Null; total_entries];
        for (key_idx, &pid) in shared_path_ids.iter().enumerate() {
            let key_name_index = key_idx as u32;
            let tape = &tapes[pid];
            for (&row, &entry) in tape.rows.iter().zip(&tape.entries) {
                let dst = write_pos[row as usize];
                write_pos[row as usize] = dst + 1;
                keys[dst] = key_name_index;
                gathered[dst] = entry;
            }
        }

        let keys_column = Column::Number(NumberColumn::UInt32(keys.into()));
        let values_column = match data_type {
            VirtualColumnSharedDataType::Boolean => {
                let mut bits = MutableBitmap::from_len_zeroed(total_entries);
                for (i, &entry) in gathered.iter().enumerate() {
                    if let TapeEntry::Bool(true) = entry {
                        bits.set(i, true);
                    }
                }
                Column::Boolean(bits.into())
            }
            VirtualColumnSharedDataType::UInt64 => {
                let mut vals = Vec::with_capacity(total_entries);
                for &entry in &gathered {
                    let TapeEntry::UInt64(v) = entry else {
                        unreachable!()
                    };
                    vals.push(v);
                }
                Column::Number(NumberColumn::UInt64(vals.into()))
            }
            VirtualColumnSharedDataType::Int64 => {
                let mut vals = Vec::with_capacity(total_entries);
                for &entry in &gathered {
                    let TapeEntry::Int64(v) = entry else {
                        unreachable!()
                    };
                    vals.push(v);
                }
                Column::Number(NumberColumn::Int64(vals.into()))
            }
            VirtualColumnSharedDataType::Float64 => {
                let mut vals = Vec::with_capacity(total_entries);
                for &entry in &gathered {
                    let TapeEntry::Float64(v) = entry else {
                        unreachable!()
                    };
                    vals.push(F64::from(v));
                }
                Column::Number(NumberColumn::Float64(vals.into()))
            }
            VirtualColumnSharedDataType::String => {
                let mut builder = StringColumnBuilder::with_capacity(total_entries);
                for &entry in &gathered {
                    let TapeEntry::String {
                        buf_idx,
                        offset,
                        len,
                    } = entry
                    else {
                        unreachable!()
                    };
                    builder.put_and_commit(Self::slice_str(source_buffers, buf_idx, offset, len));
                }
                Column::String(builder.build())
            }
            VirtualColumnSharedDataType::Jsonb => {
                let est_bytes = Self::estimate_variant_byte_capacity(&gathered);
                let mut builder = BinaryColumnBuilder::with_capacity(total_entries, est_bytes);
                for &entry in &gathered {
                    Self::put_entry_as_jsonb_bytes(
                        &mut builder,
                        entry,
                        source_buffers,
                        rare_scalars,
                    );
                    builder.commit_row();
                }
                Column::Variant(builder.build())
            }
        };

        let tuple = Column::Tuple(vec![keys_column, values_column]);
        let array_col = ArrayColumn::new(tuple, Buffer::from(offsets));
        Column::Map(Box::new(array_col))
    }

    fn shared_data_type_from_variant_type(
        value_type: &VirtualColumnPhysicalType,
    ) -> VirtualColumnSharedDataType {
        match value_type {
            VirtualColumnPhysicalType::Boolean => VirtualColumnSharedDataType::Boolean,
            VirtualColumnPhysicalType::Number(NumberDataType::UInt64) => {
                VirtualColumnSharedDataType::UInt64
            }
            VirtualColumnPhysicalType::Number(NumberDataType::Int64) => {
                VirtualColumnSharedDataType::Int64
            }
            VirtualColumnPhysicalType::Number(NumberDataType::Float64) => {
                VirtualColumnSharedDataType::Float64
            }
            VirtualColumnPhysicalType::String => VirtualColumnSharedDataType::String,
            _ => VirtualColumnSharedDataType::Jsonb,
        }
    }

    fn shared_value_data_type(data_type: VirtualColumnSharedDataType) -> DataType {
        match data_type {
            VirtualColumnSharedDataType::Boolean => DataType::Boolean,
            VirtualColumnSharedDataType::UInt64 => DataType::Number(NumberDataType::UInt64),
            VirtualColumnSharedDataType::Int64 => DataType::Number(NumberDataType::Int64),
            VirtualColumnSharedDataType::Float64 => DataType::Number(NumberDataType::Float64),
            VirtualColumnSharedDataType::String => DataType::String,
            VirtualColumnSharedDataType::Jsonb => DataType::Variant,
        }
    }

    fn physical_column_name(
        source_column_id: ColumnId,
        source_name: &str,
        canonical_path: &str,
    ) -> String {
        format!("{source_column_id}_{source_name}.{canonical_path}")
    }

    fn shared_column_name(
        source_column_id: ColumnId,
        source_name: &str,
        data_type: VirtualColumnSharedDataType,
        parquet_column_id: u32,
    ) -> String {
        let data_type = match data_type {
            VirtualColumnSharedDataType::Boolean => "bool",
            VirtualColumnSharedDataType::UInt64 => "uint64",
            VirtualColumnSharedDataType::Int64 => "int64",
            VirtualColumnSharedDataType::Float64 => "float64",
            VirtualColumnSharedDataType::String => "string",
            VirtualColumnSharedDataType::Jsonb => "jsonb",
        };
        format!("{source_column_id}_{source_name}__shared_{data_type}_{parquet_column_id}__")
    }

    /// Computes native typed column statistics without spinning up expression
    /// `eval_aggr` kernels or computing discarded min/max/HLL over Shared Map
    /// key columns and Variant payloads.
    fn build_virtual_columns_statistics(
        virtual_block: &DataBlock,
        virtual_fields: &[TableField],
        virtual_column_mappings: &[Option<(ColumnId, String, VirtualColumnPhysicalType)>],
        enable_parquet_dictionary: bool,
    ) -> StatisticsOfColumns {
        let mut statistics = StatisticsOfColumns::new();
        let mut leaf_ordinal = 0usize;

        for (entry, field) in virtual_block.columns().iter().zip(virtual_fields) {
            let BlockEntry::Column(col) = entry else {
                unreachable!("virtual block entries are always Column")
            };
            let field_dt = DataType::from(field.data_type());
            match field_dt.remove_nullable() {
                DataType::Map(inner) => {
                    // Shared map occupies two leaf ordinals (`:key` and `:value`).
                    // `file_meta_to_virtual_column_metas` discards map statistics;
                    // only `:value` NDV is needed when Parquet dictionary heuristics
                    // run on typed shared maps.
                    let key_leaf_id = leaf_ordinal as u32;
                    let val_leaf_id = (leaf_ordinal + 1) as u32;
                    debug_assert!(virtual_column_mappings[key_leaf_id as usize].is_none());
                    debug_assert!(virtual_column_mappings[val_leaf_id as usize].is_none());
                    leaf_ordinal += 2;

                    if enable_parquet_dictionary
                        && let DataType::Tuple(kv_types) = *inner
                        && RangeIndex::supported_type(&kv_types[1])
                    {
                        let map_col = col.as_map().unwrap();
                        let underlying = map_col.underlying_column();
                        let tuple_cols = underlying.as_tuple().unwrap();
                        let val_col = &tuple_cols[1];
                        let mut ndv = create_column_ndv_estimator(&kv_types[1]);
                        ndv.update_column(val_col);
                        statistics.insert(
                            val_leaf_id,
                            ColumnStatistics::new(
                                Scalar::Null,
                                Scalar::Null,
                                0,
                                0,
                                Some(ndv.finalize() as u64),
                            ),
                        );
                    }
                }
                _ => {
                    let leaf_id = leaf_ordinal as u32;
                    leaf_ordinal += 1;
                    if virtual_column_mappings[leaf_id as usize].is_some()
                        && RangeIndex::supported_type(&field_dt)
                    {
                        let mut stat_builder = create_column_stats_builder(&field_dt, None);
                        stat_builder.update_column(col);
                        let mut col_stat = stat_builder.finalize();

                        let mut ndv = create_column_ndv_estimator(&field_dt);
                        ndv.update_column(col);
                        col_stat.distinct_of_values = Some(ndv.finalize() as u64);

                        statistics.insert(leaf_id, col_stat);
                    }
                }
            }
        }
        statistics
    }

    #[async_backtrace::framed]
    pub fn finalize(
        &mut self,
        write_settings: &WriteSettings,
        location: &Location,
    ) -> Result<VirtualColumnState> {
        let source_count = self.variant_fields.len();
        let source_tapes = std::mem::replace(
            &mut self.source_tapes,
            (0..source_count)
                .map(|_| Vec::with_capacity(DEFAULT_VIRTUAL_COLUMN_NUMBER))
                .collect(),
        );
        let source_buffers = std::mem::take(&mut self.source_buffers);
        let rare_scalars = std::mem::take(&mut self.rare_scalars);
        let total_rows = std::mem::replace(&mut self.total_rows, 0);

        let extracted_path_count = self
            .source_tries
            .iter()
            .map(JsonbPathTrie::num_paths)
            .sum::<usize>();
        let extracted_value_count = source_tapes
            .iter()
            .flat_map(|tapes| tapes.iter().map(PathTape::len))
            .sum::<usize>();

        if total_rows == 0 || extracted_value_count == 0 {
            info!(
                "No virtual column data generated for block {}: rows={}, variant_fields={}, extracted_paths={}",
                location.0,
                total_rows,
                self.variant_fields.len(),
                extracted_path_count
            );
            let path_statistics = Self::build_path_statistics(
                &self.variant_fields,
                &self.source_tries,
                &source_tapes,
                &HashSet::new(),
                self.max_path_statistics,
            );
            for trie in &mut self.source_tries {
                trie.clear();
            }
            let draft_virtual_block_meta = DraftVirtualBlockMeta {
                virtual_columns: None,
                path_statistics: (!path_statistics.is_empty()).then_some(path_statistics),
            };
            return Ok(VirtualColumnState {
                data: opendal::Buffer::new(),
                draft_virtual_block_meta,
            });
        }

        let effective_layout = match self.mode.layout() {
            Some(layout) => Cow::Borrowed(layout),
            None => Cow::Owned(Self::build_block_local_layout(
                &self.variant_fields,
                &self.source_tries,
                &source_tapes,
                self.max_direct_columns,
            )),
        };

        let direct_paths = effective_layout
            .direct_paths
            .iter()
            .map(|path| (path.source_column_id, path.path.clone()))
            .collect::<HashSet<_>>();
        let path_statistics = Self::build_path_statistics(
            &self.variant_fields,
            &self.source_tries,
            &source_tapes,
            &direct_paths,
            self.max_path_statistics,
        );

        let mut virtual_column_mappings: Vec<
            Option<(ColumnId, String, VirtualColumnPhysicalType)>,
        > = Vec::new();
        let mut virtual_fields = Vec::new();
        let mut virtual_columns = Vec::new();
        let mut string_table = Vec::new();
        let mut string_table_index = HashMap::new();
        let mut virtual_column_nodes = HashMap::new();
        let mut shared_column_names = HashMap::new();
        let mut has_shared_paths = false;
        let mut leaf_index: u32 = 0;

        for (source_idx, (source_field, tapes)) in self
            .variant_fields
            .iter()
            .zip(source_tapes.iter())
            .enumerate()
        {
            let trie = &self.source_tries[source_idx];
            let mut sorted_virtual_paths: Vec<(OwnedKeyPaths, usize)> = tapes
                .iter()
                .enumerate()
                .filter(|(_, tape)| !tape.is_empty())
                .map(|(pid, _)| (trie.owned_key_paths(pid as u32), pid))
                .collect();
            sorted_virtual_paths.sort_by(|a, b| a.0.cmp(&b.0));

            let mut shared_values_by_type: BTreeMap<
                VirtualColumnSharedDataType,
                Vec<(OwnedKeyPaths, usize)>,
            > = BTreeMap::new();
            let node = virtual_column_nodes
                .entry(source_field.column_id)
                .or_insert_with(|| VirtualColumnNode {
                    children: HashMap::new(),
                    leaf: None,
                });

            for (path, pid) in sorted_virtual_paths {
                let tape = &tapes[pid];
                let canonical_path = path.to_canonical_path();
                let physical_type = tape.type_state.physical_type(tape.has_json_null);

                if effective_layout.contains(source_field.column_id, &canonical_path) {
                    let (column, table_type) = Self::build_direct_column(
                        total_rows,
                        tape,
                        &physical_type,
                        &source_buffers,
                        &rare_scalars,
                    )?;
                    let column_id = leaf_index;
                    let physical_name = Self::physical_column_name(
                        source_field.column_id,
                        &source_field.name,
                        &canonical_path,
                    );
                    let field =
                        TableField::new_from_column_id(&physical_name, table_type, column_id);
                    virtual_columns.push(BlockEntry::Column(column));
                    virtual_fields.push(field);
                    debug_assert_eq!(virtual_column_mappings.len(), column_id as usize);
                    virtual_column_mappings.push(Some((
                        source_field.column_id,
                        canonical_path,
                        physical_type,
                    )));
                    Self::insert_virtual_column_node(
                        node,
                        &path,
                        VirtualColumnNameIndex::Column(leaf_index),
                        &mut string_table,
                        &mut string_table_index,
                    );
                    leaf_index += 1;
                } else {
                    let shared_type = Self::shared_data_type_from_variant_type(&physical_type);
                    shared_values_by_type
                        .entry(shared_type)
                        .or_default()
                        .push((path, pid));
                }
            }

            for (shared_data_type, shared_values) in shared_values_by_type {
                if shared_values.is_empty() {
                    continue;
                }
                has_shared_paths = true;

                let shared_path_ids = shared_values
                    .iter()
                    .map(|(_, pid)| *pid)
                    .collect::<Vec<_>>();
                let column = Self::build_shared_map_column(
                    shared_data_type,
                    &shared_path_ids,
                    tapes,
                    total_rows,
                    &source_buffers,
                    &rare_scalars,
                );

                let map_type = TableDataType::Map(Box::new(TableDataType::Tuple {
                    fields_name: vec!["key".to_string(), "value".to_string()],
                    fields_type: vec![
                        TableDataType::Number(NumberDataType::UInt32),
                        infer_schema_type(&Self::shared_value_data_type(shared_data_type)).unwrap(),
                    ],
                }));

                let column_id = leaf_index;
                let physical_name = Self::shared_column_name(
                    source_field.column_id,
                    &source_field.name,
                    shared_data_type,
                    column_id,
                );
                let field = TableField::new_from_column_id(&physical_name, map_type, column_id);
                virtual_columns.push(BlockEntry::Column(column));
                virtual_fields.push(field);
                let source_column_id = source_field.column_id;
                shared_column_names.insert((source_column_id, shared_data_type), physical_name);
                debug_assert_eq!(virtual_column_mappings.len(), column_id as usize);
                virtual_column_mappings.extend([None, None]);
                for (shared_index, (shared_path, _)) in shared_values.into_iter().enumerate() {
                    let leaf = if matches!(shared_data_type, VirtualColumnSharedDataType::Jsonb) {
                        VirtualColumnNameIndex::Shared(shared_index as u32)
                    } else {
                        VirtualColumnNameIndex::TypedShared {
                            data_type: shared_data_type,
                            index: shared_index as u32,
                        }
                    };
                    Self::insert_virtual_column_node(
                        node,
                        &shared_path,
                        leaf,
                        &mut string_table,
                        &mut string_table_index,
                    );
                }
                leaf_index += 2;
            }
        }

        for trie in &mut self.source_tries {
            trie.clear();
        }
        // Release pinned input block buffers before Parquet encoding allocates payload.
        drop(source_tapes);
        drop(source_buffers);
        drop(rare_scalars);

        let virtual_block_schema = TableSchemaRefExt::create(virtual_fields);
        debug_assert_eq!(
            virtual_column_mappings.len(),
            virtual_block_schema.leaf_fields().len()
        );
        let virtual_block = DataBlock::new(virtual_columns, total_rows);

        let typed_shared_column_ids =
            Self::build_typed_shared_column_ids(&virtual_block_schema, &shared_column_names);

        let mut metadata = Vec::new();
        let (string_table_key, string_table_json) =
            encode_compact_virtual_column_string_table(&string_table)?;
        metadata.push(KeyValue {
            key: string_table_key,
            value: Some(string_table_json),
        });
        let nodes_json = encode_compact_virtual_column_nodes(&virtual_column_nodes)?;
        metadata.push(KeyValue {
            key: VIRTUAL_COLUMN_NODES_KEY.to_string(),
            value: Some(nodes_json),
        });
        if !typed_shared_column_ids.is_empty() {
            let shared_ids_json =
                encode_compact_virtual_column_shared_ids(&typed_shared_column_ids)?;
            metadata.push(KeyValue {
                key: VIRTUAL_COLUMN_SHARED_COLUMN_IDS_KEY.to_string(),
                value: Some(shared_ids_json),
            });
        }
        let metadata = Some(metadata);

        let columns_statistics = Self::build_virtual_columns_statistics(
            &virtual_block,
            virtual_block_schema.fields(),
            &virtual_column_mappings,
            write_settings.enable_parquet_dictionary,
        );

        let SerializedParquet {
            payload,
            metadata: file_meta,
        } = blocks_to_parquet_with_stats(
            virtual_block_schema.as_ref(),
            vec![virtual_block],
            write_settings.table_compression,
            write_settings.enable_parquet_dictionary,
            metadata,
            Some(&columns_statistics),
            write_settings.data_page_rows,
            write_settings.data_page_bytes,
            write_settings.string_dictionary_page_size,
        )?;

        let draft_virtual_column_metas = self.file_meta_to_virtual_column_metas(
            file_meta,
            virtual_column_mappings,
            columns_statistics,
        )?;
        let data = opendal::Buffer::from(payload);
        let data_size = data.len() as u64;
        let virtual_column_location =
            TableMetaLocationGenerator::gen_virtual_block_location(&location.0);

        info!(
            "Generated virtual column data for block {}: virtual_columns={}, extracted_paths={}, rows={}, bytes={}",
            location.0,
            virtual_block_schema.num_fields(),
            extracted_path_count,
            total_rows,
            data_size
        );
        let draft_virtual_block_meta = DraftVirtualBlockMeta {
            virtual_columns: Some(DraftVirtualColumnBlockMeta {
                virtual_column_metas: draft_virtual_column_metas,
                virtual_columns_complete: !has_shared_paths,
                virtual_column_size: data_size,
                virtual_location: (virtual_column_location, 0),
            }),
            path_statistics: (!path_statistics.is_empty()).then_some(path_statistics),
        };

        Ok(VirtualColumnState {
            data,
            draft_virtual_block_meta,
        })
    }

    #[cfg(test)]
    fn inference_data_type(virtual_values: &[JsonbScalarValue]) -> VirtualColumnPhysicalType {
        let value_types = virtual_values
            .iter()
            .map(|value| value.scalar.as_ref().infer_data_type())
            .collect::<HashSet<_>>();

        Self::common_virtual_data_type(&value_types)
            .as_ref()
            .and_then(data_type_to_physical_type)
            .unwrap_or(VirtualColumnPhysicalType::Jsonb)
    }

    /// Infers a common type for JSON scalar values without applying SQL's
    /// cross-family implicit conversions. NULL does not affect inference.
    #[cfg(test)]
    fn common_virtual_data_type(value_types: &HashSet<DataType>) -> Option<DataType> {
        let mut value_types = value_types
            .iter()
            .map(DataType::remove_nullable)
            .filter(|data_type| !matches!(data_type, DataType::Null));
        let mut common_type = value_types.next()?;
        for value_type in value_types {
            common_type = Self::merge_virtual_data_types(common_type, value_type)?;
        }
        Some(common_type)
    }

    /// Returns a Decimal type that can represent both inputs without reducing
    /// either integer capacity or scale. Values wider than Decimal256 fall back
    /// to Jsonb through the caller.
    fn lossless_decimal_common_type(left: DecimalSize, right: DecimalSize) -> Option<DataType> {
        let scale = left.scale().max(right.scale());
        let leading_digits = left.leading_digits().max(right.leading_digits());
        let precision = leading_digits.checked_add(scale)?;
        let size = DecimalSize::new(precision, scale).ok()?;
        Some(DataType::Decimal(size))
    }

    /// Merges distinct types only in two explicitly supported cases: compatible
    /// Number types, or exact Number/Decimal types. All other combinations
    /// return `None` without consulting broader SQL conversion rules.
    fn merge_virtual_data_types(left: DataType, right: DataType) -> Option<DataType> {
        if left == right {
            return Some(left);
        }

        match (left, right) {
            (DataType::Number(left), DataType::Number(right)) => {
                if left.is_float() != right.is_float() {
                    None
                } else {
                    Some(number_common_type(left, right))
                }
            }
            (DataType::Number(num), DataType::Decimal(decimal))
            | (DataType::Decimal(decimal), DataType::Number(num)) => {
                if num.is_float() {
                    return None;
                }
                let number = num.get_decimal_properties()?;
                Self::lossless_decimal_common_type(number, decimal)
            }
            (DataType::Decimal(left), DataType::Decimal(right)) => {
                Self::lossless_decimal_common_type(left, right)
            }
            _ => None,
        }
    }

    fn build_typed_shared_column_ids(
        schema: &TableSchemaRef,
        shared_column_names: &HashMap<(ColumnId, VirtualColumnSharedDataType), String>,
    ) -> VirtualColumnSharedColumnIdMap {
        if shared_column_names.is_empty() {
            return HashMap::new();
        }

        let mut leaf_name_to_id = HashMap::new();
        for (idx, field) in schema.leaf_fields().iter().enumerate() {
            leaf_name_to_id.insert(field.name.clone(), idx as u32);
        }

        let mut typed_shared_column_ids = HashMap::new();
        for ((source_id, data_type), name) in shared_column_names {
            let key_name = format!("{name}:key");
            let value_name = format!("{name}:value");
            let Some(key_id) = leaf_name_to_id.get(&key_name) else {
                continue;
            };
            let Some(value_id) = leaf_name_to_id.get(&value_name) else {
                continue;
            };
            typed_shared_column_ids
                .entry(*source_id)
                .or_insert_with(HashMap::new)
                .insert(*data_type, (*key_id, *value_id));
        }

        typed_shared_column_ids
    }

    fn file_meta_to_virtual_column_metas(
        &self,
        file_meta: ParquetMetaData,
        virtual_column_mappings: Vec<Option<(ColumnId, String, VirtualColumnPhysicalType)>>,
        mut columns_statistics: StatisticsOfColumns,
    ) -> Result<Vec<DraftVirtualColumnMeta>> {
        let num_row_groups = file_meta.row_groups().len();
        if num_row_groups != 1 {
            return Err(ErrorCode::ParquetFileInvalid(format!(
                "invalid parquet file, expects only one row group, but got {}",
                num_row_groups
            )));
        }
        let row_group = &file_meta.row_groups()[0];
        if virtual_column_mappings.len() != row_group.columns().len() {
            return Err(ErrorCode::ParquetFileInvalid(format!(
                "virtual column mapping count {} does not match parquet column count {}",
                virtual_column_mappings.len(),
                row_group.columns().len()
            )));
        }

        let direct_column_count = virtual_column_mappings
            .iter()
            .filter(|mapping| mapping.is_some())
            .count();
        let mut draft_virtual_column_metas = Vec::with_capacity(direct_column_count);
        for (i, (chunk_meta, mapping)) in row_group
            .columns()
            .iter()
            .zip(virtual_column_mappings)
            .enumerate()
        {
            let Some((source_column_id, key_name, physical_type)) = mapping else {
                continue;
            };
            let tmp_column_id = i as u32;
            let (offset, len) = chunk_meta.byte_range();
            let (data_type, extended_physical_type) = physical_type.encode();
            let column_stat = columns_statistics.remove(&tmp_column_id);
            let virtual_column_meta = VirtualColumnMeta {
                offset,
                len,
                num_values: chunk_meta.num_values() as u64,
                data_type,
                extended_physical_type,
                column_stat,
            };

            let draft_virtual_column_meta = DraftVirtualColumnMeta {
                source_column_id,
                name: key_name,
                data_type: physical_type,
                column_meta: virtual_column_meta,
            };
            draft_virtual_column_metas.push(draft_virtual_column_meta);
        }
        Ok(draft_virtual_column_metas)
    }
}

fn data_type_to_physical_type(data_type: &DataType) -> Option<VirtualColumnPhysicalType> {
    match data_type.remove_nullable() {
        DataType::Variant => Some(VirtualColumnPhysicalType::Jsonb),
        DataType::Boolean => Some(VirtualColumnPhysicalType::Boolean),
        DataType::Number(number) => Some(VirtualColumnPhysicalType::Number(number)),
        DataType::Decimal(size) => Some(VirtualColumnPhysicalType::Decimal(size.into())),
        DataType::String => Some(VirtualColumnPhysicalType::String),
        DataType::Binary => Some(VirtualColumnPhysicalType::Binary),
        DataType::Date => Some(VirtualColumnPhysicalType::Date),
        DataType::Timestamp => Some(VirtualColumnPhysicalType::Timestamp),
        DataType::TimestampTz => Some(VirtualColumnPhysicalType::TimestampTz),
        DataType::Interval => Some(VirtualColumnPhysicalType::Interval),
        DataType::Array(inner) => Some(VirtualColumnPhysicalType::Array(Box::new(
            data_type_to_physical_type(&inner)?,
        ))),
        _ => None,
    }
}

#[cfg(test)]
#[derive(Debug, Clone)]
struct JsonbScalarValue {
    #[allow(dead_code)]
    row: usize,
    scalar: Scalar,
}

#[cfg(test)]
mod type_inference_tests {
    use std::collections::HashSet;
    use std::sync::Arc;

    use databend_common_expression::DataBlock;
    use databend_common_expression::FromData;
    use databend_common_expression::Scalar;
    use databend_common_expression::TableDataType;
    use databend_common_expression::TableField;
    use databend_common_expression::TableSchema;
    use databend_common_expression::types::DataType;
    use databend_common_expression::types::DecimalDataType;
    use databend_common_expression::types::DecimalScalar;
    use databend_common_expression::types::DecimalSize;
    use databend_common_expression::types::NumberDataType;
    use databend_common_expression::types::VariantType;
    use databend_common_expression::types::i256;
    use databend_storages_common_table_meta::meta::VirtualColumnPhysicalType;

    use super::JsonbScalarValue;
    use super::VirtualColumnBuilder;
    use crate::io::VirtualColumnLayoutPolicy;

    fn types(values: impl IntoIterator<Item = DataType>) -> HashSet<DataType> {
        values.into_iter().collect()
    }

    #[test]
    fn common_virtual_type_ignores_null_and_repeated_types() {
        let values = types([
            DataType::Null,
            DataType::Number(NumberDataType::UInt64),
            DataType::Number(NumberDataType::UInt64),
        ]);
        assert_eq!(
            VirtualColumnBuilder::common_virtual_data_type(&values),
            Some(DataType::Number(NumberDataType::UInt64))
        );
        assert_eq!(
            VirtualColumnBuilder::common_virtual_data_type(&types([DataType::Null])),
            None
        );
    }

    #[test]
    fn common_virtual_type_rejects_cross_json_scalar_families() {
        assert_eq!(
            VirtualColumnBuilder::common_virtual_data_type(&types([
                DataType::Number(NumberDataType::UInt64),
                DataType::String,
            ])),
            None
        );
        assert_eq!(
            VirtualColumnBuilder::common_virtual_data_type(&types([
                DataType::Boolean,
                DataType::Number(NumberDataType::UInt64),
            ])),
            None
        );
        assert_eq!(
            VirtualColumnBuilder::common_virtual_data_type(&types([
                DataType::Array(Box::new(DataType::String)),
                DataType::String,
            ])),
            None
        );
    }

    #[test]
    fn common_virtual_type_merges_exact_numbers() {
        let decimal = DecimalSize::new(18, 2).unwrap();
        let result = VirtualColumnBuilder::common_virtual_data_type(&types([
            DataType::Number(NumberDataType::Int64),
            DataType::Decimal(decimal),
        ]))
        .unwrap();
        assert_eq!(result, DataType::Decimal(DecimalSize::new(21, 2).unwrap()));

        let result = VirtualColumnBuilder::common_virtual_data_type(&types([
            DataType::Number(NumberDataType::Int64),
            DataType::Number(NumberDataType::UInt64),
        ]))
        .unwrap();
        assert!(matches!(result, DataType::Decimal(_)));
    }

    #[test]
    fn common_virtual_type_preserves_decimal_integer_capacity() {
        let result = VirtualColumnBuilder::common_virtual_data_type(&types([
            DataType::Decimal(DecimalSize::new(38, 0).unwrap()),
            DataType::Decimal(DecimalSize::new(38, 20).unwrap()),
        ]));
        let expected_size = DecimalSize::new(58, 20).unwrap();
        assert_eq!(result, Some(DataType::Decimal(expected_size)));
        assert_eq!(
            super::data_type_to_physical_type(result.as_ref().unwrap()),
            Some(
                databend_storages_common_table_meta::meta::VirtualColumnPhysicalType::Decimal(
                    DecimalDataType::Decimal256(expected_size)
                )
            )
        );
    }

    #[test]
    fn decimal_merge_is_order_independent() {
        const ORDERS: [[usize; 3]; 6] = [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [
            2, 1, 0,
        ]];

        let exact = [
            DataType::Decimal(DecimalSize::new(38, 0).unwrap()),
            DataType::Decimal(DecimalSize::new(38, 20).unwrap()),
            DataType::Number(NumberDataType::Int64),
        ];
        let expected = Some(DataType::Decimal(DecimalSize::new(58, 20).unwrap()));
        for order in ORDERS {
            let first = VirtualColumnBuilder::merge_virtual_data_types(
                exact[order[0]].clone(),
                exact[order[1]].clone(),
            );
            let result = first.and_then(|common| {
                VirtualColumnBuilder::merge_virtual_data_types(common, exact[order[2]].clone())
            });
            assert_eq!(result, expected);
        }

        let unsafe_sets = [
            [
                DataType::Decimal(DecimalSize::new(76, 0).unwrap()),
                DataType::Decimal(DecimalSize::new(76, 1).unwrap()),
                DataType::Number(NumberDataType::Int8),
            ],
            [
                DataType::Decimal(DecimalSize::new(38, 0).unwrap()),
                DataType::Decimal(DecimalSize::new(38, 20).unwrap()),
                DataType::Number(NumberDataType::Float64),
            ],
        ];
        for values in unsafe_sets {
            for order in ORDERS {
                let first = VirtualColumnBuilder::merge_virtual_data_types(
                    values[order[0]].clone(),
                    values[order[1]].clone(),
                );
                let result = first.and_then(|common| {
                    VirtualColumnBuilder::merge_virtual_data_types(common, values[order[2]].clone())
                });
                assert_eq!(result, None);
            }
        }
    }

    #[test]
    fn common_virtual_type_rejects_decimal_beyond_decimal256_capacity() {
        assert_eq!(
            VirtualColumnBuilder::common_virtual_data_type(&types([
                DataType::Decimal(DecimalSize::new(76, 0).unwrap()),
                DataType::Decimal(DecimalSize::new(76, 1).unwrap()),
            ])),
            None
        );
    }

    #[test]
    fn inference_falls_back_to_jsonb_beyond_decimal256_capacity() {
        let values = vec![
            JsonbScalarValue {
                row: 0,
                scalar: Scalar::Decimal(DecimalScalar::Decimal256(
                    i256::from(1),
                    DecimalSize::new(76, 0).unwrap(),
                )),
            },
            JsonbScalarValue {
                row: 1,
                scalar: Scalar::Decimal(DecimalScalar::Decimal256(
                    i256::from(1),
                    DecimalSize::new(76, 1).unwrap(),
                )),
            },
        ];

        assert_eq!(
            VirtualColumnBuilder::inference_data_type(&values),
            VirtualColumnPhysicalType::Jsonb
        );
    }

    #[test]
    fn common_virtual_type_merges_only_compatible_floats() {
        assert_eq!(
            VirtualColumnBuilder::common_virtual_data_type(&types([
                DataType::Number(NumberDataType::Float32),
                DataType::Number(NumberDataType::Float64),
            ])),
            Some(DataType::Number(NumberDataType::Float64))
        );
        assert_eq!(
            VirtualColumnBuilder::common_virtual_data_type(&types([
                DataType::Number(NumberDataType::Float64),
                DataType::Number(NumberDataType::Int64),
            ])),
            None
        );
        assert_eq!(
            VirtualColumnBuilder::common_virtual_data_type(&types([
                DataType::Number(NumberDataType::Float64),
                DataType::Decimal(DecimalSize::new(18, 2).unwrap()),
            ])),
            None
        );
    }

    #[test]
    fn decimal_physical_type_preserves_size() {
        let size = DecimalSize::new(18, 3).unwrap();
        let physical = super::data_type_to_physical_type(&DataType::Decimal(size)).unwrap();
        assert_eq!(
            physical,
            databend_storages_common_table_meta::meta::VirtualColumnPhysicalType::Decimal(
                DecimalDataType::Decimal64(size)
            )
        );
    }

    #[test]
    fn invalid_jsonb_rows_are_rolled_back() {
        let schema = Arc::new(TableSchema::new(vec![TableField::new(
            "v",
            TableDataType::Variant,
        )]));
        let source_column_id = schema.fields[0].column_id;
        let mut builder =
            VirtualColumnBuilder::try_create(schema, VirtualColumnLayoutPolicy::default()).unwrap();
        let jsonb = |json: &str| json.parse::<jsonb::OwnedJsonb>().unwrap().to_vec();
        // Cut inside the value of `b`: `a` is visited before the error.
        let mut truncated = jsonb(r#"{"a":"bad_type_from_corrupt_row","b":"xyz"}"#);
        truncated.pop();
        let block = DataBlock::new_from_columns(vec![VariantType::from_data(vec![
            // `a` is a new path of an invalid row (with a String value that must
            // NOT pollute type inference for row 2's UInt64 `a:2`!).
            truncated.clone(),
            // `disable_variant_check` stores what it fails to parse, e.g. empty bytes.
            Vec::new(),
            jsonb(r#"{"a":2,"b":"x"}"#),
            // `a` is a known path of an invalid row.
            truncated,
        ])]);
        builder.add_block(&block).unwrap();
        assert_eq!(builder.total_rows, 4);

        let rows_and_type = |path: &str| {
            let trie = &builder.source_tries[0];
            let pid = (0..trie.num_paths())
                .find(|&pid| trie.canonical_path(pid as u32) == path)
                .unwrap();
            let tape = &builder.source_tapes[0][pid];
            (
                tape.rows.clone(),
                tape.type_state.physical_type(tape.has_json_null),
            )
        };
        assert_eq!(
            rows_and_type("a"),
            (
                vec![2],
                VirtualColumnPhysicalType::Number(NumberDataType::UInt64)
            )
        );
        assert_eq!(
            rows_and_type("b"),
            (vec![2], VirtualColumnPhysicalType::String)
        );

        let statistics = VirtualColumnBuilder::build_path_statistics(
            &builder.variant_fields,
            &builder.source_tries,
            &builder.source_tapes,
            &HashSet::new(),
            builder.max_path_statistics,
        );
        let source = &statistics[&source_column_id];
        assert!(source.path_statistics_complete);
        assert_eq!(source.path_counts, vec![
            ("a".to_string(), 1),
            ("b".to_string(), 1)
        ]);
    }
}
