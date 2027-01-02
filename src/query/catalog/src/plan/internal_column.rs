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

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BASE_BLOCK_IDS_COLUMN_ID;
use databend_common_expression::BASE_ROW_ID_COLUMN_ID;
use databend_common_expression::BLOCK_NAME_COLUMN_ID;
use databend_common_expression::BlockEntry;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::BlockMetaInfoPtr;
use databend_common_expression::CHANGE_ROW_ID_COLUMN_ID;
use databend_common_expression::Column;
use databend_common_expression::ColumnId;
use databend_common_expression::DataBlock;
use databend_common_expression::FILE_BASENAME_COLUMN_ID;
use databend_common_expression::FILE_CONTENT_KEY_COLUMN_ID;
use databend_common_expression::FILE_LAST_MODIFIED_COLUMN_ID;
use databend_common_expression::FILE_PATH_COLUMN_ID;
use databend_common_expression::FILE_ROW_NUMBER_COLUMN_ID;
use databend_common_expression::FILENAME_COLUMN_ID;
use databend_common_expression::FromData;
use databend_common_expression::ICEBERG_ROW_ID_COLUMN_ID;
use databend_common_expression::LAST_UPDATED_SEQ_NUM_COLUMN_ID;
use databend_common_expression::ORIGIN_BLOCK_ID_COL_NAME;
use databend_common_expression::ORIGIN_BLOCK_ID_COLUMN_ID;
use databend_common_expression::ORIGIN_BLOCK_ROW_NUM_COL_NAME;
use databend_common_expression::ORIGIN_BLOCK_ROW_NUM_COLUMN_ID;
use databend_common_expression::ROW_ID_COLUMN_ID;
use databend_common_expression::SEARCH_MATCHED_COLUMN_ID;
use databend_common_expression::SEARCH_SCORE_COLUMN_ID;
use databend_common_expression::SEGMENT_NAME_COLUMN_ID;
use databend_common_expression::SNAPSHOT_NAME_COLUMN_ID;
use databend_common_expression::Scalar;
use databend_common_expression::ScalarRef;
use databend_common_expression::TableDataType;
use databend_common_expression::TableSchema;
use databend_common_expression::VECTOR_SCORE_COLUMN_ID;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalDataType;
use databend_common_expression::types::DecimalSize;
use databend_common_expression::types::Float32Type;
use databend_common_expression::types::Int64Type;
use databend_common_expression::types::MutableBitmap;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::StringType;
use databend_common_expression::types::UInt64Type;
use databend_common_expression::types::decimal::DecimalScalar;
use databend_common_expression::types::number::F32;
use databend_common_expression::types::number::NumberScalar;
use databend_storages_common_table_meta::meta::NUM_BLOCK_ID_BITS;
use databend_storages_common_table_meta::meta::try_extract_uuid_str_from_path;
use roaring::RoaringTreemap;
use uuid::Uuid;

// Segment and Block id Bits when generate internal column `_row_id`
// Assumes that the max block count of a segment is 2 ^ NUM_BLOCK_ID_BITS
// Since `DEFAULT_BLOCK_PER_SEGMENT` is 1000, so `block_id` 10 bits is enough.
// for compact_segment, we will get 2*thresholds-1 blocks in one segment at most.
pub const NUM_SEGMENT_ID_BITS: usize = 22;
pub const NUM_ROW_ID_PREFIX_BITS: usize = NUM_BLOCK_ID_BITS + NUM_SEGMENT_ID_BITS;

#[inline(always)]
pub fn compute_row_id_prefix(seg_id: u64, block_id: u64) -> u64 {
    // `seg_id` is the offset in the segment list in the snapshot meta.
    // The bigger the `seg_id`, the older the segment.
    // So, to make the row id monotonic increasing, we need to reverse the `seg_id`.
    let seg_id = (!seg_id) & ((1 << NUM_SEGMENT_ID_BITS) - 1);
    let block_id = block_id & ((1 << NUM_BLOCK_ID_BITS) - 1);
    ((seg_id << NUM_BLOCK_ID_BITS) | block_id) & ((1 << NUM_ROW_ID_PREFIX_BITS) - 1)
}

#[inline(always)]
pub fn compute_row_id(prefix: u64, idx: u64) -> u64 {
    (prefix << (64 - NUM_ROW_ID_PREFIX_BITS)) | (idx & ((1 << (64 - NUM_ROW_ID_PREFIX_BITS)) - 1))
}

#[inline(always)]
pub fn split_row_id(id: u64) -> (u64, u64) {
    let prefix = id >> (64 - NUM_ROW_ID_PREFIX_BITS);
    let idx = id & ((1 << (64 - NUM_ROW_ID_PREFIX_BITS)) - 1);
    (prefix, idx)
}

pub fn split_prefix(id: u64) -> (u64, u64) {
    let block_id = id & ((1 << NUM_BLOCK_ID_BITS) - 1);

    let seg_id = id >> NUM_BLOCK_ID_BITS;
    let seg_id = (!seg_id) & ((1 << NUM_SEGMENT_ID_BITS) - 1);
    (seg_id, block_id)
}

#[inline(always)]
pub fn block_id_in_segment(block_num: usize, block_idx: usize) -> usize {
    block_num - block_idx - 1
}

#[inline(always)]
pub fn block_idx_in_segment(block_num: usize, block_id: usize) -> usize {
    block_num - (block_id + 1)
}

// meta data for generate internal columns
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, Default, PartialEq)]
pub struct InternalColumnMeta {
    pub segment_idx: usize,
    pub block_id: usize,
    pub block_location: String,
    pub segment_location: String,
    pub snapshot_location: Option<String>,
    /// The row offsets in the block.
    pub offsets: Option<RoaringTreemap>,
    pub base_block_ids: Option<Scalar>,
    pub inner: Option<BlockMetaInfoPtr>,
    // The search matched rows in the block (aligned with `matched_scores` when present).
    pub matched_rows: Option<Vec<usize>>,
    // Optional scores for the matched rows.
    pub matched_scores: Option<Vec<F32>>,
    /// The vector scores of the output rows, in order.
    pub vector_scores: Option<Vec<F32>>,
    /// Iceberg v3 row-lineage `_iceberg_row_id` values (`Nullable(Int64)`).
    #[serde(default)]
    pub iceberg_row_ids: Option<Vec<Option<i64>>>,
    /// Iceberg v3 row-lineage `_last_updated_sequence_number` values (`Nullable(Int64)`).
    #[serde(default)]
    pub last_updated_sequence_numbers: Option<Vec<Option<i64>>>,
}

#[typetag::serde(name = "internal_column_meta")]
impl BlockMetaInfo for InternalColumnMeta {
    fn equals(&self, info: &Box<dyn BlockMetaInfo>) -> bool {
        InternalColumnMeta::downcast_ref_from(info).is_some_and(|other| self == other)
    }

    fn clone_self(&self) -> Box<dyn BlockMetaInfo> {
        Box::new(self.clone())
    }
}

impl InternalColumnMeta {
    pub fn from_meta(info: &BlockMetaInfoPtr) -> Result<&InternalColumnMeta> {
        InternalColumnMeta::downcast_ref_from(info).ok_or_else(|| {
            ErrorCode::Internal("Cannot downcast from BlockMetaInfo to InternalColumnMeta.")
        })
    }
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum RowIdKind {
    Update,
    Delete,
}

#[typetag::serde(name = "row_id_kind")]
impl BlockMetaInfo for RowIdKind {
    fn equals(&self, info: &Box<dyn BlockMetaInfo>) -> bool {
        RowIdKind::downcast_ref_from(info).is_some_and(|other| self == other)
    }

    fn clone_self(&self) -> Box<dyn BlockMetaInfo> {
        Box::new(self.clone())
    }
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum InternalColumnType {
    RowId,
    BlockName,
    SegmentName,
    SnapshotName,

    // stream columns
    BaseRowId,
    BaseBlockIds,

    // search columns
    SearchMatched,
    SearchScore,

    // vector columns
    VectorScore,

    FileName,
    FileRowNumber,
    FilePath,
    FileBasename,
    FileContentKey,
    FileLastModified,

    // Keep new variants at the end to preserve serialized enum ordering.
    ChangeRowId,
    IcebergRowId,
    LastUpdatedSequenceNumber,
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct InternalColumn {
    pub column_name: String,
    pub column_type: InternalColumnType,
}

impl InternalColumn {
    pub fn new(name: &str, column_type: InternalColumnType) -> Self {
        InternalColumn {
            column_name: name.to_string(),
            column_type,
        }
    }

    pub fn column_type(&self) -> &InternalColumnType {
        &self.column_type
    }

    pub fn table_data_type(&self) -> TableDataType {
        match &self.column_type {
            InternalColumnType::RowId => TableDataType::Number(NumberDataType::UInt64),
            InternalColumnType::BlockName => TableDataType::String,
            InternalColumnType::SegmentName => TableDataType::String,
            InternalColumnType::SnapshotName => TableDataType::String,
            InternalColumnType::BaseRowId => TableDataType::String,
            InternalColumnType::BaseBlockIds => TableDataType::Array(Box::new(
                TableDataType::Decimal(DecimalDataType::Decimal128(DecimalSize::default_128())),
            )),
            InternalColumnType::ChangeRowId => TableDataType::String,
            InternalColumnType::SearchMatched => TableDataType::Boolean,
            InternalColumnType::SearchScore => TableDataType::Number(NumberDataType::Float32),
            InternalColumnType::VectorScore => TableDataType::Number(NumberDataType::Float32),
            InternalColumnType::FileName => TableDataType::String,
            InternalColumnType::FileRowNumber => TableDataType::Number(NumberDataType::UInt64),
            InternalColumnType::FilePath => TableDataType::String,
            InternalColumnType::FileBasename => TableDataType::String,
            InternalColumnType::FileContentKey => {
                TableDataType::Nullable(Box::new(TableDataType::String))
            }
            InternalColumnType::FileLastModified => {
                TableDataType::Nullable(Box::new(TableDataType::Timestamp))
            }
            InternalColumnType::IcebergRowId | InternalColumnType::LastUpdatedSequenceNumber => {
                TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::Int64)))
            }
        }
    }

    pub fn data_type(&self) -> DataType {
        let t = &self.table_data_type();
        t.into()
    }

    pub fn column_name(&self) -> &String {
        &self.column_name
    }

    pub fn column_id(&self) -> ColumnId {
        match &self.column_type {
            InternalColumnType::RowId => ROW_ID_COLUMN_ID,
            InternalColumnType::BlockName => BLOCK_NAME_COLUMN_ID,
            InternalColumnType::SegmentName => SEGMENT_NAME_COLUMN_ID,
            InternalColumnType::SnapshotName => SNAPSHOT_NAME_COLUMN_ID,
            InternalColumnType::BaseRowId => BASE_ROW_ID_COLUMN_ID,
            InternalColumnType::BaseBlockIds => BASE_BLOCK_IDS_COLUMN_ID,
            InternalColumnType::ChangeRowId => CHANGE_ROW_ID_COLUMN_ID,
            InternalColumnType::SearchMatched => SEARCH_MATCHED_COLUMN_ID,
            InternalColumnType::SearchScore => SEARCH_SCORE_COLUMN_ID,
            InternalColumnType::VectorScore => VECTOR_SCORE_COLUMN_ID,
            InternalColumnType::FileName => FILENAME_COLUMN_ID,
            InternalColumnType::FileRowNumber => FILE_ROW_NUMBER_COLUMN_ID,
            InternalColumnType::FilePath => FILE_PATH_COLUMN_ID,
            InternalColumnType::FileBasename => FILE_BASENAME_COLUMN_ID,
            InternalColumnType::FileContentKey => FILE_CONTENT_KEY_COLUMN_ID,
            InternalColumnType::FileLastModified => FILE_LAST_MODIFIED_COLUMN_ID,
            InternalColumnType::IcebergRowId => ICEBERG_ROW_ID_COLUMN_ID,
            InternalColumnType::LastUpdatedSequenceNumber => LAST_UPDATED_SEQ_NUM_COLUMN_ID,
        }
    }

    pub fn dependencies(&self) -> &'static [ColumnId] {
        match self.column_type {
            InternalColumnType::ChangeRowId => {
                &[ORIGIN_BLOCK_ID_COLUMN_ID, ORIGIN_BLOCK_ROW_NUM_COLUMN_ID]
            }
            _ => &[],
        }
    }

    pub fn generate_column_values(
        &self,
        meta: &InternalColumnMeta,
        block: &DataBlock,
        schema: &TableSchema,
    ) -> Result<BlockEntry> {
        let num_rows = block.num_rows();
        let entry = match &self.column_type {
            InternalColumnType::RowId => {
                let block_id = meta.block_id as u64;
                let seg_id = meta.segment_idx as u64;
                let high_32bit = compute_row_id_prefix(seg_id, block_id);
                let mut row_ids = Vec::with_capacity(num_rows);
                if let Some(offsets) = &meta.offsets {
                    for i in offsets.iter() {
                        let row_id = compute_row_id(high_32bit, i);
                        row_ids.push(row_id);
                    }
                } else {
                    for i in 0..num_rows {
                        let row_id = compute_row_id(high_32bit, i as u64);
                        row_ids.push(row_id);
                    }
                }

                UInt64Type::from_data(row_ids).into()
            }
            InternalColumnType::BlockName => BlockEntry::new_const_column_arg::<StringType>(
                meta.block_location.clone(),
                num_rows,
            ),
            InternalColumnType::SegmentName => BlockEntry::new_const_column_arg::<StringType>(
                meta.segment_location.clone(),
                num_rows,
            ),
            InternalColumnType::SnapshotName => BlockEntry::new_const_column_arg::<StringType>(
                meta.snapshot_location.clone().unwrap_or_default(),
                num_rows,
            ),
            InternalColumnType::BaseRowId => {
                let (uuid, offsets) = base_row_id_components(meta, num_rows)?;
                StringType::from_data(offsets.map(|offset| format!("{uuid}{offset:06x}"))).into()
            }
            InternalColumnType::BaseBlockIds => {
                assert!(meta.base_block_ids.is_some());
                BlockEntry::new_const_column(
                    DataType::Array(Box::new(DataType::Decimal(DecimalSize::default_128()))),
                    meta.base_block_ids.clone().unwrap(),
                    num_rows,
                )
            }
            InternalColumnType::ChangeRowId => {
                let origin_block_id_index = schema.index_of(ORIGIN_BLOCK_ID_COL_NAME)?;
                let origin_row_num_index = schema.index_of(ORIGIN_BLOCK_ROW_NUM_COL_NAME)?;
                if [origin_block_id_index, origin_row_num_index]
                    .into_iter()
                    .any(|index| index >= block.num_columns())
                {
                    return Err(ErrorCode::Internal(
                        "change$row_id dependencies are missing from the input block",
                    ));
                }

                let origin_block_ids = block.get_by_offset(origin_block_id_index);
                let origin_row_nums = block.get_by_offset(origin_row_num_index);
                let (base_uuid, base_offsets) = base_row_id_components(meta, num_rows)?;
                let mut row_ids = Vec::with_capacity(num_rows);
                for (row, base_offset) in base_offsets.enumerate() {
                    let row_id = match origin_block_ids.index(row) {
                        Some(ScalarRef::Null) => format!("{base_uuid}{base_offset:06x}"),
                        Some(ScalarRef::Decimal(DecimalScalar::Decimal128(block_id, _))) => {
                            let Some(ScalarRef::Number(NumberScalar::UInt64(row_num))) =
                                origin_row_nums.index(row)
                            else {
                                return Err(ErrorCode::Internal(
                                    "invalid _origin_block_row_num for change$row_id",
                                ));
                            };
                            format!(
                                "{}{:06x}",
                                Uuid::from_u128(block_id as u128).as_simple(),
                                row_num
                            )
                        }
                        _ => {
                            return Err(ErrorCode::Internal(
                                "invalid _origin_block_id for change$row_id",
                            ));
                        }
                    };
                    row_ids.push(row_id);
                }
                StringType::from_data(row_ids).into()
            }
            InternalColumnType::SearchMatched => {
                assert!(meta.matched_rows.is_some());
                let matched_rows = meta.matched_rows.as_ref().unwrap();
                let mut bitmap = MutableBitmap::from_len_zeroed(num_rows);
                for idx in matched_rows.iter() {
                    debug_assert!(*idx < num_rows);
                    bitmap.set(*idx, true);
                }
                Column::Boolean(bitmap.into()).into()
            }
            InternalColumnType::SearchScore => {
                assert!(meta.matched_rows.is_some());
                assert!(meta.matched_scores.is_some());
                let matched_rows = meta.matched_rows.as_ref().unwrap();
                let matched_scores = meta.matched_scores.as_ref().unwrap();
                debug_assert_eq!(matched_rows.len(), matched_scores.len());

                let mut scores = vec![F32::from(0_f32); num_rows];
                for (idx, score) in matched_rows.iter().zip(matched_scores.iter()) {
                    debug_assert!(*idx < num_rows);
                    if let Some(val) = scores.get_mut(*idx) {
                        *val = *score;
                    }
                }
                Float32Type::from_data(scores).into()
            }
            InternalColumnType::VectorScore => {
                let scores = meta
                    .vector_scores
                    .as_ref()
                    .filter(|scores| scores.len() == num_rows)
                    .ok_or_else(|| {
                        ErrorCode::Internal(
                            "vector scores are missing or do not match the block rows",
                        )
                    })?;
                Float32Type::from_data(scores.clone()).into()
            }
            InternalColumnType::IcebergRowId => {
                nullable_int64_entry(meta.iceberg_row_ids.as_deref(), num_rows, "_iceberg_row_id")?
            }
            InternalColumnType::LastUpdatedSequenceNumber => nullable_int64_entry(
                meta.last_updated_sequence_numbers.as_deref(),
                num_rows,
                "_last_updated_sequence_number",
            )?,
            InternalColumnType::FileName
            | InternalColumnType::FileRowNumber
            | InternalColumnType::FilePath
            | InternalColumnType::FileBasename
            | InternalColumnType::FileContentKey
            | InternalColumnType::FileLastModified => {
                todo!("generate_column_values not support for file related")
            }
        };
        Ok(entry)
    }
}

fn base_row_id_components(
    meta: &InternalColumnMeta,
    num_rows: usize,
) -> Result<(&str, Box<dyn Iterator<Item = u64> + '_>)> {
    let uuid = try_extract_uuid_str_from_path(&meta.block_location).map_err(|e| {
        e.add_message(format!(
            "invalid block location for internal row ID: {}",
            meta.block_location
        ))
    })?;
    let offsets: Box<dyn Iterator<Item = u64> + '_> = match &meta.offsets {
        Some(offsets) => Box::new(offsets.iter()),
        None => Box::new(0..num_rows as u64),
    };
    Ok((uuid, offsets))
}

fn nullable_int64_entry(
    values: Option<&[Option<i64>]>,
    num_rows: usize,
    column_name: &str,
) -> Result<BlockEntry> {
    let data_type = DataType::Nullable(Box::new(DataType::Number(NumberDataType::Int64)));
    match values {
        Some(vals) => {
            if vals.len() != num_rows {
                return Err(ErrorCode::Internal(format!(
                    "{column_name} values length ({}) does not match block rows ({num_rows})",
                    vals.len()
                )));
            }
            Ok(Int64Type::from_opt_data(vals.iter().copied()).into())
        }
        None => Ok(BlockEntry::new_const_column(
            data_type,
            Scalar::Null,
            num_rows,
        )),
    }
}
