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
use std::sync::Arc;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockEntry;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::BlockMetaInfoPtr;
use databend_common_expression::ColumnId;
use databend_common_expression::FromData;
use databend_common_expression::ORIGIN_BLOCK_ID_COLUMN_ID;
use databend_common_expression::ORIGIN_BLOCK_ROW_NUM_COLUMN_ID;
use databend_common_expression::ORIGIN_VERSION_COLUMN_ID;
use databend_common_expression::Scalar;
use databend_common_expression::TableDataType;
use databend_common_expression::TableField;
use databend_common_expression::Value;
use databend_common_expression::types::AnyType;
use databend_common_expression::types::ArgType;
use databend_common_expression::types::DataType;
use databend_common_expression::types::DecimalDataType;
use databend_common_expression::types::DecimalSize;
use databend_common_expression::types::NumberDataType;
use databend_common_expression::types::ReturnType;
use databend_common_expression::types::UInt64Type;
use databend_common_expression::types::decimal::DecimalScalar;
use databend_storages_common_table_meta::meta::try_extract_uuid_str_from_path;
use roaring::RoaringTreemap;
use uuid::Uuid;

use crate::plan::PartInfo;
use crate::plan::PartInfoPtr;
use crate::plan::Partitions;

#[derive(serde::Serialize, serde::Deserialize, PartialEq)]
pub struct StreamTablePart {
    inner: Partitions,
    base_block_ids: Scalar,
}

#[typetag::serde(name = "stream")]
impl PartInfo for StreamTablePart {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn equals(&self, info: &Box<dyn PartInfo>) -> bool {
        info.as_any()
            .downcast_ref::<StreamTablePart>()
            .is_some_and(|other| self == other)
    }

    fn hash(&self) -> u64 {
        0
    }
}

impl StreamTablePart {
    pub fn create(inner: Partitions, base_block_ids: Scalar) -> Arc<Box<dyn PartInfo>> {
        Arc::new(Box::new(StreamTablePart {
            inner,
            base_block_ids,
        }))
    }

    pub fn from_part(info: &PartInfoPtr) -> Option<&StreamTablePart> {
        info.as_any().downcast_ref::<StreamTablePart>()
    }

    pub fn inner(&self) -> Partitions {
        self.inner.clone()
    }

    pub fn base_block_ids(&self) -> Scalar {
        self.base_block_ids.clone()
    }
}

// meta data for generate internal columns
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
pub struct StreamColumnMeta {
    pub block_id: i128,
    #[serde(default)]
    pub block_row_offset: usize,
    pub inner: Option<BlockMetaInfoPtr>,
    /// The offsets in the block of the rows of the data block, when filters dropped rows of
    /// the block. `None` when the data block holds the rows of the block from its row
    /// `block_row_offset` on, in order.
    #[serde(default)]
    pub offsets: Option<RoaringTreemap>,
}

#[typetag::serde(name = "stream_column_meta")]
impl BlockMetaInfo for StreamColumnMeta {
    fn equals(&self, info: &Box<dyn BlockMetaInfo>) -> bool {
        StreamColumnMeta::downcast_ref_from(info).is_some_and(|other| self == other)
    }

    fn clone_self(&self) -> Box<dyn BlockMetaInfo> {
        Box::new(self.clone())
    }
}

impl StreamColumnMeta {
    pub fn from_meta(info: &BlockMetaInfoPtr) -> Result<&StreamColumnMeta> {
        StreamColumnMeta::downcast_ref_from(info).ok_or_else(|| {
            ErrorCode::Internal("Cannot downcast from BlockMetaInfo to StreamColumnMeta.")
        })
    }

    pub fn build_origin_block_id(&self) -> Value<AnyType> {
        Value::Scalar(Scalar::Decimal(DecimalScalar::Decimal128(
            self.block_id,
            DecimalSize::default_128(),
        )))
    }
}

/// `_origin_block_row_num` of the `num_rows` rows of a block from its row `block_row_offset` on.
pub fn build_origin_block_row_num(block_row_offset: usize, num_rows: usize) -> BlockEntry {
    let base = block_row_offset as u64;
    UInt64Type::from_data(base..base + num_rows as u64)
        .wrap_nullable(None)
        .into()
}

/// `_origin_block_row_num` of the `num_rows` rows at `offsets` in a block: the rows are numbered
/// by their offsets in the block, not by their positions among the rows that filters left.
fn build_origin_block_row_num_at(offsets: &RoaringTreemap, num_rows: usize) -> Result<BlockEntry> {
    if offsets.len() != num_rows as u64 {
        return Err(ErrorCode::Internal(format!(
            "stream column meta has {} row offsets for a block of {} rows",
            offsets.len(),
            num_rows
        )));
    }
    let column = UInt64Type::column_from_iter(offsets.iter(), &[]);
    Ok(UInt64Type::upcast_column(column).wrap_nullable(None).into())
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq, Eq)]
pub enum StreamColumnType {
    OriginVersion,
    OriginBlockId,
    OriginRowNum,
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct StreamColumn {
    pub column_name: String,
    pub column_type: StreamColumnType,
}

impl StreamColumn {
    pub fn new(name: &str, column_type: StreamColumnType) -> Self {
        Self {
            column_name: name.to_string(),
            column_type,
        }
    }

    pub fn table_field(&self) -> TableField {
        TableField::new_from_column_id(&self.column_name, self.table_data_type(), self.column_id())
    }

    pub fn column_type(&self) -> &StreamColumnType {
        &self.column_type
    }

    pub fn table_data_type(&self) -> TableDataType {
        match self.column_type {
            StreamColumnType::OriginVersion => {
                TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::UInt64)))
            }
            StreamColumnType::OriginBlockId => TableDataType::Nullable(Box::new(
                TableDataType::Decimal(DecimalDataType::Decimal128(DecimalSize::default_128())),
            )),
            StreamColumnType::OriginRowNum => {
                TableDataType::Nullable(Box::new(TableDataType::Number(NumberDataType::UInt64)))
            }
        }
    }

    pub fn column_name(&self) -> &str {
        &self.column_name
    }

    pub fn data_type(&self) -> DataType {
        let t = &self.table_data_type();
        t.into()
    }

    pub fn column_id(&self) -> ColumnId {
        match &self.column_type {
            StreamColumnType::OriginVersion => ORIGIN_VERSION_COLUMN_ID,
            StreamColumnType::OriginBlockId => ORIGIN_BLOCK_ID_COLUMN_ID,
            StreamColumnType::OriginRowNum => ORIGIN_BLOCK_ROW_NUM_COLUMN_ID,
        }
    }

    pub fn generate_column_values(
        &self,
        meta: &StreamColumnMeta,
        num_rows: usize,
    ) -> Result<BlockEntry> {
        match &self.column_type {
            StreamColumnType::OriginVersion => unreachable!(),
            StreamColumnType::OriginBlockId => {
                Ok(BlockEntry::new(meta.build_origin_block_id(), || {
                    (
                        DataType::Nullable(Box::new(DataType::Decimal(DecimalSize::default_128()))),
                        num_rows,
                    )
                }))
            }
            StreamColumnType::OriginRowNum => match &meta.offsets {
                Some(offsets) => build_origin_block_row_num_at(offsets, num_rows),
                None => Ok(build_origin_block_row_num(meta.block_row_offset, num_rows)),
            },
        }
    }
}

pub fn block_id_from_location(path: &str) -> Result<i128> {
    let uuid = try_extract_uuid_str_from_path(path)
        .map_err(|e| e.add_message(format!("invalid block path {}", path)))?;
    let block_id = Uuid::parse_str(uuid).map_err(|e| e.to_string())?.as_u128();
    Ok(block_id as i128)
}

pub fn gen_mutation_stream_meta(
    inner: Option<BlockMetaInfoPtr>,
    path: &str,
    block_row_offset: usize,
) -> Result<StreamColumnMeta> {
    let block_id = block_id_from_location(path)?;
    Ok(StreamColumnMeta {
        block_id,
        block_row_offset,
        inner,
        offsets: None,
    })
}
