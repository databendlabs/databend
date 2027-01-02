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

//! Apache Iceberg Format Version 3 Row Lineage reader support (`_iceberg_row_id` and
//! `_last_updated_sequence_number`).
//!
//! Per the Apache Iceberg v3 specification:
//! - Every row in a v3 data file has a stable 64-bit `_row_id`:
//!   - If physical column field ID `2147483540` is present in the Parquet file and non-null at
//!     row `pos`, that stored value is used (e.g. rows rewritten by Copy-on-Write compaction).
//!   - Otherwise, when the file has an inherited/assigned `first_row_id`, the row's ID is
//!     `first_row_id + pos`, where `pos` is the 0-based physical row offset in the Parquet file
//!     before any delete or filter selection.
//!   - On v1/v2 data files where `first_row_id` is `None`, `_iceberg_row_id` evaluates to `NULL`.
//! - Every row also has a 64-bit `_last_updated_sequence_number`:
//!   - If physical column field ID `2147483539` is present in the Parquet file and non-null at
//!     row `pos`, that stored value is used.
//!   - Otherwise, the file's `data_sequence_number` is used (`NULL` when absent).

use arrow_array::Array;
use arrow_array::Int64Array;
use arrow_cast::cast;
use arrow_schema::DataType;
use databend_common_catalog::plan::InternalColumnType;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use parquet::arrow::FieldLevels;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReader;
use parquet::arrow::arrow_reader::RowSelection;
use parquet::arrow::parquet_to_arrow_field_levels;
use parquet::schema::types::SchemaDescriptor;
use roaring::RoaringTreemap;

use crate::parquet_reader::InMemoryRowGroup;

/// Apache Iceberg v3 reserved physical field ID for `_row_id`.
pub const ICEBERG_PHYSICAL_ROW_ID_FIELD_ID: i32 = 2_147_483_540;
/// Apache Iceberg v3 reserved physical field ID for `_last_updated_sequence_number`.
pub const ICEBERG_PHYSICAL_LAST_UPDATED_SEQ_FIELD_ID: i32 = 2_147_483_539;

/// Requested Iceberg v3 row-lineage virtual columns for a scan.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct RowLineageRequest {
    pub need_row_id: bool,
    pub need_last_updated_seq: bool,
}

impl RowLineageRequest {
    pub fn from_internal_columns(columns: &[InternalColumnType]) -> Self {
        Self {
            need_row_id: columns.contains(&InternalColumnType::IcebergRowId),
            need_last_updated_seq: columns.contains(&InternalColumnType::LastUpdatedSequenceNumber),
        }
    }

    #[inline]
    pub fn is_enabled(self) -> bool {
        self.need_row_id || self.need_last_updated_seq
    }
}

/// Per-file resolved Iceberg v3 row-lineage metadata and optional physical override projection.
pub(crate) struct FileRowLineageDescriptor {
    request: RowLineageRequest,
    first_row_id: Option<i64>,
    data_sequence_number: Option<i64>,
    physical_overrides: Option<PhysicalLineageProjection>,
}

struct PhysicalLineageProjection {
    projection: ProjectionMask,
    field_levels: FieldLevels,
    row_id_col_idx: Option<usize>,
    last_updated_seq_col_idx: Option<usize>,
}

impl FileRowLineageDescriptor {
    pub fn try_create(
        request: RowLineageRequest,
        file_schema: &SchemaDescriptor,
        first_row_id: Option<i64>,
        data_sequence_number: Option<i64>,
    ) -> Result<Option<Self>> {
        if !request.is_enabled() {
            return Ok(None);
        }
        let row_id_leaf = request
            .need_row_id
            .then(|| find_top_level_leaf_by_id(file_schema, ICEBERG_PHYSICAL_ROW_ID_FIELD_ID))
            .flatten();
        let seq_leaf = request
            .need_last_updated_seq
            .then(|| {
                find_top_level_leaf_by_id(file_schema, ICEBERG_PHYSICAL_LAST_UPDATED_SEQ_FIELD_ID)
            })
            .flatten();

        let physical_overrides = if row_id_leaf.is_some() || seq_leaf.is_some() {
            let mut leaves = Vec::with_capacity(2);
            if let Some(leaf) = row_id_leaf {
                leaves.push(leaf);
            }
            if let Some(leaf) = seq_leaf {
                leaves.push(leaf);
            }
            leaves.sort_unstable();
            leaves.dedup();
            let row_id_col_idx =
                row_id_leaf.and_then(|target| leaves.iter().position(|&l| l == target));
            let last_updated_seq_col_idx =
                seq_leaf.and_then(|target| leaves.iter().position(|&l| l == target));
            let projection = ProjectionMask::leaves(file_schema, leaves);
            let field_levels =
                parquet_to_arrow_field_levels(file_schema, projection.clone(), None)?;
            Some(PhysicalLineageProjection {
                projection,
                field_levels,
                row_id_col_idx,
                last_updated_seq_col_idx,
            })
        } else {
            None
        };

        Ok(Some(Self {
            request,
            first_row_id,
            data_sequence_number,
            physical_overrides,
        }))
    }

    pub fn physical_projection(&self) -> Option<&ProjectionMask> {
        self.physical_overrides.as_ref().map(|p| &p.projection)
    }

    /// Decodes any physical lineage override columns for the surviving rows of `row_group` on the
    /// CPU worker pool (`RowGroupRead::advance`). Zero Parquet decoding is performed when the file
    /// has no physical override columns `2147483540` / `2147483539`.
    pub fn build_row_group_cursor(
        &self,
        row_group: &InMemoryRowGroup,
        selection: Option<RowSelection>,
    ) -> Result<RowGroupLineageCursor> {
        let Some(phys) = &self.physical_overrides else {
            return Ok(RowGroupLineageCursor {
                request: self.request,
                first_row_id: self.first_row_id,
                data_sequence_number: self.data_sequence_number,
                physical_row_ids: None,
                physical_seq_nums: None,
                cursor_idx: 0,
            });
        };

        let num_rows = selection
            .as_ref()
            .map_or_else(|| row_group.row_count(), RowSelection::row_count);
        if num_rows == 0 {
            return Ok(RowGroupLineageCursor {
                request: self.request,
                first_row_id: self.first_row_id,
                data_sequence_number: self.data_sequence_number,
                physical_row_ids: None,
                physical_seq_nums: None,
                cursor_idx: 0,
            });
        }

        let mut reader = ParquetRecordBatchReader::try_new_with_row_groups(
            &phys.field_levels,
            row_group,
            num_rows,
            selection,
        )?;
        let Some(batch) = reader.next().transpose()? else {
            return Err(ErrorCode::ParquetFileInvalid(format!(
                "Parquet row-lineage override columns decoded 0 rows, expected {num_rows}"
            )));
        };
        if batch.num_rows() != num_rows {
            return Err(ErrorCode::ParquetFileInvalid(format!(
                "Parquet row-lineage override columns decoded {} rows, expected {num_rows}",
                batch.num_rows()
            )));
        }

        let decode_i64_col = |col_idx: Option<usize>| -> Result<Option<Int64Array>> {
            let Some(idx) = col_idx else {
                return Ok(None);
            };
            let raw = batch.column(idx);
            let casted = if raw.data_type() == &DataType::Int64 {
                raw.clone()
            } else {
                cast(raw.as_ref(), &DataType::Int64)?
            };
            let arr = casted
                .as_any()
                .downcast_ref::<Int64Array>()
                .cloned()
                .ok_or_else(|| {
                    ErrorCode::ParquetFileInvalid(
                        "Invalid physical type for Iceberg row-lineage column",
                    )
                })?;
            Ok(Some(arr))
        };

        Ok(RowGroupLineageCursor {
            request: self.request,
            first_row_id: self.first_row_id,
            data_sequence_number: self.data_sequence_number,
            physical_row_ids: decode_i64_col(phys.row_id_col_idx)?,
            physical_seq_nums: decode_i64_col(phys.last_updated_seq_col_idx)?,
            cursor_idx: 0,
        })
    }
}

/// Streaming per-row-group cursor producing `(iceberg_row_ids, last_updated_sequence_numbers)`
/// aligned with each output `DataBlock`'s surviving physical file positions (`offsets`).
pub(crate) struct RowGroupLineageCursor {
    request: RowLineageRequest,
    first_row_id: Option<i64>,
    data_sequence_number: Option<i64>,
    physical_row_ids: Option<Int64Array>,
    physical_seq_nums: Option<Int64Array>,
    cursor_idx: usize,
}

pub(crate) type LineageBatchValues = (Option<Vec<Option<i64>>>, Option<Vec<Option<i64>>>);

impl RowGroupLineageCursor {
    pub fn new_unindexed(
        request: RowLineageRequest,
        first_row_id: Option<i64>,
        data_sequence_number: Option<i64>,
    ) -> Self {
        Self {
            request,
            first_row_id,
            data_sequence_number,
            physical_row_ids: None,
            physical_seq_nums: None,
            cursor_idx: 0,
        }
    }

    pub fn next_batch(&mut self, offsets: &RoaringTreemap) -> Result<LineageBatchValues> {
        let count = offsets.len() as usize;
        let mut row_ids = self.request.need_row_id.then(|| Vec::with_capacity(count));
        let mut seq_nums = self
            .request
            .need_last_updated_seq
            .then(|| Vec::with_capacity(count));

        for pos in offsets.iter() {
            let idx = self.cursor_idx;
            self.cursor_idx += 1;

            if let Some(out) = row_ids.as_mut() {
                let val = match self.physical_row_ids.as_ref() {
                    Some(arr) if idx < arr.len() && !arr.is_null(idx) => Some(arr.value(idx)),
                    Some(arr) if idx >= arr.len() => {
                        return Err(ErrorCode::ParquetFileInvalid(
                            "Iceberg physical _row_id column ended before row group finished",
                        ));
                    }
                    _ => match self.first_row_id {
                        Some(base) => {
                            let pos_i64 = i64::try_from(pos).map_err(|_| {
                                ErrorCode::ParquetFileInvalid(
                                    "Parquet row position exceeds i64 range for Iceberg _row_id",
                                )
                            })?;
                            Some(base.checked_add(pos_i64).ok_or_else(|| {
                                ErrorCode::ParquetFileInvalid(
                                    "Iceberg v3 _row_id overflow when adding first_row_id + pos",
                                )
                            })?)
                        }
                        None => None,
                    },
                };
                out.push(val);
            }

            if let Some(out) = seq_nums.as_mut() {
                let val = match self.physical_seq_nums.as_ref() {
                    Some(arr) if idx < arr.len() && !arr.is_null(idx) => Some(arr.value(idx)),
                    Some(arr) if idx >= arr.len() => {
                        return Err(ErrorCode::ParquetFileInvalid(
                            "Iceberg physical _last_updated_sequence_number column ended before row group finished",
                        ));
                    }
                    _ => self.data_sequence_number,
                };
                out.push(val);
            }
        }

        Ok((row_ids, seq_nums))
    }
}

fn find_top_level_leaf_by_id(file_schema: &SchemaDescriptor, field_id: i32) -> Option<usize> {
    file_schema.columns().iter().position(|col| {
        let info = col.self_type().get_basic_info();
        col.path().parts().len() == 1 && info.has_id() && info.id() == field_id
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use parquet::schema::parser::parse_message_type;

    use super::*;

    #[test]
    fn test_lineage_cursor_inherits_manifest_first_row_id_and_data_seq() {
        let req = RowLineageRequest {
            need_row_id: true,
            need_last_updated_seq: true,
        };
        let mut cursor = RowGroupLineageCursor::new_unindexed(req, Some(1000), Some(7));
        let mut offsets = RoaringTreemap::new();
        offsets.insert(0);
        offsets.insert(3);
        offsets.insert(9);

        let (row_ids, seqs) = cursor.next_batch(&offsets).unwrap();
        assert_eq!(row_ids, Some(vec![Some(1000), Some(1003), Some(1009)]));
        assert_eq!(seqs, Some(vec![Some(7), Some(7), Some(7)]));
    }

    #[test]
    fn test_lineage_cursor_prefers_non_null_physical_overrides_and_falls_back_on_nulls() {
        let req = RowLineageRequest {
            need_row_id: true,
            need_last_updated_seq: true,
        };
        let mut cursor = RowGroupLineageCursor {
            request: req,
            first_row_id: Some(500),
            data_sequence_number: Some(12),
            // Row 0: preserved from compaction (id=42, seq=3); Row 1: newly inserted (NULL -> inherit 500+5, seq=12).
            physical_row_ids: Some(Int64Array::from(vec![Some(42), None])),
            physical_seq_nums: Some(Int64Array::from(vec![Some(3), None])),
            cursor_idx: 0,
        };
        let mut offsets = RoaringTreemap::new();
        offsets.insert(2);
        offsets.insert(5);

        let (row_ids, seqs) = cursor.next_batch(&offsets).unwrap();
        assert_eq!(row_ids, Some(vec![Some(42), Some(505)]));
        assert_eq!(seqs, Some(vec![Some(3), Some(12)]));
    }

    #[test]
    fn test_lineage_cursor_returns_null_on_v2_files_without_first_row_id() {
        let req = RowLineageRequest {
            need_row_id: true,
            need_last_updated_seq: true,
        };
        let mut cursor = RowGroupLineageCursor::new_unindexed(req, None, Some(4));
        let mut offsets = RoaringTreemap::new();
        offsets.insert(0);
        offsets.insert(1);

        let (row_ids, seqs) = cursor.next_batch(&offsets).unwrap();
        assert_eq!(row_ids, Some(vec![None, None]));
        assert_eq!(seqs, Some(vec![Some(4), Some(4)]));
    }

    #[test]
    fn test_file_row_lineage_descriptor_detects_reserved_physical_columns() {
        let plain_schema = SchemaDescriptor::new(Arc::new(
            parse_message_type("message m { optional int64 id = 1; }").unwrap(),
        ));
        let req = RowLineageRequest {
            need_row_id: true,
            need_last_updated_seq: true,
        };
        let plain_desc =
            FileRowLineageDescriptor::try_create(req, &plain_schema, Some(100), Some(2))
                .unwrap()
                .unwrap();
        assert!(plain_desc.physical_projection().is_none());

        let compacted_schema = SchemaDescriptor::new(Arc::new(
            parse_message_type(
                "message m { optional int64 id = 1; optional int64 _row_id = 2147483540; optional int64 _last_updated_sequence_number = 2147483539; }",
            )
            .unwrap(),
        ));
        let compacted_desc =
            FileRowLineageDescriptor::try_create(req, &compacted_schema, Some(100), Some(2))
                .unwrap()
                .unwrap();
        assert!(compacted_desc.physical_projection().is_some());
    }
}
