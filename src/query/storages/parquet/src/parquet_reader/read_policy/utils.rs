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
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::TopKSorter;
use parquet::arrow::FieldLevels;
use parquet::arrow::arrow_reader::ParquetRecordBatchReader;
use parquet::arrow::arrow_reader::RowSelection;

use crate::parquet_reader::row_group::InMemoryRowGroup;
use crate::parquet_reader::topk::ParquetTopK;
use crate::parquet_reader::utils::BatchReadPlan;
use crate::parquet_reader::utils::bitmap_to_boolean_array;
use crate::parquet_reader::utils::transform_record_batch;

pub fn read_all(
    data_schema: &DataSchema,
    rg: &InMemoryRowGroup,
    field_levels: &FieldLevels,
    selection: Option<RowSelection>,
    read_plan: &Option<BatchReadPlan>,
    num_rows: usize,
) -> Result<DataBlock> {
    // The row selection may skip every row of the row group, e.g. when deletes remove all of
    // them. The caller then sees an empty block and drops the row group.
    if num_rows == 0 {
        return Ok(DataBlock::empty_with_schema(data_schema));
    }
    let mut reader =
        ParquetRecordBatchReader::try_new_with_row_groups(field_levels, rg, num_rows, selection)?;
    let Some(batch) = reader.next().transpose()? else {
        return Err(ErrorCode::ParquetFileInvalid(format!(
            "parquet column chunks decoded to no rows, expected {num_rows}"
        )));
    };
    check_num_rows(batch.num_rows(), num_rows)?;
    debug_assert!(reader.next().is_none());
    transform_record_batch(data_schema, &batch, read_plan)
}

/// Checks that a read returned the number of rows expected from the row group metadata
/// and the row selection. A column chunk holding fewer values than its row group declares
/// decodes to fewer rows, which must not be combined with columns of other lengths.
pub fn check_num_rows(actual: usize, expected: usize) -> Result<()> {
    if actual != expected {
        return Err(ErrorCode::ParquetFileInvalid(format!(
            "parquet column chunks decoded to {actual} rows, expected {expected}"
        )));
    }
    Ok(())
}

#[inline]
pub fn evaluate_topk(
    block: DataBlock,
    topk: &ParquetTopK,
    selection: &mut Option<RowSelection>,
    sorter: &mut TopKSorter,
) -> Result<Option<DataBlock>> {
    debug_assert!(block.num_columns() >= 1);
    // The topk column must be the first column.
    let topk_col = block.columns()[0].as_column().unwrap();
    let num_rows = topk_col.len();
    let filter = topk.evaluate_column(topk_col, sorter);
    if filter.null_count() == num_rows {
        // All rows are filtered out.
        return Ok(None);
    }
    let block = block.filter_with_bitmap(&filter)?;
    let filter = bitmap_to_boolean_array(filter);
    let sel = RowSelection::from_filters(&[filter]);
    // Update row selection.
    match selection.as_mut() {
        Some(selection) => {
            *selection = selection.and_then(&sel);
        }
        None => {
            *selection = Some(sel);
        }
    }
    Ok(Some(block))
}
