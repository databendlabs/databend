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

use std::collections::VecDeque;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::DataSchema;
use databend_common_expression::TopKSorter;
use databend_common_expression::types::Bitmap;
use parquet::arrow::FieldLevels;
use parquet::arrow::arrow_reader::ParquetRecordBatchReader;
use parquet::arrow::arrow_reader::RowSelection;

use crate::parquet_reader::predicate::ParquetPredicate;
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
    narrow_selection(selection, filter);
    Ok(Some(block))
}

/// Keep the selected rows that pass `filter`, which has one bit per selected row.
pub fn narrow_selection(selection: &mut Option<RowSelection>, filter: Bitmap) {
    let filter = RowSelection::from_filters(&[bitmap_to_boolean_array(filter)]);
    *selection = Some(match selection.take() {
        Some(selection) => selection.and_then(&filter),
        None => filter,
    });
}

/// Decode the columns of `predicate` and evaluate it on the selected rows. Returns [None] if no
/// row passes.
pub fn evaluate_predicate(
    row_group: &InMemoryRowGroup,
    predicate: &ParquetPredicate,
    selection: &Option<RowSelection>,
) -> Result<Option<(DataBlock, Bitmap)>> {
    let num_rows = selected_rows(row_group, selection);
    let block = read_all(
        &DataSchema::from(predicate.schema()),
        row_group,
        predicate.field_levels(),
        selection.clone(),
        predicate.read_plan(),
        num_rows,
    )?;
    let filter = predicate.evaluate_block(&block)?;
    Ok((filter.null_count() < num_rows).then_some((block, filter)))
}

pub fn selected_rows(row_group: &InMemoryRowGroup, selection: &Option<RowSelection>) -> usize {
    selection
        .as_ref()
        .map_or_else(|| row_group.row_count(), |selection| selection.row_count())
}

/// Slice a prefetched block into the batches of the reader of the other columns.
pub fn split_batches(block: &DataBlock, batch_size: usize) -> VecDeque<DataBlock> {
    let num_rows = block.num_rows();
    (0..num_rows)
        .step_by(batch_size)
        .map(|start| block.slice(start..num_rows.min(start + batch_size)))
        .collect()
}
