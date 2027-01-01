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
use std::sync::Arc;

use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_expression::TableSchemaRef;
use databend_common_license::license::Feature;
use databend_common_license::license_manager::LicenseManagerSwitch;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::ColumnMeta;
use databend_storages_common_table_meta::meta::SingleColumnMeta;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;

pub fn column_parquet_metas(
    file_meta: &parquet::file::metadata::ParquetMetaData,
    schema: &TableSchemaRef,
) -> Result<HashMap<ColumnId, ColumnMeta>> {
    // currently we use one group only
    let num_row_groups = file_meta.row_groups().len();
    if num_row_groups != 1 {
        return Err(ErrorCode::ParquetFileInvalid(format!(
            "invalid parquet file, expects only one row group, but got {}",
            num_row_groups
        )));
    }
    // use `to_leaf_column_ids` instead of `to_column_ids` to handle nested type column ids.
    let column_ids = schema.to_leaf_column_ids();
    let row_group = &file_meta.row_groups()[0];
    // Make sure that schema and row_group has the same number column, or else it is a panic error.
    assert_eq!(column_ids.len(), row_group.columns().len());
    let mut col_metas = HashMap::with_capacity(row_group.columns().len());
    for (idx, chunk_meta) in row_group.columns().iter().enumerate() {
        let (offset, len) = chunk_meta.byte_range();
        let res = SingleColumnMeta {
            offset,
            len,
            num_values: chunk_meta.num_values() as u64,
        };
        // use column id as key instead of index
        let column_id = column_ids[idx];
        col_metas.insert(column_id, ColumnMeta::Parquet(res));
    }
    Ok(col_metas)
}

#[async_backtrace::framed]
pub async fn acquire_task_permit(
    io_request_semaphore: Arc<Semaphore>,
) -> Result<OwnedSemaphorePermit> {
    let permit = io_request_semaphore.acquire_owned().await.map_err(|e| {
        ErrorCode::Internal("unexpected, io request semaphore is closed. {}")
            .add_message_back(e.to_string())
    })?;
    Ok(permit)
}

/// Rejects a split block in an operation that does not support it yet, instead of letting it
/// read the block as a legacy block, which would fill every column with its default value.
pub fn ensure_legacy_block(block_meta: &BlockMeta, operation: &str) -> Result<()> {
    if block_meta.is_split() {
        return Err(ErrorCode::Unimplemented(format!(
            "{operation} does not support block {}, which stores its columns in column groups",
            block_meta.location.0
        )));
    }
    Ok(())
}

/// Result of planning a bounded maintenance round while skipping segments claimed by
/// concurrent maintenance tasks.
pub struct PlanOutcome<T> {
    pub plan: Option<T>,
    /// True if at least one candidate segment was skipped because another maintenance job
    /// currently holds a segment claim on it.
    pub skipped_claimed: bool,
}

impl<T> PlanOutcome<T> {
    pub fn empty(skipped_claimed: bool) -> Self {
        Self {
            plan: None,
            skipped_claimed,
        }
    }

    pub fn planned(plan: T, skipped_claimed: bool) -> Self {
        Self {
            plan: Some(plan),
            skipped_claimed,
        }
    }
}

/// Filters a chunk of segment locations starting at `chunk_start_idx`, dropping any location
/// currently held in `claimed_segments` and returning `(locations, original_indices, skipped)`.
pub(crate) fn filter_unclaimed_segment_chunk(
    chunk: &[databend_storages_common_table_meta::meta::Location],
    chunk_start_idx: usize,
    claimed_segments: &std::collections::HashSet<String>,
) -> (
    Vec<databend_storages_common_table_meta::meta::Location>,
    Vec<usize>,
    bool,
) {
    let mut to_read = Vec::with_capacity(chunk.len());
    let mut to_read_indices = Vec::with_capacity(chunk.len());
    let mut skipped = false;
    for (offset, loc) in chunk.iter().enumerate() {
        if claimed_segments.contains(&loc.0) {
            skipped = true;
            continue;
        }
        to_read.push(loc.clone());
        to_read_indices.push(chunk_start_idx + offset);
    }
    (to_read, to_read_indices, skipped)
}

/// Check the shared access gate for table-ref operations.
pub fn check_table_ref_access(ctx: &dyn TableContext) -> Result<()> {
    if !ctx
        .get_settings()
        .get_enable_experimental_table_ref()
        .unwrap_or_default()
    {
        return Err(ErrorCode::Unimplemented(
            "Table ref is an experimental feature, `set enable_experimental_table_ref=1` to use this feature",
        ));
    }

    LicenseManagerSwitch::instance()
        .check_enterprise_enabled(ctx.get_license_key(), Feature::TableRef)?;

    Ok(())
}
