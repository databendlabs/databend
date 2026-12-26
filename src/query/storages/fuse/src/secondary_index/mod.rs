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

//! Storage of a SECONDARY index: index rows in a hidden Fuse table and its block directory.
//!
//! The hidden table holds one row `(index_key, block_id)` per distinct key of every indexed
//! block of the base table, clustered by `index_key`. `block_id` is the UUID of the file the
//! indexed column of the block is stored in. The block directory, two parquet files that a
//! snapshot of the hidden table points to (see `BlockDirectoryMeta`), records which segments
//! and blocks of the base table the index rows of that snapshot cover:
//!
//! ```text
//! index table            blocks                  segments
//! index_key  block_id    block_id  segment_idx   row  segment_id
//!    42         A           A           0         0      G1
//!    42         C           B           0         1      G3
//!    73         B           C           1
//! ```
//!
//! `REFRESH INDEX` ([`SecondaryIndexRefresh`]) builds index rows only for blocks of segments
//! the directory does not cover yet, merges the old directory with them in one ordered pass
//! ([`merge`]), and commits the rows and the new directory in one snapshot of the hidden
//! table. Rows of blocks no longer in the base table stay until a rewrite of the hidden table
//! drops them: block compaction and recluster, which automatic maintenance runs after the
//! refresh, keep only the rows of blocks the directory of their snapshot covers ([`rewrite`]).

mod build;
mod directory;
mod merge;
mod predicate;
mod prune;
mod refresh;
mod rewrite;
mod sorted_runs;
mod write_tracker;

pub use build::IndexRowsSlot;
pub use build::WrittenIndexRows;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::try_extract_uuid_str_from_path;
pub use prune::KeptBlock;
pub use prune::SecondaryIndexPruner;
pub use prune::SegmentCoverage;
pub use prune::pin_secondary_indexes;
pub use prune::prune_cache_key;
pub use refresh::IndexBlock;
pub use refresh::RefreshPlan;
pub use refresh::SecondaryIndexRefresh;
pub use refresh::bind_index_table;
pub use refresh::bind_index_table_by_id;
pub use refresh::bound_index_tables;
pub use rewrite::IndexRowFilter;
pub(crate) use rewrite::validate_index_table_binding;
use uuid::Uuid;

/// The UUID in the file name of `path`, a segment or a data file of a block.
fn file_uuid(path: &str) -> Result<Uuid> {
    let uuid = try_extract_uuid_str_from_path(path)?;
    Uuid::parse_str(uuid)
        .map_err(|e| ErrorCode::StorageOther(format!("no UUID in the file name of {path}: {e}")))
}

/// The `block_id` of `block` in an index on column `column_id`: the UUID of the file that
/// stores the column, which a partial update of other columns does not change, or of the
/// block itself if it does not store an ordinary column. `None` if it does not store a
/// STORED column yet.
fn index_block_id(block: &BlockMeta, column_id: ColumnId, is_stored: bool) -> Result<Option<Uuid>> {
    let path = match block.column_chunk(&column_id) {
        Some(chunk) => chunk.location,
        None if is_stored => return Ok(None),
        None => block.location.0.as_str(),
    };
    file_uuid(path).map(Some)
}
