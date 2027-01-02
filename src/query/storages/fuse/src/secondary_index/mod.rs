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

//! Immutable posting runs and block directories live under the owning
//! Fuse table. Only the per-version Meta head changes on publication.

mod lsm;
mod predicate;
mod prune;
mod refresh;
mod vacuum;
use databend_common_base::runtime::CatchUnwindFuture;
use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_base::runtime::defer;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_exception::ResultExt;
use databend_common_expression::ColumnId;
use databend_common_meta_app::schema::secondary_index::SecondaryIndexSnapshot;
use databend_common_pipeline_transforms::MemorySettings;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::try_extract_uuid_str_from_path;
pub use lsm::build::IndexTask;
pub use lsm::build::IndexTaskResult;
pub use lsm::build::IndexWorkers;
pub use lsm::bulk;
pub use prune::KeptBlock;
pub use prune::RuntimeSecondaryIndexes;
pub use prune::SecondaryIndexPruner;
pub use prune::SegmentCoverage;
pub use prune::pin_secondary_indexes;
pub use prune::prune_cache_key;
pub use refresh::SecondaryIndexRefresh;
pub use refresh::maintain_index;
use uuid::Uuid;
pub use vacuum::protected_secondary_index_files;

// The allocator records limit failures in thread-local state. Convert the
// panic where the future is polled, before Tokio turns it into a JoinError.
async fn catch_index_panic<T>(task: impl Future<Output = Result<T>>) -> Result<T> {
    CatchUnwindFuture::create(task)
        .await
        .with_context(|| "maintaining a SECONDARY index")
        .flatten()
}

/// Dropping a shard, including one discarded by a failed sibling, must
/// abort its children instead of detaching them on the global runtime.
async fn run_index_task<T: Send + 'static>(
    task: impl Future<Output = Result<T>> + Send + 'static,
) -> Result<T> {
    let handle = GlobalQueryRuntime::instance()
        .runtime()
        .spawn(catch_index_panic(task));
    let abort = handle.abort_handle();
    let _abort_on_drop = defer(move || abort.abort());
    handle.await?
}

fn check_index_aborting(ctx: &dyn TableContext) -> Result<()> {
    ctx.check_aborting()
        .map_err(|e| e.with_context("maintaining a SECONDARY index"))
}

fn check_index_worker(ctx: &dyn TableContext) -> Result<()> {
    check_index_aborting(ctx)?;
    // Incremental and compaction tasks cannot spill their retained keys or
    // merge cursors. Bulk loads use the pipeline's spill and allocator limits.
    if MemorySettings::builder().build().check_spill() {
        return Err(ErrorCode::MemoryExceedsLimit(
            "SECONDARY index worker exceeded the workload group's memory budget",
        ));
    }
    Ok(())
}

async fn until_aborted<T>(
    ctx: &dyn TableContext,
    work: impl Future<Output = Result<T>>,
) -> Result<T> {
    let abort = ctx.get_abort_notify();
    tokio::select! {
        biased;
        _ = abort.notified() => {
            ctx.check_aborting().map_err(|e| e.with_context("maintaining a SECONDARY index"))?;
            Err(ErrorCode::aborting())
        },
        result = work => result,
    }
}

#[derive(Clone, Copy)]
pub(crate) enum IndexObject {
    Manifest,
    Segments,
    Blocks,
    Posting,
}

impl IndexObject {
    pub(crate) fn parts(self) -> (&'static str, &'static str) {
        match self {
            Self::Manifest => ("manifest", "manifest"),
            Self::Segments => ("directory", "segments.parquet"),
            Self::Blocks => ("directory", "blocks.parquet"),
            Self::Posting => ("posting", "sst"),
        }
    }

    fn matches(self, root: &str, path: &str) -> bool {
        let (dir, extension) = self.parts();
        path.strip_prefix(root)
            .and_then(|s| s.split_once('/'))
            .is_some_and(|(d, file)| {
                d == dir
                    && !file.contains(['/', '\\'])
                    && !file.contains("..")
                    && file
                        .split_once('.')
                        .is_some_and(|(_, suffix)| suffix == extension)
            })
    }
}

/// Shared by all local and remote writers of one publication. Using a
/// single timestamp gives GC a lower bound for every new object.
#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct IndexWrite {
    pub version: Uuid,
    pub time: chrono::DateTime<chrono::Utc>,
}

pub(crate) fn index_version(version: &str) -> Result<Uuid> {
    Uuid::parse_str(version)
        .ok()
        .filter(|id| id.simple().to_string() == version)
        .ok_or_else(|| ErrorCode::StorageOther("invalid SECONDARY index version"))
}

fn validate_snapshot(
    base: &crate::FuseTable,
    version: &str,
    snapshot: &SecondaryIndexSnapshot,
) -> Result<()> {
    let prefix = base
        .meta_location_generator()
        .secondary_index_prefix(&index_version(version)?);
    for (path, kind) in [
        (&snapshot.manifest, IndexObject::Manifest),
        (&snapshot.segments, IndexObject::Segments),
        (&snapshot.blocks, IndexObject::Blocks),
    ] {
        if !kind.matches(&prefix, path) {
            return Err(ErrorCode::StorageOther(
                "invalid SECONDARY index snapshot location",
            ));
        }
    }
    Ok(())
}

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
