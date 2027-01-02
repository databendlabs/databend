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
use std::sync::Arc;

use bytes::Bytes;
use databend_common_base::runtime::GlobalIORuntime;
use databend_common_exception::Result;
use databend_common_expression::TopKSorter;
use futures::future::select_all;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::ParquetFileMeta;
use crate::parquet_reader::RowGroupReader;
use crate::parquet_reader::policy::ReadPolicyImpl;
use crate::parquet_reader::reader::DeleteFilter;
use crate::parquet_reader::reader::ReadTurn;
use crate::parquet_reader::reader::RowGroupRead;
use crate::parquet_reader::row_pos::RowPositionCursor;
use crate::partition::ParquetRowGroupPart;
use crate::read_settings::ReadSettings;
use crate::row_lineage::FileRowLineageDescriptor;
use crate::row_lineage::RowGroupLineageCursor;
use crate::runtime_filter::ParquetRuntimeFilter;

/// The compressed bytes a source fetches ahead of the row group it decodes. The next row group
/// is always fetched ahead, whatever its size.
const MAX_PREFETCH_BYTES: u64 = 32 * 1024 * 1024;

/// A row group to read, with the reader of its file.
pub(crate) struct RowGroupTask {
    pub reader: Arc<RowGroupReader>,
    pub part: ParquetRowGroupPart,
    pub deletes: Option<DeleteFilter>,
    pub runtime_filter: Option<Arc<ParquetRuntimeFilter>>,
    pub file_meta: ParquetFileMeta,
    pub inline_bytes: Option<Bytes>,
    pub row_id_file_index: Option<u32>,
    pub row_lineage: Option<Arc<FileRowLineageDescriptor>>,
}

/// The row groups of the files opened by the sources of a scan. Any source reads them, so the
/// parallelism of a scan is not bound by its number of files.
#[derive(Default)]
pub struct RowGroupQueue {
    state: Mutex<QueueState>,
    changed: Notify,
}

#[derive(Default)]
struct QueueState {
    tasks: VecDeque<RowGroupTask>,
    /// The sources that may still add tasks.
    openers: usize,
}

impl RowGroupQueue {
    /// Announce that the caller may add tasks, until the returned guard is dropped. It must be
    /// taken before the partition to open, or other sources could finish in between.
    pub(crate) fn start_open(self: &Arc<Self>) -> OpenGuard {
        self.state.lock().openers += 1;
        OpenGuard {
            queue: self.clone(),
        }
    }

    /// Wait for a task to read. Returns false once there is none left and no source opens a file.
    pub(crate) async fn wait_task(&self) -> bool {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let state = self.state.lock();
                if !state.tasks.is_empty() {
                    return true;
                }
                if state.openers == 0 {
                    return false;
                }
            }
            changed.await;
        }
    }

    fn pop_if(&self, accept: impl FnOnce(&RowGroupTask) -> bool) -> Option<RowGroupTask> {
        let mut state = self.state.lock();
        if accept(state.tasks.front()?) {
            state.tasks.pop_front()
        } else {
            None
        }
    }
}

pub(crate) struct OpenGuard {
    queue: Arc<RowGroupQueue>,
}

impl OpenGuard {
    pub(crate) fn push(self, tasks: impl IntoIterator<Item = RowGroupTask>) {
        self.queue.state.lock().tasks.extend(tasks);
    }
}

impl Drop for OpenGuard {
    fn drop(&mut self) {
        self.queue.state.lock().openers -= 1;
        self.queue.changed.notify_waiters();
    }
}

/// A row group with rows to output, ready to decode.
pub(crate) struct FetchedRowGroup {
    pub policy: ReadPolicyImpl,
    pub location: String,
    pub start_row: u64,
    pub file_meta: ParquetFileMeta,
    pub row_id_file_index: Option<u32>,
    pub row_pos_cursor: Option<RowPositionCursor>,
    pub lineage_cursor: Option<RowGroupLineageCursor>,
}

/// Fetches the row groups a source takes from the queue ahead of decoding them. Tasks spawned on
/// the IO runtime only fetch: the source filters and decodes rows in [`Self::advance`].
///
/// Row groups are output in queue order.
pub(crate) struct RowGroupPrefetcher {
    queue: Arc<RowGroupQueue>,
    read_settings: ReadSettings,
    topk_sorter: Option<TopKSorter>,
    max_fetches: usize,
    reads: VecDeque<PrefetchRead>,
    prefetch_bytes: u64,
    /// The read to advance, taken from the fetch of `reads` at the index.
    fetched: Option<(usize, RowGroupRead)>,
}

struct PrefetchRead {
    fetch: FetchTask,
    is_output: bool,
    bytes: u64,
    location: String,
    start_row: u64,
    file_meta: ParquetFileMeta,
    row_id_file_index: Option<u32>,
    has_row_lineage: bool,
}

/// Aborts the fetch when it is dropped, as a dropped [`JoinHandle`] would detach it.
struct FetchTask(JoinHandle<Result<RowGroupRead>>);

impl FetchTask {
    fn spawn(mut read: RowGroupRead) -> Self {
        Self(GlobalIORuntime::instance().spawn(async move {
            read.fetch().await?;
            Ok(read)
        }))
    }
}

impl Drop for FetchTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl RowGroupPrefetcher {
    pub(crate) fn new(
        queue: Arc<RowGroupQueue>,
        read_settings: ReadSettings,
        topk_sorter: Option<TopKSorter>,
        max_fetches: usize,
    ) -> Self {
        Self {
            queue,
            read_settings,
            topk_sorter,
            max_fetches,
            reads: VecDeque::new(),
            prefetch_bytes: 0,
            fetched: None,
        }
    }

    /// Wait for a fetch, whose read [`Self::advance`] then takes. Returns false when the queue has
    /// no task for now.
    pub(crate) async fn wait_fetched(&mut self) -> Result<bool> {
        self.fill()?;
        if self.reads.is_empty() {
            return Ok(false);
        }

        // Filter the rows of all row groups before decoding the first one to output, so that
        // their other columns are fetched meanwhile.
        let (mut indices, mut fetches) = (vec![], vec![]);
        let mut output = None;
        for (index, read) in self.reads.iter_mut().enumerate() {
            if !read.is_output {
                indices.push(index);
                fetches.push(&mut read.fetch.0);
            } else if index == 0 {
                output = Some(&mut read.fetch.0);
            }
        }
        if let Some(output) = output {
            indices.push(0);
            fetches.push(output);
        }
        let (read, index, _) = select_all(fetches).await;
        self.fetched = Some((indices[index], read??));
        Ok(true)
    }

    /// Decode what was fetched. Returns the first row group once all its columns are fetched.
    pub(crate) fn advance(&mut self) -> Result<Option<FetchedRowGroup>> {
        let Some((index, read)) = self.fetched.take() else {
            return Ok(None);
        };
        let keep_selection =
            self.reads[index].row_id_file_index.is_some() || self.reads[index].has_row_lineage;
        let output = match read.advance(&mut self.topk_sorter, keep_selection)? {
            ReadTurn::Fetch(read) => {
                let slot = &mut self.reads[index];
                slot.is_output = read.is_output();
                slot.fetch = FetchTask::spawn(read);
                return Ok(None);
            }
            ReadTurn::Output(policy, selection, lineage_cursor) => {
                Some((policy, selection, lineage_cursor))
            }
            ReadTurn::Skip => None,
        };
        let Some(read) = self.reads.remove(index) else {
            return Ok(None);
        };
        self.prefetch_bytes -= read.bytes;
        // Keep fetching while the caller decodes.
        self.fill()?;
        Ok(output.map(|(policy, selection, lineage_cursor)| {
            let need_pos_cursor = read.row_id_file_index.is_some() || lineage_cursor.is_some();
            let row_pos_cursor =
                need_pos_cursor.then(|| RowPositionCursor::new(read.start_row, selection));
            FetchedRowGroup {
                policy,
                location: read.location,
                start_row: read.start_row,
                file_meta: read.file_meta,
                row_id_file_index: read.row_id_file_index,
                row_pos_cursor,
                lineage_cursor,
            }
        }))
    }

    pub(crate) fn clear(&mut self) {
        self.reads.clear();
        self.prefetch_bytes = 0;
        self.fetched = None;
    }

    fn fill(&mut self) -> Result<()> {
        while self.reads.len() < self.max_fetches {
            let mut bytes = 0;
            let Some(task) = self.queue.pop_if(|task| {
                bytes = task.reader.read_bytes(&task.part.meta);
                self.reads.is_empty() || self.prefetch_bytes + bytes <= MAX_PREFETCH_BYTES
            }) else {
                break;
            };
            let RowGroupTask {
                reader,
                part,
                deletes,
                runtime_filter,
                file_meta,
                inline_bytes,
                row_id_file_index,
                row_lineage,
            } = task;
            let has_row_lineage = row_lineage.is_some();
            let (location, start_row) = (part.location.clone(), part.start_row);
            let Some(read) = reader.start_read(
                &self.read_settings,
                part,
                &self.topk_sorter,
                deletes,
                runtime_filter,
                inline_bytes,
                row_lineage,
            )?
            else {
                continue;
            };
            self.prefetch_bytes += bytes;
            self.reads.push_back(PrefetchRead {
                is_output: read.is_output(),
                fetch: FetchTask::spawn(read),
                bytes,
                location,
                start_row,
                file_meta,
                row_id_file_index,
                has_row_lineage,
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use databend_common_base::runtime::spawn;
    use tokio::time::timeout;

    use super::*;

    #[tokio::test]
    async fn test_wait_task_until_openers_leave() {
        let queue = Arc::new(RowGroupQueue::default());
        assert!(!queue.wait_task().await);

        let (first, second) = (queue.start_open(), queue.start_open());
        let waiter = {
            let queue = queue.clone();
            spawn(async move { queue.wait_task().await })
        };
        // A source that opened a file without row groups to read.
        first.push([]);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiter.is_finished());

        // A source that finished before it could prune its file.
        drop(second);
        let has_task = timeout(Duration::from_secs(5), waiter).await;
        assert!(!has_task.expect("waiter should wake up").unwrap());
    }
}
