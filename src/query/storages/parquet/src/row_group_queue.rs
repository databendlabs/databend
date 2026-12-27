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

use databend_common_base::runtime::spawn;
use databend_common_exception::Result;
use databend_common_expression::TopKSorter;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::ParquetFileMeta;
use crate::parquet_reader::RowGroupReader;
use crate::parquet_reader::policy::ReadPolicyImpl;
use crate::parquet_reader::reader::DeleteFilter;
use crate::partition::ParquetRowGroupPart;
use crate::read_settings::ReadSettings;

/// The compressed bytes a source fetches ahead of the row group it decodes. The next row group
/// is always fetched ahead, whatever its size.
const MAX_PREFETCH_BYTES: u64 = 32 * 1024 * 1024;

/// A row group to read, with the reader of its file.
pub(crate) struct RowGroupTask {
    pub reader: Arc<RowGroupReader>,
    pub part: ParquetRowGroupPart,
    pub deletes: Option<DeleteFilter>,
    pub file_meta: ParquetFileMeta,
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

/// A fetched row group, ready to decode.
pub(crate) struct FetchedRowGroup {
    pub policy: ReadPolicyImpl,
    pub location: String,
    pub start_row: u64,
    pub file_meta: ParquetFileMeta,
}

/// Fetches the row groups a source takes from the queue ahead of decoding, in queue order.
pub(crate) struct RowGroupPrefetcher {
    queue: Arc<RowGroupQueue>,
    read_settings: ReadSettings,
    topk_sorter: Option<Arc<Mutex<TopKSorter>>>,
    max_fetches: usize,
    fetches: VecDeque<Fetch>,
    fetching_bytes: u64,
}

struct Fetch {
    task: FetchTask,
    bytes: u64,
}

/// Aborts the fetch when it is dropped, as a dropped [`JoinHandle`] would detach it.
struct FetchTask(JoinHandle<Result<Option<FetchedRowGroup>>>);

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
            topk_sorter: topk_sorter.map(|sorter| Arc::new(Mutex::new(sorter))),
            max_fetches,
            fetches: VecDeque::new(),
            fetching_bytes: 0,
        }
    }

    /// The next row group with rows to read. Returns [None] when the queue has no task for now.
    pub(crate) async fn next(&mut self) -> Result<Option<FetchedRowGroup>> {
        loop {
            self.fill();
            let Some(mut fetch) = self.fetches.pop_front() else {
                return Ok(None);
            };
            let fetched = (&mut fetch.task.0).await?;
            self.fetching_bytes -= fetch.bytes;
            if let Some(row_group) = fetched? {
                // Keep fetching while the caller decodes.
                self.fill();
                return Ok(Some(row_group));
            }
        }
    }

    pub(crate) fn clear(&mut self) {
        self.fetches.clear();
        self.fetching_bytes = 0;
    }

    fn fill(&mut self) {
        while self.fetches.len() < self.max_fetches {
            let mut bytes = 0;
            let Some(task) = self.queue.pop_if(|task| {
                bytes = task.reader.read_bytes(&task.part.meta);
                self.fetches.is_empty() || self.fetching_bytes + bytes <= MAX_PREFETCH_BYTES
            }) else {
                return;
            };
            self.fetching_bytes += bytes;
            self.fetches.push_back(Fetch {
                task: FetchTask(spawn(fetch_row_group(
                    task,
                    self.read_settings,
                    self.topk_sorter.clone(),
                ))),
                bytes,
            });
        }
    }
}

async fn fetch_row_group(
    task: RowGroupTask,
    read_settings: ReadSettings,
    topk_sorter: Option<Arc<Mutex<TopKSorter>>>,
) -> Result<Option<FetchedRowGroup>> {
    let RowGroupTask {
        reader,
        part,
        deletes,
        file_meta,
    } = task;
    let policy = reader
        .create_read_policy(&read_settings, &part, topk_sorter.as_deref(), deletes)
        .await?;
    Ok(policy.map(|policy| FetchedRowGroup {
        policy,
        location: part.location,
        start_row: part.start_row,
        file_meta,
    }))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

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
