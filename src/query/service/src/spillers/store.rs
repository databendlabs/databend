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

use std::future::Future;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use databend_common_base::base::GlobalInstance;
use databend_common_base::runtime::Runtime;
use databend_common_base::runtime::ThreadTracker;
use databend_common_base::runtime::TrackingPayload;
use databend_common_base::runtime::UnlimitedFuture;
use databend_common_config::SpillConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_meta_app::storage::StorageParams;
use databend_common_storage::DataOperator;
use databend_common_storages_parquet::ReadSettings;
use databend_common_storages_parquet::parquet_reader::row_group::get_ranges;
use fastrace::Span;
use fastrace::future::FutureExt;
use futures::future::try_join_all;
use opendal::Buffer;
use opendal::Operator;
use parking_lot::Condvar;
use parking_lot::Mutex;
use tokio::sync::watch;

/// A file is stored as objects of up to this size, which are uploaded and read in parallel: one
/// connection to remote storage is slow. A smaller size costs more requests.
const OBJECT_SIZE: usize = 8 << 20;

#[derive(Clone, Copy)]
pub enum SpillTarget {
    Local,
    Remote,
}

impl SpillTarget {
    pub fn is_local(&self) -> bool {
        matches!(self, SpillTarget::Local)
    }

    pub fn from_storage_params(params: Option<&StorageParams>) -> Self {
        match params {
            Some(StorageParams::Fs(_)) => SpillTarget::Local,
            _ => SpillTarget::Remote,
        }
    }
}

/// Memory for the uploads of all queries: enough to keep the network busy.
fn upload_memory_limit(num_cpus: usize) -> usize {
    (200 << 20).max(num_cpus * (50 << 20))
}

/// Stores the bytes of spill files, for all queries. It knows nothing about blocks.
pub struct SpillStore {
    runtime: Arc<Runtime>,
    operator: Operator,
    target: SpillTarget,
    upload_memory: Arc<UploadMemory>,
}

impl SpillStore {
    pub fn init(config: &SpillConfig) -> Result<()> {
        let data_operator = DataOperator::instance();
        GlobalInstance::set(SpillStore::create(
            data_operator.spill_operator(),
            SpillTarget::from_storage_params(data_operator.spill_params()),
            config.buffer_pool_workers,
        )?);
        Ok(())
    }

    pub(super) fn instance() -> Arc<SpillStore> {
        GlobalInstance::get()
    }

    pub(super) fn create(
        operator: Operator,
        target: SpillTarget,
        workers: usize,
    ) -> Result<Arc<SpillStore>> {
        let runtime = Runtime::with_worker_threads(workers, Some("spill-worker".to_owned()))?;
        Ok(Arc::new(SpillStore {
            runtime: Arc::new(runtime),
            operator,
            target,
            upload_memory: UploadMemory::create(upload_memory_limit(num_cpus::get())),
        }))
    }

    pub(super) fn target(&self) -> SpillTarget {
        self.target
    }

    /// Runs `task` in the background, charging its memory to the query of the current thread.
    ///
    /// The task neither waits nor fails at the memory limit of the query: that would block a
    /// worker shared by all queries, and the task has to go on to free its memory. The query
    /// hits the limit on its own threads.
    pub(super) fn spawn(
        &self,
        name: &'static str,
        task: impl Future<Output = ()> + Send + 'static,
    ) {
        let payload = Arc::new(TrackingPayload {
            // Reported as the scan and write bytes of the query, which do not include spills.
            io_stats: None,
            ..ThreadTracker::new_tracking_payload()
        });
        let task = async_backtrace::location!(String::from(name))
            .frame(task.in_span(Span::enter_with_local_parent(name)));
        self.runtime
            .spawn(ThreadTracker::tracking_future_with_payload(
                UnlimitedFuture::create(task),
                Some(payload),
            ));
    }

    /// Stores `data` as the file `path` without waiting for it. Blocks only while the uploads of
    /// all queries hold too much memory.
    pub(super) fn write(&self, path: String, data: Buffer) -> SpillFile {
        let size = data.len();
        let count = size.div_ceil(OBJECT_SIZE).max(1);
        let object_size = size.div_ceil(count);
        let objects = (0..count)
            .map(|i| {
                let path = match i {
                    0 => path.clone(),
                    _ => format!("{path}_{i}"),
                };
                let data = data.slice(i * object_size..size.min((i + 1) * object_size));
                let (sender, receiver) = watch::channel(UploadState::Uploading);
                let upload = Upload {
                    operator: self.operator.clone(),
                    path: path.clone(),
                    memory: self.upload_memory.reserve(data.len()),
                    data,
                    state: sender,
                };
                self.spawn("spill_upload", upload.run());
                SpillObject {
                    path,
                    state: receiver,
                }
            })
            .collect();
        SpillFile {
            operator: self.operator.clone(),
            objects: Arc::new(objects),
            object_size,
            size,
        }
    }
}

/// A task that panicked drops its channels without a response.
pub(super) fn task_lost() -> ErrorCode {
    ErrorCode::Internal("The spill task exited without a response")
}

#[derive(Clone, Debug)]
enum UploadState {
    Uploading,
    Ready,
    Failed(ErrorCode),
}

#[derive(Debug)]
struct SpillObject {
    path: String,
    state: watch::Receiver<UploadState>,
}

impl SpillObject {
    /// Waits until the object can be read.
    async fn ready(&self) -> Result<()> {
        let mut state = self.state.clone();
        let state = state
            .wait_for(|state| !matches!(state, UploadState::Uploading))
            .await
            .map_err(|_| task_lost())?;
        match &*state {
            UploadState::Failed(err) => Err(err.clone()),
            _ => Ok(()),
        }
    }
}

/// A spill file, whose upload may still be running. The upload is abandoned once nobody holds
/// the file.
#[derive(Clone, Debug)]
pub struct SpillFile {
    operator: Operator,
    objects: Arc<Vec<SpillObject>>,
    /// Of every object but the last, which may be smaller.
    object_size: usize,
    size: usize,
}

impl SpillFile {
    pub(super) fn size(&self) -> usize {
        self.size
    }

    pub(super) fn path(&self) -> &str {
        &self.objects[0].path
    }

    pub(super) fn object_paths(&self) -> impl Iterator<Item = &str> {
        self.objects.iter().map(|object| object.path.as_str())
    }

    pub(super) async fn read(&self) -> Result<Buffer> {
        let objects = self
            .objects
            .iter()
            .enumerate()
            .map(|(i, object)| async move {
                object.ready().await?;
                let size = self.object_size.min(self.size - i * self.object_size);
                let mut data = Vec::with_capacity(size);
                let reader = self.operator.reader(&object.path).await?;
                reader.read_into(&mut data, ..).await?;
                Ok::<_, ErrorCode>(Bytes::from(data))
            });
        Ok(try_join_all(objects).await?.into())
    }

    /// Reads `ranges` of the file, which are in order.
    pub(super) async fn read_ranges(&self, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let size = self.object_size as u64;
        let settings = ReadSettings::default();
        let settings = &settings;
        let objects = self.objects.iter().enumerate().map(|(i, object)| {
            let start = i as u64 * size;
            // The part of each range that is in this object.
            let (ids, parts): (Vec<_>, Vec<_>) = ranges
                .iter()
                .enumerate()
                .map(|(id, range)| (id, range.start.max(start)..range.end.min(start + size)))
                .filter(|(_, part)| !part.is_empty())
                .map(|(id, part)| (id, part.start - start..part.end - start))
                .unzip();
            async move {
                if parts.is_empty() {
                    return Ok(vec![]);
                }
                object.ready().await?;
                let (data, _) = get_ranges(&parts, settings, &object.path, &self.operator).await?;
                Ok::<_, ErrorCode>(ids.into_iter().zip(data).collect())
            }
        });
        let mut parts = vec![vec![]; ranges.len()];
        for (id, data) in try_join_all(objects).await?.into_iter().flatten() {
            parts[id].push(data);
        }
        Ok(parts
            .into_iter()
            .map(|mut parts: Vec<Bytes>| match parts.len() {
                1 => parts.remove(0),
                _ => parts.concat().into(),
            })
            .collect())
    }
}

/// One object to upload.
struct Upload {
    operator: Operator,
    path: String,
    data: Buffer,
    memory: ReservedMemory,
    state: watch::Sender<UploadState>,
}

impl Upload {
    async fn run(self) {
        let Upload {
            operator,
            path,
            data,
            memory,
            state,
        } = self;
        if state.is_closed() {
            return;
        }
        // One request: it stores the whole object or nothing.
        let result = operator.write(&path, data).await;
        drop(memory);
        if result.is_err() || state.is_closed() {
            // The query may have deleted its objects already.
            if let Err(err) = operator.delete(&path).await {
                log::warn!("Failed to delete the spill object {path}: {err}");
            }
        }
        state.send_replace(match result {
            Ok(_) => UploadState::Ready,
            Err(err) => UploadState::Failed(err.into()),
        });
    }
}

#[derive(Default)]
struct MemoryState {
    used: usize,
    /// Writers are served in the order they came.
    next_ticket: u64,
    serving: u64,
}

/// Bounds the memory of the running uploads of all queries.
struct UploadMemory {
    limit: usize,
    state: Mutex<MemoryState>,
    changed: Condvar,
}

impl UploadMemory {
    fn create(limit: usize) -> Arc<Self> {
        Arc::new(UploadMemory {
            limit,
            state: Default::default(),
            changed: Condvar::new(),
        })
    }

    /// Waits until `bytes` more may be uploaded. An object over the limit is uploaded alone.
    fn reserve(self: &Arc<Self>, bytes: usize) -> ReservedMemory {
        let mut state = self.state.lock();
        let ticket = state.next_ticket;
        state.next_ticket += 1;
        while state.serving != ticket || (state.used > 0 && state.used + bytes > self.limit) {
            self.changed.wait(&mut state);
        }
        state.used += bytes;
        state.serving += 1;
        self.changed.notify_all();
        ReservedMemory {
            memory: self.clone(),
            bytes,
        }
    }
}

/// Memory of one upload, given back when dropped.
struct ReservedMemory {
    memory: Arc<UploadMemory>,
    bytes: usize,
}

impl Drop for ReservedMemory {
    fn drop(&mut self) {
        self.memory.state.lock().used -= self.bytes;
        self.memory.changed.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn test_read_across_objects() {
        let operator = Operator::new(opendal::services::Memory::default())
            .unwrap()
            .finish();
        let store = SpillStore::create(operator, SpillTarget::Remote, 1).unwrap();
        let size = 2 * OBJECT_SIZE + 1;
        let data = Bytes::from((0..size).map(|i| (i % 251) as u8).collect::<Vec<_>>());
        let file = store.write("file".to_string(), data.clone().into());
        assert_eq!(file.objects.len(), 3);
        assert_eq!(file.read().await.unwrap().to_bytes(), data);

        let object = file.object_size;
        let ranges = [
            0..10,
            10..object,
            object..object + 1,
            object + 1..2 * object + 5,
            2 * object + 5..size,
        ];
        let read = file
            .read_ranges(&ranges.clone().map(|r| r.start as u64..r.end as u64))
            .await
            .unwrap();
        for (range, read) in ranges.into_iter().zip(read) {
            assert_eq!(read, data.slice(range));
        }
    }
}
