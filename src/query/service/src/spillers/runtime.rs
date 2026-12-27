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
use std::future::Future;
use std::mem;
use std::sync::Arc;
use std::sync::Weak;

use databend_common_base::base::GlobalInstance;
use databend_common_base::runtime::Runtime;
use databend_common_base::runtime::ThreadTracker;
use databend_common_base::runtime::TrackingPayload;
use databend_common_base::runtime::UnlimitedFuture;
use databend_common_config::SpillConfig;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use fastrace::Span;
use fastrace::future::FutureExt;
use parking_lot::Condvar;
use parking_lot::Mutex;

use super::object::ObjectPacker;

/// Runs the storage requests of all spills, and bounds the memory of their uploads.
pub struct SpillRuntime {
    runtime: Runtime,
    pub(super) uploads: UploadMemory,
}

impl SpillRuntime {
    pub fn init(config: &SpillConfig, num_cpus: usize) -> Result<()> {
        let upload_bytes = (200 << 20).max(num_cpus * (50 << 20));
        let workers = config.buffer_pool_workers;
        GlobalInstance::set(Arc::new(SpillRuntime {
            runtime: Runtime::with_worker_threads(workers, Some("spill-worker".to_owned()))?,
            uploads: UploadMemory::new(upload_bytes),
        }));
        Ok(())
    }

    pub fn instance() -> Arc<SpillRuntime> {
        GlobalInstance::get()
    }

    /// Runs `task` in the background, charging its memory to the query of the current thread.
    ///
    /// The task neither waits nor fails at the memory limit of its query: that would block a
    /// worker shared by all queries, and the task has to go on to free its memory. The query hits
    /// the limit on its own threads.
    pub(super) fn spawn<F>(&self, name: &'static str, task: F)
    where F: Future<Output = ()> + Send + 'static {
        let _guard = ThreadTracker::tracking(TrackingPayload {
            // Reported as the scan and write bytes of the query, which do not include spills.
            io_stats: None,
            ..ThreadTracker::new_tracking_payload()
        });
        let task = task.in_span(Span::enter_with_local_parent(name));
        self.runtime.spawn(UnlimitedFuture::create(task));
    }
}

struct ObjectMemory {
    bytes: usize,
    closed: bool,
    packer: Weak<ObjectPacker>,
}

#[derive(Default)]
struct UploadState {
    /// The objects whose upload has not ended.
    objects: HashMap<u64, ObjectMemory>,
    next_object: u64,
    /// Bytes of `objects`, and those reserved for them.
    used: usize,
    /// Bytes of the closed `objects`, which are freed without further writes.
    closing: usize,
    /// Writers are served in the order they came.
    next_ticket: u64,
    serving: u64,
}

/// The memory of the uploads of all queries.
pub(super) struct UploadMemory {
    limit: usize,
    state: Mutex<UploadState>,
    changed: Condvar,
}

impl UploadMemory {
    fn new(limit: usize) -> Self {
        UploadMemory {
            limit,
            state: Default::default(),
            changed: Condvar::new(),
        }
    }

    /// Adds the object that `packer` starts to write. Returns its id.
    pub fn open(&self, packer: Weak<ObjectPacker>) -> u64 {
        let mut state = self.state.lock();
        let id = state.next_object;
        state.next_object += 1;
        state.objects.insert(id, ObjectMemory {
            bytes: 0,
            closed: false,
            packer,
        });
        id
    }

    /// Waits until `bytes` more may be uploaded.
    pub fn reserve(&self, bytes: usize) {
        let mut state = self.state.lock();
        let ticket = state.next_ticket;
        state.next_ticket += 1;
        loop {
            if state.serving == ticket {
                if state.used == 0 || state.used + bytes <= self.limit {
                    state.used += bytes;
                    state.serving += 1;
                    self.changed.notify_all();
                    return;
                }

                // Open objects are only freed by further writes, which may be the ones that wait.
                let freed = self.limit.saturating_sub(state.used - state.closing);
                if freed < bytes
                    && let Some((id, packer)) = state
                        .objects
                        .iter()
                        .filter(|(_, object)| !object.closed)
                        .max_by_key(|(_, object)| object.bytes)
                        .map(|(id, object)| (*id, object.packer.clone()))
                {
                    drop(state);
                    match packer.upgrade() {
                        Some(packer) => packer.close_object(id),
                        // Dropping the packer closes its object.
                        None => self.close(id),
                    }
                    state = self.state.lock();
                    continue;
                }
            }
            self.changed.wait(&mut state);
        }
    }

    /// Assigns reserved bytes to an object.
    pub fn assign(&self, id: u64, bytes: usize) {
        let mut state = self.state.lock();
        match state.objects.get_mut(&id) {
            Some(object) => object.bytes += bytes,
            // The upload failed.
            None => state.used -= bytes,
        }
        self.changed.notify_all();
    }

    /// The object gets no more bytes, so its memory will be freed.
    pub fn close(&self, id: u64) {
        let mut state = self.state.lock();
        if let Some(object) = state.objects.get_mut(&id)
            && !mem::replace(&mut object.closed, true)
        {
            let bytes = object.bytes;
            state.closing += bytes;
            self.changed.notify_all();
        }
    }

    /// The upload of the object ended.
    pub fn free(&self, id: u64) {
        let mut state = self.state.lock();
        if let Some(object) = state.objects.remove(&id) {
            state.used -= object.bytes;
            if object.closed {
                state.closing -= object.bytes;
            }
            self.changed.notify_all();
        }
    }
}

/// A task that panicked drops its channels without a response.
pub(super) fn task_lost() -> ErrorCode {
    ErrorCode::Internal("The spill task exited without a response")
}
