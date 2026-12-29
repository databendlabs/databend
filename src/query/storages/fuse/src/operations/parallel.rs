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

use std::sync::Arc;

use databend_common_base::runtime::ThreadTracker;
use databend_common_base::runtime::TrackingPayload;
use databend_common_base::runtime::catch_unwind;
use databend_common_base::runtime::take_alloc_error_panic;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;

/// Capture on the submitting thread. Rayon may run each item on a different
/// worker, including one that was previously serving a different query.
pub(crate) struct RayonContext(Arc<TrackingPayload>);

impl RayonContext {
    pub(crate) fn capture() -> Self {
        Self(Arc::new(ThreadTracker::new_tracking_payload()))
    }

    pub(crate) fn run<T>(&self, op: impl FnOnce() -> Result<T>) -> Result<T> {
        let guard = ThreadTracker::tracking_inner(self.0.clone());
        let result = catch_unwind(|| {
            if ThreadTracker::is_interrupted() {
                return Err(ErrorCode::AbortedQuery(
                    "Aborted query, because the processor is interrupted",
                ));
            }
            op()
        })
        .flatten();
        let flush = guard.flush();
        ThreadTracker::replace_error_message(None);
        take_alloc_error_panic();
        drop(guard);
        ThreadTracker::flush_worker_memory();
        let output = result?;
        flush.map_err(|e| ErrorCode::MemoryExceedsLimit(format!("{e:?}")))?;
        Ok(output)
    }
}
