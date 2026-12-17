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

#[cfg(debug_assertions)]
use std::cell::Cell;
use std::sync::Arc;

use databend_common_exception::Result;

use crate::base::GlobalInstance;
use crate::runtime::Runtime;

pub(super) const IO_WORKER_NAME: &str = "IO-worker";

#[cfg(debug_assertions)]
thread_local! {
    static IN_IO_RUNTIME: Cell<bool> = const { Cell::new(false) };
}

#[cfg(debug_assertions)]
pub(super) fn mark_io_worker_thread() {
    IN_IO_RUNTIME.with(|flag| flag.set(true));
}

pub struct GlobalIORuntime;

pub struct GlobalControlRuntime(pub Runtime);

pub struct GlobalQueryRuntime(pub Runtime);

/// The runtime that queries prune on. It is initialized with the global
/// services, so that queries do not spawn and join pruning threads of their own.
#[derive(Clone)]
pub struct GlobalPruningRuntime(Arc<Runtime>);

impl GlobalPruningRuntime {
    pub fn init(threads: usize) -> Result<()> {
        let rt = Runtime::with_worker_threads(threads, Some("pruning-worker".to_owned()))?;
        GlobalInstance::set(GlobalPruningRuntime(Arc::new(rt)));
        Ok(())
    }

    /// The runtime, `None` where the global services are not set up.
    pub fn try_instance() -> Option<Arc<Runtime>> {
        GlobalInstance::try_get::<GlobalPruningRuntime>().map(|runtime| runtime.0)
    }
}

impl GlobalQueryRuntime {
    #[inline(always)]
    pub fn runtime(self: &Arc<Self>) -> &Runtime {
        &self.0
    }
}

impl GlobalIORuntime {
    pub fn init(num_cpus: usize) -> Result<()> {
        let thread_num = std::cmp::max(num_cpus, num_cpus::get() / 2);
        let thread_num = std::cmp::max(2, thread_num);

        GlobalInstance::set(Arc::new(Runtime::with_worker_threads(
            thread_num,
            Some(IO_WORKER_NAME.to_owned()),
        )?));
        Ok(())
    }

    pub fn instance() -> Arc<Runtime> {
        GlobalInstance::get()
    }

    /// Asserts in debug/CI builds that the current thread is not a `GlobalIORuntime` worker.
    #[inline]
    #[track_caller]
    pub fn debug_assert_not_on_io_runtime(operation: &str) {
        #[cfg(debug_assertions)]
        debug_assert!(
            !IN_IO_RUNTIME.with(Cell::get),
            "CPU-intensive operation `{operation}` must not run on GlobalIORuntime ({IO_WORKER_NAME}); \
             move it to Processor::process (Event::Sync on QueryWorkerPool) or a dedicated runtime."
        );
        #[cfg(not(debug_assertions))]
        let _ = operation;
    }
}

impl GlobalControlRuntime {
    #[inline(always)]
    pub fn runtime(self: &Arc<Self>) -> &Runtime {
        &self.0
    }

    pub fn init() -> Result<()> {
        let rt = Runtime::with_worker_threads(2, Some("control-worker".to_owned()))?;
        GlobalInstance::set(Arc::new(GlobalControlRuntime(rt)));
        Ok(())
    }

    pub fn instance() -> Arc<GlobalControlRuntime> {
        GlobalInstance::get()
    }
}

impl GlobalQueryRuntime {
    pub fn init(num_cpus: usize) -> Result<()> {
        let thread_num = std::cmp::max(num_cpus, num_cpus::get() / 2);
        let thread_num = std::cmp::max(2, thread_num);

        let rt = Runtime::with_worker_threads(thread_num, Some("query-worker".to_owned()))?;
        GlobalInstance::set(Arc::new(GlobalQueryRuntime(rt)));
        Ok(())
    }

    pub fn instance() -> Arc<GlobalQueryRuntime> {
        GlobalInstance::get()
    }

    pub fn try_instance() -> Option<Arc<GlobalQueryRuntime>> {
        GlobalInstance::try_get()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_debug_assert_not_on_io_runtime() -> Result<()> {
        GlobalInstance::init_production();
        if GlobalInstance::try_get::<Arc<Runtime>>().is_none() {
            GlobalIORuntime::init(2)?;
        }

        // Main thread and another runtime are allowed.
        GlobalIORuntime::debug_assert_not_on_io_runtime("main");
        let other = Runtime::with_worker_threads(1, Some("other".to_owned()))?;
        other.block_on(async {
            other
                .spawn(async { GlobalIORuntime::debug_assert_not_on_io_runtime("other") })
                .await
                .unwrap();
            Ok::<_, databend_common_exception::ErrorCode>(())
        })?;

        // Tasks spawned on GlobalIORuntime panic in debug/CI builds.
        #[cfg(debug_assertions)]
        {
            let io_rt = GlobalIORuntime::instance();
            let err = io_rt.block_on(async {
                let msg = io_rt
                    .spawn(async {
                        crate::runtime::catch_unwind(|| {
                            GlobalIORuntime::debug_assert_not_on_io_runtime("cpu op");
                        })
                        .expect_err("expected panic on IO-worker")
                        .message()
                    })
                    .await
                    .unwrap();
                Ok::<String, databend_common_exception::ErrorCode>(msg)
            })?;
            assert!(err.contains("cpu op") && err.contains("GlobalIORuntime"));
        }
        Ok(())
    }
}
