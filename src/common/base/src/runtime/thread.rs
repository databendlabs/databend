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

use std::cell::Cell;
use std::thread::Builder;
use std::thread::JoinHandle;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;

use crate::runtime::ThreadTracker;

thread_local! {
    static LOW_PRIORITY_WORKER: Cell<bool> = const { Cell::new(false) };
}

pub struct Thread;

pub struct ThreadJoinHandle<T> {
    inner: JoinHandle<T>,
}

impl<T> ThreadJoinHandle<T> {
    pub fn create(inner: JoinHandle<T>) -> ThreadJoinHandle<T> {
        ThreadJoinHandle { inner }
    }

    pub fn is_finished(&self) -> bool {
        self.inner.is_finished()
    }

    pub fn join(self) -> Result<T> {
        match self.inner.join() {
            Ok(res) => Ok(res),
            Err(cause) => match cause.downcast_ref::<&'static str>() {
                None => match cause.downcast_ref::<String>() {
                    None => Err(ErrorCode::UnwindError("Sorry, unknown panic message")),
                    Some(message) => Err(ErrorCode::UnwindError(message.to_string())),
                },
                Some(message) => Err(ErrorCode::UnwindError(message.to_string())),
            },
        }
    }
}

impl Thread {
    /// Nested CPU work must stay off shared foreground pools, even on platforms
    /// where the OS scheduling hint is unavailable.
    pub fn is_low_priority_worker() -> bool {
        LOW_PRIORITY_WORKER.get()
    }

    /// Mark a dedicated worker for its entire lifetime. Linux nice 19 lets the
    /// worker use idle cores while yielding CPU to foreground queries.
    pub fn set_current_lowest_priority() {
        LOW_PRIORITY_WORKER.set(true);
        #[cfg(target_os = "linux")]
        // SAFETY: `gettid` and `setpriority` only read and change the calling thread's priority.
        if unsafe { libc::setpriority(libc::PRIO_PROCESS, libc::gettid() as libc::id_t, 19) } != 0 {
            log::warn!(
                "failed to lower thread priority: {}",
                std::io::Error::last_os_error()
            );
        }
    }

    pub fn named_spawn<F, T>(mut name: Option<String>, f: F) -> ThreadJoinHandle<T>
    where
        F: FnOnce() -> T,
        F: Send + 'static,
        T: Send + 'static,
    {
        let mut thread_builder = Builder::new();

        #[cfg(debug_assertions)]
        {
            // We need to pass the thread name in the unit test, because the thread name is the test name
            if matches!(std::env::var("UNIT_TEST"), Ok(var_value) if var_value == "TRUE")
                && let Some(thread_name) = std::thread::current().name()
            {
                name = Some(thread_name.to_string());
            }

            thread_builder = thread_builder.stack_size(5 * 1024 * 1024);
        }

        if let Some(named) = name.take() {
            thread_builder = thread_builder.name(named);
        }

        let f = ThreadTracker::tracking_function(f);
        ThreadJoinHandle::create(
            thread_builder
                .spawn(move || {
                    ThreadTracker::init();
                    f()
                })
                .unwrap(),
        )
    }

    pub fn spawn<F, T>(f: F) -> ThreadJoinHandle<T>
    where
        F: FnOnce() -> T,
        F: Send + 'static,
        T: Send + 'static,
    {
        Self::named_spawn(None, f)
    }
}
