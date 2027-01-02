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
use std::future::Future;
#[cfg(debug_assertions)]
use std::panic::Location;
#[cfg(debug_assertions)]
use std::pin::Pin;
use std::sync::Arc;
#[cfg(debug_assertions)]
use std::sync::LazyLock;
#[cfg(all(debug_assertions, test))]
use std::sync::atomic::AtomicU64;
#[cfg(all(debug_assertions, test))]
use std::sync::atomic::Ordering;
#[cfg(debug_assertions)]
use std::task::Context;
#[cfg(debug_assertions)]
use std::task::Poll;
#[cfg(any(debug_assertions, test))]
use std::time::Duration;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
#[cfg(debug_assertions)]
use pin_project_lite::pin_project;

use crate::base::GlobalInstance;
use crate::runtime::Runtime;

pub(super) const IO_WORKER_NAME: &str = "IO-worker";

#[cfg(debug_assertions)]
const DEFAULT_IO_POLL_WARN_THRESHOLD_MS: u64 = 50;

#[cfg(debug_assertions)]
const DEFAULT_IO_POLL_PANIC_THRESHOLD_MS: u64 = 200;

#[cfg(debug_assertions)]
#[derive(Clone, Copy, Debug)]
struct IoPollThresholds {
    warn: Option<Duration>,
    panic: Option<Duration>,
}

#[cfg(debug_assertions)]
static IO_POLL_THRESHOLDS: LazyLock<IoPollThresholds> = LazyLock::new(|| IoPollThresholds {
    warn: parse_ms_env(
        "DATABEND_IO_POLL_WARN_MS",
        Some(DEFAULT_IO_POLL_WARN_THRESHOLD_MS),
    ),
    panic: parse_ms_env(
        "DATABEND_IO_POLL_PANIC_MS",
        Some(DEFAULT_IO_POLL_PANIC_THRESHOLD_MS),
    ),
});

#[cfg(all(debug_assertions, test))]
static SLOW_IO_POLL_COUNT: AtomicU64 = AtomicU64::new(0);

#[cfg(debug_assertions)]
thread_local! {
    static IN_IO_RUNTIME: Cell<bool> = const { Cell::new(false) };
    static IN_IO_POLL_GUARD: Cell<bool> = const { Cell::new(false) };
    static IO_POLL_HANDLED: Cell<bool> = const { Cell::new(false) };
}

#[cfg(debug_assertions)]
pub(super) fn mark_io_worker_thread() {
    IN_IO_RUNTIME.with(|flag| flag.set(true));
}

#[cfg(debug_assertions)]
fn parse_ms_env(var: &str, default_ms: Option<u64>) -> Option<Duration> {
    match std::env::var(var) {
        Ok(raw) => match raw.trim().parse::<u64>() {
            Ok(0) => None,
            Ok(ms) => Some(Duration::from_millis(ms)),
            Err(_) => {
                log::warn!(
                    "Invalid {var}={raw:?} (expected integer milliseconds, 0 to disable); using default {default_ms:?}ms"
                );
                default_ms.map(Duration::from_millis)
            }
        },
        Err(_) => default_ms.map(Duration::from_millis),
    }
}

#[cfg(all(debug_assertions, unix))]
fn thread_cpu_time() -> Option<Duration> {
    let mut ts = std::mem::MaybeUninit::<libc::timespec>::zeroed();
    // SAFETY: `ts` points to a valid `libc::timespec` buffer; `CLOCK_THREAD_CPUTIME_ID`
    // only writes to `ts` and returns 0 on success.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, ts.as_mut_ptr()) };
    if rc != 0 {
        return None;
    }
    // SAFETY: `clock_gettime` returned 0, so `ts` is initialized.
    let ts = unsafe { ts.assume_init() };
    let secs = u64::try_from(ts.tv_sec).ok()?;
    let nanos = u32::try_from(ts.tv_nsec).ok()?;
    if nanos >= 1_000_000_000 {
        return None;
    }
    Some(Duration::new(secs, nanos))
}

#[cfg(all(debug_assertions, not(unix)))]
fn thread_cpu_time() -> Option<Duration> {
    None
}

#[cfg(debug_assertions)]
struct IoPollScope;

#[cfg(debug_assertions)]
impl IoPollScope {
    fn enter(thresholds: IoPollThresholds) -> Option<Self> {
        if thresholds.warn.is_none() && thresholds.panic.is_none() {
            return None;
        }
        if !IN_IO_RUNTIME.with(Cell::get) {
            return None;
        }
        if IN_IO_POLL_GUARD.with(|active| active.replace(true)) {
            return None;
        }
        IO_POLL_HANDLED.with(|handled| handled.set(false));
        Some(Self)
    }

    fn was_handled(&self) -> bool {
        IO_POLL_HANDLED.with(Cell::get)
    }
}

#[cfg(debug_assertions)]
impl Drop for IoPollScope {
    fn drop(&mut self) {
        IO_POLL_HANDLED.with(|handled| handled.set(false));
        IN_IO_POLL_GUARD.with(|active| active.set(false));
    }
}

#[cfg(debug_assertions)]
pin_project! {
    /// Measures single-poll thread CPU time on `GlobalIORuntime` (`IO-worker`) threads in
    /// debug/CI builds so unannotated CPU-bound code that fails to yield is caught automatically.
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub(super) struct IoPollGuardFuture<F> {
        #[pin]
        inner: F,
        task_name: String,
        location: &'static Location<'static>,
        thresholds: IoPollThresholds,
        slow_polls: u32,
    }
}

#[cfg(debug_assertions)]
impl<F> IoPollGuardFuture<F> {
    fn new(inner: F, task_name: String, location: &'static Location<'static>) -> Self {
        Self::with_thresholds(inner, task_name, location, *IO_POLL_THRESHOLDS)
    }

    fn with_thresholds(
        inner: F,
        task_name: String,
        location: &'static Location<'static>,
        thresholds: IoPollThresholds,
    ) -> Self {
        Self {
            inner,
            task_name,
            location,
            thresholds,
            slow_polls: 0,
        }
    }
}

#[cfg(debug_assertions)]
impl<F: Future> Future for IoPollGuardFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let Some(scope) = IoPollScope::enter(*this.thresholds) else {
            return this.inner.poll(cx);
        };

        let start = thread_cpu_time();
        let res = this.inner.poll(cx);
        let handled = scope.was_handled();
        drop(scope);

        if !handled
            && let Some(cpu_time) =
                start.and_then(|s| thread_cpu_time().map(|e| e.saturating_sub(s)))
        {
            report_slow_io_poll(
                cpu_time,
                *this.thresholds,
                this.slow_polls,
                this.task_name,
                this.location,
            );
        }

        res
    }
}

#[cfg(debug_assertions)]
fn guard_poll_cpu_with_thresholds<R>(
    task_name: &str,
    location: &'static Location<'static>,
    thresholds: IoPollThresholds,
    slow_polls: &mut u32,
    f: impl FnOnce() -> R,
) -> R {
    if IN_IO_POLL_GUARD.with(Cell::get) {
        IO_POLL_HANDLED.with(|handled| handled.set(true));
    }
    let start = thread_cpu_time();
    let res = f();
    if let Some(cpu_time) = start.and_then(|s| thread_cpu_time().map(|e| e.saturating_sub(s))) {
        report_slow_io_poll(cpu_time, thresholds, slow_polls, task_name, location);
    }
    res
}

#[cfg(debug_assertions)]
fn report_slow_io_poll(
    cpu_time: Duration,
    thresholds: IoPollThresholds,
    slow_polls: &mut u32,
    task_name: &str,
    location: &'static Location<'static>,
) {
    if let Some(panic_threshold) = thresholds.panic
        && cpu_time >= panic_threshold
    {
        #[cfg(test)]
        SLOW_IO_POLL_COUNT.fetch_add(1, Ordering::Relaxed);
        panic!(
            "Long poll on GlobalIORuntime ({IO_WORKER_NAME}): cpu_ms={:.2}, panic_threshold_ms={}, task={:?}, location={}",
            cpu_time.as_secs_f64() * 1000.0,
            panic_threshold.as_millis(),
            task_name,
            location,
        );
    }

    if let Some(warn_threshold) = thresholds.warn
        && cpu_time >= warn_threshold
    {
        #[cfg(test)]
        SLOW_IO_POLL_COUNT.fetch_add(1, Ordering::Relaxed);
        *slow_polls = slow_polls.saturating_add(1);
        if slow_polls.is_power_of_two() {
            log::warn!(
                "Long poll on GlobalIORuntime ({IO_WORKER_NAME}): cpu_ms={:.2}, threshold_ms={}, slow_polls={}, task={:?}, location={}",
                cpu_time.as_secs_f64() * 1000.0,
                warn_threshold.as_millis(),
                *slow_polls,
                task_name,
                location,
            );
        }
    }
}

#[cfg(debug_assertions)]
pub(super) fn wrap_io_poll_guard<F: Future>(
    future: F,
    task_name: String,
    location: &'static Location<'static>,
) -> IoPollGuardFuture<F> {
    IoPollGuardFuture::new(future, task_name, location)
}

#[cfg(debug_assertions)]
pub(super) fn guard_io_blocking_cpu<R>(
    location: &'static Location<'static>,
    f: impl FnOnce() -> R,
) -> R {
    let Some(warn_threshold) = IO_POLL_THRESHOLDS.warn else {
        return f();
    };
    if !IN_IO_RUNTIME.with(Cell::get) {
        return f();
    }
    let start = thread_cpu_time();
    let res = f();
    if let Some(cpu_time) = start.and_then(|s| thread_cpu_time().map(|e| e.saturating_sub(s)))
        && cpu_time >= warn_threshold
    {
        log::warn!(
            "CPU-heavy spawn_blocking on GlobalIORuntime ({IO_WORKER_NAME}): cpu_ms={:.2}, threshold_ms={}, location={}",
            cpu_time.as_secs_f64() * 1000.0,
            warn_threshold.as_millis(),
            location,
        );
    }
    res
}

pub struct GlobalIORuntime;

pub struct GlobalControlRuntime(pub Runtime);

pub struct GlobalQueryRuntime(Arc<Runtime>);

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

    #[inline(always)]
    pub fn runtime_arc(self: &Arc<Self>) -> Arc<Runtime> {
        self.0.clone()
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

    pub fn try_instance() -> Option<Arc<Runtime>> {
        GlobalInstance::try_get()
    }

    /// Asserts in debug/CI builds that the current thread is not on `GlobalIORuntime`
    /// (including its blocking pool).
    #[inline]
    #[track_caller]
    pub fn debug_assert_not_on_io_runtime(operation: &str) {
        #[cfg(debug_assertions)]
        assert!(
            !IN_IO_RUNTIME.with(Cell::get),
            "CPU-intensive operation `{operation}` must not run on GlobalIORuntime ({IO_WORKER_NAME}); \
             move it to Processor::process (Event::Sync on QueryWorkerPool) or a dedicated runtime."
        );
        #[cfg(not(debug_assertions))]
        let _ = operation;
    }

    /// Guards a single synchronous poll closure on `GlobalIORuntime` (`IO-worker`) in
    /// debug/CI builds and warns/panics if its thread CPU time exceeds the configured budget.
    ///
    /// Task harnesses that catch panics around `inner.poll(cx)` (such as `ProcessorAsyncTask`)
    /// call this inside their `catch_unwind` so a budget overrun becomes a query error instead
    /// of unwinding past the harness. The outer `IoPollGuardFuture` skips re-reporting a poll
    /// already handled here.
    #[inline]
    #[track_caller]
    pub fn guard_poll_cpu<R>(task_name: &str, slow_polls: &mut u32, f: impl FnOnce() -> R) -> R {
        #[cfg(debug_assertions)]
        {
            let thresholds = *IO_POLL_THRESHOLDS;
            if (thresholds.warn.is_some() || thresholds.panic.is_some())
                && IN_IO_RUNTIME.with(Cell::get)
            {
                let location = Location::caller();
                return guard_poll_cpu_with_thresholds(
                    task_name, location, thresholds, slow_polls, f,
                );
            }
        }
        #[cfg(not(debug_assertions))]
        let _ = (task_name, slow_polls);
        f()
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
        GlobalInstance::set(Arc::new(GlobalQueryRuntime(Arc::new(rt))));
        Ok(())
    }

    pub fn instance() -> Arc<GlobalQueryRuntime> {
        GlobalInstance::get()
    }

    pub fn try_instance() -> Option<Arc<GlobalQueryRuntime>> {
        GlobalInstance::try_get()
    }

    /// The underlying query runtime, `None` where global services are not set up.
    pub fn try_runtime() -> Option<Arc<Runtime>> {
        Self::try_instance().map(|rt| rt.runtime_arc())
    }

    /// Runs `task` on `GlobalQueryRuntime` when initialized, aborting the spawned task if the
    /// awaiting caller future is dropped (e.g. on query cancellation), and executes inline only
    /// in isolated unit tests where global runtimes are not initialized.
    pub async fn run<F, T>(name: &'static str, task: F) -> Result<T>
    where
        F: Future<Output = Result<T>> + Send + 'static,
        T: Send + 'static,
    {
        match Self::try_instance() {
            Some(rt) => {
                let mut results = Runtime::try_join_all([rt.runtime().spawn_named(task, name)])
                    .await
                    .map_err(|err| ErrorCode::Internal(format!("{name} task failed: {err}")))?;
                results.pop().expect("single spawned task")
            }
            None => task.await,
        }
    }

    /// Spawns `tasks` concurrently on `GlobalQueryRuntime` when initialized, aborting all
    /// unfinished tasks if any task fails or if the awaiting caller future is dropped.
    pub async fn run_all<I, F, T>(name: &'static str, tasks: I) -> Result<Vec<T>>
    where
        I: IntoIterator<Item = F>,
        F: Future<Output = Result<T>> + Send + 'static,
        T: Send + 'static,
    {
        match Self::try_instance() {
            Some(rt) => {
                let handles: Vec<_> = tasks
                    .into_iter()
                    .map(|task| rt.runtime().spawn_named(task, name))
                    .collect();
                let results = Runtime::try_join_all(handles)
                    .await
                    .map_err(|err| ErrorCode::Internal(format!("{name} task failed: {err}")))?;
                results.into_iter().collect()
            }
            None => {
                let mut out = Vec::new();
                for task in tasks {
                    out.push(task.await?);
                }
                Ok(out)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ensure_io_runtime() -> Arc<Runtime> {
        static INIT: std::sync::Once = std::sync::Once::new();
        INIT.call_once(|| {
            GlobalInstance::init_production();
            if GlobalInstance::try_get::<Arc<Runtime>>().is_none() {
                GlobalIORuntime::init(2).unwrap();
            }
        });
        GlobalIORuntime::instance()
    }

    #[test]
    fn test_debug_assert_not_on_io_runtime() -> Result<()> {
        let io_rt = ensure_io_runtime();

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
        #[cfg(not(debug_assertions))]
        let _ = io_rt;
        Ok(())
    }

    #[cfg(all(debug_assertions, unix))]
    fn burn_thread_cpu(target: Duration) {
        let start = thread_cpu_time().expect("CLOCK_THREAD_CPUTIME_ID should work");
        let mut acc = 0u64;
        while thread_cpu_time()
            .expect("CLOCK_THREAD_CPUTIME_ID should work")
            .saturating_sub(start)
            < target
        {
            for i in 0..10_000u64 {
                acc = acc.wrapping_mul(6364136223846793005).wrapping_add(i);
            }
            std::hint::black_box(acc);
        }
    }

    #[cfg(all(debug_assertions, unix))]
    #[test]
    fn test_io_poll_guard_thread_cpu_time() -> Result<()> {
        let io_rt = ensure_io_runtime();
        let other = Runtime::with_worker_threads(1, Some("other".to_owned()))?;
        let warn_only = IoPollThresholds {
            warn: Some(Duration::from_millis(5)),
            panic: None,
        };
        let panic_on_5ms = IoPollThresholds {
            warn: Some(Duration::from_millis(5)),
            panic: Some(Duration::from_millis(5)),
        };

        // 1. CPU spin on a non-IO runtime does not trigger the IO poll guard (even with panic_on_5ms).
        other.block_on(async {
            let loc = Location::caller();
            other
                .spawn(IoPollGuardFuture::with_thresholds(
                    async { burn_thread_cpu(Duration::from_millis(10)) },
                    "non-io-task".to_string(),
                    loc,
                    panic_on_5ms,
                ))
                .await
                .unwrap();
            Ok::<_, databend_common_exception::ErrorCode>(())
        })?;

        // 2. Async sleep on GlobalIORuntime yields (wall time > 20ms, CPU time ~0ms) -> no panic.
        io_rt.block_on(async {
            let loc = Location::caller();
            #[expect(clippy::disallowed_methods)]
            io_rt
                .inner()
                .spawn(IoPollGuardFuture::with_thresholds(
                    async { tokio::time::sleep(Duration::from_millis(20)).await },
                    "io-sleep-task".to_string(),
                    loc,
                    panic_on_5ms,
                ))
                .await
                .unwrap();
            Ok::<_, databend_common_exception::ErrorCode>(())
        })?;

        // 3. Long synchronous CPU spin inside a single poll on GlobalIORuntime triggers warn.
        let before = SLOW_IO_POLL_COUNT.load(Ordering::Relaxed);
        io_rt.block_on(async {
            let loc = Location::caller();
            // Run via raw inner handle so only our explicit test-threshold guard is active.
            #[expect(clippy::disallowed_methods)]
            io_rt
                .inner()
                .spawn(IoPollGuardFuture::with_thresholds(
                    async { burn_thread_cpu(Duration::from_millis(10)) },
                    "io-warn-task".to_string(),
                    loc,
                    warn_only,
                ))
                .await
                .unwrap();
            Ok::<_, databend_common_exception::ErrorCode>(())
        })?;
        assert!(SLOW_IO_POLL_COUNT.load(Ordering::Relaxed) > before);

        // 4. Panic threshold panics with task name and spawn location.
        let err = io_rt.block_on(async {
            let loc = Location::caller();
            #[expect(clippy::disallowed_methods)]
            let join_err = io_rt
                .inner()
                .spawn(IoPollGuardFuture::with_thresholds(
                    async move {
                        burn_thread_cpu(Duration::from_millis(10));
                    },
                    "io-panic-task".to_string(),
                    loc,
                    panic_on_5ms,
                ))
                .await
                .expect_err("expected panic on long IO poll");
            let panic_msg = join_err
                .into_panic()
                .downcast::<String>()
                .map(|s| *s)
                .unwrap_or_default();
            Ok::<String, databend_common_exception::ErrorCode>(panic_msg)
        })?;
        assert!(err.contains("GlobalIORuntime"), "{err}");
        assert!(err.contains("io-panic-task"), "{err}");
        assert!(err.contains("global_runtime.rs"), "{err}");

        // 5. Inner `guard_poll_cpu` inside `catch_unwind` turns both Ready and Pending overruns
        // into caught errors and suppresses duplicate panics from the outer `IoPollGuardFuture`.
        io_rt.block_on(async {
            let loc = Location::caller();
            #[expect(clippy::disallowed_methods)]
            io_rt
                .inner()
                .spawn(IoPollGuardFuture::with_thresholds(
                    async move {
                        let mut slow_polls = 0u32;
                        for is_ready in [true, false] {
                            let res = crate::runtime::catch_unwind(|| {
                                guard_poll_cpu_with_thresholds(
                                    "SlowAsyncProcessor",
                                    loc,
                                    panic_on_5ms,
                                    &mut slow_polls,
                                    || {
                                        burn_thread_cpu(Duration::from_millis(10));
                                        if is_ready {
                                            Poll::Ready(())
                                        } else {
                                            Poll::Pending
                                        }
                                    },
                                )
                            });
                            let msg = res.expect_err("expected caught panic").message();
                            assert!(msg.contains("Long poll on GlobalIORuntime"), "{msg}");
                            assert!(msg.contains("SlowAsyncProcessor"), "{msg}");
                        }
                    },
                    "outer-detached-task".to_string(),
                    loc,
                    panic_on_5ms,
                ))
                .await
                .unwrap();
            Ok::<_, databend_common_exception::ErrorCode>(())
        })?;

        // 6. Inner poll panic cleans up TLS scope/handled flags on unwind on the same IO-worker.
        io_rt.block_on(async {
            let loc = Location::caller();
            #[expect(clippy::disallowed_methods)]
            io_rt
                .inner()
                .spawn(async move {
                    let mut fut = std::pin::pin!(IoPollGuardFuture::with_thresholds(
                        async move {
                            IO_POLL_HANDLED.with(|handled| handled.set(true));
                            panic!("inner poll boom");
                        },
                        "io-unwind-task".to_string(),
                        loc,
                        warn_only,
                    ));
                    let waker = futures::task::noop_waker();
                    let mut cx = Context::from_waker(&waker);
                    let res = crate::runtime::catch_unwind(|| {
                        let _ = fut.as_mut().poll(&mut cx);
                    });
                    assert!(res.is_err());
                    assert!(!IN_IO_POLL_GUARD.with(Cell::get));
                    assert!(!IO_POLL_HANDLED.with(Cell::get));
                })
                .await
                .unwrap();
            Ok::<_, databend_common_exception::ErrorCode>(())
        })?;

        Ok(())
    }

    #[test]
    fn test_global_query_runtime_run_aborts_spawned_task_on_drop() -> Result<()> {
        static INIT_QUERY_RT: std::sync::Once = std::sync::Once::new();
        INIT_QUERY_RT.call_once(|| {
            GlobalInstance::init_production();
            if GlobalQueryRuntime::try_instance().is_none() {
                GlobalQueryRuntime::init(2).unwrap();
            }
        });

        let caller_rt = Runtime::with_worker_threads(1, Some("caller-test".to_owned()))?;
        caller_rt.block_on(async {
            let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
            let (_life_tx, mut life_rx) = tokio::sync::oneshot::channel::<()>();
            let committed_after_cancel = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let committed_clone = committed_after_cancel.clone();

            let mut run_fut = Box::pin(GlobalQueryRuntime::run("test_cancel_guard", async move {
                let _guard = _life_tx;
                let _ = started_tx.send(());
                tokio::time::sleep(Duration::from_secs(30)).await;
                committed_clone.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok::<(), ErrorCode>(())
            }));

            tokio::select! {
                _ = &mut run_fut => panic!("run_fut should not complete before sleep"),
                res = started_rx => {
                    res.expect("spawned task must start");
                }
            }

            // Dropping the caller future must abort the spawned task on GlobalQueryRuntime.
            drop(run_fut);
            tokio::time::timeout(Duration::from_secs(2), &mut life_rx)
                .await
                .expect("spawned task was detached instead of aborted on drop")
                .expect_err("guard channel closes when spawned task is aborted");
            assert!(!committed_after_cancel.load(std::sync::atomic::Ordering::SeqCst));
            Ok(())
        })
    }
}
