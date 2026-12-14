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

//! Bounded CPU worker pool for offloading CPU-intensive work from async contexts.
//!
//! Pipeline processors should prefer `Event::Sync` (`QueryWorkerPool`, `PipeWkr-*`).
//! Non-pipeline async code (planners, mutators, prefetchers, async row fetchers, etc.)
//! must offload synchronous CPU work (Parquet decode/encode, decompression, hashing,
//! statistics sketching, metadata deserialization) here via [`spawn_cpu`] / [`run_cpu`]
//! instead of running it on `GlobalIORuntime` or Tokio's `spawn_blocking` pool.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::thread;
use std::time::Duration;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use parking_lot::Condvar;
use parking_lot::Mutex;
use tokio::sync::oneshot;

use crate::base::GlobalInstance;
use crate::runtime::ThreadTracker;
use crate::runtime::catch_unwind;
use crate::runtime::take_alloc_error_panic;

const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

type CpuJob = Box<dyn FnOnce() + Send + 'static>;

struct QueueState {
    closed: bool,
    jobs: VecDeque<CpuJob>,
    spawned_workers: usize,
    idle_workers: usize,
}

// Workers hold only `CpuPoolState`, never `CpuPool`, so dropping `CpuPool`
// signals shutdown immediately without waiting on workers.
struct CpuPoolState {
    queue: Mutex<QueueState>,
    cv: Condvar,
    max_threads: usize,
    idle_timeout: Duration,
    next_thread_id: AtomicUsize,
}

/// Bounded OS thread pool for pure CPU tasks offloaded from async code.
///
/// Workers are spawned lazily up to `max_threads` and retire after `idle_timeout`.
/// Unlike a Tokio runtime, this pool only accepts synchronous closures (`FnOnce() -> R`),
/// enforcing at compile time that async I/O futures cannot be scheduled onto CPU workers.
pub struct CpuPool {
    shared: Arc<CpuPoolState>,
}

impl CpuPool {
    pub fn new(max_threads: usize, idle_timeout: Duration) -> Arc<Self> {
        Arc::new(Self {
            shared: Arc::new(CpuPoolState {
                queue: Mutex::new(QueueState {
                    closed: false,
                    jobs: VecDeque::new(),
                    spawned_workers: 0,
                    idle_workers: 0,
                }),
                cv: Condvar::new(),
                max_threads: max_threads.max(1),
                idle_timeout,
                next_thread_id: AtomicUsize::new(0),
            }),
        })
    }

    /// Submit a synchronous CPU closure to this pool and return an awaitable handle.
    ///
    /// If the returned [`CpuJoinHandle`] is dropped before a worker begins executing the task,
    /// the queued job is skipped immediately without running `f`.
    pub fn spawn<F, R>(&self, f: F) -> CpuJoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        let (tx, rx) = oneshot::channel();
        let tracked = ThreadTracker::tracking_function(f);
        let job: CpuJob = Box::new(move || {
            if tx.is_closed() {
                return;
            }
            let result = catch_unwind(tracked);
            // Reset thread-local allocator diagnostics and flush memory tracking
            // before parking or returning the thread to another query.
            ThreadTracker::replace_error_message(None);
            take_alloc_error_panic();
            ThreadTracker::flush_worker_memory();
            let _ = tx.send(result);
        });

        let mut need_spawn = false;
        {
            let mut q = self.shared.queue.lock();
            if q.closed {
                return CpuJoinHandle {
                    state: HandleState::Ready(Some(Err(ErrorCode::Internal(
                        "CPU worker pool is closed",
                    )))),
                };
            }
            q.jobs.push_back(job);
            if q.idle_workers > 0 {
                self.shared.cv.notify_one();
            }
            if q.jobs.len() > q.idle_workers && q.spawned_workers < self.shared.max_threads {
                q.spawned_workers += 1;
                need_spawn = true;
            }
        }

        if need_spawn {
            self.spawn_worker();
        }

        CpuJoinHandle {
            state: HandleState::Pending(rx),
        }
    }

    fn spawn_worker(&self) {
        let shared = self.shared.clone();
        let mut builder = thread::Builder::new().name(self.thread_name());
        if cfg!(debug_assertions) {
            // Match Tokio runtime stack size in debug builds for deep Parquet/Arrow frames.
            builder = builder.stack_size(20 * 1024 * 1024);
        }

        // `Thread::named_spawn` inherits the submitter's tracking payload for the entire
        // thread lifetime. Here only each job's `tracked` wrapper inherits it; idle workers
        // must not retain any query's memory tracker or interrupt handle.
        let spawned = builder.spawn(move || {
            ThreadTracker::init();
            worker_loop(shared);
        });

        if let Err(err) = spawned {
            let mut q = self.shared.queue.lock();
            q.spawned_workers = q.spawned_workers.saturating_sub(1);
            log::error!("Failed to spawn CPU worker thread: {err}");
        }
    }

    fn thread_name(&self) -> String {
        // Test fixtures key their GlobalInstance registry by the parent thread's name.
        #[cfg(debug_assertions)]
        if matches!(std::env::var("UNIT_TEST").as_deref(), Ok("TRUE"))
            && let Some(name) = thread::current().name()
        {
            return name.to_owned();
        }
        let id = self.shared.next_thread_id.fetch_add(1, Ordering::Relaxed);
        format!("cpu-worker-{id}")
    }
}

impl Drop for CpuPool {
    fn drop(&mut self) {
        let mut q = self.shared.queue.lock();
        q.closed = true;
        // Drop unstarted queued jobs immediately so their senders close and any
        // awaiting handles fail fast rather than hanging.
        q.jobs.clear();
        self.shared.cv.notify_all();
    }
}

fn worker_loop(shared: Arc<CpuPoolState>) {
    loop {
        let job = {
            let mut q = shared.queue.lock();
            loop {
                if let Some(job) = q.jobs.pop_front() {
                    break Some(job);
                }
                if q.closed {
                    q.spawned_workers = q.spawned_workers.saturating_sub(1);
                    break None;
                }
                q.idle_workers += 1;
                let timed_out = shared.cv.wait_for(&mut q, shared.idle_timeout).timed_out();
                q.idle_workers -= 1;
                if let Some(job) = q.jobs.pop_front() {
                    break Some(job);
                }
                if q.closed || timed_out {
                    q.spawned_workers = q.spawned_workers.saturating_sub(1);
                    break None;
                }
            }
        };

        let Some(job) = job else {
            break;
        };
        job();
        ThreadTracker::flush_worker_memory();
    }
}

enum HandleState<R> {
    Pending(oneshot::Receiver<Result<R>>),
    Ready(Option<Result<R>>),
}

/// Future handle returned by [`spawn_cpu`] / [`CpuPool::spawn`].
///
/// Dropping the handle before the task starts causes the worker to skip execution.
pub struct CpuJoinHandle<R> {
    state: HandleState<R>,
}

impl<R> CpuJoinHandle<R> {
    /// Cancel this task if it has not yet started executing.
    pub fn abort(&mut self) {
        self.state = HandleState::Ready(Some(Err(ErrorCode::Internal("CPU worker task aborted"))));
    }
}

impl<R> Unpin for CpuJoinHandle<R> {}

impl<R> Future for CpuJoinHandle<R> {
    type Output = Result<R>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match &mut this.state {
            HandleState::Pending(rx) => match Pin::new(rx).poll(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Ok(res)) => Poll::Ready(res),
                Poll::Ready(Err(_)) => Poll::Ready(Err(ErrorCode::Internal(
                    "CPU worker pool shut down before task completed",
                ))),
            },
            HandleState::Ready(opt) => Poll::Ready(opt.take().unwrap_or_else(|| {
                Err(ErrorCode::Internal("CpuJoinHandle polled after completion"))
            })),
        }
    }
}

/// Process-wide bounded CPU pool initialized during global service startup.
#[derive(Clone)]
pub struct GlobalCpuRuntime(Arc<CpuPool>);

impl GlobalCpuRuntime {
    pub fn init(num_cpus: usize) -> Result<()> {
        let threads = num_cpus.max(2);
        GlobalInstance::set(GlobalCpuRuntime(CpuPool::new(
            threads,
            DEFAULT_IDLE_TIMEOUT,
        )));
        Ok(())
    }

    /// Returns the global CPU pool, or `None` when global services are not initialized
    /// (such as isolated unit tests).
    pub fn try_instance() -> Option<Arc<CpuPool>> {
        GlobalInstance::try_get::<GlobalCpuRuntime>().map(|rt| rt.0)
    }

    pub fn instance() -> Arc<CpuPool> {
        GlobalInstance::get::<GlobalCpuRuntime>().0
    }
}

/// Offload a synchronous CPU-intensive closure onto [`GlobalCpuRuntime`].
///
/// When [`GlobalCpuRuntime`] is not initialized (e.g., standalone unit tests),
/// executes `f` inline with the same unwind protection.
pub fn spawn_cpu<F, R>(f: F) -> CpuJoinHandle<R>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    match GlobalCpuRuntime::try_instance() {
        Some(pool) => pool.spawn(f),
        None => CpuJoinHandle {
            state: HandleState::Ready(Some(catch_unwind(f))),
        },
    }
}

/// Offload a fallible synchronous CPU-intensive closure onto [`GlobalCpuRuntime`] and await it.
pub async fn run_cpu<F, R>(f: F) -> Result<R>
where
    F: FnOnce() -> Result<R> + Send + 'static,
    R: Send + 'static,
{
    spawn_cpu(f).await?
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;

    use super::*;
    use crate::runtime::MemStat;

    #[tokio::test]
    async fn test_cpu_pool_executes_off_caller_thread_and_bounds_concurrency() -> Result<()> {
        let pool = CpuPool::new(2, Duration::from_secs(5));
        let caller_id = thread::current().id();
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(2));

        let mut handles = Vec::new();
        for i in 0..4usize {
            let active = active.clone();
            let peak = peak.clone();
            let barrier = barrier.clone();
            handles.push(pool.spawn(move || {
                let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(cur, Ordering::SeqCst);
                if i < 2 {
                    barrier.wait();
                }
                let tid = thread::current().id();
                active.fetch_sub(1, Ordering::SeqCst);
                (i, tid)
            }));
        }

        for (expected, h) in handles.into_iter().enumerate() {
            let (idx, tid) = h.await?;
            assert_eq!(idx, expected);
            assert_ne!(tid, caller_id);
        }
        assert_eq!(peak.load(Ordering::SeqCst), 2);
        Ok(())
    }

    #[tokio::test]
    async fn test_cpu_pool_propagates_tracker_and_cleans_up_on_reuse() -> Result<()> {
        let pool = CpuPool::new(1, Duration::from_secs(5));
        let first_mem = MemStat::create("cpu-query-a".into());
        let interrupt = Arc::new(AtomicBool::new(true));
        let weak_interrupt = Arc::downgrade(&interrupt);

        {
            let mut payload = ThreadTracker::new_tracking_payload();
            payload.query_id = Some("q-a".into());
            payload.processor_interrupt = Some(interrupt);
            payload.mem_stat = Some(first_mem.clone());
            let _guard = ThreadTracker::tracking(payload);

            let res = pool
                .spawn(move || {
                    assert!(Arc::ptr_eq(ThreadTracker::mem_stat().unwrap(), &first_mem));
                    assert_eq!(ThreadTracker::query_id().unwrap(), "q-a");
                    assert!(ThreadTracker::is_interrupted());
                    ThreadTracker::replace_error_message(Some("alloc err".into()));
                    panic!("boom");
                })
                .await;
            assert_eq!(res.unwrap_err().code(), ErrorCode::UNWIND_ERROR);
        }

        // Wait briefly for worker to park and flush tracking payload.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while weak_interrupt.upgrade().is_some() {
            assert!(
                std::time::Instant::now() < deadline,
                "idle cpu worker retained previous query tracking state"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let mut payload = ThreadTracker::new_tracking_payload();
        payload.query_id = Some("q-b".into());
        let _guard = ThreadTracker::tracking(payload);
        let qid = pool
            .spawn(|| {
                assert!(!ThreadTracker::is_interrupted());
                assert!(ThreadTracker::replace_error_message(None).is_none());
                ThreadTracker::query_id()
            })
            .await?;
        assert_eq!(qid.map(String::as_str), Some("q-b"));
        Ok(())
    }

    #[tokio::test]
    async fn test_cpu_pool_skips_dropped_queued_tasks() -> Result<()> {
        let pool = CpuPool::new(1, Duration::from_secs(5));
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let ran_cancelled = Arc::new(AtomicBool::new(false));

        let blocker = pool.spawn(move || {
            let _ = started_tx.send(());
            let _ = release_rx.recv();
        });
        started_rx.recv().unwrap();

        let flag = ran_cancelled.clone();
        let cancelled = pool.spawn(move || {
            flag.store(true, Ordering::SeqCst);
        });
        drop(cancelled);

        let after = pool.spawn(|| 42usize);
        release_tx.send(()).unwrap();
        blocker.await?;
        assert_eq!(after.await?, 42);
        assert!(!ran_cancelled.load(Ordering::SeqCst));
        Ok(())
    }

    #[tokio::test]
    async fn test_cpu_pool_idle_workers_retire() -> Result<()> {
        let pool = CpuPool::new(1, Duration::from_millis(50));
        assert_eq!(pool.spawn(|| 7usize).await?, 7);
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while pool.shared.queue.lock().spawned_workers != 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "idle cpu worker failed to retire"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // Subsequent task spawns a fresh worker transparently.
        assert_eq!(pool.spawn(|| 9usize).await?, 9);
        Ok(())
    }

    #[tokio::test]
    async fn test_cpu_pool_shutdown_fails_queued_and_inline_fallback_works() -> Result<()> {
        let pool = CpuPool::new(1, Duration::from_secs(5));
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();

        let running = pool.spawn(move || {
            let _ = started_tx.send(());
            let _ = release_rx.recv();
            1usize
        });
        started_rx.recv().unwrap();

        let queued = pool.spawn(|| 2usize);
        drop(pool);

        // Dropping the pool drops unstarted queued jobs immediately so waiters fail fast.
        assert!(queued.await.is_err());
        release_tx.send(()).unwrap();
        assert_eq!(running.await?, 1);

        // Standalone callers without GlobalCpuRuntime::init execute inline safely.
        assert_eq!(run_cpu(|| Ok(123usize)).await?, 123);
        let err = spawn_cpu(|| -> usize { panic!("inline boom") })
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::UNWIND_ERROR);
        Ok(())
    }
}
