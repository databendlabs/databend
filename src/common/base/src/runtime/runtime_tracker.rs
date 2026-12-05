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

//! Memory allocation stat tracker.
//!
//! Every thread has a thread local  `ThreadTracker` instance, inside which, there is a reference
//! to a `MemStat`.  A `MemStat` can be shared by multiple `ThreadTracker`.  A
//! `ThreadTracker` buffers allocation stat and flushes it to its `MemStat` when necessary.
//!
//! `MemStat` is organized in a hierarchical structure: when allocation stat is flushed to a
//! `MemStat`, it will then report the stat to its parent, and so on.  Finally if its parent
//! is `None`, it flushes stat to `GLOBAL_TRACKER`, which is the root of the `MemStat` tree.
//!
//! A reporting path could be `T3 -> M4 -> M2 -> G`, or `T1 -> G`:
//!
//! ```text
//! GLOBAL_TRACKER(G) <--- ThreadTracker(T1)
//! ^     ^      ^
//! |     |      '-------- ThreadTracker(T2)
//! |     `--------MemStat(M2)
//! |                 ^     ^
//! MemStat(M1)       |     '-----MemStat(M4) <--- ThreadTracker(T3)
//!                   |                    ^
//!                   MemStat(M3)          '------ ThreadTracker(T4)
//! ```
//!
//! A ThreadTracker that points to `GLOBAL_TRACKER` is installed automatically for every thread,
//! unless an application replaced it via `ThreadTracker::swap_with()`.
//!
//! An `TrackedFuture` has a embedded `ThreadTracker` installed for its inner `Future`.
//! When `TrackedFuture` is `poll()`ed, its `ThreadTracker` is installed to the running thread
//! and will be restored when `poll()` returns.

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use concurrent_queue::ConcurrentQueue;
use log::LevelFilter;
use pin_project_lite::pin_project;

use crate::runtime::MemStatBuffer;
use crate::runtime::MemoryProfiler;
use crate::runtime::OutOfLimit;
use crate::runtime::QueryPerf;
use crate::runtime::TimeSeriesProfiles;
use crate::runtime::memory::GlobalStatBuffer;
use crate::runtime::memory::MemStat;
use crate::runtime::metrics::ScopedRegistry;
use crate::runtime::profile::Profile;
use crate::runtime::time_series::QueryTimeSeriesProfile;
use crate::runtime::workload_group::WorkloadGroupResource;

// For implemented and needs to call drop, we cannot use the attribute tag thread local.
// https://play.rust-lang.org/?version=nightly&mode=debug&edition=2021&gist=ea33533387d401e86423df1a764b5609
thread_local! {
    static TRACKER: RefCell<ThreadTracker> = RefCell::new(ThreadTracker::empty());
}

pub struct LimitMemGuard {
    global_saved: bool,
    mem_stat_saved: bool,
}

impl LimitMemGuard {
    pub fn enter_unlimited() -> Self {
        Self {
            global_saved: GlobalStatBuffer::current().set_unlimited_flag(true),
            mem_stat_saved: MemStatBuffer::current().set_unlimited_flag(true),
        }
    }

    pub fn enter_limited() -> Self {
        Self {
            global_saved: GlobalStatBuffer::current().set_unlimited_flag(false),
            mem_stat_saved: MemStatBuffer::current().set_unlimited_flag(false),
        }
    }

    pub fn is_unlimited() -> bool {
        GlobalStatBuffer::current().is_unlimited() || MemStatBuffer::current().unlimited_flag
    }
}

impl Drop for LimitMemGuard {
    fn drop(&mut self) {
        MemStatBuffer::current().set_unlimited_flag(self.mem_stat_saved);
        GlobalStatBuffer::current().set_unlimited_flag(self.global_saved);
    }
}

/// A per-thread tracker that tracks memory usage stat.
pub struct ThreadTracker {
    out_of_limit_desc: Option<String>,
    pub(crate) payload: Arc<TrackingPayload>,
}

pub struct CaptureLogSettings {
    pub level: LevelFilter,
    pub queue: Option<Arc<ConcurrentQueue<String>>>,
}

impl CaptureLogSettings {
    pub fn capture_off() -> Arc<CaptureLogSettings> {
        Arc::new(CaptureLogSettings {
            level: LevelFilter::Off,
            queue: None,
        })
    }

    pub fn capture_query(
        level: LevelFilter,
        queue: Arc<ConcurrentQueue<String>>,
    ) -> Arc<CaptureLogSettings> {
        Arc::new(CaptureLogSettings {
            level,
            queue: Some(queue),
        })
    }
}

pub struct TrackingPayload {
    pub query_id: Option<String>,
    pub warehouse_id: Option<String>,
    pub io_stats: Option<Arc<IoStats>>,
    pub profile: Option<Arc<Profile>>,
    pub mem_stat: Option<Arc<MemStat>>,
    pub metrics: Option<Arc<ScopedRegistry>>,
    pub capture_log_settings: Option<Arc<CaptureLogSettings>>,
    pub time_series_profile: Option<Arc<QueryTimeSeriesProfile>>,
    pub local_time_series_profile: Option<Arc<TimeSeriesProfiles>>,
    pub workload_group_resource: Option<Arc<WorkloadGroupResource>>,
    pub processor_interrupt: Option<Arc<AtomicBool>>,
    /// Read hardware perf counters around processor runs (EXPLAIN PERF).
    pub perf_enabled: bool,
    /// The query this thread works for, 0 if none. A query-scoped
    /// `CpuProfiler` or `MemoryProfiler` samples the threads carrying its token. A plain integer
    /// so that cloning the payload, done for every processor run, costs no
    /// atomic operation.
    pub perf_query_token: u64,
    pub process_rows: AtomicUsize,
}

#[derive(Debug, Default)]
pub struct IoStats {
    list_count: AtomicU64,
    list_duration_ms: AtomicU64,
    read_count: AtomicU64,
    read_bytes: AtomicU64,
    read_duration_ms: AtomicU64,
    write_count: AtomicU64,
    write_bytes: AtomicU64,
    write_duration_ms: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct IoStatsSnapshot {
    pub list_count: u64,
    pub list_duration_ms: u64,
    pub read_count: u64,
    pub read_bytes: u64,
    pub read_duration_ms: u64,
    pub write_count: u64,
    pub write_bytes: u64,
    pub write_duration_ms: u64,
}

impl IoStatsSnapshot {
    pub fn merge(&mut self, other: &IoStatsSnapshot) {
        self.list_count += other.list_count;
        self.list_duration_ms += other.list_duration_ms;
        self.read_count += other.read_count;
        self.read_bytes += other.read_bytes;
        self.read_duration_ms += other.read_duration_ms;
        self.write_count += other.write_count;
        self.write_bytes += other.write_bytes;
        self.write_duration_ms += other.write_duration_ms;
    }

    /// The increment from `earlier` to `self`.
    ///
    /// Both snapshots must come from the same monotonically increasing
    /// `IoStats`. Fields are saturating so a torn read never yields a wrap.
    pub fn delta_since(&self, earlier: &IoStatsSnapshot) -> IoStatsSnapshot {
        IoStatsSnapshot {
            list_count: self.list_count.saturating_sub(earlier.list_count),
            list_duration_ms: self
                .list_duration_ms
                .saturating_sub(earlier.list_duration_ms),
            read_count: self.read_count.saturating_sub(earlier.read_count),
            read_bytes: self.read_bytes.saturating_sub(earlier.read_bytes),
            read_duration_ms: self
                .read_duration_ms
                .saturating_sub(earlier.read_duration_ms),
            write_count: self.write_count.saturating_sub(earlier.write_count),
            write_bytes: self.write_bytes.saturating_sub(earlier.write_bytes),
            write_duration_ms: self
                .write_duration_ms
                .saturating_sub(earlier.write_duration_ms),
        }
    }

    pub fn is_empty(&self) -> bool {
        *self == IoStatsSnapshot::default()
    }
}

impl IoStats {
    pub fn record_operation_duration(&self, operation: &str, duration: Duration) {
        let duration_ms = duration.as_millis().min(u64::MAX as u128) as u64;
        match operation {
            "list" => {
                self.list_count.fetch_add(1, Ordering::Relaxed);
                self.list_duration_ms
                    .fetch_add(duration_ms, Ordering::Relaxed);
            }
            "read" => {
                self.read_count.fetch_add(1, Ordering::Relaxed);
                self.read_duration_ms
                    .fetch_add(duration_ms, Ordering::Relaxed);
            }
            "write" => {
                self.write_count.fetch_add(1, Ordering::Relaxed);
                self.write_duration_ms
                    .fetch_add(duration_ms, Ordering::Relaxed);
            }
            _ => {}
        }
    }

    pub fn record_operation_bytes(&self, operation: &str, bytes: u64) {
        match operation {
            "read" => {
                self.read_bytes.fetch_add(bytes, Ordering::Relaxed);
            }
            "write" => {
                self.write_bytes.fetch_add(bytes, Ordering::Relaxed);
            }
            _ => {}
        }
    }

    pub fn snapshot(&self) -> IoStatsSnapshot {
        IoStatsSnapshot {
            list_count: self.list_count.load(Ordering::Relaxed),
            list_duration_ms: self.list_duration_ms.load(Ordering::Relaxed),
            read_count: self.read_count.load(Ordering::Relaxed),
            read_bytes: self.read_bytes.load(Ordering::Relaxed),
            read_duration_ms: self.read_duration_ms.load(Ordering::Relaxed),
            write_count: self.write_count.load(Ordering::Relaxed),
            write_bytes: self.write_bytes.load(Ordering::Relaxed),
            write_duration_ms: self.write_duration_ms.load(Ordering::Relaxed),
        }
    }

    pub fn merge_snapshot(&self, snapshot: &IoStatsSnapshot) {
        self.list_count
            .fetch_add(snapshot.list_count, Ordering::Relaxed);
        self.list_duration_ms
            .fetch_add(snapshot.list_duration_ms, Ordering::Relaxed);
        self.read_count
            .fetch_add(snapshot.read_count, Ordering::Relaxed);
        self.read_bytes
            .fetch_add(snapshot.read_bytes, Ordering::Relaxed);
        self.read_duration_ms
            .fetch_add(snapshot.read_duration_ms, Ordering::Relaxed);
        self.write_count
            .fetch_add(snapshot.write_count, Ordering::Relaxed);
        self.write_bytes
            .fetch_add(snapshot.write_bytes, Ordering::Relaxed);
        self.write_duration_ms
            .fetch_add(snapshot.write_duration_ms, Ordering::Relaxed);
    }
}

/// Extension trait for wrapping a future with thread tracking context.
///
/// This trait provides an ergonomic way to associate a [`TrackingPayload`] with a future,
/// enabling memory tracking, query ID propagation, and other per-query context.
///
/// # Example
///
/// ```ignore
/// let mut payload = ThreadTracker::new_tracking_payload();
/// payload.query_id = Some(query_id.clone());
/// payload.mem_stat = Some(mem_stat);
///
/// payload.tracking(async {
///     // This future runs with the tracking context
///     do_work().await
/// }).await;
/// ```
pub trait TrackingPayloadExt {
    /// Wraps a future with this tracking payload.
    ///
    /// The returned [`TrackingFuture`] will set up the tracking context before polling
    /// and restore the previous context when the future completes or is dropped.
    fn tracking<F>(self, future: F) -> TrackingFuture<F>
    where F: Future;
}

impl TrackingPayloadExt for Option<Arc<TrackingPayload>> {
    fn tracking<F>(self, future: F) -> TrackingFuture<F>
    where F: Future {
        ThreadTracker::tracking_future_with_payload(future, self)
    }
}

impl TrackingPayloadExt for Arc<TrackingPayload> {
    fn tracking<F>(self, future: F) -> TrackingFuture<F>
    where F: Future {
        ThreadTracker::tracking_future_with_payload(future, Some(self))
    }
}

impl TrackingPayloadExt for TrackingPayload {
    fn tracking<F>(self, future: F) -> TrackingFuture<F>
    where F: Future {
        ThreadTracker::tracking_future_with_payload(future, Some(Arc::new(self)))
    }
}

impl TrackingPayloadExt for Option<TrackingPayload> {
    fn tracking<F>(self, future: F) -> TrackingFuture<F>
    where F: Future {
        ThreadTracker::tracking_future_with_payload(future, self.map(Arc::new))
    }
}

impl Clone for TrackingPayload {
    fn clone(&self) -> Self {
        TrackingPayload {
            query_id: self.query_id.clone(),
            warehouse_id: self.warehouse_id.clone(),
            io_stats: self.io_stats.clone(),
            profile: self.profile.clone(),
            mem_stat: self.mem_stat.clone(),
            metrics: self.metrics.clone(),
            capture_log_settings: self.capture_log_settings.clone(),
            time_series_profile: self.time_series_profile.clone(),
            local_time_series_profile: self.local_time_series_profile.clone(),
            workload_group_resource: self.workload_group_resource.clone(),
            processor_interrupt: self.processor_interrupt.clone(),
            perf_enabled: self.perf_enabled,
            perf_query_token: self.perf_query_token,
            process_rows: AtomicUsize::new(
                self.process_rows.load(std::sync::atomic::Ordering::SeqCst),
            ),
        }
    }
}

pub struct TrackingGuard {
    saved: Arc<TrackingPayload>,
}

impl TrackingGuard {
    pub fn flush(&self) -> Result<(), OutOfLimit> {
        if let Err(out_of_memory) = MemStatBuffer::current().flush::<false>(0) {
            let _ = GlobalStatBuffer::current().flush::<false>(0);
            return Err(out_of_memory);
        }

        GlobalStatBuffer::current().flush::<false>(0)
    }
}

impl Drop for TrackingGuard {
    fn drop(&mut self) {
        let _ = GlobalStatBuffer::current().flush::<false>(0);

        TRACKER.with(|x| {
            let mut thread_tracker = x.borrow_mut();
            std::mem::swap(&mut thread_tracker.payload, &mut self.saved);

            // Sync the perf query token of the restored payload for the profilers
            QueryPerf::sync_from_payload(&thread_tracker.payload);
            MemoryProfiler::sync_from_payload(&thread_tracker.payload);
        });
    }
}

pub struct TrackingFuture<T: Future> {
    inner: Pin<Box<T>>,
    tracking_payload: Arc<TrackingPayload>,
}

impl<T: Future> TrackingFuture<T> {
    pub fn create(inner: T, tracking_payload: Arc<TrackingPayload>) -> TrackingFuture<T> {
        TrackingFuture {
            inner: Box::pin(inner),
            tracking_payload,
        }
    }
}

impl<T: Future> Future for TrackingFuture<T> {
    type Output = T::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let _guard = ThreadTracker::tracking_inner(self.tracking_payload.clone());
        self.inner.as_mut().poll(cx)
    }
}

impl Drop for ThreadTracker {
    fn drop(&mut self) {
        MemStatBuffer::current().mark_destroyed();
        GlobalStatBuffer::current().mark_destroyed();
    }
}

/// A memory stat tracker with buffer.
///
/// Every ThreadTracker belongs to one MemStat.
/// A MemStat might receive memory stat from more than one ThreadTracker.
impl ThreadTracker {
    pub(crate) fn empty() -> Self {
        Self {
            out_of_limit_desc: None,
            payload: Arc::new(TrackingPayload {
                profile: None,
                metrics: None,
                mem_stat: None,
                query_id: None,
                warehouse_id: None,
                io_stats: None,
                capture_log_settings: None,
                time_series_profile: None,
                local_time_series_profile: None,
                workload_group_resource: None,
                processor_interrupt: None,
                perf_enabled: false,
                perf_query_token: 0,
                process_rows: AtomicUsize::new(0),
            }),
        }
    }

    // rust style thread local is always lazy init.
    // need to be called immediately after the threads start
    pub fn init() {
        TRACKER.with(|x| {
            let _ = x.borrow_mut();
        });
    }

    pub(crate) fn with<F, R>(f: F) -> R
    where F: FnOnce(&RefCell<ThreadTracker>) -> R {
        TRACKER.with(f)
    }

    pub fn tracking_inner(tracking_payload: Arc<TrackingPayload>) -> TrackingGuard {
        let mut guard = TrackingGuard {
            saved: tracking_payload,
        };

        let _guard = LimitMemGuard::enter_unlimited();
        let _ = MemStatBuffer::current().flush::<false>(0);
        let _ = GlobalStatBuffer::current().flush::<false>(0);

        TRACKER.with(move |x| {
            let mut thread_tracker = x.borrow_mut();
            std::mem::swap(&mut thread_tracker.payload, &mut guard.saved);

            // Sync the perf query token of the new payload for the profilers
            QueryPerf::sync_from_payload(&thread_tracker.payload);
            MemoryProfiler::sync_from_payload(&thread_tracker.payload);

            guard
        })
    }

    pub fn tracking(tracking_payload: TrackingPayload) -> TrackingGuard {
        Self::tracking_inner(Arc::new(tracking_payload))
    }

    pub fn tracking_future<T: Future>(future: T) -> TrackingFuture<T> {
        TRACKER.with(move |x| TrackingFuture::create(future, x.borrow().payload.clone()))
    }

    pub fn tracking_future_with_payload<T: Future>(
        future: T,
        payload: Option<Arc<TrackingPayload>>,
    ) -> TrackingFuture<T> {
        TRACKER.with(move |x| {
            TrackingFuture::create(
                future,
                payload.unwrap_or_else(|| x.borrow().payload.clone()),
            )
        })
    }

    pub fn tracking_function<F, T>(f: F) -> impl FnOnce() -> T
    where F: FnOnce() -> T {
        TRACKER.with(move |x| {
            let payload = x.borrow().payload.clone();
            move || {
                let _guard = ThreadTracker::tracking_inner(payload);
                f()
            }
        })
    }

    /// Finish accounting on a thread that will be reused instead of exiting.
    pub fn flush_worker_memory() {
        let _guard = LimitMemGuard::enter_unlimited();
        MemStatBuffer::current().flush_and_detach();
        let _ = GlobalStatBuffer::current().flush::<false>(0);
    }

    pub fn new_tracking_payload() -> TrackingPayload {
        TRACKER.with(|x| x.borrow().payload.as_ref().clone())
    }

    pub fn is_interrupted() -> bool {
        TRACKER
            .try_with(|tracker| {
                tracker
                    .borrow()
                    .payload
                    .processor_interrupt
                    .as_ref()
                    .is_some_and(|interrupt| interrupt.load(Ordering::Acquire))
            })
            .unwrap_or(false)
    }

    /// Replace the `out_of_limit_desc` with the current thread's.
    pub fn replace_error_message(desc: Option<String>) -> Option<String> {
        TRACKER.with(|v: &RefCell<ThreadTracker>| {
            let mut borrow_mut = v.borrow_mut();
            let old = borrow_mut.out_of_limit_desc.take();
            borrow_mut.out_of_limit_desc = desc;
            old
        })
    }

    pub fn mem_stat() -> Option<&'static Arc<MemStat>> {
        TRACKER
            .try_with(|tracker| {
                let tracker = tracker.borrow();
                unsafe { std::mem::transmute(tracker.payload.mem_stat.as_ref()) }
            })
            .unwrap_or(None)
    }

    pub fn workload_group() -> Option<&'static Arc<WorkloadGroupResource>> {
        TRACKER
            .try_with(|tracker| {
                let tracker = tracker.borrow();
                unsafe { std::mem::transmute(tracker.payload.workload_group_resource.as_ref()) }
            })
            .unwrap_or(None)
    }

    pub fn query_id() -> Option<&'static String> {
        TRACKER
            .try_with(|tracker| {
                tracker
                    .borrow()
                    .payload
                    .query_id
                    .as_ref()
                    .map(|query_id| unsafe { &*(query_id as *const String) })
            })
            .unwrap_or(None)
    }

    pub fn warehouse_id() -> Option<&'static String> {
        TRACKER
            .try_with(|tracker| {
                tracker
                    .borrow()
                    .payload
                    .warehouse_id
                    .as_ref()
                    .map(|warehouse_id| unsafe { &*(warehouse_id as *const String) })
            })
            .unwrap_or(None)
    }

    pub fn io_stats() -> Option<&'static Arc<IoStats>> {
        TRACKER
            .try_with(|tracker| {
                let tracker = tracker.borrow();
                unsafe { std::mem::transmute(tracker.payload.io_stats.as_ref()) }
            })
            .unwrap_or(None)
    }

    /// Calls `f` with the payload of the current thread, `None` while the
    /// tracker is switched or torn down. Safe to call from the allocator.
    pub(crate) fn with_payload<R>(f: impl FnOnce(&TrackingPayload) -> R) -> Option<R> {
        TRACKER
            .try_with(|tracker| tracker.try_borrow().ok().map(|t| f(&t.payload)))
            .ok()
            .flatten()
    }

    pub fn perf_query_token() -> u64 {
        TRACKER
            .try_with(|tracker| tracker.borrow().payload.perf_query_token)
            .unwrap_or(0)
    }

    pub fn capture_log_settings() -> Option<&'static Arc<CaptureLogSettings>> {
        TRACKER
            .try_with(|tracker| {
                tracker
                    .borrow()
                    .payload
                    .capture_log_settings
                    .as_ref()
                    .map(|v| unsafe { std::mem::transmute(v) })
            })
            .ok()
            .and_then(|x| x)
    }

    pub fn process_rows() -> usize {
        TRACKER
            .try_with(|tracker| {
                tracker
                    .borrow()
                    .payload
                    .process_rows
                    .load(std::sync::atomic::Ordering::SeqCst)
            })
            .unwrap_or(0)
    }
}

pin_project! {
    /// A [`Future`] that enters its thread tracker when being polled.
    #[must_use = "futures do nothing unless you `.await` or poll them"]
    pub struct UnlimitedFuture<T> {
        #[pin]
        inner: T,
    }
}

impl<T> UnlimitedFuture<T> {
    pub fn create(inner: T) -> UnlimitedFuture<T> {
        UnlimitedFuture::<T> { inner }
    }
}

impl<T: Future> Future for UnlimitedFuture<T> {
    type Output = T::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let _guard = LimitMemGuard::enter_unlimited();

        let this = self.project();
        this.inner.poll(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn io_stats_snapshot_and_merge() {
        let stats = IoStats::default();
        stats.record_operation_duration("list", Duration::from_millis(7));
        stats.record_operation_duration("read", Duration::from_millis(11));
        stats.record_operation_bytes("read", 11);
        stats.record_operation_duration("write", Duration::from_millis(13));
        stats.record_operation_bytes("write", 13);

        assert_eq!(stats.snapshot(), IoStatsSnapshot {
            list_count: 1,
            list_duration_ms: 7,
            read_count: 1,
            read_bytes: 11,
            read_duration_ms: 11,
            write_count: 1,
            write_bytes: 13,
            write_duration_ms: 13,
        });

        stats.merge_snapshot(&IoStatsSnapshot {
            list_count: 2,
            list_duration_ms: 17,
            read_count: 3,
            read_bytes: 17,
            read_duration_ms: 19,
            write_count: 5,
            write_bytes: 19,
            write_duration_ms: 23,
        });

        assert_eq!(stats.snapshot(), IoStatsSnapshot {
            list_count: 3,
            list_duration_ms: 24,
            read_count: 4,
            read_bytes: 28,
            read_duration_ms: 30,
            write_count: 6,
            write_bytes: 32,
            write_duration_ms: 36,
        });
    }

    #[test]
    fn io_stats_snapshot_delta_since() {
        let stats = IoStats::default();
        let mut sent = IoStatsSnapshot::default();
        let receiver = IoStats::default();

        // Nothing recorded yet: nothing to send.
        assert!(stats.snapshot().delta_since(&sent).is_empty());

        // Repeatedly sending deltas and adding them up on the other side
        // reproduces the cumulative counter.
        stats.record_operation_bytes("read", 10);
        stats.record_operation_duration("read", Duration::from_millis(3));
        let current = stats.snapshot();
        let delta = current.delta_since(&sent);
        assert_eq!(delta.read_count, 1);
        assert_eq!(delta.read_bytes, 10);
        assert_eq!(delta.read_duration_ms, 3);
        receiver.merge_snapshot(&delta);
        sent = current;

        stats.record_operation_bytes("write", 7);
        let current = stats.snapshot();
        let delta = current.delta_since(&sent);
        assert_eq!(delta, IoStatsSnapshot {
            write_bytes: 7,
            ..Default::default()
        });
        receiver.merge_snapshot(&delta);
        sent = current;

        assert_eq!(receiver.snapshot(), stats.snapshot());
        assert!(stats.snapshot().delta_since(&sent).is_empty());

        // A later snapshot never produces a wrap-around.
        assert!(sent.delta_since(&stats.snapshot()).is_empty());
    }
}
